use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{
    CatalogStore, DatabaseMeta, Ddl, KeyRange, MetaStore, ReadOptions, TableDefinition, TableMeta,
    TableName, ViewValidator, table_head_key,
};
use ferrolap_common::{AlreadyExistsTarget, DbId, Error, ErrorKind, Result, TableId};
use object_store::ObjectStore;

use crate::{
    TableFormat, check_create_age, decode_table_head, initial_head_extras,
    prefix_from_snapshot_path,
};

/// Result of applying a DDL operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DdlOutcome {
    /// The catalog operation completed, including an IF EXISTS or IF NOT EXISTS no-op.
    Complete,
    /// TRUNCATE target validated. The caller can use the ID to commit an empty snapshot.
    TruncateTarget(Option<TableId>),
}

/// Executes validated DDL against a catalog and its storage format.
pub struct DdlExecutor<'a> {
    catalog: &'a dyn CatalogStore,
    metadata: &'a dyn MetaStore,
    format: &'a dyn TableFormat,
    objects: Arc<dyn ObjectStore>,
    create_max_age: Duration,
    view_validator: Option<&'a dyn ViewValidator>,
}

impl<'a> DdlExecutor<'a> {
    /// Binds DDL to a catalog and the same metadata store used by that catalog.
    ///
    /// The caller supplies the table format and the configured maximum age of an initial snapshot.
    pub fn new(
        catalog: &'a dyn CatalogStore,
        metadata: &'a dyn MetaStore,
        format: &'a dyn TableFormat,
        objects: Arc<dyn ObjectStore>,
        create_max_age: Duration,
    ) -> Self {
        Self {
            catalog,
            metadata,
            format,
            objects,
            create_max_age,
            view_validator: None,
        }
    }

    /// Supplies the validator that CREATE VIEW runs before publishing a definition.
    ///
    /// Without one, CREATE VIEW is rejected, so no entry point can publish an
    /// unchecked view definition.
    pub fn with_view_validator(mut self, validator: &'a dyn ViewValidator) -> Self {
        self.view_validator = Some(validator);
        self
    }

    /// Resumes database drops recorded before the process stopped.
    pub async fn resume_database_drops(&self) -> Result<()> {
        const PREFIX: &[u8] = b"g/dropdb/";
        let range = KeyRange::prefix(PREFIX);
        let mut cursor = None;
        loop {
            let page = self
                .metadata
                .list(range.clone(), 256, cursor, ReadOptions::default())
                .await
                .map_err(|err| Error::internal(format!("list pending database drops: {err}")))?;
            for (key, _) in page.pairs {
                let id = key
                    .as_slice()
                    .strip_prefix(PREFIX)
                    .and_then(|suffix| suffix.try_into().ok())
                    .map(u64::from_be_bytes)
                    .ok_or_else(|| Error::internal("invalid pending database drop key"))?;
                self.catalog
                    .finish_drop_database(DbId(id), head_prefix)
                    .await?;
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(());
            }
        }
    }

    /// Applies DDL, using the current database for unqualified table names.
    ///
    /// TRUNCATE resolves and validates the target without changing its snapshot.
    pub async fn execute(&self, ddl: Ddl, current_database: Option<&str>) -> Result<DdlOutcome> {
        match ddl {
            Ddl::CreateDatabase {
                name,
                if_not_exists,
            } => match self.catalog.create_database(&name).await {
                Err(error)
                    if if_not_exists && is_duplicate(&error, AlreadyExistsTarget::Database) => {}
                result => {
                    result?;
                }
            },
            Ddl::DropDatabase {
                name,
                if_exists,
                force,
            } => {
                self.catalog
                    .drop_database(&name, if_exists, force, head_prefix)
                    .await?;
            }
            Ddl::CreateTable(definition) => {
                let database = self
                    .resolve_database(&definition.name, current_database)
                    .await?;
                self.create_table(database, definition).await?;
            }
            Ddl::DropTable { name, if_exists } => {
                if let Some(table) = self
                    .resolve_table(&name, current_database, if_exists)
                    .await?
                {
                    let result = self.drop_table(&table).await;
                    match result {
                        Err(error) if if_exists && error.kind() == &ErrorKind::TableNotFound => {}
                        result => result?,
                    }
                }
            }
            Ddl::TruncateTable { name, if_exists } => {
                let table = self
                    .resolve_table(&name, current_database, if_exists)
                    .await?;
                return Ok(DdlOutcome::TruncateTarget(table.map(|meta| meta.id)));
            }
            Ddl::CreateView(definition) => {
                let validator = self.view_validator.ok_or_else(|| {
                    Error::unsupported(
                        "CREATE VIEW needs a query engine to validate the definition",
                    )
                })?;
                let database = self
                    .resolve_database(&definition.name, current_database)
                    .await?;
                let view = ferrolap_catalog::StoredView {
                    name: definition.name.table,
                    columns: definition.columns,
                    query: definition.query,
                };
                self.catalog
                    .create_view(
                        database.id,
                        view,
                        definition.or_replace,
                        definition.if_not_exists,
                        validator,
                    )
                    .await?;
            }
            Ddl::AlterTableAddColumn {
                name,
                if_not_exists,
                column,
            } => {
                // Views are process-local; refuse ALTER on a view name.
                let database = self.resolve_database(&name, current_database).await?;
                if self
                    .catalog
                    .view_by_name(database.id, &name.table)
                    .await?
                    .is_some()
                {
                    return Err(Error::unsupported(
                        "ALTER TABLE ADD/DROP COLUMN on a view is not supported",
                    ));
                }
                let Some(table) = self.catalog.table_by_name(database.id, &name.table).await?
                else {
                    return Err(Error::new(
                        ErrorKind::TableNotFound,
                        format!("table '{}' not found", name.table),
                    ));
                };
                self.catalog
                    .alter_table_add_column(table.id, &table, column, if_not_exists)
                    .await?;
            }
            Ddl::AlterTableDropColumn {
                name,
                if_exists,
                column,
            } => {
                let database = self.resolve_database(&name, current_database).await?;
                if self
                    .catalog
                    .view_by_name(database.id, &name.table)
                    .await?
                    .is_some()
                {
                    return Err(Error::unsupported(
                        "ALTER TABLE ADD/DROP COLUMN on a view is not supported",
                    ));
                }
                let Some(table) = self.catalog.table_by_name(database.id, &name.table).await?
                else {
                    return Err(Error::new(
                        ErrorKind::TableNotFound,
                        format!("table '{}' not found", name.table),
                    ));
                };
                self.catalog
                    .alter_table_drop_column(table.id, &table, &column, if_exists)
                    .await?;
            }
            Ddl::AdminCompactTable { .. } => {
                return Err(Error::internal(
                    "ADMIN COMPACT TABLE must be executed by the session engine",
                ));
            }
            Ddl::CreateSecret { .. } | Ddl::DropSecret { .. } => {
                return Err(Error::internal(
                    "CREATE/DROP SECRET must be executed by the session engine",
                ));
            }
            Ddl::CreateExternalCatalog {
                name,
                if_not_exists,
                kind,
                properties,
            } => match self
                .catalog
                .create_external_catalog(&name, kind, properties)
                .await
            {
                Err(error)
                    if if_not_exists && is_duplicate(&error, AlreadyExistsTarget::Database) => {}
                result => {
                    result?;
                }
            },
            Ddl::DropExternalCatalog { name, if_exists } => {
                self.catalog.drop_external_catalog(&name, if_exists).await?;
            }
            Ddl::DropView { name, if_exists } => {
                let database = match self.resolve_database(&name, current_database).await {
                    Err(error)
                        if if_exists
                            && (name.database.is_some() || current_database.is_some())
                            && error.kind() == &ErrorKind::DatabaseNotFound =>
                    {
                        return Ok(DdlOutcome::Complete);
                    }
                    result => result?,
                };
                self.catalog
                    .drop_view(database.id, &name.table, if_exists)
                    .await?;
            }
        }
        Ok(DdlOutcome::Complete)
    }

    async fn create_table(
        &self,
        database: DatabaseMeta,
        definition: TableDefinition,
    ) -> Result<()> {
        if self
            .catalog
            .view_by_name(database.id, &definition.name.table)
            .await?
            .is_some()
        {
            return Err(Error::already_exists(
                AlreadyExistsTarget::Table,
                format!("view '{}' already exists", definition.name.table),
            ));
        }
        if definition.if_not_exists
            && self
                .catalog
                .table_by_name(database.id, &definition.name.table)
                .await?
                .is_some()
        {
            return Ok(());
        }
        let mut retries_left = 3;
        loop {
            let id = self.catalog.allocate_table_id().await?;
            let meta = definition.clone().into_meta(database.id, id);
            let head = self.format.create(&meta, self.objects.clone()).await?;
            let extras = initial_head_extras(id, &head)?;
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|error| Error::internal(format!("invalid create time: {error}")))?;
            let now_ms = u64::try_from(now.as_millis())
                .map_err(|_| Error::internal("create time exceeds u64 milliseconds"))?;
            let result = match check_create_age(&head, now_ms, self.create_max_age) {
                Ok(()) => self.catalog.create_table(database.id, meta, extras).await,
                Err(error) => Err(error),
            };
            match result {
                Err(error)
                    if definition.if_not_exists
                        && is_duplicate(&error, AlreadyExistsTarget::Table) =>
                {
                    return Ok(());
                }
                Err(error)
                    if retries_left > 0
                        && error.kind() == &ErrorKind::Conflict
                        && error.retryable() =>
                {
                    retries_left -= 1;
                }
                result => return result,
            }
        }
    }

    async fn resolve_database(
        &self,
        name: &TableName,
        current: Option<&str>,
    ) -> Result<DatabaseMeta> {
        let database = name
            .database
            .as_deref()
            .or(current)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
        self.catalog
            .database_by_name(database)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::DatabaseNotFound,
                    format!("database '{database}' not found"),
                )
            })
    }

    async fn resolve_table(
        &self,
        name: &TableName,
        current: Option<&str>,
        if_exists: bool,
    ) -> Result<Option<TableMeta>> {
        let database = match self.resolve_database(name, current).await {
            Err(error)
                if if_exists
                    && (name.database.is_some() || current.is_some())
                    && error.kind() == &ErrorKind::DatabaseNotFound =>
            {
                return Ok(None);
            }
            result => result?,
        };
        let table = self.catalog.table_by_name(database.id, &name.table).await?;
        if table.is_none() && !if_exists {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("table '{}' not found", name.table),
            ));
        }
        Ok(table)
    }

    async fn drop_table(&self, table: &TableMeta) -> Result<()> {
        let raw = self
            .metadata
            .get(table_head_key(table.id).as_slice(), ReadOptions::default())
            .await
            .map_err(|error| {
                Error::internal(format!("could not read table head for DROP: {error}"))
            })?;
        let Some(raw) = raw else {
            if self.catalog.get_table(table.id).await?.is_none() {
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    format!("table '{}' not found", table.name),
                ));
            }
            return Err(Error::internal("missing table head for DROP"));
        };
        self.catalog
            .drop_table(table.db_id, table.id, &head_prefix(&raw)?)
            .await
    }
}

fn head_prefix(raw: &[u8]) -> Result<String> {
    prefix_from_snapshot_path(&decode_table_head(raw)?.snapshot_path)
}

fn is_duplicate(error: &Error, target: AlreadyExistsTarget) -> bool {
    error.kind() == &ErrorKind::AlreadyExists(target)
}
