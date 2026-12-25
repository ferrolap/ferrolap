use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::{
    AlreadyExistsTarget, DbId, Error, ErrorKind, ExternalCatalogId, Result, TableId,
};

use crate::{
    AddColumnDefinition, BatchOutcome, BucketScheme, ColumnMeta, ColumnPosition, CommitExtras,
    DatabaseMeta, DatabaseState, ExternalCatalogKind, ExternalCatalogMeta, IdSequence, KeyRange,
    MetaError, MetaKey, MetaOp, MetaStore, MetaWrite, ReadOptions, SchemaHistory, StoredView,
    TableDropMarker, TableMeta, database_key, database_name_key, decode_database_meta,
    decode_external_catalog_meta, decode_external_catalog_name, decode_schema_history,
    decode_table_meta, drop_table_key, encode_database_meta, encode_external_catalog_meta,
    encode_external_catalog_name, encode_schema_history, encode_table_meta, external_catalog_key,
    external_catalog_name_key, is_reserved_catalog_name, orphan_table_key, schema_history_key,
    table_head_key, table_key, table_name_key,
};
use ferrolap_common::ColumnId;

use crate::catalog_record::{
    decode_database_name, decode_table_name, encode_database_drop, encode_database_name,
    encode_table_drop, encode_table_name, storage_prefix_table_id,
};

/// Decodes the storage prefix from an opaque table head.
pub type HeadPrefix = for<'a> fn(&'a [u8]) -> Result<String>;

/// Database and table DDL and lookup through the metadata store.
#[async_trait]
pub trait CatalogStore: Send + Sync {
    /// Creates a Normal database and atomically reserves its name.
    async fn create_database(&self, name: &str) -> Result<DbId>;

    /// Looks up a database by its case-sensitive name.
    async fn database_by_name(&self, name: &str) -> Result<Option<DatabaseMeta>>;

    /// Lists databases in the Normal state.
    async fn list_databases(&self) -> Result<Vec<DatabaseMeta>>;

    /// Lists visible tables in a Normal database.
    async fn list_tables(&self, db: DbId) -> Result<Vec<TableMeta>>;

    /// Drops a database, cascading through its tables only when forced.
    ///
    /// The supplied decoder extracts the storage prefix from the current head.
    async fn drop_database(
        &self,
        name: &str,
        if_exists: bool,
        force: bool,
        head_prefix: HeadPrefix,
    ) -> Result<()>;

    /// Finishes a database drop by ID after an interrupted cascade.
    async fn finish_drop_database(&self, db: DbId, head_prefix: HeadPrefix) -> Result<()>;

    /// Reads database metadata by ID, including databases in the Dropping state.
    async fn get_database(&self, db: DbId) -> Result<Option<DatabaseMeta>>;

    /// Allocates a new table ID without reserving a name. Unused IDs are discarded.
    async fn allocate_table_id(&self) -> Result<TableId>;

    /// Atomically adds the table record, name index and opaque initial table head.
    ///
    /// The batch checks the Normal database's raw bytes, orphan marker and name
    /// in that order, followed by the head's expectations. The head must contain
    /// exactly one Put, and every head operation must address this table's head.
    /// A tombstoned ID produces a retryable conflict and must be discarded.
    async fn create_table(&self, db: DbId, meta: TableMeta, head: CommitExtras) -> Result<()>;

    /// Atomically releases the table name, removes metadata and the opaque head,
    /// and records the drop for GC. The caller supplies the actual object prefix
    /// from the current head's snapshot path. Its table ID must match `table`.
    /// Its database ID identifies the original object location.
    /// An invalid prefix or a missing or unreadable head for an existing table
    /// returns `Internal`.
    /// A missing table or a table in another database returns `TableNotFound`.
    async fn drop_table(&self, db: DbId, table: TableId, storage_prefix: &str) -> Result<()>;

    /// Reads table metadata by ID.
    async fn get_table(&self, table: TableId) -> Result<Option<TableMeta>>;

    /// Looks up a table by its normalized name within a database.
    async fn table_by_name(&self, db: DbId, name: &str) -> Result<Option<TableMeta>>;

    /// Atomically applies ADD COLUMN: writes historical schema and updates `c/tb`.
    ///
    /// Uses the expected old `TableMeta` bytes for conditional update. Same-table
    /// schema changes are serialized through the catalog name claim.
    async fn alter_table_add_column(
        &self,
        table: TableId,
        expected: &TableMeta,
        column: AddColumnDefinition,
        if_not_exists: bool,
    ) -> Result<TableMeta>;

    /// Atomically applies DROP COLUMN: writes historical schema and updates `c/tb`.
    async fn alter_table_drop_column(
        &self,
        table: TableId,
        expected: &TableMeta,
        column_name: &str,
        if_exists: bool,
    ) -> Result<TableMeta>;

    /// Reads a historical schema for Compaction and ColumnId allocation.
    async fn get_schema_history(
        &self,
        table: TableId,
        schema_version: u32,
    ) -> Result<Option<SchemaHistory>> {
        let _ = (table, schema_version);
        Ok(None)
    }

    /// Creates a process-local in-memory view. The default implementation is unsupported.
    ///
    /// Name conflicts and IF NOT EXISTS are settled first. Only a definition that
    /// would be published is passed to `validator`, and validation and publication
    /// form one step with respect to other view, table and database DDL.
    async fn create_view(
        &self,
        _db: DbId,
        _view: StoredView,
        _or_replace: bool,
        _if_not_exists: bool,
        _validator: &dyn ViewValidator,
    ) -> Result<()> {
        Err(Error::unsupported(
            "CREATE VIEW is not implemented by this catalog",
        ))
    }

    /// Drops a process-local in-memory view. The default implementation is unsupported
    /// unless `if_exists` makes a missing view a no-op.
    async fn drop_view(&self, _db: DbId, name: &str, if_exists: bool) -> Result<()> {
        if if_exists {
            Ok(())
        } else {
            Err(Error::new(
                ErrorKind::TableNotFound,
                format!("view '{name}' not found"),
            ))
        }
    }

    /// Looks up a process-local in-memory view. The default implementation returns none.
    async fn view_by_name(&self, _db: DbId, _name: &str) -> Result<Option<StoredView>> {
        Ok(None)
    }

    /// Lists process-local in-memory views in a database. The default implementation
    /// returns no views, so existing catalogs stay compatible.
    async fn list_views(&self, _db: DbId) -> Result<Vec<StoredView>> {
        Ok(Vec::new())
    }

    /// Creates an external catalog and reserves its name.
    async fn create_external_catalog(
        &self,
        name: &str,
        kind: ExternalCatalogKind,
        properties: std::collections::BTreeMap<String, String>,
    ) -> Result<ExternalCatalogId>;

    /// Drops an external catalog by name.
    async fn drop_external_catalog(&self, name: &str, if_exists: bool) -> Result<()>;

    /// Looks up an external catalog by name.
    async fn get_external_catalog(&self, name: &str) -> Result<Option<ExternalCatalogMeta>>;

    /// Lists all external catalogs.
    async fn list_external_catalogs(&self) -> Result<Vec<ExternalCatalogMeta>>;
}

/// Checks a view definition before the catalog publishes it.
///
/// The catalog calls this while it holds its name claim, so implementations
/// may read the catalog (tables, views, databases) but must not run DDL.
#[async_trait]
pub trait ViewValidator: Send + Sync {
    /// Validates `view` as it would be seen once published in `database`.
    async fn validate(&self, database: &DatabaseMeta, view: &StoredView) -> Result<()>;
}

/// DROP 表元数据批次生效后的回调。
type OnTableDropped = Arc<dyn Fn(TableId) + Send + Sync>;

/// Catalog implementation backed by a shared metadata store.
pub struct MetaCatalogStore<S: MetaStore + ?Sized> {
    store: Arc<S>,
    /// Process-local views that are not persisted to the metadata store.
    views: Mutex<HashMap<(DbId, String), StoredView>>,
    /// Serializes table/view name claims, view validation, table drops and database
    /// drops on this instance, so a table and a view cannot both claim one name, no
    /// view lands in a database that has started dropping, and a view's dependencies
    /// stay put while it is validated. Held across awaits, hence an async mutex.
    /// The claim is per instance; instances sharing one MetaStore do not share it.
    names: futures::lock::Mutex<()>,
    /// DROP 表元数据批次生效后调用，供运维 gauge 撤掉该 `table_id` 的样本。
    on_table_dropped: Mutex<Option<OnTableDropped>>,
}

impl<S: MetaStore + ?Sized> MetaCatalogStore<S> {
    /// Uses the given metadata store for catalog reads and atomic batches.
    pub fn new(store: Arc<S>) -> Self {
        Self {
            store,
            views: Mutex::new(HashMap::new()),
            names: futures::lock::Mutex::new(()),
            on_table_dropped: Mutex::new(None),
        }
    }

    /// 登记 DROP 表成功后的回调。后一次调用覆盖前一次。
    pub fn set_on_table_dropped(&self, hook: Arc<dyn Fn(TableId) + Send + Sync>) {
        *self
            .on_table_dropped
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(hook);
    }

    fn views(&self) -> std::sync::MutexGuard<'_, HashMap<(DbId, String), StoredView>> {
        self.views.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn clear_views(&self, db: DbId) {
        self.views().retain(|(view_db, _), _| *view_db != db);
    }

    async fn read(&self, key: &MetaKey) -> Result<Option<Bytes>> {
        self.store
            .get(key.as_slice(), ReadOptions::default())
            .await
            .map_err(map_meta_error)
    }

    async fn list_values(&self, prefix: &[u8]) -> Result<Vec<Bytes>> {
        let range = KeyRange::prefix(prefix);
        let mut cursor = None;
        let mut values = Vec::new();
        loop {
            let page = self
                .store
                .list(range.clone(), 256, cursor, ReadOptions::default())
                .await
                .map_err(map_meta_error)?;
            values.extend(page.pairs.into_iter().map(|(_, value)| value));
            cursor = page.next;
            if cursor.is_none() {
                return Ok(values);
            }
        }
    }

    async fn has_indexed_tables(&self, db: DbId) -> Result<bool> {
        let page = self
            .store
            .list(
                KeyRange::prefix(table_name_key(db, "").as_slice()),
                1,
                None,
                ReadOptions::default(),
            )
            .await
            .map_err(map_meta_error)?;
        Ok(!page.pairs.is_empty())
    }

    async fn indexed_tables(&self, db: DbId) -> Result<Vec<TableMeta>> {
        let mut tables = Vec::new();
        for raw in self.list_values(table_name_key(db, "").as_slice()).await? {
            if let Some(table) = self.get_table(decode_table_name(&raw)?).await? {
                tables.push(table);
            }
        }
        Ok(tables)
    }

    async fn apply_database_drop_batch(&self, ops: Vec<MetaOp>) -> Result<()> {
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(()),
            BatchOutcome::Conflict { .. } => {
                Err(Error::conflict("database changed during drop").with_retryable(true))
            }
        }
    }

    async fn table_creation_database_ops(
        &self,
        db: DbId,
        key: &MetaKey,
    ) -> Result<(MetaOp, MetaOp)> {
        if let Some(raw) = self.read(key).await? {
            let mut meta = decode_database_meta(&raw)?;
            if meta.state == DatabaseState::Normal {
                meta.table_epoch = meta
                    .table_epoch
                    .checked_add(1)
                    .ok_or_else(|| Error::internal("database table epoch overflow"))?;
                return Ok((
                    MetaOp::Expect {
                        key: key.clone(),
                        expected: Some(raw),
                    },
                    MetaOp::Put {
                        key: key.clone(),
                        value: encode_database_meta(&meta)?.into(),
                    },
                ));
            }
        }
        Err(Error::new(
            ErrorKind::DatabaseNotFound,
            format!("database {} is unavailable for table creation", db.0),
        ))
    }

    async fn allocate_id(&self, sequence: IdSequence) -> Result<u64> {
        let ids = self
            .store
            .next_id(sequence, 1)
            .await
            .map_err(map_meta_error)?;
        Ok(ids.start)
    }
}

#[async_trait]
impl<S: MetaStore + ?Sized> CatalogStore for MetaCatalogStore<S> {
    async fn create_database(&self, name: &str) -> Result<DbId> {
        let id = DbId(self.allocate_id(IdSequence::Db).await?);
        let name_key = database_name_key(name);
        let value = Bytes::from(encode_database_meta(&DatabaseMeta::new(id, name))?);
        let ops = vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: None,
            },
            MetaOp::Put {
                key: database_key(id),
                value,
            },
            MetaOp::Put {
                key: name_key.clone(),
                value: Bytes::from(encode_database_name(id)?),
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(id),
            BatchOutcome::Conflict { key, .. } if key == name_key => Err(Error::already_exists(
                AlreadyExistsTarget::Database,
                format!("database '{name}' already exists"),
            )),
            BatchOutcome::Conflict { .. } => {
                Err(Error::internal("unexpected database precondition"))
            }
        }
    }

    async fn database_by_name(&self, name: &str) -> Result<Option<DatabaseMeta>> {
        match self.read(&database_name_key(name)).await? {
            Some(raw) => Ok(self
                .get_database(decode_database_name(&raw)?)
                .await?
                .filter(|db| db.state == DatabaseState::Normal)),
            None => Ok(None),
        }
    }

    async fn list_databases(&self) -> Result<Vec<DatabaseMeta>> {
        self.list_values(b"c/db/")
            .await?
            .into_iter()
            .map(|raw| decode_database_meta(&raw))
            .filter(|meta| !matches!(meta, Ok(db) if db.state == DatabaseState::Dropping))
            .collect()
    }

    async fn list_tables(&self, db: DbId) -> Result<Vec<TableMeta>> {
        if !matches!(self.get_database(db).await?, Some(meta) if meta.state == DatabaseState::Normal)
        {
            return Ok(Vec::new());
        }
        self.indexed_tables(db).await
    }

    async fn drop_database(
        &self,
        name: &str,
        if_exists: bool,
        force: bool,
        head_prefix: HeadPrefix,
    ) -> Result<()> {
        let missing = || {
            if if_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorKind::DatabaseNotFound,
                    format!("database '{name}' not found"),
                ))
            }
        };
        let name_key = database_name_key(name);
        let names = self.names.lock().await;
        let Some(mut name_raw) = self.read(&name_key).await? else {
            return missing();
        };
        let id = decode_database_name(&name_raw)?;
        let db_key = database_key(id);
        loop {
            let Some(db_raw) = self.read(&db_key).await? else {
                return missing();
            };
            let mut db = decode_database_meta(&db_raw)?;
            if db.state != DatabaseState::Normal {
                return missing();
            }
            // CREATE TABLE changes these database bytes atomically with publishing the table.
            if !force && self.has_indexed_tables(id).await? {
                return Err(Error::internal(format!(
                    "database '{name}' is not empty; drop the tables first or use FORCE"
                )));
            }
            db.state = DatabaseState::Dropping;
            let ops = vec![
                MetaOp::Expect {
                    key: db_key.clone(),
                    expected: Some(db_raw),
                },
                MetaOp::Expect {
                    key: name_key.clone(),
                    expected: Some(name_raw),
                },
                MetaOp::Delete {
                    key: name_key.clone(),
                },
                MetaOp::Put {
                    key: db_key.clone(),
                    value: encode_database_meta(&db)?.into(),
                },
                MetaOp::Put {
                    key: drop_database_key(id),
                    value: encode_database_drop(unix_millis()?)?.into(),
                },
            ];
            match self.apply_database_drop_batch(ops).await {
                Ok(()) => break,
                Err(error) if error.kind() == &ErrorKind::Conflict => {
                    let Some(current) = self.read(&name_key).await? else {
                        return missing();
                    };
                    if decode_database_name(&current)? != id {
                        return missing();
                    }
                    name_raw = current;
                }
                Err(error) => return Err(error),
            }
        }
        drop(names);
        self.finish_drop_database(id, head_prefix).await
    }

    async fn finish_drop_database(&self, db: DbId, head_prefix: HeadPrefix) -> Result<()> {
        let key = database_key(db);
        let Some(raw) = self.read(&key).await? else {
            return Ok(());
        };
        if decode_database_meta(&raw)?.state != DatabaseState::Dropping {
            return Err(Error::conflict("database is not in the Dropping state"));
        }
        self.clear_views(db);
        for table in self.indexed_tables(db).await? {
            let result = async {
                let head = self
                    .read(&table_head_key(table.id))
                    .await?
                    .ok_or_else(|| Error::internal("missing table head for DROP"))?;
                self.drop_table(db, table.id, &head_prefix(&head)?).await
            }
            .await;
            if let Err(error) = result
                && self.get_table(table.id).await?.is_some()
            {
                return Err(error);
            }
        }
        let result = self
            .apply_database_drop_batch(vec![
                MetaOp::Expect {
                    key: key.clone(),
                    expected: Some(raw),
                },
                MetaOp::Delete { key },
                MetaOp::Delete {
                    key: drop_database_key(db),
                },
            ])
            .await;
        match result {
            Err(error)
                if error.kind() == &ErrorKind::Conflict
                    && self.get_database(db).await?.is_none() =>
            {
                Ok(())
            }
            result => result,
        }
    }

    async fn get_database(&self, db: DbId) -> Result<Option<DatabaseMeta>> {
        self.read(&database_key(db))
            .await?
            .map(|raw| decode_database_meta(&raw))
            .transpose()
    }

    async fn allocate_table_id(&self) -> Result<TableId> {
        self.allocate_id(IdSequence::Table).await.map(TableId)
    }

    async fn create_table(&self, db: DbId, meta: TableMeta, head: CommitExtras) -> Result<()> {
        if meta.db_id != db {
            return Err(Error::internal("table metadata database ID does not match"));
        }
        let head_key = table_head_key(meta.id);
        let [MetaWrite::Put { key, value }] = head.writes.as_slice() else {
            return Err(Error::internal("initial head must contain exactly one Put"));
        };
        if key != &head_key || head.expects.iter().any(|expect| expect.key != head_key) {
            return Err(Error::internal(
                "initial head operations address the wrong key",
            ));
        }

        // Hold the name claim until the table record is committed (or rejected).
        let _names = self.names.lock().await;
        if self
            .views()
            .contains_key(&(db, normalize_table_name(&meta.name).to_owned()))
        {
            return Err(Error::already_exists(
                AlreadyExistsTarget::Table,
                format!("view '{}' already exists", meta.name),
            ));
        }
        let db_key = database_key(db);
        let (db_expect, db_put) = self.table_creation_database_ops(db, &db_key).await?;
        let orphan_key = orphan_table_key(meta.id);
        let name_key = table_name_key(db, normalize_table_name(&meta.name));
        let mut ops = vec![
            db_expect,
            MetaOp::Expect {
                key: orphan_key.clone(),
                expected: None,
            },
            MetaOp::Expect {
                key: name_key.clone(),
                expected: None,
            },
        ];
        ops.extend(head.expects.into_iter().map(|expect| MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        }));
        ops.extend([
            MetaOp::Put {
                key: table_key(meta.id),
                value: Bytes::from(encode_table_meta(&meta)?),
            },
            MetaOp::Put {
                key: name_key.clone(),
                value: Bytes::from(encode_table_name(meta.id)?),
            },
            MetaOp::Put {
                key: key.clone(),
                value: value.clone(),
            },
            db_put,
        ]);

        let mut retried = false;
        loop {
            match self
                .store
                .write_batch(ops.clone())
                .await
                .map_err(map_meta_error)?
            {
                BatchOutcome::Applied { .. } => return Ok(()),
                BatchOutcome::Conflict { key, .. } if key == db_key => {
                    let (db_expect, db_put) = self.table_creation_database_ops(db, &db_key).await?;
                    if retried {
                        return Err(Error::conflict(format!(
                            "database {} changed again during table creation",
                            db.0
                        )));
                    }
                    retried = true;
                    ops[0] = db_expect;
                    *ops.last_mut().expect("database Put ends the batch") = db_put;
                }
                BatchOutcome::Conflict { key, .. } if key == orphan_key => {
                    return Err(Error::conflict(format!(
                        "OrphanTombstoned: table ID {}",
                        meta.id.0
                    ))
                    .with_retryable(true));
                }
                BatchOutcome::Conflict { key, .. } if key == name_key => {
                    return Err(Error::already_exists(
                        AlreadyExistsTarget::Table,
                        format!("table '{}' already exists", meta.name),
                    ));
                }
                BatchOutcome::Conflict { key, .. } if key == head_key => {
                    return Err(Error::internal("initial table head precondition failed"));
                }
                BatchOutcome::Conflict { .. } => {
                    return Err(Error::internal("unexpected table precondition"));
                }
            }
        }
    }

    async fn drop_table(&self, db: DbId, table: TableId, storage_prefix: &str) -> Result<()> {
        if storage_prefix_table_id(storage_prefix)? != table {
            return Err(Error::internal(
                "table storage prefix ID does not match the table",
            ));
        }
        // A view being validated must not lose a dependency before it is published.
        let _names = self.names.lock().await;
        let table_key = table_key(table);
        let not_found = || {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table {} not found in database {}", table.0, db.0),
            )
        };
        let table_raw = self.read(&table_key).await?.ok_or_else(not_found)?;
        let meta = decode_table_meta(&table_raw)?;
        if meta.db_id != db {
            return Err(not_found());
        }
        if meta.id != table {
            return Err(Error::internal("table metadata ID does not match its key"));
        }

        let conflict = || Error::conflict(format!("table {} changed during drop", table.0));
        let name_key = table_name_key(db, normalize_table_name(&meta.name));
        let name_raw = self.read(&name_key).await?.ok_or_else(conflict)?;
        if decode_table_name(&name_raw)? != table {
            return Err(conflict());
        }

        let head_key = table_head_key(table);
        let head_raw = self
            .store
            .get(head_key.as_slice(), ReadOptions::default())
            .await
            .map_err(|err| Error::internal(format!("could not read table head for DROP: {err}")))?
            .ok_or_else(|| Error::internal("missing table head for DROP"))?;
        let dropped_ms = unix_millis()?;
        let ops = vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: Some(name_raw),
            },
            MetaOp::Expect {
                key: table_key.clone(),
                expected: Some(table_raw),
            },
            MetaOp::Expect {
                key: head_key.clone(),
                expected: Some(head_raw),
            },
            MetaOp::Delete { key: name_key },
            MetaOp::Delete { key: table_key },
            MetaOp::Delete { key: head_key },
            MetaOp::Put {
                key: drop_table_key(table),
                value: Bytes::from(encode_table_drop(&TableDropMarker::new(
                    db,
                    dropped_ms,
                    storage_prefix,
                ))?),
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => {
                if let Some(hook) = self
                    .on_table_dropped
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .clone()
                {
                    hook(table);
                }
                Ok(())
            }
            BatchOutcome::Conflict { .. } => Err(conflict()),
        }
    }

    async fn get_table(&self, table: TableId) -> Result<Option<TableMeta>> {
        self.read(&table_key(table))
            .await?
            .map(|raw| decode_table_meta(&raw))
            .transpose()
    }

    async fn table_by_name(&self, db: DbId, name: &str) -> Result<Option<TableMeta>> {
        if !matches!(self.get_database(db).await?, Some(meta) if meta.state == DatabaseState::Normal)
        {
            return Ok(None);
        }
        match self
            .read(&table_name_key(db, normalize_table_name(name)))
            .await?
        {
            Some(raw) => self.get_table(decode_table_name(&raw)?).await,
            None => Ok(None),
        }
    }

    async fn create_view(
        &self,
        db: DbId,
        view: StoredView,
        or_replace: bool,
        if_not_exists: bool,
        validator: &dyn ViewValidator,
    ) -> Result<()> {
        let _names = self.names.lock().await;
        let database = match self.get_database(db).await? {
            Some(meta) if meta.state == DatabaseState::Normal => meta,
            _ => {
                return Err(Error::new(
                    ErrorKind::DatabaseNotFound,
                    format!("database {} is unavailable for view creation", db.0),
                ));
            }
        };
        if self.table_by_name(db, &view.name).await?.is_some() {
            return Err(Error::already_exists(
                AlreadyExistsTarget::Table,
                format!("table '{}' already exists", view.name),
            ));
        }
        let key = (db, normalize_table_name(&view.name).to_owned());
        if let Some(existing) = self.views().get(&key) {
            if if_not_exists {
                return Ok(());
            }
            if !or_replace {
                return Err(Error::already_exists(
                    AlreadyExistsTarget::Table,
                    format!("view '{}' already exists", existing.name),
                ));
            }
        }
        // Still under the name claim: no other view, table or database DDL on this
        // catalog can change what the validator sees before the definition lands.
        validator.validate(&database, &view).await?;
        self.views().insert(key, view);
        Ok(())
    }

    async fn drop_view(&self, db: DbId, name: &str, if_exists: bool) -> Result<()> {
        let _names = self.names.lock().await;
        if self.table_by_name(db, name).await?.is_some() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("'{name}' is not a view"),
            ));
        }
        if self
            .views()
            .remove(&(db, normalize_table_name(name).to_owned()))
            .is_none()
            && !if_exists
        {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("view '{name}' not found"),
            ));
        }
        Ok(())
    }

    async fn view_by_name(&self, db: DbId, name: &str) -> Result<Option<StoredView>> {
        if !matches!(self.get_database(db).await?, Some(meta) if meta.state == DatabaseState::Normal)
        {
            return Ok(None);
        }
        Ok(self
            .views()
            .get(&(db, normalize_table_name(name).to_owned()))
            .cloned())
    }

    async fn list_views(&self, db: DbId) -> Result<Vec<StoredView>> {
        if !matches!(self.get_database(db).await?, Some(meta) if meta.state == DatabaseState::Normal)
        {
            return Ok(Vec::new());
        }
        let mut views: Vec<StoredView> = self
            .views()
            .iter()
            .filter(|((view_db, _), _)| *view_db == db)
            .map(|(_, view)| view.clone())
            .collect();
        // ASCII case-insensitive name order, stable for names that differ only by case.
        views.sort_by_key(|view| view.name.to_ascii_lowercase());
        Ok(views)
    }

    async fn alter_table_add_column(
        &self,
        table: TableId,
        expected: &TableMeta,
        column: AddColumnDefinition,
        if_not_exists: bool,
    ) -> Result<TableMeta> {
        let _names = self.names.lock().await;
        self.alter_table_add_column_locked(table, expected, column, if_not_exists)
            .await
    }

    async fn alter_table_drop_column(
        &self,
        table: TableId,
        expected: &TableMeta,
        column_name: &str,
        if_exists: bool,
    ) -> Result<TableMeta> {
        let _names = self.names.lock().await;
        self.alter_table_drop_column_locked(table, expected, column_name, if_exists)
            .await
    }

    async fn get_schema_history(
        &self,
        table: TableId,
        schema_version: u32,
    ) -> Result<Option<SchemaHistory>> {
        self.read(&schema_history_key(table, schema_version))
            .await?
            .map(|raw| decode_schema_history(&raw))
            .transpose()
    }

    async fn create_external_catalog(
        &self,
        name: &str,
        kind: ExternalCatalogKind,
        properties: std::collections::BTreeMap<String, String>,
    ) -> Result<ExternalCatalogId> {
        if is_reserved_catalog_name(name) {
            return Err(Error::invalid_argument(format!(
                "external catalog name '{name}' conflicts with a built-in catalog"
            )));
        }
        crate::validate_external_catalog_properties(kind, &properties)?;
        let id = ExternalCatalogId(self.allocate_id(IdSequence::ExternalCatalog).await?);
        let created_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let meta = ExternalCatalogMeta::new(id, name, kind, properties, created_ms);
        let name_key = external_catalog_name_key(name);
        let ops = vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: None,
            },
            MetaOp::Put {
                key: external_catalog_key(id),
                value: Bytes::from(encode_external_catalog_meta(&meta)?),
            },
            MetaOp::Put {
                key: name_key.clone(),
                value: Bytes::from(encode_external_catalog_name(id)?),
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(id),
            BatchOutcome::Conflict { key, .. } if key == name_key => Err(Error::already_exists(
                AlreadyExistsTarget::Database,
                format!("external catalog '{name}' already exists"),
            )),
            BatchOutcome::Conflict { .. } => {
                Err(Error::internal("unexpected external catalog precondition"))
            }
        }
    }

    async fn drop_external_catalog(&self, name: &str, if_exists: bool) -> Result<()> {
        let name_key = external_catalog_name_key(name);
        let Some(raw) = self.read(&name_key).await? else {
            return if if_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorKind::DatabaseNotFound,
                    format!("external catalog '{name}' not found"),
                ))
            };
        };
        let id = decode_external_catalog_name(&raw)?;
        let id_key = external_catalog_key(id);
        let Some(meta_raw) = self.read(&id_key).await? else {
            return Err(Error::internal(format!(
                "external catalog '{name}' name index is missing metadata"
            )));
        };
        let ops = vec![
            MetaOp::Expect {
                key: name_key.clone(),
                expected: Some(raw),
            },
            MetaOp::Expect {
                key: id_key.clone(),
                expected: Some(meta_raw),
            },
            MetaOp::Delete {
                key: name_key.clone(),
            },
            MetaOp::Delete { key: id_key },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(()),
            BatchOutcome::Conflict { .. } => {
                Err(Error::conflict("external catalog changed during DROP").with_retryable(true))
            }
        }
    }

    async fn get_external_catalog(&self, name: &str) -> Result<Option<ExternalCatalogMeta>> {
        match self.read(&external_catalog_name_key(name)).await? {
            Some(raw) => {
                let id = decode_external_catalog_name(&raw)?;
                self.read(&external_catalog_key(id))
                    .await?
                    .map(|bytes| decode_external_catalog_meta(&bytes))
                    .transpose()
            }
            None => Ok(None),
        }
    }

    async fn list_external_catalogs(&self) -> Result<Vec<ExternalCatalogMeta>> {
        self.list_values(b"c/ecat/")
            .await?
            .into_iter()
            .map(|raw| decode_external_catalog_meta(&raw))
            .collect()
    }
}

impl<S: MetaStore + ?Sized> MetaCatalogStore<S> {
    async fn alter_table_add_column_locked(
        &self,
        table: TableId,
        expected: &TableMeta,
        column: AddColumnDefinition,
        if_not_exists: bool,
    ) -> Result<TableMeta> {
        let key = table_key(table);
        let Some(raw) = self.read(&key).await? else {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("table {} not found", table.0),
            ));
        };
        let current = decode_table_meta(&raw)?;
        if current != *expected {
            return Err(Error::conflict("table schema changed during ALTER").with_retryable(true));
        }
        if column_name_exists(&current, &column.name) {
            if if_not_exists {
                return Ok(current);
            }
            return Err(Error::invalid_argument(format!(
                "duplicate column '{}'",
                column.name
            )));
        }
        if !column.nullable {
            return Err(Error::unsupported(
                "ADD COLUMN NOT NULL is not supported; new columns must be nullable",
            ));
        }
        let max_id = self.max_allocated_column_id(&current).await?;
        let new_id = ColumnId(
            max_id
                .checked_add(1)
                .ok_or_else(|| Error::internal("column id overflow"))?,
        );
        let position = column.position.clone();
        let new_column = ColumnMeta {
            id: new_id,
            name: column.name,
            logical_type: column.logical_type,
            nullable: true,
            comment: column.comment,
        };
        let mut updated = current.clone();
        insert_column(&mut updated.columns, new_column, &position)?;
        updated.schema_version = current
            .schema_version
            .checked_add(1)
            .ok_or_else(|| Error::internal("schema_version overflow"))?;
        self.commit_schema_change(&key, &raw, &current, &updated)
            .await?;
        Ok(updated)
    }

    async fn alter_table_drop_column_locked(
        &self,
        table: TableId,
        expected: &TableMeta,
        column_name: &str,
        if_exists: bool,
    ) -> Result<TableMeta> {
        let key = table_key(table);
        let Some(raw) = self.read(&key).await? else {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("table {} not found", table.0),
            ));
        };
        let current = decode_table_meta(&raw)?;
        if current != *expected {
            return Err(Error::conflict("table schema changed during ALTER").with_retryable(true));
        }
        let Some(index) = find_column_index(&current, column_name) else {
            if if_exists {
                return Ok(current);
            }
            return Err(Error::new(
                ErrorKind::ColumnNotFound,
                format!("column '{column_name}' not found"),
            ));
        };
        let column_id = current.columns[index].id;
        let is_clustering = current.clustering_key.contains(&column_id);
        let is_hash = matches!(
            &current.bucket_scheme,
            BucketScheme::Hash { columns, .. } if columns.contains(&column_id)
        );
        let is_primary = current.primary_key.contains(&column_id);
        if is_clustering || is_hash || is_primary {
            return Err(Error::unsupported(
                "DROP COLUMN cannot remove a clustering key, HASH distribution, or primary key column",
            ));
        }
        if current.columns.len() == 1 {
            return Err(Error::invalid_argument(
                "DROP COLUMN cannot remove the last column of a table",
            ));
        }
        let mut updated = current.clone();
        updated.columns.remove(index);
        updated.schema_version = current
            .schema_version
            .checked_add(1)
            .ok_or_else(|| Error::internal("schema_version overflow"))?;
        self.commit_schema_change(&key, &raw, &current, &updated)
            .await?;
        Ok(updated)
    }

    async fn max_allocated_column_id(&self, table: &TableMeta) -> Result<u64> {
        let mut max_id = table
            .columns
            .iter()
            .map(|column| column.id.0)
            .max()
            .unwrap_or(0);
        for version in 0..table.schema_version {
            if let Some(history) = self.get_schema_history(table.id, version).await? {
                for column in history.columns {
                    max_id = max_id.max(column.id.0);
                }
            }
        }
        Ok(max_id)
    }

    async fn commit_schema_change(
        &self,
        key: &MetaKey,
        expected_raw: &Bytes,
        before: &TableMeta,
        after: &TableMeta,
    ) -> Result<()> {
        let history = SchemaHistory {
            columns: before.columns.clone(),
        };
        let history_key = schema_history_key(before.id, before.schema_version);
        let ops = vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: Some(expected_raw.clone()),
            },
            MetaOp::Expect {
                key: history_key.clone(),
                expected: None,
            },
            MetaOp::Put {
                key: history_key,
                value: Bytes::from(encode_schema_history(&history)?),
            },
            MetaOp::Put {
                key: key.clone(),
                value: Bytes::from(encode_table_meta(after)?),
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(()),
            BatchOutcome::Conflict { .. } => {
                Err(Error::conflict("table schema changed during ALTER").with_retryable(true))
            }
        }
    }
}

fn fold_column_name(name: &str) -> String {
    name.to_uppercase().to_lowercase()
}

fn column_name_exists(table: &TableMeta, name: &str) -> bool {
    let folded = fold_column_name(name);
    table
        .columns
        .iter()
        .any(|column| fold_column_name(&column.name) == folded)
}

fn find_column_index(table: &TableMeta, name: &str) -> Option<usize> {
    let folded = fold_column_name(name);
    table
        .columns
        .iter()
        .position(|column| fold_column_name(&column.name) == folded)
}

fn insert_column(
    columns: &mut Vec<ColumnMeta>,
    column: ColumnMeta,
    position: &ColumnPosition,
) -> Result<()> {
    match position {
        ColumnPosition::End => columns.push(column),
        ColumnPosition::First => columns.insert(0, column),
        ColumnPosition::After(name) => {
            let folded = fold_column_name(name);
            let index = columns
                .iter()
                .position(|existing| fold_column_name(&existing.name) == folded)
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::ColumnNotFound,
                        format!("column '{name}' not found"),
                    )
                })?;
            columns.insert(index + 1, column);
        }
    }
    Ok(())
}

/// Preserves the spelling of a MySQL table name, as required by MVP v5 §6.8
/// (`lower_case_table_names=0`).
pub fn normalize_table_name(name: &str) -> &str {
    name
}

fn unix_millis() -> Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| Error::internal(format!("invalid drop time: {err}")))?;
    u64::try_from(elapsed.as_millis())
        .map_err(|_| Error::internal("drop time exceeds u64 milliseconds"))
}

fn drop_database_key(db: DbId) -> MetaKey {
    MetaKey::new([b"g/dropdb/".as_slice(), &db.0.to_be_bytes()].concat())
}

fn map_meta_error(error: MetaError) -> Error {
    let message = error.to_string();
    match error {
        MetaError::Timeout => Error::new(ErrorKind::Timeout, message).with_retryable(true),
        MetaError::Unavailable => Error::backend_transient(message),
        MetaError::TooLarge { .. } => Error::new(ErrorKind::ResourceExhausted, message),
        MetaError::LeaseNotFound(_) | MetaError::Internal(_) => Error::internal(message),
        // The caller must reread metadata to determine the outcome before replaying.
        MetaError::OutcomeUnknown => Error::internal(message),
        MetaError::Unsupported(_) => Error::unsupported(message),
    }
}

#[cfg(test)]
mod tests {
    use super::map_meta_error;
    use crate::{LeaseId, LimitKind, MetaError};
    use ferrolap_common::ErrorKind;

    #[test]
    fn map_meta_error_preserves_kind_retryability_and_message() {
        let cases = [
            (MetaError::Timeout, ErrorKind::Timeout, true),
            (MetaError::Unavailable, ErrorKind::Internal, true),
            (MetaError::OutcomeUnknown, ErrorKind::Internal, false),
            (
                MetaError::TooLarge {
                    limit: LimitKind::BatchOps,
                    actual: 2,
                },
                ErrorKind::ResourceExhausted,
                false,
            ),
            (
                MetaError::LeaseNotFound(LeaseId(1)),
                ErrorKind::Internal,
                false,
            ),
            (
                MetaError::Unsupported("watch".into()),
                ErrorKind::Unsupported,
                false,
            ),
            (
                MetaError::Internal("invalid metadata".into()),
                ErrorKind::Internal,
                false,
            ),
        ];
        for (error, kind, retryable) in cases {
            let message = error.to_string();
            let mapped = map_meta_error(error);
            assert_eq!(mapped.kind(), &kind, "{message}");
            assert_eq!(mapped.retryable(), retryable, "{message}");
            assert_eq!(mapped.message(), message);
        }
    }
}
