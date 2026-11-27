use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::SessionContext;
use datafusion::sql::planner::object_name_to_table_reference;
use ferrolap_catalog::{KeysType, Orientation, ReadOptions, TableMeta, table_head_key};
use ferrolap_common::{ColumnId, Error, ErrorKind, Result};
use ferrolap_storage_api::{
    ResolvedSnapshot, ScanRequest, SnapshotSet, TableHandle, decode_table_head,
};
use ferrolap_types::{align_batch_to_schema, field_with_logical_type};
use futures::TryStreamExt;

use sqlparser::ast::ObjectName;

use super::{QueryCatalog, query_error};

pub(super) type Schemas = BTreeMap<(String, String), SchemaRef>;

pub(super) async fn bind_tables(
    session: &SessionContext,
    database: Option<&str>,
    source: QueryCatalog<'_>,
    references: BTreeSet<ObjectName>,
) -> Result<(Schemas, SnapshotSet)> {
    let catalog = Arc::new(MemoryCatalogProvider::new());
    session.register_catalog("ferrolap", catalog.clone());
    let mut tables = BTreeMap::new();
    for name in references {
        let reference = object_name_to_table_reference(name, false).map_err(query_error)?;
        let db_name = reference
            .schema()
            .or(database)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
        let db_missing = || {
            Error::new(
                ErrorKind::DatabaseNotFound,
                format!("database '{db_name}' not found"),
            )
        };
        if reference.catalog().is_some_and(|name| name != "ferrolap") {
            return Err(db_missing());
        }

        let table_name = reference.table();
        if let Entry::Vacant(entry) = tables.entry((db_name.to_owned(), table_name.to_owned())) {
            let db = source
                .catalog
                .database_by_name(db_name)
                .await?
                .ok_or_else(db_missing)?;
            let table = source
                .catalog
                .table_by_name(db.id, table_name)
                .await?
                .ok_or_else(|| table_not_found(db_name, table_name))?;
            check_read_model(&table)?;
            entry.insert(table);
        }
    }

    let mut schemas = BTreeMap::new();
    let mut snapshots = SnapshotSet::default();
    if tables.is_empty() {
        return Ok((schemas, snapshots));
    }

    // Resolve all heads at one metadata revision before opening any readers.
    let keys: Vec<_> = tables
        .values()
        .map(|table| table_head_key(table.id))
        .collect();
    let (_, heads) = source
        .metadata
        .get_many(&keys, ReadOptions::default())
        .await
        .map_err(|error| {
            Error::internal(format!("could not read table heads for SELECT: {error}"))
        })?;
    for (((db, name), table), raw) in tables.into_iter().zip(heads) {
        let head = decode_table_head(&raw.ok_or_else(|| table_not_found(&db, &name))?)?;
        let handle = source.format.open(&table, source.objects.clone())?;
        let snapshot = handle.load_snapshot(&head).await?;
        snapshots.by_table.insert(table.id, snapshot.clone());

        let provider = Arc::new(SnapshotTable::new(&table, handle, snapshot));
        let schema = match catalog.schema(&db) {
            Some(schema) => schema,
            None => {
                let schema = Arc::new(MemorySchemaProvider::new());
                catalog
                    .register_schema(&db, schema.clone())
                    .map_err(query_error)?;
                schema
            }
        };
        schema
            .register_table(name.clone(), provider.clone())
            .map_err(query_error)?;
        schemas.insert((db, name), provider.schema());
    }
    Ok((schemas, snapshots))
}

fn table_not_found(db: &str, table: &str) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("table '{db}.{table}' not found"),
    )
}

fn check_read_model(table: &TableMeta) -> Result<()> {
    match table.orientation {
        Orientation::Hybrid => Err(Error::unsupported(
            "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly",
        )),
        Orientation::Column
            if table.keys_type == KeysType::DupKeys && table.primary_key.is_empty() =>
        {
            Ok(())
        }
        _ => Err(Error::unsupported(
            "phase 0 has not implemented primary key / unique key or orientation=row table queries; they take effect in phase 1",
        )),
    }
}

pub(super) fn table_schema(table: &TableMeta) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|column| {
                field_with_logical_type(&column.name, &column.logical_type, column.nullable)
            })
            .collect::<Vec<_>>(),
    ))
}

struct SnapshotTable {
    schema: SchemaRef,
    columns: Vec<ColumnId>,
    handle: Arc<dyn TableHandle>,
    snapshot: Arc<ResolvedSnapshot>,
}

impl SnapshotTable {
    fn new(
        table: &TableMeta,
        handle: Arc<dyn TableHandle>,
        snapshot: Arc<ResolvedSnapshot>,
    ) -> Self {
        Self {
            schema: table_schema(table),
            columns: table.columns.iter().map(|column| column.id).collect(),
            handle,
            snapshot,
        }
    }
}

impl std::fmt::Debug for SnapshotTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotTable")
            .field("snapshot", &self.snapshot.snapshot_path)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TableProvider for SnapshotTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let schema = match projection {
            Some(indices) => Arc::new(self.schema.project(indices)?),
            None => self.schema.clone(),
        };
        let partition = SnapshotPartition {
            schema: schema.clone(),
            handle: self.handle.clone(),
            snapshot: self.snapshot.clone(),
            request: ScanRequest {
                projection: projection
                    .map(|indices| indices.iter().map(|&index| self.columns[index]).collect()),
                predicates: Vec::new(),
                limit,
                buckets: None,
                target_partitions: 1,
            },
        };
        Ok(Arc::new(StreamingTableExec::try_new(
            schema,
            vec![Arc::new(partition)],
            None,
            None,
            false,
            limit,
        )?))
    }
}

struct SnapshotPartition {
    schema: SchemaRef,
    handle: Arc<dyn TableHandle>,
    snapshot: Arc<ResolvedSnapshot>,
    request: ScanRequest,
}

impl std::fmt::Debug for SnapshotPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotPartition")
            .field("request", &self.request)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for SnapshotPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let stream = self
            .handle
            .reader(self.snapshot.clone())
            .and_then(|reader| reader.scan(self.request.clone()));
        // Storage batches carry the storage schema; re-label them with the
        // declared scan schema (logical-type metadata) without copying data.
        let schema = self.schema.clone();
        let batches = futures::stream::iter([stream])
            .try_flatten()
            .and_then(move |batch| futures::future::ready(align_batch_to_schema(batch, &schema)))
            .map_err(|error| DataFusionError::External(Box::new(error)));
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}
