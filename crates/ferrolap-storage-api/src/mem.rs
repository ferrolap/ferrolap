use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch, new_null_array};
use arrow::datatypes::{Field, Schema, SchemaRef};
use async_trait::async_trait;
use object_store::{ObjectStore, PutMode, path::Path};

use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, Result, TableId, TxnId};

use crate::{
    EngineKind, FormatCaps, PendingCommit, PointLookup, PredicateOps, ResolvedSnapshot, RowStore,
    SNAPSHOT_FORMAT_VERSION, ScanPlan, ScanRequest, SendableBatchStream, Snapshot, SnapshotOp,
    TableFormat, TableHandle, TableHead, TableReader, TableSummary, TableWriter, Version,
    WriteOptions, encode_snapshot, ensure_phase0_write, new_file_id,
};

const MEM_KEYS: &[ferrolap_catalog::KeysType] = &[
    ferrolap_catalog::KeysType::DupKeys,
    ferrolap_catalog::KeysType::PrimaryKeys,
    ferrolap_catalog::KeysType::UniqueKeys,
];

/// In-memory test double for the row and hybrid point-lookup contract.
///
/// `TableWriter` still applies the phase-0 write gate. `RowStore::apply` does
/// not: that path will grow tombstones, latest-row-wins, and `data_epoch`
/// handling. The scaffold returns a neutral not-implemented error instead.
pub struct MemEngine {
    store: Arc<dyn ObjectStore>,
    kind: EngineKind,
}

impl MemEngine {
    pub fn row(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            kind: EngineKind::Row,
        }
    }

    pub fn hybrid(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            kind: EngineKind::Hybrid,
        }
    }

    pub fn store_label(&self) -> String {
        self.store.to_string()
    }
}

#[async_trait]
impl TableFormat for MemEngine {
    fn kind(&self) -> EngineKind {
        self.kind
    }

    fn capabilities(&self) -> FormatCaps {
        FormatCaps {
            key_models: MEM_KEYS,
            predicate_ops: PredicateOps::mvp(),
            point_lookup: true,
            deletion_vector: false,
        }
    }

    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>> {
        Ok(Arc::new(MemHandle {
            table: table.clone(),
            schema: schema_of(table),
            _store: store,
        }))
    }

    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead> {
        write_initial_snapshot(table, store.as_ref(), new_file_id()).await
    }
}

async fn write_initial_snapshot(
    table: &TableMeta,
    store: &dyn ObjectStore,
    snapshot_id: crate::FileId,
) -> Result<TableHead> {
    let version = Version(0);
    let path = crate::create::snapshot_path(table.db_id, table.id, version, snapshot_id);
    let snapshot = Snapshot {
        schema_version: table.schema_version,
        timestamp_ms: crate::create::uuid_v7_millis(snapshot_id)
            .ok_or_else(|| Error::internal("initial Snapshot ID must be UUIDv7"))?
            as i64,
        ..empty_snapshot_file(table.id, version, snapshot_id)
    };
    let payload = encode_snapshot(&snapshot)?;
    store
        .put_opts(
            &Path::from(path.as_str()),
            payload.into(),
            PutMode::Create.into(),
        )
        .await
        .map_err(|err| Error::internal(format!("create initial Snapshot {path}: {err}")))?;
    Ok(TableHead::new(version, path, 0))
}

struct MemHandle {
    table: TableMeta,
    schema: SchemaRef,
    _store: Arc<dyn ObjectStore>,
}

#[async_trait]
impl TableHandle for MemHandle {
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>> {
        Ok(Arc::new(empty_snapshot(self.table.id, head)))
    }

    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>> {
        Ok(Box::new(MemReader {
            table_id: self.table.id,
            schema: Arc::clone(&self.schema),
            bound: snapshot,
        }))
    }

    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>> {
        ensure_phase0_write(&self.table)?;
        Ok(Box::new(MemWriter { txn, opts }))
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        Some(self)
    }
}

#[async_trait]
impl PointLookup for MemHandle {
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)> {
        // The handle is not bound to one snapshot; readers are. This entry
        // still refuses to invent hits.
        let _ = snapshot.data_epoch;
        not_found(&self.schema, keys, projection)
    }
}

#[async_trait]
impl RowStore for MemHandle {
    async fn apply(
        &self,
        _txn: TxnId,
        _upserts: &RecordBatch,
        _deletes: &RecordBatch,
    ) -> Result<PendingCommit> {
        Err(Error::unsupported(
            "MemEngine row apply is not implemented in the phase-0 scaffold",
        ))
    }

    fn point_lookup(&self) -> &dyn PointLookup {
        self
    }
}

struct MemReader {
    table_id: TableId,
    schema: SchemaRef,
    bound: Arc<ResolvedSnapshot>,
}

impl TableReader for MemReader {
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan> {
        Ok(ScanPlan {
            file_groups: Vec::new(),
            pushdown: vec![crate::PushdownKind::Unsupported; req.predicates.len()],
            pruning: crate::PruningMetrics::default(),
            statistics: crate::TableScanStats {
                est_rows: crate::Precision::Exact(self.bound.snapshot.summary.num_rows),
                bytes: crate::Precision::Exact(0),
                columns: Vec::new(),
            },
            output_order: None,
            agg_result: None,
        })
    }

    fn scan(&self, _req: ScanRequest) -> Result<SendableBatchStream> {
        let _ = self.table_id;
        Err(Error::unsupported(
            "MemEngine scan is not implemented in the phase-0 scaffold",
        ))
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        Some(self)
    }
}

#[async_trait]
impl PointLookup for MemReader {
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)> {
        if !same_snapshot(&self.bound, snapshot) {
            return Err(Error::internal(
                "point_lookup cannot rebind snapshot; the reader is bound to the statement snapshot",
            ));
        }
        not_found(&self.schema, keys, projection)
    }
}

struct MemWriter {
    txn: TxnId,
    opts: WriteOptions,
}

#[async_trait]
impl TableWriter for MemWriter {
    async fn write(&mut self, _batch: RecordBatch) -> Result<()> {
        let _ = (self.txn, &self.opts);
        Err(Error::unsupported(
            "MemEngine duplicate persistence is not implemented in the phase-0 scaffold",
        ))
    }

    async fn finish(self: Box<Self>) -> Result<PendingCommit> {
        Err(Error::unsupported(
            "MemEngine duplicate persistence is not implemented in the phase-0 scaffold",
        ))
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

fn schema_of(table: &TableMeta) -> SchemaRef {
    let fields = table
        .columns
        .iter()
        .map(|column| Field::new(column.name.clone(), column.arrow_type(), column.nullable))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

fn empty_snapshot(table: TableId, head: &TableHead) -> ResolvedSnapshot {
    ResolvedSnapshot {
        snapshot_path: head.snapshot_path.clone(),
        data_epoch: head.data_epoch,
        manifests: Vec::new(),
        snapshot: empty_snapshot_file(table, head.version, new_file_id()),
    }
}

fn empty_snapshot_file(table: TableId, version: Version, snapshot_id: crate::FileId) -> Snapshot {
    Snapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        table_id: table,
        version,
        parent_version: None,
        parent_path: None,
        schema_version: 0,
        timestamp_ms: 0,
        operation: SnapshotOp::Create,
        manifests: Vec::new(),
        summary: TableSummary {
            num_rows: 0,
            bytes: 0,
            num_files: 0,
            num_manifests: 0,
            columns: Vec::new(),
        },
        properties: std::collections::BTreeMap::new(),
    }
}

fn same_snapshot(bound: &ResolvedSnapshot, other: &ResolvedSnapshot) -> bool {
    bound.snapshot_path == other.snapshot_path
}

fn not_found(
    schema: &SchemaRef,
    keys: &RecordBatch,
    projection: &[usize],
) -> Result<(RecordBatch, BooleanArray)> {
    if projection.iter().any(|idx| *idx >= schema.fields().len()) {
        return Err(Error::internal("point_lookup projection is out of range"));
    }
    let fields = projection
        .iter()
        .map(|idx| schema.field(*idx).clone().with_nullable(true))
        .collect::<Vec<_>>();
    let projected = Arc::new(Schema::new(fields));
    let rows = keys.num_rows();
    let columns = projected
        .fields()
        .iter()
        .map(|field| new_null_array(field.data_type(), rows))
        .collect();
    let batch = RecordBatch::try_new(projected, columns)
        .map_err(|err| Error::internal(format!("point_lookup batch: {err}")))?;
    let found = BooleanArray::from(vec![false; rows]);
    Ok((batch, found))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Version;
    use arrow::array::Int64Array;
    use arrow::datatypes::DataType;
    use ferrolap_catalog::{ColumnMeta, KeysType, Orientation};
    use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId};
    use ferrolap_types::LogicalType;

    fn column_table(keys: KeysType, orientation: Orientation) -> TableMeta {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(8),
            "t",
            vec![ColumnMeta {
                id: ColumnId(1),
                name: "id".to_owned(),
                logical_type: LogicalType::BigInt,
                nullable: false,
            }],
        );
        table.keys_type = keys;
        table.orientation = orientation;
        if matches!(keys, KeysType::PrimaryKeys | KeysType::UniqueKeys) {
            table.primary_key = vec![ColumnId(1)];
        }
        table
    }

    fn key_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap()
    }

    #[tokio::test]
    async fn mem_engine_create_writes_empty_version_zero_snapshot() {
        use object_store::ObjectStoreExt;

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine: Box<dyn TableFormat> = Box::new(MemEngine::row(Arc::clone(&store)));
        let mut table = column_table(KeysType::DupKeys, Orientation::Row);
        table.schema_version = 7;
        let head = engine.create(&table, Arc::clone(&store)).await.unwrap();
        assert_eq!(head.version, Version(0));
        assert_eq!(head.data_epoch, 0);
        assert_eq!(head.format_version, crate::TABLE_HEAD_FORMAT_VERSION);

        let bytes = store
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let snapshot = crate::decode_snapshot(&head.snapshot_path, &bytes).unwrap();
        assert_eq!(
            head.snapshot_path,
            format!(
                "db_8/tbl_1/snapshot/00000000000000000000_{}.json",
                snapshot.snapshot_id
            )
        );
        assert_eq!(snapshot.version, Version(0));
        assert_eq!(snapshot.table_id, table.id);
        assert_eq!(snapshot.schema_version, 7);
        assert_eq!(snapshot.operation, SnapshotOp::Create);
        assert_eq!(snapshot.parent_path, None);
        assert_eq!(snapshot.parent_version, None);
        assert!(snapshot.manifests.is_empty());
        assert_eq!(
            snapshot.summary,
            TableSummary {
                num_rows: 0,
                bytes: 0,
                num_files: 0,
                num_manifests: 0,
                columns: Vec::new(),
            }
        );
        crate::check_create_age(
            &head,
            snapshot.timestamp_ms as u64,
            std::time::Duration::ZERO,
        )
        .unwrap();
    }

    #[tokio::test]
    async fn mem_engine_create_uses_table_database_in_snapshot_path() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        for (id, db_id) in [(TableId(3), DbId(12)), (TableId(4), DbId(57))] {
            let table = TableMeta::duplicate_column(id, db_id, "t", Vec::new());
            let head = engine.create(&table, Arc::clone(&store)).await.unwrap();
            let prefix = format!("db_{}/tbl_{}/snapshot", db_id.0, id.0);
            let listed = store
                .list_with_delimiter(Some(&Path::from(prefix.as_str())))
                .await
                .unwrap();
            assert_eq!(listed.objects.len(), 1);
            let path = listed.objects[0].location.as_ref();
            assert!(path.starts_with(&format!("{prefix}/")));
            assert_eq!(head.snapshot_path, path);
        }
    }

    #[tokio::test]
    async fn mem_engine_create_rejects_existing_snapshot_without_overwriting() {
        use object_store::ObjectStoreExt;

        let store = object_store::memory::InMemory::new();
        let table = column_table(KeysType::DupKeys, Orientation::Row);
        let id = uuid::Uuid::parse_str("00000000-04d2-7000-8000-000000000001").unwrap();
        let path = Path::from(format!(
            "db_8/tbl_1/snapshot/00000000000000000000_{id}.json"
        ));
        store.put(&path, "existing".into()).await.unwrap();

        let error = write_initial_snapshot(&table, &store, id)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Internal);
        assert!(!error.retryable());
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            "existing"
        );
    }

    #[tokio::test]
    async fn mem_engine_point_lookup_is_bound_and_finds_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        assert_eq!(engine.kind(), EngineKind::Row);
        assert!(engine.capabilities().point_lookup);
        assert!(!engine.store_label().is_empty());
        assert_eq!(MemEngine::hybrid(store).kind(), EngineKind::Hybrid);

        let table = column_table(KeysType::PrimaryKeys, Orientation::Row);
        let handle = engine
            .open(&table, Arc::new(object_store::memory::InMemory::new()))
            .unwrap();
        let head = TableHead::new(Version(0), "snapshot/0.json", 0);
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let again = handle.load_snapshot(&head).await.unwrap();
        assert_ne!(snapshot.snapshot.snapshot_id, again.snapshot.snapshot_id);
        assert_eq!(snapshot.snapshot_path, again.snapshot_path);
        let reader = handle.reader(Arc::clone(&snapshot)).unwrap();
        let lookup = reader
            .point_lookup()
            .expect("row double exposes point_lookup");
        let (batch, found) = lookup.lookup(&key_batch(), &again, &[0]).await.unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert!(!(0..found.len()).any(|i| found.value(i)));

        let mut other = (*snapshot).clone();
        other.snapshot_path = "snapshot/other.json".to_owned();
        let err = lookup.lookup(&key_batch(), &other, &[0]).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);
        assert!(err.message().contains("cannot rebind"));
    }

    #[tokio::test]
    async fn mem_reader_plans_empty_file_groups() {
        let store = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(store.clone());
        let table = column_table(KeysType::PrimaryKeys, Orientation::Row);
        let handle = engine.open(&table, store).unwrap();
        let head = TableHead::new(Version(0), "snapshot/0.json", 0);
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let reader = handle.reader(snapshot).unwrap();
        let plan = reader
            .plan(&ScanRequest {
                projection: None,
                predicates: vec![crate::ScanPredicate::Runtime(1)],
                limit: None,
                buckets: None,
                target_partitions: 4,
            })
            .unwrap();
        assert!(plan.file_groups.is_empty());
        assert_eq!(plan.statistics.est_rows, crate::Precision::Exact(0));
        assert_eq!(plan.statistics.bytes, crate::Precision::Exact(0));
        assert_eq!(plan.pruning, crate::PruningMetrics::default());
        assert_eq!(plan.pushdown, vec![crate::PushdownKind::Unsupported]);
        assert!(plan.agg_result.is_none());
        assert!(plan.output_order.is_none());
    }

    #[tokio::test]
    async fn pk_apply_and_writer_do_not_succeed() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        let table = column_table(KeysType::UniqueKeys, Orientation::Row);
        let concrete = MemHandle {
            schema: schema_of(&table),
            table: table.clone(),
            _store: Arc::clone(&store),
        };
        let keys = key_batch();
        let err = concrete.apply(TxnId(1), &keys, &keys).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(
            err.message()
                .contains("not implemented in the phase-0 scaffold")
        );
        assert!(!err.message().contains("primary key"));

        let handle = engine.open(&table, store).unwrap();
        let opts = WriteOptions {
            expected_schema_version: 0,
            source: crate::WriteSource::Insert,
            memory_quota: None,
            deadline: None,
        };
        let err = match handle.writer(TxnId(1), opts).await {
            Err(err) => err,
            Ok(_) => panic!("unique-key writer returned success"),
        };
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("phase 0"));
    }
}
