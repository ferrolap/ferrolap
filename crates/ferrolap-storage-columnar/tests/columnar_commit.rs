//! Columnar commit, conflict / data_epoch retry rules, fault injection, and
//! startup recovery (M4-01 / storage design §5.5–§5.6).

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, ColumnMeta, CommitExtras, MemMetaStore, MetaOp, MetaStore, MetaWrite,
    ReadOptions, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId, TxnId, Version};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_storage_api::conformance::DuplicateSuite;
use ferrolap_storage_api::{
    AfterHeadRead, CommitHooks, CommitOp, CommitOutcome, Committer, DurableLocalFileSystem,
    MemCommitter, PendingCommit, TableFormat, TableHandle, TableHead, TableWriter, WriteOptions,
    WriteSource, decode_manifest, decode_table_head, initial_head_extras,
};
use ferrolap_storage_columnar::{ColumnarFormat, FaultPoint};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("ferrolap-q4-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn table_meta(id: u64) -> ferrolap_catalog::TableMeta {
    ferrolap_catalog::TableMeta::duplicate_column(
        TableId(id),
        DbId(8),
        "t",
        vec![ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: false,
            comment: None,
        }],
    )
}

fn batch(values: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
}

fn write_opts(schema_version: u32) -> WriteOptions {
    WriteOptions {
        expected_schema_version: schema_version,
        source: WriteSource::Insert,
        memory_quota: None,
        deadline: None,
    }
}

async fn publish_head(meta: &dyn MetaStore, table: TableId, head: &TableHead) {
    let extras = initial_head_extras(table, head).unwrap();
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        ops.push(match write {
            MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    match meta.write_batch(ops).await.unwrap() {
        BatchOutcome::Applied { .. } => {}
        other => panic!("failed to publish head: {other:?}"),
    }
}

async fn current_head(meta: &dyn MetaStore, table: TableId) -> TableHead {
    let raw = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    decode_table_head(&raw).unwrap()
}

fn assert_unavailable(err: &ferrolap_common::Error, context: &str) {
    assert_eq!(err.kind(), &ErrorKind::Internal, "{context}: {err}");
    let message = err.to_string();
    assert!(
        message.contains("unavailable") && message.contains("not rolled back"),
        "{context}: {message}"
    );
}

async fn pending_data_and_manifest_paths(
    store: &dyn ObjectStore,
    pending: &PendingCommit,
) -> (String, Vec<String>) {
    let manifest_path = match &pending.op {
        CommitOp::Append { manifests } => manifests[0].path.clone(),
        other => panic!("{other:?}"),
    };
    let bytes = store
        .get(&ObjectPath::from(manifest_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let manifest = decode_manifest(&manifest_path, &bytes).unwrap();
    let data_paths = manifest
        .files
        .iter()
        .map(|file| file.path.clone())
        .collect();
    (manifest_path, data_paths)
}

async fn finish_write(
    handle: &dyn TableHandle,
    txn: u64,
    schema_version: u32,
    rows: &[i64],
) -> PendingCommit {
    let mut writer: Box<dyn TableWriter> = handle
        .writer(TxnId(txn), write_opts(schema_version))
        .await
        .unwrap();
    writer.write(batch(rows)).await.unwrap();
    writer.finish().await.unwrap()
}

/// Counts successful `put_opts` / multipart / copy operations by object path.
#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn ObjectStore>,
    puts: Arc<Mutex<HashMap<String, u32>>>,
}

impl CountingStore {
    fn wrap(inner: Arc<dyn ObjectStore>) -> (Arc<Self>, Arc<Mutex<HashMap<String, u32>>>) {
        let puts = Arc::new(Mutex::new(HashMap::new()));
        (
            Arc::new(Self {
                inner,
                puts: Arc::clone(&puts),
            }),
            puts,
        )
    }

    fn record(&self, location: &ObjectPath) {
        *self
            .puts
            .lock()
            .expect("put counter")
            .entry(location.to_string())
            .or_insert(0) += 1;
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let result = self.inner.put_opts(location, payload, opts).await?;
        self.record(location);
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.record(location);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let result = self.inner.copy_opts(from, to, options).await?;
        self.record(to);
        Ok(result)
    }
}

fn put_count(puts: &Mutex<HashMap<String, u32>>, path: &str) -> u32 {
    puts.lock()
        .expect("put counter")
        .get(path)
        .copied()
        .unwrap_or(0)
}

struct Harness {
    table: ferrolap_catalog::TableMeta,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    format: ColumnarFormat,
}

impl Harness {
    async fn memory() -> Self {
        Self::new(
            Arc::new(MemMetaStore::default()),
            Arc::new(object_store::memory::InMemory::new()),
        )
        .await
    }

    async fn local(dir: &Path) -> Self {
        let store = DurableLocalFileSystem::open(dir).unwrap();
        Self::new(Arc::new(MemMetaStore::default()), Arc::new(store)).await
    }

    async fn new(meta: Arc<dyn MetaStore>, store: Arc<dyn ObjectStore>) -> Self {
        let table = table_meta(3);
        let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
        let head = format.create(&table, Arc::clone(&store)).await.unwrap();
        publish_head(meta.as_ref(), table.id, &head).await;
        Self {
            table,
            meta,
            store,
            format,
        }
    }

    fn handle(&self) -> Arc<dyn TableHandle> {
        self.format
            .open(&self.table, Arc::clone(&self.store))
            .unwrap()
    }

    fn committer(&self) -> ferrolap_storage_columnar::ColumnarCommitter {
        self.format.committer(Arc::clone(&self.store)).unwrap()
    }

    async fn append(&self, txn: u64, rows: &[i64]) -> ferrolap_storage_api::CommitResult {
        let pending =
            finish_write(self.handle().as_ref(), txn, self.table.schema_version, rows).await;
        match self
            .committer()
            .commit(self.table.id, pending, CommitExtras::default())
            .await
            .unwrap()
        {
            CommitOutcome::Committed(result) => result,
            other => panic!("expected committed, got {other:?}"),
        }
    }

    async fn scan_rows(handle: &dyn TableHandle, head: &TableHead) -> Vec<i64> {
        let snapshot = handle.load_snapshot(head).await.unwrap();
        let reader = handle.reader(snapshot).unwrap();
        let batches: Vec<_> = reader
            .scan(ferrolap_storage_api::ScanRequest {
                projection: None,
                predicates: Vec::new(),
                limit: None,
                buckets: None,
                target_partitions: 1,
            })
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut values: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        values.sort_unstable();
        values
    }

    async fn rows(&self) -> Vec<i64> {
        let head = current_head(self.meta.as_ref(), self.table.id).await;
        Self::scan_rows(self.handle().as_ref(), &head).await
    }
}

#[tokio::test]
async fn create_commit_and_read_roundtrip_on_memory() {
    let harness = Harness::memory().await;
    let result = harness.append(1, &[1, 2, 2]).await;
    assert_eq!(result.version, Version(1));
    assert_eq!(harness.rows().await, [1, 2, 2]);
    assert!(harness.format.cache_len() >= 1);
}

#[tokio::test]
async fn create_commit_and_read_roundtrip_on_local() {
    let dir = ScratchDir::new("local-roundtrip");
    let harness = Harness::local(dir.path()).await;
    harness.append(1, &[7, 8]).await;
    assert_eq!(harness.rows().await, [7, 8]);
}

#[tokio::test]
async fn writer_accepts_logical_type_metadata_and_rejects_other_shapes() {
    let harness = Harness::memory().await;
    let handle = harness.handle();
    let mut writer = handle
        .writer(TxnId(1), write_opts(harness.table.schema_version))
        .await
        .unwrap();
    // Query results label columns with `ferrolap.logical_type`; that alone is accepted.
    let labelled = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_metadata(
            [(
                ferrolap_types::LOGICAL_TYPE_METADATA_KEY.to_owned(),
                "BIGINT".to_owned(),
            )]
            .into(),
        ),
    ]));
    writer
        .write(
            RecordBatch::try_new(labelled, vec![Arc::new(Int64Array::from(vec![4, 5]))]).unwrap(),
        )
        .await
        .unwrap();
    for field in [
        Field::new("other", DataType::Int64, false),
        Field::new("id", DataType::Int64, true),
    ] {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(Int64Array::from(vec![6]))],
        )
        .unwrap();
        let err = writer.write(batch).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    }
    let pending = writer.finish().await.unwrap();
    harness
        .committer()
        .commit(harness.table.id, pending, CommitExtras::default())
        .await
        .unwrap();
    assert_eq!(harness.rows().await, [4, 5]);
}

#[tokio::test]
async fn truncate_bumps_data_epoch_and_rejects_stale_writer() {
    let harness = Harness::memory().await;
    harness.append(1, &[1]).await;
    let handle = harness.handle();
    let mut stale = handle
        .writer(TxnId(2), write_opts(harness.table.schema_version))
        .await
        .unwrap();
    stale.write(batch(&[99])).await.unwrap();
    let stale_pending = stale.finish().await.unwrap();

    let fresh = handle
        .writer(TxnId(3), write_opts(harness.table.schema_version))
        .await
        .unwrap()
        .finish()
        .await
        .unwrap();
    let mut truncate = fresh;
    truncate.op = CommitOp::Truncate;
    match harness
        .committer()
        .commit(harness.table.id, truncate, CommitExtras::default())
        .await
        .unwrap()
    {
        CommitOutcome::Committed(result) => assert_eq!(result.version, Version(2)),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        current_head(harness.meta.as_ref(), harness.table.id)
            .await
            .data_epoch,
        1
    );
    assert!(harness.rows().await.is_empty());

    let err = harness
        .committer()
        .commit(harness.table.id, stale_pending, CommitExtras::default())
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Conflict);
    assert!(!err.retryable());
    assert!(err.to_string().contains("data_epoch"));
    assert!(harness.rows().await.is_empty());
}

async fn two_pending_writers(
    format: &ColumnarFormat,
    table: &ferrolap_catalog::TableMeta,
    store: Arc<dyn ObjectStore>,
) -> (PendingCommit, PendingCommit) {
    let handle = format.open(table, store).unwrap();
    let pending_a = finish_write(handle.as_ref(), 1, table.schema_version, &[1]).await;
    let pending_b = finish_write(handle.as_ref(), 2, table.schema_version, &[2]).await;
    (pending_a, pending_b)
}

struct CompetingCommit {
    remaining: AtomicU32,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    table: TableId,
    pending: Mutex<Option<PendingCommit>>,
}

#[async_trait]
impl CommitHooks for CompetingCommit {
    async fn before_meta_batch(&self) -> ferrolap_common::Result<()> {
        if self.remaining.fetch_sub(1, Ordering::SeqCst) != 1 {
            return Ok(());
        }
        let pending = self
            .pending
            .lock()
            .expect("competing pending")
            .take()
            .expect("competing pending already consumed");
        let committer = MemCommitter::new(Arc::clone(&self.meta), Arc::clone(&self.store));
        match committer
            .commit(self.table, pending, CommitExtras::default())
            .await
            .unwrap()
        {
            CommitOutcome::Committed(result) => assert_eq!(result.version, Version(1)),
            other => panic!("{other:?}"),
        }
        Ok(())
    }
}

fn arm_competitor(
    format: &ColumnarFormat,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    table: TableId,
    pending: PendingCommit,
) {
    format.set_commit_overlay(Arc::new(CompetingCommit {
        remaining: AtomicU32::new(1),
        meta,
        store,
        table,
        pending: Mutex::new(Some(pending)),
    }));
}

#[tokio::test]
async fn head_conflict_retries_without_rewriting_manifest() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let (store, puts) = CountingStore::wrap(Arc::new(object_store::memory::InMemory::new()));
    let store: Arc<dyn ObjectStore> = store;
    let table = table_meta(5);
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;

    let (pending_a, pending_b) = two_pending_writers(&format, &table, Arc::clone(&store)).await;
    let (manifest_a, data_a) = pending_data_and_manifest_paths(store.as_ref(), &pending_a).await;
    arm_competitor(
        &format,
        Arc::clone(&meta),
        Arc::clone(&store),
        table.id,
        pending_b,
    );
    let puts_before = (
        put_count(&puts, &manifest_a),
        data_a
            .iter()
            .map(|path| put_count(&puts, path))
            .collect::<Vec<_>>(),
    );

    match format
        .committer(Arc::clone(&store))
        .unwrap()
        .commit(table.id, pending_a, CommitExtras::default())
        .await
        .unwrap()
    {
        CommitOutcome::Committed(result) => {
            assert_eq!(result.version, Version(2));
            assert_eq!(result.retries, 1);
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(put_count(&puts, &manifest_a), puts_before.0);
    for (path, before) in data_a.iter().zip(puts_before.1) {
        assert_eq!(
            put_count(&puts, path),
            before,
            "data file rewritten: {path}"
        );
    }
    let head = current_head(meta.as_ref(), table.id).await;
    let rows = Harness::scan_rows(format.open(&table, store).unwrap().as_ref(), &head).await;
    assert_eq!(rows, [1, 2]);
}

#[tokio::test]
async fn fault_on_conflict_retry_leaves_head_and_does_not_rewrite() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let (store, puts) = CountingStore::wrap(Arc::new(object_store::memory::InMemory::new()));
    let store: Arc<dyn ObjectStore> = store;
    let table = table_meta(6);
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;

    let (pending_a, pending_b) = two_pending_writers(&format, &table, Arc::clone(&store)).await;
    let (manifest_a, data_a) = pending_data_and_manifest_paths(store.as_ref(), &pending_a).await;
    arm_competitor(
        &format,
        Arc::clone(&meta),
        Arc::clone(&store),
        table.id,
        pending_b,
    );
    let puts_before = put_count(&puts, &manifest_a);
    let data_before: Vec<_> = data_a.iter().map(|path| put_count(&puts, path)).collect();

    format.faults().fail_once(FaultPoint::OnConflictRetry);
    let err = format
        .committer(Arc::clone(&store))
        .unwrap()
        .commit(table.id, pending_a, CommitExtras::default())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected failure"));
    let after = current_head(meta.as_ref(), table.id).await;
    assert_eq!(after.version, Version(1));
    assert_eq!(put_count(&puts, &manifest_a), puts_before);
    for (path, before) in data_a.iter().zip(data_before) {
        assert_eq!(
            put_count(&puts, path),
            before,
            "data file rewritten: {path}"
        );
    }
    let rows = Harness::scan_rows(format.open(&table, store).unwrap().as_ref(), &after).await;
    assert_eq!(rows, [2]);
}

async fn inject_fault_after_commit_step(
    harness: Harness,
    point: FaultPoint,
    expect_visible: &[i64],
    expect_committed: bool,
) {
    let before = current_head(harness.meta.as_ref(), harness.table.id).await;
    harness.format.faults().fail_once(point);
    let handle = harness.handle();
    let mut writer = handle
        .writer(TxnId(9), write_opts(harness.table.schema_version))
        .await
        .unwrap();
    writer.write(batch(&[5])).await.unwrap();
    if matches!(point, FaultPoint::AfterDataFile | FaultPoint::AfterManifest) {
        let err = writer.finish().await.unwrap_err();
        assert!(err.to_string().contains("injected failure"));
    } else {
        let pending = writer.finish().await.unwrap();
        let cache_before = harness.format.cache_len();
        let err = harness
            .committer()
            .commit(harness.table.id, pending, CommitExtras::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected failure"));
        if expect_committed {
            assert_eq!(
                harness.format.cache_len(),
                cache_before,
                "{point:?} must not cache the new Snapshot before step 6 finishes"
            );
        }
    }
    let after = current_head(harness.meta.as_ref(), harness.table.id).await;
    if expect_committed {
        assert_ne!(after.snapshot_path, before.snapshot_path);
        assert_eq!(after.version, Version(1));
        let fresh = ColumnarFormat::new().with_meta(Arc::clone(&harness.meta));
        let handle = fresh
            .open(&harness.table, Arc::clone(&harness.store))
            .unwrap();
        assert_eq!(
            Harness::scan_rows(handle.as_ref(), &after).await,
            expect_visible
        );
    } else {
        assert_eq!(after.snapshot_path, before.snapshot_path);
        assert_eq!(after.version, Version(0));
        assert_eq!(harness.rows().await, expect_visible);
    }
}

const COMMIT_STEP_FAULTS: [(FaultPoint, &[i64], bool); 6] = [
    (FaultPoint::AfterDataFile, &[], false),
    (FaultPoint::AfterManifest, &[], false),
    (FaultPoint::AfterSnapshot, &[], false),
    (FaultPoint::BeforeMetaBatch, &[], false),
    (FaultPoint::AfterMetaBatch, &[5], true),
    (FaultPoint::BeforePublish, &[5], true),
];

#[tokio::test]
async fn fault_after_each_commit_step() {
    for (point, expect_visible, expect_committed) in COMMIT_STEP_FAULTS {
        inject_fault_after_commit_step(
            Harness::memory().await,
            point,
            expect_visible,
            expect_committed,
        )
        .await;
    }
}

#[tokio::test]
async fn fault_after_each_commit_step_on_local() {
    for (point, expect_visible, expect_committed) in COMMIT_STEP_FAULTS {
        let dir = ScratchDir::new(&format!("fault-{point:?}"));
        inject_fault_after_commit_step(
            Harness::local(dir.path()).await,
            point,
            expect_visible,
            expect_committed,
        )
        .await;
    }
}

async fn fault_on_conflict_retry_on(store: Arc<dyn ObjectStore>) {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let (store, puts) = CountingStore::wrap(store);
    let store: Arc<dyn ObjectStore> = store;
    let table = table_meta(6);
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;

    let (pending_a, pending_b) = two_pending_writers(&format, &table, Arc::clone(&store)).await;
    let (manifest_a, data_a) = pending_data_and_manifest_paths(store.as_ref(), &pending_a).await;
    arm_competitor(
        &format,
        Arc::clone(&meta),
        Arc::clone(&store),
        table.id,
        pending_b,
    );
    let puts_before = put_count(&puts, &manifest_a);
    let data_before: Vec<_> = data_a.iter().map(|path| put_count(&puts, path)).collect();

    format.faults().fail_once(FaultPoint::OnConflictRetry);
    let err = format
        .committer(Arc::clone(&store))
        .unwrap()
        .commit(table.id, pending_a, CommitExtras::default())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected failure"));
    let after = current_head(meta.as_ref(), table.id).await;
    assert_eq!(after.version, Version(1));
    assert_eq!(put_count(&puts, &manifest_a), puts_before);
    for (path, before) in data_a.iter().zip(data_before) {
        assert_eq!(
            put_count(&puts, path),
            before,
            "data file rewritten: {path}"
        );
    }
    let rows = Harness::scan_rows(format.open(&table, store).unwrap().as_ref(), &after).await;
    assert_eq!(rows, [2]);
}

#[tokio::test]
async fn fault_on_conflict_retry_leaves_head_and_does_not_rewrite_on_local() {
    let dir = ScratchDir::new("fault-retry-local");
    let store = Arc::new(DurableLocalFileSystem::open(dir.path()).unwrap());
    fault_on_conflict_retry_on(store).await;
}

async fn damage_object(store: &dyn ObjectStore, path: &str, corrupt: bool) {
    if corrupt {
        store
            .put(
                &ObjectPath::from(path),
                Bytes::from_static(b"not-valid-json").into(),
            )
            .await
            .unwrap();
    } else {
        store.delete(&ObjectPath::from(path)).await.unwrap();
    }
}

fn damage_local_file(root: &Path, object_path: &str, corrupt: bool) {
    let path = root.join(object_path);
    if corrupt {
        std::fs::write(&path, b"not-valid-json").unwrap();
    } else {
        std::fs::remove_file(&path).unwrap();
    }
}

async fn recovery_target_path(handle: &dyn TableHandle, head: &TableHead, target: &str) -> String {
    if target == "snapshot" {
        head.snapshot_path.clone()
    } else {
        let snapshot = handle.load_snapshot(head).await.unwrap();
        snapshot.snapshot.manifests[0].path.clone()
    }
}

#[tokio::test]
async fn missing_or_corrupt_snapshot_and_manifest_make_table_unavailable() {
    async fn check(kind: &str, corrupt: bool, target: &str) {
        let harness = Harness::memory().await;
        let committed = harness.append(1, &[3, 4]).await;
        let before = current_head(harness.meta.as_ref(), harness.table.id).await;
        assert_eq!(before.snapshot_path, committed.snapshot_path);

        let pending = finish_write(
            harness.handle().as_ref(),
            2,
            harness.table.schema_version,
            &[9],
        )
        .await;
        let path = recovery_target_path(harness.handle().as_ref(), &before, target).await;
        damage_object(harness.store.as_ref(), &path, corrupt).await;

        let fresh = ColumnarFormat::new().with_meta(Arc::clone(&harness.meta));
        let handle = fresh
            .open(&harness.table, Arc::clone(&harness.store))
            .unwrap();
        let err = handle.load_snapshot(&before).await.unwrap_err();
        assert_unavailable(&err, kind);
        let after = current_head(harness.meta.as_ref(), harness.table.id).await;
        assert_eq!(after.snapshot_path, before.snapshot_path);
        assert_eq!(after.version, before.version);
        assert_eq!(after.data_epoch, before.data_epoch);

        let again = handle.load_snapshot(&before).await.unwrap_err();
        assert!(again.to_string().contains("unavailable"));
        let still = current_head(harness.meta.as_ref(), harness.table.id).await;
        assert_eq!(still.snapshot_path, before.snapshot_path);

        let err = fresh
            .committer(Arc::clone(&harness.store))
            .unwrap()
            .commit(harness.table.id, pending, CommitExtras::default())
            .await
            .unwrap_err();
        assert_unavailable(&err, &format!("{kind} commit"));
        let after_commit = current_head(harness.meta.as_ref(), harness.table.id).await;
        assert_eq!(after_commit.snapshot_path, before.snapshot_path);
        assert_eq!(after_commit.version, before.version);
        assert_eq!(after_commit.data_epoch, before.data_epoch);
    }

    check("missing snapshot", false, "snapshot").await;
    check("corrupt snapshot", true, "snapshot").await;
    check("missing manifest", false, "manifest").await;
    check("corrupt manifest", true, "manifest").await;
}

#[tokio::test]
async fn damaged_current_snapshot_does_not_fall_back_to_parent() {
    let harness = Harness::memory().await;
    harness.append(1, &[1]).await;
    let result = harness.append(2, &[2]).await;
    assert_eq!(result.version, Version(2));
    let head = current_head(harness.meta.as_ref(), harness.table.id).await;
    harness
        .store
        .delete(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap();
    let fresh = ColumnarFormat::new().with_meta(Arc::clone(&harness.meta));
    let handle = fresh
        .open(&harness.table, Arc::clone(&harness.store))
        .unwrap();
    let err = handle.load_snapshot(&head).await.unwrap_err();
    assert_unavailable(&err, "no fallback");
    let after = current_head(harness.meta.as_ref(), harness.table.id).await;
    assert_eq!(after.version, Version(2));
}

#[tokio::test]
async fn commit_discovers_damaged_head_objects_without_a_prior_load() {
    let harness = Harness::memory().await;
    harness.append(1, &[3]).await;
    let before = current_head(harness.meta.as_ref(), harness.table.id).await;
    let pending = finish_write(
        harness.handle().as_ref(),
        2,
        harness.table.schema_version,
        &[4],
    )
    .await;
    damage_object(harness.store.as_ref(), &before.snapshot_path, false).await;

    let fresh = ColumnarFormat::new().with_meta(Arc::clone(&harness.meta));
    let err = fresh
        .committer(Arc::clone(&harness.store))
        .unwrap()
        .commit(harness.table.id, pending, CommitExtras::default())
        .await
        .unwrap_err();
    assert_unavailable(&err, "commit-first missing snapshot");
    let after = current_head(harness.meta.as_ref(), harness.table.id).await;
    assert_eq!(after.snapshot_path, before.snapshot_path);
    assert_eq!(after.version, before.version);
    assert_eq!(after.data_epoch, before.data_epoch);
    let err = fresh
        .open(&harness.table, Arc::clone(&harness.store))
        .unwrap()
        .load_snapshot(&before)
        .await
        .unwrap_err();
    assert_unavailable(&err, "commit-first subsequent load");
}

#[tokio::test]
async fn damaged_historical_snapshot_does_not_take_live_table_offline() {
    let harness = Harness::memory().await;
    let first = harness.append(1, &[1]).await;
    let second = harness.append(2, &[2]).await;
    assert_eq!(second.version, Version(2));
    // Historical head keeps the first commit's path; epoch is still 0.
    let historical = TableHead::new(first.version, first.snapshot_path.clone(), 0);
    let live = current_head(harness.meta.as_ref(), harness.table.id).await;
    assert_eq!(live.version, Version(2));

    let fresh = ColumnarFormat::new().with_meta(Arc::clone(&harness.meta));
    damage_object(harness.store.as_ref(), &historical.snapshot_path, false).await;
    let handle = fresh
        .open(&harness.table, Arc::clone(&harness.store))
        .unwrap();
    let err = handle.load_snapshot(&historical).await.unwrap_err();
    assert!(
        err.to_string().contains("object missing") || err.to_string().contains("unavailable"),
        "historical load: {err}"
    );
    let after = current_head(harness.meta.as_ref(), harness.table.id).await;
    assert_eq!(after.snapshot_path, live.snapshot_path);
    assert_eq!(after.version, Version(2));
    assert_eq!(Harness::scan_rows(handle.as_ref(), &live).await, [1, 2]);
    // A new writer/commit on the live head must still succeed.
    let pending = finish_write(handle.as_ref(), 3, harness.table.schema_version, &[3]).await;
    match fresh
        .committer(Arc::clone(&harness.store))
        .unwrap()
        .commit(harness.table.id, pending, CommitExtras::default())
        .await
        .unwrap()
    {
        CommitOutcome::Committed(result) => assert_eq!(result.version, Version(3)),
        other => panic!("{other:?}"),
    }
    let head = current_head(harness.meta.as_ref(), harness.table.id).await;
    assert_eq!(Harness::scan_rows(handle.as_ref(), &head).await, [1, 2, 3]);
}

#[tokio::test]
async fn historical_load_does_not_clear_current_unavailable_flag() {
    let harness = Harness::memory().await;
    let first = harness.append(1, &[1]).await;
    let second = harness.append(2, &[2]).await;
    assert_eq!(second.version, Version(2));
    let historical = TableHead::new(first.version, first.snapshot_path.clone(), 0);
    let live = current_head(harness.meta.as_ref(), harness.table.id).await;
    let live_bytes = harness
        .store
        .get(&ObjectPath::from(live.snapshot_path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    damage_object(harness.store.as_ref(), &live.snapshot_path, false).await;

    let fresh = ColumnarFormat::new().with_meta(Arc::clone(&harness.meta));
    let handle = fresh
        .open(&harness.table, Arc::clone(&harness.store))
        .unwrap();
    let err = handle.load_snapshot(&live).await.unwrap_err();
    assert_unavailable(&err, "current damaged");
    handle.load_snapshot(&historical).await.unwrap();
    // Restore the current Snapshot so a cleared flag would be visible as a
    // successful load, rather than as another object-missing error.
    harness
        .store
        .put(
            &ObjectPath::from(live.snapshot_path.as_str()),
            live_bytes.into(),
        )
        .await
        .unwrap();
    let again = handle.load_snapshot(&live).await.unwrap_err();
    assert_unavailable(&again, "flag must remain after historical load");
    let after = current_head(harness.meta.as_ref(), harness.table.id).await;
    assert_eq!(after.snapshot_path, live.snapshot_path);
    assert_eq!(after.version, live.version);
}

#[tokio::test]
async fn stale_head_load_failure_does_not_mark_live_table_unavailable() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let table = table_meta(7);
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
    let created = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &created).await;

    let (pending_a, pending_b) = two_pending_writers(&format, &table, Arc::clone(&store)).await;
    format.set_commit_overlay(Arc::new(AdvanceAndDropParent {
        remaining: AtomicU32::new(1),
        meta: Arc::clone(&meta),
        store: Arc::clone(&store),
        table: table.id,
        pending: Mutex::new(Some(pending_b)),
    }));

    match format
        .committer(Arc::clone(&store))
        .unwrap()
        .commit(table.id, pending_a, CommitExtras::default())
        .await
        .unwrap()
    {
        CommitOutcome::Committed(result) => {
            assert_eq!(result.version, Version(2));
            assert_eq!(result.retries, 1);
        }
        other => panic!("expected A to rebase onto the new head, got {other:?}"),
    }
    let live = current_head(meta.as_ref(), table.id).await;
    assert_eq!(live.version, Version(2));
    let rows = Harness::scan_rows(format.open(&table, store).unwrap().as_ref(), &live).await;
    assert_eq!(rows, [1, 2]);
}

struct AdvanceAndDropParent {
    remaining: AtomicU32,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    table: TableId,
    pending: Mutex<Option<PendingCommit>>,
}

#[async_trait]
impl CommitHooks for AdvanceAndDropParent {
    async fn after_head_read(
        &self,
        _table: TableId,
        head: &TableHead,
    ) -> ferrolap_common::Result<AfterHeadRead> {
        if self.remaining.fetch_sub(1, Ordering::SeqCst) != 1 {
            return Ok(AfterHeadRead::Proceed);
        }
        let pending = self
            .pending
            .lock()
            .expect("competing pending")
            .take()
            .expect("competing pending already consumed");
        let committer = MemCommitter::new(Arc::clone(&self.meta), Arc::clone(&self.store));
        match committer
            .commit(self.table, pending, CommitExtras::default())
            .await
            .unwrap()
        {
            CommitOutcome::Committed(result) => assert_eq!(result.version, Version(1)),
            other => panic!("{other:?}"),
        }
        self.store
            .delete(&ObjectPath::from(head.snapshot_path.as_str()))
            .await
            .unwrap();
        Ok(AfterHeadRead::Proceed)
    }
}

#[tokio::test]
async fn local_redb_restart_missing_or_corrupt_is_unavailable() {
    async fn check(kind: &str, corrupt: bool, target: &str) {
        let dir = ScratchDir::new(&format!("local-redb-{kind}"));
        let objects = dir.path().join("objects");
        let meta_path = dir.path().join("meta.redb");
        std::fs::create_dir_all(&objects).unwrap();

        let meta = Arc::new(RedbMetaStore::open(&meta_path).unwrap());
        let store = Arc::new(DurableLocalFileSystem::open(&objects).unwrap());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let meta_store: Arc<dyn MetaStore> = meta.clone();
        let table = table_meta(3);
        let format = ColumnarFormat::new().with_meta(Arc::clone(&meta_store));
        let created = format
            .create(&table, Arc::clone(&object_store))
            .await
            .unwrap();
        publish_head(meta_store.as_ref(), table.id, &created).await;
        let handle = format.open(&table, Arc::clone(&object_store)).unwrap();
        let pending = finish_write(handle.as_ref(), 1, table.schema_version, &[11, 12]).await;
        match format
            .committer(Arc::clone(&object_store))
            .unwrap()
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap()
        {
            CommitOutcome::Committed(result) => assert_eq!(result.version, Version(1)),
            other => panic!("{other:?}"),
        }
        let before = current_head(meta_store.as_ref(), table.id).await;
        let path = recovery_target_path(handle.as_ref(), &before, target).await;

        store.close();
        meta.close();
        drop(handle);
        drop(format);
        drop(object_store);
        drop(meta_store);
        drop(store);
        drop(meta);

        damage_local_file(&objects, &path, corrupt);

        let meta = Arc::new(RedbMetaStore::open(&meta_path).unwrap());
        let store = Arc::new(DurableLocalFileSystem::open(&objects).unwrap());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let meta_store: Arc<dyn MetaStore> = meta.clone();
        let format = ColumnarFormat::new().with_meta(Arc::clone(&meta_store));
        let head = current_head(meta_store.as_ref(), table.id).await;
        assert_eq!(head.version, before.version);
        assert_eq!(head.snapshot_path, before.snapshot_path);
        assert_eq!(head.data_epoch, before.data_epoch);

        let handle = format.open(&table, Arc::clone(&object_store)).unwrap();
        let err = handle.load_snapshot(&head).await.unwrap_err();
        assert_unavailable(&err, kind);
        let after = current_head(meta_store.as_ref(), table.id).await;
        assert_eq!(after.snapshot_path, before.snapshot_path);
        assert_eq!(after.version, before.version);
        assert_eq!(after.data_epoch, before.data_epoch);

        let again = handle.load_snapshot(&head).await.unwrap_err();
        assert!(again.to_string().contains("unavailable"));
        store.close();
        meta.close();
    }

    check("missing snapshot", false, "snapshot").await;
    check("corrupt snapshot", true, "snapshot").await;
    check("missing manifest", false, "manifest").await;
    check("corrupt manifest", true, "manifest").await;
}

#[tokio::test]
async fn snapshot_cache_avoids_rereading_the_published_file() {
    let harness = Harness::memory().await;
    let result = harness.append(1, &[6]).await;
    assert!(harness.format.cache_len() >= 1);
    harness
        .store
        .delete(&ObjectPath::from(result.snapshot_path.as_str()))
        .await
        .unwrap();
    let head = current_head(harness.meta.as_ref(), harness.table.id).await;
    let loaded = harness.handle().load_snapshot(&head).await.unwrap();
    assert_eq!(loaded.snapshot.version, Version(1));
}

#[tokio::test]
async fn duplicate_suite_write_then_read_on_memory_and_local() {
    async fn run(meta: Arc<dyn MetaStore>, store: Arc<dyn ObjectStore>) {
        let table = table_meta(9);
        let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
        let head = format.create(&table, Arc::clone(&store)).await.unwrap();
        publish_head(meta.as_ref(), table.id, &head).await;
        let handle = format.open(&table, Arc::clone(&store)).unwrap();
        let committer = Arc::new(format.committer(Arc::clone(&store)).unwrap());
        let suite = DuplicateSuite::new(
            table.id,
            table.schema_version,
            meta,
            handle,
            committer.clone(),
            committer,
        );
        suite.write_then_read_consistent().await;
    }

    run(
        Arc::new(MemMetaStore::default()),
        Arc::new(object_store::memory::InMemory::new()),
    )
    .await;

    let dir = ScratchDir::new("suite-local");
    run(
        Arc::new(MemMetaStore::default()),
        Arc::new(DurableLocalFileSystem::open(dir.path()).unwrap()),
    )
    .await;
}
