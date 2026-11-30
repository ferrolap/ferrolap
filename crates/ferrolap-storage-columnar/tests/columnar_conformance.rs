//! 列存 + memory / 列存 + local 上重跑存储一致性套件（M4-01）及
//! `changes_between` 版本边界（M4-D08）；列存 + S3（本机 MinIO，经产品后端工厂）
//! 的同一套用例标 `#[ignore]`（M4-04）。

use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, BucketScheme, ColumnMeta, CommitExtras, IdSequence, KeyRange, LeaseId, LeaseInfo,
    ListCursor, ListPage, MemMetaStore, MetaLimits, MetaOp, MetaResult, MetaStore, ReadOptions,
    Revision, WatchStart, WatchStream, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, TableId, TxnId, Version};
use ferrolap_storage_api::conformance::DuplicateSuite;
use ferrolap_storage_api::{
    CommitHooks, CommitOp, CommitOutcome, Committer, DurableLocalFileSystem, MemCommitter,
    PendingCommit, TableFormat, TableHandle, TableHead, WriteOptions, WriteSource,
    decode_table_head, initial_head_extras,
};
use ferrolap_storage_columnar::ColumnarFormat;
use ferrolap_types::LogicalType;
use futures::{TryStreamExt, future::join_all};
use object_store::{ObjectStore, ObjectStoreExt};
use proptest::prelude::*;
use proptest::test_runner::TestRunner;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m4-suite-{tag}-{}-{nanos}",
            std::process::id()
        ));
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
    let mut table = ferrolap_catalog::TableMeta::duplicate_column(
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
    );
    table.bucket_scheme = BucketScheme::Random { buckets: 1 };
    table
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
            ferrolap_catalog::MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            ferrolap_catalog::MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    meta.write_batch(ops).await.unwrap();
}

async fn open_suite(meta: Arc<dyn MetaStore>, store: Arc<dyn ObjectStore>) -> DuplicateSuite {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let table = table_meta(NEXT.fetch_add(1, Ordering::Relaxed));
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;
    let handle = format.open(&table, Arc::clone(&store)).unwrap();
    let committer = Arc::new(format.committer(Arc::clone(&store)).unwrap());
    DuplicateSuite::new(
        table.id,
        table.schema_version,
        meta,
        handle,
        committer.clone(),
        committer,
    )
}

/// 统计表头 CAS `write_batch` 次数。列存提交持表级锁，不能用原套件那种
/// 多任务一起卡在 `write_batch` 的栅栏（会与表锁死锁），只计次数即可证明重试。
struct CountingMeta {
    store: Arc<MemMetaStore>,
    attempts: AtomicUsize,
    arm_conflict: AtomicBool,
    injected: AtomicUsize,
}

impl CountingMeta {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            store: Arc::new(MemMetaStore::new()),
            attempts: AtomicUsize::new(0),
            arm_conflict: AtomicBool::new(false),
            injected: AtomicUsize::new(0),
        })
    }

    fn arm_conflict(&self) {
        self.arm_conflict.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl MetaStore for CountingMeta {
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        if self.arm_conflict.load(Ordering::SeqCst) {
            for op in &ops {
                if let MetaOp::Expect { key, .. } = op
                    && key.0.starts_with(b"t/head/")
                    && self.injected.fetch_add(1, Ordering::SeqCst) == 0
                {
                    let actual = self
                        .store
                        .get(key.0.as_ref(), ReadOptions::default())
                        .await?;
                    return Ok(BatchOutcome::Conflict {
                        key: key.clone(),
                        actual,
                    });
                }
            }
        }
        self.store.write_batch(ops).await
    }

    async fn get(&self, key: &[u8], opts: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.store.get(key, opts).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opts: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.store.list(range, limit, cursor, opts).await
    }

    async fn next_id(&self, seq: IdSequence, count: u64) -> MetaResult<Range<u64>> {
        self.store.next_id(seq, count).await
    }

    fn limits(&self) -> MetaLimits {
        self.store.limits()
    }

    async fn get_many(
        &self,
        keys: &[ferrolap_catalog::MetaKey],
        opts: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.store.get_many(keys, opts).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.store.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.store.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.store.lease_revoke(id).await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.store.watch(range, start).await
    }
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

async fn finish_rows(
    handle: &dyn TableHandle,
    txn: u64,
    schema_version: u32,
    rows: &[i64],
) -> PendingCommit {
    let mut writer = handle
        .writer(TxnId(txn), write_opts(schema_version))
        .await
        .unwrap();
    if !rows.is_empty() {
        writer.write(batch(rows)).await.unwrap();
    }
    writer.finish().await.unwrap()
}

async fn scan_ids(handle: &dyn TableHandle, meta: &dyn MetaStore, table: TableId) -> Vec<i64> {
    let raw = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    let snapshot = handle.load_snapshot(&head).await.unwrap();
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

struct CompetingInsert {
    remaining: AtomicU32,
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
    table: TableId,
    pending: Mutex<Option<PendingCommit>>,
}

#[async_trait]
impl CommitHooks for CompetingInsert {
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
            CommitOutcome::Committed(result) => {
                assert_eq!(result.version, Version(1));
                Ok(())
            }
            other => panic!("competitor must commit, got {other:?}"),
        }
    }
}

async fn run_deterministic(meta: Arc<dyn MetaStore>, store: Arc<dyn ObjectStore>) {
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .write_then_read_consistent()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .bound_snapshot_isolated()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .commit_is_atomic_with_extras()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .abort_is_invisible()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .versions_increase_monotonically()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .changes_between_equal_versions()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .changes_between_rejects_reverse_range()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .changes_between_rejects_missing_version()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .changes_between_rejects_end_past_head()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .changes_between_crosses_truncate()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .version_zero_is_readable_and_empty()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .epoch_change_conflict_is_not_retryable()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .noncompact_table_head_cas_uses_original_bytes()
        .await;
    open_suite(Arc::clone(&meta), Arc::clone(&store))
        .await
        .scan_applies_column_ids_buckets_and_safe_limits()
        .await;
    truncate_retries_after_same_epoch_insert(Arc::clone(&meta), Arc::clone(&store)).await;
}

async fn truncate_retries_after_same_epoch_insert(
    meta: Arc<dyn MetaStore>,
    store: Arc<dyn ObjectStore>,
) {
    static NEXT: AtomicU64 = AtomicU64::new(10_000);
    let table = table_meta(NEXT.fetch_add(1, Ordering::Relaxed));
    let format = ColumnarFormat::new().with_meta(Arc::clone(&meta));
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;
    let handle = format.open(&table, Arc::clone(&store)).unwrap();
    let mut truncate = finish_rows(handle.as_ref(), 1, table.schema_version, &[]).await;
    truncate.op = CommitOp::Truncate;
    let insert = finish_rows(handle.as_ref(), 2, table.schema_version, &[7]).await;
    format.set_commit_overlay(Arc::new(CompetingInsert {
        remaining: AtomicU32::new(1),
        meta: Arc::clone(&meta),
        store: Arc::clone(&store),
        table: table.id,
        pending: Mutex::new(Some(insert)),
    }));
    let result = match format
        .committer(Arc::clone(&store))
        .unwrap()
        .commit(table.id, truncate, CommitExtras::default())
        .await
        .unwrap()
    {
        CommitOutcome::Committed(result) => result,
        other => panic!("expected truncate to commit, got {other:?}"),
    };
    assert_eq!(result.base_version, Version(0));
    assert_eq!(result.version, Version(2));
    assert_eq!(result.retries, 1);
    let raw = meta
        .get(table_head_key(table.id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    assert_eq!(head.data_epoch, 1);
    let snapshot = handle.load_snapshot(&head).await.unwrap();
    assert_eq!(snapshot.snapshot.parent_version, Some(Version(1)));
    assert!(
        scan_ids(handle.as_ref(), meta.as_ref(), table.id)
            .await
            .is_empty()
    );
}

async fn run_concurrent_with_cas_retries(meta: Arc<CountingMeta>, store: Arc<dyn ObjectStore>) {
    let counted: Arc<dyn MetaStore> = meta.clone();
    static NEXT: AtomicU64 = AtomicU64::new(20_000);
    let table = table_meta(NEXT.fetch_add(1, Ordering::Relaxed));
    let format = ColumnarFormat::new().with_meta(Arc::clone(&counted));
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(counted.as_ref(), table.id, &head).await;
    meta.arm_conflict();
    let handle = format.open(&table, Arc::clone(&store)).unwrap();
    let committer = format.committer(Arc::clone(&store)).unwrap();
    let pending = join_all((1..=6).map(|txn| {
        let handle = Arc::clone(&handle);
        let schema = table.schema_version;
        async move { finish_rows(handle.as_ref(), txn, schema, &[txn as i64, txn as i64]).await }
    }))
    .await;
    let outcomes = tokio::time::timeout(
        Duration::from_secs(20),
        join_all(pending.into_iter().map(|pending| {
            let committer = &committer;
            let table = table.id;
            async move {
                committer
                    .commit(table, pending, CommitExtras::default())
                    .await
            }
        })),
    )
    .await
    .expect("concurrent Duplicate commits timed out");
    let mut retries = 0u32;
    let mut expected = Vec::new();
    for (row, outcome) in (1i64..).zip(outcomes) {
        match outcome.unwrap() {
            CommitOutcome::Committed(result) => {
                retries = retries.saturating_add(result.retries);
                expected.extend([row, row]);
            }
            other => panic!("unexpected commit outcome {other:?}"),
        }
    }
    expected.sort_unstable();
    assert!(
        meta.injected.load(Ordering::SeqCst) >= 1,
        "first table-head CAS must be turned into a conflict"
    );
    assert!(
        retries >= 1,
        "must observe a real table-head CAS retry, retries={retries}"
    );
    assert_eq!(
        scan_ids(handle.as_ref(), counted.as_ref(), table.id).await,
        expected
    );
}

fn sequence_config() -> ProptestConfig {
    let mut config = ProptestConfig::with_cases(256);
    config.source_file = Some(file!());
    config.failure_persistence = Some(Box::new(proptest::test_runner::FileFailurePersistence::Off));
    config.rng_seed = proptest::test_runner::RngSeed::Fixed(0x4d34_01c0);
    config
}

fn run_generated_sequences(meta: Arc<dyn MetaStore>, store: Arc<dyn ObjectStore>) {
    let mut runner = TestRunner::new(sequence_config());
    runner
        .run(
            &prop::collection::vec((any::<u8>(), any::<i64>()), 0..24),
            |operations| {
                let meta = Arc::clone(&meta);
                let store = Arc::clone(&store);
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(async {
                        open_suite(meta, store)
                            .await
                            .operation_sequence_matches_model(&operations)
                            .await;
                    });
                Ok(())
            },
        )
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_suite_on_columnar_memory() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    run_deterministic(Arc::clone(&meta), Arc::clone(&store)).await;
    let gate = CountingMeta::new();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    run_concurrent_with_cas_retries(gate, store).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn duplicate_suite_on_columnar_local() {
    let dir = ScratchDir::new("local");
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store: Arc<dyn ObjectStore> = Arc::new(DurableLocalFileSystem::open(dir.path()).unwrap());
    run_deterministic(Arc::clone(&meta), Arc::clone(&store)).await;
    let gate = CountingMeta::new();
    let store: Arc<dyn ObjectStore> = Arc::new(DurableLocalFileSystem::open(dir.path()).unwrap());
    run_concurrent_with_cas_retries(gate, store).await;
}

#[test]
fn operation_sequence_matches_model_on_columnar_memory() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    run_generated_sequences(meta, store);
}

#[test]
fn operation_sequence_matches_model_on_columnar_local() {
    let dir = ScratchDir::new("seq-local");
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store: Arc<dyn ObjectStore> = Arc::new(DurableLocalFileSystem::open(dir.path()).unwrap());
    run_generated_sequences(meta, store);
}

/// 本机 MinIO 上经产品后端工厂（含 FencedObjectStore）构造的 S3 对象存储，前缀
/// 用 UUIDv7 随机生成。被显式运行但缺少环境变量时直接失败，不静默跳过。
fn minio_store(tag: &str) -> Arc<dyn ObjectStore> {
    let var = |name: &str| {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} must be set for the ignored S3 tests"))
    };
    var("AWS_ACCESS_KEY_ID");
    var("AWS_SECRET_ACCESS_KEY");
    let storage = ferrolap_common::StorageConfig {
        backend: ferrolap_common::StorageBackend::S3,
        s3: Some(ferrolap_common::StorageS3Config {
            endpoint: var("FERROLAP_TEST_S3_ENDPOINT"),
            bucket: var("FERROLAP_TEST_S3_BUCKET"),
            prefix: format!("columnar-{tag}-{}", uuid::Uuid::now_v7()),
            region: "us-east-1".to_owned(),
            allow_http: false,
        }),
        ..Default::default()
    };
    ferrolap_storage_api::build_object_store(&storage).unwrap()
}

/// 尽力删除前缀下的全部对象：单个删除失败不中断，列举失败直接返回。
async fn purge_best_effort(store: Arc<dyn ObjectStore>) {
    let Ok(paths) = store
        .list(None)
        .map_ok(|meta| meta.location)
        .try_collect::<Vec<_>>()
        .await
    else {
        return;
    };
    for path in paths {
        let _ = store.delete(&path).await;
    }
}

/// 用例前缀守卫：Drop 时（含断言失败的 panic 展开）在独立线程上尽力清理前缀，
/// 不掩盖原始失败。成功路径调用 [`PrefixGuard::purge`] 并确认前缀已空。
struct PrefixGuard(Arc<dyn ObjectStore>);

impl PrefixGuard {
    async fn purge(&self) {
        purge_best_effort(Arc::clone(&self.0)).await;
        let left: Vec<_> = self.0.list(None).try_collect().await.unwrap();
        assert!(
            left.is_empty(),
            "objects left under the test prefix: {left:?}"
        );
    }
}

impl Drop for PrefixGuard {
    fn drop(&mut self) {
        let store = Arc::clone(&self.0);
        let _ = std::thread::spawn(move || {
            if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                runtime.block_on(purge_best_effort(store));
            }
        })
        .join();
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "需要本机 MinIO：FERROLAP_TEST_S3_ENDPOINT / _BUCKET 与 AWS 凭据环境变量"]
async fn s3_duplicate_suite_on_columnar_minio() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store = minio_store("suite");
    let guard = PrefixGuard(Arc::clone(&store));
    run_deterministic(Arc::clone(&meta), Arc::clone(&store)).await;
    guard.purge().await;
    let gate = CountingMeta::new();
    let store = minio_store("concurrent");
    let guard = PrefixGuard(Arc::clone(&store));
    run_concurrent_with_cas_retries(gate, Arc::clone(&store)).await;
    guard.purge().await;
}

#[test]
#[ignore = "需要本机 MinIO：FERROLAP_TEST_S3_ENDPOINT / _BUCKET 与 AWS 凭据环境变量"]
fn s3_operation_sequence_matches_model_on_columnar_minio() {
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::default());
    let store = minio_store("seq");
    let guard = PrefixGuard(Arc::clone(&store));
    run_generated_sequences(meta, Arc::clone(&store));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(guard.purge());
}
