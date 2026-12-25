use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_catalog::{
    BatchOutcome, CatalogStore, ColumnMeta, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor,
    ListPage, MemMetaStore, MetaCatalogStore, MetaLimits, MetaResult, Revision, WatchStart,
    WatchStream,
};
use ferrolap_common::ColumnId;
use ferrolap_types::LogicalType;
use object_store::{ObjectStore, memory::InMemory};
use proptest::prelude::*;
use tokio::sync::{Barrier, mpsc, oneshot};

use super::*;
use crate::{MemCommitter, MemEngine, MetaOp, TableFormat, TableHead, initial_head_extras};

async fn fixture(gate: Option<&Arc<CommitGate>>) -> DuplicateSuite {
    let meta = gate.map_or_else(|| Arc::new(MemMetaStore::new()), |gate| gate.store.clone());
    let commit_meta: Arc<dyn MetaStore> = match gate {
        Some(gate) => gate.clone(),
        None => meta.clone(),
    };
    fixture_on(meta, commit_meta).await
}

/// 建一张 Duplicate 表；Committer 经 `commit_meta` 提交，其余读写直接用 `meta`。
async fn fixture_on(meta: Arc<MemMetaStore>, commit_meta: Arc<dyn MetaStore>) -> DuplicateSuite {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let catalog = MetaCatalogStore::new(meta.clone());
    let db = catalog.create_database("db").await.unwrap();
    let table = catalog.allocate_table_id().await.unwrap();
    let table = ferrolap_catalog::TableMeta::duplicate_column(
        table,
        db,
        "t",
        vec![ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: false,
            comment: None,
        }],
    );
    let engine = MemEngine::column(store.clone(), meta.clone());
    let head = engine.create(&table, store.clone()).await.unwrap();
    catalog
        .create_table(
            db,
            table.clone(),
            initial_head_extras(table.id, &head).unwrap(),
        )
        .await
        .unwrap();
    let committer = Arc::new(MemCommitter::new(commit_meta, store.clone()));
    let handle = engine.open(&table, store).unwrap();
    DuplicateSuite::new(
        table.id,
        table.schema_version,
        meta,
        handle,
        committer.clone(),
        committer,
    )
}

macro_rules! mem_cases {
    ($($case:ident),+ $(,)?) => {$(
        #[tokio::test]
        async fn $case() {
            fixture(None).await.$case().await;
        }
    )+};
}

mem_cases!(
    write_then_read_consistent,
    bound_snapshot_isolated,
    commit_is_atomic_with_extras,
    abort_is_invisible,
    versions_increase_monotonically,
    changes_between_equal_versions,
    changes_between_rejects_reverse_range,
    changes_between_rejects_missing_version,
    changes_between_rejects_end_past_head,
    changes_between_crosses_truncate,
    version_zero_is_readable_and_empty,
    noncompact_table_head_cas_uses_original_bytes,
    scan_applies_column_ids_buckets_and_safe_limits,
);

#[tokio::test]
async fn concurrent_duplicate_commits_keep_successful_rows() {
    let gate = Arc::new(CommitGate::new(6));
    let suite = fixture(Some(&gate)).await;
    tokio::time::timeout(
        Duration::from_secs(10),
        suite.concurrent_duplicate_commits_keep_successful_rows(),
    )
    .await
    .unwrap();
    assert!(
        gate.attempts.load(Ordering::Relaxed) > 6,
        "head CAS should retry"
    );
}

#[tokio::test]
async fn epoch_change_conflict_is_not_retryable() {
    let gate = Arc::new(CommitGate::new(1));
    fixture(Some(&gate))
        .await
        .epoch_change_conflict_is_not_retryable()
        .await;
    assert_eq!(
        gate.attempts.load(Ordering::Relaxed),
        1,
        "only truncate submits a metadata batch"
    );
}

#[tokio::test]
async fn truncate_retries_after_same_epoch_insert() {
    let (gate, mut attempts) = CommitGate::controlled();
    let gate = Arc::new(gate);
    let suite = fixture(Some(&gate)).await;
    let mut truncate = suite.prepare(1, &[]).await;
    truncate.op = CommitOp::Truncate;
    let insert = suite.prepare(2, &[&[7]]).await;
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(suite.commit(truncate, CommitExtras::default()), async {
            let resume = attempts.recv().await.unwrap();
            // Let the INSERT batch through before allowing TRUNCATE's first CAS.
            let (insert, ()) = tokio::join!(suite.commit(insert, CommitExtras::default()), async {
                attempts.recv().await.unwrap().send(()).unwrap()
            });
            assert_eq!(committed(insert).version, Version(1));
            assert_eq!(rows(suite.reader().await.as_ref()).await, [7]);
            resume.send(()).unwrap();
            attempts.recv().await.unwrap().send(()).unwrap();
        })
    })
    .await
    .unwrap();
    let result = committed(outcome);
    assert_eq!(result.base_version, Version(0));
    assert_eq!(result.version, Version(2));
    assert_eq!(result.retries, 1);
    let head = decode_table_head(&suite.get(&table_head_key(suite.table)).await.unwrap()).unwrap();
    assert_eq!(head.data_epoch, 1);
    let snapshot = suite.handle.load_snapshot(&head).await.unwrap();
    assert_eq!(snapshot.snapshot.parent_version, Some(Version(1)));
    assert!(rows(suite.reader().await.as_ref()).await.is_empty());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn operation_sequence_matches_model(operations in prop::collection::vec((any::<u8>(), any::<i64>()), 0..24)) {
        tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
            fixture(None).await.operation_sequence_matches_model(&operations).await;
        });
    }
}

// Holds the first wave immediately before their conditional batches so all
// see the same version even when both in-memory stores complete without yielding.
pub(crate) struct CommitGate {
    pub(crate) store: Arc<MemMetaStore>,
    attempts: AtomicUsize,
    first_wave: usize,
    barrier: Barrier,
    pause: Option<mpsc::Sender<oneshot::Sender<()>>>,
}

impl CommitGate {
    fn new(first_wave: usize) -> Self {
        Self {
            store: Arc::new(MemMetaStore::new()),
            attempts: AtomicUsize::new(0),
            first_wave,
            barrier: Barrier::new(first_wave),
            pause: None,
        }
    }

    pub(crate) fn controlled() -> (Self, mpsc::Receiver<oneshot::Sender<()>>) {
        let (pause, attempts) = mpsc::channel(1);
        (
            Self {
                pause: Some(pause),
                ..Self::new(1)
            },
            attempts,
        )
    }
}

#[async_trait]
impl MetaStore for CommitGate {
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        if self.attempts.fetch_add(1, Ordering::Relaxed) < self.first_wave {
            self.barrier.wait().await;
        }
        if let Some(pause) = &self.pause {
            let (resume, paused) = oneshot::channel();
            pause.send(resume).await.unwrap();
            paused.await.unwrap();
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
        keys: &[MetaKey],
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

#[tokio::test]
async fn final_ext_is_visible_after_real_committer() {
    use std::time::Duration;

    use ferrolap_catalog::{BeginTxn, MetaTxnManager, TxnKind, TxnManager, TxnOwner, TxnState};
    use ferrolap_common::DbId;

    let suite = fixture(None).await;
    let manager = MetaTxnManager::new(
        Arc::clone(&suite.meta),
        TxnOwner {
            node_id: 1,
            incarnation: 1,
        },
        Arc::new(|| 1_000_u64),
        Duration::from_secs(30),
    );
    let initial = Bytes::from_static(br#"{"loaded_rows":0}"#);
    let final_ext = Bytes::from_static(br#"{"loaded_rows":1}"#);
    let handle = manager
        .begin(BeginTxn {
            db: DbId(1),
            tables: vec![suite.table],
            kind: TxnKind::StreamLoad,
            label: Some("load".to_owned()),
            timeout: Duration::from_secs(30),
            ext: initial,
        })
        .await
        .unwrap();
    let pending = suite.prepare(handle.txn().0, &[&[7]]).await;
    let outcome = suite
        .committer
        .commit(
            suite.table,
            pending,
            manager
                .commit_extras_with_ext(&handle, final_ext.clone())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));
    let info = manager.get(handle.txn()).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Visible);
    assert_eq!(info.ext, final_ext);
    let raw = suite
        .meta
        .get(
            table_head_key(suite.table).as_slice(),
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_table_head(&raw).unwrap().version, Version(1));
}

/// `OutcomeUnknown` 注入方式（存储设计 §5.5「提交结果不明时的回读」）。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Unknown {
    /// 不注入。
    Off,
    /// 不应用批次，直接返回 `OutcomeUnknown`（例如 redb 先行的租约回收提交失败）。
    BeforeApply,
    /// 批次已生效后返回 `OutcomeUnknown`。
    AfterApply,
    /// 批次已生效，返回 `OutcomeUnknown`，随后回读表头失败一次。
    AfterApplyRereadFails,
    /// 批次已生效后表头被改成既非新值也非旧值的合法表头。
    AfterApplyHeadMismatch,
    /// 批次已生效后表头被删除（如并发 DROP）。
    AfterApplyHeadDropped,
}

/// 只拦截带表头 `Expect` 的提交批次，其余操作直通 `MemMetaStore`。
struct UnknownMeta {
    store: Arc<MemMetaStore>,
    mode: std::sync::Mutex<Unknown>,
    head_batches: AtomicUsize,
    fail_head_get: std::sync::atomic::AtomicBool,
}

impl UnknownMeta {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            store: Arc::new(MemMetaStore::new()),
            mode: std::sync::Mutex::new(Unknown::Off),
            head_batches: AtomicUsize::new(0),
            fail_head_get: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn set(&self, mode: Unknown) {
        *self.mode.lock().unwrap() = mode;
        self.head_batches.store(0, Ordering::SeqCst);
    }

    fn head_batches(&self) -> usize {
        self.head_batches.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MetaStore for UnknownMeta {
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        let head = ops.iter().find_map(|op| match op {
            MetaOp::Expect { key, .. } if key.as_slice().starts_with(b"t/head/") => {
                Some(key.clone())
            }
            _ => None,
        });
        let mode = *self.mode.lock().unwrap();
        let Some(key) = head.filter(|_| mode != Unknown::Off) else {
            return self.store.write_batch(ops).await;
        };
        self.head_batches.fetch_add(1, Ordering::SeqCst);
        if mode == Unknown::BeforeApply {
            return Err(ferrolap_catalog::MetaError::OutcomeUnknown);
        }
        let outcome = self.store.write_batch(ops).await?;
        assert!(
            matches!(outcome, BatchOutcome::Applied { .. }),
            "the injected batch must really apply: {outcome:?}"
        );
        match mode {
            Unknown::AfterApplyRereadFails => {
                self.fail_head_get.store(true, Ordering::SeqCst);
            }
            Unknown::AfterApplyHeadMismatch => {
                let raw = self
                    .store
                    .get(key.as_slice(), ReadOptions::default())
                    .await?
                    .unwrap();
                let applied = decode_table_head(&raw).unwrap();
                let other = TableHead::new(
                    applied.version,
                    applied
                        .snapshot_path
                        .replace("/snapshot/", "/snapshot/other-"),
                    applied.data_epoch,
                );
                let outcome = self
                    .store
                    .write_batch(vec![MetaOp::Put {
                        key,
                        value: crate::encode_table_head(&other).unwrap().into(),
                    }])
                    .await?;
                assert!(matches!(outcome, BatchOutcome::Applied { .. }));
            }
            Unknown::AfterApplyHeadDropped => {
                let outcome = self.store.write_batch(vec![MetaOp::Delete { key }]).await?;
                assert!(matches!(outcome, BatchOutcome::Applied { .. }));
            }
            _ => {}
        }
        Err(ferrolap_catalog::MetaError::OutcomeUnknown)
    }

    async fn get(&self, key: &[u8], opts: ReadOptions) -> MetaResult<Option<Bytes>> {
        if key.starts_with(b"t/head/") && self.fail_head_get.swap(false, Ordering::SeqCst) {
            return Err(ferrolap_catalog::MetaError::Unavailable);
        }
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
        keys: &[MetaKey],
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

async fn unknown_fixture() -> (Arc<UnknownMeta>, DuplicateSuite) {
    let meta = UnknownMeta::new();
    let suite = fixture_on(meta.store.clone(), meta.clone()).await;
    (meta, suite)
}

async fn current_head(suite: &DuplicateSuite) -> TableHead {
    decode_table_head(&suite.get(&table_head_key(suite.table)).await.unwrap()).unwrap()
}

fn unknown_txn_manager(suite: &DuplicateSuite) -> ferrolap_catalog::MetaTxnManager<dyn MetaStore> {
    ferrolap_catalog::MetaTxnManager::new(
        Arc::clone(&suite.meta),
        ferrolap_catalog::TxnOwner {
            node_id: 1,
            incarnation: 1,
        },
        Arc::new(|| 1_000_u64),
        Duration::from_secs(30),
    )
}

async fn begin_insert(
    manager: &ferrolap_catalog::MetaTxnManager<dyn MetaStore>,
    suite: &DuplicateSuite,
) -> ferrolap_catalog::TxnHandle {
    use ferrolap_catalog::{BeginTxn, TxnKind, TxnManager};
    manager
        .begin(BeginTxn {
            db: ferrolap_common::DbId(1),
            tables: vec![suite.table],
            kind: TxnKind::Insert,
            label: None,
            timeout: Duration::from_secs(30),
            ext: Bytes::new(),
        })
        .await
        .unwrap()
}

/// 批次已生效后 `OutcomeUnknown`：回读表头等于本轮新值，按已生效返回
/// `Committed`，事务记录为 VISIBLE，不重放批次。
#[tokio::test]
async fn unknown_outcome_after_apply_rereads_head_and_commits() {
    use ferrolap_catalog::{TxnManager, TxnState};

    let (meta, suite) = unknown_fixture().await;
    let manager = unknown_txn_manager(&suite);
    let handle = begin_insert(&manager, &suite).await;
    let pending = suite.prepare(handle.txn().0, &[&[7]]).await;
    meta.set(Unknown::AfterApply);
    let outcome = suite
        .committer
        .commit(suite.table, pending, manager.commit_extras(&handle))
        .await
        .expect("the applied batch is reported as committed");
    let result = committed(outcome);
    assert_eq!(result.version, Version(1));
    assert_eq!(result.retries, 0);
    assert_eq!(meta.head_batches(), 1, "OutcomeUnknown is not replayed");
    let head = current_head(&suite).await;
    assert_eq!(head.version, Version(1));
    assert_eq!(head.snapshot_path, result.snapshot_path);
    let info = manager.get(handle.txn()).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Visible);
    meta.set(Unknown::Off);
    assert_eq!(rows(suite.reader().await.as_ref()).await, [7]);
}

/// 批次未生效就返回 `OutcomeUnknown`：回读表头仍等于本轮 `Expect` 的旧值，
/// 返回可重试的 `Internal`（不是 `Conflict`），不在本轮重试；调用方 abort 后
/// 重新提交恰好写入一次。
#[tokio::test]
async fn unknown_outcome_before_apply_is_retryable_internal() {
    use ferrolap_catalog::{AbortReason, TxnManager, TxnState};

    let (meta, suite) = unknown_fixture().await;
    let manager = unknown_txn_manager(&suite);
    let handle = begin_insert(&manager, &suite).await;
    let txn = handle.txn();
    let pending = suite.prepare(txn.0, &[&[7]]).await;
    let before = current_head(&suite).await;
    meta.set(Unknown::BeforeApply);
    let error = suite
        .committer
        .commit(suite.table, pending, manager.commit_extras(&handle))
        .await
        .expect_err("the batch did not apply");
    assert_eq!(error.kind(), &ErrorKind::Internal, "{error}");
    assert!(error.retryable(), "{error}");
    assert!(error.message().contains("未生效"), "{error}");
    assert_eq!(meta.head_batches(), 1, "not retried within the commit");
    assert_eq!(current_head(&suite).await, before);
    assert_eq!(
        manager.get(txn).await.unwrap().unwrap().state,
        TxnState::Prepare
    );
    manager
        .abort(
            handle,
            AbortReason {
                message: error.message().to_owned(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        manager.get(txn).await.unwrap().unwrap().state,
        TxnState::Aborted
    );

    meta.set(Unknown::Off);
    assert!(rows(suite.reader().await.as_ref()).await.is_empty());
    let retry = begin_insert(&manager, &suite).await;
    let pending = suite.prepare(retry.txn().0, &[&[7]]).await;
    let outcome = suite
        .committer
        .commit(suite.table, pending, manager.commit_extras(&retry))
        .await
        .unwrap();
    assert_eq!(committed(outcome).version, Version(1));
    assert_eq!(rows(suite.reader().await.as_ref()).await, [7]);
}

/// 批次已生效、回读表头失败：结果不明，返回不可重试的 `Internal`，不重放；
/// 故障解除后数据可见。
#[tokio::test]
async fn unknown_outcome_with_failed_reread_is_not_retryable() {
    let (meta, suite) = unknown_fixture().await;
    let pending = suite.prepare(1, &[&[7]]).await;
    meta.set(Unknown::AfterApplyRereadFails);
    let error = suite
        .committer
        .commit(suite.table, pending, CommitExtras::default())
        .await
        .expect_err("the re-read fails");
    assert_eq!(error.kind(), &ErrorKind::Internal, "{error}");
    assert!(!error.retryable(), "{error}");
    assert!(error.message().contains("提交结果不明"), "{error}");
    assert_eq!(meta.head_batches(), 1, "OutcomeUnknown is not replayed");
    meta.set(Unknown::Off);
    assert_eq!(current_head(&suite).await.version, Version(1));
    assert_eq!(rows(suite.reader().await.as_ref()).await, [7]);
}

/// 回读到的表头既不是本轮新值也不是旧值：结果不明，不可重试的 `Internal`。
#[tokio::test]
async fn unknown_outcome_with_foreign_head_is_not_retryable() {
    let (meta, suite) = unknown_fixture().await;
    let pending = suite.prepare(1, &[&[7]]).await;
    meta.set(Unknown::AfterApplyHeadMismatch);
    let error = suite
        .committer
        .commit(suite.table, pending, CommitExtras::default())
        .await
        .expect_err("the head matches neither value");
    assert_eq!(error.kind(), &ErrorKind::Internal, "{error}");
    assert!(!error.retryable(), "{error}");
    assert!(error.message().contains("表头与本轮不符"), "{error}");
    assert_eq!(meta.head_batches(), 1);
}

/// 回读时表头已不存在（表已 DROP）：返回 `TableNotFound`。
#[tokio::test]
async fn unknown_outcome_with_missing_head_is_table_not_found() {
    let (meta, suite) = unknown_fixture().await;
    let pending = suite.prepare(1, &[&[7]]).await;
    meta.set(Unknown::AfterApplyHeadDropped);
    let error = suite
        .committer
        .commit(suite.table, pending, CommitExtras::default())
        .await
        .expect_err("the head is gone");
    assert_eq!(error.kind(), &ErrorKind::TableNotFound, "{error}");
    assert_eq!(meta.head_batches(), 1);
}

/// TRUNCATE 的 extras 为空、没有事务记录可读，表头是唯一证据：已生效时同样
/// 返回 `Committed`，`data_epoch` 前进。
#[tokio::test]
async fn truncate_unknown_outcome_after_apply_commits() {
    let (meta, suite) = unknown_fixture().await;
    suite.append(1, &[7]).await;
    let mut pending = suite.prepare(2, &[]).await;
    pending.op = CommitOp::Truncate;
    meta.set(Unknown::AfterApply);
    let outcome = suite
        .committer
        .commit(suite.table, pending, CommitExtras::default())
        .await
        .expect("the applied TRUNCATE is reported as committed");
    assert_eq!(committed(outcome).version, Version(2));
    assert_eq!(meta.head_batches(), 1);
    meta.set(Unknown::Off);
    let head = current_head(&suite).await;
    assert_eq!(head.version, Version(2));
    assert_eq!(head.data_epoch, 1);
    assert!(rows(suite.reader().await.as_ref()).await.is_empty());
}
