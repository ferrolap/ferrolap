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
use crate::{MemCommitter, MemEngine, MetaOp, TableFormat, initial_head_extras};

async fn fixture(gate: Option<&Arc<CommitGate>>) -> DuplicateSuite {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta = gate.map_or_else(|| Arc::new(MemMetaStore::new()), |gate| gate.store.clone());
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
    let commit_meta: Arc<dyn MetaStore> = match gate {
        Some(gate) => gate.clone(),
        None => meta.clone(),
    };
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
