//! Persistent-path INSERT tests. `GatedStore` wraps `MemMetaStore` so the engine
//! takes the non-memory path, and can hold one batch the way redb waits for its
//! write lock.

use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, CatalogStore, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor, ListPage,
    MemMetaStore, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore, ReadOptions, Revision,
    TxnManager, TxnState, WatchStart, WatchStream, table_head_key,
};
use ferrolap_common::{Config, ErrorKind, TxnId};
use ferrolap_protocol::QueryOutput;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::{InsertTransaction, PublishGate};
use crate::Engine;

type Matcher = Box<dyn Fn(&[MetaOp]) -> bool + Send + Sync>;

struct Armed {
    matches: Matcher,
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

#[derive(Default)]
struct GatedStore {
    inner: MemMetaStore,
    armed: Mutex<Option<Armed>>,
}

impl GatedStore {
    /// Hold the next batch that `matches` until the returned sender fires.
    fn arm(
        &self,
        matches: impl Fn(&[MetaOp]) -> bool + Send + Sync + 'static,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, reached_rx) = oneshot::channel();
        let (release_tx, release) = oneshot::channel();
        *self.armed.lock().unwrap() = Some(Armed {
            matches: Box::new(matches),
            reached,
            release,
        });
        (reached_rx, release_tx)
    }
}

#[async_trait]
impl MetaStore for GatedStore {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.inner.get(key, opt).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.inner.list(range, limit, cursor, opt).await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        let held = {
            let mut armed = self.armed.lock().unwrap();
            match armed.as_ref() {
                Some(gate) if (gate.matches)(&ops) => armed.take(),
                _ => None,
            }
        };
        if let Some(Armed {
            reached, release, ..
        }) = held
        {
            let _ = reached.send(());
            let _ = release.await;
        }
        self.inner.write_batch(ops).await
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        self.inner.next_id(seq, n).await
    }

    fn limits(&self) -> MetaLimits {
        self.inner.limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.inner.get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.inner.lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.inner.lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.inner.lease_revoke(id).await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.inner.watch(range, start).await
    }
}

fn gated_engine(settings: &str) -> (Arc<GatedStore>, Engine) {
    let store = Arc::new(GatedStore::default());
    let engine = Engine::open_with_config_and_store(
        &Config::load_str(settings).unwrap(),
        store.clone() as Arc<dyn MetaStore>,
    )
    .unwrap();
    (store, engine)
}

fn puts_prefix(ops: &[MetaOp], prefix: &[u8]) -> bool {
    ops.iter()
        .any(|op| matches!(op, MetaOp::Put { key, .. } if key.as_slice().starts_with(prefix)))
}

fn puts_key(ops: &[MetaOp], want: &MetaKey) -> bool {
    ops.iter()
        .any(|op| matches!(op, MetaOp::Put { key, .. } if key == want))
}

async fn fixture(engine: &Engine) -> MetaKey {
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL, Note VARCHAR(30))",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    let database = engine.database("Db").await.unwrap();
    let table = engine
        .catalog
        .table_by_name(database.id, "T")
        .await
        .unwrap()
        .unwrap();
    table_head_key(table.id)
}

async fn head(engine: &Engine, key: &MetaKey) -> Bytes {
    engine
        .metadata
        .get(key.as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap()
}

async fn txn_state(engine: &Engine, id: u64) -> Option<TxnState> {
    engine
        .transactions
        .get(TxnId(id))
        .await
        .unwrap()
        .map(|info| info.state)
}

async fn wait_for_state(engine: &Engine, id: u64, want: TxnState) {
    for _ in 0..1_000 {
        if txn_state(engine, id).await == Some(want) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!(
        "txn {id} never reached {want:?}; now {:?}",
        txn_state(engine, id).await
    );
}

fn kill_running(engine: &Engine) {
    let id = *engine.queries.lock().unwrap().keys().next().unwrap();
    engine.kill_query(id).unwrap();
}

async fn row_count(engine: &Engine) -> i64 {
    use arrow::array::Int64Array;
    use futures::StreamExt;

    let QueryOutput::Rows { mut stream, .. } = engine
        .execute_sql("SELECT COUNT(*) FROM Db.T")
        .await
        .unwrap()
    else {
        panic!("expected rows");
    };
    let batch = stream.next().await.unwrap().unwrap();
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn assert_affected(result: ferrolap_common::Result<QueryOutput>) {
    match result {
        Ok(QueryOutput::Affected { rows: 1, .. }) => {}
        Ok(_) => panic!("expected one affected row"),
        Err(err) => panic!("expected success, got {err}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_killed_after_publish_check_reports_success() {
    let (store, engine) = gated_engine("");
    let key = fixture(&engine).await;
    let before = head(&engine, &key).await;
    let head_key = key.clone();
    let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
    let session = engine.open_embedded_session();
    let insert = session.execute_sql("INSERT INTO Db.T (Id) VALUES (1)");
    let control = async {
        reached.await.unwrap();
        // The check already passed; the batch now waits like a redb write lock.
        kill_running(&engine);
        tokio::time::sleep(Duration::from_millis(50)).await;
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(insert, control);
    assert_affected(result);
    assert_ne!(head(&engine, &key).await, before);
    assert_eq!(txn_state(&engine, 1).await, Some(TxnState::Visible));
    assert_eq!(row_count(&engine).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_deadline_after_publish_check_reports_success() {
    let (store, engine) = gated_engine("[query]\nquery_timeout = '1s'");
    let key = fixture(&engine).await;
    let head_key = key.clone();
    let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
    let session = engine.open_embedded_session();
    let insert = session.execute_sql("INSERT INTO Db.T (Id) VALUES (1)");
    let control = async {
        reached.await.unwrap();
        // Hold the batch past the statement deadline.
        tokio::time::sleep(Duration::from_millis(1_300)).await;
        release.send(()).unwrap();
    };
    let (result, ()) = tokio::join!(insert, control);
    assert_affected(result);
    assert_eq!(txn_state(&engine, 1).await, Some(TxnState::Visible));
    assert_eq!(row_count(&engine).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_killed_during_begin_aborts_late_prepare() {
    let (store, engine) = gated_engine("");
    let key = fixture(&engine).await;
    let before = head(&engine, &key).await;
    let (reached, release) = store.arm(|ops| puts_prefix(ops, b"x/txn/"));
    let session = engine.open_embedded_session();
    let mut insert = pin!(session.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
    tokio::select! {
        _ = &mut insert => panic!("INSERT finished while begin was held"),
        reached = reached => reached.unwrap(),
    }
    kill_running(&engine);
    let result = insert.await;
    assert_eq!(result.err().unwrap().kind(), &ErrorKind::Cancelled);
    assert_eq!(txn_state(&engine, 1).await, None);
    // The begin batch applies after the request gave up; cleanup must abort it.
    release.send(()).unwrap();
    wait_for_state(&engine, 1, TxnState::Aborted).await;
    assert_eq!(head(&engine, &key).await, before);
    assert_eq!(row_count(&engine).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_dropped_during_publish_still_finishes() {
    let (store, engine) = gated_engine("");
    let key = fixture(&engine).await;
    let before = head(&engine, &key).await;
    let head_key = key.clone();
    let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
    let session = engine.open_embedded_session();
    {
        let mut insert = pin!(session.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
        tokio::select! {
            _ = &mut insert => panic!("INSERT finished while publish was held"),
            reached = reached => reached.unwrap(),
        }
    }
    // The request future is gone; the detached publish owns the transaction.
    release.send(()).unwrap();
    wait_for_state(&engine, 1, TxnState::Visible).await;
    assert_ne!(head(&engine, &key).await, before);
    assert_eq!(row_count(&engine).await, 1);
}

/// The publish task belongs to the engine, not to the request's runtime:
/// shutting that runtime down leaves the publish running, and once its batch
/// is released the transaction becomes visible.
#[test]
fn persistent_publish_outlives_the_request_runtime() {
    let (store, engine) = gated_engine("");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (key, before, release) = runtime.block_on(async {
        let key = fixture(&engine).await;
        let before = head(&engine, &key).await;
        let head_key = key.clone();
        let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
        let session = engine.open_embedded_session();
        let mut insert = pin!(session.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
        tokio::select! {
            _ = &mut insert => panic!("INSERT finished while publish was held"),
            reached = reached => reached.unwrap(),
        }
        (key, before, release)
    });
    drop(runtime);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert_eq!(txn_state(&engine, 1).await, Some(TxnState::Prepare));
        release.send(()).unwrap();
        wait_for_state(&engine, 1, TxnState::Visible).await;
        assert_ne!(head(&engine, &key).await, before);
        assert_eq!(row_count(&engine).await, 1);
    });
}

async fn open_transaction(engine: &Engine) -> InsertTransaction {
    use ferrolap_catalog::{BeginTxn, TxnKind};

    let database = engine.database("Db").await.unwrap();
    let table = engine
        .catalog
        .table_by_name(database.id, "T")
        .await
        .unwrap()
        .unwrap();
    let handle = engine
        .transactions
        .begin(BeginTxn {
            db: database.id,
            tables: vec![table.id],
            kind: TxnKind::Insert,
            label: None,
            timeout: Duration::from_secs(30),
            ext: Default::default(),
        })
        .await
        .unwrap();
    InsertTransaction {
        manager: engine.transactions.clone(),
        handle: Some(handle),
        writer: None,
        cleanup: Some(engine.cleanup.sender()),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn persistent_drop_hands_abort_off_without_blocking() {
    let (store, engine) = gated_engine("");
    fixture(&engine).await;
    let transaction = open_transaction(&engine).await;
    let (reached, release) = store.arm(|ops| puts_prefix(ops, b"x/txn/"));
    // On a current-thread runtime a blocking drop could not make progress
    // here: the abort is held until this task releases it below.
    drop(transaction);
    tokio::time::timeout(Duration::from_secs(20), reached)
        .await
        .expect("abort never reached the store")
        .unwrap();
    assert_eq!(txn_state(&engine, 1).await, Some(TxnState::Prepare));
    release.send(()).unwrap();
    wait_for_state(&engine, 1, TxnState::Aborted).await;
}

#[test]
fn dropping_the_engine_drains_queued_cleanup() {
    use ferrolap_catalog::{MetaTxnManager, TxnOwner};

    let (store, engine) = gated_engine("");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        fixture(&engine).await;
        drop(open_transaction(&engine).await);
    });
    drop(engine);
    let manager = MetaTxnManager::new(
        store as Arc<dyn MetaStore>,
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        Arc::new(|| 0),
        Duration::from_secs(30),
    );
    let state = runtime
        .block_on(manager.get(TxnId(1)))
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(state, TxnState::Aborted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_retries_after_head_conflict() {
    let (store, engine) = gated_engine("");
    let key = fixture(&engine).await;
    let head_key = key.clone();
    let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
    let first = engine.open_embedded_session();
    let second = engine.open_embedded_session();
    let mut insert = pin!(first.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
    tokio::select! {
        _ = &mut insert => panic!("INSERT finished while publish was held"),
        reached = reached => reached.unwrap(),
    }
    // Move the head under the held batch so its CAS fails and it retries.
    assert_affected(second.execute_sql("INSERT INTO Db.T (Id) VALUES (2)").await);
    release.send(()).unwrap();
    assert_affected(insert.await);
    assert_eq!(row_count(&engine).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_cancelled_before_retry_publishes_nothing() {
    let (store, engine) = gated_engine("");
    let key = fixture(&engine).await;
    let head_key = key.clone();
    let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
    let first = engine.open_embedded_session();
    let second = engine.open_embedded_session();
    let mut insert = pin!(first.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
    tokio::select! {
        _ = &mut insert => panic!("INSERT finished while publish was held"),
        reached = reached => reached.unwrap(),
    }
    let first_query = *engine.queries.lock().unwrap().keys().next().unwrap();
    assert_affected(second.execute_sql("INSERT INTO Db.T (Id) VALUES (2)").await);
    let moved = head(&engine, &key).await;
    // KILL after the first check: the held batch fails its CAS, publishes
    // nothing, and the retry's check observes the cancellation, as in memory.
    engine.kill_query(first_query).unwrap();
    release.send(()).unwrap();
    assert_eq!(insert.await.err().unwrap().kind(), &ErrorKind::Cancelled);
    assert_eq!(head(&engine, &key).await, moved);
    assert_eq!(txn_state(&engine, 1).await, Some(TxnState::Aborted));
    assert_eq!(row_count(&engine).await, 1);
}

#[test]
fn persistent_insert_transaction_aborts_when_dropped_without_runtime() {
    let (_store, engine) = gated_engine("");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let transaction = runtime.block_on(async {
        fixture(&engine).await;
        open_transaction(&engine).await
    });
    drop(runtime);
    assert!(tokio::runtime::Handle::try_current().is_err());
    drop(transaction);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(wait_for_state(&engine, 1, TxnState::Aborted));
}

#[test]
fn publish_gate_orders_check_against_cancel() {
    let far = tokio::time::Instant::now() + Duration::from_secs(60);
    let cancel = CancellationToken::new();

    // Check first: later cancellation must wait for the batch outcome.
    let gate = PublishGate::default();
    gate.enter(&cancel, far).unwrap();
    assert!(!gate.close());

    // Close first: the check fails even before the token is observed.
    let gate = PublishGate::default();
    assert!(gate.close());
    assert_eq!(
        gate.enter(&cancel, far).unwrap_err().kind(),
        &ErrorKind::Cancelled
    );

    // A cancelled token or a passed deadline fails the check.
    let gate = PublishGate::default();
    cancel.cancel();
    assert_eq!(
        gate.enter(&cancel, far).unwrap_err().kind(),
        &ErrorKind::Cancelled
    );
    let past = tokio::time::Instant::now() - Duration::from_millis(1);
    assert_eq!(
        gate.enter(&CancellationToken::new(), past)
            .unwrap_err()
            .kind(),
        &ErrorKind::Timeout
    );
}

/// Run `body` on its own thread and fail if it does not finish in time, so a
/// hang inside a runtime is detected from outside that runtime.
fn within(limit: Duration, body: impl FnOnce() + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        body();
        let _ = done.send(());
    });
    match finished.recv_timeout(limit) {
        Ok(()) => worker.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => worker.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("did not finish within {limit:?}")
        }
    }
}

#[test]
fn dropping_the_engine_does_not_wait_for_request_tasks_on_its_runtime() {
    within(Duration::from_secs(20), || {
        let (store, engine) = gated_engine("");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let release = runtime.block_on(async {
            fixture(&engine).await;
            let (reached, release) = store.arm(|ops| puts_prefix(ops, b"x/txn/"));
            let session = engine.open_embedded_session();
            let mut insert = pin!(session.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
            tokio::select! {
                _ = &mut insert => panic!("INSERT finished while begin was held"),
                reached = reached => reached.unwrap(),
            }
            kill_running(&engine);
            assert_eq!(insert.await.err().unwrap().kind(), &ErrorKind::Cancelled);
            release
        });
        // The detached begin task still holds a cleanup handle on this
        // current-thread runtime. Dropping the engine here must not wait for it.
        runtime.block_on(async move { drop(engine) });
        drop(release);
        drop(runtime);
    });
}

#[test]
fn dropping_the_engine_waits_for_jobs_queued_before_close() {
    use ferrolap_catalog::{MetaTxnManager, TxnOwner};

    let (store, engine) = gated_engine("");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (reached, release) = runtime.block_on(async {
        fixture(&engine).await;
        let transaction = open_transaction(&engine).await;
        let held = store.arm(|ops| puts_prefix(ops, b"x/txn/"));
        drop(transaction);
        held
    });
    runtime.block_on(reached).unwrap();
    let dropper = std::thread::spawn(move || drop(engine));
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        !dropper.is_finished(),
        "engine drop must wait for the queued abort"
    );
    release.send(()).unwrap();
    dropper.join().unwrap();
    let manager = MetaTxnManager::new(
        store as Arc<dyn MetaStore>,
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        Arc::new(|| 0),
        Duration::from_secs(30),
    );
    let state = runtime
        .block_on(manager.get(TxnId(1)))
        .unwrap()
        .unwrap()
        .state;
    assert_eq!(state, TxnState::Aborted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_insert_deadline_before_retry_publishes_nothing() {
    let (store, engine) = gated_engine("[query]\nquery_timeout = '1s'");
    let key = fixture(&engine).await;
    let head_key = key.clone();
    let (reached, release) = store.arm(move |ops| puts_key(ops, &head_key));
    let first = engine.open_embedded_session();
    let second = engine.open_embedded_session();
    let mut insert = pin!(first.execute_sql("INSERT INTO Db.T (Id) VALUES (1)"));
    tokio::select! {
        _ = &mut insert => panic!("INSERT finished while publish was held"),
        reached = reached => reached.unwrap(),
    }
    assert_affected(second.execute_sql("INSERT INTO Db.T (Id) VALUES (2)").await);
    let moved = head(&engine, &key).await;
    // Cross the deadline while the first attempt is held; its CAS then fails
    // and the retry's check observes the deadline.
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    release.send(()).unwrap();
    assert_eq!(insert.await.err().unwrap().kind(), &ErrorKind::Timeout);
    assert_eq!(head(&engine, &key).await, moved);
    assert_eq!(txn_state(&engine, 1).await, Some(TxnState::Aborted));
    assert_eq!(row_count(&engine).await, 1);
}
