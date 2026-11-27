//! M4 hard prerequisite (M3 sign-off reservation 4): every engine task that
//! touches the metadata store is stopped or joined before the old server
//! releases `<data_dir>/LOCK`, and nothing it started writes to the next
//! server on the same data directory.
//!
//! Each of the first three scenarios holds one redb write of the old server
//! inside redb; a fourth holds the snapshot object put that precedes the
//! metadata batch. The test drops the old server while the write is held,
//! checks that the drop waits for it, and then starts a new server on the
//! same data directory in the same process while the old runtime keeps
//! running.
//!
//! This binary holds a single test because the redb write hook is global.
//! 第五步卡住请求侧段文件写入：这条路径不经过引擎后台 join，用来验证
//! 对象存储关闭栅栏本身。

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use ferrolap_catalog::{
    KeyRange, MetaError, MetaKey, MetaOp, MetaStore, MetaTxnManager, ReadOptions, Revision,
    TxnInfo, TxnManager, TxnOwner, TxnState,
};
use ferrolap_common::{ErrorKind, TxnId};
use ferrolap_meta_local::{RedbMetaStore, set_write_in_flight_hook};
use ferrolap_protocol::QueryOutput;
use ferrolap_server::Server;

const WAIT: Duration = Duration::from_secs(30);

struct ScratchDir(PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Counts committed redb writes and can hold the n-th one after arming.
#[derive(Default)]
struct WriteGate {
    writes: AtomicUsize,
    hold: AtomicUsize,
    channels: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    release_timed_out: AtomicBool,
}

impl WriteGate {
    fn on_write(&self) {
        let n = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
        if n != self.hold.load(Ordering::SeqCst) {
            return;
        }
        let Some((reached, release)) = self.channels.lock().unwrap().take() else {
            return;
        };
        let _ = reached.send(());
        // A failed test drops the release sender and lets the write go.
        if release.recv_timeout(WAIT).is_err() {
            self.release_timed_out.store(true, Ordering::SeqCst);
        }
    }

    fn release_timed_out(&self) -> bool {
        self.release_timed_out.load(Ordering::SeqCst)
    }

    /// Count writes from zero and hold none.
    fn count(&self) {
        self.hold.store(0, Ordering::SeqCst);
        self.writes.store(0, Ordering::SeqCst);
    }

    fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    /// Hold the `n`-th write counted from now; returns (reached, release).
    fn arm(&self, n: usize) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        self.writes.store(0, Ordering::SeqCst);
        self.hold_at(n)
    }

    /// Hold the `n`-th write of the current count.
    fn hold_at(&self, n: usize) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.channels.lock().unwrap() = Some((reached_tx, release_rx));
        self.hold.store(n, Ordering::SeqCst);
        (reached_rx, release_tx)
    }
}

/// Clears the global hook even when the test fails.
struct HookGuard;

impl Drop for HookGuard {
    fn drop(&mut self) {
        set_write_in_flight_hook(None);
    }
}

/// Observes and can hold object-store puts. Used to catch a publish that has
/// already entered `commit_with` and is about to write the snapshot object,
/// which happens before the metadata batch the redb hook can see.
type HeldPut = (
    mpsc::Sender<()>,
    mpsc::Receiver<()>,
    Box<dyn Fn(&str) -> bool + Send>,
);

struct ObjectGate {
    inner: InMemory,
    paths: Mutex<Vec<String>>,
    late: AtomicUsize,
    sealed: AtomicBool,
    release_timed_out: AtomicBool,
    hold: Mutex<Option<HeldPut>>,
}

impl Default for ObjectGate {
    fn default() -> Self {
        Self {
            inner: InMemory::new(),
            paths: Mutex::new(Vec::new()),
            late: AtomicUsize::new(0),
            sealed: AtomicBool::new(false),
            release_timed_out: AtomicBool::new(false),
            hold: Mutex::new(None),
        }
    }
}

impl ObjectGate {
    /// Hold the next put whose path contains `needle`.
    fn arm_containing(&self, needle: &'static str) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.hold.lock().unwrap() = Some((
            reached_tx,
            release_rx,
            Box::new(move |path| path.contains(needle)),
        ));
        (reached_rx, release_tx)
    }

    fn on_put(&self, path: &str) {
        self.paths.lock().unwrap().push(path.to_owned());
        if self.sealed.load(Ordering::SeqCst) {
            self.late.fetch_add(1, Ordering::SeqCst);
        }
        let mut hold = self.hold.lock().unwrap();
        let matches = hold.as_ref().is_some_and(|(_, _, pred)| pred(path));
        if !matches {
            return;
        }
        let Some((reached, release, _)) = hold.take() else {
            return;
        };
        drop(hold);
        let _ = reached.send(());
        if release.recv_timeout(WAIT).is_err() {
            self.release_timed_out.store(true, Ordering::SeqCst);
        }
    }

    fn seal(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }

    fn late_puts(&self) -> usize {
        self.late.load(Ordering::SeqCst)
    }

    fn release_timed_out(&self) -> bool {
        self.release_timed_out.load(Ordering::SeqCst)
    }

    fn paths(&self) -> Vec<String> {
        self.paths.lock().unwrap().clone()
    }
}

impl fmt::Debug for ObjectGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectGate")
            .field("paths", &self.paths())
            .finish()
    }
}

impl fmt::Display for ObjectGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectGate")
    }
}

#[async_trait]
impl ObjectStore for ObjectGate {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.on_put(location.as_ref());
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.on_put(location.as_ref());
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
        self.on_put(to.as_ref());
        self.inner.copy_opts(from, to, options).await
    }
}

type Snapshot = (Revision, Vec<(MetaKey, Vec<u8>)>);

async fn snapshot(store: &dyn MetaStore) -> Snapshot {
    let mut pairs = Vec::new();
    let mut cursor = None;
    let mut revision = None;
    loop {
        let page = store
            .list(KeyRange::all(), 1_000, cursor, ReadOptions::default())
            .await
            .unwrap();
        revision.get_or_insert(page.revision);
        pairs.extend(page.pairs.into_iter().map(|(k, v)| (k, v.to_vec())));
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    (revision.unwrap(), pairs)
}

async fn txns(store: Arc<dyn MetaStore>) -> Vec<TxnInfo> {
    let ids: Vec<TxnId> = snapshot(store.as_ref())
        .await
        .1
        .iter()
        .filter_map(|(key, _)| key.as_slice().strip_prefix(b"x/txn/".as_slice()))
        .filter(|id| id.len() == 8)
        .map(|id| TxnId(u64::from_be_bytes(id.try_into().unwrap())))
        .collect();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let manager = MetaTxnManager::new(
        store,
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        Arc::new(move || now),
        Duration::from_secs(30),
    );
    let mut infos = Vec::new();
    for id in ids {
        infos.push(manager.get(id).await.unwrap().unwrap());
    }
    infos
}

fn start(config: &Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).unwrap()
}

/// KILL QUERY the single running statement through SQL.
async fn kill_running(server: &Server) {
    use arrow::array::{Array, UInt64Array};
    let observer = server.open_embedded_session();
    let QueryOutput::Rows { mut stream, .. } =
        observer.execute_sql("SHOW PROCESSLIST").await.unwrap()
    else {
        panic!("expected rows");
    };
    let batch = futures::StreamExt::next(&mut stream)
        .await
        .unwrap()
        .unwrap();
    let ids = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let running: Vec<u64> = (0..ids.len())
        .filter(|&row| ids.is_valid(row))
        .map(|row| ids.value(row))
        .collect();
    assert_eq!(running.len(), 1, "exactly one running statement");
    observer
        .execute_sql(&format!("KILL QUERY {}", running[0]))
        .await
        .unwrap();
}

/// Create a table on the current server. Each server instance gets its own
/// table: data files live in the in-memory object store, which does not
/// survive a restart, so tables of an earlier instance cannot take INSERTs.
fn create_table(runtime: &tokio::runtime::Runtime, server: &Server, table: &str) {
    runtime.block_on(async {
        let session = server.open_embedded_session();
        session.execute_sql("USE LockDb").await.unwrap();
        session
            .execute_sql(&format!("CREATE TABLE {table} (Id INT NOT NULL)"))
            .await
            .unwrap();
    });
}

fn spawn_insert(
    runtime: &tokio::runtime::Runtime,
    server: &Arc<Server>,
    table: &str,
) -> tokio::task::JoinHandle<ferrolap_common::Result<()>> {
    let server = server.clone();
    let sql = format!("INSERT INTO {table} (Id) VALUES (1)");
    runtime.spawn(async move {
        let session = server.open_embedded_session();
        session.execute_sql("USE LockDb").await?;
        session.execute_sql(&sql).await.map(|_| ())
    })
}

/// 在另一线程上显式 close 旧服务器：在途写入未释放时不得返回，释放后必须结束。
fn close_waits_for_held_write(old: Arc<Server>, release: mpsc::Sender<()>) {
    assert_eq!(Arc::strong_count(&old), 1, "test holds the last reference");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        entered_tx.send(()).unwrap();
        old.close();
        let _ = done_tx.send(());
    });
    entered_rx.recv_timeout(WAIT).unwrap();
    assert!(
        matches!(
            done_rx.recv_timeout(Duration::from_millis(500)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "the old server released its lock while a write was in flight"
    );
    release.send(()).unwrap();
    done_rx
        .recv_timeout(WAIT)
        .expect("old server shutdown finished after the write was released");
}

/// After the old server is gone and before a new one starts, the metadata
/// file must stay unchanged while the old runtime keeps running.
fn quiescent_state(runtime: &tokio::runtime::Runtime, data_dir: &Path) -> Vec<TxnInfo> {
    let direct =
        Arc::new(RedbMetaStore::open(data_dir.join("meta").join("ferrolap.redb")).unwrap());
    let before = runtime.block_on(snapshot(direct.as_ref()));
    std::thread::sleep(Duration::from_millis(300));
    let after = runtime.block_on(snapshot(direct.as_ref()));
    assert_eq!(
        before, after,
        "an old task wrote after the lock was released"
    );
    let infos = runtime.block_on(txns(direct.clone()));
    direct.close();
    infos
}

fn only_txn(infos: &[TxnInfo], known: usize) -> TxnInfo {
    assert_eq!(infos.len(), known + 1, "one new transaction: {infos:?}");
    infos
        .iter()
        .max_by_key(|info| info.txn_id.0)
        .unwrap()
        .clone()
}

async fn assert_old_store_refuses_writes(old: Arc<dyn MetaStore>, new: Arc<dyn MetaStore>) {
    let before = snapshot(new.as_ref()).await;
    let result = old
        .write_batch(vec![MetaOp::Put {
            key: MetaKey::new("zz/old-server"),
            value: "late".into(),
        }])
        .await;
    assert!(
        matches!(result, Err(MetaError::Unavailable)),
        "old store handle must refuse writes, got {result:?}"
    );
    assert_eq!(snapshot(new.as_ref()).await, before);
}

#[test]
fn old_server_tasks_write_nothing_after_lock_release() {
    let dir = ScratchDir(
        std::env::temp_dir().join(format!("ferrolap-m4-lock-lifecycle-{}", std::process::id())),
    );
    fs::create_dir_all(&dir.0).unwrap();
    let data_dir = dir.0.join("data");
    let config = dir.0.join("ferrolap.toml");
    fs::write(
        &config,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n\
             [query]\nquery_timeout = \"120s\"\n",
            data_dir.display()
        ),
    )
    .unwrap();

    // Old runtimes stay alive for the whole test, so any task a server left
    // behind could still run after the next server starts.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let gate = Arc::new(WriteGate::default());
    let hook_gate = gate.clone();
    set_write_in_flight_hook(Some(Arc::new(move || hook_gate.on_write())));
    let _hook = HookGuard;

    let mut server = start(&config);
    runtime.block_on(async {
        let session = server.open_embedded_session();
        session.execute_sql("CREATE DATABASE LockDb").await.unwrap();
    });
    create_table(&runtime, &server, "T0");

    // Calibrate: a persistent INSERT commits two hooked writes, PREPARE then
    // publish (ID allocation does not run the hook).
    gate.count();
    runtime
        .block_on(spawn_insert(&runtime, &server, "T0"))
        .unwrap()
        .unwrap();
    assert_eq!(gate.writes(), 2, "persistent INSERT write sequence changed");
    let mut known = runtime.block_on(txns(server.metadata_store())).len();

    // 1. Begin in flight: the PREPARE write is held, the request is killed.
    let (reached, release) = gate.arm(1);
    let insert = spawn_insert(&runtime, &server, "T0");
    reached
        .recv_timeout(WAIT)
        .expect("PREPARE write reached redb");
    runtime.block_on(kill_running(&server));
    let error = runtime.block_on(insert).unwrap().unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Cancelled, "got {error}");
    let old_store = server.metadata_store();
    close_waits_for_held_write(server, release);
    let prepared = only_txn(&quiescent_state(&runtime, &data_dir), known);
    assert_eq!(prepared.state, TxnState::Prepare, "{prepared:?}");
    server = start(&config);
    runtime.block_on(assert_old_store_refuses_writes(
        old_store,
        server.metadata_store(),
    ));
    let infos = runtime.block_on(txns(server.metadata_store()));
    let recovered = infos.iter().find(|i| i.txn_id == prepared.txn_id).unwrap();
    assert_eq!(recovered.state, TxnState::Aborted);
    assert_eq!(recovered.reason.as_deref(), Some("server restarted"));
    known = infos.len();

    // 2. Publish in flight after the client went away: the publish write is
    // held and the request future is dropped. The old server waits for the
    // write, so the transaction is visible and owned by no task afterwards.
    // Row counts are not compared across restarts: data files live in the
    // in-memory object store, which does not survive the old server.
    create_table(&runtime, &server, "T2");
    let (reached, release) = gate.arm(2);
    let insert = spawn_insert(&runtime, &server, "T2");
    reached
        .recv_timeout(WAIT)
        .expect("publish write reached redb");
    insert.abort();
    assert!(runtime.block_on(insert).unwrap_err().is_cancelled());
    let old_store = server.metadata_store();
    close_waits_for_held_write(server, release);
    let published = only_txn(&quiescent_state(&runtime, &data_dir), known);
    assert_eq!(published.state, TxnState::Visible, "{published:?}");
    server = start(&config);
    runtime.block_on(assert_old_store_refuses_writes(
        old_store,
        server.metadata_store(),
    ));
    let infos = runtime.block_on(txns(server.metadata_store()));
    let after = infos.iter().find(|i| i.txn_id == published.txn_id).unwrap();
    assert_eq!(after.state, TxnState::Visible);
    known = infos.len();

    // 3. Cleanup in flight: the request is killed during begin, the late
    // PREPARE is handed to the cleanup queue, and its abort write is held.
    create_table(&runtime, &server, "T3");
    let (reached, release_prepare) = gate.arm(1);
    let insert = spawn_insert(&runtime, &server, "T3");
    reached
        .recv_timeout(WAIT)
        .expect("PREPARE write reached redb");
    runtime.block_on(kill_running(&server));
    let error = runtime.block_on(insert).unwrap().unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Cancelled, "got {error}");
    let (reached, release) = gate.hold_at(2);
    release_prepare.send(()).unwrap();
    reached
        .recv_timeout(WAIT)
        .expect("cleanup abort reached redb");
    let old_store = server.metadata_store();
    close_waits_for_held_write(server, release);
    let aborted = only_txn(&quiescent_state(&runtime, &data_dir), known);
    assert_eq!(aborted.state, TxnState::Aborted, "{aborted:?}");
    assert_ne!(
        aborted.reason.as_deref(),
        Some("server restarted"),
        "the old server's cleanup finished before the lock was released"
    );
    server = start(&config);
    runtime.block_on(assert_old_store_refuses_writes(
        old_store,
        server.metadata_store(),
    ));
    let infos = runtime.block_on(txns(server.metadata_store()));
    let after = infos.iter().find(|i| i.txn_id == aborted.txn_id).unwrap();
    assert_eq!(
        after.reason, aborted.reason,
        "recovery left the abort as is"
    );
    assert!(
        !gate.release_timed_out(),
        "a metadata write hook waited too long to be released"
    );

    // 4. 后台 publish 已进入 commit_with，即将写入 snapshot 对象（早于
    // publish 检查和元数据批次）。先取消请求，调用方不再持有 Server
    // （publish 检查尚未执行，取消只会丢掉任务句柄；任务仍停在 put 直到
    // 钩子被释放）。close() 必须等待；释放并解开 LOCK 之后，旧存储以及
    // 随后在同一目录上启动的新服务器都不应再看到新的 put。被打断的事务
    // 由清理路径中止（"request dropped"）或保持 PREPARE 交给启动恢复，
    // 不得被发布。
    server.close();
    drop(server);
    let objects = Arc::new(ObjectGate::default());
    server = ferrolap_server::run_with_objects(&config, objects.clone()).unwrap();
    create_table(&runtime, &server, "T4");
    runtime
        .block_on(spawn_insert(&runtime, &server, "T4"))
        .unwrap()
        .unwrap();
    let calibrated = objects.paths();
    assert!(
        calibrated.iter().any(|path| path.contains("snapshot/")),
        "INSERT must write a snapshot object, got {calibrated:?}"
    );
    known = runtime.block_on(txns(server.metadata_store())).len();

    create_table(&runtime, &server, "T5");
    let (reached, release) = objects.arm_containing("snapshot/");
    let insert = spawn_insert(&runtime, &server, "T5");
    reached
        .recv_timeout(WAIT)
        .expect("publish reached the snapshot object put");
    insert.abort();
    assert!(runtime.block_on(insert).unwrap_err().is_cancelled());
    let old_store = server.metadata_store();
    close_waits_for_held_write(server, release);
    objects.seal();
    let puts_at_release = objects.paths().len();
    let interrupted = only_txn(&quiescent_state(&runtime, &data_dir), known);
    assert_ne!(
        interrupted.state,
        TxnState::Visible,
        "a publish stopped before the publish check must not become visible: {interrupted:?}"
    );
    assert_eq!(
        objects.paths().len(),
        puts_at_release,
        "an old task wrote an object after the lock was released: {:?}",
        objects.paths()
    );
    assert_eq!(objects.late_puts(), 0);
    server = start(&config);
    runtime.block_on(assert_old_store_refuses_writes(
        old_store,
        server.metadata_store(),
    ));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        objects.late_puts(),
        0,
        "an old task wrote an object after the new server started: {:?}",
        objects.paths()
    );
    assert_eq!(objects.paths().len(), puts_at_release);
    let infos = runtime.block_on(txns(server.metadata_store()));
    let after = infos
        .iter()
        .find(|i| i.txn_id == interrupted.txn_id)
        .unwrap();
    if interrupted.state == TxnState::Prepare {
        assert_eq!(after.state, TxnState::Aborted);
        assert_eq!(after.reason.as_deref(), Some("server restarted"));
    } else {
        assert_eq!(after.state, interrupted.state);
        assert_eq!(after.reason, interrupted.reason);
    }
    assert!(
        !objects.release_timed_out(),
        "an object-put hook waited too long to be released"
    );

    // 5. 卡住请求侧段文件写入。取消请求后 close() 仍须等待；LOCK 释放后
    // 旧存储不得再新增文件。引擎 join 等不到这条路径，因此能验证对象存储
    // 关闭栅栏本身。
    set_write_in_flight_hook(None);
    server.close();
    drop(server);
    let objects = Arc::new(ObjectGate::default());
    server = ferrolap_server::run_with_objects(&config, objects.clone()).unwrap();
    create_table(&runtime, &server, "Tseg0");
    runtime
        .block_on(spawn_insert(&runtime, &server, "Tseg0"))
        .unwrap()
        .unwrap();
    let calibrated = objects.paths();
    assert!(
        calibrated
            .iter()
            .any(|path| path.contains("data/") && path.ends_with(".parquet")),
        "INSERT must write a segment object, got {calibrated:?}"
    );

    create_table(&runtime, &server, "Tseg1");
    let (reached, release) = objects.arm_containing("data/");
    let insert = spawn_insert(&runtime, &server, "Tseg1");
    reached
        .recv_timeout(WAIT)
        .expect("request-side segment put reached the object store");
    insert.abort();
    assert!(runtime.block_on(insert).unwrap_err().is_cancelled());
    close_waits_for_held_write(server, release);
    objects.seal();
    let puts_at_release = objects.paths().len();
    assert_eq!(objects.late_puts(), 0);
    server = start(&config);
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        objects.late_puts(),
        0,
        "an old task wrote an object after the new server started: {:?}",
        objects.paths()
    );
    assert_eq!(objects.paths().len(), puts_at_release);

    server.close();
    drop(server);
    drop(runtime);
}
