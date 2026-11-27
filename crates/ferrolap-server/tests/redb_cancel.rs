//! M3 sign-off reservation 3: KILL QUERY and the statement timeout for a
//! persistent INSERT on real redb metadata, assembled by `ferrolapd`.
//!
//! Before the publish check a KILL or timeout fails the INSERT and its late
//! PREPARE is aborted; after the check the INSERT reports the batch result.
//!
//! This file holds a single test because the redb write hook is process-global.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::{Array, Int64Array, StringArray, UInt64Array};
use ferrolap_catalog::{
    KeyRange, MetaStore, MetaTxnManager, ReadOptions, TxnManager, TxnOwner, TxnState,
};
use ferrolap_common::{ErrorKind, TxnId};
use ferrolap_meta_local::{RedbMetaStore, set_write_in_flight_hook};
use ferrolap_protocol::QueryOutput;

const WAIT: Duration = Duration::from_secs(30);
const TIMEOUT: Duration = Duration::from_secs(2);

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m3p-cancel-{tag}-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Counts committed redb writes and holds the n-th one after arming.
#[derive(Default)]
struct WriteGate {
    writes: AtomicUsize,
    hold: AtomicUsize,
    channels: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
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
        let _ = release.recv_timeout(WAIT);
    }

    fn reset(&self) {
        self.hold.store(0, Ordering::SeqCst);
        self.writes.store(0, Ordering::SeqCst);
    }

    fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    fn arm(&self, n: usize) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.channels.lock().unwrap() = Some((reached_tx, release_rx));
        self.writes.store(0, Ordering::SeqCst);
        self.hold.store(n, Ordering::SeqCst);
        (reached_rx, release_tx)
    }
}

struct HookGuard;

impl Drop for HookGuard {
    fn drop(&mut self) {
        set_write_in_flight_hook(None);
    }
}

async fn rows(server: &ferrolap_server::Server) -> i64 {
    let session = server.open_embedded_session();
    let QueryOutput::Rows { mut stream, .. } = session
        .execute_sql("SELECT COUNT(*) FROM CancelDb.T")
        .await
        .unwrap()
    else {
        panic!("expected rows");
    };
    let batch = futures::StreamExt::next(&mut stream)
        .await
        .unwrap()
        .unwrap();
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

async fn kill_running(server: &ferrolap_server::Server) {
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

async fn aborted_count(server: &ferrolap_server::Server) -> usize {
    let store = server.metadata_store();
    let page = store
        .list(
            KeyRange::prefix(b"x/txn/"),
            64,
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap();
    let manager = MetaTxnManager::new(
        store.clone(),
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        Arc::new(|| 0),
        Duration::from_secs(30),
    );
    let mut n = 0;
    for (key, _) in page.pairs {
        let id = key.as_slice().strip_prefix(b"x/txn/".as_slice()).unwrap();
        let id = TxnId(u64::from_be_bytes(id.try_into().unwrap()));
        if manager
            .get(id)
            .await
            .unwrap()
            .is_some_and(|info| info.state == TxnState::Aborted)
        {
            n += 1;
        }
    }
    n
}

fn wait_aborted(runtime: &tokio::runtime::Runtime, server: &ferrolap_server::Server, want: usize) {
    runtime.block_on(async {
        for _ in 0..1_000 {
            if aborted_count(server).await >= want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!(
            "timed out waiting for {want} aborted transactions, have {}",
            aborted_count(server).await
        );
    });
}

async fn wait_cancelling(server: &ferrolap_server::Server) {
    for _ in 0..1_000 {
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
        let states = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        if (0..states.len()).any(|row| states.value(row) == "Cancelling") {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("running INSERT never entered Cancelling while the redb write was held");
}

fn spawn_insert(
    runtime: &tokio::runtime::Runtime,
    server: &Arc<ferrolap_server::Server>,
) -> tokio::task::JoinHandle<ferrolap_common::Result<()>> {
    let server = server.clone();
    runtime.spawn(async move {
        let session = server.open_embedded_session();
        session
            .execute_sql("INSERT INTO CancelDb.T (Id) VALUES (1)")
            .await
            .map(|_| ())
    })
}

#[test]
fn kill_and_timeout_on_redb() {
    let dir = ScratchDir::new("redb");
    let data_dir = dir.0.join("data");
    let config = dir.0.join("ferrolap.toml");
    fs::write(
        &config,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n[query]\nquery_timeout = \"{}s\"\n",
            data_dir.display(),
            TIMEOUT.as_secs()
        ),
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let gate = Arc::new(WriteGate::default());
    let hook_gate = gate.clone();
    set_write_in_flight_hook(Some(Arc::new(move || hook_gate.on_write())));
    let _hook = HookGuard;

    let server = ferrolap_server::run_with(Some(&config)).unwrap();
    runtime.block_on(async {
        let session = server.open_embedded_session();
        session
            .execute_sql("CREATE DATABASE CancelDb")
            .await
            .unwrap();
        session
            .execute_sql("CREATE TABLE CancelDb.T (Id INT NOT NULL)")
            .await
            .unwrap();
    });
    // Calibrate: a persistent INSERT commits two hooked writes, PREPARE then
    // publish (ID allocation does not run the hook).
    gate.reset();
    runtime
        .block_on(spawn_insert(&runtime, &server))
        .unwrap()
        .unwrap();
    assert_eq!(gate.writes(), 2, "persistent INSERT write sequence changed");
    let mut expected_rows = 1;

    // 1. KILL while the PREPARE write is inside redb.
    let (reached, release) = gate.arm(1);
    let insert = spawn_insert(&runtime, &server);
    reached.recv_timeout(WAIT).expect("PREPARE reached redb");
    runtime.block_on(kill_running(&server));
    let error = runtime.block_on(insert).unwrap().unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Cancelled, "got {error}");
    release.send(()).unwrap();
    wait_aborted(&runtime, &server, 1);
    assert_eq!(runtime.block_on(rows(&server)), expected_rows);

    // 2. Timeout while the PREPARE write is inside redb.
    let (reached, release) = gate.arm(1);
    let started = Instant::now();
    let insert = spawn_insert(&runtime, &server);
    reached.recv_timeout(WAIT).expect("PREPARE reached redb");
    let error = runtime.block_on(insert).unwrap().unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Timeout, "got {error}");
    assert!(started.elapsed() >= TIMEOUT);
    release.send(()).unwrap();
    wait_aborted(&runtime, &server, 2);
    assert_eq!(runtime.block_on(rows(&server)), expected_rows);

    // 3. KILL while the publish batch is inside redb: the publish check has
    // passed, so the INSERT reports the batch result once the write completes.
    let (reached, release) = gate.arm(2);
    let insert = spawn_insert(&runtime, &server);
    reached.recv_timeout(WAIT).expect("publish reached redb");
    runtime.block_on(kill_running(&server));
    runtime.block_on(wait_cancelling(&server));
    assert!(!insert.is_finished(), "INSERT waits for the batch result");
    release.send(()).unwrap();
    runtime.block_on(insert).unwrap().unwrap();
    expected_rows += 1;
    assert_eq!(runtime.block_on(rows(&server)), expected_rows);

    // 4. Timeout while the publish batch is inside redb. The query timeout
    // starts with the statement; once the publish write is held, poll until
    // PROCESSLIST shows Cancelling (no fixed sleep).
    let (reached, release) = gate.arm(2);
    let insert = spawn_insert(&runtime, &server);
    reached.recv_timeout(WAIT).expect("publish reached redb");
    runtime.block_on(wait_cancelling(&server));
    assert!(!insert.is_finished(), "INSERT waits for the batch result");
    release.send(()).unwrap();
    runtime.block_on(insert).unwrap().unwrap();
    expected_rows += 1;
    assert_eq!(runtime.block_on(rows(&server)), expected_rows);

    // Dropping the server drains queued cleanup. Every transaction is final:
    // the two INSERTs stopped before the publish check were aborted by the
    // server itself, not left for startup recovery.
    server.close();
    drop(server);
    let store: Arc<dyn MetaStore> =
        Arc::new(RedbMetaStore::open(data_dir.join("meta").join("ferrolap.redb")).unwrap());
    runtime.block_on(async {
        let page = store
            .list(
                KeyRange::prefix(b"x/txn/"),
                64,
                None,
                ReadOptions::default(),
            )
            .await
            .unwrap();
        let manager = MetaTxnManager::new(
            store.clone(),
            TxnOwner {
                node_id: 0,
                incarnation: 0,
            },
            Arc::new(|| 0),
            Duration::from_secs(30),
        );
        let mut states = Vec::new();
        for (key, _) in page.pairs {
            let id = key.as_slice().strip_prefix(b"x/txn/".as_slice()).unwrap();
            let id = TxnId(u64::from_be_bytes(id.try_into().unwrap()));
            let info = manager.get(id).await.unwrap().unwrap();
            if info.state == TxnState::Aborted {
                assert_ne!(info.reason.as_deref(), Some("server restarted"));
            }
            states.push(info.state);
        }
        assert_eq!(
            states,
            [
                TxnState::Visible,
                TxnState::Aborted,
                TxnState::Aborted,
                TxnState::Visible,
                TxnState::Visible,
            ]
        );
    });
}
