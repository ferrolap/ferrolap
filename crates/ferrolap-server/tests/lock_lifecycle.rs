//! M4 hard prerequisite (M3 sign-off reservation 4): every engine background
//! task that touches the metadata store is stopped or joined before the old
//! server releases `<data_dir>/LOCK`, and nothing it started writes to the
//! next server on the same data directory.
//!
//! This binary holds a single test because the redb write hook is global.

use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{
    KeyRange, MetaKey, MetaStore, MetaTxnManager, ReadOptions, Revision, TxnManager, TxnOwner,
    TxnState,
};
use ferrolap_common::{ErrorKind, TxnId};

struct ScratchDir(std::path::PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

type Snapshot = (Revision, Vec<(MetaKey, Vec<u8>)>);

async fn snapshot(store: &Arc<dyn MetaStore>) -> Snapshot {
    let mut pairs = Vec::new();
    let mut cursor = None;
    let mut revision = None;
    loop {
        let page = store
            .list(KeyRange::all(), 1_000, cursor, ReadOptions::default())
            .await
            .unwrap();
        revision.get_or_insert(page.revision);
        pairs.extend(
            page.pairs
                .into_iter()
                .map(|(key, value)| (key, value.to_vec())),
        );
        match page.next {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    (revision.unwrap(), pairs)
}

fn txn_ids(snapshot: &Snapshot) -> Vec<TxnId> {
    snapshot
        .1
        .iter()
        .filter_map(|(key, _)| key.as_slice().strip_prefix(b"x/txn/".as_slice()))
        .filter(|id| id.len() == 8)
        .map(|id| TxnId(u64::from_be_bytes(id.try_into().unwrap())))
        .collect()
}

#[test]
fn old_server_tasks_write_nothing_after_lock_release() {
    let dir = ScratchDir(
        std::env::temp_dir().join(format!("ferrolap-m4-lock-lifecycle-{}", std::process::id())),
    );
    fs::create_dir_all(&dir.0).unwrap();
    let config = dir.0.join("ferrolap.toml");
    fs::write(
        &config,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n\
             [query]\nquery_timeout = \"1s\"\n",
            dir.0.join("data").display()
        ),
    )
    .unwrap();

    // The old server's runtime stays alive for the whole test, so any task it
    // left behind could still run after the new server starts.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let old = ferrolap_server::run_with(Some(&config)).unwrap();
    runtime.block_on(async {
        let session = old.open_embedded_session();
        for sql in [
            "CREATE DATABASE LockDb",
            "USE LockDb",
            "CREATE TABLE T (Id INT NOT NULL)",
        ] {
            session.execute_sql(sql).await.unwrap();
        }
    });

    // Hold the next metadata write (the INSERT's begin) inside redb.
    let armed = Arc::new(AtomicBool::new(true));
    let (reached_tx, reached_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let reached_tx = Mutex::new(reached_tx);
    let release_rx = Mutex::new(release_rx);
    let hook_armed = armed.clone();
    ferrolap_meta_local::set_write_in_flight_hook(Some(Arc::new(move || {
        if hook_armed.swap(false, Ordering::SeqCst) {
            reached_tx.lock().unwrap().send(()).unwrap();
            let _ = release_rx.lock().unwrap().recv();
        }
    })));

    let error = runtime.block_on(async {
        let session = old.open_embedded_session();
        session.execute_sql("USE LockDb").await.unwrap();
        match session.execute_sql("INSERT INTO T (Id) VALUES (1)").await {
            Ok(_) => panic!("INSERT must time out while its begin is held"),
            Err(error) => error,
        }
    });
    assert_eq!(error.kind(), &ErrorKind::Timeout, "got {error}");
    reached_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the INSERT begin write reached redb");

    // Dropping the old server must wait for the write already inside redb.
    let dropper = std::thread::spawn(move || drop(old));
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !dropper.is_finished(),
        "the old server released its lock while a metadata write was in flight"
    );
    release_tx.send(()).unwrap();
    dropper.join().unwrap();
    ferrolap_meta_local::set_write_in_flight_hook(None);

    // The lock is free, so the new server starts on the same data directory.
    let new = ferrolap_server::run_with(Some(&config)).unwrap();
    let store = new.metadata_store();
    let before = runtime.block_on(snapshot(&store));
    std::thread::sleep(Duration::from_millis(500));
    let after = runtime.block_on(snapshot(&store));
    assert_eq!(
        before, after,
        "a task of the old server wrote to the new server's metadata"
    );

    // Recovery on the new server owns the outcome of the interrupted INSERT:
    // any transaction record is the restart abort, never a late write from
    // the old server's request or cleanup path.
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let manager = MetaTxnManager::new(
        store.clone(),
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        Arc::new(move || now),
        Duration::from_secs(30),
    );
    for id in txn_ids(&after) {
        let info = runtime.block_on(manager.get(id)).unwrap().unwrap();
        assert_eq!(info.state, TxnState::Aborted, "txn {id:?}");
        assert_eq!(info.reason.as_deref(), Some("server restarted"));
    }

    drop(new);
    drop(runtime);
}
