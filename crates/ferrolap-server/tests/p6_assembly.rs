//! M3 P6: server assembles LOCK + redb, injects the engine, recovers, and
//! resumes catalog after restart. Engine::open() remains the memory path.

use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::Array;
use ferrolap_catalog::{
    BeginTxn, MetaError, MetaKey, MetaOp, MetaStore, MetaTxnManager, TxnKind, TxnManager, TxnOwner,
    TxnState,
};
use ferrolap_common::{Config, DbId, ErrorKind, TableId};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_protocol::{Credential, QueryBackend, QueryOutput};
use ferrolap_session::Engine;
use futures::StreamExt;

struct ScratchDir(std::path::PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn scratch(name: &str) -> ScratchDir {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ferrolap-p6-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();
    ScratchDir(dir)
}

fn write_config(dir: &ScratchDir) -> std::path::PathBuf {
    let data_dir = dir.0.join("data");
    let path = dir.0.join("ferrolap.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n",
            data_dir.display()
        ),
    )
    .unwrap();
    path
}

fn data_dir(dir: &ScratchDir) -> std::path::PathBuf {
    dir.0.join("data")
}

async fn row_names(result: QueryOutput) -> Vec<String> {
    let QueryOutput::Rows { mut stream, .. } = result else {
        panic!("expected SQL result rows");
    };
    let batch = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .expect("name column");
    (0..col.len()).map(|i| col.value(i).to_owned()).collect()
}

#[tokio::test]
async fn start_with_data_dir_creates_lock_and_redb() {
    let dir = scratch("start");
    let path = write_config(&dir);
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    let root = data_dir(&dir);
    assert!(root.join("LOCK").is_file(), "LOCK must exist after start");
    assert!(
        root.join("meta").join("ferrolap.redb").is_file(),
        "redb must be opened at <data_dir>/meta/ferrolap.redb"
    );
    let session = server.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE PersistDb")
        .await
        .unwrap();
    let names = row_names(session.execute_sql("SHOW DATABASES").await.unwrap()).await;
    assert!(
        names.iter().any(|name| name == "PersistDb"),
        "catalog must be usable after persistent start, got {names:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_and_select_on_the_persistent_path() {
    let dir = scratch("insert");
    let path = write_config(&dir);
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    let session = server.open_embedded_session();
    for sql in [
        "CREATE DATABASE InsDb",
        "USE InsDb",
        "CREATE TABLE T (Id INT NOT NULL, Note VARCHAR(30))",
        "INSERT INTO T (Id, Note) VALUES (1, 'a'), (2, 'b')",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    let QueryOutput::Rows { mut stream, .. } =
        session.execute_sql("SELECT COUNT(*) FROM T").await.unwrap()
    else {
        panic!("expected rows");
    };
    let batch = futures::StreamExt::next(&mut stream)
        .await
        .unwrap()
        .unwrap();
    let count = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(count, 2);
}

#[test]
fn second_start_on_same_data_dir_fails_with_lock_conflict() {
    let dir = scratch("lock");
    let path = write_config(&dir);
    let _held = ferrolap_server::run_with(Some(&path)).unwrap();
    let err = ferrolap_server::run_with(Some(&path)).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Conflict);
    assert!(
        err.to_string().contains("held by another process"),
        "lock conflict must be explicit, got {err}"
    );
}

#[test]
fn drop_without_close_keeps_the_data_dir_lock() {
    let dir = scratch("drop-no-close");
    let path = write_config(&dir);
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    drop(server);
    let err = ferrolap_server::run_with(Some(&path)).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Conflict);
}

#[tokio::test]
async fn drop_without_close_rejects_new_metadata_writes() {
    let dir = scratch("drop-rejects-writes");
    let path = write_config(&dir);
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    let old = server.metadata_store();
    drop(server);
    let err = ferrolap_server::run_with(Some(&path)).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Conflict);
    let result = old
        .write_batch(vec![MetaOp::Put {
            key: MetaKey::new("zz/after-drop"),
            value: "late".into(),
        }])
        .await;
    assert!(
        matches!(result, Err(MetaError::Unavailable)),
        "Drop fallback must refuse new writes, got {result:?}"
    );
}

#[test]
fn close_is_idempotent_and_releases_the_lock() {
    let dir = scratch("close-idempotent");
    let path = write_config(&dir);
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    server.close();
    server.close();
    drop(server);
    let _server = ferrolap_server::run_with(Some(&path)).unwrap();
}

#[test]
fn concurrent_close_waits_and_releases_the_lock() {
    let dir = scratch("close-concurrent");
    let path = write_config(&dir);
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    std::thread::scope(|scope| {
        scope.spawn(|| server.close());
        scope.spawn(|| server.close());
    });
    assert!(server.is_closed());
    drop(server);
    let _server = ferrolap_server::run_with(Some(&path)).unwrap();
}

#[tokio::test]
async fn catalog_survives_restart_on_the_same_data_dir() {
    let dir = scratch("restart");
    let path = write_config(&dir);
    {
        let server = ferrolap_server::run_with(Some(&path)).unwrap();
        let session = server.open_embedded_session();
        session.execute_sql("CREATE DATABASE Db").await.unwrap();
        session.execute_sql("USE Db").await.unwrap();
        session
            .execute_sql("CREATE TABLE T (id BIGINT NOT NULL)")
            .await
            .unwrap();
        server.close();
    }
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    let session = server.open_embedded_session();
    let databases = row_names(session.execute_sql("SHOW DATABASES").await.unwrap()).await;
    assert!(
        databases.iter().any(|name| name == "Db"),
        "database must survive restart, got {databases:?}"
    );
    session.execute_sql("USE Db").await.unwrap();
    let tables = row_names(session.execute_sql("SHOW TABLES").await.unwrap()).await;
    assert!(
        tables.iter().any(|name| name == "T"),
        "table must survive restart, got {tables:?}"
    );
}

#[tokio::test]
async fn recover_on_startup_aborts_prepare_after_server_restart() {
    let dir = scratch("recover");
    let path = write_config(&dir);
    {
        let server = ferrolap_server::run_with(Some(&path)).unwrap();
        server.close();
    }
    let store = std::sync::Arc::new(
        RedbMetaStore::open(data_dir(&dir).join("meta").join("ferrolap.redb")).unwrap(),
    );
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let txn = MetaTxnManager::new(
        std::sync::Arc::clone(&store),
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        std::sync::Arc::new(move || now),
        Duration::from_secs(30),
    );
    let handle = txn
        .begin(BeginTxn {
            db: DbId(1),
            tables: vec![TableId(1)],
            kind: TxnKind::Insert,
            label: Some("running".into()),
            timeout: Duration::from_secs(30),
            ext: Default::default(),
        })
        .await
        .unwrap();
    let id = handle.txn();
    drop(txn);
    drop(store);

    {
        let server = ferrolap_server::run_with(Some(&path)).unwrap();
        server.close();
    }
    let store = std::sync::Arc::new(
        RedbMetaStore::open(data_dir(&dir).join("meta").join("ferrolap.redb")).unwrap(),
    );
    let txn = MetaTxnManager::new(
        store,
        TxnOwner {
            node_id: 0,
            incarnation: 0,
        },
        std::sync::Arc::new(move || now + 1_000),
        Duration::from_secs(30),
    );
    let info = txn.get(id).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    assert_eq!(info.reason.as_deref(), Some("server restarted"));
}

#[test]
fn engine_open_and_open_with_config_stay_on_the_memory_store() {
    let dir = scratch("memory");
    let data = data_dir(&dir);
    let mut config = Config::default();
    config.storage.data_dir = data.display().to_string();
    let engine = Engine::open_with_config(&config).unwrap();
    assert!(!data.exists(), "open_with_config must not create data_dir");
    drop(engine);
    let _ = Engine::open();
    assert!(
        !data.exists(),
        "Engine::open must not create a configured data_dir path it never received"
    );
}

#[tokio::test]
async fn authenticate_uses_configured_accounts_on_the_persistent_path() {
    let dir = scratch("auth");
    let path = write_config(&dir);
    let mut settings = fs::read_to_string(&path).unwrap();
    // SHA1(SHA1("password")), MySQL's PASSWORD('password').
    settings.push_str(
        "[[auth.users]]\nname = \"app\"\npassword_sha1 = \"*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19\"\n",
    );
    fs::write(&path, settings).unwrap();
    let server = ferrolap_server::run_with(Some(&path)).unwrap();
    let plain = |user: &str, password: &str| Credential {
        user: user.into(),
        password: password.into(),
        ..Credential::default()
    };
    let principal = server
        .authenticate(&plain("app", "password"))
        .await
        .unwrap();
    assert_eq!(principal.user, "app");
    for (user, password) in [("app", "wrong"), ("app", ""), ("ghost", "password")] {
        let err = server
            .authenticate(&plain(user, password))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::AccessDenied, "{user}/{password}");
    }
    // No root entry: the implicit root has an empty password (loopback only).
    assert_eq!(
        server.authenticate(&plain("root", "")).await.unwrap().user,
        "root"
    );
}
