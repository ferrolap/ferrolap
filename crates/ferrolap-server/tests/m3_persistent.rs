//! M3 sign-off reservation 3 on the persistent path: `commit_is_atomic_with_extras`
//! against redb, refusing to start when the orphan grace period is not above the
//! timeout ceiling (no LOCK, no redb), and resuming `g/dropdb/` through `ferrolapd`
//! across a 256-entry list page.

use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrolap_catalog::{
    CatalogStore, ColumnMeta, DatabaseState, ListPage, MetaCatalogStore, MetaKey, MetaOp,
    MetaStore, ReadOptions, database_key, database_name_key, encode_database_meta,
};
use ferrolap_common::{ColumnId, Config, DbId, ErrorKind, parse_duration};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_storage_api::conformance::DuplicateSuite;
use ferrolap_storage_api::{TableFormat, initial_head_extras};
use ferrolap_storage_columnar::ColumnarFormat;
use ferrolap_types::LogicalType;
use object_store::memory::InMemory;

const DROPDB_PAGE: usize = 256;
const DROPDB_COUNT: usize = DROPDB_PAGE + 1;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m3p-{tag}-{}-{nanos}-{}",
            std::process::id(),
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

fn write_config(dir: &ScratchDir, extra: &str) -> PathBuf {
    let path = dir.0.join("ferrolap.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[storage]\ndata_dir = \"{}\"\n{extra}",
            dir.0.join("data").display()
        ),
    )
    .unwrap();
    path
}

struct Reap {
    status: std::process::ExitStatus,
}

fn wait_reap(child: &mut std::process::Child, timeout: std::time::Duration) -> Reap {
    use std::time::Instant;

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return Reap { status };
        }
        if Instant::now() >= deadline {
            let _ = Command::new("kill")
                .args(["-KILL", &child.id().to_string()])
                .status();
            let kill_deadline = Instant::now() + std::time::Duration::from_secs(5);
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    return Reap { status };
                }
                if Instant::now() >= kill_deadline {
                    return Reap {
                        status: child.wait().unwrap(),
                    };
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

fn startup_output(config: &std::path::Path) -> std::process::Output {
    use std::io::Read;
    use std::process::Stdio;
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    let mut command = Command::new(env!("CARGO_BIN_EXE_ferrolapd"));
    command.arg("--config").arg(config);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut stdout_pipe = child.stdout.take().unwrap();
    let mut stderr_pipe = child.stderr.take().unwrap();
    let ready = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ready);
    let stdout_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            match stdout_pipe.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if buf
                        .windows(b"ferrolapd ready".len())
                        .any(|window| window == b"ferrolapd ready")
                    {
                        flag.store(true, Ordering::SeqCst);
                    }
                }
                Err(_) => break,
            }
        }
        buf
    });
    let stderr_handle = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 512];
        loop {
            match stderr_pipe.read(&mut tmp) {
                Ok(0) | Err(_) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
            }
        }
        buf
    });
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if ready.load(Ordering::SeqCst) || Instant::now() > deadline {
            let _ = Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status();
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = wait_reap(&mut child, std::time::Duration::from_secs(10)).status;
    std::process::Output {
        status,
        stdout: stdout_handle.join().unwrap(),
        stderr: stderr_handle.join().unwrap(),
    }
}

fn redb_path(dir: &ScratchDir) -> PathBuf {
    dir.0.join("data").join("meta").join("ferrolap.redb")
}

fn lock_path(dir: &ScratchDir) -> PathBuf {
    dir.0.join("data").join("LOCK")
}

fn dropdb_key(db: DbId) -> MetaKey {
    MetaKey::new([b"g/dropdb/".as_slice(), &db.0.to_be_bytes()].concat())
}

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_ferrolapd")
}

/// Builds a `[storage]` / `[http]` fragment whose orphan grace period equals
/// `max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin` computed
/// from the live default configuration, so the test does not hard-code stale
/// durations.
fn grace_period_at_timeout_ceiling() -> String {
    let cfg = Config::default();
    let txn = parse_duration(&cfg.storage.txn_timeout).unwrap();
    let stream = parse_duration(&cfg.http.stream_load_max_timeout).unwrap();
    let skew = parse_duration(&cfg.storage.gc_clock_skew_margin).unwrap();
    let limit = txn.max(stream).checked_add(skew).expect("timeout ceiling");
    format!(
        "orphan_grace_period = \"{}s\"\ntxn_timeout = \"{}\"\ngc_clock_skew_margin = \"{}\"\n[http]\nstream_load_max_timeout = \"{}\"\n",
        limit.as_secs(),
        cfg.storage.txn_timeout,
        cfg.storage.gc_clock_skew_margin,
        cfg.http.stream_load_max_timeout
    )
}

fn assert_nothing_created(dir: &ScratchDir) {
    assert!(
        !dir.0.join("data").exists(),
        "refused startup must not create data_dir"
    );
    assert!(
        !lock_path(dir).exists(),
        "refused startup must not take LOCK"
    );
    assert!(
        !redb_path(dir).exists(),
        "refused startup must not create redb"
    );
}

async fn suite() -> (ScratchDir, DuplicateSuite) {
    let dir = ScratchDir::new("extras");
    let path = redb_path(&dir);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let meta: Arc<RedbMetaStore> = Arc::new(RedbMetaStore::open(&path).unwrap());
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let catalog = MetaCatalogStore::new(meta.clone());
    let db = catalog.create_database("db").await.unwrap();
    let table_id = catalog.allocate_table_id().await.unwrap();
    let table = ferrolap_catalog::TableMeta::duplicate_column(
        table_id,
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
    // 定案第 4 条：注入对象存储的测试使用生产列存格式。
    let format = ColumnarFormat::new().with_meta(meta.clone());
    let head = format.create(&table, store.clone()).await.unwrap();
    catalog
        .create_table(
            db,
            table.clone(),
            initial_head_extras(table.id, &head).unwrap(),
        )
        .await
        .unwrap();
    let committer = Arc::new(format.committer(store.clone()).unwrap());
    let handle = format.open(&table, store).unwrap();
    let suite = DuplicateSuite::new(
        table.id,
        table.schema_version,
        meta,
        handle,
        committer.clone(),
        committer,
    );
    (dir, suite)
}

#[tokio::test]
async fn commit_is_atomic_with_extras_on_redb() {
    let (_dir, suite) = suite().await;
    suite.commit_is_atomic_with_extras().await;
}

#[test]
fn failed_grace_period_check_refuses_start_before_lock_and_redb() {
    let dir = ScratchDir::new("grace-lib");
    let path = write_config(&dir, &grace_period_at_timeout_ceiling());
    let err = ferrolap_server::run_with(Some(&path)).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
    assert!(err.to_string().contains("refusing to start"), "{err}");
    assert!(err.to_string().contains("orphan_grace_period"), "{err}");
    assert_nothing_created(&dir);
}

#[test]
fn ferrolapd_binary_refuses_start_on_failed_grace_period_check() {
    let dir = ScratchDir::new("grace-bin");
    let path = write_config(&dir, &grace_period_at_timeout_ceiling());
    let output = Command::new(bin())
        .arg("--config")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("refusing to start"), "{stderr}");
    assert!(stderr.contains("orphan_grace_period"), "{stderr}");
    assert_nothing_created(&dir);
}

async fn list_dropdb(store: &RedbMetaStore) -> ListPage {
    store
        .list(
            ferrolap_catalog::KeyRange::prefix(b"g/dropdb/"),
            DROPDB_PAGE,
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap()
}

async fn plant_interrupted_drop(
    store: &RedbMetaStore,
    catalog: &MetaCatalogStore<RedbMetaStore>,
    name: &str,
) -> DbId {
    let db = catalog.create_database(name).await.unwrap();
    let mut record = catalog.get_database(db).await.unwrap().unwrap();
    record.state = DatabaseState::Dropping;
    let db_key = database_key(db);
    let name_key = database_name_key(name);
    let db_raw = store
        .get(db_key.as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let name_raw = store
        .get(name_key.as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    store
        .write_batch(vec![
            MetaOp::Expect {
                key: db_key.clone(),
                expected: Some(db_raw),
            },
            MetaOp::Expect {
                key: name_key.clone(),
                expected: Some(name_raw),
            },
            MetaOp::Delete { key: name_key },
            MetaOp::Put {
                key: db_key,
                value: encode_database_meta(&record).unwrap().into(),
            },
            MetaOp::Put {
                key: dropdb_key(db),
                value: Bytes::from_static(b"interrupted"),
            },
        ])
        .await
        .unwrap();
    db
}

#[test]
fn interrupted_drop_database_resumes_through_ferrolapd() {
    let dir = ScratchDir::new("dropdb");
    let config = write_config(&dir, "\n[mysql]\nport = 0\n[http]\nport = 0\n");
    fs::create_dir_all(redb_path(&dir).parent().unwrap()).unwrap();

    let kept = "KeepMe";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dropped = runtime.block_on(async {
        let store = Arc::new(RedbMetaStore::open(redb_path(&dir)).unwrap());
        let catalog = MetaCatalogStore::new(store.clone());
        catalog.create_database(kept).await.unwrap();
        let mut ids = Vec::with_capacity(DROPDB_COUNT);
        for i in 0..DROPDB_COUNT {
            ids.push(plant_interrupted_drop(&store, &catalog, &format!("Drop{i:03}")).await);
        }
        let first = list_dropdb(&store).await;
        assert_eq!(first.pairs.len(), DROPDB_PAGE);
        assert!(first.next.is_some(), "resume must cross the 256-entry page");
        // Records must still exist under their ids before ferrolapd resumes.
        for &id in &ids {
            assert_eq!(
                catalog.get_database(id).await.unwrap().unwrap().state,
                DatabaseState::Dropping
            );
        }
        store.close();
        ids
    });

    let output = startup_output(&config);
    assert!(
        output.status.success(),
        "ferrolapd: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("config ok"), "{stdout}");

    runtime.block_on(async {
        let store = RedbMetaStore::open(redb_path(&dir)).unwrap();
        let leftover = store
            .list(
                ferrolap_catalog::KeyRange::prefix(b"g/dropdb/"),
                1024,
                None,
                ReadOptions::default(),
            )
            .await
            .unwrap();
        assert!(
            leftover.pairs.is_empty() && leftover.next.is_none(),
            "resume must clear every g/dropdb/ marker"
        );
        let catalog = MetaCatalogStore::new(Arc::new(store));
        assert!(catalog.database_by_name(kept).await.unwrap().is_some());
        for id in dropped {
            assert!(
                catalog.get_database(id).await.unwrap().is_none(),
                "dropped database {id:?} must be removed, not only hidden from the name index"
            );
        }
    });
}

/// Same refusal when `stream_load_max_timeout` is the larger term in the ceiling.
#[test]
fn failed_grace_period_check_when_stream_timeout_dominates() {
    let dir = ScratchDir::new("grace-stream");
    let cfg = Config::default();
    let txn = parse_duration(&cfg.storage.txn_timeout).unwrap();
    let skew = parse_duration(&cfg.storage.gc_clock_skew_margin).unwrap();
    let stream = txn + std::time::Duration::from_secs(60);
    let limit = stream.checked_add(skew).expect("timeout ceiling");
    let extra = format!(
        "orphan_grace_period = \"{}s\"\ntxn_timeout = \"{}\"\ngc_clock_skew_margin = \"{}\"\n[http]\nstream_load_max_timeout = \"{}s\"\n",
        limit.as_secs(),
        cfg.storage.txn_timeout,
        cfg.storage.gc_clock_skew_margin,
        stream.as_secs()
    );
    let path = write_config(&dir, &extra);
    let err = ferrolap_server::run_with(Some(&path)).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
    assert!(err.to_string().contains("orphan_grace_period"), "{err}");
    assert_nothing_created(&dir);
}
