//! M3 P5: restart / kill durability, recover_on_startup on redb, HSAP field
//! readback, g/dropdb/ resume, and corrupt-file refuse-start.
//!
//! PR scale is 50 kill rounds in the default `cargo test` set. Daily scale
//! (1,000 rounds) is `#[ignore]` and is not a performance gate.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, ColumnMeta, CommitExtras, DatabaseState, IdSequence,
    KeysType, MetaCatalogStore, MetaKey, MetaOp, MetaStore, MetaTxnManager, MetaWrite, Orientation,
    ReadOptions, TableMeta, TxnKind, TxnManager, TxnOwner, TxnState, database_key,
    database_name_key, encode_database_meta, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, Error, Result, TableId};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_types::LogicalType;

const READ: ReadOptions = ReadOptions {
    min_revision: None,
    consistency: ferrolap_catalog::ReadConsistency::Linearizable,
};
const OWNER: TxnOwner = TxnOwner {
    node_id: 1,
    incarnation: 1,
};
const PR_ROUNDS: u32 = 50;
const DAILY_ROUNDS: u32 = 1_000;
const MID_WRITE_ROUNDS: u32 = 10;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-redb-p5-{tag}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn db_path(&self) -> PathBuf {
        self.0.join("ferrolap.redb")
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(path: &Path) -> RedbMetaStore {
    RedbMetaStore::open(path).expect("open redb MetaStore")
}

fn column() -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(1),
        name: "id".into(),
        logical_type: LogicalType::BigInt,
        nullable: false,
        comment: None,
    }
}

fn hsap_tables(db: DbId, pk: TableId, uk: TableId) -> [(TableMeta, &'static str); 2] {
    let mut row = TableMeta::primary_key_row(pk, db, "表/T", vec![ColumnId(1)], vec![column()]);
    row.clustering_key = vec![ColumnId(1)];
    let mut hybrid = TableMeta::primary_key_row(uk, db, "表/t", vec![ColumnId(1)], vec![column()]);
    hybrid.keys_type = KeysType::UniqueKeys;
    hybrid.orientation = Orientation::Hybrid;
    hybrid.clustering_key = vec![ColumnId(1)];
    [(row, "表/T"), (hybrid, "表/t")]
}

fn opaque_head(db: DbId, table: TableId) -> CommitExtras {
    CommitExtras {
        expects: Vec::new(),
        writes: vec![MetaWrite::Put {
            key: table_head_key(table),
            value: Bytes::from(format!("db_{}/tbl_{}/", db.0, table.0)),
        }],
    }
}

fn test_head_prefix(head: &[u8]) -> Result<String> {
    std::str::from_utf8(head)
        .map(str::to_owned)
        .map_err(|err| Error::internal(format!("opaque head is not UTF-8: {err}")))
}

fn be_key(prefix: &[u8], id: u64, suffix: Option<u64>) -> MetaKey {
    let mut raw = prefix.to_vec();
    raw.extend_from_slice(&id.to_be_bytes());
    if let Some(extra) = suffix {
        raw.push(b'/');
        raw.extend_from_slice(&extra.to_be_bytes());
    }
    MetaKey::new(raw)
}

fn json_u64(bytes: &[u8], field: &str) -> u64 {
    let text = std::str::from_utf8(bytes).expect("txn record UTF-8");
    let needle = format!("\"{field}\":");
    let rest = text
        .split(&needle)
        .nth(1)
        .unwrap_or_else(|| panic!("missing {field}"));
    rest.split([',', '}'])
        .next()
        .expect("field value")
        .parse()
        .unwrap_or_else(|_| panic!("invalid {field}"))
}

fn manager(store: Arc<RedbMetaStore>, clock: u64) -> MetaTxnManager<RedbMetaStore> {
    let now = Arc::new(AtomicU64::new(clock));
    MetaTxnManager::new(
        store,
        OWNER,
        Arc::new(move || now.load(Ordering::Relaxed)),
        Duration::from_secs(10),
    )
}

async fn commit(
    store: &RedbMetaStore,
    txn: &MetaTxnManager<RedbMetaStore>,
    handle: &ferrolap_catalog::TxnHandle,
) {
    let extras = txn.commit_extras(handle);
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        match write {
            MetaWrite::Put { key, value } => ops.push(MetaOp::Put { key, value }),
            MetaWrite::Delete { key } => ops.push(MetaOp::Delete { key }),
        }
    }
    let outcome = store.write_batch(ops).await.expect("commit extras");
    assert!(
        matches!(outcome, ferrolap_catalog::BatchOutcome::Applied { .. }),
        "commit must apply, got {outcome:?}"
    );
}

async fn mark_prepared(store: &RedbMetaStore, handle: &ferrolap_catalog::TxnHandle) {
    let raw = handle.prepare_bytes().clone();
    let start_ms = json_u64(&raw, "start_ms");
    let text = std::str::from_utf8(&raw)
        .unwrap()
        .replace("\"state\":\"PREPARE\"", "\"state\":\"PREPARED\"");
    store
        .write_batch(vec![
            MetaOp::Put {
                key: be_key(b"x/txn/", handle.txn().0, None),
                value: Bytes::from(text),
            },
            MetaOp::Delete {
                key: be_key(b"x/run/", start_ms, Some(handle.txn().0)),
            },
        ])
        .await
        .expect("mark prepared");
}

async fn begin(
    txn: &MetaTxnManager<RedbMetaStore>,
    db: DbId,
    label: Option<&str>,
) -> ferrolap_catalog::TxnHandle {
    txn.begin(BeginTxn {
        db,
        tables: vec![TableId(1)],
        kind: TxnKind::Insert,
        label: label.map(str::to_owned),
        timeout: Duration::from_secs(30),
        ext: Bytes::new(),
    })
    .await
    .expect("begin")
}

fn seed_key(round: u32, index: u32) -> MetaKey {
    MetaKey::new(format!("p5/r/{round}/{index}"))
}

async fn write_applied_round(store: &RedbMetaStore, round: u32) {
    let mut ops = Vec::new();
    for index in 0..8 {
        ops.push(MetaOp::Put {
            key: seed_key(round, index),
            value: Bytes::from(format!("v-{round}-{index}")),
        });
    }
    let outcome = store.write_batch(ops).await.expect("round batch");
    assert!(
        matches!(outcome, ferrolap_catalog::BatchOutcome::Applied { .. }),
        "round {round} must apply, got {outcome:?}"
    );
    let _ = store
        .next_id(IdSequence::Table, 1)
        .await
        .expect("round next_id");
}

async fn assert_applied_round(store: &RedbMetaStore, round: u32) {
    for index in 0..8 {
        assert_eq!(
            store
                .get(seed_key(round, index).as_slice(), READ)
                .await
                .expect("get after restart"),
            Some(Bytes::from(format!("v-{round}-{index}"))),
            "Applied write p5/r/{round}/{index} must be visible after restart"
        );
    }
}

fn spawn_helper(dir: &Path, mode: &str, extra: &[(&str, String)]) -> Command {
    let mut cmd = Command::new(std::env::current_exe().unwrap());
    cmd.env("FERROLAP_P5_HELPER", mode)
        .env("FERROLAP_P5_DIR", dir)
        .args(["--exact", "p5_restart_helper", "--nocapture"])
        .stdin(Stdio::null());
    for (key, value) in extra {
        cmd.env(key, value);
    }
    cmd
}

fn wait_for_line(child: &mut std::process::Child, expected: &str, timeout: Duration) {
    let stdout = child.stdout.take().expect("helper stdout");
    let (tx, rx) = mpsc::channel();
    let expected = expected.to_owned();
    let want = expected.clone();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line == want {
                let _ = tx.send(());
                break;
            }
        }
    });
    rx.recv_timeout(timeout)
        .unwrap_or_else(|_| panic!("helper must report {expected}"));
}

fn maybe_run_helper() {
    let Ok(mode) = std::env::var("FERROLAP_P5_HELPER") else {
        return;
    };
    let dir = PathBuf::from(std::env::var("FERROLAP_P5_DIR").expect("FERROLAP_P5_DIR"));
    let db_path = dir.join("ferrolap.redb");
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    match mode.as_str() {
        "applied-hold" => {
            let round: u32 = std::env::var("FERROLAP_P5_ROUND")
                .expect("round")
                .parse()
                .expect("round");
            runtime.block_on(async {
                let store = open(&db_path);
                write_applied_round(&store, round).await;
            });
            println!("APPLIED");
            let _ = std::io::stdout().flush();
            loop {
                std::thread::sleep(Duration::from_secs(60));
            }
        }
        "atomic-loop" => {
            let log_path = dir.join("progress.log");
            runtime.block_on(async {
                let store = open(&db_path);
                let mut index = 0u32;
                loop {
                    let left = MetaKey::new(format!("p5/pair/{index}/a"));
                    let right = MetaKey::new(format!("p5/pair/{index}/b"));
                    let outcome = store
                        .write_batch(vec![
                            MetaOp::Put {
                                key: left,
                                value: Bytes::from(format!("a{index}")),
                            },
                            MetaOp::Put {
                                key: right,
                                value: Bytes::from(format!("b{index}")),
                            },
                        ])
                        .await
                        .expect("pair batch");
                    assert!(
                        matches!(outcome, ferrolap_catalog::BatchOutcome::Applied { .. }),
                        "pair {index} must apply, got {outcome:?}"
                    );
                    let mut log = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(&log_path)
                        .expect("progress log");
                    writeln!(log, "{index}").expect("log write");
                    log.sync_all().expect("log fsync");
                    index += 1;
                }
            });
        }
        other => panic!("unknown FERROLAP_P5_HELPER={other:?}"),
    }
}

#[test]
fn p5_restart_helper() {
    maybe_run_helper();
}

#[tokio::test]
async fn hsap_pk_orientation_and_clustering_key_survive_reopen() {
    let dir = ScratchDir::new("hsap");
    let db;
    let tables;
    {
        let store = Arc::new(open(&dir.db_path()));
        let catalog = MetaCatalogStore::new(store);
        db = catalog.create_database("Db").await.unwrap();
        let pk = catalog.allocate_table_id().await.unwrap();
        let uk = catalog.allocate_table_id().await.unwrap();
        tables = hsap_tables(db, pk, uk);
        for (meta, _) in &tables {
            catalog
                .create_table(db, meta.clone(), opaque_head(db, meta.id))
                .await
                .unwrap();
        }
    }
    let store = Arc::new(open(&dir.db_path()));
    let catalog = MetaCatalogStore::new(store);
    for (expected, name) in &tables {
        let by_id = catalog.get_table(expected.id).await.unwrap().expect("id");
        let by_name = catalog
            .table_by_name(db, name)
            .await
            .unwrap()
            .expect("name");
        for got in [&by_id, &by_name] {
            assert_eq!(got.primary_key, expected.primary_key, "{name} primary_key");
            assert_eq!(got.orientation, expected.orientation, "{name} orientation");
            assert_eq!(
                got.clustering_key, expected.clustering_key,
                "{name} clustering_key"
            );
            assert_eq!(got.keys_type, expected.keys_type, "{name} keys_type");
            assert_eq!(got, expected, "{name} full TableMeta");
        }
    }
}

#[tokio::test]
async fn recover_on_startup_aborts_prepare_and_keeps_prepared() {
    let dir = ScratchDir::new("recover");
    let running_id;
    let prepared_id;
    let visible_id;
    let aborted_id;
    let next_txn_before;
    {
        let store = Arc::new(open(&dir.db_path()));
        let txn = manager(Arc::clone(&store), 1_000);
        let running = begin(&txn, DbId(5), Some("running")).await;
        let prepared = begin(&txn, DbId(5), Some("prepared")).await;
        let visible = begin(&txn, DbId(5), None).await;
        let aborted = begin(&txn, DbId(5), None).await;
        mark_prepared(store.as_ref(), &prepared).await;
        commit(store.as_ref(), &txn, &visible).await;
        txn.abort(
            aborted.clone(),
            AbortReason {
                message: "cancelled".into(),
            },
        )
        .await
        .unwrap();
        running_id = running.txn();
        prepared_id = prepared.txn();
        visible_id = visible.txn();
        aborted_id = aborted.txn();
        next_txn_before = store.next_id(IdSequence::Txn, 0).await.unwrap();
        drop(txn);
        drop(store);
    }

    let store = Arc::new(open(&dir.db_path()));
    let txn = manager(Arc::clone(&store), 2_000);
    assert_eq!(txn.recover_on_startup().await.unwrap(), 1);
    assert_eq!(txn.recover_on_startup().await.unwrap(), 0);

    let restarted = txn.get(running_id).await.unwrap().unwrap();
    assert_eq!(restarted.state, TxnState::Aborted);
    assert_eq!(restarted.reason.as_deref(), Some("server restarted"));
    assert_eq!(
        txn.get(prepared_id).await.unwrap().unwrap().state,
        TxnState::Prepared
    );
    assert_eq!(
        txn.get(visible_id).await.unwrap().unwrap().state,
        TxnState::Visible
    );
    assert_eq!(
        txn.get(aborted_id)
            .await
            .unwrap()
            .unwrap()
            .reason
            .as_deref(),
        Some("cancelled")
    );
    let next_txn_after = store.next_id(IdSequence::Txn, 1).await.unwrap();
    assert_eq!(
        next_txn_after.start, next_txn_before.start,
        "TxnId sequence must not go backwards after reopen and recover"
    );
    let table_ids = store.next_id(IdSequence::Table, 1).await.unwrap();
    assert_eq!(table_ids, 1..2, "unrelated sequences stay independent");
}

#[tokio::test]
async fn dropdb_scan_resumes_after_reopen() {
    let dir = ScratchDir::new("dropdb");
    let db;
    let table;
    {
        let store = Arc::new(open(&dir.db_path()));
        let catalog = MetaCatalogStore::new(Arc::clone(&store));
        db = catalog.create_database("ToDrop").await.unwrap();
        table = catalog.allocate_table_id().await.unwrap();
        let mut meta =
            TableMeta::primary_key_row(table, db, "t", vec![ColumnId(1)], vec![column()]);
        meta.clustering_key = vec![ColumnId(1)];
        catalog
            .create_table(db, meta, opaque_head(db, table))
            .await
            .unwrap();

        let mut record = catalog.get_database(db).await.unwrap().unwrap();
        record.state = DatabaseState::Dropping;
        let db_raw = store
            .get(database_key(db).as_slice(), READ)
            .await
            .unwrap()
            .unwrap();
        let name_raw = store
            .get(database_name_key("ToDrop").as_slice(), READ)
            .await
            .unwrap()
            .unwrap();
        store
            .write_batch(vec![
                MetaOp::Expect {
                    key: database_key(db),
                    expected: Some(db_raw),
                },
                MetaOp::Expect {
                    key: database_name_key("ToDrop"),
                    expected: Some(name_raw),
                },
                MetaOp::Delete {
                    key: database_name_key("ToDrop"),
                },
                MetaOp::Put {
                    key: database_key(db),
                    value: encode_database_meta(&record).unwrap().into(),
                },
                MetaOp::Put {
                    key: be_key(b"g/dropdb/", db.0, None),
                    value: Bytes::from_static(b"interrupted"),
                },
            ])
            .await
            .unwrap();
        assert!(catalog.get_table(table).await.unwrap().is_some());
        drop(catalog);
        drop(store);
    }

    let store = Arc::new(open(&dir.db_path()));
    let catalog = MetaCatalogStore::new(Arc::clone(&store));
    let page = store
        .list(
            ferrolap_catalog::KeyRange::prefix(b"g/dropdb/"),
            16,
            None,
            READ,
        )
        .await
        .unwrap();
    assert_eq!(page.pairs.len(), 1, "g/dropdb/ marker must survive reopen");
    let key = &page.pairs[0].0;
    let suffix = key.as_slice().strip_prefix(b"g/dropdb/").unwrap();
    let resumed = DbId(u64::from_be_bytes(suffix.try_into().unwrap()));
    assert_eq!(resumed, db);
    catalog
        .finish_drop_database(resumed, test_head_prefix)
        .await
        .unwrap();
    assert!(catalog.get_database(db).await.unwrap().is_none());
    assert!(catalog.get_table(table).await.unwrap().is_none());
    let leftover = store
        .list(
            ferrolap_catalog::KeyRange::prefix(b"g/dropdb/"),
            16,
            None,
            READ,
        )
        .await
        .unwrap();
    assert!(leftover.pairs.is_empty(), "resume must clear g/dropdb/");
}

#[tokio::test]
async fn applied_writes_survive_close_and_reopen() {
    let dir = ScratchDir::new("reopen");
    {
        let store = open(&dir.db_path());
        write_applied_round(&store, 0).await;
    }
    let store = open(&dir.db_path());
    assert_applied_round(&store, 0).await;
}

fn run_applied_kill_rounds(rounds: u32, tag: &str) {
    maybe_run_helper();
    for round in 0..rounds {
        let dir = ScratchDir::new(&format!("{tag}-{round}"));
        let mut child = spawn_helper(
            dir.path(),
            "applied-hold",
            &[("FERROLAP_P5_ROUND", round.to_string())],
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn applied-hold helper");
        wait_for_line(&mut child, "APPLIED", Duration::from_secs(20));
        child.kill().expect("SIGKILL after Applied");
        let _ = child.wait();
        let store = open(&dir.db_path());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(assert_applied_round(&store, round));
    }
}

#[test]
fn applied_writes_visible_after_kill_50_rounds() {
    run_applied_kill_rounds(PR_ROUNDS, "kill50");
}

#[test]
#[ignore]
fn applied_writes_visible_after_kill_1000_rounds() {
    run_applied_kill_rounds(DAILY_ROUNDS, "kill1000");
}

fn run_mid_write_kill_rounds(rounds: u32) {
    maybe_run_helper();
    for round in 0..rounds {
        let dir = ScratchDir::new(&format!("mid-{round}"));
        let mut child = spawn_helper(dir.path(), "atomic-loop", &[])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn atomic-loop helper");
        // Give the helper time to commit at least one batch, then kill mid-loop.
        let started = Instant::now();
        let log_path = dir.path().join("progress.log");
        while started.elapsed() < Duration::from_secs(10) {
            if std::fs::read_to_string(&log_path)
                .ok()
                .is_some_and(|text| !text.is_empty())
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(20));
        child.kill().expect("SIGKILL during writes");
        let _ = child.wait();

        let logged: Vec<u32> = std::fs::read_to_string(&log_path)
            .unwrap_or_default()
            .lines()
            .map(|line| line.parse().expect("index"))
            .collect();
        assert!(
            !logged.is_empty(),
            "round {round}: helper must log at least one Applied pair before kill"
        );
        let store = open(&dir.db_path());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            for index in &logged {
                let left = store
                    .get(format!("p5/pair/{index}/a").as_bytes(), READ)
                    .await
                    .unwrap();
                let right = store
                    .get(format!("p5/pair/{index}/b").as_bytes(), READ)
                    .await
                    .unwrap();
                assert_eq!(left, Some(Bytes::from(format!("a{index}"))));
                assert_eq!(right, Some(Bytes::from(format!("b{index}"))));
            }
            let next = logged.iter().copied().max().unwrap() + 1;
            let left = store
                .get(format!("p5/pair/{next}/a").as_bytes(), READ)
                .await
                .unwrap();
            let right = store
                .get(format!("p5/pair/{next}/b").as_bytes(), READ)
                .await
                .unwrap();
            assert_eq!(
                left.is_some(),
                right.is_some(),
                "round {round}: in-flight pair {next} must be all-or-nothing, got {left:?} / {right:?}"
            );
        });
    }
}

#[test]
fn kill_before_return_is_atomic() {
    run_mid_write_kill_rounds(MID_WRITE_ROUNDS);
}

#[tokio::test]
async fn truncated_or_corrupt_redb_refuses_to_start() {
    let dir = ScratchDir::new("corrupt");
    {
        let store = open(&dir.db_path());
        write_applied_round(&store, 7).await;
    }
    let original = std::fs::read(dir.db_path()).expect("read db");
    assert!(original.len() > 64, "seeded redb file should have content");

    std::fs::write(dir.db_path(), &original[..32]).expect("truncate");
    let truncated = RedbMetaStore::open(dir.db_path());
    assert!(
        truncated.is_err(),
        "truncated redb must refuse to open, got {:?}",
        truncated.err()
    );
    let truncated_again = RedbMetaStore::open(dir.db_path());
    assert!(
        truncated_again.is_err(),
        "a refused open must not silently rebuild the truncated file"
    );

    std::fs::write(dir.db_path(), b"this is not a redb database\n").expect("garbage");
    let garbage = RedbMetaStore::open(dir.db_path());
    assert!(
        garbage.is_err(),
        "corrupt redb must refuse to open, got {:?}",
        garbage.err()
    );
    let garbage_again = RedbMetaStore::open(dir.db_path());
    assert!(
        garbage_again.is_err(),
        "a refused open must not silently rebuild the corrupt file"
    );

    // Restore a valid file to prove the API still opens good data afterwards.
    std::fs::write(dir.db_path(), original).expect("restore");
    let store = open(&dir.db_path());
    assert_applied_round(&store, 7).await;
}
