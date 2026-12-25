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
use ferrolap_common::{ColumnId, DbId, Error, Result, TableId, TxnId};
use ferrolap_meta_local::{RedbMetaStore, set_write_in_flight_hook};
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

fn assert_applied(outcome: ferrolap_catalog::BatchOutcome, what: &str) {
    assert!(
        matches!(outcome, ferrolap_catalog::BatchOutcome::Applied { .. }),
        "{what} must apply, got {outcome:?}"
    );
}

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^ (z >> 31)
    }

    fn bounded(&mut self, n: u32) -> u32 {
        (self.next_u64() % u64::from(n.max(1))) as u32
    }
}

struct RoundExpect {
    puts: Vec<(String, String)>,
    dbs: Vec<(DbId, String)>,
    tables: Vec<(TableMeta, Bytes)>,
    txns: Vec<(TxnId, String)>,
    seqs: Vec<(IdSequence, u64)>,
}

fn seq_name(seq: IdSequence) -> &'static str {
    match seq {
        IdSequence::Db => "Db",
        IdSequence::Table => "Table",
        IdSequence::Partition => "Partition",
        IdSequence::Txn => "Txn",
        IdSequence::Stage => "Stage",
        IdSequence::RlJob => "RlJob",
        IdSequence::Node => "Node",
        IdSequence::Pin => "Pin",
        IdSequence::ExternalCatalog => "ExternalCatalog",
    }
}

fn parse_seq(name: &str) -> IdSequence {
    match name {
        "Db" => IdSequence::Db,
        "Table" => IdSequence::Table,
        "Partition" => IdSequence::Partition,
        "Txn" => IdSequence::Txn,
        "Stage" => IdSequence::Stage,
        "RlJob" => IdSequence::RlJob,
        "Node" => IdSequence::Node,
        "Pin" => IdSequence::Pin,
        "ExternalCatalog" => IdSequence::ExternalCatalog,
        other => panic!("unknown sequence {other}"),
    }
}

const TRACKED_SEQS: [IdSequence; 9] = [
    IdSequence::Db,
    IdSequence::Table,
    IdSequence::Partition,
    IdSequence::Txn,
    IdSequence::Stage,
    IdSequence::RlJob,
    IdSequence::Node,
    IdSequence::Pin,
    IdSequence::ExternalCatalog,
];

async fn sequence_cursor(store: &RedbMetaStore, seq: IdSequence) -> u64 {
    store.next_id(seq, 0).await.expect("seq cursor").start
}

fn head_bytes(db: DbId, table: TableId) -> Bytes {
    Bytes::from(format!("db_{}/tbl_{}/", db.0, table.0))
}

async fn write_restart_sequence(store: Arc<RedbMetaStore>, round: u32) -> RoundExpect {
    let mut rng = Rng(0xC0FF_EE00_D15C_0000 + u64::from(round).wrapping_mul(0x9E37));
    let catalog = MetaCatalogStore::new(Arc::clone(&store));
    let txn = manager(Arc::clone(&store), 1_000 + u64::from(round));
    let mut expect = RoundExpect {
        puts: Vec::new(),
        dbs: Vec::new(),
        tables: Vec::new(),
        txns: Vec::new(),
        seqs: Vec::new(),
    };
    let steps = 6 + rng.bounded(6);
    for step in 0..steps {
        let mut choice = rng.bounded(6);
        if expect.dbs.is_empty() && matches!(choice, 2 | 3) {
            choice = 1;
        }
        match choice {
            0 => {
                let n_puts = 1 + rng.bounded(3);
                let mut ops = Vec::new();
                for offset in 0..n_puts {
                    let key = format!("p5/seq/{round}/{step}/{offset}");
                    let value = format!("v-{round}-{step}-{offset}-{}", rng.next_u64());
                    ops.push(MetaOp::Put {
                        key: MetaKey::new(key.clone()),
                        value: Bytes::from(value.clone()),
                    });
                    expect.puts.push((key, value));
                }
                assert_applied(store.write_batch(ops).await.expect("seq puts"), "seq puts");
            }
            1 => {
                let name = format!("Db{round}/{step}");
                let db = catalog.create_database(&name).await.unwrap();
                expect.dbs.push((db, name));
            }
            2 => {
                let (db, _) = expect.dbs[rng.bounded(expect.dbs.len() as u32) as usize];
                let table_id = catalog.allocate_table_id().await.unwrap();
                let name = format!("表/T{round}-{step}");
                let mut table = TableMeta::primary_key_row(
                    table_id,
                    db,
                    &name,
                    vec![ColumnId(1)],
                    vec![column()],
                );
                table.clustering_key = vec![ColumnId(1)];
                if rng.bounded(2) == 1 {
                    table.keys_type = KeysType::UniqueKeys;
                    table.orientation = Orientation::Hybrid;
                }
                catalog
                    .create_table(db, table.clone(), opaque_head(db, table_id))
                    .await
                    .unwrap();
                expect.tables.push((table, head_bytes(db, table_id)));
            }
            3 => {
                let (db, _) = expect.dbs[rng.bounded(expect.dbs.len() as u32) as usize];
                let label = format!("lbl-{round}-{step}");
                let handle = begin(&txn, db, Some(&label)).await;
                let id = handle.txn();
                commit(store.as_ref(), &txn, &handle).await;
                expect.txns.push((id, label));
            }
            4 => {
                let n = 1 + u64::from(rng.bounded(3));
                let _ = store
                    .next_id(IdSequence::Table, n)
                    .await
                    .expect("bump table id");
            }
            _ => {
                let n = 1 + u64::from(rng.bounded(3));
                let _ = store
                    .next_id(IdSequence::Txn, n)
                    .await
                    .expect("bump txn id");
            }
        }
    }
    for seq in TRACKED_SEQS {
        expect
            .seqs
            .push((seq, sequence_cursor(store.as_ref(), seq).await));
    }
    expect
}

fn write_expect_file(dir: &Path, expect: &RoundExpect) {
    let mut body = String::new();
    for (key, value) in &expect.puts {
        body.push_str(&format!("put {key} {value}\n"));
    }
    for (db, name) in &expect.dbs {
        body.push_str(&format!("db {} {name}\n", db.0));
    }
    for (table, head) in &expect.tables {
        let hybrid = table.keys_type == KeysType::UniqueKeys;
        body.push_str(&format!(
            "table {} {} {} {}\n",
            table.id.0, table.db_id.0, hybrid, table.name
        ));
        body.push_str(&format!(
            "head {} {}\n",
            table.id.0,
            std::str::from_utf8(head).expect("head utf-8")
        ));
    }
    for (id, label) in &expect.txns {
        body.push_str(&format!("txn {} {label}\n", id.0));
    }
    for (seq, start) in &expect.seqs {
        body.push_str(&format!("seq {} {start}\n", seq_name(*seq)));
    }
    let path = dir.join("expect.txt");
    std::fs::write(&path, &body).expect("expect file");
    let file = std::fs::File::open(&path).expect("reopen expect");
    file.sync_all().expect("expect fsync");
}

struct LoadedExpect {
    puts: Vec<(String, String)>,
    dbs: Vec<(DbId, String)>,
    tables: Vec<(TableId, DbId, bool, String)>,
    heads: Vec<(TableId, Bytes)>,
    txns: Vec<(TxnId, String)>,
    seqs: Vec<(IdSequence, u64)>,
}

fn read_expect_file(dir: &Path) -> LoadedExpect {
    let body = std::fs::read_to_string(dir.join("expect.txt")).expect("read expect");
    let mut loaded = LoadedExpect {
        puts: Vec::new(),
        dbs: Vec::new(),
        tables: Vec::new(),
        heads: Vec::new(),
        txns: Vec::new(),
        seqs: Vec::new(),
    };
    for line in body.lines() {
        let mut parts = line.splitn(5, ' ');
        match parts.next() {
            Some("put") => loaded.puts.push((
                parts.next().unwrap().to_owned(),
                parts.next().unwrap_or("").to_owned(),
            )),
            Some("db") => loaded.dbs.push((
                DbId(parts.next().unwrap().parse().unwrap()),
                parts.next().unwrap().to_owned(),
            )),
            Some("table") => loaded.tables.push((
                TableId(parts.next().unwrap().parse().unwrap()),
                DbId(parts.next().unwrap().parse().unwrap()),
                parts.next().unwrap() == "true",
                parts.next().unwrap().to_owned(),
            )),
            Some("head") => loaded.heads.push((
                TableId(parts.next().unwrap().parse().unwrap()),
                Bytes::from(parts.next().unwrap().to_owned()),
            )),
            Some("txn") => loaded.txns.push((
                TxnId(parts.next().unwrap().parse().unwrap()),
                parts.next().unwrap().to_owned(),
            )),
            Some("seq") => loaded.seqs.push((
                parse_seq(parts.next().unwrap()),
                parts.next().unwrap().parse().unwrap(),
            )),
            _ => panic!("bad expect line {line}"),
        }
    }
    loaded
}

async fn assert_restart_sequence(store: Arc<RedbMetaStore>, dir: &Path) {
    let loaded = read_expect_file(dir);
    for (key, value) in &loaded.puts {
        assert_eq!(
            store.get(key.as_bytes(), READ).await.expect("get put"),
            Some(Bytes::from(value.clone())),
            "Applied put {key} must be visible after SIGKILL restart"
        );
    }
    let catalog = MetaCatalogStore::new(Arc::clone(&store));
    for (db, name) in &loaded.dbs {
        let got = catalog.database_by_name(name).await.unwrap();
        assert_eq!(got.map(|meta| meta.id), Some(*db), "database {name}");
    }
    for (table_id, db, unique_hybrid, name) in &loaded.tables {
        let got = catalog
            .table_by_name(*db, name)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("table {name}"));
        assert_eq!(got.id, *table_id);
        assert_eq!(got.db_id, *db);
        assert_eq!(got.primary_key, vec![ColumnId(1)]);
        assert_eq!(got.clustering_key, vec![ColumnId(1)]);
        if *unique_hybrid {
            assert_eq!(got.keys_type, KeysType::UniqueKeys);
            assert_eq!(got.orientation, Orientation::Hybrid);
        } else {
            assert_eq!(got.keys_type, KeysType::PrimaryKeys);
            assert_eq!(got.orientation, Orientation::Row);
        }
    }
    for (table_id, head) in &loaded.heads {
        assert_eq!(
            store
                .get(table_head_key(*table_id).as_slice(), READ)
                .await
                .expect("get table_head"),
            Some(head.clone()),
            "Applied table_head for {} must be visible after SIGKILL restart",
            table_id.0
        );
    }
    let txn = manager(Arc::clone(&store), 9_000);
    for (txn_id, label) in &loaded.txns {
        let info = txn.get(*txn_id).await.unwrap().expect("committed txn");
        assert_eq!(info.state, TxnState::Visible);
        assert_eq!(info.label.as_deref(), Some(label.as_str()));
    }
    for (seq, start) in &loaded.seqs {
        assert_eq!(
            sequence_cursor(store.as_ref(), *seq).await,
            *start,
            "{} sequence must not move or go backwards after SIGKILL restart",
            seq_name(*seq)
        );
    }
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
    let outcome = store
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
    assert_applied(outcome, "mark prepared");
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

fn pair_ops(index: u32) -> Vec<MetaOp> {
    vec![
        MetaOp::Put {
            key: MetaKey::new(format!("p5/pair/{index}/a")),
            value: Bytes::from(format!("a{index}")),
        },
        MetaOp::Put {
            key: MetaKey::new(format!("p5/pair/{index}/b")),
            value: Bytes::from(format!("b{index}")),
        },
    ]
}

fn wait_for_file(path: &Path, timeout: Duration, what: &str) {
    let started = Instant::now();
    while !path.exists() {
        assert!(
            started.elapsed() < timeout,
            "timed out waiting for {what} at {}",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn install_in_flight_hook(dir: &Path, index: u32) {
    let in_flight = dir.join("in_flight");
    let log_path = dir.join("progress.log");
    set_write_in_flight_hook(Some(Arc::new(move || {
        append_progress(&log_path, &format!("BEGIN {index}"));
        std::fs::write(&in_flight, index.to_string()).expect("in_flight");
        if let Ok(file) = std::fs::File::open(&in_flight) {
            file.sync_all().expect("in_flight fsync");
        }
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    })));
}

fn append_progress(path: &Path, line: &str) {
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .expect("progress log");
    writeln!(log, "{line}").expect("log write");
    log.sync_all().expect("log fsync");
}

struct HelperChild {
    child: std::process::Child,
}

impl HelperChild {
    fn spawn(dir: &Path, mode: &str, extra: &[(&str, String)], stdout: Stdio) -> Self {
        let child = spawn_helper(dir, mode, extra)
            .stdout(stdout)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap_or_else(|err| panic!("spawn {mode}: {err}"));
        Self { child }
    }

    fn wait_applied(&mut self) {
        wait_for_line(&mut self.child, "APPLIED", Duration::from_secs(20));
    }

    fn kill_and_wait(&mut self) {
        self.child.kill().expect("SIGKILL helper");
        let status = self.child.wait().expect("wait helper");
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(
                status.signal(),
                Some(9),
                "helper must exit from SIGKILL, got {status:?}"
            );
        }
    }
}

impl Drop for HelperChild {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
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
                let store = Arc::new(open(&db_path));
                let expect = write_restart_sequence(Arc::clone(&store), round).await;
                write_expect_file(&dir, &expect);
                println!("APPLIED");
                let _ = std::io::stdout().flush();
                // Start a committable batch, then hold inside the write path until SIGKILL.
                install_in_flight_hook(&dir, 1);
                let _ = store.write_batch(pair_ops(1)).await;
            });
        }
        "atomic-loop" => {
            let log_path = dir.join("progress.log");
            runtime.block_on(async {
                let store = open(&db_path);
                // Pair 0 is a committed warmup so restart always has a known Applied baseline.
                let outcome = store.write_batch(pair_ops(0)).await.expect("warmup pair");
                assert_applied(outcome, "warmup pair 0");
                append_progress(&log_path, "APPLIED 0");
                install_in_flight_hook(&dir, 1);
                let _ = store.write_batch(pair_ops(1)).await;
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
        let outcome = store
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
        assert_applied(outcome, "interrupted dropdb fixture");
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
        let mut child = HelperChild::spawn(
            dir.path(),
            "applied-hold",
            &[("FERROLAP_P5_ROUND", round.to_string())],
            Stdio::piped(),
        );
        child.wait_applied();
        wait_for_file(
            &dir.path().join("in_flight"),
            Duration::from_secs(10),
            "in-flight hook",
        );
        child.kill_and_wait();
        let store = Arc::new(open(&dir.db_path()));
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_restart_sequence(Arc::clone(&store), dir.path()).await;
            assert_pair(store.as_ref(), 1, None, round).await;
        });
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

async fn assert_pair(store: &RedbMetaStore, index: u32, present: Option<bool>, round: u32) {
    let left = store
        .get(format!("p5/pair/{index}/a").as_bytes(), READ)
        .await
        .unwrap();
    let right = store
        .get(format!("p5/pair/{index}/b").as_bytes(), READ)
        .await
        .unwrap();
    let expected = (
        Bytes::from(format!("a{index}")),
        Bytes::from(format!("b{index}")),
    );
    let got = match (left, right) {
        (Some(a), Some(b)) => Some((a, b)),
        (None, None) => None,
        (left, right) => {
            panic!("round {round}: pair {index} must be all-or-nothing, got {left:?} / {right:?}")
        }
    };
    if let Some(must_present) = present {
        if must_present {
            assert_eq!(got, Some(expected), "round {round}: Applied pair {index}");
        } else {
            assert_eq!(got, None, "round {round}: pair {index} must be absent");
        }
    } else if let Some((a, b)) = got {
        assert_eq!((a, b), expected, "round {round}: pair {index} values");
    }
}

fn run_mid_write_kill_rounds(rounds: u32) {
    maybe_run_helper();
    for round in 0..rounds {
        let dir = ScratchDir::new(&format!("mid-{round}"));
        let mut child = HelperChild::spawn(dir.path(), "atomic-loop", &[], Stdio::null());
        wait_for_file(
            &dir.path().join("in_flight"),
            Duration::from_secs(10),
            "in-flight hook",
        );
        child.kill_and_wait();

        let log = std::fs::read_to_string(dir.path().join("progress.log")).unwrap_or_default();
        assert!(
            log.contains("APPLIED 0"),
            "round {round}: warmup pair must be logged as Applied"
        );
        assert!(
            log.contains("BEGIN 1"),
            "round {round}: pair 1 must have started inside write_batch before kill"
        );
        assert!(
            !log.contains("APPLIED 1"),
            "round {round}: in-flight hook must run before commit/return"
        );
        let store = open(&dir.db_path());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            assert_pair(&store, 0, Some(true), round).await;
            assert_pair(&store, 1, None, round).await;
            assert_pair(&store, 2, Some(false), round).await;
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

    std::fs::write(dir.db_path(), &original).expect("restore before zero truncate");
    std::fs::write(dir.db_path(), b"").expect("truncate to zero");
    let empty = RedbMetaStore::open(dir.db_path());
    assert!(
        empty.is_err(),
        "a pre-existing redb truncated to 0 bytes must refuse to open, got {:?}",
        empty.err()
    );
    let empty_again = RedbMetaStore::open(dir.db_path());
    assert!(
        empty_again.is_err(),
        "a refused open must not silently rebuild a zero-length existing file"
    );

    // Restore a valid file to prove the API still opens good data afterwards.
    std::fs::write(dir.db_path(), original).expect("restore");
    let store = open(&dir.db_path());
    assert_applied_round(&store, 7).await;
}

#[tokio::test]
async fn external_catalog_survives_close_and_reopen() {
    use ferrolap_catalog::ExternalCatalogKind;
    use std::collections::BTreeMap;

    let dir = ScratchDir::new("ecat");
    let catalog_id;
    {
        let store = Arc::new(open(&dir.db_path()));
        let catalog = MetaCatalogStore::new(store);
        let mut properties = BTreeMap::new();
        properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
        properties.insert("warehouse".to_owned(), "/tmp/iceberg-wh".to_owned());
        properties.insert("storage.secret_key".to_owned(), "plain-secret".to_owned());
        catalog_id = catalog
            .create_external_catalog("lake", ExternalCatalogKind::IcebergFilesystem, properties)
            .await
            .unwrap();
        let created = catalog
            .get_external_catalog("lake")
            .await
            .unwrap()
            .expect("created");
        assert_eq!(
            created
                .redacted_properties()
                .get("storage.secret_key")
                .map(String::as_str),
            Some("***")
        );
    }
    let store = Arc::new(open(&dir.db_path()));
    let catalog = MetaCatalogStore::new(store);
    let by_name = catalog
        .get_external_catalog("lake")
        .await
        .unwrap()
        .expect("external catalog must survive reopen");
    assert_eq!(by_name.id, catalog_id);
    assert_eq!(by_name.name, "lake");
    assert_eq!(by_name.kind, ExternalCatalogKind::IcebergFilesystem);
    assert_eq!(
        by_name.properties.get("warehouse").map(String::as_str),
        Some("/tmp/iceberg-wh")
    );
    let listed = catalog.list_external_catalogs().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, catalog_id);
}
