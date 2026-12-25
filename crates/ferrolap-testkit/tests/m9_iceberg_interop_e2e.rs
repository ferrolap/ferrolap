//! M9 Iceberg 互通端到端测试（TC-M9-CAT-001）。
//!
//! 使用 pyiceberg 0.12.0 生成并提交到仓库的真实 Iceberg v2 夹具与 golden 文件
//! （`crates/ferrolap-testkit/tests/fixtures/m9_iceberg_interop/`），经由真实
//! MySQL 线协议与 `CREATE EXTERNAL CATALOG ... ('type'='iceberg_filesystem')`
//! 读取并逐行比对结果。测试运行期完全不依赖 Python，零新增 Rust 依赖。
//!
//! 已知互通差异（未改生产代码，按当前实际行为断言并登记）：
//! 1. `iceberg_filesystem` 仅识别 `v<N>.metadata.json` 或指向 `v<N>.metadata.json`
//!    的 `version-hint.text`，无法直接发现 pyiceberg SqlCatalog 写出的
//!    `0000N-<uuid>.metadata.json`。
//! 2. Schema 演化后执行历史快照时间旅行（`VERSION AS OF <snap1>`）时，Ferrolap
//!    仍按 `current-schema-id` 绑定列，而不按历史快照自身的 `schema-id` 解析旧列名。

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ferrolap_common::Config;
use ferrolap_server::Server;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Error as MysqlError, OptsBuilder, Row, Value};

const BAKED_WAREHOUSE: &str = "/opt/ferrolap/tmp/iceberg-interop-wh";

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "m9-interop-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn data(&self) -> PathBuf {
        let p = self.0.join("data");
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn config_path(&self) -> PathBuf {
        let path = self.0.join("ferrolapd.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nenabled = false\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n",
                self.data().display()
            ),
        )
        .unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// 将仓库内的真实 Iceberg v2 夹具复制到独立同长临时目录，并按字节替换内嵌 URI。
///
/// 同长替换可保持未压缩 Avro OCF 与未压缩 position-delete Parquet 的字节偏移和块长度不变；
/// 路径包含进程 pid 与递增序号，避免并行测试互删。
struct MaterializedWarehouse {
    root: PathBuf,
}

impl MaterializedWarehouse {
    fn new(alias_metadata_to_v1: bool) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let target_len = BAKED_WAREHOUSE.len();
        let prefix = format!("/tmp/m9i-{}-{seq}-", std::process::id());
        assert!(
            prefix.len() <= target_len,
            "prefix {prefix} longer than {target_len}"
        );
        let mut path_str = prefix;
        while path_str.len() < target_len {
            path_str.push('x');
        }
        assert_eq!(path_str.len(), target_len);

        let root = PathBuf::from(&path_str);
        if root.exists() {
            fs::remove_dir_all(&root).unwrap();
        }
        let src = fixtures_root().join("ns");
        copy_dir_all(&src, &root.join("ns"));

        let old_uri = format!("file://{BAKED_WAREHOUSE}");
        let new_uri = format!("file://{path_str}");
        assert_eq!(old_uri.len(), new_uri.len());
        rewrite_tree_bytes(&root, old_uri.as_bytes(), new_uri.as_bytes());

        if alias_metadata_to_v1 {
            for entry in fs::read_dir(root.join("ns")).unwrap() {
                let tbl_dir = entry.unwrap().path();
                if !tbl_dir.is_dir() {
                    continue;
                }
                let meta_dir = tbl_dir.join("metadata");
                let latest = latest_metadata_json(&meta_dir);
                fs::copy(latest, meta_dir.join("v1.metadata.json")).unwrap();
            }
        }

        Self { root }
    }

    fn path(&self) -> &Path {
        &self.root
    }

    fn path_str(&self) -> String {
        self.root.display().to_string()
    }
}

impl Drop for MaterializedWarehouse {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn latest_metadata_json(meta_dir: &Path) -> PathBuf {
    let mut jsons: Vec<PathBuf> = fs::read_dir(meta_dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.ok()?.path();
            let name = p.file_name()?.to_str()?;
            if name.ends_with(".metadata.json") {
                Some(p)
            } else {
                None
            }
        })
        .collect();
    jsons.sort();
    jsons.pop().expect("at least one metadata.json")
}

fn fixtures_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("m9_iceberg_interop")
}

fn copy_dir_all(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}

fn rewrite_tree_bytes(root: &Path, old: &[u8], new: &[u8]) {
    assert_eq!(old.len(), new.len());
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rewrite_tree_bytes(&path, old, new);
        } else {
            let mut bytes = fs::read(&path).unwrap();
            if replace_in_place(&mut bytes, old, new) {
                fs::write(&path, &bytes).unwrap();
            }
        }
    }
}

fn replace_in_place(buf: &mut [u8], needle: &[u8], replacement: &[u8]) -> bool {
    let mut changed = false;
    let mut i = 0;
    while i + needle.len() <= buf.len() {
        if &buf[i..i + needle.len()] == needle {
            buf[i..i + needle.len()].copy_from_slice(replacement);
            changed = true;
            i += needle.len();
        } else {
            i += 1;
        }
    }
    changed
}

struct GoldenData {
    snaps: BTreeMap<(String, String), (i64, i64)>,
    sections: BTreeMap<String, Vec<Vec<String>>>,
}

impl GoldenData {
    fn load() -> Self {
        let raw = fs::read_to_string(fixtures_root().join("golden.tsv")).unwrap();
        let mut snaps = BTreeMap::new();
        let mut sections: BTreeMap<String, Vec<Vec<String>>> = BTreeMap::new();
        let mut current_section: Option<String> = None;

        for line in raw.lines() {
            if line.is_empty() {
                continue;
            }
            let parts: Vec<&str> = line.split('\t').collect();
            match parts[0] {
                "META" => {}
                "SNAP" => {
                    let tbl = parts[1].to_owned();
                    let label = parts[2].to_owned();
                    let sid: i64 = parts[3].parse().unwrap();
                    let ts_ms: i64 = parts[4].parse().unwrap();
                    snaps.insert((tbl, label), (sid, ts_ms));
                }
                "SECTION" => {
                    let sec = parts[1].to_owned();
                    sections.entry(sec.clone()).or_default();
                    current_section = Some(sec);
                }
                "ROW" => {
                    let sec = current_section.as_ref().expect("ROW before SECTION");
                    let cells: Vec<String> = parts[1..].iter().map(|s| (*s).to_owned()).collect();
                    sections.get_mut(sec).unwrap().push(cells);
                }
                other => panic!("unexpected golden.tsv tag: {other}"),
            }
        }
        Self { snaps, sections }
    }

    fn snap(&self, table: &str, label: &str) -> (i64, i64) {
        *self
            .snaps
            .get(&(table.to_owned(), label.to_owned()))
            .unwrap_or_else(|| panic!("missing snap ({table}, {label})"))
    }

    fn rows(&self, section: &str) -> &[Vec<String>] {
        self.sections
            .get(section)
            .unwrap_or_else(|| panic!("missing golden section {section}"))
    }
}

fn start_server(config: &Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}

fn listen_cfg(path: &Path) -> Config {
    let mut config = Config::load_path(path).unwrap();
    config.mysql.port = 0;
    config.http.enabled = false;
    config
}

fn opts(addr: SocketAddr) -> OptsBuilder {
    OptsBuilder::default()
        .ip_or_hostname(addr.ip().to_string())
        .tcp_port(addr.port())
        .user(Some("root".to_owned()))
        .pass(Some(String::new()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800))
}

async fn connect(addr: SocketAddr) -> Conn {
    Conn::new(opts(addr)).await.expect("mysql connect")
}

fn format_mysql_value(v: &Value) -> String {
    match v {
        Value::NULL => "NULL".to_owned(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Int(i) => i.to_string(),
        Value::UInt(u) => u.to_string(),
        Value::Float(f) => format!("{f}"),
        Value::Double(d) => format!("{d}"),
        Value::Date(y, m, d, 0, 0, 0, 0) => format!("{y:04}-{m:02}-{d:02}"),
        other => format!("{other:?}"),
    }
}

fn normalize_cell(raw: &str, expected: &str) -> String {
    if expected == "true" && raw == "1" {
        return "true".to_owned();
    }
    if expected == "false" && raw == "0" {
        return "false".to_owned();
    }
    if let (Ok(a), Ok(b)) = (raw.parse::<f64>(), expected.parse::<f64>())
        && (a - b).abs() <= 1e-6
    {
        return expected.to_owned();
    }
    raw.to_owned()
}

async fn query_rows(conn: &mut Conn, sql: &str) -> Result<Vec<Vec<String>>, MysqlError> {
    let rows: Vec<Row> = conn.query(sql).await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut cells = Vec::with_capacity(row.len());
        for i in 0..row.len() {
            let val = row.as_ref(i).unwrap_or(&Value::NULL);
            cells.push(format_mysql_value(val));
        }
        out.push(cells);
    }
    Ok(out)
}

fn assert_rows_match(label: &str, actual: &[Vec<String>], expected: &[Vec<String>]) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "[{label}] row count mismatch: actual={actual:?}, expected={expected:?}"
    );
    for (idx, (a_row, e_row)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            a_row.len(),
            e_row.len(),
            "[{label}] row {idx} col count mismatch: actual={a_row:?}, expected={e_row:?}"
        );
        let norm: Vec<String> = a_row
            .iter()
            .zip(e_row.iter())
            .map(|(a, e)| normalize_cell(a, e))
            .collect();
        assert_eq!(
            norm, *e_row,
            "[{label}] row {idx} mismatch: raw_actual={a_row:?}, expected={e_row:?}"
        );
    }
}

fn expect_server_error(err: MysqlError, errno: u16, sqlstate: &str, msg_needles: &[&str]) {
    match err {
        MysqlError::Server(server) => {
            assert_eq!(server.code, errno, "{server:?}");
            assert_eq!(server.state, sqlstate, "{server:?}");
            for needle in msg_needles {
                assert!(
                    server.message.contains(needle),
                    "errno={errno} sqlstate={sqlstate} missing {needle:?} in {:?}",
                    server.message
                );
            }
        }
        other => panic!("expected server error {errno}/{sqlstate}, got {other:?}"),
    }
}

/// 互通差异 #1：pyiceberg SqlCatalog 原生写出的 `0000N-<uuid>.metadata.json` 命名
/// 目前无法被 `iceberg_filesystem` 发现（即使写入 `version-hint.text` 指向该文件名亦然）。
#[tokio::test]
async fn m9_interop_raw_sqlcatalog_metadata_discovery_limitation() {
    let scratch = ScratchDir::new("raw-meta");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let raw_wh = MaterializedWarehouse::new(false);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG iceraw PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        raw_wh.path_str()
    ))
    .await
    .expect("create iceraw");

    // 1. 无 version-hint.text、仅有 0000N-<uuid>.metadata.json：当前报错 1210/HY000。
    let err = query_rows(&mut conn, "SELECT * FROM iceraw.ns.unpart ORDER BY id")
        .await
        .expect_err("raw 0000N-<uuid>.metadata.json currently fails discovery");
    expect_server_error(
        err,
        1210,
        "HY000",
        &["no v<N>.metadata.json", "version-hint.text"],
    );

    // 2. 即使显式写 version-hint.text 指向 0000N-<uuid>.metadata.json，normalize_hint 仍拒绝。
    let meta_dir = raw_wh.path().join("ns/unpart/metadata");
    let latest_name = latest_metadata_json(&meta_dir)
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    fs::write(
        meta_dir.join("version-hint.text"),
        format!("{latest_name}\n"),
    )
    .unwrap();

    conn.query_drop("DROP EXTERNAL CATALOG iceraw")
        .await
        .expect("drop iceraw");
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG iceraw PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        raw_wh.path_str()
    ))
    .await
    .expect("recreate iceraw");

    let err_hint = query_rows(&mut conn, "SELECT * FROM iceraw.ns.unpart ORDER BY id")
        .await
        .expect_err("version-hint pointing to 0000N-<uuid>.metadata.json also rejected");
    expect_server_error(
        err_hint,
        1210,
        "HY000",
        &["no v<N>.metadata.json", "version-hint.text"],
    );

    drop(conn);
    drop(server);
}

/// 无分区表全量读取 + 多快照时间旅行（VERSION AS OF / FOR SYSTEM_TIME AS OF / TIMESTAMP AS OF）。
#[tokio::test]
async fn m9_interop_unpartitioned_and_time_travel() {
    let golden = GoldenData::load();
    let scratch = ScratchDir::new("unpart");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = MaterializedWarehouse::new(true);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        wh.path_str()
    ))
    .await
    .expect("create ice");

    let (s1, t1) = golden.snap("unpart", "snap1");
    let (s2, t2) = golden.snap("unpart", "snap2");
    let (s3, _t3) = golden.snap("unpart", "snap3_current");
    let ts_between_1_2 = t1 + (t2 - t1) / 2;

    let cur = query_rows(
        &mut conn,
        "SELECT id, name, amount, active FROM ice.ns.unpart ORDER BY id",
    )
    .await
    .expect("unpart current");
    assert_rows_match("unpart.current", &cur, golden.rows("unpart.snap3_current"));

    let r1 = query_rows(
        &mut conn,
        &format!(
            "SELECT id, name, amount, active FROM ice.ns.unpart VERSION AS OF {s1} ORDER BY id"
        ),
    )
    .await
    .expect("unpart snap1");
    assert_rows_match("unpart.snap1", &r1, golden.rows("unpart.snap1"));

    let r2 = query_rows(
        &mut conn,
        &format!(
            "SELECT id, name, amount, active FROM ice.ns.unpart VERSION AS OF {s2} ORDER BY id"
        ),
    )
    .await
    .expect("unpart snap2");
    assert_rows_match("unpart.snap2", &r2, golden.rows("unpart.snap2"));

    let r3 = query_rows(
        &mut conn,
        &format!(
            "SELECT id, name, amount, active FROM ice.ns.unpart VERSION AS OF {s3} ORDER BY id"
        ),
    )
    .await
    .expect("unpart snap3");
    assert_rows_match("unpart.snap3", &r3, golden.rows("unpart.snap3_current"));

    let r_sys = query_rows(
        &mut conn,
        &format!(
            "SELECT id, name, amount, active FROM ice.ns.unpart FOR SYSTEM_TIME AS OF {ts_between_1_2} ORDER BY id"
        ),
    )
    .await
    .expect("unpart FOR SYSTEM_TIME AS OF");
    assert_rows_match("unpart.system_time", &r_sys, golden.rows("unpart.snap1"));

    let r_ts = query_rows(
        &mut conn,
        &format!(
            "SELECT id, name, amount, active FROM ice.ns.unpart TIMESTAMP AS OF {t2} ORDER BY id"
        ),
    )
    .await
    .expect("unpart TIMESTAMP AS OF");
    assert_rows_match("unpart.timestamp_as_of", &r_ts, golden.rows("unpart.snap2"));

    drop(conn);
    drop(server);
}

/// identity、bucket(4)、day 分区表全表与分区裁剪过滤结果逐行比对。
#[tokio::test]
async fn m9_interop_partition_pruning_identity_bucket_day() {
    let golden = GoldenData::load();
    let scratch = ScratchDir::new("part");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = MaterializedWarehouse::new(true);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        wh.path_str()
    ))
    .await
    .expect("create ice");

    let cases = [
        (
            "part_identity.full",
            "SELECT id, region, val FROM ice.ns.part_identity ORDER BY id",
            "part_identity.full",
        ),
        (
            "part_identity.filter_region_east",
            "SELECT id, region, val FROM ice.ns.part_identity WHERE region = 'east' ORDER BY id",
            "part_identity.filter_region_east",
        ),
        (
            "part_identity.filter_west_gt_15",
            "SELECT id, region, val FROM ice.ns.part_identity WHERE region = 'west' AND val > 15 ORDER BY id",
            "part_identity.filter_west_gt_15",
        ),
        (
            "part_bucket.full",
            "SELECT id, user_id, tag FROM ice.ns.part_bucket ORDER BY id",
            "part_bucket.full",
        ),
        (
            "part_bucket.filter_user_101",
            "SELECT id, user_id, tag FROM ice.ns.part_bucket WHERE user_id = 101 ORDER BY id",
            "part_bucket.filter_user_101",
        ),
        (
            "part_bucket.filter_user_in_101_104",
            "SELECT id, user_id, tag FROM ice.ns.part_bucket WHERE user_id IN (101, 104) ORDER BY id",
            "part_bucket.filter_user_in_101_104",
        ),
        (
            "part_day.full",
            "SELECT id, event_date, metric FROM ice.ns.part_day ORDER BY id",
            "part_day.full",
        ),
        (
            "part_day.filter_day_2026_01_02",
            "SELECT id, event_date, metric FROM ice.ns.part_day WHERE event_date = DATE '2026-01-02' ORDER BY id",
            "part_day.filter_day_2026_01_02",
        ),
        (
            "part_day.filter_day_ge_2026_01_02",
            "SELECT id, event_date, metric FROM ice.ns.part_day WHERE event_date >= DATE '2026-01-02' ORDER BY id",
            "part_day.filter_day_ge_2026_01_02",
        ),
    ];

    for (label, sql, sec) in cases {
        let actual = query_rows(&mut conn, sql)
            .await
            .unwrap_or_else(|e| panic!("{label} failed: {e:?}"));
        assert_rows_match(label, &actual, golden.rows(sec));
    }

    drop(conn);
    drop(server);
}

/// Schema 演化（加列、改名、int->long、float->double）及历史快照 schema 绑定差异（互通差异 #2）。
#[tokio::test]
async fn m9_interop_schema_evolution_and_historical_schema_gap() {
    let golden = GoldenData::load();
    let scratch = ScratchDir::new("evo");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = MaterializedWarehouse::new(true);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        wh.path_str()
    ))
    .await
    .expect("create ice");

    // 当前快照：旧文件（label/int/float，无 note）与新文件（title/long/double/note）合并读取与 pyiceberg 完全一致。
    let cur = query_rows(
        &mut conn,
        "SELECT id, title, qty, score, note FROM ice.ns.schema_evo ORDER BY id",
    )
    .await
    .expect("schema_evo current");
    assert_rows_match(
        "schema_evo.current",
        &cur,
        golden.rows("schema_evo.current"),
    );

    // 互通差异 #2：历史快照 snap1 在 Iceberg 元数据中绑定 schema-id=0（列名为 label，无 note），
    // pyiceberg 按 snap1 读取返回 (id, label, qty, score)；Ferrolap 当前按 current-schema-id 绑定，
    // 查询旧列名 label 会报 1054/42S22。
    let (s1, _) = golden.snap("schema_evo", "snap1");
    let err = query_rows(
        &mut conn,
        &format!(
            "SELECT id, label, qty, score FROM ice.ns.schema_evo VERSION AS OF {s1} ORDER BY id"
        ),
    )
    .await
    .expect_err("Ferrolap currently binds VERSION AS OF using current-schema-id");
    expect_server_error(err, 1054, "42S22", &["No field named label", "title"]);

    // 若按当前列名查询 snap1，Ferrolap 返回 snap1 的 2 行数据并按当前 schema 补齐 note=NULL。
    let snap1_under_current_schema = query_rows(
        &mut conn,
        &format!(
            "SELECT id, title, qty, score, note FROM ice.ns.schema_evo VERSION AS OF {s1} ORDER BY id"
        ),
    )
    .await
    .expect("snap1 under current schema");
    assert_rows_match(
        "schema_evo.snap1_under_current_schema",
        &snap1_under_current_schema,
        &[
            vec![
                "1".to_owned(),
                "old_a".to_owned(),
                "10".to_owned(),
                "1.5".to_owned(),
                "NULL".to_owned(),
            ],
            vec![
                "2".to_owned(),
                "old_b".to_owned(),
                "20".to_owned(),
                "2.25".to_owned(),
                "NULL".to_owned(),
            ],
        ],
    );

    drop(conn);
    drop(server);
}

/// Position delete 与 Equality delete 读时合并 + 历史快照回退比对。
#[tokio::test]
async fn m9_interop_position_and_equality_deletes() {
    let golden = GoldenData::load();
    let scratch = ScratchDir::new("del");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = MaterializedWarehouse::new(true);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        wh.path_str()
    ))
    .await
    .expect("create ice");

    // Position delete
    let (p_base, _) = golden.snap("pos_delete", "base");
    let pos_cur = query_rows(
        &mut conn,
        "SELECT id, name FROM ice.ns.pos_delete ORDER BY id",
    )
    .await
    .expect("pos_delete current");
    assert_rows_match(
        "pos_delete.current",
        &pos_cur,
        golden.rows("pos_delete.current"),
    );

    let pos_base = query_rows(
        &mut conn,
        &format!("SELECT id, name FROM ice.ns.pos_delete VERSION AS OF {p_base} ORDER BY id"),
    )
    .await
    .expect("pos_delete base");
    assert_rows_match("pos_delete.base", &pos_base, golden.rows("pos_delete.base"));

    // Equality delete
    let (e_base, _) = golden.snap("eq_delete", "base");
    let eq_cur = query_rows(
        &mut conn,
        "SELECT id, name FROM ice.ns.eq_delete ORDER BY id",
    )
    .await
    .expect("eq_delete current");
    assert_rows_match(
        "eq_delete.current",
        &eq_cur,
        golden.rows("eq_delete.current"),
    );

    let eq_base = query_rows(
        &mut conn,
        &format!("SELECT id, name FROM ice.ns.eq_delete VERSION AS OF {e_base} ORDER BY id"),
    )
    .await
    .expect("eq_delete base");
    assert_rows_match("eq_delete.base", &eq_base, golden.rows("eq_delete.base"));

    drop(conn);
    drop(server);
}

/// #284：decimal identity 分区表按分区列过滤时不得错误裁剪，且 `$partitions` / `$files`
/// 的 decimal 分区值显示为十进制文本。
#[tokio::test]
async fn fix_284_decimal_identity_partition_filters_and_metadata_display() {
    let scratch = ScratchDir::new("dec");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = MaterializedWarehouse::new(true);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        wh.path_str()
    ))
    .await
    .expect("create ice");

    let full = query_rows(
        &mut conn,
        "SELECT id, amount FROM ice.ns.dec_part ORDER BY id",
    )
    .await
    .expect("dec_part full scan");
    assert_eq!(
        full,
        vec![
            vec!["1".to_owned(), "12.34".to_owned()],
            vec!["2".to_owned(), "-12.34".to_owned()],
            vec!["3".to_owned(), "50.00".to_owned()],
            vec!["4".to_owned(), "0.00".to_owned()],
        ]
    );

    // (谓词, 期望 id 列表)
    let cases: &[(&str, &[&str])] = &[
        ("amount = 12.34", &["1"]),
        ("amount = -12.34", &["2"]),
        ("amount = 50.00", &["3"]),
        ("amount = 0.00", &["4"]),
        ("amount = 12.340", &["1"]),
        ("amount = 12", &[]),
        ("amount = 99.99", &[]),
        ("amount < 0", &["2"]),
        ("amount <= 0", &["2", "4"]),
        ("amount > 0", &["1", "3"]),
        ("amount >= 12.34", &["1", "3"]),
        ("amount < 12.34", &["2", "4"]),
        ("amount > -12.34", &["1", "3", "4"]),
        ("amount <> 0", &["1", "2", "3"]),
        ("amount BETWEEN -12.34 AND 12.34", &["1", "2", "4"]),
        ("amount BETWEEN 0 AND 50", &["1", "3", "4"]),
        ("amount IN (-12.34, 50.00)", &["2", "3"]),
        ("amount IN (0.00, 7.77)", &["4"]),
        ("amount IN (7.77, 8.88)", &[]),
    ];

    for (pred, want) in cases {
        let part_sql = format!("SELECT id FROM ice.ns.dec_part WHERE {pred} ORDER BY id");
        let unpart_sql = format!("SELECT id FROM ice.ns.dec_unpart WHERE {pred} ORDER BY id");
        let part = query_rows(&mut conn, &part_sql)
            .await
            .unwrap_or_else(|e| panic!("{part_sql} failed: {e:?}"));
        let unpart = query_rows(&mut conn, &unpart_sql)
            .await
            .unwrap_or_else(|e| panic!("{unpart_sql} failed: {e:?}"));
        let part_ids: Vec<String> = part.into_iter().map(|r| r[0].clone()).collect();
        let unpart_ids: Vec<String> = unpart.into_iter().map(|r| r[0].clone()).collect();
        let want_ids: Vec<String> = want.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(part_ids, want_ids, "partitioned: {part_sql}");
        assert_eq!(unpart_ids, want_ids, "unpartitioned: {unpart_sql}");
    }

    let partitions = query_rows(
        &mut conn,
        "SELECT partition FROM ice.ns.dec_part$partitions ORDER BY partition",
    )
    .await
    .expect("dec_part $partitions");
    let mut parts: Vec<String> = partitions.into_iter().map(|r| r[0].clone()).collect();
    parts.sort();
    let mut want_parts = vec![
        "{\"amount\":\"12.34\"}".to_owned(),
        "{\"amount\":\"-12.34\"}".to_owned(),
        "{\"amount\":\"50.00\"}".to_owned(),
        "{\"amount\":\"0.00\"}".to_owned(),
    ];
    want_parts.sort();
    assert_eq!(parts, want_parts, "$partitions decimal text");

    let files = query_rows(
        &mut conn,
        "SELECT file_path, partition FROM ice.ns.dec_part$files",
    )
    .await
    .expect("dec_part $files");
    assert_eq!(files.len(), 4);
    for row in &files {
        let path = &row[0];
        let part = &row[1];
        let value = ["-12.34", "12.34", "50.00", "0.00"]
            .into_iter()
            .find(|v| path.contains(&format!("amount={v}/")))
            .unwrap_or_else(|| panic!("unexpected path {path}"));
        assert_eq!(
            part,
            &format!("{{\"amount\":\"{value}\"}}"),
            "$files {path}"
        );
    }

    // 其他类型的分区显示保持不变。
    let ident = query_rows(
        &mut conn,
        "SELECT partition FROM ice.ns.part_identity$files ORDER BY file_path",
    )
    .await
    .expect("part_identity $files");
    for row in &ident {
        assert!(
            row[0].starts_with("{\"region\":\""),
            "string partition display changed: {}",
            row[0]
        );
    }

    drop(conn);
    drop(server);
}

/// #284：读取服务端 Iceberg 裁剪计数（manifests_total, manifests_pruned, files_total, files_pruned）。
fn fix_284_prune_counters(server: &Server) -> [u64; 4] {
    let snap = server.engine_handle().ops_metrics().iceberg_snapshot();
    [snap[0], snap[1], snap[2], snap[3]]
}

fn fix_284_delta(before: [u64; 4], after: [u64; 4]) -> [u64; 4] {
    [
        after[0] - before[0],
        after[1] - before[1],
        after[2] - before[2],
        after[3] - before[3],
    ]
}

/// #284：decimal identity 分区（manifest 分区字段不带 decimal 逻辑类型，按 fixed 存储）
/// 过滤结果正确，且裁剪计数符合预期；同时覆盖 NOT / OR / IS NULL 组合谓词。
#[tokio::test]
async fn fix_284_decimal_partition_fixed_without_logical_type_and_pruning_counts() {
    let scratch = ScratchDir::new("decfix");
    let cfg_path = scratch.config_path();
    let server = start_server(&cfg_path);
    let addr = server.listen(&listen_cfg(&cfg_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = MaterializedWarehouse::new(true);
    conn.query_drop(format!(
        "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
        wh.path_str()
    ))
    .await
    .expect("create ice");

    // (谓词, 期望 id, 期望被排除的文件数)
    // 每个数据文件单独一个 manifest，因此被排除文件数 = manifests_pruned + files_pruned。
    let cases: &[(&str, &[&str], u64)] = &[
        ("amount = 12.34", &["1"], 3),
        ("amount = -12.34", &["2"], 3),
        ("amount = 50.00", &["3"], 3),
        ("amount = 0.00", &["4"], 3),
        ("amount = 99.99", &[], 4),
        ("amount < 0", &["2"], 3),
        ("amount <= 0", &["2", "4"], 2),
        ("amount > 0", &["1", "3"], 2),
        ("amount >= 12.34", &["1", "3"], 2),
        ("amount <> 0", &["1", "2", "3"], 1),
        ("amount BETWEEN -12.34 AND 12.34", &["1", "2", "4"], 1),
        // IN 列表含负数字面量（一元负号表达式）时不识别为 IN 合取项，保守不裁剪。
        ("amount IN (-12.34, 50.00)", &["2", "3"], 0),
        // 实测：有匹配值的 IN 在 manifest 摘要与文件级均未裁剪（保守，结果仍正确）。
        ("amount IN (12.34, 50.00)", &["1", "3"], 0),
        ("amount IN (7.77, 8.88)", &[], 4),
        // NOT 被改写为反向比较，可以裁剪；OR 不拆为合取项，不裁剪。
        ("NOT (amount = 12.34)", &["2", "3", "4"], 1),
        ("amount = 12.34 OR amount = -12.34", &["1", "2"], 0),
        ("NOT (amount < 0)", &["1", "3", "4"], 1),
        ("NOT (amount > 0)", &["2", "4"], 2),
        // 所有分区值非 NULL。
        ("amount IS NULL", &[], 4),
        ("amount IS NOT NULL", &["1", "2", "3", "4"], 0),
        ("amount IS NOT NULL AND amount < 0", &["2"], 3),
        ("amount IS NULL OR amount = 50.00", &["3"], 0),
    ];

    for table in ["dec_part", "dec_part_fixed"] {
        let full = query_rows(
            &mut conn,
            &format!("SELECT id, amount FROM ice.ns.{table} ORDER BY id"),
        )
        .await
        .unwrap_or_else(|e| panic!("{table} full scan failed: {e:?}"));
        assert_eq!(
            full,
            vec![
                vec!["1".to_owned(), "12.34".to_owned()],
                vec!["2".to_owned(), "-12.34".to_owned()],
                vec!["3".to_owned(), "50.00".to_owned()],
                vec!["4".to_owned(), "0.00".to_owned()],
            ],
            "{table} full scan"
        );

        for (pred, want, want_excluded) in cases {
            let sql = format!("SELECT id FROM ice.ns.{table} WHERE {pred} ORDER BY id");
            let before = fix_284_prune_counters(&server);
            let rows = query_rows(&mut conn, &sql)
                .await
                .unwrap_or_else(|e| panic!("{sql} failed: {e:?}"));
            let delta = fix_284_delta(before, fix_284_prune_counters(&server));
            let ids: Vec<String> = rows.into_iter().map(|r| r[0].clone()).collect();
            let want_ids: Vec<String> = want.iter().map(|s| (*s).to_owned()).collect();
            assert_eq!(ids, want_ids, "{sql}");
            let excluded = delta[1] + delta[3];
            assert_eq!(
                excluded, *want_excluded,
                "{sql}: excluded files (manifests_pruned + files_pruned), counters delta {delta:?}"
            );
            assert_eq!(
                delta[0], 4,
                "{sql}: manifests_total delta, counters delta {delta:?}"
            );
        }

        for meta in ["$partitions", "$files"] {
            let rows = query_rows(
                &mut conn,
                &format!("SELECT partition FROM ice.ns.{table}{meta}"),
            )
            .await
            .unwrap_or_else(|e| panic!("{table}{meta} failed: {e:?}"));
            let mut parts: Vec<String> = rows.into_iter().map(|r| r[0].clone()).collect();
            parts.sort();
            let mut want = vec![
                "{\"amount\":\"12.34\"}".to_owned(),
                "{\"amount\":\"-12.34\"}".to_owned(),
                "{\"amount\":\"50.00\"}".to_owned(),
                "{\"amount\":\"0.00\"}".to_owned(),
            ];
            want.sort();
            assert_eq!(parts, want, "{table}{meta} decimal text");
        }
    }

    drop(conn);
    drop(server);
}
