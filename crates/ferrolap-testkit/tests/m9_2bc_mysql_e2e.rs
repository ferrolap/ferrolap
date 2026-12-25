//! M9-2B / M9-2C 经真实 MySQL 线协议的端到端回归。
//!
//! - M9-2B：分区裁剪与统计谓词下推后的查询结果。
//! - M9-3A：delete manifest / position delete / equality delete 读时合并后的查询结果。
//! - M9-2C：`iceberg_rest` 建目录静态拒绝；缓存命中 / TTL 过期 /
//!   DROP EXTERNAL CATALOG 后重新加载（以 mock REST 请求计数观测）。
//!
//! 分区表 fixture 取自 `tests/fixtures/m9_2bc/{kind}/ns/t`（含 Avro/Parquet），
//! 物化到临时目录时重写 `file://` 路径前缀。简单 REST 表则在运行时用
//! `tests/fixtures/m9_iceberg` 的 Parquet + 极简 Avro/JSON 写出。零新依赖。

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ferrolap_common::Config;
use ferrolap_server::Server;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Error as MysqlError, OptsBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

/// 显著特征 token，用于断言 MySQL 返回文本不含凭据明文。
const REST_TOKEN: &str = "TOKEN_M92BC_PLAINTEXT_MARKER_8d4e";
const SECRET_MARKERS: &[&str] = &[REST_TOKEN];

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m9-2bc-mysql-e2e-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn config_path(&self) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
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
        cleanup_materialized(&self.0);
        let _ = fs::remove_dir_all(&self.0);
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

fn expect_server_error(err: MysqlError, errno: u16, sqlstate: &str, msg_needles: &[&str]) {
    match err {
        MysqlError::Server(server) => {
            assert_eq!(server.code, errno, "{server:?}");
            assert_eq!(server.state, sqlstate, "{server:?}");
            let msg = server.message.as_str();
            for needle in msg_needles {
                assert!(
                    msg.contains(needle),
                    "errno={errno} sqlstate={sqlstate} missing {needle:?} in {msg:?}"
                );
            }
            assert_no_secrets(msg);
        }
        other => panic!("expected server error {errno}/{sqlstate}, got {other:?}"),
    }
}

fn assert_no_secrets(text: &str) {
    for marker in SECRET_MARKERS {
        assert!(
            !text.contains(marker),
            "secret marker leaked in text: {text}"
        );
    }
}

fn assert_rows_no_secrets(rows: &[Vec<String>]) {
    for row in rows {
        for cell in row {
            assert_no_secrets(cell);
        }
    }
}

async fn query_rows(conn: &mut Conn, sql: &str) -> Vec<Vec<String>> {
    let result = conn
        .query_iter(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows: Vec<mysql_async::Row> = result.collect_and_drop().await.unwrap();
    rows.into_iter()
        .map(|row| {
            (0..row.len())
                .map(|i| match row.as_ref(i) {
                    None | Some(mysql_async::Value::NULL) => "NULL".to_owned(),
                    Some(mysql_async::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    Some(mysql_async::Value::Int(v)) => v.to_string(),
                    Some(mysql_async::Value::UInt(v)) => v.to_string(),
                    Some(mysql_async::Value::Float(v)) => v.to_string(),
                    Some(mysql_async::Value::Double(v)) => v.to_string(),
                    Some(other) => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

async fn exec_ok(conn: &mut Conn, sql: &str) -> u64 {
    let result = conn
        .query_iter(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let affected = result.affected_rows();
    result.drop_result().await.unwrap();
    affected
}

async fn exec_err(conn: &mut Conn, sql: &str) -> MysqlError {
    match conn.query_iter(sql).await {
        Ok(result) => {
            let _ = result.drop_result().await;
            panic!("{sql}: expected error");
        }
        Err(err) => err,
    }
}

fn ids_from_rows(rows: &[Vec<String>]) -> Vec<i64> {
    rows.iter()
        .map(|r| {
            r[0].parse::<i64>()
                .unwrap_or_else(|_| panic!("expected id column, got {r:?}"))
        })
        .collect()
}

fn avro_long(value: i64) -> Vec<u8> {
    let mut n = (value << 1) ^ (value >> 63);
    let mut out = Vec::new();
    loop {
        let mut b = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            b |= 0x80;
            out.push(b);
        } else {
            out.push(b);
            break;
        }
    }
    out
}

/// 将 fixture 表树复制到与内嵌路径等长的临时根，并做原始字节替换（避免破坏 Avro OCF 块长度）。
/// 返回实际表根目录（`.../ns/t`）与 warehouse 根（其父的父）。
fn materialize_partitioned_table(kind: &str, scratch: &Path) -> (PathBuf, PathBuf) {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/m9_2bc");
    let src = fixtures.join(kind).join("ns").join("t");
    assert!(src.is_dir(), "missing fixture {src:?}");

    let baked_path = format!("/opt/ferrolap/tmp/m92bc-fixtures-dump/{kind}/ns/t");
    let baked_uri = format!("file://{baked_path}");
    let target_len = baked_path.len();

    // /tmp/<pad>/ns/t 总长度必须等于 baked_path。
    let suffix = "/ns/t";
    assert!(
        target_len > suffix.len() + 5,
        "baked path too short: {baked_path}"
    );
    let mid_len = target_len - suffix.len() - "/tmp/".len();
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let mut mid = format!("m92bc{kind}{seq}");
    if mid.len() > mid_len {
        mid.truncate(mid_len);
    } else {
        while mid.len() < mid_len {
            mid.push('x');
        }
    }
    let table_root = PathBuf::from(format!("/tmp/{mid}{suffix}"));
    assert_eq!(
        table_root.to_string_lossy().len(),
        target_len,
        "same-length path required for Avro rewrite"
    );
    if table_root.exists() {
        fs::remove_dir_all(&table_root).unwrap();
    }
    // also clean parent mid dir later via scratch note; copy now
    copy_dir_all(&src, &table_root);

    let new_uri = format!("file://{}", table_root.display());
    assert_eq!(new_uri.len(), baked_uri.len());
    rewrite_tree_paths_raw(
        table_root.as_path(),
        baked_uri.as_bytes(),
        new_uri.as_bytes(),
    );

    // warehouse is parent of ns
    let warehouse = table_root.parent().unwrap().parent().unwrap().to_path_buf();
    // track for cleanup via scratch sidecar
    let _ = scratch;
    let marker = scratch.join(format!("cleanup-{kind}"));
    fs::write(
        &marker,
        table_root
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .display()
            .to_string(),
    )
    .unwrap();
    (warehouse, table_root)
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
            fs::copy(entry.path(), &to).unwrap();
        }
    }
}

fn rewrite_tree_paths_raw(root: &Path, old_uri: &[u8], new_uri: &[u8]) {
    assert_eq!(old_uri.len(), new_uri.len());
    fn walk(dir: &Path, old_uri: &[u8], new_uri: &[u8]) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                walk(&path, old_uri, new_uri);
                continue;
            }
            let mut data = fs::read(&path).unwrap();
            let mut i = 0;
            let mut changed = false;
            while i + old_uri.len() <= data.len() {
                if &data[i..i + old_uri.len()] == old_uri {
                    data[i..i + new_uri.len()].copy_from_slice(new_uri);
                    changed = true;
                    i += new_uri.len();
                } else {
                    i += 1;
                }
            }
            if changed {
                fs::write(&path, data).unwrap();
            }
        }
    }
    walk(root, old_uri, new_uri);
    // 确认旧 URI 已清空。
    fn assert_gone(dir: &Path, old_uri: &[u8]) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                assert_gone(&path, old_uri);
            } else {
                let data = fs::read(&path).unwrap();
                assert!(
                    !data.windows(old_uri.len()).any(|w| w == old_uri),
                    "old uri remains in {path:?}"
                );
            }
        }
    }
    assert_gone(root, old_uri);
}

fn cleanup_materialized(scratch: &Path) {
    if let Ok(entries) = fs::read_dir(scratch) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("cleanup-")
                && let Ok(root) = fs::read_to_string(entry.path())
            {
                let _ = fs::remove_dir_all(root.trim());
            }
        }
    }
}

const AVRO_SYNC: [u8; 16] = *b"ferrolap-m9-e2e!";
const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507}]}"#;

const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","field-id":134},{"name":"file_path","type":"string","field-id":100},{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102},{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"element-id":116}],"default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"element-id":119}],"default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"element-id":121}],"default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"element-id":138}],"default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"element-id":126}],"default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"element-id":129}],"default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]},"field-id":2}]}"#;

fn avro_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&avro_long(bytes.len() as i64));
    out.extend_from_slice(bytes);
}

fn avro_ocf(schema: &str, count: i64, records: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"Obj\x01");
    // map of 1: avro.schema
    out.extend_from_slice(&avro_long(1));
    avro_bytes(&mut out, b"avro.schema");
    avro_bytes(&mut out, schema.as_bytes());
    out.extend_from_slice(&avro_long(0));
    out.extend_from_slice(&AVRO_SYNC);
    out.extend_from_slice(&avro_long(count));
    out.extend_from_slice(&avro_long(records.len() as i64));
    out.extend_from_slice(records);
    out.extend_from_slice(&AVRO_SYNC);
    out
}

fn manifest_avro(entries: &[(i64, &Path)]) -> Vec<u8> {
    let mut rec = Vec::new();
    for (status, path) in entries {
        rec.extend_from_slice(&avro_long(*status)); // status
        rec.extend_from_slice(&avro_long(1)); // snapshot_id union branch 1
        rec.extend_from_slice(&avro_long(1)); // snapshot_id = 1
        rec.extend_from_slice(&avro_long(1)); // sequence_number union 1
        rec.extend_from_slice(&avro_long(1));
        rec.extend_from_slice(&avro_long(1)); // file_sequence_number union 1
        rec.extend_from_slice(&avro_long(1));
        rec.extend_from_slice(&avro_long(0)); // content = data
        avro_bytes(&mut rec, format!("file://{}", path.display()).as_bytes());
        avro_bytes(&mut rec, b"PARQUET");
        // empty partition record
        rec.extend_from_slice(&avro_long(2)); // record_count
        rec.extend_from_slice(&avro_long(1)); // file_size
        // column_sizes..sort_order_id all null unions
        for _ in 0..10 {
            rec.extend_from_slice(&avro_long(0));
        }
    }
    avro_ocf(MANIFEST_SCHEMA, entries.len() as i64, &rec)
}

fn manifest_list_avro(manifest_path: &Path, manifest_len: usize) -> Vec<u8> {
    let mut rec = Vec::new();
    avro_bytes(
        &mut rec,
        format!("file://{}", manifest_path.display()).as_bytes(),
    );
    rec.extend_from_slice(&avro_long(manifest_len as i64));
    rec.extend_from_slice(&avro_long(0)); // partition_spec_id
    rec.extend_from_slice(&avro_long(0)); // content = data
    rec.extend_from_slice(&avro_long(1)); // sequence_number
    rec.extend_from_slice(&avro_long(1)); // min_sequence_number
    rec.extend_from_slice(&avro_long(1)); // added_snapshot_id
    rec.extend_from_slice(&avro_long(1)); // added_files_count
    rec.extend_from_slice(&avro_long(0));
    rec.extend_from_slice(&avro_long(0));
    rec.extend_from_slice(&avro_long(2)); // added_rows
    rec.extend_from_slice(&avro_long(0));
    rec.extend_from_slice(&avro_long(0));
    rec.extend_from_slice(&avro_long(0)); // partitions = null
    avro_ocf(MANIFEST_LIST_SCHEMA, 1, &rec)
}

/// 简单 id/name 表（供 M9-2C REST 缓存观测），路径在运行时写入。
fn write_simple_iceberg_table(root: &Path) -> PathBuf {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/m9_iceberg");
    let metadata_dir = root.join("metadata");
    let data_dir = root.join("data");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::create_dir_all(&data_dir).unwrap();
    let live = data_dir.join("live.parquet");
    fs::copy(fixtures.join("live.parquet"), &live).unwrap();
    let entries = vec![(1_i64, live.as_path())];
    let manifest = manifest_avro(&entries);
    let manifest_path = metadata_dir.join("snap-m0.avro");
    fs::write(&manifest_path, &manifest).unwrap();
    let list = manifest_list_avro(&manifest_path, manifest.len());
    let list_path = metadata_dir.join("snap-m0-list.avro");
    fs::write(&list_path, list).unwrap();
    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-m92bc",
          "location": "file://{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "file://{}", "schema-id": 0}}]
        }}"#,
        root.display(),
        list_path.display()
    );
    let metadata_path = metadata_dir.join("v1.metadata.json");
    fs::write(&metadata_path, metadata).unwrap();
    metadata_path
}

/// 极简 HTTP/1.1 mock：`127.0.0.1:0`。`load_hits` 仅在 loadTable 路径上递增。
async fn serve_counting_rest_mock(
    load_hits: Arc<AtomicUsize>,
    body_for: Arc<dyn Fn(&str) -> String + Send + Sync>,
) -> (SocketAddr, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { break; };
                    let body_for = Arc::clone(&body_for);
                    let load_hits = Arc::clone(&load_hits);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 16 * 1024];
                        let n = match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req
                            .lines()
                            .next()
                            .and_then(|line| line.split_whitespace().nth(1))
                            .unwrap_or("/");
                        // loadTable: /v1/namespaces/.../tables/<name>
                        if path.contains("/tables/") && !path.ends_with("/tables") {
                            load_hits.fetch_add(1, Ordering::SeqCst);
                        }
                        let body = body_for(path);
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                }
            }
        }
    });
    (addr, stop_tx)
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_2b_mysql_wire_partition_prune_and_stats_predicates() {
    let dir = ScratchDir::new("prune");
    let (warehouse, _table) = materialize_partitioned_table("prune", &dir.0);

    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    let wh = warehouse.display();
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG iceprune PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{wh}')"
        ),
    )
    .await;

    // 结果必须能区分「裁剪正确」与「全表扫碰巧也对」：错误裁剪会带回西区行或丢行。
    let cases: &[(&str, &[i64])] = &[
        (
            "SELECT id FROM iceprune.ns.t WHERE region = 'east' ORDER BY id",
            &[1, 2, 5, 6],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE region = 'west' ORDER BY id",
            &[10, 11],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE id = 5 ORDER BY id",
            &[5],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE id < 5 ORDER BY id",
            &[1, 2],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE id > 5 ORDER BY id",
            &[6, 10, 11],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE id BETWEEN 2 AND 6 ORDER BY id",
            &[2, 5, 6],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE id IN (1, 10) ORDER BY id",
            &[1, 10],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE score IS NULL ORDER BY id",
            &[5, 6],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE score IS NOT NULL ORDER BY id",
            &[1, 2, 10, 11],
        ),
        (
            "SELECT id FROM iceprune.ns.t WHERE region = 'east' AND id >= 5 ORDER BY id",
            &[5, 6],
        ),
        (
            "SELECT id FROM iceprune.ns.t ORDER BY id",
            &[1, 2, 5, 6, 10, 11],
        ),
    ];
    for (sql, want) in cases {
        let rows = query_rows(&mut conn, sql).await;
        assert_eq!(ids_from_rows(&rows), *want, "{sql}");
    }

    exec_ok(&mut conn, "DROP EXTERNAL CATALOG iceprune").await;
    drop(conn);
    drop(server);
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_2b_mysql_wire_delete_files_and_manifests_merge() {
    // M9-3A：Parquet position / equality delete 与 delete manifest 在读时合并，
    // 结果应等于物理去掉被删行后的集合（fixture 数据：east-a 1,2；east-b 5,6；west-a 10,11）。
    let dir = ScratchDir::new("del");
    let cases: &[(&str, &str, &[i64])] = &[
        // east manifest 内的 position delete：删 east-a pos 0（id 1）、east-b pos 1（id 6）。
        ("pos_del", "icepos", &[2, 5, 10, 11]),
        // delete manifest 内的 equality delete（equality_ids=[1]）：删 id 2、10。
        ("eq_del", "iceeq", &[1, 5, 6, 11]),
        // delete manifest 内的 position delete：删 west-a pos 1（id 11）。
        ("del_manifest", "iceman", &[1, 2, 5, 6, 10]),
    ];

    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    for (kind, catalog, expected) in cases {
        let (warehouse, _table) = materialize_partitioned_table(kind, &dir.0);
        let wh = warehouse.display();
        exec_ok(
            &mut conn,
            &format!(
                "CREATE EXTERNAL CATALOG {catalog} PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{wh}')"
            ),
        )
        .await;
        let rows = query_rows(
            &mut conn,
            &format!("SELECT id FROM {catalog}.ns.t ORDER BY id"),
        )
        .await;
        assert_eq!(&ids_from_rows(&rows), expected, "{kind}");
        // 投影不含等值列时也要完成合并。
        let projected = query_rows(
            &mut conn,
            &format!("SELECT region FROM {catalog}.ns.t WHERE id > 1 ORDER BY region, id"),
        )
        .await;
        assert_eq!(
            projected.len(),
            expected.iter().filter(|id| **id > 1).count(),
            "{kind}"
        );
        exec_ok(&mut conn, &format!("DROP EXTERNAL CATALOG {catalog}")).await;
    }

    drop(conn);
    drop(server);
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_2c_mysql_wire_rest_static_rejects_and_no_secret_leak() {
    let dir = ScratchDir::new("rej");
    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    // InvalidArgument → 1210 / HY000；断言具体拒绝原因。
    let tokcred_sql = format!(
        "CREATE EXTERNAL CATALOG tokcred PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1', 'warehouse'='/tmp/wh', 'token'='{REST_TOKEN}', 'credential'='cred-x')"
    );
    let rejects: Vec<(&str, &[&str])> = vec![
        (
            // M9-8A §2.3：https:// 已放行，改用仍非法的 ftp:// 覆盖 scheme 拒绝。
            "CREATE EXTERNAL CATALOG badscheme PROPERTIES ('type'='iceberg_rest', 'uri'='ftp://127.0.0.1/v1', 'warehouse'='/tmp/wh')",
            &["http:// or https://"],
        ),
        (
            "CREATE EXTERNAL CATALOG baduser PROPERTIES ('type'='iceberg_rest', 'uri'='http://user:pass@127.0.0.1/v1', 'warehouse'='/tmp/wh')",
            &["userinfo"],
        ),
        (
            "CREATE EXTERNAL CATALOG nowh PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1')",
            &["warehouse"],
        ),
        (
            "CREATE EXTERNAL CATALOG emptywh PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1', 'warehouse'='')",
            &["warehouse"],
        ),
        (
            "CREATE EXTERNAL CATALOG s3nowire PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1/v1', 'warehouse'='s3://bkt/wh')",
            &["storage.endpoint"],
        ),
        (tokcred_sql.as_str(), &["token", "credential"]),
    ];
    for (sql, needles) in &rejects {
        let err = exec_err(&mut conn, sql).await;
        expect_server_error(err, 1210, "HY000", needles);
    }

    // M9-8A §2.3：https:// REST uri 允许创建。
    exec_ok(
        &mut conn,
        "CREATE EXTERNAL CATALOG okhttps PROPERTIES ('type'='iceberg_rest', 'uri'='https://127.0.0.1/v1', 'warehouse'='/tmp/wh')",
    )
    .await;
    exec_ok(&mut conn, "DROP EXTERNAL CATALOG okhttps").await;

    // 合法建目录 + token：SHOW 不得回显明文。
    let wh = dir.0.join("show-wh");
    fs::create_dir_all(&wh).unwrap();
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG iceshow PROPERTIES ('type'='iceberg_rest', 'uri'='http://127.0.0.1:9/v1', 'warehouse'='{}', 'token'='{REST_TOKEN}')",
            wh.display()
        ),
    )
    .await;
    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert_rows_no_secrets(&catalogs);
    let joined = catalogs
        .iter()
        .flatten()
        .cloned()
        .collect::<Vec<_>>()
        .join("|");
    assert!(
        joined.contains("***") || !joined.contains(REST_TOKEN),
        "SHOW must redact token: {joined}"
    );
    exec_ok(&mut conn, "DROP EXTERNAL CATALOG iceshow").await;

    drop(conn);
    drop(server);
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_2c_mysql_wire_rest_cache_hit_ttl_drop_reload() {
    let dir = ScratchDir::new("cache");
    let warehouse = dir.0.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let meta_path = write_simple_iceberg_table(&table_root);
    let meta_uri = format!("file://{}", meta_path.display());

    let load_hits = Arc::new(AtomicUsize::new(0));
    let body = Arc::new(move |_path: &str| format!(r#"{{"metadata-location":"{meta_uri}"}}"#));
    let (rest_addr, stop_rest) = serve_counting_rest_mock(Arc::clone(&load_hits), body).await;

    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    let catalog = "icecache";
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG {catalog} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{rest_addr}/v1', 'warehouse'='{}', 'token'='{REST_TOKEN}')",
            warehouse.display()
        ),
    )
    .await;

    let rows1 = query_rows(
        &mut conn,
        &format!("SELECT id FROM {catalog}.ns.t ORDER BY id"),
    )
    .await;
    assert_rows_no_secrets(&rows1);
    assert_eq!(load_hits.load(Ordering::SeqCst), 1, "first SELECT loads");

    let rows2 = query_rows(
        &mut conn,
        &format!("SELECT id FROM {catalog}.ns.t ORDER BY id"),
    )
    .await;
    assert_eq!(ids_from_rows(&rows1), ids_from_rows(&rows2));
    assert_eq!(
        load_hits.load(Ordering::SeqCst),
        1,
        "second SELECT must hit table-location cache (no extra REST loadTable)"
    );

    // TABLE_LOCATION_TTL = 30s；等待过期后再查，请求计数应增加。
    tokio::time::sleep(Duration::from_secs(31)).await;
    let rows3 = query_rows(
        &mut conn,
        &format!("SELECT id FROM {catalog}.ns.t ORDER BY id"),
    )
    .await;
    assert_eq!(ids_from_rows(&rows1), ids_from_rows(&rows3));
    assert_eq!(
        load_hits.load(Ordering::SeqCst),
        2,
        "after TTL expiry REST loadTable must run again"
    );

    exec_ok(&mut conn, &format!("DROP EXTERNAL CATALOG {catalog}")).await;
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG {catalog} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{rest_addr}/v1', 'warehouse'='{}', 'token'='{REST_TOKEN}')",
            warehouse.display()
        ),
    )
    .await;
    let rows4 = query_rows(
        &mut conn,
        &format!("SELECT id FROM {catalog}.ns.t ORDER BY id"),
    )
    .await;
    assert_eq!(ids_from_rows(&rows1), ids_from_rows(&rows4));
    assert_eq!(
        load_hits.load(Ordering::SeqCst),
        3,
        "DROP + recreate must clear cache and reload"
    );

    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert_rows_no_secrets(&catalogs);
    exec_ok(&mut conn, &format!("DROP EXTERNAL CATALOG {catalog}")).await;

    let _ = stop_rest.send(());
    drop(conn);
    drop(server);
}
