//! M9-1A/1B 与 S1-A/B/AB 经真实 MySQL 线协议的端到端回归。
//!
//! 通过 `ferrolap_server::run_with` 组装持久化实例，`Server::listen` 绑定
//! `127.0.0.1:0`，再用 `mysql_async` 走 TCP 文本协议。Iceberg 仓库在各自
//! 的 `ScratchDir` 内动态生成：仅 Parquet 数据文件取自
//! `tests/fixtures/m9_iceberg`，Avro Manifest 与 `v1.metadata.json` 由测试内
//! 的极简 Avro OCF 编码器在运行时写出，不含任何固定路径。
//!
//! 这是自动化回归，不是客户端验收门禁。

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ferrolap_common::Config;
use ferrolap_server::Server;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Error as MysqlError, OptsBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m9-s1ab-mysql-e2e-{tag}-{}-{nanos}-{}",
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

fn expect_server_error(err: MysqlError, errno: u16, sqlstate: &str) {
    match err {
        MysqlError::Server(server) => {
            assert_eq!(server.code, errno, "{server:?}");
            assert_eq!(server.state, sqlstate, "{server:?}");
        }
        other => panic!("expected server error {errno}/{sqlstate}, got {other:?}"),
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

/// Iceberg v2 manifest list（`manifest_file`）Avro schema。
const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507}]}"#;

/// Iceberg v2 manifest（`manifest_entry`，未分区）Avro schema。
const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","field-id":134},{"name":"file_path","type":"string","field-id":100},{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102},{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"element-id":116}],"default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"element-id":119}],"default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"element-id":121}],"default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"element-id":138}],"default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"element-id":126}],"default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"element-id":129}],"default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]},"field-id":2}]}"#;

/// 每个 Avro OCF 文件的 16 字节 sync marker（固定值即可）。
const AVRO_SYNC: [u8; 16] = *b"ferrolap-m9-e2e!";

/// Avro zigzag varint 编码（long/int/块计数/长度均用此编码）。
fn avro_long(out: &mut Vec<u8>, value: i64) {
    let mut n = ((value << 1) ^ (value >> 63)) as u64;
    while n >= 0x80 {
        out.push((n as u8 & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn avro_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    avro_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

/// 写出 `null` codec 的 Avro OCF：头（schema + codec）+ sync + 单个数据块。
fn avro_ocf(schema: &str, count: i64, records: &[u8]) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    avro_long(&mut out, 2);
    avro_bytes(&mut out, b"avro.schema");
    avro_bytes(&mut out, schema.as_bytes());
    avro_bytes(&mut out, b"avro.codec");
    avro_bytes(&mut out, b"null");
    avro_long(&mut out, 0);
    out.extend_from_slice(&AVRO_SYNC);
    avro_long(&mut out, count);
    avro_long(&mut out, records.len() as i64);
    out.extend_from_slice(records);
    out.extend_from_slice(&AVRO_SYNC);
    out
}

/// manifest list 记录：指向 `manifest_path`，added/deleted 文件计数。
fn manifest_list_avro(
    manifest_path: &Path,
    manifest_len: usize,
    added: i64,
    deleted: i64,
) -> Vec<u8> {
    let mut rec = Vec::new();
    avro_bytes(
        &mut rec,
        format!("file://{}", manifest_path.display()).as_bytes(),
    );
    avro_long(&mut rec, manifest_len as i64); // manifest_length
    for v in [0, 0, 0, 0, 1, added, 0, deleted, 0, 0, 0] {
        avro_long(&mut rec, v);
    }
    avro_long(&mut rec, 0); // partitions: union null
    avro_ocf(MANIFEST_LIST_SCHEMA, 1, &rec)
}

/// manifest 记录：`(status, parquet 路径)`，status 1=ADDED，2=DELETED。
fn manifest_avro(entries: &[(i64, &Path)]) -> Vec<u8> {
    let mut rec = Vec::new();
    for (status, path) in entries {
        avro_long(&mut rec, *status);
        for v in [1, 1, 1, 0, 1, 0] {
            // snapshot_id=1, sequence_number=0, file_sequence_number=0（均为非空 union）
            avro_long(&mut rec, v);
        }
        avro_long(&mut rec, 0); // data_file.content = DATA
        avro_bytes(&mut rec, format!("file://{}", path.display()).as_bytes());
        avro_bytes(&mut rec, b"PARQUET");
        avro_long(&mut rec, 3); // record_count
        avro_long(&mut rec, fs::metadata(path).unwrap().len() as i64);
        rec.extend_from_slice(&[0; 10]); // 其余可选字段均为 union null
    }
    avro_ocf(MANIFEST_SCHEMA, entries.len() as i64, &rec)
}

/// 在 `root` 下生成 Iceberg v2 Avro 表：复制 `live.parquet` 为数据文件，
/// `with_deleted` 为真时额外复制 `deleted.parquet` 并写入一条 DELETED 记录。
/// 返回 `metadata/v1.metadata.json` 路径。
fn write_iceberg_table(root: &Path, with_deleted: bool) -> PathBuf {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/m9_iceberg");
    let metadata_dir = root.join("metadata");
    let data_dir = root.join("data");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::create_dir_all(&data_dir).unwrap();

    let live = data_dir.join("live.parquet");
    fs::copy(fixtures.join("live.parquet"), &live).unwrap();
    let deleted = data_dir.join("deleted.parquet");
    let mut entries = vec![(1, live)];
    if with_deleted {
        fs::copy(fixtures.join("deleted.parquet"), &deleted).unwrap();
        entries.push((2, deleted));
    }
    let entries: Vec<(i64, &Path)> = entries.iter().map(|(st, p)| (*st, p.as_path())).collect();

    let manifest = manifest_avro(&entries);
    let manifest_path = metadata_dir.join("snap-m0.avro");
    fs::write(&manifest_path, &manifest).unwrap();
    let list = manifest_list_avro(&manifest_path, manifest.len(), 1, i64::from(with_deleted));
    let list_path = metadata_dir.join("snap-m0-list.avro");
    fs::write(&list_path, list).unwrap();

    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-avro",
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

/// 极简 HTTP/1.1 mock：绑定 `127.0.0.1:0`，按路径返回 JSON 正文。
async fn serve_rest_mock(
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
async fn m9_1a_1b_mysql_wire_filesystem_rest_deleted_insert_drop_restart() {
    let dir = ScratchDir::new("m9");
    let wh_root = dir.0.join("iceberg");
    let fs_wh_path = wh_root.join("fs_wh");
    write_iceberg_table(&fs_wh_path.join("ns").join("t"), true);
    let rest_wh_path = wh_root.join("rest_wh");
    let metadata_path = write_iceberg_table(&rest_wh_path.join("table"), true);
    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
    assert_ne!(addr.port(), 0);

    let mut conn = connect(addr).await;

    let fs_wh = fs_wh_path.display().to_string();
    let rest_wh = rest_wh_path.display().to_string();

    // filesystem catalog：Avro Manifest + Parquet，含 DELETED 过滤；跨重启保留以便 SELECT
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG icefs PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{fs_wh}')"
        ),
    )
    .await;

    // 仅用于验证 DROP 后重启仍不可见
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG icedrop PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{fs_wh}')"
        ),
    )
    .await;

    let metadata_uri = format!("file://{}", metadata_path.display());
    let metadata_json = fs::read_to_string(&metadata_path).unwrap();
    let (rest_addr, stop_rest) = serve_rest_mock(Arc::new(move |path: &str| {
        if path.contains("/tables/") {
            format!(r#"{{"metadata-location":"{metadata_uri}","metadata":{metadata_json}}}"#)
        } else if path.ends_with("/namespaces") {
            r#"{"namespaces":[["ns"]]}"#.to_owned()
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    }))
    .await;
    assert_eq!(rest_addr.ip().to_string(), "127.0.0.1");
    assert_ne!(rest_addr.port(), 0);

    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG icerest PROPERTIES ('type'='iceberg_rest', 'uri'='http://{rest_addr}/v1', 'warehouse'='{rest_wh}')"
        ),
    )
    .await;

    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    let names: Vec<_> = catalogs
        .iter()
        .filter_map(|row| row.first().cloned())
        .collect();
    for expected in ["icefs", "icedrop", "icerest"] {
        assert!(
            names.contains(&expected.to_owned()),
            "missing {expected} in {names:?}"
        );
    }

    let ids = query_rows(&mut conn, "SELECT id FROM icefs.ns.t ORDER BY id").await;
    assert_eq!(
        ids,
        [["1"], ["2"], ["3"]],
        "DELETED manifest rows must be skipped: {ids:?}"
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT name FROM icefs.ns.t WHERE id = 2").await,
        [["b"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT id FROM icerest.ns.t ORDER BY id").await,
        [["1"], ["2"], ["3"]],
        "REST DELETED manifest rows must be skipped"
    );

    // 外部表拒写：INSERT / UPDATE / DELETE / DROP TABLE
    expect_server_error(
        exec_err(&mut conn, "INSERT INTO icefs.ns.t SELECT 1, 'x'").await,
        1235,
        "42000",
    );
    expect_server_error(
        exec_err(&mut conn, "INSERT INTO icerest.ns.t SELECT 1, 'x'").await,
        1235,
        "42000",
    );
    // 三部名称在 UPDATE/DELETE/DROP 解析侧直接拒绝（InvalidArgument → 1210/HY000）
    expect_server_error(
        exec_err(&mut conn, "UPDATE icefs.ns.t SET name = 'z' WHERE id = 1").await,
        1210,
        "HY000",
    );
    expect_server_error(
        exec_err(&mut conn, "DELETE FROM icefs.ns.t WHERE id = 1").await,
        1210,
        "HY000",
    );
    expect_server_error(
        exec_err(&mut conn, "DROP TABLE icefs.ns.t").await,
        1210,
        "HY000",
    );

    // INSERT INTO 内部表 SELECT ... FROM 外部表
    exec_ok(&mut conn, "CREATE DATABASE m9app").await;
    exec_ok(
        &mut conn,
        "CREATE TABLE m9app.dst (id BIGINT, name VARCHAR(16))",
    )
    .await;
    assert_eq!(
        exec_ok(
            &mut conn,
            "INSERT INTO m9app.dst SELECT id, name FROM icefs.ns.t"
        )
        .await,
        3
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT id, name FROM m9app.dst ORDER BY id").await,
        [["1", "a"], ["2", "b"], ["3", "c"]]
    );

    exec_ok(&mut conn, "DROP EXTERNAL CATALOG icedrop").await;
    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert!(
        !catalogs
            .iter()
            .any(|row| row.first().map(String::as_str) == Some("icedrop")),
        "icedrop should be gone: {catalogs:?}"
    );
    expect_server_error(
        exec_err(&mut conn, "SELECT id FROM icedrop.ns.t").await,
        1049,
        "42000",
    );

    conn.disconnect().await.ok();
    server.close();
    drop(server);

    // 重启后：icefs/icerest 仍在 SHOW；icedrop 仍不存在；icefs 仍可 SELECT（含 DELETED 过滤）
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("re-listen");
    let mut conn = connect(addr).await;

    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    let names: Vec<_> = catalogs
        .iter()
        .filter_map(|row| row.first().cloned())
        .collect();
    assert!(names.contains(&"icefs".to_owned()), "{names:?}");
    assert!(names.contains(&"icerest".to_owned()), "{names:?}");
    assert!(!names.contains(&"icedrop".to_owned()), "{names:?}");

    let ids = query_rows(&mut conn, "SELECT id FROM icefs.ns.t ORDER BY id").await;
    assert_eq!(ids, [["1"], ["2"], ["3"]]);
    // REST mock 在重启期间保持存活，重启后同样验证 REST 目录可扫描
    assert_eq!(
        query_rows(&mut conn, "SELECT id FROM icerest.ns.t ORDER BY id").await,
        [["1"], ["2"], ["3"]]
    );
    expect_server_error(
        exec_err(&mut conn, "SELECT id FROM icedrop.ns.t").await,
        1049,
        "42000",
    );

    conn.disconnect().await.ok();
    let _ = stop_rest.send(());
    server.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn s1_ab_mysql_wire_pk_dml_point_lookup_restart_and_column_coexist() {
    let dir = ScratchDir::new("s1");
    let config_path = dir.config_path();
    let server = start_server(&config_path);
    assert!(server.reads_parquet_directly());
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    exec_ok(&mut conn, "CREATE DATABASE S1AB").await;
    exec_ok(&mut conn, "USE S1AB").await;
    exec_ok(
        &mut conn,
        "CREATE TABLE Orders (Id INT NOT NULL, Label VARCHAR(20), Amount BIGINT) PRIMARY KEY (Id)",
    )
    .await;
    exec_ok(
        &mut conn,
        "CREATE TABLE Events (Id INT NOT NULL, Tag STRING) DUPLICATE KEY (Id)",
    )
    .await;

    assert_eq!(
        exec_ok(
            &mut conn,
            "INSERT INTO Orders VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)"
        )
        .await,
        3
    );
    assert_eq!(
        exec_ok(&mut conn, "INSERT INTO Events VALUES (1, 'e1'), (2, 'e2')").await,
        2
    );

    // duplicate PK → 1062 / 23000
    expect_server_error(
        exec_err(&mut conn, "INSERT INTO Orders VALUES (1, 'x', 99)").await,
        1062,
        "23000",
    );

    // EXPLAIN PointLookupExec
    let plan = query_rows(&mut conn, "EXPLAIN SELECT Label FROM Orders WHERE Id = 1").await;
    let plan_text = plan
        .iter()
        .flatten()
        .cloned()
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("PointLookupExec"),
        "expected PointLookupExec, got {plan_text}"
    );
    for forbidden in [
        "StorageScanExec",
        "DataSourceExec",
        "ParquetExec",
        "MemoryExec",
        "RowTableScan",
    ] {
        assert!(
            !plan_text.contains(forbidden),
            "point lookup must not contain full-table scan operator {forbidden}: {plan_text}"
        );
    }

    // point lookup + IN dedup + = NULL empty
    assert_eq!(
        query_rows(&mut conn, "SELECT Label, Amount FROM Orders WHERE Id = 2").await,
        [["b", "20"]]
    );
    assert_eq!(
        query_rows(
            &mut conn,
            "SELECT Id FROM Orders WHERE Id IN (1, 1, 2) ORDER BY Id"
        )
        .await,
        [["1"], ["2"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Id FROM Orders WHERE Id = NULL").await,
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Id FROM Orders WHERE Id IN (NULL)").await,
        Vec::<Vec<String>>::new()
    );

    // UPDATE / DELETE affected_rows
    assert_eq!(
        exec_ok(
            &mut conn,
            "UPDATE Orders SET Label = 'ax', Amount = 15 WHERE Id = 1"
        )
        .await,
        1
    );
    assert_eq!(
        exec_ok(
            &mut conn,
            "UPDATE Orders SET Label = 'z', Amount = 1 WHERE Id = 99"
        )
        .await,
        0
    );
    assert_eq!(
        exec_ok(&mut conn, "DELETE FROM Orders WHERE Id = 2").await,
        1
    );
    assert_eq!(
        exec_ok(&mut conn, "DELETE FROM Orders WHERE Id = 2").await,
        0,
        "already-deleted PK must affect 0"
    );
    assert_eq!(
        exec_ok(&mut conn, "DELETE FROM Orders WHERE Id = 99").await,
        0,
        "missing PK must affect 0"
    );

    // UPDATE SET primary key → 1235 / 42000
    expect_server_error(
        exec_err(
            &mut conn,
            "UPDATE Orders SET Id = 5, Label = 'x', Amount = 1 WHERE Id = 1",
        )
        .await,
        1235,
        "42000",
    );

    assert_eq!(
        query_rows(&mut conn, "SELECT Id, Label FROM Orders ORDER BY Id").await,
        [["1", "ax"], ["3", "c"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Id, Tag FROM Events ORDER BY Id").await,
        [["1", "e1"], ["2", "e2"]]
    );

    conn.disconnect().await.ok();
    server.close();
    drop(server);

    // restart: data + tombstone + column table
    let server = start_server(&config_path);
    assert!(server.reads_parquet_directly());
    let addr = server.listen(&listen_cfg(&config_path)).expect("re-listen");
    let mut conn = connect(addr).await;
    exec_ok(&mut conn, "USE S1AB").await;

    assert_eq!(
        query_rows(&mut conn, "SELECT Id, Label FROM Orders ORDER BY Id").await,
        [["1", "ax"], ["3", "c"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Label FROM Orders WHERE Id = 1").await,
        [["ax"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Id FROM Orders WHERE Id = 2").await,
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        exec_ok(&mut conn, "DELETE FROM Orders WHERE Id = 2").await,
        0
    );
    assert_eq!(
        exec_ok(&mut conn, "INSERT INTO Orders VALUES (2, 'reborn', 200)").await,
        1
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Label, Amount FROM Orders WHERE Id = 2").await,
        [["reborn", "200"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT Id, Tag FROM Events ORDER BY Id").await,
        [["1", "e1"], ["2", "e2"]]
    );
    assert_eq!(
        exec_ok(&mut conn, "INSERT INTO Events VALUES (3, 'e3')").await,
        1
    );

    conn.disconnect().await.ok();
    server.close();
}
