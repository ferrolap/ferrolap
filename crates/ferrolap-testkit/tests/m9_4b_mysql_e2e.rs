//! M9-4B 外部表目录浏览经真实 MySQL 线协议的端到端回归。
//!
//! 覆盖 `SHOW TABLES FROM <catalog>.<namespace>`、`USE` 后的 `SHOW TABLES`、
//! 三段名 `DESC` / `SHOW COLUMNS`、`information_schema`、`SHOW CREATE TABLE`
//! 指向外部表，以及只提供 `credential` 的 REST 目录报错。零新依赖。

use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ferrolap_common::Config;
use ferrolap_server::Server;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Error as MysqlError, OptsBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m9-4b-mysql-e2e-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn config_path(&self) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nenabled = false\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n",
                self.0.join("data").display()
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

async fn connect(addr: SocketAddr) -> Conn {
    Conn::new(
        OptsBuilder::default()
            .ip_or_hostname(addr.ip().to_string())
            .tcp_port(addr.port())
            .user(Some("root".to_owned()))
            .pass(Some(String::new()))
            .prefer_socket(false),
    )
    .await
    .expect("mysql connect")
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
                    Some(other) => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

async fn first_col(conn: &mut Conn, sql: &str) -> Vec<String> {
    query_rows(conn, sql)
        .await
        .into_iter()
        .map(|r| r[0].clone())
        .collect()
}

async fn exec_ok(conn: &mut Conn, sql: &str) {
    conn.query_drop(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn exec_err(conn: &mut Conn, sql: &str) -> (u16, String, String) {
    match conn.query_iter(sql).await {
        Ok(result) => {
            let _ = result.collect_and_drop::<mysql_async::Row>().await;
            panic!("{sql}: expected error");
        }
        Err(MysqlError::Server(e)) => (e.code, e.state.clone(), e.message.clone()),
        Err(other) => panic!("{sql}: {other:?}"),
    }
}

/// 写一张 JSON manifest 的 v2 Iceberg 表（id BIGINT NOT NULL, name STRING NULL）。
fn write_table(root: &Path) {
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/m9_iceberg");
    let metadata_dir = root.join("metadata");
    let data_dir = root.join("data");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::create_dir_all(&data_dir).unwrap();
    let data = data_dir.join("live.parquet");
    fs::copy(fixtures.join("live.parquet"), &data).unwrap();
    let manifest_path = metadata_dir.join("snap.manifest.json");
    fs::write(
        &manifest_path,
        format!(
            r#"{{"files":[{{"content":"data","file_path":"file://{}","file_format":"parquet","record_count":3,"file_size_in_bytes":1}}]}}"#,
            data.display()
        ),
    )
    .unwrap();
    let list_path = metadata_dir.join("snap.manifest-list.json");
    fs::write(
        &list_path,
        format!(
            r#"{{"manifests":[{{"manifest_path":"file://{}","content":"data"}}]}}"#,
            manifest_path.display()
        ),
    )
    .unwrap();
    fs::write(
        metadata_dir.join("v1.metadata.json"),
        format!(
            r#"{{
          "format-version": 2,
          "table-uuid": "u-m94b",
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
        ),
    )
    .unwrap();
}

/// 极简 REST 目录 mock：统计收到的请求数。
async fn serve_rest(
    counter: Arc<AtomicUsize>,
    metadata_uri: String,
    metadata: String,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let counter = Arc::clone(&counter);
            let metadata_uri = metadata_uri.clone();
            let metadata = metadata.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                counter.fetch_add(1, Ordering::SeqCst);
                let path = req.split_whitespace().nth(1).unwrap_or("").to_owned();
                let body = if path.contains("/tables/") {
                    format!(r#"{{"metadata-location":"{metadata_uri}","metadata":{metadata}}}"#)
                } else if path.ends_with("/namespaces") {
                    r#"{"namespaces":[["ns"]]}"#.to_owned()
                } else {
                    r#"{"identifiers":[{"namespace":["ns"],"name":"rt"}]}"#.to_owned()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_4b_mysql_wire_external_show_desc_information_schema_and_credential() {
    let dir = ScratchDir::new("browse");
    let wh = dir.0.join("wh");
    write_table(&wh.join("ns").join("t1"));
    write_table(&wh.join("ns").join("t2"));
    fs::create_dir_all(wh.join("ns").join("not_a_table")).unwrap();

    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ),
    )
    .await;
    exec_ok(&mut conn, "CREATE DATABASE app").await;
    exec_ok(&mut conn, "CREATE TABLE app.inner_t (id BIGINT)").await;

    assert_eq!(
        first_col(&mut conn, "SHOW TABLES FROM ice.ns").await,
        vec!["t1", "t2"]
    );
    exec_ok(&mut conn, "USE ice.ns").await;
    assert_eq!(first_col(&mut conn, "SHOW TABLES").await, vec!["t1", "t2"]);

    let expected = vec![
        vec!["id".to_owned(), "BIGINT".to_owned(), "NO".to_owned()],
        vec!["name".to_owned(), "STRING".to_owned(), "YES".to_owned()],
    ];
    let pick = |rows: Vec<Vec<String>>| {
        rows.into_iter()
            .map(|r| vec![r[0].clone(), r[1].clone(), r[2].clone()])
            .collect::<Vec<_>>()
    };
    assert_eq!(pick(query_rows(&mut conn, "DESC t1").await), expected);
    assert_eq!(
        pick(query_rows(&mut conn, "DESC ice.ns.t1").await),
        expected
    );
    assert_eq!(
        pick(query_rows(&mut conn, "DESCRIBE ice.ns.t1").await),
        expected
    );
    assert_eq!(
        pick(query_rows(&mut conn, "SHOW COLUMNS FROM ice.ns.t1").await),
        expected
    );

    let (code, state, _) = exec_err(&mut conn, "SHOW CREATE TABLE ice.ns.t1").await;
    assert_eq!((code, state.as_str()), (1235, "42000"));
    let (code, _, _) = exec_err(&mut conn, "SHOW TABLES FROM nope.ns").await;
    assert_eq!(code, 1049);
    let (code, _, _) = exec_err(&mut conn, "DESC ice.ns.missing").await;
    assert_eq!(code, 1210);

    let rows = query_rows(
        &mut conn,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'ice.ns' ORDER BY TABLE_NAME",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![
                "ice.ns".to_owned(),
                "t1".to_owned(),
                "BASE TABLE".to_owned()
            ],
            vec![
                "ice.ns".to_owned(),
                "t2".to_owned(),
                "BASE TABLE".to_owned()
            ],
        ]
    );
    let rows = query_rows(
        &mut conn,
        "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.columns WHERE TABLE_SCHEMA = 'ice.ns' AND TABLE_NAME = 't1' ORDER BY ORDINAL_POSITION",
    )
    .await;
    assert_eq!(expected, rows);
    assert_eq!(
        first_col(
            &mut conn,
            "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'"
        )
        .await,
        vec!["inner_t"]
    );

    // 内部库零回归
    exec_ok(&mut conn, "USE app").await;
    assert_eq!(first_col(&mut conn, "SHOW TABLES").await, vec!["inner_t"]);
    assert_eq!(
        pick(query_rows(&mut conn, "DESC app.inner_t").await)[0][0],
        "id"
    );

    // REST 目录
    let rest_root = dir.0.join("restwh").join("ns").join("rt");
    write_table(&rest_root);
    let metadata_path = rest_root.join("metadata").join("v1.metadata.json");
    let metadata = fs::read_to_string(&metadata_path).unwrap();
    let counter = Arc::new(AtomicUsize::new(0));
    let rest_addr = serve_rest(
        Arc::clone(&counter),
        format!("file://{}", metadata_path.display()),
        metadata,
    )
    .await;
    let rest_wh = dir.0.join("restwh");
    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG icer PROPERTIES ('type'='iceberg_rest', 'uri'='http://{rest_addr}/v1', 'warehouse'='{}')",
            rest_wh.display()
        ),
    )
    .await;
    assert_eq!(
        first_col(&mut conn, "SHOW TABLES FROM icer.ns").await,
        vec!["rt"]
    );
    assert_eq!(
        pick(query_rows(&mut conn, "DESC icer.ns.rt").await),
        expected
    );
    assert_eq!(
        first_col(
            &mut conn,
            "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'icer.ns'"
        )
        .await,
        vec!["rt"]
    );

    // 只提供 credential：CREATE 返回 1235。
    let (code, state, msg) = exec_err(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG credonly PROPERTIES ('type'='iceberg_rest', 'uri'='http://{rest_addr}/v1', 'warehouse'='{}', 'credential'='id:secret')",
            rest_wh.display()
        ),
    )
    .await;
    assert_eq!((code, state.as_str()), (1235, "42000"), "{msg}");
    assert!(msg.contains("credential"), "{msg}");
    assert!(
        !first_col(&mut conn, "SHOW EXTERNAL CATALOGS")
            .await
            .contains(&"credonly".to_owned())
    );

    // 同时提供 token 与 credential：保持既有 1210 拒绝。
    let (code, _, _) = exec_err(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG bothcred PROPERTIES ('type'='iceberg_rest', 'uri'='http://{rest_addr}/v1', 'warehouse'='{}', 'token'='t', 'credential'='c')",
            rest_wh.display()
        ),
    )
    .await;
    assert_eq!(code, 1210);

    drop(conn);
    drop(server);
}

/// 评审意见 1、3：外部目录产生警告时，结果集结束包的 warning count 大于 0，
/// 且 SHOW WARNINGS 的警告码为 1105。
#[tokio::test]
async fn m9_4b_followup_mysql_wire_external_warning_count_in_terminator() {
    let dir = ScratchDir::new("warncount");
    let wh = dir.0.join("wh");
    write_table(&wh.join("ns").join("t1"));
    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ),
    )
    .await;
    exec_ok(&mut conn, "CREATE DATABASE app").await;
    exec_ok(&mut conn, "CREATE TABLE app.inner_t (id BIGINT)").await;

    // 没有警告的结果集：结束包 warning count 为 0。
    let rows = query_rows(
        &mut conn,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'ice.ns'",
    )
    .await;
    assert_eq!(rows, vec![vec!["t1".to_owned()]]);
    assert_eq!(conn.get_warnings(), 0);

    // 让 warehouse 不可列举：外部目录失败降级为警告。
    fs::remove_dir_all(&wh).unwrap();
    let rows = query_rows(
        &mut conn,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'",
    )
    .await;
    assert_eq!(rows, vec![vec!["inner_t".to_owned()]]);
    let warnings = query_rows(&mut conn, "SHOW WARNINGS").await;
    assert!(!warnings.is_empty(), "expected warnings");
    assert!(warnings.iter().all(|r| r[1] == "1105"), "{warnings:?}");
    assert!(
        conn.get_warnings() > 0,
        "SHOW WARNINGS terminator warning count must be > 0"
    );

    // 再次执行产生警告的查询，检查该结果集自身的结束包。
    let _ = query_rows(
        &mut conn,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'",
    )
    .await;
    assert!(
        conn.get_warnings() > 0,
        "result set terminator warning count must be > 0"
    );

    // 预编译语句路径同样回填。
    let stmt = conn
        .prep("SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'")
        .await
        .unwrap();
    let _: Vec<mysql_async::Row> = conn.exec(&stmt, ()).await.unwrap();
    assert!(conn.get_warnings() > 0, "prepared result terminator");

    // 随后的无警告语句清空诊断区，结束包 warning count 回到 0。
    let _ = query_rows(&mut conn, "SELECT 1").await;
    assert_eq!(conn.get_warnings(), 0);

    drop(conn);
    drop(server);
}

// ---- 原始字节客户端：检查 PREPARE / FIELD_LIST / INIT_DB / PING 结束包的警告数 ----

const CLIENT_LONG_PASSWORD: u32 = 1 << 0;
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

async fn raw_read_packet(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await.unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.unwrap();
    payload
}

async fn raw_write_packet(stream: &mut tokio::net::TcpStream, seq: u8, payload: &[u8]) {
    let mut header = (payload.len() as u32).to_le_bytes();
    header[3] = seq;
    stream.write_all(&header).await.unwrap();
    stream.write_all(payload).await.unwrap();
}

async fn raw_login(addr: SocketAddr, deprecate_eof: bool) -> tokio::net::TcpStream {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let _greeting = raw_read_packet(&mut stream).await;
    let mut caps =
        CLIENT_LONG_PASSWORD | CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    if deprecate_eof {
        caps |= CLIENT_DEPRECATE_EOF;
    }
    let mut body = Vec::new();
    body.extend_from_slice(&caps.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0);
    body.extend_from_slice(b"mysql_native_password\0");
    raw_write_packet(&mut stream, 1, &body).await;
    let ok = raw_read_packet(&mut stream).await;
    assert_eq!(ok[0], 0x00, "login: {ok:?}");
    stream
}

async fn raw_command(stream: &mut tokio::net::TcpStream, command: u8, arg: &[u8]) {
    let mut body = vec![command];
    body.extend_from_slice(arg);
    raw_write_packet(stream, 0, &body).await;
}

fn is_classic_eof(p: &[u8]) -> bool {
    p.len() == 5 && p[0] == 0xfe
}

fn is_deprecated_eof_ok(p: &[u8]) -> bool {
    (p.len() == 7 || (p.len() == 8 && p[7] == 0)) && p[0] == 0xfe && p[1] == 0 && p[2] == 0
}

/// 结束包中的 warning count。
fn terminator_warnings(p: &[u8], deprecate_eof: bool) -> u16 {
    if deprecate_eof {
        assert!(is_deprecated_eof_ok(p), "expected end OK, got {p:?}");
        u16::from_le_bytes([p[5], p[6]])
    } else {
        assert!(is_classic_eof(p), "expected EOF, got {p:?}");
        u16::from_le_bytes([p[1], p[2]])
    }
}

/// 读取一个 COM_QUERY 结果集，返回其结束包（非结果集响应返回该 OK / ERR 包）。
async fn raw_query(stream: &mut tokio::net::TcpStream, sql: &str, deprecate_eof: bool) -> Vec<u8> {
    raw_command(stream, 0x03, sql.as_bytes()).await;
    let first = raw_read_packet(stream).await;
    if first[0] == 0x00 || first[0] == 0xff {
        return first;
    }
    let columns = first[0] as usize;
    for _ in 0..columns {
        raw_read_packet(stream).await;
    }
    if !deprecate_eof {
        let eof = raw_read_packet(stream).await;
        assert!(is_classic_eof(&eof), "{eof:?}");
    }
    loop {
        let p = raw_read_packet(stream).await;
        if p[0] == 0xff {
            return p;
        }
        if (!deprecate_eof && is_classic_eof(&p)) || (deprecate_eof && is_deprecated_eof_ok(&p)) {
            return p;
        }
    }
}

/// COM_STMT_PREPARE 响应的全部包。
async fn raw_prepare(
    stream: &mut tokio::net::TcpStream,
    sql: &str,
    deprecate_eof: bool,
) -> Vec<Vec<u8>> {
    raw_command(stream, 0x16, sql.as_bytes()).await;
    let ok = raw_read_packet(stream).await;
    assert_eq!(ok[0], 0x00, "prepare: {ok:?}");
    let columns = u16::from_le_bytes([ok[5], ok[6]]) as usize;
    let params = u16::from_le_bytes([ok[7], ok[8]]) as usize;
    let mut packets = vec![ok];
    for count in [params, columns] {
        if count == 0 {
            continue;
        }
        for _ in 0..count {
            packets.push(raw_read_packet(stream).await);
        }
        if !deprecate_eof {
            packets.push(raw_read_packet(stream).await);
        }
    }
    packets
}

/// COM_FIELD_LIST 响应的全部包。
async fn raw_field_list(
    stream: &mut tokio::net::TcpStream,
    table: &str,
    deprecate_eof: bool,
) -> Vec<Vec<u8>> {
    let mut arg = table.as_bytes().to_vec();
    arg.push(0);
    raw_command(stream, 0x04, &arg).await;
    let mut packets = Vec::new();
    loop {
        let p = raw_read_packet(stream).await;
        let done = p[0] == 0xff
            || (!deprecate_eof && is_classic_eof(&p))
            || (deprecate_eof && is_deprecated_eof_ok(&p));
        packets.push(p);
        if done {
            return packets;
        }
    }
}

/// 评审阻塞项：产生警告的语句之后，同一连接上的 PREPARE、FIELD_LIST、INIT_DB、PING
/// 的结束包不能带上一条语句的警告数。
#[tokio::test(flavor = "multi_thread")]
async fn m9_4b_followup_mysql_wire_warning_count_does_not_leak_to_prepare_and_field_list() {
    let dir = ScratchDir::new("warnleak");
    let wh = dir.0.join("wh");
    write_table(&wh.join("ns").join("t1"));
    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut setup = connect(addr).await;
    exec_ok(
        &mut setup,
        &format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ),
    )
    .await;
    exec_ok(&mut setup, "CREATE DATABASE app").await;
    exec_ok(&mut setup, "CREATE TABLE app.inner_t (id BIGINT)").await;
    drop(setup);
    fs::remove_dir_all(&wh).unwrap();

    let warn_sql = "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'";
    for deprecate_eof in [false, true] {
        let mut s = raw_login(addr, deprecate_eof).await;
        let used = raw_query(&mut s, "USE app", deprecate_eof).await;
        assert_eq!(used[0], 0x00, "{used:?}");
        // 先执行产生警告的查询，其结束包警告数大于 0（保留原有断言）。
        let end = raw_query(&mut s, warn_sql, deprecate_eof).await;
        assert!(
            terminator_warnings(&end, deprecate_eof) > 0,
            "deprecate_eof={deprecate_eof}: warning query terminator {end:?}"
        );

        // 有参数的 PREPARE。
        let packets = raw_prepare(
            &mut s,
            "SELECT id FROM app.inner_t WHERE id = ?",
            deprecate_eof,
        )
        .await;
        assert_eq!(u16::from_le_bytes([packets[0][10], packets[0][11]]), 0);
        if !deprecate_eof {
            let eofs: Vec<_> = packets.iter().filter(|p| is_classic_eof(p)).collect();
            assert_eq!(eofs.len(), 2, "{packets:?}");
            for eof in eofs {
                assert_eq!(
                    terminator_warnings(eof, false),
                    0,
                    "deprecate_eof={deprecate_eof}: PREPARE with params EOF {eof:?}"
                );
            }
        }

        // 再次产生警告，然后无参数的 PREPARE。
        let end = raw_query(&mut s, warn_sql, deprecate_eof).await;
        assert!(terminator_warnings(&end, deprecate_eof) > 0);
        let packets = raw_prepare(&mut s, "SELECT id FROM app.inner_t", deprecate_eof).await;
        if !deprecate_eof {
            let eof = packets.last().unwrap();
            assert_eq!(
                terminator_warnings(eof, false),
                0,
                "PREPARE without params EOF {eof:?}"
            );
        }

        // 再次产生警告，然后 FIELD_LIST。
        let end = raw_query(&mut s, warn_sql, deprecate_eof).await;
        assert!(terminator_warnings(&end, deprecate_eof) > 0);
        let packets = raw_field_list(&mut s, "inner_t", deprecate_eof).await;
        let end = packets.last().unwrap();
        assert_eq!(
            terminator_warnings(end, deprecate_eof),
            0,
            "deprecate_eof={deprecate_eof}: FIELD_LIST terminator {end:?}"
        );

        // 再次产生警告，然后 COM_INIT_DB 与 COM_PING（OK 包自带警告数字段）。
        let end = raw_query(&mut s, warn_sql, deprecate_eof).await;
        assert!(terminator_warnings(&end, deprecate_eof) > 0);
        raw_command(&mut s, 0x02, b"app").await;
        let ok = raw_read_packet(&mut s).await;
        assert_eq!(ok[0], 0x00, "init db: {ok:?}");
        raw_command(&mut s, 0x0e, b"").await;
        let ok = raw_read_packet(&mut s).await;
        assert_eq!(ok[0], 0x00, "ping: {ok:?}");

        // INIT_DB / PING 之后再 PREPARE 与 FIELD_LIST，结束包仍为 0。
        let packets = raw_prepare(
            &mut s,
            "SELECT id FROM app.inner_t WHERE id = ?",
            deprecate_eof,
        )
        .await;
        if !deprecate_eof {
            assert_eq!(terminator_warnings(packets.last().unwrap(), false), 0);
        }
        let packets = raw_field_list(&mut s, "inner_t", deprecate_eof).await;
        assert_eq!(
            terminator_warnings(packets.last().unwrap(), deprecate_eof),
            0
        );

        // 之后的 EXECUTE / 查询仍按本次语句回填：产生警告的查询结束包大于 0。
        let end = raw_query(&mut s, warn_sql, deprecate_eof).await;
        assert!(terminator_warnings(&end, deprecate_eof) > 0);
        // 无警告语句后回到 0。
        let end = raw_query(&mut s, "SELECT 1", deprecate_eof).await;
        assert_eq!(terminator_warnings(&end, deprecate_eof), 0);
    }

    drop(server);
}
