//! P5 authentication against the production engine over the wire.
//!
//! Accounts come from `[[auth.users]]` (`SHA1(SHA1(password))`, MVP §6.2).
//! Clients are `mysql_async` 0.37.1 and a raw socket for AuthSwitch and the
//! commands that must answer 1047 once a login can succeed (M5 Q5).

use std::sync::Arc;
use std::time::Duration;

use ferrolap_common::Config;
use ferrolap_protocol::QueryOutput;
use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::Engine;
use futures::StreamExt;
use mysql_async::prelude::Queryable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// `SHA1(SHA1("ferrolap-p5"))`.
const APP_HASH: &str = "*C292B60CEFFB0863C1F1AB21F5D44ABF7C67E375";
const APP_PASSWORD: &str = "ferrolap-p5";

const CLIENT_CONNECT_WITH_DB: u32 = 1 << 3;
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;

fn engine_with_app() -> Arc<Engine> {
    // Lowercase without '*' on purpose: the stored form is case-insensitive.
    let settings = format!(
        "[[auth.users]]\nname = \"root\"\npassword_sha1 = \"{APP_HASH}\"\n[[auth.users]]\nname = \"app\"\npassword_sha1 = \"{}\"\n",
        APP_HASH[1..].to_lowercase()
    );
    Arc::new(Engine::open_with_config(&Config::load_str(&settings).unwrap()).unwrap())
}

async fn start(engine: &Arc<Engine>) -> MysqlServer {
    MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine.clone())
        .await
        .unwrap()
}

fn opts(server: &MysqlServer, user: &str, password: &str) -> mysql_async::OptsBuilder {
    // Settings skip optional @@ variable probes after login.
    mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some(user.to_owned()))
        .pass(Some(password.to_owned()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800))
}

async fn process_users(engine: &Engine) -> Vec<String> {
    let QueryOutput::Rows { mut stream, .. } =
        engine.execute_sql("SHOW PROCESSLIST").await.unwrap()
    else {
        panic!("process list should be a result set");
    };
    let mut users = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let column = batch.column_by_name("User").expect("User column");
        let column = arrow::compute::cast(column, &arrow::datatypes::DataType::Utf8).unwrap();
        let column = column
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        users.extend(column.iter().map(|value| value.unwrap_or("").to_owned()));
    }
    users
}

async fn wait_for_app_rows(engine: &Engine, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let users = process_users(engine).await;
        let app_rows = users.iter().filter(|user| user.as_str() == "app").count();
        if app_rows == expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "process list users {users:?}, expected {expected} app rows"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn expect_access_denied(err: mysql_async::Error, user: &str) {
    match err {
        mysql_async::Error::Server(server_err) => {
            assert_eq!(server_err.code, 1045, "{server_err:?}");
            assert_eq!(server_err.state, "28000");
            assert_eq!(
                server_err.message,
                format!("Access denied for user '{user}' (using password: YES)")
            );
        }
        other => panic!("expected server error, got {other:?}"),
    }
}

#[tokio::test]
async fn correct_password_logs_in_and_shows_in_processlist() {
    let engine = engine_with_app();
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server, "app", APP_PASSWORD))
        .await
        .unwrap();
    conn.ping().await.unwrap();
    // The protocol session is listed under the authenticated user name.
    wait_for_app_rows(&engine, 1).await;
    conn.disconnect().await.unwrap();
    // COM_QUIT closes the session, so its row goes away.
    wait_for_app_rows(&engine, 0).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_password_and_unknown_user_are_both_1045() {
    let engine = engine_with_app();
    let server = start(&engine).await;
    let err = mysql_async::Conn::new(opts(&server, "app", "wrong"))
        .await
        .unwrap_err();
    expect_access_denied(err, "app");
    let err = mysql_async::Conn::new(opts(&server, "ghost", APP_PASSWORD))
        .await
        .unwrap_err();
    expect_access_denied(err, "ghost");
    // The right password for another account does not cross over.
    let err = mysql_async::Conn::new(opts(&server, "root", "wrong"))
        .await
        .unwrap_err();
    expect_access_denied(err, "root");
    let root = mysql_async::Conn::new(opts(&server, "root", APP_PASSWORD))
        .await
        .unwrap();
    root.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn configured_root_with_a_password_rejects_an_empty_one() {
    let engine = engine_with_app();
    let server = start(&engine).await;
    let err = mysql_async::Conn::new(opts(&server, "root", ""))
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(server_err) => {
            assert_eq!(server_err.code, 1045);
            assert_eq!(server_err.state, "28000");
            assert!(server_err.message.contains("using password: NO"));
        }
        other => panic!("expected server error, got {other:?}"),
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn default_engine_implicit_root_accepts_only_an_empty_password() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server, "root", ""))
        .await
        .unwrap();
    conn.ping().await.unwrap();
    conn.disconnect().await.unwrap();
    let err = mysql_async::Conn::new(opts(&server, "root", "x"))
        .await
        .unwrap_err();
    expect_access_denied(err, "root");
    server.shutdown().await.unwrap();
}

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut header = [0u8; 4];
        stream.read_exact(&mut header).await.unwrap();
        let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload).await.unwrap();
        (header[3], payload)
    })
    .await
    .expect("server did not answer within 10s")
}

async fn connect_after_slot_release(
    server: &MysqlServer,
    password: &str,
) -> mysql_async::Result<mysql_async::Conn> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match mysql_async::Conn::new(opts(server, "app", password)).await {
                Err(mysql_async::Error::Server(err)) if err.code == 1040 => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                result => return result,
            }
        }
    })
    .await
    .expect("连接名额未在 10 秒内释放")
}

#[tokio::test]
async fn 握手占用名额且断连和认证失败后释放() {
    let engine = engine_with_app();
    let server = MysqlFrontend::with_connection_limit("8.0.33-ferrolap", 1)
        .unwrap()
        .start("127.0.0.1:0".parse().unwrap(), engine)
        .await
        .unwrap();

    let mut pending = TcpStream::connect(server.local_addr()).await.unwrap();
    let (seq, greeting) = read_packet(&mut pending).await;
    assert_eq!(seq, 0);
    assert_eq!(greeting[0], 10);

    let mut rejected = TcpStream::connect(server.local_addr()).await.unwrap();
    let (seq, payload) = read_packet(&mut rejected).await;
    assert_eq!(seq, 0);
    assert_eq!(err_code(&payload), (1040, "08004".to_owned()));
    assert_eq!(payload[3], b'#');
    assert_eq!(&payload[9..], b"Too many connections");
    let bytes_read = tokio::time::timeout(Duration::from_secs(10), rejected.read(&mut [0]))
        .await
        .expect("服务端未在 10 秒内关闭超限连接")
        .unwrap();
    assert_eq!(bytes_read, 0);

    drop(pending);
    let err = connect_after_slot_release(&server, "wrong")
        .await
        .unwrap_err();
    expect_access_denied(err, "app");
    let mut conn = connect_after_slot_release(&server, APP_PASSWORD)
        .await
        .unwrap();
    conn.ping().await.unwrap();
    conn.disconnect().await.unwrap();
    let conn = connect_after_slot_release(&server, APP_PASSWORD)
        .await
        .unwrap();
    conn.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    let mut header = (payload.len() as u32).to_le_bytes();
    header[3] = seq;
    stream.write_all(&header).await.unwrap();
    stream.write_all(payload).await.unwrap();
}

/// 声明 `caching_sha2_password` 的握手应答，`first` 为第一个认证应答。
/// MVP §6.2（2026-11-27 P5 定案）：插件名不是 `mysql_native_password` 就切换，
/// 与 `first` 是否为空无关，并且丢弃 `first`。
fn caching_sha2_handshake(user: &str, first: &[u8]) -> Vec<u8> {
    handshake_response(user, first, b"caching_sha2_password", None)
}

fn handshake_response(user: &str, answer: &[u8], plugin: &[u8], database: Option<&str>) -> Vec<u8> {
    let mut capabilities = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    if database.is_some() {
        capabilities |= CLIENT_CONNECT_WITH_DB;
    }
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(45);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.push(u8::try_from(answer.len()).unwrap());
    body.extend_from_slice(answer);
    if let Some(database) = database {
        body.extend_from_slice(database.as_bytes());
        body.push(0);
    }
    body.extend_from_slice(plugin);
    body.push(0);
    body
}

const UPSTREAM_FIXED_SALT: &[u8] = b";X,po_k}>o6^Wz!/kM}N";

/// 从 Protocol 10 问候包取出 20 字节 scramble。
fn greeting_salt(payload: &[u8]) -> [u8; 20] {
    assert_eq!(payload[0], 10);
    let version_end = 1 + payload[1..].iter().position(|byte| *byte == 0).unwrap();
    let part1 = version_end + 1 + 4;
    let mut salt = [0u8; 20];
    salt[..8].copy_from_slice(&payload[part1..part1 + 8]);
    // filler(1) caps(2) charset(1) status(2) caps(2) auth_len(1) reserved(10)
    let part2 = part1 + 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10;
    salt[8..].copy_from_slice(&payload[part2..part2 + 12]);
    salt
}

/// 发送 caching_sha2 握手，确认 AuthSwitchRequest 带本连接问候包里的 salt，
/// 再以 `answer(salt)` 作切换后的应答。返回流和服务器最终包。
async fn login_via_auth_switch_with(
    server: &MysqlServer,
    user: &str,
    first: &[u8],
    answer: impl FnOnce(&[u8; 20]) -> Vec<u8>,
) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (seq, greeting) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    let salt = greeting_salt(&greeting);
    write_packet(&mut stream, 1, &caching_sha2_handshake(user, first)).await;
    let (seq, switch) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    assert_eq!(
        switch[0], 0xfe,
        "expected AuthSwitchRequest, got {switch:?}"
    );
    let name = b"mysql_native_password\0";
    assert!(switch[1..].starts_with(name));
    let switch_salt = &switch[1 + name.len()..1 + name.len() + 20];
    assert_eq!(
        switch_salt,
        salt.as_slice(),
        "AuthSwitchRequest must carry this connection's salt"
    );
    assert_ne!(switch_salt, UPSTREAM_FIXED_SALT);
    write_packet(&mut stream, 3, &answer(&salt)).await;
    let (seq, reply) = read_packet(&mut stream).await;
    assert_eq!(seq, 4);
    (stream, reply)
}

async fn login_via_auth_switch(
    server: &MysqlServer,
    user: &str,
    switch_response: &[u8],
) -> (TcpStream, Vec<u8>) {
    let response = switch_response.to_vec();
    login_via_auth_switch_with(server, user, &[], move |_| response).await
}

/// 客户端侧 `mysql_native_password`：
/// `SHA1(password) XOR SHA1(salt || SHA1(SHA1(password)))`。
fn native_answer(password: &str, salt: &[u8; 20]) -> Vec<u8> {
    let stage1 = test_sha1(password.as_bytes());
    let stage2 = test_sha1(&stage1);
    let mut input = salt.to_vec();
    input.extend_from_slice(&stage2);
    let mask = test_sha1(&input);
    stage1.iter().zip(mask.iter()).map(|(a, b)| a ^ b).collect()
}

/// 测试用 SHA-1，避免为本客户端应答再引入哈希依赖。
fn test_sha1(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&((data.len() as u64) * 8).to_be_bytes());
    for block in message.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for (index, word) in block.as_chunks::<4>().0.iter().enumerate() {
            w[index] = u32::from_be_bytes(*word);
        }
        for index in 16..80 {
            w[index] = (w[index - 3] ^ w[index - 8] ^ w[index - 14] ^ w[index - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (index, word) in w.iter().enumerate() {
            let (f, k) = match index {
                0..=19 => ((b & c) | (!b & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        for (slot, value) in h.iter_mut().zip([a, b, c, d, e]) {
            *slot = slot.wrapping_add(value);
        }
    }
    let mut out = [0u8; 20];
    for (index, word) in h.iter().enumerate() {
        out[index * 4..index * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn err_code(payload: &[u8]) -> (u16, String) {
    assert_eq!(payload[0], 0xff, "expected ERR, got {payload:?}");
    (
        u16::from_le_bytes([payload[1], payload[2]]),
        String::from_utf8(payload[4..9].to_vec()).unwrap(),
    )
}

#[test]
fn test_sha1_matches_the_mysql_password_vector() {
    let hex: String = test_sha1(&test_sha1(b"password"))
        .iter()
        .map(|byte| format!("{byte:02X}"))
        .collect();
    assert_eq!(hex, "2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19");
}

#[tokio::test]
async fn caching_sha2_client_is_switched_to_native_password() {
    // 隐式 root、空密码：切换后的应答为空。
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let (stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
    assert_eq!(answer[0], 0x00, "expected OK, got {answer:?}");
    drop(stream);

    // 切换后给错误的 native 应答，已知和未知用户都是 1045。
    for user in ["root", "ghost"] {
        let (_stream, answer) = login_via_auth_switch(&server, user, &[0x11; 20]).await;
        assert_eq!(err_code(&answer), (1045, "28000".to_owned()), "{user}");
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn non_empty_caching_sha2_answer_is_switched_and_native_answer_logs_in() {
    let engine = engine_with_app();
    let server = start(&engine).await;
    // 模拟 MySQL 8.x 首包：caching_sha2_password 带 32 字节非空应答。
    let first = [0x5a; 32];
    let (stream, reply) = login_via_auth_switch_with(&server, "app", &first, |salt| {
        native_answer(APP_PASSWORD, salt)
    })
    .await;
    assert_eq!(reply[0], 0x00, "expected OK, got {reply:?}");
    wait_for_app_rows(&engine, 1).await;
    drop(stream);
    wait_for_app_rows(&engine, 0).await;

    // 切换后给错误的 native 应答是 1045；首包内容不会被拿去校验。
    for user in ["app", "ghost"] {
        let (_stream, reply) =
            login_via_auth_switch_with(&server, user, &first, |salt| native_answer("wrong", salt))
                .await;
        assert_eq!(err_code(&reply), (1045, "28000".to_owned()), "{user}");
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 登录后未支持的命令返回_1047_且连接仍可用() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let (mut stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
    assert_eq!(answer[0], 0x00);

    for (name, command) in [
        // COM_STMT_PREPARE 已接线，见「驱动预处理可准备并执行」。
        // 用户名 NUL、认证应答长度 0、空库名 NUL、两字节 collation 45、插件名 NUL。
        (
            "COM_CHANGE_USER",
            &b"\x11app\0\x00\0\x2d\x00mysql_native_password\0"[..],
        ),
        ("COM_RESET_CONNECTION", &b"\x1f"[..]),
        (
            "未知编号的 COM_STMT_EXECUTE",
            &b"\x17\x01\0\0\0\0\x01\0\0\0"[..],
        ),
        ("COM_STMT_SEND_LONG_DATA", &b"\x18\x01\0\0\0\0\0data"[..]),
        ("COM_STMT_RESET", &b"\x1a\x01\0\0\0"[..]),
    ] {
        write_packet(&mut stream, 0, command).await;
        let (seq, payload) = read_packet(&mut stream).await;
        assert_eq!(seq, 1, "{name}");
        assert_eq!(err_code(&payload), (1047, "08S01".to_owned()), "{name}");
        assert_eq!(payload[3], b'#', "{name}");
        assert_eq!(&payload[9..], b"Unknown command", "{name}");

        write_packet(&mut stream, 0, &[0x0e]).await;
        let (seq, payload) = read_packet(&mut stream).await;
        assert_eq!(seq, 1, "{name} 之后的 COM_PING");
        assert_eq!(payload[0], 0x00, "{name} 之后的 COM_PING 应返回 OK");
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 驱动预处理可准备并执行() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let mut conn = mysql_async::Conn::new(opts(&server, "root", ""))
        .await
        .unwrap();
    let stmt = conn.prep("SELECT 1 AS one").await.unwrap();
    assert_eq!(stmt.columns().len(), 1);
    assert_eq!(stmt.columns()[0].name_str(), "one");
    assert_eq!(
        stmt.columns()[0].column_type(),
        mysql_async::consts::ColumnType::MYSQL_TYPE_LONGLONG
    );
    assert_eq!(stmt.num_params(), 0);
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, ()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 1);

    let stmt = conn.prep("SELECT ? AS v").await.unwrap();
    assert_eq!(stmt.columns().len(), 1);
    assert_eq!(stmt.columns()[0].name_str(), "v");
    assert_eq!(stmt.num_params(), 1);
    assert_eq!(stmt.params().len(), 1);
    // 参数列仍是 VAR_STRING 占位。
    assert_eq!(
        stmt.params()[0].column_type(),
        mysql_async::consts::ColumnType::MYSQL_TYPE_VAR_STRING
    );
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (7i64,)).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 7);

    // 连接在预处理之后仍可用。
    let ping: Vec<mysql_async::Row> = conn.query("SELECT 2").await.unwrap();
    assert_eq!(ping[0].get::<i64, _>(0).unwrap(), 2);

    let _ = conn.close(stmt).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 预处理结果列与执行结果列一致() {
    let engine = Arc::new(Engine::open());
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    engine
        .execute_sql(
            "CREATE TABLE Shop.t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute_sql("INSERT INTO Shop.t VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();

    let server = start(&engine).await;
    let mut conn =
        mysql_async::Conn::new(opts(&server, "root", "").db_name(Some("Shop".to_owned())))
            .await
            .unwrap();

    // 无参数 SELECT：PREPARE 应带回结果列定义。
    let stmt = conn.prep("SELECT k, v FROM t ORDER BY k").await.unwrap();
    assert_eq!(stmt.num_params(), 0);
    assert_eq!(stmt.columns().len(), 2);
    assert_eq!(stmt.columns()[0].name_str(), "k");
    assert_eq!(
        stmt.columns()[0].column_type(),
        mysql_async::consts::ColumnType::MYSQL_TYPE_LONG
    );
    assert_eq!(stmt.columns()[1].name_str(), "v");
    assert_eq!(
        stmt.columns()[1].column_type(),
        mysql_async::consts::ColumnType::MYSQL_TYPE_VAR_STRING
    );
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, ()).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<i32, _>(0).unwrap(), 1);
    assert_eq!(rows[0].get::<String, _>(1).unwrap(), "a");
    assert_eq!(rows[1].get::<i32, _>(0).unwrap(), 2);
    assert_eq!(rows[1].get::<String, _>(1).unwrap(), "b");

    // 有参数 SELECT：结果列仍在 PREPARE 响应中；参数列保持 VAR_STRING 占位。
    let stmt = conn
        .prep("SELECT v FROM t WHERE k = ? ORDER BY k")
        .await
        .unwrap();
    assert_eq!(stmt.num_params(), 1);
    assert_eq!(stmt.params().len(), 1);
    assert_eq!(
        stmt.params()[0].column_type(),
        mysql_async::consts::ColumnType::MYSQL_TYPE_VAR_STRING
    );
    assert_eq!(stmt.columns().len(), 1);
    assert_eq!(stmt.columns()[0].name_str(), "v");
    assert_eq!(
        stmt.columns()[0].column_type(),
        mysql_async::consts::ColumnType::MYSQL_TYPE_VAR_STRING
    );
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (2i64,)).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<String, _>(0).unwrap(), "b");

    server.shutdown().await.unwrap();
}

async fn 原生密码登录(server: &MysqlServer, database: Option<&str>) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (seq, greeting) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    let salt = greeting_salt(&greeting);
    assert!(
        salt.iter()
            .all(|byte| (1..=127).contains(byte) && *byte != b'$')
    );
    let answer = native_answer(APP_PASSWORD, &salt);
    let response = handshake_response("app", &answer, b"mysql_native_password", database);
    write_packet(&mut stream, 1, &response).await;
    let (seq, reply) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    (stream, reply)
}

async fn 应用连接当前库(observer: &mut mysql_async::Conn) -> Option<String> {
    let rows: Vec<mysql_async::Row> = observer.query("SHOW PROCESSLIST").await.unwrap();
    let app = rows
        .iter()
        .find(|row| row.get::<String, _>("User").as_deref() == Some("app"))
        .expect("进程列表应包含 app 连接");
    app.get("db").unwrap()
}

#[tokio::test]
async fn 问候扰码直接认证且选库命令更新会话() {
    let engine = engine_with_app();
    let server = start(&engine).await;
    let mut observer = mysql_async::Conn::new(opts(&server, "root", APP_PASSWORD))
        .await
        .unwrap();
    observer
        .query_drop("CREATE DATABASE `Probe Db`")
        .await
        .unwrap();

    let (mut stream, reply) = 原生密码登录(&server, None).await;
    // 首个响应即 OK，说明客户端使用问候包扰码直接通过认证。
    assert_eq!(reply[0], 0x00);
    assert_eq!(应用连接当前库(&mut observer).await, None);

    // mysql_async 0.37.1 无公开的 select_db，以原始命令包覆盖此路径。
    write_packet(&mut stream, 0, b"\x02Probe Db").await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0x00);
    assert_eq!(
        应用连接当前库(&mut observer).await.as_deref(),
        Some("Probe Db")
    );

    write_packet(&mut stream, 0, b"\x02probe db").await;
    assert_eq!(
        err_code(&read_packet(&mut stream).await.1),
        (1049, "42000".to_owned())
    );
    assert_eq!(
        应用连接当前库(&mut observer).await.as_deref(),
        Some("Probe Db")
    );
    write_packet(&mut stream, 0, b"\x0e").await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0x00);

    write_packet(&mut stream, 0, b"\x03SELECT DATABASE()").await;
    assert_eq!(read_packet(&mut stream).await.1, [1]);
    let _column = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    assert_eq!(read_packet(&mut stream).await.1, b"\x08Probe Db");
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 握手选库成功且未知库回包后断开() {
    let engine = engine_with_app();
    engine.execute_sql("CREATE DATABASE Probe").await.unwrap();
    let server = start(&engine).await;
    let options = opts(&server, "app", APP_PASSWORD);
    let mut conn = mysql_async::Conn::new(options.clone().db_name(Some("Probe")))
        .await
        .unwrap();
    let database: Option<String> = conn.query_first("SELECT DATABASE()").await.unwrap();
    assert_eq!(database.as_deref(), Some("Probe"));
    conn.query_drop("CREATE TABLE t (id BIGINT)").await.unwrap();
    let tables: Vec<String> = conn.query("SHOW TABLES").await.unwrap();
    assert_eq!(tables, ["t"]);
    conn.disconnect().await.unwrap();

    let error = mysql_async::Conn::new(options.db_name(Some("missing")))
        .await
        .unwrap_err();
    let mysql_async::Error::Server(error) = error else {
        panic!("预期收到服务端错误，实际收到 {error:?}");
    };
    assert_eq!((error.code, error.state.as_str()), (1049, "42000"));

    let (mut stream, reply) = 原生密码登录(&server, Some("missing")).await;
    assert_eq!(err_code(&reply), (1049, "42000".to_owned()));
    let bytes_read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut [0]))
        .await
        .expect("握手选库失败后应关闭连接")
        .unwrap();
    assert_eq!(bytes_read, 0);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 预处理参数类型按裁定绑定() {
    let engine = Arc::new(Engine::open());
    engine.execute_sql("CREATE DATABASE typedb").await.unwrap();
    engine
        .execute_sql(
            "CREATE TABLE typedb.typed (
                id INT,
                b BOOLEAN,
                i BIGINT,
                f DOUBLE,
                d DECIMAL(10,2),
                dt DATE,
                ts DATETIME,
                s VARCHAR(64),
                vb VARBINARY,
                j JSON
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute_sql(
            "INSERT INTO typedb.typed VALUES (
                1, true, 42, 3.5, 12.34, '2024-01-15', '2024-01-15 12:30:45',
                'hello', X'00FF', '{\"a\":1}'
            )",
        )
        .await
        .unwrap();

    let server = start(&engine).await;
    let mut conn =
        mysql_async::Conn::new(opts(&server, "root", "").db_name(Some("typedb".to_owned())))
            .await
            .unwrap();

    // 布尔：TINY 1/0 与 BOOLEAN 列比较成功。
    let stmt = conn.prep("SELECT id FROM typed WHERE b = ?").await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (true,)).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i32, _>(0).unwrap(), 1);
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (false,)).await.unwrap();
    assert!(rows.is_empty());

    // SELECT ? 的 TINY/整数保持 Int64，不当成布尔。
    let stmt = conn.prep("SELECT ? AS v").await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (1i8,)).await.unwrap();
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 1);

    // 原生 DOUBLE。
    let stmt = conn.prep("SELECT id FROM typed WHERE f = ?").await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (3.5f64,)).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i32, _>(0).unwrap(), 1);

    // DECIMAL：字符串路径继续成功。
    let stmt = conn.prep("SELECT id FROM typed WHERE d = ?").await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, ("12.34",)).await.unwrap();
    assert_eq!(rows.len(), 1);

    // Go 风格：日期 / 日期时间以字符串发出。
    let stmt = conn
        .prep("SELECT id FROM typed WHERE dt = ?")
        .await
        .unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, ("2024-01-15",)).await.unwrap();
    assert_eq!(rows.len(), 1);
    let stmt = conn
        .prep("SELECT id FROM typed WHERE ts = ?")
        .await
        .unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, ("2024-01-15 12:30:45",)).await.unwrap();
    assert_eq!(rows.len(), 1);

    // 非 UTF-8 二进制与 VARBINARY 比较。
    let stmt = conn
        .prep("SELECT id FROM typed WHERE vb = ?")
        .await
        .unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (vec![0u8, 0xff],)).await.unwrap();
    assert_eq!(rows.len(), 1);
    // 结果解码：VARBINARY 原样返回。
    let stmt = conn
        .prep("SELECT vb FROM typed WHERE id = ?")
        .await
        .unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (1i64,)).await.unwrap();
    assert_eq!(rows[0].get::<Vec<u8>, _>(0).unwrap(), vec![0u8, 0xff]);

    // JSON 参数绑定（UTF-8 文本）与 JSON 二进制结果解码。
    let stmt = conn.prep("SELECT id FROM typed WHERE j = ?").await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (r#"{"a":1}"#,)).await.unwrap();
    assert_eq!(rows.len(), 1);
    let stmt = conn.prep("SELECT j FROM typed WHERE id = ?").await.unwrap();
    let rows: Vec<mysql_async::Row> = conn.exec(&stmt, (1i64,)).await.unwrap();
    let json = rows[0].get::<String, _>(0).unwrap();
    assert!(json.contains("\"a\""), "{json}");

    // 连接在上述预处理后仍可用。
    let ping: Vec<mysql_async::Row> = conn.query("SELECT 1").await.unwrap();
    assert_eq!(ping[0].get::<i64, _>(0).unwrap(), 1);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 预处理原生日期时间与省略类型表的空参数() {
    let engine = Arc::new(Engine::open());
    engine.execute_sql("CREATE DATABASE typedb2").await.unwrap();
    engine
        .execute_sql(
            "CREATE TABLE typedb2.typed (
                id INT,
                dt DATE,
                ts DATETIME
            ) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute_sql(
            "INSERT INTO typedb2.typed VALUES (1, '2024-01-15', '2024-01-15 12:30:45.123456')",
        )
        .await
        .unwrap();

    let server = start(&engine).await;

    // 先在新连接上重放 Connector/J 8.4.0 抓包，语句 id 为 1。
    {
        let (mut stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
        assert_eq!(answer[0], 0x00);
        write_packet(&mut stream, 0, b"\x02typedb2").await;
        assert_eq!(read_packet(&mut stream).await.1[0], 0x00);

        write_packet(&mut stream, 0, b"\x16SELECT id FROM typed WHERE id = ?").await;
        let (_seq, prepare_ok) = read_packet(&mut stream).await;
        assert_eq!(prepare_ok[0], 0x00);
        let stmt_id = u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap());
        assert_eq!(stmt_id, 1);
        let num_columns = u16::from_le_bytes(prepare_ok[5..7].try_into().unwrap());
        let _ = read_packet(&mut stream).await;
        assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
        for _ in 0..num_columns {
            let _ = read_packet(&mut stream).await;
        }
        assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

        // 抓包原文 170100000000010000000100
        write_packet(
            &mut stream,
            0,
            &[
                0x17, 0x01, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00,
            ],
        )
        .await;
        let (_seq, col_count) = read_packet(&mut stream).await;
        assert_ne!(
            col_count[0], 0xff,
            "省略类型表的全 NULL EXECUTE 不应再 panic/报错: {:?}",
            col_count
        );
        let _ = read_packet(&mut stream).await;
        assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
        assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

        write_packet(&mut stream, 0, &[0x0e]).await;
        assert_eq!(read_packet(&mut stream).await.1[0], 0x00);
    }

    // 再测原生 DATE / TIMESTAMP。
    let (mut stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
    assert_eq!(answer[0], 0x00);
    write_packet(&mut stream, 0, b"\x02typedb2").await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0x00);

    write_packet(&mut stream, 0, b"\x16SELECT id FROM typed WHERE dt = ?").await;
    let (_seq, prepare_ok) = read_packet(&mut stream).await;
    assert_eq!(prepare_ok[0], 0x00, "PREPARE 应成功");
    let stmt_id = u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap());
    let num_columns = u16::from_le_bytes(prepare_ok[5..7].try_into().unwrap());
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    for _ in 0..num_columns {
        let _ = read_packet(&mut stream).await;
    }
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    let mut execute = Vec::new();
    execute.push(0x17);
    execute.extend_from_slice(&stmt_id.to_le_bytes());
    execute.push(0x00);
    execute.extend_from_slice(&1u32.to_le_bytes());
    execute.push(0x00);
    execute.push(0x01);
    execute.push(0x0a);
    execute.push(0x00);
    execute.push(4);
    execute.extend_from_slice(&2024u16.to_le_bytes());
    execute.push(1);
    execute.push(15);
    write_packet(&mut stream, 0, &execute).await;
    let (_seq, col_count) = read_packet(&mut stream).await;
    assert_ne!(col_count[0], 0xff, "DATE 参数不应报错: {:?}", col_count);
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    let (_seq, row) = read_packet(&mut stream).await;
    assert_ne!(row[0], 0xfe, "应有一行");
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    let mut close = vec![0x19];
    close.extend_from_slice(&stmt_id.to_le_bytes());
    write_packet(&mut stream, 0, &close).await;

    write_packet(&mut stream, 0, b"\x16SELECT id FROM typed WHERE ts = ?").await;
    let (_seq, prepare_ok) = read_packet(&mut stream).await;
    assert_eq!(prepare_ok[0], 0x00);
    let stmt_id = u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap());
    let num_columns = u16::from_le_bytes(prepare_ok[5..7].try_into().unwrap());
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    for _ in 0..num_columns {
        let _ = read_packet(&mut stream).await;
    }
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    let mut execute = Vec::new();
    execute.push(0x17);
    execute.extend_from_slice(&stmt_id.to_le_bytes());
    execute.push(0x00);
    execute.extend_from_slice(&1u32.to_le_bytes());
    execute.push(0x00);
    execute.push(0x01);
    execute.push(0x07);
    execute.push(0x00);
    execute.push(11);
    execute.extend_from_slice(&2024u16.to_le_bytes());
    execute.extend_from_slice(&[1, 15, 12, 30, 45]);
    execute.extend_from_slice(&123_456u32.to_le_bytes());
    write_packet(&mut stream, 0, &execute).await;
    let (_seq, col_count) = read_packet(&mut stream).await;
    assert_ne!(
        col_count[0], 0xff,
        "TIMESTAMP 参数不应报错: {:?}",
        col_count
    );
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    let (_seq, row) = read_packet(&mut stream).await;
    assert_ne!(row[0], 0xfe);
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    write_packet(&mut stream, 0, &[0x0e]).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0x00);

    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 预处理先绑定类型后省略类型表仍按原类型解码() {
    let engine = Arc::new(Engine::open());
    engine.execute_sql("CREATE DATABASE typedb3").await.unwrap();
    engine
        .execute_sql(
            "CREATE TABLE typedb3.typed (id INT) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute_sql("INSERT INTO typedb3.typed VALUES (1), (7)")
        .await
        .unwrap();

    let server = start(&engine).await;
    let (mut stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
    assert_eq!(answer[0], 0x00);
    write_packet(&mut stream, 0, b"\x02typedb3").await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0x00);

    write_packet(&mut stream, 0, b"\x16SELECT id FROM typed WHERE id = ?").await;
    let (_seq, prepare_ok) = read_packet(&mut stream).await;
    assert_eq!(prepare_ok[0], 0x00);
    let stmt_id = u32::from_le_bytes(prepare_ok[1..5].try_into().unwrap());
    let num_columns = u16::from_le_bytes(prepare_ok[5..7].try_into().unwrap());
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    for _ in 0..num_columns {
        let _ = read_packet(&mut stream).await;
    }
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    // 1) 客户端绑定 LONGLONG，值 7。
    let mut execute = Vec::new();
    execute.push(0x17);
    execute.extend_from_slice(&stmt_id.to_le_bytes());
    execute.push(0x00);
    execute.extend_from_slice(&1u32.to_le_bytes());
    execute.push(0x00);
    execute.push(0x01);
    execute.push(0x08);
    execute.push(0x00);
    execute.extend_from_slice(&7i64.to_le_bytes());
    write_packet(&mut stream, 0, &execute).await;
    let (_seq, col_count) = read_packet(&mut stream).await;
    assert_ne!(col_count[0], 0xff, "首次绑定应成功: {:?}", col_count);
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    let (_seq, row) = read_packet(&mut stream).await;
    assert_ne!(row[0], 0xfe, "应匹配 id=7");
    // 二进制行：0x00 + null bitmap + INT(4)。
    assert!(row.len() >= 6, "row={row:?}");
    assert_eq!(i32::from_le_bytes(row[2..6].try_into().unwrap()), 7);
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    // 2) 全 NULL 且省略类型表：保持原包；id = NULL 空行。
    let mut all_null = Vec::new();
    all_null.push(0x17);
    all_null.extend_from_slice(&stmt_id.to_le_bytes());
    all_null.push(0x00);
    all_null.extend_from_slice(&1u32.to_le_bytes());
    all_null.push(0x01);
    all_null.push(0x00);
    write_packet(&mut stream, 0, &all_null).await;
    let (_seq, col_count) = read_packet(&mut stream).await;
    assert_ne!(
        col_count[0], 0xff,
        "全 NULL 省略类型表应成功: {:?}",
        col_count
    );
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    // 3) 再省略类型表并绑定非 NULL 值 1：应按先前 LONGLONG 解码，返回 id=1。
    let mut again = Vec::new();
    again.push(0x17);
    again.extend_from_slice(&stmt_id.to_le_bytes());
    again.push(0x00);
    again.extend_from_slice(&1u32.to_le_bytes());
    again.push(0x00);
    again.push(0x00);
    again.extend_from_slice(&1i64.to_le_bytes());
    write_packet(&mut stream, 0, &again).await;
    let (_seq, col_count) = read_packet(&mut stream).await;
    assert_ne!(
        col_count[0], 0xff,
        "省略类型表的非 NULL 应成功: {:?}",
        col_count
    );
    let _ = read_packet(&mut stream).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);
    let (_seq, row) = read_packet(&mut stream).await;
    assert_ne!(row[0], 0xfe, "应返回匹配行，row={row:?}");
    assert!(row.len() >= 6, "row={row:?}");
    assert_eq!(
        i32::from_le_bytes(row[2..6].try_into().unwrap()),
        1,
        "第三步应按先前类型解出参数 1，row={row:?}"
    );
    assert_eq!(read_packet(&mut stream).await.1[0], 0xfe);

    write_packet(&mut stream, 0, &[0x0e]).await;
    assert_eq!(read_packet(&mut stream).await.1[0], 0x00);
    server.shutdown().await.unwrap();
}
