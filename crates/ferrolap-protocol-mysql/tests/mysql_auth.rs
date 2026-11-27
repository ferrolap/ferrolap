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
    // Settings are supplied so mysql_async does not query @@ variables,
    // which COM_QUERY does not serve yet.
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

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    let mut header = (payload.len() as u32).to_le_bytes();
    header[3] = seq;
    stream.write_all(&header).await.unwrap();
    stream.write_all(payload).await.unwrap();
}

/// A handshake response that names `caching_sha2_password` with an empty
/// first response. opensrv's upstream rule switches exactly this case to
/// `mysql_native_password` (MVP §6.2: AuthSwitch by the upstream rule).
fn caching_sha2_handshake(user: &str) -> Vec<u8> {
    let capabilities = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(45);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.push(0);
    body.extend_from_slice(b"caching_sha2_password\0");
    body
}

/// Run the handshake through AuthSwitch and send `switch_response`.
/// Returns the stream and the server's final answer.
async fn login_via_auth_switch(
    server: &MysqlServer,
    user: &str,
    switch_response: &[u8],
) -> (TcpStream, Vec<u8>) {
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (seq, _greeting) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    write_packet(&mut stream, 1, &caching_sha2_handshake(user)).await;
    let (seq, switch) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    assert_eq!(
        switch[0], 0xfe,
        "expected AuthSwitchRequest, got {switch:?}"
    );
    assert!(switch[1..].starts_with(b"mysql_native_password\0"));
    write_packet(&mut stream, 3, switch_response).await;
    let (seq, answer) = read_packet(&mut stream).await;
    assert_eq!(seq, 4);
    (stream, answer)
}

fn err_code(payload: &[u8]) -> (u16, String) {
    assert_eq!(payload[0], 0xff, "expected ERR, got {payload:?}");
    (
        u16::from_le_bytes([payload[1], payload[2]]),
        String::from_utf8(payload[4..9].to_vec()).unwrap(),
    )
}

#[tokio::test]
async fn caching_sha2_client_is_switched_to_native_password() {
    // Implicit root, empty password: the switched response is empty.
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let (stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
    assert_eq!(answer[0], 0x00, "expected OK, got {answer:?}");
    drop(stream);

    // The same flow with a wrong native response is 1045 for known and
    // unknown users alike.
    for user in ["root", "ghost"] {
        let (_stream, answer) = login_via_auth_switch(&server, user, &[0x11; 20]).await;
        assert_eq!(err_code(&answer), (1045, "28000".to_owned()), "{user}");
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn unsupported_session_commands_answer_1047_after_login() {
    let engine = Arc::new(Engine::open());
    let server = start(&engine).await;
    let (mut stream, answer) = login_via_auth_switch(&server, "root", &[]).await;
    assert_eq!(answer[0], 0x00);
    // COM_PROCESS_KILL, COM_CHANGE_USER, COM_RESET_CONNECTION.
    for command in [
        vec![0x0c, 1, 0, 0, 0],
        vec![0x11, b'a', b'p', b'p', 0],
        vec![0x1f],
    ] {
        write_packet(&mut stream, 0, &command).await;
        let (seq, payload) = read_packet(&mut stream).await;
        assert_eq!(seq, 1);
        assert_eq!(
            err_code(&payload),
            (1047, "08S01".to_owned()),
            "{command:?}"
        );
    }
    write_packet(&mut stream, 0, &[0x0e]).await;
    let (_seq, payload) = read_packet(&mut stream).await;
    assert_eq!(payload[0], 0x00, "COM_PING still answers OK");
    server.shutdown().await.unwrap();
}
