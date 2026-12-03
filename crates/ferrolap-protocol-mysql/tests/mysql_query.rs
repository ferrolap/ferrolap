//! P6：`COM_QUERY` 单条与多语句，以及未声明 `CLIENT_MULTI_STATEMENTS` 时的拒绝。

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_common::Error;
use ferrolap_protocol::{
    Credential, PreparedInfo, Principal, QueryBackend, QueryOutput, ScalarParam, SessionHandle,
    SessionOptions, StmtId,
};
use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::Engine;
use mysql_async::Row;
use mysql_async::prelude::{FromRow, Queryable};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;

async fn start_engine() -> (MysqlServer, Arc<Engine>) {
    let engine = Arc::new(Engine::open());
    let server = MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine.clone())
        .await
        .unwrap();
    (server, engine)
}

fn opts(server: &MysqlServer) -> mysql_async::OptsBuilder {
    mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some("root".to_owned()))
        .pass(Some("".to_owned()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800))
}

async fn collect_sets(
    conn: &mut mysql_async::Conn,
    sql: &str,
) -> Result<Vec<Vec<Row>>, mysql_async::Error> {
    let mut result = conn.query_iter(sql).await?;
    let mut sets = Vec::new();
    loop {
        sets.push(result.collect::<Row>().await?);
        if result.is_empty() {
            // 中途失败时 ERR 可能已被读入 pending error，而 is_empty 已经为真。
            // 再 collect 一次才能把该错误交给调用方。
            result.collect::<Row>().await?;
            break;
        }
    }
    Ok(sets)
}

fn first_i64(row: &Row) -> i64 {
    let (value,): (i64,) = FromRow::from_row(row.clone());
    value
}

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await.unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.unwrap();
    (header[3], payload)
}

async fn write_packet(stream: &mut TcpStream, seq: u8, payload: &[u8]) {
    let mut header = (payload.len() as u32).to_le_bytes();
    header[3] = seq;
    stream.write_all(&header).await.unwrap();
    stream.write_all(payload).await.unwrap();
}

fn empty_root_handshake(capabilities: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0); // empty mysql_native_password response
    body.extend_from_slice(b"mysql_native_password\0");
    body
}

async fn raw_login(addr: SocketAddr, capabilities: u32) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let (seq, _greeting) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    write_packet(&mut stream, 1, &empty_root_handshake(capabilities)).await;
    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    assert_eq!(
        payload[0], 0x00,
        "expected OK after empty-password login, got {payload:?}"
    );
    stream
}

async fn com_query(stream: &mut TcpStream, sql: &str) -> Vec<u8> {
    let mut body = vec![0x03];
    body.extend_from_slice(sql.as_bytes());
    write_packet(stream, 0, &body).await;
    let (_seq, payload) = read_packet(stream).await;
    payload
}

fn errno_and_sqlstate(payload: &[u8]) -> (u16, String) {
    assert_eq!(payload[0], 0xff, "expected ERR, got {payload:?}");
    let code = u16::from_le_bytes([payload[1], payload[2]]);
    assert_eq!(payload[3], b'#');
    let state = String::from_utf8(payload[4..9].to_vec()).unwrap();
    (code, state)
}

struct RecordingBackend {
    executed: Mutex<Vec<String>>,
    closes: AtomicUsize,
    /// 执行含 `wait_me` 的语句时先通知 `entered`，再等 `release`。
    entered: Notify,
    release: Notify,
}

impl RecordingBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            executed: Mutex::new(Vec::new()),
            closes: AtomicUsize::new(0),
            entered: Notify::new(),
            release: Notify::new(),
        })
    }

    async fn wait_for_closes(&self, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.closes.load(Ordering::SeqCst) < expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("close_session was not called in time");
        assert_eq!(self.closes.load(Ordering::SeqCst), expected);
    }
}

async fn start_recording(backend: &Arc<RecordingBackend>) -> MysqlServer {
    MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap()
}

#[async_trait]
impl QueryBackend for RecordingBackend {
    async fn authenticate(&self, cred: &Credential) -> ferrolap_common::Result<Principal> {
        Ok(Principal {
            user: cred.user.clone(),
        })
    }

    async fn open_session(
        &self,
        _who: Principal,
        _opts: SessionOptions,
    ) -> ferrolap_common::Result<SessionHandle> {
        Ok(SessionHandle { id: 1 })
    }

    async fn select_database(
        &self,
        _session: &SessionHandle,
        _name: &str,
    ) -> ferrolap_common::Result<()> {
        Err(ferrolap_common::Error::unsupported(
            "database selection is not implemented by this backend",
        ))
    }

    async fn execute(
        &self,
        _session: &SessionHandle,
        sql: &str,
    ) -> ferrolap_common::Result<QueryOutput> {
        self.executed.lock().unwrap().push(sql.to_owned());
        if sql.contains("wait_me") {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if sql.contains("fail_me") {
            return Err(Error::parse("intentional failure"));
        }
        Ok(QueryOutput::Affected {
            rows: 0,
            last_insert_id: None,
            warnings: 0,
        })
    }

    async fn prepare(
        &self,
        _session: &SessionHandle,
        _sql: &str,
    ) -> ferrolap_common::Result<PreparedInfo> {
        Err(Error::unsupported("not used"))
    }

    async fn execute_prepared(
        &self,
        _session: &SessionHandle,
        _id: StmtId,
        _params: Vec<ScalarParam>,
    ) -> ferrolap_common::Result<QueryOutput> {
        Err(Error::unsupported("not used"))
    }

    async fn close_session(&self, _session: SessionHandle) {
        self.closes.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn mysql_async_runs_a_single_statement_and_a_trailing_semicolon() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let rows: Vec<Row> = conn.query("SELECT 1").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(first_i64(&rows[0]), 1);

    let mut result = conn.query_iter("SELECT 2;").await.unwrap();
    let rows: Vec<Row> = result.collect().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(first_i64(&rows[0]), 2);
    assert!(
        result.is_empty(),
        "trailing semicolon is still one statement"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mysql_async_returns_multiple_result_sets_in_order() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let sets = collect_sets(&mut conn, "SELECT 1; SELECT 2").await.unwrap();
    assert_eq!(sets.len(), 2);
    assert_eq!(first_i64(&sets[0][0]), 1);
    assert_eq!(first_i64(&sets[1][0]), 2);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mid_failure_sends_successful_results_then_err_and_stops() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    conn.query_drop("CREATE DATABASE p6_mid_ok").await.unwrap();

    let err = collect_sets(
        &mut conn,
        "CREATE DATABASE p6_mid_ok_2; SELECT * FROM p6_mid_ok.no_such_table; CREATE DATABASE p6_mid_skip",
    )
    .await
    .unwrap_err();
    match err {
        mysql_async::Error::Server(server_err) => {
            assert_eq!(server_err.code, 1146);
            assert_eq!(server_err.state, "42S02");
        }
        other => panic!("expected table-not-found, got {other:?}"),
    }

    let names: Vec<String> = conn
        .query("SHOW DATABASES")
        .await
        .unwrap()
        .into_iter()
        .map(|row: Row| {
            let (name,): (String,) = FromRow::from_row(row);
            name
        })
        .collect();
    assert!(names.iter().any(|n| n == "p6_mid_ok"));
    assert!(names.iter().any(|n| n == "p6_mid_ok_2"));
    assert!(!names.iter().any(|n| n == "p6_mid_skip"));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn transaction_statements_commit_independently() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    conn.query_drop("CREATE DATABASE p6tx").await.unwrap();
    conn.query_drop("CREATE TABLE p6tx.t (id BIGINT)")
        .await
        .unwrap();
    let sets = collect_sets(
        &mut conn,
        "BEGIN; INSERT INTO p6tx.t VALUES (1); COMMIT; INSERT INTO p6tx.t VALUES (2); ROLLBACK; SELECT id FROM p6tx.t",
    )
    .await
    .unwrap();
    let select = sets.last().expect("SELECT should be the last result");
    let mut values: Vec<i64> = select.iter().map(first_i64).collect();
    values.sort();
    assert_eq!(
        values,
        vec![1, 2],
        "ROLLBACK must not undo independently committed inserts"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn multi_statement_without_client_flag_is_rejected_and_not_executed() {
    let (server, _engine) = start_engine().await;
    let caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut stream = raw_login(server.local_addr(), caps).await;
    let payload = com_query(&mut stream, "CREATE DATABASE p6_noflag; SELECT 1").await;
    let (code, state) = errno_and_sqlstate(&payload);
    assert_eq!(code, 1235);
    assert_eq!(state, "42000");

    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let names: Vec<String> = conn
        .query("SHOW DATABASES")
        .await
        .unwrap()
        .into_iter()
        .map(|row: Row| {
            let (name,): (String,) = FromRow::from_row(row);
            name
        })
        .collect();
    assert!(
        !names.iter().any(|n| n == "p6_noflag"),
        "rejected multi-statement must not run the first statement"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn quoted_semicolon_without_multi_flag_is_still_one_statement() {
    let (server, _engine) = start_engine().await;
    let caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut stream = raw_login(server.local_addr(), caps).await;
    let payload = com_query(&mut stream, "SELECT 'a;b'").await;
    assert_ne!(
        payload[0], 0xff,
        "single quoted-semicolon statement must run, got {payload:?}"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn recording_backend_stops_after_a_failed_statement() {
    let backend = RecordingBackend::new();
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap();
    let mut conn = mysql_async::Conn::new(
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(server.local_addr().ip().to_string())
            .tcp_port(server.local_addr().port())
            .user(Some("root".to_owned()))
            .pass(Some("secret".to_owned()))
            .prefer_socket(false)
            .max_allowed_packet(Some(16 * 1024 * 1024))
            .wait_timeout(Some(28_800)),
    )
    .await
    .unwrap();
    let err = collect_sets(&mut conn, "BEGIN; SELECT fail_me; SELECT 2")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(server_err) => {
            assert_eq!(server_err.code, 1064);
            assert_eq!(server_err.state, "42000");
        }
        other => panic!("expected parse error, got {other:?}"),
    }
    assert_eq!(
        *backend.executed.lock().unwrap(),
        vec!["BEGIN".to_owned(), "SELECT fail_me".to_owned()]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_or_comment_only_query_is_a_parse_error() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    for sql in ["   ;  ; ", "-- only comment"] {
        let err = conn.query_drop(sql).await.unwrap_err();
        match err {
            mysql_async::Error::Server(server_err) => {
                assert_eq!(server_err.code, 1064, "{sql}");
                assert_eq!(server_err.state, "42000", "{sql}");
            }
            other => panic!("expected parse error for {sql:?}, got {other:?}"),
        }
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn use_in_com_query_is_split_and_executed() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let sets = collect_sets(
        &mut conn,
        "CREATE DATABASE p6use; USE p6use; CREATE TABLE t (id BIGINT); INSERT INTO t VALUES (1); SELECT id FROM t",
    )
    .await
    .unwrap();
    let select = sets.last().expect("SELECT should be last");
    assert_eq!(first_i64(&select[0]), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn use_multi_statement_without_flag_is_rejected() {
    let backend = RecordingBackend::new();
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap();
    let caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut stream = raw_login(server.local_addr(), caps).await;
    let payload = com_query(&mut stream, "USE db; SELECT 1").await;
    let (code, state) = errno_and_sqlstate(&payload);
    assert_eq!(code, 1235);
    assert_eq!(state, "42000");
    assert!(backend.executed.lock().unwrap().is_empty());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn lex_error_after_a_successful_statement_still_sends_the_first_result() {
    let (server, _engine) = start_engine().await;
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let err = collect_sets(&mut conn, "SELECT 1; SELECT 'unterminated")
        .await
        .unwrap_err();
    match err {
        mysql_async::Error::Server(server_err) => {
            assert_eq!(server_err.code, 1064);
            assert_eq!(server_err.state, "42000");
        }
        other => panic!("expected parse error, got {other:?}"),
    }
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn parenthesis_semicolon_is_one_statement_without_the_multi_flag() {
    let (server, _engine) = start_engine().await;
    let caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut stream = raw_login(server.local_addr(), caps).await;
    let payload = com_query(&mut stream, "SELECT (1; 2)").await;
    let (code, state) = errno_and_sqlstate(&payload);
    assert_eq!(code, 1064);
    assert_eq!(state, "42000");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mid_failure_first_ok_packet_has_more_results_then_err() {
    let (server, _engine) = start_engine().await;
    let caps = CLIENT_PROTOCOL_41
        | CLIENT_SECURE_CONNECTION
        | CLIENT_PLUGIN_AUTH
        | CLIENT_MULTI_STATEMENTS
        | CLIENT_MULTI_RESULTS;
    let mut stream = raw_login(server.local_addr(), caps).await;
    let payload_ok;
    let payload_err;
    {
        let mut body = vec![0x03];
        body.extend_from_slice(b"BEGIN; SELECT * FROM p6missing.t");
        write_packet(&mut stream, 0, &body).await;
        payload_ok = read_packet(&mut stream).await.1;
        payload_err = read_packet(&mut stream).await.1;
    }
    assert_eq!(payload_ok[0], 0x00);
    let status = u16::from_le_bytes([payload_ok[3], payload_ok[4]]);
    assert_ne!(
        status & 0x0008,
        0,
        "first OK must set SERVER_MORE_RESULTS_EXISTS"
    );
    let (code, _) = errno_and_sqlstate(&payload_err);
    assert_eq!(code, 1049);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_failure_in_a_batch_stops_remaining_statements_and_closes_the_session() {
    let backend = RecordingBackend::new();
    let server = start_recording(&backend).await;
    let mut stream = raw_login(
        server.local_addr(),
        CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_MULTI_STATEMENTS
            | CLIENT_MULTI_RESULTS,
    )
    .await;
    let mut body = vec![0x03];
    body.extend_from_slice(b"SELECT wait_me; SELECT 2; SELECT 3");
    write_packet(&mut stream, 0, &body).await;
    backend.entered.notified().await;
    // 第一条仍在执行时客户端以 RST 断开，之后写第一条结果必然失败。
    // linger 为 0 时 drop 立即发 RST，不会阻塞线程。
    #[allow(deprecated)]
    stream.set_linger(Some(Duration::ZERO)).unwrap();
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;
    backend.release.notify_one();

    backend.wait_for_closes(1).await;
    assert_eq!(
        *backend.executed.lock().unwrap(),
        vec!["SELECT wait_me".to_owned()],
        "写结果失败后剩余语句不得执行"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn quit_after_a_multi_statement_query_closes_the_session_once() {
    let backend = RecordingBackend::new();
    let server = start_recording(&backend).await;
    let mut conn = mysql_async::Conn::new(
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(server.local_addr().ip().to_string())
            .tcp_port(server.local_addr().port())
            .user(Some("root".to_owned()))
            .pass(Some("secret".to_owned()))
            .prefer_socket(false)
            .max_allowed_packet(Some(16 * 1024 * 1024))
            .wait_timeout(Some(28_800)),
    )
    .await
    .unwrap();
    collect_sets(&mut conn, "BEGIN; COMMIT").await.unwrap();
    assert_eq!(
        *backend.executed.lock().unwrap(),
        vec!["BEGIN".to_owned(), "COMMIT".to_owned()]
    );
    assert_eq!(backend.closes.load(Ordering::SeqCst), 0);
    conn.disconnect().await.unwrap();
    backend.wait_for_closes(1).await;
    // 再等一会儿，确认没有重复关闭。
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_statement_then_peer_drop_closes_the_session() {
    let backend = RecordingBackend::new();
    let server = start_recording(&backend).await;
    let mut stream = raw_login(
        server.local_addr(),
        CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_MULTI_STATEMENTS
            | CLIENT_MULTI_RESULTS,
    )
    .await;
    let payload = com_query(&mut stream, "SELECT fail_me").await;
    assert_eq!(errno_and_sqlstate(&payload), (1064, "42000".to_owned()));
    drop(stream);
    backend.wait_for_closes(1).await;
    server.shutdown().await.unwrap();
}
