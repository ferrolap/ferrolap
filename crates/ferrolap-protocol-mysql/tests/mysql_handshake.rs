//! Handshake coverage for the MySQL frontend.
//!
//! Unit tests live next to the shim. These tests speak the wire protocol and
//! `mysql_async`. Login is checked by the backend (P5); failures are
//! 1045 / 28000 from the `ferrolap/opensrv` fork. Account and password tests
//! against the production engine are in `mysql_auth.rs`.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_common::Error;
use ferrolap_protocol::{
    Credential, IdentifierPolicyKind, PreparedInfo, Principal, QueryBackend, QueryOutput,
    ScalarParam, SessionHandle, SessionOptions, SqlDialectKind, StmtId,
};
use ferrolap_protocol_mysql::MysqlFrontend;
use ferrolap_session::Engine;
use futures::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const CLIENT_SSL: u32 = 1 << 11;
const CLIENT_TRANSACTIONS: u32 = 1 << 13;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const UPSTREAM_FIXED_SALT: &[u8] = b";X,po_k}>o6^Wz!/kM}N";

struct Greeting {
    version: String,
    connect_id: u32,
    salt: [u8; 20],
    charset: u8,
    capabilities: u32,
    plugin: String,
}

struct RecordingBackend {
    opens: AtomicUsize,
    closes: AtomicUsize,
    password_empty: Mutex<bool>,
}

impl RecordingBackend {
    fn new() -> Self {
        Self {
            opens: AtomicUsize::new(0),
            closes: AtomicUsize::new(0),
            password_empty: Mutex::new(false),
        }
    }
}

#[async_trait]
impl QueryBackend for RecordingBackend {
    async fn authenticate(&self, cred: &Credential) -> ferrolap_common::Result<Principal> {
        assert!(cred.password.is_empty());
        assert!(cred.database.is_none());
        *self.password_empty.lock().unwrap() = true;
        Ok(Principal {
            user: cred.user.clone(),
        })
    }

    async fn open_session(
        &self,
        who: Principal,
        opts: SessionOptions,
    ) -> ferrolap_common::Result<SessionHandle> {
        assert_eq!(who.user, "root");
        assert_eq!(opts.dialect, SqlDialectKind::MySql);
        assert_eq!(opts.ident_policy, IdentifierPolicyKind::MySql);
        assert_eq!(opts.client.user, "root");
        assert!(!opts.client.host.is_empty());
        assert!(opts.initial_db.is_none());
        self.opens.fetch_add(1, Ordering::SeqCst);
        Ok(SessionHandle { id: 11 })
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
        _sql: &str,
    ) -> ferrolap_common::Result<QueryOutput> {
        Err(Error::unsupported("P4 does not execute COM_QUERY"))
    }

    async fn prepare(
        &self,
        _session: &SessionHandle,
        _sql: &str,
    ) -> ferrolap_common::Result<PreparedInfo> {
        Err(Error::unsupported("P4 does not prepare statements"))
    }

    async fn execute_prepared(
        &self,
        _session: &SessionHandle,
        _id: StmtId,
        _params: Vec<ScalarParam>,
    ) -> ferrolap_common::Result<QueryOutput> {
        Err(Error::unsupported(
            "P4 does not execute prepared statements",
        ))
    }

    async fn close_session(&self, session: SessionHandle) {
        assert_eq!(session.id, 11);
        self.closes.fetch_add(1, Ordering::SeqCst);
    }
}

async fn start(version: &str) -> ferrolap_protocol_mysql::MysqlServer {
    let frontend = MysqlFrontend::with_server_version(version).unwrap();
    frontend
        .start("127.0.0.1:0".parse().unwrap(), Arc::new(Engine::open()))
        .await
        .unwrap()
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

fn parse_greeting(payload: &[u8]) -> Greeting {
    assert_eq!(payload[0], 10, "protocol 10");
    let rest = &payload[1..];
    let end = rest.iter().position(|byte| *byte == 0).unwrap();
    let version = std::str::from_utf8(&rest[..end]).unwrap().to_owned();
    let mut index = end + 1;
    let connect_id = u32::from_le_bytes(rest[index..index + 4].try_into().unwrap());
    index += 4;
    let mut salt = [0u8; 20];
    salt[..8].copy_from_slice(&rest[index..index + 8]);
    index += 8;
    assert_eq!(rest[index], 0, "scramble filler");
    index += 1;
    let cap_low = u16::from_le_bytes(rest[index..index + 2].try_into().unwrap());
    index += 2;
    let charset = rest[index];
    index += 1;
    index += 2;
    let cap_high = u16::from_le_bytes(rest[index..index + 2].try_into().unwrap());
    index += 2;
    index += 1;
    index += 10;
    salt[8..].copy_from_slice(&rest[index..index + 12]);
    index += 12;
    assert_eq!(rest[index], 0);
    index += 1;
    let plugin_end = rest[index..].iter().position(|byte| *byte == 0).unwrap();
    let plugin = std::str::from_utf8(&rest[index..index + plugin_end])
        .unwrap()
        .to_owned();
    Greeting {
        version,
        connect_id,
        salt,
        charset,
        capabilities: u32::from(cap_low) | (u32::from(cap_high) << 16),
        plugin,
    }
}

fn assert_p6_greeting_capabilities(capabilities: u32) {
    assert_ne!(capabilities & CLIENT_DEPRECATE_EOF, 0);
    assert_eq!(capabilities & CLIENT_SSL, 0);
    assert_ne!(capabilities & CLIENT_TRANSACTIONS, 0);
    assert_ne!(capabilities & CLIENT_MULTI_RESULTS, 0);
    assert_ne!(capabilities & CLIENT_MULTI_STATEMENTS, 0);
}

const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

fn handshake_response(plugin: &str) -> Vec<u8> {
    let capabilities = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0);
    body.extend_from_slice(plugin.as_bytes());
    body.push(0);
    body
}

async fn read_greeting(addr: SocketAddr) -> Greeting {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    parse_greeting(&payload)
}

#[tokio::test]
async fn greeting_uses_configured_version_and_p6_capabilities() {
    let server = start("8.0.33-ferrolap").await;
    let first = read_greeting(server.local_addr()).await;
    let second = read_greeting(server.local_addr()).await;
    server.shutdown().await.unwrap();

    assert_eq!(first.version, "8.0.33-ferrolap");
    assert_eq!(second.version, "8.0.33-ferrolap");
    assert_eq!(first.plugin, "mysql_native_password");
    assert_eq!(second.plugin, "mysql_native_password");
    assert_eq!(first.charset, 45);
    assert_eq!(second.charset, 45);
    assert_p6_greeting_capabilities(first.capabilities);
    assert_ne!(first.salt.as_slice(), UPSTREAM_FIXED_SALT);
    assert_ne!(second.salt.as_slice(), UPSTREAM_FIXED_SALT);
    assert_ne!(first.salt, second.salt);
    assert_ne!(first.connect_id, second.connect_id);
    assert_ne!(first.connect_id, 0);
    assert_ne!(second.connect_id, 0);
}

#[tokio::test]
async fn custom_server_version_is_not_rewritten() {
    let server = start("8.4.7-ferrolap").await;
    let greeting = read_greeting(server.local_addr()).await;
    server.shutdown().await.unwrap();
    assert_eq!(greeting.version, "8.4.7-ferrolap");
}

#[tokio::test]
async fn auth_switch_then_access_denied() {
    let server = start("8.0.33-ferrolap").await;
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    let greeting = parse_greeting(&payload);
    write_packet(&mut stream, 1, &handshake_response("caching_sha2_password")).await;

    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    assert_eq!(payload[0], 0xfe);
    let plugin_end = payload[1..].iter().position(|byte| *byte == 0).unwrap();
    let plugin = std::str::from_utf8(&payload[1..1 + plugin_end]).unwrap();
    assert_eq!(plugin, "mysql_native_password");
    let salt_at = 1 + plugin_end + 1;
    assert_eq!(&payload[salt_at..salt_at + 20], greeting.salt.as_slice());

    write_packet(&mut stream, 3, &[0x11; 20]).await;
    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 4);
    assert_eq!(payload[0], 0xff);
    let errno = u16::from_le_bytes([payload[1], payload[2]]);
    assert_eq!(errno, 1045);
    let sqlstate = std::str::from_utf8(&payload[4..9]).unwrap();
    assert_eq!(sqlstate, "28000");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn mysql_async_wrong_password_fails_closed() {
    // Default configuration: root has an empty password, so "secret" is wrong.
    let engine = Arc::new(Engine::open());
    let server = MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine.clone())
        .await
        .unwrap();
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some("root".to_owned()))
        .pass(Some("secret".to_owned()))
        .prefer_socket(false);
    let err = mysql_async::Conn::new(opts).await.unwrap_err();
    match err {
        mysql_async::Error::Server(server_err) => {
            assert_eq!(server_err.code, 1045);
            assert_eq!(server_err.state, "28000");
        }
        other => panic!("expected server error, got {other:?}"),
    }
    let QueryOutput::Rows { mut stream, .. } =
        engine.execute_sql("SHOW PROCESSLIST").await.unwrap()
    else {
        panic!("process list should be a result set");
    };
    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().num_rows();
    }
    // The embedded session that runs SHOW PROCESSLIST is the only row.
    // A protocol session left open by the failed login would be a second row.
    assert_eq!(rows, 1, "failed login must not leave a protocol session");
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn accepted_backend_logs_in_and_disconnect_closes_the_session() {
    let backend = Arc::new(RecordingBackend::new());
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap();
    // Settings skip optional @@ variable probes after login.
    let opts = mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some("root".to_owned()))
        .pass(Some("secret".to_owned()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800));
    let mut conn = mysql_async::Conn::new(opts).await.unwrap();
    use mysql_async::prelude::Queryable;
    conn.ping().await.unwrap();
    assert_eq!(backend.opens.load(Ordering::SeqCst), 1);
    assert_eq!(backend.closes.load(Ordering::SeqCst), 0);
    conn.disconnect().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.closes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("COM_QUIT must close the session");
    assert!(*backend.password_empty.lock().unwrap());
    server.shutdown().await.unwrap();
    assert_eq!(backend.opens.load(Ordering::SeqCst), 1);
    assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn shutdown_cancels_a_connection_blocked_in_handshake() {
    let server = start("8.0.33-ferrolap").await;
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (_seq, _payload) = read_packet(&mut stream).await;
    let finished = tokio::time::timeout(Duration::from_secs(2), server.shutdown()).await;
    drop(stream);
    finished
        .expect("shutdown must not wait for the stalled client")
        .unwrap();
}

#[tokio::test]
async fn peer_drop_after_auth_still_closes_the_session() {
    let backend = Arc::new(RecordingBackend::new());
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap();
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (_seq, _payload) = read_packet(&mut stream).await;
    write_packet(&mut stream, 1, &handshake_response("mysql_native_password")).await;
    drop(stream);
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.closes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("peer drop must close the opened session");
    assert_eq!(backend.opens.load(Ordering::SeqCst), 1);
    assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    server.shutdown().await.unwrap();
}

struct OpenSessionBackend {
    opens: AtomicUsize,
    closes: AtomicUsize,
    close_started: Arc<AtomicBool>,
    release_close: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl QueryBackend for OpenSessionBackend {
    async fn authenticate(&self, cred: &Credential) -> ferrolap_common::Result<Principal> {
        assert!(cred.password.is_empty());
        Ok(Principal {
            user: cred.user.clone(),
        })
    }

    async fn open_session(
        &self,
        who: Principal,
        _opts: SessionOptions,
    ) -> ferrolap_common::Result<SessionHandle> {
        assert_eq!(who.user, "root");
        self.opens.fetch_add(1, Ordering::SeqCst);
        Ok(SessionHandle { id: 21 })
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
        _sql: &str,
    ) -> ferrolap_common::Result<QueryOutput> {
        Err(Error::unsupported("P4 does not execute COM_QUERY"))
    }

    async fn prepare(
        &self,
        _session: &SessionHandle,
        _sql: &str,
    ) -> ferrolap_common::Result<PreparedInfo> {
        Err(Error::unsupported("P4 does not prepare statements"))
    }

    async fn execute_prepared(
        &self,
        _session: &SessionHandle,
        _id: StmtId,
        _params: Vec<ScalarParam>,
    ) -> ferrolap_common::Result<QueryOutput> {
        Err(Error::unsupported(
            "P4 does not execute prepared statements",
        ))
    }

    async fn close_session(&self, session: SessionHandle) {
        assert_eq!(session.id, 21);
        let notified = self.release_close.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        self.close_started.store(true, Ordering::SeqCst);
        notified.await;
        self.closes.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn shutdown_waits_for_close_of_an_open_session() {
    let close_started = Arc::new(AtomicBool::new(false));
    let release_close = Arc::new(tokio::sync::Notify::new());
    let backend = Arc::new(OpenSessionBackend {
        opens: AtomicUsize::new(0),
        closes: AtomicUsize::new(0),
        close_started: Arc::clone(&close_started),
        release_close: Arc::clone(&release_close),
    });
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap();
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let (_seq, _payload) = read_packet(&mut stream).await;
    write_packet(&mut stream, 1, &handshake_response("mysql_native_password")).await;
    let (_seq, ok) = read_packet(&mut stream).await;
    assert_eq!(ok[0], 0x00, "the accepting backend logs the client in");
    // The peer goes away; the connection task hands the session to cleanup.
    drop(stream);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !close_started.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an opened session should reach close_session");
    assert_eq!(backend.opens.load(Ordering::SeqCst), 1);

    let mut shutting_down = tokio::spawn(async move { server.shutdown().await });
    tokio::select! {
        _ = &mut shutting_down => panic!("shutdown returned while the open session was still closing"),
        _ = tokio::time::sleep(Duration::from_millis(80)) => {}
    }
    release_close.notify_one();
    tokio::time::timeout(Duration::from_secs(2), shutting_down)
        .await
        .expect("shutdown must wait until close_session finishes")
        .unwrap()
        .unwrap();
    assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
}
