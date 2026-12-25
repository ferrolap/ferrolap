//! 查询指标在协议层终态记账：流式报错、超时、KILL QUERY、执行前取消。

use std::collections::HashMap;
use std::future::pending;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use ferrolap_common::{Error, ErrorKind, QueryStatus, StmtKind, WireProtocol};
use ferrolap_protocol::{
    Credential, PreparedInfo, Principal, ProtocolConnection, QueryBackend, QueryBatchStream,
    QueryOutput, ScalarParam, SessionHandle, SessionOptions, StmtId,
};
use ferrolap_session::Engine;
use futures::StreamExt;
use mysql_async::prelude::Queryable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

use crate::{MysqlFrontend, MysqlServer};

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;

const SELECT_OK: &str =
    "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"select\",status=\"ok\"}";
const SELECT_ERR: &str =
    "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"select\",status=\"error\"}";
const SELECT_COUNT: &str = "ferrolap_query_duration_seconds_count{stmt_kind=\"select\"}";
const DDL_OK: &str = "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"ddl\",status=\"ok\"}";
const OTHER_ERR: &str =
    "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"other\",status=\"error\"}";
const OTHER_OK: &str =
    "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"other\",status=\"ok\"}";
const HTTP_SELECT_OK: &str =
    "ferrolap_queries_total{protocol=\"http\",stmt_kind=\"select\",status=\"ok\"}";

fn metric(text: &str, series: &str) -> u64 {
    text.lines()
        .find(|line| *line == series || line.starts_with(&format!("{series} ")))
        .unwrap_or_else(|| panic!("missing {series}\n{text}"))
        .rsplit_once(' ')
        .unwrap()
        .1
        .parse()
        .unwrap()
}

fn int_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("c", DataType::Int64, true)]))
}

struct Recorded {
    protocol: WireProtocol,
    kind: StmtKind,
    status: QueryStatus,
    elapsed: Duration,
}

struct ScriptedBackend {
    records: Mutex<Vec<Recorded>>,
    connections: Mutex<HashMap<u32, Arc<ProtocolConnection>>>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    execute_dropped: Arc<AtomicBool>,
}

impl ScriptedBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            records: Mutex::new(Vec::new()),
            connections: Mutex::new(HashMap::new()),
            entered: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            execute_dropped: Arc::new(AtomicBool::new(false)),
        })
    }
}

#[async_trait]
impl QueryBackend for ScriptedBackend {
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

    async fn open_protocol_session(
        &self,
        _who: Principal,
        _opts: SessionOptions,
        connection: Arc<ProtocolConnection>,
    ) -> ferrolap_common::Result<SessionHandle> {
        let id = connection.id();
        self.connections.lock().unwrap().insert(id, connection);
        Ok(SessionHandle { id: u64::from(id) })
    }

    async fn select_database(
        &self,
        _session: &SessionHandle,
        _name: &str,
    ) -> ferrolap_common::Result<()> {
        Err(Error::unsupported("not used"))
    }

    async fn execute(
        &self,
        session: &SessionHandle,
        sql: &str,
    ) -> ferrolap_common::Result<QueryOutput> {
        if let Some((close, id)) = parse_kill(sql) {
            return self.kill(session.id, close, id);
        }
        if sql.contains("block_execute") {
            let dropped = Arc::clone(&self.execute_dropped);
            let entered = Arc::clone(&self.entered);
            struct Flag(Arc<AtomicBool>);
            impl Drop for Flag {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _flag = Flag(dropped);
            entered.notify_one();
            pending::<()>().await;
            unreachable!("block_execute is dropped when the statement is cancelled");
        }
        if sql.contains("stream_error")
            || sql.contains("stream_timeout")
            || sql.contains("stream_hold")
        {
            return Ok(self.gated_rows(sql));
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

    async fn close_session(&self, session: SessionHandle) {
        self.connections
            .lock()
            .unwrap()
            .remove(&u32::try_from(session.id).unwrap_or(0));
    }

    fn on_statement_finished(
        &self,
        protocol: WireProtocol,
        kind: StmtKind,
        status: QueryStatus,
        elapsed: Duration,
    ) {
        self.records.lock().unwrap().push(Recorded {
            protocol,
            kind,
            status,
            elapsed,
        });
    }
}

impl ScriptedBackend {
    fn kill(&self, caller: u64, close: bool, id: u32) -> ferrolap_common::Result<QueryOutput> {
        let unknown = || Error::new(ErrorKind::UnknownThread, format!("Unknown thread id: {id}"));
        let connection = self
            .connections
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(unknown)?;
        if !connection.kill(close, caller == u64::from(id)) {
            return Err(unknown());
        }
        Ok(QueryOutput::Affected {
            rows: 0,
            last_insert_id: None,
            warnings: 0,
        })
    }

    fn gated_rows(&self, sql: &str) -> QueryOutput {
        let entered = Arc::clone(&self.entered);
        let release = Arc::clone(&self.release);
        let error = if sql.contains("stream_timeout") {
            Some(Error::new(ErrorKind::Timeout, "query execution timed out"))
        } else if sql.contains("stream_error") {
            Some(Error::internal("stream failed"))
        } else {
            None
        };
        let stream: QueryBatchStream = futures::stream::once(async move {
            entered.notify_one();
            if let Some(error) = error {
                release.notified().await;
                Err(error)
            } else {
                pending::<ferrolap_common::Result<RecordBatch>>().await
            }
        })
        .boxed();
        QueryOutput::Rows {
            schema: int_schema(),
            stream,
        }
    }
}

fn parse_kill(sql: &str) -> Option<(bool, u32)> {
    let mut parts = sql
        .split_whitespace()
        .map(|part| part.trim_end_matches(';'));
    if !parts.next()?.eq_ignore_ascii_case("kill") {
        return None;
    }
    let next = parts.next()?;
    let (close, id_text) = if next.eq_ignore_ascii_case("query") {
        (false, parts.next()?)
    } else if next.eq_ignore_ascii_case("connection") {
        (true, parts.next()?)
    } else {
        (true, next)
    };
    if parts.next().is_some_and(|part| !part.is_empty()) {
        return None;
    }
    Some((close, id_text.parse().ok()?))
}

async fn start(backend: &Arc<ScriptedBackend>) -> MysqlServer {
    MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(backend) as Arc<dyn QueryBackend>,
        )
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

fn connect_id(greeting: &[u8]) -> u32 {
    assert_eq!(greeting[0], 10, "protocol 10");
    let rest = &greeting[1..];
    let end = rest.iter().position(|byte| *byte == 0).unwrap();
    let index = end + 1;
    u32::from_le_bytes(rest[index..index + 4].try_into().unwrap())
}

fn empty_root_handshake(capabilities: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0);
    body.extend_from_slice(b"mysql_native_password\0");
    body
}

async fn login(addr: SocketAddr) -> (TcpStream, u32) {
    let caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let (seq, greeting) = read_packet(&mut stream).await;
    assert_eq!(seq, 0);
    let id = connect_id(&greeting);
    write_packet(&mut stream, 1, &empty_root_handshake(caps)).await;
    let (seq, payload) = read_packet(&mut stream).await;
    assert_eq!(seq, 2);
    assert_eq!(payload[0], 0x00, "expected OK, got {payload:?}");
    (stream, id)
}

async fn com_query(stream: &mut TcpStream, sql: &str) {
    let mut body = vec![0x03];
    body.extend_from_slice(sql.as_bytes());
    write_packet(stream, 0, &body).await;
}

fn errno(payload: &[u8]) -> u16 {
    assert_eq!(payload[0], 0xff, "expected ERR, got {payload:?}");
    u16::from_le_bytes([payload[1], payload[2]])
}

async fn read_err(stream: &mut TcpStream) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (_seq, payload) = read_packet(stream).await;
            if payload.first() == Some(&0xff) {
                return payload;
            }
        }
    })
    .await
    .expect("没有收到 ERR")
}

async fn wait_records(backend: &ScriptedBackend, n: usize) -> Vec<Recorded> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ready = backend.records.lock().unwrap().len() >= n;
            if ready {
                return backend.records.lock().unwrap().drain(..).collect();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("语句终态没有记账")
}

async fn hold_then_release(backend: &ScriptedBackend) {
    tokio::time::timeout(Duration::from_secs(5), backend.entered.notified())
        .await
        .expect("结果流没有开始");
    assert!(
        backend.records.lock().unwrap().is_empty(),
        "结果流还没结束就记账了"
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    backend.release.notify_one();
}

#[tokio::test]
async fn 结果流报错在终态记为失败且耗时包含流式执行() {
    let backend = ScriptedBackend::new();
    let server = start(&backend).await;
    let (mut client, _id) = login(server.local_addr()).await;
    com_query(&mut client, "SELECT 'stream_error'").await;
    hold_then_release(&backend).await;
    let payload = read_err(&mut client).await;
    assert_eq!(errno(&payload), 1105);
    let records = wait_records(&backend, 1).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].protocol, WireProtocol::Mysql);
    assert_eq!(records[0].kind, StmtKind::Select);
    assert_eq!(records[0].status, QueryStatus::Error);
    assert!(records[0].elapsed >= Duration::from_millis(80));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 结果流超时在终态记为超时() {
    let backend = ScriptedBackend::new();
    let server = start(&backend).await;
    let (mut client, _id) = login(server.local_addr()).await;
    com_query(&mut client, "SELECT 'stream_timeout'").await;
    hold_then_release(&backend).await;
    let payload = read_err(&mut client).await;
    assert_eq!(errno(&payload), 3024);
    let records = wait_records(&backend, 1).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].protocol, WireProtocol::Mysql);
    assert_eq!(records[0].kind, StmtKind::Select);
    assert_eq!(records[0].status, QueryStatus::Timeout);
    assert!(records[0].elapsed >= Duration::from_millis(80));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 消费结果流时_kill_query_记为取消() {
    let backend = ScriptedBackend::new();
    let server = start(&backend).await;
    let (mut victim, victim_id) = login(server.local_addr()).await;
    let (mut killer, _killer_id) = login(server.local_addr()).await;
    com_query(&mut victim, "SELECT 'stream_hold'").await;
    tokio::time::timeout(Duration::from_secs(5), backend.entered.notified())
        .await
        .expect("结果流没有开始");
    assert!(backend.records.lock().unwrap().is_empty());
    com_query(&mut killer, &format!("KILL QUERY {victim_id}")).await;
    let (seq, ok) = read_packet(&mut killer).await;
    assert_eq!(seq, 1);
    assert_eq!(ok[0], 0x00, "KILL should succeed, got {ok:?}");
    let payload = read_err(&mut victim).await;
    assert_eq!(errno(&payload), 1317);
    let records = wait_records(&backend, 2).await;
    assert!(
        records.iter().any(|record| {
            record.protocol == WireProtocol::Mysql
                && record.kind == StmtKind::Select
                && record.status == QueryStatus::Cancelled
        }),
        "被取消的查询没有按 cancelled 记账"
    );
    assert!(
        records.iter().any(|record| {
            record.protocol == WireProtocol::Mysql
                && record.kind == StmtKind::Other
                && record.status == QueryStatus::Ok
        }),
        "KILL 快捷路径没有记账"
    );
    assert!(
        records
            .iter()
            .all(|record| record.status != QueryStatus::Ok || record.kind != StmtKind::Select)
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 执行前取消记为取消并丢弃执行() {
    let backend = ScriptedBackend::new();
    let server = start(&backend).await;
    let (mut victim, victim_id) = login(server.local_addr()).await;
    let (mut killer, _) = login(server.local_addr()).await;
    com_query(&mut victim, "SELECT 'block_execute'").await;
    tokio::time::timeout(Duration::from_secs(5), backend.entered.notified())
        .await
        .expect("执行没有开始");
    assert!(backend.records.lock().unwrap().is_empty());
    assert!(!backend.execute_dropped.load(Ordering::SeqCst));
    com_query(&mut killer, &format!("KILL QUERY {victim_id}")).await;
    let (_seq, ok) = read_packet(&mut killer).await;
    assert_eq!(ok[0], 0x00, "KILL should succeed, got {ok:?}");
    let payload = read_err(&mut victim).await;
    assert_eq!(errno(&payload), 1317);
    let records = wait_records(&backend, 2).await;
    assert!(
        backend.execute_dropped.load(Ordering::SeqCst),
        "取消必须丢掉尚未返回的执行"
    );
    let cancelled = records
        .iter()
        .filter(|record| record.kind == StmtKind::Select)
        .collect::<Vec<_>>();
    assert_eq!(cancelled.len(), 1);
    assert_eq!(cancelled[0].protocol, WireProtocol::Mysql);
    assert_eq!(cancelled[0].status, QueryStatus::Cancelled);
    assert!(
        records
            .iter()
            .any(|record| { record.kind == StmtKind::Other && record.status == QueryStatus::Ok })
    );
    server.shutdown().await.unwrap();
}

fn opts(server: &MysqlServer) -> mysql_async::OptsBuilder {
    mysql_async::OptsBuilder::default()
        .ip_or_hostname(server.local_addr().ip().to_string())
        .tcp_port(server.local_addr().port())
        .user(Some("root".to_owned()))
        .pass(Some("".to_owned()))
        .prefer_socket(false)
}

#[tokio::test]
async fn 嵌入式调用不计为_mysql_协议在终态记账() {
    let engine = Arc::new(Engine::open());
    engine.execute_sql("SELECT 1").await.unwrap();
    engine
        .execute_sql("CREATE DATABASE embedded_only")
        .await
        .unwrap();
    let embedded = engine.ops_metrics().render();
    assert_eq!(metric(&embedded, SELECT_OK), 0, "{embedded}");
    assert_eq!(metric(&embedded, SELECT_COUNT), 0, "{embedded}");
    assert_eq!(metric(&embedded, DDL_OK), 0, "{embedded}");
    assert_eq!(metric(&embedded, HTTP_SELECT_OK), 0, "{embedded}");

    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&engine) as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap();
    let mut conn = mysql_async::Conn::new(opts(&server)).await.unwrap();
    let baseline = engine.ops_metrics().render();

    let rows: Vec<mysql_async::Row> = conn.query("SELECT 1").await.unwrap();
    assert_eq!(rows.len(), 1);
    let rows: Vec<mysql_async::Row> = conn.query("SELECT 2").await.unwrap();
    assert_eq!(rows.len(), 1);
    let after_select = engine.ops_metrics().render();
    assert_eq!(
        metric(&after_select, SELECT_OK),
        metric(&baseline, SELECT_OK) + 2,
        "{after_select}"
    );
    assert_eq!(
        metric(&after_select, SELECT_COUNT),
        metric(&baseline, SELECT_COUNT) + 2,
        "{after_select}"
    );
    assert_eq!(
        metric(&after_select, SELECT_ERR),
        metric(&baseline, SELECT_ERR),
        "{after_select}"
    );

    conn.query_drop("CREATE DATABASE metrics_db").await.unwrap();
    let after_ddl = engine.ops_metrics().render();
    assert_eq!(
        metric(&after_ddl, DDL_OK),
        metric(&after_select, DDL_OK) + 1,
        "{after_ddl}"
    );

    let empty = conn.query_drop("   ;  ; ").await.unwrap_err();
    match empty {
        mysql_async::Error::Server(err) => assert_eq!(err.code, 1064),
        other => panic!("expected parse error, got {other:?}"),
    }
    let after_empty = engine.ops_metrics().render();
    assert_eq!(
        metric(&after_empty, OTHER_ERR),
        metric(&after_ddl, OTHER_ERR) + 1,
        "{after_empty}"
    );

    let kill = conn.query_drop("KILL QUERY 0").await.unwrap_err();
    match kill {
        mysql_async::Error::Server(err) => assert_eq!(err.code, 1094),
        other => panic!("expected unknown thread, got {other:?}"),
    }
    let after_kill = engine.ops_metrics().render();
    assert_eq!(
        metric(&after_kill, OTHER_ERR),
        metric(&after_empty, OTHER_ERR) + 1,
        "{after_kill}"
    );
    assert_eq!(
        metric(&after_kill, OTHER_OK),
        metric(&after_empty, OTHER_OK),
        "{after_kill}"
    );
    assert_eq!(metric(&after_kill, HTTP_SELECT_OK), 0, "{after_kill}");
    server.shutdown().await.unwrap();
}
