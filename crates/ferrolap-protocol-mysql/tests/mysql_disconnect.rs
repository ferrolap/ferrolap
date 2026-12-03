//! Q12：语句执行期间客户端断开时取消语句，管线式数据不取消，多语句剩余部分不执行，写失败取消。

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::StringArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_common::Error;
use ferrolap_protocol::{
    Credential, PreparedInfo, Principal, QueryBackend, QueryOutput, ScalarParam, SessionHandle,
    SessionOptions, StmtId,
};
use ferrolap_protocol_mysql::{MysqlFrontend, MysqlServer};
use ferrolap_session::Engine;
use futures::StreamExt;
use mysql_async::Row;
use mysql_async::prelude::Queryable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_MULTI_STATEMENTS: u32 = 1 << 16;
const CLIENT_MULTI_RESULTS: u32 = 1 << 17;
const MULTI_CAPS: u32 = CLIENT_PROTOCOL_41
    | CLIENT_SECURE_CONNECTION
    | CLIENT_PLUGIN_AUTH
    | CLIENT_MULTI_STATEMENTS
    | CLIENT_MULTI_RESULTS;

async fn read_packet(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header).await.unwrap();
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.unwrap();
    (header[3], payload)
}

fn frame(seq: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = (payload.len() as u32).to_le_bytes().to_vec();
    out[3] = seq;
    out.extend_from_slice(payload);
    out
}

fn com_query(sql: &str) -> Vec<u8> {
    let mut body = vec![0x03];
    body.extend_from_slice(sql.as_bytes());
    frame(0, &body)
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

async fn raw_login(addr: SocketAddr, capabilities: u32) -> TcpStream {
    raw_login_with_id(addr, capabilities).await.0
}

async fn raw_login_with_id(addr: SocketAddr, capabilities: u32) -> (TcpStream, u32) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let (_, greeting) = read_packet(&mut stream).await;
    let id_at = greeting[1..].iter().position(|&byte| byte == 0).unwrap() + 2;
    let id = u32::from_le_bytes(greeting[id_at..id_at + 4].try_into().unwrap());
    stream
        .write_all(&frame(1, &empty_root_handshake(capabilities)))
        .await
        .unwrap();
    let (_seq, payload) = read_packet(&mut stream).await;
    assert_eq!(payload[0], 0x00, "login failed: {payload:?}");
    (stream, id)
}

/// 以 RST 断开：之后服务端读到 ConnectionReset，写必然失败。
fn drop_with_reset(stream: TcpStream) {
    // linger 为 0 时 drop 立即发 RST，不会阻塞线程。
    #[allow(deprecated)]
    stream.set_linger(Some(Duration::ZERO)).unwrap();
    drop(stream);
}

async fn within<T>(what: &str, fut: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), fut)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for: {what}"))
}

async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !check() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
}

/// 记录事件；drop 时若未完成则记为取消。
struct Guard {
    events: Arc<Mutex<Vec<String>>>,
    label: String,
    finished: bool,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if !self.finished {
            self.events
                .lock()
                .unwrap()
                .push(format!("cancelled:{}", self.label));
        }
    }
}

/// `block_me` 一直等到 `release`（或执行 future 被丢弃）；`stream_me` 返回无限行流。
struct BlockingBackend {
    executed: Mutex<Vec<String>>,
    events: Arc<Mutex<Vec<String>>>,
    closes: AtomicUsize,
    entered: Notify,
    release: Notify,
    /// 无限结果流已产出的批次数。
    produced: Arc<AtomicUsize>,
}

impl BlockingBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            executed: Mutex::new(Vec::new()),
            events: Arc::new(Mutex::new(Vec::new())),
            closes: AtomicUsize::new(0),
            entered: Notify::new(),
            release: Notify::new(),
            produced: Arc::new(AtomicUsize::new(0)),
        })
    }

    fn executed(&self) -> Vec<String> {
        self.executed.lock().unwrap().clone()
    }

    fn events(&self) -> Vec<String> {
        self.events.lock().unwrap().clone()
    }

    /// 等到结果流因写阻塞（客户端不读）而不再产出。
    async fn wait_until_writes_block(&self) {
        within("writes to block", async {
            let mut last = usize::MAX;
            let mut stable = 0;
            while stable < 3 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let now = self.produced.load(Ordering::SeqCst);
                if now > 0 && now == last {
                    stable += 1;
                } else {
                    stable = 0;
                }
                last = now;
            }
        })
        .await;
    }

    async fn wait_closed(&self) {
        eventually("close_session", || self.closes.load(Ordering::SeqCst) >= 1).await;
        assert_eq!(self.closes.load(Ordering::SeqCst), 1);
    }
}

fn endless_rows(events: Arc<Mutex<Vec<String>>>, produced: Arc<AtomicUsize>) -> QueryOutput {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
    let guard = Guard {
        events,
        label: "stream_me".to_owned(),
        finished: false,
    };
    let batch_schema = Arc::clone(&schema);
    let stream = futures::stream::unfold(guard, move |guard| {
        let schema = Arc::clone(&batch_schema);
        let produced = Arc::clone(&produced);
        async move {
            produced.fetch_add(1, Ordering::SeqCst);
            let values: Vec<String> = (0..256).map(|_| "x".repeat(256)).collect();
            let batch =
                RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(values))]).unwrap();
            tokio::task::yield_now().await;
            Some((Ok(batch), guard))
        }
    })
    .boxed();
    QueryOutput::Rows { schema, stream }
}

#[async_trait]
impl QueryBackend for BlockingBackend {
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
        if sql.contains("block_me") {
            let mut guard = Guard {
                events: Arc::clone(&self.events),
                label: sql.to_owned(),
                finished: false,
            };
            self.entered.notify_one();
            self.release.notified().await;
            guard.finished = true;
            self.events.lock().unwrap().push(format!("done:{sql}"));
        }
        if sql.contains("stream_me") {
            self.entered.notify_one();
            return Ok(endless_rows(
                Arc::clone(&self.events),
                Arc::clone(&self.produced),
            ));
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

async fn start_blocking(backend: &Arc<BlockingBackend>) -> MysqlServer {
    MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            backend.clone() as Arc<dyn QueryBackend>,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn client_close_during_execution_cancels_the_statement() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    stream
        .write_all(&com_query("SELECT block_me"))
        .await
        .unwrap();
    within("statement entered", backend.entered.notified()).await;
    // 正常关闭（FIN），不放行：语句只能被断连取消。
    drop(stream);
    backend.wait_closed().await;
    assert_eq!(
        backend.events(),
        vec!["cancelled:SELECT block_me".to_owned()]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn com_quit_during_execution_cancels_the_statement() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    stream
        .write_all(&com_query("SELECT block_me"))
        .await
        .unwrap();
    within("statement entered", backend.entered.notified()).await;
    stream.write_all(&frame(0, &[0x01])).await.unwrap();
    backend.wait_closed().await;
    assert_eq!(
        backend.events(),
        vec!["cancelled:SELECT block_me".to_owned()]
    );
    drop(stream);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn pipelined_next_query_is_not_cancelled_and_runs() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    stream
        .write_all(&com_query("SELECT block_me"))
        .await
        .unwrap();
    within("statement entered", backend.entered.notified()).await;
    // 第一条执行期间才发下一条，预读从套接字读到它；它不得触发取消。
    stream.write_all(&com_query("SELECT 2")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(backend.events().is_empty());
    backend.release.notify_one();
    let (_seq, ok1) = within("first result", read_packet(&mut stream)).await;
    assert_eq!(ok1[0], 0x00, "first result: {ok1:?}");
    let (_seq, ok2) = within("second result", read_packet(&mut stream)).await;
    assert_eq!(ok2[0], 0x00, "second result: {ok2:?}");
    assert_eq!(
        backend.executed(),
        vec!["SELECT block_me".to_owned(), "SELECT 2".to_owned()]
    );
    assert_eq!(backend.events(), vec!["done:SELECT block_me".to_owned()]);
    assert_eq!(backend.closes.load(Ordering::SeqCst), 0);
    drop(stream);
    backend.wait_closed().await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn disconnect_mid_batch_skips_the_remaining_statements() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    stream
        .write_all(&com_query("SELECT 1; SELECT block_me; SELECT 3; SELECT 4"))
        .await
        .unwrap();
    within("statement entered", backend.entered.notified()).await;
    drop(stream);
    backend.wait_closed().await;
    assert_eq!(
        backend.executed(),
        vec!["SELECT 1".to_owned(), "SELECT block_me".to_owned()],
        "断连后剩余语句不得执行"
    );
    assert_eq!(
        backend.events(),
        vec!["cancelled:SELECT block_me".to_owned()]
    );
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_failure_cancels_the_streaming_statement() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    // COM_PING 与查询在同一次写里发出，服务端读查询包时已一并读入缓冲；预读第一次检查缓冲
    // 就因管线式数据停止，不读套接字。之后只能靠写失败发现断连。
    let mut bytes = com_query("SELECT stream_me; SELECT 2");
    bytes.extend_from_slice(&frame(0, &[0x0e]));
    stream.write_all(&bytes).await.unwrap();
    within("statement entered", backend.entered.notified()).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(backend.events().is_empty());
    drop_with_reset(stream);
    backend.wait_closed().await;
    assert_eq!(
        backend.executed(),
        vec!["SELECT stream_me".to_owned()],
        "写失败后剩余语句不得执行"
    );
    assert_eq!(backend.events(), vec!["cancelled:stream_me".to_owned()]);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn com_quit_cancels_a_statement_blocked_on_writes() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    stream
        .write_all(&com_query("SELECT stream_me; SELECT 2"))
        .await
        .unwrap();
    within("statement entered", backend.entered.notified()).await;
    // 客户端不读，服务端写被背压挂住；此时发 COM_QUIT 且保持连接不关。
    backend.wait_until_writes_block().await;
    stream.write_all(&frame(0, &[0x01])).await.unwrap();
    backend.wait_closed().await;
    assert_eq!(backend.executed(), vec!["SELECT stream_me".to_owned()]);
    assert_eq!(backend.events(), vec!["cancelled:stream_me".to_owned()]);
    drop(stream);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn fin_cancels_a_statement_blocked_on_writes() {
    let backend = BlockingBackend::new();
    let server = start_blocking(&backend).await;
    let mut stream = raw_login(server.local_addr(), MULTI_CAPS).await;
    stream
        .write_all(&com_query("SELECT stream_me; SELECT 2"))
        .await
        .unwrap();
    within("statement entered", backend.entered.notified()).await;
    backend.wait_until_writes_block().await;
    // 只关发送方向（FIN），读方向保持打开但不读。
    stream.shutdown().await.unwrap();
    backend.wait_closed().await;
    assert_eq!(backend.executed(), vec!["SELECT stream_me".to_owned()]);
    assert_eq!(backend.events(), vec!["cancelled:stream_me".to_owned()]);
    drop(stream);
    server.shutdown().await.unwrap();
}

async fn processlist(conn: &mut mysql_async::Conn) -> Vec<(u64, String)> {
    let rows: Vec<Row> = conn.query("SHOW PROCESSLIST").await.unwrap();
    rows.into_iter()
        .map(|row| {
            let id: u64 = row.get("Id").unwrap();
            let state: String = row.get("Command").unwrap();
            (id, state)
        })
        .collect()
}

#[tokio::test]
async fn client_close_during_execution_cancels_and_removes_the_process_row() {
    let engine = Arc::new(Engine::open());
    let server = MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), engine.clone())
        .await
        .unwrap();
    let mut observer = mysql_async::Conn::new(
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(server.local_addr().ip().to_string())
            .tcp_port(server.local_addr().port())
            .user(Some("root".to_owned()))
            .pass(Some("".to_owned()))
            .prefer_socket(false),
    )
    .await
    .unwrap();
    let mine: Vec<u64> = processlist(&mut observer)
        .await
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(mine.len(), 1);
    let observer_id = mine[0];

    let mut client = raw_login(server.local_addr(), MULTI_CAPS).await;
    client
        .write_all(&com_query(
            "SELECT sum(n) FROM generate_series(1, 1000000000000) AS t(n)",
        ))
        .await
        .unwrap();
    // 等到另一个会话的语句处于 Query。
    let mut other = None;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = processlist(&mut observer).await;
            if let Some((id, _)) = rows
                .iter()
                .find(|(id, state)| *id != observer_id && state == "Query")
            {
                other = Some(*id);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("slow query never showed as Query");
    let other = other.unwrap();

    drop(client);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = processlist(&mut observer).await;
            if rows.iter().all(|(id, _)| *id != other) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("process row of the disconnected client did not disappear");
    observer.disconnect().await.unwrap();
    server.shutdown().await.unwrap();
}

async fn 观察连接(server: &MysqlServer) -> mysql_async::Conn {
    mysql_async::Conn::new(
        mysql_async::OptsBuilder::default()
            .ip_or_hostname(server.local_addr().ip().to_string())
            .tcp_port(server.local_addr().port())
            .user(Some("root".to_owned()))
            .pass(Some("".to_owned()))
            .prefer_socket(false),
    )
    .await
    .unwrap()
}

async fn 等待语句(conn: &mut mysql_async::Conn, id: u32, command: &str) -> Row {
    within("等待进程列表的连接状态", async {
        loop {
            let rows: Vec<Row> = conn.query("SHOW FULL PROCESSLIST").await.unwrap();
            if let Some(row) = rows.into_iter().find(|row| {
                row.get::<u32, _>("Id") == Some(id)
                    && row.get::<String, _>("Command").as_deref() == Some(command)
            }) {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
}

async fn 收到中断(client: &mut TcpStream) {
    within("等待 1317", async {
        loop {
            let (_, payload) = read_packet(client).await;
            if payload[0] == 0xff {
                assert_eq!(
                    payload,
                    b"\xff\x25\x05#70100Query execution was interrupted"
                );
                break;
            }
        }
    })
    .await;
}

async fn 验证断开(client: &mut TcpStream) {
    let mut byte = [0];
    assert_eq!(
        within("等待套接字关闭", client.read(&mut byte))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn 协议进程列表包含握手编号与当前语句并按字符截断() {
    let server = MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), Arc::new(Engine::open()))
        .await
        .unwrap();
    let mut observer = 观察连接(&server).await;
    let own: u32 = observer
        .query_first("SELECT CONNECTION_ID()")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(own, observer.id());
    let (mut client, id) = raw_login_with_id(server.local_addr(), MULTI_CAPS).await;
    let host = client.local_addr().unwrap().to_string();
    observer.query_drop("CREATE DATABASE q13").await.unwrap();
    observer.query_drop("USE q13").await.unwrap();
    let sql = "SHOW PROCESSLIST";
    let rows: Vec<Row> = observer.query(sql).await.unwrap();
    assert_eq!(rows.len(), 2);
    let columns = rows[0].columns_ref();
    assert_eq!(
        columns
            .iter()
            .map(|column| column.name_str())
            .collect::<Vec<_>>(),
        [
            "Id", "User", "Host", "db", "Command", "Time", "State", "Info"
        ]
    );
    assert!(
        columns[0]
            .flags()
            .contains(mysql_async::consts::ColumnFlags::UNSIGNED_FLAG)
    );
    assert!(own < id);
    assert_eq!(rows[0].get::<u32, _>("Id"), Some(own));
    assert_eq!(rows[0].get::<String, _>("User").as_deref(), Some("root"));
    assert_eq!(rows[0].get::<String, _>("db").as_deref(), Some("q13"));
    assert_eq!(
        rows[0].get::<String, _>("Command").as_deref(),
        Some("Query")
    );
    assert_eq!(rows[0].get::<String, _>("Info").as_deref(), Some(sql));
    assert_eq!(rows[1].get::<u32, _>("Id"), Some(id));
    assert_eq!(rows[1].get::<String, _>("Host"), Some(host));
    assert_eq!(
        rows[1].get::<String, _>("Command").as_deref(),
        Some("Sleep")
    );
    assert_eq!(rows[1].get::<Option<String>, _>("db"), Some(None));
    assert_eq!(rows[1].get::<Option<String>, _>("Info"), Some(None));
    for row in &rows {
        assert_eq!(row.get::<String, _>("State").as_deref(), Some(""));
        assert!(row.get::<i64, _>("Time").unwrap() >= 0);
    }

    let long_sql = format!(
        "SELECT /* {} */ sum(n) FROM generate_series(1, 1000000000000) AS t(n)",
        "查".repeat(110),
    );
    client.write_all(&com_query(&long_sql)).await.unwrap();
    let full = 等待语句(&mut observer, id, "Query").await;
    assert_eq!(
        full.get::<String, _>("Info").as_deref(),
        Some(long_sql.as_str())
    );
    let short: Vec<Row> = observer.query(sql).await.unwrap();
    assert_eq!(
        short[1].get::<String, _>("Info"),
        Some(long_sql.chars().take(100).collect())
    );
    observer
        .query_drop(format!("KILL CONNECTION {id}"))
        .await
        .unwrap();
    收到中断(&mut client).await;
    验证断开(&mut client).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 终止排队和在途语句后连接仍可用且多语句停止() {
    let mut config = ferrolap_common::Config::default();
    config.server.max_concurrent_queries = 1;
    let server = MysqlFrontend::new()
        .start(
            "127.0.0.1:0".parse().unwrap(),
            Arc::new(Engine::open_with_config(&config).unwrap()),
        )
        .await
        .unwrap();
    let mut observer = 观察连接(&server).await;
    let (mut running, running_id) = raw_login_with_id(server.local_addr(), MULTI_CAPS).await;
    let (mut queued, queued_id) = raw_login_with_id(server.local_addr(), MULTI_CAPS).await;
    let slow = "SELECT sum(n) FROM generate_series(1, 1000000000000) AS t(n)";
    running.write_all(&com_query(slow)).await.unwrap();
    等待语句(&mut observer, running_id, "Query").await;
    queued
        .write_all(&com_query(
            " /* 前置注释 */ SELECT 1 /* 尾部注释 */ ; CREATE DATABASE killed_tail",
        ))
        .await
        .unwrap();
    within("等待排队语句的完整文本", async {
        loop {
            let row = 等待语句(&mut observer, queued_id, "Query").await;
            if row.get::<String, _>("Info").as_deref()
                == Some(" /* 前置注释 */ SELECT 1 /* 尾部注释 */ ")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    for (client, id) in [(&mut queued, queued_id), (&mut running, running_id)] {
        observer
            .query_drop(format!("KILL QUERY {id}"))
            .await
            .unwrap();
        收到中断(client).await;
        client.write_all(&frame(0, &[0x0e])).await.unwrap();
        assert_eq!(within("等待 PING", read_packet(client)).await.1[0], 0);
        observer
            .query_drop(format!("KILL QUERY {id}"))
            .await
            .unwrap();
        client.write_all(&frame(0, &[0x0e])).await.unwrap();
        assert_eq!(
            within("等待空闲连接 PING", read_packet(client)).await.1[0],
            0
        );
    }
    let databases: Vec<String> = observer.query("SHOW DATABASES").await.unwrap();
    assert!(!databases.iter().any(|name| name == "killed_tail"));

    running.write_all(&com_query(slow)).await.unwrap();
    等待语句(&mut observer, running_id, "Query").await;
    observer
        .query_drop(format!("KILL {running_id}"))
        .await
        .unwrap();
    收到中断(&mut running).await;
    验证断开(&mut running).await;
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn 自身终止先回包且未知编号与变更模式返回错误() {
    let server = MysqlFrontend::new()
        .start("127.0.0.1:0".parse().unwrap(), Arc::new(Engine::open()))
        .await
        .unwrap();
    let (mut client, id) = raw_login_with_id(server.local_addr(), MULTI_CAPS).await;
    let mut process_lists = Vec::new();
    for request in [com_query("SHOW PROCESSLIST"), frame(0, &[0x0a])] {
        client.write_all(&request).await.unwrap();
        let packets = within("读取进程列表结果集", async {
            let column_count = read_packet(&mut client).await.1;
            assert_eq!(column_count, [8]);
            let mut packets = vec![column_count];
            // 八个列定义、列定义结束包、一行结果和结果结束包。
            for _ in 0..11 {
                packets.push(read_packet(&mut client).await.1);
            }
            assert!(packets[10].ends_with(b"\x05Query\x010\x00\x10SHOW PROCESSLIST"));
            assert_eq!(packets[11][0], 0xfe);
            packets
        })
        .await;
        process_lists.push(packets);
    }
    assert_eq!(process_lists[0], process_lists[1]);
    client
        .write_all(&com_query(&format!("KILL QUERY {id}")))
        .await
        .unwrap();
    assert_eq!(
        within("等待自身 KILL QUERY", read_packet(&mut client))
            .await
            .1[0],
        0
    );
    client.write_all(&frame(0, &[0x0e])).await.unwrap();
    assert_eq!(within("等待 PING", read_packet(&mut client)).await.1[0], 0);
    client
        .write_all(&com_query(&format!(
            "KILL CONNECTION {id}; CREATE DATABASE self_tail"
        )))
        .await
        .unwrap();
    let ok = within("等待自身 KILL CONNECTION", read_packet(&mut client))
        .await
        .1;
    assert_eq!(ok[0], 0);
    assert_eq!(ok[3] & 8, 0);
    验证断开(&mut client).await;

    let mut observer = 观察连接(&server).await;
    for id in [
        id.to_string(),
        "0".into(),
        "-1".into(),
        "4294967296".into(),
        "18446744073709551616".into(),
    ] {
        let error = observer
            .query_drop(format!("KILL QUERY {id}"))
            .await
            .unwrap_err();
        let mysql_async::Error::Server(error) = error else {
            panic!("{error}")
        };
        assert_eq!((error.code, error.state.as_str()), (1094, "HY000"));
        assert_eq!(error.message, format!("Unknown thread id: {id}"));
    }
    let error = observer.query_drop("KILL MUTATION 1").await.unwrap_err();
    let mysql_async::Error::Server(error) = error else {
        panic!("{error}")
    };
    assert_eq!((error.code, error.state.as_str()), (1235, "42000"));
    let (mut probe, _) = raw_login_with_id(server.local_addr(), MULTI_CAPS).await;
    for id in [id, 0] {
        let mut payload = vec![0x0c];
        payload.extend_from_slice(&id.to_le_bytes());
        probe.write_all(&frame(0, &payload)).await.unwrap();
        let (_, err) = within("等待 COM_PROCESS_KILL 错误", read_packet(&mut probe)).await;
        assert_eq!(&err[..9], b"\xff\x46\x04#HY000");
        assert_eq!(&err[9..], format!("Unknown thread id: {id}").as_bytes());
        probe.write_all(&frame(0, &[0x0e])).await.unwrap();
        assert_eq!(within("等待 PING", read_packet(&mut probe)).await.1[0], 0);
    }
    let databases: Vec<String> = observer.query("SHOW DATABASES").await.unwrap();
    assert!(!databases.iter().any(|name| name == "self_tail"));
    server.shutdown().await.unwrap();
}
