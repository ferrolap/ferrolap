//! MySQL listen loop, handshake, and connection lifetime.
//!
//! Serving and shutdown are separate from `ferrolapd`'s `run_with`, which
//! returns as soon as the process is assembled. [`MysqlFrontend::start`] binds
//! a socket and returns while the accept loop runs; [`MysqlServer::shutdown`]
//! stops it.
//!
//! Authentication (P5): the greeting offers `mysql_native_password` to every
//! user, AuthSwitch runs in opensrv, and the plugin, scramble and client
//! response are checked by [`QueryBackend::authenticate`]. opensrv is the
//! `ferrolap/opensrv` fork, which answers a failed login with 1045 / 28000 and
//! unrecognized commands with 1047. Upstream behavior that is still not
//! patched is listed in `docs/reference/compatibility-differences.md`.

use std::collections::HashSet;
use std::fs::File;
use std::future::Future;
use std::io::{self, IoSlice, Read};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_common::{
    Error, ErrorKind, MysqlConfig, OpsMetrics, QueryStatus, Result, StmtKind, WireProtocol,
};
use ferrolap_protocol::{
    ClientInfo, ConnectionEvent, Credential, IdentifierPolicyKind, ProtocolConnection,
    ProtocolStatement, QueryBackend, QueryBatchStream, QueryOutput, RejectReason, ScalarParam,
    SessionHandle, SessionOptions, ShutdownSignal, ShutdownWait, SqlDialectKind, StmtId,
};
use ferrolap_sql::split_statements;
use futures::StreamExt;
use opensrv_mysql::{
    AsyncMysqlIntermediary, AsyncMysqlShim, CapabilityFlags, Column, ColumnFlags, ColumnType,
    DisconnectHook, InitWriter, IntermediaryOptions, ListFieldsWriter, OkResponse, ParamParser,
    ParamValue, ProcessKillWriter, QueryResultWriter, RowWriter, StatementMetaWriter, ToMysqlValue,
    ValueInner,
};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::map_error_kind;
use crate::resultset::{MysqlCell, columns_for_schema, text_rows, typed_rows};
use crate::stmt_execute_fixup::{FixupRead, StmtExecuteFixup};

/// Upstream greeting scramble. `salt` must not return this fixed value.
const UPSTREAM_FIXED_SALT: [u8; SALT_LEN] = *b";X,po_k}>o6^Wz!/kM}N";
const SALT_LEN: usize = 20;
const NATIVE_PASSWORD: &str = "mysql_native_password";

/// A MySQL listener whose accept loop is already running.
///
/// Dropping the handle requests shutdown but does not wait for connection
/// tasks. Call [`Self::shutdown`] to wait until they have exited and any
/// sessions they opened have been closed.
#[derive(Debug)]
pub struct MysqlServer {
    local_addr: SocketAddr,
    shutdown: ShutdownSignal,
    join: Option<JoinHandle<Result<()>>>,
}

impl MysqlServer {
    /// Address the listener accepted. A bind to port 0 is resolved here.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Stop accepting, close any sessions opened by connection tasks, and wait
    /// until the accept loop finishes.
    pub async fn shutdown(mut self) -> Result<()> {
        self.shutdown.request();
        let Some(join) = self.join.take() else {
            return Ok(());
        };
        match join.await {
            Ok(result) => result,
            Err(err) => Err(Error::internal(format!(
                "mysql accept task panicked: {err}"
            ))),
        }
    }
}

impl Drop for MysqlServer {
    fn drop(&mut self) {
        self.shutdown.request();
    }
}

/// Session closes that must outlive the connection task that opened them.
///
/// `shutdown` joins these after the connection tasks themselves have exited.
/// Dropping a [`JoinHandle`] would detach the close, so the registry holds
/// every handle until [`CleanupRegistry::join_all`].
struct CleanupRegistry {
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl CleanupRegistry {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            tasks: Mutex::new(Vec::new()),
        })
    }

    fn push(&self, task: JoinHandle<()>) {
        lock_mutex(&self.tasks).push(task);
    }

    async fn join_all(&self) {
        loop {
            let batch = std::mem::take(&mut *lock_mutex(&self.tasks));
            if batch.is_empty() {
                break;
            }
            for task in batch {
                let _ = task.await;
            }
        }
    }
}

fn lock_mutex<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Per-connection handshake state shared by the opensrv shim and the task
/// that must close the session when that shim is finished.
struct ConnectionState {
    backend: Arc<dyn QueryBackend>,
    session: Mutex<Option<SessionHandle>>,
    cleanups: Arc<CleanupRegistry>,
    salt: [u8; SALT_LEN],
    connection: Arc<ProtocolConnection>,
    // 认证成功后置位，直至 opensrv 刷出握手应答。
    handshake_pending: AtomicBool,
    responding: AtomicBool,
    write_cancel: Mutex<Option<ShutdownWait>>,
    version: String,
    peer_host: String,
    /// 语句执行期间检测到客户端已断开（FIN、连接重置类错误、缓冲中完整的 COM_QUIT）时，
    /// 由 opensrv 的断连回调取消（Q12）。
    disconnect: CancellationToken,
    /// Tracks prepared parameter counts and rewrites all-NULL EXECUTE frames.
    stmt_fixup: Arc<StmtExecuteFixup>,
    /// 当前语句诊断区的警告数，写入结果集结束包（M9-4B 评审意见 1）。
    /// 每个命令开始时清零，只有 COM_QUERY / COM_STMT_EXECUTE 在执行后重新记录，
    /// 因此 PREPARE、FIELD_LIST、INIT_DB、PING 等命令的结束包不会带上一条语句的警告数。
    warning_count: AtomicU16,
}

impl ConnectionState {
    fn new(
        backend: Arc<dyn QueryBackend>,
        cleanups: Arc<CleanupRegistry>,
        salt: [u8; SALT_LEN],
        connect_id: u32,
        version: String,
        peer_host: String,
    ) -> Self {
        Self {
            backend,
            session: Mutex::new(None),
            cleanups,
            salt,
            connection: Arc::new(ProtocolConnection::new(connect_id)),
            handshake_pending: AtomicBool::new(false),
            responding: AtomicBool::new(false),
            write_cancel: Mutex::new(None),
            version,
            peer_host,
            disconnect: CancellationToken::new(),
            stmt_fixup: StmtExecuteFixup::new(),
            warning_count: AtomicU16::new(0),
        }
    }
    /// 命令开始：连接级警告数只属于本次命令，先清零。
    fn begin_command(&self) {
        self.warning_count.store(0, Ordering::Relaxed);
    }

    fn begin_query(&self, sql: &str) -> io::Result<ProtocolStatement<'_>> {
        let statement = self.connection.begin(sql).ok_or_else(connection_killed)?;
        *lock_mutex(&self.write_cancel) = Some(statement.cancel().cancelled());
        Ok(statement)
    }
}

impl Drop for ConnectionState {
    fn drop(&mut self) {
        // Abort skips `schedule_close` at the end of the connection task.
        // The handle is still here, and the cleanup task is independent of
        // this task's cancellation.
        schedule_close(self);
    }
}

struct MysqlShim {
    state: Arc<ConnectionState>,
}

#[async_trait]
impl<W> AsyncMysqlShim<W> for MysqlShim
where
    W: AsyncWrite + Send + Unpin,
{
    type Error = io::Error;

    fn version(&self) -> String {
        self.state.version.clone()
    }

    fn connect_id(&self) -> u32 {
        self.state.connection.id()
    }

    fn default_auth_plugin(&self) -> &str {
        NATIVE_PASSWORD
    }

    /// Every user, including unknown users, is offered the same plugin.
    /// AuthSwitch itself stays in upstream opensrv.
    async fn auth_plugin_for_username(&self, _user: &[u8]) -> &'static str {
        NATIVE_PASSWORD
    }

    fn salt(&self) -> [u8; SALT_LEN] {
        self.state.salt
    }

    /// Hand the wire bytes to the backend and open a session on success.
    ///
    /// The plugin name, the scramble and the client response go to
    /// [`QueryBackend::authenticate`] unchanged; this crate does not read
    /// `[[auth.users]]` or rebuild a password. The connection is accepted only
    /// if the backend accepts and the session opens. A failure answers
    /// 1045 / 28000 (the patched opensrv fork).
    async fn authenticate(
        &self,
        auth_plugin: &str,
        username: &[u8],
        salt: &[u8],
        auth_data: &[u8],
    ) -> bool {
        let Ok(user) = std::str::from_utf8(username) else {
            self.state
                .backend
                .on_connection_event(ConnectionEvent::Rejected(RejectReason::Invalid));
            return false;
        };
        let cred = Credential {
            user: user.to_owned(),
            password: String::new(),
            database: None,
            plugin: auth_plugin.to_owned(),
            scramble: salt.to_vec(),
            auth_data: auth_data.to_vec(),
        };
        let Ok(principal) = self.state.backend.authenticate(&cred).await else {
            self.state
                .backend
                .on_connection_event(ConnectionEvent::Rejected(RejectReason::AccessDenied));
            return false;
        };
        let options = SessionOptions {
            dialect: SqlDialectKind::MySql,
            ident_policy: IdentifierPolicyKind::MySql,
            client: ClientInfo {
                user: principal.user.clone(),
                host: self.state.peer_host.clone(),
            },
            initial_db: None,
        };
        self.state.connection.authenticated();
        match self
            .state
            .backend
            .open_protocol_session(principal, options, Arc::clone(&self.state.connection))
            .await
        {
            Ok(handle) => {
                *lock_mutex(&self.state.session) = Some(handle);
                self.state.handshake_pending.store(true, Ordering::Relaxed);
                true
            }
            Err(error) => {
                self.state
                    .backend
                    .on_connection_event(ConnectionEvent::Rejected(session_open_reject_reason(
                        &error,
                    )));
                false
            }
        }
    }

    async fn on_prepare<'a>(
        &'a mut self,
        query: &'a str,
        info: StatementMetaWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        self.state.begin_command();
        respond(&self.state, run_prepare(&self.state, query, info)).await
    }

    async fn on_execute<'a>(
        &'a mut self,
        id: u32,
        params: ParamParser<'a>,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        self.state.begin_command();
        respond(&self.state, run_execute(&self.state, id, params, results)).await
    }

    async fn on_close(&mut self, stmt: u32) {
        self.state.begin_command();
        self.state.stmt_fixup.forget(stmt);
        let session = lock_mutex(&self.state.session).as_ref().copied();
        if let Some(session) = session {
            let _ = self
                .state
                .backend
                .close_prepared(&session, StmtId(stmt))
                .await;
        }
    }

    async fn on_query<'a>(
        &'a mut self,
        query: &'a str,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        self.state.begin_command();
        respond(&self.state, run_query(&self.state, query, results)).await
    }

    async fn on_process_info<'a>(
        &'a mut self,
        results: QueryResultWriter<'a, W>,
    ) -> io::Result<()> {
        // on_query 会清零警告数。
        self.on_query("SHOW PROCESSLIST", results).await
    }

    async fn on_process_kill<'a>(
        &'a mut self,
        id: u32,
        writer: ProcessKillWriter<'a, W>,
    ) -> io::Result<()> {
        self.state.begin_command();
        respond(&self.state, run_process_kill(&self.state, id, writer)).await
    }

    async fn on_list_fields<'a>(
        &'a mut self,
        table: &'a str,
        wildcard: &'a str,
        writer: ListFieldsWriter<'a, W>,
    ) -> io::Result<()> {
        self.state.begin_command();
        match list_fields(&self.state, table, wildcard).await {
            Ok(columns) => writer.finish(&columns).await,
            Err(error) => {
                writer
                    .error(writer_error_kind(&error), error.message().as_bytes())
                    .await
            }
        }
    }

    async fn on_init<'a>(
        &'a mut self,
        schema: &'a str,
        writer: InitWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        self.state.begin_command();
        respond(&self.state, run_init_db(&self.state, schema, writer)).await
    }
}

async fn run_init_db<W: AsyncWrite + Send + Unpin>(
    state: &ConnectionState,
    schema: &str,
    writer: InitWriter<'_, W>,
) -> io::Result<()> {
    let mut statement = state.begin_query(schema)?;
    let session = (*lock_mutex(&state.session))
        .ok_or_else(|| io::Error::other("COM_INIT_DB received before a session was opened"))?;
    let result = tokio::select! {
        biased;
        () = statement.cancel().cancelled() => Err(interrupted()),
        result = state.backend.select_database(&session, schema) => result,
    };
    let result = if statement.finish() {
        Err(interrupted())
    } else {
        result
    };
    match result {
        Ok(()) => writer.ok().await,
        Err(error) => {
            writer
                .error(writer_error_kind(&error), wire_message(&error))
                .await?;
            if state.handshake_pending.load(Ordering::Relaxed) {
                // 握手与命令共用 on_init。错误包已写到无缓冲的连接写端，退出即可拒绝登录。
                return Err(io::Error::new(io::ErrorKind::ConnectionAborted, error));
            }
            Ok(())
        }
    }
}

async fn respond(
    state: &ConnectionState,
    response: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    // 断连时丢弃整个响应：正在执行的语句、结果流与挂起的写一并取消，剩余语句不再执行。
    // 返回错误让 opensrv 立即结束命令循环，不再 flush 或读后续命令；连接随后 close_session。
    // 写结果失败时响应任务返回错误，同样丢弃当前语句并结束连接。
    state.responding.store(true, Ordering::SeqCst);
    let result = tokio::select! {
        biased;
        () = state.disconnect.cancelled() => Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "client disconnected during query execution",
        )),
        result = response => result,
    };
    *lock_mutex(&state.write_cancel) = None;
    state.responding.store(false, Ordering::SeqCst);
    if let Err(error) = result
        && !error
            .get_ref()
            .is_some_and(|source| source.is::<InterruptedReply>())
    {
        return Err(error);
    }
    if state.connection.closing().is_requested() {
        // opensrv 已把 OK 或 ERR 写入 TCP，退出命令循环以防执行后续命令。
        return Err(connection_killed());
    }
    Ok(())
}

async fn run_process_kill<W>(
    state: &ConnectionState,
    id: u32,
    writer: ProcessKillWriter<'_, W>,
) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let sql = format!("KILL CONNECTION {id}");
    let mut account = StatementAccount::start(state, &sql);
    let mut statement = match state.begin_query(&sql) {
        Ok(statement) => statement,
        Err(error) => {
            account.settle(QueryStatus::Cancelled);
            return Err(error);
        }
    };
    account.arm(statement.cancel().clone());
    let session = *lock_mutex(&state.session);
    let result = if let Some(session) = session {
        tokio::select! {
            biased;
            () = statement.cancel().cancelled() => Err(interrupted()),
            result = state.backend.execute(&session, &sql) => result,
        }
    } else {
        Err(Error::internal(
            "COM_PROCESS_KILL received before a session was opened",
        ))
    };
    let result = if statement.finish() {
        Err(interrupted())
    } else {
        result
    };
    match result {
        Ok(_) => {
            writer.ok().await?;
            account.settle(QueryStatus::Ok);
            Ok(())
        }
        Err(error) => {
            account.settle_error(&error);
            writer
                .error(writer_error_kind(&error), wire_message(&error))
                .await
        }
    }
}

fn writer_error_kind(error: &Error) -> opensrv_mysql::ErrorKind {
    // fork 的命令写入器只接受错误枚举，枚举缺少 3024，因此降级为 1105。
    match map_error_kind(error.kind()).errno {
        3024 => opensrv_mysql::ErrorKind::ER_UNKNOWN_ERROR,
        errno => opensrv_mysql::ErrorKind::from(errno),
    }
}

async fn list_fields(state: &ConnectionState, table: &str, wildcard: &str) -> Result<Vec<Column>> {
    let session = lock_mutex(&state.session)
        .as_ref()
        .copied()
        .ok_or_else(|| Error::internal("COM_FIELD_LIST received before a session was opened"))?;
    // 使用会话当前库，按协议传入的完整表名查找。
    let (table, schema) = state.backend.table_schema(&session, None, table).await?;
    let mut columns = opensrv_columns(&schema, &table)?;
    columns.retain(|column| matches_field_list_pattern(&column.column, wildcard));
    Ok(columns)
}

fn matches_field_list_pattern(name: &str, wildcard: &str) -> bool {
    use ferrolap_sql::{Ident, IdentifierPolicy, MySqlPolicy};

    #[derive(Clone, Copy)]
    enum Token {
        Any,
        One,
        Literal(char),
    }

    if wildcard.is_empty() {
        return true;
    }
    let mut pattern = wildcard.chars();
    let mut tokens = Vec::new();
    while let Some(ch) = pattern.next() {
        tokens.push(match ch {
            '%' => Token::Any,
            '_' => Token::One,
            '\\' => Token::Literal(pattern.next().unwrap_or('\\')),
            ch => Token::Literal(ch),
        });
    }

    let name: Vec<_> = name.chars().collect();
    let (mut column, mut token) = (0, 0);
    let mut retry = None;
    while column < name.len() {
        match tokens.get(token) {
            Some(Token::Any) => {
                token += 1;
                retry = Some((column, token));
            }
            Some(Token::One) => {
                column += 1;
                token += 1;
            }
            // 字面字符沿用标识符的大小写比较，通配符按原始字符计数。
            Some(Token::Literal(ch))
                if *ch == name[column]
                    || MySqlPolicy.column_matches(
                        &Ident::unquoted(ch.to_string()),
                        &name[column].to_string(),
                    ) =>
            {
                column += 1;
                token += 1;
            }
            _ => match retry.as_mut() {
                Some((matched, after_percent)) => {
                    // 让最近的百分号多匹配一个字符，再比较后续模式。
                    *matched += 1;
                    (column, token) = (*matched, *after_percent);
                }
                None => return false,
            },
        }
    }
    tokens[token..]
        .iter()
        .all(|token| matches!(token, Token::Any))
}

#[cfg(test)]
#[test]
fn 字段列表通配符按字符匹配() {
    for (name, pattern, expected) in [
        ("任意", "", true),
        ("", "", true),
        ("", "%%", true),
        ("", "_", false),
        ("a中é", "A_É", true),
        ("a中文é", "A_É", false),
        ("列名", "_%", true),
        ("abbbac", "%a%c", true),
        ("abc", "a%d", false),
        ("a%b_c", r"a\%b\_c", true),
        ("axb_c", r"a\%b\_c", false),
        (r"a\b", r"a\\b", true),
        ("a\\", "a\\", true),
    ] {
        assert_eq!(
            matches_field_list_pattern(name, pattern),
            expected,
            "{name:?}, {pattern:?}"
        );
    }
}

/// 在协议层拆开 COM_QUERY：逐条 `execute`，按序写结果集。
///
/// 客户端未声明 `CLIENT_MULTI_STATEMENTS` 却发来多条语句时整段拒绝，一条也不执行。
/// 中途失败时已成功的结果仍发出，随后跟 ERR，停止后续语句。
fn connection_killed() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "connection killed")
}

const INTERRUPTED_WRITE_TIMEOUT: Duration = Duration::from_secs(1);
const INTERRUPTED: &str = "Query execution was interrupted";

fn interrupted() -> Error {
    Error::new(ErrorKind::Cancelled, INTERRUPTED)
}

fn wire_message(error: &Error) -> &[u8] {
    if error.kind() == &ErrorKind::Cancelled {
        INTERRUPTED.as_bytes()
    } else {
        error.message().as_bytes()
    }
}

/// 一条语句的协议层计数守卫。析构时记一次终态，提前返回和任务被丢掉也会记账。
struct StatementAccount {
    backend: Arc<dyn QueryBackend>,
    kind: StmtKind,
    started: tokio::time::Instant,
    status: Option<QueryStatus>,
    disconnect: CancellationToken,
    closing: ShutdownSignal,
    cancel: Option<ShutdownSignal>,
}

impl StatementAccount {
    fn start(state: &ConnectionState, sql: &str) -> Self {
        Self {
            backend: Arc::clone(&state.backend),
            kind: ferrolap_sql::statement_kind(sql),
            started: tokio::time::Instant::now(),
            status: None,
            disconnect: state.disconnect.clone(),
            closing: state.connection.closing().clone(),
            cancel: None,
        }
    }

    /// 多语句拆开后，按这一条的文本重新分类。
    fn retarget(&mut self, sql: &str) {
        self.kind = ferrolap_sql::statement_kind(sql);
    }

    fn arm(&mut self, cancel: ShutdownSignal) {
        self.cancel = Some(cancel);
    }

    fn settle(&mut self, status: QueryStatus) {
        self.status = Some(status);
    }

    fn settle_error(&mut self, error: &Error) {
        self.settle(OpsMetrics::query_status(error.kind()));
    }

    fn cancelled(&self) -> bool {
        self.disconnect.is_cancelled()
            || self.closing.is_requested()
            || self
                .cancel
                .as_ref()
                .is_some_and(ShutdownSignal::is_requested)
    }
}

impl Drop for StatementAccount {
    fn drop(&mut self) {
        let status = self.status.unwrap_or(if self.cancelled() {
            QueryStatus::Cancelled
        } else {
            QueryStatus::Error
        });
        self.backend.on_statement_finished(
            WireProtocol::Mysql,
            self.kind,
            status,
            self.started.elapsed(),
        );
    }
}

async fn run_prepare<W>(
    state: &ConnectionState,
    query: &str,
    info: StatementMetaWriter<'_, W>,
) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let mut account = StatementAccount::start(state, query);
    let mut statement = match state.begin_query(query) {
        Ok(statement) => statement,
        Err(error) => {
            account.settle(QueryStatus::Cancelled);
            return Err(error);
        }
    };
    account.arm(statement.cancel().clone());
    let session = lock_mutex(&state.session).as_ref().copied();
    let Some(session) = session else {
        let error = Error::internal("COM_STMT_PREPARE received before a session was opened");
        account.settle_error(&error);
        let _ = statement.finish();
        return info
            .error(writer_error_kind(&error), wire_message(&error))
            .await;
    };
    let output = tokio::select! {
        biased;
        () = statement.cancel().cancelled() => Err(interrupted()),
        result = state.backend.prepare(&session, query) => result,
    };
    if statement.finish() {
        let error = interrupted();
        account.settle(QueryStatus::Cancelled);
        return info
            .error(writer_error_kind(&error), wire_message(&error))
            .await;
    }
    match output {
        Ok(prepared) => {
            let params = placeholder_param_columns(prepared.param_count);
            let columns = match opensrv_columns(prepared.columns.as_ref(), "") {
                Ok(columns) => columns,
                Err(error) => {
                    account.settle_error(&error);
                    return info
                        .error(writer_error_kind(&error), wire_message(&error))
                        .await;
                }
            };
            state
                .stmt_fixup
                .record_prepare(prepared.id.0, prepared.param_count);
            info.reply(prepared.id.0, &params, &columns).await?;
            account.settle(QueryStatus::Ok);
            Ok(())
        }
        Err(error) => {
            account.settle_error(&error);
            info.error(writer_error_kind(&error), wire_message(&error))
                .await
        }
    }
}

async fn run_execute<W>(
    state: &ConnectionState,
    id: u32,
    params: ParamParser<'_>,
    results: QueryResultWriter<'_, W>,
) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let sql = format!("/* COM_STMT_EXECUTE {id} */");
    let mut account = StatementAccount::start(state, &sql);
    let mut statement = match state.begin_query(&sql) {
        Ok(statement) => statement,
        Err(error) => {
            account.settle(QueryStatus::Cancelled);
            return Err(error);
        }
    };
    account.arm(statement.cancel().clone());
    let session = lock_mutex(&state.session).as_ref().copied();
    let Some(session) = session else {
        return write_statement_error(
            results,
            &mut statement,
            &mut account,
            &Error::internal("COM_STMT_EXECUTE received before a session was opened"),
        )
        .await;
    };
    if state.stmt_fixup.take_missing_type_error(id) {
        return write_statement_error(
            results,
            &mut statement,
            &mut account,
            &Error::invalid_argument(
                "prepared statement parameter types are required when any parameter is non-NULL",
            ),
        )
        .await;
    }
    let bound = match map_execute_params(params) {
        Ok(bound) => bound,
        Err(error) => {
            return write_statement_error(results, &mut statement, &mut account, &error).await;
        }
    };
    let output = tokio::select! {
        biased;
        () = statement.cancel().cancelled() => Err(interrupted()),
        result = state.backend.execute_prepared(&session, StmtId(id), bound) => result,
    };
    record_warning_count(state, &session);
    match output {
        Ok(output) => {
            write_output_typed(results, output, false, &mut statement, &mut account).await?;
            Ok(())
        }
        Err(error) => write_statement_error(results, &mut statement, &mut account, &error).await,
    }
}

fn placeholder_param_columns(param_count: u16) -> Vec<Column> {
    (0..param_count)
        .map(|index| Column {
            table: String::new(),
            column: format!("?{}", index + 1),
            collen: 0,
            coltype: ColumnType::MYSQL_TYPE_VAR_STRING,
            colflags: ColumnFlags::empty(),
            charset: 45,
            decimals: 0,
        })
        .collect()
}

fn map_execute_params(params: ParamParser<'_>) -> Result<Vec<ScalarParam>> {
    let mut bound = Vec::new();
    for param in params {
        bound.push(map_param_value(param)?);
    }
    Ok(bound)
}

fn map_param_value(param: ParamValue<'_>) -> Result<ScalarParam> {
    match param.value.into_inner() {
        ValueInner::NULL => Ok(ScalarParam::Null),
        ValueInner::Int(value) => Ok(ScalarParam::Int64(value)),
        ValueInner::UInt(value) => {
            if value > i64::MAX as u64 {
                Err(Error::unsupported(format!(
                    "prepared parameter unsigned value {value} exceeds Int64"
                )))
            } else {
                Ok(ScalarParam::Int64(value as i64))
            }
        }
        ValueInner::Bytes(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => Ok(ScalarParam::Utf8(text.to_owned())),
            Err(_) => Ok(ScalarParam::Binary(bytes.to_vec())),
        },
        ValueInner::Double(value) => Ok(ScalarParam::Float64(value)),
        ValueInner::Date(bytes) => Ok(ScalarParam::Date(decode_mysql_date(bytes)?)),
        ValueInner::Time(_) => Err(Error::unsupported(
            "prepared parameter type TIME is not supported",
        )),
        ValueInner::Datetime(bytes) => Ok(ScalarParam::Datetime(decode_mysql_datetime(bytes)?)),
    }
}

const MYSQL_DATE_MIN_YEAR: i64 = 1000;
const MYSQL_DATE_MAX_YEAR: i64 = 9999;

fn decode_mysql_date(bytes: &[u8]) -> Result<i32> {
    if bytes.is_empty() {
        return Err(Error::unsupported(
            "prepared parameter DATE zero date is not supported",
        ));
    }
    if bytes.len() != 4 {
        return Err(Error::invalid_argument(format!(
            "prepared parameter DATE payload length {} is invalid",
            bytes.len()
        )));
    }
    let year = i64::from(u16::from_le_bytes([bytes[0], bytes[1]]));
    let month = u32::from(bytes[2]);
    let day = u32::from(bytes[3]);
    validate_mysql_date(year, month, day)?;
    let days = crate::resultset::days_from_civil(year, month, day);
    i32::try_from(days).map_err(|_| {
        Error::invalid_argument(format!(
            "prepared parameter DATE {year:04}-{month:02}-{day:02} overflows Date32"
        ))
    })
}

fn decode_mysql_datetime(bytes: &[u8]) -> Result<i64> {
    if bytes.is_empty() {
        return Err(Error::unsupported(
            "prepared parameter DATETIME zero value is not supported",
        ));
    }
    if ![4, 7, 11].contains(&bytes.len()) {
        return Err(Error::invalid_argument(format!(
            "prepared parameter DATETIME/TIMESTAMP payload length {} is invalid",
            bytes.len()
        )));
    }
    let year = i64::from(u16::from_le_bytes([bytes[0], bytes[1]]));
    let month = u32::from(bytes[2]);
    let day = u32::from(bytes[3]);
    validate_mysql_date(year, month, day)?;
    let (hour, minute, second, micros) = if bytes.len() == 4 {
        (0u32, 0u32, 0u32, 0u32)
    } else {
        let hour = u32::from(bytes[4]);
        let minute = u32::from(bytes[5]);
        let second = u32::from(bytes[6]);
        if hour > 23 || minute > 59 || second > 59 {
            return Err(Error::unsupported(format!(
                "prepared parameter DATETIME/TIMESTAMP time {hour:02}:{minute:02}:{second:02} is invalid"
            )));
        }
        let micros = if bytes.len() == 11 {
            u32::from_le_bytes([bytes[7], bytes[8], bytes[9], bytes[10]])
        } else {
            0
        };
        if micros >= 1_000_000 {
            return Err(Error::unsupported(format!(
                "prepared parameter DATETIME/TIMESTAMP fractional seconds {micros} are invalid"
            )));
        }
        (hour, minute, second, micros)
    };
    let days = crate::resultset::days_from_civil(year, month, day);
    days.checked_mul(86_400_000_000)
        .and_then(|base| {
            base.checked_add(
                i64::from(hour) * 3_600_000_000
                    + i64::from(minute) * 60_000_000
                    + i64::from(second) * 1_000_000
                    + i64::from(micros),
            )
        })
        .ok_or_else(|| {
            Error::invalid_argument(
                "prepared parameter DATETIME/TIMESTAMP overflows microsecond range",
            )
        })
}

fn validate_mysql_date(year: i64, month: u32, day: u32) -> Result<()> {
    if !(MYSQL_DATE_MIN_YEAR..=MYSQL_DATE_MAX_YEAR).contains(&year) {
        return Err(Error::unsupported(format!(
            "DATE year {year} is outside the MySQL DATE range 1000-01-01 through 9999-12-31"
        )));
    }
    if !(1..=12).contains(&month) || day == 0 {
        return Err(Error::unsupported(format!(
            "prepared parameter DATE {year:04}-{month:02}-{day:02} is invalid"
        )));
    }
    let days = crate::resultset::days_from_civil(year, month, day);
    let (y2, m2, d2) = crate::resultset::civil_ymd(days);
    if y2 != year || m2 != month || d2 != day {
        return Err(Error::unsupported(format!(
            "prepared parameter DATE {year:04}-{month:02}-{day:02} is invalid"
        )));
    }
    Ok(())
}

async fn write_output_typed<'a, W>(
    results: QueryResultWriter<'a, W>,
    output: QueryOutput,
    more: bool,
    statement: &mut ProtocolStatement<'_>,
    account: &mut StatementAccount,
) -> io::Result<Option<QueryResultWriter<'a, W>>>
where
    W: AsyncWrite + Send + Unpin,
{
    match output {
        QueryOutput::Affected {
            rows,
            last_insert_id,
            warnings,
        } => {
            let ok = OkResponse {
                affected_rows: rows,
                last_insert_id: last_insert_id.unwrap_or(0),
                warnings,
                ..OkResponse::default()
            };
            if statement.finish() {
                account.settle(QueryStatus::Cancelled);
                write_error(results, &interrupted()).await?;
                return Ok(None);
            }
            if more {
                let next = results.complete_one(ok).await?;
                account.settle(QueryStatus::Ok);
                Ok(Some(next))
            } else {
                results.completed(ok).await?;
                account.settle(QueryStatus::Ok);
                Ok(None)
            }
        }
        QueryOutput::Rows { schema, mut stream } => {
            let columns = match opensrv_columns(schema.as_ref(), "") {
                Ok(columns) => columns,
                Err(error) => {
                    write_statement_error(results, statement, account, &error).await?;
                    return Ok(None);
                }
            };
            let mut writer =
                write_while_streaming(results.start(&columns), statement.cancel(), &mut stream)
                    .await?;
            let result = loop {
                let batch = tokio::select! {
                    biased;
                    () = statement.cancel().cancelled() => break Err(interrupted()),
                    batch = stream.next() => batch,
                };
                let Some(batch) = batch else {
                    break Ok(());
                };
                let rows = match batch.and_then(|batch| typed_rows(&batch)) {
                    Ok(rows) => rows,
                    Err(error) => break Err(error),
                };
                for row in rows {
                    if statement.cancel().is_requested() {
                        break;
                    }
                    for value in row {
                        write_typed_col(&mut writer, value)?;
                    }
                    write_while_streaming(writer.end_row(), statement.cancel(), &mut stream)
                        .await?;
                }
            };
            drop(stream);
            let result = if statement.finish() {
                Err(interrupted())
            } else {
                result
            };
            if let Err(error) = result {
                account.settle_error(&error);
                let mapped = map_error_kind(error.kind());
                writer
                    .finish_error_with(
                        mapped.errno,
                        mapped.sqlstate.as_bytes(),
                        wire_message(&error),
                    )
                    .await?;
                return Ok(None);
            }
            if more {
                let next = writer.finish_one().await?;
                account.settle(QueryStatus::Ok);
                Ok(Some(next))
            } else {
                writer.finish().await?;
                account.settle(QueryStatus::Ok);
                Ok(None)
            }
        }
    }
}

fn write_typed_col<W>(writer: &mut RowWriter<'_, '_, W>, cell: MysqlCell) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    match cell {
        MysqlCell::Null => writer.write_col(None::<i64>),
        MysqlCell::Bool(value) => writer.write_col(i8::from(value)),
        MysqlCell::Int8(value) => writer.write_col(value),
        MysqlCell::Int16(value) => writer.write_col(value),
        MysqlCell::Int32(value) => writer.write_col(value),
        MysqlCell::Int64(value) => writer.write_col(value),
        MysqlCell::UInt8(value) => writer.write_col(value),
        MysqlCell::UInt16(value) => writer.write_col(value),
        MysqlCell::UInt32(value) => writer.write_col(value),
        MysqlCell::UInt64(value) => writer.write_col(value),
        MysqlCell::Float32(value) => writer.write_col(value),
        MysqlCell::Float64(value) => writer.write_col(value),
        MysqlCell::Bytes(value) => writer.write_col(value),
        MysqlCell::Date(days) => writer.write_col(BinDate::from_days(days)),
        MysqlCell::Datetime(micros) => writer.write_col(BinDateTime::from_micros(micros)),
    }
}

/// Binary / text encoder for a MySQL `DATE` cell without pulling in chrono.
struct BinDate {
    year: u16,
    month: u8,
    day: u8,
}

impl BinDate {
    fn from_days(days: i32) -> Self {
        let (year, month, day) = crate::resultset::civil_ymd(i64::from(days));
        Self {
            year: year as u16,
            month: month as u8,
            day: day as u8,
        }
    }
}

impl ToMysqlValue for BinDate {
    fn to_mysql_text<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        let text = format!("{:04}-{:02}-{:02}", self.year, self.month, self.day);
        write_lenenc_str(w, text.as_bytes())
    }

    fn to_mysql_bin<W: std::io::Write>(&self, w: &mut W, c: &Column) -> io::Result<()> {
        match c.coltype {
            ColumnType::MYSQL_TYPE_DATE => {
                w.write_all(&[4u8])?;
                w.write_all(&self.year.to_le_bytes())?;
                w.write_all(&[self.month, self.day])?;
                Ok(())
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("tried to use DATE as {:?}", c.coltype),
            )),
        }
    }
}

/// Binary / text encoder for a MySQL `DATETIME` cell without pulling in chrono.
struct BinDateTime {
    year: u16,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    micros: u32,
}

impl BinDateTime {
    fn from_micros(micros: i64) -> Self {
        let days = micros.div_euclid(86_400_000_000);
        let of_day = micros.rem_euclid(86_400_000_000);
        let seconds = of_day / 1_000_000;
        let fraction = (of_day % 1_000_000) as u32;
        let (year, month, day) = crate::resultset::civil_ymd(days);
        Self {
            year: year as u16,
            month: month as u8,
            day: day as u8,
            hour: (seconds / 3600) as u8,
            minute: (seconds / 60 % 60) as u8,
            second: (seconds % 60) as u8,
            micros: fraction,
        }
    }
}

impl ToMysqlValue for BinDateTime {
    fn to_mysql_text<W: std::io::Write>(&self, w: &mut W) -> io::Result<()> {
        let mut text = format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            self.year, self.month, self.day, self.hour, self.minute, self.second
        );
        if self.micros != 0 {
            text.push_str(&format!(".{:06}", self.micros));
        }
        write_lenenc_str(w, text.as_bytes())
    }

    fn to_mysql_bin<W: std::io::Write>(&self, w: &mut W, c: &Column) -> io::Result<()> {
        match c.coltype {
            ColumnType::MYSQL_TYPE_DATETIME | ColumnType::MYSQL_TYPE_TIMESTAMP => {
                if self.micros != 0 {
                    w.write_all(&[11u8])?;
                } else {
                    w.write_all(&[7u8])?;
                }
                w.write_all(&self.year.to_le_bytes())?;
                w.write_all(&[self.month, self.day, self.hour, self.minute, self.second])?;
                if self.micros != 0 {
                    w.write_all(&self.micros.to_le_bytes())?;
                }
                Ok(())
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("tried to use DATETIME as {:?}", c.coltype),
            )),
        }
    }
}

fn write_lenenc_str<W: std::io::Write>(w: &mut W, bytes: &[u8]) -> io::Result<()> {
    let len = bytes.len() as u64;
    if len < 251 {
        w.write_all(&[len as u8])?;
    } else if len < 1 << 16 {
        w.write_all(&[0xfc])?;
        w.write_all(&(len as u16).to_le_bytes())?;
    } else if len < 1 << 24 {
        w.write_all(&[0xfd])?;
        w.write_all(&(len as u32).to_le_bytes()[..3])?;
    } else {
        w.write_all(&[0xfe])?;
        w.write_all(&len.to_le_bytes())?;
    }
    w.write_all(bytes)
}

async fn run_query<W>(
    state: &ConnectionState,
    query: &str,
    mut results: QueryResultWriter<'_, W>,
) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let mut account = StatementAccount::start(state, query);
    let mut statement = match state.begin_query(query) {
        Ok(statement) => statement,
        Err(error) => {
            account.settle(QueryStatus::Cancelled);
            return Err(error);
        }
    };
    account.arm(statement.cancel().clone());
    let allow_multi = results
        .client_capabilities()
        .contains(CapabilityFlags::CLIENT_MULTI_STATEMENTS);
    let split = split_statements(query);
    if split.statements.is_empty() {
        let error = split
            .error
            .unwrap_or_else(|| Error::parse("expected a SQL statement"));
        return write_statement_error(results, &mut statement, &mut account, &error).await;
    }
    let is_multi = split.statements.len() > 1 || split.error.is_some();
    if is_multi && !allow_multi {
        return write_statement_error(
            results,
            &mut statement,
            &mut account,
            &Error::unsupported("multiple statements require CLIENT_MULTI_STATEMENTS"),
        )
        .await;
    }
    let session = lock_mutex(&state.session).as_ref().copied();
    let Some(session) = session else {
        return write_statement_error(
            results,
            &mut statement,
            &mut account,
            &Error::internal("COM_QUERY received before a session was opened"),
        )
        .await;
    };
    let last = split.statements.len() - 1;
    let trailing_error = split.error.is_some();
    for (index, (sql, original)) in split.statements.iter().zip(split.originals).enumerate() {
        let more = index < last || trailing_error;
        if index > 0 {
            account = StatementAccount::start(state, original);
            statement = match state.begin_query(original) {
                Ok(statement) => statement,
                Err(error) => {
                    account.settle(QueryStatus::Cancelled);
                    return Err(error);
                }
            };
        } else if is_multi {
            statement.set_sql(original);
            account.retarget(original);
        }
        account.arm(statement.cancel().clone());
        let output = tokio::select! {
            biased;
            () = statement.cancel().cancelled() => Err(interrupted()),
            result = state.backend.execute(&session, sql) => result,
        };
        record_warning_count(state, &session);
        let more = more && !state.connection.closing().is_requested();
        match output {
            Ok(output) => {
                match write_output(results, output, more, &mut statement, &mut account).await? {
                    Some(mut next) => {
                        // 上一条的 OK / EOF 默认延后到下一个结果集才写；这里先写出，
                        // 写失败即返回，剩余语句不再执行。
                        next.flush_pending_more().await?;
                        results = next;
                    }
                    None => return Ok(()),
                }
            }
            Err(error) => {
                return write_statement_error(results, &mut statement, &mut account, &error).await;
            }
        }
    }
    if let Some(error) = split.error {
        let sql = split.error_sql.unwrap_or(query);
        account = StatementAccount::start(state, sql);
        statement = match state.begin_query(sql) {
            Ok(statement) => statement,
            Err(io_error) => {
                account.settle(QueryStatus::Cancelled);
                return Err(io_error);
            }
        };
        account.arm(statement.cancel().clone());
        return write_statement_error(results, &mut statement, &mut account, &error).await;
    }
    Ok(())
}

async fn write_statement_error<W>(
    results: QueryResultWriter<'_, W>,
    statement: &mut ProtocolStatement<'_>,
    account: &mut StatementAccount,
    error: &Error,
) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let interrupted_error;
    let reported = if statement.finish() {
        interrupted_error = interrupted();
        &interrupted_error
    } else {
        error
    };
    account.settle_error(reported);
    write_error(results, reported).await
}

async fn write_error<W>(results: QueryResultWriter<'_, W>, error: &Error) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let mapped = map_error_kind(error.kind());
    results
        .error_with(
            mapped.errno,
            mapped.sqlstate.as_bytes(),
            wire_message(error),
        )
        .await
}

async fn write_output<'a, W>(
    results: QueryResultWriter<'a, W>,
    output: QueryOutput,
    more: bool,
    statement: &mut ProtocolStatement<'_>,
    account: &mut StatementAccount,
) -> io::Result<Option<QueryResultWriter<'a, W>>>
where
    W: AsyncWrite + Send + Unpin,
{
    match output {
        QueryOutput::Affected {
            rows,
            last_insert_id,
            warnings,
        } => {
            let ok = OkResponse {
                affected_rows: rows,
                last_insert_id: last_insert_id.unwrap_or(0),
                warnings,
                ..OkResponse::default()
            };
            // 提交结束包前在活动锁内检查取消并注销。随后到达的 KILL QUERY
            // 看到的是空闲连接，即使结束包还在等待套接字可写。
            if statement.finish() {
                account.settle(QueryStatus::Cancelled);
                write_error(results, &interrupted()).await?;
                return Ok(None);
            }
            if more {
                let next = results.complete_one(ok).await?;
                account.settle(QueryStatus::Ok);
                Ok(Some(next))
            } else {
                results.completed(ok).await?;
                account.settle(QueryStatus::Ok);
                Ok(None)
            }
        }
        QueryOutput::Rows { schema, mut stream } => {
            let columns = match opensrv_columns(schema.as_ref(), "") {
                Ok(columns) => columns,
                Err(error) => {
                    write_statement_error(results, statement, account, &error).await?;
                    return Ok(None);
                }
            };
            let mut writer =
                write_while_streaming(results.start(&columns), statement.cancel(), &mut stream)
                    .await?;
            let result = loop {
                let batch = tokio::select! {
                    biased;
                    () = statement.cancel().cancelled() => break Err(interrupted()),
                    batch = stream.next() => batch,
                };
                let Some(batch) = batch else {
                    break Ok(());
                };
                let rows = match batch.and_then(|batch| text_rows(&batch)) {
                    Ok(rows) => rows,
                    Err(error) => break Err(error),
                };
                for row in rows {
                    if statement.cancel().is_requested() {
                        break;
                    }
                    for value in row {
                        match value {
                            None => writer.write_col(None::<&[u8]>)?,
                            Some(bytes) => writer.write_col(bytes.as_slice())?,
                        }
                    }
                    write_while_streaming(writer.end_row(), statement.cancel(), &mut stream)
                        .await?;
                }
            };
            drop(stream);
            let result = if statement.finish() {
                Err(interrupted())
            } else {
                result
            };
            if let Err(error) = result {
                account.settle_error(&error);
                let mapped = map_error_kind(error.kind());
                writer
                    .finish_error_with(
                        mapped.errno,
                        mapped.sqlstate.as_bytes(),
                        wire_message(&error),
                    )
                    .await?;
                return Ok(None);
            }
            if more {
                let next = writer.finish_one().await?;
                account.settle(QueryStatus::Ok);
                Ok(Some(next))
            } else {
                writer.finish().await?;
                account.settle(QueryStatus::Ok);
                Ok(None)
            }
        }
    }
}

async fn write_while_streaming<T>(
    write: impl Future<Output = io::Result<T>>,
    cancel: &ShutdownSignal,
    stream: &mut QueryBatchStream,
) -> io::Result<T> {
    tokio::pin!(write);
    tokio::select! {
        biased;
        () = cancel.cancelled() => {
            // 立即释放查询结果流，取消包可以继续等待对端接收。
            *stream = futures::stream::empty().boxed();
            write.await
        }
        result = &mut write => result,
    }
}

fn opensrv_columns(schema: &arrow::datatypes::Schema, table: &str) -> Result<Vec<Column>> {
    columns_for_schema(schema)?
        .into_iter()
        .map(|column| {
            let coltype = ColumnType::try_from(column.column_type.type_code).map_err(|code| {
                Error::internal(format!("unknown MySQL column type code {code}"))
            })?;
            Ok(Column {
                table: table.to_owned(),
                column: column.name,
                collen: column.column_type.length,
                coltype,
                colflags: ColumnFlags::from_bits_truncate(column.flags),
                charset: column.column_type.charset,
                decimals: column.decimals,
            })
        })
        .collect()
}

/// 为每条连接生成问候包和 AuthSwitchRequest 共用的随机 scramble。
fn random_salt() -> io::Result<[u8; SALT_LEN]> {
    let mut salt = [0u8; SALT_LEN];
    let mut file = File::open("/dev/urandom")?;
    for _ in 0..8 {
        file.read_exact(&mut salt)?;
        for byte in &mut salt {
            // 掩码后拒绝 NUL 和美元符号，使各合法值的概率相同。
            *byte &= 0x7f;
            while *byte == 0 || *byte == b'$' {
                file.read_exact(std::slice::from_mut(byte))?;
                *byte &= 0x7f;
            }
        }
        if salt != UPSTREAM_FIXED_SALT {
            return Ok(salt);
        }
    }
    Err(io::Error::other(
        "failed to draw a per-connection mysql scramble",
    ))
}

/// Move an open session onto a task that `shutdown` waits for.
///
/// The hand-off does not await. Aborting the connection task afterwards
/// cannot drop the handle: the cleanup task already owns it, and the
/// registry keeps the [`JoinHandle`].
fn schedule_close(state: &ConnectionState) {
    state.connection.retire();
    let session = lock_mutex(&state.session).take();
    let Some(session) = session else {
        return;
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let backend = Arc::clone(&state.backend);
    let task = runtime.spawn(async move {
        backend.close_session(session).await;
    });
    state.cleanups.push(task);
}

/// 表示取消响应已完整写出，命令循环可以继续读取下一条命令。
#[derive(Debug)]
struct InterruptedReply;

impl std::fmt::Display for InterruptedReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(INTERRUPTED)
    }
}

impl std::error::Error for InterruptedReply {}

/// 在无缓冲的连接写端检查取消，覆盖列头、行、结束包和错误包。
/// 记录语句执行后的会话警告数，供结束包回填。
fn record_warning_count(state: &ConnectionState, session: &SessionHandle) {
    let count = state.backend.session_warning_count(session);
    state.warning_count.store(count, Ordering::Relaxed);
}

struct QueryWrite<W> {
    inner: W,
    state: Arc<ConnectionState>,
    remaining: usize,
    continuation: bool,
    interruption: Option<(Vec<u8>, usize)>,
    interruption_deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    /// 已决定写出、尚未写完的字节。
    pending: Vec<u8>,
    pending_offset: usize,
    /// 暂存的最后一个完整包：可能是结束包，等下一个包或 flush 时再决定是否回填警告数。
    held: Vec<u8>,
    /// 正在拼装的包。
    assembling: Vec<u8>,
    assemble_need: usize,
    /// 延迟路径：包边界上只收到部分包头（不足 4 字节）时暂存的字节，凑齐后再解析长度。
    header_prefix: Vec<u8>,
    /// 直写路径：包边界处已直写但不足 4 字节的包头字节。
    direct_header: Vec<u8>,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for QueryWrite<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let this = self.get_mut();
        if this.delaying() {
            return this.poll_write_delayed(cx, buf);
        }
        this.poll_packet(cx, buf, |inner, cx| Pin::new(inner).poll_write(cx, buf))
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let Some(header) = bufs.iter().find(|buf| !buf.is_empty()) else {
            return Poll::Ready(Ok(0));
        };
        let this = self.get_mut();
        if this.delaying() {
            let flat: Vec<u8> = bufs.iter().flat_map(|buf| buf.iter().copied()).collect();
            return this.poll_write_delayed(cx, &flat);
        }
        this.poll_packet(cx, header, |inner, cx| {
            Pin::new(inner).poll_write_vectored(cx, bufs)
        })
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let writer = self.get_mut();
        if !writer.held.is_empty()
            || !writer.pending.is_empty()
            || !writer.assembling.is_empty()
            || !writer.header_prefix.is_empty()
        {
            // 命令结束时 opensrv flush：此时暂存的最后一个包就是响应的最后一个包。
            ready!(writer.poll_drain_pending(cx))?;
            // 若仍有未拼完的包（不完整的包头或负载），它排在暂存包之后，暂存包不是最后一个包，
            // 不能按结束包回填。
            let incomplete = !writer.assembling.is_empty() || !writer.header_prefix.is_empty();
            if incomplete {
                writer.release_held_unpatched();
            } else {
                writer.release_held();
            }
            // 未拼完的字节按原样写出，不丢弃；后续字节继续属于同一个包。
            if !writer.header_prefix.is_empty() {
                let prefix = std::mem::take(&mut writer.header_prefix);
                writer.pending.extend_from_slice(&prefix);
            }
            if !writer.assembling.is_empty() {
                let partial = std::mem::take(&mut writer.assembling);
                writer.pending.extend_from_slice(&partial);
                writer.assemble_need = 0;
            }
            ready!(writer.poll_drain_pending(cx))?;
            ready!(writer.poll_drain_pending(cx))?;
        }
        ready!(Pin::new(&mut writer.inner).poll_flush(cx))?;
        // opensrv 在认证应答发出后 flush，随后才进入命令循环。
        writer
            .state
            .handshake_pending
            .store(false, Ordering::Relaxed);
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

impl<W: AsyncWrite + Unpin> QueryWrite<W> {
    /// 有警告，或仍有暂存数据时，走延迟一个包的写出路径。
    fn delaying(&self) -> bool {
        self.state.warning_count.load(Ordering::Relaxed) != 0
            || !self.held.is_empty()
            || !self.pending.is_empty()
            || !self.assembling.is_empty()
            || !self.header_prefix.is_empty()
    }

    fn poll_drain_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.pending_offset < self.pending.len() {
            let written = ready!(
                Pin::new(&mut self.inner).poll_write(cx, &self.pending[self.pending_offset..])
            )?;
            if written == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.pending_offset += written;
        }
        self.pending.clear();
        self.pending_offset = 0;
        Poll::Ready(Ok(()))
    }

    /// 暂存的包已确定不是“尚未结束的最后一个包”，回填警告数后排入待写队列。
    fn release_held(&mut self) {
        if self.held.is_empty() {
            return;
        }
        let warnings = self.state.warning_count.load(Ordering::Relaxed);
        if warnings != 0 && !self.state.handshake_pending.load(Ordering::Relaxed) {
            patch_terminator_warnings(&mut self.held, warnings);
        }
        self.pending.extend_from_slice(&self.held);
        self.held.clear();
    }

    /// 放出暂存包但不回填警告数。
    fn release_held_unpatched(&mut self) {
        if self.held.is_empty() {
            return;
        }
        self.pending.extend_from_slice(&self.held);
        self.held.clear();
    }

    /// 取消发生在逻辑消息边界时，先把暂存的完整包按取消响应的序号之前写出。
    fn poll_interrupted_delayed(
        &mut self,
        cx: &mut Context<'_>,
        header: &[u8],
    ) -> Poll<io::Result<usize>> {
        let deadline = self
            .interruption_deadline
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(INTERRUPTED_WRITE_TIMEOUT)));
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "发送查询取消响应超时",
            )));
        }
        ready!(self.poll_drain_pending(cx))?;
        self.release_held();
        ready!(self.poll_drain_pending(cx))?;
        let (packet, offset) = self
            .interruption
            .get_or_insert_with(|| interrupted_packet(header[3]));
        while *offset < packet.len() {
            let written = ready!(Pin::new(&mut self.inner).poll_write(cx, &packet[*offset..]))?;
            if written == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            *offset += written;
        }
        self.interruption = None;
        self.interruption_deadline = None;
        Poll::Ready(Err(io::Error::other(InterruptedReply)))
    }

    fn poll_write_delayed(&mut self, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        // 先尽量写出已排队的字节；写不出去时把背压传回调用方。
        if self.pending_offset < self.pending.len() {
            ready!(self.poll_drain_pending(cx))?;
        }
        let cancelled = lock_mutex(&self.state.write_cancel)
            .as_mut()
            .is_some_and(|wait| {
                self.interruption_deadline.is_some() || Pin::new(wait).poll(cx).is_ready()
            });
        if cancelled {
            let deadline = self
                .interruption_deadline
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(INTERRUPTED_WRITE_TIMEOUT)));
            if deadline.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "发送查询取消响应超时",
                )));
            }
        }
        if cancelled
            && self.remaining == 0
            && !self.continuation
            && self.header_prefix.is_empty()
            && buf.len() >= 4
        {
            return self.poll_interrupted_delayed(cx, buf);
        }

        // 与直写路径相同的包边界跟踪。
        if self.remaining == 0 {
            // 包头可能被拆开写出：先暂存不足 4 字节的部分，凑齐后再解析长度，
            // 不直写，避免后续字节被当成新包头。
            let prefix = self.header_prefix.len();
            if prefix + buf.len() < 4 {
                self.header_prefix.extend_from_slice(buf);
                return Poll::Ready(Ok(buf.len()));
            }
            let mut header = [0u8; 4];
            header[..prefix].copy_from_slice(&self.header_prefix);
            header[prefix..].copy_from_slice(&buf[..4 - prefix]);
            self.header_prefix.clear();
            let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
            self.continuation = len == opensrv_mysql::U24_MAX;
            self.assemble_need = len + 4;
            self.assembling.extend_from_slice(&header);
            let rest = &buf[4 - prefix..];
            let take = rest.len().min(len);
            self.assembling.extend_from_slice(&rest[..take]);
            self.remaining = len - take;
            self.finish_assembled_packet();
            return Poll::Ready(Ok(4 - prefix + take));
        }
        let take = buf.len().min(self.remaining);
        self.assembling.extend_from_slice(&buf[..take]);
        self.remaining -= take;
        self.finish_assembled_packet();
        Poll::Ready(Ok(take))
    }

    /// 当前物理包写完时，若逻辑消息也结束，则上一个暂存包后面还有包，放出它，
    /// 并把本包暂存为新的“最后一个包”。满长块之后还有续块，逻辑消息未结束，保持拼装。
    fn finish_assembled_packet(&mut self) {
        if self.remaining == 0 && !self.continuation {
            self.release_held();
            self.held = std::mem::take(&mut self.assembling);
            self.assemble_need = 0;
        }
    }

    fn poll_packet(
        &mut self,
        cx: &mut Context<'_>,
        header: &[u8],
        write: impl FnOnce(&mut W, &mut Context<'_>) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let cancelled = lock_mutex(&self.state.write_cancel)
            .as_mut()
            .is_some_and(|wait| {
                self.interruption_deadline.is_some() || Pin::new(wait).poll(cx).is_ready()
            });
        if cancelled {
            // 写完已开始的逻辑消息，再发送取消响应，两步共用一个期限。
            // 期限内未写完就关闭连接，避免后续响应落在未写完的包内。
            let deadline = self
                .interruption_deadline
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(INTERRUPTED_WRITE_TIMEOUT)));
            if deadline.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "发送查询取消响应超时",
                )));
            }
        }
        if cancelled
            && self.remaining == 0
            && !self.continuation
            && self.direct_header.is_empty()
            && header.len() >= 4
        {
            // 仅在逻辑消息边界用尚未写出的包的序号发送 ERR。
            // 满长块后由 opensrv 继续写同一消息，直到短包或空续包收尾。
            let (packet, offset) = self
                .interruption
                .get_or_insert_with(|| interrupted_packet(header[3]));
            while *offset < packet.len() {
                let written = ready!(Pin::new(&mut self.inner).poll_write(cx, &packet[*offset..]))?;
                if written == 0 {
                    return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                }
                *offset += written;
            }
            self.interruption = None;
            self.interruption_deadline = None;
            return Poll::Ready(Err(io::Error::other(InterruptedReply)));
        }

        let written = ready!(write(&mut self.inner, cx))?;
        if written != 0 {
            if self.remaining == 0 {
                // `header` 是本次写出内容的开头，即包边界上的包头（或其剩余部分）。
                // 包头可能被拆开写出：累计已写出的包头字节，凑齐 4 字节后再解析长度，
                // 避免把后续字节当成新包头。
                let prefix = self.direct_header.len();
                if prefix + written >= 4 && header.len() >= 4 - prefix {
                    let mut bytes = std::mem::take(&mut self.direct_header);
                    bytes.extend_from_slice(&header[..4 - prefix]);
                    let len = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]) as usize;
                    self.continuation = len == opensrv_mysql::U24_MAX;
                    self.remaining = (len + 4).saturating_sub(prefix + written);
                } else {
                    let end = header.len().min(written);
                    self.direct_header.extend_from_slice(&header[..end]);
                }
            } else {
                self.remaining = self.remaining.saturating_sub(written);
            }
        }
        Poll::Ready(Ok(written))
    }
}

/// 若 `packet` 是结果集结束包，把其中的 warning count 改为 `warnings`。
///
/// - 经典 EOF 包：负载恰为 5 字节 `FE warnings(2) status(2)`。文本行以 `FE` 开头
///   只可能是 8 字节长度编码（至少 9 字节负载），二进制行以 `00` 开头，因此不会误判。
/// - `CLIENT_DEPRECATE_EOF` 下的结束 OK 包：负载 `FE 00 00 status(2) warnings(2)`，
///   可带一个长度编码的 info。以 `FE` 开头的文本行若用 8 字节长度编码，负载至少 9 字节，
///   且长度不小于 2^24，因此第 2、3 字节同时为 0 且负载不超过 8 字节的情况只可能是结束包。
fn patch_terminator_warnings(packet: &mut [u8], warnings: u16) {
    if packet.len() < 9 {
        return;
    }
    let len = u32::from_le_bytes([packet[0], packet[1], packet[2], 0]) as usize;
    if len == opensrv_mysql::U24_MAX || packet.len() != len + 4 {
        return;
    }
    let payload = &packet[4..];
    let bytes = warnings.to_le_bytes();
    if payload.len() == 5 && payload[0] == 0xfe {
        packet[5] = bytes[0];
        packet[6] = bytes[1];
    } else if (7..=8).contains(&payload.len())
        && payload[0] == 0xfe
        && payload[1] == 0x00
        && payload[2] == 0x00
        && (payload.len() == 7 || payload[7] == 0x00)
    {
        packet[9] = bytes[0];
        packet[10] = bytes[1];
    }
}

fn interrupted_packet(seq: u8) -> (Vec<u8>, usize) {
    let mapped = map_error_kind(&ErrorKind::Cancelled);
    let len = (9 + INTERRUPTED.len()) as u8;
    let mut packet = Vec::new();
    packet.extend_from_slice(&[len, 0, 0, seq, 0xff]);
    packet.extend_from_slice(&mapped.errno.to_le_bytes());
    packet.push(b'#');
    packet.extend_from_slice(mapped.sqlstate.as_bytes());
    packet.extend_from_slice(INTERRUPTED.as_bytes());
    (packet, 0)
}

async fn drive_connection(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin,
    peer_host: String,
    connect_id: u32,
    version: String,
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
    cleanups: Arc<CleanupRegistry>,
) {
    let Ok(salt) = random_salt() else {
        return;
    };
    let state = Arc::new(ConnectionState::new(
        Arc::clone(&backend),
        cleanups,
        salt,
        connect_id,
        version,
        peer_host,
    ));
    let state_for_run = Arc::clone(&state);
    let disconnect = state.disconnect.clone();
    let mut drive = Box::pin(async move {
        let (read, write) = tokio::io::split(stream);
        let read = FixupRead::new(read, Arc::clone(&state_for_run.stmt_fixup));
        AsyncMysqlIntermediary::run_with_options(
            MysqlShim {
                state: Arc::clone(&state_for_run),
            },
            read,
            QueryWrite {
                inner: write,
                state: state_for_run,
                remaining: 0,
                continuation: false,
                interruption: None,
                interruption_deadline: None,
                pending: Vec::new(),
                pending_offset: 0,
                held: Vec::new(),
                assembling: Vec::new(),
                assemble_need: 0,
                header_prefix: Vec::new(),
                direct_header: Vec::new(),
            },
            &IntermediaryOptions {
                process_use_statement_on_query: true,
                reject_connection_on_dbname_absence: false,
                on_disconnect: Some(DisconnectHook::new(move || disconnect.cancel())),
            },
        )
        .await
    });
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => {}
        _ = state.connection.closing().cancelled() => {
            if state.responding.load(Ordering::SeqCst) {
                // 给在途语句机会写出 1317，或给本连接的 KILL 写出 OK。
                // 对端不读且套接字写阻塞时，超时后直接断开。
                tokio::select! {
                    _ = shutdown.cancelled() => {}
                    _ = tokio::time::timeout(INTERRUPTED_WRITE_TIMEOUT, &mut drive) => {}
                }
            }
        }
        _ = &mut drive => {}
    }
    drop(drive);
    // QUIT, an opensrv error (including auth failure), shutdown, and a dropped
    // peer all arrive here. Abort before this line is covered by
    // `ConnectionState`'s destructor, which uses the same registry.
    schedule_close(&state);
}

/// 名额随连接任务释放，也覆盖握手失败和任务取消。
struct ConnectionSlot(Arc<AtomicU32>);

impl ConnectionSlot {
    fn try_acquire(active: &Arc<AtomicU32>, limit: u32) -> Option<Self> {
        let mut count = active.load(Ordering::Relaxed);
        while count < limit {
            match active.compare_exchange_weak(
                count,
                count + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(Self(Arc::clone(active))),
                Err(current) => count = current,
            }
        }
        None
    }
}

impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn reject_connection(mut stream: TcpStream) -> io::Result<()> {
    // ERR 负载以 0xff 和小端错误码 1040 开头。
    const PAYLOAD: &[u8] = b"\xff\x10\x04#08004Too many connections";
    // 负载长度占低三字节，首包序号为 0。
    stream
        .write_all(&(PAYLOAD.len() as u32).to_le_bytes())
        .await?;
    stream.write_all(PAYLOAD).await?;
    stream.flush().await
}

/// 握手编号与连接任务同寿命，覆盖认证失败、取消和多个监听器。
struct ConnectionId(u32);

struct ConnectionIds {
    next: u32,
    live: HashSet<u32>,
}

static CONNECTION_IDS: LazyLock<Mutex<ConnectionIds>> = LazyLock::new(|| {
    Mutex::new(ConnectionIds {
        next: 1,
        live: HashSet::new(),
    })
});

impl ConnectionIds {
    fn allocate(&mut self) -> Option<u32> {
        let start = self.next;
        loop {
            let id = self.next;
            self.next = id.wrapping_add(1).max(1);
            if self.live.insert(id) {
                return Some(id);
            }
            if self.next == start {
                return None;
            }
        }
    }
}

impl ConnectionId {
    fn allocate() -> Option<Self> {
        lock_mutex(&CONNECTION_IDS).allocate().map(Self)
    }

    fn get(&self) -> u32 {
        self.0
    }
}

impl Drop for ConnectionId {
    fn drop(&mut self) {
        lock_mutex(&CONNECTION_IDS).live.remove(&self.0);
    }
}

fn session_open_reject_reason(error: &Error) -> RejectReason {
    match error.kind() {
        ErrorKind::AccessDenied => RejectReason::AccessDenied,
        ErrorKind::ResourceExhausted => RejectReason::Limit,
        ErrorKind::Cancelled => RejectReason::Closing,
        ErrorKind::Internal if error.message() == "engine is shut down" => RejectReason::Closing,
        _ => RejectReason::Invalid,
    }
}

/// 连接任务持有的计数。建立时记 Accepted，Drop（含 panic 和任务被取消）记 Closed。
struct ConnectionMetricGuard {
    backend: Arc<dyn QueryBackend>,
}

impl ConnectionMetricGuard {
    fn accept(backend: Arc<dyn QueryBackend>) -> Self {
        backend.on_connection_event(ConnectionEvent::Accepted);
        Self { backend }
    }
}

impl Drop for ConnectionMetricGuard {
    fn drop(&mut self) {
        self.backend.on_connection_event(ConnectionEvent::Closed);
    }
}

async fn accept_loop(
    listener: TcpListener,
    version: String,
    max_connections: u32,
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
) -> Result<()> {
    let active = Arc::new(AtomicU32::new(0));
    let cleanups = CleanupRegistry::new();
    let mut tasks = Vec::new();
    let mut failure: Option<Error> = None;
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        if !shutdown.is_requested() {
                            failure = Some(Error::internal(format!(
                                "accept mysql connection: {err}"
                            )));
                        }
                        break;
                    }
                };
                if let Some(err) = join_finished(&mut tasks).await {
                    failure = Some(err);
                    break;
                }
                if shutdown.is_requested() {
                    backend.on_connection_event(ConnectionEvent::Rejected(RejectReason::Closing));
                    break;
                }
                let Some(slot) = ConnectionSlot::try_acquire(&active, max_connections) else {
                    backend.on_connection_event(ConnectionEvent::Rejected(RejectReason::Limit));
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = reject_connection(stream) => {}
                    }
                    continue;
                };
                let Some(connect_id) = ConnectionId::allocate() else {
                    backend.on_connection_event(ConnectionEvent::Rejected(RejectReason::Invalid));
                    let _ = reject_connection(stream).await;
                    continue;
                };
                let guard = ConnectionMetricGuard::accept(Arc::clone(&backend));
                let backend = Arc::clone(&backend);
                let version = version.clone();
                let shutdown = shutdown.clone();
                let cleanups = Arc::clone(&cleanups);
                tasks.push(tokio::spawn(async move {
                    let _guard = guard;
                    let _slot = slot;
                    drive_connection(
                        stream,
                        peer.to_string(),
                        connect_id.get(),
                        version,
                        backend,
                        shutdown,
                        cleanups,
                    )
                    .await;
                }));
            }
        }
    }
    // One exit: cancel, wait for every connection task, then wait for session
    // cleanup. Returning earlier would drop JoinHandles and detach them.
    if let Some(err) = stop_connections(&shutdown, std::mem::take(&mut tasks), &cleanups).await
        && failure.is_none()
    {
        failure = Some(err);
    }
    match failure {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

/// Request cancellation, join every connection task, then join session closes.
async fn stop_connections(
    shutdown: &ShutdownSignal,
    tasks: Vec<JoinHandle<()>>,
    cleanups: &CleanupRegistry,
) -> Option<Error> {
    shutdown.request();
    let failure = join_tasks(tasks).await;
    cleanups.join_all().await;
    failure
}

async fn join_finished(tasks: &mut Vec<JoinHandle<()>>) -> Option<Error> {
    let mut pending = Vec::new();
    let mut finished = Vec::new();
    for task in tasks.drain(..) {
        if task.is_finished() {
            finished.push(task);
        } else {
            pending.push(task);
        }
    }
    *tasks = pending;
    join_tasks(finished).await
}

async fn join_tasks(tasks: Vec<JoinHandle<()>>) -> Option<Error> {
    let mut failure = None;
    for task in tasks {
        if let Err(err) = join_connection(task).await
            && failure.is_none()
        {
            failure = Some(err);
        }
    }
    failure
}

async fn join_connection(task: JoinHandle<()>) -> Result<()> {
    task.await
        .map_err(|err| Error::internal(format!("mysql connection task panicked: {err}")))
}

pub(crate) fn tokio_listener(listener: std::net::TcpListener) -> Result<TcpListener> {
    listener
        .set_nonblocking(true)
        .map_err(|err| Error::internal(format!("set mysql listener nonblocking: {err}")))?;
    TcpListener::from_std(listener)
        .map_err(|err| Error::internal(format!("convert mysql listener: {err}")))
}

pub(crate) async fn serve_listener(
    listener: TcpListener,
    version: String,
    max_connections: u32,
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
) -> Result<()> {
    accept_loop(listener, version, max_connections, backend, shutdown).await
}

pub(crate) fn listening(
    local_addr: SocketAddr,
    shutdown: ShutdownSignal,
    join: JoinHandle<Result<()>>,
) -> MysqlServer {
    MysqlServer {
        local_addr,
        shutdown,
        join: Some(join),
    }
}

pub(crate) fn parse_server_version(version: impl Into<String>) -> Result<String> {
    let server_version = version.into();
    if server_version.is_empty() || server_version.contains('\0') {
        return Err(Error::invalid_argument(
            "mysql.server_version must not be empty or contain a NUL byte",
        ));
    }
    Ok(server_version)
}

pub(crate) fn default_version() -> String {
    MysqlConfig::DEFAULT_SERVER_VERSION.to_owned()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use ferrolap_common::{AlreadyExistsTarget, DbId, ErrorKind, TxnId, TxnState};
    use ferrolap_protocol::{
        PreparedInfo, Principal, QueryOutput, ScalarParam, SessionHandle, StmtId,
    };

    use super::*;

    use tokio::io::{AsyncReadExt, DuplexStream};
    use tokio::sync::{Notify, oneshot};

    async fn receive(client: &mut DuplexStream) -> Vec<u8> {
        let header = client.read_u32_le().await.unwrap();
        let mut payload = vec![0; (header & 0x00ff_ffff) as usize];
        client.read_exact(&mut payload).await.unwrap();
        payload
    }

    async fn send(client: &mut DuplexStream, seq: u8, payload: &[u8]) {
        let header = ((u32::from(seq) << 24) | payload.len() as u32).to_le_bytes();
        client.write_all(&header).await.unwrap();
        client.write_all(payload).await.unwrap();
    }

    async fn 登录双工连接(client: &mut DuplexStream, id: u32) {
        let handshake = receive(client).await;
        let id_start = handshake[1..].iter().position(|&byte| byte == 0).unwrap() + 2;
        assert_eq!(&handshake[id_start..id_start + 4], &id.to_le_bytes());

        let mut login = 0x000b_8200u32.to_le_bytes().to_vec();
        login.extend_from_slice(&0x00ff_ffffu32.to_le_bytes());
        login.push(45);
        login.extend_from_slice(&[0; 23]);
        login.extend_from_slice(b"root\0\0mysql_native_password\0");
        send(client, 1, &login).await;
        assert_eq!(receive(client).await[0], 0);
    }

    #[test]
    fn 列定义交给fork的charset不为零() {
        use arrow::datatypes::{DataType, Field, Schema};
        use ferrolap_types::{LogicalType, field_with_logical_type};

        use crate::resultset::{BINARY_FLAG, UNSIGNED_FLAG};

        // fork 把 charset 0 改写成 45 或 63，与 §6.5 相同，线上包分不出全传 0。
        // 这里核对交给 Column 的值：charset 必须已经非 0，长度也按映射传递
        // （NULL 的逻辑长度仍是 0，由 fork 在线上改写成 1024）。
        let schema = Schema::new(vec![
            field_with_logical_type("j", &LogicalType::Json, true),
            field_with_logical_type("c", &LogicalType::Char { chars: 4 }, true),
            field_with_logical_type("s", &LogicalType::String, true),
            field_with_logical_type("v", &LogicalType::Varchar { chars: 16 }, true),
            field_with_logical_type("b", &LogicalType::Varbinary, true),
            field_with_logical_type("flag", &LogicalType::Boolean, true),
            field_with_logical_type("tiny", &LogicalType::TinyInt, true),
            field_with_logical_type("big", &LogicalType::BigInt, true),
            field_with_logical_type("dt", &LogicalType::Date, true),
            field_with_logical_type("stamp", &LogicalType::Datetime, true),
            field_with_logical_type("f", &LogicalType::Float32, true),
            field_with_logical_type("d", &LogicalType::Float64, true),
            field_with_logical_type(
                "n",
                &LogicalType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            field_with_logical_type("id", &LogicalType::Int, true),
            Field::new("u8", DataType::UInt8, true),
            Field::new("u16", DataType::UInt16, true),
            Field::new("u32", DataType::UInt32, true),
            Field::new("u64", DataType::UInt64, true),
            Field::new("nil", DataType::Null, true),
        ]);
        let columns = opensrv_columns(&schema, "").unwrap();
        let summary: Vec<_> = columns
            .iter()
            .map(|column| {
                (
                    column.column.as_str(),
                    column.coltype as u8,
                    column.charset,
                    column.collen,
                    column.decimals,
                    column.colflags.bits(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("j", 245, 45, 65_535, 0, 0),
                ("c", 253, 45, 16, 0, 0),
                ("s", 253, 45, 65_535, 0, 0),
                ("v", 253, 45, 64, 0, 0),
                ("b", 252, 63, 65_535, 0, BINARY_FLAG),
                ("flag", 1, 63, 1, 0, 0),
                ("tiny", 1, 63, 4, 0, 0),
                ("big", 8, 63, 20, 0, 0),
                ("dt", 10, 63, 10, 0, 0),
                ("stamp", 12, 63, 26, 6, 0),
                ("f", 4, 63, 12, 31, 0),
                ("d", 5, 63, 22, 31, 0),
                ("n", 246, 63, 10, 2, 0),
                ("id", 3, 63, 11, 0, 0),
                ("u8", 1, 63, 3, 0, UNSIGNED_FLAG),
                ("u16", 2, 63, 5, 0, UNSIGNED_FLAG),
                ("u32", 3, 63, 10, 0, UNSIGNED_FLAG),
                ("u64", 8, 63, 20, 0, UNSIGNED_FLAG),
                ("nil", 6, 63, 0, 0, 0),
            ]
        );
        for column in &columns {
            assert_ne!(column.charset, 0, "{}", column.column);
        }
    }

    #[tokio::test]
    async fn 双工流区分握手选库失败与命令选库失败() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let engine = Arc::new(ferrolap_session::Engine::open());
            engine.execute_sql("CREATE DATABASE Probe").await.unwrap();
            for initial_db in [None, Some("missing")] {
                let (stream, mut client) = tokio::io::duplex(4096);
                let cleanups = CleanupRegistry::new();
                let drive = tokio::spawn(drive_connection(
                    stream,
                    "127.0.0.1:33060".into(),
                    42,
                    default_version(),
                    engine.clone(),
                    ShutdownSignal::new(),
                    Arc::clone(&cleanups),
                ));
                if let Some(database) = initial_db {
                    let _greeting = receive(&mut client).await;
                    let mut login = 0x000b_8208u32.to_le_bytes().to_vec();
                    login.extend_from_slice(&0x00ff_ffffu32.to_le_bytes());
                    login.push(45);
                    login.extend_from_slice(&[0; 23]);
                    login.extend_from_slice(b"root\0\0");
                    login.extend_from_slice(database.as_bytes());
                    login.extend_from_slice(b"\0mysql_native_password\0");
                    send(&mut client, 1, &login).await;
                    assert!(
                        receive(&mut client)
                            .await
                            .starts_with(b"\xff\x19\x04#42000")
                    );
                    assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
                } else {
                    登录双工连接(&mut client, 42).await;
                    send(&mut client, 0, b"\x02missing").await;
                    assert!(
                        receive(&mut client)
                            .await
                            .starts_with(b"\xff\x19\x04#42000")
                    );
                    send(&mut client, 0, b"\x02Probe").await;
                    assert_eq!(receive(&mut client).await[0], 0);
                    send(&mut client, 0, b"\x0e").await;
                    assert_eq!(receive(&mut client).await[0], 0);
                }
                drop(client);
                drive.await.unwrap();
                cleanups.join_all().await;
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn 双工流验证握手编号和自身终止回包顺序() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (stream, mut client) = tokio::io::duplex(4096);
            let cleanups = CleanupRegistry::new();
            let drive = tokio::spawn(drive_connection(
                stream,
                "127.0.0.1:33060".into(),
                42,
                default_version(),
                Arc::new(ferrolap_session::Engine::open()),
                ShutdownSignal::new(),
                Arc::clone(&cleanups),
            ));
            登录双工连接(&mut client, 42).await;

            send(&mut client, 0, b"\x03SELECT CONNECTION_ID()").await;
            assert_eq!(receive(&mut client).await, [1]);
            let _column = receive(&mut client).await;
            assert_eq!(receive(&mut client).await[0], 0xfe);
            assert_eq!(receive(&mut client).await, b"\x0242");
            assert_eq!(receive(&mut client).await[0], 0xfe);

            send(&mut client, 0, b"\x03SHOW PROCESSLIST").await;
            assert_eq!(receive(&mut client).await, [8]);
            for _ in 0..8 {
                let _column = receive(&mut client).await;
            }
            assert_eq!(receive(&mut client).await[0], 0xfe);
            let row = receive(&mut client).await;
            assert!(row.starts_with(b"\x0242\x04root\x0f127.0.0.1:33060\xfb\x05Query"));
            assert!(row.ends_with(b"\x00\x10SHOW PROCESSLIST"));
            assert_eq!(receive(&mut client).await[0], 0xfe);

            send(
                &mut client,
                0,
                b"\x03BEGIN; /* skip */ ;  /* before */ SHOW FULL PROCESSLIST /* after */  ",
            )
            .await;
            assert_eq!(receive(&mut client).await[0], 0);
            assert_eq!(receive(&mut client).await, [8]);
            for _ in 0..8 {
                let _column = receive(&mut client).await;
            }
            assert_eq!(receive(&mut client).await[0], 0xfe);
            let row = receive(&mut client).await;
            let info = b"  /* before */ SHOW FULL PROCESSLIST /* after */  ";
            assert!(row.ends_with(info));
            assert_eq!(row[row.len() - info.len() - 1], info.len() as u8);
            assert_eq!(receive(&mut client).await[0], 0xfe);

            send(&mut client, 0, b"\x03KILL QUERY 42").await;
            assert_eq!(receive(&mut client).await[0], 0);
            send(&mut client, 0, b"\x03KILL QUERY 4294967296").await;
            assert_eq!(
                receive(&mut client).await,
                b"\xff\x46\x04#HY000Unknown thread id: 4294967296",
            );
            send(&mut client, 0, b"\x03KILL CONNECTION 42").await;
            assert_eq!(receive(&mut client).await[0], 0);
            assert_eq!(client.read(&mut [0]).await.unwrap(), 0);
            drive.await.unwrap();
            cleanups.join_all().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn 进程列表命令与普通进程列表语句逐包一致() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (stream, mut client) = tokio::io::duplex(4096);
            let cleanups = CleanupRegistry::new();
            let drive = tokio::spawn(drive_connection(
                stream,
                "127.0.0.1:33060".into(),
                42,
                default_version(),
                Arc::new(ferrolap_session::Engine::open()),
                ShutdownSignal::new(),
                Arc::clone(&cleanups),
            ));
            登录双工连接(&mut client, 42).await;

            let mut responses = Vec::new();
            for command in [b"\x03SHOW PROCESSLIST".as_slice(), &[0x0a]] {
                send(&mut client, 0, command).await;
                let mut packets = vec![receive(&mut client).await];
                assert_eq!(packets[0], [8]);
                // 八个列定义、列定义结束包、一行结果和结果结束包。
                for _ in 0..11 {
                    packets.push(receive(&mut client).await);
                }
                assert!(packets[10].ends_with(b"\x05Query\x010\x00\x10SHOW PROCESSLIST"));
                responses.push(packets);
            }
            assert_eq!(responses[0], responses[1]);
            drop(client);
            drive.await.unwrap();
            cleanups.join_all().await;
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn 终止连接命令复用会话语义且错误后连接可用() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let backend: Arc<dyn QueryBackend> = Arc::new(ferrolap_session::Engine::open());
            let cleanups = CleanupRegistry::new();
            let start = |id, port| {
                let (stream, client) = tokio::io::duplex(4096);
                let drive = tokio::spawn(drive_connection(
                    stream,
                    format!("127.0.0.1:{port}"),
                    id,
                    default_version(),
                    Arc::clone(&backend),
                    ShutdownSignal::new(),
                    Arc::clone(&cleanups),
                ));
                (client, drive)
            };
            let (mut caller, caller_task) = start(42, 33060);
            登录双工连接(&mut caller, 42).await;
            for (id, command) in [
                (43, b"\x03KILL CONNECTION 43".as_slice()),
                (44, b"\x0c\x2c\0\0\0"),
            ] {
                let (mut target, target_task) = start(id, 33061);
                登录双工连接(&mut target, id).await;

                send(&mut caller, 0, command).await;
                assert_eq!(receive(&mut caller).await[0], 0);
                assert_eq!(target.read(&mut [0]).await.unwrap(), 0);
                target_task.await.unwrap();

                send(&mut caller, 0, command).await;
                let mut expected = b"\xff\x46\x04#HY000".to_vec();
                expected.extend_from_slice(format!("Unknown thread id: {id}").as_bytes());
                assert_eq!(receive(&mut caller).await, expected);
                send(&mut caller, 0, &[0x0e]).await;
                assert_eq!(receive(&mut caller).await[0], 0);
            }

            // 自身终止的 OK 之后直接断开，已排队的 PING 不再执行。
            caller
                .write_all(&[5, 0, 0, 0, 0x0c, 42, 0, 0, 0, 1, 0, 0, 0, 0x0e])
                .await
                .unwrap();
            assert_eq!(receive(&mut caller).await[0], 0);
            assert_eq!(caller.read(&mut [0]).await.unwrap(), 0);
            caller_task.await.unwrap();
            cleanups.join_all().await;
        })
        .await
        .unwrap();
    }

    // 记录双工写端进入 Pending 的时刻，也可暂停首字节以固定结束包提交窗口。
    #[derive(Default)]
    struct 写入协作点 {
        pending: Notify,
        pause: Mutex<Option<([u8; 4], oneshot::Receiver<()>)>>,
    }

    struct 双工写端 {
        inner: tokio::io::WriteHalf<DuplexStream>,
        probe: Arc<写入协作点>,
    }

    impl AsyncWrite for 双工写端 {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            {
                let mut pause = lock_mutex(&self.probe.pause);
                if let Some((header, resume)) = pause.as_mut()
                    && buf.starts_with(header)
                {
                    if Pin::new(resume).poll(cx).is_pending() {
                        self.probe.pending.notify_one();
                        return Poll::Pending;
                    }
                    *pause = None;
                }
            }
            let result = Pin::new(&mut self.inner).poll_write(cx, buf);
            if result.is_pending() {
                self.probe.pending.notify_one();
            }
            result
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[tokio::test]
    async fn 终止查询处理持续背压和恢复读取及结束包提交() {
        enum 写入场景 {
            持续背压,
            恢复读取,
            Ok已提交,
            Eof已提交,
        }
        use 写入场景::*;

        for 场景 in [持续背压, 恢复读取, Ok已提交, Eof已提交] {
            tokio::time::timeout(Duration::from_secs(5), async {
                let backend: Arc<dyn QueryBackend> = Arc::new(ferrolap_session::Engine::open());
                let cleanups = CleanupRegistry::new();
                let (target, mut client) = tokio::io::duplex(256);
                let (read, inner) = tokio::io::split(target);
                let probe = Arc::new(写入协作点::default());
                let target = tokio::io::join(
                    read,
                    双工写端 {
                        inner,
                        probe: Arc::clone(&probe),
                    },
                );
                let (killer, mut observer) = tokio::io::duplex(4096);
                let shutdown = ShutdownSignal::new();
                let mut target_task = tokio::spawn(drive_connection(
                    target,
                    "127.0.0.1:33060".into(),
                    42,
                    default_version(),
                    Arc::clone(&backend),
                    shutdown.clone(),
                    Arc::clone(&cleanups),
                ));
                let killer_task = tokio::spawn(drive_connection(
                    killer,
                    "127.0.0.1:33061".into(),
                    43,
                    default_version(),
                    backend,
                    shutdown.clone(),
                    Arc::clone(&cleanups),
                ));
                登录双工连接(&mut client, 42).await;
                登录双工连接(&mut observer, 43).await;

                let (resume, pause) = oneshot::channel();
                let sql = match 场景 {
                    持续背压 | 恢复读取 => {
                        b"\x03SELECT n FROM generate_series(1, 8192) AS t(n); SELECT 2".as_slice()
                    }
                    Ok已提交 => {
                        *lock_mutex(&probe.pause) = Some(([7, 0, 0, 1], pause));
                        b"\x03BEGIN; SELECT 2".as_slice()
                    }
                    Eof已提交 => {
                        *lock_mutex(&probe.pause) = Some(([5, 0, 0, 5], pause));
                        b"\x03SELECT 1; SELECT 2".as_slice()
                    }
                };
                send(&mut client, 0, sql).await;
                probe.pending.notified().await;
                send(&mut observer, 0, b"\x03KILL QUERY 42").await;
                assert_eq!(receive(&mut observer).await[0], 0);

                match 场景 {
                    持续背压 => {
                        // 始终不读目标端，连旧包也不排空。只有写入超时才能结束等待。
                        (&mut target_task).await.unwrap();
                        // 连接任务先退出，再读取剩余字节以确认 EOF。
                        let mut received = Vec::new();
                        client.read_to_end(&mut received).await.unwrap();
                        assert_eq!(received.len(), 256);
                    }
                    恢复读取 => loop {
                        let payload = receive(&mut client).await;
                        if payload[0] == 0xff {
                            assert_eq!(
                                payload,
                                b"\xff\x25\x05#70100Query execution was interrupted"
                            );
                            break;
                        }
                    },
                    Ok已提交 | Eof已提交 => {
                        // 成功结束包已选定，首字节仍未写出。此时 KILL QUERY 是空操作。
                        resume.send(()).unwrap();
                        let terminator = if matches!(场景, Ok已提交) {
                            let ok = receive(&mut client).await;
                            assert_eq!(ok[0], 0);
                            ok
                        } else {
                            assert_eq!(receive(&mut client).await, [1]);
                            let _column = receive(&mut client).await;
                            assert_eq!(receive(&mut client).await[0], 0xfe);
                            assert_eq!(receive(&mut client).await, b"\x011");
                            let eof = receive(&mut client).await;
                            assert_eq!(eof[0], 0xfe);
                            eof
                        };
                        assert_ne!(terminator[3] & 8, 0);
                        assert_eq!(receive(&mut client).await, [1]);
                        let _column = receive(&mut client).await;
                        assert_eq!(receive(&mut client).await[0], 0xfe);
                        assert_eq!(receive(&mut client).await, b"\x012");
                        assert_eq!(receive(&mut client).await[0], 0xfe);
                    }
                }
                if !matches!(场景, 持续背压) {
                    // 恢复读取时，下一个包必须是 PING 的 OK，批次的第二条语句应已跳过。
                    send(&mut client, 0, &[0x0e]).await;
                    assert_eq!(receive(&mut client).await[0], 0);
                    drop(client);
                    target_task.await.unwrap();
                }
                shutdown.request();
                killer_task.await.unwrap();
                cleanups.join_all().await;
            })
            .await
            .expect("等待终止查询流程完成");
        }
    }

    #[tokio::test]
    async fn 终止查询先写完半包再回中断错误() {
        let (inner, mut client) = tokio::io::duplex(8);
        let state = Arc::new(test_state(
            Arc::new(RecordingBackend::allowing()),
            CleanupRegistry::new(),
        ));
        let _statement = state.begin_query("SELECT 1").unwrap();
        let mut writer = QueryWrite {
            inner,
            state: Arc::clone(&state),
            remaining: 0,
            continuation: false,
            interruption: None,
            interruption_deadline: None,
            pending: Vec::new(),
            pending_offset: 0,
            held: Vec::new(),
            assembling: Vec::new(),
            assemble_need: 0,
            header_prefix: Vec::new(),
            direct_header: Vec::new(),
        };
        let row = [8, 0, 0, 2, 1, 2, 3, 4, 5, 6, 7, 8];
        let next_header = [5, 0, 0, 3];
        let mut write = Box::pin(async {
            writer.write_all(&row).await?;
            writer.write_all(&next_header).await
        });
        assert!(futures::poll!(&mut write).is_pending());
        assert!(state.connection.kill(false, false));

        let read = async {
            // 当前包部分写出后，先收齐该包，才能在下一序号读取 ERR。
            let mut received = [0; 12];
            client.read_exact(&mut received).await.unwrap();
            assert_eq!(received, row);
            let header = client.read_u32_le().await.unwrap();
            assert_eq!(header >> 24, 3);
            let mut payload = vec![0; (header & 0x00ff_ffff) as usize];
            client.read_exact(&mut payload).await.unwrap();
            assert_eq!(
                payload,
                b"\xff\x25\x05#70100Query execution was interrupted"
            );
        };
        let (result, ()) = tokio::join!(write, read);
        assert!(
            result
                .unwrap_err()
                .get_ref()
                .unwrap()
                .is::<InterruptedReply>()
        );
    }

    #[tokio::test]
    async fn 满长消息以空续包收尾后取消只发送中断错误() {
        验证满长消息取消(false).await;
    }

    #[tokio::test]
    async fn 跨包行取消先写完真实续包再发送中断错误() {
        验证满长消息取消(true).await;
    }

    async fn 验证满长消息取消(跨包行: bool) {
        let (inner, mut client) = tokio::io::duplex(64 * 1024);
        let state = Arc::new(test_state(
            Arc::new(RecordingBackend::allowing()),
            CleanupRegistry::new(),
        ));
        let _statement = state.begin_query("SELECT 1").unwrap();
        let mut writer = QueryWrite {
            inner,
            state: Arc::clone(&state),
            remaining: 0,
            continuation: false,
            interruption: None,
            interruption_deadline: None,
            pending: Vec::new(),
            pending_offset: 0,
            held: Vec::new(),
            assembling: Vec::new(),
            assemble_need: 0,
            header_prefix: Vec::new(),
            direct_header: Vec::new(),
        };
        let mut full = vec![b'x'; opensrv_mysql::U24_MAX + 4];
        full[..4].copy_from_slice(&[255, 255, 255, 255]);
        let mut received = vec![0; full.len()];
        let (written, read) =
            tokio::join!(writer.write_all(&full), client.read_exact(&mut received));
        written.unwrap();
        read.unwrap();
        assert_eq!(received, full);

        // 满长块序号为 255，续包回绕为 0，下一条逻辑消息使用序号 1。
        if !跨包行 {
            writer.write_all(&[0, 0, 0, 0]).await.unwrap();
            assert_eq!(client.read_u32_le().await.unwrap(), 0);
        }
        assert!(state.connection.kill(false, false));
        if 跨包行 {
            writer.write_all(&[2, 0, 0, 0, b'y', b'z']).await.unwrap();
            assert_eq!(client.read_u32_le().await.unwrap(), 2);
            assert_eq!(client.read_u16_le().await.unwrap().to_le_bytes(), *b"yz");
        }

        let error = writer.write_all(&[1, 0, 0, 1, b'n']).await.unwrap_err();
        assert!(error.get_ref().unwrap().is::<InterruptedReply>());

        let header = client.read_u32_le().await.unwrap();
        let expected = b"\xff\x25\x05#70100Query execution was interrupted";
        assert_eq!(header, (1 << 24) | expected.len() as u32);
        let mut payload = vec![0; expected.len()];
        client.read_exact(&mut payload).await.unwrap();
        assert_eq!(payload, expected);
        assert!(futures::poll!(Box::pin(client.read_u8())).is_pending());
    }

    #[tokio::test]
    async fn 终止查询的替代包也受写入期限限制() {
        let (inner, _client) = tokio::io::duplex(8);
        let state = Arc::new(test_state(
            Arc::new(RecordingBackend::allowing()),
            CleanupRegistry::new(),
        ));
        let _statement = state.begin_query("SELECT 1").unwrap();
        let mut writer = QueryWrite {
            inner,
            state: Arc::clone(&state),
            remaining: 0,
            continuation: false,
            interruption: None,
            interruption_deadline: None,
            pending: Vec::new(),
            pending_offset: 0,
            held: Vec::new(),
            assembling: Vec::new(),
            assemble_need: 0,
            header_prefix: Vec::new(),
            direct_header: Vec::new(),
        };
        // 完整的旧包恰好填满缓冲，后续 1317 连首字节也无法写出。
        writer.write_all(&[4, 0, 0, 1, 0, 0, 0, 0]).await.unwrap();
        assert!(state.connection.kill(false, false));
        let error = tokio::time::timeout(Duration::from_secs(3), writer.write_all(&[5, 0, 0, 2]))
            .await
            .expect("替代包应在期限内结束等待")
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn 握手编号回绕跳过零和存活编号() {
        let mut ids = ConnectionIds {
            next: u32::MAX,
            live: HashSet::from([1, u32::MAX]),
        };
        assert_eq!(ids.allocate(), Some(2));
        assert_eq!(ids.allocate(), Some(3));
    }

    #[test]
    fn 字段列表错误码可转换为协议错误枚举() {
        use ErrorKind::*;

        for kind in [
            Parse,
            InvalidArgument,
            NoDatabaseSelected,
            DatabaseNotFound,
            TableNotFound,
            ColumnNotFound,
            AmbiguousColumn,
            AlreadyExists(AlreadyExistsTarget::Database),
            AlreadyExists(AlreadyExistsTarget::Table),
            AlreadyExists(AlreadyExistsTarget::UniqueKey),
            AlreadyExists(AlreadyExistsTarget::Label {
                db: DbId(1),
                label: "load".to_owned(),
                existing_txn: TxnId(1),
                existing_state: TxnState::Prepare,
            }),
            AccessDenied,
            Unsupported,
            Conflict,
            ResourceExhausted,
            Timeout,
            Cancelled,
            Internal,
        ] {
            let errno = map_error_kind(&kind).errno;
            if errno != 3024 {
                assert_eq!(
                    opensrv_mysql::ErrorKind::from(errno) as u16,
                    errno,
                    "{kind}"
                );
            }
        }
    }

    fn test_state(
        backend: Arc<dyn QueryBackend>,
        cleanups: Arc<CleanupRegistry>,
    ) -> ConnectionState {
        ConnectionState::new(
            backend,
            cleanups,
            [b'a'; SALT_LEN],
            1,
            default_version(),
            "127.0.0.1".to_owned(),
        )
    }

    struct RecordingBackend {
        allow: bool,
        fail_open: bool,
        opens: AtomicUsize,
        closes: AtomicUsize,
        saw_empty_password: Mutex<bool>,
        last: Mutex<Option<Credential>>,
        events: Mutex<Vec<&'static str>>,
    }

    impl RecordingBackend {
        fn allowing() -> Self {
            Self::new(true)
        }

        fn open_fails() -> Self {
            let mut backend = Self::new(true);
            backend.fail_open = true;
            backend
        }

        fn new(allow: bool) -> Self {
            Self {
                allow,
                fail_open: false,
                opens: AtomicUsize::new(0),
                closes: AtomicUsize::new(0),
                saw_empty_password: Mutex::new(false),
                last: Mutex::new(None),
                events: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl QueryBackend for RecordingBackend {
        async fn authenticate(&self, cred: &Credential) -> ferrolap_common::Result<Principal> {
            assert!(
                cred.password.is_empty(),
                "wire auth bytes must stay off Credential.password"
            );
            assert!(cred.database.is_none());
            *self.saw_empty_password.lock().unwrap() = true;
            *self.last.lock().unwrap() = Some(cred.clone());
            if self.allow {
                Ok(Principal {
                    user: cred.user.clone(),
                })
            } else {
                Err(Error::new(ErrorKind::AccessDenied, "denied"))
            }
        }

        fn on_connection_event(&self, event: ConnectionEvent) {
            let label = match event {
                ConnectionEvent::Accepted => "accepted",
                ConnectionEvent::Closed => "closed",
                ConnectionEvent::Rejected(RejectReason::Closing) => "rejected-closing",
                ConnectionEvent::Rejected(RejectReason::AccessDenied) => "rejected-denied",
                ConnectionEvent::Rejected(RejectReason::Invalid) => "rejected-invalid",
                ConnectionEvent::Rejected(RejectReason::Limit) => "rejected-limit",
            };
            self.events.lock().unwrap().push(label);
        }

        async fn open_session(
            &self,
            who: Principal,
            _opts: SessionOptions,
        ) -> ferrolap_common::Result<SessionHandle> {
            assert_eq!(who.user, "root");
            if self.fail_open {
                return Err(Error::internal("engine is shut down"));
            }
            let id = self.opens.fetch_add(1, Ordering::SeqCst) as u64 + 1;
            Ok(SessionHandle { id })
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

        async fn close_session(&self, _session: SessionHandle) {
            self.closes.fetch_add(1, Ordering::SeqCst);
        }
    }

    async fn shim_authenticate(state: Arc<ConnectionState>, auth_data: &[u8]) -> bool {
        let shim = MysqlShim { state };
        <MysqlShim as AsyncMysqlShim<Vec<u8>>>::authenticate(
            &shim,
            NATIVE_PASSWORD,
            b"root",
            &[b's'; SALT_LEN],
            auth_data,
        )
        .await
    }

    #[tokio::test]
    async fn wire_bytes_reach_the_backend_and_acceptance_opens_a_session() {
        let backend = Arc::new(RecordingBackend::allowing());
        let cleanups = CleanupRegistry::new();
        let state = Arc::new(test_state(backend.clone(), cleanups.clone()));
        assert!(shim_authenticate(Arc::clone(&state), &[7u8; 20]).await);
        let cred = backend.last.lock().unwrap().clone().unwrap();
        assert_eq!(cred.user, "root");
        assert_eq!(cred.plugin, NATIVE_PASSWORD);
        assert_eq!(cred.scramble, vec![b's'; SALT_LEN]);
        assert_eq!(cred.auth_data, vec![7u8; 20]);
        assert!(cred.password.is_empty());
        assert_eq!(backend.opens.load(Ordering::SeqCst), 1);
        assert!(lock_mutex(&state.session).is_some());
        schedule_close(&state);
        cleanups.join_all().await;
        assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn session_open_failure_records_the_closing_reject() {
        let backend = Arc::new(RecordingBackend::open_fails());
        let cleanups = CleanupRegistry::new();
        let state = Arc::new(test_state(backend.clone(), cleanups));
        assert!(!shim_authenticate(Arc::clone(&state), &[]).await);
        assert_eq!(backend.opens.load(Ordering::SeqCst), 0);
        assert!(lock_mutex(&state.session).is_none());
        assert_eq!(
            backend.events.lock().unwrap().as_slice(),
            ["rejected-closing"]
        );
    }

    #[test]
    fn connection_guard_records_close_when_the_task_unwinds() {
        let backend = Arc::new(RecordingBackend::allowing());
        let guard = ConnectionMetricGuard::accept(backend.clone());
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = guard;
            panic!("connection task");
        }));
        assert!(caught.is_err());
        assert_eq!(
            backend.events.lock().unwrap().as_slice(),
            ["accepted", "closed"]
        );
    }

    #[tokio::test]
    async fn backend_refusal_rejects_without_opening_a_session() {
        let backend = Arc::new(RecordingBackend::new(false));
        let cleanups = CleanupRegistry::new();
        let state = Arc::new(test_state(backend.clone(), cleanups));
        assert!(!shim_authenticate(Arc::clone(&state), &[]).await);
        assert_eq!(backend.opens.load(Ordering::SeqCst), 0);
        assert!(lock_mutex(&state.session).is_none());
    }

    #[test]
    fn 随机扰码仅含允许的七位字节且不同于固定值() {
        let mut seen = Vec::new();
        for _ in 0..4 {
            let salt = random_salt().unwrap();
            assert_ne!(salt, UPSTREAM_FIXED_SALT);
            assert!(
                salt.iter()
                    .all(|byte| (1..=127).contains(byte) && *byte != b'$')
            );
            assert!(!seen.contains(&salt));
            seen.push(salt);
        }
    }

    #[tokio::test]
    async fn finish_connection_closes_once() {
        let backend = Arc::new(RecordingBackend::allowing());
        let cleanups = CleanupRegistry::new();
        let state = test_state(backend.clone(), cleanups.clone());
        *lock_mutex(&state.session) = Some(SessionHandle { id: 3 });
        schedule_close(&state);
        schedule_close(&state);
        cleanups.join_all().await;
        assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dropping_connection_state_closes_an_open_session() {
        let backend = Arc::new(RecordingBackend::allowing());
        let cleanups = CleanupRegistry::new();
        let state = test_state(backend.clone(), cleanups.clone());
        *lock_mutex(&state.session) = Some(SessionHandle { id: 4 });
        drop(state);
        tokio::time::timeout(Duration::from_secs(2), cleanups.join_all())
            .await
            .expect("Drop should close the session");
        assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn poisoned_session_lock_still_closes_on_drop() {
        let backend = Arc::new(RecordingBackend::allowing());
        let cleanups = CleanupRegistry::new();
        let state = Arc::new(test_state(backend.clone(), cleanups.clone()));
        *lock_mutex(&state.session) = Some(SessionHandle { id: 5 });
        let state_for_panic = Arc::clone(&state);
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = state_for_panic.session.lock().unwrap();
            panic!("poison the session lock");
        }));
        drop(state_for_panic);
        drop(state);
        tokio::time::timeout(Duration::from_secs(2), cleanups.join_all())
            .await
            .expect("poisoned lock must still yield the session handle");
        assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    }

    struct HangingClose {
        started: Arc<AtomicBool>,
        release: Arc<tokio::sync::Notify>,
        closes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl QueryBackend for HangingClose {
        async fn authenticate(&self, _cred: &Credential) -> ferrolap_common::Result<Principal> {
            Err(Error::new(ErrorKind::AccessDenied, "unused"))
        }

        async fn open_session(
            &self,
            _who: Principal,
            _opts: SessionOptions,
        ) -> ferrolap_common::Result<SessionHandle> {
            Err(Error::unsupported("unused"))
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
            Err(Error::unsupported("unused"))
        }

        async fn prepare(
            &self,
            _session: &SessionHandle,
            _sql: &str,
        ) -> ferrolap_common::Result<PreparedInfo> {
            Err(Error::unsupported("unused"))
        }

        async fn execute_prepared(
            &self,
            _session: &SessionHandle,
            _id: StmtId,
            _params: Vec<ScalarParam>,
        ) -> ferrolap_common::Result<QueryOutput> {
            Err(Error::unsupported("unused"))
        }

        async fn close_session(&self, _session: SessionHandle) {
            let notified = self.release.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.started.store(true, Ordering::SeqCst);
            notified.await;
            self.closes.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn abort_during_hanging_close_still_finishes_when_shutdown_waits() {
        let started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());
        let closes = Arc::new(AtomicUsize::new(0));
        let backend = Arc::new(HangingClose {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            closes: Arc::clone(&closes),
        });
        let cleanups = CleanupRegistry::new();
        let state = Arc::new(test_state(backend, cleanups.clone()));
        *lock_mutex(&state.session) = Some(SessionHandle { id: 9 });

        let state_for_task = Arc::clone(&state);
        let connection = tokio::spawn(async move {
            schedule_close(&state_for_task);
            std::future::pending::<()>().await;
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !started.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("close_session should start");

        connection.abort();
        let _ = connection.await;

        let cleanups_for_wait = Arc::clone(&cleanups);
        let mut waiting = tokio::spawn(async move { cleanups_for_wait.join_all().await });
        tokio::select! {
            _ = &mut waiting => {
                panic!("cleanup wait returned while close_session was still hanging");
            }
            _ = tokio::time::sleep(Duration::from_millis(80)) => {}
        }
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("shutdown must wait for the detached close")
            .unwrap();
        assert_eq!(closes.load(Ordering::SeqCst), 1);
        drop(state);
    }

    #[tokio::test]
    async fn stop_connections_waits_for_tasks_that_are_still_running() {
        let shutdown = ShutdownSignal::new();
        let task_shutdown = shutdown.clone();
        let finished = Arc::new(AtomicBool::new(false));
        let finished_task = Arc::clone(&finished);
        let task = tokio::spawn(async move {
            task_shutdown.cancelled().await;
            finished_task.store(true, Ordering::SeqCst);
        });
        let cleanups = CleanupRegistry::new();
        stop_connections(&shutdown, vec![task], &cleanups).await;
        assert!(finished.load(Ordering::SeqCst));
    }

    /// 评审非阻塞意见 4：延迟路径上包头被拆成不足 4 字节写出时，后续字节仍按正确的包边界解析，
    /// 结束包照常回填警告数；flush 时未拼完的字节不会被丢弃。
    #[tokio::test]
    async fn followup_split_packet_header_keeps_boundaries() {
        use tokio::io::AsyncWriteExt;
        let (inner, mut client) = tokio::io::duplex(4096);
        let state = Arc::new(test_state(
            Arc::new(RecordingBackend::allowing()),
            CleanupRegistry::new(),
        ));
        state.warning_count.store(3, Ordering::Relaxed);
        let mut writer = QueryWrite {
            inner,
            state: Arc::clone(&state),
            remaining: 0,
            continuation: false,
            interruption: None,
            interruption_deadline: None,
            pending: Vec::new(),
            pending_offset: 0,
            held: Vec::new(),
            assembling: Vec::new(),
            assemble_need: 0,
            header_prefix: Vec::new(),
            direct_header: Vec::new(),
        };
        let row = [3u8, 0, 0, 1, b'\x01', b'a', b'b'];
        let eof = [5u8, 0, 0, 2, 0xfe, 0, 0, 2, 0];
        // 行包的包头拆成 1 + 3 字节写出。
        writer.write_all(&row[..1]).await.unwrap();
        writer.write_all(&row[1..]).await.unwrap();
        // EOF 包头拆成 2 + 2 字节，负载再拆开。
        writer.write_all(&eof[..2]).await.unwrap();
        writer.write_all(&eof[2..6]).await.unwrap();
        writer.write_all(&eof[6..]).await.unwrap();
        writer.flush().await.unwrap();
        let mut got = vec![0u8; row.len() + eof.len()];
        client.read_exact(&mut got).await.unwrap();
        assert_eq!(&got[..row.len()], &row);
        let mut expected_eof = eof;
        expected_eof[5] = 3;
        assert_eq!(&got[row.len()..], &expected_eof);

        // flush 发生在只收到部分包头时：已收到的字节原样写出，不丢弃。
        writer.write_all(&row[..2]).await.unwrap();
        writer.flush().await.unwrap();
        let mut partial = vec![0u8; 2];
        client.read_exact(&mut partial).await.unwrap();
        assert_eq!(partial, row[..2]);
        writer.write_all(&row[2..]).await.unwrap();
        writer.flush().await.unwrap();
        let mut rest = vec![0u8; row.len() - 2];
        client.read_exact(&mut rest).await.unwrap();
        assert_eq!(rest, row[2..]);
    }

    #[test]
    fn followup_patches_result_terminators_only() {
        // 经典 EOF：FE 00 00 02 00
        let mut eof = vec![5, 0, 0, 7, 0xfe, 0, 0, 2, 0];
        patch_terminator_warnings(&mut eof, 3);
        assert_eq!(&eof[5..7], &[3, 0]);
        // DEPRECATE_EOF 结束 OK：FE 00 00 02 00 00 00
        let mut ok = vec![7, 0, 0, 9, 0xfe, 0, 0, 2, 0, 0, 0];
        patch_terminator_warnings(&mut ok, 2);
        assert_eq!(&ok[9..11], &[2, 0]);
        // 带空 info 的结束 OK（8 字节负载）
        let mut ok_info = vec![8, 0, 0, 9, 0xfe, 0, 0, 2, 0, 0, 0, 0];
        patch_terminator_warnings(&mut ok_info, 1);
        assert_eq!(&ok_info[9..11], &[1, 0]);
        // 普通 OK（00 开头）不动
        let mut plain = vec![7, 0, 0, 1, 0x00, 0, 0, 2, 0, 0, 0];
        let before = plain.clone();
        patch_terminator_warnings(&mut plain, 5);
        assert_eq!(plain, before);
        // 以 FE 开头的长字符串行（8 字节长度编码）不动
        let mut row = vec![12, 0, 0, 3, 0xfe, 0, 0, 0, 1, 0, 0, 0, 0, b'a', b'b', b'c'];
        let before = row.clone();
        patch_terminator_warnings(&mut row, 5);
        assert_eq!(row, before);
        // ERR 包不动
        let mut err = vec![
            9, 0, 0, 2, 0xff, 0xd3, 0x04, b'#', b'4', b'2', b'0', b'0', b'0',
        ];
        let before = err.clone();
        patch_terminator_warnings(&mut err, 5);
        assert_eq!(err, before);
    }
}
