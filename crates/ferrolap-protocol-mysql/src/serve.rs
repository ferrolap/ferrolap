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

use std::fs::File;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ferrolap_common::{Error, MysqlConfig, Result};
use ferrolap_protocol::{
    ClientInfo, Credential, IdentifierPolicyKind, QueryBackend, QueryOutput, SessionHandle,
    SessionOptions, ShutdownSignal, SqlDialectKind,
};
use ferrolap_sql::split_statements;
use futures::StreamExt;
use opensrv_mysql::{
    AsyncMysqlIntermediary, AsyncMysqlShim, CapabilityFlags, Column, ColumnFlags, ColumnType,
    DisconnectHook, InitWriter, IntermediaryOptions, OkResponse, ParamParser, QueryResultWriter,
    StatementMetaWriter,
};
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::map_error_kind;
use crate::resultset::{columns_for_schema, text_rows};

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
    connect_id: u32,
    version: String,
    peer_host: String,
    /// 执行期间检测到客户端已断开（FIN、连接重置、缓冲中的 COM_QUIT）或写结果失败时取消。
    /// 正在执行的语句与多语句剩余部分都看这个 token（Q12）。
    disconnect: CancellationToken,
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
            connect_id,
            version,
            peer_host,
            disconnect: CancellationToken::new(),
        }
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
        self.state.connect_id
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
        match self.state.backend.open_session(principal, options).await {
            Ok(handle) => {
                *lock_mutex(&self.state.session) = Some(handle);
                true
            }
            Err(_) => false,
        }
    }

    async fn on_prepare<'a>(
        &'a mut self,
        _query: &'a str,
        info: StatementMetaWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        info.error(
            opensrv_mysql::ErrorKind::ER_NOT_SUPPORTED_YET,
            &b"prepared statements are not implemented"[..],
        )
        .await?;
        Ok(())
    }

    async fn on_execute<'a>(
        &'a mut self,
        _id: u32,
        _params: ParamParser<'a>,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        reject_command(results).await
    }

    async fn on_close(&mut self, _stmt: u32) {}

    async fn on_query<'a>(
        &'a mut self,
        query: &'a str,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        let result = run_query(&self.state, query, results).await;
        if result.is_err() {
            // 写结果失败（对端已断开）：取消本连接上的语句，连接随后退出并 close_session。
            self.state.disconnect.cancel();
        }
        result
    }

    async fn on_init<'a>(
        &'a mut self,
        _schema: &'a str,
        writer: InitWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        writer
            .error(
                opensrv_mysql::ErrorKind::ER_NOT_SUPPORTED_YET,
                &b"COM_INIT_DB is not implemented"[..],
            )
            .await?;
        Ok(())
    }
}

/// 在协议层拆开 COM_QUERY：逐条 `execute`，按序写结果集。
///
/// 客户端未声明 `CLIENT_MULTI_STATEMENTS` 却发来多条语句时整段拒绝，一条也不执行。
/// 中途失败时已成功的结果仍发出，随后跟 ERR，停止后续语句。
async fn run_query<W>(
    state: &ConnectionState,
    query: &str,
    mut results: QueryResultWriter<'_, W>,
) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    let allow_multi = results
        .client_capabilities()
        .contains(CapabilityFlags::CLIENT_MULTI_STATEMENTS);
    let split = split_statements(query);
    if split.statements.is_empty() {
        let error = split
            .error
            .unwrap_or_else(|| Error::parse("expected a SQL statement"));
        return write_error(results, &error).await;
    }
    let is_multi = split.statements.len() > 1 || split.error.is_some();
    if is_multi && !allow_multi {
        return write_error(
            results,
            &Error::unsupported("multiple statements require CLIENT_MULTI_STATEMENTS"),
        )
        .await;
    }
    let session = lock_mutex(&state.session).as_ref().copied();
    let Some(session) = session else {
        return write_error(
            results,
            &Error::internal("COM_QUERY received before a session was opened"),
        )
        .await;
    };
    let last = split.statements.len() - 1;
    let trailing_error = split.error.is_some();
    let disconnect = &state.disconnect;
    for (index, sql) in split.statements.iter().enumerate() {
        if disconnect.is_cancelled() {
            return Ok(());
        }
        let more = index < last || trailing_error;
        // 客户端在执行期间断开：丢弃执行 future 即取消该语句，剩余语句不再执行。
        let executed = tokio::select! {
            biased;
            () = disconnect.cancelled() => return Ok(()),
            executed = state.backend.execute(&session, sql) => executed,
        };
        match executed {
            Ok(output) => match write_output(results, output, more, disconnect).await? {
                Some(mut next) => {
                    // 上一条的 OK / EOF 默认延后到下一个结果集才写；这里先写出，
                    // 写失败即返回，剩余语句不再执行。
                    next.flush_pending_more().await?;
                    results = next;
                }
                None => return Ok(()),
            },
            Err(error) => return write_error(results, &error).await,
        }
    }
    if let Some(error) = split.error {
        return write_error(results, &error).await;
    }
    Ok(())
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
            error.message().as_bytes(),
        )
        .await
}

async fn write_output<'a, W>(
    results: QueryResultWriter<'a, W>,
    output: QueryOutput,
    more: bool,
    disconnect: &CancellationToken,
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
            if more {
                Ok(Some(results.complete_one(ok).await?))
            } else {
                results.completed(ok).await?;
                Ok(None)
            }
        }
        QueryOutput::Rows { schema, mut stream } => {
            let columns = match opensrv_columns(schema.as_ref()) {
                Ok(columns) => columns,
                Err(error) => {
                    write_error(results, &error).await?;
                    return Ok(None);
                }
            };
            let mut writer = results.start(&columns).await?;
            loop {
                // 流式结果同样在断连时停止拉取，丢弃 stream 即取消执行。
                let batch = tokio::select! {
                    biased;
                    () = disconnect.cancelled() => return Ok(None),
                    batch = stream.next() => batch,
                };
                let Some(batch) = batch else {
                    break;
                };
                let batch = match batch {
                    Ok(batch) => batch,
                    Err(error) => {
                        let mapped = map_error_kind(error.kind());
                        writer
                            .finish_error_with(
                                mapped.errno,
                                mapped.sqlstate.as_bytes(),
                                error.message().as_bytes(),
                            )
                            .await?;
                        return Ok(None);
                    }
                };
                let rows = match text_rows(&batch) {
                    Ok(rows) => rows,
                    Err(error) => {
                        let mapped = map_error_kind(error.kind());
                        writer
                            .finish_error_with(
                                mapped.errno,
                                mapped.sqlstate.as_bytes(),
                                error.message().as_bytes(),
                            )
                            .await?;
                        return Ok(None);
                    }
                };
                for row in rows {
                    for value in row {
                        match value {
                            None => writer.write_col(None::<&[u8]>)?,
                            Some(bytes) => writer.write_col(bytes.as_slice())?,
                        }
                    }
                    writer.end_row().await?;
                }
            }
            if more {
                Ok(Some(writer.finish_one().await?))
            } else {
                writer.finish().await?;
                Ok(None)
            }
        }
    }
}

fn opensrv_columns(schema: &arrow::datatypes::Schema) -> ferrolap_common::Result<Vec<Column>> {
    columns_for_schema(schema)?
        .into_iter()
        .map(|column| {
            let coltype = ColumnType::try_from(column.column_type.type_code).map_err(|code| {
                Error::internal(format!("unknown MySQL column type code {code}"))
            })?;
            Ok(Column {
                table: String::new(),
                column: column.name,
                collen: column.column_type.length,
                coltype,
                colflags: ColumnFlags::from_bits_truncate(column.flags),
            })
        })
        .collect()
}

async fn reject_command<W>(results: QueryResultWriter<'_, W>) -> io::Result<()>
where
    W: AsyncWrite + Send + Unpin,
{
    results
        .error(
            opensrv_mysql::ErrorKind::ER_NOT_SUPPORTED_YET,
            &b"command is not implemented"[..],
        )
        .await
}

/// Draw a scramble that is stable for one connection and different from
/// opensrv's compiled-in salt. NUL and `$` are rewritten so the bytes can
/// travel in a handshake packet.
fn random_salt() -> io::Result<[u8; SALT_LEN]> {
    let mut salt = [0u8; SALT_LEN];
    let mut file = File::open("/dev/urandom")?;
    for _ in 0..8 {
        file.read_exact(&mut salt)?;
        for byte in &mut salt {
            if *byte == 0 || *byte == b'$' {
                *byte = b'a';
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

async fn drive_connection(
    stream: tokio::net::TcpStream,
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
        AsyncMysqlIntermediary::run_with_options(
            MysqlShim {
                state: state_for_run,
            },
            read,
            write,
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
        _ = &mut drive => {}
    }
    drop(drive);
    // QUIT, an opensrv error (including auth failure), shutdown, and a dropped
    // peer all arrive here. Abort before this line is covered by
    // `ConnectionState`'s destructor, which uses the same registry.
    schedule_close(&state);
}

async fn accept_loop(
    listener: TcpListener,
    version: String,
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
) -> Result<()> {
    let cleanups = CleanupRegistry::new();
    let mut next_id = 1u32;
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
                    break;
                }
                let connect_id = next_id;
                next_id = next_id.wrapping_add(1).max(1);
                let backend = Arc::clone(&backend);
                let version = version.clone();
                let shutdown = shutdown.clone();
                let cleanups = Arc::clone(&cleanups);
                tasks.push(tokio::spawn(async move {
                    drive_connection(
                        stream,
                        peer.ip().to_string(),
                        connect_id,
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
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
) -> Result<()> {
    accept_loop(listener, version, backend, shutdown).await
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
    use ferrolap_common::ErrorKind;
    use ferrolap_protocol::{
        PreparedInfo, Principal, QueryOutput, ScalarParam, SessionHandle, StmtId,
    };

    use super::*;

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
        opens: AtomicUsize,
        closes: AtomicUsize,
        saw_empty_password: Mutex<bool>,
        last: Mutex<Option<Credential>>,
    }

    impl RecordingBackend {
        fn allowing() -> Self {
            Self::new(true)
        }

        fn new(allow: bool) -> Self {
            Self {
                allow,
                opens: AtomicUsize::new(0),
                closes: AtomicUsize::new(0),
                saw_empty_password: Mutex::new(false),
                last: Mutex::new(None),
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

        async fn open_session(
            &self,
            who: Principal,
            _opts: SessionOptions,
        ) -> ferrolap_common::Result<SessionHandle> {
            assert_eq!(who.user, "root");
            let id = self.opens.fetch_add(1, Ordering::SeqCst) as u64 + 1;
            Ok(SessionHandle { id })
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
    async fn backend_refusal_rejects_without_opening_a_session() {
        let backend = Arc::new(RecordingBackend::new(false));
        let cleanups = CleanupRegistry::new();
        let state = Arc::new(test_state(backend.clone(), cleanups));
        assert!(!shim_authenticate(Arc::clone(&state), &[]).await);
        assert_eq!(backend.opens.load(Ordering::SeqCst), 0);
        assert!(lock_mutex(&state.session).is_none());
    }

    #[test]
    fn salts_differ_from_each_other_and_from_upstream() {
        let mut seen = Vec::new();
        for _ in 0..4 {
            let salt = random_salt().unwrap();
            assert_ne!(salt, UPSTREAM_FIXED_SALT);
            assert!(salt.iter().all(|byte| *byte != 0 && *byte != b'$'));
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
}
