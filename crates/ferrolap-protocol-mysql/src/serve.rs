//! MySQL listen loop, handshake, and connection lifetime.
//!
//! Serving and shutdown are separate from `ferrolapd`'s `run_with`, which
//! returns as soon as the process is assembled. [`MysqlFrontend::start`] binds
//! a socket and returns while the accept loop runs; [`MysqlServer::shutdown`]
//! stops it.
//!
//! Authentication on the wire always fails in this slice. Password checks are
//! P5. Upstream opensrv behavior that this crate does not patch is listed in
//! `docs/reference/compatibility-differences.md`.

use std::fs::File;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ferrolap_common::{Error, MysqlConfig, Result};
use ferrolap_protocol::{
    ClientInfo, Credential, IdentifierPolicyKind, QueryBackend, SessionHandle, SessionOptions,
    ShutdownSignal, SqlDialectKind,
};
use opensrv_mysql::{
    AsyncMysqlIntermediary, AsyncMysqlShim, InitWriter, ParamParser, QueryResultWriter,
    StatementMetaWriter,
};
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Upstream greeting scramble. `salt` must not return this fixed value.
const UPSTREAM_FIXED_SALT: [u8; SALT_LEN] = *b";X,po_k}>o6^Wz!/kM}N";
const SALT_LEN: usize = 20;
const NATIVE_PASSWORD: &str = "mysql_native_password";

/// A MySQL listener whose accept loop is already running.
#[derive(Debug)]
///
/// Dropping the handle requests shutdown but does not wait for connection
/// tasks. Call [`Self::shutdown`] to wait until they have exited and any
/// sessions they opened have been closed.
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

/// Per-connection handshake state shared by the opensrv shim and the task
/// that must close the session when that shim is finished.
struct ConnectionState {
    backend: Arc<dyn QueryBackend>,
    session: Mutex<Option<SessionHandle>>,
    salt: [u8; SALT_LEN],
    connect_id: u32,
    version: String,
    peer_host: String,
}

impl ConnectionState {
    fn new(
        backend: Arc<dyn QueryBackend>,
        salt: [u8; SALT_LEN],
        connect_id: u32,
        version: String,
        peer_host: String,
    ) -> Self {
        Self {
            backend,
            session: Mutex::new(None),
            salt,
            connect_id,
            version,
            peer_host,
        }
    }
}

impl Drop for ConnectionState {
    fn drop(&mut self) {
        let Some(session) = self.session.get_mut().unwrap().take() else {
            return;
        };
        let backend = Arc::clone(&self.backend);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // Detach: the task only exists so an aborted connection still
            // reaches close_session. The runtime observes it independently.
            drop(handle.spawn(async move {
                backend.close_session(session).await;
            }));
        }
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

    /// P4 never accepts a connection. P5 owns hash verification.
    ///
    /// Wire auth bytes are not copied into [`Credential::password`]. A test
    /// backend may still return `Ok`; the session it opens is closed when this
    /// connection task exits, and the client is still rejected.
    async fn authenticate(
        &self,
        _auth_plugin: &str,
        username: &[u8],
        _salt: &[u8],
        _auth_data: &[u8],
    ) -> bool {
        let Ok(user) = std::str::from_utf8(username) else {
            return false;
        };
        let cred = Credential {
            user: user.to_owned(),
            password: String::new(),
            database: None,
        };
        if let Ok(principal) = self.state.backend.authenticate(&cred).await {
            let options = SessionOptions {
                dialect: SqlDialectKind::MySql,
                ident_policy: IdentifierPolicyKind::MySql,
                client: ClientInfo {
                    user: principal.user.clone(),
                    host: self.state.peer_host.clone(),
                },
                initial_db: None,
            };
            if let Ok(handle) = self.state.backend.open_session(principal, options).await {
                *self.state.session.lock().unwrap() = Some(handle);
            }
        }
        false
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
        _query: &'a str,
        results: QueryResultWriter<'a, W>,
    ) -> Result<(), Self::Error> {
        reject_command(results).await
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

async fn finish_connection(state: &ConnectionState) {
    let session = state.session.lock().unwrap().take();
    if let Some(session) = session {
        state.backend.close_session(session).await;
    }
}

async fn drive_connection(
    stream: tokio::net::TcpStream,
    peer_host: String,
    connect_id: u32,
    version: String,
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
) {
    let Ok(salt) = random_salt() else {
        return;
    };
    let state = Arc::new(ConnectionState::new(
        Arc::clone(&backend),
        salt,
        connect_id,
        version,
        peer_host,
    ));
    let state_for_run = Arc::clone(&state);
    let mut drive = Box::pin(async move {
        let (read, write) = tokio::io::split(stream);
        AsyncMysqlIntermediary::run_on(
            MysqlShim {
                state: state_for_run,
            },
            read,
            write,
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
    // peer all arrive here. `ConnectionState`'s destructor covers a task abort
    // that skips this line.
    finish_connection(&state).await;
}

async fn accept_loop(
    listener: TcpListener,
    version: String,
    backend: Arc<dyn QueryBackend>,
    shutdown: ShutdownSignal,
) -> Result<()> {
    let mut next_id = 1u32;
    let mut tasks = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        if shutdown.is_requested() {
                            break;
                        }
                        return Err(Error::internal(format!("accept mysql connection: {err}")));
                    }
                };
                reap_finished(&mut tasks).await?;
                if shutdown.is_requested() {
                    break;
                }
                let connect_id = next_id;
                next_id = next_id.wrapping_add(1).max(1);
                let backend = Arc::clone(&backend);
                let version = version.clone();
                let shutdown = shutdown.clone();
                tasks.push(tokio::spawn(async move {
                    drive_connection(stream, peer.ip().to_string(), connect_id, version, backend, shutdown).await;
                }));
            }
        }
    }
    for task in tasks {
        join_connection(task).await?;
    }
    Ok(())
}

async fn reap_finished(tasks: &mut Vec<JoinHandle<()>>) -> Result<()> {
    let pending = std::mem::take(tasks);
    for task in pending {
        if task.is_finished() {
            join_connection(task).await?;
        } else {
            tasks.push(task);
        }
    }
    Ok(())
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
    if server_version.is_empty() {
        return Err(Error::invalid_argument(
            "mysql.server_version must not be empty",
        ));
    }
    Ok(server_version)
}

pub(crate) fn default_version() -> String {
    MysqlConfig::DEFAULT_SERVER_VERSION.to_owned()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use ferrolap_common::ErrorKind;
    use ferrolap_protocol::{
        PreparedInfo, Principal, QueryOutput, ScalarParam, SessionHandle, StmtId,
    };

    use super::*;

    struct RecordingBackend {
        allow: bool,
        opens: AtomicUsize,
        closes: AtomicUsize,
        saw_empty_password: Mutex<bool>,
    }

    impl RecordingBackend {
        fn allowing() -> Self {
            Self {
                allow: true,
                opens: AtomicUsize::new(0),
                closes: AtomicUsize::new(0),
                saw_empty_password: Mutex::new(false),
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
        let state = ConnectionState::new(
            backend.clone(),
            [b'a'; SALT_LEN],
            1,
            default_version(),
            "127.0.0.1".to_owned(),
        );
        *state.session.lock().unwrap() = Some(SessionHandle { id: 3 });
        finish_connection(&state).await;
        finish_connection(&state).await;
        assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dropping_connection_state_closes_an_open_session() {
        let backend = Arc::new(RecordingBackend::allowing());
        let state = ConnectionState::new(
            backend.clone(),
            [b'b'; SALT_LEN],
            2,
            default_version(),
            "127.0.0.1".to_owned(),
        );
        *state.session.lock().unwrap() = Some(SessionHandle { id: 4 });
        drop(state);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while backend.closes.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("Drop should close the session");
        assert_eq!(backend.closes.load(Ordering::SeqCst), 1);
    }
}
