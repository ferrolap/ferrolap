//! Protocol-neutral session and result types.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.4.
//! MySQL is the first frontend and lives in `ferrolap-protocol-mysql`.
//! This crate does not depend on DataFusion or opensrv. It does not call
//! storage lookup; that path belongs to the planner behind [`QueryBackend`].

#![deny(missing_docs)]

mod connection;

pub use connection::{ProtocolConnection, ProtocolStatement};

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use ferrolap_common::{QueryStatus, Result, StmtKind, WireProtocol};
use ferrolap_types::LogicalType;

/// Asynchronous stream of Arrow result batches or execution errors.
pub type QueryBatchStream = futures::stream::BoxStream<'static, Result<RecordBatch>>;

/// SQL dialect selected for parsing statements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlDialectKind {
    /// MySQL-compatible SQL syntax.
    MySql,
    /// PostgreSQL-compatible SQL syntax.
    Postgres,
}

/// Identifier rules selected for a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentifierPolicyKind {
    /// MySQL identifier rules.
    MySql,
    /// PostgreSQL identifier rules.
    Postgres,
}

/// Client identity information supplied when opening a session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientInfo {
    /// Client user name.
    pub user: String,
    /// Client host.
    pub host: String,
}

/// Options for a newly opened session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionOptions {
    /// SQL parsing dialect.
    pub dialect: SqlDialectKind,
    /// Identifier normalization policy.
    pub ident_policy: IdentifierPolicyKind,
    /// Client information.
    pub client: ClientInfo,
    /// Initial database, if requested.
    pub initial_db: Option<String>,
}

/// Credentials supplied by a client during authentication.
///
/// Wire protocols fill [`Self::plugin`], [`Self::scramble`] and
/// [`Self::auth_data`] with the bytes they received and leave
/// [`Self::password`] empty; they never turn a wire response back into a
/// plaintext password. [`Self::password`] is only for callers that are not
/// a wire protocol, and is used when [`Self::plugin`] is empty.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Credential {
    /// User name supplied at login.
    pub user: String,
    /// Plaintext password from a caller that is not a wire protocol.
    pub password: String,
    /// Database requested during authentication, if any.
    pub database: Option<String>,
    /// Wire authentication plugin, for example `mysql_native_password`.
    /// Empty when the caller supplied [`Self::password`] instead.
    pub plugin: String,
    /// Server scramble (salt) the client answered.
    pub scramble: Vec<u8>,
    /// Client auth response computed from [`Self::scramble`].
    pub auth_data: Vec<u8>,
}

/// Identity established by successful authentication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    /// Authenticated user name.
    pub user: String,
}

/// Handle used to address an open session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionHandle {
    /// Backend-assigned session identifier.
    pub id: u64,
}

/// Identifier of a prepared statement within a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StmtId(pub u32);

/// Metadata returned after preparing a statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedInfo {
    /// Identifier used to execute the prepared statement.
    pub id: StmtId,
    /// Number of parameter slots in the statement.
    pub param_count: u16,
    /// Arrow schema of the statement's result columns.
    ///
    /// Empty when the statement has no result set. For SELECT, this is taken
    /// from the bound logical plan so PREPARE column metadata can match the
    /// EXECUTE result schema (column count and types for non-placeholder
    /// expressions).
    pub columns: SchemaRef,
}

/// Scalar value bound to a prepared statement parameter.
#[derive(Clone, Debug, PartialEq)]
pub enum ScalarParam {
    /// SQL NULL.
    Null,
    /// Boolean value.
    Bool(bool),
    /// Signed 64-bit integer.
    Int64(i64),
    /// UTF-8 text.
    Utf8(String),
    /// IEEE-754 binary64 float (FLOAT 按原值扩展而来).
    Float64(f64),
    /// Calendar date as Arrow `Date32` days since 1970-01-01.
    Date(i32),
    /// Timestamp as microseconds since 1970-01-01 00:00:00 (no time zone).
    Datetime(i64),
    /// Raw binary bytes (including non-UTF-8).
    Binary(Vec<u8>),
}

/// Result of executing a statement.
pub enum QueryOutput {
    /// A schema and a stream of result rows.
    Rows {
        /// Schema of the result batches, including when there are no rows.
        schema: SchemaRef,
        /// Stream of result batches.
        stream: QueryBatchStream,
    },
    /// Command completion metadata.
    Affected {
        /// Number of rows affected.
        rows: u64,
        /// Generated insert ID, if available.
        last_insert_id: Option<u64>,
        /// Number of warnings reported for the statement.
        warnings: u16,
    },
}

/// Shared shutdown request. Clones observe the same request.
///
/// [`Self::request`] is the shutdown entry point. Serving loops wait on
/// [`Self::cancelled`] instead of polling.
#[derive(Clone, Debug)]
pub struct ShutdownSignal {
    inner: Arc<ShutdownInner>,
}

#[derive(Debug)]
struct ShutdownInner {
    flag: AtomicBool,
    next_id: AtomicU64,
    waiters: std::sync::Mutex<Vec<ShutdownWaiter>>,
}

#[derive(Debug)]
struct ShutdownWaiter {
    id: u64,
    waker: Waker,
}

impl Default for ShutdownSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl ShutdownSignal {
    /// Create a shutdown signal with no pending request.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(ShutdownInner {
                flag: AtomicBool::new(false),
                next_id: AtomicU64::new(1),
                waiters: std::sync::Mutex::new(Vec::new()),
            }),
        }
    }

    /// Mark shutdown as requested and wake every waiter.
    pub fn request(&self) {
        self.inner.flag.store(true, Ordering::SeqCst);
        let waiters = {
            let mut guard = lock_waiters(&self.inner.waiters);
            std::mem::take(&mut *guard)
        };
        for waiter in waiters {
            waiter.waker.wake();
        }
    }

    /// Return whether shutdown has been requested.
    pub fn is_requested(&self) -> bool {
        self.inner.flag.load(Ordering::SeqCst)
    }

    /// Resolves when [`Self::request`] has been called.
    ///
    /// The future is ready immediately if shutdown was already requested.
    pub fn cancelled(&self) -> ShutdownWait {
        ShutdownWait::new(Arc::clone(&self.inner))
    }

    #[cfg(test)]
    fn waiter_count(&self) -> usize {
        lock_waiters(&self.inner.waiters).len()
    }
}

fn lock_waiters(
    waiters: &std::sync::Mutex<Vec<ShutdownWaiter>>,
) -> std::sync::MutexGuard<'_, Vec<ShutdownWaiter>> {
    match waiters.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Future from [`ShutdownSignal::cancelled`].
///
/// Each waiter has one registration. Polling updates that waker in place, and
/// dropping the future removes it, so ended connections do not accumulate.
#[derive(Debug)]
pub struct ShutdownWait {
    inner: Arc<ShutdownInner>,
    id: u64,
}

impl ShutdownWait {
    fn new(inner: Arc<ShutdownInner>) -> Self {
        let id = inner.next_id.fetch_add(1, Ordering::Relaxed);
        Self { inner, id }
    }

    fn deregister(&self) {
        lock_waiters(&self.inner.waiters).retain(|waiter| waiter.id != self.id);
    }
}

impl Drop for ShutdownWait {
    fn drop(&mut self) {
        self.deregister();
    }
}

impl Future for ShutdownWait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.flag.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        {
            let mut waiters = lock_waiters(&self.inner.waiters);
            if let Some(waiter) = waiters.iter_mut().find(|waiter| waiter.id == self.id) {
                waiter.waker = cx.waker().clone();
            } else {
                waiters.push(ShutdownWaiter {
                    id: self.id,
                    waker: cx.waker().clone(),
                });
            }
        }
        if self.inner.flag.load(Ordering::SeqCst) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// 前端观察到的一条连接事件，供 `/metrics` 计数。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionEvent {
    /// 连接已接入并开始服务。
    Accepted,
    /// 连接结束。
    Closed,
    /// 连接在建立会话前被拒绝。
    Rejected(RejectReason),
}

/// 拒绝连接的封闭原因。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectReason {
    /// 认证失败。
    AccessDenied,
    /// 连接数达到上限。
    Limit,
    /// 进程正在关闭。
    Closing,
    /// 握手或请求无法解析。
    Invalid,
}

/// Authentication, session management, and execution services used by frontends.
#[async_trait]
pub trait QueryBackend: Send + Sync + 'static {
    /// Authenticate client credentials and return the authenticated identity.
    async fn authenticate(&self, cred: &Credential) -> Result<Principal>;
    /// 记录连接接入、结束或拒绝。默认不做任何事。
    fn on_connection_event(&self, _event: ConnectionEvent) {}
    /// 一条语句在协议层到达终态时调用，每条语句一次。
    ///
    /// `elapsed` 从协议开始处理该语句算到终态，包含结果流的执行时间。
    /// 默认不记账。嵌入式调用不经过协议层，因此不会被记成某种 `protocol`。
    fn on_statement_finished(
        &self,
        _protocol: WireProtocol,
        _kind: StmtKind,
        _status: QueryStatus,
        _elapsed: Duration,
    ) {
    }
    /// Open a session for an authenticated principal using the supplied options.
    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle>;
    /// 使用握手连接和认证身份打开协议会话。
    async fn open_protocol_session(
        &self,
        who: Principal,
        opts: SessionOptions,
        _connection: Arc<ProtocolConnection>,
    ) -> Result<SessionHandle> {
        self.open_session(who, opts).await
    }
    /// 按会话的标识符规则选择当前库。库名是原始名称，无需 SQL 引号。
    /// 查找失败时保留原来的当前库。
    async fn select_database(&self, session: &SessionHandle, name: &str) -> Result<()>;
    /// Execute SQL in the specified session.
    async fn execute(&self, session: &SessionHandle, sql: &str) -> Result<QueryOutput>;
    /// 在指定会话中查找表，返回目录中的表名和列定义。
    async fn table_schema(
        &self,
        _session: &SessionHandle,
        _database: Option<&str>,
        _table: &str,
    ) -> Result<(String, SchemaRef)> {
        Err(ferrolap_common::Error::unsupported(
            "table metadata is not implemented",
        ))
    }
    /// Prepare a statement in the specified session and return its parameter metadata.
    async fn prepare(&self, session: &SessionHandle, sql: &str) -> Result<PreparedInfo>;
    /// Execute a session's prepared statement with positional parameter values.
    async fn execute_prepared(
        &self,
        session: &SessionHandle,
        id: StmtId,
        params: Vec<ScalarParam>,
    ) -> Result<QueryOutput>;
    /// Drop one prepared statement from the session cache.
    ///
    /// Default keeps the cache entry until the session closes. Protocol
    /// frontends call this from `COM_STMT_CLOSE`.
    async fn close_prepared(&self, _session: &SessionHandle, _id: StmtId) -> Result<()> {
        Ok(())
    }
    /// 指定会话诊断区当前的警告数，用于结果集结束包（EOF 或 OK）的 warning count。
    ///
    /// 默认返回 0；不提供警告的后端保持原有行为。
    fn session_warning_count(&self, _session: &SessionHandle) -> u16 {
        0
    }
    /// Close the session and release its resources.
    async fn close_session(&self, session: SessionHandle);
}

/// Wire-protocol service backed by a protocol-neutral query backend.
#[async_trait]
pub trait ProtocolFrontend: Send + Sync {
    /// Return the protocol name.
    fn name(&self) -> &'static str;
    /// 在给定监听套接字上用 backend 和关闭信号服务客户端。
    ///
    /// 不检查空密码监听策略，生产路径必须走 start_mysql。
    /// 此底层入口不强制空密码监听策略（MVP §6.2）；发布的二进制只能经
    /// `ferrolap_server::start_mysql` / `assemble_frontends` 打开监听。
    async fn serve(
        self: Box<Self>,
        listener: std::net::TcpListener,
        backend: Arc<dyn QueryBackend>,
        shutdown: ShutdownSignal,
    ) -> Result<()>;
}

/// Arrow schema helper so this crate's direct `arrow` dependency is the one
/// frontends use for result batches, not a DataFusion re-export.
pub fn result_field_type(logical: &LogicalType) -> arrow::datatypes::DataType {
    logical.to_arrow()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_and_arrow_type_are_local() {
        let signal = ShutdownSignal::new();
        assert!(!signal.is_requested());
        signal.request();
        assert!(signal.is_requested());
        assert_eq!(
            result_field_type(&LogicalType::BigInt),
            arrow::datatypes::DataType::Int64
        );
    }

    #[test]
    fn shutdown_wait_is_pending_until_request() {
        let signal = ShutdownSignal::new();
        let mut cx = Context::from_waker(Waker::noop());
        let mut waiting = Box::pin(signal.cancelled());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        signal.request();
        assert!(waiting.as_mut().poll(&mut cx).is_ready());

        let mut already = Box::pin(signal.cancelled());
        assert!(already.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn dropped_shutdown_waits_do_not_accumulate() {
        let signal = ShutdownSignal::new();
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..32 {
            let mut waiting = Box::pin(signal.cancelled());
            assert!(waiting.as_mut().poll(&mut cx).is_pending());
            drop(waiting);
        }
        assert_eq!(signal.waiter_count(), 0);

        let mut waiting = Box::pin(signal.cancelled());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert!(waiting.as_mut().poll(&mut cx).is_pending());
        assert_eq!(signal.waiter_count(), 1);
        drop(waiting);
        assert_eq!(signal.waiter_count(), 0);
    }
}
