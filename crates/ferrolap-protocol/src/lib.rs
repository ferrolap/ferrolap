//! Protocol-neutral session and result types.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.4.
//! MySQL is the first frontend and lives in `ferrolap-protocol-mysql`.
//! This crate does not depend on DataFusion or opensrv. It does not call
//! storage lookup; that path belongs to the planner behind [`QueryBackend`].

#![deny(missing_docs)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use ferrolap_common::Result;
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    /// User name supplied at login.
    pub user: String,
    /// Password supplied by the client.
    pub password: String,
    /// Database requested during authentication, if any.
    pub database: Option<String>,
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

/// Shared shutdown request flag. Clones observe the same request.
#[derive(Clone, Debug)]
pub struct ShutdownSignal {
    flag: Arc<AtomicBool>,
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
            flag: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Mark shutdown as requested for every clone.
    pub fn request(&self) {
        self.flag.store(true, Ordering::SeqCst);
    }

    /// Return whether shutdown has been requested.
    pub fn is_requested(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }
}

/// Authentication, session management, and execution services used by frontends.
#[async_trait]
pub trait QueryBackend: Send + Sync + 'static {
    /// Authenticate client credentials and return the authenticated identity.
    async fn authenticate(&self, cred: &Credential) -> Result<Principal>;
    /// Open a session for an authenticated principal using the supplied options.
    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle>;
    /// Execute SQL in the specified session.
    async fn execute(&self, session: &SessionHandle, sql: &str) -> Result<QueryOutput>;
    /// Prepare a statement in the specified session and return its parameter metadata.
    async fn prepare(&self, session: &SessionHandle, sql: &str) -> Result<PreparedInfo>;
    /// Execute a session's prepared statement with positional parameter values.
    async fn execute_prepared(
        &self,
        session: &SessionHandle,
        id: StmtId,
        params: Vec<ScalarParam>,
    ) -> Result<QueryOutput>;
    /// Close the session and release its resources.
    async fn close_session(&self, session: SessionHandle);
}

/// Wire-protocol service backed by a protocol-neutral query backend.
#[async_trait]
pub trait ProtocolFrontend: Send + Sync {
    /// Return the protocol name.
    fn name(&self) -> &'static str;
    /// Serve clients on the supplied listener using the backend and shutdown signal.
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
}
