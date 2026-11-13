//! Protocol-neutral session and result types.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.4.
//! MySQL is the first frontend and lives in `ferrolap-protocol-mysql`.
//! This crate does not depend on DataFusion or opensrv. It does not call
//! storage lookup; that path belongs to the planner behind [`QueryBackend`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use ferrolap_common::Result;
use ferrolap_types::LogicalType;

pub type QueryBatchStream = futures::stream::BoxStream<'static, Result<RecordBatch>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlDialectKind {
    MySql,
    Postgres,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdentifierPolicyKind {
    MySql,
    Postgres,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientInfo {
    pub user: String,
    pub host: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionOptions {
    pub dialect: SqlDialectKind,
    pub ident_policy: IdentifierPolicyKind,
    pub client: ClientInfo,
    pub initial_db: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Credential {
    pub user: String,
    pub password: String,
    pub database: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Principal {
    pub user: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionHandle {
    pub id: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StmtId(pub u32);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedInfo {
    pub id: StmtId,
    pub param_count: u16,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ScalarParam {
    Null,
    Bool(bool),
    Int64(i64),
    Utf8(String),
}

pub enum QueryOutput {
    Rows {
        schema: SchemaRef,
        stream: QueryBatchStream,
    },
    Affected {
        rows: u64,
        last_insert_id: Option<u64>,
        warnings: u16,
    },
}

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
    pub fn new() -> Self {
        Self {
            flag: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn request(&self) {
        self.flag.store(true, Ordering::SeqCst);
    }

    pub fn is_requested(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }
}

#[async_trait]
pub trait QueryBackend: Send + Sync + 'static {
    async fn authenticate(&self, cred: &Credential) -> Result<Principal>;
    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle>;
    async fn execute(&self, session: &SessionHandle, sql: &str) -> Result<QueryOutput>;
    async fn prepare(&self, session: &SessionHandle, sql: &str) -> Result<PreparedInfo>;
    async fn execute_prepared(
        &self,
        session: &SessionHandle,
        id: StmtId,
        params: Vec<ScalarParam>,
    ) -> Result<QueryOutput>;
    async fn close_session(&self, session: SessionHandle);
}

#[async_trait]
pub trait ProtocolFrontend: Send + Sync {
    fn name(&self) -> &'static str;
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
