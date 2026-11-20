//! Session facade and `QueryBackend` implementation.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.2 and §7.4.
//! The backend calls into `ferrolap-query`. It does not depend on a protocol
//! implementation or on a concrete table format.

#![deny(missing_docs)]

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_catalog::TableMeta;
use ferrolap_common::{DbId, Error, ErrorKind, Result, TableId};
use ferrolap_protocol::{
    Credential, PreparedInfo, Principal, QueryBackend, QueryOutput, ScalarParam, SessionHandle,
    SessionOptions, StmtId,
};
use ferrolap_query::{DataFusionExecutor, QueryExecutor};

/// Session and query-backend facade for the embedded engine scaffold.
pub struct Engine {
    executor: Arc<dyn QueryExecutor>,
}

impl Engine {
    /// Construct the engine with the DataFusion executor scaffold.
    pub fn open() -> Self {
        Self {
            executor: Arc::new(DataFusionExecutor::new()),
        }
    }

    /// Return the configured query executor's name.
    pub fn executor_name(&self) -> &'static str {
        self.executor.name()
    }

    /// Builds metadata for an empty column-oriented Duplicate table in the given database.
    pub fn duplicate_column_table(id: TableId, db_id: DbId, name: &str) -> TableMeta {
        TableMeta::duplicate_column(id, db_id, name, Vec::new())
    }

    /// Execute SQL through the embedded facade. Currently returns an unsupported error.
    pub async fn execute_sql(&self, sql: &str) -> Result<QueryOutput> {
        let _ = sql;
        Err(Error::unsupported(
            "SQL execution is not implemented in the phase-0 scaffold",
        ))
    }
}

#[async_trait]
impl QueryBackend for Engine {
    async fn authenticate(&self, cred: &Credential) -> Result<Principal> {
        let _ = cred;
        Err(Error::new(
            ErrorKind::AccessDenied,
            "authentication is not implemented in the phase-0 scaffold",
        ))
    }

    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle> {
        let _ = (who, opts);
        Err(Error::unsupported(
            "opening a session is not implemented in the phase-0 scaffold",
        ))
    }

    async fn execute(&self, session: &SessionHandle, sql: &str) -> Result<QueryOutput> {
        let _ = session;
        self.execute_sql(sql).await
    }

    async fn prepare(&self, _session: &SessionHandle, _sql: &str) -> Result<PreparedInfo> {
        Err(Error::unsupported(
            "prepared statements are not implemented in the phase-0 scaffold",
        ))
    }

    async fn execute_prepared(
        &self,
        _session: &SessionHandle,
        _id: StmtId,
        _params: Vec<ScalarParam>,
    ) -> Result<QueryOutput> {
        Err(Error::unsupported(
            "prepared statements are not implemented in the phase-0 scaffold",
        ))
    }

    async fn close_session(&self, _session: SessionHandle) {}
}

#[cfg(test)]
mod tests {
    use ferrolap_catalog::KeysType;
    use ferrolap_protocol::{ClientInfo, IdentifierPolicyKind, SqlDialectKind};

    use super::*;

    #[test]
    fn engine_names_the_datafusion_executor() {
        let engine = Engine::open();
        assert_eq!(engine.executor_name(), DataFusionExecutor::NAME);
        let table = Engine::duplicate_column_table(TableId(1), DbId(8), "T");
        assert_eq!(table.db_id, DbId(8));
        assert_eq!(table.name, "T");
        assert_eq!(table.keys_type, KeysType::DupKeys);
    }

    #[tokio::test]
    async fn authenticate_and_open_session_never_succeed() {
        let engine = Engine::open();
        let cred = Credential {
            user: "root".to_owned(),
            password: String::new(),
            database: None,
        };
        let auth = engine.authenticate(&cred).await;
        assert!(auth.is_err());
        assert_eq!(auth.unwrap_err().kind(), &ErrorKind::AccessDenied);
        let opened = engine
            .open_session(
                Principal {
                    user: "root".to_owned(),
                },
                SessionOptions {
                    dialect: SqlDialectKind::MySql,
                    ident_policy: IdentifierPolicyKind::MySql,
                    client: ClientInfo {
                        user: "root".to_owned(),
                        host: "127.0.0.1".to_owned(),
                    },
                    initial_db: None,
                },
            )
            .await;
        assert!(opened.is_err());
        assert_eq!(opened.unwrap_err().kind(), &ErrorKind::Unsupported);
    }
}
