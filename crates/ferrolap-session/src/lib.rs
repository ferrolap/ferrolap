//! Session facade and `QueryBackend` implementation.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.2 and §7.4.
//! The backend calls into `ferrolap-query`. It does not depend on a protocol
//! implementation or on a concrete table format.

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_catalog::{KeysType, Orientation, TableMeta};
use ferrolap_common::{Error, Result};
use ferrolap_protocol::{
    Credential, PreparedInfo, Principal, QueryBackend, QueryOutput, ScalarParam, SessionHandle,
    SessionOptions, StmtId,
};
use ferrolap_query::{DataFusionExecutor, QueryExecutor};
use ferrolap_sql::{IdentifierPolicy, MySqlPolicy};

pub struct Engine {
    executor: Arc<dyn QueryExecutor>,
}

impl Engine {
    pub fn open() -> Self {
        Self {
            executor: Arc::new(DataFusionExecutor::new()),
        }
    }

    pub fn executor_name(&self) -> &'static str {
        self.executor.name()
    }

    pub fn duplicate_column_table(id: ferrolap_common::TableId, name: &str) -> TableMeta {
        let _ = (
            KeysType::DupKeys,
            Orientation::Column,
            MySqlPolicy.normalize_table(name),
        );
        TableMeta::duplicate_column(id, name, Vec::new())
    }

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
        let _ = self.executor_name();
        Ok(Principal {
            user: cred.user.clone(),
        })
    }

    async fn open_session(&self, who: Principal, _opts: SessionOptions) -> Result<SessionHandle> {
        let _ = who;
        Ok(SessionHandle { id: 1 })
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
    use super::*;

    #[test]
    fn engine_names_the_datafusion_executor() {
        let engine = Engine::open();
        assert_eq!(engine.executor_name(), DataFusionExecutor::NAME);
        let table = Engine::duplicate_column_table(ferrolap_common::TableId(1), "T");
        assert_eq!(table.name, "T");
        assert_eq!(table.keys_type, KeysType::DupKeys);
    }
}
