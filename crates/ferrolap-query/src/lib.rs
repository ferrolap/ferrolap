//! Query execution seam.
//!
//! Design: `docs/design/query-engine.md` §7.7 and `docs/design/phase1-standalone-mvp.md` §3.5.
//! `DataFusionExecutor` is the only phase-0 implementation. It is not wired to
//! run plans yet. DataFusion is a direct dependency of this crate only.

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use ferrolap_catalog::{KeysType, Orientation};
use ferrolap_common::{Error, Result, SchedulingGroupId};
use ferrolap_sql::IdentifierPolicy;
use ferrolap_sql::MySqlPolicy;
use ferrolap_storage_api::{SnapshotSet, ensure_phase0_write};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct QueryContext {
    pub query_id: u64,
    pub group: SchedulingGroupId,
    pub memory_limit: Option<usize>,
    pub deadline: Option<Instant>,
    pub cancel: CancellationToken,
    pub snapshots: Arc<SnapshotSet>,
}

#[async_trait]
pub trait QueryExecutor: Send + Sync {
    fn name(&self) -> &'static str;

    async fn execute(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        ctx: QueryContext,
    ) -> Result<SendableRecordBatchStream>;
}

#[derive(Debug, Default)]
pub struct DataFusionExecutor;

impl DataFusionExecutor {
    pub const NAME: &'static str = "datafusion";

    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl QueryExecutor for DataFusionExecutor {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    async fn execute(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        ctx: QueryContext,
    ) -> Result<SendableRecordBatchStream> {
        let _ = plan.schema();
        let _ = (
            ctx.group,
            ctx.cancel.is_cancelled(),
            MySqlPolicy.column_matches("A", "a"),
        );
        ensure_phase0_write(KeysType::DupKeys, Orientation::Column)?;
        Err(Error::unsupported(
            "DataFusionExecutor is not wired in the phase-0 scaffold",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executor_name_is_datafusion() {
        assert_eq!(DataFusionExecutor::new().name(), "datafusion");
        let _ = SnapshotSet::default();
    }
}
