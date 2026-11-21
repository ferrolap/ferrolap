//! Query execution seam.
//!
//! Design: `docs/design/query-engine.md` §7.7 and `docs/design/phase1-standalone-mvp.md` §3.5.
//! `DataFusionExecutor` is the only phase-0 implementation. It is not wired to
//! run plans yet. DataFusion is a direct dependency of this crate only.

#![deny(missing_docs)]

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use ferrolap_common::{Error, Result, SchedulingGroupId};
use ferrolap_storage_api::SnapshotSet;
use tokio_util::sync::CancellationToken;

/// Statement execution context supplied to the query executor.
#[derive(Clone, Debug)]
pub struct QueryContext {
    /// Query identifier.
    pub query_id: u64,
    /// Scheduling group assigned to the query.
    pub group: SchedulingGroupId,
    /// Optional query memory limit in bytes.
    pub memory_limit: Option<usize>,
    /// Configured process query memory budget as a percentage, before pool sizing.
    pub memory_limit_percent: Option<u8>,
    /// Optional deadline for the query.
    pub deadline: Option<Instant>,
    /// Cancellation token for the query.
    pub cancel: CancellationToken,
    /// Table snapshots bound to this query.
    pub snapshots: Arc<SnapshotSet>,
}

/// Executes SQL against the snapshots and limits in a query context.
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    /// Return the executor name.
    fn name(&self) -> &'static str;

    /// Execute SQL using the supplied statement context.
    async fn execute(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        ctx: QueryContext,
    ) -> Result<SendableRecordBatchStream>;
}

/// DataFusion executor scaffold. Query execution currently returns an unsupported error.
#[derive(Debug, Default)]
pub struct DataFusionExecutor;

impl DataFusionExecutor {
    /// Name reported by the DataFusion executor.
    pub const NAME: &'static str = "datafusion";

    /// Construct the executor scaffold.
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
        _plan: Arc<dyn ExecutionPlan>,
        _ctx: QueryContext,
    ) -> Result<SendableRecordBatchStream> {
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
