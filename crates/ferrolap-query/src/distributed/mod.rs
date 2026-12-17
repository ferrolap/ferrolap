//! Distributed planning: scan assignment, snapshot-bound plans, and in-process
//! fragment dispatch (phase-1 batch-2 slices S1-E1 / S1-E2).
//!
//! Module boundary follows docs/design/phase1-batch2-slices.md: live in
//! ferrolap-query so ferrolap-catalog never depends on ferrolap-storage-api.
//! Planning binds snapshots once (QE-12); compute execution never touches
//! MetaStore.

mod assigner;
mod compute;
mod dispatcher;
mod exchange;
mod fragment;
mod plan;

pub use assigner::{
    AssignPolicy, Assignment, BucketKey, ConsistentHashScanAssigner, ScanAssigner, ScanUnit,
    ScanUnitAssignment,
};
pub use compute::{ComputeExecRequest, ComputeExecutor, ComputeScanResult, SharedObjectStore};
pub use dispatcher::{
    CancelReason, FragmentDispatcher, InProcessDispatcher, InstanceAssignment, QueryHandle,
};
pub use exchange::{
    ExchangeTransport, LocalChannelExchange, LocalExchangeHandle, RecordBatchMessage,
};
pub use fragment::{
    ExchangeEdge, FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, InstanceId,
    OutputPartitioning, split_scan_gather_dag, split_scan_hash_gather_dag,
};
pub use plan::{
    BoundScanPlan, ScanAssignment, ScanFileRef, TableSnapshotRef, bind_scan_plan,
    group_planned_files_by_bucket,
};

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests_s1e;
