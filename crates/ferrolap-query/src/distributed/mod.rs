//! Distributed planning: scan assignment, snapshot-bound plans, and in-process
//! fragment dispatch (phase-1 batch-2 slices S1-E1 / S1-E2).
//!
//! Module boundary follows docs/design/phase1-batch2-slices.md: live in
//! ferrolap-query so ferrolap-catalog never depends on ferrolap-storage-api.
//! Planning binds snapshots once (QE-12); compute execution never touches
//! MetaStore.

mod assigner;
pub mod codec;
mod compute;
mod dispatcher;
mod exchange;
mod flight_exchange;
mod fragment;
mod grpc_dispatcher;
mod ops;
mod plan;
mod remote_sql;
mod shuffle;

pub use assigner::{
    AssignPolicy, Assignment, BucketKey, ConsistentHashScanAssigner, ScanAssigner, ScanUnit,
    ScanUnitAssignment, dedup_nodes_by_id,
};
pub use compute::{
    ComputeExecRequest, ComputeExecutor, ComputeScanResult, ObjectStoreSegmentReader, ScanPushDown,
    SegmentBatchReader, SharedObjectStore,
};
pub use dispatcher::{
    CancelReason, DetachedCancel, FragmentDispatcher, InProcessDispatcher, InstanceAssignment,
    QueryExecResult, QueryHandle, Stage2Op, merge_gathered,
};
pub use exchange::{
    ExchangeTransport, LocalChannelExchange, LocalExchangeHandle, RecordBatchMessage,
};
pub use flight_exchange::{
    BridgedExchange, DEFAULT_EXCHANGE_CHANNEL_CAPACITY, DEFAULT_TARGET_BATCH_BYTES,
    ExchangeChannelKey, ExchangeTicket, FlightExchangeBridge, FlightExchangeClient,
    FlightExchangeServer, FlightExchangeServerHandle, FlightExchangeService,
    MAX_FLIGHT_MESSAGE_BYTES, build_flight_addr_map, resolve_assignment_flight_addr_from_registry,
    resolve_instance_flight_addr, resolve_node_flight_addr,
};
pub use fragment::{
    ExchangeEdge, FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, InstanceId,
    OutputPartitioning, split_scan_gather_dag, split_scan_hash_gather_dag,
};
pub use grpc_dispatcher::{
    BytesMsg, FragmentControlClient, FragmentControlServerHandle, FragmentControlService,
    FragmentExecState, FragmentStatusEntry, GrpcFragmentDispatcher, MAX_CONTROL_MESSAGE_BYTES,
    MAX_CONTROL_RESULT_BYTES,
};
pub use ops::{
    group_sum_schema, hash_join_i64, merge_group_sums_i64, partial_group_sum_batches,
    partial_group_sum_i64, partition_batches,
};
pub use plan::{
    BoundScanPlan, RowVisibilityContext, ScanAssignment, ScanFileRef, TableSnapshotRef,
    bind_scan_plan, group_planned_files_by_bucket,
};
pub use remote_sql::{
    RemoteJoinResult, RemoteSqlResult, execute_distributed_hash_join_on_nodes,
    execute_distributed_sql_on_nodes, is_select_sql,
};
pub use shuffle::{
    batch_row_fingerprints, concat_batches, filter_i64_eq, hash_partition_batch, project_batch,
};
/// Re-exported so integration crates can build ComputeExecRequest without a direct tokio-util dep.
pub use tokio_util::sync::CancellationToken;

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests_s1e;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests_s1e4_flight;
