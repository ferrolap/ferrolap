//! Fragment dispatcher: trait + in-process implementation (S1-E2).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::Schema;
use ferrolap_common::{Error, ErrorKind, NodeId, QueryId, Result};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::distributed::compute::{
    ComputeExecRequest, ComputeExecutor, ComputeScanResult, ScanPushDown,
};
use crate::distributed::exchange::{
    ExchangeTransport, LocalChannelExchange, LocalExchangeHandle, RecordBatchMessage,
};
use crate::distributed::fragment::{
    FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, InstanceId, OutputPartitioning,
};
use crate::distributed::ops::{hash_join_i64, merge_group_sums_i64, partial_group_sum_batches};
use crate::distributed::plan::{RowVisibilityContext, ScanFileRef};
use crate::distributed::shuffle::{concat_batches, hash_partition_batch};

/// Why a running query is being cancelled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CancelReason {
    /// Client or session requested cancellation.
    Client,
    /// A fragment failed and the query is aborting.
    FragmentFailed,
    /// Planner / test harness requested cancellation.
    Test,
}

/// Placement of one fragment instance onto a compute node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstanceAssignment {
    /// Instance identity.
    pub instance: InstanceId,
    /// Target node.
    pub node: NodeId,
    /// Files to scan when the fragment is a scan leaf.
    pub files: Vec<ScanFileRef>,
    /// Optional snapshot-level visibility context for PK/UK row tables (S1-E8).
    pub row_visibility: Option<RowVisibilityContext>,
}

/// Second-stage operator applied after HashPartition (or directly after Gather).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stage2Op {
    /// Identity: just gather / forward batches.
    Identity,
    /// Merge partial group-sums that used `group` as the hash key.
    FinalGroupSum,
    /// Partition-local equi-join; left/right arrive on alternating producer tags.
    /// Not used by the default single-scan DAG; see [`InProcessDispatcher::exec_hash_join`].
    HashJoinI64 {
        /// Left key column index within the left schema.
        left_key: usize,
        /// Right key column index within the right schema.
        right_key: usize,
    },
}

/// Aggregated outcome of a distributed query.
#[derive(Clone, Debug)]
pub struct QueryExecResult {
    /// Per-leaf scan results (diagnostics + batches before shuffle).
    pub leaf_results: Vec<ComputeScanResult>,
    /// Batches gathered at the root (union of all partitions, order not significant).
    pub gathered: Vec<RecordBatch>,
    /// When HashPartition was used: per-partition batches after stage-2 (length = partitions).
    pub partitions: Vec<Vec<RecordBatch>>,
}

/// Handle returned by [`FragmentDispatcher::exec`].
pub struct QueryHandle {
    /// Query id.
    pub query_id: QueryId,
    /// Cancellation token for the whole query.
    pub cancel: CancellationToken,
    join: JoinHandle<Result<QueryExecResult>>,
    /// Dispatcher running-map cleanup hook.
    cleanup: Option<Arc<Mutex<HashMap<u64, RunningQuery>>>>,
}

impl QueryHandle {
    /// Builds a handle from a spawned execution task without an in-process running-map hook.
    pub(crate) fn from_join(
        query_id: QueryId,
        cancel: CancellationToken,
        join: JoinHandle<Result<QueryExecResult>>,
    ) -> Self {
        Self {
            query_id,
            cancel,
            join,
            cleanup: None,
        }
    }

    /// Waits for all fragments to finish and returns the exec result.
    pub async fn join(self) -> Result<QueryExecResult> {
        let QueryHandle {
            query_id,
            join,
            cleanup,
            ..
        } = self;
        let result = join
            .await
            .map_err(|err| Error::internal(format!("query join failed: {err}")))?;
        if let Some(running) = cleanup {
            running.lock().await.remove(&query_id.0);
        }
        result
    }

    /// Cancels the query and waits for tasks to stop.
    pub async fn cancel(self) -> Result<QueryExecResult> {
        let QueryHandle {
            query_id,
            cancel,
            join,
            cleanup,
        } = self;
        cancel.cancel();
        let joined = join.await;
        if let Some(running) = cleanup {
            running.lock().await.remove(&query_id.0);
        }
        match joined {
            Ok(result) => result,
            Err(err) if err.is_cancelled() => {
                Err(Error::new(ErrorKind::Cancelled, "query cancelled"))
            }
            Err(err) => Err(Error::internal(format!("query join failed: {err}"))),
        }
    }
}

/// Dispatches fragment instances to compute executors.
#[async_trait]
pub trait FragmentDispatcher: Send + Sync {
    /// Executes the DAG under `assignments` with identity stage-2.
    async fn exec(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
    ) -> Result<QueryHandle>;

    /// Cancels an in-flight query.
    async fn cancel(&self, query_id: QueryId, reason: CancelReason) -> Result<()>;
}

struct RunningQuery {
    cancel: CancellationToken,
}

struct PreparedLeaf {
    fragment: FragmentSpec,
    _node: NodeId,
    executor: Arc<ComputeExecutor>,
    files: Vec<ScanFileRef>,
    snapshot: crate::distributed::plan::TableSnapshotRef,
    bucket_scheme_version: u32,
    pushdown: ScanPushDown,
    row_visibility: Option<RowVisibilityContext>,
}

/// Hash shuffle wiring: leaf -> per-partition channels -> stage-2 consumers -> gather.
struct HashShufflePlan {
    partitions: u32,
    hash_scheme_version: u32,
    key_columns: Vec<usize>,
    /// leaf_fragment -> Vec[partition] -> handle
    leaf_part_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>>,
    stage2: Stage2Op,
}

/// Gather-only wiring: one channel per leaf into the root.
struct GatherPlan {
    /// leaf_fragment -> handle
    leaf_channels: HashMap<FragmentId, LocalExchangeHandle>,
}

enum ExchangePlan {
    Gather(GatherPlan),
    Hash(HashShufflePlan),
    None,
}

/// [`InProcessDispatcher::cancel_detached`] 未能立即完成的部分（对应异步锁当时被占用）。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DetachedCancel {
    /// running 项尚未移除，需要在 runtime 内再调用一次 `cancel`。
    pub running: bool,
    /// exchange 状态 / channel 尚未清理，需要在 runtime 内再调用一次 `cancel`。
    pub exchange: bool,
}

impl DetachedCancel {
    /// 是否仍有部分需要异步补做。
    pub fn is_pending(&self) -> bool {
        self.running || self.exchange
    }
}

/// runtime 外丢弃清理记录的最大保留数量；query_id 单调递增，旧记录可淘汰。
const DETACHED_CANCELLED_CAP: usize = 1024;

/// In-process dispatcher that runs scan leaves on registered [`ComputeExecutor`]s.
pub struct InProcessDispatcher {
    executors: HashMap<NodeId, Arc<ComputeExecutor>>,
    exchange: Arc<LocalChannelExchange>,
    running: Arc<Mutex<HashMap<u64, RunningQuery>>>,
    /// 在 runtime 之外被丢弃清理过的 query_id（有界）。exec 登记 running 或打开 channel
    /// 若晚于清理发生，据此拒绝登记 / 打开，避免清理之后又留下残留。
    detached_cancelled: StdMutex<VecDeque<u64>>,
}

impl InProcessDispatcher {
    /// Builds a dispatcher over the given node -> executor map.
    pub fn new(
        executors: HashMap<NodeId, Arc<ComputeExecutor>>,
        exchange: Arc<LocalChannelExchange>,
    ) -> Self {
        Self {
            executors,
            exchange,
            running: Arc::new(Mutex::new(HashMap::new())),
            detached_cancelled: StdMutex::new(VecDeque::new()),
        }
    }

    /// Returns `true` iff at least one compute executor is registered and every
    /// registered executor's [`crate::distributed::SegmentBatchReader`] supports row visibility scans.
    pub fn supports_row_visibility(&self) -> bool {
        !self.executors.is_empty()
            && self
                .executors
                .values()
                .all(|executor| executor.supports_row_visibility())
    }

    /// 不依赖 Tokio runtime 的取消清理，供分布式查询 future 在 runtime 之外被丢弃时调用。
    ///
    /// 与 [`FragmentDispatcher::cancel`] 等价：取消并移除该 query 的 running 项，取消并移除
    /// 其 exchange 状态与 channel。running / exchange 使用 Tokio 异步锁，这里只用
    /// `try_lock`；锁被占用时把对应部分记入 `pending`，由调用方在 runtime 内补做异步取消。
    /// 不阻塞、不 panic、不使用 unsafe。
    pub fn cancel_detached(&self, query_id: QueryId) -> DetachedCancel {
        {
            let mut set = self
                .detached_cancelled
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if !set.contains(&query_id.0) {
                if set.len() >= DETACHED_CANCELLED_CAP {
                    set.pop_front();
                }
                set.push_back(query_id.0);
            }
        }
        let mut pending = DetachedCancel::default();
        match self.running.try_lock() {
            Ok(mut running) => {
                if let Some(query) = running.remove(&query_id.0) {
                    query.cancel.cancel();
                }
            }
            Err(_) => pending.running = true,
        }
        if !self.exchange.cancel_query_detached(query_id) {
            pending.exchange = true;
        }
        pending
    }

    fn detached_cancelled(&self, query_id: QueryId) -> bool {
        self.detached_cancelled
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&query_id.0)
    }

    /// 登记 running；若该 query 已被 runtime 外的丢弃清理，则不登记并返回 false。
    async fn register_running(&self, query_id: QueryId, cancel: &CancellationToken) -> bool {
        let mut running = self.running.lock().await;
        if self.detached_cancelled(query_id) {
            cancel.cancel();
            return false;
        }
        running.insert(
            query_id.0,
            RunningQuery {
                cancel: cancel.clone(),
            },
        );
        true
    }

    /// 当前 running 中的 query 数（测试观察清理结果用）。
    #[doc(hidden)]
    pub async fn running_query_count(&self) -> usize {
        self.running.lock().await.len()
    }

    /// 当前 exchange 中登记的 channel 数（测试观察清理结果用）。
    #[doc(hidden)]
    pub fn exchange_channel_count(&self) -> usize {
        self.exchange.channel_count()
    }

    /// Like [`FragmentDispatcher::exec`] but runs leaf-side partial group-sum and
    /// final merge after HashPartition (distributed GROUP BY + SUM).
    pub async fn exec_group_sum(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
        group_col: usize,
        sum_col: usize,
    ) -> Result<QueryHandle> {
        self.exec_with_stage2(
            query_id,
            dag,
            assignments,
            Stage2Op::FinalGroupSum,
            Some((group_col, sum_col)),
        )
        .await
    }

    /// Distributed equi-join: `left` and `right` leaf assignments are scanned,
    /// hash-partitioned on the join keys, joined per partition, then gathered.
    #[allow(clippy::too_many_arguments)]
    pub async fn exec_hash_join(
        &self,
        query_id: QueryId,
        left_dag: &FragmentSpecDag,
        left_assignments: &[InstanceAssignment],
        right_dag: &FragmentSpecDag,
        right_assignments: &[InstanceAssignment],
        left_key: usize,
        right_key: usize,
        partitions: u32,
        hash_scheme_version: u32,
    ) -> Result<QueryHandle> {
        let cancel = CancellationToken::new();
        if !self.register_running(query_id, &cancel).await {
            return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
        }

        let left_prepared = match prepare_leaves(left_dag, left_assignments, &self.executors) {
            Ok(v) => v,
            Err(err) => {
                self.running.lock().await.remove(&query_id.0);
                return Err(err);
            }
        };
        let right_prepared = match prepare_leaves(right_dag, right_assignments, &self.executors) {
            Ok(v) => v,
            Err(err) => {
                self.running.lock().await.remove(&query_id.0);
                return Err(err);
            }
        };

        // Open per-partition channels for left and right into a synthetic shuffle root.
        let shuffle_frag = FragmentId(10_000);
        let mut left_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>> = HashMap::new();
        let mut right_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>> = HashMap::new();
        for leaf in &left_prepared {
            let mut handles = Vec::with_capacity(partitions as usize);
            for p in 0..partitions {
                let from = InstanceId {
                    query: query_id,
                    fragment: leaf.fragment.fragment_id,
                    index: 0,
                };
                let to = InstanceId {
                    query: query_id,
                    fragment: shuffle_frag,
                    index: p,
                };
                match self.exchange.open_channel(query_id, from, to, p, 16).await {
                    Ok(h) => handles.push(h),
                    Err(err) => {
                        let _ = self.exchange.cancel_query(query_id).await;
                        self.running.lock().await.remove(&query_id.0);
                        return Err(err);
                    }
                }
            }
            left_channels.insert(leaf.fragment.fragment_id, handles);
        }
        // Right side uses a distinct to-fragment so ChannelKeys never collide.
        let shuffle_frag_right = FragmentId(10_001);
        for leaf in &right_prepared {
            let mut handles = Vec::with_capacity(partitions as usize);
            for p in 0..partitions {
                let from = InstanceId {
                    query: query_id,
                    fragment: leaf.fragment.fragment_id,
                    index: 0,
                };
                let to = InstanceId {
                    query: query_id,
                    fragment: shuffle_frag_right,
                    index: p,
                };
                match self.exchange.open_channel(query_id, from, to, p, 16).await {
                    Ok(h) => handles.push(h),
                    Err(err) => {
                        let _ = self.exchange.cancel_query(query_id).await;
                        self.running.lock().await.remove(&query_id.0);
                        return Err(err);
                    }
                }
            }
            right_channels.insert(leaf.fragment.fragment_id, handles);
        }

        let exchange = Arc::clone(&self.exchange);
        let cancel_for_task = cancel.clone();
        let running_map = Arc::clone(&self.running);
        let join = tokio::spawn(async move {
            let outcome = run_hash_join_query(
                query_id,
                left_prepared,
                right_prepared,
                left_channels,
                right_channels,
                partitions,
                hash_scheme_version,
                left_key,
                right_key,
                cancel_for_task,
            )
            .await;
            let _ = exchange.cancel_query(query_id).await;
            let _ = running_map;
            outcome
        });

        Ok(QueryHandle {
            query_id,
            cancel,
            join,
            cleanup: Some(Arc::clone(&self.running)),
        })
    }

    async fn exec_with_stage2(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
        stage2: Stage2Op,
        partial_group_sum: Option<(usize, usize)>,
    ) -> Result<QueryHandle> {
        let cancel = CancellationToken::new();
        if !self.register_running(query_id, &cancel).await {
            return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
        }

        let prepared = match prepare_leaves(dag, assignments, &self.executors) {
            Ok(prepared) => prepared,
            Err(err) => {
                self.running.lock().await.remove(&query_id.0);
                return Err(err);
            }
        };

        let exchange_plan =
            match build_exchange_plan(query_id, dag, &prepared, &self.exchange, stage2).await {
                Ok(plan) => plan,
                Err(err) => {
                    let _ = self.exchange.cancel_query(query_id).await;
                    self.running.lock().await.remove(&query_id.0);
                    return Err(err);
                }
            };

        let exchange = Arc::clone(&self.exchange);
        let cancel_for_task = cancel.clone();
        let running_map = Arc::clone(&self.running);
        let join = tokio::spawn(async move {
            let outcome = run_prepared_query(
                query_id,
                prepared,
                exchange_plan,
                partial_group_sum,
                cancel_for_task,
            )
            .await;
            let _ = exchange.cancel_query(query_id).await;
            let _ = running_map;
            outcome
        });

        Ok(QueryHandle {
            query_id,
            cancel,
            join,
            cleanup: Some(Arc::clone(&self.running)),
        })
    }
}

#[async_trait]
impl FragmentDispatcher for InProcessDispatcher {
    async fn exec(
        &self,
        query_id: QueryId,
        dag: &FragmentSpecDag,
        assignments: &[InstanceAssignment],
    ) -> Result<QueryHandle> {
        self.exec_with_stage2(query_id, dag, assignments, Stage2Op::Identity, None)
            .await
    }

    async fn cancel(&self, query_id: QueryId, _reason: CancelReason) -> Result<()> {
        {
            let mut running = self.running.lock().await;
            if let Some(query) = running.remove(&query_id.0) {
                query.cancel.cancel();
            }
        }
        self.exchange.cancel_query(query_id).await?;
        Ok(())
    }
}

fn prepare_leaves(
    dag: &FragmentSpecDag,
    assignments: &[InstanceAssignment],
    executors: &HashMap<NodeId, Arc<ComputeExecutor>>,
) -> Result<Vec<PreparedLeaf>> {
    let mut prepared = Vec::new();
    for fragment in &dag.fragments {
        let FragmentKind::ScanLeaf {
            snapshot,
            files,
            bucket_scheme_version,
            pushdown,
        } = &fragment.kind
        else {
            continue;
        };
        let node = fragment.pinned_node.ok_or_else(|| {
            Error::internal(format!(
                "scan leaf fragment {} missing pinned node",
                fragment.fragment_id.0
            ))
        })?;
        let executor = executors.get(&node).ok_or_else(|| {
            Error::new(
                ErrorKind::ResourceExhausted,
                format!("no compute executor for node {}", node.0),
            )
        })?;
        let matching_assignment = assignments
            .iter()
            .find(|item| item.instance.fragment == fragment.fragment_id && item.node == node);
        let assigned_files = matching_assignment
            .map(|item| item.files.clone())
            .unwrap_or_else(|| files.clone());
        let row_visibility = matching_assignment.and_then(|item| item.row_visibility.clone());
        prepared.push(PreparedLeaf {
            fragment: fragment.clone(),
            _node: node,
            executor: Arc::clone(executor),
            files: assigned_files,
            snapshot: snapshot.clone(),
            bucket_scheme_version: *bucket_scheme_version,
            pushdown: pushdown.clone(),
            row_visibility,
        });
    }
    Ok(prepared)
}

async fn build_exchange_plan(
    query_id: QueryId,
    dag: &FragmentSpecDag,
    prepared: &[PreparedLeaf],
    exchange: &LocalChannelExchange,
    stage2: Stage2Op,
) -> Result<ExchangePlan> {
    let hash = dag.edges.iter().find_map(|edge| match &edge.partitioning {
        OutputPartitioning::HashPartition {
            partitions,
            hash_scheme_version,
            key_columns,
        } => Some((*partitions, *hash_scheme_version, key_columns.clone())),
        _ => None,
    });

    if let Some((partitions, hash_scheme_version, key_columns)) = hash {
        let shuffle = dag
            .fragments
            .iter()
            .find(|f| matches!(f.kind, FragmentKind::HashShuffle { .. }))
            .ok_or_else(|| Error::internal("HashPartition edge without HashShuffle fragment"))?;
        let mut leaf_part_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>> = HashMap::new();
        for leaf in prepared {
            let mut handles = Vec::with_capacity(partitions as usize);
            for p in 0..partitions {
                let from = InstanceId {
                    query: query_id,
                    fragment: leaf.fragment.fragment_id,
                    index: 0,
                };
                let to = InstanceId {
                    query: query_id,
                    fragment: shuffle.fragment_id,
                    index: p,
                };
                handles.push(exchange.open_channel(query_id, from, to, p, 16).await?);
            }
            leaf_part_channels.insert(leaf.fragment.fragment_id, handles);
        }
        return Ok(ExchangePlan::Hash(HashShufflePlan {
            partitions,
            hash_scheme_version,
            key_columns,
            leaf_part_channels,
            stage2,
        }));
    }

    if let Some(root) = dag.gather_root() {
        let mut leaf_channels = HashMap::new();
        for (index, leaf) in prepared.iter().enumerate() {
            let from = InstanceId {
                query: query_id,
                fragment: leaf.fragment.fragment_id,
                index: 0,
            };
            let to = InstanceId {
                query: query_id,
                fragment: root.fragment_id,
                index: 0,
            };
            let handle = exchange
                .open_channel(query_id, from, to, index as u32, 16)
                .await?;
            leaf_channels.insert(leaf.fragment.fragment_id, handle);
        }
        return Ok(ExchangePlan::Gather(GatherPlan { leaf_channels }));
    }

    Ok(ExchangePlan::None)
}

async fn run_prepared_query(
    query_id: QueryId,
    prepared: Vec<PreparedLeaf>,
    exchange_plan: ExchangePlan,
    partial_group_sum: Option<(usize, usize)>,
    cancel: CancellationToken,
) -> Result<QueryExecResult> {
    match exchange_plan {
        ExchangePlan::None => {
            let leaf_results =
                run_leaf_producers(query_id, prepared, None, partial_group_sum, cancel.clone())
                    .await?;
            if cancel.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
            }
            Ok(QueryExecResult {
                gathered: flatten_leaf_batches(&leaf_results),
                leaf_results,
                partitions: Vec::new(),
            })
        }
        ExchangePlan::Gather(plan) => {
            // Consumers first.
            let mut consumer_tasks = Vec::new();
            let mut keys: Vec<_> = plan.leaf_channels.keys().copied().collect();
            keys.sort_by_key(|id| id.0);
            for key in keys {
                let handle = plan.leaf_channels.get(&key).cloned().expect("channel");
                let child = cancel.clone();
                consumer_tasks.push(tokio::spawn(
                    async move { drain_channel(&handle, child).await },
                ));
            }
            let leaf_results = run_leaf_producers(
                query_id,
                prepared,
                Some(ProducerShip::Gather(plan.leaf_channels.clone())),
                partial_group_sum,
                cancel.clone(),
            )
            .await;
            let mut gathered = Vec::new();
            let mut first_error: Option<Error> = None;
            match leaf_results {
                Ok(results) => {
                    for task in consumer_tasks {
                        match task.await {
                            Ok(Ok(batches)) => gathered.extend(batches),
                            Ok(Err(err)) => {
                                if first_error.is_none()
                                    && !matches!(err.kind(), &ErrorKind::Cancelled)
                                {
                                    first_error = Some(err);
                                }
                            }
                            Err(join_err) => {
                                if first_error.is_none() {
                                    first_error =
                                        Some(Error::internal(format!("gather join: {join_err}")));
                                }
                            }
                        }
                    }
                    if let Some(err) = first_error {
                        return Err(err);
                    }
                    if cancel.is_cancelled() {
                        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
                    }
                    Ok(QueryExecResult {
                        leaf_results: results,
                        gathered,
                        partitions: Vec::new(),
                    })
                }
                Err(err) => {
                    cancel.cancel();
                    for task in consumer_tasks {
                        let _ = task.await;
                    }
                    Err(err)
                }
            }
        }
        ExchangePlan::Hash(plan) => {
            run_hash_shuffle_query(query_id, prepared, plan, partial_group_sum, cancel).await
        }
    }
}

enum ProducerShip {
    Gather(HashMap<FragmentId, LocalExchangeHandle>),
    Hash {
        leaf_part_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>>,
        partitions: u32,
        hash_scheme_version: u32,
        key_columns: Vec<usize>,
    },
}

async fn run_leaf_producers(
    query_id: QueryId,
    prepared: Vec<PreparedLeaf>,
    ship: Option<ProducerShip>,
    partial_group_sum: Option<(usize, usize)>,
    cancel: CancellationToken,
) -> Result<Vec<ComputeScanResult>> {
    let mut tasks = Vec::with_capacity(prepared.len());
    for leaf in prepared {
        let request = ComputeExecRequest {
            query_id,
            fragment_id: leaf.fragment.fragment_id,
            snapshot: leaf.snapshot,
            files: leaf.files,
            bucket_scheme_version: leaf.bucket_scheme_version,
            pushdown: leaf.pushdown,
            row_visibility: leaf.row_visibility,
            cancel: cancel.clone(),
        };
        let exec = leaf.executor;
        let child = cancel.clone();
        let frag_id = leaf.fragment.fragment_id;
        let ship = ship.as_ref().map(|s| match s {
            ProducerShip::Gather(map) => ProducerShip::Gather(
                map.iter()
                    .filter(|(k, _)| **k == frag_id)
                    .map(|(k, v)| (*k, v.clone()))
                    .collect(),
            ),
            ProducerShip::Hash {
                leaf_part_channels,
                partitions,
                hash_scheme_version,
                key_columns,
            } => ProducerShip::Hash {
                leaf_part_channels: leaf_part_channels
                    .iter()
                    .filter(|(k, _)| **k == frag_id)
                    .map(|(k, v)| (*k, v.clone()))
                    .collect(),
                partitions: *partitions,
                hash_scheme_version: *hash_scheme_version,
                key_columns: key_columns.clone(),
            },
        });
        tasks.push(tokio::spawn(async move {
            if child.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "fragment cancelled"));
            }
            let mut result = exec.execute_scan(request).await?;
            let mut ship = ship;
            if let Some((g, s)) = partial_group_sum {
                result.batches = partial_group_sum_batches(&result.batches, g, s)?;
                // partial 输出 schema 固定为 (grp, sum, cnt)，分组键位于第 0 列；原表中的
                // 分组列下标在 partial 之后不再适用。若仍按原下标哈希，同一分组的不同
                // partial 可能被送到不同分区、各自合并，导致同一分组输出多行。
                if let Some(ProducerShip::Hash { key_columns, .. }) = ship.as_mut() {
                    *key_columns = vec![0];
                }
            }
            if let Some(ship) = ship {
                ship_leaf_result(frag_id, &result.batches, &ship).await?;
            }
            Ok(result)
        }));
    }

    let mut leaf_results = Vec::new();
    let mut first_error: Option<Error> = None;
    for task in tasks {
        match task.await {
            Ok(Ok(result)) => leaf_results.push(result),
            Ok(Err(err)) => {
                cancel.cancel();
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
            Err(join_err) => {
                cancel.cancel();
                if first_error.is_none() {
                    first_error = Some(Error::internal(format!("leaf join: {join_err}")));
                }
            }
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    Ok(leaf_results)
}

async fn ship_leaf_result(
    frag_id: FragmentId,
    batches: &[RecordBatch],
    ship: &ProducerShip,
) -> Result<()> {
    match ship {
        ProducerShip::Gather(map) => {
            let handle = map.get(&frag_id).ok_or_else(|| {
                Error::internal(format!("missing gather channel for leaf {}", frag_id.0))
            })?;
            for batch in batches {
                handle.send_batch(batch.clone()).await?;
            }
            handle.send_eos().await?;
        }
        ProducerShip::Hash {
            leaf_part_channels,
            partitions,
            hash_scheme_version,
            key_columns,
        } => {
            let handles = leaf_part_channels.get(&frag_id).ok_or_else(|| {
                Error::internal(format!("missing hash channels for leaf {}", frag_id.0))
            })?;
            if handles.len() != *partitions as usize {
                return Err(Error::internal("hash channel count mismatch"));
            }
            // For each input batch, split by hash and send part[p] ONLY to channel p.
            for batch in batches {
                let parts =
                    hash_partition_batch(batch, key_columns, *partitions, *hash_scheme_version)?;
                for (p, part) in parts.into_iter().enumerate() {
                    if part.num_rows() > 0 {
                        handles[p].send_batch(part).await?;
                    }
                }
            }
            for handle in handles {
                handle.send_eos().await?;
            }
        }
    }
    Ok(())
}

async fn drain_channel(
    handle: &LocalExchangeHandle,
    cancel: CancellationToken,
) -> Result<Vec<RecordBatch>> {
    let mut rx = handle.take_receiver().await?;
    let mut batches = Vec::new();
    loop {
        if cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "channel drain cancelled"));
        }
        // Must watch the *query* cancel while blocked in recv: leaf failure only
        // cancels that token; exchange.cancel_query runs after join returns, so a
        // recv that only watches the exchange token deadlocks Gather cleanup
        // (RowSegment missing-injection Used to surface as query Timeout).
        let msg = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(Error::new(ErrorKind::Cancelled, "channel drain cancelled"));
            }
            msg = handle.recv_message(&mut rx) => msg?,
        };
        match msg {
            None => break,
            Some(RecordBatchMessage::Eos) => break,
            Some(RecordBatchMessage::Batch(batch)) => batches.push(batch),
        }
    }
    Ok(batches)
}

async fn run_hash_shuffle_query(
    query_id: QueryId,
    prepared: Vec<PreparedLeaf>,
    plan: HashShufflePlan,
    partial_group_sum: Option<(usize, usize)>,
    cancel: CancellationToken,
) -> Result<QueryExecResult> {
    let partitions = plan.partitions as usize;

    // For each partition p: one consumer that drains EVERY leaf's channel[p].
    // Start consumers BEFORE producers.
    let mut partition_tasks = Vec::with_capacity(partitions);
    for p in 0..partitions {
        let mut handles = Vec::new();
        for handles_for_leaf in plan.leaf_part_channels.values() {
            handles.push(handles_for_leaf[p].clone());
        }
        let child = cancel.clone();
        let stage2 = plan.stage2.clone();
        partition_tasks.push(tokio::spawn(async move {
            let mut batches = Vec::new();
            for handle in &handles {
                let part = drain_channel(handle, child.clone()).await?;
                batches.extend(part);
            }
            let out = match stage2 {
                Stage2Op::Identity | Stage2Op::HashJoinI64 { .. } => batches,
                Stage2Op::FinalGroupSum => {
                    if batches.is_empty() {
                        Vec::new()
                    } else {
                        vec![merge_group_sums_i64(&batches)?]
                    }
                }
            };
            Ok::<_, Error>((p, out))
        }));
    }

    let leaf_results = run_leaf_producers(
        query_id,
        prepared,
        Some(ProducerShip::Hash {
            leaf_part_channels: plan.leaf_part_channels.clone(),
            partitions: plan.partitions,
            hash_scheme_version: plan.hash_scheme_version,
            key_columns: plan.key_columns.clone(),
        }),
        partial_group_sum,
        cancel.clone(),
    )
    .await;

    let mut per_partition: Vec<Vec<RecordBatch>> = (0..partitions).map(|_| Vec::new()).collect();
    let mut first_error: Option<Error> = None;
    match leaf_results {
        Ok(results) => {
            for task in partition_tasks {
                match task.await {
                    Ok(Ok((p, batches))) => per_partition[p] = batches,
                    Ok(Err(err)) => {
                        if first_error.is_none() && !matches!(err.kind(), &ErrorKind::Cancelled) {
                            first_error = Some(err);
                        }
                    }
                    Err(join_err) => {
                        if first_error.is_none() {
                            first_error =
                                Some(Error::internal(format!("partition join: {join_err}")));
                        }
                    }
                }
            }
            if let Some(err) = first_error {
                return Err(err);
            }
            if cancel.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
            }
            let gathered: Vec<RecordBatch> = per_partition.iter().flatten().cloned().collect();
            Ok(QueryExecResult {
                leaf_results: results,
                gathered,
                partitions: per_partition,
            })
        }
        Err(err) => {
            cancel.cancel();
            for task in partition_tasks {
                let _ = task.await;
            }
            Err(err)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_hash_join_query(
    query_id: QueryId,
    left: Vec<PreparedLeaf>,
    right: Vec<PreparedLeaf>,
    left_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>>,
    right_channels: HashMap<FragmentId, Vec<LocalExchangeHandle>>,
    partitions: u32,
    hash_scheme_version: u32,
    left_key: usize,
    right_key: usize,
    cancel: CancellationToken,
) -> Result<QueryExecResult> {
    let n = partitions as usize;
    // Consumers first: for each partition, drain all left channels[p] and right channels[p], then join.
    let mut part_tasks = Vec::with_capacity(n);
    for p in 0..n {
        let left_handles: Vec<_> = left_channels.values().map(|v| v[p].clone()).collect();
        let right_handles: Vec<_> = right_channels.values().map(|v| v[p].clone()).collect();
        let child = cancel.clone();
        part_tasks.push(tokio::spawn(async move {
            let mut left_batches = Vec::new();
            for h in &left_handles {
                left_batches.extend(drain_channel(h, child.clone()).await?);
            }
            let mut right_batches = Vec::new();
            for h in &right_handles {
                right_batches.extend(drain_channel(h, child.clone()).await?);
            }
            if left_batches.is_empty() || right_batches.is_empty() {
                return Ok::<_, Error>((p, Vec::new()));
            }
            let left_schema = left_batches[0].schema();
            let right_schema = right_batches[0].schema();
            let left_merged = concat_batches(left_schema, &left_batches)?;
            let right_merged = concat_batches(right_schema, &right_batches)?;
            let joined = hash_join_i64(&left_merged, &right_merged, left_key, right_key)?;
            Ok((
                p,
                if joined.num_rows() == 0 {
                    Vec::new()
                } else {
                    vec![joined]
                },
            ))
        }));
    }

    let left_ship = ProducerShip::Hash {
        leaf_part_channels: left_channels,
        partitions,
        hash_scheme_version,
        key_columns: vec![left_key],
    };
    let right_ship = ProducerShip::Hash {
        leaf_part_channels: right_channels,
        partitions,
        hash_scheme_version,
        key_columns: vec![right_key],
    };

    let left_fut = run_leaf_producers(query_id, left, Some(left_ship), None, cancel.clone());
    let right_fut = run_leaf_producers(query_id, right, Some(right_ship), None, cancel.clone());
    let (left_res, right_res) = tokio::join!(left_fut, right_fut);

    let mut first_error: Option<Error> = None;
    let mut leaf_results = Vec::new();
    match left_res {
        Ok(v) => leaf_results.extend(v),
        Err(err) => {
            cancel.cancel();
            first_error = Some(err);
        }
    }
    match right_res {
        Ok(v) => leaf_results.extend(v),
        Err(err) => {
            cancel.cancel();
            if first_error.is_none() {
                first_error = Some(err);
            }
        }
    }

    let mut per_partition: Vec<Vec<RecordBatch>> = (0..n).map(|_| Vec::new()).collect();
    for task in part_tasks {
        match task.await {
            Ok(Ok((p, batches))) => per_partition[p] = batches,
            Ok(Err(err)) => {
                if first_error.is_none() && !matches!(err.kind(), &ErrorKind::Cancelled) {
                    first_error = Some(err);
                }
            }
            Err(join_err) => {
                if first_error.is_none() {
                    first_error = Some(Error::internal(format!("join partition: {join_err}")));
                }
            }
        }
    }
    if let Some(err) = first_error {
        return Err(err);
    }
    if cancel.is_cancelled() {
        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
    }
    let gathered: Vec<RecordBatch> = per_partition.iter().flatten().cloned().collect();
    Ok(QueryExecResult {
        leaf_results,
        gathered,
        partitions: per_partition,
    })
}

fn flatten_leaf_batches(leaf_results: &[ComputeScanResult]) -> Vec<RecordBatch> {
    leaf_results
        .iter()
        .flat_map(|leaf| leaf.batches.iter().cloned())
        .collect()
}

/// Convenience: concatenate gathered batches under a shared schema.
pub fn merge_gathered(batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "no batches to merge",
        ));
    }
    let schema: Arc<Schema> = batches[0].schema();
    concat_batches(schema, batches)
}
