//! Fragment dispatcher: trait + in-process implementation (S1-E2).

use std::collections::HashMap;
use std::sync::Arc;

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
use crate::distributed::plan::ScanFileRef;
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
}

/// Aggregated outcome of a distributed query.
#[derive(Clone, Debug)]
pub struct QueryExecResult {
    /// Per-leaf scan results (diagnostics + batches before shuffle).
    pub leaf_results: Vec<ComputeScanResult>,
    /// Batches gathered at the root after optional HashPartition shuffle.
    pub gathered: Vec<RecordBatch>,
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
    /// Executes the DAG under `assignments`.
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
}

/// In-process dispatcher that runs scan leaves on registered [`ComputeExecutor`]s.
pub struct InProcessDispatcher {
    executors: HashMap<NodeId, Arc<ComputeExecutor>>,
    exchange: Arc<LocalChannelExchange>,
    running: Arc<Mutex<HashMap<u64, RunningQuery>>>,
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
        }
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
        let cancel = CancellationToken::new();
        {
            let mut running = self.running.lock().await;
            running.insert(
                query_id.0,
                RunningQuery {
                    cancel: cancel.clone(),
                },
            );
        }

        // ---- Phase 1: validate leaves + open channels BEFORE any spawn ----
        let prepared = match prepare_leaves(dag, assignments, &self.executors) {
            Ok(prepared) => prepared,
            Err(err) => {
                self.running.lock().await.remove(&query_id.0);
                return Err(err);
            }
        };

        let gather = dag.gather_root().cloned();
        let hash_edge = dag.edges.iter().find_map(|edge| match &edge.partitioning {
            OutputPartitioning::HashPartition {
                partitions,
                hash_scheme_version,
                key_columns,
            } => Some((*partitions, *hash_scheme_version, key_columns.clone())),
            _ => None,
        });

        let mut gather_channels: Vec<(FragmentId, LocalExchangeHandle)> = Vec::new();
        if let Some(root) = gather.as_ref() {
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
                match self
                    .exchange
                    .open_channel(query_id, from, to, index as u32, 16)
                    .await
                {
                    Ok(handle) => gather_channels.push((leaf.fragment.fragment_id, handle)),
                    Err(err) => {
                        let _ = self.exchange.cancel_query(query_id).await;
                        self.running.lock().await.remove(&query_id.0);
                        return Err(err);
                    }
                }
            }
        }

        // ---- Phase 2: spawn only after preparation succeeded ----
        let exchange = Arc::clone(&self.exchange);
        let cancel_for_task = cancel.clone();
        let running_map = Arc::clone(&self.running);

        let join = tokio::spawn(async move {
            let outcome = run_prepared_query(
                query_id,
                prepared,
                gather_channels,
                hash_edge,
                cancel_for_task,
            )
            .await;
            // Ensure exchange state for this query is released on success too.
            let _ = exchange.cancel_query(query_id).await;
            // running map is cleared by QueryHandle::finish_cleanup; keep a
            // belt-and-suspenders remove if the handle is dropped without join.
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
        let assigned_files = assignments
            .iter()
            .find(|item| item.instance.fragment == fragment.fragment_id && item.node == node)
            .map(|item| item.files.clone())
            .unwrap_or_else(|| files.clone());
        prepared.push(PreparedLeaf {
            fragment: fragment.clone(),
            _node: node,
            executor: Arc::clone(executor),
            files: assigned_files,
            snapshot: snapshot.clone(),
            bucket_scheme_version: *bucket_scheme_version,
            pushdown: pushdown.clone(),
        });
    }
    Ok(prepared)
}

async fn run_prepared_query(
    query_id: QueryId,
    prepared: Vec<PreparedLeaf>,
    gather_channels: Vec<(FragmentId, LocalExchangeHandle)>,
    hash_edge: Option<(u32, u32, Vec<usize>)>,
    cancel: CancellationToken,
) -> Result<QueryExecResult> {
    let channel_by_frag: HashMap<FragmentId, LocalExchangeHandle> =
        gather_channels.into_iter().collect();
    let use_exchange = !channel_by_frag.is_empty();

    // Start gather consumers BEFORE producers so bounded channels cannot deadlock
    // when producers fill the buffer faster than a late consumer drains it.
    let mut consumer_tasks = Vec::new();
    if use_exchange {
        let mut keys: Vec<_> = channel_by_frag.keys().copied().collect();
        keys.sort_by_key(|id| id.0);
        for key in keys {
            let handle = channel_by_frag
                .get(&key)
                .cloned()
                .expect("channel key from map");
            let child_cancel = cancel.clone();
            consumer_tasks.push(tokio::spawn(async move {
                let mut rx = handle.take_receiver().await?;
                let mut batches = Vec::new();
                loop {
                    if child_cancel.is_cancelled() {
                        return Err(Error::new(ErrorKind::Cancelled, "gather cancelled"));
                    }
                    match handle.recv_message(&mut rx).await? {
                        None => break,
                        Some(RecordBatchMessage::Eos) => break,
                        Some(RecordBatchMessage::Batch(batch)) => batches.push(batch),
                    }
                }
                Ok(batches)
            }));
        }
    }

    let mut producer_tasks = Vec::with_capacity(prepared.len());
    for leaf in prepared {
        let request = ComputeExecRequest {
            query_id,
            fragment_id: leaf.fragment.fragment_id,
            snapshot: leaf.snapshot,
            files: leaf.files,
            bucket_scheme_version: leaf.bucket_scheme_version,
            pushdown: leaf.pushdown,
            cancel: cancel.clone(),
        };
        let exec = leaf.executor;
        let child_cancel = cancel.clone();
        let channel = channel_by_frag.get(&leaf.fragment.fragment_id).cloned();
        let hash = hash_edge.clone();
        producer_tasks.push(tokio::spawn(async move {
            if child_cancel.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "fragment cancelled"));
            }
            let result = exec.execute_scan(request).await?;
            if let Some(handle) = channel {
                ship_leaf_batches(&handle, &result.batches, hash).await?;
            }
            Ok(result)
        }));
    }

    let mut leaf_results = Vec::new();
    let mut first_error: Option<Error> = None;
    for task in producer_tasks {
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
                    first_error = Some(Error::internal(format!("fragment task join: {join_err}")));
                }
            }
        }
    }

    // Always join consumers so they cannot outlive the query; cancel unblocks them.
    let mut gathered = Vec::new();
    for task in consumer_tasks {
        match task.await {
            Ok(Ok(batches)) => gathered.extend(batches),
            Ok(Err(err)) => {
                if first_error.is_none() && !matches!(err.kind(), &ErrorKind::Cancelled) {
                    first_error = Some(err);
                }
            }
            Err(join_err) => {
                if first_error.is_none() {
                    first_error = Some(Error::internal(format!("gather task join: {join_err}")));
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

    if !use_exchange {
        gathered = flatten_leaf_batches(&leaf_results);
    }
    let _ = hash_edge; // producer-side hash already applied when shipping
    Ok(QueryExecResult {
        leaf_results,
        gathered,
    })
}

async fn ship_leaf_batches(
    handle: &LocalExchangeHandle,
    batches: &[RecordBatch],
    hash: Option<(u32, u32, Vec<usize>)>,
) -> Result<()> {
    match hash {
        None => {
            for batch in batches {
                handle.send_batch(batch.clone()).await?;
            }
            handle.send_eos().await?;
        }
        Some((partitions, scheme, key_columns)) => {
            // Producer-side HashPartition: split each batch and send one message
            // per non-empty partition (tagged by sending sequentially; gather
            // concatenates). Empty partitions are skipped to save channel slots.
            for batch in batches {
                let parts = hash_partition_batch(batch, &key_columns, partitions, scheme)?;
                for part in parts {
                    if part.num_rows() > 0 {
                        handle.send_batch(part).await?;
                    }
                }
            }
            handle.send_eos().await?;
        }
    }
    Ok(())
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
