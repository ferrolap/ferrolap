//! Fragment dispatcher: trait + in-process implementation (S1-E2).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_common::{Error, ErrorKind, NodeId, QueryId, Result};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::distributed::compute::{ComputeExecRequest, ComputeExecutor, ComputeScanResult};
use crate::distributed::exchange::{ExchangeTransport, LocalChannelExchange};
use crate::distributed::fragment::{
    FragmentId, FragmentKind, FragmentSpec, FragmentSpecDag, InstanceId,
};
use crate::distributed::plan::ScanFileRef;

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

/// Handle returned by [`FragmentDispatcher::exec`].
pub struct QueryHandle {
    /// Query id.
    pub query_id: QueryId,
    /// Cancellation token for the whole query.
    pub cancel: CancellationToken,
    join: JoinHandle<Result<Vec<ComputeScanResult>>>,
}

impl QueryHandle {
    /// Waits for all fragments to finish and returns per-leaf scan results.
    pub async fn join(self) -> Result<Vec<ComputeScanResult>> {
        self.join
            .await
            .map_err(|err| Error::internal(format!("query join failed: {err}")))?
    }

    /// Cancels the query and waits for tasks to stop.
    pub async fn cancel(self) -> Result<Vec<ComputeScanResult>> {
        self.cancel.cancel();
        match self.join.await {
            Ok(result) => result,
            Err(err) if err.is_cancelled() => Err(Error::new(
                ErrorKind::Cancelled,
                "query cancelled",
            )),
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

/// In-process dispatcher that runs scan leaves on registered [`ComputeExecutor`]s.
pub struct InProcessDispatcher {
    executors: HashMap<NodeId, Arc<ComputeExecutor>>,
    exchange: Arc<LocalChannelExchange>,
    running: Mutex<HashMap<u64, RunningQuery>>,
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
            running: Mutex::new(HashMap::new()),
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

        let leaves: Vec<FragmentSpec> = dag
            .fragments
            .iter()
            .filter(|fragment| matches!(fragment.kind, FragmentKind::ScanLeaf { .. }))
            .cloned()
            .collect();

        let executors = self.executors.clone();
        let exchange = Arc::clone(&self.exchange);
        let assignments = assignments.to_vec();
        let gather = dag.gather_root().cloned();
        let cancel_for_task = cancel.clone();
        let running = Arc::new(Mutex::new(())); // placeholder keep-alive

        let join = tokio::spawn(async move {
            let _keep = running;
            let mut tasks = Vec::new();
            for leaf in &leaves {
                let FragmentKind::ScanLeaf {
                    snapshot,
                    files,
                    bucket_scheme_version,
                } = &leaf.kind
                else {
                    continue;
                };
                let node = leaf.pinned_node.ok_or_else(|| {
                    Error::internal(format!(
                        "scan leaf fragment {} missing pinned node",
                        leaf.fragment_id.0
                    ))
                })?;
                let executor = executors.get(&node).ok_or_else(|| {
                    Error::new(
                        ErrorKind::ResourceExhausted,
                        format!("no compute executor for node {}", node.0),
                    )
                })?;
                // Prefer assignment files when present; fall back to fragment payload.
                let assigned_files = assignments
                    .iter()
                    .find(|item| {
                        item.instance.fragment == leaf.fragment_id && item.node == node
                    })
                    .map(|item| item.files.clone())
                    .unwrap_or_else(|| files.clone());

                let request = ComputeExecRequest {
                    query_id,
                    fragment_id: leaf.fragment_id,
                    snapshot: snapshot.clone(),
                    files: assigned_files,
                    bucket_scheme_version: *bucket_scheme_version,
                    cancel: cancel_for_task.clone(),
                };
                let exec = Arc::clone(executor);
                let child_cancel = cancel_for_task.clone();
                tasks.push(tokio::spawn(async move {
                    if child_cancel.is_cancelled() {
                        return Err(Error::new(ErrorKind::Cancelled, "fragment cancelled"));
                    }
                    exec.execute_scan(request).await
                }));
            }

            // Open gather channels so cancellation closes them even if unused.
            if let Some(root) = gather.as_ref() {
                for (index, leaf) in leaves.iter().enumerate() {
                    let from = InstanceId {
                        query: query_id,
                        fragment: leaf.fragment_id,
                        index: 0,
                    };
                    let to = InstanceId {
                        query: query_id,
                        fragment: root.fragment_id,
                        index: 0,
                    };
                    let _ = exchange
                        .open_channel(from, to, index as u32, 8)
                        .await?;
                }
            }

            let mut results = Vec::new();
            let mut first_error: Option<Error> = None;
            for task in tasks {
                match task.await {
                    Ok(Ok(result)) => results.push(result),
                    Ok(Err(err)) => {
                        cancel_for_task.cancel();
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                    }
                    Err(join_err) => {
                        cancel_for_task.cancel();
                        if first_error.is_none() {
                            first_error = Some(Error::internal(format!(
                                "fragment task join: {join_err}"
                            )));
                        }
                    }
                }
            }

            if let Some(err) = first_error {
                return Err(err);
            }
            if cancel_for_task.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
            }
            Ok(results)
        });

        Ok(QueryHandle {
            query_id,
            cancel,
            join,
        })
    }

    async fn cancel(&self, query_id: QueryId, _reason: CancelReason) -> Result<()> {
        let mut running = self.running.lock().await;
        if let Some(query) = running.remove(&query_id.0) {
            query.cancel.cancel();
        }
        let ids: Vec<FragmentId> = Vec::new();
        self.exchange.cancel_query(&ids).await?;
        Ok(())
    }
}
