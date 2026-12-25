//! Single Raft metadata node: openraft + tonic RaftService/KvApi.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::Config;
use openraft::Raft;
use openraft::ServerState;
use openraft::error::ChangeMembershipError;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

use crate::grpc::KvApiServer;
use crate::grpc::RaftServiceServer;
use crate::grpc::kv_svc::LeaderHint;
use crate::grpc::raft_svc::MetaRaft;
use crate::log_store::RedbLogStore;
use crate::network::GrpcNetworkFactory;
use crate::network::NodeAddrs;
use crate::raft_sm::RedbRaftStateMachine;
use crate::type_config::TypeConfig;

/// Errors returned by dynamic Raft membership operations.
#[derive(Clone, Debug, thiserror::Error)]
pub enum MembershipError {
    /// This node is not the current Raft leader.
    #[error("not raft leader (leader_id={:?}, addr={:?})", .0.leader_id, .0.addr)]
    NotLeader(LeaderHint),
    /// Invalid membership operation argument.
    #[error("invalid membership argument: {0}")]
    InvalidArgument(String),
    /// Raft node is shut down or currently unable to complete membership change.
    #[error("raft membership unavailable: {0}")]
    Unavailable(String),
    /// Unexpected internal Raft membership error.
    #[error("raft membership internal error: {0}")]
    Internal(String),
}

/// Local Raft role of a metadata node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RaftRole {
    /// Current cluster leader.
    Leader,
    /// Active follower in the cluster membership.
    Follower,
    /// Campaigning for leadership.
    Candidate,
    /// Non-voting learner (or uninitialized / removed passive node).
    Learner,
    /// Raft node has shut down.
    Shutdown,
}

/// Read-only snapshot of a Raft node's cluster status and metrics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RaftClusterStatus {
    /// Local node id.
    pub node_id: u64,
    /// Current local Raft role.
    pub role: RaftRole,
    /// Current Raft term.
    pub current_term: u64,
    /// Known leader id, if any.
    pub current_leader: Option<u64>,
    /// Index of the last log entry appended locally, if any.
    pub last_log_index: Option<u64>,
    /// Index of the last log entry applied to the local state machine, if any.
    pub last_applied_index: Option<u64>,
    /// Voter node ids in ascending order.
    pub voters: Vec<u64>,
    /// Learner node ids in ascending order.
    pub learners: Vec<u64>,
}

/// Running Raft + gRPC metadata node.
pub struct MetaNode {
    /// Node id.
    pub id: u64,
    /// Bound `host:port`.
    pub addr: String,
    /// Raft handle.
    pub raft: MetaRaft,
    /// Local state machine (for local reads / tests).
    pub store: RedbRaftStateMachine,
    /// Shared address book.
    pub addrs: NodeAddrs,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join: Option<tokio::task::JoinHandle<Result<(), tonic::transport::Error>>>,
}

impl MetaNode {
    /// Bind `127.0.0.1:0`, open stores under `data_dir`, start gRPC + raft.
    pub async fn start(
        id: u64,
        data_dir: impl AsRef<Path>,
        addrs: NodeAddrs,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::start_on(id, data_dir, addrs, None).await
    }

    /// Start on `bind` when set (for restart tests that reuse a port); otherwise `127.0.0.1:0`.
    pub async fn start_on(
        id: u64,
        data_dir: impl AsRef<Path>,
        addrs: NodeAddrs,
        bind: Option<SocketAddr>,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let data_dir = data_dir.as_ref();
        std::fs::create_dir_all(data_dir)?;
        let log = RedbLogStore::open(data_dir.join("raft-log.redb"))?;
        let store = RedbRaftStateMachine::open(data_dir.join("meta-kv.redb"))?;

        let bind = bind.unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0)));
        let listener = TcpListener::bind(bind).await?;
        let sock = listener.local_addr()?;
        let addr = format!("{}:{}", sock.ip(), sock.port());
        addrs.insert(id, addr.clone()).await;

        // Keep elections snappy for loopback acceptance tests.
        let config = Config {
            cluster_name: "ferrolap-meta".into(),
            heartbeat_interval: 50,
            election_timeout_min: 150,
            election_timeout_max: 300,
            ..Default::default()
        };
        let config = Arc::new(config.validate().map_err(|e| format!("raft config: {e}"))?);

        let network = GrpcNetworkFactory::new(addrs.clone());
        let raft =
            Raft::<TypeConfig, RedbRaftStateMachine>::new(id, config, network, log, store.clone())
                .await
                .map_err(|e| format!("raft new: {e}"))?;

        let raft_svc = RaftServiceServer::new(raft.clone());
        let kv_svc = KvApiServer::new(raft.clone(), store.clone(), addrs.clone());

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let incoming = TcpIncoming::from(listener);
        let join = tokio::spawn(async move {
            Server::builder()
                .add_service(raft_svc)
                .add_service(kv_svc)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(Self {
            id,
            addr,
            raft,
            store,
            addrs,
            shutdown_tx: Some(shutdown_tx),
            join: Some(join),
        })
    }

    /// Initialize a single-node or multi-node membership (call once on one node).
    pub async fn initialize(
        &self,
        members: BTreeMap<u64, BasicNode>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.raft
            .initialize(members)
            .await
            .map_err(|e| format!("initialize: {e}"))?;
        Ok(())
    }

    /// Wait until some leader is known locally.
    pub async fn wait_leader(
        &self,
        timeout: Duration,
    ) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let metrics = self
            .raft
            .wait(Some(timeout))
            .metrics(|m| m.current_leader.is_some(), "leader elected")
            .await
            .map_err(|e| format!("wait leader: {e}"))?;
        metrics
            .current_leader
            .ok_or_else(|| "leader missing after wait".into())
    }

    /// Current leader id known by this node, if any.
    pub async fn current_leader(&self) -> Option<u64> {
        self.raft.current_leader().await
    }

    /// Read-only snapshot of this node's Raft cluster status and metrics.
    ///
    /// Reads directly from OpenRaft's watch channel without blocking write paths.
    pub fn cluster_status(&self) -> RaftClusterStatus {
        let metrics = self.raft.metrics().borrow_watched().clone();
        let role = if metrics.running_state.is_err() {
            RaftRole::Shutdown
        } else {
            match metrics.state {
                ServerState::Leader => RaftRole::Leader,
                ServerState::Follower => RaftRole::Follower,
                ServerState::Candidate => RaftRole::Candidate,
                ServerState::Learner => RaftRole::Learner,
                ServerState::Shutdown => RaftRole::Shutdown,
            }
        };

        let voters: Vec<u64> = metrics.membership_config.voter_ids().collect();
        let voter_set: BTreeSet<u64> = voters.iter().copied().collect();
        let mut learners: Vec<u64> = metrics
            .membership_config
            .nodes()
            .map(|(id, _)| *id)
            .filter(|id| !voter_set.contains(id))
            .collect();
        learners.sort_unstable();
        learners.dedup();

        RaftClusterStatus {
            node_id: metrics.id,
            role,
            current_term: metrics.current_term,
            current_leader: metrics.current_leader,
            last_log_index: metrics.last_log_index,
            last_applied_index: metrics.last_applied.map(|log_id| log_id.index),
            voters,
            learners,
        }
    }

    /// Publish this node's Raft status into `metrics` (S1-C4).
    ///
    /// Reads [`Self::cluster_status`] and writes the `ferrolap_meta_raft_*` gauges.
    /// Call on demand; no background thread or configuration key is involved.
    pub fn publish_metrics(&self, metrics: &ferrolap_common::OpsMetrics) {
        let status = self.cluster_status();
        let role = match status.role {
            RaftRole::Leader => "leader",
            RaftRole::Follower => "follower",
            RaftRole::Learner => "learner",
            RaftRole::Candidate => "candidate",
            RaftRole::Shutdown => "shutdown",
        };
        metrics.set_meta_raft_status(
            role,
            status.current_term,
            status.last_applied_index,
            status.voters.len() as u64,
            status.learners.len() as u64,
        );
    }

    /// Add a non-voting learner node to the cluster.
    ///
    /// Records `(id, addr)` in `self.addrs` before invoking OpenRaft so replication
    /// can connect immediately, and rolls back the address book on failure unless
    /// `id` has already become a cluster member in local metrics.
    pub async fn add_learner(
        &self,
        id: u64,
        addr: String,
        blocking: bool,
    ) -> Result<(), MembershipError> {
        if addr.trim().is_empty() {
            return Err(MembershipError::InvalidArgument(
                "learner address must not be empty".into(),
            ));
        }

        let prev_status = self.cluster_status();
        let was_member = prev_status.voters.contains(&id) || prev_status.learners.contains(&id);
        let prev_addr = self.addrs.get(id).await;

        self.addrs.insert(id, addr.clone()).await;
        match self
            .raft
            .add_learner(id, BasicNode { addr }, blocking)
            .await
        {
            Ok(_) => Ok(()),
            Err(err) => {
                let mapped = self.map_membership_error(err).await;
                let cur_status = self.cluster_status();
                let is_member =
                    cur_status.voters.contains(&id) || cur_status.learners.contains(&id);
                if !is_member {
                    match prev_addr {
                        Some(old) => self.addrs.insert(id, old).await,
                        None => self.addrs.remove(id).await,
                    }
                } else if was_member && let Some(old) = prev_addr {
                    self.addrs.insert(id, old).await;
                }
                Err(mapped)
            }
        }
    }

    /// Change the cluster voter set.
    ///
    /// Rejects an empty voter set with `MembershipError::InvalidArgument`.
    /// When `retain == false`, removes addresses of nodes no longer in the voter
    /// or learner sets from `self.addrs` after the change commits.
    pub async fn change_membership(
        &self,
        voters: BTreeSet<u64>,
        retain: bool,
    ) -> Result<(), MembershipError> {
        if voters.is_empty() {
            return Err(MembershipError::InvalidArgument(
                "voter set must not be empty".into(),
            ));
        }

        if let Err(err) = self.raft.change_membership(voters, retain).await {
            return Err(self.map_membership_error(err).await);
        }

        if !retain {
            let status = self.cluster_status();
            let mut keep: BTreeSet<u64> = status.voters.into_iter().collect();
            keep.extend(status.learners);
            for known_id in self.addrs.all().await.into_keys() {
                if !keep.contains(&known_id) {
                    self.addrs.remove(known_id).await;
                }
            }
        }

        Ok(())
    }

    /// Safely add a node as a learner, wait for catch-up, then promote it to voter.
    pub async fn promote_or_add_voter(&self, id: u64, addr: String) -> Result<(), MembershipError> {
        self.add_learner(id, addr, true).await?;
        let mut voters: BTreeSet<u64> = self.cluster_status().voters.into_iter().collect();
        voters.insert(id);
        self.change_membership(voters, false).await
    }

    /// Remove a voter from the cluster, rejecting removal of the last remaining voter.
    pub async fn remove_voter(&self, id: u64) -> Result<(), MembershipError> {
        let mut voters: BTreeSet<u64> = self.cluster_status().voters.into_iter().collect();
        voters.remove(&id);
        if voters.is_empty() {
            return Err(MembershipError::InvalidArgument(format!(
                "cannot remove last voter {id}"
            )));
        }
        self.change_membership(voters, false).await
    }

    async fn map_membership_error(
        &self,
        err: RaftError<TypeConfig, ClientWriteError<TypeConfig>>,
    ) -> MembershipError {
        match err {
            RaftError::Fatal(fatal) => MembershipError::Unavailable(format!("raft fatal: {fatal}")),
            RaftError::APIError(api_err) => match api_err {
                ClientWriteError::ForwardToLeader(fwd) => {
                    let mut hint = LeaderHint {
                        leader_id: fwd.leader_id,
                        addr: fwd.leader_node.as_ref().map(|n| n.addr.clone()),
                    };
                    if hint.addr.is_none()
                        && let Some(leader_id) = hint.leader_id
                    {
                        hint.addr = self.addrs.get(leader_id).await;
                    }
                    MembershipError::NotLeader(hint)
                }
                ClientWriteError::ChangeMembershipError(e) => match e {
                    ChangeMembershipError::EmptyMembership(_)
                    | ChangeMembershipError::LearnerNotFound(_)
                    | ChangeMembershipError::UnsupportedMembershipTransition(_)
                    | ChangeMembershipError::NodeMetadataChanged(_)
                    | ChangeMembershipError::UnprovenReadWriteIntersection(_)
                    | ChangeMembershipError::WriteVoterWithoutReceiveLogs(_) => {
                        MembershipError::InvalidArgument(e.to_string())
                    }
                    ChangeMembershipError::InProgress(_)
                    | ChangeMembershipError::UncommittedLeaderLog(_) => {
                        MembershipError::Unavailable(e.to_string())
                    }
                    ChangeMembershipError::UserDefined(_) => {
                        MembershipError::Internal(e.to_string())
                    }
                },
                ClientWriteError::LogEntryDiscarded(fwd) => MembershipError::Unavailable(format!(
                    "membership log entry discarded (leader_id={:?})",
                    fwd.leader_id
                )),
                ClientWriteError::PreconditionFailed(e) => {
                    MembershipError::Internal(format!("membership precondition failed: {e}"))
                }
            },
        }
    }

    /// Parse this node's socket address.
    pub fn socket_addr(&self) -> Result<SocketAddr, std::net::AddrParseError> {
        self.addr.parse()
    }

    /// Shut down raft and the gRPC server.
    pub async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let _ = self.raft.shutdown().await;
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
        Ok(())
    }
}

/// Start a 3-node loopback cluster under `root` and initialize membership.
pub async fn start_three_node_cluster(
    root: impl AsRef<Path>,
) -> Result<[MetaNode; 3], Box<dyn std::error::Error + Send + Sync>> {
    let root = root.as_ref();
    let addrs = NodeAddrs::default();
    let n1 = MetaNode::start(1, root.join("n1"), addrs.clone()).await?;
    let n2 = MetaNode::start(2, root.join("n2"), addrs.clone()).await?;
    let n3 = MetaNode::start(3, root.join("n3"), addrs.clone()).await?;

    // Ensure address book is complete before initialize.
    addrs.insert(1, n1.addr.clone()).await;
    addrs.insert(2, n2.addr.clone()).await;
    addrs.insert(3, n3.addr.clone()).await;

    let members: BTreeMap<u64, BasicNode> = [
        (
            1,
            BasicNode {
                addr: n1.addr.clone(),
            },
        ),
        (
            2,
            BasicNode {
                addr: n2.addr.clone(),
            },
        ),
        (
            3,
            BasicNode {
                addr: n3.addr.clone(),
            },
        ),
    ]
    .into_iter()
    .collect();
    n1.initialize(members).await?;
    let _leader = n1.wait_leader(Duration::from_secs(5)).await?;
    Ok([n1, n2, n3])
}
