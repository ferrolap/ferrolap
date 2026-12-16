//! Single Raft metadata node: openraft + tonic RaftService/KvApi.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use openraft::BasicNode;
use openraft::Config;
use openraft::Raft;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

use crate::grpc::KvApiServer;
use crate::grpc::RaftServiceServer;
use crate::grpc::raft_svc::MetaRaft;
use crate::log_store::RedbLogStore;
use crate::network::GrpcNetworkFactory;
use crate::network::NodeAddrs;
use crate::raft_sm::RedbRaftStateMachine;
use crate::type_config::TypeConfig;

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
