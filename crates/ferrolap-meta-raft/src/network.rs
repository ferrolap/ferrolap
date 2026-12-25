//! RaftNetworkV2 over tonic with 4 MiB AppendEntries chunking.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Cursor;
use std::sync::Arc;

use openraft::BasicNode;
use openraft::OptionalSend;
use openraft::RaftNetworkFactory;
use openraft::RaftNetworkV2;
use openraft::alias::SnapshotOf;
use openraft::alias::VoteOf;
use openraft::error::RPCError;
use openraft::error::ReplicationClosed;
use openraft::error::StreamingError;
use openraft::error::Unreachable;
use openraft::network::RPCOption;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::AppendResult;
use openraft::raft::SnapshotResponse;
use openraft::raft::VoteRequest;
use openraft::raft::VoteResponse;
use tokio::sync::Mutex;

use crate::chunk::APPEND_CHUNK_BYTES;
use crate::chunk::truncate_append_entries_to_budget;
use crate::grpc::RaftServiceClient;
use crate::type_config::TypeConfig;
use crate::wire::WireSnapshot;

/// Shared address book: node id -> `host:port`.
#[derive(Clone, Debug, Default)]
pub struct NodeAddrs(pub Arc<Mutex<BTreeMap<u64, String>>>);

impl NodeAddrs {
    /// Insert or replace.
    pub async fn insert(&self, id: u64, addr: String) {
        self.0.lock().await.insert(id, addr);
    }

    /// Lookup.
    pub async fn get(&self, id: u64) -> Option<String> {
        self.0.lock().await.get(&id).cloned()
    }

    /// Remove an address entry for `id`.
    pub async fn remove(&self, id: u64) {
        self.0.lock().await.remove(&id);
    }

    /// Snapshot of all known addresses.
    pub async fn all(&self) -> BTreeMap<u64, String> {
        self.0.lock().await.clone()
    }
}

/// Network factory.
#[derive(Clone, Debug)]
pub struct GrpcNetworkFactory {
    addrs: NodeAddrs,
}

impl GrpcNetworkFactory {
    /// Create factory.
    pub fn new(addrs: NodeAddrs) -> Self {
        Self { addrs }
    }
}

impl RaftNetworkFactory<TypeConfig> for GrpcNetworkFactory {
    type Network = GrpcNetwork;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        if !node.addr.is_empty() {
            let addrs = self.addrs.clone();
            let addr = node.addr.clone();
            let target_id = target;
            tokio::spawn(async move {
                addrs.insert(target_id, addr).await;
            });
        }
        GrpcNetwork {
            target,
            addrs: self.addrs.clone(),
            client: None,
        }
    }
}

/// Per-target network client.
pub struct GrpcNetwork {
    target: u64,
    addrs: NodeAddrs,
    client: Option<RaftServiceClient>,
}

impl GrpcNetwork {
    async fn client(&mut self) -> Result<&mut RaftServiceClient, RPCError<TypeConfig>> {
        if self.client.is_none() {
            let addr = self.addrs.get(self.target).await.ok_or_else(|| {
                RPCError::Unreachable(Unreachable::<TypeConfig>::from_string(format!(
                    "no addr for node {}",
                    self.target
                )))
            })?;
            let c = RaftServiceClient::connect(&addr).await.map_err(|e| {
                RPCError::Unreachable(Unreachable::<TypeConfig>::from_string(e.to_string()))
            })?;
            self.client = Some(c);
        }
        match self.client.as_mut() {
            Some(client) => Ok(client),
            None => Err(RPCError::Unreachable(
                Unreachable::<TypeConfig>::from_string(
                    "raft grpc client missing after connect".to_string(),
                ),
            )),
        }
    }
}

impl RaftNetworkV2<TypeConfig> for GrpcNetwork {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let (sent, last_sent, truncated) =
            truncate_append_entries_to_budget(rpc, APPEND_CHUNK_BYTES);
        let client = self.client().await?;
        let wire = client.append_entries(sent).await.map_err(|e| {
            RPCError::Unreachable(Unreachable::<TypeConfig>::from_string(e.to_string()))
        })?;
        let result = wire.into_append();
        if truncated {
            match result {
                Ok(_) => Ok(Ok(last_sent)),
                Err(e) => Ok(Err(e)),
            }
        } else {
            Ok(result)
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let client = self.client().await?;
        client.vote(rpc).await.map_err(|e| {
            RPCError::Unreachable(Unreachable::<TypeConfig>::from_string(e.to_string()))
        })
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let data = snapshot.snapshot.into_inner();
        let wire = WireSnapshot {
            vote,
            meta: snapshot.meta,
            data,
        };
        let client = self.client().await.map_err(StreamingError::from)?;
        client.install_snapshot(wire).await.map_err(|e| {
            StreamingError::Unreachable(Unreachable::<TypeConfig>::from_string(e.to_string()))
        })
    }
}
