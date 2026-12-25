//! Cluster node directory on `MetaStore` (`docs/design/metadata.md` §4).
//!
//! Values use Decision A compact JSON with `format_version = 1` and no
//! `Option` fields on the wire. Absent optional strings are empty.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrolap_common::{Error, ErrorKind, NodeId, Result};
use serde::{Deserialize, Serialize};

use crate::keys::{node_key, node_prefix};
use crate::{
    BatchOutcome, KeyRange, LeaseId, LeaseInfo, MetaError, MetaOp, MetaStore, ReadConsistency,
    ReadOptions,
};

const FORMAT_VERSION: u32 = 1;
const READ: ReadOptions = ReadOptions {
    consistency: ReadConsistency::Linearizable,
    min_revision: None,
};

/// Default node lease TTL from `metadata.md` §4.3 (initial value, still to validate).
pub const DEFAULT_NODE_LEASE_TTL: Duration = Duration::from_secs(10);

/// Roles a single `ferrolapd` process may enable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoleSet {
    /// Protocol, catalog, scheduling, and (when configured) Raft metadata voter.
    pub metadata: bool,
    /// Query fragment execution and Exchange.
    pub compute: bool,
}

impl RoleSet {
    /// Both metadata and compute roles (single-node default).
    pub const fn all() -> Self {
        Self {
            metadata: true,
            compute: true,
        }
    }

    /// Metadata role only.
    pub const fn metadata_only() -> Self {
        Self {
            metadata: true,
            compute: false,
        }
    }

    /// Compute role only.
    pub const fn compute_only() -> Self {
        Self {
            metadata: false,
            compute: true,
        }
    }

    /// Returns true when the compute role is enabled.
    pub const fn has_compute(&self) -> bool {
        self.compute
    }

    /// Returns true when the metadata role is enabled.
    pub const fn has_metadata(&self) -> bool {
        self.metadata
    }
}

/// Listen addresses published by a node.
///
/// Empty strings mean the endpoint is not advertised.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeAddrs {
    /// Control-plane gRPC address.
    pub rpc: String,
    /// Data-plane Arrow Flight address.
    pub flight: String,
    /// MySQL protocol listen address (metadata nodes).
    pub mysql: String,
    /// HTTP listen address (metadata nodes).
    pub http: String,
}

/// Resource capacity advertised for scheduling.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeResources {
    /// Logical CPU cores.
    pub cpu_cores: u32,
    /// Process memory budget in bytes.
    pub memory_bytes: u64,
    /// Local cache budget in bytes.
    pub cache_bytes: u64,
}

/// Build identity of the running binary.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildInfo {
    /// Package / release version string.
    pub version: String,
    /// Git commit SHA, or empty when unknown.
    pub git_sha: String,
}

/// Lifecycle state of a registered node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    /// Registered and running local self-checks.
    Joining,
    /// Healthy and eligible for scheduling.
    Active,
    /// Draining in-flight fragments before leaving.
    Draining,
    /// Drain finished; lease revoke is imminent.
    Decommissioned,
}

/// Node metadata stored under `n/node/{node_id}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeInfo {
    /// Catalog record encoding version.
    pub format_version: u32,
    /// Stable node id (persisted under `<data_dir>/node_id` by the process).
    pub node_id: NodeId,
    /// Enabled roles for this process.
    pub roles: RoleSet,
    /// Compute group name; empty when unset. Compute nodes use `"default"` before stage 3.
    pub compute_group: String,
    /// Advertised listen addresses.
    pub addrs: NodeAddrs,
    /// Advertised resource capacity.
    pub resources: NodeResources,
    /// Failure domain / availability zone; empty when unset.
    pub zone: String,
    /// Binary build identity.
    pub build: BuildInfo,
    /// Membership lifecycle state.
    pub state: NodeState,
    /// Process incarnation. Distinguishes restarts of the same `node_id`.
    pub started_ms: u64,
}

impl NodeInfo {
    /// Constructs a Joining record for `node_id` at `started_ms`.
    #[allow(clippy::too_many_arguments)]
    pub fn joining(
        node_id: NodeId,
        started_ms: u64,
        roles: RoleSet,
        compute_group: impl Into<String>,
        addrs: NodeAddrs,
        resources: NodeResources,
        zone: impl Into<String>,
        build: BuildInfo,
    ) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            node_id,
            roles,
            compute_group: compute_group.into(),
            addrs,
            resources,
            zone: zone.into(),
            build,
            state: NodeState::Joining,
            started_ms,
        }
    }
}

/// Encodes `NodeInfo` as Decision A compact JSON.
pub fn encode_node_info(info: &NodeInfo) -> Result<Vec<u8>> {
    check_version(info.format_version)?;
    encode(info)
}

/// Decodes a `NodeInfo` record, rejecting malformed or unsupported versions.
pub fn decode_node_info(bytes: &[u8]) -> Result<NodeInfo> {
    let info: NodeInfo = decode(bytes)?;
    check_version(info.format_version)?;
    Ok(info)
}

fn check_version(version: u32) -> Result<()> {
    if version != FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unsupported node format_version {version}"
        )));
    }
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(|err| Error::internal(format!("encode node record: {err}")))
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(Error::internal("node record must be a JSON object"));
    }
    serde_json::from_slice(bytes)
        .map_err(|err| Error::internal(format!("decode node record: {err}")))
}

fn map_meta_error(error: MetaError) -> Error {
    let message = error.to_string();
    match error {
        MetaError::Timeout => Error::new(ErrorKind::Timeout, message).with_retryable(true),
        MetaError::Unavailable => Error::backend_transient(message),
        MetaError::TooLarge { .. } => Error::new(ErrorKind::ResourceExhausted, message),
        MetaError::LeaseNotFound(_) | MetaError::Internal(_) => Error::internal(message),
        MetaError::OutcomeUnknown => Error::internal(message),
        MetaError::Unsupported(_) => Error::unsupported(message),
    }
}

/// Registration and lease-bound membership over a `MetaStore`.
#[derive(Clone, Debug)]
pub struct NodeRegistry<S> {
    store: Arc<S>,
}

impl<S: MetaStore> NodeRegistry<S> {
    /// Wraps an existing metastore.
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }

    /// Allocates a fresh node id from `IdSequence::Node`.
    pub async fn allocate_node_id(&self) -> Result<NodeId> {
        let range = self
            .store
            .next_id(crate::IdSequence::Node, 1)
            .await
            .map_err(map_meta_error)?;
        Ok(NodeId(range.start))
    }

    /// Grants a lease and writes `info` in `Joining` via `PutLeased`.
    ///
    /// `info.state` must be [`NodeState::Joining`]. Concurrent registration of the
    /// same `node_id` loses the CAS when the key already exists.
    pub async fn register(&self, info: NodeInfo, ttl: Duration) -> Result<LeaseInfo> {
        if info.state != NodeState::Joining {
            return Err(Error::invalid_argument(
                "register requires NodeState::Joining",
            ));
        }
        check_version(info.format_version)?;
        let lease = self.store.lease_grant(ttl).await.map_err(map_meta_error)?;
        let key = node_key(info.node_id);
        let value = Bytes::from(encode_node_info(&info)?);
        let ops = vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: None,
            },
            MetaOp::PutLeased {
                key,
                value,
                lease: lease.id,
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(lease),
            BatchOutcome::Conflict { .. } => Err(Error::conflict(format!(
                "node {} already registered",
                info.node_id.0
            ))
            .with_retryable(true)),
        }
    }

    /// CAS transition `Joining -> Active` for the given incarnation.
    ///
    /// Uses `PutLeased` with `lease` so the membership lease binding is kept.
    pub async fn mark_active(
        &self,
        node_id: NodeId,
        started_ms: u64,
        lease: LeaseId,
    ) -> Result<NodeInfo> {
        self.transition(
            node_id,
            started_ms,
            lease,
            NodeState::Joining,
            NodeState::Active,
        )
        .await
    }

    /// CAS transition `Active -> Draining` for the given incarnation.
    pub async fn begin_drain(
        &self,
        node_id: NodeId,
        started_ms: u64,
        lease: LeaseId,
    ) -> Result<NodeInfo> {
        self.transition(
            node_id,
            started_ms,
            lease,
            NodeState::Active,
            NodeState::Draining,
        )
        .await
    }

    /// CAS transition `Draining -> Decommissioned` for the given incarnation.
    pub async fn mark_decommissioned(
        &self,
        node_id: NodeId,
        started_ms: u64,
        lease: LeaseId,
    ) -> Result<NodeInfo> {
        self.transition(
            node_id,
            started_ms,
            lease,
            NodeState::Draining,
            NodeState::Decommissioned,
        )
        .await
    }

    /// Renews the node membership lease.
    pub async fn keep_alive(&self, lease: LeaseId) -> Result<LeaseInfo> {
        self.store
            .lease_keep_alive(lease)
            .await
            .map_err(map_meta_error)
    }

    /// Revokes the membership lease (deletes leased keys, including `n/node/{id}`).
    pub async fn revoke(&self, lease: LeaseId) -> Result<()> {
        self.store.lease_revoke(lease).await.map_err(map_meta_error)
    }

    /// Reads one node record, or `None` when absent / lease-expired.
    pub async fn get_node(&self, node_id: NodeId) -> Result<Option<NodeInfo>> {
        let raw = self
            .store
            .get(node_key(node_id).as_slice(), READ)
            .await
            .map_err(map_meta_error)?;
        raw.map(|bytes| decode_node_info(&bytes)).transpose()
    }

    /// Lists every currently visible node under `n/node/`.
    pub async fn list_nodes(&self) -> Result<Vec<NodeInfo>> {
        self.list_filtered(|_| true).await
    }

    /// Lists nodes in [`NodeState::Active`].
    pub async fn list_active_nodes(&self) -> Result<Vec<NodeInfo>> {
        self.list_filtered(|info| info.state == NodeState::Active)
            .await
    }

    /// Lists active nodes that enable the compute role.
    pub async fn list_active_compute_nodes(&self) -> Result<Vec<NodeInfo>> {
        self.list_filtered(|info| info.state == NodeState::Active && info.roles.has_compute())
            .await
    }

    async fn list_filtered(
        &self,
        mut pred: impl FnMut(&NodeInfo) -> bool,
    ) -> Result<Vec<NodeInfo>> {
        let range = KeyRange::prefix(node_prefix());
        let mut out = Vec::new();
        let mut cursor = None;
        loop {
            let page = self
                .store
                .list(range.clone(), 256, cursor, READ)
                .await
                .map_err(map_meta_error)?;
            for (_key, value) in page.pairs {
                let info = decode_node_info(&value)?;
                if pred(&info) {
                    out.push(info);
                }
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        Ok(out)
    }

    async fn transition(
        &self,
        node_id: NodeId,
        started_ms: u64,
        lease: LeaseId,
        from: NodeState,
        to: NodeState,
    ) -> Result<NodeInfo> {
        let key = node_key(node_id);
        let current = self
            .store
            .get(key.as_slice(), READ)
            .await
            .map_err(map_meta_error)?
            .ok_or_else(|| {
                Error::conflict(format!("node {} is not registered", node_id.0))
                    .with_retryable(true)
            })?;
        let mut info = decode_node_info(&current)?;
        if info.started_ms != started_ms {
            return Err(Error::conflict(format!(
                "node {} incarnation mismatch: have {}, expected {}",
                node_id.0, info.started_ms, started_ms
            ))
            .with_retryable(true));
        }
        if info.state != from {
            return Err(Error::conflict(format!(
                "node {} state is {:?}, expected {:?}",
                node_id.0, info.state, from
            ))
            .with_retryable(true));
        }
        info.state = to;
        let new_value = Bytes::from(encode_node_info(&info)?);
        let ops = vec![
            MetaOp::Expect {
                key: key.clone(),
                expected: Some(current),
            },
            MetaOp::PutLeased {
                key,
                value: new_value,
                lease,
            },
        ];
        match self.store.write_batch(ops).await.map_err(map_meta_error)? {
            BatchOutcome::Applied { .. } => Ok(info),
            BatchOutcome::Conflict { .. } => Err(Error::conflict(format!(
                "node {} changed during {:?} -> {:?} transition",
                node_id.0, from, to
            ))
            .with_retryable(true)),
        }
    }
}

/// 让共享的 `Arc<dyn MetaStore>` 可以作为 [`NodeRegistry`] 的存储。
///
/// 引擎持有的是 trait object，而 [`NodeRegistry::new`] 要求具体的 `MetaStore`。
#[async_trait::async_trait]
impl MetaStore for Arc<dyn MetaStore> {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> crate::MetaResult<Option<Bytes>> {
        (**self).get(key, opt).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<crate::ListCursor>,
        opt: ReadOptions,
    ) -> crate::MetaResult<crate::ListPage> {
        (**self).list(range, limit, cursor, opt).await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> crate::MetaResult<BatchOutcome> {
        (**self).write_batch(ops).await
    }

    async fn next_id(
        &self,
        seq: crate::IdSequence,
        n: u64,
    ) -> crate::MetaResult<std::ops::Range<u64>> {
        (**self).next_id(seq, n).await
    }

    fn limits(&self) -> crate::MetaLimits {
        (**self).limits()
    }

    async fn get_many(
        &self,
        keys: &[crate::MetaKey],
        opt: ReadOptions,
    ) -> crate::MetaResult<(crate::Revision, Vec<Option<Bytes>>)> {
        (**self).get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> crate::MetaResult<LeaseInfo> {
        (**self).lease_grant(ttl).await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> crate::MetaResult<LeaseInfo> {
        (**self).lease_keep_alive(id).await
    }

    async fn lease_revoke(&self, id: LeaseId) -> crate::MetaResult<()> {
        (**self).lease_revoke(id).await
    }

    async fn watch(
        &self,
        range: KeyRange,
        start: crate::WatchStart,
    ) -> crate::MetaResult<crate::WatchStream> {
        (**self).watch(range, start).await
    }
}

#[cfg(test)]
mod encode_tests {
    use super::*;

    #[test]
    fn node_info_round_trip_is_compact_json_without_nulls() {
        let info = NodeInfo::joining(
            NodeId(7),
            1_700_000_000_000,
            RoleSet::all(),
            "default",
            NodeAddrs {
                rpc: "127.0.0.1:9000".into(),
                flight: "127.0.0.1:9001".into(),
                mysql: String::new(),
                http: String::new(),
            },
            NodeResources {
                cpu_cores: 8,
                memory_bytes: 16 << 30,
                cache_bytes: 4 << 30,
            },
            "",
            BuildInfo {
                version: "0.1.0".into(),
                git_sha: "deadbeef".into(),
            },
        );
        let bytes = encode_node_info(&info).unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.starts_with('{'));
        assert!(!text.contains("null"));
        assert!(text.contains("\"format_version\":1"));
        assert_eq!(decode_node_info(&bytes).unwrap(), info);
    }
}
