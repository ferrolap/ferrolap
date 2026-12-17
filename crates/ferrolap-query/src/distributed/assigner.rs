//! Consistent-hash scan assignment (S1-E1).
//!
//! [`ConsistentHashScanAssigner`] maps `(table_id, partition_id, bucket_id)` onto
//! active compute nodes with ordered file-stealing candidates. The hash is a
//! versioned FNV-1a rendezvous over a fixed domain tag so node membership
//! changes only rematch a minimal slice of buckets.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use ferrolap_catalog::{MetaStore, NodeInfo, NodeRegistry, NodeState};
use ferrolap_common::{Error, ErrorKind, NodeId, Result, TableId};
use ferrolap_storage_api::{BucketId, PlannedFile};

/// Distribution key for a scan unit (metadata.md MD11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BucketKey {
    /// Table that owns the bucket.
    pub table_id: TableId,
    /// Optional partition id (`None` for unpartitioned tables).
    pub partition_id: Option<u64>,
    /// Bucket within the partition / table.
    pub bucket_id: BucketId,
}

/// One assignable group of files that share a [`BucketKey`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanUnit {
    /// Bucket identity.
    pub key: BucketKey,
    /// Files belonging to this bucket (planner order preserved).
    pub files: Vec<PlannedFile>,
    /// Sum of file sizes (saturating).
    pub est_bytes: u64,
}

impl ScanUnit {
    /// Builds a unit from files that already share `bucket_id`.
    pub fn from_files(table_id: TableId, bucket_id: BucketId, files: Vec<PlannedFile>) -> Self {
        let est_bytes = files.iter().fold(0u64, |acc, f| acc.saturating_add(f.size));
        Self {
            key: BucketKey {
                table_id,
                partition_id: None,
                bucket_id,
            },
            files,
            est_bytes,
        }
    }

    /// Overrides `partition_id` on the bucket key.
    pub fn with_partition(mut self, partition_id: Option<u64>) -> Self {
        self.key.partition_id = partition_id;
        self
    }
}

/// Policy knobs for [`ScanAssigner::assign`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssignPolicy {
    /// Maximum steal candidates retained after the primary (excluding primary).
    pub steal_candidates: usize,
}

impl Default for AssignPolicy {
    fn default() -> Self {
        Self {
            steal_candidates: 2,
        }
    }
}

/// Primary node plus ordered steal candidates for one [`ScanUnit`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanUnitAssignment {
    /// Unit that was assigned.
    pub unit: ScanUnit,
    /// Primary owner.
    pub primary: NodeId,
    /// Ordered file-stealing backups (never includes `primary`).
    pub steal_candidates: Vec<NodeId>,
}

/// Full assignment result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    /// Per-unit placements.
    pub units: Vec<ScanUnitAssignment>,
}

/// Trait implemented by the phase-1 consistent-hash assigner.
pub trait ScanAssigner: Send + Sync {
    /// Assigns `units` onto `nodes` under `policy`.
    fn assign(
        &self,
        units: Vec<ScanUnit>,
        nodes: &[NodeInfo],
        policy: AssignPolicy,
    ) -> Result<Assignment>;
}

/// Rendezvous / highest-random-weight assigner (S1-E1).
#[derive(Debug, Default, Clone, Copy)]
pub struct ConsistentHashScanAssigner;

impl ConsistentHashScanAssigner {
    /// Lists active compute nodes from `registry`, de-duplicated by [`NodeId`].
    pub async fn active_compute_nodes<S: MetaStore>(
        registry: &NodeRegistry<S>,
    ) -> Result<Vec<NodeInfo>> {
        let nodes = registry.list_active_compute_nodes().await?;
        Ok(dedup_nodes_by_id(nodes))
    }

    /// Assigns using nodes loaded from `registry` (active compute only, de-duped).
    pub async fn assign_from_registry<S: MetaStore>(
        &self,
        units: Vec<ScanUnit>,
        registry: &NodeRegistry<S>,
        policy: AssignPolicy,
    ) -> Result<Assignment> {
        let nodes = Self::active_compute_nodes(registry).await?;
        self.assign(units, &nodes, policy)
    }
}

impl ScanAssigner for ConsistentHashScanAssigner {
    fn assign(
        &self,
        units: Vec<ScanUnit>,
        nodes: &[NodeInfo],
        policy: AssignPolicy,
    ) -> Result<Assignment> {
        let eligible = dedup_node_refs(nodes);
        if eligible.is_empty() {
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                "no active compute nodes available for scan assignment",
            ));
        }

        let mut assigned = Vec::with_capacity(units.len());
        for unit in units {
            let mut ranked: Vec<(u64, NodeId)> = eligible
                .iter()
                .map(|node| (rendezvous_weight(&unit.key, node.node_id), node.node_id))
                .collect();
            // Descending weight; NodeId breaks ties for total order.
            ranked.sort_by(|a, b| match b.0.cmp(&a.0) {
                Ordering::Equal => a.1.cmp(&b.1),
                other => other,
            });
            let primary = ranked[0].1;
            let steal_limit = policy.steal_candidates.min(ranked.len().saturating_sub(1));
            let steal_candidates = ranked
                .into_iter()
                .skip(1)
                .take(steal_limit)
                .map(|(_, id)| id)
                .collect();
            assigned.push(ScanUnitAssignment {
                unit,
                primary,
                steal_candidates,
            });
        }
        Ok(Assignment { units: assigned })
    }
}

/// Keeps the first occurrence of each [`NodeId`] (stable).
pub fn dedup_nodes_by_id(nodes: Vec<NodeInfo>) -> Vec<NodeInfo> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(nodes.len());
    for node in nodes {
        if seen.insert(node.node_id) {
            out.push(node);
        }
    }
    out
}

fn dedup_node_refs(nodes: &[NodeInfo]) -> Vec<&NodeInfo> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for node in nodes {
        let active_compute = node.state == NodeState::Active && node.roles.has_compute();
        if !active_compute {
            continue;
        }
        if seen.insert(node.node_id) {
            out.push(node);
        }
    }
    out
}

/// FNV-1a 64 over a versioned tag, bucket key fields, and node id.
///
/// `partition_id = None` and `Some(u64::MAX)` are distinguished by a presence byte.
pub(crate) fn rendezvous_weight(key: &BucketKey, node: NodeId) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    // Domain tag keeps node-assignment hashes distinct from BUCKET_SCHEME_V1
    // content hashes while reusing the same FNV-1a primitive.
    for byte in b"ferrolap.scan-assign.v1" {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    for byte in key.table_id.0.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    match key.partition_id {
        None => {
            hash ^= 0u64;
            hash = hash.wrapping_mul(PRIME);
            for byte in 0u64.to_le_bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(PRIME);
            }
        }
        Some(partition) => {
            hash ^= 1u64;
            hash = hash.wrapping_mul(PRIME);
            for byte in partition.to_le_bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(PRIME);
            }
        }
    }
    for byte in key.bucket_id.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    for byte in node.0.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}
