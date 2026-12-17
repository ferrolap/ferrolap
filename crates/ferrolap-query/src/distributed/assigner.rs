//! Consistency-hash scan assignment (S1-E1 / MD11).
//!
//! Uses rendezvous hashing (highest random weight) over active compute nodes so
//! that adding or removing a node remaps only the fraction of buckets that must
//! move. File-stealing candidates are the remaining nodes in weight order.

use std::cmp::Ordering;

use ferrolap_catalog::NodeInfo;
use ferrolap_common::{Error, ErrorKind, NodeId, Result, TableId};
use ferrolap_storage_api::{BucketId, PlannedFile};

/// Allocation key for a scan unit: (table_id, partition_id, bucket_id).
///
/// MVP keeps `partition_id` as `None` (single default partition).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BucketKey {
    /// Table that owns the bucket.
    pub table_id: TableId,
    /// Optional partition id; `None` in MVP.
    pub partition_id: Option<u64>,
    /// Bucket within the partition.
    pub bucket_id: BucketId,
}

impl BucketKey {
    /// Builds a key for the MVP default partition.
    pub fn new(table_id: TableId, bucket_id: BucketId) -> Self {
        Self {
            table_id,
            partition_id: None,
            bucket_id,
        }
    }
}

/// One affinity unit handed to [`ScanAssigner`]: a bucket and its files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanUnit {
    /// Affinity key.
    pub key: BucketKey,
    /// Files belonging to this bucket in the bound snapshot.
    pub files: Vec<PlannedFile>,
    /// Estimated bytes (`PlannedFile::size` sum).
    pub est_bytes: u64,
}

impl ScanUnit {
    /// Groups planned files that share `bucket_id` into one unit.
    pub fn from_files(table_id: TableId, bucket_id: BucketId, files: Vec<PlannedFile>) -> Self {
        let est_bytes = files.iter().map(|file| file.size).sum();
        Self {
            key: BucketKey::new(table_id, bucket_id),
            files,
            est_bytes,
        }
    }
}

/// Policy knobs for assignment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssignPolicy {
    /// Maximum number of ordered steal candidates after the primary owner.
    /// `0` means only the primary is recorded.
    pub steal_candidates: usize,
}

impl Default for AssignPolicy {
    fn default() -> Self {
        Self {
            steal_candidates: 2,
        }
    }
}

/// Result of assigning one [`ScanUnit`] to a primary node plus steal order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanUnitAssignment {
    /// Unit being assigned.
    pub unit: ScanUnit,
    /// Primary owner (highest rendezvous weight).
    pub primary: NodeId,
    /// Ordered steal candidates (excluding primary), highest weight first.
    pub steal_candidates: Vec<NodeId>,
}

/// Full assignment produced by [`ScanAssigner::assign`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Assignment {
    /// Per-unit primary and steal list.
    pub units: Vec<ScanUnitAssignment>,
}

impl Assignment {
    /// Groups unit indexes by primary `NodeId` (stable insertion order of first sighting).
    pub fn by_primary(&self) -> Vec<(NodeId, Vec<usize>)> {
        let mut index_of = std::collections::BTreeMap::<NodeId, usize>::new();
        let mut groups: Vec<(NodeId, Vec<usize>)> = Vec::new();
        for (idx, unit) in self.units.iter().enumerate() {
            if let Some(&group_idx) = index_of.get(&unit.primary) {
                groups[group_idx].1.push(idx);
            } else {
                index_of.insert(unit.primary, groups.len());
                groups.push((unit.primary, vec![idx]));
            }
        }
        groups
    }
}

/// Affinity assigner for scan units (metadata.md section 5.2 / 6.5).
pub trait ScanAssigner: Send + Sync {
    /// Assigns `units` onto the supplied active compute nodes.
    ///
    /// Returns [`ErrorKind::ResourceExhausted`] when no eligible node remains.
    fn assign(
        &self,
        units: Vec<ScanUnit>,
        nodes: &[NodeInfo],
        policy: AssignPolicy,
    ) -> Result<Assignment>;
}

/// Rendezvous-hashing [`ScanAssigner`] (S1-E1).
///
/// Weight for `(key, node)` is FNV-1a over a fixed tag plus the key and node
/// id bytes. The highest weight wins; remaining nodes in descending weight
/// order form the steal candidate list.
#[derive(Clone, Copy, Debug, Default)]
pub struct ConsistentHashScanAssigner;

impl ScanAssigner for ConsistentHashScanAssigner {
    fn assign(
        &self,
        units: Vec<ScanUnit>,
        nodes: &[NodeInfo],
        policy: AssignPolicy,
    ) -> Result<Assignment> {
        if nodes.is_empty() {
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                "no active compute nodes available for scan assignment",
            ));
        }
        // Defensive filter: only Active + compute role may own shards. Callers
        // should already pass list_active_compute_nodes(), but draining or
        // metadata-only nodes must never receive work even if mis-supplied.
        let eligible: Vec<&NodeInfo> = nodes
            .iter()
            .filter(|node| {
                node.state == ferrolap_catalog::NodeState::Active && node.roles.has_compute()
            })
            .collect();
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

/// FNV-1a 64 over a versioned tag, bucket key fields, and node id.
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
    let partition = key.partition_id.unwrap_or(u64::MAX);
    for byte in partition.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(PRIME);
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
