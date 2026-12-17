//! Fragment DAG cut at Exchange boundaries (S1-E2).
//!
//! Phase-1 batch-2 covers two required shapes:
//! 1. Concurrent leaf scan fragments + Gather root on the coordinator.
//! 2. Homogeneous HashPartition in-memory shuffle between scan and gather.

use ferrolap_common::{NodeId, QueryId, TableId};
use ferrolap_types::BUCKET_SCHEME_V1;

use crate::distributed::plan::{BoundScanPlan, ScanAssignment, ScanFileRef, TableSnapshotRef};

/// Fragment identifier within one query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FragmentId(pub u32);

/// One runnable instance of a fragment on a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InstanceId {
    /// Owning query.
    pub query: QueryId,
    /// Fragment within the query.
    pub fragment: FragmentId,
    /// Instance index in `0..parallelism`.
    pub index: u32,
}

/// How a fragment partitions its output toward consumers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputPartitioning {
    /// Single consumer gathers all producer partitions (coordinator root).
    Gather,
    /// Hash-partitioned shuffle using [`BUCKET_SCHEME_V1`].
    HashPartition {
        /// Number of downstream partitions.
        partitions: u32,
        /// Bucket scheme version (must match write-time hashing).
        hash_scheme_version: u32,
    },
    /// Forward each producer partition to the matching consumer index.
    Forward,
}

/// Logical role of a fragment in the first-batch DAG.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FragmentKind {
    /// Leaf that scans assigned files from object storage.
    ScanLeaf {
        /// Snapshot bound at planning time.
        snapshot: TableSnapshotRef,
        /// Files this leaf instance should read.
        files: Vec<ScanFileRef>,
        /// Bucket scheme version of the scanned files.
        bucket_scheme_version: u32,
    },
    /// Intermediate that receives HashPartition input and forwards / re-shuffles.
    HashShuffle {
        /// Downstream partition count.
        partitions: u32,
        /// Hash scheme version.
        hash_scheme_version: u32,
    },
    /// Root gather executed on the coordinator / metadata node.
    GatherRoot {
        /// Table whose results are being gathered (for diagnostics).
        table_id: TableId,
    },
}

/// Edge from a producer fragment to a consumer fragment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExchangeEdge {
    /// Producer fragment.
    pub from: FragmentId,
    /// Consumer fragment.
    pub to: FragmentId,
    /// Partitioning applied on the edge.
    pub partitioning: OutputPartitioning,
}

/// Self-contained fragment specification shipped to a compute node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FragmentSpec {
    /// Fragment id.
    pub fragment_id: FragmentId,
    /// Query id.
    pub query_id: QueryId,
    /// Logical kind / payload.
    pub kind: FragmentKind,
    /// Output partitioning toward consumers.
    pub output: OutputPartitioning,
    /// Upstream fragment ids.
    pub inputs: Vec<FragmentId>,
    /// Desired parallelism (instance count).
    pub parallelism: u32,
    /// Optional pinned node for this fragment (leaf scan affinity).
    pub pinned_node: Option<NodeId>,
}

/// Fragment DAG produced by planning-time split.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FragmentSpecDag {
    /// Fragments in topological order (producers before consumers).
    pub fragments: Vec<FragmentSpec>,
    /// Exchange edges.
    pub edges: Vec<ExchangeEdge>,
}

impl FragmentSpecDag {
    /// Returns the gather root fragment, if present.
    pub fn gather_root(&self) -> Option<&FragmentSpec> {
        self.fragments
            .iter()
            .find(|fragment| matches!(fragment.kind, FragmentKind::GatherRoot { .. }))
    }

    /// Returns all scan-leaf fragments.
    pub fn scan_leaves(&self) -> Vec<&FragmentSpec> {
        self.fragments
            .iter()
            .filter(|fragment| matches!(fragment.kind, FragmentKind::ScanLeaf { .. }))
            .collect()
    }
}

/// Splits a bound scan into concurrent leaf fragments + a Gather root.
///
/// Each [`ScanAssignment`] becomes one leaf fragment pinned to its node. The
/// gather root consumes every leaf through a Gather exchange edge.
pub fn split_scan_gather_dag(
    query_id: QueryId,
    bound: &BoundScanPlan,
    assignments: &[ScanAssignment],
) -> FragmentSpecDag {
    let mut fragments = Vec::new();
    let mut edges = Vec::new();
    let gather_id = FragmentId(0);

    for (next_leaf, assignment) in (1u32..).zip(assignments.iter()) {
        let leaf_id = FragmentId(next_leaf);
        fragments.push(FragmentSpec {
            fragment_id: leaf_id,
            query_id,
            kind: FragmentKind::ScanLeaf {
                snapshot: assignment.snapshot.clone(),
                files: assignment.files.clone(),
                bucket_scheme_version: assignment.bucket_scheme_version,
            },
            output: OutputPartitioning::Gather,
            inputs: Vec::new(),
            parallelism: 1,
            pinned_node: Some(assignment.node_id),
        });
        edges.push(ExchangeEdge {
            from: leaf_id,
            to: gather_id,
            partitioning: OutputPartitioning::Gather,
        });
    }

    // Empty assignment still yields a gather root so cancellation / empty
    // result paths stay uniform.
    if assignments.is_empty() {
        let _ = bound;
    }

    fragments.push(FragmentSpec {
        fragment_id: gather_id,
        query_id,
        kind: FragmentKind::GatherRoot {
            table_id: bound.snapshot.table_id,
        },
        output: OutputPartitioning::Gather,
        inputs: edges.iter().map(|edge| edge.from).collect(),
        parallelism: 1,
        pinned_node: None,
    });

    // Producers first, gather last already; re-order to topological: leaves then root.
    fragments.sort_by_key(|fragment| {
        if matches!(fragment.kind, FragmentKind::GatherRoot { .. }) {
            1
        } else {
            0
        }
    });

    FragmentSpecDag { fragments, edges }
}

/// Splits a bound scan into leaf -> HashPartition shuffle -> Gather root.
pub fn split_scan_hash_gather_dag(
    query_id: QueryId,
    bound: &BoundScanPlan,
    assignments: &[ScanAssignment],
    hash_partitions: u32,
) -> FragmentSpecDag {
    let partitions = hash_partitions.max(1);
    let mut fragments = Vec::new();
    let mut edges = Vec::new();
    let gather_id = FragmentId(0);
    let shuffle_id = FragmentId(1);
    let mut leaf_ids = Vec::new();

    for (next_leaf, assignment) in (2u32..).zip(assignments.iter()) {
        let leaf_id = FragmentId(next_leaf);
        leaf_ids.push(leaf_id);
        fragments.push(FragmentSpec {
            fragment_id: leaf_id,
            query_id,
            kind: FragmentKind::ScanLeaf {
                snapshot: assignment.snapshot.clone(),
                files: assignment.files.clone(),
                bucket_scheme_version: assignment.bucket_scheme_version,
            },
            output: OutputPartitioning::HashPartition {
                partitions,
                hash_scheme_version: BUCKET_SCHEME_V1,
            },
            inputs: Vec::new(),
            parallelism: 1,
            pinned_node: Some(assignment.node_id),
        });
        edges.push(ExchangeEdge {
            from: leaf_id,
            to: shuffle_id,
            partitioning: OutputPartitioning::HashPartition {
                partitions,
                hash_scheme_version: BUCKET_SCHEME_V1,
            },
        });
    }

    fragments.push(FragmentSpec {
        fragment_id: shuffle_id,
        query_id,
        kind: FragmentKind::HashShuffle {
            partitions,
            hash_scheme_version: BUCKET_SCHEME_V1,
        },
        output: OutputPartitioning::Gather,
        inputs: leaf_ids,
        parallelism: partitions,
        pinned_node: None,
    });
    edges.push(ExchangeEdge {
        from: shuffle_id,
        to: gather_id,
        partitioning: OutputPartitioning::Gather,
    });

    fragments.push(FragmentSpec {
        fragment_id: gather_id,
        query_id,
        kind: FragmentKind::GatherRoot {
            table_id: bound.snapshot.table_id,
        },
        output: OutputPartitioning::Gather,
        inputs: vec![shuffle_id],
        parallelism: 1,
        pinned_node: None,
    });

    fragments.sort_by_key(|fragment| match fragment.kind {
        FragmentKind::ScanLeaf { .. } => 0,
        FragmentKind::HashShuffle { .. } => 1,
        FragmentKind::GatherRoot { .. } => 2,
    });

    let _ = bound;
    FragmentSpecDag { fragments, edges }
}
