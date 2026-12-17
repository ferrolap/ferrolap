//! Fragment DAG cut at Exchange boundaries (S1-E2).
//!
//! Phase-1 batch-2 covers two required shapes:
//! 1. Concurrent leaf scan fragments + Gather root on the coordinator.
//! 2. Homogeneous HashPartition in-memory shuffle between scan and gather.

use ferrolap_common::{NodeId, QueryId, TableId};
use ferrolap_types::BUCKET_SCHEME_V1;

use crate::distributed::compute::ScanPushDown;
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
        /// Zero-based key column indices used for the hash.
        key_columns: Vec<usize>,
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
        /// Projection / filter carried in the fragment payload.
        pushdown: ScanPushDown,
    },
    /// Intermediate that receives HashPartition input and forwards / re-shuffles.
    HashShuffle {
        /// Downstream partition count.
        partitions: u32,
        /// Hash scheme version.
        hash_scheme_version: u32,
        /// Key columns for the hash.
        key_columns: Vec<usize>,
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
    /// Optional projection column indices (duplicated from ScanLeaf for serialization).
    pub projection: Option<Vec<usize>>,
    /// Optional Int64 equality filter `(column, literal)`.
    pub filter_i64_eq: Option<(usize, i64)>,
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

/// Splits per-node scan assignments into concurrent leaves + a Gather root.
pub fn split_scan_gather_dag(
    query_id: QueryId,
    bound: &BoundScanPlan,
    assignments: &[ScanAssignment],
    pushdown: ScanPushDown,
) -> FragmentSpecDag {
    let mut fragments = Vec::new();
    let mut edges = Vec::new();
    let gather_id = FragmentId(assignments.len() as u32);

    for (index, assignment) in assignments.iter().enumerate() {
        let fragment_id = FragmentId(index as u32);
        fragments.push(FragmentSpec {
            fragment_id,
            query_id,
            kind: FragmentKind::ScanLeaf {
                snapshot: assignment.snapshot.clone(),
                files: assignment.files.clone(),
                bucket_scheme_version: assignment.bucket_scheme_version,
                pushdown: pushdown.clone(),
            },
            output: OutputPartitioning::Gather,
            inputs: Vec::new(),
            parallelism: 1,
            pinned_node: Some(assignment.node_id),
            projection: pushdown.projection.clone(),
            filter_i64_eq: pushdown.filter_i64_eq,
        });
        edges.push(ExchangeEdge {
            from: fragment_id,
            to: gather_id,
            partitioning: OutputPartitioning::Gather,
        });
    }

    fragments.push(FragmentSpec {
        fragment_id: gather_id,
        query_id,
        kind: FragmentKind::GatherRoot {
            table_id: bound.snapshot.table_id,
        },
        output: OutputPartitioning::Gather,
        inputs: (0..assignments.len() as u32).map(FragmentId).collect(),
        parallelism: 1,
        pinned_node: None,
        projection: None,
        filter_i64_eq: None,
    });

    FragmentSpecDag { fragments, edges }
}

/// Splits a bound scan into leaf -> HashPartition shuffle -> Gather root.
pub fn split_scan_hash_gather_dag(
    query_id: QueryId,
    bound: &BoundScanPlan,
    assignments: &[ScanAssignment],
    partitions: u32,
    key_columns: Vec<usize>,
    pushdown: ScanPushDown,
) -> FragmentSpecDag {
    let mut fragments = Vec::new();
    let mut edges = Vec::new();
    let shuffle_id = FragmentId(assignments.len() as u32);
    let gather_id = FragmentId(assignments.len() as u32 + 1);
    let hash = OutputPartitioning::HashPartition {
        partitions,
        hash_scheme_version: BUCKET_SCHEME_V1,
        key_columns: key_columns.clone(),
    };

    for (index, assignment) in assignments.iter().enumerate() {
        let fragment_id = FragmentId(index as u32);
        fragments.push(FragmentSpec {
            fragment_id,
            query_id,
            kind: FragmentKind::ScanLeaf {
                snapshot: assignment.snapshot.clone(),
                files: assignment.files.clone(),
                bucket_scheme_version: assignment.bucket_scheme_version,
                pushdown: pushdown.clone(),
            },
            output: hash.clone(),
            inputs: Vec::new(),
            parallelism: 1,
            pinned_node: Some(assignment.node_id),
            projection: pushdown.projection.clone(),
            filter_i64_eq: pushdown.filter_i64_eq,
        });
        edges.push(ExchangeEdge {
            from: fragment_id,
            to: shuffle_id,
            partitioning: hash.clone(),
        });
    }

    fragments.push(FragmentSpec {
        fragment_id: shuffle_id,
        query_id,
        kind: FragmentKind::HashShuffle {
            partitions,
            hash_scheme_version: BUCKET_SCHEME_V1,
            key_columns,
        },
        output: OutputPartitioning::Gather,
        inputs: (0..assignments.len() as u32).map(FragmentId).collect(),
        parallelism: partitions.max(1),
        pinned_node: None,
        projection: None,
        filter_i64_eq: None,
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
        projection: None,
        filter_i64_eq: None,
    });

    FragmentSpecDag { fragments, edges }
}
