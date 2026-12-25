//! Snapshot-bound scan plans (S1-E2 / QE-12).
//!
//! [`BoundScanPlan`] wraps the existing [`ferrolap_storage_api::ScanPlan`] pruning
//! result with the table snapshot identity used at planning time. Compute nodes
//! execute from this self-contained plan and never consult MetaStore.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use ferrolap_common::{NodeId, QueryId, TableId, Version};
use ferrolap_storage_api::{BucketId, PlannedFile, ScanPlan, SegmentFormatId};
use ferrolap_types::BUCKET_SCHEME_V1;

use crate::distributed::assigner::{AssignPolicy, Assignment, ScanAssigner, ScanUnit};

/// Snapshot identity bound during planning (metadata.md section 6.3 / QE-12).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableSnapshotRef {
    /// Table identifier.
    pub table_id: TableId,
    /// Table-head version at bind time.
    pub version: Version,
    /// Object path of the snapshot (authoritative identity for point lookup).
    pub snapshot_path: String,
    /// Schema version recorded on the snapshot.
    pub schema_version: u32,
}

/// Compact file reference carried inside a [`ScanAssignment`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanFileRef {
    /// Object path relative to the storage root.
    pub path: String,
    /// Object size in bytes.
    pub size: u64,
    /// Bucket that owns the file.
    pub bucket_id: BucketId,
    /// On-disk segment format (Parquet / RowSegment / MemIpc / ...).
    pub format: SegmentFormatId,
}

impl ScanFileRef {
    /// Builds a Parquet file reference.
    pub fn parquet(path: impl Into<String>, size: u64, bucket_id: BucketId) -> Self {
        Self {
            path: path.into(),
            size,
            bucket_id,
            format: SegmentFormatId::ParquetV0,
        }
    }

    /// Builds a MemIpc (in-memory engine) file reference.
    pub fn mem_ipc(path: impl Into<String>, size: u64, bucket_id: BucketId) -> Self {
        Self {
            path: path.into(),
            size,
            bucket_id,
            format: SegmentFormatId::MemIpc,
        }
    }

    /// Builds a RowSegmentV0 file reference.
    pub fn row_segment(path: impl Into<String>, size: u64, bucket_id: BucketId) -> Self {
        Self {
            path: path.into(),
            size,
            bucket_id,
            format: SegmentFormatId::RowSegmentV0,
        }
    }
}

impl From<&PlannedFile> for ScanFileRef {
    fn from(file: &PlannedFile) -> Self {
        Self {
            path: file.path.to_string(),
            size: file.size,
            bucket_id: file.bucket_id,
            // PlannedFile carries no format today; default to Parquet for
            // columnar scan plans. Callers that know the format should set it.
            format: SegmentFormatId::ParquetV0,
        }
    }
}

/// Snapshot-level visibility context for primary-key / unique-key row tables (S1-E8).
///
/// Carries the bound snapshot's ordered `PkIndex` file references (older to newer,
/// matching manifest order) and the table's Arrow schema without depending on any
/// concrete row-store crate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowVisibilityContext {
    /// Table Arrow schema for the scanned table.
    pub schema: SchemaRef,
    /// Ordered `PkIndex` file references from the bound snapshot (older to newer).
    pub pk_index_files: Vec<ScanFileRef>,
}

/// Self-contained per-node scan work derived from a [`BoundScanPlan`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanAssignment {
    /// Query that owns this assignment.
    pub query_id: QueryId,
    /// Target compute node.
    pub node_id: NodeId,
    /// Bound snapshot identity (no MetaStore round-trip needed to interpret).
    pub snapshot: TableSnapshotRef,
    /// Bucket scheme version used when the files were written.
    pub bucket_scheme_version: u32,
    /// Files this node should scan (primary ownership).
    pub files: Vec<ScanFileRef>,
    /// Ordered steal candidates for each primary bucket on this node.
    pub steal_candidates_by_bucket: BTreeMap<BucketId, Vec<NodeId>>,
    /// Optional snapshot-level visibility context for PK/UK row tables (S1-E8).
    pub row_visibility: Option<RowVisibilityContext>,
}

/// Planning-time scan plan: snapshot + pruned [`ScanPlan`] + bucket grouping.
///
/// Named distinctly from [`ferrolap_storage_api::ScanPlan`] to avoid collision.
#[derive(Clone, Debug)]
pub struct BoundScanPlan {
    /// Snapshot identity bound at planning time.
    pub snapshot: TableSnapshotRef,
    /// Bucket scheme version ([`BUCKET_SCHEME_V1`] for phase 1).
    pub bucket_scheme_version: u32,
    /// Storage pruning / file-group result being wrapped.
    pub scan_plan: Arc<ScanPlan>,
    /// Files grouped by `bucket_id` (flattened from `scan_plan.file_groups`).
    pub files_by_bucket: BTreeMap<BucketId, Vec<PlannedFile>>,
    /// Optional snapshot-level visibility context for PK/UK row tables (S1-E8).
    pub row_visibility: Option<RowVisibilityContext>,
}

impl BoundScanPlan {
    /// Attaches a snapshot-level [`RowVisibilityContext`] to this bound plan.
    pub fn with_row_visibility(mut self, row_visibility: RowVisibilityContext) -> Self {
        self.row_visibility = Some(row_visibility);
        self
    }

    /// Builds scan units suitable for [`ScanAssigner`].
    pub fn scan_units(&self) -> Vec<ScanUnit> {
        self.files_by_bucket
            .iter()
            .map(|(&bucket_id, files)| {
                ScanUnit::from_files(self.snapshot.table_id, bucket_id, files.clone())
            })
            .collect()
    }

    /// Assigns buckets to nodes and materializes per-node [`ScanAssignment`]s.
    pub fn assign_to_nodes(
        &self,
        query_id: QueryId,
        assigner: &dyn ScanAssigner,
        nodes: &[ferrolap_catalog::NodeInfo],
        policy: AssignPolicy,
    ) -> ferrolap_common::Result<Vec<ScanAssignment>> {
        let assignment = assigner.assign(self.scan_units(), nodes, policy)?;
        Ok(materialize_scan_assignments(
            query_id,
            &self.snapshot,
            self.bucket_scheme_version,
            &assignment,
            self.row_visibility.as_ref(),
        ))
    }
}

/// Groups planned files by `bucket_id`, preserving encounter order within a bucket.
pub fn group_planned_files_by_bucket(plan: &ScanPlan) -> BTreeMap<BucketId, Vec<PlannedFile>> {
    let mut out: BTreeMap<BucketId, Vec<PlannedFile>> = BTreeMap::new();
    for group in &plan.file_groups {
        for file in group {
            out.entry(file.bucket_id).or_default().push(file.clone());
        }
    }
    out
}

/// Wraps a storage [`ScanPlan`] with snapshot identity into a [`BoundScanPlan`].
pub fn bind_scan_plan(snapshot: TableSnapshotRef, scan_plan: ScanPlan) -> BoundScanPlan {
    let files_by_bucket = group_planned_files_by_bucket(&scan_plan);
    BoundScanPlan {
        snapshot,
        bucket_scheme_version: BUCKET_SCHEME_V1,
        scan_plan: Arc::new(scan_plan),
        files_by_bucket,
        row_visibility: None,
    }
}

fn materialize_scan_assignments(
    query_id: QueryId,
    snapshot: &TableSnapshotRef,
    bucket_scheme_version: u32,
    assignment: &Assignment,
    row_visibility: Option<&RowVisibilityContext>,
) -> Vec<ScanAssignment> {
    let mut by_node: BTreeMap<NodeId, ScanAssignment> = BTreeMap::new();
    for unit_assign in &assignment.units {
        let entry = by_node
            .entry(unit_assign.primary)
            .or_insert_with(|| ScanAssignment {
                query_id,
                node_id: unit_assign.primary,
                snapshot: snapshot.clone(),
                bucket_scheme_version,
                files: Vec::new(),
                steal_candidates_by_bucket: BTreeMap::new(),
                row_visibility: row_visibility.cloned(),
            });
        for file in &unit_assign.unit.files {
            entry.files.push(ScanFileRef::from(file));
        }
        entry.steal_candidates_by_bucket.insert(
            unit_assign.unit.key.bucket_id,
            unit_assign.steal_candidates.clone(),
        );
    }
    by_node.into_values().collect()
}
