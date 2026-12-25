//! Shared Iceberg manifest entry types for M9.

use std::collections::BTreeMap;

/// Partition field summary from a manifest list entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionFieldSummary {
    /// True if any file has a null partition value.
    pub contains_null: bool,
    /// True if any file has a NaN partition value.
    pub contains_nan: Option<bool>,
    /// Partition lower bound for all files.
    pub lower_bound: Option<Vec<u8>>,
    /// Partition upper bound for all files.
    pub upper_bound: Option<Vec<u8>>,
}

/// Manifest list entry (Iceberg v2 subset).
#[derive(Clone, Debug, PartialEq)]
pub struct ManifestFileEntry {
    /// Manifest file path.
    pub manifest_path: String,
    /// Manifest file length in bytes.
    pub manifest_length: i64,
    /// Partition spec id used to write the manifest.
    pub partition_spec_id: i32,
    /// Manifest content kind.
    pub content: ManifestContent,
    /// Sequence number assigned when this manifest was added (v2).
    pub sequence_number: i64,
    /// Minimum data sequence number of live data files in this manifest (v2).
    pub min_sequence_number: i64,
    /// Snapshot id in which this manifest was added, when present.
    pub added_snapshot_id: Option<i64>,
    /// Added files count when known.
    pub added_files_count: Option<i32>,
    /// Existing files count when known.
    pub existing_files_count: Option<i32>,
    /// Deleted files count when known.
    pub deleted_files_count: Option<i32>,
    /// Partition summaries when present.
    pub partitions: Vec<PartitionFieldSummary>,
}

/// Manifest content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestContent {
    /// Data files.
    Data,
    /// Deletes.
    Deletes,
}

/// Data file entry from a manifest.
#[derive(Clone, Debug, PartialEq)]
pub struct DataFileEntry {
    /// Content kind.
    pub content: DataFileContent,
    /// File path.
    pub file_path: String,
    /// File format.
    pub file_format: IcebergFileFormat,
    /// Record count.
    pub record_count: i64,
    /// File size in bytes.
    pub file_size_in_bytes: i64,
    /// Sequence number (inherited from the manifest list entry when missing).
    pub sequence_number: i64,
    /// Equality delete field ids (only for equality deletes).
    pub equality_ids: Vec<i32>,
    /// Partition values by field name.
    pub partition: BTreeMap<String, String>,
    /// Lower bounds by field id (raw Iceberg single-value bytes).
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    /// Upper bounds by field id (raw Iceberg single-value bytes).
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
    /// Non-null value counts by field id.
    pub value_counts: BTreeMap<i32, i64>,
    /// Null value counts by field id.
    pub null_value_counts: BTreeMap<i32, i64>,
}

/// Data file content.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataFileContent {
    /// Data.
    Data,
    /// Position deletes.
    PositionDeletes,
    /// Equality deletes.
    EqualityDeletes,
}

/// Iceberg data file format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergFileFormat {
    /// Parquet.
    Parquet,
    /// Other unsupported format.
    Other,
}

/// Prefix marking a raw binary partition value (bytes / fixed, or a decimal
/// whose scale is unknown) whose bytes are kept as hex until the table metadata
/// tells whether the partition field is decimal (#284). The marker starts with a
/// control character, so it never collides with a displayed partition value.
pub(crate) const RAW_PARTITION_PREFIX: &str = "\u{1e}raw:";

/// Diagnostic counters for partition / stats pruning (M9-2B).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruneMetrics {
    /// Manifest list entries considered.
    pub manifests_total: usize,
    /// Manifest list entries skipped by partition summaries.
    pub manifests_pruned: usize,
    /// Data files considered after manifest pruning.
    pub files_total: usize,
    /// Data files skipped by partition value / column stats.
    pub files_pruned: usize,
}
