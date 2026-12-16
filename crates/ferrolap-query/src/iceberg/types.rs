//! Shared Iceberg manifest entry types for M9-1A.

use std::collections::BTreeMap;

/// Manifest list entry (subset).
#[derive(Clone, Debug, PartialEq)]
pub struct ManifestFileEntry {
    /// Manifest file path.
    pub manifest_path: String,
    /// Manifest content kind.
    pub content: ManifestContent,
    /// Added files count when known.
    pub added_files_count: Option<i32>,
    /// Existing files count when known.
    pub existing_files_count: Option<i32>,
    /// Deleted files count when known.
    pub deleted_files_count: Option<i32>,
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
    /// Partition values by field name.
    pub partition: BTreeMap<String, String>,
    /// Lower bounds by field id.
    pub lower_bounds: BTreeMap<i32, String>,
    /// Upper bounds by field id.
    pub upper_bounds: BTreeMap<i32, String>,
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
