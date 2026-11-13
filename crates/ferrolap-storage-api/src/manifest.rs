use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use ferrolap_common::{ColumnId, TableId, TxnId};

use crate::Version;

pub type FileId = Uuid;

pub fn new_file_id() -> FileId {
    Uuid::now_v7()
}

/// The only mutable table pointer. Fields are exactly these three.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableHead {
    pub version: Version,
    pub snapshot_path: String,
    pub data_epoch: u64,
}

pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub format_version: u32,
    pub snapshot_id: Uuid,
    pub table_id: TableId,
    pub version: Version,
    pub parent_version: Option<Version>,
    pub parent_path: Option<String>,
    pub schema_version: u32,
    pub timestamp_ms: i64,
    pub operation: SnapshotOp,
    pub manifests: Vec<ManifestRef>,
    pub summary: TableSummary,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotOp {
    Create,
    Append { txn: TxnId },
    Replace { reason: String, txn: TxnId },
    Truncate,
}

/// One snapshot lists manifests of every kind. The default stays `ColumnSegment`
/// so older JSON without the field still reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestKind {
    #[default]
    ColumnSegment,
    RowSegment,
    PkIndex,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestRef {
    pub path: String,
    #[serde(default)]
    pub kind: ManifestKind,
    pub added_in_version: Version,
    pub num_files: u32,
    pub num_rows: u64,
    pub bytes: u64,
    pub buckets: Vec<u32>,
    pub column_ranges: Vec<ColumnRange>,
    pub columns: Vec<ColumnStats>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnRange {
    pub column_id: ColumnId,
    pub min: Option<StatValue>,
    pub max: Option<StatValue>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    pub manifest_id: Uuid,
    pub table_id: TableId,
    pub schema_version: u32,
    #[serde(default)]
    pub kind: ManifestKind,
    pub created_by: ManifestOrigin,
    pub files: Vec<DataFileEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestOrigin {
    Commit { txn: TxnId },
    Compaction,
    ManifestMerge,
    RowCompaction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SegmentFormatId {
    ParquetV0,
    NativeV1,
    RowSegmentV0,
    PkIndexV0,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataFileEntry {
    pub path: String,
    pub format: SegmentFormatId,
    pub bucket_id: u32,
    pub partition_id: Option<u64>,
    pub num_rows: u64,
    pub file_size: u64,
    pub footer_size: u32,
    pub created_ms: i64,
    pub columns: Vec<ColumnStats>,
    pub sort_key: Vec<ColumnId>,
    #[serde(default)]
    pub deletion_vector: Option<DeletionVectorRef>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVectorRef {
    pub path: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub column_id: ColumnId,
    pub min: Option<StatValue>,
    pub max: Option<StatValue>,
    pub null_count: u64,
    pub uncompressed_bytes: u64,
    /// Opaque NDV sketch. `ferrolap-stats` is the only crate that interprets it.
    #[serde(default)]
    pub ndv_sketch: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatValue {
    Null,
    Bool(bool),
    Int64(i64),
    Decimal(String),
    Utf8(String),
    Bytes(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSummary {
    pub num_rows: u64,
    pub bytes: u64,
    pub num_files: u32,
    pub num_manifests: u32,
    pub columns: Vec<ColumnStats>,
}

/// Snapshot parsed at statement bind time.
///
/// `snapshot_path` and `data_epoch` are copied from [`TableHead`]. Identity for
/// point lookup is `snapshot_path`, not the snapshot file's generated id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSnapshot {
    pub snapshot_path: String,
    pub data_epoch: u64,
    pub snapshot: Snapshot,
    pub manifests: Vec<Manifest>,
}

/// Statement-scoped snapshots, one per table. Session code fills this before
/// planning and does not rebind a reader to a different entry.
#[derive(Clone, Debug, Default)]
pub struct SnapshotSet {
    pub by_table: BTreeMap<TableId, std::sync::Arc<ResolvedSnapshot>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_head_json_has_exactly_three_fields() {
        let head = TableHead {
            version: Version(3),
            snapshot_path: "snapshot/x.json".to_owned(),
            data_epoch: 1,
        };
        let value = serde_json::to_value(&head).unwrap();
        let object = value.as_object().unwrap();
        let mut keys: Vec<_> = object.keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["data_epoch", "snapshot_path", "version"]);
    }

    #[test]
    fn manifest_kind_defaults_to_column_segment() {
        #[derive(Deserialize)]
        struct Wrap {
            #[serde(default)]
            kind: ManifestKind,
        }
        let wrap: Wrap = serde_json::from_str("{}").unwrap();
        assert_eq!(wrap.kind, ManifestKind::ColumnSegment);
        assert_eq!(ManifestKind::RowSegment as u8, 1);
        let _ = ManifestKind::PkIndex;
    }

    #[test]
    fn file_ids_are_uuid_v7() {
        let id = new_file_id();
        assert_eq!(id.get_version(), Some(uuid::Version::SortRand));
    }
}
