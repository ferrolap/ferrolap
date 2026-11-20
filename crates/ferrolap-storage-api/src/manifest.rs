use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use ferrolap_common::{ColumnId, TableId, TxnId};

use crate::Version;

pub type FileId = Uuid;

pub fn new_file_id() -> FileId {
    Uuid::now_v7()
}

/// Encoding version of a table-head value. Phase 0 writes 1.
///
/// This is not a fourth piece of mutable table state. The state is still
/// `version`, `snapshot_path`, and `data_epoch`.
pub const TABLE_HEAD_FORMAT_VERSION: u32 = 1;

/// Mutable table pointer.
///
/// `format_version` is the encoding version. The table state is `version`,
/// `snapshot_path`, and `data_epoch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableHead {
    pub format_version: u32,
    pub version: Version,
    pub snapshot_path: String,
    pub data_epoch: u64,
}

impl TableHead {
    pub fn new(version: Version, snapshot_path: impl Into<String>, data_epoch: u64) -> Self {
        Self {
            format_version: TABLE_HEAD_FORMAT_VERSION,
            version,
            snapshot_path: snapshot_path.into(),
            data_epoch,
        }
    }
}

/// Encoding version of a Snapshot file.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;

/// Encoding version of a Manifest file, independent of [`SNAPSHOT_FORMAT_VERSION`].
pub const MANIFEST_FORMAT_VERSION: u32 = 1;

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

/// A manifest file with its own encoding version, [`MANIFEST_FORMAT_VERSION`].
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
    /// Arrow IPC stream used by the in-memory Duplicate engine.
    MemIpc,
    /// Key-to-row delta used by the in-memory point-lookup test double.
    MemPkIndex,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataFileEntry {
    pub path: String,
    pub format: SegmentFormatId,
    pub bucket_id: u32,
    /// Version of the bucket hash function (`ferrolap_types::BUCKET_SCHEME_V1`)
    /// that produced `bucket_id`. Recorded per file because re-bucketing lets
    /// old and new files coexist in one partition.
    ///
    /// Required field: no `Option`, no `serde(default)`. Phase 0 writes
    /// `BUCKET_SCHEME_V1`. (Architect decision 2026-11-20, M1 plan item 2.)
    pub bucket_scheme_version: u32,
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
    ///
    /// JSON uses canonical RFC 4648 §4 base64 with the standard alphabet and
    /// required padding. The codec treats `None` and `Some(Vec::new())` as
    /// equivalent: both encode as `""`, and either `""` or a missing field
    /// decodes to `None`. A valid sketch always includes a header.
    #[serde(
        default,
        serialize_with = "binary_stat::serialize_sketch",
        deserialize_with = "binary_stat::deserialize_sketch"
    )]
    pub ndv_sketch: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatValue {
    Null,
    Bool(bool),
    Int64(i64),
    Decimal(String),
    Utf8(String),
    /// Binary value encoded in JSON as canonical RFC 4648 §4 base64 with the
    /// standard alphabet and required padding. Empty bytes encode as `""`.
    Bytes(#[serde(with = "binary_stat")] Vec<u8>),
}

mod binary_stat {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub(super) fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&STANDARD.encode(bytes))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        // STANDARD requires canonical padding and zero trailing bits.
        STANDARD.decode(encoded).map_err(D::Error::custom)
    }

    pub(super) fn serialize_sketch<S: Serializer>(
        bytes: &Option<Vec<u8>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serialize(bytes.as_deref().unwrap_or_default(), serializer)
    }

    pub(super) fn deserialize_sketch<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        let bytes = deserialize(deserializer)?;
        Ok((!bytes.is_empty()).then_some(bytes))
    }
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
    fn table_head_state_is_version_path_and_epoch() {
        let head = TableHead::new(Version(3), "snapshot/x.json", 1);
        assert_eq!(head.format_version, TABLE_HEAD_FORMAT_VERSION);
        assert_eq!(
            (head.version, head.snapshot_path.as_str(), head.data_epoch),
            (Version(3), "snapshot/x.json", 1)
        );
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
