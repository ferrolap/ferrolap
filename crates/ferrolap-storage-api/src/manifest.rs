use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use ferrolap_common::{ColumnId, TableId, TxnId};

use crate::Version;

/// Unique identifier for a data file.
pub type FileId = Uuid;

/// Generate a new UUIDv7 file identifier.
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
    /// JSON format version for the table head.
    pub format_version: u32,
    /// Current snapshot version.
    pub version: Version,
    /// Object path of the current snapshot.
    pub snapshot_path: String,
    /// Data epoch advanced by operations such as truncate.
    pub data_epoch: u64,
}

impl TableHead {
    /// Construct a table head in the current format.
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

/// Versioned description of a table's state at one point in history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// JSON format version for this snapshot.
    pub format_version: u32,
    /// Unique identifier for the snapshot.
    pub snapshot_id: Uuid,
    /// Table described by this snapshot.
    pub table_id: TableId,
    /// Version of this snapshot within the table.
    pub version: Version,
    /// Version of the parent snapshot, if any.
    pub parent_version: Option<Version>,
    /// Object path of the parent snapshot, if any.
    pub parent_path: Option<String>,
    /// Table schema version used by this snapshot.
    pub schema_version: u32,
    /// Snapshot creation time in Unix milliseconds.
    pub timestamp_ms: i64,
    /// Operation that produced the snapshot.
    pub operation: SnapshotOp,
    /// Manifests referenced by this snapshot.
    pub manifests: Vec<ManifestRef>,
    /// Aggregate statistics for the snapshot.
    pub summary: TableSummary,
    /// Extensible snapshot properties.
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
}

/// Operation recorded in a snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotOp {
    /// Initial empty snapshot created for a new table.
    Create,
    /// Append data to the table.
    Append {
        /// Transaction that appended the data.
        txn: TxnId,
    },
    /// Replace existing data as part of a write or maintenance operation.
    Replace {
        /// Reason for replacing data.
        reason: String,
        /// Transaction that replaced the data.
        txn: TxnId,
    },
    /// Clear all table data.
    Truncate,
}

/// One snapshot lists manifests of every kind. The default stays `ColumnSegment`
/// so older JSON without the field still reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestKind {
    /// Column-oriented data segments.
    #[default]
    ColumnSegment,
    /// Row-oriented data segments.
    RowSegment,
    /// Primary-key index segments.
    PkIndex,
}

/// Reference to a manifest and its aggregate statistics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestRef {
    /// Object path of the manifest.
    pub path: String,
    /// Type of files described by the manifest.
    #[serde(default)]
    pub kind: ManifestKind,
    /// First snapshot version to reference this manifest.
    pub added_in_version: Version,
    /// Number of files described.
    pub num_files: u32,
    /// Number of rows across the files.
    pub num_rows: u64,
    /// Total size of the files in bytes.
    pub bytes: u64,
    /// Buckets represented by the manifest.
    pub buckets: Vec<u32>,
    /// Per-column ranges used for pruning.
    pub column_ranges: Vec<ColumnRange>,
    /// Per-column statistics for this manifest.
    pub columns: Vec<ColumnStats>,
}

/// Minimum and maximum values for a column.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnRange {
    /// Identifier of the column.
    pub column_id: ColumnId,
    /// Minimum value, when available.
    pub min: Option<StatValue>,
    /// Maximum value, when available.
    pub max: Option<StatValue>,
}

/// A manifest file with its own encoding version, [`MANIFEST_FORMAT_VERSION`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// JSON format version for this manifest.
    pub format_version: u32,
    /// Unique identifier of the manifest.
    pub manifest_id: Uuid,
    /// Table described by this manifest.
    pub table_id: TableId,
    /// Table schema version used by the manifest.
    pub schema_version: u32,
    /// Type of files described by this manifest.
    #[serde(default)]
    pub kind: ManifestKind,
    /// Operation that created the manifest.
    pub created_by: ManifestOrigin,
    /// File metadata entries in this manifest.
    pub files: Vec<DataFileEntry>,
}

/// Operation that produced a manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ManifestOrigin {
    /// Table commit.
    Commit {
        /// Transaction that created the manifest.
        txn: TxnId,
    },
    /// Data compaction.
    Compaction,
    /// Manifest consolidation.
    ManifestMerge,
    /// Row-store compaction.
    RowCompaction,
}

/// Identifies the encoding of a segment referenced by a manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SegmentFormatId {
    /// Parquet version-zero segment.
    ParquetV0,
    /// Native version-one segment.
    NativeV1,
    /// Row-store version-zero segment.
    RowSegmentV0,
    /// Version-zero primary-key index.
    PkIndexV0,
    /// Arrow IPC stream used by the in-memory Duplicate engine.
    MemIpc,
    /// Key-to-row delta used by the in-memory point-lookup test double.
    MemPkIndex,
}

/// Metadata for an immutable data file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataFileEntry {
    /// Object path of the data file.
    pub path: String,
    /// Format used to encode the file.
    pub format: SegmentFormatId,
    /// Bucket containing the file.
    pub bucket_id: u32,
    /// Version of the bucket hash function (`ferrolap_types::BUCKET_SCHEME_V1`)
    /// that produced `bucket_id`. Recorded per file because re-bucketing lets
    /// old and new files coexist in one partition.
    ///
    /// Required field: no `Option`, no `serde(default)`. Phase 0 writes
    /// `BUCKET_SCHEME_V1`. (Architect decision 2026-11-20, M1 plan item 2.)
    pub bucket_scheme_version: u32,
    /// Partition identifier, if the file belongs to a partition.
    pub partition_id: Option<u64>,
    /// Number of rows in the file.
    pub num_rows: u64,
    /// Size of the file in bytes.
    pub file_size: u64,
    /// Size of the file footer in bytes.
    pub footer_size: u32,
    /// Creation time in Unix milliseconds.
    pub created_ms: i64,
    /// File-level column statistics.
    pub columns: Vec<ColumnStats>,
    /// Columns in the file's sort key, in order.
    pub sort_key: Vec<ColumnId>,
    /// Reference to the file's deletion vector, if present.
    #[serde(default)]
    pub deletion_vector: Option<DeletionVectorRef>,
}

/// Reference to an external deletion vector.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletionVectorRef {
    /// Object path of the deletion vector.
    pub path: String,
}

/// Statistics for a column of a file, manifest, or snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnStats {
    /// Identifier of the column.
    pub column_id: ColumnId,
    /// Minimum value, when available.
    pub min: Option<StatValue>,
    /// Maximum value, when available.
    pub max: Option<StatValue>,
    /// Number of NULL values.
    pub null_count: u64,
    /// Uncompressed size in bytes.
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

/// 列统计与扫描谓词中的标量。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StatValue {
    /// SQL NULL.
    Null,
    /// 布尔值。
    Bool(bool),
    /// 有符号 64 位整数。
    Int64(i64),
    /// 以文本表示的十进制值。
    Decimal(String),
    /// UTF-8 字符串。
    Utf8(String),
    /// 二进制值；JSON 为规范 RFC 4648 §4 base64（标准字母表，必须补齐 padding）。
    /// 空字节编码为 `""`。
    Bytes(#[serde(with = "binary_stat")] Vec<u8>),
    /// IEEE-754 binary64 的位型（`to_bits()`）。JSON 为 16 位小写十六进制字符串，
    /// 不加 `0x`；这是 u64 的十六进制，不是小端字节序。不得写入 NaN 位型。
    F64(#[serde(with = "f64_stat")] u64),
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

mod f64_stat {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    /// 指数全 1 且尾数非 0，即为 NaN 位型。
    pub(super) fn is_nan_bits(bits: u64) -> bool {
        let exp = (bits >> 52) & 0x7ff;
        let frac = bits & 0x000f_ffff_ffff_ffff;
        exp == 0x7ff && frac != 0
    }

    /// 只接受恰好 16 位小写十六进制、且不是 NaN 位型的编码。
    pub(super) fn parse_hex(encoded: &str) -> Result<u64, &'static str> {
        if encoded.len() != 16
            || !encoded
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(
                "StatValue::F64 must be a 16-digit lowercase hex string without a 0x prefix",
            );
        }
        let bits = u64::from_str_radix(encoded, 16).map_err(
            |_| "StatValue::F64 must be a 16-digit lowercase hex string without a 0x prefix",
        )?;
        if is_nan_bits(bits) {
            return Err("StatValue::F64 must not be a NaN bit pattern");
        }
        Ok(bits)
    }

    pub(super) fn serialize<S: Serializer>(bits: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        if is_nan_bits(*bits) {
            return Err(serde::ser::Error::custom(
                "StatValue::F64 must not be a NaN bit pattern",
            ));
        }
        serializer.serialize_str(&format!("{bits:016x}"))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        parse_hex(&encoded).map_err(D::Error::custom)
    }
}

/// Aggregate statistics for a table snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSummary {
    /// Number of rows.
    pub num_rows: u64,
    /// Total data size in bytes.
    pub bytes: u64,
    /// Number of data files.
    pub num_files: u32,
    /// Number of referenced manifests.
    pub num_manifests: u32,
    /// Statistics aggregated by column.
    pub columns: Vec<ColumnStats>,
}

/// Snapshot parsed at statement bind time.
///
/// `snapshot_path` and `data_epoch` are copied from [`TableHead`]. Identity for
/// point lookup is `snapshot_path`, not the snapshot file's generated id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSnapshot {
    /// Object path of the snapshot.
    pub snapshot_path: String,
    /// Data epoch of the table head used to resolve the snapshot.
    pub data_epoch: u64,
    /// Decoded snapshot.
    pub snapshot: Snapshot,
    /// Decoded manifests referenced by the snapshot.
    pub manifests: Vec<Manifest>,
}

/// Statement-scoped snapshots, one per table. Session code fills this before
/// planning and does not rebind a reader to a different entry.
#[derive(Clone, Debug, Default)]
pub struct SnapshotSet {
    /// Snapshots bound by table identifier for this read view.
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

    fn f64_json(bits: u64) -> String {
        format!(r#"{{"F64":"{bits:016x}"}}"#)
    }

    #[test]
    fn f64_json_uses_16_digit_lowercase_hex_not_endian_bytes() {
        let cases = [
            (1.0f64, "3ff0000000000000"),
            (0.0f64, "0000000000000000"),
            (-0.0f64, "8000000000000000"),
            (f64::INFINITY, "7ff0000000000000"),
            (f64::NEG_INFINITY, "fff0000000000000"),
        ];
        for (value, hex) in cases {
            let encoded = serde_json::to_string(&StatValue::F64(value.to_bits())).unwrap();
            assert_eq!(encoded, format!(r#"{{"F64":"{hex}"}}"#));
            let decoded: StatValue = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, StatValue::F64(value.to_bits()));
        }
        // 1.0 不是 C1 那种小端字节序（000000000000f03f）。
        assert_ne!(
            serde_json::to_string(&StatValue::F64(1.0f64.to_bits())).unwrap(),
            r#"{"F64":"000000000000f03f"}"#
        );
        // Eq 按位型：-0.0 与 +0.0 不相等。
        assert_ne!(
            StatValue::F64(0.0f64.to_bits()),
            StatValue::F64((-0.0f64).to_bits())
        );
    }

    #[test]
    fn f64_json_rejects_illegal_encodings() {
        let illegal = [
            r#"{"F64":1.0}"#,
            r#"{"F64":0}"#,
            r#"{"F64":"3FF0000000000000"}"#,
            r#"{"F64":"3ff000000000000"}"#,
            r#"{"F64":"3ff00000000000000"}"#,
            r#"{"F64":"Infinity"}"#,
            r#"{"F64":"NaN"}"#,
            r#"{"F64":"0x3ff0000000000000"}"#,
            r#"{"F64":"3ff0000000000000 "}"#,
            r#"{"F64":""}"#,
        ];
        for json in illegal {
            assert!(
                serde_json::from_str::<StatValue>(json).is_err(),
                "should reject {json}"
            );
        }
    }

    #[test]
    fn f64_json_rejects_nan_bits_and_does_not_downgrade_to_none() {
        // 规范 NaN、payload 非 0 的 qNaN/sNaN、以及符号位为 1 的 NaN。
        for bits in [
            0x7ff8_0000_0000_0000u64,
            0x7ff0_0000_0000_0001,
            0x7fff_ffff_ffff_ffff,
            0xfff8_0000_0000_0000,
        ] {
            let json = f64_json(bits);
            assert!(
                serde_json::from_str::<StatValue>(&json).is_err(),
                "should reject NaN bits {bits:#x}"
            );
            assert!(serde_json::to_string(&StatValue::F64(bits)).is_err());
        }
    }

    #[test]
    fn pre_f64_enum_rejects_f64_variant_instead_of_dropping_it() {
        // 模拟本变更之前的 StatValue（不含 F64）：遇到 {"F64":...} 必须失败。
        // 变体载荷只用于还原旧 schema，本测试不读取字段。
        #[derive(Deserialize)]
        #[allow(dead_code)]
        enum PreF64StatValue {
            Null,
            Bool(bool),
            Int64(i64),
            Decimal(String),
            Utf8(String),
            Bytes(String),
        }
        let json = r#"{"F64":"3ff0000000000000"}"#;
        assert!(serde_json::from_str::<PreF64StatValue>(json).is_err());
        let current: StatValue = serde_json::from_str(json).unwrap();
        assert_eq!(current, StatValue::F64(1.0f64.to_bits()));
        // 未知变体同样不得被当前读者当成 null / 缺省字段忽略。
        assert!(serde_json::from_str::<StatValue>(r#"{"F32":"3ff0000000000000"}"#).is_err());
    }
}
