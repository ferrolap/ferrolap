use serde::{Deserialize, Serialize, de::DeserializeOwned};

use ferrolap_common::{ColumnId, DbId, Error, Result, TableId};
use ferrolap_types::LogicalType;

use crate::{BucketScheme, ColumnMeta, KeysType, Orientation, PartitionScheme, TableMeta};

const FORMAT_VERSION: u32 = 1;

/// Lifecycle state of a catalog database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseState {
    /// Accepts table creation.
    Normal,
    /// A database drop is in progress.
    Dropping,
}

/// Database metadata stored under the database ID key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseMeta {
    /// Catalog record encoding version.
    pub format_version: u32,
    /// Database ID.
    pub id: DbId,
    /// Original database name.
    pub name: String,
    /// Database lifecycle state.
    pub state: DatabaseState,
    /// Increments with each table created in this database.
    pub table_epoch: u64,
}

impl DatabaseMeta {
    /// Constructs metadata for a new database in the Normal state.
    pub fn new(id: DbId, name: impl Into<String>) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            id,
            name: name.into(),
            state: DatabaseState::Normal,
            table_epoch: 0,
        }
    }
}

/// Marker reserving an orphaned table or database prefix for GC.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrphanTombstone {
    /// Catalog record encoding version.
    pub format_version: u32,
    /// Time the marker was created, in Unix milliseconds.
    pub tombstoned_ms: u64,
    /// Object prefix relative to the storage root.
    pub storage_prefix: String,
}

impl OrphanTombstone {
    /// Constructs a marker for the given object prefix and timestamp.
    pub fn new(tombstoned_ms: u64, storage_prefix: impl Into<String>) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            tombstoned_ms,
            storage_prefix: storage_prefix.into(),
        }
    }
}

/// Decision A value for the database name index.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DatabaseNameIndex {
    /// Catalog record encoding version.
    format_version: u32,
    /// ID resolved by this name.
    db_id: DbId,
}

/// Decision A value for the table name index.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableNameIndex {
    /// Catalog record encoding version.
    format_version: u32,
    /// ID resolved by this name.
    table_id: TableId,
}

/// Decision A value for the table drop marker.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableDropMarker {
    /// Catalog record encoding version.
    pub format_version: u32,
    /// Database that owned the table.
    pub db_id: DbId,
    /// Drop time in Unix milliseconds.
    pub dropped_ms: u64,
    /// Actual object prefix relative to the storage root, including its trailing slash.
    pub storage_prefix: String,
}

impl TableDropMarker {
    /// Constructs a marker for the given object prefix and Unix timestamp in milliseconds.
    pub fn new(db_id: DbId, dropped_ms: u64, storage_prefix: impl Into<String>) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            db_id,
            dropped_ms,
            storage_prefix: storage_prefix.into(),
        }
    }
}

/// Validates a table root of the form `db_<u64>/tbl_<u64>/`.
///
/// Both IDs must contain only ASCII decimal digits. An invalid prefix returns
/// `Internal`.
pub fn validate_storage_prefix(prefix: &str) -> Result<()> {
    storage_prefix_table_id(prefix).map(|_| ())
}

pub(crate) fn storage_prefix_table_id(prefix: &str) -> Result<TableId> {
    fn parse_id(component: &str, label: &str) -> Option<u64> {
        let digits = component.strip_prefix(label)?;
        if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        digits.parse().ok()
    }

    let invalid = || Error::internal("invalid table storage prefix");
    let path = prefix.strip_suffix('/').ok_or_else(invalid)?;
    let (db, table) = path.split_once('/').ok_or_else(invalid)?;
    parse_id(db, "db_").ok_or_else(invalid)?;
    parse_id(table, "tbl_").map(TableId).ok_or_else(invalid)
}

/// Encodes the database name record as compact decision A JSON.
pub(crate) fn encode_database_name(db_id: DbId) -> Result<Vec<u8>> {
    encode(&DatabaseNameIndex {
        format_version: FORMAT_VERSION,
        db_id,
    })
}

/// Decodes the database name record and returns its ID.
pub(crate) fn decode_database_name(bytes: &[u8]) -> Result<DbId> {
    let record: DatabaseNameIndex = decode(bytes)?;
    check_version(record.format_version)?;
    Ok(record.db_id)
}

/// Encodes the table name record as compact decision A JSON.
pub(crate) fn encode_table_name(table_id: TableId) -> Result<Vec<u8>> {
    encode(&TableNameIndex {
        format_version: FORMAT_VERSION,
        table_id,
    })
}

/// Decodes the table name record and returns its ID.
pub(crate) fn decode_table_name(bytes: &[u8]) -> Result<TableId> {
    let record: TableNameIndex = decode(bytes)?;
    check_version(record.format_version)?;
    Ok(record.table_id)
}

/// Encodes the table drop record as compact decision A JSON.
pub fn encode_table_drop(marker: &TableDropMarker) -> Result<Vec<u8>> {
    check_version(marker.format_version)?;
    validate_storage_prefix(&marker.storage_prefix)?;
    encode(marker)
}

/// Decodes a table drop marker, rejecting malformed records and unsupported versions.
pub fn decode_table_drop(bytes: &[u8]) -> Result<TableDropMarker> {
    let record: TableDropMarker = decode(bytes)?;
    check_version(record.format_version)?;
    validate_storage_prefix(&record.storage_prefix)?;
    Ok(record)
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "KeysType", rename_all = "SCREAMING_SNAKE_CASE")]
#[expect(
    clippy::enum_variant_names,
    reason = "Serde remote mirrors KeysType variants"
)]
enum KeysTypeWire {
    DupKeys,
    UniqueKeys,
    PrimaryKeys,
    AggregateKeys,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "Orientation", rename_all = "snake_case")]
enum OrientationWire {
    Column,
    Row,
    Hybrid,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "LogicalType", rename_all = "snake_case", deny_unknown_fields)]
enum LogicalTypeWire {
    Boolean,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Float32,
    Float64,
    Decimal { precision: u8, scale: i8 },
    Date,
    Datetime,
    Char { chars: u32 },
    Varchar { chars: u32 },
    String,
    Varbinary,
    Json,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ColumnWire {
    id: ColumnId,
    name: String,
    #[serde(with = "LogicalTypeWire")]
    logical_type: LogicalType,
    nullable: bool,
    #[serde(default)]
    comment: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableWire {
    format_version: u32,
    id: TableId,
    db_id: DbId,
    name: String,
    #[serde(with = "KeysTypeWire")]
    keys_type: KeysType,
    primary_key: Vec<ColumnId>,
    #[serde(with = "OrientationWire")]
    orientation: Orientation,
    clustering_key: Vec<ColumnId>,
    #[serde(default)]
    partition_scheme: PartitionScheme,
    #[serde(default)]
    bucket_scheme: BucketScheme,
    #[serde(default = "bucket_scheme_v1")]
    bucket_scheme_version: u32,
    columns: Vec<ColumnWire>,
    schema_version: u32,
}

fn bucket_scheme_v1() -> u32 {
    ferrolap_types::BUCKET_SCHEME_V1
}

pub(crate) fn encode_database_drop(dropped_ms: u64) -> Result<Vec<u8>> {
    #[derive(Serialize)]
    struct DatabaseDrop {
        format_version: u32,
        dropped_ms: u64,
    }

    encode(&DatabaseDrop {
        format_version: FORMAT_VERSION,
        dropped_ms,
    })
}

/// Encodes a database record as compact decision A JSON.
pub fn encode_database_meta(meta: &DatabaseMeta) -> Result<Vec<u8>> {
    check_version(meta.format_version)?;
    encode(meta)
}

/// Decodes a database record, rejecting malformed records and unsupported versions.
pub fn decode_database_meta(bytes: &[u8]) -> Result<DatabaseMeta> {
    let meta: DatabaseMeta = decode(bytes)?;
    check_version(meta.format_version)?;
    Ok(meta)
}

/// Encodes table metadata as compact decision A JSON.
pub fn encode_table_meta(meta: &TableMeta) -> Result<Vec<u8>> {
    encode(&TableWire {
        format_version: FORMAT_VERSION,
        id: meta.id,
        db_id: meta.db_id,
        name: meta.name.clone(),
        keys_type: meta.keys_type,
        primary_key: meta.primary_key.clone(),
        orientation: meta.orientation,
        clustering_key: meta.clustering_key.clone(),
        partition_scheme: meta.partition_scheme,
        bucket_scheme: meta.bucket_scheme.clone(),
        bucket_scheme_version: meta.bucket_scheme_version,
        columns: meta
            .columns
            .iter()
            .map(|column| ColumnWire {
                id: column.id,
                name: column.name.clone(),
                logical_type: column.logical_type.clone(),
                nullable: column.nullable,
                comment: column.comment.clone(),
            })
            .collect(),
        schema_version: meta.schema_version,
    })
}

/// Decodes a table record, rejecting malformed records and unsupported versions.
pub fn decode_table_meta(bytes: &[u8]) -> Result<TableMeta> {
    let wire: TableWire = decode(bytes)?;
    check_version(wire.format_version)?;
    Ok(TableMeta {
        id: wire.id,
        db_id: wire.db_id,
        name: wire.name,
        schema_version: wire.schema_version,
        keys_type: wire.keys_type,
        primary_key: wire.primary_key,
        orientation: wire.orientation,
        clustering_key: wire.clustering_key,
        partition_scheme: wire.partition_scheme,
        bucket_scheme: wire.bucket_scheme,
        bucket_scheme_version: wire.bucket_scheme_version,
        columns: wire
            .columns
            .into_iter()
            .map(|column| ColumnMeta {
                id: column.id,
                name: column.name,
                logical_type: column.logical_type,
                nullable: column.nullable,
                comment: column.comment,
            })
            .collect(),
    })
}

/// Historical schema stored at `c/sch/{table_id}/{schema_version}`.
///
/// Preserves column identity, name, type, nullability, and order for Compaction
/// and ColumnId allocation after ALTER TABLE ADD/DROP COLUMN.
#[derive(Clone, Debug, PartialEq)]
pub struct SchemaHistory {
    /// Columns in schema order at that version.
    pub columns: Vec<crate::ColumnMeta>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaHistoryWire {
    format_version: u32,
    columns: Vec<ColumnWire>,
}

/// Encodes a historical schema record.
pub fn encode_schema_history(history: &SchemaHistory) -> Result<Vec<u8>> {
    encode(&SchemaHistoryWire {
        format_version: FORMAT_VERSION,
        columns: history
            .columns
            .iter()
            .map(|column| ColumnWire {
                id: column.id,
                name: column.name.clone(),
                logical_type: column.logical_type.clone(),
                nullable: column.nullable,
                comment: column.comment.clone(),
            })
            .collect(),
    })
}

/// Decodes a historical schema record.
pub fn decode_schema_history(bytes: &[u8]) -> Result<SchemaHistory> {
    let wire: SchemaHistoryWire = decode(bytes)?;
    check_version(wire.format_version)?;
    Ok(SchemaHistory {
        columns: wire
            .columns
            .into_iter()
            .map(|column| crate::ColumnMeta {
                id: column.id,
                name: column.name,
                logical_type: column.logical_type,
                nullable: column.nullable,
                comment: column.comment,
            })
            .collect(),
    })
}

/// Encodes an orphan tombstone as compact decision A JSON.
pub fn encode_orphan_tombstone(tombstone: &OrphanTombstone) -> Result<Vec<u8>> {
    check_version(tombstone.format_version)?;
    encode(tombstone)
}

/// Decodes an orphan tombstone, rejecting malformed records and unsupported versions.
pub fn decode_orphan_tombstone(bytes: &[u8]) -> Result<OrphanTombstone> {
    let tombstone: OrphanTombstone = decode(bytes)?;
    check_version(tombstone.format_version)?;
    Ok(tombstone)
}

fn check_version(version: u32) -> Result<()> {
    if version != FORMAT_VERSION {
        return Err(Error::internal(format!(
            "unsupported catalog format_version {version}"
        )));
    }
    Ok(())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value)
        .map_err(|err| Error::internal(format!("encode catalog record: {err}")))
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(Error::internal("catalog record must be a JSON object"));
    }
    serde_json::from_slice(bytes)
        .map_err(|err| Error::internal(format!("decode catalog record: {err}")))
}

/// Encodes an external catalog record as compact JSON.
pub fn encode_external_catalog_meta(meta: &crate::ExternalCatalogMeta) -> Result<Vec<u8>> {
    check_version(meta.format_version)?;
    encode(meta)
}

/// Decodes an external catalog record.
pub fn decode_external_catalog_meta(bytes: &[u8]) -> Result<crate::ExternalCatalogMeta> {
    let meta: crate::ExternalCatalogMeta = decode(bytes)?;
    check_version(meta.format_version)?;
    Ok(meta)
}

/// Encodes the external catalog name index value.
pub fn encode_external_catalog_name(id: ferrolap_common::ExternalCatalogId) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct Wire {
        format_version: u32,
        id: ferrolap_common::ExternalCatalogId,
    }
    encode(&Wire {
        format_version: FORMAT_VERSION,
        id,
    })
}

/// Decodes the external catalog name index value.
pub fn decode_external_catalog_name(bytes: &[u8]) -> Result<ferrolap_common::ExternalCatalogId> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Wire {
        format_version: u32,
        id: ferrolap_common::ExternalCatalogId,
    }
    let wire: Wire = decode(bytes)?;
    check_version(wire.format_version)?;
    Ok(wire.id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_common::ErrorKind;

    fn assert_record<T: std::fmt::Debug + PartialEq>(
        record: T,
        golden: &str,
        encode: fn(&T) -> Result<Vec<u8>>,
        decode: fn(&[u8]) -> Result<T>,
    ) {
        let bytes = encode(&record).unwrap();
        assert_eq!(bytes, golden.as_bytes());
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, record);
        assert_eq!(encode(&decoded).unwrap(), bytes);

        for (from, to) in [
            (r#""format_version":1"#, r#""format_version":2"#),
            (r#""format_version":1,"#, ""),
            (r#""format_version":1"#, r#""format_version":1,"extra":0"#),
            (
                r#""format_version":1"#,
                r#""format_version":1,"format_version":1"#,
            ),
            (r#""format_version":1"#, r#""format_version":null"#),
        ] {
            let bad = golden.replacen(from, to, 1);
            assert_eq!(
                decode(bad.as_bytes()).unwrap_err().kind(),
                &ErrorKind::Internal
            );
        }
    }

    #[test]
    fn name_indexes_decision_a() {
        assert_record(
            DbId(2),
            r#"{"format_version":1,"db_id":2}"#,
            |id| encode_database_name(*id),
            decode_database_name,
        );
        assert_record(
            TableId(7),
            r#"{"format_version":1,"table_id":7}"#,
            |id| encode_table_name(*id),
            decode_table_name,
        );
        let bare_id = 7_u64.to_be_bytes();
        assert_eq!(
            decode_database_name(&bare_id).unwrap_err().kind(),
            &ErrorKind::Internal
        );
        assert_eq!(
            decode_table_name(&bare_id).unwrap_err().kind(),
            &ErrorKind::Internal
        );
    }

    #[test]
    fn table_drop_marker_decision_a() {
        assert_record(
            TableDropMarker::new(DbId(2), 123, "db_2/tbl_7/"),
            r#"{"format_version":1,"db_id":2,"dropped_ms":123,"storage_prefix":"db_2/tbl_7/"}"#,
            encode_table_drop,
            decode_table_drop,
        );
    }

    #[test]
    fn table_drop_marker_rejects_missing_or_invalid_prefix() {
        for json in [
            r#"{"format_version":1,"db_id":2,"dropped_ms":123}"#,
            r#"{"format_version":1,"db_id":2,"dropped_ms":123,"storage_prefix":"../"}"#,
        ] {
            assert_eq!(
                decode_table_drop(json.as_bytes()).unwrap_err().kind(),
                &ErrorKind::Internal
            );
        }
        assert_eq!(
            encode_table_drop(&TableDropMarker::new(DbId(2), 123, ""))
                .unwrap_err()
                .kind(),
            &ErrorKind::Internal
        );
    }

    #[test]
    fn database_meta_decision_a() {
        let mut db = DatabaseMeta::new(DbId(2), "库");
        assert_record(
            db.clone(),
            r#"{"format_version":1,"id":2,"name":"库","state":"normal","table_epoch":0}"#,
            encode_database_meta,
            decode_database_meta,
        );
        assert_eq!(
            decode_database_meta(br#"{"format_version":1,"id":2,"name":"db","state":"normal"}"#)
                .unwrap_err()
                .kind(),
            &ErrorKind::Internal
        );
        db.state = DatabaseState::Dropping;
        db.table_epoch = 3;
        assert_record(
            db,
            r#"{"format_version":1,"id":2,"name":"库","state":"dropping","table_epoch":3}"#,
            encode_database_meta,
            decode_database_meta,
        );
    }

    #[test]
    fn orphan_tombstone_decision_a() {
        assert_record(
            OrphanTombstone::new(123, "db_2/tbl_7"),
            r#"{"format_version":1,"tombstoned_ms":123,"storage_prefix":"db_2/tbl_7"}"#,
            encode_orphan_tombstone,
            decode_orphan_tombstone,
        );
    }

    #[test]
    fn table_meta_decision_a() {
        let mut table = TableMeta::primary_key_row(
            TableId(7),
            DbId(2),
            "表",
            vec![ColumnId(4)],
            vec![ColumnMeta {
                id: ColumnId(4),
                name: "n".into(),
                logical_type: LogicalType::Decimal {
                    precision: 19,
                    scale: -2,
                },
                nullable: false,
                comment: Some("精度".into()),
            }],
        );
        table.clustering_key = vec![ColumnId(4)];
        table.schema_version = 3;
        table.bucket_scheme = BucketScheme::Hash {
            columns: vec![ColumnId(4)],
            buckets: 7,
        };
        let golden = concat!(
            r#"{"format_version":1,"id":7,"db_id":2,"name":"表","#,
            r#""keys_type":"PRIMARY_KEYS","primary_key":[4],"orientation":"row","clustering_key":[4],"#,
            r#""partition_scheme":"default","bucket_scheme":{"hash":{"columns":[4],"buckets":7}},"bucket_scheme_version":1,"#,
            r#""columns":[{"id":4,"name":"n","logical_type":{"decimal":{"precision":19,"scale":-2}},"nullable":false,"comment":"精度"}],"#,
            r#""schema_version":3}"#,
        );
        assert_record(table, golden, encode_table_meta, decode_table_meta);
        for (from, to) in [
            (r#""scale":-2"#, r#""scale":-2,"extra":0"#),
            (r#""nullable":false"#, r#""nullable":false,"extra":0"#),
            (r#""db_id":2,"#, ""),
        ] {
            let bad = golden.replace(from, to);
            assert_eq!(
                decode_table_meta(bad.as_bytes()).unwrap_err().kind(),
                &ErrorKind::Internal
            );
        }
    }

    #[test]
    fn table_meta_defaults_for_earlier_records() {
        let prior = concat!(
            r#"{"format_version":1,"id":7,"db_id":2,"name":"t","#,
            r#""keys_type":"DUP_KEYS","primary_key":[],"orientation":"column","clustering_key":[],"#,
            r#""columns":[{"id":1,"name":"n","logical_type":"int","nullable":true}],"schema_version":0}"#,
        );
        let table = decode_table_meta(prior.as_bytes()).unwrap();
        assert_eq!(table.partition_scheme, PartitionScheme::Default);
        assert_eq!(table.bucket_scheme, BucketScheme::default());
        assert_eq!(
            table.bucket_scheme_version,
            ferrolap_types::BUCKET_SCHEME_V1
        );
        assert_eq!(table.columns[0].comment, None);
        let encoded = encode_table_meta(&table).unwrap();
        assert_eq!(decode_table_meta(&encoded).unwrap(), table);
    }

    #[test]
    fn logical_type_wire_names_and_parameters() {
        #[derive(Serialize, Deserialize)]
        struct TypeExample(#[serde(with = "LogicalTypeWire")] LogicalType);

        use LogicalType::*;
        for (ty, json) in [
            (Boolean, r#""boolean""#),
            (TinyInt, r#""tiny_int""#),
            (SmallInt, r#""small_int""#),
            (Int, r#""int""#),
            (BigInt, r#""big_int""#),
            (Float32, r#""float32""#),
            (Float64, r#""float64""#),
            (
                Decimal {
                    precision: 20,
                    scale: -3,
                },
                r#"{"decimal":{"precision":20,"scale":-3}}"#,
            ),
            (Date, r#""date""#),
            (Datetime, r#""datetime""#),
            (Char { chars: 3 }, r#"{"char":{"chars":3}}"#),
            (Varchar { chars: 300 }, r#"{"varchar":{"chars":300}}"#),
            (String, r#""string""#),
            (Varbinary, r#""varbinary""#),
            (Json, r#""json""#),
        ] {
            assert_eq!(
                serde_json::to_string(&TypeExample(ty.clone())).unwrap(),
                json
            );
            assert_eq!(serde_json::from_str::<TypeExample>(json).unwrap().0, ty);
        }
    }
}
