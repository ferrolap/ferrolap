//! Iceberg v2 metadata.json parsing and Arrow schema mapping (M9-1A).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use ferrolap_common::{Error, Result};

use serde_json::Value;

/// Parsed Iceberg table metadata (v2 subset used by M9-1A).
#[derive(Clone, Debug)]
pub struct IcebergTableMetadata {
    /// Iceberg format version (must be 2).
    pub format_version: i32,
    /// Table UUID if present.
    pub table_uuid: Option<String>,
    /// Location prefix for data and metadata files.
    pub location: String,
    /// Current schema id.
    pub current_schema_id: i32,
    /// Schemas keyed by schema-id.
    pub schemas: BTreeMap<i32, IcebergSchema>,
    /// Default partition spec id.
    pub default_spec_id: i32,
    /// Partition specs keyed by spec-id.
    pub partition_specs: BTreeMap<i32, IcebergPartitionSpec>,
    /// Current snapshot id.
    pub current_snapshot_id: Option<i64>,
    /// Snapshots keyed by snapshot-id.
    pub snapshots: BTreeMap<i64, IcebergSnapshot>,
    /// Ordered snapshot-log entries (timestamp-ms + snapshot-id) for SYSTEM_TIME.
    pub snapshot_log: Vec<IcebergSnapshotLogEntry>,
    /// Optional named refs (branch / tag) keyed by ref name.
    pub refs: BTreeMap<String, IcebergRef>,
    /// 表属性 `schema.name-mapping.default` 的原始值（M9-4A）。只在读取不带
    /// field id 的文件时解析与校验；全部列带 field id 的文件完全忽略它。
    pub name_mapping_raw: Option<Value>,
}

/// Iceberg schema.
#[derive(Clone, Debug)]
pub struct IcebergSchema {
    /// Schema id.
    pub schema_id: i32,
    /// Top-level fields.
    pub fields: Vec<IcebergField>,
}

/// Iceberg nested field.
#[derive(Clone, Debug)]
pub struct IcebergField {
    /// Field id.
    pub id: i32,
    /// Field name.
    pub name: String,
    /// Whether the field is required.
    pub required: bool,
    /// Iceberg type JSON.
    pub field_type: Value,
    /// `initial-default`（M9-4A）：字段加入 schema 之前写入的记录在该列上的取值。
    /// 缺失或 JSON `null` 记为 `None`。
    pub initial_default: Option<Value>,
}

/// Iceberg snapshot summary used for scan planning.
#[derive(Clone, Debug)]
pub struct IcebergSnapshot {
    /// Snapshot id.
    pub snapshot_id: i64,
    /// Manifest list path.
    pub manifest_list: String,
    /// Optional schema id for this snapshot.
    pub schema_id: Option<i32>,
    /// Snapshot commit timestamp in milliseconds since Unix epoch, when present.
    pub timestamp_ms: Option<i64>,
    /// Parent snapshot id, when present.
    pub parent_snapshot_id: Option<i64>,
    /// Summary properties.
    pub summary: BTreeMap<String, String>,
}

/// One entry in Iceberg metadata snapshot-log (M9-3B).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergSnapshotLogEntry {
    /// Commit timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: i64,
    /// Snapshot id recorded at that timestamp.
    pub snapshot_id: i64,
}

/// A named Iceberg ref (refs.<name>), branch or tag (M9-3B read-only parse).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergRef {
    /// Snapshot id this ref points to.
    pub snapshot_id: i64,
    /// Optional ref type (branch / tag).
    pub ref_type: Option<String>,
}

/// One field in an Iceberg partition spec.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergPartitionField {
    /// Source schema field id.
    pub source_id: i32,
    /// Partition field id.
    pub field_id: i32,
    /// Partition column name.
    pub name: String,
    /// Transform name (identity, bucket[N], truncate[N], year, ...).
    pub transform: String,
}

/// Iceberg partition spec.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergPartitionSpec {
    /// Spec id.
    pub spec_id: i32,
    /// Partition fields.
    pub fields: Vec<IcebergPartitionField>,
}

fn required<'a>(obj: &'a Value, key: &str, what: &str) -> Result<&'a Value> {
    obj.get(key)
        .ok_or_else(|| Error::invalid_argument(format!("{what} missing {key}")))
}

fn required_i64(obj: &Value, key: &str, what: &str) -> Result<i64> {
    required(obj, key, what)?
        .as_i64()
        .ok_or_else(|| Error::invalid_argument(format!("{what} field {key} must be an integer")))
}

fn required_str<'a>(obj: &'a Value, key: &str, what: &str) -> Result<&'a str> {
    required(obj, key, what)?
        .as_str()
        .ok_or_else(|| Error::invalid_argument(format!("{what} field {key} must be a string")))
}

fn optional_str(obj: &Value, key: &str, what: &str) -> Result<Option<String>> {
    match obj.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_str()
            .map(|s| Some(s.to_owned()))
            .ok_or_else(|| Error::invalid_argument(format!("{what} field {key} must be a string"))),
    }
}

fn to_i32(value: i64, what: &str) -> Result<i32> {
    i32::try_from(value)
        .map_err(|_| Error::invalid_argument(format!("{what} value {value} is out of range")))
}

/// How an Iceberg scan picks its snapshot (M9-3B).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SnapshotSelector {
    /// Use current-snapshot-id.
    Current,
    /// Exact snapshot-id (VERSION AS OF).
    ById(i64),
    /// Latest snapshot-log entry with timestamp-ms <= this value.
    AsOfTimestampMs(i64),
}

/// Parse Iceberg metadata.json bytes.
pub fn parse_metadata_json(bytes: &[u8]) -> Result<IcebergTableMetadata> {
    let file = serde_json::from_slice::<Value>(bytes).map_err(|error| {
        Error::invalid_argument(format!("invalid Iceberg metadata.json: {error}"))
    })?;
    if !file.is_object() {
        return Err(Error::invalid_argument(
            "invalid Iceberg metadata.json: root must be an object",
        ));
    }
    let what = "Iceberg metadata";
    let format_version = to_i32(
        required_i64(&file, "format-version", what)?,
        "format-version",
    )?;
    if format_version != 2 {
        return Err(Error::unsupported(format!(
            "Iceberg format-version {format_version} is unsupported; only v2 is supported in M9-1A"
        )));
    }
    let table_uuid = optional_str(&file, "table-uuid", what)?;
    let location = required_str(&file, "location", what)?.to_owned();
    let current_schema_id = to_i32(
        required_i64(&file, "current-schema-id", what)?,
        "current-schema-id",
    )?;
    let schema_list = required(&file, "schemas", what)?
        .as_array()
        .ok_or_else(|| {
            Error::invalid_argument("Iceberg metadata field schemas must be an array")
        })?;
    let mut schemas = BTreeMap::new();
    for schema in schema_list {
        let schema_id = match schema.get("schema-id") {
            None | Some(Value::Null) => 0,
            Some(value) => to_i32(
                value.as_i64().ok_or_else(|| {
                    Error::invalid_argument("Iceberg schema field schema-id must be an integer")
                })?,
                "schema-id",
            )?,
        };
        let mut fields = Vec::new();
        if let Some(list) = schema.get("fields") {
            let list = list.as_array().ok_or_else(|| {
                Error::invalid_argument("Iceberg schema field fields must be an array")
            })?;
            for field in list {
                let id = to_i32(required_i64(field, "id", "Iceberg field")?, "field id")?;
                let name = required_str(field, "name", "Iceberg field")?.to_owned();
                let required_flag = match field.get("required") {
                    Some(Value::Bool(flag)) => *flag,
                    _ => {
                        return Err(Error::invalid_argument(
                            "Iceberg field required must be a boolean",
                        ));
                    }
                };
                let field_type = required(field, "type", "Iceberg field")?.clone();
                let initial_default = match field.get("initial-default") {
                    None | Some(Value::Null) => None,
                    Some(value) => Some(value.clone()),
                };
                fields.push(IcebergField {
                    id,
                    name,
                    required: required_flag,
                    field_type,
                    initial_default,
                });
            }
        }
        schemas.insert(schema_id, IcebergSchema { schema_id, fields });
    }
    if !schemas.contains_key(&current_schema_id) {
        return Err(Error::invalid_argument(format!(
            "Iceberg metadata current-schema-id {current_schema_id} is missing"
        )));
    }
    let mut snapshots = BTreeMap::new();
    if let Some(list) = file.get("snapshots") {
        let list = list.as_array().ok_or_else(|| {
            Error::invalid_argument("Iceberg metadata field snapshots must be an array")
        })?;
        for snapshot in list {
            let what = "Iceberg snapshot";
            let snapshot_id = required_i64(snapshot, "snapshot-id", what)?;
            let manifest_list = required_str(snapshot, "manifest-list", what)?.to_owned();
            let schema_id = match snapshot.get("schema-id") {
                None | Some(Value::Null) => None,
                Some(value) => Some(to_i32(
                    value.as_i64().ok_or_else(|| {
                        Error::invalid_argument(
                            "Iceberg snapshot field schema-id must be an integer",
                        )
                    })?,
                    "schema-id",
                )?),
            };
            let mut summary = BTreeMap::new();
            if let Some(Value::Object(map)) = snapshot.get("summary") {
                for (key, value) in map {
                    if let Some(text) = value.as_str() {
                        summary.insert(key.clone(), text.to_owned());
                    }
                }
            }
            let timestamp_ms = match snapshot.get("timestamp-ms") {
                None | Some(Value::Null) => None,
                Some(value) => Some(value.as_i64().ok_or_else(|| {
                    Error::invalid_argument(
                        "Iceberg snapshot field timestamp-ms must be an integer",
                    )
                })?),
            };
            let parent_snapshot_id = match snapshot.get("parent-snapshot-id") {
                None | Some(Value::Null) => None,
                Some(value) => Some(value.as_i64().ok_or_else(|| {
                    Error::invalid_argument(
                        "Iceberg snapshot field parent-snapshot-id must be an integer",
                    )
                })?),
            };
            snapshots.insert(
                snapshot_id,
                IcebergSnapshot {
                    snapshot_id,
                    manifest_list,
                    schema_id,
                    timestamp_ms,
                    parent_snapshot_id,
                    summary,
                },
            );
        }
    }
    let default_spec_id = match file.get("default-spec-id") {
        None | Some(Value::Null) => 0,
        Some(value) => to_i32(
            value.as_i64().ok_or_else(|| {
                Error::invalid_argument("Iceberg metadata field default-spec-id must be an integer")
            })?,
            "default-spec-id",
        )?,
    };
    let mut partition_specs = BTreeMap::new();
    if let Some(list) = file.get("partition-specs") {
        let list = list.as_array().ok_or_else(|| {
            Error::invalid_argument("Iceberg metadata field partition-specs must be an array")
        })?;
        for spec in list {
            let spec_id = match spec.get("spec-id") {
                None | Some(Value::Null) => 0,
                Some(value) => to_i32(
                    value.as_i64().ok_or_else(|| {
                        Error::invalid_argument(
                            "Iceberg partition-spec field spec-id must be an integer",
                        )
                    })?,
                    "spec-id",
                )?,
            };
            let mut fields = Vec::new();
            if let Some(field_list) = spec.get("fields") {
                let field_list = field_list.as_array().ok_or_else(|| {
                    Error::invalid_argument("Iceberg partition-spec field fields must be an array")
                })?;
                for field in field_list {
                    let source_id = to_i32(
                        required_i64(field, "source-id", "Iceberg partition field")?,
                        "source-id",
                    )?;
                    let field_id = to_i32(
                        required_i64(field, "field-id", "Iceberg partition field")?,
                        "field-id",
                    )?;
                    let name = required_str(field, "name", "Iceberg partition field")?.to_owned();
                    let transform =
                        required_str(field, "transform", "Iceberg partition field")?.to_owned();
                    fields.push(IcebergPartitionField {
                        source_id,
                        field_id,
                        name,
                        transform,
                    });
                }
            }
            partition_specs.insert(spec_id, IcebergPartitionSpec { spec_id, fields });
        }
    }
    if !partition_specs.contains_key(&default_spec_id) {
        // Unpartitioned tables omit partition-specs; synthesise an empty default.
        partition_specs
            .entry(default_spec_id)
            .or_insert_with(|| IcebergPartitionSpec {
                spec_id: default_spec_id,
                fields: Vec::new(),
            });
    }

    let current_snapshot_id = match file.get("current-snapshot-id") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_i64().ok_or_else(|| {
            Error::invalid_argument("Iceberg metadata field current-snapshot-id must be an integer")
        })?),
    };
    if let Some(current) = current_snapshot_id
        && current != -1
        && !snapshots.contains_key(&current)
    {
        return Err(Error::invalid_argument(format!(
            "Iceberg metadata current-snapshot-id {current} is missing"
        )));
    }
    let mut snapshot_log = Vec::new();
    if let Some(list) = file.get("snapshot-log") {
        let list = list.as_array().ok_or_else(|| {
            Error::invalid_argument("Iceberg metadata field snapshot-log must be an array")
        })?;
        for entry in list {
            let what = "Iceberg snapshot-log entry";
            let timestamp_ms = required_i64(entry, "timestamp-ms", what)?;
            let snapshot_id = required_i64(entry, "snapshot-id", what)?;
            snapshot_log.push(IcebergSnapshotLogEntry {
                timestamp_ms,
                snapshot_id,
            });
        }
    }

    let name_mapping_raw = file
        .get("properties")
        .and_then(Value::as_object)
        .and_then(|props| props.get("schema.name-mapping.default"))
        .cloned();

    let mut refs = BTreeMap::new();
    if let Some(Value::Object(map)) = file.get("refs") {
        for (name, value) in map {
            let what = "Iceberg ref";
            let snapshot_id = required_i64(value, "snapshot-id", what)?;
            let ref_type = optional_str(value, "type", what)?;
            refs.insert(
                name.clone(),
                IcebergRef {
                    snapshot_id,
                    ref_type,
                },
            );
        }
    }

    Ok(IcebergTableMetadata {
        format_version,
        table_uuid,
        location,
        current_schema_id,
        schemas,
        default_spec_id,
        partition_specs,
        current_snapshot_id: current_snapshot_id.filter(|&id| id != -1),
        snapshots,
        snapshot_log,
        refs,
        name_mapping_raw,
    })
}

/// 解析表属性 `schema.name-mapping.default`（Iceberg 名称映射 JSON 列表）。
///
/// 返回顶层名称 → field id。没有 `field-id` 的映射项（文件中存在但 schema 中不存在的列）
/// 不产生映射；嵌套 `fields` 只做格式校验，M9 不支持嵌套类型。
/// 解析并校验名称映射原始值，返回顶层名称 → field id。格式非法或同一名称映射到
/// 多个 field id 时返回 `InvalidArgument`。
pub fn parse_name_mapping(raw: &Value) -> Result<BTreeMap<String, i32>> {
    let raw = raw.as_str().ok_or_else(|| {
        Error::invalid_argument(
            "Iceberg table property schema.name-mapping.default must be a JSON string",
        )
    })?;
    let list: Value = serde_json::from_str(raw).map_err(|e| {
        Error::invalid_argument(format!(
            "invalid Iceberg table property schema.name-mapping.default: {e}"
        ))
    })?;
    let list = list.as_array().ok_or_else(|| {
        Error::invalid_argument(
            "Iceberg table property schema.name-mapping.default must be a JSON list",
        )
    })?;
    let mut map = BTreeMap::new();
    parse_mapped_fields(list, Some(&mut map))?;
    Ok(map)
}

fn parse_mapped_fields(list: &[Value], mut top: Option<&mut BTreeMap<String, i32>>) -> Result<()> {
    let mut seen_ids: Vec<i32> = Vec::new();
    let mut level_names: Vec<&str> = Vec::new();
    let bad = |why: &str| {
        Error::invalid_argument(format!(
            "invalid Iceberg table property schema.name-mapping.default: {why}"
        ))
    };
    for entry in list {
        let obj = entry
            .as_object()
            .ok_or_else(|| bad("each field mapping must be an object"))?;
        let names = obj
            .get("names")
            .and_then(Value::as_array)
            .ok_or_else(|| bad("field mapping names must be a list"))?;
        let field_id = match obj.get("field-id") {
            None | Some(Value::Null) => None,
            Some(v) => Some(to_i32(
                v.as_i64()
                    .ok_or_else(|| bad("field mapping field-id must be an integer"))?,
                "field-id",
            )?),
        };
        if let Some(id) = field_id {
            // 同一层级同一 id 出现在多个映射项中判为非法。
            if seen_ids.contains(&id) {
                return Err(bad("a field id appears in multiple field mappings"));
            }
            seen_ids.push(id);
        }
        for name in names {
            let name = name
                .as_str()
                .ok_or_else(|| bad("field mapping names must be strings"))?;
            // 同一层级名称必须唯一：同一名称出现多次（含省略 field-id 的映射项）即非法。
            if level_names.contains(&name) {
                return Err(bad("a name appears in multiple field mappings"));
            }
            level_names.push(name);
            if let (Some(id), Some(map)) = (field_id, top.as_deref_mut()) {
                map.insert(name.to_owned(), id);
            }
            // 省略 field-id 的映射项：其名称不映射到任何 id，匹配到的文件列丢弃。
        }
        if let Some(children) = obj.get("fields") {
            let children = children
                .as_array()
                .ok_or_else(|| bad("field mapping fields must be a list"))?;
            parse_mapped_fields(children, None)?;
        }
    }
    Ok(())
}

impl IcebergTableMetadata {
    /// Current schema.
    ///
    /// Returns an error instead of panicking if the metadata was built without
    /// the current schema (parsed metadata is always validated).
    pub fn current_schema(&self) -> Result<&IcebergSchema> {
        self.schemas.get(&self.current_schema_id).ok_or_else(|| {
            Error::invalid_argument(format!(
                "Iceberg metadata current-schema-id {} is missing",
                self.current_schema_id
            ))
        })
    }

    /// Current snapshot, if any.
    pub fn current_snapshot(&self) -> Option<&IcebergSnapshot> {
        self.current_snapshot_id
            .and_then(|id| self.snapshots.get(&id))
    }

    /// Select a snapshot by exact snapshot-id (VERSION AS OF).
    pub fn snapshot_as_of_version(&self, snapshot_id: i64) -> Result<&IcebergSnapshot> {
        self.snapshots.get(&snapshot_id).ok_or_else(|| {
            Error::invalid_argument(format!(
                "Iceberg snapshot-id {snapshot_id} not found in table metadata"
            ))
        })
    }

    /// Select a snapshot for FOR SYSTEM_TIME AS OF / TIMESTAMP AS OF.
    ///
    /// Picks the latest snapshot-log entry whose timestamp-ms <= ts, then
    /// resolves that snapshot-id. Missing log, no matching entry, or a dangling
    /// snapshot-id are hard errors (never silently fall back to current).
    pub fn snapshot_as_of_timestamp_ms(&self, ts: i64) -> Result<&IcebergSnapshot> {
        if self.snapshot_log.is_empty() {
            return Err(Error::invalid_argument(
                "Iceberg metadata has no snapshot-log; cannot select snapshot by timestamp",
            ));
        }
        let mut chosen: Option<&IcebergSnapshotLogEntry> = None;
        for entry in &self.snapshot_log {
            if entry.timestamp_ms <= ts {
                chosen = Some(match chosen {
                    Some(prev) if entry.timestamp_ms < prev.timestamp_ms => prev,
                    _ => entry,
                });
            }
        }
        let entry = chosen.ok_or_else(|| {
            Error::invalid_argument(format!(
                "no Iceberg snapshot-log entry with timestamp-ms <= {ts}"
            ))
        })?;
        self.snapshot_as_of_version(entry.snapshot_id)
    }

    /// Resolve a SnapshotSelector to a concrete snapshot.
    pub fn select_snapshot(&self, selector: SnapshotSelector) -> Result<&IcebergSnapshot> {
        match selector {
            SnapshotSelector::Current => self
                .current_snapshot()
                .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot")),
            SnapshotSelector::ById(id) => self.snapshot_as_of_version(id),
            SnapshotSelector::AsOfTimestampMs(ts) => self.snapshot_as_of_timestamp_ms(ts),
        }
    }

    /// Map the current schema to Arrow.
    pub fn arrow_schema(&self) -> Result<SchemaRef> {
        iceberg_schema_to_arrow(self.current_schema()?)
    }

    /// Default partition spec.
    pub fn default_partition_spec(&self) -> &IcebergPartitionSpec {
        self.partition_specs
            .get(&self.default_spec_id)
            .expect("default partition spec always present after parse")
    }

    /// Look up a field by Iceberg field id in the current schema.
    pub fn field_by_id(&self, field_id: i32) -> Option<&IcebergField> {
        self.current_schema()
            .ok()
            .and_then(|schema| schema.fields.iter().find(|f| f.id == field_id))
    }

    /// Map field id -> Iceberg type JSON for the current schema.
    pub fn field_types_by_id(&self) -> Result<BTreeMap<i32, Value>> {
        let schema = self.current_schema()?;
        Ok(schema
            .fields
            .iter()
            .map(|f| (f.id, f.field_type.clone()))
            .collect())
    }

    /// Map field id -> column name for the current schema.
    pub fn field_names_by_id(&self) -> Result<BTreeMap<i32, String>> {
        let schema = self.current_schema()?;
        Ok(schema
            .fields
            .iter()
            .map(|f| (f.id, f.name.clone()))
            .collect())
    }
}

/// Map an Iceberg schema to Arrow.
pub fn iceberg_schema_to_arrow(schema: &IcebergSchema) -> Result<SchemaRef> {
    let fields = schema
        .fields
        .iter()
        .map(|field| {
            let data_type = iceberg_type_to_arrow(&field.field_type)?;
            let mut metadata = HashMap::new();
            metadata.insert("PARQUET:field_id".to_owned(), field.id.to_string());
            Ok(Field::new(&field.name, data_type, !field.required).with_metadata(metadata))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn iceberg_type_to_arrow(value: &Value) -> Result<DataType> {
    match value {
        Value::String(name) => match name.as_str() {
            "boolean" => Ok(DataType::Boolean),
            "int" => Ok(DataType::Int32),
            "long" => Ok(DataType::Int64),
            "float" => Ok(DataType::Float32),
            "double" => Ok(DataType::Float64),
            "string" | "uuid" => Ok(DataType::Utf8),
            "binary" | "fixed" => Ok(DataType::Binary),
            "date" => Ok(DataType::Date32),
            "time" => Ok(DataType::Time64(TimeUnit::Microsecond)),
            "timestamp" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
            // timestamptz is stored as UTC; carry the UTC zone so comparisons
            // and casts keep the time zone semantics.
            "timestamptz" => Ok(DataType::Timestamp(
                TimeUnit::Microsecond,
                Some("UTC".into()),
            )),
            other => parse_iceberg_literal_type(other),
        },
        Value::Object(map) => {
            let type_name = map.get("type").and_then(Value::as_str).ok_or_else(|| {
                Error::invalid_argument("Iceberg complex type missing type field")
            })?;
            match type_name {
                "decimal" => {
                    let precision =
                        map.get("precision").and_then(Value::as_u64).unwrap_or(38) as u8;
                    let scale = map.get("scale").and_then(Value::as_i64).unwrap_or(0) as i8;
                    Ok(DataType::Decimal128(precision, scale))
                }
                "list" | "map" | "struct" => Err(Error::unsupported(format!(
                    "Iceberg nested type {type_name} is unsupported in M9-1A"
                ))),
                other => Err(Error::unsupported(format!(
                    "Iceberg type {other} is unsupported in M9-1A"
                ))),
            }
        }
        _ => Err(Error::invalid_argument(
            "Iceberg field type must be a string or object",
        )),
    }
}

/// Parse Iceberg v2 schema string forms: `decimal(P, S)` and `fixed[L]` (M9-9A).
///
/// `decimal(P, S)` allows optional ASCII spaces around the comma. Requires
/// `1 <= P <= 38` and `0 <= S <= P`. `fixed[L]` requires `L >= 1` and
/// `L <= i32::MAX`; bare `"fixed"` stays mapped to `Binary` by the caller.
fn parse_iceberg_literal_type(name: &str) -> Result<DataType> {
    if let Some(inner) = name
        .strip_prefix("decimal(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let (p_raw, s_raw) = inner.split_once(',').ok_or_else(|| {
            Error::invalid_argument(format!("invalid Iceberg decimal type '{name}'"))
        })?;
        let p_str = p_raw.trim_matches(' ');
        let s_str = s_raw.trim_matches(' ');
        if p_str.is_empty() || !p_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::invalid_argument(format!(
                "invalid Iceberg decimal precision in '{name}'"
            )));
        }
        if s_str.is_empty() || !s_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::invalid_argument(format!(
                "invalid Iceberg decimal scale in '{name}'"
            )));
        }
        let precision: u8 = p_str.parse().map_err(|_| {
            Error::invalid_argument(format!("invalid Iceberg decimal precision in '{name}'"))
        })?;
        let scale: i8 = s_str.parse().map_err(|_| {
            Error::invalid_argument(format!("invalid Iceberg decimal scale in '{name}'"))
        })?;
        if !(1..=38).contains(&precision) || scale < 0 || scale as u8 > precision {
            return Err(Error::invalid_argument(format!(
                "Iceberg decimal type '{name}' is out of range (require 1<=P<=38 and 0<=S<=P)"
            )));
        }
        return Ok(DataType::Decimal128(precision, scale));
    }
    if let Some(inner) = name
        .strip_prefix("fixed[")
        .and_then(|s| s.strip_suffix(']'))
    {
        let l_str = inner.trim_matches(' ');
        if l_str.is_empty() || !l_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::invalid_argument(format!(
                "invalid Iceberg fixed length in '{name}'"
            )));
        }
        let length: u64 = l_str.parse().map_err(|_| {
            Error::invalid_argument(format!("invalid Iceberg fixed length in '{name}'"))
        })?;
        if length == 0 || length > i32::MAX as u64 {
            return Err(Error::invalid_argument(format!(
                "Iceberg fixed type '{name}' has illegal length (require 1<=L<=i32::MAX)"
            )));
        }
        return Ok(DataType::FixedSizeBinary(length as i32));
    }
    Err(Error::unsupported(format!(
        "Iceberg primitive type {name} is unsupported in M9-1A"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_common::ErrorKind;

    #[test]
    fn m9_9a_parses_decimal_and_fixed_literal_types() {
        assert_eq!(
            iceberg_type_to_arrow(&Value::String("decimal(10, 2)".into())).unwrap(),
            DataType::Decimal128(10, 2)
        );
        assert_eq!(
            iceberg_type_to_arrow(&Value::String("decimal(10,2)".into())).unwrap(),
            DataType::Decimal128(10, 2)
        );
        assert_eq!(
            iceberg_type_to_arrow(&Value::String("fixed[16]".into())).unwrap(),
            DataType::FixedSizeBinary(16)
        );
        assert_eq!(
            iceberg_type_to_arrow(&Value::String("fixed".into())).unwrap(),
            DataType::Binary
        );
        for bad in [
            "decimal(39, 2)",
            "decimal(5, 6)",
            "fixed[0]",
            "decimal(abc, 1)",
        ] {
            let err = iceberg_type_to_arrow(&Value::String(bad.into())).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{bad}");
        }
    }

    #[test]
    fn parses_v2_metadata_and_maps_schema() {
        let json = br#"{
          "format-version": 2,
          "table-uuid": "u1",
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "name", "required": false, "type": "string"}
          ]}]
          ,"current-snapshot-id": 10,
          "snapshots": [{"snapshot-id": 10, "manifest-list": "file:///tmp/t/m.avro", "schema-id": 0}]
        }"#;
        let meta = parse_metadata_json(json).unwrap();
        assert_eq!(meta.format_version, 2);
        assert_eq!(meta.current_snapshot().unwrap().snapshot_id, 10);
        let schema = meta.arrow_schema().unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
    }

    #[test]
    fn rejects_v1_metadata() {
        let json = br#"{"format-version":1,"location":"x","current-schema-id":0,"schemas":[]}"#;
        let error = parse_metadata_json(json).unwrap_err();
        assert_eq!(error.kind(), &ferrolap_common::ErrorKind::Unsupported);
    }

    #[test]
    fn maps_timestamptz_with_utc_and_timestamp_without_zone() {
        let json = br#"{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "ts", "required": false, "type": "timestamp"},
            {"id": 2, "name": "tstz", "required": true, "type": "timestamptz"},
            {"id": 3, "name": "amount", "required": false, "type": {"type": "decimal", "precision": 10, "scale": 2}}
          ]}]
        }"#;
        let meta = parse_metadata_json(json).unwrap();
        let schema = meta.arrow_schema().unwrap();
        assert_eq!(
            schema.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            schema.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(schema.field(2).data_type(), &DataType::Decimal128(10, 2));
    }

    #[test]
    fn current_schema_missing_returns_error_instead_of_panicking() {
        let meta = IcebergTableMetadata {
            name_mapping_raw: None,
            format_version: 2,
            table_uuid: None,
            location: "file:///tmp/t".to_owned(),
            current_schema_id: 7,
            schemas: BTreeMap::new(),
            default_spec_id: 0,
            partition_specs: BTreeMap::from([(
                0,
                IcebergPartitionSpec {
                    spec_id: 0,
                    fields: Vec::new(),
                },
            )]),
            current_snapshot_id: None,
            snapshots: BTreeMap::new(),
            snapshot_log: Vec::new(),
            refs: BTreeMap::new(),
        };
        let error = meta.current_schema().unwrap_err();
        assert!(error.to_string().contains("current-schema-id 7"));
        assert!(meta.arrow_schema().is_err());
    }

    #[test]
    fn parses_partition_specs_and_default_spec_id() {
        let json = br#"{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"}
          ]}],
          "default-spec-id": 1,
          "partition-specs": [{
            "spec-id": 1,
            "fields": [{
              "source-id": 2,
              "field-id": 1000,
              "name": "region",
              "transform": "identity"
            }]
          }]
        }"#;
        let meta = parse_metadata_json(json).unwrap();
        assert_eq!(meta.default_spec_id, 1);
        let spec = meta.default_partition_spec();
        assert_eq!(spec.fields.len(), 1);
        assert_eq!(spec.fields[0].source_id, 2);
        assert_eq!(spec.fields[0].field_id, 1000);
        assert_eq!(spec.fields[0].name, "region");
        assert_eq!(spec.fields[0].transform, "identity");
    }

    #[test]
    fn snapshot_as_of_version_and_timestamp_ms() {
        let json = br#"{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
          ]}],
          "current-snapshot-id": 20,
          "snapshots": [
            {"snapshot-id": 10, "timestamp-ms": 1000, "manifest-list": "file:///tmp/t/m10.avro", "schema-id": 0},
            {"snapshot-id": 20, "timestamp-ms": 2000, "parent-snapshot-id": 10, "manifest-list": "file:///tmp/t/m20.avro", "schema-id": 0}
          ],
          "snapshot-log": [
            {"timestamp-ms": 1000, "snapshot-id": 10},
            {"timestamp-ms": 2000, "snapshot-id": 20}
          ],
          "refs": {
            "main": {"snapshot-id": 20, "type": "branch"},
            "old": {"snapshot-id": 10, "type": "tag"}
          }
        }"#;
        let meta = parse_metadata_json(json).unwrap();
        assert_eq!(meta.snapshots.get(&10).unwrap().timestamp_ms, Some(1000));
        assert_eq!(
            meta.snapshots.get(&20).unwrap().parent_snapshot_id,
            Some(10)
        );
        assert_eq!(meta.snapshot_log.len(), 2);
        assert_eq!(meta.refs.get("main").unwrap().snapshot_id, 20);
        assert_eq!(meta.snapshot_as_of_version(10).unwrap().snapshot_id, 10);
        assert_eq!(
            meta.snapshot_as_of_timestamp_ms(1000).unwrap().snapshot_id,
            10
        );
        assert_eq!(
            meta.snapshot_as_of_timestamp_ms(1500).unwrap().snapshot_id,
            10
        );
        assert_eq!(
            meta.snapshot_as_of_timestamp_ms(2000).unwrap().snapshot_id,
            20
        );
        assert_eq!(
            meta.snapshot_as_of_timestamp_ms(9999).unwrap().snapshot_id,
            20
        );
        assert!(meta.snapshot_as_of_timestamp_ms(999).is_err());
        assert!(meta.snapshot_as_of_version(99).is_err());
        assert_eq!(
            meta.select_snapshot(SnapshotSelector::ById(10))
                .unwrap()
                .snapshot_id,
            10
        );
        assert_eq!(
            meta.select_snapshot(SnapshotSelector::Current)
                .unwrap()
                .snapshot_id,
            20
        );
    }

    #[test]
    fn snapshot_as_of_timestamp_requires_snapshot_log() {
        let json = br#"{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"}
          ]}],
          "current-snapshot-id": 10,
          "snapshots": [
            {"snapshot-id": 10, "timestamp-ms": 1000, "manifest-list": "file:///tmp/t/m.avro", "schema-id": 0}
          ]
        }"#;
        let meta = parse_metadata_json(json).unwrap();
        let err = meta.snapshot_as_of_timestamp_ms(1000).unwrap_err();
        assert!(err.to_string().contains("snapshot-log"));
    }
}
