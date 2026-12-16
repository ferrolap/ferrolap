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
    /// Current snapshot id.
    pub current_snapshot_id: Option<i64>,
    /// Snapshots keyed by snapshot-id.
    pub snapshots: BTreeMap<i64, IcebergSnapshot>,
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
    /// Summary properties.
    pub summary: BTreeMap<String, String>,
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
                fields.push(IcebergField {
                    id,
                    name,
                    required: required_flag,
                    field_type,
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
            snapshots.insert(
                snapshot_id,
                IcebergSnapshot {
                    snapshot_id,
                    manifest_list,
                    schema_id,
                    summary,
                },
            );
        }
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
    Ok(IcebergTableMetadata {
        format_version,
        table_uuid,
        location,
        current_schema_id,
        schemas,
        current_snapshot_id: current_snapshot_id.filter(|&id| id != -1),
        snapshots,
    })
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

    /// Map the current schema to Arrow.
    pub fn arrow_schema(&self) -> Result<SchemaRef> {
        iceberg_schema_to_arrow(self.current_schema()?)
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
            other => Err(Error::unsupported(format!(
                "Iceberg primitive type {other} is unsupported in M9-1A"
            ))),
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

#[cfg(test)]
mod tests {
    use super::*;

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
            format_version: 2,
            table_uuid: None,
            location: "file:///tmp/t".to_owned(),
            current_schema_id: 7,
            schemas: BTreeMap::new(),
            current_snapshot_id: None,
            snapshots: BTreeMap::new(),
        };
        let error = meta.current_schema().unwrap_err();
        assert!(error.to_string().contains("current-schema-id 7"));
        assert!(meta.arrow_schema().is_err());
    }
}
