//! Iceberg v2 metadata.json parsing and Arrow schema mapping (M9-1A).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use ferrolap_common::{Error, Result};
use serde::Deserialize;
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

#[derive(Debug, Deserialize)]
struct MetadataFile {
    #[serde(rename = "format-version")]
    format_version: i32,
    #[serde(rename = "table-uuid")]
    table_uuid: Option<String>,
    location: String,
    #[serde(rename = "current-schema-id")]
    current_schema_id: i32,
    schemas: Vec<SchemaFile>,
    #[serde(rename = "current-snapshot-id")]
    current_snapshot_id: Option<i64>,
    #[serde(default)]
    snapshots: Vec<SnapshotFile>,
}

#[derive(Debug, Deserialize)]
struct SchemaFile {
    #[serde(rename = "schema-id", default)]
    schema_id: i32,
    #[serde(default)]
    fields: Vec<FieldFile>,
}

#[derive(Debug, Deserialize)]
struct FieldFile {
    id: i32,
    name: String,
    required: bool,
    #[serde(rename = "type")]
    field_type: Value,
}

#[derive(Debug, Deserialize)]
struct SnapshotFile {
    #[serde(rename = "snapshot-id")]
    snapshot_id: i64,
    #[serde(rename = "manifest-list")]
    manifest_list: String,
    #[serde(rename = "schema-id")]
    schema_id: Option<i32>,
    #[serde(default)]
    summary: BTreeMap<String, String>,
}

/// Parse Iceberg metadata.json bytes.
pub fn parse_metadata_json(bytes: &[u8]) -> Result<IcebergTableMetadata> {
    let file: MetadataFile = serde_json::from_slice(bytes).map_err(|error| {
        Error::invalid_argument(format!("invalid Iceberg metadata.json: {error}"))
    })?;
    if file.format_version != 2 {
        return Err(Error::unsupported(format!(
            "Iceberg format-version {} is unsupported; only v2 is supported in M9-1A",
            file.format_version
        )));
    }
    let mut schemas = BTreeMap::new();
    for schema in file.schemas {
        schemas.insert(
            schema.schema_id,
            IcebergSchema {
                schema_id: schema.schema_id,
                fields: schema
                    .fields
                    .into_iter()
                    .map(|field| IcebergField {
                        id: field.id,
                        name: field.name,
                        required: field.required,
                        field_type: field.field_type,
                    })
                    .collect(),
            },
        );
    }
    if !schemas.contains_key(&file.current_schema_id) {
        return Err(Error::invalid_argument(format!(
            "Iceberg metadata current-schema-id {} is missing",
            file.current_schema_id
        )));
    }
    let mut snapshots = BTreeMap::new();
    for snapshot in file.snapshots {
        snapshots.insert(
            snapshot.snapshot_id,
            IcebergSnapshot {
                snapshot_id: snapshot.snapshot_id,
                manifest_list: snapshot.manifest_list,
                schema_id: snapshot.schema_id,
                summary: snapshot.summary,
            },
        );
    }
    if let Some(current) = file.current_snapshot_id
        && current != -1
        && !snapshots.contains_key(&current)
    {
        return Err(Error::invalid_argument(format!(
            "Iceberg metadata current-snapshot-id {current} is missing"
        )));
    }
    Ok(IcebergTableMetadata {
        format_version: file.format_version,
        table_uuid: file.table_uuid,
        location: file.location,
        current_schema_id: file.current_schema_id,
        schemas,
        current_snapshot_id: file.current_snapshot_id.filter(|&id| id != -1),
        snapshots,
    })
}

impl IcebergTableMetadata {
    /// Current schema.
    pub fn current_schema(&self) -> &IcebergSchema {
        self.schemas
            .get(&self.current_schema_id)
            .expect("validated on parse")
    }

    /// Current snapshot, if any.
    pub fn current_snapshot(&self) -> Option<&IcebergSnapshot> {
        self.current_snapshot_id
            .and_then(|id| self.snapshots.get(&id))
    }

    /// Map the current schema to Arrow.
    pub fn arrow_schema(&self) -> Result<SchemaRef> {
        iceberg_schema_to_arrow(self.current_schema())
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
            "timestamp" | "timestamptz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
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
}
