//! Iceberg v2 Avro Manifest List / Manifest reader (M9-1B, apache-avro 0.23.0).

use std::collections::BTreeMap;
use std::io::Cursor;

use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    PartitionFieldSummary,
};
use apache_avro::types::{Record, Value};
use apache_avro::{Reader, Schema, Writer};
use ferrolap_common::{Error, Result};

use super::manifest::IcebergManifestReader;

/// Avro Object Container File magic used by Iceberg manifests.
pub fn looks_like_avro(bytes: &[u8]) -> bool {
    bytes.starts_with(b"Obj\x01")
}

/// Reads Iceberg v2 Avro manifest-list and manifest files.
#[derive(Clone, Copy, Debug, Default)]
pub struct AvroManifestReader;

impl IcebergManifestReader for AvroManifestReader {
    fn read_manifest_list(&self, bytes: &[u8]) -> Result<Vec<ManifestFileEntry>> {
        let reader = Reader::new(Cursor::new(bytes)).map_err(|error| {
            Error::invalid_argument(format!("invalid Iceberg Avro manifest list: {error}"))
        })?;
        let mut manifests = Vec::new();
        for value in reader {
            let value = value.map_err(|error| {
                Error::invalid_argument(format!("corrupt Iceberg Avro manifest list row: {error}"))
            })?;
            let entry = parse_manifest_file_entry(value)?;
            manifests.push(entry);
        }
        Ok(manifests)
    }

    fn read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>> {
        let reader = Reader::new(Cursor::new(bytes)).map_err(|error| {
            Error::invalid_argument(format!("invalid Iceberg Avro manifest: {error}"))
        })?;
        // #284: decimal partition fields carry their scale in the Avro logical type.
        let decimal_scales = partition_decimal_scales(reader.writer_schema());
        let mut files = Vec::new();
        for value in reader {
            let value = value.map_err(|error| {
                Error::invalid_argument(format!("corrupt Iceberg Avro manifest row: {error}"))
            })?;
            if let Some(file) = parse_manifest_entry(value, &decimal_scales)? {
                if file.file_format != IcebergFileFormat::Parquet {
                    return Err(Error::unsupported(
                        "only Parquet Iceberg data files are supported in M9",
                    ));
                }
                files.push(file);
            }
        }
        Ok(files)
    }
}

fn parse_manifest_file_entry(value: Value) -> Result<ManifestFileEntry> {
    let fields = record_fields(value, "manifest_file")?;
    let content = match required_i32(&fields, "content").unwrap_or(0) {
        0 => ManifestContent::Data,
        1 => ManifestContent::Deletes,
        other => {
            return Err(Error::invalid_argument(format!(
                "unsupported Iceberg manifest content {other}"
            )));
        }
    };
    Ok(ManifestFileEntry {
        manifest_path: required_string(&fields, "manifest_path")?,
        manifest_length: required_i64(&fields, "manifest_length").unwrap_or(0),
        partition_spec_id: required_i32(&fields, "partition_spec_id").unwrap_or(0),
        content,
        sequence_number: required_i64(&fields, "sequence_number").unwrap_or(0),
        min_sequence_number: required_i64(&fields, "min_sequence_number").unwrap_or(0),
        added_snapshot_id: optional_i64(&fields, "added_snapshot_id"),
        added_files_count: optional_i32(&fields, "added_files_count"),
        existing_files_count: optional_i32(&fields, "existing_files_count"),
        deleted_files_count: optional_i32(&fields, "deleted_files_count"),
        partitions: parse_partitions(optional_value(&fields, "partitions")),
    })
}

fn parse_manifest_entry(
    value: Value,
    decimal_scales: &BTreeMap<String, u32>,
) -> Result<Option<DataFileEntry>> {
    let fields = record_fields(value, "manifest_entry")?;
    let status = required_i32(&fields, "status").unwrap_or(0);
    // 0=EXISTING, 1=ADDED, 2=DELETED — drop DELETED rows.
    if status == 2 {
        return Ok(None);
    }
    if status != 0 && status != 1 {
        return Err(Error::invalid_argument(format!(
            "unsupported Iceberg manifest entry status {status}"
        )));
    }
    // Entry-level sequence_number; None means inherit from the manifest list entry
    // (filled later by apply_inherited_sequence_numbers).
    let entry_sequence = optional_i64(&fields, "sequence_number");
    let data_file = fields
        .iter()
        .find(|(name, _)| name == "data_file")
        .map(|(_, value)| value.clone())
        .ok_or_else(|| Error::invalid_argument("Iceberg manifest entry missing data_file"))?;
    let mut file = parse_data_file(data_file, decimal_scales)?;
    if let Some(seq) = entry_sequence {
        file.sequence_number = seq;
    } else {
        // Sentinel: will be replaced by the manifest list entry sequence_number.
        file.sequence_number = i64::MIN;
    }
    Ok(Some(file))
}

fn parse_data_file(value: Value, decimal_scales: &BTreeMap<String, u32>) -> Result<DataFileEntry> {
    let fields = record_fields(value, "data_file")?;
    let content = match required_i32(&fields, "content").unwrap_or(0) {
        0 => DataFileContent::Data,
        1 => DataFileContent::PositionDeletes,
        2 => DataFileContent::EqualityDeletes,
        other => {
            return Err(Error::invalid_argument(format!(
                "unsupported Iceberg data_file content {other}"
            )));
        }
    };
    let format_raw = required_string(&fields, "file_format")?;
    let file_format = if format_raw.eq_ignore_ascii_case("parquet") {
        IcebergFileFormat::Parquet
    } else {
        IcebergFileFormat::Other
    };
    Ok(DataFileEntry {
        content,
        file_path: required_string(&fields, "file_path")?,
        file_format,
        record_count: required_i64(&fields, "record_count").unwrap_or(0),
        file_size_in_bytes: required_i64(&fields, "file_size_in_bytes").unwrap_or(0),
        sequence_number: 0,
        equality_ids: parse_i32_array(optional_value(&fields, "equality_ids")),
        partition: parse_partition(optional_value(&fields, "partition"), decimal_scales),
        lower_bounds: parse_bound_map(optional_value(&fields, "lower_bounds")),
        upper_bounds: parse_bound_map(optional_value(&fields, "upper_bounds")),
        value_counts: parse_i64_map(optional_value(&fields, "value_counts")),
        null_value_counts: parse_i64_map(optional_value(&fields, "null_value_counts")),
    })
}

fn parse_partitions(value: Option<Value>) -> Vec<PartitionFieldSummary> {
    let Some(value) = value
        .map(unwrap_union)
        .filter(|v| !matches!(v, Value::Null))
    else {
        return Vec::new();
    };
    let Value::Array(items) = value else {
        return Vec::new();
    };
    items
        .into_iter()
        .filter_map(|item| {
            let fields = record_fields(item, "partition_summary").ok()?;
            Some(PartitionFieldSummary {
                contains_null: required_bool(&fields, "contains_null").unwrap_or(false),
                contains_nan: optional_bool(&fields, "contains_nan"),
                lower_bound: optional_bytes(&fields, "lower_bound"),
                upper_bound: optional_bytes(&fields, "upper_bound"),
            })
        })
        .collect()
}

/// Prefix marking a raw binary partition value (bytes / fixed without a decimal
/// logical type) whose bytes are kept as hex until the table metadata tells
/// whether the partition field is decimal (#284). The marker is a control
/// character, so it never collides with a displayed partition value.
pub(crate) const RAW_PARTITION_PREFIX: &str = "\u{1e}raw:";

/// Scale of every `data_file.partition` field whose Avro type is a decimal
/// logical type, keyed by partition field name.
fn partition_decimal_scales(schema: &Schema) -> BTreeMap<String, u32> {
    let mut out = BTreeMap::new();
    let Some(entry) = record_schema_field(schema, "data_file") else {
        return out;
    };
    let Some(partition) = record_schema_field(entry, "partition") else {
        return out;
    };
    let Some(fields) = record_schema_fields(partition) else {
        return out;
    };
    for field in fields {
        if let Some(scale) = decimal_scale_of(&field.schema) {
            out.insert(field.name.clone(), scale);
        }
    }
    out
}

fn record_schema_fields(schema: &Schema) -> Option<&[apache_avro::schema::RecordField]> {
    match schema {
        Schema::Record(record) => Some(&record.fields),
        Schema::Union(union) => union.variants().iter().find_map(record_schema_fields),
        _ => None,
    }
}

fn record_schema_field<'a>(schema: &'a Schema, name: &str) -> Option<&'a Schema> {
    record_schema_fields(schema)?
        .iter()
        .find(|field| field.name == name)
        .map(|field| &field.schema)
}

fn decimal_scale_of(schema: &Schema) -> Option<u32> {
    match schema {
        Schema::Decimal(decimal) => u32::try_from(decimal.scale).ok(),
        Schema::Union(union) => union.variants().iter().find_map(decimal_scale_of),
        _ => None,
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

fn parse_partition(
    value: Option<Value>,
    decimal_scales: &BTreeMap<String, u32>,
) -> BTreeMap<String, String> {
    let Some(value) = value
        .map(unwrap_union)
        .filter(|v| !matches!(v, Value::Null))
    else {
        return BTreeMap::new();
    };
    let Ok(fields) = record_fields(value, "partition") else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for (name, field) in fields {
        let field = unwrap_union(field);
        // #284: decimal partition values are big-endian two's complement
        // unscaled integers. apache-avro yields them as `Value::Decimal` when
        // the field has the decimal logical type.
        if let Value::Decimal(decimal) = &field {
            let text = <Vec<u8>>::try_from(decimal).ok().and_then(|bytes| {
                let scale = decimal_scales.get(&name).copied()?;
                super::stats::format_decimal_partition_bytes(&bytes, scale)
            });
            match text {
                Some(text) => {
                    out.insert(name, text);
                }
                None => {
                    // Undecodable: keep the raw bytes marked so pruning stays
                    // conservative and the display falls back later.
                    if let Ok(bytes) = <Vec<u8>>::try_from(decimal) {
                        out.insert(
                            name,
                            format!("{RAW_PARTITION_PREFIX}{}", hex_encode(&bytes)),
                        );
                    }
                }
            }
            continue;
        }
        if let Value::Bytes(bytes) | Value::Fixed(_, bytes) = &field {
            out.insert(name, format!("{RAW_PARTITION_PREFIX}{}", hex_encode(bytes)));
            continue;
        }
        if let Some(text) = value_as_display_string(field) {
            out.insert(name, text);
        }
    }
    out
}

fn parse_bound_map(value: Option<Value>) -> BTreeMap<i32, Vec<u8>> {
    let Some(value) = value
        .map(unwrap_union)
        .filter(|v| !matches!(v, Value::Null))
    else {
        return BTreeMap::new();
    };
    // Iceberg encodes maps as arrays of {key, value} records in Avro.
    let items = match value {
        Value::Array(items) => items,
        Value::Map(map) => {
            return map
                .into_iter()
                .filter_map(|(key, val)| {
                    let id = key.parse::<i32>().ok()?;
                    let bytes = match unwrap_union(val) {
                        Value::Bytes(bytes) | Value::Fixed(_, bytes) => bytes,
                        _ => return None,
                    };
                    Some((id, bytes))
                })
                .collect();
        }
        _ => return BTreeMap::new(),
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Ok(fields) = record_fields(item, "bound") else {
            continue;
        };
        let Some(id) = required_i32(&fields, "key") else {
            continue;
        };
        if let Some(bytes) = optional_bytes(&fields, "value") {
            out.insert(id, bytes);
        }
    }
    out
}

fn parse_i64_map(value: Option<Value>) -> BTreeMap<i32, i64> {
    let Some(value) = value
        .map(unwrap_union)
        .filter(|v| !matches!(v, Value::Null))
    else {
        return BTreeMap::new();
    };
    let items = match value {
        Value::Array(items) => items,
        Value::Map(map) => {
            return map
                .into_iter()
                .filter_map(|(key, val)| {
                    let id = key.parse::<i32>().ok()?;
                    let n = match unwrap_union(val) {
                        Value::Long(v) => v,
                        Value::Int(v) => i64::from(v),
                        _ => return None,
                    };
                    Some((id, n))
                })
                .collect();
        }
        _ => return BTreeMap::new(),
    };
    let mut out = BTreeMap::new();
    for item in items {
        let Ok(fields) = record_fields(item, "count") else {
            continue;
        };
        let Some(id) = required_i32(&fields, "key") else {
            continue;
        };
        if let Some(n) = required_i64(&fields, "value") {
            out.insert(id, n);
        }
    }
    out
}

fn parse_i32_array(value: Option<Value>) -> Vec<i32> {
    let Some(value) = value
        .map(unwrap_union)
        .filter(|v| !matches!(v, Value::Null))
    else {
        return Vec::new();
    };
    let Value::Array(items) = value else {
        return Vec::new();
    };
    items
        .into_iter()
        .filter_map(|item| match unwrap_union(item) {
            Value::Int(v) => Some(v),
            Value::Long(v) => i32::try_from(v).ok(),
            _ => None,
        })
        .collect()
}

fn record_fields(value: Value, label: &str) -> Result<Vec<(String, Value)>> {
    match unwrap_union(value) {
        Value::Record(fields) => Ok(fields),
        other => Err(Error::invalid_argument(format!(
            "expected Avro record for {label}, got {other:?}"
        ))),
    }
}

fn unwrap_union(value: Value) -> Value {
    match value {
        Value::Union(_, inner) => unwrap_union(*inner),
        other => other,
    }
}

fn field<'a>(fields: &'a [(String, Value)], name: &str) -> Option<&'a Value> {
    fields.iter().find(|(n, _)| n == name).map(|(_, v)| v)
}

fn optional_value(fields: &[(String, Value)], name: &str) -> Option<Value> {
    field(fields, name).cloned()
}

fn required_string(fields: &[(String, Value)], name: &str) -> Result<String> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::String(text)) => Ok(text),
        Some(other) => Err(Error::invalid_argument(format!(
            "expected string field {name}, got {other:?}"
        ))),
        None => Err(Error::invalid_argument(format!("missing field {name}"))),
    }
}

fn required_i32(fields: &[(String, Value)], name: &str) -> Option<i32> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Int(v)) => Some(v),
        Some(Value::Long(v)) => i32::try_from(v).ok(),
        _ => None,
    }
}

fn required_i64(fields: &[(String, Value)], name: &str) -> Option<i64> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Long(v)) => Some(v),
        Some(Value::Int(v)) => Some(i64::from(v)),
        _ => None,
    }
}

fn optional_i32(fields: &[(String, Value)], name: &str) -> Option<i32> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Null) | None => None,
        Some(Value::Int(v)) => Some(v),
        Some(Value::Long(v)) => i32::try_from(v).ok(),
        _ => None,
    }
}

fn optional_i64(fields: &[(String, Value)], name: &str) -> Option<i64> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Null) | None => None,
        Some(Value::Long(v)) => Some(v),
        Some(Value::Int(v)) => Some(i64::from(v)),
        _ => None,
    }
}

fn required_bool(fields: &[(String, Value)], name: &str) -> Option<bool> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Boolean(v)) => Some(v),
        _ => None,
    }
}

fn optional_bool(fields: &[(String, Value)], name: &str) -> Option<bool> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Null) | None => None,
        Some(Value::Boolean(v)) => Some(v),
        _ => None,
    }
}

fn optional_bytes(fields: &[(String, Value)], name: &str) -> Option<Vec<u8>> {
    match field(fields, name).cloned().map(unwrap_union) {
        Some(Value::Bytes(bytes)) => Some(bytes),
        Some(Value::Fixed(_, bytes)) => Some(bytes),
        _ => None,
    }
}

fn value_as_display_string(value: Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text),
        Value::Bytes(bytes) => Some(bytes_to_display(&bytes)),
        Value::Fixed(_, bytes) => Some(bytes_to_display(&bytes)),
        Value::Int(v) => Some(v.to_string()),
        Value::Long(v) => Some(v.to_string()),
        Value::Boolean(v) => Some(v.to_string()),
        Value::Float(v) => Some(v.to_string()),
        Value::Double(v) => Some(v.to_string()),
        Value::Null => None,
        _ => None,
    }
}

fn bytes_to_display(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) if text.chars().all(|c| !c.is_control()) => text.to_owned(),
        _ => {
            let mut out = String::with_capacity(bytes.len() * 2);
            for byte in bytes {
                out.push_str(&format!("{byte:02x}"));
            }
            out
        }
    }
}

/// Iceberg v2 manifest-list Avro schema used by tests and writers.
pub fn manifest_list_schema_v2() -> Schema {
    Schema::parse_str(
        r#"
        {
          "type": "record",
          "name": "manifest_file",
          "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            {
              "name": "partitions",
              "type": [
                "null",
                {
                  "type": "array",
                  "element-id": 508,
                  "items": {
                    "type": "record",
                    "name": "r508",
                    "fields": [
                      {"name": "contains_null", "type": "boolean", "field-id": 509},
                      {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
                      {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
                      {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
                    ]
                  }
                }
              ],
              "default": null,
              "field-id": 507
            }
          ]
        }
        "#,
    )
    .expect("valid Iceberg v2 manifest list schema")
}

const MANIFEST_SCHEMA_V2_UNPARTITIONED_JSON: &str = r#"
        {
          "type": "record",
          "name": "manifest_entry",
          "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
            {
              "name": "data_file",
              "type": {
                "type": "record",
                "name": "r2",
                "fields": [
                  {"name": "content", "type": "int", "field-id": 134},
                  {"name": "file_path", "type": "string", "field-id": 100},
                  {"name": "file_format", "type": "string", "field-id": 101},
                  {
                    "name": "partition",
                    "type": {"type": "record", "name": "r102", "fields": []},
                    "field-id": 102
                  },
                  {"name": "record_count", "type": "long", "field-id": 103},
                  {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                  {
                    "name": "column_sizes",
                    "type": [
                      "null",
                      {
                        "type": "array",
                        "element-id": 116,
                        "items": {
                          "type": "record",
                          "name": "k117_v118",
                          "fields": [
                            {"name": "key", "type": "int", "field-id": 117},
                            {"name": "value", "type": "long", "field-id": 118}
                          ]
                        }
                      }
                    ],
                    "default": null,
                    "field-id": 108
                  },
                  {
                    "name": "value_counts",
                    "type": [
                      "null",
                      {
                        "type": "array",
                        "element-id": 119,
                        "items": {
                          "type": "record",
                          "name": "k119_v120",
                          "fields": [
                            {"name": "key", "type": "int", "field-id": 119},
                            {"name": "value", "type": "long", "field-id": 120}
                          ]
                        }
                      }
                    ],
                    "default": null,
                    "field-id": 109
                  },
                  {
                    "name": "null_value_counts",
                    "type": [
                      "null",
                      {
                        "type": "array",
                        "element-id": 121,
                        "items": {
                          "type": "record",
                          "name": "k121_v122",
                          "fields": [
                            {"name": "key", "type": "int", "field-id": 121},
                            {"name": "value", "type": "long", "field-id": 122}
                          ]
                        }
                      }
                    ],
                    "default": null,
                    "field-id": 110
                  },
                  {
                    "name": "nan_value_counts",
                    "type": [
                      "null",
                      {
                        "type": "array",
                        "element-id": 138,
                        "items": {
                          "type": "record",
                          "name": "k138_v139",
                          "fields": [
                            {"name": "key", "type": "int", "field-id": 138},
                            {"name": "value", "type": "long", "field-id": 139}
                          ]
                        }
                      }
                    ],
                    "default": null,
                    "field-id": 137
                  },
                  {
                    "name": "lower_bounds",
                    "type": [
                      "null",
                      {
                        "type": "array",
                        "element-id": 126,
                        "items": {
                          "type": "record",
                          "name": "k126_v127",
                          "fields": [
                            {"name": "key", "type": "int", "field-id": 126},
                            {"name": "value", "type": "bytes", "field-id": 127}
                          ]
                        }
                      }
                    ],
                    "default": null,
                    "field-id": 125
                  },
                  {
                    "name": "upper_bounds",
                    "type": [
                      "null",
                      {
                        "type": "array",
                        "element-id": 129,
                        "items": {
                          "type": "record",
                          "name": "k129_v130",
                          "fields": [
                            {"name": "key", "type": "int", "field-id": 129},
                            {"name": "value", "type": "bytes", "field-id": 130}
                          ]
                        }
                      }
                    ],
                    "default": null,
                    "field-id": 128
                  },
                  {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 131},
                  {
                    "name": "split_offsets",
                    "type": ["null", {"type": "array", "element-id": 133, "items": "long"}],
                    "default": null,
                    "field-id": 132
                  },
                  {
                    "name": "equality_ids",
                    "type": ["null", {"type": "array", "element-id": 136, "items": "int"}],
                    "default": null,
                    "field-id": 135
                  },
                  {"name": "sort_order_id", "type": ["null", "int"], "default": null, "field-id": 140}
                ]
              },
              "field-id": 2
            }
          ]
        }
        "#;

/// Iceberg v2 manifest Avro schema with an empty partition struct (unpartitioned table).
pub fn manifest_schema_v2_unpartitioned() -> Schema {
    Schema::parse_str(MANIFEST_SCHEMA_V2_UNPARTITIONED_JSON)
        .expect("valid Iceberg v2 manifest schema")
}

/// Write one Iceberg v2 manifest-list Avro file.
pub fn write_manifest_list_avro(entries: &[ManifestFileEntry]) -> Result<Vec<u8>> {
    let schema = manifest_list_schema_v2();
    let mut writer = Writer::new(&schema, Vec::new()).map_err(avro_write_err)?;
    for entry in entries {
        let mut record = Record::new(writer.schema()).ok_or_else(|| {
            Error::internal("cannot create Avro record for Iceberg manifest list")
        })?;
        record.put("manifest_path", entry.manifest_path.clone());
        record.put("manifest_length", entry.manifest_length);
        record.put("partition_spec_id", entry.partition_spec_id);
        record.put(
            "content",
            match entry.content {
                ManifestContent::Data => 0i32,
                ManifestContent::Deletes => 1i32,
            },
        );
        record.put("sequence_number", entry.sequence_number);
        record.put("min_sequence_number", entry.min_sequence_number);
        record.put("added_snapshot_id", entry.added_snapshot_id.unwrap_or(1i64));
        record.put("added_files_count", entry.added_files_count.unwrap_or(0));
        record.put(
            "existing_files_count",
            entry.existing_files_count.unwrap_or(0),
        );
        record.put(
            "deleted_files_count",
            entry.deleted_files_count.unwrap_or(0),
        );
        record.put("added_rows_count", 0i64);
        record.put("existing_rows_count", 0i64);
        record.put("deleted_rows_count", 0i64);
        if entry.partitions.is_empty() {
            record.put("partitions", Value::Null);
        } else {
            let items = entry
                .partitions
                .iter()
                .map(|part| {
                    Value::Record(vec![
                        (
                            "contains_null".to_owned(),
                            Value::Boolean(part.contains_null),
                        ),
                        (
                            "contains_nan".to_owned(),
                            match part.contains_nan {
                                Some(v) => Value::Union(1, Box::new(Value::Boolean(v))),
                                None => Value::Union(0, Box::new(Value::Null)),
                            },
                        ),
                        (
                            "lower_bound".to_owned(),
                            match &part.lower_bound {
                                Some(bytes) => {
                                    Value::Union(1, Box::new(Value::Bytes(bytes.clone())))
                                }
                                None => Value::Union(0, Box::new(Value::Null)),
                            },
                        ),
                        (
                            "upper_bound".to_owned(),
                            match &part.upper_bound {
                                Some(bytes) => {
                                    Value::Union(1, Box::new(Value::Bytes(bytes.clone())))
                                }
                                None => Value::Union(0, Box::new(Value::Null)),
                            },
                        ),
                    ])
                })
                .collect::<Vec<_>>();
            record.put("partitions", Value::Union(1, Box::new(Value::Array(items))));
        }
        writer.append_value(record).map_err(avro_write_err)?;
    }
    writer.into_inner().map_err(avro_write_err)
}

/// One live or deleted data-file row used when writing test manifests.
#[derive(Clone, Debug)]
pub struct ManifestEntryWrite {
    /// 0=EXISTING, 1=ADDED, 2=DELETED.
    pub status: i32,
    /// Entry-level sequence number; `None` writes Avro null (inherit on read).
    pub sequence_number: Option<i64>,
    /// Data file fields.
    pub file: DataFileEntry,
}

/// Iceberg v2 manifest Avro schema whose `data_file.partition` struct has one
/// optional string field `region` and one optional int field `bucket`
/// (test helper for partition-value pruning).
pub fn manifest_schema_v2_partitioned_region() -> Schema {
    Schema::parse_str(
        &MANIFEST_SCHEMA_V2_UNPARTITIONED_JSON.replace(
            r#""name": "partition",
                    "type": {"type": "record", "name": "r102", "fields": []},"#,
            r#""name": "partition",
                    "type": {"type": "record", "name": "r102", "fields": [
                      {"name": "region", "type": ["null", "string"], "default": null, "field-id": 1000},
                      {"name": "bucket", "type": ["null", "int"], "default": null, "field-id": 1001},
                      {"name": "day", "type": ["null", "int"], "default": null, "field-id": 1002},
                      {"name": "year", "type": ["null", "int"], "default": null, "field-id": 1003},
                      {"name": "month", "type": ["null", "int"], "default": null, "field-id": 1004},
                      {"name": "hour", "type": ["null", "int"], "default": null, "field-id": 1005}
                    ]},"#,
        ),
    )
    .expect("valid partitioned Iceberg v2 manifest schema")
}

/// Write one Iceberg v2 manifest Avro file (unpartitioned data_file.partition).
pub fn write_manifest_avro(entries: &[ManifestEntryWrite]) -> Result<Vec<u8>> {
    write_manifest_avro_with_schema(entries, &manifest_schema_v2_unpartitioned(), false)
}

/// Write a manifest whose partition struct carries `region` / `bucket` /
/// `day` / `year` / `month` / `hour` values from `DataFileEntry::partition`
/// (test helper).
pub fn write_manifest_avro_partitioned(entries: &[ManifestEntryWrite]) -> Result<Vec<u8>> {
    write_manifest_avro_with_schema(entries, &manifest_schema_v2_partitioned_region(), true)
}

fn write_manifest_avro_with_schema(
    entries: &[ManifestEntryWrite],
    schema: &Schema,
    partitioned: bool,
) -> Result<Vec<u8>> {
    let mut writer = Writer::new(schema, Vec::new()).map_err(avro_write_err)?;
    for entry in entries {
        let mut record = Record::new(writer.schema()).ok_or_else(|| {
            Error::internal("cannot create Avro record for Iceberg manifest entry")
        })?;
        record.put("status", entry.status);
        record.put("snapshot_id", Value::Union(1, Box::new(Value::Long(1))));
        record.put(
            "sequence_number",
            match entry.sequence_number {
                Some(seq) => Value::Union(1, Box::new(Value::Long(seq))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        );
        record.put(
            "file_sequence_number",
            match entry.sequence_number {
                Some(seq) => Value::Union(1, Box::new(Value::Long(seq))),
                None => Value::Union(0, Box::new(Value::Null)),
            },
        );

        let content = match entry.file.content {
            DataFileContent::Data => 0i32,
            DataFileContent::PositionDeletes => 1i32,
            DataFileContent::EqualityDeletes => 2i32,
        };
        let format = match entry.file.file_format {
            IcebergFileFormat::Parquet => "PARQUET",
            IcebergFileFormat::Other => "AVRO",
        };
        let lower = entry
            .file
            .lower_bounds
            .iter()
            .map(|(id, bytes)| {
                Value::Record(vec![
                    ("key".to_owned(), Value::Int(*id)),
                    ("value".to_owned(), Value::Bytes(bytes.clone())),
                ])
            })
            .collect::<Vec<_>>();
        let upper = entry
            .file
            .upper_bounds
            .iter()
            .map(|(id, bytes)| {
                Value::Record(vec![
                    ("key".to_owned(), Value::Int(*id)),
                    ("value".to_owned(), Value::Bytes(bytes.clone())),
                ])
            })
            .collect::<Vec<_>>();
        let value_counts = entry
            .file
            .value_counts
            .iter()
            .map(|(id, n)| {
                Value::Record(vec![
                    ("key".to_owned(), Value::Int(*id)),
                    ("value".to_owned(), Value::Long(*n)),
                ])
            })
            .collect::<Vec<_>>();
        let null_value_counts = entry
            .file
            .null_value_counts
            .iter()
            .map(|(id, n)| {
                Value::Record(vec![
                    ("key".to_owned(), Value::Int(*id)),
                    ("value".to_owned(), Value::Long(*n)),
                ])
            })
            .collect::<Vec<_>>();
        let equality_ids = entry
            .file
            .equality_ids
            .iter()
            .map(|id| Value::Int(*id))
            .collect::<Vec<_>>();
        let data_file = Value::Record(vec![
            ("content".to_owned(), Value::Int(content)),
            (
                "file_path".to_owned(),
                Value::String(entry.file.file_path.clone()),
            ),
            ("file_format".to_owned(), Value::String(format.to_owned())),
            (
                "partition".to_owned(),
                if partitioned {
                    let region = match entry.file.partition.get("region") {
                        Some(v) => Value::Union(1, Box::new(Value::String(v.clone()))),
                        None => Value::Union(0, Box::new(Value::Null)),
                    };
                    let int_part =
                        |name: &str| match entry.file.partition.get(name).map(|v| v.parse::<i32>())
                        {
                            Some(Ok(v)) => Value::Union(1, Box::new(Value::Int(v))),
                            _ => Value::Union(0, Box::new(Value::Null)),
                        };
                    Value::Record(vec![
                        ("region".to_owned(), region),
                        ("bucket".to_owned(), int_part("bucket")),
                        ("day".to_owned(), int_part("day")),
                        ("year".to_owned(), int_part("year")),
                        ("month".to_owned(), int_part("month")),
                        ("hour".to_owned(), int_part("hour")),
                    ])
                } else {
                    Value::Record(Vec::new())
                },
            ),
            (
                "record_count".to_owned(),
                Value::Long(entry.file.record_count),
            ),
            (
                "file_size_in_bytes".to_owned(),
                Value::Long(entry.file.file_size_in_bytes),
            ),
            (
                "column_sizes".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "value_counts".to_owned(),
                if value_counts.is_empty() {
                    Value::Union(0, Box::new(Value::Null))
                } else {
                    Value::Union(1, Box::new(Value::Array(value_counts)))
                },
            ),
            (
                "null_value_counts".to_owned(),
                if null_value_counts.is_empty() {
                    Value::Union(0, Box::new(Value::Null))
                } else {
                    Value::Union(1, Box::new(Value::Array(null_value_counts)))
                },
            ),
            (
                "nan_value_counts".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "lower_bounds".to_owned(),
                if lower.is_empty() {
                    Value::Union(0, Box::new(Value::Null))
                } else {
                    Value::Union(1, Box::new(Value::Array(lower)))
                },
            ),
            (
                "upper_bounds".to_owned(),
                if upper.is_empty() {
                    Value::Union(0, Box::new(Value::Null))
                } else {
                    Value::Union(1, Box::new(Value::Array(upper)))
                },
            ),
            (
                "key_metadata".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "split_offsets".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "equality_ids".to_owned(),
                if equality_ids.is_empty() {
                    Value::Union(0, Box::new(Value::Null))
                } else {
                    Value::Union(1, Box::new(Value::Array(equality_ids)))
                },
            ),
            (
                "sort_order_id".to_owned(),
                Value::Union(0, Box::new(Value::Null)),
            ),
        ]);
        record.put("data_file", data_file);
        writer.append_value(record).map_err(avro_write_err)?;
    }
    writer.into_inner().map_err(avro_write_err)
}

fn avro_write_err(error: apache_avro::Error) -> Error {
    Error::internal(format!("Iceberg Avro write failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_common::ErrorKind;

    fn sample_data_file(path: &str) -> DataFileEntry {
        DataFileEntry {
            content: DataFileContent::Data,
            file_path: path.to_owned(),
            file_format: IcebergFileFormat::Parquet,
            record_count: 3,
            file_size_in_bytes: 128,
            sequence_number: 0,
            equality_ids: Vec::new(),
            partition: BTreeMap::new(),
            lower_bounds: BTreeMap::from([(1, 1i64.to_le_bytes().to_vec())]),
            upper_bounds: BTreeMap::from([(1, 3i64.to_le_bytes().to_vec())]),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        }
    }

    #[test]
    fn roundtrip_manifest_list_and_manifest() {
        let manifest_bytes = write_manifest_avro(&[
            ManifestEntryWrite {
                status: 1,
                sequence_number: Some(0),
                file: sample_data_file("file:///tmp/a.parquet"),
            },
            ManifestEntryWrite {
                status: 2,
                sequence_number: Some(0),
                file: sample_data_file("file:///tmp/deleted.parquet"),
            },
            ManifestEntryWrite {
                status: 0,
                sequence_number: Some(0),
                file: sample_data_file("file:///tmp/b.parquet"),
            },
        ])
        .unwrap();
        assert!(looks_like_avro(&manifest_bytes));

        let reader = AvroManifestReader;
        let files = reader.read_manifest(&manifest_bytes).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].file_path, "file:///tmp/a.parquet");
        assert_eq!(files[1].file_path, "file:///tmp/b.parquet");
        assert_eq!(
            files[0].lower_bounds.get(&1).map(Vec::as_slice),
            Some(1i64.to_le_bytes().as_slice())
        );

        let list_bytes = write_manifest_list_avro(&[ManifestFileEntry {
            manifest_path: "file:///tmp/snap.avro".to_owned(),
            manifest_length: manifest_bytes.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: Some(1),
            added_files_count: Some(1),
            existing_files_count: Some(1),
            deleted_files_count: Some(1),
            partitions: vec![PartitionFieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(b"x".to_vec()),
                upper_bound: Some(b"z".to_vec()),
            }],
        }])
        .unwrap();
        let manifests = reader.read_manifest_list(&list_bytes).unwrap();
        assert_eq!(manifests.len(), 1);
        assert_eq!(manifests[0].manifest_path, "file:///tmp/snap.avro");
        assert_eq!(manifests[0].added_files_count, Some(1));
        assert_eq!(manifests[0].partitions.len(), 1);
        assert_eq!(
            manifests[0].partitions[0].lower_bound.as_deref(),
            Some(b"x".as_slice())
        );
    }

    #[test]
    fn accepts_delete_manifest_list_content() {
        let bytes = write_manifest_list_avro(&[ManifestFileEntry {
            manifest_path: "file:///tmp/del.avro".to_owned(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: ManifestContent::Deletes,
            sequence_number: 3,
            min_sequence_number: 3,
            added_snapshot_id: Some(1),
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        }])
        .unwrap();
        let manifests = AvroManifestReader.read_manifest_list(&bytes).unwrap();
        assert_eq!(manifests.len(), 1);
        assert_eq!(manifests[0].content, ManifestContent::Deletes);
        assert_eq!(manifests[0].sequence_number, 3);
    }

    #[test]
    fn accepts_position_delete_data_file() {
        let mut file = sample_data_file("file:///tmp/pos.parquet");
        file.content = DataFileContent::PositionDeletes;
        let bytes = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: None,
            file,
        }])
        .unwrap();
        let files = AvroManifestReader.read_manifest(&bytes).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].content, DataFileContent::PositionDeletes);
        assert_eq!(files[0].file_path, "file:///tmp/pos.parquet");
    }

    #[test]
    fn accepts_equality_delete_data_file() {
        let mut file = sample_data_file("file:///tmp/eq.parquet");
        file.content = DataFileContent::EqualityDeletes;
        file.equality_ids = vec![1];
        let bytes = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file,
        }])
        .unwrap();
        let files = AvroManifestReader.read_manifest(&bytes).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].content, DataFileContent::EqualityDeletes);
        assert_eq!(files[0].equality_ids, vec![1]);
        assert_eq!(files[0].sequence_number, 1);
    }

    #[test]
    fn rejects_non_parquet_format() {
        let mut file = sample_data_file("file:///tmp/x.avro");
        file.file_format = IcebergFileFormat::Other;
        let bytes = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file,
        }])
        .unwrap();
        let error = AvroManifestReader.read_manifest(&bytes).unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Unsupported);
    }
}
