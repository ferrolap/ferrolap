//! JSON manifest stubs for M9 tests (Avro is preferred; JSON remains for fixtures).

use std::collections::BTreeMap;

use serde_json::Value;

use ferrolap_common::{Error, Result};

use super::types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
};

fn string_or<'a>(obj: &'a Value, key: &str, default: &'a str) -> &'a str {
    obj.get(key).and_then(Value::as_str).unwrap_or(default)
}

fn optional_i32_json(obj: &Value, key: &str) -> Option<i32> {
    obj.get(key)
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
}

fn parse_partition_json(value: Option<&Value>) -> BTreeMap<String, String> {
    let Some(obj) = value.and_then(Value::as_object) else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        match v {
            Value::Null => {}
            Value::String(s) => {
                out.insert(k.clone(), s.clone());
            }
            Value::Bool(b) => {
                out.insert(k.clone(), b.to_string());
            }
            Value::Number(n) => {
                out.insert(k.clone(), n.to_string());
            }
            other => {
                out.insert(k.clone(), other.to_string());
            }
        }
    }
    out
}

/// Parse a JSON manifest-list stub.
pub fn parse_manifest_list_json(bytes: &[u8]) -> Result<Vec<ManifestFileEntry>> {
    let parsed = serde_json::from_slice::<Value>(bytes)
        .map_err(|error| Error::invalid_argument(format!("invalid manifest list JSON: {error}")))?;
    let entries = parsed
        .get("manifests")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            Error::invalid_argument("invalid manifest list JSON: missing manifests array")
        })?;
    let mut manifests = Vec::with_capacity(entries.len());
    for entry in entries {
        let manifest_path = entry
            .get("manifest_path")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::invalid_argument("invalid manifest list JSON: missing manifest_path")
            })?;
        manifests.push(ManifestFileEntry {
            manifest_path: manifest_path.to_owned(),
            manifest_length: entry
                .get("manifest_length")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            partition_spec_id: optional_i32_json(entry, "partition_spec_id").unwrap_or(0),
            content: match entry.get("content") {
                Some(Value::String(s)) if s.eq_ignore_ascii_case("deletes") => {
                    ManifestContent::Deletes
                }
                Some(Value::Number(n)) if n.as_i64() == Some(1) => ManifestContent::Deletes,
                _ => ManifestContent::Data,
            },
            sequence_number: entry
                .get("sequence_number")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            min_sequence_number: entry
                .get("min_sequence_number")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            added_snapshot_id: entry.get("added_snapshot_id").and_then(Value::as_i64),
            added_files_count: optional_i32_json(entry, "added_files_count"),
            existing_files_count: optional_i32_json(entry, "existing_files_count"),
            deleted_files_count: optional_i32_json(entry, "deleted_files_count"),
            partitions: Vec::new(),
        });
    }
    Ok(manifests)
}

/// Parse a JSON manifest stub.
pub fn parse_manifest_json(bytes: &[u8]) -> Result<Vec<DataFileEntry>> {
    let parsed = serde_json::from_slice::<Value>(bytes)
        .map_err(|error| Error::invalid_argument(format!("invalid manifest JSON: {error}")))?;
    let entries = parsed
        .get("files")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::invalid_argument("invalid manifest JSON: missing files array"))?;
    let mut files = Vec::with_capacity(entries.len());
    for file in entries {
        let file_path = file
            .get("file_path")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::invalid_argument("invalid manifest JSON: missing file_path"))?;
        let equality_ids = file
            .get("equality_ids")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_i64().and_then(|n| i32::try_from(n).ok()))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        files.push(DataFileEntry {
            content: match string_or(file, "content", "data")
                .to_ascii_lowercase()
                .as_str()
            {
                "position_deletes" => DataFileContent::PositionDeletes,
                "equality_deletes" => DataFileContent::EqualityDeletes,
                _ => DataFileContent::Data,
            },
            file_path: file_path.to_owned(),
            file_format: if string_or(file, "file_format", "parquet")
                .eq_ignore_ascii_case("parquet")
            {
                IcebergFileFormat::Parquet
            } else {
                IcebergFileFormat::Other
            },
            record_count: file
                .get("record_count")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            file_size_in_bytes: file
                .get("file_size_in_bytes")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            sequence_number: file
                .get("sequence_number")
                .and_then(Value::as_i64)
                .unwrap_or(0),
            equality_ids,
            partition: parse_partition_json(file.get("partition")),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
        });
    }
    if files
        .iter()
        .any(|file| file.file_format != IcebergFileFormat::Parquet)
    {
        return Err(Error::unsupported(
            "only Parquet Iceberg data files are supported in M9",
        ));
    }
    Ok(files)
}
