//! JSON manifest stubs for M9-1A tests (Avro arrives in M9-1B).

use serde::Deserialize;

use ferrolap_common::{Error, Result};

use super::types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
};

#[derive(Debug, Deserialize)]
struct ManifestListJson {
    manifests: Vec<ManifestJson>,
}

#[derive(Debug, Deserialize)]
struct ManifestJson {
    manifest_path: String,
    #[serde(default)]
    content: String,
}

#[derive(Debug, Deserialize)]
struct ManifestFilesJson {
    files: Vec<DataFileJson>,
}

#[derive(Debug, Deserialize)]
struct DataFileJson {
    #[serde(default = "data_content")]
    content: String,
    file_path: String,
    #[serde(default = "parquet_format")]
    file_format: String,
    #[serde(default)]
    record_count: i64,
    #[serde(default)]
    file_size_in_bytes: i64,
}

fn data_content() -> String {
    "data".to_owned()
}

fn parquet_format() -> String {
    "parquet".to_owned()
}

/// Parse a JSON manifest-list stub.
pub fn parse_manifest_list_json(bytes: &[u8]) -> Result<Vec<ManifestFileEntry>> {
    let parsed: ManifestListJson = serde_json::from_slice(bytes)
        .map_err(|error| Error::invalid_argument(format!("invalid manifest list JSON: {error}")))?;
    let manifests = parsed
        .manifests
        .into_iter()
        .map(|entry| ManifestFileEntry {
            manifest_path: entry.manifest_path,
            manifest_length: 0,
            partition_spec_id: 0,
            content: if entry.content.eq_ignore_ascii_case("deletes") {
                ManifestContent::Deletes
            } else {
                ManifestContent::Data
            },
            added_files_count: None,
            existing_files_count: None,
            deleted_files_count: None,
            partitions: Vec::new(),
        })
        .collect::<Vec<_>>();
    if manifests
        .iter()
        .any(|entry| entry.content == ManifestContent::Deletes)
    {
        return Err(Error::unsupported(
            "Iceberg delete manifests are unsupported in M9-1A",
        ));
    }
    Ok(manifests)
}

/// Parse a JSON manifest stub.
pub fn parse_manifest_json(bytes: &[u8]) -> Result<Vec<DataFileEntry>> {
    let parsed: ManifestFilesJson = serde_json::from_slice(bytes)
        .map_err(|error| Error::invalid_argument(format!("invalid manifest JSON: {error}")))?;
    let files = parsed
        .files
        .into_iter()
        .map(|file| DataFileEntry {
            content: match file.content.to_ascii_lowercase().as_str() {
                "position_deletes" => DataFileContent::PositionDeletes,
                "equality_deletes" => DataFileContent::EqualityDeletes,
                _ => DataFileContent::Data,
            },
            file_path: file.file_path,
            file_format: if file.file_format.eq_ignore_ascii_case("parquet") {
                IcebergFileFormat::Parquet
            } else {
                IcebergFileFormat::Other
            },
            record_count: file.record_count,
            file_size_in_bytes: file.file_size_in_bytes,
            partition: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
        })
        .collect::<Vec<_>>();
    if files
        .iter()
        .any(|file| file.content != DataFileContent::Data)
    {
        return Err(Error::unsupported(
            "Iceberg delete files are unsupported in M9-1A",
        ));
    }
    if files
        .iter()
        .any(|file| file.file_format != IcebergFileFormat::Parquet)
    {
        return Err(Error::unsupported(
            "only Parquet Iceberg data files are supported in M9-1A",
        ));
    }
    Ok(files)
}
