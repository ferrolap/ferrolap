//! Iceberg manifest reader trait and memory / JSON test double (M9-1A/1B/2B).

use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    parse_manifest_json, parse_manifest_list_json,
};
use ferrolap_common::{Error, Result};

use super::avro_manifest::{AvroManifestReader, looks_like_avro};

/// Reads Iceberg Avro manifest list / manifest bytes.
pub trait IcebergManifestReader: Send + Sync {
    /// Parse a manifest list.
    fn read_manifest_list(&self, bytes: &[u8]) -> Result<Vec<ManifestFileEntry>>;
    /// Parse a manifest.
    fn read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>>;
}

/// In-memory / static JSON test double. Avro bytes are delegated to AvroManifestReader.
#[derive(Clone, Debug, Default)]
pub struct MemoryManifestReader {
    /// Manifest list returned for any input when set.
    pub manifests: Vec<ManifestFileEntry>,
    /// Data files keyed by manifest path (or raw UTF-8 key).
    pub files_by_manifest: std::collections::BTreeMap<String, Vec<DataFileEntry>>,
}

impl IcebergManifestReader for MemoryManifestReader {
    fn read_manifest_list(&self, bytes: &[u8]) -> Result<Vec<ManifestFileEntry>> {
        if !self.manifests.is_empty() {
            if self
                .manifests
                .iter()
                .any(|entry| entry.content == ManifestContent::Deletes)
            {
                return Err(Error::unsupported(
                    "Iceberg delete manifests are unsupported in M9",
                ));
            }
            return Ok(self.manifests.clone());
        }
        if looks_like_avro(bytes) {
            return AvroManifestReader.read_manifest_list(bytes);
        }
        if bytes.first().is_some_and(|b| *b == b'{' || *b == b'[') {
            return parse_manifest_list_json(bytes);
        }
        Err(Error::invalid_argument(
            "expected Iceberg Avro or JSON manifest list bytes",
        ))
    }

    fn read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>> {
        let key = String::from_utf8_lossy(bytes).into_owned();
        if let Some(files) = self.files_by_manifest.get(&key).cloned() {
            return validate_data_files(files);
        }
        if looks_like_avro(bytes) {
            return AvroManifestReader.read_manifest(bytes);
        }
        if bytes.first().is_some_and(|b| *b == b'{' || *b == b'[') {
            return parse_manifest_json(bytes);
        }
        Err(Error::invalid_argument(
            "expected Iceberg Avro or JSON manifest bytes",
        ))
    }
}

/// Default reader used by external catalog load paths (Avro first, JSON fallback).
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultManifestReader;

impl IcebergManifestReader for DefaultManifestReader {
    fn read_manifest_list(&self, bytes: &[u8]) -> Result<Vec<ManifestFileEntry>> {
        if looks_like_avro(bytes) {
            AvroManifestReader.read_manifest_list(bytes)
        } else {
            MemoryManifestReader::default().read_manifest_list(bytes)
        }
    }

    fn read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>> {
        if looks_like_avro(bytes) {
            AvroManifestReader.read_manifest(bytes)
        } else {
            MemoryManifestReader::default().read_manifest(bytes)
        }
    }
}

fn validate_data_files(files: Vec<DataFileEntry>) -> Result<Vec<DataFileEntry>> {
    if files
        .iter()
        .any(|file| file.content != DataFileContent::Data)
    {
        return Err(Error::unsupported(
            "Iceberg delete files are unsupported in M9",
        ));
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

/// Apply Iceberg v2 sequence_number inheritance: entry-level `i64::MIN` sentinel
/// (Avro null) is replaced by the owning ManifestFileEntry.sequence_number.
pub fn apply_inherited_sequence_numbers(manifest: &ManifestFileEntry, files: &mut [DataFileEntry]) {
    for file in files {
        if file.sequence_number == i64::MIN {
            file.sequence_number = manifest.sequence_number;
        }
    }
}
