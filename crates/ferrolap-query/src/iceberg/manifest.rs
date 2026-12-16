//! Iceberg manifest reader trait and memory / JSON test double (M9-1A).

use ferrolap_common::{Error, Result};
use ferrolap_storage_api::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    parse_manifest_json, parse_manifest_list_json,
};

/// Reads Iceberg Avro manifest list / manifest bytes.
pub trait IcebergManifestReader: Send + Sync {
    /// Parse a manifest list.
    fn read_manifest_list(&self, bytes: &[u8]) -> Result<Vec<ManifestFileEntry>>;
    /// Parse a manifest.
    fn read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>>;
}

/// In-memory / static JSON test double used until apache-avro lands in M9-1B.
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
                    "Iceberg delete manifests are unsupported in M9-1A",
                ));
            }
            return Ok(self.manifests.clone());
        }
        if bytes.first().is_some_and(|b| *b == b'{' || *b == b'[') {
            return parse_manifest_list_json(bytes);
        }
        Err(Error::unsupported(
            "Avro Iceberg manifest list reading requires M9-1B (apache-avro)",
        ))
    }

    fn read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>> {
        let key = String::from_utf8_lossy(bytes).into_owned();
        if let Some(files) = self.files_by_manifest.get(&key).cloned() {
            return validate_data_files(files);
        }
        if bytes.first().is_some_and(|b| *b == b'{' || *b == b'[') {
            return parse_manifest_json(bytes);
        }
        Err(Error::unsupported(
            "Avro Iceberg manifest reading requires M9-1B (apache-avro)",
        ))
    }
}

fn validate_data_files(files: Vec<DataFileEntry>) -> Result<Vec<DataFileEntry>> {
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
