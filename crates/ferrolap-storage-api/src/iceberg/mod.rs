//! Iceberg read-only helpers for M9 (metadata, manifests, REST).

pub mod json_manifest;
pub mod meta;
pub mod rest;
pub mod types;

pub use json_manifest::{parse_manifest_json, parse_manifest_list_json};
pub use meta::{
    IcebergField, IcebergSchema, IcebergSnapshot, IcebergTableMetadata, iceberg_schema_to_arrow,
    parse_metadata_json,
};
pub use rest::IcebergRestClient;
pub use types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    PartitionFieldSummary,
};
