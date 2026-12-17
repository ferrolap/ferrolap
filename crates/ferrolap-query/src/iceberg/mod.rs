//! Iceberg query integration for M9.

pub mod avro_manifest;
pub mod deletes;
pub mod json_manifest;
pub mod manifest;
pub mod meta;
pub mod provider;
pub mod rest;
pub mod s3_sandbox;
pub mod sandbox;
pub mod stats;
pub mod store;

#[cfg(test)]
mod fake_s3;
#[cfg(test)]
mod m9_2b_tests;
#[cfg(test)]
mod s3_e2e_tests;
#[cfg(test)]
mod sandbox_tests;
pub mod types;

pub use avro_manifest::{
    AvroManifestReader, ManifestEntryWrite, looks_like_avro, write_manifest_avro,
    write_manifest_list_avro,
};
pub use json_manifest::{parse_manifest_json, parse_manifest_list_json};
pub use manifest::{DefaultManifestReader, IcebergManifestReader, MemoryManifestReader};
pub use deletes::{DeletePlan, delete_applies};
pub use manifest::apply_inherited_sequence_numbers;
pub use meta::{
    IcebergField, IcebergPartitionField, IcebergPartitionSpec, IcebergSchema, IcebergSnapshot,
    IcebergTableMetadata, iceberg_schema_to_arrow, parse_metadata_json,
};
pub use provider::{
    ExternalIcebergCatalogProvider, IcebergTableProvider, PlannedIcebergFiles,
    memory_table_provider, plan_data_files, plan_scan_files,
};
pub use stats::{PrunedFiles, decode_bound, encode_bound_i64, encode_bound_string, prune_files};
pub use rest::IcebergRestClient;
pub use s3_sandbox::{S3Location, S3WarehouseSandbox};
pub use sandbox::WarehouseSandbox;
pub use store::{IcebergObjectReader, MAX_METADATA_OBJECT_BYTES, ResolvedLocation, wants_s3_backend};
pub use types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    PartitionFieldSummary, PruneMetrics,
};

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind};
use ferrolap_common::{Error, ErrorKind, Result};

/// Load an Iceberg table from an external catalog (filesystem or REST).
pub async fn load_filesystem_table(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
) -> Result<Arc<dyn TableProvider>> {
    load_external_table(catalog, catalog_name, namespace, table).await
}

/// Load an Iceberg external table using Avro manifests when present.
///
/// Local reads are confined to \`WarehouseSandbox\`; S3/MinIO reads are confined
/// to \`S3WarehouseSandbox\` and go through \`IcebergObjectReader\`.
pub async fn load_external_table(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
) -> Result<Arc<dyn TableProvider>> {
    let meta = catalog
        .get_external_catalog(catalog_name)
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DatabaseNotFound,
                format!("external catalog '{catalog_name}' not found"),
            )
        })?;
    // Namespace / table names must be single safe path segments for every kind.
    sandbox::WarehouseSandbox::check_segment("namespace", namespace)?;
    sandbox::WarehouseSandbox::check_segment("table", table)?;

    let use_s3 = wants_s3_backend(&meta.properties);
    if use_s3 {
        load_external_table_s3(catalog_name, namespace, table, &meta).await
    } else {
        load_external_table_local(catalog_name, namespace, table, &meta).await
    }
}

async fn load_external_table_local(
    catalog_name: &str,
    namespace: &str,
    table: &str,
    meta: &ferrolap_catalog::ExternalCatalogMeta,
) -> Result<Arc<dyn TableProvider>> {
    // Every local read is confined to a warehouse sandbox whose root comes only
    // from the explicitly configured \`warehouse\` property. For \`iceberg_rest\`
    // the sandbox is built before the REST response's \`metadata-location\` can
    // cause any local file read.
    let (metadata_bytes, sandbox, table_root) = match meta.kind {
        ExternalCatalogKind::IcebergFilesystem => {
            let warehouse = meta.properties.get("warehouse").ok_or_else(|| {
                Error::invalid_argument(format!(
                    "external catalog '{catalog_name}' is missing warehouse"
                ))
            })?;
            let sandbox = sandbox::WarehouseSandbox::new(warehouse)?;
            let table_root = sandbox.table_root(namespace, table)?;
            let metadata_dir = table_root.join("metadata");
            let metadata_path = metadata_dir.join("v1.metadata.json");
            let metadata_read_path = if metadata_path.exists() {
                sandbox.resolve_existing(
                    &metadata_path.to_string_lossy(),
                    &metadata_dir,
                    "metadata.json",
                )?
            } else {
                metadata_path.clone()
            };
            let metadata_bytes = std::fs::read(&metadata_read_path).map_err(|error| {
                Error::new(
                    ErrorKind::TableNotFound,
                    format!(
                        "Iceberg table '{catalog_name}.{namespace}.{table}' metadata not found at {}: {error}",
                        metadata_path.display()
                    ),
                )
            })?;
            (metadata_bytes, sandbox, table_root)
        }
        ExternalCatalogKind::IcebergRest => {
            let uri = meta.properties.get("uri").ok_or_else(|| {
                Error::invalid_argument(format!("external catalog '{catalog_name}' is missing uri"))
            })?;
            let warehouse = meta
                .properties
                .get("warehouse")
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    Error::invalid_argument(format!(
                        "external catalog '{catalog_name}' of type iceberg_rest requires an explicit warehouse property for local reads"
                    ))
                })?;
            let sandbox = sandbox::WarehouseSandbox::new(warehouse)?;
            let table_root = sandbox.table_root(namespace, table)?;
            let metadata_dir = table_root.join("metadata");
            let client = IcebergRestClient::new(uri)?;
            let loaded = client
                .load_table_metadata(&[namespace.to_owned()], table)
                .await?;
            let metadata_bytes = match loaded {
                rest::RestTableMetadata::Inline { bytes, location } => {
                    if let Some(location) = location.as_deref() {
                        let _ =
                            sandbox.resolve_existing(location, &metadata_dir, "metadata.json")?;
                    }
                    bytes
                }
                rest::RestTableMetadata::Location { location } => {
                    let path =
                        sandbox.resolve_existing(&location, &metadata_dir, "metadata.json")?;
                    std::fs::read(&path).map_err(|error| {
                        Error::new(
                            ErrorKind::TableNotFound,
                            format!(
                                "Iceberg REST metadata not found at {}: {error}",
                                path.display()
                            ),
                        )
                    })?
                }
            };
            (metadata_bytes, sandbox, table_root)
        }
    };

    let metadata = parse_metadata_json(&metadata_bytes)?;
    let snapshot = metadata
        .current_snapshot()
        .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot"))?;

    let metadata_dir = table_root.join("metadata");

    let manifest_list_path =
        sandbox.resolve_existing(&snapshot.manifest_list, &metadata_dir, "manifest list")?;
    let manifest_list_bytes = std::fs::read(&manifest_list_path).map_err(|error| {
        Error::invalid_argument(format!(
            "cannot read manifest list {}: {error}",
            manifest_list_path.display()
        ))
    })?;
    let reader = DefaultManifestReader;
    let manifests = reader.read_manifest_list(&manifest_list_bytes)?;
    let mut manifest_bytes = BTreeMap::new();
    for manifest in &manifests {
        let path = sandbox.resolve_existing(&manifest.manifest_path, &metadata_dir, "manifest")?;
        let bytes = std::fs::read(&path).map_err(|error| {
            Error::invalid_argument(format!("cannot read manifest {}: {error}", path.display()))
        })?;
        manifest_bytes.insert(manifest.manifest_path.clone(), bytes);
    }
    let mut planned = plan_scan_files(&metadata, &reader, &manifest_list_bytes, &manifest_bytes)?;
    for file in planned
        .data_files
        .iter_mut()
        .chain(planned.delete_files.iter_mut())
    {
        let resolved = sandbox.resolve_existing(&file.file_path, &table_root, "data file")?;
        file.file_path = resolved.to_string_lossy().into_owned();
    }
    for files in planned.files_by_manifest.values_mut() {
        for file in files.iter_mut() {
            let resolved = sandbox.resolve_existing(&file.file_path, &table_root, "data file")?;
            file.file_path = resolved.to_string_lossy().into_owned();
        }
    }
    Ok(Arc::new(IcebergTableProvider::with_sandbox(
        metadata,
        planned,
        sandbox,
        table_root,
    )?))
}

async fn load_external_table_s3(
    catalog_name: &str,
    namespace: &str,
    table: &str,
    meta: &ferrolap_catalog::ExternalCatalogMeta,
) -> Result<Arc<dyn TableProvider>> {
    // S3 warehouse always requires an explicit warehouse (+ storage.*). For
    // iceberg_rest the sandbox is built before any server-provided location is
    // read, matching the M9-1B B1/B2 local-path guarantees.
    let warehouse = meta
        .properties
        .get("warehouse")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            Error::invalid_argument(format!(
                "external catalog '{catalog_name}' requires an explicit warehouse property for S3 reads"
            ))
        })?;
    let _ = warehouse; // validated again inside s3_from_properties
    let reader = IcebergObjectReader::s3_from_properties(&meta.properties)?;
    let table_root = reader.table_root(namespace, table)?;
    let metadata_dir = match &table_root {
        ResolvedLocation::S3(loc) => {
            let mut segs = loc.key_segments.clone();
            segs.push("metadata".to_owned());
            ResolvedLocation::S3(S3Location {
                bucket: loc.bucket.clone(),
                key_segments: segs,
            })
        }
        ResolvedLocation::Local(_) => {
            return Err(Error::invalid_argument(
                "internal error: S3 catalog produced a local table root",
            ));
        }
    };

    let metadata_bytes = match meta.kind {
        ExternalCatalogKind::IcebergFilesystem => {
            let metadata_uri = match &metadata_dir {
                ResolvedLocation::S3(loc) => format!("{}/v1.metadata.json", loc.to_uri()),
                ResolvedLocation::Local(_) => unreachable!(),
            };
            reader
                .read_bytes_limited(
                    &metadata_uri,
                    &metadata_dir,
                    "metadata.json",
                    Some(MAX_METADATA_OBJECT_BYTES),
                )
                .await
                .map_err(|error| {
                    Error::new(
                        ErrorKind::TableNotFound,
                        format!(
                            "Iceberg table '{catalog_name}.{namespace}.{table}' metadata not found: {error}"
                        ),
                    )
                })?
        }
        ExternalCatalogKind::IcebergRest => {
            let uri = meta.properties.get("uri").ok_or_else(|| {
                Error::invalid_argument(format!("external catalog '{catalog_name}' is missing uri"))
            })?;
            let client = IcebergRestClient::new(uri)?;
            let loaded = client
                .load_table_metadata(&[namespace.to_owned()], table)
                .await?;
            match loaded {
                rest::RestTableMetadata::Inline { bytes, location } => {
                    if let Some(location) = location.as_deref() {
                        let _ =
                            reader.resolve_in_sandbox(location, &metadata_dir, "metadata.json")?;
                    }
                    bytes.into()
                }
                rest::RestTableMetadata::Location { location } => {
                    // Validate server-provided location against the configured
                    // S3 warehouse before reading any bytes from it.
                    reader
                        .read_bytes(&location, &metadata_dir, "metadata.json")
                        .await
                        .map_err(|error| {
                            Error::new(
                                ErrorKind::TableNotFound,
                                format!("Iceberg REST metadata not found: {error}"),
                            )
                        })?
                }
            }
        }
    };

    let metadata = parse_metadata_json(&metadata_bytes)?;
    let snapshot = metadata
        .current_snapshot()
        .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot"))?;

    let manifest_list_bytes = reader
        .read_bytes_limited(
            &snapshot.manifest_list,
            &metadata_dir,
            "manifest list",
            Some(MAX_METADATA_OBJECT_BYTES),
        )
        .await?;
    let list_reader = DefaultManifestReader;
    let manifests = list_reader.read_manifest_list(&manifest_list_bytes)?;
    let mut manifest_bytes = BTreeMap::new();
    for manifest in &manifests {
        let bytes = reader
            .read_bytes_limited(
                &manifest.manifest_path,
                &metadata_dir,
                "manifest",
                Some(MAX_METADATA_OBJECT_BYTES),
            )
            .await?;
        manifest_bytes.insert(manifest.manifest_path.clone(), bytes.to_vec());
    }
    let mut planned = plan_scan_files(
        &metadata,
        &list_reader,
        &manifest_list_bytes,
        &manifest_bytes,
    )?;
    for file in planned
        .data_files
        .iter_mut()
        .chain(planned.delete_files.iter_mut())
    {
        let resolved = reader.resolve_in_sandbox(&file.file_path, &table_root, "data file")?;
        file.file_path = resolved.display();
    }
    for files in planned.files_by_manifest.values_mut() {
        for file in files.iter_mut() {
            let resolved = reader.resolve_in_sandbox(&file.file_path, &table_root, "data file")?;
            file.file_path = resolved.display();
        }
    }
    Ok(Arc::new(IcebergTableProvider::with_object_reader(
        metadata,
        planned,
        reader,
        table_root,
    )?))
}
