//! Iceberg query integration for M9.

pub mod avro_manifest;
pub mod json_manifest;
pub mod manifest;
pub mod meta;
pub mod provider;
pub mod rest;
pub mod sandbox;

#[cfg(test)]
mod sandbox_tests;
pub mod types;

pub use avro_manifest::{
    AvroManifestReader, ManifestEntryWrite, looks_like_avro, write_manifest_avro,
    write_manifest_list_avro,
};
pub use json_manifest::{parse_manifest_json, parse_manifest_list_json};
pub use manifest::{DefaultManifestReader, IcebergManifestReader, MemoryManifestReader};
pub use meta::{
    IcebergField, IcebergSchema, IcebergSnapshot, IcebergTableMetadata, iceberg_schema_to_arrow,
    parse_metadata_json,
};
pub use provider::{
    ExternalIcebergCatalogProvider, IcebergTableProvider, memory_table_provider, plan_data_files,
};
pub use rest::IcebergRestClient;
pub use sandbox::WarehouseSandbox;
pub use types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    PartitionFieldSummary,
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
/// Every local file read (\`metadata.json\`, manifest list, manifests, Parquet
/// data files) is canonicalized and confined to the warehouse sandbox.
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

    // Every local read is confined to a warehouse sandbox whose root comes only
    // from the explicitly configured `warehouse` property. For `iceberg_rest`
    // the sandbox is built before the REST response's `metadata-location` can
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
            // Every local file below is canonicalized and confined to the warehouse.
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
            // Local reads through a REST catalog require an explicitly configured,
            // non-empty warehouse; the sandbox root is never derived from the
            // server-provided metadata location.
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
                        // The metadata file the REST catalog pointed at must be inside too.
                        let _ =
                            sandbox.resolve_existing(location, &metadata_dir, "metadata.json")?;
                    }
                    bytes
                }
                rest::RestTableMetadata::Location { location } => {
                    // Validate the server-provided location against the configured
                    // warehouse before reading any bytes from it.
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
    let files = plan_data_files(&metadata, &reader, &manifest_list_bytes, &manifest_bytes)?;
    let files = files
        .into_iter()
        .map(|mut file| {
            let resolved = sandbox.resolve_existing(&file.file_path, &table_root, "data file")?;
            file.file_path = resolved.to_string_lossy().into_owned();
            Ok(file)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(IcebergTableProvider::with_sandbox(
        metadata.arrow_schema()?,
        files,
        sandbox,
        table_root,
    )?))
}
