//! Iceberg query integration for M9.

pub mod avro_manifest;
pub mod json;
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
use std::path::{Path, PathBuf};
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

    let (metadata_bytes, location, warehouse) = match meta.kind {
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
            (metadata_bytes, None, Some(warehouse.clone()))
        }
        ExternalCatalogKind::IcebergRest => {
            let uri = meta.properties.get("uri").ok_or_else(|| {
                Error::invalid_argument(format!("external catalog '{catalog_name}' is missing uri"))
            })?;
            let client = IcebergRestClient::new(uri)?;
            let (metadata_bytes, location) = client
                .load_table_metadata(&[namespace.to_owned()], table)
                .await?;
            (
                metadata_bytes,
                location,
                meta.properties.get("warehouse").cloned(),
            )
        }
    };

    let metadata = parse_metadata_json(&metadata_bytes)?;
    let snapshot = metadata
        .current_snapshot()
        .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot"))?;

    // Sandbox root: the configured warehouse, or for a REST catalog without a
    // warehouse the table root derived from the metadata location.
    let (sandbox, table_root) = match meta.kind {
        ExternalCatalogKind::IcebergFilesystem => {
            let warehouse = warehouse.as_deref().unwrap_or_default();
            let sandbox = sandbox::WarehouseSandbox::new(warehouse)?;
            let table_root = sandbox.table_root(namespace, table)?;
            (sandbox, table_root)
        }
        ExternalCatalogKind::IcebergRest => {
            let derived_root = location
                .as_deref()
                .map(metadata_parent_root)
                .unwrap_or_else(|| strip_file_uri(&metadata.location));
            let root_text = match warehouse.as_deref() {
                Some(warehouse) => warehouse.to_owned(),
                None => derived_root.to_string_lossy().into_owned(),
            };
            let sandbox = sandbox::WarehouseSandbox::new(&root_text)?;
            let table_root = match warehouse.as_deref() {
                Some(_) => sandbox.table_root(namespace, table)?,
                None => std::fs::canonicalize(&derived_root).unwrap_or(derived_root),
            };
            if let Some(location) = location.as_deref() {
                // The metadata file the REST catalog pointed at must be inside too.
                let base = table_root.join("metadata");
                let _ = sandbox.resolve_existing(location, &base, "metadata.json")?;
            }
            (sandbox, table_root)
        }
    };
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

fn strip_file_uri(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("file://") {
        PathBuf::from(rest)
    } else {
        PathBuf::from(path)
    }
}

fn metadata_parent_root(metadata_location: &str) -> PathBuf {
    let path = strip_file_uri(metadata_location);
    path.parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| path.clone())
}
