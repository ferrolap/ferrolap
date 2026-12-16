//! Iceberg query integration for M9.

pub mod avro_manifest;
pub mod manifest;
pub mod provider;

pub use avro_manifest::{
    AvroManifestReader, ManifestEntryWrite, looks_like_avro, write_manifest_avro,
    write_manifest_list_avro,
};
pub use manifest::{DefaultManifestReader, IcebergManifestReader, MemoryManifestReader};
pub use provider::{
    ExternalIcebergCatalogProvider, IcebergTableProvider, memory_table_provider, plan_data_files,
};

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::catalog::TableProvider;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind};
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_storage_api::iceberg::{IcebergRestClient, parse_metadata_json};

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

    let (metadata_bytes, table_root) = match meta.kind {
        ExternalCatalogKind::IcebergFilesystem => {
            let warehouse = meta.properties.get("warehouse").ok_or_else(|| {
                Error::invalid_argument(format!(
                    "external catalog '{catalog_name}' is missing warehouse"
                ))
            })?;
            let table_root = PathBuf::from(warehouse).join(namespace).join(table);
            let metadata_path = table_root.join("metadata").join("v1.metadata.json");
            let metadata_bytes = std::fs::read(&metadata_path).map_err(|error| {
                Error::new(
                    ErrorKind::TableNotFound,
                    format!(
                        "Iceberg table '{catalog_name}.{namespace}.{table}' metadata not found at {}: {error}",
                        metadata_path.display()
                    ),
                )
            })?;
            (metadata_bytes, Some(table_root))
        }
        ExternalCatalogKind::IcebergRest => {
            let uri = meta.properties.get("uri").ok_or_else(|| {
                Error::invalid_argument(format!("external catalog '{catalog_name}' is missing uri"))
            })?;
            let client = IcebergRestClient::new(uri)?;
            let (metadata_bytes, location) = client
                .load_table_metadata(&[namespace.to_owned()], table)
                .await?;
            let root = location.as_deref().map(metadata_parent_root);
            (metadata_bytes, root)
        }
    };

    let metadata = parse_metadata_json(&metadata_bytes)?;
    let snapshot = metadata
        .current_snapshot()
        .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot"))?;
    let manifest_list_path = resolve_metadata_path(
        &snapshot.manifest_list,
        table_root.as_deref(),
        &metadata.location,
    );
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
        let path = resolve_metadata_path(
            &manifest.manifest_path,
            table_root.as_deref(),
            &metadata.location,
        );
        let bytes = std::fs::read(&path).map_err(|error| {
            Error::invalid_argument(format!("cannot read manifest {}: {error}", path.display()))
        })?;
        manifest_bytes.insert(manifest.manifest_path.clone(), bytes);
    }
    let files = plan_data_files(&metadata, &reader, &manifest_list_bytes, &manifest_bytes)?;
    Ok(Arc::new(IcebergTableProvider::new(
        metadata.arrow_schema()?,
        files,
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

fn resolve_metadata_path(raw: &str, table_root: Option<&Path>, table_location: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("file://") {
        return PathBuf::from(rest);
    }
    if raw.starts_with('/') {
        return PathBuf::from(raw);
    }
    if let Some(root) = table_root {
        return root.join("metadata").join(raw);
    }
    let location = strip_file_uri(table_location);
    location.join("metadata").join(raw)
}
