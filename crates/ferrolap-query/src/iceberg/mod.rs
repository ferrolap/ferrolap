//! Iceberg query integration for M9-1A.

pub mod manifest;
pub mod provider;

pub use manifest::{IcebergManifestReader, MemoryManifestReader};
pub use provider::{
    ExternalIcebergCatalogProvider, IcebergTableProvider, memory_table_provider, plan_data_files,
};

/// Load an Iceberg filesystem table for M9-1A using metadata.json + JSON manifest stubs.
pub async fn load_filesystem_table(
    catalog: &dyn ferrolap_catalog::CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
) -> ferrolap_common::Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> {
    use std::sync::Arc;

    use ferrolap_catalog::ExternalCatalogKind;
    use ferrolap_common::{Error, ErrorKind};
    use ferrolap_storage_api::iceberg::parse_metadata_json;

    use manifest::MemoryManifestReader;
    use provider::{IcebergTableProvider, plan_data_files};

    let meta = catalog
        .get_external_catalog(catalog_name)
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DatabaseNotFound,
                format!("external catalog '{catalog_name}' not found"),
            )
        })?;
    if meta.kind != ExternalCatalogKind::IcebergFilesystem {
        return Err(Error::unsupported(
            "Iceberg REST table load in queries requires a resolved metadata location; use filesystem catalogs in M9-1A tests",
        ));
    }
    let warehouse = meta.properties.get("warehouse").ok_or_else(|| {
        Error::invalid_argument(format!(
            "external catalog '{catalog_name}' is missing warehouse"
        ))
    })?;
    let table_root = std::path::PathBuf::from(warehouse)
        .join(namespace)
        .join(table);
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
    let metadata = parse_metadata_json(&metadata_bytes)?;
    let snapshot = metadata
        .current_snapshot()
        .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot"))?;
    let manifest_list_path = if let Some(rest) = snapshot.manifest_list.strip_prefix("file://") {
        std::path::PathBuf::from(rest)
    } else if snapshot.manifest_list.starts_with('/') {
        std::path::PathBuf::from(&snapshot.manifest_list)
    } else {
        table_root.join("metadata").join(&snapshot.manifest_list)
    };
    let manifest_list_bytes = std::fs::read(&manifest_list_path).map_err(|error| {
        Error::invalid_argument(format!(
            "cannot read manifest list {}: {error}",
            manifest_list_path.display()
        ))
    })?;
    let reader = MemoryManifestReader::default();
    let manifests = reader.read_manifest_list(&manifest_list_bytes)?;
    let mut manifest_bytes = std::collections::BTreeMap::new();
    for manifest in &manifests {
        let path = if let Some(rest) = manifest.manifest_path.strip_prefix("file://") {
            std::path::PathBuf::from(rest)
        } else if manifest.manifest_path.starts_with('/') {
            std::path::PathBuf::from(&manifest.manifest_path)
        } else {
            table_root.join("metadata").join(&manifest.manifest_path)
        };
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
