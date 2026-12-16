//! Iceberg query integration for M9-1A.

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

pub use json_manifest::{parse_manifest_json, parse_manifest_list_json};
pub use manifest::{IcebergManifestReader, MemoryManifestReader};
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
};

/// Load an Iceberg filesystem table for M9-1A using metadata.json + JSON manifest stubs.
pub async fn load_filesystem_table(
    catalog: &dyn ferrolap_catalog::CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
) -> ferrolap_common::Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> {
    use std::sync::Arc;

    use crate::iceberg::meta::parse_metadata_json;
    use ferrolap_catalog::ExternalCatalogKind;
    use ferrolap_common::{Error, ErrorKind};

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
    let metadata = parse_metadata_json(&metadata_bytes)?;
    let snapshot = metadata
        .current_snapshot()
        .ok_or_else(|| Error::invalid_argument("Iceberg table has no current snapshot"))?;
    let manifest_list_path =
        sandbox.resolve_existing(&snapshot.manifest_list, &metadata_dir, "manifest list")?;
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
        .collect::<ferrolap_common::Result<Vec<_>>>()?;
    Ok(Arc::new(IcebergTableProvider::with_sandbox(
        metadata.arrow_schema()?,
        files,
        sandbox,
        table_root,
    )?))
}
