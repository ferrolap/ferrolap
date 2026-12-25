//! Iceberg query integration for M9.

pub mod avro_manifest;
pub mod browse;
pub mod cache;
mod deletes;
pub mod json_manifest;
pub mod manifest;
pub mod meta;
pub mod metadata_tables;
pub mod provider;
pub mod rest;
pub mod s3_sandbox;
pub mod sandbox;
pub mod stats;
pub mod store;
pub mod version;

#[cfg(test)]
mod fake_s3;
#[cfg(test)]
mod m9_2b_tests;
#[cfg(test)]
mod m9_2c_cache_e2e_tests;
#[cfg(test)]
mod m9_2c_tests;
#[cfg(test)]
mod m9_3a_tests;
#[cfg(test)]
mod m9_5a_tests;
#[cfg(test)]
mod m9_6a_tests;
#[cfg(test)]
mod m9_8a_tls_oauth_tests;
#[cfg(test)]
mod s3_e2e_tests;
#[cfg(test)]
mod sandbox_tests;
mod schema_evolution;
pub mod types;

pub use avro_manifest::{
    AvroManifestReader, ManifestEntryWrite, looks_like_avro, write_manifest_avro,
    write_manifest_avro_partitioned, write_manifest_list_avro,
};
pub use browse::{
    CREDENTIAL_ONLY_MESSAGE, check_rest_auth, external_metadata_table_schema,
    external_table_schema, is_credential_only_rest, list_external_catalog_tables,
    list_external_namespaces, list_external_tables,
};
pub use cache::{
    IcebergMetadataCache, TABLE_LOCATION_MAX_ENTRIES, TABLE_LOCATION_TTL, global_cache,
    invalidate_catalog,
};
pub use json_manifest::{parse_manifest_json, parse_manifest_list_json};
pub use manifest::apply_inherited_sequence_numbers;
pub use manifest::{DefaultManifestReader, IcebergManifestReader, MemoryManifestReader};
pub use meta::{
    IcebergField, IcebergPartitionField, IcebergPartitionSpec, IcebergRef, IcebergSchema,
    IcebergSnapshot, IcebergSnapshotLogEntry, IcebergTableMetadata, SnapshotSelector,
    iceberg_schema_to_arrow, parse_metadata_json,
};
pub use metadata_tables::{MetadataTableKind, metadata_table_schema, split_metadata_table_suffix};
pub use provider::{
    ExternalIcebergCatalogProvider, IcebergTableProvider, PlannedIcebergFiles,
    memory_table_provider, plan_data_files, plan_scan_files,
};
pub use rest::IcebergRestClient;
pub use s3_sandbox::{S3Location, S3WarehouseSandbox};
pub use sandbox::WarehouseSandbox;
pub use stats::{PrunedFiles, decode_bound, encode_bound_i64, encode_bound_string, prune_files};
pub use store::{
    IcebergObjectReader, MAX_METADATA_OBJECT_BYTES, ResolvedLocation, wants_s3_backend,
};
pub use types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    PartitionFieldSummary, PruneMetrics,
};
pub use version::{parse_metadata_version, pick_metadata_filename};

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use datafusion::catalog::TableProvider;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind};
use ferrolap_common::{Error, ErrorKind, Result};

use cache::{ImmutableObjectKey, TableLocationEntry, table_key};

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
    load_external_table_at(
        catalog,
        catalog_name,
        namespace,
        table,
        SnapshotSelector::Current,
    )
    .await
}

/// Load an Iceberg external table at a specific snapshot (M9-3B).
pub async fn load_external_table_at(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
    selector: SnapshotSelector,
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
    // M9-4B §3.1 第 6 条：已持久化的只含 credential 的 REST 目录在访问时报错，不做匿名请求。
    browse::check_rest_auth(&meta)?;

    let use_s3 = wants_s3_backend(&meta.properties);
    if use_s3 {
        load_external_table_s3(catalog_name, namespace, table, &meta, selector).await
    } else {
        load_external_table_local(catalog_name, namespace, table, &meta, selector).await
    }
}

/// 本地（或本地 warehouse 的 REST）路径：读取当前 metadata.json 字节，并返回沙箱与表根目录。
///
/// 与普通外部表加载共用同一套 warehouse 沙箱、REST 访问与缓存规则。
async fn load_external_metadata_local(
    catalog_name: &str,
    namespace: &str,
    table: &str,
    meta: &ferrolap_catalog::ExternalCatalogMeta,
) -> Result<(Vec<u8>, sandbox::WarehouseSandbox, std::path::PathBuf)> {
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
            let tk = table_key(catalog_name, Some(meta.id), warehouse, namespace, table);
            let metadata_bytes = if let Some(cached) = cache::global_cache().get_table_location(&tk)
            {
                cached
                    .metadata_bytes
                    .map(|b| b.to_vec())
                    .ok_or_else(|| Error::internal("table location cache missing metadata bytes"))?
            } else {
                let metadata_path = resolve_local_metadata_path(&sandbox, &metadata_dir)?;
                let loc = metadata_path.to_string_lossy().into_owned();
                let metadata_bytes = cached_local_bytes(
                    catalog_name,
                    &loc,
                    &metadata_path,
                    "metadata.json",
                )
                .map_err(|error| {
                    Error::new(
                        ErrorKind::TableNotFound,
                        format!(
                            "Iceberg table '{catalog_name}.{namespace}.{table}' metadata not found at {loc}: {error}"
                        ),
                    )
                })?;
                remember_table_location(
                    catalog_name,
                    Some(meta.id),
                    warehouse,
                    namespace,
                    table,
                    Some(loc),
                    Some(Bytes::copy_from_slice(&metadata_bytes)),
                );
                metadata_bytes
            };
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
            let tk = table_key(catalog_name, Some(meta.id), warehouse, namespace, table);
            let metadata_bytes = if let Some(bytes) = cache::global_cache()
                .get_table_location(&tk)
                .and_then(|entry| entry.metadata_bytes)
            {
                bytes.to_vec()
            } else {
                let _ = uri;
                let client = rest_client(catalog_name, &meta.properties)?;
                let loaded = client
                    .load_table_metadata(&[namespace.to_owned()], table)
                    .await?;
                let (metadata_bytes, meta_loc) = match loaded {
                    rest::RestTableMetadata::Inline { bytes, location } => {
                        let meta_loc = if let Some(location) = location.as_deref() {
                            let path = sandbox.resolve_existing(
                                location,
                                &metadata_dir,
                                "metadata.json",
                            )?;
                            let loc = path.to_string_lossy().into_owned();
                            cache::global_cache().put_immutable(
                                ImmutableObjectKey {
                                    catalog_name: catalog_name.to_owned(),
                                    location: loc.clone(),
                                },
                                cache::ImmutableObjectEntry {
                                    bytes: Bytes::copy_from_slice(&bytes),
                                },
                            );
                            Some(loc)
                        } else {
                            None
                        };
                        (bytes, meta_loc)
                    }
                    rest::RestTableMetadata::Location { location } => {
                        let path =
                            sandbox.resolve_existing(&location, &metadata_dir, "metadata.json")?;
                        let loc = path.to_string_lossy().into_owned();
                        let bytes = cached_local_bytes(catalog_name, &loc, &path, "metadata.json")?;
                        (bytes, Some(loc))
                    }
                };
                remember_table_location(
                    catalog_name,
                    Some(meta.id),
                    warehouse,
                    namespace,
                    table,
                    meta_loc,
                    Some(Bytes::copy_from_slice(&metadata_bytes)),
                );
                metadata_bytes
            };
            (metadata_bytes, sandbox, table_root)
        }
    };
    Ok((metadata_bytes, sandbox, table_root))
}

async fn load_external_table_local(
    catalog_name: &str,
    namespace: &str,
    table: &str,
    meta: &ferrolap_catalog::ExternalCatalogMeta,
    selector: SnapshotSelector,
) -> Result<Arc<dyn TableProvider>> {
    let (metadata_bytes, sandbox, table_root) =
        load_external_metadata_local(catalog_name, namespace, table, meta).await?;

    let metadata = parse_metadata_json(&metadata_bytes)?;
    // Snapshot selection happens after metadata load/cache so TableCacheKey stays
    // snapshot-agnostic (M9-3B): AS OF reuses the cached metadata pointer.
    let snapshot = metadata.select_snapshot(selector)?;

    let metadata_dir = table_root.join("metadata");

    let manifest_list_path =
        sandbox.resolve_existing(&snapshot.manifest_list, &metadata_dir, "manifest list")?;
    let ml_loc = manifest_list_path.to_string_lossy().into_owned();
    let manifest_list_bytes =
        cached_local_bytes(catalog_name, &ml_loc, &manifest_list_path, "manifest list")?;
    let reader = DefaultManifestReader;
    let manifests = reader.read_manifest_list(&manifest_list_bytes)?;
    let mut manifest_bytes = BTreeMap::new();
    for manifest in &manifests {
        let path = sandbox.resolve_existing(&manifest.manifest_path, &metadata_dir, "manifest")?;
        let loc = path.to_string_lossy().into_owned();
        let bytes = cached_local_bytes(catalog_name, &loc, &path, "manifest")?;
        manifest_bytes.insert(manifest.manifest_path.clone(), bytes);
    }
    let mut planned = plan_scan_files(&metadata, &reader, &manifest_list_bytes, &manifest_bytes)?;
    for file in planned.data_files.iter_mut() {
        let resolved = sandbox.resolve_existing(&file.file_path, &table_root, "data file")?;
        file.file_path = resolved.to_string_lossy().into_owned();
    }
    for files in planned.files_by_manifest.values_mut() {
        for file in files.iter_mut() {
            let resolved = sandbox.resolve_existing(&file.file_path, &table_root, "data file")?;
            file.file_path = resolved.to_string_lossy().into_owned();
        }
    }
    let mut provider = IcebergTableProvider::with_sandbox(metadata, planned, sandbox, table_root)?;
    provider.set_table_label(format!("{catalog_name}.{namespace}.{table}"));
    Ok(Arc::new(provider))
}

/// S3 warehouse 路径：读取当前 metadata.json 字节，并返回对象读取器与表根目录。
async fn load_external_metadata_s3(
    catalog_name: &str,
    namespace: &str,
    table: &str,
    meta: &ferrolap_catalog::ExternalCatalogMeta,
) -> Result<(Bytes, IcebergObjectReader, ResolvedLocation)> {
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

    let tk = table_key(catalog_name, Some(meta.id), warehouse, namespace, table);
    let metadata_bytes = if let Some(bytes) = cache::global_cache()
        .get_table_location(&tk)
        .and_then(|entry| entry.metadata_bytes)
    {
        bytes
    } else {
        let (metadata_bytes, meta_loc) = match meta.kind {
            ExternalCatalogKind::IcebergFilesystem => {
                let metadata_uri = resolve_object_metadata_uri(&reader, &metadata_dir).await?;
                let bytes = cached_object_bytes_async(
                    catalog_name,
                    &reader,
                    &metadata_uri,
                    &metadata_dir,
                    "metadata.json",
                )
                .await
                .map_err(|error| {
                    Error::new(
                        ErrorKind::TableNotFound,
                        format!(
                            "Iceberg table '{catalog_name}.{namespace}.{table}' metadata not found: {error}"
                        ),
                    )
                })?;
                (bytes, Some(metadata_uri))
            }
            ExternalCatalogKind::IcebergRest => {
                if !meta.properties.contains_key("uri") {
                    return Err(Error::invalid_argument(format!(
                        "external catalog '{catalog_name}' is missing uri"
                    )));
                }
                let client = rest_client(catalog_name, &meta.properties)?;
                let loaded = client
                    .load_table_metadata(&[namespace.to_owned()], table)
                    .await?;
                match loaded {
                    rest::RestTableMetadata::Inline { bytes, location } => {
                        let meta_loc = if let Some(location) = location.as_deref() {
                            let resolved = reader.resolve_in_sandbox(
                                location,
                                &metadata_dir,
                                "metadata.json",
                            )?;
                            let loc = resolved.display();
                            cache::global_cache().put_immutable(
                                ImmutableObjectKey {
                                    catalog_name: catalog_name.to_owned(),
                                    location: loc.clone(),
                                },
                                cache::ImmutableObjectEntry {
                                    bytes: Bytes::copy_from_slice(&bytes),
                                },
                            );
                            Some(loc)
                        } else {
                            None
                        };
                        (Bytes::from(bytes), meta_loc)
                    }
                    rest::RestTableMetadata::Location { location } => {
                        let bytes = cached_object_bytes_async(
                            catalog_name,
                            &reader,
                            &location,
                            &metadata_dir,
                            "metadata.json",
                        )
                        .await
                        .map_err(|error| {
                            Error::new(
                                ErrorKind::TableNotFound,
                                format!("Iceberg REST metadata not found: {error}"),
                            )
                        })?;
                        (bytes, Some(location))
                    }
                }
            }
        };
        remember_table_location(
            catalog_name,
            Some(meta.id),
            warehouse,
            namespace,
            table,
            meta_loc,
            Some(metadata_bytes.clone()),
        );
        metadata_bytes
    };
    Ok((metadata_bytes, reader, table_root))
}

async fn load_external_table_s3(
    catalog_name: &str,
    namespace: &str,
    table: &str,
    meta: &ferrolap_catalog::ExternalCatalogMeta,
    selector: SnapshotSelector,
) -> Result<Arc<dyn TableProvider>> {
    let (metadata_bytes, reader, table_root) =
        load_external_metadata_s3(catalog_name, namespace, table, meta).await?;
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

    let metadata = parse_metadata_json(&metadata_bytes)?;
    // Snapshot selection happens after metadata load/cache so TableCacheKey stays
    // snapshot-agnostic (M9-3B): AS OF reuses the cached metadata pointer.
    let snapshot = metadata.select_snapshot(selector)?;

    let manifest_list_bytes = cached_object_bytes_async(
        catalog_name,
        &reader,
        &snapshot.manifest_list,
        &metadata_dir,
        "manifest list",
    )
    .await?;
    let list_reader = DefaultManifestReader;
    let manifests = list_reader.read_manifest_list(&manifest_list_bytes)?;
    let mut manifest_bytes = BTreeMap::new();
    for manifest in &manifests {
        let bytes = cached_object_bytes_async(
            catalog_name,
            &reader,
            &manifest.manifest_path,
            &metadata_dir,
            "manifest",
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
    for file in planned.data_files.iter_mut() {
        let resolved = reader.resolve_in_sandbox(&file.file_path, &table_root, "data file")?;
        file.file_path = resolved.display();
    }
    for files in planned.files_by_manifest.values_mut() {
        for file in files.iter_mut() {
            let resolved = reader.resolve_in_sandbox(&file.file_path, &table_root, "data file")?;
            file.file_path = resolved.display();
        }
    }
    let mut provider =
        IcebergTableProvider::with_object_reader(metadata, planned, reader, table_root)?;
    provider.set_table_label(format!("{catalog_name}.{namespace}.{table}"));
    Ok(Arc::new(provider))
}

/// 加载外部表只读元数据表（M9-5B / M9-7A / M9-9A：`$snapshots` / `$refs` / `$history` / `$manifests` / `$files` / `$partitions`）。
///
/// 复用既有目录查找、名称段校验、REST 鉴权检查、本地 / S3 沙箱与 `IcebergCache`；
/// `$snapshots` / `$refs` / `$history` 仅读 `metadata.json`；
/// `$manifests` / `$files` / `$partitions` 读取当前快照的 manifest list / manifest 清单，绝不读取 Parquet 数据或 delete 文件。
pub async fn load_external_metadata_table(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
    kind: MetadataTableKind,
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
    sandbox::WarehouseSandbox::check_segment("namespace", namespace)?;
    sandbox::WarehouseSandbox::check_segment("table", table)?;
    browse::check_rest_auth(&meta)?;

    let table_label = format!("{catalog_name}.{namespace}.{table}");
    if wants_s3_backend(&meta.properties) {
        let (metadata_bytes, reader, table_root) =
            load_external_metadata_s3(catalog_name, namespace, table, &meta).await?;
        let metadata = parse_metadata_json(&metadata_bytes)?;
        match kind {
            MetadataTableKind::Snapshots | MetadataTableKind::Refs | MetadataTableKind::History => {
                metadata_tables::metadata_table(kind, &table_label, &metadata)
            }
            MetadataTableKind::Manifests
            | MetadataTableKind::Files
            | MetadataTableKind::Partitions => {
                let Some(snapshot_id) = metadata.current_snapshot_id else {
                    return empty_manifest_metadata_table(kind);
                };
                let snapshot = metadata.snapshots.get(&snapshot_id).ok_or_else(|| {
                    Error::invalid_argument(format!(
                        "Iceberg table '{table_label}' current-snapshot-id {snapshot_id} not found in snapshots"
                    ))
                })?;
                if snapshot.manifest_list.is_empty() {
                    return empty_manifest_metadata_table(kind);
                }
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
                let manifest_list_bytes = cached_object_bytes_async(
                    catalog_name,
                    &reader,
                    &snapshot.manifest_list,
                    &metadata_dir,
                    "manifest list",
                )
                .await?;
                let list_reader = DefaultManifestReader;
                let manifests = list_reader.read_manifest_list(&manifest_list_bytes)?;
                if kind == MetadataTableKind::Manifests {
                    return metadata_tables::manifests_table(&manifests);
                }
                let mut rows = Vec::new();
                for manifest in &manifests {
                    let bytes = cached_object_bytes_async(
                        catalog_name,
                        &reader,
                        &manifest.manifest_path,
                        &metadata_dir,
                        "manifest",
                    )
                    .await?;
                    let mut entries = list_reader.read_manifest(&bytes)?;
                    apply_inherited_sequence_numbers(manifest, &mut entries);
                    stats::normalize_partition_values(
                        &metadata,
                        manifest.partition_spec_id,
                        &mut entries,
                    );
                    for file in entries {
                        rows.push((manifest.partition_spec_id, file));
                    }
                }
                if kind == MetadataTableKind::Files {
                    metadata_tables::files_table(&rows)
                } else {
                    metadata_tables::partitions_table(&rows)
                }
            }
        }
    } else {
        let (metadata_bytes, sandbox, table_root) =
            load_external_metadata_local(catalog_name, namespace, table, &meta).await?;
        let metadata = parse_metadata_json(&metadata_bytes)?;
        match kind {
            MetadataTableKind::Snapshots | MetadataTableKind::Refs | MetadataTableKind::History => {
                metadata_tables::metadata_table(kind, &table_label, &metadata)
            }
            MetadataTableKind::Manifests
            | MetadataTableKind::Files
            | MetadataTableKind::Partitions => {
                let Some(snapshot_id) = metadata.current_snapshot_id else {
                    return empty_manifest_metadata_table(kind);
                };
                let snapshot = metadata.snapshots.get(&snapshot_id).ok_or_else(|| {
                    Error::invalid_argument(format!(
                        "Iceberg table '{table_label}' current-snapshot-id {snapshot_id} not found in snapshots"
                    ))
                })?;
                if snapshot.manifest_list.is_empty() {
                    return empty_manifest_metadata_table(kind);
                }
                let metadata_dir = table_root.join("metadata");
                let manifest_list_path = sandbox.resolve_existing(
                    &snapshot.manifest_list,
                    &metadata_dir,
                    "manifest list",
                )?;
                let ml_loc = manifest_list_path.to_string_lossy().into_owned();
                let manifest_list_bytes = cached_local_bytes(
                    catalog_name,
                    &ml_loc,
                    &manifest_list_path,
                    "manifest list",
                )?;
                let reader = DefaultManifestReader;
                let manifests = reader.read_manifest_list(&manifest_list_bytes)?;
                if kind == MetadataTableKind::Manifests {
                    return metadata_tables::manifests_table(&manifests);
                }
                let mut rows = Vec::new();
                for manifest in &manifests {
                    let path = sandbox.resolve_existing(
                        &manifest.manifest_path,
                        &metadata_dir,
                        "manifest",
                    )?;
                    let loc = path.to_string_lossy().into_owned();
                    let bytes = cached_local_bytes(catalog_name, &loc, &path, "manifest")?;
                    let mut entries = reader.read_manifest(&bytes)?;
                    apply_inherited_sequence_numbers(manifest, &mut entries);
                    stats::normalize_partition_values(
                        &metadata,
                        manifest.partition_spec_id,
                        &mut entries,
                    );
                    for file in entries {
                        rows.push((manifest.partition_spec_id, file));
                    }
                }
                if kind == MetadataTableKind::Files {
                    metadata_tables::files_table(&rows)
                } else {
                    metadata_tables::partitions_table(&rows)
                }
            }
        }
    }
}

fn empty_manifest_metadata_table(kind: MetadataTableKind) -> Result<Arc<dyn TableProvider>> {
    match kind {
        MetadataTableKind::Manifests => metadata_tables::manifests_table(&[]),
        MetadataTableKind::Files => metadata_tables::files_table(&[]),
        MetadataTableKind::Partitions => metadata_tables::partitions_table(&[]),
        _ => Err(Error::internal("unexpected metadata table kind")),
    }
}

/// 读取外部表当前 metadata（M9-5B 元数据表）。
///
/// 沿用 [`load_external_table_at`] 的目录查找、名称段校验、REST 访问规则、
/// warehouse 沙箱与缓存；只读取当前 metadata.json，不读取 manifest list、
/// manifest 或数据文件，也不做快照选择。
pub async fn load_external_table_metadata(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
) -> Result<IcebergTableMetadata> {
    let meta = catalog
        .get_external_catalog(catalog_name)
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DatabaseNotFound,
                format!("external catalog '{catalog_name}' not found"),
            )
        })?;
    sandbox::WarehouseSandbox::check_segment("namespace", namespace)?;
    sandbox::WarehouseSandbox::check_segment("table", table)?;
    browse::check_rest_auth(&meta)?;
    let metadata_bytes = if wants_s3_backend(&meta.properties) {
        load_external_metadata_s3(catalog_name, namespace, table, &meta)
            .await?
            .0
            .to_vec()
    } else {
        load_external_metadata_local(catalog_name, namespace, table, &meta)
            .await?
            .0
    };
    parse_metadata_json(&metadata_bytes)
}

#[cfg(test)]
tokio::task_local! {
    static TEST_EXTRA_CA_PEM: Vec<u8>;
}

#[cfg(test)]
pub(crate) fn current_test_ca_pem() -> Option<Vec<u8>> {
    TEST_EXTRA_CA_PEM.try_with(Clone::clone).ok()
}

#[cfg(test)]
pub(crate) async fn with_test_ca_pem<F: std::future::Future>(ca_pem: &[u8], fut: F) -> F::Output {
    TEST_EXTRA_CA_PEM.scope(ca_pem.to_vec(), fut).await
}

pub(crate) fn rest_client(
    catalog_name: &str,
    properties: &std::collections::BTreeMap<String, String>,
) -> Result<Arc<IcebergRestClient>> {
    cache::global_cache().rest_client_for(catalog_name, properties)
}

fn remember_table_location(
    catalog_name: &str,
    catalog_id: Option<ferrolap_common::ExternalCatalogId>,
    warehouse: &str,
    namespace: &str,
    table: &str,
    metadata_location: Option<String>,
    metadata_bytes: Option<Bytes>,
) {
    cache::global_cache().put_table_location(
        table_key(catalog_name, catalog_id, warehouse, namespace, table),
        TableLocationEntry {
            metadata_location,
            metadata_bytes,
            loaded_at: Instant::now(),
        },
    );
}

/// After sandbox validation, load local immutable object bytes via the process cache.
fn cached_local_bytes(
    catalog_name: &str,
    validated_location: &str,
    path: &std::path::Path,
    what: &str,
) -> Result<Vec<u8>> {
    let key = ImmutableObjectKey {
        catalog_name: catalog_name.to_owned(),
        location: validated_location.to_owned(),
    };
    let bytes = cache::global_cache().get_or_insert_immutable(key, || {
        std::fs::read(path).map(Bytes::from).map_err(|error| {
            Error::invalid_argument(format!(
                "cannot read Iceberg {what} {}: {error}",
                path.display()
            ))
        })
    })?;
    Ok(bytes.to_vec())
}

/// Sandbox-validate `location`, then load via immutable cache (object reader).
async fn cached_object_bytes_async(
    catalog_name: &str,
    reader: &IcebergObjectReader,
    location: &str,
    base: &ResolvedLocation,
    what: &str,
) -> Result<Bytes> {
    let resolved = reader.resolve_in_sandbox(location, base, what)?;
    let key = ImmutableObjectKey {
        catalog_name: catalog_name.to_owned(),
        location: resolved.display(),
    };
    if let Some(entry) = cache::global_cache().get_immutable(&key) {
        return Ok(entry.bytes);
    }
    // Miss path keeps main's 16 MiB metadata/manifest size cap.
    let bytes = reader
        .read_bytes_limited(location, base, what, Some(MAX_METADATA_OBJECT_BYTES))
        .await?;
    cache::global_cache().put_immutable(
        key,
        cache::ImmutableObjectEntry {
            bytes: bytes.clone(),
        },
    );
    Ok(bytes)
}

/// Resolve `metadata/v<N>.metadata.json` for a local warehouse (hint then max version).
fn resolve_local_metadata_path(
    sandbox: &sandbox::WarehouseSandbox,
    metadata_dir: &std::path::Path,
) -> Result<std::path::PathBuf> {
    let hint = std::fs::read_to_string(metadata_dir.join("version-hint.text")).ok();
    let mut names = Vec::new();
    if metadata_dir.is_dir() {
        for entry in std::fs::read_dir(metadata_dir).map_err(|error| {
            Error::invalid_argument(format!(
                "cannot list Iceberg metadata dir {}: {error}",
                metadata_dir.display()
            ))
        })? {
            let entry = entry.map_err(|error| {
                Error::invalid_argument(format!("cannot list Iceberg metadata dir: {error}"))
            })?;
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    let file_name = pick_metadata_filename(hint.as_deref(), &names).or_else(|_| {
        // Compatibility: if the directory listing failed to see files yet, still
        // try the historical fixed name so missing-table errors stay familiar.
        if metadata_dir.join("v1.metadata.json").exists() {
            Ok("v1.metadata.json".to_owned())
        } else {
            Err(Error::invalid_argument(
                "Iceberg metadata directory has no v<N>.metadata.json and no usable version-hint.text",
            ))
        }
    })?;
    let metadata_path = metadata_dir.join(&file_name);
    sandbox.resolve_existing(
        &metadata_path.to_string_lossy(),
        metadata_dir,
        "metadata.json",
    )
}

/// Resolve metadata object URI under an S3 (or object) metadata directory.
async fn resolve_object_metadata_uri(
    reader: &IcebergObjectReader,
    metadata_dir: &ResolvedLocation,
) -> Result<String> {
    let hint_uri = match metadata_dir {
        ResolvedLocation::S3(loc) => format!("{}/version-hint.text", loc.to_uri()),
        ResolvedLocation::Local(path) => path
            .join("version-hint.text")
            .to_string_lossy()
            .into_owned(),
    };
    let hint = match reader
        .read_bytes(&hint_uri, metadata_dir, "version-hint.text")
        .await
    {
        Ok(bytes) => Some(String::from_utf8_lossy(&bytes).into_owned()),
        Err(_) => None,
    };
    let names = reader.list_prefix(metadata_dir).await.unwrap_or_default();
    // list_prefix may return full keys; reduce to file names.
    let file_names: Vec<String> = names
        .into_iter()
        .map(|name| name.rsplit('/').next().unwrap_or(name.as_str()).to_owned())
        .collect();
    let file_name = pick_metadata_filename(hint.as_deref(), &file_names)?;
    Ok(match metadata_dir {
        ResolvedLocation::S3(loc) => format!("{}/{file_name}", loc.to_uri()),
        ResolvedLocation::Local(path) => path.join(file_name).to_string_lossy().into_owned(),
    })
}
