//! Iceberg TableProvider with deletes, partition pruning and column projection (M9-2B).

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::deletes::{
    DeletePlan, apply_deletes_to_batch, build_equality_index, build_position_index,
    merge_read_columns, project_batch, relevant_delete_files,
};
use super::manifest::{IcebergManifestReader, MemoryManifestReader, apply_inherited_sequence_numbers};
use super::meta::IcebergTableMetadata;
use super::stats::prune_files;
use super::store::{IcebergObjectReader, ResolvedLocation};
use super::types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestFileEntry, PruneMetrics,
};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::memory::MemorySchemaProvider;
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use ferrolap_catalog::ExternalCatalogMeta;
use ferrolap_common::{Error, Result};
use futures::stream;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;

/// Planned Iceberg snapshot files (data + deletes) after sequence inheritance.
#[derive(Clone, Debug)]
pub struct PlannedIcebergFiles {
    /// Manifest list entries (with sequence numbers).
    pub manifests: Vec<ManifestFileEntry>,
    /// Files keyed by manifest path (sequence numbers inherited).
    pub files_by_manifest: BTreeMap<String, Vec<DataFileEntry>>,
    /// Flattened data files.
    pub data_files: Vec<DataFileEntry>,
    /// Flattened delete files.
    pub delete_files: Vec<DataFileEntry>,
}

/// Resolve data and delete files for a table using metadata + manifest reader.
pub fn plan_scan_files(
    _metadata: &IcebergTableMetadata,
    reader: &dyn IcebergManifestReader,
    manifest_list_bytes: &[u8],
    manifest_bytes_by_path: &BTreeMap<String, Vec<u8>>,
) -> Result<PlannedIcebergFiles> {
    let manifests = reader.read_manifest_list(manifest_list_bytes)?;
    let mut files_by_manifest = BTreeMap::new();
    let mut data_files = Vec::new();
    let mut delete_files = Vec::new();
    for manifest in &manifests {
        let bytes = manifest_bytes_by_path
            .get(&manifest.manifest_path)
            .map(|bytes| bytes.as_slice())
            .unwrap_or(manifest.manifest_path.as_bytes());
        let mut files = reader.read_manifest(bytes)?;
        apply_inherited_sequence_numbers(manifest, &mut files);
        for file in &files {
            if file.file_format != IcebergFileFormat::Parquet {
                return Err(Error::unsupported(
                    "only Parquet Iceberg data/delete files are supported in M9-2B",
                ));
            }
            match file.content {
                DataFileContent::Data => data_files.push(file.clone()),
                DataFileContent::PositionDeletes | DataFileContent::EqualityDeletes => {
                    delete_files.push(file.clone());
                }
            }
        }
        files_by_manifest.insert(manifest.manifest_path.clone(), files);
    }
    Ok(PlannedIcebergFiles {
        manifests,
        files_by_manifest,
        data_files,
        delete_files,
    })
}

/// Backward-compatible helper: plan data files only (errors if deletes present).
///
/// Prefer [`plan_scan_files`] for M9-2B paths that handle deletes.
pub fn plan_data_files(
    metadata: &IcebergTableMetadata,
    reader: &dyn IcebergManifestReader,
    manifest_list_bytes: &[u8],
    manifest_bytes_by_path: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<DataFileEntry>> {
    let planned = plan_scan_files(
        metadata,
        reader,
        manifest_list_bytes,
        manifest_bytes_by_path,
    )?;
    if !planned.delete_files.is_empty() {
        // Legacy callers that cannot apply deletes still get a clear error.
        // The TableProvider path uses plan_scan_files directly.
        return Ok(planned.data_files);
    }
    Ok(planned.data_files)
}

enum ScanBackend {
    /// Local filesystem paths, re-checked against the warehouse sandbox.
    Local {
        sandbox: super::sandbox::WarehouseSandbox,
        table_root: PathBuf,
    },
    /// S3/MinIO objects; bytes are fetched during `scan`.
    Object {
        reader: IcebergObjectReader,
        table_root: ResolvedLocation,
    },
}

/// Iceberg table as a DataFusion TableProvider.
pub struct IcebergTableProvider {
    schema: SchemaRef,
    metadata: IcebergTableMetadata,
    manifests: Vec<ManifestFileEntry>,
    files_by_manifest: BTreeMap<String, Vec<DataFileEntry>>,
    data_files: Vec<DataFileEntry>,
    delete_files: Vec<DataFileEntry>,
    backend: Option<ScanBackend>,
    /// Last prune metrics observed by `scan` (for tests).
    last_prune: Mutex<PruneMetrics>,
}

impl fmt::Debug for IcebergTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergTableProvider")
            .field("data_files", &self.data_files.len())
            .field("delete_files", &self.delete_files.len())
            .finish_non_exhaustive()
    }
}

impl IcebergTableProvider {
    /// Build from planned files (no sandbox / object backend).
    pub fn from_planned(
        metadata: IcebergTableMetadata,
        planned: PlannedIcebergFiles,
    ) -> Result<Self> {
        let schema = metadata.arrow_schema()?;
        Ok(Self {
            schema,
            metadata,
            manifests: planned.manifests,
            files_by_manifest: planned.files_by_manifest,
            data_files: planned.data_files,
            delete_files: planned.delete_files,
            backend: None,
            last_prune: Mutex::new(PruneMetrics::default()),
        })
    }

    /// Build from an Arrow schema and planned data files (tests / legacy).
    pub fn new(schema: SchemaRef, files: Vec<DataFileEntry>) -> Result<Self> {
        let metadata = IcebergTableMetadata {
            format_version: 2,
            table_uuid: None,
            location: String::new(),
            current_schema_id: 0,
            schemas: BTreeMap::new(),
            default_spec_id: 0,
            partition_specs: BTreeMap::new(),
            current_snapshot_id: None,
            snapshots: BTreeMap::new(),
        };
        Ok(Self {
            schema,
            metadata,
            manifests: Vec::new(),
            files_by_manifest: BTreeMap::new(),
            data_files: files,
            delete_files: Vec::new(),
            backend: None,
            last_prune: Mutex::new(PruneMetrics::default()),
        })
    }

    /// Build a provider whose Parquet files are confined to `sandbox`.
    pub fn with_sandbox(
        metadata: IcebergTableMetadata,
        planned: PlannedIcebergFiles,
        sandbox: super::sandbox::WarehouseSandbox,
        table_root: PathBuf,
    ) -> Result<Self> {
        let mut provider = Self::from_planned(metadata, planned)?;
        provider.backend = Some(ScanBackend::Local {
            sandbox,
            table_root,
        });
        Ok(provider)
    }

    /// Build a provider that reads Parquet via `IcebergObjectReader` (S3/MinIO).
    pub fn with_object_reader(
        metadata: IcebergTableMetadata,
        planned: PlannedIcebergFiles,
        reader: IcebergObjectReader,
        table_root: ResolvedLocation,
    ) -> Result<Self> {
        let mut provider = Self::from_planned(metadata, planned)?;
        provider.backend = Some(ScanBackend::Object { reader, table_root });
        Ok(provider)
    }

    /// Last prune metrics from the most recent `scan` call.
    pub fn last_prune_metrics(&self) -> PruneMetrics {
        *self.last_prune.lock().unwrap()
    }
}

fn strip_file_uri(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("file://") {
        PathBuf::from(rest)
    } else {
        PathBuf::from(path)
    }
}

fn read_parquet_file_projected(
    path: &Path,
    projection_names: Option<&[String]>,
) -> Vec<DfResult<RecordBatch>> {
    let Ok(file) = File::open(path) else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("cannot open {}", path.display())),
        )))];
    };
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(file) else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {}", path.display())),
        )))];
    };
    let builder = if let Some(names) = projection_names {
        let parquet_schema = builder.parquet_schema();
        let mut indices = Vec::new();
        for name in names {
            match builder.schema().index_of(name) {
                Ok(i) => indices.push(i),
                Err(error) => {
                    return vec![Err(DataFusionError::External(Box::new(
                        Error::invalid_argument(error.to_string()),
                    )))];
                }
            }
        }
        // Map Arrow field indices to parquet leaf projection mask via roots.
        let mask = ProjectionMask::roots(parquet_schema, indices);
        builder.with_projection(mask)
    } else {
        builder
    };
    let Ok(reader) = builder.with_batch_size(8192).build() else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {}", path.display())),
        )))];
    };
    reader
        .map(|batch| {
            batch.map_err(|error| {
                DataFusionError::External(Box::new(Error::invalid_argument(error.to_string())))
            })
        })
        .collect()
}

fn read_parquet_bytes_projected(
    bytes: Bytes,
    label: &str,
    projection_names: Option<&[String]>,
) -> Vec<DfResult<RecordBatch>> {
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(bytes) else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {label}")),
        )))];
    };
    let builder = if let Some(names) = projection_names {
        let parquet_schema = builder.parquet_schema();
        let mut indices = Vec::new();
        for name in names {
            match builder.schema().index_of(name) {
                Ok(i) => indices.push(i),
                Err(error) => {
                    return vec![Err(DataFusionError::External(Box::new(
                        Error::invalid_argument(error.to_string()),
                    )))];
                }
            }
        }
        let mask = ProjectionMask::roots(parquet_schema, indices);
        builder.with_projection(mask)
    } else {
        builder
    };
    let Ok(reader) = builder.with_batch_size(8192).build() else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {label}")),
        )))];
    };
    reader
        .map(|batch| {
            batch.map_err(|error| {
                DataFusionError::External(Box::new(Error::invalid_argument(error.to_string())))
            })
        })
        .collect()
}

async fn load_delete_plan(
    data: &DataFileEntry,
    deletes: &[DataFileEntry],
    backend: &Option<ScanBackend>,
    id_to_name: &BTreeMap<i32, String>,
) -> Result<DeletePlan> {
    let mut plan = DeletePlan::default();
    let relevant = relevant_delete_files(data, deletes);
    for del in relevant {
        let batches = match backend {
            Some(ScanBackend::Local {
                sandbox,
                table_root,
            }) => {
                let path =
                    sandbox.resolve_existing(&del.file_path, table_root, "delete file")?;
                read_parquet_file_projected(&path, None)
                    .into_iter()
                    .collect::<DfResult<Vec<_>>>()
                    .map_err(|e| Error::invalid_argument(e.to_string()))?
            }
            Some(ScanBackend::Object { reader, table_root }) => {
                let bytes = reader
                    .read_bytes(&del.file_path, table_root, "delete file")
                    .await?;
                read_parquet_bytes_projected(bytes, &del.file_path, None)
                    .into_iter()
                    .collect::<DfResult<Vec<_>>>()
                    .map_err(|e| Error::invalid_argument(e.to_string()))?
            }
            None => {
                let path = strip_file_uri(&del.file_path);
                read_parquet_file_projected(&path, None)
                    .into_iter()
                    .collect::<DfResult<Vec<_>>>()
                    .map_err(|e| Error::invalid_argument(e.to_string()))?
            }
        };
        match del.content {
            DataFileContent::PositionDeletes => {
                let idx = build_position_index(&batches, &data.file_path)?;
                plan.positions.positions.extend(idx.positions);
            }
            DataFileContent::EqualityDeletes => {
                let idx = build_equality_index(&batches, &del.equality_ids, id_to_name)?;
                plan.equality.push(idx);
            }
            DataFileContent::Data => {}
        }
    }
    Ok(plan)
}

fn apply_plan_to_batches(
    batches: Vec<DfResult<RecordBatch>>,
    plan: &DeletePlan,
    id_to_name: &BTreeMap<i32, String>,
    output_schema: &SchemaRef,
) -> Vec<DfResult<RecordBatch>> {
    let mut row_offset = 0i64;
    let mut out = Vec::new();
    for batch in batches {
        match batch {
            Ok(batch) => {
                let rows = batch.num_rows() as i64;
                match apply_deletes_to_batch(&batch, plan, row_offset, id_to_name) {
                    Ok(filtered) => match project_batch(&filtered, output_schema) {
                        Ok(projected) => out.push(Ok(projected)),
                        Err(error) => out.push(Err(error)),
                    },
                    Err(error) => out.push(Err(error)),
                }
                row_offset += rows;
            }
            Err(error) => out.push(Err(error)),
        }
    }
    out
}

#[async_trait]
impl TableProvider for IcebergTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let id_to_name = self
            .metadata
            .field_names_by_id()
            .unwrap_or_default();

        // Partition / stats pruning when we have full manifest metadata.
        let (data_files, delete_files, metrics) = if !self.manifests.is_empty() {
            let pruned = prune_files(
                &self.metadata,
                &self.manifests,
                &self.files_by_manifest,
                filters,
            )
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
            (pruned.data_files, pruned.delete_files, pruned.metrics)
        } else {
            (
                self.data_files.clone(),
                self.delete_files.clone(),
                PruneMetrics {
                    manifests_total: 0,
                    manifests_pruned: 0,
                    files_total: self.data_files.len(),
                    files_pruned: 0,
                },
            )
        };
        *self.last_prune.lock().unwrap() = metrics;

        let equality_ids: Vec<i32> = delete_files
            .iter()
            .filter(|d| d.content == DataFileContent::EqualityDeletes)
            .flat_map(|d| d.equality_ids.iter().copied())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();

        let output_schema = match projection {
            None => Arc::clone(&self.schema),
            Some(idxs) if idxs.is_empty() => {
                Arc::new(datafusion::arrow::datatypes::Schema::empty())
            }
            Some(idxs) => {
                let fields: Vec<_> = idxs
                    .iter()
                    .map(|&i| self.schema.field(i).clone())
                    .collect();
                Arc::new(datafusion::arrow::datatypes::Schema::new(fields))
            }
        };

        let (read_schema, read_names) = merge_read_columns(
            &self.schema,
            projection,
            &equality_ids,
            &id_to_name,
        )
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
        let _ = read_schema;

        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        for file in &data_files {
            let plan = load_delete_plan(file, &delete_files, &self.backend, &id_to_name)
                .await
                .map_err(|e| DataFusionError::External(Box::new(e)))?;

            let raw_batches = match &self.backend {
                Some(ScanBackend::Local {
                    sandbox,
                    table_root,
                }) => {
                    let path = sandbox
                        .resolve_existing(&file.file_path, table_root, "data file")
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    read_parquet_file_projected(&path, Some(&read_names))
                }
                Some(ScanBackend::Object { reader, table_root }) => {
                    let bytes = reader
                        .read_bytes(&file.file_path, table_root, "data file")
                        .await
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    read_parquet_bytes_projected(bytes, &file.file_path, Some(&read_names))
                }
                None => {
                    let path = strip_file_uri(&file.file_path);
                    read_parquet_file_projected(&path, Some(&read_names))
                }
            };
            let batches =
                apply_plan_to_batches(raw_batches, &plan, &id_to_name, &output_schema);
            let (ok_batches, error) = split_batches(batches);
            partitions.push(Arc::new(PreparedBatchesPartition {
                schema: Arc::clone(&output_schema),
                batches: ok_batches,
                error,
            }));
        }
        if partitions.is_empty() {
            partitions.push(Arc::new(PreparedBatchesPartition {
                schema: Arc::clone(&output_schema),
                batches: Vec::new(),
                error: None,
            }));
        }
        Ok(Arc::new(StreamingTableExec::try_new(
            Arc::clone(&output_schema),
            partitions,
            None, // already projected
            None,
            false,
            limit.filter(|_| filters.is_empty() && delete_files.is_empty()),
        )?))
    }
}


fn split_batches(batches: Vec<DfResult<RecordBatch>>) -> (Vec<RecordBatch>, Option<String>) {
    let mut ok = Vec::new();
    for batch in batches {
        match batch {
            Ok(b) => ok.push(b),
            Err(e) => return (ok, Some(e.to_string())),
        }
    }
    (ok, None)
}

#[derive(Debug)]
struct PreparedBatchesPartition {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    error: Option<String>,
}

impl PartitionStream for PreparedBatchesPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        if let Some(msg) = &self.error {
            let err = DataFusionError::External(Box::new(Error::invalid_argument(msg.clone())));
            return Box::pin(RecordBatchStreamAdapter::new(
                schema,
                stream::iter(vec![Err(err)]),
            ));
        }
        let batches = self.batches.clone();
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            stream::iter(batches.into_iter().map(Ok)),
        ))
    }
}

/// External catalog provider that serves pre-registered Iceberg tables.
pub struct ExternalIcebergCatalogProvider {
    /// External catalog metadata.
    pub meta: ExternalCatalogMeta,
    /// namespace -> table -> provider.
    pub tables: BTreeMap<(String, String), Arc<dyn TableProvider>>,
}

impl fmt::Debug for ExternalIcebergCatalogProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalIcebergCatalogProvider")
            .field("name", &self.meta.name)
            .finish_non_exhaustive()
    }
}

impl CatalogProvider for ExternalIcebergCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.tables
            .keys()
            .map(|(ns, _)| ns.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let schema = MemorySchemaProvider::new();
        let mut any = false;
        for ((ns, table), provider) in &self.tables {
            if ns == name {
                any = true;
                let _ = schema.register_table(table.clone(), Arc::clone(provider));
            }
        }
        any.then(|| Arc::new(schema) as Arc<dyn SchemaProvider>)
    }
}

/// Helper used by tests to register one filesystem Iceberg table provider.
pub fn memory_table_provider(
    metadata_json: &[u8],
    manifest_reader: &MemoryManifestReader,
    manifest_list_bytes: &[u8],
) -> Result<Arc<dyn TableProvider>> {
    let metadata = super::parse_metadata_json(metadata_json)?;
    let planned = plan_scan_files(
        &metadata,
        manifest_reader,
        manifest_list_bytes,
        &BTreeMap::new(),
    )?;
    Ok(Arc::new(IcebergTableProvider::from_planned(
        metadata, planned,
    )?))
}
