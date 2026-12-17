//! Iceberg TableProvider with partition / stats pruning (M9-2B).
//!
//! Iceberg delete files (position / equality deletes) are out of scope for the
//! second slice: snapshots that reference them are rejected with `Unsupported`.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::manifest::{
    IcebergManifestReader, MemoryManifestReader, apply_inherited_sequence_numbers,
};
use super::meta::IcebergTableMetadata;
use super::stats::prune_files;
use super::store::{IcebergObjectReader, ResolvedLocation};
use super::types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
    PruneMetrics,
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

/// Planned Iceberg snapshot files after sequence inheritance.
#[derive(Clone, Debug)]
pub struct PlannedIcebergFiles {
    /// Manifest list entries (with sequence numbers).
    pub manifests: Vec<ManifestFileEntry>,
    /// Files keyed by manifest path (sequence numbers inherited).
    pub files_by_manifest: BTreeMap<String, Vec<DataFileEntry>>,
    /// Flattened data files.
    pub data_files: Vec<DataFileEntry>,
}

/// Resolve data files for a table using metadata + manifest reader.
///
/// Delete manifests (`content = 1`) and position / equality delete files
/// (`content = 1` / `2`) are rejected with `Unsupported`.
pub fn plan_scan_files(
    _metadata: &IcebergTableMetadata,
    reader: &dyn IcebergManifestReader,
    manifest_list_bytes: &[u8],
    manifest_bytes_by_path: &BTreeMap<String, Vec<u8>>,
) -> Result<PlannedIcebergFiles> {
    let manifests = reader.read_manifest_list(manifest_list_bytes)?;
    if manifests
        .iter()
        .any(|manifest| manifest.content == ManifestContent::Deletes)
    {
        return Err(Error::unsupported(
            "Iceberg delete manifests are unsupported in M9",
        ));
    }
    let mut files_by_manifest = BTreeMap::new();
    let mut data_files = Vec::new();
    for manifest in &manifests {
        let bytes = manifest_bytes_by_path
            .get(&manifest.manifest_path)
            .map(|bytes| bytes.as_slice())
            .unwrap_or(manifest.manifest_path.as_bytes());
        let mut files = reader.read_manifest(bytes)?;
        apply_inherited_sequence_numbers(manifest, &mut files);
        for file in &files {
            if file.content != DataFileContent::Data {
                return Err(Error::unsupported(
                    "Iceberg delete files are unsupported in M9",
                ));
            }
            if file.file_format != IcebergFileFormat::Parquet {
                return Err(Error::unsupported(
                    "only Parquet Iceberg data files are supported in M9",
                ));
            }
            data_files.push(file.clone());
        }
        files_by_manifest.insert(manifest.manifest_path.clone(), files);
    }
    Ok(PlannedIcebergFiles {
        manifests,
        files_by_manifest,
        data_files,
    })
}

/// Plan data files only (errors with `Unsupported` if deletes are present).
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
    metadata: Option<IcebergTableMetadata>,
    manifests: Vec<ManifestFileEntry>,
    files_by_manifest: BTreeMap<String, Vec<DataFileEntry>>,
    data_files: Vec<DataFileEntry>,
    backend: Option<ScanBackend>,
    /// Last prune metrics observed by `scan` (for tests).
    last_prune: Mutex<PruneMetrics>,
}

impl fmt::Debug for IcebergTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergTableProvider")
            .field("data_files", &self.data_files.len())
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
            metadata: Some(metadata),
            manifests: planned.manifests,
            files_by_manifest: planned.files_by_manifest,
            data_files: planned.data_files,
            backend: None,
            last_prune: Mutex::new(PruneMetrics::default()),
        })
    }

    /// Build from an Arrow schema and planned data files (tests / legacy).
    pub fn new(schema: SchemaRef, files: Vec<DataFileEntry>) -> Result<Self> {
        if files
            .iter()
            .any(|file| !matches!(file.content, DataFileContent::Data))
        {
            return Err(Error::unsupported(
                "Iceberg snapshots with delete files are unsupported in M9",
            ));
        }
        Ok(Self {
            schema,
            metadata: None,
            manifests: Vec::new(),
            files_by_manifest: BTreeMap::new(),
            data_files: files,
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

fn read_parquet_file(path: &Path) -> Vec<DfResult<RecordBatch>> {
    let Ok(file) = File::open(path) else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("cannot open {}", path.display())),
        )))];
    };
    let Ok(reader) = ParquetRecordBatchReaderBuilder::try_new(file)
        .and_then(|builder| builder.with_batch_size(8192).build())
    else {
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

fn read_parquet_bytes(bytes: Bytes, label: &str) -> Vec<DfResult<RecordBatch>> {
    let Ok(reader) = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .and_then(|builder| builder.with_batch_size(8192).build())
    else {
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
        // Partition / stats pruning when we have full manifest metadata.
        let (data_files, metrics) = match &self.metadata {
            Some(metadata) if !self.manifests.is_empty() => {
                let pruned =
                    prune_files(metadata, &self.manifests, &self.files_by_manifest, filters)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                (pruned.data_files, pruned.metrics)
            }
            _ => (
                self.data_files.clone(),
                PruneMetrics {
                    manifests_total: 0,
                    manifests_pruned: 0,
                    files_total: self.data_files.len(),
                    files_pruned: 0,
                },
            ),
        };
        *self.last_prune.lock().unwrap() = metrics;

        // Column projection stays with StreamingTableExec, as before M9-2B.
        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        match &self.backend {
            Some(ScanBackend::Local {
                sandbox,
                table_root,
            }) => {
                for file in &data_files {
                    let path = sandbox
                        .resolve_existing(&file.file_path, table_root, "data file")
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    partitions.push(Arc::new(ParquetFilePartition {
                        schema: Arc::clone(&self.schema),
                        path,
                    }));
                }
            }
            Some(ScanBackend::Object { reader, table_root }) => {
                for file in &data_files {
                    let bytes = reader
                        .read_bytes(&file.file_path, table_root, "data file")
                        .await
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    partitions.push(Arc::new(ParquetBytesPartition {
                        schema: Arc::clone(&self.schema),
                        bytes,
                        label: file.file_path.clone(),
                    }));
                }
            }
            None => {
                for file in &data_files {
                    partitions.push(Arc::new(ParquetFilePartition {
                        schema: Arc::clone(&self.schema),
                        path: strip_file_uri(&file.file_path),
                    }));
                }
            }
        }
        if partitions.is_empty() {
            partitions.push(Arc::new(ParquetFilePartition {
                schema: Arc::clone(&self.schema),
                path: PathBuf::from("/dev/null"),
            }));
        }
        Ok(Arc::new(StreamingTableExec::try_new(
            Arc::clone(&self.schema),
            partitions,
            projection,
            None,
            false,
            limit.filter(|_| filters.is_empty()),
        )?))
    }
}

#[derive(Debug)]
struct ParquetFilePartition {
    schema: SchemaRef,
    path: PathBuf,
}

impl PartitionStream for ParquetFilePartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let batches = if self.path.as_os_str() == "/dev/null" {
            Vec::new()
        } else {
            read_parquet_file(&self.path)
        };
        Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
    }
}

#[derive(Debug)]
struct ParquetBytesPartition {
    schema: SchemaRef,
    bytes: Bytes,
    label: String,
}

impl PartitionStream for ParquetBytesPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let batches = read_parquet_bytes(self.bytes.clone(), &self.label);
        Box::pin(RecordBatchStreamAdapter::new(schema, stream::iter(batches)))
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
