//! Iceberg TableProvider mounted on DataFusion (M9-1A / M9-2A).

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, IcebergTableMetadata, parse_metadata_json,
};
use super::store::{IcebergObjectReader, ResolvedLocation};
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

use super::manifest::{IcebergManifestReader, MemoryManifestReader};

/// Resolve data files for a table using metadata + manifest reader.
pub fn plan_data_files(
    _metadata: &IcebergTableMetadata,
    reader: &dyn IcebergManifestReader,
    manifest_list_bytes: &[u8],
    manifest_bytes_by_path: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<DataFileEntry>> {
    let manifests = reader.read_manifest_list(manifest_list_bytes)?;
    let mut files = Vec::new();
    for manifest in manifests {
        let bytes = manifest_bytes_by_path
            .get(&manifest.manifest_path)
            .map(|bytes| bytes.as_slice())
            .unwrap_or(manifest.manifest_path.as_bytes());
        files.extend(reader.read_manifest(bytes)?);
    }
    if files
        .iter()
        .any(|file| !matches!(file.content, DataFileContent::Data))
    {
        return Err(Error::unsupported(
            "Iceberg snapshots with delete files are unsupported in M9",
        ));
    }
    if files
        .iter()
        .any(|file| file.file_format != IcebergFileFormat::Parquet)
    {
        return Err(Error::unsupported(
            "only Parquet Iceberg data files are supported in M9",
        ));
    }
    Ok(files)
}

enum ScanBackend {
    /// Local filesystem paths, re-checked against the warehouse sandbox.
    Local {
        sandbox: super::sandbox::WarehouseSandbox,
        table_root: PathBuf,
    },
    /// S3/MinIO objects; bytes are fetched during \`scan\`.
    Object {
        reader: IcebergObjectReader,
        table_root: ResolvedLocation,
    },
}

/// Iceberg table as a DataFusion TableProvider.
pub struct IcebergTableProvider {
    schema: SchemaRef,
    files: Vec<DataFileEntry>,
    backend: Option<ScanBackend>,
}

impl fmt::Debug for IcebergTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergTableProvider")
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl IcebergTableProvider {
    /// Build from an Arrow schema and planned data files.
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
            files,
            backend: None,
        })
    }

    /// Build a provider whose Parquet files are confined to \`sandbox\`
    /// (relative data paths resolve against \`table_root\`).
    pub fn with_sandbox(
        schema: SchemaRef,
        files: Vec<DataFileEntry>,
        sandbox: super::sandbox::WarehouseSandbox,
        table_root: PathBuf,
    ) -> Result<Self> {
        let mut provider = Self::new(schema, files)?;
        provider.backend = Some(ScanBackend::Local {
            sandbox,
            table_root,
        });
        Ok(provider)
    }

    /// Build a provider that reads Parquet via \`IcebergObjectReader\` (S3/MinIO).
    pub fn with_object_reader(
        schema: SchemaRef,
        files: Vec<DataFileEntry>,
        reader: IcebergObjectReader,
        table_root: ResolvedLocation,
    ) -> Result<Self> {
        let mut provider = Self::new(schema, files)?;
        provider.backend = Some(ScanBackend::Object {
            reader,
            table_root,
        });
        Ok(provider)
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
        let _ = filters;
        let mut partitions: Vec<Arc<dyn PartitionStream>> = Vec::new();
        match &self.backend {
            Some(ScanBackend::Local {
                sandbox,
                table_root,
            }) => {
                for file in &self.files {
                    let path = sandbox
                        .resolve_existing(&file.file_path, table_root, "data file")
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    partitions.push(Arc::new(ParquetFilePartition {
                        schema: Arc::clone(&self.schema),
                        path,
                    }));
                }
            }
            Some(ScanBackend::Object {
                reader,
                table_root,
            }) => {
                for file in &self.files {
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
                for file in &self.files {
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
    let metadata = parse_metadata_json(metadata_json)?;
    let files = plan_data_files(
        &metadata,
        manifest_reader,
        manifest_list_bytes,
        &BTreeMap::new(),
    )?;
    Ok(Arc::new(IcebergTableProvider::new(
        metadata.arrow_schema()?,
        files,
    )?))
}
