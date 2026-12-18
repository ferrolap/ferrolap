//! Iceberg TableProvider with partition / stats pruning (M9-2B) and
//! delete-file read-time merge (M9-3A).
//!
//! Position and equality delete files are planned with data files and applied
//! while scanning Parquet data. Non-Parquet data / delete files stay rejected.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::deletes::{
    DeleteIndex, apply_deletes_to_batch, ingest_equality_delete_batches,
    ingest_position_delete_batches, validate_equality_delete_fields,
};
use super::manifest::{
    IcebergManifestReader, MemoryManifestReader, apply_inherited_sequence_numbers,
};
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

/// Planned Iceberg snapshot files after sequence inheritance.
#[derive(Clone, Debug)]
pub struct PlannedIcebergFiles {
    /// Manifest list entries (with sequence numbers).
    pub manifests: Vec<ManifestFileEntry>,
    /// Files keyed by manifest path (sequence numbers inherited).
    pub files_by_manifest: BTreeMap<String, Vec<DataFileEntry>>,
    /// Flattened data files.
    pub data_files: Vec<DataFileEntry>,
    /// Flattened delete files (position + equality).
    pub delete_files: Vec<DataFileEntry>,
}

/// Resolve data and delete files for a table using metadata + manifest reader.
///
/// Delete manifests and position / equality delete files are accepted. Non-Parquet
/// data or delete files are still rejected with `Unsupported`.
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
                    "only Parquet Iceberg data files are supported in M9",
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

/// Plan data files only (delete files are planned but omitted from the return).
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
    delete_files: Vec<DataFileEntry>,
    backend: Option<ScanBackend>,
    /// Last prune metrics observed by `scan` (for tests).
    last_prune: Mutex<PruneMetrics>,
    /// 当前 schema 的对齐信息（M9-4A）；无元数据构造时为 `None`，不做对齐。
    read_schema: Option<super::schema_evolution::ReadSchema>,
    /// 数据文件路径 → 其 manifest 记录的 partition-spec-id（M9-4A）。
    file_spec_ids: BTreeMap<String, i32>,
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
        validate_equality_delete_fields(&metadata, &planned.delete_files)?;
        let read_schema = super::schema_evolution::ReadSchema::from_metadata(&metadata)?;
        let mut file_spec_ids = BTreeMap::new();
        for manifest in &planned.manifests {
            if let Some(files) = planned.files_by_manifest.get(&manifest.manifest_path) {
                for file in files {
                    file_spec_ids
                        .entry(file.file_path.clone())
                        .or_insert(manifest.partition_spec_id);
                }
            }
        }
        Ok(Self {
            schema,
            metadata: Some(metadata),
            manifests: planned.manifests,
            files_by_manifest: planned.files_by_manifest,
            data_files: planned.data_files,
            delete_files: planned.delete_files,
            backend: None,
            last_prune: Mutex::new(PruneMetrics::default()),
            read_schema: Some(read_schema),
            file_spec_ids,
        })
    }

    /// Build from an Arrow schema and planned files (tests / legacy).
    pub fn new(schema: SchemaRef, files: Vec<DataFileEntry>) -> Result<Self> {
        let mut data_files = Vec::new();
        let mut delete_files = Vec::new();
        for file in files {
            match file.content {
                DataFileContent::Data => data_files.push(file),
                DataFileContent::PositionDeletes | DataFileContent::EqualityDeletes => {
                    delete_files.push(file);
                }
            }
        }
        Ok(Self {
            schema,
            metadata: None,
            manifests: Vec::new(),
            files_by_manifest: BTreeMap::new(),
            data_files,
            delete_files,
            backend: None,
            last_prune: Mutex::new(PruneMetrics::default()),
            read_schema: None,
            file_spec_ids: BTreeMap::new(),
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

    fn spec_id_of(&self, file: &DataFileEntry) -> Option<i32> {
        self.file_spec_ids.get(&file.file_path).copied()
    }

    /// 设置错误信息中使用的表标识（M9-4A），例如 `<catalog>.<namespace>.<table>`。
    pub fn set_table_label(&mut self, label: String) {
        if let Some(read_schema) = self.read_schema.as_mut() {
            read_schema.table_label = label;
        }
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

fn read_parquet_file(path: &Path) -> (Option<SchemaRef>, Vec<DfResult<RecordBatch>>) {
    let Ok(file) = File::open(path) else {
        return (
            None,
            vec![Err(DataFusionError::External(Box::new(
                Error::invalid_argument(format!("cannot open {}", path.display())),
            )))],
        );
    };
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(file) else {
        return (
            None,
            vec![Err(DataFusionError::External(Box::new(
                Error::invalid_argument(format!("invalid parquet {}", path.display())),
            )))],
        );
    };
    let schema = Arc::clone(builder.schema());
    let Ok(reader) = builder.with_batch_size(8192).build() else {
        return (
            Some(schema),
            vec![Err(DataFusionError::External(Box::new(
                Error::invalid_argument(format!("invalid parquet {}", path.display())),
            )))],
        );
    };
    (Some(schema), collect_parquet_batches(reader))
}

fn read_parquet_bytes(
    bytes: Bytes,
    label: &str,
) -> (Option<SchemaRef>, Vec<DfResult<RecordBatch>>) {
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(bytes) else {
        return (
            None,
            vec![Err(DataFusionError::External(Box::new(
                Error::invalid_argument(format!("invalid parquet {label}")),
            )))],
        );
    };
    let schema = Arc::clone(builder.schema());
    let Ok(reader) = builder.with_batch_size(8192).build() else {
        return (
            Some(schema),
            vec![Err(DataFusionError::External(Box::new(
                Error::invalid_argument(format!("invalid parquet {label}")),
            )))],
        );
    };
    (Some(schema), collect_parquet_batches(reader))
}

fn collect_parquet_batches(
    reader: parquet::arrow::arrow_reader::ParquetRecordBatchReader,
) -> Vec<DfResult<RecordBatch>> {
    reader
        .map(|batch| {
            batch.map_err(|error| {
                DataFusionError::External(Box::new(Error::invalid_argument(error.to_string())))
            })
        })
        .collect()
}

fn batches_or_err(batches: Vec<DfResult<RecordBatch>>) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        out.push(batch.map_err(|e| Error::invalid_argument(e.to_string()))?);
    }
    Ok(out)
}

/// M9-4A：把数据文件批次按 field id 对齐到当前 schema（删除合并之前执行，
/// 使 equality delete 能按当前列名 / 类型匹配）。
fn align_batches(
    batches: Vec<RecordBatch>,
    read_schema: Option<&super::schema_evolution::ReadSchema>,
    file_path: &str,
    partition: &BTreeMap<String, String>,
    spec_id: Option<i32>,
    file_schema: Option<SchemaRef>,
) -> Result<Vec<RecordBatch>> {
    let Some(read_schema) = read_schema else {
        return Ok(batches);
    };
    // 0 行文件可能不产出任何批次：用文件 schema 构造空批次做同样的对齐校验，
    // 使缺失 required 列、部分 field id 等错误与非空文件一致。
    if batches.is_empty()
        && let Some(schema) = file_schema
    {
        let empty = RecordBatch::new_empty(schema);
        super::schema_evolution::align_data_batch(
            &empty,
            read_schema,
            file_path,
            partition,
            spec_id,
        )?;
        return Ok(batches);
    }
    batches
        .iter()
        .map(|b| {
            super::schema_evolution::align_data_batch(b, read_schema, file_path, partition, spec_id)
        })
        .collect()
}

fn apply_index_to_data_batches(
    batches: Vec<RecordBatch>,
    data_file: &DataFileEntry,
    index: &DeleteIndex,
) -> Result<Vec<RecordBatch>> {
    if index.position_by_path.is_empty() && index.equality_groups.is_empty() {
        return Ok(batches);
    }
    let mut offset = 0i64;
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        let n = batch.num_rows() as i64;
        let filtered = apply_deletes_to_batch(&batch, data_file, index, offset)?;
        offset += n;
        if filtered.num_rows() > 0 {
            out.push(filtered);
        }
    }
    Ok(out)
}

async fn build_delete_index(
    delete_files: &[DataFileEntry],
    data_files: &[DataFileEntry],
    metadata: Option<&IcebergTableMetadata>,
    backend: &Option<ScanBackend>,
    read_schema: Option<&super::schema_evolution::ReadSchema>,
) -> Result<DeleteIndex> {
    let mut index = DeleteIndex::default();
    if delete_files.is_empty() {
        return Ok(index);
    }
    let has_equality = delete_files
        .iter()
        .any(|f| f.content == DataFileContent::EqualityDeletes);
    if has_equality {
        let metadata = metadata.ok_or_else(|| {
            Error::unsupported("Iceberg equality delete merge requires table metadata")
        })?;
        validate_equality_delete_fields(metadata, delete_files)?;
    }

    for delete in delete_files {
        let batches = match backend {
            Some(ScanBackend::Local {
                sandbox,
                table_root,
            }) => {
                let path =
                    sandbox.resolve_existing(&delete.file_path, table_root, "delete file")?;
                batches_or_err(read_parquet_file(&path).1)?
            }
            Some(ScanBackend::Object { reader, table_root }) => {
                let bytes = reader
                    .read_bytes(&delete.file_path, table_root, "delete file")
                    .await?;
                batches_or_err(read_parquet_bytes(bytes, &delete.file_path).1)?
            }
            None => {
                let path = strip_file_uri(&delete.file_path);
                batches_or_err(read_parquet_file(&path).1)?
            }
        };
        match delete.content {
            DataFileContent::PositionDeletes => {
                let label = read_schema.map(|r| r.table_label.as_str()).unwrap_or("");
                ingest_position_delete_batches(&mut index, &batches, delete, data_files, label)?;
            }
            DataFileContent::EqualityDeletes => {
                let metadata = metadata.ok_or_else(|| {
                    Error::unsupported("Iceberg equality delete merge requires table metadata")
                })?;
                ingest_equality_delete_batches(
                    &mut index,
                    &batches,
                    delete,
                    metadata,
                    read_schema,
                )?;
            }
            DataFileContent::Data => {}
        }
    }
    Ok(index)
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
        let (data_files, delete_files, metrics) = match &self.metadata {
            Some(metadata) if !self.manifests.is_empty() => {
                let pruned =
                    prune_files(metadata, &self.manifests, &self.files_by_manifest, filters)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                (pruned.data_files, pruned.delete_files, pruned.metrics)
            }
            _ => (
                self.data_files.clone(),
                self.delete_files.clone(),
                PruneMetrics {
                    manifests_total: 0,
                    manifests_pruned: 0,
                    files_total: self.data_files.len(),
                    files_pruned: 0,
                },
            ),
        };
        *self.last_prune.lock().unwrap() = metrics;
        // M9-6B：同步上报到当前语句所属 Engine 的 OpsMetrics（未注入时静默）。
        if let Some(ops) = super::cache::current_ops_metrics() {
            ops.record_iceberg_prune(
                metrics.manifests_total as u64,
                metrics.manifests_pruned as u64,
                metrics.files_total as u64,
                metrics.files_pruned as u64,
            );
        }

        let index = build_delete_index(
            &delete_files,
            &data_files,
            self.metadata.as_ref(),
            &self.backend,
            self.read_schema.as_ref(),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // Read each data file, apply deletes, and emit pre-filtered batches.
        // StreamingTableExec still owns column projection so SELECT lists that
        // omit equality_ids columns stay correct after internal merge.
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
                    let (file_schema, raw) = read_parquet_file(&path);
                    let raw =
                        batches_or_err(raw).map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let raw = align_batches(
                        raw,
                        self.read_schema.as_ref(),
                        &file.file_path,
                        &file.partition,
                        self.spec_id_of(file),
                        file_schema,
                    )
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let filtered = apply_index_to_data_batches(raw, file, &index)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    partitions.push(Arc::new(BatchPartition {
                        schema: Arc::clone(&self.schema),
                        batches: filtered,
                    }));
                }
            }
            Some(ScanBackend::Object { reader, table_root }) => {
                for file in &data_files {
                    let bytes = reader
                        .read_bytes(&file.file_path, table_root, "data file")
                        .await
                        .map_err(|error| DataFusionError::External(Box::new(error)))?;
                    let (file_schema, raw) = read_parquet_bytes(bytes, &file.file_path);
                    let raw =
                        batches_or_err(raw).map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let raw = align_batches(
                        raw,
                        self.read_schema.as_ref(),
                        &file.file_path,
                        &file.partition,
                        self.spec_id_of(file),
                        file_schema,
                    )
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let filtered = apply_index_to_data_batches(raw, file, &index)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    partitions.push(Arc::new(BatchPartition {
                        schema: Arc::clone(&self.schema),
                        batches: filtered,
                    }));
                }
            }
            None => {
                for file in &data_files {
                    let path = strip_file_uri(&file.file_path);
                    let (file_schema, raw) = read_parquet_file(&path);
                    let raw =
                        batches_or_err(raw).map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let raw = align_batches(
                        raw,
                        self.read_schema.as_ref(),
                        &file.file_path,
                        &file.partition,
                        self.spec_id_of(file),
                        file_schema,
                    )
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    let filtered = apply_index_to_data_batches(raw, file, &index)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?;
                    partitions.push(Arc::new(BatchPartition {
                        schema: Arc::clone(&self.schema),
                        batches: filtered,
                    }));
                }
            }
        }
        if partitions.is_empty() {
            partitions.push(Arc::new(BatchPartition {
                schema: Arc::clone(&self.schema),
                batches: Vec::new(),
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
struct BatchPartition {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl PartitionStream for BatchPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let batches: Vec<DfResult<RecordBatch>> = self.batches.iter().cloned().map(Ok).collect();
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
