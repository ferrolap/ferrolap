//! Iceberg TableProvider with partition / stats pruning (M9-2B),
//! delete-file read-time merge (M9-3A), schema evolution (M9-4A), and
//! lazy streaming execution with Parquet projection & row-group pushdown (M9-6A).
//!
//! Position and equality delete files are planned with data files and applied
//! while streaming Parquet data. Non-Parquet data / delete files stay rejected.

use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};

use super::deletes::{
    DeleteIndex, apply_deletes_to_batch, ingest_equality_delete_batches,
    ingest_position_delete_batches, validate_equality_delete_fields,
};
use super::manifest::{
    IcebergManifestReader, MemoryManifestReader, apply_inherited_sequence_numbers,
};
use super::meta::IcebergTableMetadata;
use super::schema_evolution::{
    FileColumnPlan, ReadSchema, align_projected_batch, placeholder_array,
};
use super::stats::prune_files;
use super::store::{IcebergObjectReader, ResolvedLocation};
use super::types::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestFileEntry, PruneMetrics,
};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::memory::MemorySchemaProvider;
use datafusion::catalog::{CatalogProvider, SchemaProvider, Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DfResult, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use ferrolap_catalog::ExternalCatalogMeta;
use ferrolap_common::{Error, Result};
use futures::stream;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::{SchemaDescriptor, Type as ParquetSchemaType};

/// Internal streaming batch size for Iceberg Parquet decoding (M9-6A).
const DEFAULT_ICEBERG_BATCH_ROWS: usize = 8192;

/// Execution-time metrics recorded during lazy Iceberg Parquet streaming (M9-6A).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanExecutionMetrics {
    /// Total Parquet row groups inspected across opened data files.
    pub row_groups_total: usize,
    /// Parquet row groups skipped by conservative row-group statistics pushdown.
    pub row_groups_pruned: usize,
    /// Parquet row groups kept and scheduled for reading.
    pub row_groups_kept: usize,
    /// Sum of physical Parquet columns decoded across opened files with kept row groups.
    pub physical_columns_decoded: usize,
    /// Sum of total physical Parquet columns across opened files.
    pub physical_columns_total: usize,
    /// Number of data files opened during stream execution.
    pub data_files_opened: usize,
    /// Total raw rows decoded from Parquet before delete filtering.
    pub rows_decoded: usize,
}

#[derive(Debug, Default)]
struct ScanMetricsCounters {
    row_groups_total: AtomicUsize,
    row_groups_pruned: AtomicUsize,
    row_groups_kept: AtomicUsize,
    physical_columns_decoded: AtomicUsize,
    physical_columns_total: AtomicUsize,
    data_files_opened: AtomicUsize,
    rows_decoded: AtomicUsize,
}

impl ScanMetricsCounters {
    fn snapshot(&self) -> ScanExecutionMetrics {
        ScanExecutionMetrics {
            row_groups_total: self.row_groups_total.load(AtomicOrdering::Relaxed),
            row_groups_pruned: self.row_groups_pruned.load(AtomicOrdering::Relaxed),
            row_groups_kept: self.row_groups_kept.load(AtomicOrdering::Relaxed),
            physical_columns_decoded: self.physical_columns_decoded.load(AtomicOrdering::Relaxed),
            physical_columns_total: self.physical_columns_total.load(AtomicOrdering::Relaxed),
            data_files_opened: self.data_files_opened.load(AtomicOrdering::Relaxed),
            rows_decoded: self.rows_decoded.load(AtomicOrdering::Relaxed),
        }
    }
}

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
        super::stats::normalize_partition_values(_metadata, manifest.partition_spec_id, &mut files);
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
    /// S3/MinIO objects; bytes are fetched asynchronously inside the execution stream.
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
    backend: Option<Arc<ScanBackend>>,
    /// Last prune metrics observed by `scan` (for tests).
    last_prune: Mutex<PruneMetrics>,
    /// Last execution-time scan metrics (row-group pruning / projection / rows decoded).
    last_scan: Mutex<Arc<ScanMetricsCounters>>,
    /// 当前 schema 的对齐信息（M9-4A）；无元数据构造时为 `None`，不做对齐。
    read_schema: Option<Arc<ReadSchema>>,
    /// 数据文件路径 → 其 manifest 记录的 partition-spec-id（M9-4A）。
    file_spec_ids: Arc<BTreeMap<String, i32>>,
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
        let read_schema = ReadSchema::from_metadata(&metadata)?;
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
            last_scan: Mutex::new(Arc::new(ScanMetricsCounters::default())),
            read_schema: Some(Arc::new(read_schema)),
            file_spec_ids: Arc::new(file_spec_ids),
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
            last_scan: Mutex::new(Arc::new(ScanMetricsCounters::default())),
            read_schema: None,
            file_spec_ids: Arc::new(BTreeMap::new()),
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
        provider.backend = Some(Arc::new(ScanBackend::Local {
            sandbox,
            table_root,
        }));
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
        provider.backend = Some(Arc::new(ScanBackend::Object { reader, table_root }));
        Ok(provider)
    }

    /// 设置错误信息中使用的表标识（M9-4A），例如 `<catalog>.<namespace>.<table>`。
    pub fn set_table_label(&mut self, label: String) {
        if let Some(read_schema) = self.read_schema.as_mut() {
            Arc::make_mut(read_schema).table_label = label;
        }
    }

    /// Last prune metrics from the most recent `scan` call.
    pub fn last_prune_metrics(&self) -> PruneMetrics {
        *self.last_prune.lock().unwrap()
    }

    /// Execution-time scan metrics from the most recent `scan` call (M9-6A).
    pub fn last_scan_metrics(&self) -> ScanExecutionMetrics {
        self.last_scan.lock().unwrap().snapshot()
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
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(file) else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {}", path.display())),
        )))];
    };
    let Ok(reader) = builder.with_batch_size(DEFAULT_ICEBERG_BATCH_ROWS).build() else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {}", path.display())),
        )))];
    };
    collect_parquet_batches(reader)
}

fn read_parquet_bytes(bytes: Bytes, label: &str) -> Vec<DfResult<RecordBatch>> {
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(bytes) else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {label}")),
        )))];
    };
    let Ok(reader) = builder.with_batch_size(DEFAULT_ICEBERG_BATCH_ROWS).build() else {
        return vec![Err(DataFusionError::External(Box::new(
            Error::invalid_argument(format!("invalid parquet {label}")),
        )))];
    };
    collect_parquet_batches(reader)
}

fn collect_parquet_batches(reader: ParquetRecordBatchReader) -> Vec<DfResult<RecordBatch>> {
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

async fn build_delete_index(
    delete_files: &[DataFileEntry],
    data_files: &[DataFileEntry],
    metadata: Option<&IcebergTableMetadata>,
    backend: &Option<Arc<ScanBackend>>,
    read_schema: Option<&ReadSchema>,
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
        let batches = match backend.as_deref() {
            Some(ScanBackend::Local {
                sandbox,
                table_root,
            }) => {
                let path =
                    sandbox.resolve_existing(&delete.file_path, table_root, "delete file")?;
                batches_or_err(read_parquet_file(&path))?
            }
            Some(ScanBackend::Object { reader, table_root }) => {
                let bytes = reader
                    .read_bytes(&delete.file_path, table_root, "delete file")
                    .await?;
                batches_or_err(read_parquet_bytes(bytes, &delete.file_path))?
            }
            None => {
                let path = strip_file_uri(&delete.file_path);
                batches_or_err(read_parquet_file(&path))?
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

// ---------------------------------------------------------------------------
// Conservative Parquet row-group statistics pushdown (M9-6A)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum RgPredicate {
    Compare {
        col_idx: usize,
        op: Operator,
        literal: ScalarValue,
    },
    IsNull {
        col_idx: usize,
        is_null: bool,
    },
}

fn is_nan_scalar(value: &ScalarValue) -> bool {
    matches!(value, ScalarValue::Float32(Some(v)) if v.is_nan())
        || matches!(value, ScalarValue::Float64(Some(v)) if v.is_nan())
}

fn extract_literal(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => {
            if value.is_null() || is_nan_scalar(value) {
                return None;
            }
            Some(value.clone())
        }
        Expr::Alias(alias) => extract_literal(&alias.expr),
        Expr::Cast(cast) => {
            let inner = extract_literal(&cast.expr)?;
            let casted = inner.cast_to(cast.field.data_type()).ok()?;
            if casted.is_null() || is_nan_scalar(&casted) {
                return None;
            }
            Some(casted)
        }
        _ => None,
    }
}

/// Extract a table column index from an expression for conservative row-group pruning.
///
/// Only accepts direct column references (or aliases) and lossless `CAST(int32_col AS Int64)`.
fn extract_table_col_idx(expr: &Expr, table_schema: &Schema) -> Option<usize> {
    match expr {
        Expr::Column(col) => table_schema.index_of(&col.name).ok(),
        Expr::Alias(alias) => extract_table_col_idx(&alias.expr, table_schema),
        Expr::Cast(cast) if *cast.field.data_type() == DataType::Int64 => {
            let idx = extract_table_col_idx(&cast.expr, table_schema)?;
            if table_schema.field(idx).data_type() == &DataType::Int32 {
                Some(idx)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn extract_rg_predicates(filters: &[Expr], table_schema: &Schema) -> Vec<RgPredicate> {
    let mut out = Vec::new();
    for filter in filters {
        flatten_rg_expr(filter, table_schema, &mut out);
    }
    out
}

fn flatten_rg_expr(expr: &Expr, table_schema: &Schema, out: &mut Vec<RgPredicate>) {
    match expr {
        Expr::BinaryExpr(bin) if bin.op == Operator::And => {
            flatten_rg_expr(&bin.left, table_schema, out);
            flatten_rg_expr(&bin.right, table_schema, out);
        }
        Expr::Alias(alias) => flatten_rg_expr(&alias.expr, table_schema, out),
        Expr::BinaryExpr(bin) => {
            if !matches!(
                bin.op,
                Operator::Eq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
            ) {
                return;
            }
            if let (Some(col_idx), Some(literal)) = (
                extract_table_col_idx(&bin.left, table_schema),
                extract_literal(&bin.right),
            ) {
                out.push(RgPredicate::Compare {
                    col_idx,
                    op: bin.op,
                    literal,
                });
            } else if let (Some(col_idx), Some(literal)) = (
                extract_table_col_idx(&bin.right, table_schema),
                extract_literal(&bin.left),
            ) {
                let op = match bin.op {
                    Operator::Lt => Operator::Gt,
                    Operator::LtEq => Operator::GtEq,
                    Operator::Gt => Operator::Lt,
                    Operator::GtEq => Operator::LtEq,
                    other => other,
                };
                out.push(RgPredicate::Compare {
                    col_idx,
                    op,
                    literal,
                });
            }
        }
        Expr::Between(between) if !between.negated => {
            if let (Some(col_idx), Some(low), Some(high)) = (
                extract_table_col_idx(&between.expr, table_schema),
                extract_literal(&between.low),
                extract_literal(&between.high),
            ) {
                out.push(RgPredicate::Compare {
                    col_idx,
                    op: Operator::GtEq,
                    literal: low,
                });
                out.push(RgPredicate::Compare {
                    col_idx,
                    op: Operator::LtEq,
                    literal: high,
                });
            }
        }
        Expr::IsNull(inner) => {
            if let Some(col_idx) = extract_table_col_idx(inner, table_schema) {
                out.push(RgPredicate::IsNull {
                    col_idx,
                    is_null: true,
                });
            }
        }
        Expr::IsNotNull(inner) => {
            if let Some(col_idx) = extract_table_col_idx(inner, table_schema) {
                out.push(RgPredicate::IsNull {
                    col_idx,
                    is_null: false,
                });
            }
        }
        _ => {}
    }
}

fn count_parquet_leaves(ty: &ParquetSchemaType) -> usize {
    if ty.is_primitive() {
        1
    } else {
        ty.get_fields()
            .iter()
            .map(|child| count_parquet_leaves(child))
            .sum()
    }
}

/// Map a Parquet root schema field index to its leaf column index in `RowGroupMetaData::columns()`.
///
/// Returns `None` if the root field is out of bounds or non-primitive.
fn root_to_leaf_column_index(parquet_schema: &SchemaDescriptor, root_idx: usize) -> Option<usize> {
    let fields = parquet_schema.root_schema().get_fields();
    if root_idx >= fields.len() || !fields[root_idx].is_primitive() {
        return None;
    }
    let leaf_offset: usize = fields[..root_idx]
        .iter()
        .map(|f| count_parquet_leaves(f))
        .sum();
    if leaf_offset < parquet_schema.num_columns() {
        Some(leaf_offset)
    } else {
        None
    }
}

fn decode_be_i128(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xFFu8 } else { 0x00u8 };
    let mut buf = [fill; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buf))
}

/// Conservative disjointness check between predicate `col op x` and row-group bounds `[min, max]`.
///
/// When `min_exact` / `max_exact` is `false` (truncated statistics), `min <= true_min` and
/// `max >= true_max` hold, and we never treat a truncated bound as exact equality (`x == min`
/// or `x == max` conservatively keeps the row group).
fn bounds_disjoint<T: PartialOrd>(
    op: Operator,
    x: &T,
    min: &T,
    max: &T,
    min_exact: bool,
    max_exact: bool,
) -> bool {
    let (Some(cmp_min), Some(cmp_max)) = (x.partial_cmp(min), x.partial_cmp(max)) else {
        return false;
    };
    match op {
        Operator::Eq => cmp_min == Ordering::Less || cmp_max == Ordering::Greater,
        Operator::Lt => cmp_min == Ordering::Less || (min_exact && cmp_min == Ordering::Equal),
        Operator::LtEq => cmp_min == Ordering::Less,
        Operator::Gt => cmp_max == Ordering::Greater || (max_exact && cmp_max == Ordering::Equal),
        Operator::GtEq => cmp_max == Ordering::Greater,
        _ => false,
    }
}

fn predicate_excludes_row_group(
    pred: &RgPredicate,
    rg_meta: &RowGroupMetaData,
    parquet_schema: &SchemaDescriptor,
    table_schema: &Schema,
    column_plan: Option<&FileColumnPlan>,
    full_file_schema: &Schema,
) -> bool {
    let col_idx = match pred {
        RgPredicate::Compare { col_idx, .. } | RgPredicate::IsNull { col_idx, .. } => *col_idx,
    };
    let table_dt = table_schema.field(col_idx).data_type();

    // Locate physical root column & physical Arrow DataType unambiguously.
    let (file_root_idx, file_dt) = match column_plan {
        Some(plan) => match plan.physical_column_for_table_col(col_idx) {
            Some(pair) => pair,
            None => return false,
        },
        None => {
            if full_file_schema.fields().len() != table_schema.fields().len()
                || full_file_schema.field(col_idx).name() != table_schema.field(col_idx).name()
            {
                return false;
            }
            (col_idx, full_file_schema.field(col_idx).data_type())
        }
    };

    // §6 Ruling 3: Only exact type match or lossless int -> long promotion may prune.
    if !FileColumnPlan::is_rg_pruning_type_compatible(file_dt, table_dt) {
        return false;
    }

    let Some(leaf_idx) = root_to_leaf_column_index(parquet_schema, file_root_idx) else {
        return false;
    };
    let Some(stats) = rg_meta.column(leaf_idx).statistics() else {
        return false;
    };
    let rg_rows = rg_meta.num_rows();

    match pred {
        RgPredicate::IsNull { is_null, .. } => {
            let Some(null_count) = stats.null_count_opt() else {
                return false;
            };
            if *is_null {
                // IS NULL: skip iff guaranteed 0 nulls.
                null_count == 0
            } else {
                // IS NOT NULL: skip iff every row in the row group is null.
                rg_rows >= 0 && null_count == rg_rows as u64
            }
        }
        RgPredicate::Compare { op, literal, .. } => {
            if is_nan_scalar(literal) || literal.is_null() {
                return false;
            }
            // If all rows in the row group are null, no comparison predicate can match.
            if rg_rows > 0 && stats.null_count_opt() == Some(rg_rows as u64) {
                return true;
            }
            compare_stats_disjoint(*op, literal, file_dt, table_dt, stats)
        }
    }
}

fn compare_stats_disjoint(
    op: Operator,
    literal: &ScalarValue,
    file_dt: &DataType,
    table_dt: &DataType,
    stats: &Statistics,
) -> bool {
    match (file_dt, table_dt, stats) {
        (DataType::Boolean, DataType::Boolean, Statistics::Boolean(s)) => {
            if stats.is_min_max_deprecated() {
                return false;
            }
            let ScalarValue::Boolean(Some(x)) = literal else {
                return false;
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(op, x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (DataType::Int32, DataType::Int32 | DataType::Int64, Statistics::Int32(s)) => {
            let x = match literal {
                ScalarValue::Int32(Some(v)) => i64::from(*v),
                ScalarValue::Int64(Some(v)) => *v,
                _ => return false,
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            let min = i64::from(*min);
            let max = i64::from(*max);
            bounds_disjoint(op, &x, &min, &max, s.min_is_exact(), s.max_is_exact())
        }
        (DataType::Int64, DataType::Int64, Statistics::Int64(s)) => {
            let x = match literal {
                ScalarValue::Int32(Some(v)) => i64::from(*v),
                ScalarValue::Int64(Some(v)) => *v,
                _ => return false,
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(op, &x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (DataType::Float32, DataType::Float32, Statistics::Float(s)) => {
            let ScalarValue::Float32(Some(x)) = literal else {
                return false;
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            if x.is_nan() || min.is_nan() || max.is_nan() {
                return false;
            }
            bounds_disjoint(op, x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (DataType::Float64, DataType::Float64, Statistics::Double(s)) => {
            let ScalarValue::Float64(Some(x)) = literal else {
                return false;
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            if x.is_nan() || min.is_nan() || max.is_nan() {
                return false;
            }
            bounds_disjoint(op, x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (DataType::Date32, DataType::Date32, Statistics::Int32(s)) => {
            let ScalarValue::Date32(Some(x)) = literal else {
                return false;
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(op, x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Microsecond),
            Statistics::Int64(s),
        ) => {
            let ScalarValue::Time64Microsecond(Some(x)) = literal else {
                return false;
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(op, x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (
            DataType::Timestamp(TimeUnit::Microsecond, tz1),
            DataType::Timestamp(TimeUnit::Microsecond, tz2),
            Statistics::Int64(s),
        ) if tz1 == tz2 => {
            let ScalarValue::TimestampMicrosecond(Some(x), lit_tz) = literal else {
                return false;
            };
            if lit_tz != tz2 {
                return false;
            }
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(op, x, min, max, s.min_is_exact(), s.max_is_exact())
        }
        (
            DataType::Utf8 | DataType::LargeUtf8,
            DataType::Utf8 | DataType::LargeUtf8,
            Statistics::ByteArray(s),
        ) => {
            if stats.is_min_max_deprecated() {
                return false;
            }
            let x = match literal {
                ScalarValue::Utf8(Some(v))
                | ScalarValue::LargeUtf8(Some(v))
                | ScalarValue::Utf8View(Some(v)) => v.as_bytes(),
                _ => return false,
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(
                op,
                &x,
                &min.data(),
                &max.data(),
                s.min_is_exact(),
                s.max_is_exact(),
            )
        }
        (
            DataType::Binary | DataType::LargeBinary,
            DataType::Binary | DataType::LargeBinary,
            Statistics::ByteArray(s),
        ) => {
            if stats.is_min_max_deprecated() {
                return false;
            }
            let x = match literal {
                ScalarValue::Binary(Some(v))
                | ScalarValue::LargeBinary(Some(v))
                | ScalarValue::BinaryView(Some(v)) => v.as_slice(),
                _ => return false,
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(
                op,
                &x,
                &min.data(),
                &max.data(),
                s.min_is_exact(),
                s.max_is_exact(),
            )
        }
        (
            DataType::Binary | DataType::LargeBinary,
            DataType::Binary | DataType::LargeBinary,
            Statistics::FixedLenByteArray(s),
        ) => {
            if stats.is_min_max_deprecated() {
                return false;
            }
            let x = match literal {
                ScalarValue::Binary(Some(v))
                | ScalarValue::LargeBinary(Some(v))
                | ScalarValue::BinaryView(Some(v)) => v.as_slice(),
                _ => return false,
            };
            let (Some(min), Some(max)) = (s.min_opt(), s.max_opt()) else {
                return false;
            };
            bounds_disjoint(
                op,
                &x,
                &min.data(),
                &max.data(),
                s.min_is_exact(),
                s.max_is_exact(),
            )
        }
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2), _) if p1 == p2 && s1 == s2 => {
            let ScalarValue::Decimal128(Some(x), _, ls) = literal else {
                return false;
            };
            if ls != s2 {
                return false;
            }
            let (min, max, min_exact, max_exact) = match stats {
                Statistics::Int32(st) => {
                    let (Some(lo), Some(hi)) = (st.min_opt(), st.max_opt()) else {
                        return false;
                    };
                    (
                        i128::from(*lo),
                        i128::from(*hi),
                        st.min_is_exact(),
                        st.max_is_exact(),
                    )
                }
                Statistics::Int64(st) => {
                    let (Some(lo), Some(hi)) = (st.min_opt(), st.max_opt()) else {
                        return false;
                    };
                    (
                        i128::from(*lo),
                        i128::from(*hi),
                        st.min_is_exact(),
                        st.max_is_exact(),
                    )
                }
                Statistics::FixedLenByteArray(st) => {
                    if stats.is_min_max_deprecated() {
                        return false;
                    }
                    let (Some(lo), Some(hi)) = (st.min_opt(), st.max_opt()) else {
                        return false;
                    };
                    let (Some(lo), Some(hi)) =
                        (decode_be_i128(lo.data()), decode_be_i128(hi.data()))
                    else {
                        return false;
                    };
                    (lo, hi, st.min_is_exact(), st.max_is_exact())
                }
                Statistics::ByteArray(st) => {
                    if stats.is_min_max_deprecated() {
                        return false;
                    }
                    let (Some(lo), Some(hi)) = (st.min_opt(), st.max_opt()) else {
                        return false;
                    };
                    let (Some(lo), Some(hi)) =
                        (decode_be_i128(lo.data()), decode_be_i128(hi.data()))
                    else {
                        return false;
                    };
                    (lo, hi, st.min_is_exact(), st.max_is_exact())
                }
                _ => return false,
            };
            bounds_disjoint(op, x, &min, &max, min_exact, max_exact)
        }
        _ => false,
    }
}

fn row_group_can_skip(
    rg_meta: &RowGroupMetaData,
    parquet_schema: &SchemaDescriptor,
    predicates: &[RgPredicate],
    table_schema: &Schema,
    column_plan: Option<&FileColumnPlan>,
    full_file_schema: &Schema,
) -> bool {
    predicates.iter().any(|pred| {
        predicate_excludes_row_group(
            pred,
            rg_meta,
            parquet_schema,
            table_schema,
            column_plan,
            full_file_schema,
        )
    })
}

/// Compute which table columns must be materialized for `data_file`:
/// requested `projection` columns ∪ applicable equality-delete key columns.
fn compute_needed_table_cols(
    table_schema: &Schema,
    projection: Option<&[usize]>,
    data_file: &DataFileEntry,
    index: &DeleteIndex,
) -> Vec<bool> {
    let n = table_schema.fields().len();
    let mut needed = match projection {
        None => vec![true; n],
        Some(indices) => {
            let mut flags = vec![false; n];
            for &idx in indices {
                if idx < n {
                    flags[idx] = true;
                }
            }
            flags
        }
    };
    for group in &index.equality_groups {
        if group.num_rows == 0 {
            continue;
        }
        let seq_ok = group.sequence_number > data_file.sequence_number;
        let part_ok = group.partition.is_empty() || group.partition == data_file.partition;
        if !seq_ok || !part_ok {
            continue;
        }
        for col_name in &group.column_names {
            if let Ok(idx) = table_schema.index_of(col_name) {
                needed[idx] = true;
            }
        }
    }
    needed
}

fn align_legacy_projected_batch(
    batch: &RecordBatch,
    table_schema: &SchemaRef,
    physical_indices: &[usize],
) -> Result<RecordBatch> {
    if physical_indices.len() == table_schema.fields().len() {
        return Ok(batch.clone());
    }
    let rows = batch.num_rows();
    let mut col_map = BTreeMap::new();
    for (proj_idx, &file_idx) in physical_indices.iter().enumerate() {
        col_map.insert(file_idx, proj_idx);
    }
    let mut columns = Vec::with_capacity(table_schema.fields().len());
    for (idx, field) in table_schema.fields().iter().enumerate() {
        if let Some(&proj_idx) = col_map.get(&idx) {
            columns.push(Arc::clone(batch.column(proj_idx)));
        } else {
            columns.push(placeholder_array(field, rows)?);
        }
    }
    RecordBatch::try_new(Arc::clone(table_schema), columns)
        .map_err(|e| Error::invalid_argument(format!("cannot align projected batch: {e}")))
}

// ---------------------------------------------------------------------------
// Lazy PartitionStream implementation (M9-6A)
// ---------------------------------------------------------------------------

enum OpenFileSource {
    Local(PathBuf),
    Bytes(Bytes),
}

struct ActiveFile {
    file: DataFileEntry,
    source: OpenFileSource,
    metadata: ArrowReaderMetadata,
    projection_mask: ProjectionMask,
    column_plan: Option<FileColumnPlan>,
    legacy_physical_indices: Option<Vec<usize>>,
    /// Kept row groups as `(rg_idx, start_file_row_offset)`, where `start_file_row_offset`
    /// is the exact sum of `num_rows` of all preceding row groups (including skipped ones).
    kept_rgs: VecDeque<(usize, i64)>,
    current_reader: Option<(ParquetRecordBatchReader, i64)>,
}

struct StreamState {
    backend: Option<Arc<ScanBackend>>,
    files: VecDeque<DataFileEntry>,
    read_schema: Option<Arc<ReadSchema>>,
    table_schema: SchemaRef,
    file_spec_ids: Arc<BTreeMap<String, i32>>,
    projection: Option<Vec<usize>>,
    predicates: Arc<Vec<RgPredicate>>,
    delete_index: Arc<DeleteIndex>,
    early_stop_limit: Option<usize>,
    emitted_rows: usize,
    metrics: Arc<ScanMetricsCounters>,
    active: Option<ActiveFile>,
    done: bool,
}

impl StreamState {
    async fn open_next_file(&mut self, file: DataFileEntry) -> DfResult<ActiveFile> {
        let (source, metadata, label) = match self.backend.as_deref() {
            Some(ScanBackend::Local {
                sandbox,
                table_root,
            }) => {
                let path = sandbox
                    .resolve_existing(&file.file_path, table_root, "data file")
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let f = File::open(&path).map_err(|_| {
                    DataFusionError::External(Box::new(Error::invalid_argument(format!(
                        "cannot open {}",
                        path.display()
                    ))))
                })?;
                let label = path.display().to_string();
                let meta =
                    ArrowReaderMetadata::load(&f, ArrowReaderOptions::default()).map_err(|_| {
                        DataFusionError::External(Box::new(Error::invalid_argument(format!(
                            "invalid parquet {label}"
                        ))))
                    })?;
                (OpenFileSource::Local(path), meta, label)
            }
            Some(ScanBackend::Object { reader, table_root }) => {
                let bytes = reader
                    .read_bytes(&file.file_path, table_root, "data file")
                    .await
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let label = file.file_path.clone();
                let meta = ArrowReaderMetadata::load(&bytes, ArrowReaderOptions::default())
                    .map_err(|_| {
                        DataFusionError::External(Box::new(Error::invalid_argument(format!(
                            "invalid parquet {label}"
                        ))))
                    })?;
                (OpenFileSource::Bytes(bytes), meta, label)
            }
            None => {
                let path = strip_file_uri(&file.file_path);
                let f = File::open(&path).map_err(|_| {
                    DataFusionError::External(Box::new(Error::invalid_argument(format!(
                        "cannot open {}",
                        path.display()
                    ))))
                })?;
                let label = path.display().to_string();
                let meta =
                    ArrowReaderMetadata::load(&f, ArrowReaderOptions::default()).map_err(|_| {
                        DataFusionError::External(Box::new(Error::invalid_argument(format!(
                            "invalid parquet {label}"
                        ))))
                    })?;
                (OpenFileSource::Local(path), meta, label)
            }
        };

        let _ = label;
        let full_file_schema = Arc::clone(metadata.schema());
        let parquet_schema = metadata.parquet_schema();
        let needed_table_cols = compute_needed_table_cols(
            &self.table_schema,
            self.projection.as_deref(),
            &file,
            &self.delete_index,
        );

        // M9-4A compliance check & column mapping on FULL file schema BEFORE projection / RG pruning.
        let (column_plan, legacy_physical_indices, physical_indices) =
            if let Some(read_schema) = self.read_schema.as_deref() {
                let spec_id = self.file_spec_ids.get(&file.file_path).copied();
                let plan = FileColumnPlan::build(
                    read_schema,
                    Arc::clone(&full_file_schema),
                    &file.file_path,
                    &file.partition,
                    spec_id,
                    needed_table_cols,
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let phys = plan.physical_indices().to_vec();
                (Some(plan), None, phys)
            } else if full_file_schema.fields().len() == self.table_schema.fields().len() {
                let phys: Vec<usize> = needed_table_cols
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &need)| need.then_some(i))
                    .collect();
                (None, Some(phys.clone()), phys)
            } else {
                let phys: Vec<usize> = (0..full_file_schema.fields().len()).collect();
                (None, None, phys)
            };

        let projection_mask =
            ProjectionMask::roots(parquet_schema, physical_indices.iter().copied());

        // Conservative Parquet row-group statistics pushdown.
        // Always accumulate exact preceding num_rows (including skipped RGs) for position deletes.
        let row_groups = metadata.metadata().row_groups();
        let mut kept_rgs = VecDeque::new();
        let mut running_offset: i64 = 0;
        let mut pruned_count: usize = 0;

        for (rg_idx, rg_meta) in row_groups.iter().enumerate() {
            let rg_start_offset = running_offset;
            running_offset += rg_meta.num_rows();
            if !self.predicates.is_empty()
                && row_group_can_skip(
                    rg_meta,
                    parquet_schema,
                    &self.predicates,
                    &self.table_schema,
                    column_plan.as_ref(),
                    &full_file_schema,
                )
            {
                pruned_count += 1;
                continue;
            }
            kept_rgs.push_back((rg_idx, rg_start_offset));
        }

        self.metrics
            .data_files_opened
            .fetch_add(1, AtomicOrdering::Relaxed);
        self.metrics
            .physical_columns_total
            .fetch_add(full_file_schema.fields().len(), AtomicOrdering::Relaxed);
        if !kept_rgs.is_empty() {
            self.metrics
                .physical_columns_decoded
                .fetch_add(physical_indices.len(), AtomicOrdering::Relaxed);
        }
        self.metrics
            .row_groups_total
            .fetch_add(row_groups.len(), AtomicOrdering::Relaxed);
        self.metrics
            .row_groups_pruned
            .fetch_add(pruned_count, AtomicOrdering::Relaxed);
        self.metrics
            .row_groups_kept
            .fetch_add(kept_rgs.len(), AtomicOrdering::Relaxed);

        Ok(ActiveFile {
            file,
            source,
            metadata,
            projection_mask,
            column_plan,
            legacy_physical_indices,
            kept_rgs,
            current_reader: None,
        })
    }

    fn build_rg_reader(active: &ActiveFile, rg_idx: usize) -> DfResult<ParquetRecordBatchReader> {
        match &active.source {
            OpenFileSource::Local(path) => {
                let f = File::open(path).map_err(|_| {
                    DataFusionError::External(Box::new(Error::invalid_argument(format!(
                        "cannot open {}",
                        path.display()
                    ))))
                })?;
                ParquetRecordBatchReaderBuilder::new_with_metadata(f, active.metadata.clone())
                    .with_projection(active.projection_mask.clone())
                    .with_row_groups(vec![rg_idx])
                    .with_batch_size(DEFAULT_ICEBERG_BATCH_ROWS)
                    .build()
                    .map_err(|_| {
                        DataFusionError::External(Box::new(Error::invalid_argument(format!(
                            "invalid parquet {}",
                            path.display()
                        ))))
                    })
            }
            OpenFileSource::Bytes(bytes) => ParquetRecordBatchReaderBuilder::new_with_metadata(
                bytes.clone(),
                active.metadata.clone(),
            )
            .with_projection(active.projection_mask.clone())
            .with_row_groups(vec![rg_idx])
            .with_batch_size(DEFAULT_ICEBERG_BATCH_ROWS)
            .build()
            .map_err(|_| {
                DataFusionError::External(Box::new(Error::invalid_argument(format!(
                    "invalid parquet {}",
                    active.file.file_path
                ))))
            }),
        }
    }

    async fn next_batch(&mut self) -> DfResult<Option<RecordBatch>> {
        loop {
            if self.done
                || self
                    .early_stop_limit
                    .is_some_and(|limit| self.emitted_rows >= limit)
            {
                self.done = true;
                self.active = None;
                return Ok(None);
            }

            if self.active.is_none() {
                let Some(next_file) = self.files.pop_front() else {
                    self.done = true;
                    return Ok(None);
                };
                self.active = Some(self.open_next_file(next_file).await?);
            }

            let active = self.active.as_mut().expect("active set above");
            if active.current_reader.is_none() {
                let Some((rg_idx, start_offset)) = active.kept_rgs.pop_front() else {
                    self.active = None;
                    continue;
                };
                let reader = Self::build_rg_reader(active, rg_idx)?;
                active.current_reader = Some((reader, start_offset));
            }

            let (reader, current_offset) = active.current_reader.as_mut().expect("reader set");
            let next = reader.next();
            let Some(batch_res) = next else {
                active.current_reader = None;
                continue;
            };
            let raw_batch = batch_res.map_err(|e| {
                DataFusionError::External(Box::new(Error::invalid_argument(e.to_string())))
            })?;
            let raw_rows = raw_batch.num_rows();
            self.metrics
                .rows_decoded
                .fetch_add(raw_rows, AtomicOrdering::Relaxed);

            let batch_offset = *current_offset;
            *current_offset += raw_rows as i64;

            let aligned = if let (Some(plan), Some(read_schema)) =
                (active.column_plan.as_ref(), self.read_schema.as_deref())
            {
                let spec_id = self.file_spec_ids.get(&active.file.file_path).copied();
                align_projected_batch(
                    &raw_batch,
                    plan,
                    read_schema,
                    &active.file.file_path,
                    &active.file.partition,
                    spec_id,
                )
                .map_err(|e| DataFusionError::External(Box::new(e)))?
            } else if let Some(phys) = active.legacy_physical_indices.as_deref() {
                align_legacy_projected_batch(&raw_batch, &self.table_schema, phys)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            } else {
                raw_batch
            };

            let filtered = if self.delete_index.position_by_path.is_empty()
                && self.delete_index.equality_groups.is_empty()
            {
                aligned
            } else {
                apply_deletes_to_batch(&aligned, &active.file, &self.delete_index, batch_offset)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?
            };

            if filtered.num_rows() == 0 {
                continue;
            }

            if let Some(limit) = self.early_stop_limit {
                let remaining = limit.saturating_sub(self.emitted_rows);
                if remaining == 0 {
                    self.done = true;
                    self.active = None;
                    return Ok(None);
                }
                if filtered.num_rows() >= remaining {
                    let out = if filtered.num_rows() > remaining {
                        filtered.slice(0, remaining)
                    } else {
                        filtered
                    };
                    self.emitted_rows += out.num_rows();
                    self.done = true;
                    self.active = None;
                    return Ok(Some(out));
                }
                self.emitted_rows += filtered.num_rows();
            }

            return Ok(Some(filtered));
        }
    }
}

struct IcebergPartitionStream {
    schema: SchemaRef,
    backend: Option<Arc<ScanBackend>>,
    data_files: Vec<DataFileEntry>,
    read_schema: Option<Arc<ReadSchema>>,
    file_spec_ids: Arc<BTreeMap<String, i32>>,
    projection: Option<Vec<usize>>,
    predicates: Arc<Vec<RgPredicate>>,
    delete_index: Arc<DeleteIndex>,
    early_stop_limit: Option<usize>,
    metrics: Arc<ScanMetricsCounters>,
}

impl fmt::Debug for IcebergPartitionStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergPartitionStream")
            .field("data_files", &self.data_files.len())
            .field("early_stop_limit", &self.early_stop_limit)
            .finish_non_exhaustive()
    }
}

impl PartitionStream for IcebergPartitionStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = Arc::clone(&self.schema);
        let state = StreamState {
            backend: self.backend.clone(),
            files: self.data_files.iter().cloned().collect(),
            read_schema: self.read_schema.clone(),
            table_schema: Arc::clone(&self.schema),
            file_spec_ids: Arc::clone(&self.file_spec_ids),
            projection: self.projection.clone(),
            predicates: Arc::clone(&self.predicates),
            delete_index: Arc::clone(&self.delete_index),
            early_stop_limit: self.early_stop_limit,
            emitted_rows: 0,
            metrics: Arc::clone(&self.metrics),
            active: None,
            done: false,
        };
        let s = stream::try_unfold(state, |mut st| async move {
            match st.next_batch().await? {
                Some(batch) => Ok(Some((batch, st))),
                None => Ok(None),
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(schema, s))
    }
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

        let scan_counters = Arc::new(ScanMetricsCounters::default());
        *self.last_scan.lock().unwrap() = Arc::clone(&scan_counters);

        let index = build_delete_index(
            &delete_files,
            &data_files,
            self.metadata.as_ref(),
            &self.backend,
            self.read_schema.as_deref(),
        )
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let predicates = Arc::new(extract_rg_predicates(filters, &self.schema));
        // §6 Ruling 5: Only early-stop on limit when filters is empty.
        let early_stop_limit = limit.filter(|_| filters.is_empty());

        // Lazy partition stream: data files are opened, projected, RG-pruned,
        // aligned, and delete-filtered only during execution (never in scan()).
        // StreamingTableExec still owns final column projection to the caller's indices.
        let partition: Arc<dyn PartitionStream> = Arc::new(IcebergPartitionStream {
            schema: Arc::clone(&self.schema),
            backend: self.backend.clone(),
            data_files,
            read_schema: self.read_schema.clone(),
            file_spec_ids: Arc::clone(&self.file_spec_ids),
            projection: projection.cloned(),
            predicates,
            delete_index: Arc::new(index),
            early_stop_limit,
            metrics: scan_counters,
        });

        Ok(Arc::new(StreamingTableExec::try_new(
            Arc::clone(&self.schema),
            vec![partition],
            projection,
            None,
            false,
            early_stop_limit,
        )?))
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
