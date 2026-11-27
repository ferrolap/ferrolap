//! Columnar `TableWriter`: per-bucket MemTables, sort, Parquet segments,
//! file statistics, and small-file protection (storage design §6.1–§6.3, §8.6).

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{ArrayRef, UInt32Array};
use arrow::compute::{SortColumn, SortOptions, concat_batches, lexsort_to_indices, take};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::TableMeta;
use ferrolap_common::{ColumnId, Error, ErrorKind, Result, TxnId};
use ferrolap_storage_api::{
    CommitOp, DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin,
    ManifestRef, PendingCommit, SegmentFormatId, TableHead, TableWriter, WriteOptions, WriteStats,
    encode_manifest, new_file_id,
};
use object_store::ObjectStore;
use parquet::file::properties::WriterProperties;

use crate::ColumnarWriteConfig;
use crate::bucket::BucketRouter;
use crate::faults::{FaultInjector, FaultPoint};
use crate::handle::create_age_timestamp_fallback;
use crate::objects::put_create;
use crate::segment::{encode_segment, segment_schema, sort_positions, table_properties};
use crate::stats::{StatsPart, column_stats, covered_columns, merge_stats, sort_key_ranges};

/// One `(writer, bucket)` MemTable: buffered batches without row merging.
#[derive(Default)]
struct MemTable {
    batches: Vec<RecordBatch>,
    bytes: u64,
}

pub(crate) struct WriterInit {
    pub table: TableMeta,
    pub schema: SchemaRef,
    pub store: Arc<dyn ObjectStore>,
    pub head: TableHead,
    pub prefix: String,
    pub txn: TxnId,
    pub opts: WriteOptions,
    pub faults: FaultInjector,
    pub config: ColumnarWriteConfig,
    pub base_files: u32,
}

pub(crate) struct ColumnarWriter {
    table: TableMeta,
    schema: SchemaRef,
    segment_schema: SchemaRef,
    props: WriterProperties,
    sort: Vec<usize>,
    covered: Vec<usize>,
    router: BucketRouter,
    memtables: Vec<MemTable>,
    buffered: u64,
    files: Vec<DataFileEntry>,
    store: Arc<dyn ObjectStore>,
    head: TableHead,
    prefix: String,
    txn: TxnId,
    opts: WriteOptions,
    faults: FaultInjector,
    config: ColumnarWriteConfig,
    base_files: u32,
}

fn file_limit_error(files: u64, limit: u32) -> Error {
    Error::new(
        ErrorKind::ResourceExhausted,
        format!(
            "table file limit exceeded: {files} files > max_files_per_table {limit}; \
             enable Compaction or load in larger batches"
        ),
    )
}

impl ColumnarWriter {
    pub(crate) fn new(init: WriterInit) -> Result<Self> {
        let sort = sort_positions(&init.table)?;
        let props = table_properties(&init.table, &sort);
        let router = BucketRouter::new(&init.table, init.txn.0)?;
        let buckets = match &init.table.bucket_scheme {
            ferrolap_catalog::BucketScheme::Random { buckets }
            | ferrolap_catalog::BucketScheme::Hash { buckets, .. } => *buckets as usize,
        };
        let mut memtables = Vec::with_capacity(buckets);
        memtables.resize_with(buckets, MemTable::default);
        Ok(Self {
            segment_schema: segment_schema(&init.table),
            covered: covered_columns(&init.table),
            schema: init.schema,
            table: init.table,
            props,
            sort,
            router,
            memtables,
            buffered: 0,
            files: Vec::new(),
            store: init.store,
            head: init.head,
            prefix: init.prefix,
            txn: init.txn,
            opts: init.opts,
            faults: init.faults,
            config: init.config,
            base_files: init.base_files,
        })
    }

    fn check_deadline(&self) -> Result<()> {
        if self
            .opts
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorKind::Timeout,
                "columnar write deadline exceeded",
            ));
        }
        Ok(())
    }

    /// Route one slice into the bucket MemTables and flush on thresholds.
    async fn buffer(&mut self, batch: RecordBatch) -> Result<()> {
        let rows = batch.num_rows();
        let ids = self.router.route(batch.columns(), rows)?;
        let mut per_bucket: Vec<Vec<u32>> = vec![Vec::new(); self.memtables.len()];
        for (row, bucket) in ids.into_iter().enumerate() {
            per_bucket
                .get_mut(bucket as usize)
                .ok_or_else(|| Error::internal("bucket id out of range"))?
                .push(row as u32);
        }
        let mut touched = Vec::new();
        for (bucket, indices) in per_bucket.into_iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let indices = UInt32Array::from(indices);
            let columns = batch
                .columns()
                .iter()
                .map(|column| take(column.as_ref(), &indices, None))
                .collect::<std::result::Result<Vec<ArrayRef>, _>>()
                .map_err(arrow_error)?;
            let part =
                RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(arrow_error)?;
            let bytes = part.get_array_memory_size() as u64;
            let memtable = &mut self.memtables[bucket];
            memtable.bytes = memtable.bytes.saturating_add(bytes);
            memtable.batches.push(part);
            self.buffered = self.buffered.saturating_add(bytes);
            touched.push(bucket);
        }
        for bucket in touched {
            if self.memtables[bucket].bytes >= self.config.write_buffer_size {
                self.flush(bucket).await?;
            }
        }
        if let Some(quota) = self.opts.memory_quota {
            // Early flush instead of spilling (§6.2): flush the largest
            // MemTables until the transaction's write buffer fits again.
            while self.buffered > quota {
                let Some((bucket, _)) = self
                    .memtables
                    .iter()
                    .enumerate()
                    .filter(|(_, memtable)| memtable.bytes > 0)
                    .max_by_key(|(_, memtable)| memtable.bytes)
                else {
                    break;
                };
                self.flush(bucket).await?;
            }
        }
        Ok(())
    }

    /// Sort a bucket's MemTable and write it as one Parquet segment.
    async fn flush(&mut self, bucket: usize) -> Result<()> {
        let memtable = std::mem::take(&mut self.memtables[bucket]);
        self.buffered = self.buffered.saturating_sub(memtable.bytes);
        if memtable.batches.is_empty() {
            return Ok(());
        }
        let files = u64::from(self.base_files) + self.files.len() as u64 + 1;
        if files > u64::from(self.config.max_files_per_table) {
            return Err(file_limit_error(files, self.config.max_files_per_table));
        }
        let batch = concat_batches(&self.schema, &memtable.batches).map_err(arrow_error)?;
        drop(memtable);
        let batch = self.sort_batch(batch)?;
        let encoded = encode_segment(&self.segment_schema, &self.props, &batch)?;
        let mut columns = Vec::with_capacity(self.covered.len());
        for &index in &self.covered {
            columns.push(column_stats(
                self.table.columns[index].id,
                batch.column(index),
                encoded.uncompressed.get(index).copied().unwrap_or_default(),
            )?);
        }
        let data_id = new_file_id();
        let path = format!("{}data/{data_id}.parquet", self.prefix);
        let entry = DataFileEntry {
            path: path.clone(),
            format: SegmentFormatId::ParquetV0,
            bucket_id: bucket as u32,
            bucket_scheme_version: self.router.scheme_version(),
            partition_id: None,
            num_rows: batch.num_rows() as u64,
            file_size: encoded.bytes.len() as u64,
            footer_size: encoded.footer_size,
            created_ms: create_age_timestamp_fallback(data_id).unwrap_or_default() as i64,
            columns,
            sort_key: self.table.clustering_key.clone(),
            deletion_vector: None,
        };
        put_create(self.store.as_ref(), &path, encoded.bytes).await?;
        self.faults.check(FaultPoint::AfterDataFile)?;
        self.files.push(entry);
        Ok(())
    }

    fn sort_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        if self.sort.is_empty() || batch.num_rows() < 2 {
            return Ok(batch);
        }
        let keys = self
            .sort
            .iter()
            .map(|&index| SortColumn {
                values: Arc::clone(batch.column(index)),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            })
            .collect::<Vec<_>>();
        let indices = lexsort_to_indices(&keys, None).map_err(arrow_error)?;
        let columns = batch
            .columns()
            .iter()
            .map(|column| take(column.as_ref(), &indices, None))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(arrow_error)?;
        RecordBatch::try_new(batch.schema(), columns).map_err(arrow_error)
    }
}

fn arrow_error(err: arrow::error::ArrowError) -> Error {
    Error::internal(format!("columnar write: {err}"))
}

#[async_trait]
impl TableWriter for ColumnarWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.check_deadline()?;
        if batch.schema().fields() != self.schema.fields() {
            return Err(Error::invalid_argument(
                "write batch fields differ from the table schema",
            ));
        }
        for (field, column) in self.schema.fields().iter().zip(batch.columns()) {
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(Error::internal(format!(
                    "write batch has NULL in non-nullable column {}",
                    field.name()
                )));
            }
        }
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(());
        }
        // An oversized batch is cut into row slices inside the writer (§6.2).
        let size = batch.get_array_memory_size() as u64;
        let step = match self.opts.memory_quota {
            Some(quota) if size > quota && quota > 0 => {
                ((rows as u128 * u128::from(quota)) / u128::from(size)).max(1) as usize
            }
            Some(0) => 1,
            _ => rows,
        };
        let mut offset = 0;
        while offset < rows {
            let len = step.min(rows - offset);
            self.buffer(batch.slice(offset, len)).await?;
            offset += len;
        }
        Ok(())
    }

    async fn finish(mut self: Box<Self>) -> Result<PendingCommit> {
        self.check_deadline()?;
        for bucket in 0..self.memtables.len() {
            self.flush(bucket).await?;
        }
        let mut stats = WriteStats::default();
        let mut manifests = Vec::new();
        if !self.files.is_empty() {
            stats = WriteStats {
                rows: self.files.iter().map(|file| file.num_rows).sum(),
                bytes: self.files.iter().map(|file| file.file_size).sum(),
                files: self.files.len() as u32,
            };
            let mut buckets: Vec<u32> = self.files.iter().map(|file| file.bucket_id).collect();
            buckets.sort_unstable();
            buckets.dedup();
            let column_ids: Vec<ColumnId> = self
                .covered
                .iter()
                .map(|&index| self.table.columns[index].id)
                .collect();
            let parts: Vec<StatsPart<'_>> = self
                .files
                .iter()
                .map(|file| StatsPart {
                    num_rows: file.num_rows,
                    columns: &file.columns,
                })
                .collect();
            let merged = merge_stats(&column_ids, &parts)?;
            let column_ranges = sort_key_ranges(&self.table.clustering_key, &merged);
            let manifest_id = new_file_id();
            let manifest = Manifest {
                format_version: MANIFEST_FORMAT_VERSION,
                manifest_id,
                table_id: self.table.id,
                schema_version: self.opts.expected_schema_version,
                kind: ManifestKind::ColumnSegment,
                created_by: ManifestOrigin::Commit { txn: self.txn },
                files: std::mem::take(&mut self.files),
            };
            let manifest_path = format!("{}manifest/{manifest_id}.json", self.prefix);
            put_create(
                self.store.as_ref(),
                &manifest_path,
                encode_manifest(&manifest)?,
            )
            .await?;
            self.faults.check(FaultPoint::AfterManifest)?;
            manifests.push(ManifestRef {
                path: manifest_path,
                kind: manifest.kind,
                added_in_version: self.head.version,
                num_files: stats.files,
                num_rows: stats.rows,
                bytes: stats.bytes,
                buckets,
                column_ranges,
                columns: merged,
            });
        }
        Ok(PendingCommit {
            txn: self.txn,
            base_version: self.head.version,
            expected_schema_version: self.opts.expected_schema_version,
            expected_data_epoch: self.head.data_epoch,
            op: CommitOp::Append { manifests },
            stats,
        })
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        // Segments already flushed stay unreferenced and are left to GC (§6.1).
        Ok(())
    }
}
