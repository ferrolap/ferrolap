//! Columnar `TableWriter`: per-bucket MemTables, sort, Parquet segments,
//! file statistics, and small-file protection (storage design §6.1–§6.3, §8.6).

use std::collections::VecDeque;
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

use crate::ColumnarWriteOptions;
use crate::bucket::BucketRouter;
use crate::budget::{MemReservation, TxnShared};
use crate::faults::{FaultInjector, FaultPoint};
use crate::handle::{FormatState, create_age_timestamp_fallback, read_published_head};
use crate::objects::{put_create, read_snapshot};
use crate::segment::{encode_segment, segment_schema, sort_positions, table_properties};
use crate::stats::{StatsPart, column_stats, covered_columns, merge_stats, sort_key_ranges};

/// One `(writer, bucket)` MemTable: buffered batches without row merging.
/// Its bytes are reserved in the transaction budget until the MemTable is
/// dropped (after its segment is stored, on error, or on cancellation).
struct MemTable {
    batches: Vec<RecordBatch>,
    reservation: MemReservation,
}

impl MemTable {
    fn new(shared: &Arc<TxnShared>) -> Self {
        Self {
            batches: Vec::new(),
            reservation: MemReservation::empty(shared),
        }
    }

    fn bytes(&self) -> u64 {
        self.reservation.bytes()
    }
}

pub(crate) struct WriterInit {
    pub state: Arc<FormatState>,
    pub shared: Arc<TxnShared>,
    pub table: TableMeta,
    pub schema: SchemaRef,
    pub store: Arc<dyn ObjectStore>,
    pub head: TableHead,
    pub prefix: String,
    pub txn: TxnId,
    pub opts: WriteOptions,
    pub faults: FaultInjector,
    pub config: ColumnarWriteOptions,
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
    files: Vec<DataFileEntry>,
    store: Arc<dyn ObjectStore>,
    head: TableHead,
    prefix: String,
    txn: TxnId,
    opts: WriteOptions,
    faults: FaultInjector,
    config: ColumnarWriteOptions,
    base_files: u32,
    state: Arc<FormatState>,
    shared: Arc<TxnShared>,
    /// Set while a `write()` is in progress and left set if it fails or is
    /// cancelled: some segments may be written, so the writer must not
    /// produce a `PendingCommit` for a partial write.
    failed: bool,
    /// Segments this writer wrote and keeps counted in `shared.files`.
    /// `finish()` 成功产出 `PendingCommit` 时清零，计数随事务保留到提交或
    /// 放弃；其余情况（`abort()`、`finish()` 失败、被取消或直接析构）都由
    /// `Drop` 归还，且只归还一次。
    kept_files: u64,
}

impl Drop for ColumnarWriter {
    fn drop(&mut self) {
        self.shared
            .release_files(std::mem::take(&mut self.kept_files));
    }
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
        let props = table_properties(&init.table, &sort, &init.config);
        let router = BucketRouter::new(&init.table, init.txn.0)?;
        let buckets = match &init.table.bucket_scheme {
            ferrolap_catalog::BucketScheme::Random { buckets }
            | ferrolap_catalog::BucketScheme::Hash { buckets, .. } => *buckets as usize,
        };
        let mut memtables = Vec::with_capacity(buckets);
        memtables.resize_with(buckets, || MemTable::new(&init.shared));
        Ok(Self {
            segment_schema: segment_schema(&init.table),
            covered: covered_columns(&init.table),
            schema: init.schema,
            table: init.table,
            props,
            sort,
            router,
            memtables,
            files: Vec::new(),
            store: init.store,
            head: init.head,
            prefix: init.prefix,
            txn: init.txn,
            opts: init.opts,
            faults: init.faults,
            config: init.config,
            base_files: init.base_files,
            state: init.state,
            shared: init.shared,
            failed: false,
            kept_files: 0,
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

    fn largest_memtable(&self) -> Option<usize> {
        self.memtables
            .iter()
            .enumerate()
            .filter(|(_, memtable)| !memtable.batches.is_empty())
            .max_by_key(|(_, memtable)| memtable.bytes())
            .map(|(bucket, _)| bucket)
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
        for (bucket, indices) in per_bucket.into_iter().enumerate() {
            if indices.is_empty() {
                continue;
            }
            let part = take_rows(&self.schema, &batch, &UInt32Array::from(indices))?;
            // The part exists from here on: count it in the transaction's
            // write buffer at once, including while we wait for flushes.
            let held = self
                .shared
                .force_reserve(part.get_array_memory_size() as u64);
            // Early flush instead of spilling (§6.2): flush our own largest
            // MemTables until the transaction buffer (which already includes
            // this part) fits `memory_quota`.
            let fits = loop {
                if self.shared.within(self.opts.memory_quota) {
                    break true;
                }
                match self.largest_memtable() {
                    Some(largest) => self.flush(largest).await?,
                    None => break false,
                }
            };
            if fits {
                let memtable = &mut self.memtables[bucket];
                memtable.reservation.absorb(held);
                memtable.batches.push(part);
                if memtable.bytes() >= self.config.write_buffer_size {
                    self.flush(bucket).await?;
                }
            } else {
                // Other writers of this transaction hold the budget and we
                // have nothing buffered to release: do not keep the part
                // buffered, write it straight out as its own segment.
                let memtable = MemTable {
                    batches: vec![part],
                    reservation: held,
                };
                self.write_segment(bucket, memtable).await?;
            }
        }
        Ok(())
    }

    /// Current `num_files` of the latest published Snapshot. Falls back to
    /// the count seen at `writer()` when the head cannot be read; the
    /// commit-time check remains authoritative.
    async fn published_files(&self) -> u32 {
        let Some(meta) = self.state.meta() else {
            return self.base_files;
        };
        let Ok(head) = read_published_head(meta.as_ref(), self.table.id).await else {
            return self.base_files;
        };
        if head.version == self.head.version && head.snapshot_path == self.head.snapshot_path {
            return self.base_files;
        }
        if let Some(resolved) = self.state.cache.get(self.table.id, &head) {
            return resolved.snapshot.summary.num_files;
        }
        match read_snapshot(
            self.store.as_ref(),
            self.table.id,
            head.version,
            &head.snapshot_path,
        )
        .await
        {
            Ok(snapshot) => snapshot.summary.num_files,
            Err(_) => self.base_files,
        }
    }

    /// Sort a bucket's MemTable and write it as one Parquet segment.
    async fn flush(&mut self, bucket: usize) -> Result<()> {
        if self.memtables[bucket].batches.is_empty() {
            return Ok(());
        }
        let memtable = std::mem::replace(&mut self.memtables[bucket], MemTable::new(&self.shared));
        self.write_segment(bucket, memtable).await
    }

    /// Write `memtable` as one segment of `bucket`.
    ///
    /// The MemTable's reservation and the encoder's memory stay counted until
    /// the segment is stored; both guards are released exactly once on
    /// success, error, or cancellation.
    async fn write_segment(&mut self, bucket: usize, memtable: MemTable) -> Result<()> {
        // Small-file protection while writing (§6.3): latest published
        // Snapshot + this transaction's claimed segments + this one, claimed
        // atomically across the transaction's writers.
        let published = u64::from(self.published_files().await);
        let slot = self
            .shared
            .try_claim_file(published, self.config.max_files_per_table)
            .map_err(|files| file_limit_error(files, self.config.max_files_per_table))?;
        let batch = concat_batches(&self.schema, &memtable.batches).map_err(arrow_error)?;
        let batch = self.sort_batch(batch)?;
        let mut encoding = MemReservation::empty(&self.shared);
        let encoded = encode_segment(&self.segment_schema, &self.props, &batch, |bytes| {
            encoding.resize(bytes)
        })?;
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
        drop(batch);
        put_create(self.store.as_ref(), &path, encoded.bytes).await?;
        slot.keep();
        self.kept_files += 1;
        drop(memtable);
        drop(encoding);
        self.faults.check(FaultPoint::AfterDataFile)?;
        self.files.push(entry);
        Ok(())
    }

    /// Cut a batch into row slices whose compacted size fits `memory_quota`
    /// (§6.2: oversized batches are sliced inside the writer), then buffer them
    /// in order.
    async fn write_sliced(&mut self, batch: RecordBatch) -> Result<()> {
        let Some(quota) = self.opts.memory_quota else {
            return self.buffer(batch).await;
        };
        let mut queue = VecDeque::from([batch]);
        while let Some(batch) = queue.pop_front() {
            let rows = batch.num_rows();
            if rows > 1 && batch.get_array_memory_size() as u64 > quota {
                // Slices share buffers with their parent; measure a compacted
                // copy before deciding to cut further.
                let compact = take_rows(
                    &self.schema,
                    &batch,
                    &UInt32Array::from_iter_values(0..rows as u32),
                )?;
                if compact.get_array_memory_size() as u64 > quota {
                    let half = rows / 2;
                    queue.push_front(batch.slice(half, rows - half));
                    queue.push_front(batch.slice(0, half));
                    continue;
                }
                self.buffer(compact).await?;
            } else {
                self.buffer(batch).await?;
            }
        }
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

fn take_rows(
    schema: &SchemaRef,
    batch: &RecordBatch,
    indices: &UInt32Array,
) -> Result<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), indices, None))
        .collect::<std::result::Result<Vec<ArrayRef>, _>>()
        .map_err(arrow_error)?;
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(arrow_error)
}

fn poisoned() -> Error {
    Error::internal("columnar writer failed after writing part of the data; abort the transaction")
}

fn arrow_error(err: arrow::error::ArrowError) -> Error {
    Error::internal(format!("columnar write: {err}"))
}

#[async_trait]
impl TableWriter for ColumnarWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if self.failed {
            return Err(poisoned());
        }
        self.check_deadline()?;
        // Query results carry `ferrolap.logical_type` field metadata; only
        // names, types and nullability must match the table schema.
        let batch = ferrolap_storage_api::conform_write_batch(batch, &self.schema)?;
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
        // Cancellation-safe: stays set unless the whole write succeeds.
        self.failed = true;
        self.write_sliced(batch).await?;
        self.failed = false;
        Ok(())
    }

    async fn finish(mut self: Box<Self>) -> Result<PendingCommit> {
        if self.failed {
            return Err(poisoned());
        }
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
        // 已写段的计数转交给事务，提交或放弃时随事务释放。
        self.kept_files = 0;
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
        // Segments already flushed stay unreferenced and are left to GC (§6.1);
        // they no longer count toward the transaction's file limit (released
        // by `Drop`).
        drop(self);
        Ok(())
    }
}
