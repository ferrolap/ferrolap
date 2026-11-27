//! Table handle, writer, reader, and lazy Snapshot load / recovery.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, UNIX_EPOCH};

use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::{MetaStore, TableMeta};
use ferrolap_common::{Error, ErrorKind, Result, TableId, TxnId};
use ferrolap_storage_api::{
    CommitHooks, CommitOp, DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind,
    ManifestOrigin, ManifestRef, PendingCommit, PlannedFile, ResolvedSnapshot,
    SNAPSHOT_FORMAT_VERSION, ScanPlan, ScanRequest, SegmentFormatId, SendableBatchStream, Snapshot,
    SnapshotOp, TableHandle, TableHead, TableReader, TableSummary, TableWriter, Version,
    WriteOptions, WriteStats, encode_manifest, encode_snapshot, ensure_phase0_write, new_file_id,
    prefix_from_snapshot_path, snapshot_path,
};
use ferrolap_types::BUCKET_SCHEME_V1;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStore;
use object_store::path::Path;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::arrow_writer::ArrowWriter;

use crate::cache::SnapshotCache;
use crate::faults::{FaultInjector, FaultPoint};
use crate::objects::{get_object, put_create, read_manifest, read_snapshot};
use crate::parquet_v0_writer_properties;

const MAX_FILES: u32 = 10_000;

/// Process-local unavailability bound to a published table-head identity.
struct Unavailable {
    version: Version,
    snapshot_path: String,
    reason: String,
}

/// Shared process state for cache, faults, locks, and unavailable tables.
pub(crate) struct FormatState {
    meta: Mutex<Option<Arc<dyn MetaStore>>>,
    pub cache: Arc<SnapshotCache>,
    pub faults: FaultInjector,
    pub locks: TableLocks,
    unavailable: Mutex<HashMap<TableId, Unavailable>>,
    overlay: Mutex<Option<Arc<dyn CommitHooks>>>,
}

impl FormatState {
    pub(crate) fn new(meta: Option<Arc<dyn MetaStore>>, cache_entries: usize) -> Arc<Self> {
        Arc::new(Self {
            meta: Mutex::new(meta),
            cache: Arc::new(SnapshotCache::new(cache_entries)),
            faults: FaultInjector::new(),
            locks: TableLocks::new(),
            unavailable: Mutex::new(HashMap::new()),
            overlay: Mutex::new(None),
        })
    }

    pub(crate) fn set_meta(&self, meta: Arc<dyn MetaStore>) {
        *self.meta.lock().unwrap_or_else(PoisonError::into_inner) = Some(meta);
    }

    pub(crate) fn meta(&self) -> Option<Arc<dyn MetaStore>> {
        self.meta
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn mark_unavailable(&self, table: TableId, head: &TableHead, reason: String) {
        let mut map = self
            .unavailable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = map.get(&table)
            && existing.version > head.version
        {
            // A stale attempt must not replace a newer published-head flag.
            return;
        }
        map.insert(
            table,
            Unavailable {
                version: head.version,
                snapshot_path: head.snapshot_path.clone(),
                reason,
            },
        );
    }

    pub(crate) fn set_overlay(&self, hooks: Arc<dyn CommitHooks>) {
        *self.overlay.lock().unwrap_or_else(PoisonError::into_inner) = Some(hooks);
    }

    pub(crate) fn overlay(&self) -> Option<Arc<dyn CommitHooks>> {
        self.overlay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn unavailable(&self, table: TableId, head: &TableHead) -> Option<String> {
        let map = self
            .unavailable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        map.get(&table).and_then(|flag| {
            if flag.snapshot_path == head.snapshot_path && flag.version == head.version {
                Some(flag.reason.clone())
            } else {
                None
            }
        })
    }

    /// Drop a stale unavailability flag after the published head has moved on.
    ///
    /// Only a *newer* published head can retire the flag. A stale older head
    /// (for example a writer that paused on v1 after v2 was marked unavailable)
    /// must not clear the current flag.
    pub(crate) fn clear_unavailable_if_moved(&self, table: TableId, published: &TableHead) {
        let mut map = self
            .unavailable
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(flag) = map.get(&table)
            && published.version > flag.version
        {
            map.remove(&table);
        }
    }
}

/// Per-table commit locks covering steps 3–5 (storage design §5.5).
pub(crate) struct TableLocks {
    inner: Mutex<HashMap<TableId, Arc<tokio::sync::Mutex<()>>>>,
}

impl TableLocks {
    fn new() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn get(&self, table: TableId) -> Arc<tokio::sync::Mutex<()>> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner
            .entry(table)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

pub(crate) async fn write_initial_snapshot(
    table: &TableMeta,
    store: &dyn ObjectStore,
) -> Result<TableHead> {
    let snapshot_id = new_file_id();
    let version = Version(0);
    let path = snapshot_path(table.db_id, table.id, version, snapshot_id);
    let timestamp_ms = create_age_timestamp_fallback(snapshot_id)
        .ok_or_else(|| Error::internal("initial Snapshot ID must be UUIDv7"))?;
    let snapshot = Snapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        table_id: table.id,
        version,
        parent_version: None,
        parent_path: None,
        schema_version: table.schema_version,
        timestamp_ms: timestamp_ms as i64,
        operation: SnapshotOp::Create,
        manifests: Vec::new(),
        summary: TableSummary {
            num_rows: 0,
            bytes: 0,
            num_files: 0,
            num_manifests: 0,
            columns: Vec::new(),
        },
        properties: Default::default(),
    };
    put_create(store, &path, encode_snapshot(&snapshot)?).await?;
    Ok(TableHead::new(version, path, 0))
}

pub(crate) fn create_age_timestamp_fallback(id: uuid::Uuid) -> Option<u64> {
    if id.get_version() != Some(uuid::Version::SortRand)
        || id.get_variant() != uuid::Variant::RFC4122
    {
        return None;
    }
    Some((id.as_u128() >> 80) as u64)
}

pub(crate) struct ColumnarHandle {
    pub(crate) table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    pub(crate) state: Arc<FormatState>,
}

impl ColumnarHandle {
    pub(crate) fn new(
        table: TableMeta,
        store: Arc<dyn ObjectStore>,
        state: Arc<FormatState>,
    ) -> Self {
        let schema = schema_of(&table);
        Self {
            table,
            schema,
            store,
            state,
        }
    }

    async fn load_from_store(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>> {
        resolve_snapshot(self.store.as_ref(), self.table.id, head).await
    }

    async fn points_at_published_head(&self, head: &TableHead) -> bool {
        let Some(meta) = self.state.meta() else {
            return false;
        };
        match read_published_head(meta.as_ref(), self.table.id).await {
            Ok(published) => {
                published.snapshot_path == head.snapshot_path && published.version == head.version
            }
            Err(_) => false,
        }
    }
}

pub(crate) fn is_recovery_error(error: &Error) -> bool {
    let message = error.to_string();
    error.kind() == &ErrorKind::Internal
        && (message.contains("table is unavailable")
            || message.contains("corrupt")
            || message.contains("object missing")
            || message.contains("identity mismatch"))
}

pub(crate) fn unavailable_error(error: Error) -> Error {
    let message = error.to_string();
    let reason = if message.contains("table is unavailable") {
        message
    } else {
        format!("table is unavailable: {message}; not rolled back")
    };
    Error::internal(reason)
}

pub(crate) async fn resolve_snapshot(
    store: &dyn ObjectStore,
    table: TableId,
    head: &TableHead,
) -> Result<Arc<ResolvedSnapshot>> {
    let snapshot = read_snapshot(store, table, head.version, &head.snapshot_path).await?;
    let mut manifests = Vec::with_capacity(snapshot.manifests.len());
    for reference in &snapshot.manifests {
        manifests.push(read_manifest(store, table, reference).await?);
    }
    Ok(Arc::new(ResolvedSnapshot {
        snapshot_path: head.snapshot_path.clone(),
        data_epoch: head.data_epoch,
        snapshot,
        manifests,
    }))
}

#[async_trait]
impl TableHandle for ColumnarHandle {
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>> {
        if let Some(reason) = self.state.unavailable(self.table.id, head) {
            return Err(Error::internal(reason));
        }
        if let Some(hit) = self.state.cache.get(self.table.id, head) {
            return Ok(hit);
        }
        match self.load_from_store(head).await {
            Ok(resolved) => {
                self.state
                    .cache
                    .insert(self.table.id, Arc::clone(&resolved));
                Ok(resolved)
            }
            Err(err) if is_recovery_error(&err) => {
                if self.points_at_published_head(head).await {
                    let err = unavailable_error(err);
                    self.state
                        .mark_unavailable(self.table.id, head, err.to_string());
                    Err(err)
                } else {
                    // Historical Snapshot / Manifest damage does not take the
                    // live table offline (§5.6: only the published table head).
                    Err(err)
                }
            }
            Err(err) => Err(err),
        }
    }

    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>> {
        if snapshot.snapshot.table_id != self.table.id {
            return Err(Error::internal("reader Snapshot belongs to another table"));
        }
        Ok(Box::new(ColumnarReader {
            table: self.table.clone(),
            schema: Arc::clone(&self.schema),
            store: Arc::clone(&self.store),
            bound: snapshot,
        }))
    }

    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>> {
        ensure_phase0_write(&self.table)?;
        let meta = self
            .state
            .meta()
            .ok_or_else(|| Error::internal("ColumnarFormat writer requires a MetaStore"))?;
        let head = read_published_head(meta.as_ref(), self.table.id).await?;
        self.state.clear_unavailable_if_moved(self.table.id, &head);
        if let Some(reason) = self.state.unavailable(self.table.id, &head) {
            return Err(Error::internal(reason));
        }
        let snapshot = self.load_snapshot(&head).await?;
        if snapshot.snapshot.schema_version != opts.expected_schema_version
            || self.table.schema_version != opts.expected_schema_version
        {
            return Err(Error::conflict(
                "SchemaChanged: writer schema version differs from the table schema",
            ));
        }
        if snapshot.snapshot.summary.num_files >= MAX_FILES {
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                "table file limit reached",
            ));
        }
        let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
        Ok(Box::new(ColumnarWriter {
            table_id: self.table.id,
            schema: Arc::clone(&self.schema),
            store: Arc::clone(&self.store),
            head,
            prefix,
            txn,
            opts,
            batches: Vec::new(),
            memory_bytes: 0,
            faults: self.state.faults.clone(),
        }))
    }
}

pub(crate) async fn read_published_head(meta: &dyn MetaStore, table: TableId) -> Result<TableHead> {
    use ferrolap_catalog::{ReadOptions, table_head_key};
    use ferrolap_storage_api::decode_table_head;

    let raw = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("read table head: {err}")))?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table {} has no head", table.0),
            )
        })?;
    decode_table_head(&raw)
}

struct ColumnarWriter {
    table_id: TableId,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    head: TableHead,
    prefix: String,
    txn: TxnId,
    opts: WriteOptions,
    batches: Vec<RecordBatch>,
    memory_bytes: u64,
    faults: FaultInjector,
}

impl ColumnarWriter {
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
}

fn write_parquet(schema: SchemaRef, batches: &[RecordBatch]) -> Result<(Vec<u8>, u32)> {
    let mut buffer = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buffer, schema, Some(parquet_v0_writer_properties()))
            .map_err(parquet_error)?;
    for batch in batches {
        writer.write(batch).map_err(parquet_error)?;
    }
    writer.close().map_err(parquet_error)?;
    if buffer.len() < 8 {
        return Err(Error::internal("wrote an undersized Parquet segment"));
    }
    let metadata_len = u32::from_le_bytes(
        buffer[buffer.len() - 8..buffer.len() - 4]
            .try_into()
            .map_err(|_| Error::internal("Parquet footer length is unreadable"))?,
    );
    Ok((buffer, metadata_len.saturating_add(8)))
}

fn parquet_error(err: parquet::errors::ParquetError) -> Error {
    Error::internal(format!("Parquet segment: {err}"))
}

#[async_trait]
impl TableWriter for ColumnarWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.check_deadline()?;
        // Query results carry `ferrolap.logical_type` field metadata; only
        // names, types and nullability must match the table schema.
        let batch = ferrolap_storage_api::conform_write_batch(batch, &self.schema)?;
        if batch.num_rows() > 0 {
            let memory_bytes = self
                .memory_bytes
                .saturating_add(batch.get_array_memory_size() as u64);
            if self
                .opts
                .memory_quota
                .is_some_and(|quota| memory_bytes > quota)
            {
                return Err(Error::new(
                    ErrorKind::ResourceExhausted,
                    "columnar writer memory quota exceeded",
                ));
            }
            self.memory_bytes = memory_bytes;
            self.batches.push(batch);
        }
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<PendingCommit> {
        self.check_deadline()?;
        let mut stats = WriteStats::default();
        let mut manifests = Vec::new();
        if !self.batches.is_empty() {
            let data_id = new_file_id();
            let path = format!("{}data/{data_id}.parquet", self.prefix);
            let (payload, footer_size) = write_parquet(Arc::clone(&self.schema), &self.batches)?;
            stats = WriteStats {
                rows: self
                    .batches
                    .iter()
                    .map(|batch| batch.num_rows() as u64)
                    .sum(),
                bytes: payload.len() as u64,
                files: 1,
            };
            let file = DataFileEntry {
                path: path.clone(),
                format: SegmentFormatId::ParquetV0,
                bucket_id: 0,
                bucket_scheme_version: BUCKET_SCHEME_V1,
                partition_id: None,
                num_rows: stats.rows,
                file_size: stats.bytes,
                footer_size,
                created_ms: create_age_timestamp_fallback(data_id).unwrap_or_default() as i64,
                columns: Vec::new(),
                sort_key: Vec::new(),
                deletion_vector: None,
            };
            put_create(self.store.as_ref(), &path, payload).await?;
            self.faults.check(FaultPoint::AfterDataFile)?;
            let manifest_id = new_file_id();
            let manifest = Manifest {
                format_version: MANIFEST_FORMAT_VERSION,
                manifest_id,
                table_id: self.table_id,
                schema_version: self.opts.expected_schema_version,
                kind: ManifestKind::ColumnSegment,
                created_by: ManifestOrigin::Commit { txn: self.txn },
                files: vec![file],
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
                buckets: vec![0],
                column_ranges: Vec::new(),
                columns: Vec::new(),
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
        Ok(())
    }
}

struct ColumnarReader {
    table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    bound: Arc<ResolvedSnapshot>,
}

impl ColumnarReader {
    fn files<'a>(&'a self, req: &'a ScanRequest) -> impl Iterator<Item = &'a DataFileEntry> {
        self.bound
            .manifests
            .iter()
            .filter(|manifest| manifest.kind == ManifestKind::ColumnSegment)
            .flat_map(|manifest| &manifest.files)
            .filter(|file| {
                req.buckets
                    .as_ref()
                    .is_none_or(|buckets| buckets.contains(&file.bucket_id))
            })
    }
}

impl TableReader for ColumnarReader {
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan> {
        let files: Vec<_> = self.files(req).collect();
        let before = self
            .bound
            .manifests
            .iter()
            .filter(|manifest| manifest.kind == ManifestKind::ColumnSegment);
        let manifests_before = before.clone().count() as u32;
        let manifests_after = before
            .clone()
            .filter(|manifest| {
                manifest.files.iter().any(|file| {
                    req.buckets
                        .as_ref()
                        .is_none_or(|buckets| buckets.contains(&file.bucket_id))
                })
            })
            .count() as u32;
        let all_files = before.flat_map(|manifest| &manifest.files);
        let bytes: u64 = files.iter().map(|file| file.file_size).sum();
        let pruning = ferrolap_storage_api::PruningMetrics {
            manifests_before,
            manifests_after,
            files_before: all_files.clone().count() as u32,
            files_after: files.len() as u32,
            bytes_before: all_files.map(|file| file.file_size).sum(),
            bytes_after: bytes,
        };
        let count = files.len().min(req.target_partitions.max(1));
        let mut file_groups = vec![Vec::new(); count.max(1)];
        if count == 0 {
            file_groups.clear();
        }
        for (index, file) in files.iter().enumerate() {
            let last_modified = UNIX_EPOCH + Duration::from_millis(file.created_ms.max(0) as u64);
            file_groups[index % count.max(1)].push(PlannedFile {
                path: Path::from(file.path.as_str()),
                size: file.file_size,
                last_modified,
                footer_size_hint: file.footer_size as usize,
                bucket_id: file.bucket_id,
                stats: ferrolap_storage_api::FileColumnStats {
                    num_rows: file.num_rows,
                    columns: file.columns.clone(),
                },
                row_groups: None,
            });
        }
        Ok(ScanPlan {
            file_groups,
            pushdown: vec![ferrolap_storage_api::PushdownKind::Unsupported; req.predicates.len()],
            pruning,
            statistics: ferrolap_storage_api::TableScanStats {
                est_rows: ferrolap_storage_api::Precision::Exact(
                    files.iter().map(|file| file.num_rows).sum(),
                ),
                bytes: ferrolap_storage_api::Precision::Exact(bytes),
                columns: Vec::new(),
            },
            output_order: None,
            agg_result: None,
        })
    }

    fn scan(&self, req: ScanRequest) -> Result<SendableBatchStream> {
        let projection = req
            .projection
            .as_ref()
            .map(|columns| {
                columns
                    .iter()
                    .map(|id| {
                        self.table
                            .columns
                            .iter()
                            .position(|column| column.id == *id)
                            .ok_or_else(|| Error::internal(format!("unknown scan column {}", id.0)))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .transpose()?;
        let limit = req
            .limit
            .filter(|_| req.predicates.is_empty())
            .unwrap_or(usize::MAX);
        let files = self.files(&req).cloned().collect::<Vec<_>>();
        let store = Arc::clone(&self.store);
        let batches: SendableBatchStream = Box::pin(
            stream::iter(files)
                .then(move |file| {
                    let store = Arc::clone(&store);
                    async move {
                        if file.format != SegmentFormatId::ParquetV0 {
                            return Err(Error::internal(format!(
                                "unsupported columnar segment {}",
                                file.path
                            )));
                        }
                        let reader = ParquetRecordBatchReaderBuilder::try_new(
                            get_object(store.as_ref(), &file.path).await?,
                        )
                        .map_err(parquet_error)?
                        .build()
                        .map_err(parquet_error)?;
                        let batches = reader
                            .collect::<std::result::Result<Vec<_>, _>>()
                            .map_err(|err| Error::internal(format!("Parquet segment: {err}")))?;
                        Ok(stream::iter(batches.into_iter().map(Ok)))
                    }
                })
                .try_flatten(),
        );
        let _ = &self.schema;
        Ok(Box::pin(stream::try_unfold(
            (batches, limit),
            move |(mut batches, remaining)| {
                let projection = projection.clone();
                async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let Some(mut batch) = batches.try_next().await? else {
                        return Ok(None);
                    };
                    if let Some(projection) = &projection {
                        batch = batch
                            .project(projection)
                            .map_err(|err| Error::internal(format!("project scan batch: {err}")))?;
                    }
                    if batch.num_rows() > remaining {
                        batch = batch.slice(0, remaining);
                    }
                    let remaining = remaining - batch.num_rows();
                    Ok(Some((batch, (batches, remaining))))
                }
            },
        )))
    }
}

pub(crate) fn schema_of(table: &TableMeta) -> SchemaRef {
    let fields = table
        .columns
        .iter()
        .map(|column| Field::new(column.name.clone(), column.arrow_type(), column.nullable))
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod unavailable_flag_tests {
    use super::*;

    fn head(version: u64, path: &str) -> TableHead {
        TableHead::new(Version(version), path, 0)
    }

    #[test]
    fn older_published_head_does_not_clear_newer_flag() {
        let state = FormatState::new(None, 8);
        let table = TableId(1);
        let v1 = head(1, "snapshot/v1.json");
        let v2 = head(2, "snapshot/v2.json");
        state.mark_unavailable(table, &v2, "v2 damaged".into());
        state.clear_unavailable_if_moved(table, &v1);
        assert_eq!(state.unavailable(table, &v2).as_deref(), Some("v2 damaged"));
        assert!(state.unavailable(table, &v1).is_none());
    }

    #[test]
    fn newer_published_head_clears_flag() {
        let state = FormatState::new(None, 8);
        let table = TableId(1);
        let v2 = head(2, "snapshot/v2.json");
        let v3 = head(3, "snapshot/v3.json");
        state.mark_unavailable(table, &v2, "v2 damaged".into());
        state.clear_unavailable_if_moved(table, &v3);
        assert!(state.unavailable(table, &v2).is_none());
        assert!(state.unavailable(table, &v3).is_none());
    }

    #[test]
    fn mark_does_not_overwrite_newer_flag() {
        let state = FormatState::new(None, 8);
        let table = TableId(1);
        let v1 = head(1, "snapshot/v1.json");
        let v2 = head(2, "snapshot/v2.json");
        state.mark_unavailable(table, &v2, "v2 damaged".into());
        state.mark_unavailable(table, &v1, "v1 damaged".into());
        assert_eq!(state.unavailable(table, &v2).as_deref(), Some("v2 damaged"));
        assert!(state.unavailable(table, &v1).is_none());
    }
}
