//! Table handle, writer, reader, and lazy Snapshot load / recovery.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, UNIX_EPOCH};

use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::{MetaStore, TableMeta};
use ferrolap_common::{Error, ErrorKind, Result, TableId, TxnId};
use ferrolap_storage_api::{
    CommitHooks, DataFileEntry, ManifestKind, PlannedFile, ResolvedSnapshot,
    SNAPSHOT_FORMAT_VERSION, ScanPlan, ScanRequest, SegmentFormatId, SendableBatchStream, Snapshot,
    SnapshotOp, TableHandle, TableHead, TableReader, TableSummary, TableWriter, Version,
    WriteOptions, encode_snapshot, ensure_phase0_write, new_file_id, prefix_from_snapshot_path,
    snapshot_path,
};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::ObjectStore;
use object_store::path::Path;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::ColumnarWriteConfig;
use crate::budget::TxnShared;
use crate::cache::SnapshotCache;
use crate::faults::FaultInjector;
use crate::objects::{LoadError, get_object, put_create, read_manifest, read_snapshot};
use crate::segment::parquet_error;
use crate::writer::{ColumnarWriter, WriterInit};

/// Bound on tracked transaction write budgets (see [`FormatState::txn_shared`]).
const MAX_TRACKED_TXNS: usize = 4096;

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
    write_config: Mutex<ColumnarWriteConfig>,
    txns: Mutex<HashMap<(TableId, TxnId), Arc<TxnShared>>>,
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
            write_config: Mutex::new(ColumnarWriteConfig::default()),
            txns: Mutex::new(HashMap::new()),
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

    /// Shared write budget of `(table, txn)`, kept until the transaction's
    /// commit attempt ([`Self::release_txn`]) or the abort of its last live
    /// writer. Past [`MAX_TRACKED_TXNS`] entries, entries without live
    /// writers are dropped (a lost count only weakens the in-write
    /// pre-check; the commit-time check is authoritative).
    pub(crate) fn txn_shared(&self, table: TableId, txn: TxnId) -> Arc<TxnShared> {
        let mut txns = self.txns.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(shared) = txns.get(&(table, txn)) {
            return Arc::clone(shared);
        }
        if txns.len() >= MAX_TRACKED_TXNS {
            txns.retain(|_, shared| Arc::strong_count(shared) > 1);
        }
        Arc::clone(txns.entry((table, txn)).or_default())
    }

    /// Forget a transaction's write budget after its commit attempt.
    pub(crate) fn release_txn(&self, table: TableId, txn: TxnId) {
        self.txns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(table, txn));
    }

    /// Forget a transaction's write budget when its last live writer aborts.
    pub(crate) fn release_txn_if_idle(&self, table: TableId, txn: TxnId, held: &Arc<TxnShared>) {
        let mut txns = self.txns.lock().unwrap_or_else(PoisonError::into_inner);
        // The map and the aborting writer hold the only references.
        if txns
            .get(&(table, txn))
            .is_some_and(|shared| Arc::ptr_eq(shared, held) && Arc::strong_count(shared) == 2)
        {
            txns.remove(&(table, txn));
        }
    }

    pub(crate) fn set_write_config(&self, config: ColumnarWriteConfig) {
        *self
            .write_config
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = config;
    }

    pub(crate) fn write_config(&self) -> ColumnarWriteConfig {
        *self
            .write_config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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

    async fn load_from_store(
        &self,
        head: &TableHead,
    ) -> std::result::Result<Arc<ResolvedSnapshot>, LoadError> {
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

/// Load the Snapshot a head points at and every Manifest it lists.
///
/// Missing, corrupt, or mismatched objects are [`LoadError::Recovery`].
pub(crate) async fn resolve_snapshot(
    store: &dyn ObjectStore,
    table: TableId,
    head: &TableHead,
) -> std::result::Result<Arc<ResolvedSnapshot>, LoadError> {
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
            Err(LoadError::Recovery { error, .. }) => {
                if self.points_at_published_head(head).await {
                    self.state
                        .mark_unavailable(self.table.id, head, error.to_string());
                }
                // Historical Snapshot / Manifest damage does not take the
                // live table offline (§5.6: only the published table head).
                Err(error)
            }
            Err(LoadError::Other(error)) => Err(error),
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
        let config = self.state.write_config();
        // Small-file protection, first of three checks (§6.3 / S7).
        if snapshot.snapshot.summary.num_files >= config.max_files_per_table {
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                format!(
                    "table file limit reached: {} files >= max_files_per_table {}; \
                     enable Compaction or load in larger batches",
                    snapshot.snapshot.summary.num_files, config.max_files_per_table
                ),
            ));
        }
        let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
        Ok(Box::new(ColumnarWriter::new(WriterInit {
            shared: self.state.txn_shared(self.table.id, txn),
            state: Arc::clone(&self.state),
            table: self.table.clone(),
            schema: Arc::clone(&self.schema),
            store: Arc::clone(&self.store),
            base_files: snapshot.snapshot.summary.num_files,
            head,
            prefix,
            txn,
            opts,
            faults: self.state.faults.clone(),
            config,
        })?))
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
        let table_schema = Arc::clone(&self.schema);
        let batches: SendableBatchStream = Box::pin(
            stream::iter(files)
                .then(move |file| {
                    let store = Arc::clone(&store);
                    let schema = Arc::clone(&table_schema);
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
                            .map(|batch| {
                                let batch = batch.map_err(|err| {
                                    Error::internal(format!("Parquet segment: {err}"))
                                })?;
                                // Drop segment field-id metadata: scans return
                                // the table schema.
                                RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec())
                                    .map_err(|err| {
                                        Error::internal(format!("Parquet segment: {err}"))
                                    })
                            })
                            .collect::<Result<Vec<_>>>()?;
                        Ok(stream::iter(batches.into_iter().map(Ok)))
                    }
                })
                .try_flatten(),
        );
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
