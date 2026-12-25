use std::io::Cursor;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use arrow::array::{ArrayRef, BooleanArray, RecordBatch, new_null_array};
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStore, path::Path};

use ferrolap_catalog::{
    KeysType, MetaStore, ReadOptions, TableMeta, decode_schema_history, schema_history_key,
};
use ferrolap_common::{Error, ErrorKind, Result, TableId, TxnId};

use crate::mem_commit::{
    MAX_FILES, get_object, put_object, read_head, read_manifest, read_snapshot,
};
use crate::{
    CommitOp, DataFileEntry, EngineKind, FileColumnStats, FormatCaps, MANIFEST_FORMAT_VERSION,
    Manifest, ManifestKind, ManifestOrigin, ManifestRef, PendingCommit, PlannedFile, PointLookup,
    PredicateOps, ResolvedSnapshot, RowStore, SNAPSHOT_FORMAT_VERSION, ScanPlan, ScanRequest,
    SegmentFormatId, SendableBatchStream, Snapshot, SnapshotOp, TableFormat, TableHandle,
    TableHead, TableReader, TableSummary, TableWriter, Version, WriteOptions, WriteSource,
    WriteStats, aggregate_manifest_refs, concat_manifest_files, encode_manifest, encode_snapshot,
    ensure_phase0_write, new_file_id, plan_compaction_replace, prefix_from_snapshot_path,
    replace_pending, write_merged_manifest,
};

const MEM_KEYS: &[KeysType] = &[
    KeysType::DupKeys,
    KeysType::PrimaryKeys,
    KeysType::UniqueKeys,
];

/// In-memory Duplicate engine and row/hybrid point-lookup test double.
/// Pair an in-memory metadata store only with an in-memory object store.
pub struct MemEngine {
    store: Arc<dyn ObjectStore>,
    kind: EngineKind,
    meta: Option<Arc<dyn MetaStore>>,
}

impl MemEngine {
    /// Creates a Duplicate column engine whose writers bind to the current table head.
    pub fn column(store: Arc<dyn ObjectStore>, meta: Arc<dyn MetaStore>) -> Self {
        Self {
            store,
            kind: EngineKind::Column,
            meta: Some(meta),
        }
    }

    /// Creates a row-oriented point-lookup test double.
    pub fn row(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            kind: EngineKind::Row,
            meta: None,
        }
    }

    /// Creates a row-oriented test double that can publish commits through
    /// the supplied metadata store (session / MultiFormat path).
    pub fn row_with_meta(store: Arc<dyn ObjectStore>, meta: Arc<dyn MetaStore>) -> Self {
        Self {
            store,
            kind: EngineKind::Row,
            meta: Some(meta),
        }
    }

    /// Creates a hybrid point-lookup test double.
    pub fn hybrid(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            kind: EngineKind::Hybrid,
            meta: None,
        }
    }

    /// Returns the configured object store label.
    pub fn store_label(&self) -> String {
        self.store.to_string()
    }
}

#[async_trait]
impl TableFormat for MemEngine {
    fn kind(&self) -> EngineKind {
        self.kind
    }

    fn capabilities(&self) -> FormatCaps {
        FormatCaps {
            key_models: if self.kind == EngineKind::Column {
                &[KeysType::DupKeys]
            } else {
                MEM_KEYS
            },
            predicate_ops: PredicateOps::default(),
            point_lookup: self.kind != EngineKind::Column,
            deletion_vector: false,
        }
    }

    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>> {
        Ok(Arc::new(MemHandle {
            table: table.clone(),
            schema: schema_of(table),
            store,
            meta: self.meta.clone(),
            point_lookup: self.kind != EngineKind::Column,
        }))
    }

    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead> {
        write_initial_snapshot(table, store.as_ref(), new_file_id()).await
    }
}

async fn write_initial_snapshot(
    table: &TableMeta,
    store: &dyn ObjectStore,
    snapshot_id: crate::FileId,
) -> Result<TableHead> {
    let version = Version(0);
    let path = crate::create::snapshot_path(table.db_id, table.id, version, snapshot_id);
    let snapshot = Snapshot {
        schema_version: table.schema_version,
        timestamp_ms: crate::create::uuid_v7_millis(snapshot_id)
            .ok_or_else(|| Error::internal("initial Snapshot ID must be UUIDv7"))?
            as i64,
        ..empty_snapshot_file(table.id, version, snapshot_id)
    };
    put_object(store, &path, encode_snapshot(&snapshot)?).await?;
    Ok(TableHead::new(version, path, 0))
}

struct MemHandle {
    table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    meta: Option<Arc<dyn MetaStore>>,
    point_lookup: bool,
}

#[async_trait]
impl TableHandle for MemHandle {
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>> {
        let snapshot = read_snapshot(
            self.store.as_ref(),
            self.table.id,
            head.version,
            &head.snapshot_path,
        )
        .await?;
        let mut manifests = Vec::with_capacity(snapshot.manifests.len());
        for reference in &snapshot.manifests {
            manifests.push(read_manifest(self.store.as_ref(), self.table.id, reference).await?);
        }
        Ok(Arc::new(ResolvedSnapshot {
            snapshot_path: head.snapshot_path.clone(),
            data_epoch: head.data_epoch,
            snapshot,
            manifests,
        }))
    }

    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>> {
        if snapshot.snapshot.table_id != self.table.id {
            return Err(Error::internal("reader Snapshot belongs to another table"));
        }
        Ok(Box::new(MemReader {
            table: self.table.clone(),
            schema: Arc::clone(&self.schema),
            store: Arc::clone(&self.store),
            point_lookup: self.point_lookup,
            bound: snapshot,
        }))
    }

    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>> {
        if self.point_lookup {
            let meta = self
                .meta
                .as_ref()
                .ok_or_else(|| Error::unsupported("row writes require MemEngine::row_with_meta"))?;
            if !matches!(
                self.table.keys_type,
                KeysType::PrimaryKeys | KeysType::UniqueKeys
            ) || self.table.primary_key.is_empty()
            {
                return Err(Error::unsupported(
                    "MemEngine row writes require PRIMARY KEY or UNIQUE KEY tables",
                ));
            }
            let (_, head) = read_head(meta.as_ref(), self.table.id).await?;
            if self.table.schema_version != opts.expected_schema_version {
                return Err(Error::conflict(
                    "SchemaChanged: writer schema version differs from the table schema",
                ));
            }
            return Ok(Box::new(MemRowWriter {
                table: self.table.clone(),
                schema: Arc::clone(&self.schema),
                store: Arc::clone(&self.store),
                head,
                txn,
                opts,
                batches: Vec::new(),
                memory_bytes: 0,
            }));
        }
        ensure_phase0_write(&self.table)?;
        let meta = self.meta.as_ref().ok_or_else(|| {
            Error::unsupported("Duplicate writes require the MemEngine column format")
        })?;
        let (_, head) = read_head(meta.as_ref(), self.table.id).await?;
        let snapshot = read_snapshot(
            self.store.as_ref(),
            self.table.id,
            head.version,
            &head.snapshot_path,
        )
        .await?;
        // 裁定：新打开的 writer 只要求 expected_schema_version 等于当前 TableMeta。
        if self.table.schema_version != opts.expected_schema_version {
            return Err(Error::conflict(
                "SchemaChanged: writer schema version differs from the table schema",
            ));
        }
        if snapshot.summary.num_files >= MAX_FILES {
            return Err(Error::new(
                ErrorKind::ResourceExhausted,
                "table file limit reached",
            ));
        }
        let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
        Ok(Box::new(MemWriter {
            table_id: self.table.id,
            schema: Arc::clone(&self.schema),
            store: Arc::clone(&self.store),
            head,
            prefix,
            txn,
            opts,
            batches: Vec::new(),
            memory_bytes: 0,
        }))
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        self.point_lookup.then_some(self)
    }

    fn row_store(&self) -> Option<&dyn RowStore> {
        self.point_lookup.then_some(self)
    }

    async fn merge_manifests(
        &self,
        txn: TxnId,
        head: &TableHead,
        selected: &[ManifestRef],
    ) -> Result<PendingCommit> {
        mem_merge_manifests(self.store.as_ref(), self.table.id, txn, head, selected).await
    }

    async fn compact_files(
        &self,
        txn: TxnId,
        head: &TableHead,
        selected: &[DataFileEntry],
        target_file_size: u64,
    ) -> Result<PendingCommit> {
        mem_compact_files(self, txn, head, selected, target_file_size).await
    }
}

#[async_trait]
impl PointLookup for MemHandle {
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)> {
        if snapshot.snapshot.table_id != self.table.id {
            return Err(Error::internal(
                "point_lookup Snapshot belongs to another table",
            ));
        }
        crate::mem_lookup::lookup(
            self.store.as_ref(),
            &self.schema,
            keys,
            snapshot,
            projection,
        )
        .await
    }
}

#[async_trait]
impl RowStore for MemHandle {
    async fn apply(
        &self,
        txn: TxnId,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<PendingCommit> {
        if !self.point_lookup {
            return Err(Error::unsupported(
                "MemEngine column format does not support row apply",
            ));
        }
        let meta = self
            .meta
            .as_ref()
            .ok_or_else(|| Error::unsupported("row apply requires MemEngine::row_with_meta"))?;
        let (_, head) = read_head(meta.as_ref(), self.table.id).await?;
        crate::mem_lookup::apply_mutations(
            self.store.as_ref(),
            &self.table,
            &self.schema,
            &head,
            txn,
            upserts,
            deletes,
            false,
        )
        .await
    }

    fn point_lookup(&self) -> &dyn PointLookup {
        self
    }
}

struct MemReader {
    table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    point_lookup: bool,
    bound: Arc<ResolvedSnapshot>,
}

impl MemReader {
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

impl TableReader for MemReader {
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
        let pruning = crate::PruningMetrics {
            manifests_before,
            manifests_after,
            files_before: all_files.clone().count() as u32,
            files_after: files.len() as u32,
            bytes_before: all_files.map(|file| file.file_size).sum(),
            bytes_after: bytes,
        };
        let count = files.len().min(req.target_partitions.max(1));
        let mut file_groups = vec![Vec::new(); count];
        for (index, file) in files.iter().enumerate() {
            let last_modified = UNIX_EPOCH + Duration::from_millis(file.created_ms.max(0) as u64);
            file_groups[index % count].push(PlannedFile {
                path: Path::from(file.path.as_str()),
                size: file.file_size,
                last_modified,
                footer_size_hint: 0,
                bucket_id: file.bucket_id,
                stats: FileColumnStats {
                    num_rows: file.num_rows,
                    columns: file.columns.clone(),
                },
                row_groups: None,
            });
        }
        Ok(ScanPlan {
            file_groups,
            pushdown: vec![crate::PushdownKind::Unsupported; req.predicates.len()],
            pruning,
            statistics: crate::TableScanStats {
                est_rows: crate::Precision::Exact(files.iter().map(|file| file.num_rows).sum()),
                bytes: crate::Precision::Exact(bytes),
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
        if self.point_lookup {
            let store = Arc::clone(&self.store);
            let bound = Arc::clone(&self.bound);
            let schema = Arc::clone(&self.schema);
            let projection = projection.clone();
            let batches = futures::stream::once(async move {
                let batches = crate::mem_lookup::scan_index_rows(
                    store.as_ref(),
                    &schema,
                    &bound,
                    projection.as_deref(),
                    limit,
                )
                .await?;
                Ok::<_, Error>(stream::iter(batches.into_iter().map(Ok)))
            })
            .try_flatten();
            return Ok(Box::pin(batches));
        }
        let files = self.files(&req).cloned().collect::<Vec<_>>();
        let store = Arc::clone(&self.store);
        let table_schema = Arc::clone(&self.schema);
        let batches: SendableBatchStream = Box::pin(
            stream::iter(files)
                .then(move |file| {
                    let store = Arc::clone(&store);
                    async move {
                        if file.format != SegmentFormatId::MemIpc {
                            return Err(Error::internal(format!(
                                "unsupported MemEngine segment {}",
                                file.path
                            )));
                        }
                        let reader = ipc_reader(get_object(store.as_ref(), &file.path).await?)?;
                        Ok(stream::iter(reader.map(|batch| batch.map_err(ipc_error))))
                    }
                })
                .try_flatten(),
        );
        Ok(Box::pin(stream::try_unfold(
            (batches, limit),
            move |(mut batches, remaining)| {
                let projection = projection.clone();
                let table_schema = Arc::clone(&table_schema);
                async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    let Some(batch) = batches.try_next().await? else {
                        return Ok(None);
                    };
                    // 按 field id 对齐到当前表 schema，缺列补 NULL。
                    let mut batch = mem_project_batch_by_field_id(&batch, &table_schema)?;
                    if let Some(projection) = &projection {
                        batch = batch.project(projection).map_err(ipc_error)?;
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

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        self.point_lookup.then_some(self)
    }
}

pub(super) fn ipc_reader(bytes: bytes::Bytes) -> Result<StreamReader<Cursor<bytes::Bytes>>> {
    StreamReader::try_new(Cursor::new(bytes), None).map_err(ipc_error)
}

pub(super) fn ipc_error(err: arrow::error::ArrowError) -> Error {
    Error::internal(format!("MemEngine Arrow batch: {err}"))
}

#[async_trait]
impl PointLookup for MemReader {
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)> {
        if !same_snapshot(&self.bound, snapshot) {
            return Err(Error::internal(
                "point_lookup cannot rebind snapshot; the reader is bound to the statement snapshot",
            ));
        }
        crate::mem_lookup::lookup(
            self.store.as_ref(),
            &self.schema,
            keys,
            &self.bound,
            projection,
        )
        .await
    }
}

struct MemWriter {
    table_id: TableId,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    head: TableHead,
    prefix: String,
    txn: TxnId,
    opts: WriteOptions,
    batches: Vec<RecordBatch>,
    memory_bytes: u64,
}

struct MemRowWriter {
    table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    head: TableHead,
    txn: TxnId,
    opts: WriteOptions,
    batches: Vec<RecordBatch>,
    memory_bytes: u64,
}

impl MemWriter {
    fn check_deadline(&self) -> Result<()> {
        if self
            .opts
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorKind::Timeout,
                "MemEngine write deadline exceeded",
            ));
        }
        Ok(())
    }
}

pub(super) fn encode_batches(schema: &Schema, batches: &[RecordBatch]) -> Result<Vec<u8>> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema).map_err(ipc_error)?;
    for batch in batches {
        writer.write(batch).map_err(ipc_error)?;
    }
    writer.into_inner().map_err(ipc_error)
}

#[async_trait]
impl TableWriter for MemWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        self.check_deadline()?;
        let batch = crate::conform_write_batch(batch, &self.schema)?;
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
                    "MemEngine writer memory quota exceeded",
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
            let path = format!("{}data/{data_id}.arrow", self.prefix);
            let payload = encode_batches(&self.schema, &self.batches)?;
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
                format: SegmentFormatId::MemIpc,
                bucket_id: 0,
                bucket_scheme_version: 1,
                partition_id: None,
                num_rows: stats.rows,
                file_size: stats.bytes,
                footer_size: 0,
                created_ms: crate::create::uuid_v7_millis(data_id).unwrap_or_default() as i64,
                columns: Vec::new(),
                sort_key: Vec::new(),
                deletion_vector: None,
            };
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
            let manifest_bytes = encode_manifest(&manifest)?;
            put_object(self.store.as_ref(), &path, payload).await?;
            put_object(self.store.as_ref(), &manifest_path, manifest_bytes).await?;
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

#[async_trait]
impl TableWriter for MemRowWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if self
            .opts
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorKind::Timeout,
                "MemEngine write deadline exceeded",
            ));
        }
        let batch = crate::conform_write_batch(batch, &self.schema)?;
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
                    "MemEngine writer memory quota exceeded",
                ));
            }
            self.memory_bytes = memory_bytes;
            self.batches.push(batch);
        }
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<PendingCommit> {
        if self
            .opts
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(Error::new(
                ErrorKind::Timeout,
                "MemEngine write deadline exceeded",
            ));
        }
        let upserts = if self.batches.is_empty() {
            RecordBatch::new_empty(Arc::clone(&self.schema))
        } else if self.batches.len() == 1 {
            self.batches.into_iter().next().expect("one batch")
        } else {
            arrow::compute::concat_batches(&self.schema, &self.batches).map_err(ipc_error)?
        };
        let deletes = RecordBatch::new_empty(Arc::clone(&self.schema));
        crate::mem_lookup::apply_mutations(
            self.store.as_ref(),
            &self.table,
            &self.schema,
            &self.head,
            self.txn,
            &upserts,
            &deletes,
            // 与行存 writer 一致：INSERT 族（SQL INSERT、Stream Load、FILES、
            // COPY、Routine Load）按 InsertOnly 处理，重复键失败；UPSERT 覆盖。
            matches!(
                self.opts.source,
                WriteSource::Insert
                    | WriteSource::StreamLoad
                    | WriteSource::Files
                    | WriteSource::Copy
                    | WriteSource::RoutineLoad
            ),
        )
        .await
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

async fn mem_merge_manifests(
    store: &dyn ObjectStore,
    table: TableId,
    txn: TxnId,
    head: &TableHead,
    selected: &[ManifestRef],
) -> Result<PendingCommit> {
    // 内存表格式的 ManifestRef 不带列统计（写入时即为空），合并后保持为空。
    let (_kind, schema_version, files) = concat_manifest_files(store, table, selected).await?;
    let (path, _manifest) = write_merged_manifest(
        store,
        table,
        &head.snapshot_path,
        schema_version,
        selected[0].kind,
        files,
    )
    .await?;
    let add = aggregate_manifest_refs(selected, path);
    let stats = WriteStats {
        rows: add.num_rows,
        bytes: add.bytes,
        files: add.num_files,
    };
    let remove = selected.iter().map(|item| item.path.clone()).collect();
    Ok(replace_pending(
        txn,
        head,
        schema_version,
        remove,
        vec![add],
        stats,
    ))
}

async fn mem_compact_files(
    handle: &MemHandle,
    txn: TxnId,
    head: &TableHead,
    selected: &[DataFileEntry],
    target_file_size: u64,
) -> Result<PendingCommit> {
    if selected.is_empty() {
        return Err(Error::internal("compaction requires at least one file"));
    }
    let bucket = selected[0].bucket_id;
    if selected.iter().any(|file| file.bucket_id != bucket) {
        return Err(Error::internal("compaction must not cross buckets"));
    }
    let resolved = handle.load_snapshot(head).await?;
    let plan = plan_compaction_replace(&resolved, selected)?;
    let mut version_table = handle.table.clone();
    version_table.columns = mem_columns_for_schema_version(handle, plan.schema_version).await?;
    version_table.schema_version = plan.schema_version;
    let schema = schema_of(&version_table);
    let mut batches = Vec::new();
    for file in selected {
        if file.format != SegmentFormatId::MemIpc {
            return Err(Error::internal(format!(
                "unsupported MemEngine segment {}",
                file.path
            )));
        }
        let reader = ipc_reader(get_object(handle.store.as_ref(), &file.path).await?)?;
        for batch in reader {
            let batch = batch.map_err(ipc_error)?;
            let batch = mem_project_batch_by_field_id(&batch, &schema)?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
    }
    if !version_table.clustering_key.is_empty() && batches.len() > 1 {
        let combined = arrow::compute::concat_batches(&schema, &batches).map_err(ipc_error)?;
        batches = vec![mem_sort_batch(&schema, &version_table, combined)?];
    } else if !version_table.clustering_key.is_empty() && batches.len() == 1 {
        let only = batches.pop().expect("one non-empty batch");
        batches.push(mem_sort_batch(&schema, &version_table, only)?);
    }
    let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
    let new_files = write_mem_compaction_files(
        handle.store.as_ref(),
        &schema,
        &prefix,
        bucket,
        selected[0].bucket_scheme_version,
        &version_table.clustering_key,
        batches,
        target_file_size,
    )
    .await?;
    let mut files = plan.kept;
    files.extend(new_files.iter().cloned());
    let manifest_id = new_file_id();
    let manifest_path = format!("{prefix}manifest/{manifest_id}.json");
    let manifest = Manifest {
        format_version: MANIFEST_FORMAT_VERSION,
        manifest_id,
        table_id: handle.table.id,
        schema_version: plan.schema_version,
        kind: ManifestKind::ColumnSegment,
        created_by: ManifestOrigin::Compaction,
        files,
    };
    put_object(
        handle.store.as_ref(),
        &manifest_path,
        encode_manifest(&manifest)?,
    )
    .await?;
    let stats = WriteStats {
        rows: new_files
            .iter()
            .map(|file| file.num_rows)
            .fold(0, u64::saturating_add),
        bytes: new_files
            .iter()
            .map(|file| file.file_size)
            .fold(0, u64::saturating_add),
        files: u32::try_from(new_files.len()).unwrap_or(u32::MAX),
    };
    let mut buckets: Vec<u32> = manifest.files.iter().map(|file| file.bucket_id).collect();
    buckets.sort_unstable();
    buckets.dedup();
    let add = ManifestRef {
        path: manifest_path,
        kind: ManifestKind::ColumnSegment,
        added_in_version: head.version,
        num_files: u32::try_from(manifest.files.len()).unwrap_or(u32::MAX),
        num_rows: manifest
            .files
            .iter()
            .map(|file| file.num_rows)
            .fold(0, u64::saturating_add),
        bytes: manifest
            .files
            .iter()
            .map(|file| file.file_size)
            .fold(0, u64::saturating_add),
        buckets,
        column_ranges: Vec::new(),
        columns: Vec::new(),
    };
    Ok(replace_pending(
        txn,
        head,
        plan.schema_version,
        plan.remove,
        vec![add],
        stats,
    ))
}

fn mem_sort_batch(
    schema: &SchemaRef,
    table: &TableMeta,
    batch: RecordBatch,
) -> Result<RecordBatch> {
    if batch.num_rows() < 2 {
        return Ok(batch);
    }
    let mut keys = Vec::new();
    for column_id in &table.clustering_key {
        let index = table
            .columns
            .iter()
            .position(|column| column.id == *column_id)
            .ok_or_else(|| Error::internal("compaction sort key is not in the table schema"))?;
        keys.push(arrow::compute::SortColumn {
            values: batch.column(index).clone(),
            options: Some(arrow::compute::SortOptions {
                descending: false,
                nulls_first: true,
            }),
        });
    }
    if keys.is_empty() {
        return Ok(batch);
    }
    let indices = arrow::compute::lexsort_to_indices(&keys, None).map_err(ipc_error)?;
    let columns = batch
        .columns()
        .iter()
        .map(|column| arrow::compute::take(column.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(ipc_error)?;
    RecordBatch::try_new(schema.clone(), columns).map_err(ipc_error)
}

#[allow(clippy::too_many_arguments)]
async fn write_mem_compaction_files(
    store: &dyn ObjectStore,
    schema: &SchemaRef,
    prefix: &str,
    bucket_id: u32,
    bucket_scheme_version: u32,
    sort_key: &[ferrolap_common::ColumnId],
    batches: Vec<RecordBatch>,
    target_file_size: u64,
) -> Result<Vec<DataFileEntry>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let combined = if batches.len() == 1 {
        batches.into_iter().next().expect("one batch")
    } else {
        arrow::compute::concat_batches(schema, &batches).map_err(ipc_error)?
    };
    let total_rows = combined.num_rows();
    if total_rows == 0 {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    let mut start = 0usize;
    while start < total_rows {
        let mut low = start + 1;
        let mut high = total_rows;
        // 在 [start, total] 上找不超过目标大小的最长前缀；单行也始终写出。
        while low < high {
            let mid = (low + high).div_ceil(2);
            let slice = combined.slice(start, mid - start);
            let bytes = encode_batches(schema, &[slice])?;
            if (bytes.len() as u64) <= target_file_size || mid == start + 1 {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let end = low.max(start + 1);
        let slice = combined.slice(start, end - start);
        let data_id = new_file_id();
        let path = format!("{prefix}data/{data_id}.arrow");
        let payload = encode_batches(schema, std::slice::from_ref(&slice))?;
        let file = DataFileEntry {
            path: path.clone(),
            format: SegmentFormatId::MemIpc,
            bucket_id,
            bucket_scheme_version,
            partition_id: None,
            num_rows: slice.num_rows() as u64,
            file_size: payload.len() as u64,
            footer_size: 0,
            created_ms: crate::create::uuid_v7_millis(data_id).unwrap_or_default() as i64,
            columns: Vec::new(),
            sort_key: sort_key.to_vec(),
            deletion_vector: None,
        };
        put_object(store, &path, payload).await?;
        files.push(file);
        start = end;
    }
    Ok(files)
}

async fn mem_columns_for_schema_version(
    handle: &MemHandle,
    schema_version: u32,
) -> Result<Vec<ferrolap_catalog::ColumnMeta>> {
    if schema_version == handle.table.schema_version {
        return Ok(handle.table.columns.clone());
    }
    let meta = handle.meta.as_ref().ok_or_else(|| {
        Error::internal("compaction requires a MetaStore to load historical schema")
    })?;
    let raw = meta
        .get(
            schema_history_key(handle.table.id, schema_version).as_slice(),
            ReadOptions::default(),
        )
        .await
        .map_err(|err| Error::internal(format!("read historical schema: {err}")))?
        .ok_or_else(|| {
            Error::internal(format!(
                "historical schema {} for table {} is missing",
                schema_version, handle.table.id.0
            ))
        })?;
    Ok(decode_schema_history(&raw)?.columns)
}

fn mem_project_batch_by_field_id(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    const FIELD_ID: &str = "PARQUET:field_id";
    let source = batch.schema();
    let source_has_ids = source
        .fields()
        .iter()
        .any(|field| field.metadata().contains_key(FIELD_ID));
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let array = if source_has_ids {
            if let Some(field_id) = field.metadata().get(FIELD_ID) {
                match source.fields().iter().position(|source_field| {
                    source_field.metadata().get(FIELD_ID) == Some(field_id)
                }) {
                    Some(index) => Arc::clone(batch.column(index)),
                    None => new_null_array(field.data_type(), batch.num_rows()),
                }
            } else {
                new_null_array(field.data_type(), batch.num_rows())
            }
        } else {
            match source.index_of(field.name()) {
                Ok(index) => Arc::clone(batch.column(index)),
                Err(_) => new_null_array(field.data_type(), batch.num_rows()),
            }
        };
        columns.push(array);
    }
    RecordBatch::try_new(Arc::clone(target), columns).map_err(ipc_error)
}

fn schema_of(table: &TableMeta) -> SchemaRef {
    let fields = table
        .columns
        .iter()
        .map(|column| {
            Field::new(column.name.clone(), column.arrow_type(), column.nullable).with_metadata(
                std::collections::HashMap::from([(
                    "PARQUET:field_id".to_owned(),
                    column.id.0.to_string(),
                )]),
            )
        })
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

fn empty_snapshot_file(table: TableId, version: Version, snapshot_id: crate::FileId) -> Snapshot {
    Snapshot {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id,
        table_id: table,
        version,
        parent_version: None,
        parent_path: None,
        schema_version: 0,
        timestamp_ms: 0,
        operation: SnapshotOp::Create,
        manifests: Vec::new(),
        summary: TableSummary {
            num_rows: 0,
            bytes: 0,
            num_files: 0,
            num_manifests: 0,
            columns: Vec::new(),
        },
        properties: std::collections::BTreeMap::new(),
    }
}

fn same_snapshot(bound: &ResolvedSnapshot, other: &ResolvedSnapshot) -> bool {
    bound.snapshot_path == other.snapshot_path
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Version;
    use arrow::array::Int64Array;
    use arrow::datatypes::DataType;
    use ferrolap_catalog::{ColumnMeta, KeysType, Orientation};
    use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId};
    use ferrolap_types::LogicalType;

    fn column_table(keys: KeysType, orientation: Orientation) -> TableMeta {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(8),
            "t",
            vec![ColumnMeta {
                id: ColumnId(1),
                name: "id".to_owned(),
                logical_type: LogicalType::BigInt,
                nullable: false,
                comment: None,
            }],
        );
        table.keys_type = keys;
        table.orientation = orientation;
        if matches!(keys, KeysType::PrimaryKeys | KeysType::UniqueKeys) {
            table.primary_key = vec![ColumnId(1)];
        }
        table
    }

    fn key_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap()
    }

    #[tokio::test]
    async fn mem_engine_create_writes_empty_version_zero_snapshot() {
        use object_store::ObjectStoreExt;

        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine: Box<dyn TableFormat> = Box::new(MemEngine::row(Arc::clone(&store)));
        let mut table = column_table(KeysType::DupKeys, Orientation::Row);
        table.schema_version = 7;
        let head = engine.create(&table, Arc::clone(&store)).await.unwrap();
        assert_eq!(head.version, Version(0));
        assert_eq!(head.data_epoch, 0);
        assert_eq!(head.format_version, crate::TABLE_HEAD_FORMAT_VERSION);

        let bytes = store
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let snapshot = crate::decode_snapshot(&head.snapshot_path, &bytes).unwrap();
        assert_eq!(
            head.snapshot_path,
            format!(
                "db_8/tbl_1/snapshot/00000000000000000000_{}.json",
                snapshot.snapshot_id
            )
        );
        assert_eq!(snapshot.version, Version(0));
        assert_eq!(snapshot.table_id, table.id);
        assert_eq!(snapshot.schema_version, 7);
        assert_eq!(snapshot.operation, SnapshotOp::Create);
        assert_eq!(snapshot.parent_path, None);
        assert_eq!(snapshot.parent_version, None);
        assert!(snapshot.manifests.is_empty());
        assert_eq!(
            snapshot.summary,
            TableSummary {
                num_rows: 0,
                bytes: 0,
                num_files: 0,
                num_manifests: 0,
                columns: Vec::new(),
            }
        );
        crate::check_create_age(
            &head,
            snapshot.timestamp_ms as u64,
            std::time::Duration::ZERO,
        )
        .unwrap();
    }

    #[tokio::test]
    async fn mem_engine_create_uses_table_database_in_snapshot_path() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        for (id, db_id) in [(TableId(3), DbId(12)), (TableId(4), DbId(57))] {
            let table = TableMeta::duplicate_column(id, db_id, "t", Vec::new());
            let head = engine.create(&table, Arc::clone(&store)).await.unwrap();
            let prefix = format!("db_{}/tbl_{}/snapshot", db_id.0, id.0);
            let listed = store
                .list_with_delimiter(Some(&Path::from(prefix.as_str())))
                .await
                .unwrap();
            assert_eq!(listed.objects.len(), 1);
            let path = listed.objects[0].location.as_ref();
            assert!(path.starts_with(&format!("{prefix}/")));
            assert_eq!(head.snapshot_path, path);
        }
    }

    #[tokio::test]
    async fn mem_engine_create_rejects_existing_snapshot_without_overwriting() {
        use object_store::ObjectStoreExt;

        let store = object_store::memory::InMemory::new();
        let table = column_table(KeysType::DupKeys, Orientation::Row);
        let id = uuid::Uuid::parse_str("00000000-04d2-7000-8000-000000000001").unwrap();
        let path = Path::from(format!(
            "db_8/tbl_1/snapshot/00000000000000000000_{id}.json"
        ));
        store.put(&path, "existing".into()).await.unwrap();

        let error = write_initial_snapshot(&table, &store, id)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Internal);
        assert!(!error.retryable());
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            "existing"
        );
    }

    #[tokio::test]
    async fn mem_engine_point_lookup_is_bound_and_finds_nothing() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        assert_eq!(engine.kind(), EngineKind::Row);
        assert!(engine.capabilities().point_lookup);
        assert!(!engine.store_label().is_empty());
        assert_eq!(MemEngine::hybrid(store).kind(), EngineKind::Hybrid);

        let table = column_table(KeysType::PrimaryKeys, Orientation::Row);
        let handle_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let handle = engine.open(&table, Arc::clone(&handle_store)).unwrap();
        let head = engine
            .create(&table, Arc::clone(&handle_store))
            .await
            .unwrap();
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let again = handle.load_snapshot(&head).await.unwrap();
        assert_eq!(snapshot.snapshot.snapshot_id, again.snapshot.snapshot_id);
        assert_eq!(snapshot.snapshot_path, again.snapshot_path);
        let reader = handle.reader(Arc::clone(&snapshot)).unwrap();
        let lookup = reader
            .point_lookup()
            .expect("row double exposes point_lookup");
        let (batch, found) = lookup.lookup(&key_batch(), &again, &[0]).await.unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert!(!(0..found.len()).any(|i| found.value(i)));

        let mut other = (*snapshot).clone();
        other.snapshot_path = "snapshot/other.json".to_owned();
        let err = lookup.lookup(&key_batch(), &other, &[0]).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);
        assert!(err.message().contains("cannot rebind"));
    }

    #[tokio::test]
    async fn mem_reader_plans_empty_file_groups() {
        let handle_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(handle_store.clone());
        let table = column_table(KeysType::PrimaryKeys, Orientation::Row);
        let handle = engine.open(&table, handle_store.clone()).unwrap();
        let head = engine
            .create(&table, Arc::clone(&handle_store))
            .await
            .unwrap();
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let reader = handle.reader(snapshot).unwrap();
        let plan = reader
            .plan(&ScanRequest {
                projection: None,
                predicates: vec![crate::ScanPredicate::Runtime(1)],
                limit: None,
                buckets: None,
                target_partitions: 4,
            })
            .unwrap();
        assert!(plan.file_groups.is_empty());
        assert_eq!(plan.statistics.est_rows, crate::Precision::Exact(0));
        assert_eq!(plan.statistics.bytes, crate::Precision::Exact(0));
        assert_eq!(plan.pruning, crate::PruningMetrics::default());
        assert_eq!(plan.pushdown, vec![crate::PushdownKind::Unsupported]);
        assert!(plan.agg_result.is_none());
        assert!(plan.output_order.is_none());
    }

    #[tokio::test]
    async fn pk_apply_and_writer_do_not_succeed() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        let table = column_table(KeysType::UniqueKeys, Orientation::Row);
        let concrete = MemHandle {
            schema: schema_of(&table),
            table: table.clone(),
            store: Arc::clone(&store),
            meta: None,
            point_lookup: true,
        };
        let keys = key_batch();
        let err = concrete.apply(TxnId(1), &keys, &keys).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("row_with_meta"), "{}", err.message());

        let handle = engine.open(&table, store).unwrap();
        let opts = WriteOptions {
            expected_schema_version: 0,
            source: crate::WriteSource::Insert,
            memory_quota: None,
            deadline: None,
        };
        let err = match handle.writer(TxnId(1), opts).await {
            Err(err) => err,
            Ok(_) => panic!("unique-key writer returned success"),
        };
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("row_with_meta"), "{}", err.message());
    }

    #[tokio::test]
    async fn writer_accepts_metadata_only_differences_and_rejects_other_shapes() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let engine = MemEngine::row(Arc::clone(&store));
        let table = column_table(KeysType::DupKeys, Orientation::Row);
        let head = engine.create(&table, Arc::clone(&store)).await.unwrap();
        let schema = schema_of(&table);
        let mut writer = MemWriter {
            table_id: table.id,
            schema: Arc::clone(&schema),
            store,
            head,
            prefix: "db_8/tbl_1".to_owned(),
            txn: TxnId(1),
            opts: WriteOptions {
                expected_schema_version: 0,
                source: crate::WriteSource::Insert,
                memory_quota: None,
                deadline: None,
            },
            batches: Vec::new(),
            memory_bytes: 0,
        };

        // Same schema: the batch is stored as is.
        let same = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        writer.write(same).await.unwrap();
        assert!(Arc::ptr_eq(writer.batches[0].schema_ref(), &schema));

        // Only field metadata differs: accepted and re-labelled with the table schema.
        let labelled = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(
                [(
                    ferrolap_types::LOGICAL_TYPE_METADATA_KEY.to_owned(),
                    "BIGINT".to_owned(),
                )]
                .into(),
            ),
        ]));
        let batch =
            RecordBatch::try_new(labelled, vec![Arc::new(Int64Array::from(vec![2, 3]))]).unwrap();
        writer.write(batch).await.unwrap();
        assert_eq!(writer.batches[1].schema(), schema);
        assert_eq!(writer.batches[1].num_rows(), 2);

        for field in [
            Field::new("other", DataType::Int64, false),
            Field::new("id", DataType::Int32, false),
            Field::new("id", DataType::Int64, true),
        ] {
            let column: arrow::array::ArrayRef = match field.data_type() {
                DataType::Int32 => Arc::new(arrow::array::Int32Array::from(vec![1])),
                _ => Arc::new(Int64Array::from(vec![1])),
            };
            let batch =
                RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column]).unwrap();
            let err = writer.write(batch).await.unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        }
        assert_eq!(writer.batches.len(), 2);
    }
}
