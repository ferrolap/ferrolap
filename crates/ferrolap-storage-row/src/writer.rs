//! 行存写入：UPSERT / INSERT 冲突检测 / 按主键墓碑 DELETE。

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions, new_null_array};
use arrow::compute;
use arrow::datatypes::SchemaRef;
use arrow::row::RowConverter;
use async_trait::async_trait;
use ferrolap_catalog::{KeysType, TableMeta};
use ferrolap_common::{AlreadyExistsTarget, Error, ErrorKind, Result, TableId, TxnId, Version};
use ferrolap_storage_api::{
    AfterHeadRead, CommitHooks, CommitOp, DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest,
    ManifestKind, ManifestOrigin, ManifestRef, PendingCommit, SegmentFormatId, TableHead,
    TableWriter, WriteOptions, WriteSource, WriteStats, decode_manifest, encode_manifest,
    new_file_id, prefix_from_snapshot_path,
};
use object_store::ObjectStore;
use uuid::Uuid;

use crate::bucket::{BucketRouter, manifest_buckets};
use crate::cache::RowServingCache;
use crate::keys::{
    encode_key_batch, encode_pk_rows, pk_converter, pk_indices, reject_null_primary_keys,
};
use crate::objects::{get_object, put_create};
use crate::pk_index::{PkIndexEntry, encode_pk_index, merge_indexes};
use crate::segment::{DEFAULT_PAGE_ROWS, encode_row_segment};
use crate::snapshot::{load_pk_indexes_cached, load_resolved};

/// 行存写入器：绑定表头快照，写出 RowSegment + PkIndex delta。
pub struct RowWriter {
    table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    head: TableHead,
    prefix: String,
    txn: TxnId,
    opts: WriteOptions,
    pk_indices: Vec<usize>,
    converter: RowConverter,
    upserts: Vec<RecordBatch>,
    /// 与 `upserts` 一一对应：该写入批次各行的 bucket（S1-F2）。
    upsert_buckets: Vec<Vec<u32>>,
    router: BucketRouter,
    deletes: Vec<RecordBatch>,
    index: BTreeMap<Vec<u8>, PkIndexEntry>,
}

impl RowWriter {
    pub(crate) async fn open(
        table: TableMeta,
        schema: SchemaRef,
        store: Arc<dyn ObjectStore>,
        head: TableHead,
        txn: TxnId,
        opts: WriteOptions,
        cache: Option<Arc<RowServingCache>>,
    ) -> Result<Self> {
        match table.keys_type {
            KeysType::PrimaryKeys | KeysType::UniqueKeys => {}
            KeysType::DupKeys | KeysType::AggregateKeys => {
                return Err(Error::unsupported(
                    "行存引擎不支持 DUPLICATE KEY / AGGREGATE KEY 表",
                ));
            }
        }
        if table.schema_version != opts.expected_schema_version {
            return Err(Error::conflict(
                "SchemaChanged: writer schema version differs from the table schema",
            ));
        }
        let pk_indices = pk_indices(&table, &schema)?;
        let converter = pk_converter(&table, &schema)?;
        let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
        let resolved = load_resolved(store.as_ref(), &table, &head).await?;
        let indexes =
            load_pk_indexes_cached(store.as_ref(), &resolved.manifests, cache.as_deref()).await?;
        let index = merge_indexes(&indexes);
        let router = BucketRouter::new(&table, txn)?;
        Ok(Self {
            table,
            schema,
            store,
            head,
            prefix,
            txn,
            opts,
            pk_indices,
            converter,
            upserts: Vec::new(),
            upsert_buckets: Vec::new(),
            router,
            deletes: Vec::new(),
            index,
        })
    }

    fn mode(&self) -> WriteMode {
        match self.opts.source {
            WriteSource::Upsert => WriteMode::Upsert,
            WriteSource::Delete => WriteMode::Delete,
            WriteSource::Insert
            | WriteSource::StreamLoad
            | WriteSource::Files
            | WriteSource::Copy
            | WriteSource::RoutineLoad => WriteMode::InsertOnly,
            WriteSource::Compaction | WriteSource::ManifestMerge | WriteSource::RowCompaction => {
                WriteMode::Upsert
            }
        }
    }

    /// RowStore::apply 使用：追加 UPSERT 行（覆盖语义）。
    pub(crate) fn write_upsert_batch(&mut self, batch: RecordBatch) -> Result<()> {
        let batch = ferrolap_storage_api::conform_write_batch(batch, &self.schema)?;
        if self.table.keys_type == KeysType::PrimaryKeys {
            reject_null_primary_keys(&batch, &self.pk_indices)?;
        }
        let buckets = self.router.route_batch(&batch)?;
        self.upserts.push(batch);
        self.upsert_buckets.push(buckets);
        Ok(())
    }

    /// RowStore::apply 使用：追加按主键 DELETE。
    pub(crate) fn write_delete_batch(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_columns() == self.pk_indices.len() {
            self.deletes.push(batch);
        } else {
            let batch = ferrolap_storage_api::conform_write_batch(batch, &self.schema)?;
            let keys = batch
                .project(&self.pk_indices)
                .map_err(|err| Error::invalid_argument(format!("DELETE 投影主键失败: {err}")))?;
            self.deletes.push(keys);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteMode {
    InsertOnly,
    Upsert,
    Delete,
}

#[async_trait]
impl TableWriter for RowWriter {
    async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        match self.mode() {
            WriteMode::Delete => {
                if batch.num_columns() == self.pk_indices.len() {
                    self.deletes.push(batch);
                } else {
                    let batch = ferrolap_storage_api::conform_write_batch(batch, &self.schema)?;
                    let keys = batch.project(&self.pk_indices).map_err(|err| {
                        Error::invalid_argument(format!("DELETE 投影主键失败: {err}"))
                    })?;
                    self.deletes.push(keys);
                }
            }
            WriteMode::InsertOnly | WriteMode::Upsert => {
                let batch = ferrolap_storage_api::conform_write_batch(batch, &self.schema)?;
                if self.table.keys_type == KeysType::PrimaryKeys {
                    reject_null_primary_keys(&batch, &self.pk_indices)?;
                }
                let buckets = self.router.route_batch(&batch)?;
                self.upserts.push(batch);
                self.upsert_buckets.push(buckets);
            }
        }
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<PendingCommit> {
        finish_write(*self).await
    }

    async fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

async fn finish_write(writer: RowWriter) -> Result<PendingCommit> {
    let mode = writer.mode();

    let mut upsert_rows: BTreeMap<Vec<u8>, (usize, usize)> = BTreeMap::new();
    for (batch_index, batch) in writer.upserts.iter().enumerate() {
        let encoded = encode_pk_rows(&writer.converter, batch, &writer.pk_indices)?;
        for (row, key) in encoded.into_iter().enumerate() {
            match mode {
                WriteMode::InsertOnly => {
                    if writer.index.get(&key).is_some_and(PkIndexEntry::is_live) {
                        return Err(Error::already_exists(
                            AlreadyExistsTarget::UniqueKey,
                            "Duplicate entry for key",
                        ));
                    }
                    if upsert_rows.contains_key(&key) {
                        return Err(Error::already_exists(
                            AlreadyExistsTarget::UniqueKey,
                            "Duplicate entry for key within the same statement",
                        ));
                    }
                    upsert_rows.insert(key, (batch_index, row));
                }
                WriteMode::Upsert => {
                    upsert_rows.insert(key, (batch_index, row));
                }
                WriteMode::Delete => {}
            }
        }
    }

    let mut delete_keys: BTreeSet<Vec<u8>> = BTreeSet::new();
    for batch in &writer.deletes {
        for key in encode_delete_keys(&writer, batch)? {
            delete_keys.insert(key);
        }
    }
    for key in upsert_rows.keys() {
        delete_keys.remove(key);
    }

    if upsert_rows.is_empty() && delete_keys.is_empty() {
        return Ok(PendingCommit {
            txn: writer.txn,
            base_version: writer.head.version,
            expected_schema_version: writer.opts.expected_schema_version,
            expected_data_epoch: writer.head.data_epoch,
            op: CommitOp::Append {
                manifests: Vec::new(),
            },
            stats: WriteStats::default(),
        });
    }

    // (主键, 单行批次, bucket)。UPSERT 同键后写覆盖时，bucket 取最后一次写入所在批次。
    let mut live_rows: Vec<(Vec<u8>, RecordBatch, u32)> = Vec::new();
    for (key, (batch_index, row)) in &upsert_rows {
        let one = writer.upserts[*batch_index].slice(*row, 1);
        let bucket = *writer.upsert_buckets[*batch_index]
            .get(*row)
            .ok_or_else(|| Error::internal("写入批次的 bucket 记录缺失"))?;
        live_rows.push((key.clone(), one, bucket));
    }
    live_rows.sort_by(|a, b| a.0.cmp(&b.0));

    let mut manifests = Vec::new();
    let mut stats = WriteStats::default();
    let mut index_entries: Vec<PkIndexEntry> = Vec::new();

    if !live_rows.is_empty() {
        // S1-F2：按 bucket 切分，每个 bucket 写一份 RowSegment，条目记录对应 bucket_id。
        let mut by_bucket: BTreeMap<u32, Vec<(Vec<u8>, RecordBatch)>> = BTreeMap::new();
        for (key, one, bucket) in live_rows {
            by_bucket.entry(bucket).or_default().push((key, one));
        }
        let scheme_version = writer.router.scheme_version();
        let mut entries = Vec::with_capacity(by_bucket.len());
        for (bucket, rows) in by_bucket {
            let (entry, mut bucket_index) = write_bucket_segment(
                writer.store.as_ref(),
                &writer.prefix,
                &writer.schema,
                rows,
                bucket,
                scheme_version,
                writer.table.primary_key.clone(),
                writer.head.version,
            )
            .await?;
            stats.rows += entry.num_rows;
            stats.bytes += entry.file_size;
            stats.files += 1;
            entries.push(entry);
            index_entries.append(&mut bucket_index);
        }
        manifests.push(
            write_manifest(
                writer.store.as_ref(),
                &writer.prefix,
                writer.table.id,
                writer.table.schema_version,
                ManifestKind::RowSegment,
                writer.txn,
                writer.head.version,
                entries,
            )
            .await?,
        );
    }

    // 仅统计删除前实际可见的主键；BTreeSet 已去重，同一键只计一次。
    // 对不存在或已墓碑化的键仍写墓碑（latest-wins），但不计入受影响行数。
    let mut deletes_applied = 0_u64;
    for key in delete_keys {
        if writer.index.get(&key).is_some_and(PkIndexEntry::is_live) {
            deletes_applied += 1;
        }
        index_entries.push(PkIndexEntry::tombstone(key, writer.head.version));
    }
    index_entries.sort_by(|a, b| a.key.cmp(&b.key));

    let pk_ids = writer.table.primary_key.clone();
    let index_bytes = encode_pk_index(&pk_ids, &index_entries)?;
    let index_id = new_file_id();
    let index_path = format!("{}data/{index_id}.pkidx", writer.prefix);
    let index_size = index_bytes.len() as u64;
    put_create(writer.store.as_ref(), &index_path, index_bytes).await?;
    let index_entry = DataFileEntry {
        path: index_path,
        format: SegmentFormatId::PkIndexV0,
        // 架构裁定：PkIndex 保持全局，不分桶。
        bucket_id: 0,
        bucket_scheme_version: writer.router.scheme_version(),
        partition_id: None,
        num_rows: index_entries.iter().filter(|e| e.is_live()).count() as u64,
        file_size: index_size,
        footer_size: 0,
        created_ms: uuid_v7_millis(index_id),
        columns: Vec::new(),
        sort_key: pk_ids,
        deletion_vector: None,
    };
    manifests.push(
        write_manifest(
            writer.store.as_ref(),
            &writer.prefix,
            writer.table.id,
            writer.table.schema_version,
            ManifestKind::PkIndex,
            writer.txn,
            writer.head.version,
            vec![index_entry],
        )
        .await?,
    );
    stats.bytes += index_size;
    stats.files += 1;
    // DELETE-only：报告删除前可见的键数；有 UPSERT 时报告写出的存活行数（对齐 MemEngine）。
    if stats.rows == 0 {
        stats.rows = deletes_applied;
    }

    Ok(PendingCommit {
        txn: writer.txn,
        base_version: writer.head.version,
        expected_schema_version: writer.opts.expected_schema_version,
        expected_data_epoch: writer.head.data_epoch,
        op: CommitOp::Append { manifests },
        stats,
    })
}

fn encode_delete_keys(writer: &RowWriter, batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    if batch.num_columns() == writer.pk_indices.len() {
        encode_key_batch(batch)
    } else {
        encode_pk_rows(&writer.converter, batch, &writer.pk_indices)
    }
}

fn concat_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.is_empty() {
        let options = RecordBatchOptions::new().with_row_count(Some(0));
        return RecordBatch::try_new_with_options(
            Arc::clone(schema),
            schema
                .fields()
                .iter()
                .map(|field| new_null_array(field.data_type(), 0))
                .collect(),
            &options,
        )
        .map_err(|err| Error::internal(format!("空批次: {err}")));
    }
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    let columns = (0..schema.fields().len())
        .map(|index| {
            let arrays = batches
                .iter()
                .map(|batch| batch.column(index).as_ref())
                .collect::<Vec<_>>();
            compute::concat(&arrays).map_err(|err| Error::internal(format!("拼接列: {err}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(|err| Error::internal(format!("拼接批次: {err}")))
}

#[allow(clippy::too_many_arguments)]
async fn write_manifest(
    store: &dyn ObjectStore,
    prefix: &str,
    table_id: TableId,
    schema_version: u32,
    kind: ManifestKind,
    txn: TxnId,
    added_in_version: Version,
    files: Vec<DataFileEntry>,
) -> Result<ManifestRef> {
    let manifest_id = new_file_id();
    let path = format!("{prefix}manifest/{manifest_id}.json");
    let num_files = files.len() as u32;
    let num_rows: u64 = files.iter().map(|file| file.num_rows).sum();
    let bytes: u64 = files.iter().map(|file| file.file_size).sum();
    let manifest = Manifest {
        format_version: MANIFEST_FORMAT_VERSION,
        manifest_id,
        table_id,
        schema_version,
        kind,
        created_by: ManifestOrigin::Commit { txn },
        files,
    };
    put_create(store, &path, encode_manifest(&manifest)?).await?;
    Ok(ManifestRef {
        path,
        kind,
        added_in_version,
        num_files,
        num_rows,
        bytes,
        buckets: manifest_buckets(&manifest.files),
        column_ranges: Vec::new(),
        columns: Vec::new(),
    })
}

/// 把同一 bucket 的存活行（已按主键有序）写成一份 RowSegment，
/// 返回文件条目与指向该文件的 PkIndex 存活条目。写入与 Compaction 共用。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_bucket_segment(
    store: &dyn ObjectStore,
    prefix: &str,
    schema: &SchemaRef,
    rows: Vec<(Vec<u8>, RecordBatch)>,
    bucket: u32,
    scheme_version: u32,
    sort_key: Vec<ferrolap_common::ColumnId>,
    version: Version,
) -> Result<(DataFileEntry, Vec<PkIndexEntry>)> {
    let batches: Vec<RecordBatch> = rows.iter().map(|(_, batch)| batch.clone()).collect();
    let merged = concat_batches(schema, &batches)?;
    let page_rows = DEFAULT_PAGE_ROWS;
    let encoded_keys: Vec<Vec<u8>> = rows.into_iter().map(|(key, _)| key).collect();
    let file_id = new_file_id();
    let mut index_entries = Vec::with_capacity(encoded_keys.len());
    let mut page_keys = Vec::new();
    let mut page_row_base = 0usize;
    while page_row_base < merged.num_rows() {
        let end = (page_row_base + page_rows).min(merged.num_rows());
        page_keys.push((
            encoded_keys[page_row_base].clone(),
            encoded_keys[end - 1].clone(),
        ));
        let page_index = (page_keys.len() - 1) as u32;
        for (row_in_page, key) in encoded_keys[page_row_base..end].iter().enumerate() {
            index_entries.push(PkIndexEntry::live(
                key.clone(),
                file_id,
                page_index,
                row_in_page as u32,
                version,
            ));
        }
        page_row_base = end;
    }
    let bytes = encode_row_segment(schema, std::slice::from_ref(&merged), page_rows, &page_keys)?;
    let path = format!("{prefix}data/{file_id}.row");
    let file_size = bytes.len() as u64;
    put_create(store, &path, bytes).await?;
    let entry = DataFileEntry {
        path,
        format: SegmentFormatId::RowSegmentV0,
        bucket_id: bucket,
        bucket_scheme_version: scheme_version,
        partition_id: None,
        num_rows: merged.num_rows() as u64,
        file_size,
        footer_size: 0,
        created_ms: uuid_v7_millis(file_id),
        columns: Vec::new(),
        sort_key,
        deletion_vector: None,
    };
    Ok((entry, index_entries))
}

pub(crate) fn uuid_v7_millis(id: Uuid) -> i64 {
    // UUIDv7：前 48 bit 为 Unix 毫秒时间戳。
    let bytes = id.as_bytes();
    let ts = (u64::from(bytes[0]) << 40)
        | (u64::from(bytes[1]) << 32)
        | (u64::from(bytes[2]) << 24)
        | (u64::from(bytes[3]) << 16)
        | (u64::from(bytes[4]) << 8)
        | u64::from(bytes[5]);
    ts as i64
}

/// 供提交钩子在 CAS 重试时复检 INSERT 唯一性。
pub struct InsertUniqueHooks {
    store: Arc<dyn ObjectStore>,
    table: TableMeta,
    keys: Vec<Vec<u8>>,
    /// 可选的 serving 缓存，仅用于复用已解码的不可变 PkIndex 文件。
    cache: Option<Arc<RowServingCache>>,
}

impl InsertUniqueHooks {
    /// 从待提交的 PkIndex Manifest 提取存活键。
    pub async fn from_pending(
        store: Arc<dyn ObjectStore>,
        table: TableMeta,
        pending: &PendingCommit,
    ) -> Result<Option<Arc<Self>>> {
        Self::from_pending_cached(store, table, pending, None).await
    }

    /// 同 from_pending，并复用 cache 中已解码的 PkIndex 文件。
    ///
    /// 复检时仍以该次读取的最新表头所指向的 Snapshot 的 Manifest 列表为准
    /// 加载索引文件集合，缓存只按文件路径提供已解码内容，不改变复检依据。
    pub async fn from_pending_cached(
        store: Arc<dyn ObjectStore>,
        table: TableMeta,
        pending: &PendingCommit,
        cache: Option<Arc<RowServingCache>>,
    ) -> Result<Option<Arc<Self>>> {
        let manifests = match &pending.op {
            CommitOp::Append { manifests } => manifests.as_slice(),
            CommitOp::Replace { add, .. } => add.as_slice(),
            CommitOp::Truncate => return Ok(None),
        };
        let mut keys = Vec::new();
        for reference in manifests.iter().filter(|m| m.kind == ManifestKind::PkIndex) {
            let bytes = get_object(store.as_ref(), &reference.path).await?;
            let manifest = decode_manifest(&reference.path, &bytes)?;
            for file in &manifest.files {
                if file.format != SegmentFormatId::PkIndexV0 {
                    continue;
                }
                let index = match cache.as_deref().and_then(|c| c.get_pk_index(&file.path)) {
                    Some(hit) => (*hit).clone(),
                    None => {
                        let index_bytes = get_object(store.as_ref(), &file.path).await?;
                        let index = crate::pk_index::decode_pk_index(&index_bytes)?;
                        if let Some(cache) = cache.as_deref() {
                            cache.insert_pk_index(&file.path, Arc::new(index.clone()));
                        }
                        index
                    }
                };
                for entry in index.entries {
                    if entry.is_live() {
                        keys.push(entry.key);
                    }
                }
            }
        }
        if keys.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            store,
            table,
            keys,
            cache,
        })))
    }
}

#[async_trait]
impl CommitHooks for InsertUniqueHooks {
    async fn after_head_read(&self, _table: TableId, head: &TableHead) -> Result<AfterHeadRead> {
        let resolved = load_resolved(self.store.as_ref(), &self.table, head).await?;
        let indexes = load_pk_indexes_cached(
            self.store.as_ref(),
            &resolved.manifests,
            self.cache.as_deref(),
        )
        .await?;
        let index = merge_indexes(&indexes);
        for key in &self.keys {
            if index.get(key).is_some_and(PkIndexEntry::is_live) {
                return Err(Error::already_exists(
                    AlreadyExistsTarget::UniqueKey,
                    "Duplicate entry for key",
                ));
            }
        }
        Ok(AfterHeadRead::Proceed)
    }
}

/// 检查错误是否为唯一键冲突。
pub fn is_unique_key_conflict(error: &Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey)
    )
}
