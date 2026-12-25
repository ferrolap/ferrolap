//! 行存 `TableHandle` / `TableReader` / `PointLookup` / `RowStore`。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, new_null_array};
use arrow::compute;
use arrow::datatypes::{Field, Schema, SchemaRef};
use async_trait::async_trait;
use ferrolap_catalog::{MetaStore, ReadOptions, TableMeta, table_head_key};
use ferrolap_common::{ColumnId, Error, Result, TxnId};
use ferrolap_storage_api::{
    DataFileEntry, FileColumnStats, Manifest, ManifestKind, PendingCommit, PlannedFile,
    PointLookup, Precision, PruningMetrics, ResolvedSnapshot, RowStore, ScanPlan, ScanPredicate,
    ScanRequest, SendableBatchStream, TableHandle, TableHead, TableReader, TableScanStats,
    TableWriter, WriteOptions, WriteSource, decode_table_head,
};
use futures::stream;
use object_store::ObjectStore;
use object_store::path::Path;

use crate::cache::RowServingCache;
use crate::keys::encode_key_batch;
use crate::objects::get_object;
use crate::pk_index::{PkIndexEntry, decode_pk_index, merge_indexes};
use crate::prune::{
    classify_pushdown, derive_target_buckets, extract_pk_ranges, keep_segment_bucket,
    prune_live_indices, prune_row_segments,
};
use crate::schema::schema_of;
use crate::segment::{RowSegment, decode_row_segment};
use crate::snapshot::{
    file_id_from_path, load_pk_indexes_cached, load_resolved, row_segment_entries,
    row_segment_paths,
};
use crate::writer::RowWriter;

/// 行存表句柄。
pub struct RowHandle {
    pub(crate) table: TableMeta,
    pub(crate) schema: SchemaRef,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) meta: Arc<dyn MetaStore>,
    pub(crate) cache: Arc<RowServingCache>,
}

impl RowHandle {
    pub(crate) fn new(
        table: TableMeta,
        store: Arc<dyn ObjectStore>,
        meta: Arc<dyn MetaStore>,
        cache: Arc<RowServingCache>,
    ) -> Self {
        let schema = schema_of(&table);
        Self {
            table,
            schema,
            store,
            meta,
            cache,
        }
    }

    async fn read_head(&self) -> Result<TableHead> {
        let value = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .map_err(|err| Error::internal(format!("读取表头: {err}")))?
            .ok_or_else(|| Error::internal(format!("表头不存在: {}", self.table.id.0)))?;
        decode_table_head(value.as_ref())
    }
}

#[async_trait]
impl TableHandle for RowHandle {
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>> {
        // 快照缓存键为表 + 已发布 Snapshot 路径。Snapshot 路径含版本号与
        // UUIDv7，每次提交（含 TRUNCATE / Compaction）都生成新路径，因此命中
        // 的条目必然对应该表头指向的 Snapshot。额外比较 data_epoch，防止
        // 同一路径在不同数据世代下被复用。
        let snapshots = &self.cache.snapshots;
        if let Some(hit) = snapshots.get(self.table.id, head)
            && hit.data_epoch == head.data_epoch
        {
            return Ok(hit);
        }
        let resolved = Arc::new(load_resolved(self.store.as_ref(), &self.table, head).await?);
        snapshots.insert(self.table.id, Arc::clone(&resolved));
        Ok(resolved)
    }

    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>> {
        if snapshot.snapshot.table_id != self.table.id {
            return Err(Error::internal("reader Snapshot 属于其他表"));
        }
        Ok(Box::new(RowReader {
            schema: Arc::clone(&self.schema),
            store: Arc::clone(&self.store),
            bound: snapshot,
            table: self.table.clone(),
            cache: Arc::clone(&self.cache),
        }))
    }

    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>> {
        let head = self.read_head().await?;
        let writer = RowWriter::open(
            self.table.clone(),
            Arc::clone(&self.schema),
            Arc::clone(&self.store),
            head,
            txn,
            opts,
            Some(Arc::clone(&self.cache)),
        )
        .await?;
        Ok(Box::new(writer))
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        Some(self)
    }

    fn row_store(&self) -> Option<&dyn RowStore> {
        Some(self)
    }

    async fn compact_files(
        &self,
        txn: TxnId,
        head: &TableHead,
        selected: &[DataFileEntry],
        target_file_size: u64,
    ) -> Result<PendingCommit> {
        crate::compaction::compact_row_files(self, txn, head, selected, target_file_size).await
    }
}

#[async_trait]
impl PointLookup for RowHandle {
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)> {
        if snapshot.snapshot.table_id != self.table.id {
            return Err(Error::internal("point_lookup Snapshot 属于其他表"));
        }
        lookup_keys(
            self.store.as_ref(),
            &self.schema,
            keys,
            snapshot,
            projection,
            &self.cache,
        )
        .await
    }
}

#[async_trait]
impl RowStore for RowHandle {
    async fn apply(
        &self,
        txn: TxnId,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<PendingCommit> {
        let head = self.read_head().await?;
        let mut writer = RowWriter::open(
            self.table.clone(),
            Arc::clone(&self.schema),
            Arc::clone(&self.store),
            head,
            txn,
            WriteOptions {
                expected_schema_version: self.table.schema_version,
                source: WriteSource::Upsert,
                memory_quota: None,
                deadline: None,
            },
            Some(Arc::clone(&self.cache)),
        )
        .await?;
        if upserts.num_rows() > 0 {
            writer.write_upsert_batch(upserts.clone())?;
        }
        if deletes.num_rows() > 0 {
            writer.write_delete_batch(deletes.clone())?;
        }
        Box::new(writer).finish().await
    }

    fn point_lookup(&self) -> &dyn PointLookup {
        self
    }
}

struct RowReader {
    table: TableMeta,
    schema: SchemaRef,
    store: Arc<dyn ObjectStore>,
    bound: Arc<ResolvedSnapshot>,
    cache: Arc<RowServingCache>,
}

impl TableReader for RowReader {
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan> {
        let all_files = row_data_files(&self.bound.manifests);
        let bytes_before: u64 = all_files.iter().map(|file| file.file_size).sum();
        let target_buckets = derive_target_buckets(&self.table, &req.predicates);
        let kept_files = prune_row_segments(&all_files, target_buckets.as_ref());
        let bytes_after: u64 = kept_files.iter().map(|file| file.file_size).sum();
        let rows_after: u64 = kept_files.iter().map(|file| file.num_rows).sum();
        let count = kept_files.len().min(req.target_partitions.max(1)).max(1);
        let mut file_groups = vec![Vec::new(); count];
        for (index, file) in kept_files.iter().enumerate() {
            file_groups[index % count].push(PlannedFile {
                path: Path::from(file.path.as_str()),
                size: file.file_size,
                last_modified: std::time::UNIX_EPOCH
                    + std::time::Duration::from_millis(file.created_ms.max(0) as u64),
                footer_size_hint: 0,
                bucket_id: file.bucket_id,
                stats: FileColumnStats {
                    num_rows: file.num_rows,
                    columns: file.columns.clone(),
                },
                row_groups: None,
            });
        }
        let pushdown = classify_pushdown(&self.table, &req.predicates);
        Ok(ScanPlan {
            file_groups,
            pushdown,
            pruning: PruningMetrics {
                manifests_before: self.bound.manifests.len() as u32,
                manifests_after: self.bound.manifests.len() as u32,
                files_before: all_files.len() as u32,
                files_after: kept_files.len() as u32,
                bytes_before,
                bytes_after,
            },
            statistics: TableScanStats {
                est_rows: Precision::Exact(rows_after),
                bytes: Precision::Exact(bytes_after),
                columns: Vec::new(),
            },
            output_order: None,
            agg_result: None,
        })
    }

    fn scan(&self, req: ScanRequest) -> Result<SendableBatchStream> {
        let projection = resolve_projection(&self.table, req.projection.as_ref())?;
        let store = Arc::clone(&self.store);
        let schema = Arc::clone(&self.schema);
        let bound = Arc::clone(&self.bound);
        let table = self.table.clone();
        let cache = Arc::clone(&self.cache);
        let predicates = req.predicates;
        let limit = req.limit;
        let stream = stream::once(async move {
            scan_snapshot(
                store.as_ref(),
                &table,
                &schema,
                bound.as_ref(),
                &projection,
                &predicates,
                limit,
                &cache,
            )
            .await
        });
        Ok(Box::pin(stream))
    }

    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        None
    }
}

fn resolve_projection(table: &TableMeta, projection: Option<&Vec<ColumnId>>) -> Result<Vec<usize>> {
    match projection {
        None => Ok((0..table.columns.len()).collect()),
        Some(columns) => columns
            .iter()
            .map(|id| {
                table
                    .columns
                    .iter()
                    .position(|column| column.id == *id)
                    .ok_or_else(|| Error::internal(format!("unknown scan column {}", id.0)))
            })
            .collect(),
    }
}

fn row_data_files(manifests: &[Manifest]) -> Vec<&DataFileEntry> {
    manifests
        .iter()
        .filter(|manifest| manifest.kind == ManifestKind::RowSegment)
        .flat_map(|manifest| &manifest.files)
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn scan_snapshot(
    store: &dyn ObjectStore,
    table: &TableMeta,
    schema: &SchemaRef,
    snapshot: &ResolvedSnapshot,
    projection: &[usize],
    predicates: &[ScanPredicate],
    limit: Option<usize>,
    cache: &RowServingCache,
) -> Result<RecordBatch> {
    // 仅在无谓词时启用扫描层 LIMIT 早停；存在谓词时交由上层 FilterExec 过滤后再截断。
    let early_limit = if predicates.is_empty() { limit } else { None };
    if early_limit == Some(0) {
        return empty_projected(schema, projection, 0);
    }

    let pk_ranges = extract_pk_ranges(table, schema, predicates)?;
    if matches!(&pk_ranges, Some(ranges) if ranges.is_empty()) {
        return empty_projected(schema, projection, 0);
    }

    let target_buckets = derive_target_buckets(table, predicates);
    let indexes = load_pk_indexes_cached(store, &snapshot.manifests, Some(cache)).await?;
    let merged = merge_indexes(&indexes);
    let segments = row_segment_entries(&snapshot.manifests)?;
    let mut live: Vec<(Vec<u8>, PkIndexEntry)> = merged
        .into_iter()
        .filter(|(_, entry)| entry.is_live())
        .collect();
    live.sort_by(|a, b| a.0.cmp(&b.0));

    if live.is_empty() {
        return empty_projected(schema, projection, 0);
    }

    let full_slice = 0..live.len();
    let pruned_slices;
    let matched_slices: &[std::ops::Range<usize>] = match &pk_ranges {
        None => std::slice::from_ref(&full_slice),
        Some(ranges) => {
            pruned_slices = prune_live_indices(&live, ranges);
            &pruned_slices
        }
    };
    if matched_slices.is_empty() {
        return empty_projected(schema, projection, 0);
    }

    let mut local: HashMap<(UuidKey, u32), RecordBatch> = HashMap::new();
    let mut rows: Vec<RecordBatch> = Vec::new();
    'outer: for slice in matched_slices {
        for (_, entry) in &live[slice.clone()] {
            if let Some(max_rows) = early_limit
                && rows.len() >= max_rows
            {
                break 'outer;
            }
            let seg = segments.get(&entry.file_id).ok_or_else(|| {
                Error::internal(format!("PkIndex 引用了未知段 {}", entry.file_id))
            })?;
            // 分桶裁剪落点：在加载页之前跳过 bucket_id > 0 且不在目标集合中的段，
            // 存量 bucket_id == 0 段永远保留。
            if !keep_segment_bucket(seg.bucket_id, target_buckets.as_ref()) {
                continue;
            }
            let key = (UuidKey(entry.file_id), entry.page);
            if let std::collections::hash_map::Entry::Vacant(slot) = local.entry(key) {
                let page = cache
                    .load_page(store, entry.file_id, &seg.path, entry.page)
                    .await?;
                slot.insert(page);
            }
            let Some(page) = local.get(&key) else {
                return Err(Error::internal("扫描页缓存缺失"));
            };
            if entry.row as usize >= page.num_rows() {
                return Err(Error::internal("PkIndex 行号超出页范围"));
            }
            rows.push(page.slice(entry.row as usize, 1));
        }
    }
    if rows.is_empty() {
        return empty_projected(schema, projection, 0);
    }
    let full = concat_row_batches(schema, &rows)?;
    project_batch(&full, schema, projection)
}

async fn lookup_keys(
    store: &dyn ObjectStore,
    schema: &SchemaRef,
    keys: &RecordBatch,
    snapshot: &ResolvedSnapshot,
    projection: &[usize],
    cache: &RowServingCache,
) -> Result<(RecordBatch, BooleanArray)> {
    let out_schema = projected_schema(schema, projection)?;
    let count = keys.num_rows();
    if count == 0 {
        let batch = empty_projected(schema, projection, 0)?;
        return Ok((batch, BooleanArray::from(Vec::<bool>::new())));
    }
    let indexes = load_pk_indexes_cached(store, &snapshot.manifests, Some(cache)).await?;
    let merged = merge_indexes(&indexes);
    let paths = row_segment_paths(&snapshot.manifests)?;
    let encoded = encode_key_batch(keys)?;

    let mut found = Vec::with_capacity(count);
    let mut rows: Vec<Vec<ArrayRef>> = Vec::with_capacity(count);
    let mut local: HashMap<(UuidKey, u32), RecordBatch> = HashMap::new();

    for key in encoded {
        match merged.get(&key) {
            Some(entry) if entry.is_live() => {
                let path = paths.get(&entry.file_id).ok_or_else(|| {
                    Error::internal(format!("PkIndex 引用了未知段 {}", entry.file_id))
                })?;
                let cache_key = (UuidKey(entry.file_id), entry.page);
                if let std::collections::hash_map::Entry::Vacant(slot) = local.entry(cache_key) {
                    let page = cache
                        .load_page(store, entry.file_id, path, entry.page)
                        .await?;
                    slot.insert(page);
                }
                let Some(page) = local.get(&cache_key) else {
                    return Err(Error::internal("点查页缓存缺失"));
                };
                if entry.row as usize >= page.num_rows() {
                    return Err(Error::internal("PkIndex 行号超出页范围"));
                }
                let one = page.slice(entry.row as usize, 1);
                let projected = one
                    .project(projection)
                    .map_err(|err| Error::internal(format!("点查投影失败: {err}")))?;
                found.push(true);
                rows.push(projected.columns().to_vec());
            }
            _ => {
                found.push(false);
                rows.push(
                    out_schema
                        .fields()
                        .iter()
                        .map(|field| new_null_array(field.data_type(), 1))
                        .collect(),
                );
            }
        }
    }

    let columns = (0..projection.len())
        .map(|index| {
            let arrays = rows
                .iter()
                .map(|row| row[index].as_ref())
                .collect::<Vec<_>>();
            compute::concat(&arrays).map_err(|err| Error::internal(format!("点查拼接: {err}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(count));
    let batch = RecordBatch::try_new_with_options(out_schema, columns, &options)
        .map_err(|err| Error::internal(format!("点查批次: {err}")))?;
    Ok((batch, BooleanArray::from(found)))
}

fn projected_schema(schema: &SchemaRef, projection: &[usize]) -> Result<SchemaRef> {
    let fields = projection
        .iter()
        .map(|&index| {
            schema
                .fields()
                .get(index)
                .map(|field| Field::clone(field.as_ref()).with_nullable(true))
                .ok_or_else(|| Error::internal("point_lookup projection 越界"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

fn empty_projected(schema: &SchemaRef, projection: &[usize], rows: usize) -> Result<RecordBatch> {
    let out = projected_schema(schema, projection)?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    let columns = out
        .fields()
        .iter()
        .map(|field| new_null_array(field.data_type(), rows))
        .collect();
    RecordBatch::try_new_with_options(out, columns, &options)
        .map_err(|err| Error::internal(format!("空投影批次: {err}")))
}

fn project_batch(
    batch: &RecordBatch,
    schema: &SchemaRef,
    projection: &[usize],
) -> Result<RecordBatch> {
    if projection.is_empty() {
        return empty_projected(schema, projection, batch.num_rows());
    }
    batch
        .project(projection)
        .map_err(|err| Error::internal(format!("扫描投影失败: {err}")))
}

fn concat_row_batches(schema: &SchemaRef, rows: &[RecordBatch]) -> Result<RecordBatch> {
    if rows.is_empty() {
        let indices: Vec<usize> = (0..schema.fields().len()).collect();
        return empty_projected(schema, &indices, 0);
    }
    if rows.len() == 1 {
        return Ok(rows[0].clone());
    }
    let columns = (0..schema.fields().len())
        .map(|index| {
            let arrays = rows
                .iter()
                .map(|batch| batch.column(index).as_ref())
                .collect::<Vec<_>>();
            compute::concat(&arrays).map_err(|err| Error::internal(format!("扫描拼接: {err}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
        .map_err(|err| Error::internal(format!("扫描批次: {err}")))
}

/// 面向组装层的只读按段可见性扫描辅助函数（S1-E8）。
///
/// 给定共享 `ObjectStore`、表 `schema`、按快照 Manifest 顺序（先旧后新）排列的
/// `PkIndexV0` 路径列表 `pk_index_paths`，以及本计算节点分配到的目标
/// `RowSegmentV0` 路径列表 `target_segment_paths`：
/// - 合并全部 `PkIndexV0`（较新条目覆盖旧版本，墓碑隐藏行）；
/// - 仅保留 `is_live()` 且 `file_id` 属于 `target_segment_paths` 集合的条目，
///   跳过墓碑、旧版本及其他计算节点负责的段（不读取未分配段）；
/// - 按主键顺序读取所需页并按 `schema` 拼接返回；无存活行时返回空 `Vec`。
///
/// 本函数不持有 `MetaStore`，仅执行只读对象存储访问。
pub async fn scan_visible_row_segments(
    store: &dyn ObjectStore,
    schema: &SchemaRef,
    pk_index_paths: &[String],
    target_segment_paths: &[String],
) -> Result<Vec<RecordBatch>> {
    if target_segment_paths.is_empty() || pk_index_paths.is_empty() {
        return Ok(Vec::new());
    }

    let mut target_paths: HashMap<uuid::Uuid, &str> =
        HashMap::with_capacity(target_segment_paths.len());
    for path in target_segment_paths {
        let id = file_id_from_path(path)?;
        target_paths.insert(id, path.as_str());
    }

    let mut indexes = Vec::with_capacity(pk_index_paths.len());
    for path in pk_index_paths {
        let bytes = get_object(store, path).await?;
        indexes.push(decode_pk_index(&bytes)?);
    }
    let merged = merge_indexes(&indexes);

    let mut live: Vec<(Vec<u8>, PkIndexEntry)> = merged
        .into_iter()
        .filter(|(_, entry)| entry.is_live() && target_paths.contains_key(&entry.file_id))
        .collect();
    live.sort_by(|a, b| a.0.cmp(&b.0));
    if live.is_empty() {
        return Ok(Vec::new());
    }

    let mut segments: HashMap<UuidKey, RowSegment> = HashMap::new();
    let mut pages: HashMap<(UuidKey, u32), RecordBatch> = HashMap::new();
    let mut rows: Vec<RecordBatch> = Vec::with_capacity(live.len());
    for (_, entry) in &live {
        let file_key = UuidKey(entry.file_id);
        let page_key = (file_key, entry.page);
        if let std::collections::hash_map::Entry::Vacant(slot) = pages.entry(page_key) {
            if let std::collections::hash_map::Entry::Vacant(seg_slot) = segments.entry(file_key) {
                let path = target_paths.get(&entry.file_id).ok_or_else(|| {
                    Error::internal(format!("PkIndex 引用了未知目标段 {}", entry.file_id))
                })?;
                let bytes = get_object(store, path).await?;
                let segment = decode_row_segment(bytes.as_ref())?;
                seg_slot.insert(segment);
            }
            let segment = segments
                .get(&file_key)
                .ok_or_else(|| Error::internal("目标段缓存缺失"))?;
            let page = segment.read_page(entry.page as usize)?;
            slot.insert(page);
        }
        let Some(page) = pages.get(&page_key) else {
            return Err(Error::internal("扫描页缓存缺失"));
        };
        if entry.row as usize >= page.num_rows() {
            return Err(Error::internal("PkIndex 行号超出页范围"));
        }
        rows.push(page.slice(entry.row as usize, 1));
    }

    let batch = if rows.len() == 1 {
        let options = RecordBatchOptions::new().with_row_count(Some(1));
        RecordBatch::try_new_with_options(Arc::clone(schema), rows[0].columns().to_vec(), &options)
            .map_err(|err| Error::internal(format!("可见性扫描批次: {err}")))?
    } else {
        concat_row_batches(schema, &rows)?
    };
    Ok(vec![batch])
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct UuidKey(uuid::Uuid);

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod s1e8_visibility_tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::DataType;
    use ferrolap_common::Version;
    use object_store::memory::InMemory;
    use object_store::{ObjectStoreExt, PutPayload};
    use uuid::Uuid;

    use crate::pk_index::encode_pk_index;
    use crate::segment::encode_row_segment;

    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]))
    }

    fn key_bytes(id: i64) -> Vec<u8> {
        let key_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let key_batch =
            RecordBatch::try_new(key_schema, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap();
        encode_key_batch(&key_batch).unwrap().pop().unwrap()
    }

    #[tokio::test]
    async fn scan_visible_row_segments_filters_tombstones_stale_versions_and_other_segments() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = test_schema();

        let seg1_id = Uuid::now_v7();
        let seg2_id = Uuid::now_v7();
        let seg1_path = format!("db_1/tbl_1/data/{seg1_id}.row");
        let seg2_path = format!("db_1/tbl_1/data/{seg2_id}.row");

        // Segment 1: id=1 (val=100, will be updated to seg2), id=2 (val=200, will be deleted), id=3 (val=300, stays live)
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .unwrap();
        let seg1_bytes = encode_row_segment(
            &schema,
            std::slice::from_ref(&b1),
            8192,
            &[(key_bytes(1), key_bytes(3))],
        )
        .unwrap();
        store
            .put(
                &Path::from(seg1_path.as_str()),
                PutPayload::from(seg1_bytes),
            )
            .await
            .unwrap();

        // Segment 2: id=1 (val=111, new version), id=4 (val=400, live)
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 4])),
                Arc::new(Int64Array::from(vec![111, 400])),
            ],
        )
        .unwrap();
        let seg2_bytes = encode_row_segment(
            &schema,
            std::slice::from_ref(&b2),
            8192,
            &[(key_bytes(1), key_bytes(4))],
        )
        .unwrap();
        store
            .put(
                &Path::from(seg2_path.as_str()),
                PutPayload::from(seg2_bytes),
            )
            .await
            .unwrap();

        // PkIndex 1 (v1): 1, 2, 3 in seg1
        let idx1_path = format!("db_1/tbl_1/data/{}.pkidx", Uuid::now_v7());
        let idx1_bytes = encode_pk_index(
            &[ColumnId(1)],
            &[
                PkIndexEntry::live(key_bytes(1), seg1_id, 0, 0, Version(1)),
                PkIndexEntry::live(key_bytes(2), seg1_id, 0, 1, Version(1)),
                PkIndexEntry::live(key_bytes(3), seg1_id, 0, 2, Version(1)),
            ],
        )
        .unwrap();
        store
            .put(
                &Path::from(idx1_path.as_str()),
                PutPayload::from(idx1_bytes),
            )
            .await
            .unwrap();

        // PkIndex 2 (v2): id=1 updated to seg2, id=2 tombstoned, id=4 inserted in seg2
        let idx2_path = format!("db_1/tbl_1/data/{}.pkidx", Uuid::now_v7());
        let idx2_bytes = encode_pk_index(
            &[ColumnId(1)],
            &[
                PkIndexEntry::live(key_bytes(1), seg2_id, 0, 0, Version(2)),
                PkIndexEntry::tombstone(key_bytes(2), Version(2)),
                PkIndexEntry::live(key_bytes(4), seg2_id, 0, 1, Version(2)),
            ],
        )
        .unwrap();
        store
            .put(
                &Path::from(idx2_path.as_str()),
                PutPayload::from(idx2_bytes),
            )
            .await
            .unwrap();

        let pk_paths = vec![idx1_path, idx2_path];

        // Node A owns only seg1 -> must see only id=3 (val=300)
        let batches_a = scan_visible_row_segments(
            store.as_ref(),
            &schema,
            &pk_paths,
            std::slice::from_ref(&seg1_path),
        )
        .await
        .unwrap();
        assert_eq!(batches_a.len(), 1);
        assert_eq!(batches_a[0].schema(), schema);
        let ids_a = batches_a[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals_a = batches_a[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids_a.values(), &[3]);
        assert_eq!(vals_a.values(), &[300]);

        // Node B owns only seg2 -> must see id=1 (val=111) and id=4 (val=400)
        let batches_b = scan_visible_row_segments(
            store.as_ref(),
            &schema,
            &pk_paths,
            std::slice::from_ref(&seg2_path),
        )
        .await
        .unwrap();
        assert_eq!(batches_b.len(), 1);
        assert_eq!(batches_b[0].schema(), schema);
        let ids_b = batches_b[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals_b = batches_b[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids_b.values(), &[1, 4]);
        assert_eq!(vals_b.values(), &[111, 400]);
    }
}
