//! 行存 Compaction：多段归并、墓碑物理回收与 PkIndex 重建（阶段 1 S1-D1）。
//!
//! 设计依据：
//! - docs/design/phase1-batch2-slices.md §2.1（S1-D1）
//! - docs/design/storage-layer.md HSAP-5 / HSAP-9
//!
//! 全量归并（覆盖当前 Snapshot 全部 RowSegment + PkIndex）时物理丢弃
//! `FLAG_TOMBSTONE`；部分归并保留墓碑以遮蔽更旧段中的历史值。提交经
//! `CommitOp::Replace` + `ManifestOrigin::RowCompaction`。

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions, new_null_array};
use arrow::datatypes::SchemaRef;
use ferrolap_common::{Error, Result, TableId, TxnId, Version};
use ferrolap_storage_api::{
    DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin, ManifestRef,
    PendingCommit, SegmentFormatId, TableHead, WriteStats, encode_manifest, new_file_id,
    plan_compaction_replace, prefix_from_snapshot_path, replace_pending,
};
use object_store::ObjectStore;
use uuid::Uuid;

use crate::handle::RowHandle;
use crate::objects::{get_object, put_create};
use crate::pk_index::{PkIndexEntry, encode_pk_index, merge_indexes};
use crate::segment::{DEFAULT_PAGE_ROWS, decode_row_segment, encode_row_segment};
use crate::snapshot::{load_pk_indexes, load_resolved, row_segment_paths};
use crate::writer::uuid_v7_millis;

/// 活跃 RowSegment 数达到该阈值时触发行存 Compaction（模块内常量，不新增配置键）。
pub const ROW_COMPACTION_MIN_SEGMENTS: usize = 2;
/// 活跃 PkIndex 文件数达到该阈值时触发行存 Compaction（覆盖墓碑增量段）。
pub const ROW_COMPACTION_MIN_PK_INDEXES: usize = 2;

/// 执行行存数据 Compaction，返回待提交的 `CommitOp::Replace`。
pub(crate) async fn compact_row_files(
    handle: &RowHandle,
    txn: TxnId,
    head: &TableHead,
    selected: &[DataFileEntry],
    _target_file_size: u64,
) -> Result<PendingCommit> {
    if selected.is_empty() {
        return Err(Error::internal("row compaction requires at least one file"));
    }
    let resolved = load_resolved(handle.store.as_ref(), &handle.table, head).await?;
    let plan = plan_compaction_replace(&resolved, selected)?;

    let all_row_paths: HashSet<&str> = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
        .flat_map(|m| m.files.iter().map(|f| f.path.as_str()))
        .collect();
    let all_pk_paths: HashSet<&str> = resolved
        .manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::PkIndex)
        .flat_map(|m| m.files.iter().map(|f| f.path.as_str()))
        .collect();
    if !selected
        .iter()
        .all(|f| all_row_paths.contains(f.path.as_str()) || all_pk_paths.contains(f.path.as_str()))
    {
        return Err(Error::internal(
            "row compaction input must be RowSegment or PkIndex files from the current snapshot",
        ));
    }
    let selected_paths: HashSet<&str> = selected.iter().map(|f| f.path.as_str()).collect();
    let full_merge = all_row_paths.iter().all(|p| selected_paths.contains(p))
        && all_pk_paths.iter().all(|p| selected_paths.contains(p));

    let indexes = load_pk_indexes(handle.store.as_ref(), &resolved.manifests).await?;
    let merged = merge_indexes(&indexes);
    let segment_paths = row_segment_paths(&resolved.manifests)?;
    let selected_row_ids: HashSet<Uuid> = selected
        .iter()
        .filter(|f| f.format == SegmentFormatId::RowSegmentV0)
        .filter_map(|f| file_id_from_row_path(&f.path).ok())
        .collect();

    let mut live_rows: Vec<(Vec<u8>, RecordBatch)> = Vec::new();
    let mut tombstones: Vec<PkIndexEntry> = Vec::new();
    let mut page_cache: HashMap<(Uuid, u32), RecordBatch> = HashMap::new();

    for (key, entry) in &merged {
        if entry.is_tombstone() {
            if !full_merge {
                tombstones.push(PkIndexEntry::tombstone(key.clone(), entry.added_in_version));
            }
            continue;
        }
        if !full_merge && !selected_row_ids.contains(&entry.file_id) {
            continue;
        }
        let path = segment_paths.get(&entry.file_id).ok_or_else(|| {
            Error::internal(format!("PkIndex 指向缺失的 RowSegment: {}", entry.file_id))
        })?;
        let cache_key = (entry.file_id, entry.page);
        let page = if let Some(page) = page_cache.get(&cache_key) {
            page
        } else {
            let bytes = get_object(handle.store.as_ref(), path).await?;
            let segment = decode_row_segment(&bytes)?;
            let page = segment.read_page(entry.page as usize)?;
            page_cache.entry(cache_key).or_insert(page)
        };
        if entry.row as usize >= page.num_rows() {
            return Err(Error::internal(format!(
                "PkIndex 行偏移越界: page={} row={}",
                entry.page, entry.row
            )));
        }
        live_rows.push((key.clone(), page.slice(entry.row as usize, 1)));
    }

    let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
    let schema = Arc::clone(&handle.schema);
    let mut stats = WriteStats::default();

    let kept_row: Vec<DataFileEntry> = plan
        .kept
        .iter()
        .filter(|f| f.format == SegmentFormatId::RowSegmentV0)
        .cloned()
        .collect();
    let kept_pk: Vec<DataFileEntry> = plan
        .kept
        .iter()
        .filter(|f| f.format == SegmentFormatId::PkIndexV0)
        .cloned()
        .collect();

    let mut new_row_files = if full_merge { Vec::new() } else { kept_row };
    let mut index_entries: Vec<PkIndexEntry> = Vec::new();

    if !live_rows.is_empty() {
        live_rows.sort_by(|a, b| a.0.cmp(&b.0));
        let batches: Vec<RecordBatch> = live_rows.iter().map(|(_, b)| b.clone()).collect();
        let merged_batch = concat_batches(&schema, &batches)?;
        let page_rows = DEFAULT_PAGE_ROWS;
        let encoded_keys: Vec<Vec<u8>> = live_rows.iter().map(|(k, _)| k.clone()).collect();
        let file_id = new_file_id();
        let mut page_keys = Vec::new();
        let mut page_row_base = 0usize;
        while page_row_base < merged_batch.num_rows() {
            let end = (page_row_base + page_rows).min(merged_batch.num_rows());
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
                    head.version,
                ));
            }
            page_row_base = end;
        }
        let bytes = encode_row_segment(
            &schema,
            std::slice::from_ref(&merged_batch),
            page_rows,
            &page_keys,
        )?;
        let path = format!("{prefix}data/{file_id}.row");
        let file_size = bytes.len() as u64;
        put_create(handle.store.as_ref(), &path, bytes).await?;
        new_row_files.push(DataFileEntry {
            path,
            format: SegmentFormatId::RowSegmentV0,
            bucket_id: 0,
            bucket_scheme_version: ferrolap_types::BUCKET_SCHEME_V1,
            partition_id: None,
            num_rows: merged_batch.num_rows() as u64,
            file_size,
            footer_size: 0,
            created_ms: uuid_v7_millis(file_id),
            columns: Vec::new(),
            sort_key: handle.table.primary_key.clone(),
            deletion_vector: None,
        });
        stats.rows = merged_batch.num_rows() as u64;
        stats.bytes = stats.bytes.saturating_add(file_size);
        stats.files = stats.files.saturating_add(1);
    }

    index_entries.extend(tombstones);
    index_entries.sort_by(|a, b| a.key.cmp(&b.key));

    let mut new_pk_files = if full_merge { Vec::new() } else { kept_pk };
    // 全量归并：写出新 PkIndex base（可为 0 条），替换全部旧索引。
    // 部分归并：有重写条目时追加新索引文件；否则仅回写 kept。
    let write_new_pk = full_merge || !index_entries.is_empty();
    if write_new_pk {
        let pk_ids = handle.table.primary_key.clone();
        let index_bytes = encode_pk_index(&pk_ids, &index_entries)?;
        let index_id = new_file_id();
        let index_path = format!("{prefix}data/{index_id}.pkidx");
        let index_size = index_bytes.len() as u64;
        put_create(handle.store.as_ref(), &index_path, index_bytes).await?;
        new_pk_files.push(DataFileEntry {
            path: index_path,
            format: SegmentFormatId::PkIndexV0,
            bucket_id: 0,
            bucket_scheme_version: ferrolap_types::BUCKET_SCHEME_V1,
            partition_id: None,
            num_rows: index_entries.iter().filter(|e| e.is_live()).count() as u64,
            file_size: index_size,
            footer_size: 0,
            created_ms: uuid_v7_millis(index_id),
            columns: Vec::new(),
            sort_key: pk_ids,
            deletion_vector: None,
        });
        stats.bytes = stats.bytes.saturating_add(index_size);
        stats.files = stats.files.saturating_add(1);
    }

    let mut add = Vec::new();
    if !new_row_files.is_empty() {
        add.push(
            write_compaction_manifest(
                handle.store.as_ref(),
                &prefix,
                handle.table.id,
                plan.schema_version,
                ManifestKind::RowSegment,
                head.version,
                new_row_files,
            )
            .await?,
        );
    }
    if !new_pk_files.is_empty() {
        add.push(
            write_compaction_manifest(
                handle.store.as_ref(),
                &prefix,
                handle.table.id,
                plan.schema_version,
                ManifestKind::PkIndex,
                head.version,
                new_pk_files,
            )
            .await?,
        );
    }

    Ok(replace_pending(
        txn,
        head,
        plan.schema_version,
        plan.remove,
        add,
        stats,
    ))
}

fn file_id_from_row_path(path: &str) -> Result<Uuid> {
    let name = path
        .rsplit('/')
        .next()
        .ok_or_else(|| Error::internal(format!("无法解析段路径: {path}")))?;
    let stem = name
        .strip_suffix(".row")
        .ok_or_else(|| Error::internal(format!("行存段扩展名错误: {path}")))?;
    Uuid::parse_str(stem).map_err(|err| Error::internal(format!("解析段 UUID 失败 {path}: {err}")))
}

async fn write_compaction_manifest(
    store: &dyn ObjectStore,
    prefix: &str,
    table_id: TableId,
    schema_version: u32,
    kind: ManifestKind,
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
        created_by: ManifestOrigin::RowCompaction,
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
        buckets: vec![0],
        column_ranges: Vec::new(),
        columns: Vec::new(),
    })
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
        .map_err(|err| Error::internal(format!("empty batch: {err}")));
    }
    arrow::compute::concat_batches(schema, batches)
        .map_err(|err| Error::internal(format!("row compaction concat: {err}")))
}

#[cfg(test)]
mod constants_tests {
    use super::*;

    #[test]
    fn thresholds_are_stable_module_constants() {
        assert_eq!(ROW_COMPACTION_MIN_SEGMENTS, 2);
        assert_eq!(ROW_COMPACTION_MIN_PK_INDEXES, 2);
        assert_eq!(crate::pk_index::FLAG_TOMBSTONE, 2);
    }
}
