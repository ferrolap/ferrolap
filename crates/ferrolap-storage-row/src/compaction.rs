//! 行存 Compaction：多段归并、墓碑物理回收与 PkIndex 重建（阶段 1 S1-D1）。
//!
//! 设计依据：
//! - docs/design/phase1-batch2-slices.md §2.1（S1-D1）
//! - docs/design/storage-layer.md HSAP-5 / HSAP-9
//!
//! 全量归并（覆盖当前 Snapshot 全部 RowSegment + PkIndex）时物理丢弃
//! `FLAG_TOMBSTONE`。S1-D1 仅支持全量归并；非全量 selected 返回 `Unsupported`。
//! 提交经 `CommitOp::Replace` + `ManifestOrigin::RowCompaction`。
//!
//! S1-F2（docs/design/phase1-batch4-slices.md §3.1、§8 裁定 3）：按 bucket 分别归并，
//! 每个 bucket 输出一份新 RowSegment 并保留其 `bucket_id`，PkIndex 仍全量重建为
//! 一份新 base。HASH 分布按分布列用 `BUCKET_SCHEME_V1` 重新计算每行的 bucket，
//! 因此本切片之前写入、`bucket_id = 0` 的存量文件会在 Compaction 后重新分桶；
//! RANDOM 分布的 bucket 由写入批次轮转决定，无法由行内容还原，沿用存活行当前
//! 所在 RowSegment 记录的 `bucket_id`（存量 RANDOM 文件保持 bucket 0）。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::RecordBatch;
use ferrolap_common::{Error, Result, TableId, TxnId, Version};
use ferrolap_storage_api::{
    DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin, ManifestRef,
    PendingCommit, SegmentFormatId, TableHead, WriteStats, encode_manifest, new_file_id,
    plan_compaction_replace, prefix_from_snapshot_path, replace_pending,
};
use object_store::ObjectStore;
use uuid::Uuid;

use crate::bucket::{BucketRouter, manifest_buckets};
use crate::handle::RowHandle;
use crate::objects::put_create;
use crate::pk_index::{PkIndexEntry, encode_pk_index, merge_indexes};
use crate::snapshot::{load_pk_indexes_cached, load_resolved, row_segment_paths};
use crate::writer::{uuid_v7_millis, write_bucket_segment};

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
    // S1-D1 仅支持全量归并：部分 selected 会跳过落在未选段中的存活键，若其
    // PkIndex 被移除则丢键。完整部分归并落地前直接拒绝非全量输入。
    if !full_merge {
        return Err(Error::unsupported(
            "row compaction currently supports full merge only; partial selection is not supported",
        ));
    }

    let indexes = load_pk_indexes_cached(
        handle.store.as_ref(),
        &resolved.manifests,
        Some(&handle.cache),
    )
    .await?;
    let merged = merge_indexes(&indexes);
    let segment_paths = row_segment_paths(&resolved.manifests)?;
    let segment_buckets = row_segment_buckets(&resolved.manifests);
    let router = BucketRouter::new(&handle.table, txn)?;

    // (主键, 单行批次, 来源 RowSegment 的 bucket_id)
    let mut live_rows: Vec<(Vec<u8>, RecordBatch, u32)> = Vec::new();
    let mut page_cache: HashMap<(Uuid, u32), RecordBatch> = HashMap::new();

    for (key, entry) in &merged {
        if entry.is_tombstone() {
            // 全量归并：物理丢弃墓碑。
            continue;
        }
        let path = segment_paths.get(&entry.file_id).ok_or_else(|| {
            Error::internal(format!("PkIndex 指向缺失的 RowSegment: {}", entry.file_id))
        })?;
        let cache_key = (entry.file_id, entry.page);
        if let std::collections::hash_map::Entry::Vacant(slot) = page_cache.entry(cache_key) {
            let page = handle
                .cache
                .load_page(handle.store.as_ref(), entry.file_id, path, entry.page)
                .await?;
            slot.insert(page);
        }
        let Some(page) = page_cache.get(&cache_key) else {
            return Err(Error::internal("Compaction 页缓存缺失"));
        };
        if entry.row as usize >= page.num_rows() {
            return Err(Error::internal(format!(
                "PkIndex 行偏移越界: page={} row={}",
                entry.page, entry.row
            )));
        }
        let source_bucket = segment_buckets.get(&entry.file_id).copied().unwrap_or(0);
        live_rows.push((
            key.clone(),
            page.slice(entry.row as usize, 1),
            source_bucket,
        ));
    }

    let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
    let schema = Arc::clone(&handle.schema);
    let mut stats = WriteStats::default();

    let mut new_row_files = Vec::new();
    let mut index_entries: Vec<PkIndexEntry> = Vec::new();

    if !live_rows.is_empty() {
        live_rows.sort_by(|a, b| a.0.cmp(&b.0));
        // S1-F2：按 bucket 分组归并。HASH 按行重新计算 bucket；RANDOM 沿用来源段的 bucket。
        let mut by_bucket: BTreeMap<u32, Vec<(Vec<u8>, RecordBatch)>> = BTreeMap::new();
        for (key, row, source_bucket) in live_rows {
            let bucket = if router.is_hash() {
                router.hash_bucket_of_row(&row, 0)?
            } else {
                source_bucket
            };
            by_bucket.entry(bucket).or_default().push((key, row));
        }
        for (bucket, rows) in by_bucket {
            let (entry, mut bucket_index) = write_bucket_segment(
                handle.store.as_ref(),
                &prefix,
                &schema,
                rows,
                bucket,
                router.scheme_version(),
                handle.table.primary_key.clone(),
                head.version,
            )
            .await?;
            stats.rows += entry.num_rows;
            stats.bytes = stats.bytes.saturating_add(entry.file_size);
            stats.files = stats.files.saturating_add(1);
            new_row_files.push(entry);
            index_entries.append(&mut bucket_index);
        }
    }

    index_entries.sort_by(|a, b| a.key.cmp(&b.key));

    // 全量归并：写出新 PkIndex base（可为 0 条），替换全部旧索引。
    let mut new_pk_files = Vec::new();
    {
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
            bucket_scheme_version: router.scheme_version(),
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
        buckets: manifest_buckets(&manifest.files),
        column_ranges: Vec::new(),
        columns: Vec::new(),
    })
}

/// 构建 `file_id → RowSegment 条目 bucket_id` 映射（RANDOM 分布 Compaction 沿用来源段 bucket）。
fn row_segment_buckets(manifests: &[Manifest]) -> HashMap<Uuid, u32> {
    let mut map = HashMap::new();
    for manifest in manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
    {
        for file in &manifest.files {
            if let Ok(id) = crate::snapshot::file_id_from_path(&file.path) {
                map.insert(id, file.bucket_id);
            }
        }
    }
    map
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
