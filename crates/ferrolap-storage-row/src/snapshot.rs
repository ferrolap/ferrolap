//! 快照与 PkIndex 加载。

use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, Result};
use ferrolap_storage_api::{
    Manifest, ManifestKind, ResolvedSnapshot, SegmentFormatId, Snapshot, TableHead,
    decode_manifest, decode_snapshot,
};
use object_store::ObjectStore;

use crate::objects::get_object;
use crate::pk_index::{PkIndex, decode_pk_index};

/// 加载表头指向的 Snapshot 及其全部 Manifest。
pub async fn load_resolved(
    store: &dyn ObjectStore,
    table: &TableMeta,
    head: &TableHead,
) -> Result<ResolvedSnapshot> {
    let bytes = get_object(store, &head.snapshot_path).await?;
    let snapshot: Snapshot = decode_snapshot(&head.snapshot_path, &bytes)?;
    if snapshot.table_id != table.id {
        return Err(Error::internal("Snapshot 表 ID 与打开的表不一致"));
    }
    if snapshot.version != head.version {
        return Err(Error::internal("Snapshot 版本与表头不一致"));
    }
    let mut manifests = Vec::with_capacity(snapshot.manifests.len());
    for reference in &snapshot.manifests {
        let manifest_bytes = get_object(store, &reference.path).await?;
        let manifest = decode_manifest(&reference.path, &manifest_bytes)?;
        if manifest.table_id != table.id {
            return Err(Error::internal("Manifest 表 ID 不匹配"));
        }
        manifests.push(manifest);
    }
    Ok(ResolvedSnapshot {
        snapshot_path: head.snapshot_path.clone(),
        data_epoch: head.data_epoch,
        snapshot,
        manifests,
    })
}

/// 按 Snapshot 中 Manifest 顺序加载全部 `PkIndexV0`（先旧后新）。
///
/// 提供 `cache` 时，按不可变文件路径复用已解码的索引；未命中才读取对象存储
/// 并写入缓存。返回的索引集合**只**由传入的 `manifests` 决定，即调用方当前
/// 绑定（或提交复检时重新绑定）的 Snapshot 所引用的索引文件集合，缓存不会
/// 引入该 Snapshot 之外的索引文件。
pub(crate) async fn load_pk_indexes_cached(
    store: &dyn ObjectStore,
    manifests: &[Manifest],
    cache: Option<&crate::cache::RowServingCache>,
) -> Result<Vec<PkIndex>> {
    let mut indexes = Vec::new();
    for manifest in manifests.iter().filter(|m| m.kind == ManifestKind::PkIndex) {
        for file in &manifest.files {
            if file.format != SegmentFormatId::PkIndexV0 {
                return Err(Error::internal(format!(
                    "期望 PkIndexV0，实际 {:?}",
                    file.format
                )));
            }
            if let Some(hit) = cache.and_then(|c| c.get_pk_index(&file.path)) {
                indexes.push((*hit).clone());
                continue;
            }
            let bytes = get_object(store, &file.path).await?;
            let index = decode_pk_index(&bytes)?;
            if let Some(cache) = cache {
                cache.insert_pk_index(&file.path, std::sync::Arc::new(index.clone()));
            }
            indexes.push(index);
        }
    }
    Ok(indexes)
}

/// 构建 `file_id → 段路径` 映射。
pub fn row_segment_paths(
    manifests: &[Manifest],
) -> Result<std::collections::HashMap<uuid::Uuid, String>> {
    let mut map = std::collections::HashMap::new();
    for manifest in manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
    {
        for file in &manifest.files {
            if file.format != SegmentFormatId::RowSegmentV0 {
                return Err(Error::internal(format!(
                    "期望 RowSegmentV0，实际 {:?}",
                    file.format
                )));
            }
            let id = file_id_from_path(&file.path)?;
            map.insert(id, file.path.clone());
        }
    }
    Ok(map)
}

/// 从 `.../data/<uuid>.row` 解析文件 ID。
pub fn file_id_from_path(path: &str) -> Result<uuid::Uuid> {
    let name = path
        .rsplit('/')
        .next()
        .ok_or_else(|| Error::internal(format!("无法解析段路径: {path}")))?;
    let stem = name
        .strip_suffix(".row")
        .ok_or_else(|| Error::internal(format!("行存段扩展名错误: {path}")))?;
    uuid::Uuid::parse_str(stem)
        .map_err(|err| Error::internal(format!("解析段 UUID 失败 {path}: {err}")))
}

/// Manifest 中 RowSegment 条目的路径与分桶信息。
#[derive(Clone, Debug)]
pub struct RowSegmentRef {
    /// 对象存储路径。
    pub path: String,
    /// 分桶编号（S1-F2 之前的存量段为 0）。
    pub bucket_id: u32,
}

/// 构建 `file_id → RowSegmentRef`（路径与 `bucket_id`）映射。
pub fn row_segment_entries(
    manifests: &[Manifest],
) -> Result<std::collections::HashMap<uuid::Uuid, RowSegmentRef>> {
    let mut map = std::collections::HashMap::new();
    for manifest in manifests
        .iter()
        .filter(|m| m.kind == ManifestKind::RowSegment)
    {
        for file in &manifest.files {
            if file.format != SegmentFormatId::RowSegmentV0 {
                return Err(Error::internal(format!(
                    "期望 RowSegmentV0，实际 {:?}",
                    file.format
                )));
            }
            let id = file_id_from_path(&file.path)?;
            map.insert(
                id,
                RowSegmentRef {
                    path: file.path.clone(),
                    bucket_id: file.bucket_id,
                },
            );
        }
    }
    Ok(map)
}
