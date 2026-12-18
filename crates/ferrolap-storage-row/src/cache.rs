//! 行存 serving 缓存（阶段 1 S1-F1）。
//!
//! 设计依据：docs/design/phase1-batch4-slices.md 第 2 节（S1-F1）。
//!
//! - **PkIndex 解码缓存**：按不可变文件路径缓存已解码的 `PkIndexV0`。文件
//!   不可变且路径唯一（UUIDv7），无需失效。
//! - **RowSegment 页缓存**：跨调用缓存解码后的页，键为文件 id + 页号（文件
//!   id 为 UUIDv7，全局唯一）。
//! - **快照缓存**：复用 `ferrolap_storage_api::SnapshotCache`（键为表 +
//!   已发布 Snapshot 路径），容量沿用 `[storage.cache] snapshot_cache_entries`。
//!
//! 页缓存与索引缓存按条目数做 LRU 淘汰，容量为 crate 内部常量，不新增配置键。
//! 缓存只保存按不可变路径或文件 id 标识的内容，因此新提交、Compaction 与
//! `TRUNCATE` 产生的新 Snapshot 引用的是新的文件集合，旧条目不会让新
//! Snapshot 读到旧结果。

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};

use arrow::record_batch::RecordBatch;
use ferrolap_storage_api::SnapshotCache;
use uuid::Uuid;

use crate::pk_index::PkIndex;

/// PkIndex 解码缓存容量（按索引文件计）。初始值，待基准验证。
pub const ROW_PK_INDEX_CACHE_ENTRIES: usize = 1024;

/// RowSegment 页缓存容量（按页计）。初始值，待基准验证。
pub const ROW_PAGE_CACHE_ENTRIES: usize = 4096;

/// 未接入进程快照缓存时，`RowFormat::new` 自建快照缓存的容量，与
/// `[storage.cache] snapshot_cache_entries` 的默认值一致。
pub(crate) const DEFAULT_SNAPSHOT_CACHE_ENTRIES: usize = 1024;

/// 固定容量的 LRU 缓存。
#[derive(Debug)]
pub(crate) struct LruCache<K, V> {
    capacity: usize,
    map: HashMap<K, V>,
    order: VecDeque<K>,
}

impl<K: Clone + Eq + Hash, V: Clone> LruCache<K, V> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    pub(crate) fn get(&mut self, key: &K) -> Option<V> {
        let value = self.map.get(key)?.clone();
        if let Some(index) = self.order.iter().position(|item| item == key) {
            self.order.remove(index);
            self.order.push_back(key.clone());
        }
        Some(value)
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        if self.capacity == 0 {
            return;
        }
        if self.map.contains_key(&key)
            && let Some(index) = self.order.iter().position(|item| item == &key)
        {
            self.order.remove(index);
        }
        self.order.push_back(key.clone());
        self.map.insert(key, value);
        while self.order.len() > self.capacity {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// 行存 serving 缓存：快照缓存、PkIndex 解码缓存与 RowSegment 页缓存。
///
/// 由 `RowFormat` 持有并在同一格式实例打开的所有表句柄之间共享；进程重启后
/// 为空，从对象存储重建。
pub struct RowServingCache {
    pub(crate) snapshots: Arc<SnapshotCache>,
    pk_indexes: Mutex<LruCache<String, Arc<PkIndex>>>,
    pages: Mutex<LruCache<(Uuid, u32), RecordBatch>>,
}

impl RowServingCache {
    /// 使用给定快照缓存与默认的索引 / 页缓存容量构造。
    pub fn new(snapshots: Arc<SnapshotCache>) -> Self {
        Self::with_capacities(
            snapshots,
            ROW_PK_INDEX_CACHE_ENTRIES,
            ROW_PAGE_CACHE_ENTRIES,
        )
    }

    /// 指定索引缓存与页缓存容量（按条目数）。
    pub fn with_capacities(
        snapshots: Arc<SnapshotCache>,
        pk_index_entries: usize,
        page_entries: usize,
    ) -> Self {
        Self {
            snapshots,
            pk_indexes: Mutex::new(LruCache::new(pk_index_entries)),
            pages: Mutex::new(LruCache::new(page_entries)),
        }
    }

    /// 快照缓存。
    pub fn snapshot_cache(&self) -> Arc<SnapshotCache> {
        Arc::clone(&self.snapshots)
    }

    pub(crate) fn get_pk_index(&self, path: &str) -> Option<Arc<PkIndex>> {
        self.pk_indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&path.to_owned())
    }

    pub(crate) fn insert_pk_index(&self, path: &str, index: Arc<PkIndex>) {
        self.pk_indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.to_owned(), index);
    }

    pub(crate) fn get_page(&self, file_id: Uuid, page: u32) -> Option<RecordBatch> {
        self.pages
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(file_id, page))
    }

    pub(crate) fn insert_page(&self, file_id: Uuid, page: u32, batch: RecordBatch) {
        self.pages
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert((file_id, page), batch);
    }

    /// 读取并缓存一个 RowSegment 页：命中时不访问对象存储。
    pub(crate) async fn load_page(
        &self,
        store: &dyn object_store::ObjectStore,
        file_id: Uuid,
        path: &str,
        page: u32,
    ) -> ferrolap_common::Result<RecordBatch> {
        if let Some(batch) = self.get_page(file_id, page) {
            return Ok(batch);
        }
        let bytes = crate::objects::get_object(store, path).await?;
        let segment = crate::segment::decode_row_segment(&bytes)?;
        let batch = segment.read_page(page as usize)?;
        self.insert_page(file_id, page, batch.clone());
        Ok(batch)
    }

    /// 当前缓存的 PkIndex 文件数（测试用）。
    #[doc(hidden)]
    pub fn pk_index_len_for_test(&self) -> usize {
        self.pk_indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// 当前缓存的页数（测试用）。
    #[doc(hidden)]
    pub fn page_len_for_test(&self) -> usize {
        self.pages
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

impl std::fmt::Debug for RowServingCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowServingCache").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lru_evicts_least_recently_used_and_respects_capacity() {
        let mut lru = LruCache::new(2);
        lru.insert(1, "a");
        lru.insert(2, "b");
        assert_eq!(lru.get(&1), Some("a"));
        lru.insert(3, "c");
        // 1 刚被访问，淘汰 2。
        assert_eq!(lru.get(&2), None);
        assert_eq!(lru.get(&1), Some("a"));
        assert_eq!(lru.get(&3), Some("c"));
        assert_eq!(lru.len(), 2);
        lru.insert(3, "c2");
        assert_eq!(lru.get(&3), Some("c2"));
        assert_eq!(lru.len(), 2);
    }

    #[test]
    fn zero_capacity_never_caches() {
        let mut lru = LruCache::new(0);
        lru.insert(1, "a");
        assert_eq!(lru.get(&1), None);
        assert_eq!(lru.len(), 0);
    }
}
