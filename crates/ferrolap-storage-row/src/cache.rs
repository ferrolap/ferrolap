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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use ferrolap_common::OpsMetrics;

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
    pk_index_capacity: usize,
    page_capacity: usize,
    counters: CacheCounters,
    ops: Option<Arc<OpsMetrics>>,
}

/// 行存缓存本地计数（S1-F4）。
#[derive(Debug, Default)]
struct CacheCounters {
    pk_index_hits: AtomicU64,
    pk_index_misses: AtomicU64,
    page_hits: AtomicU64,
    page_misses: AtomicU64,
    /// 测试用：load_page 被调用的次数，即扫描 / 点查实际请求的页次数。
    /// 预填进缓存的同段其他页不计入。
    page_requests: AtomicU64,
}

/// 行存 serving 缓存指标快照（S1-F4）。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowCacheMetrics {
    /// PkIndex 解码缓存命中次数。
    pub pk_index_hits: u64,
    /// PkIndex 解码缓存未命中次数。
    pub pk_index_misses: u64,
    /// 当前缓存的 PkIndex 文件数。
    pub pk_index_entries: u64,
    /// PkIndex 解码缓存容量（按文件数）。
    pub pk_index_capacity: u64,
    /// RowSegment 页缓存命中次数。
    pub page_hits: u64,
    /// RowSegment 页缓存未命中次数（每次未命中对应一次整段读取）。
    pub page_misses: u64,
    /// 当前缓存的页数。
    pub page_entries: u64,
    /// RowSegment 页缓存容量（按页数）。
    pub page_capacity: u64,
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
            pk_index_capacity: pk_index_entries,
            page_capacity: page_entries,
            counters: CacheCounters::default(),
            ops: None,
        }
    }

    /// 接入进程运维计数，使行存缓存指标随 `/metrics` 输出（S1-F4）。
    ///
    /// 未接入时仅更新本地计数。接入时同步当前条目数与容量 gauge。
    #[must_use]
    pub fn with_ops_metrics(mut self, ops: Arc<OpsMetrics>) -> Self {
        self.ops = Some(ops);
        self.sync_gauges();
        self
    }

    /// 行存缓存指标快照（本地计数，与是否接入 `OpsMetrics` 无关）。
    pub fn metrics(&self) -> RowCacheMetrics {
        RowCacheMetrics {
            pk_index_hits: self.counters.pk_index_hits.load(Ordering::Relaxed),
            pk_index_misses: self.counters.pk_index_misses.load(Ordering::Relaxed),
            pk_index_entries: self.pk_index_len_for_test() as u64,
            pk_index_capacity: self.pk_index_capacity as u64,
            page_hits: self.counters.page_hits.load(Ordering::Relaxed),
            page_misses: self.counters.page_misses.load(Ordering::Relaxed),
            page_entries: self.page_len_for_test() as u64,
            page_capacity: self.page_capacity as u64,
        }
    }

    fn sync_gauges(&self) {
        if let Some(ops) = &self.ops {
            let pk_entries = self
                .pk_indexes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len();
            let page_entries = self
                .pages
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len();
            ops.set_row_cache_gauges(
                pk_entries as u64,
                self.pk_index_capacity as u64,
                page_entries as u64,
                self.page_capacity as u64,
            );
        }
    }

    /// 快照缓存。
    pub fn snapshot_cache(&self) -> Arc<SnapshotCache> {
        Arc::clone(&self.snapshots)
    }

    pub(crate) fn get_pk_index(&self, path: &str) -> Option<Arc<PkIndex>> {
        let hit = self
            .pk_indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&path.to_owned());
        if hit.is_some() {
            self.counters.pk_index_hits.fetch_add(1, Ordering::Relaxed);
            if let Some(ops) = &self.ops {
                ops.record_row_pk_index_cache_hit();
            }
        } else {
            self.counters
                .pk_index_misses
                .fetch_add(1, Ordering::Relaxed);
            if let Some(ops) = &self.ops {
                ops.record_row_pk_index_cache_miss();
            }
        }
        hit
    }

    pub(crate) fn insert_pk_index(&self, path: &str, index: Arc<PkIndex>) {
        let mut cache = self
            .pk_indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        cache.insert(path.to_owned(), index);
        let pk_len = cache.len();
        drop(cache);
        if let Some(ops) = &self.ops {
            let page_entries = self
                .pages
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .len();
            ops.set_row_cache_gauges(
                pk_len as u64,
                self.pk_index_capacity as u64,
                page_entries as u64,
                self.page_capacity as u64,
            );
        }
    }

    pub(crate) fn get_page(&self, file_id: Uuid, page: u32) -> Option<RecordBatch> {
        self.pages
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(file_id, page))
    }

    /// 读取并缓存一个 RowSegment 页：命中时不访问对象存储。
    ///
    /// S1-F4：未命中时一次读取并解码整段，校验请求页下标后，把同段其他页
    /// 一并写入页缓存（单次填充总数不超过页缓存容量），最后写入请求页，
    /// 使其位于 LRU 最热端。这样冷段的后续页读取直接命中缓存。
    pub(crate) async fn load_page(
        &self,
        store: &dyn object_store::ObjectStore,
        file_id: Uuid,
        path: &str,
        page: u32,
    ) -> ferrolap_common::Result<RecordBatch> {
        // 按请求计数：只统计调用方实际请求的页。S1-F4 预填只是把同段其他页
        // 顺带放进缓存，不算扫描读取，因此不在这里之外累加。
        self.counters.page_requests.fetch_add(1, Ordering::Relaxed);
        if let Some(batch) = self.get_page(file_id, page) {
            self.counters.page_hits.fetch_add(1, Ordering::Relaxed);
            if let Some(ops) = &self.ops {
                ops.record_row_page_cache_hit();
            }
            return Ok(batch);
        }
        self.counters.page_misses.fetch_add(1, Ordering::Relaxed);
        if let Some(ops) = &self.ops {
            ops.record_row_page_cache_miss();
        }
        let bytes = crate::objects::get_object(store, path).await?;
        let segment = crate::segment::decode_row_segment(&bytes)?;
        let index = page as usize;
        let batch = segment.read_page(index)?;
        if self.page_capacity > 0 {
            let pages = segment.pages.len();
            // 选取包含请求页、优先向后（顺序扫描方向）的至多 cap 页窗口。
            let cap = self.page_capacity;
            let mut start = index;
            let mut end = index.saturating_add(cap).min(pages);
            if end - start < cap {
                start = start.saturating_sub(cap - (end - start));
            }
            end = end.min(pages);
            let mut decoded = Vec::with_capacity(end.saturating_sub(start));
            for other in start..end {
                if other == index {
                    continue;
                }
                // 其他页解码失败不影响本次请求，只是不预填该页。
                if let Ok(other_batch) = segment.read_page(other) {
                    decoded.push((other as u32, other_batch));
                }
            }
            let mut cache = self.pages.lock().unwrap_or_else(PoisonError::into_inner);
            for (other, other_batch) in decoded {
                cache.insert((file_id, other), other_batch);
            }
            // 请求页最后写入，位于 LRU 最热端。
            cache.insert((file_id, page), batch.clone());
            let page_len = cache.len();
            drop(cache);
            if let Some(ops) = &self.ops {
                let pk_entries = self
                    .pk_indexes
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .len();
                ops.set_row_cache_gauges(
                    pk_entries as u64,
                    self.pk_index_capacity as u64,
                    page_len as u64,
                    self.page_capacity as u64,
                );
            }
        }
        Ok(batch)
    }

    /// 测试用：直接调用页读取路径。
    #[doc(hidden)]
    pub async fn load_page_for_test(
        &self,
        store: &dyn object_store::ObjectStore,
        file_id: Uuid,
        path: &str,
        page: u32,
    ) -> ferrolap_common::Result<RecordBatch> {
        self.load_page(store, file_id, path, page).await
    }

    /// 测试用：查询 PkIndex 解码缓存。
    #[doc(hidden)]
    pub fn get_pk_index_for_test(&self, path: &str) -> bool {
        self.get_pk_index(path).is_some()
    }

    /// 测试用：写入 PkIndex 解码缓存。需要一个已解码索引，这里以空索引代替，
    /// 仅用于缓存计数与容量验收。
    #[doc(hidden)]
    pub fn insert_pk_index_for_test(&self, path: &str, index: Arc<PkIndex>) {
        self.insert_pk_index(path, index);
    }

    /// 当前缓存的 PkIndex 文件数（测试用）。
    #[doc(hidden)]
    pub fn pk_index_len_for_test(&self) -> usize {
        self.pk_indexes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// 测试用：load_page 被调用的累计次数，即扫描 / 点查实际请求的页次数。
    ///
    /// 预填页不算扫描读取：S1-F3 的语义是“扫描只请求命中页”，S1-F4 的整段
    /// 预填只是把同段其他页顺带放进缓存，不改变扫描请求了哪些页。因此该计数
    /// 与页缓存条目数（page_len_for_test）不同，后者包含预填页。
    #[doc(hidden)]
    pub fn page_requests_for_test(&self) -> usize {
        self.counters.page_requests.load(Ordering::Relaxed) as usize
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
