//! Parquet 元数据缓存的命中计数（存储设计 §7、§9.6 S12）。
//!
//! 缓存本体仍是 DataFusion 自带的 `DefaultCache`（`FileMetadataCache`），
//! 由 `CachedParquetFileReaderFactory` 在读取 footer 前查询。这里只包一层
//! 计数：每次 `get` 命中或未命中各记一次，供 `/metrics` 暴露命中率。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use datafusion::common::{HashMap, Result as DfResult, TableReference};
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::execution::cache::default_cache::DefaultCache;
use datafusion::execution::cache::{Cache, CacheEntryInfo};
use object_store::path::Path;

/// Parquet 元数据缓存的一次读数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetadataCacheMetrics {
    /// 查到已缓存元数据的次数（不再读 footer）。
    pub hits: u64,
    /// 未命中、需要读取 footer 的次数。
    pub misses: u64,
    /// 当前缓存的文件数。
    pub entries: u64,
    /// 当前占用的字节数。
    pub used_bytes: u64,
    /// 容量（字节），即 `[storage.cache].metadata_cache_size`。
    pub capacity_bytes: u64,
}

/// 带命中计数的 `FileMetadataCache`，由执行器的 `RuntimeEnv` 持有。
pub struct CountingMetadataCache {
    inner: DefaultCache<Path, CachedFileMetadataEntry>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl std::fmt::Debug for CountingMetadataCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountingMetadataCache")
            .field("metrics", &self.metrics())
            .finish()
    }
}

impl CountingMetadataCache {
    /// 创建给定容量（字节）的空缓存。
    pub fn new(capacity_bytes: usize) -> Self {
        Self {
            inner: DefaultCache::new(capacity_bytes).with_name("DefaultFileMetadataCache"),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// 当前的命中、未命中、条目数与容量。
    pub fn metrics(&self) -> MetadataCacheMetrics {
        MetadataCacheMetrics {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            entries: self.inner.len() as u64,
            used_bytes: self.inner.memory_used() as u64,
            capacity_bytes: self.inner.cache_limit() as u64,
        }
    }

    pub(crate) fn as_file_metadata_cache(self: &Arc<Self>) -> Arc<FileMetadataCache> {
        Arc::clone(self) as Arc<FileMetadataCache>
    }
}

impl Cache<Path, CachedFileMetadataEntry> for CountingMetadataCache {
    fn get(&self, key: &Path) -> Option<CachedFileMetadataEntry> {
        let found = self.inner.get(key);
        let counter = if found.is_some() {
            &self.hits
        } else {
            &self.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        found
    }

    fn put(&self, key: &Path, value: CachedFileMetadataEntry) -> Option<CachedFileMetadataEntry> {
        self.inner.put(key, value)
    }

    fn remove(&self, k: &Path) -> Option<CachedFileMetadataEntry> {
        self.inner.remove(k)
    }

    fn contains_key(&self, k: &Path) -> bool {
        self.inner.contains_key(k)
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn clear(&self) {
        self.inner.clear();
    }

    fn name(&self) -> String {
        self.inner.name()
    }

    fn cache_limit(&self) -> usize {
        self.inner.cache_limit()
    }

    fn update_cache_limit(&self, limit: usize) {
        self.inner.update_cache_limit(limit);
    }

    fn cache_ttl(&self) -> Option<Duration> {
        self.inner.cache_ttl()
    }

    fn update_cache_ttl(&self, ttl: Option<Duration>) {
        self.inner.update_cache_ttl(ttl);
    }

    fn drop_table_entries(&self, table_ref: &TableReference) -> DfResult<()> {
        self.inner.drop_table_entries(table_ref)
    }

    fn list_entries(&self) -> HashMap<Path, CacheEntryInfo<CachedFileMetadataEntry>> {
        self.inner.list_entries()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DataFusionExecutor;

    #[test]
    fn executor_runtime_uses_the_counting_cache() {
        for (executor, limit) in [
            (
                DataFusionExecutor::with_memory_percent_and_metadata_cache(70, 5 << 20),
                5 << 20,
            ),
            // 未配置容量时沿用 DataFusion 默认 50MB。
            (DataFusionExecutor::with_memory_limit(1 << 20), 50 << 20),
        ] {
            let in_runtime = executor.runtime.cache_manager.get_file_metadata_cache();
            let counting = executor.metadata_cache();
            assert!(std::ptr::addr_eq(
                Arc::as_ptr(&in_runtime),
                Arc::as_ptr(&counting)
            ));
            assert_eq!(executor.metadata_cache_limit(), limit);
            assert_eq!(counting.metrics().capacity_bytes, limit as u64);
        }
    }

    #[test]
    fn get_counts_hits_and_misses() {
        let cache = CountingMetadataCache::new(1 << 20);
        let path = Path::from("a.parquet");
        assert!(cache.get(&path).is_none());
        assert!(!cache.contains_key(&path));
        assert_eq!(
            cache.metrics(),
            MetadataCacheMetrics {
                misses: 1,
                capacity_bytes: 1 << 20,
                ..MetadataCacheMetrics::default()
            }
        );
        cache.update_cache_limit(7);
        assert_eq!(cache.metrics().capacity_bytes, 7);
        assert_eq!(cache.name(), "DefaultFileMetadataCache");
    }
}
