//! LRU cache of resolved Snapshots (storage design §7).
//!
//! Owned by [`crate`] consumers such as `Engine`, which sizes it from
//! `[storage.cache] snapshot_cache_entries`. The columnar format shares
//! that instance via `ColumnarFormat::with_snapshot_cache`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::{ResolvedSnapshot, TableHead};
use ferrolap_common::TableId;

/// Cache key: one table and one published Snapshot path.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct CacheKey {
    table: TableId,
    snapshot_path: String,
}

/// In-process LRU of [`ResolvedSnapshot`] values, keyed by table and path.
pub struct SnapshotCache {
    capacity: usize,
    inner: Mutex<Inner>,
    hits: AtomicU64,
    misses: AtomicU64,
}

/// Snapshot cache counters (storage design §7: hit rate and capacity are
/// exported as metrics).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotCacheMetrics {
    /// Lookups answered from the cache.
    pub hits: u64,
    /// Lookups that had to read the Snapshot and Manifests from the store.
    pub misses: u64,
    /// Entries currently cached.
    pub entries: usize,
    /// Configured capacity (`storage.cache.snapshot_cache_entries`).
    pub capacity: usize,
}

struct Inner {
    map: HashMap<CacheKey, Arc<ResolvedSnapshot>>,
    order: VecDeque<CacheKey>,
}

impl SnapshotCache {
    /// Create a cache that retains at most `capacity` entries.
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            capacity,
            inner: Mutex::new(Inner {
                map: HashMap::new(),
                order: VecDeque::new(),
            }),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    /// Look up a resolved Snapshot for the table head.
    pub fn get(&self, table: TableId, head: &TableHead) -> Option<Arc<ResolvedSnapshot>> {
        let key = CacheKey {
            table,
            snapshot_path: head.snapshot_path.clone(),
        };
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(resolved) = inner.map.get(&key).cloned() else {
            self.misses.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        self.hits.fetch_add(1, Ordering::Relaxed);
        if let Some(index) = inner.order.iter().position(|item| item == &key) {
            inner.order.remove(index);
            inner.order.push_back(key);
        }
        Some(resolved)
    }

    /// Insert or refresh an entry. Evicts the least recently used entry when full.
    pub fn insert(&self, table: TableId, resolved: Arc<ResolvedSnapshot>) {
        let key = CacheKey {
            table,
            snapshot_path: resolved.snapshot_path.clone(),
        };
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if inner.map.contains_key(&key)
            && let Some(index) = inner.order.iter().position(|item| item == &key)
        {
            inner.order.remove(index);
        }
        inner.order.push_back(key.clone());
        inner.map.insert(key, resolved);
        while inner.order.len() > self.capacity {
            if let Some(old) = inner.order.pop_front() {
                inner.map.remove(&old);
            }
        }
    }

    /// Hit / miss counters, entry count, and capacity.
    pub fn metrics(&self) -> SnapshotCacheMetrics {
        SnapshotCacheMetrics {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            entries: self.len(),
            capacity: self.capacity,
        }
    }

    /// Number of cached entries. Intended for tests.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map
            .len()
    }

    /// Whether the cache currently holds no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
