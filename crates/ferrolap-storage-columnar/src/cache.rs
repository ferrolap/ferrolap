//! LRU cache of resolved Snapshots (storage design §7).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, PoisonError};

use ferrolap_common::TableId;
use ferrolap_storage_api::{ResolvedSnapshot, TableHead};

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
        }
    }

    /// Look up a resolved Snapshot for the table head.
    pub fn get(&self, table: TableId, head: &TableHead) -> Option<Arc<ResolvedSnapshot>> {
        let key = CacheKey {
            table,
            snapshot_path: head.snapshot_path.clone(),
        };
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let resolved = inner.map.get(&key).cloned()?;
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

    /// Number of cached entries. Intended for tests.
    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map
            .len()
    }
}
