//! Bounded in-process Iceberg metadata cache (M9-2C §4.2).
//!
//! Fixed constants only — no new configuration keys.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use ferrolap_common::ExternalCatalogId;

use super::rest::IcebergRestClient;

/// Table location / snapshot pointer TTL (fixed).
pub const TABLE_LOCATION_TTL: Duration = Duration::from_secs(30);
/// Maximum table-location cache entries.
pub const TABLE_LOCATION_MAX_ENTRIES: usize = 256;
/// Maximum immutable object parse-cache entries.
pub const IMMUTABLE_OBJECT_MAX_ENTRIES: usize = 256;

/// Key for table location / snapshot pointer entries.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TableCacheKey {
    /// External catalog name.
    pub catalog_name: String,
    /// Optional catalog id when known at load time.
    pub catalog_id: Option<ExternalCatalogId>,
    /// Configured warehouse root (isolates concurrent test MetaStores sharing ids).
    pub warehouse: String,
    /// Iceberg namespace.
    pub namespace: String,
    /// Iceberg table name.
    pub table: String,
}

/// Cached table location / metadata pointer.
#[derive(Clone, Debug)]
pub struct TableLocationEntry {
    /// Sandbox-validated metadata location when known.
    pub metadata_location: Option<String>,
    /// Cached metadata.json bytes (avoids REST / listing on hit).
    pub metadata_bytes: Option<Bytes>,
    /// Instant the entry was inserted (for TTL checks).
    pub loaded_at: Instant,
}

impl TableLocationEntry {
    /// True when the entry is still within [`TABLE_LOCATION_TTL`] at `now`.
    pub fn alive_at(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.loaded_at) < TABLE_LOCATION_TTL
    }
}

/// Key for immutable object bytes (`metadata.json` / Manifest List / Manifest).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ImmutableObjectKey {
    /// External catalog name that owns this object.
    pub catalog_name: String,
    /// Sandbox-validated immutable location (path or URI; may embed snapshot id).
    pub location: String,
}

/// Cached immutable object payload (bytes after a successful sandboxed read).
#[derive(Clone, Debug)]
pub struct ImmutableObjectEntry {
    /// Object bytes after a successful sandboxed read.
    pub bytes: Bytes,
}

/// Process-visible hit / miss counters (for §4.3 acceptance tests).
#[derive(Debug, Default)]
pub struct CacheStats {
    /// Table-location cache hits.
    pub table_hits: AtomicU64,
    /// Table-location cache misses (including TTL expiry).
    pub table_misses: AtomicU64,
    /// Immutable-object cache hits.
    pub immutable_hits: AtomicU64,
    /// Immutable-object cache misses.
    pub immutable_misses: AtomicU64,
}

impl CacheStats {
    /// Snapshot (table_hits, table_misses, immutable_hits, immutable_misses).
    pub fn snapshot(&self) -> (u64, u64, u64, u64) {
        (
            self.table_hits.load(Ordering::Relaxed),
            self.table_misses.load(Ordering::Relaxed),
            self.immutable_hits.load(Ordering::Relaxed),
            self.immutable_misses.load(Ordering::Relaxed),
        )
    }

    /// Zero all counters (tests).
    pub fn reset(&self) {
        self.table_hits.store(0, Ordering::Relaxed);
        self.table_misses.store(0, Ordering::Relaxed);
        self.immutable_hits.store(0, Ordering::Relaxed);
        self.immutable_misses.store(0, Ordering::Relaxed);
    }
}

struct CacheInner {
    table_locations: HashMap<TableCacheKey, TableLocationEntry>,
    table_order: VecDeque<TableCacheKey>,
    immutable: HashMap<ImmutableObjectKey, ImmutableObjectEntry>,
    immutable_order: VecDeque<ImmutableObjectKey>,
    rest_clients: HashMap<String, Arc<IcebergRestClient>>,
    /// Test-only clock override (`None` → `Instant::now`).
    test_now: Option<Instant>,
}

impl CacheInner {
    fn new() -> Self {
        Self {
            table_locations: HashMap::new(),
            table_order: VecDeque::new(),
            immutable: HashMap::new(),
            immutable_order: VecDeque::new(),
            rest_clients: HashMap::new(),
            test_now: None,
        }
    }

    fn now(&self) -> Instant {
        self.test_now.unwrap_or_else(Instant::now)
    }
}

/// Process-wide Iceberg metadata cache.
pub struct IcebergMetadataCache {
    inner: Mutex<CacheInner>,
    /// Process-visible hit / miss counters.
    pub stats: CacheStats,
}

impl IcebergMetadataCache {
    fn new() -> Self {
        Self {
            inner: Mutex::new(CacheInner::new()),
            stats: CacheStats::default(),
        }
    }

    /// Override the cache clock (tests). `None` restores wall clock.
    pub fn set_test_now(&self, now: Option<Instant>) {
        self.inner.lock().unwrap().test_now = now;
    }

    /// Advance the test clock by `delta` (no-op if wall clock is in use).
    pub fn advance_test_now(&self, delta: Duration) {
        let mut guard = self.inner.lock().unwrap();
        if let Some(now) = guard.test_now {
            guard.test_now = Some(now + delta);
        }
    }

    /// Return a live table-location entry, or None on miss / TTL expiry.
    pub fn get_table_location(&self, key: &TableCacheKey) -> Option<TableLocationEntry> {
        let mut guard = self.inner.lock().unwrap();
        let now = guard.now();
        if let Some(entry) = guard.table_locations.get(key) {
            if entry.alive_at(now) {
                self.stats.table_hits.fetch_add(1, Ordering::Relaxed);
                return Some(entry.clone());
            }
            guard.table_locations.remove(key);
            guard.table_order.retain(|k| k != key);
        }
        self.stats.table_misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Insert or refresh a table-location entry (FIFO eviction at cap).
    pub fn put_table_location(&self, key: TableCacheKey, mut entry: TableLocationEntry) {
        let mut guard = self.inner.lock().unwrap();
        entry.loaded_at = guard.now();
        if guard.table_locations.contains_key(&key) {
            guard.table_order.retain(|k| k != &key);
        }
        guard.table_order.push_back(key.clone());
        guard.table_locations.insert(key, entry);
        while guard.table_locations.len() > TABLE_LOCATION_MAX_ENTRIES {
            if let Some(old) = guard.table_order.pop_front() {
                guard.table_locations.remove(&old);
            } else {
                break;
            }
        }
    }

    /// Look up cached immutable object bytes.
    pub fn get_immutable(&self, key: &ImmutableObjectKey) -> Option<ImmutableObjectEntry> {
        let guard = self.inner.lock().unwrap();
        if let Some(entry) = guard.immutable.get(key) {
            self.stats.immutable_hits.fetch_add(1, Ordering::Relaxed);
            return Some(entry.clone());
        }
        self.stats.immutable_misses.fetch_add(1, Ordering::Relaxed);
        None
    }

    /// Store immutable object bytes (FIFO eviction at cap).
    pub fn put_immutable(&self, key: ImmutableObjectKey, entry: ImmutableObjectEntry) {
        let mut guard = self.inner.lock().unwrap();
        if guard.immutable.contains_key(&key) {
            guard.immutable_order.retain(|k| k != &key);
        }
        guard.immutable_order.push_back(key.clone());
        guard.immutable.insert(key, entry);
        while guard.immutable.len() > IMMUTABLE_OBJECT_MAX_ENTRIES {
            if let Some(old) = guard.immutable_order.pop_front() {
                guard.immutable.remove(&old);
            } else {
                break;
            }
        }
    }

    /// Look up immutable bytes; on miss call `fetch` then store.
    pub fn get_or_insert_immutable<E>(
        &self,
        key: ImmutableObjectKey,
        fetch: impl FnOnce() -> Result<Bytes, E>,
    ) -> Result<Bytes, E> {
        if let Some(entry) = self.get_immutable(&key) {
            return Ok(entry.bytes);
        }
        let bytes = fetch()?;
        self.put_immutable(
            key,
            ImmutableObjectEntry {
                bytes: bytes.clone(),
            },
        );
        Ok(bytes)
    }

    /// Reuse or create a REST client for catalog_name.
    pub fn rest_client_for(
        &self,
        catalog_name: &str,
        uri: &str,
        token: Option<&str>,
    ) -> ferrolap_common::Result<Arc<IcebergRestClient>> {
        let mut guard = self.inner.lock().unwrap();
        if let Some(existing) = guard.rest_clients.get(catalog_name)
            && existing.base_uri() == uri.trim_end_matches('/')
        {
            return Ok(Arc::clone(existing));
        }
        let client = Arc::new(IcebergRestClient::new_with_token(uri, token)?);
        guard
            .rest_clients
            .insert(catalog_name.to_owned(), Arc::clone(&client));
        Ok(client)
    }

    /// Drop every cache entry (table, immutable, REST client) for catalog_name.
    pub fn invalidate_catalog(&self, catalog_name: &str) {
        let mut guard = self.inner.lock().unwrap();
        guard
            .table_locations
            .retain(|k, _| k.catalog_name != catalog_name);
        guard.table_order.retain(|k| k.catalog_name != catalog_name);
        guard
            .immutable
            .retain(|k, _| k.catalog_name != catalog_name);
        guard
            .immutable_order
            .retain(|k| k.catalog_name != catalog_name);
        guard.rest_clients.remove(catalog_name);
    }

    /// Live table-location entry count (tests; drops expired first).
    #[cfg(test)]
    pub fn table_location_len(&self) -> usize {
        let mut guard = self.inner.lock().unwrap();
        let now = guard.now();
        let expired: Vec<_> = guard
            .table_locations
            .iter()
            .filter(|(_, e)| !e.alive_at(now))
            .map(|(k, _)| k.clone())
            .collect();
        for key in &expired {
            guard.table_locations.remove(key);
            guard.table_order.retain(|k| k != key);
        }
        guard.table_locations.len()
    }

    /// Immutable-object entry count (tests).
    #[cfg(test)]
    pub fn immutable_len(&self) -> usize {
        self.inner.lock().unwrap().immutable.len()
    }

    /// Mark table-location entries of one catalog as past TTL (acceptance / unit tests).
    ///
    /// Scoped to `catalog_name` so tests running in parallel do not expire each
    /// other's entries. Public because session-crate unit tests call it.
    pub fn test_expire_table_locations_for_catalog(&self, catalog_name: &str) {
        let mut guard = self.inner.lock().unwrap();
        let past = Instant::now()
            .checked_sub(TABLE_LOCATION_TTL + Duration::from_secs(1))
            .expect("clock must allow subtracting table TTL");
        for (key, entry) in guard.table_locations.iter_mut() {
            if key.catalog_name == catalog_name {
                entry.loaded_at = past;
            }
        }
    }

    /// Mark every table-location entry as past TTL (unit tests).
    #[cfg(test)]
    pub fn test_expire_all_table_locations(&self) {
        let mut guard = self.inner.lock().unwrap();
        let past = Instant::now()
            .checked_sub(TABLE_LOCATION_TTL + Duration::from_secs(1))
            .expect("clock must allow subtracting table TTL");
        for entry in guard.table_locations.values_mut() {
            entry.loaded_at = past;
        }
        // Ensure subsequent lookups use wall clock, not a leftover test_now.
        guard.test_now = None;
    }
}

impl Default for IcebergMetadataCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Process-wide Iceberg metadata cache.
pub fn global_cache() -> &'static IcebergMetadataCache {
    use std::sync::OnceLock;
    static CACHE: OnceLock<IcebergMetadataCache> = OnceLock::new();
    CACHE.get_or_init(IcebergMetadataCache::new)
}

/// Invalidate the process cache for one external catalog name.
pub fn invalidate_catalog(catalog_name: &str) {
    global_cache().invalidate_catalog(catalog_name);
}

/// Build a [`TableCacheKey`] for `(catalog, warehouse, namespace, table)`.
pub fn table_key(
    catalog_name: &str,
    catalog_id: Option<ExternalCatalogId>,
    warehouse: &str,
    namespace: &str,
    table: &str,
) -> TableCacheKey {
    TableCacheKey {
        catalog_name: catalog_name.to_owned(),
        catalog_id,
        warehouse: warehouse.to_owned(),
        namespace: namespace.to_owned(),
        table: table.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_location_ttl_and_fifo_cap() {
        let cache = IcebergMetadataCache::new();
        let start = Instant::now();
        cache.set_test_now(Some(start));
        for i in 0..TABLE_LOCATION_MAX_ENTRIES + 5 {
            let key = table_key("c", None, "", "ns", &format!("t{i}"));
            cache.put_table_location(
                key,
                TableLocationEntry {
                    metadata_location: Some(format!("loc-{i}")),
                    metadata_bytes: None,
                    loaded_at: start,
                },
            );
        }
        assert_eq!(cache.table_location_len(), TABLE_LOCATION_MAX_ENTRIES);
        assert!(
            cache
                .get_table_location(&table_key("c", None, "", "ns", "t0"))
                .is_none()
        );
        assert!(
            cache
                .get_table_location(&table_key(
                    "c",
                    None,
                    "",
                    "ns",
                    &format!("t{}", TABLE_LOCATION_MAX_ENTRIES + 4)
                ))
                .is_some()
        );
        cache.advance_test_now(TABLE_LOCATION_TTL + Duration::from_secs(1));
        assert!(
            cache
                .get_table_location(&table_key(
                    "c",
                    None,
                    "",
                    "ns",
                    &format!("t{}", TABLE_LOCATION_MAX_ENTRIES + 4)
                ))
                .is_none()
        );
    }

    #[test]
    fn immutable_fifo_cap_and_drop_clears() {
        let cache = IcebergMetadataCache::new();
        for i in 0..IMMUTABLE_OBJECT_MAX_ENTRIES + 3 {
            cache.put_immutable(
                ImmutableObjectKey {
                    catalog_name: "c".to_owned(),
                    location: format!("loc-{i}"),
                },
                ImmutableObjectEntry {
                    bytes: Bytes::from(format!("b{i}")),
                },
            );
        }
        assert_eq!(cache.immutable_len(), IMMUTABLE_OBJECT_MAX_ENTRIES);
        cache.invalidate_catalog("c");
        assert_eq!(cache.immutable_len(), 0);
        assert_eq!(cache.table_location_len(), 0);
    }

    #[test]
    fn drop_only_clears_matching_catalog() {
        let cache = IcebergMetadataCache::new();
        cache.put_table_location(
            table_key("a", None, "", "ns", "t"),
            TableLocationEntry {
                metadata_location: Some("x".into()),
                metadata_bytes: None,
                loaded_at: Instant::now(),
            },
        );
        cache.put_table_location(
            table_key("b", None, "", "ns", "t"),
            TableLocationEntry {
                metadata_location: Some("y".into()),
                metadata_bytes: None,
                loaded_at: Instant::now(),
            },
        );
        cache.invalidate_catalog("a");
        assert!(
            cache
                .get_table_location(&table_key("a", None, "", "ns", "t"))
                .is_none()
        );
        assert!(
            cache
                .get_table_location(&table_key("b", None, "", "ns", "t"))
                .is_some()
        );
    }

    #[test]
    fn get_or_insert_immutable_counts_hit_miss() {
        let cache = IcebergMetadataCache::new();
        let key = ImmutableObjectKey {
            catalog_name: "c".into(),
            location: "/wh/m.json".into(),
        };
        let mut fetches = 0u32;
        let b1 = cache
            .get_or_insert_immutable(key.clone(), || {
                fetches += 1;
                Ok::<_, ()>(Bytes::from_static(b"abc"))
            })
            .unwrap();
        let b2 = cache
            .get_or_insert_immutable(key, || {
                fetches += 1;
                Ok::<_, ()>(Bytes::from_static(b"zzz"))
            })
            .unwrap();
        assert_eq!(fetches, 1);
        assert_eq!(b1, b2);
        let (_th, _tm, ih, im) = cache.stats.snapshot();
        assert_eq!(ih, 1);
        assert_eq!(im, 1);
    }
}
