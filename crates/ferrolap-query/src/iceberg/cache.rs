//! Bounded in-process Iceberg metadata cache (M9-2C §4.2).
//!
//! Fixed constants only — no new configuration keys.

use std::collections::{HashMap, VecDeque};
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
    /// External catalog name (DROP clears by name).
    pub catalog_name: String,
    /// Allocated catalog id when known (informational).
    pub catalog_id: Option<ExternalCatalogId>,
    /// Iceberg namespace.
    pub namespace: String,
    /// Iceberg table name.
    pub table: String,
}

/// Cached table location / metadata pointer.
#[derive(Clone, Debug)]
pub struct TableLocationEntry {
    /// Resolved metadata location URI / path when known.
    pub metadata_location: Option<String>,
    /// Inline metadata JSON bytes when the REST response carried them.
    pub metadata_bytes: Option<Bytes>,
    /// Insertion / refresh time.
    pub loaded_at: Instant,
}

impl TableLocationEntry {
    /// True when the entry is still within [`TABLE_LOCATION_TTL`].
    pub fn alive(&self, now: Instant) -> bool {
        now.duration_since(self.loaded_at) < TABLE_LOCATION_TTL
    }
}

/// Key for immutable object parse results (`metadata.json` / manifests).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ImmutableObjectKey {
    /// Catalog name that loaded the object (for DROP invalidation).
    pub catalog_name: String,
    /// Immutable object location (URI / path), optionally including snapshot id.
    pub location: String,
}

/// Cached immutable object payload.
#[derive(Clone, Debug)]
pub struct ImmutableObjectEntry {
    /// Raw object bytes.
    pub bytes: Bytes,
}

struct CacheInner {
    table_locations: HashMap<TableCacheKey, TableLocationEntry>,
    table_order: VecDeque<TableCacheKey>,
    immutable: HashMap<ImmutableObjectKey, ImmutableObjectEntry>,
    immutable_order: VecDeque<ImmutableObjectKey>,
    /// Reused REST clients keyed by catalog name.
    rest_clients: HashMap<String, Arc<IcebergRestClient>>,
}

impl CacheInner {
    fn new() -> Self {
        Self {
            table_locations: HashMap::new(),
            table_order: VecDeque::new(),
            immutable: HashMap::new(),
            immutable_order: VecDeque::new(),
            rest_clients: HashMap::new(),
        }
    }
}

/// Process-wide Iceberg metadata cache.
pub struct IcebergMetadataCache {
    inner: Mutex<CacheInner>,
}

impl IcebergMetadataCache {
    fn new() -> Self {
        Self {
            inner: Mutex::new(CacheInner::new()),
        }
    }

    /// Look up a live table-location entry.
    pub fn get_table_location(&self, key: &TableCacheKey) -> Option<TableLocationEntry> {
        let mut guard = self.inner.lock().unwrap();
        let now = Instant::now();
        if let Some(entry) = guard.table_locations.get(key) {
            if entry.alive(now) {
                return Some(entry.clone());
            }
            // Expired: drop it.
            guard.table_locations.remove(key);
            guard.table_order.retain(|k| k != key);
        }
        None
    }

    /// Insert / refresh a table-location entry (FIFO eviction at cap).
    pub fn put_table_location(&self, key: TableCacheKey, entry: TableLocationEntry) {
        let mut guard = self.inner.lock().unwrap();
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

    /// Look up an immutable object entry.
    pub fn get_immutable(&self, key: &ImmutableObjectKey) -> Option<ImmutableObjectEntry> {
        let guard = self.inner.lock().unwrap();
        guard.immutable.get(key).cloned()
    }

    /// Insert an immutable object entry (FIFO eviction at cap).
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

    /// Reuse or create an [`IcebergRestClient`] for `catalog_name`.
    pub fn rest_client_for(
        &self,
        catalog_name: &str,
        uri: &str,
        token: Option<&str>,
    ) -> ferrolap_common::Result<Arc<IcebergRestClient>> {
        let mut guard = self.inner.lock().unwrap();
        if let Some(existing) = guard.rest_clients.get(catalog_name) {
            // Same base URI: reuse. Token / URI changes after CREATE are rare;
            // DROP clears the entry, so a recreated catalog rebuilds the client.
            if existing.base_uri() == uri.trim_end_matches('/') {
                return Ok(Arc::clone(existing));
            }
        }
        let client = Arc::new(IcebergRestClient::new_with_token(uri, token)?);
        guard
            .rest_clients
            .insert(catalog_name.to_owned(), Arc::clone(&client));
        Ok(client)
    }

    /// Drop every cache entry belonging to `catalog_name` (DROP EXTERNAL CATALOG).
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

    /// Test helper: number of live table-location entries.
    #[cfg(test)]
    pub fn table_location_len(&self) -> usize {
        let mut guard = self.inner.lock().unwrap();
        let now = Instant::now();
        let expired: Vec<_> = guard
            .table_locations
            .iter()
            .filter(|(_, e)| !e.alive(now))
            .map(|(k, _)| k.clone())
            .collect();
        for key in &expired {
            guard.table_locations.remove(key);
            guard.table_order.retain(|k| k != key);
        }
        guard.table_locations.len()
    }

    /// Test helper: number of immutable entries.
    #[cfg(test)]
    pub fn immutable_len(&self) -> usize {
        self.inner.lock().unwrap().immutable.len()
    }
}

impl Default for IcebergMetadataCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Process-global cache used by `load_external_table` and DROP hooks.
pub fn global_cache() -> &'static IcebergMetadataCache {
    use std::sync::OnceLock;
    static CACHE: OnceLock<IcebergMetadataCache> = OnceLock::new();
    CACHE.get_or_init(IcebergMetadataCache::new)
}

/// Clear all cached state for `catalog_name` (called on DROP EXTERNAL CATALOG).
pub fn invalidate_catalog(catalog_name: &str) {
    global_cache().invalidate_catalog(catalog_name);
}

/// Convenience: build a table cache key.
pub fn table_key(
    catalog_name: &str,
    catalog_id: Option<ExternalCatalogId>,
    namespace: &str,
    table: &str,
) -> TableCacheKey {
    TableCacheKey {
        catalog_name: catalog_name.to_owned(),
        catalog_id,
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
        for i in 0..TABLE_LOCATION_MAX_ENTRIES + 5 {
            let key = table_key("c", None, "ns", &format!("t{i}"));
            cache.put_table_location(
                key,
                TableLocationEntry {
                    metadata_location: Some(format!("loc-{i}")),
                    metadata_bytes: None,
                    loaded_at: Instant::now(),
                },
            );
        }
        assert_eq!(cache.table_location_len(), TABLE_LOCATION_MAX_ENTRIES);
        // Oldest keys should be gone.
        assert!(
            cache
                .get_table_location(&table_key("c", None, "ns", "t0"))
                .is_none()
        );
        assert!(
            cache
                .get_table_location(&table_key(
                    "c",
                    None,
                    "ns",
                    &format!("t{}", TABLE_LOCATION_MAX_ENTRIES + 4)
                ))
                .is_some()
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
            table_key("a", None, "ns", "t"),
            TableLocationEntry {
                metadata_location: Some("x".into()),
                metadata_bytes: None,
                loaded_at: Instant::now(),
            },
        );
        cache.put_table_location(
            table_key("b", None, "ns", "t"),
            TableLocationEntry {
                metadata_location: Some("y".into()),
                metadata_bytes: None,
                loaded_at: Instant::now(),
            },
        );
        cache.invalidate_catalog("a");
        assert!(
            cache
                .get_table_location(&table_key("a", None, "ns", "t"))
                .is_none()
        );
        assert!(
            cache
                .get_table_location(&table_key("b", None, "ns", "t"))
                .is_some()
        );
    }
}
