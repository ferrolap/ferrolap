use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ferrolap_catalog::{LeaseId, LeaseInfo, MetaError, MetaKey, MetaResult, WatchEvent};
use redb::{ReadableTable, TableDefinition, WriteTransaction};

use crate::kv_engine::{KV, SYS, advance_revision, redb_error};

pub(crate) type LeaseRecord = (u64, u64, u32);
pub(crate) const LEASES: TableDefinition<u64, LeaseRecord> = TableDefinition::new("leases");
pub(crate) const BINDINGS: TableDefinition<&[u8], u64> = TableDefinition::new("lease_bindings");
const LAST_LEASE_ID: &str = "last_lease_id";

fn millis(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

pub(crate) fn now_ms() -> u64 {
    // Persist epoch-based deadlines, but keep time monotonic within the process.
    static CLOCK: LazyLock<(u64, Instant)> = LazyLock::new(|| {
        let epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        (millis(epoch), Instant::now())
    });
    CLOCK.0.saturating_add(millis(CLOCK.1.elapsed()))
}

pub(crate) struct LeaseVisibility<'a, B, L> {
    bindings: &'a B,
    leases: &'a L,
    now: u64,
}

impl<'a, B, L> LeaseVisibility<'a, B, L>
where
    B: ReadableTable<&'static [u8], u64>,
    L: ReadableTable<u64, LeaseRecord>,
{
    pub(crate) fn new(bindings: &'a B, leases: &'a L, now: u64) -> Self {
        Self {
            bindings,
            leases,
            now,
        }
    }

    pub(crate) fn contains(&self, key: &[u8]) -> MetaResult<bool> {
        let Some(id) = self.bindings.get(key).map_err(redb_error)? else {
            return Ok(true);
        };
        Ok(self
            .leases
            .get(id.value())
            .map_err(redb_error)?
            .is_some_and(|record| record.value().0 > self.now))
    }
}

pub(crate) fn require_live_lease(
    leases: &impl ReadableTable<u64, LeaseRecord>,
    id: LeaseId,
    now: u64,
) -> MetaResult<Duration> {
    let (_, seconds, nanos) = leases
        .get(id.0)
        .map_err(redb_error)?
        .map(|record| record.value())
        .filter(|record| record.0 > now)
        .ok_or(MetaError::LeaseNotFound(id))?;
    Ok(Duration::new(seconds, nanos))
}

pub(crate) fn grant(txn: &WriteTransaction, ttl: Duration, now: u64) -> MetaResult<LeaseInfo> {
    let mut sys = txn.open_table(SYS).map_err(redb_error)?;
    let id = sys
        .get(LAST_LEASE_ID)
        .map_err(redb_error)?
        .map_or(0, |record| record.value())
        .checked_add(1)
        .ok_or_else(|| MetaError::Internal("lease ID overflow".into()))?;
    sys.insert(LAST_LEASE_ID, id).map_err(redb_error)?;
    txn.open_table(LEASES)
        .map_err(redb_error)?
        .insert(id, lease_record(ttl, now))
        .map_err(redb_error)?;
    Ok(LeaseInfo {
        id: LeaseId(id),
        ttl,
    })
}

pub(crate) fn keep_alive(txn: &WriteTransaction, id: LeaseId, now: u64) -> MetaResult<LeaseInfo> {
    let mut leases = txn.open_table(LEASES).map_err(redb_error)?;
    let ttl = require_live_lease(&leases, id, now)?;
    leases
        .insert(id.0, lease_record(ttl, now))
        .map_err(redb_error)?;
    Ok(LeaseInfo { id, ttl })
}

pub(crate) fn revoke(
    txn: &WriteTransaction,
    id: LeaseId,
    now: u64,
    events: &mut Vec<WatchEvent>,
) -> MetaResult<()> {
    require_live_lease(&txn.open_table(LEASES).map_err(redb_error)?, id, now)?;
    remove_leases(txn, BTreeMap::from([(id.0, Vec::new())]), events)
}

pub(crate) fn reap(
    txn: &WriteTransaction,
    now: u64,
    events: &mut Vec<WatchEvent>,
) -> MetaResult<bool> {
    let mut expired = BTreeMap::new();
    let leases = txn.open_table(LEASES).map_err(redb_error)?;
    for record in leases.iter().map_err(redb_error)? {
        let (id, record) = record.map_err(redb_error)?;
        if record.value().0 <= now {
            expired.insert(id.value(), Vec::new());
        }
    }
    drop(leases);
    if expired.is_empty() {
        return Ok(false);
    }
    remove_leases(txn, expired, events)?;
    Ok(true)
}

fn lease_record(ttl: Duration, now: u64) -> LeaseRecord {
    (
        now.saturating_add(millis(ttl)),
        ttl.as_secs(),
        ttl.subsec_nanos(),
    )
}

fn remove_leases(
    txn: &WriteTransaction,
    mut by_id: BTreeMap<u64, Vec<MetaKey>>,
    events: &mut Vec<WatchEvent>,
) -> MetaResult<()> {
    let mut bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
    for binding in bindings.iter().map_err(redb_error)? {
        let (key, id) = binding.map_err(redb_error)?;
        if let Some(keys) = by_id.get_mut(&id.value()) {
            keys.push(MetaKey::new(bytes::Bytes::copy_from_slice(key.value())));
        }
    }

    let mut kv = txn.open_table(KV).map_err(redb_error)?;
    let mut leases = txn.open_table(LEASES).map_err(redb_error)?;
    for (id, keys) in by_id {
        if !keys.is_empty() {
            let revision = advance_revision(txn)?;
            for key in keys {
                bindings.remove(key.as_slice()).map_err(redb_error)?;
                kv.remove(key.as_slice()).map_err(redb_error)?;
                events.push(WatchEvent::Delete { key, revision });
            }
        }
        leases.remove(id).map_err(redb_error)?;
    }
    Ok(())
}
