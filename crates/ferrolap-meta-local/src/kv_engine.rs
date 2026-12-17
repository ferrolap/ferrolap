use std::fmt::Display;
use std::ops::Range;

use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, ListCursor, ListPage, MetaError, MetaKey, MetaLimits,
    MetaOp, MetaResult, ReadOptions, Revision, WatchEvent,
};
use redb::{
    Database, ReadTransaction, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction,
};

use crate::COMMIT_DURABILITY;
use crate::leases::{
    BINDINGS, LEASES, LeaseRecord, LeaseVisibility, now_ms, reap, require_live_lease,
};

pub(crate) const KV: TableDefinition<&[u8], (u64, &[u8])> = TableDefinition::new("kv");
pub(crate) const SYS: TableDefinition<&str, u64> = TableDefinition::new("sys");
/// Opaque Raft applied-state blobs (`last_applied` / `last_membership`).
pub(crate) const RAFT_META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");
pub(crate) const RAFT_APPLIED_KEY: &str = "last_applied";
pub(crate) const RAFT_MEMBERSHIP_KEY: &str = "last_membership";
const FORMAT: &str = "format_version";
const FORMAT_VERSION: u64 = 1;
const REVISION: &str = "revision";

/// Synchronous execution engine for redb metadata batches.
pub struct KvEngine;

impl KvEngine {
    pub(crate) fn initialize(db: &Database) -> MetaResult<()> {
        let txn = begin_write(db)?;
        {
            let mut sys = txn.open_table(SYS).map_err(redb_error)?;
            let version = sys.get(FORMAT).map_err(redb_error)?.map(|v| v.value());
            match version {
                Some(FORMAT_VERSION) => {}
                Some(version) => {
                    return Err(MetaError::Internal(format!(
                        "unsupported redb metadata format version {version}"
                    )));
                }
                None => {
                    txn.open_table(KV).map_err(redb_error)?;
                    sys.insert(FORMAT, FORMAT_VERSION).map_err(redb_error)?;
                    sys.insert(REVISION, 0).map_err(redb_error)?;
                }
            }
        }
        txn.open_table(LEASES).map_err(redb_error)?;
        txn.open_table(BINDINGS).map_err(redb_error)?;
        txn.open_table(RAFT_META).map_err(redb_error)?;
        txn.commit().map_err(redb_error)
    }

    /// Validate and apply a batch in an open write transaction on an initialized metadata database.
    ///
    /// Reaps expired leases in the caller's transaction before checking Phase 0
    /// limits and lease validity. It then evaluates expectations in batch order
    /// against the post-reap state. On success, applies mutations in order and
    /// advances the revision once more.
    ///
    /// The caller controls durability and transaction completion. Abort the
    /// transaction on conflict or error.
    pub fn apply_batch(txn: &WriteTransaction, ops: &[MetaOp]) -> MetaResult<BatchOutcome> {
        Self::apply_at(txn, ops, now_ms(), &mut Vec::new())
    }

    pub(crate) fn apply_at(
        txn: &WriteTransaction,
        ops: &[MetaOp],
        now: u64,
        events: &mut Vec<WatchEvent>,
    ) -> MetaResult<BatchOutcome> {
        reap(txn, now, events)?;
        MetaLimits::phase0().check_batch(ops)?;
        let mut kv = txn.open_table(KV).map_err(redb_error)?;
        let mut bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
        let leases = txn.open_table(LEASES).map_err(redb_error)?;
        for op in ops {
            if let MetaOp::PutLeased { lease, .. } = op {
                require_live_lease(&leases, *lease, now)?;
            }
        }
        let visibility = LeaseVisibility::new(&bindings, &leases, now);
        for op in ops {
            if let MetaOp::Expect { key, expected } = op {
                let actual = read_value(&kv, &visibility, key.as_slice())?;
                if actual != *expected {
                    return Ok(BatchOutcome::Conflict {
                        key: key.clone(),
                        actual,
                    });
                }
            }
        }

        let revision = advance_revision(txn)?;
        for op in ops {
            let (key, value, lease) = match op {
                MetaOp::Put { key, value } => (key, value, None),
                MetaOp::PutLeased { key, value, lease } => (key, value, Some(*lease)),
                MetaOp::Delete { key } => {
                    bindings.remove(key.as_slice()).map_err(redb_error)?;
                    if kv.remove(key.as_slice()).map_err(redb_error)?.is_some() {
                        events.push(WatchEvent::Delete {
                            key: MetaKey::new(Bytes::copy_from_slice(key.as_slice())),
                            revision,
                        });
                    }
                    continue;
                }
                MetaOp::Expect { .. } => continue,
            };
            kv.insert(key.as_slice(), (revision.0, value.as_ref()))
                .map_err(redb_error)?;
            if let Some(lease) = lease {
                bindings
                    .insert(key.as_slice(), lease.0)
                    .map_err(redb_error)?;
            } else {
                bindings.remove(key.as_slice()).map_err(redb_error)?;
            }
            events.push(WatchEvent::Put {
                key: MetaKey::new(Bytes::copy_from_slice(key.as_slice())),
                value: Bytes::copy_from_slice(value),
                revision,
            });
        }
        Ok(BatchOutcome::Applied { revision })
    }

    pub(crate) fn next_id(db: &Database, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        let key = seq_key(seq);
        if n == 0 {
            let txn = db.begin_read().map_err(redb_error)?;
            let sys = txn.open_table(SYS).map_err(redb_error)?;
            let start = sequence_start(&sys, key)?;
            return Ok(start..start);
        }

        let txn = begin_write(db)?;
        let ids = next_id_in_txn(&txn, seq, n)?;
        txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
        Ok(ids)
    }

    pub(crate) fn get(db: &Database, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        let (txn, _) = begin_read(db, opt)?;
        let kv = txn.open_table(KV).map_err(redb_error)?;
        let bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
        let leases = txn.open_table(LEASES).map_err(redb_error)?;
        read_value(
            &kv,
            &LeaseVisibility::new(&bindings, &leases, now_ms()),
            key,
        )
    }

    pub(crate) fn read_many(
        db: &Database,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        let (txn, revision) = begin_read(db, opt)?;
        let kv = txn.open_table(KV).map_err(redb_error)?;
        let bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
        let leases = txn.open_table(LEASES).map_err(redb_error)?;
        let visibility = LeaseVisibility::new(&bindings, &leases, now_ms());
        let values = keys
            .iter()
            .map(|key| read_value(&kv, &visibility, key.as_slice()))
            .collect::<MetaResult<_>>()?;
        Ok((revision, values))
    }

    pub(crate) fn list(
        db: &Database,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        if limit == 0 {
            return Err(MetaError::Internal("list limit must be > 0".into()));
        }
        let (txn, revision) = begin_read(db, opt)?;
        let mut page = ListPage {
            revision,
            pairs: Vec::new(),
            next: None,
        };
        if range.is_empty_range() {
            return Ok(page);
        }

        // The cursor is the first key to consider for the next page.
        let start = match cursor.as_ref() {
            Some(cursor) if range.contains(&cursor.0) => cursor.0.as_ref(),
            Some(_) => {
                return Err(MetaError::Internal(
                    "list cursor is outside the range".into(),
                ));
            }
            None => range.start.as_slice(),
        };
        let kv = txn.open_table(KV).map_err(redb_error)?;
        let bindings = txn.open_table(BINDINGS).map_err(redb_error)?;
        let leases = txn.open_table(LEASES).map_err(redb_error)?;
        let visibility = LeaseVisibility::new(&bindings, &leases, now_ms());
        for entry in kv.range(start..range.end.as_slice()).map_err(redb_error)? {
            let (key, value) = entry.map_err(redb_error)?;
            let key = key.value();
            if !visibility.contains(key)? {
                continue;
            }
            if page.pairs.len() == limit {
                page.next = Some(ListCursor(Bytes::copy_from_slice(key)));
                break;
            }
            page.pairs.push((
                MetaKey(Bytes::copy_from_slice(key)),
                Bytes::copy_from_slice(value.value().1),
            ));
        }
        Ok(page)
    }
}

fn seq_key(seq: IdSequence) -> &'static str {
    match seq {
        IdSequence::Db => "id/db",
        IdSequence::Table => "id/table",
        IdSequence::Partition => "id/partition",
        IdSequence::Txn => "id/txn",
        IdSequence::Stage => "id/stage",
        IdSequence::RlJob => "id/rl_job",
        IdSequence::Node => "id/node",
        IdSequence::Pin => "id/pin",
        IdSequence::ExternalCatalog => "id/ecat",
    }
}

/// Allocate `n` ids for `seq` inside an open write transaction.
pub(crate) fn next_id_in_txn(
    txn: &WriteTransaction,
    seq: IdSequence,
    n: u64,
) -> MetaResult<Range<u64>> {
    let key = seq_key(seq);
    if n == 0 {
        let sys = txn.open_table(SYS).map_err(redb_error)?;
        let start = sequence_start(&sys, key)?;
        return Ok(start..start);
    }
    let mut sys = txn.open_table(SYS).map_err(redb_error)?;
    let start = sequence_start(&sys, key)?;
    let end = start
        .checked_add(n)
        .ok_or_else(|| MetaError::Internal("metadata ID overflow".into()))?;
    sys.insert(key, end).map_err(redb_error)?;
    Ok(start..end)
}

/// Persist opaque Raft applied-state blobs in the caller's write transaction.
pub(crate) fn put_raft_meta(
    txn: &WriteTransaction,
    applied: &[u8],
    membership: &[u8],
) -> MetaResult<()> {
    let mut table = txn.open_table(RAFT_META).map_err(redb_error)?;
    table
        .insert(RAFT_APPLIED_KEY, applied)
        .map_err(redb_error)?;
    table
        .insert(RAFT_MEMBERSHIP_KEY, membership)
        .map_err(redb_error)?;
    Ok(())
}

/// Load opaque Raft applied-state blobs, if present.
pub(crate) fn get_raft_meta(db: &Database) -> MetaResult<Option<(Vec<u8>, Vec<u8>)>> {
    let txn = db.begin_read().map_err(redb_error)?;
    let table = txn.open_table(RAFT_META).map_err(redb_error)?;
    let applied = table
        .get(RAFT_APPLIED_KEY)
        .map_err(redb_error)?
        .map(|v| v.value().to_vec());
    let membership = table
        .get(RAFT_MEMBERSHIP_KEY)
        .map_err(redb_error)?
        .map(|v| v.value().to_vec());
    match (applied, membership) {
        (Some(a), Some(m)) => Ok(Some((a, m))),
        (None, None) => Ok(None),
        _ => Err(MetaError::Internal(
            "incomplete raft_meta (need both last_applied and last_membership)".into(),
        )),
    }
}

pub(crate) fn begin_write(db: &Database) -> MetaResult<WriteTransaction> {
    // redb waits for the active writer before returning a write transaction.
    let mut txn = db.begin_write().map_err(redb_error)?;
    txn.set_durability(COMMIT_DURABILITY).map_err(redb_error)?;
    Ok(txn)
}

pub(crate) fn begin_read(
    db: &Database,
    opt: ReadOptions,
) -> MetaResult<(ReadTransaction, Revision)> {
    let txn = db.begin_read().map_err(redb_error)?;
    let revision = current_revision(&txn.open_table(SYS).map_err(redb_error)?)?;
    if opt.min_revision.is_some_and(|min| revision < min) {
        return Err(MetaError::Unavailable);
    }
    Ok((txn, revision))
}

fn current_revision(sys: &impl ReadableTable<&'static str, u64>) -> MetaResult<Revision> {
    sys.get(REVISION)
        .map_err(redb_error)?
        .map(|entry| Revision(entry.value()))
        .ok_or_else(|| MetaError::Internal("missing redb metadata revision".into()))
}

fn sequence_start(sys: &impl ReadableTable<&'static str, u64>, key: &str) -> MetaResult<u64> {
    Ok(sys
        .get(key)
        .map_err(redb_error)?
        .map_or(1, |entry| entry.value()))
}

pub(crate) fn advance_revision(txn: &WriteTransaction) -> MetaResult<Revision> {
    let mut sys = txn.open_table(SYS).map_err(redb_error)?;
    let revision = current_revision(&sys)?
        .0
        .checked_add(1)
        .ok_or_else(|| MetaError::Internal("metadata revision overflow".into()))?;
    sys.insert(REVISION, revision).map_err(redb_error)?;
    Ok(Revision(revision))
}

fn read_value(
    kv: &impl ReadableTable<&'static [u8], (u64, &'static [u8])>,
    visibility: &LeaseVisibility<
        '_,
        impl ReadableTable<&'static [u8], u64>,
        impl ReadableTable<u64, LeaseRecord>,
    >,
    key: &[u8],
) -> MetaResult<Option<Bytes>> {
    let Some(entry) = kv.get(key).map_err(redb_error)? else {
        return Ok(None);
    };
    Ok(visibility
        .contains(key)?
        .then(|| Bytes::copy_from_slice(entry.value().1)))
}

pub(crate) fn redb_error(err: impl Display) -> MetaError {
    MetaError::Internal(format!("redb metadata: {err}"))
}
