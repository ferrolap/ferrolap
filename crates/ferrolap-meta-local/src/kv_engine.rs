use std::fmt::Display;
use std::ops::Range;

use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, ListCursor, ListPage, MetaError, MetaKey, MetaLimits,
    MetaOp, MetaResult, ReadOptions, Revision,
};
use redb::{
    Database, ReadTransaction, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction,
};

use crate::COMMIT_DURABILITY;

const KV: TableDefinition<&[u8], (u64, &[u8])> = TableDefinition::new("kv");
const SYS: TableDefinition<&str, u64> = TableDefinition::new("sys");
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
                Some(FORMAT_VERSION) => {
                    drop(sys);
                    return txn.abort().map_err(redb_error);
                }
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
        txn.commit().map_err(redb_error)
    }

    pub(crate) fn write_batch(db: &Database, ops: &[MetaOp]) -> MetaResult<BatchOutcome> {
        let txn = begin_write(db)?;
        match Self::apply_batch(&txn, ops) {
            Ok(outcome @ BatchOutcome::Applied { .. }) => {
                txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
                Ok(outcome)
            }
            Ok(outcome @ BatchOutcome::Conflict { .. }) => {
                txn.abort().map_err(redb_error)?;
                Ok(outcome)
            }
            Err(err) => {
                let _ = txn.abort();
                Err(err)
            }
        }
    }

    /// Validate and apply a batch in an open write transaction on an initialized metadata database.
    ///
    /// Checks Phase 0 limits, rejects leased puts, and evaluates expectations in
    /// batch order against the state before the batch. On success, applies the
    /// mutations in order and advances the revision once.
    ///
    /// The caller controls durability and transaction completion. Abort the
    /// transaction on conflict or error.
    pub fn apply_batch(txn: &WriteTransaction, ops: &[MetaOp]) -> MetaResult<BatchOutcome> {
        MetaLimits::phase0().check_batch(ops)?;
        if ops.iter().any(|op| matches!(op, MetaOp::PutLeased { .. })) {
            return Err(MetaError::Unsupported("redb PutLeased".into()));
        }
        let mut kv = txn.open_table(KV).map_err(redb_error)?;
        for op in ops {
            if let MetaOp::Expect { key, expected } = op {
                let entry = kv.get(key.as_slice()).map_err(redb_error)?;
                let actual = entry.as_ref().map(|entry| entry.value().1);
                if actual != expected.as_deref() {
                    return Ok(BatchOutcome::Conflict {
                        key: key.clone(),
                        actual: actual.map(Bytes::copy_from_slice),
                    });
                }
            }
        }

        let mut sys = txn.open_table(SYS).map_err(redb_error)?;
        let revision = current_revision(&sys)?
            .0
            .checked_add(1)
            .ok_or_else(|| MetaError::Internal("metadata revision overflow".into()))?;
        for op in ops {
            match op {
                MetaOp::Put { key, value } => {
                    kv.insert(key.as_slice(), (revision, value.as_ref()))
                        .map_err(redb_error)?;
                }
                MetaOp::Delete { key } => {
                    kv.remove(key.as_slice()).map_err(redb_error)?;
                }
                MetaOp::Expect { .. } => {}
                MetaOp::PutLeased { .. } => {
                    unreachable!("leased puts are rejected before applying")
                }
            }
        }
        sys.insert(REVISION, revision).map_err(redb_error)?;
        Ok(BatchOutcome::Applied {
            revision: Revision(revision),
        })
    }

    pub(crate) fn next_id(db: &Database, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        let key = match seq {
            IdSequence::Db => "id/db",
            IdSequence::Table => "id/table",
            IdSequence::Partition => "id/partition",
            IdSequence::Txn => "id/txn",
            IdSequence::Stage => "id/stage",
            IdSequence::RlJob => "id/rl_job",
            IdSequence::Node => "id/node",
            IdSequence::Pin => "id/pin",
        };
        if n == 0 {
            let txn = db.begin_read().map_err(redb_error)?;
            let sys = txn.open_table(SYS).map_err(redb_error)?;
            let start = sequence_start(&sys, key)?;
            return Ok(start..start);
        }

        let txn = begin_write(db)?;
        let ids = {
            let mut sys = txn.open_table(SYS).map_err(redb_error)?;
            let start = sequence_start(&sys, key)?;
            let end = start
                .checked_add(n)
                .ok_or_else(|| MetaError::Internal("metadata ID overflow".into()))?;
            sys.insert(key, end).map_err(redb_error)?;
            start..end
        };
        txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
        Ok(ids)
    }

    pub(crate) fn get(db: &Database, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        let (txn, _) = begin_read(db, opt)?;
        let kv = txn.open_table(KV).map_err(redb_error)?;
        read_value(&kv, key)
    }

    pub(crate) fn read_many(
        db: &Database,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        let (txn, revision) = begin_read(db, opt)?;
        let kv = txn.open_table(KV).map_err(redb_error)?;
        let values = keys
            .iter()
            .map(|key| read_value(&kv, key.as_slice()))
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
        let mut entries = kv.range(start..range.end.as_slice()).map_err(redb_error)?;
        for entry in entries.by_ref().take(limit) {
            let (key, value) = entry.map_err(redb_error)?;
            page.pairs.push((
                MetaKey(Bytes::copy_from_slice(key.value())),
                Bytes::copy_from_slice(value.value().1),
            ));
        }
        if let Some(entry) = entries.next() {
            let (key, _) = entry.map_err(redb_error)?;
            page.next = Some(ListCursor(Bytes::copy_from_slice(key.value())));
        }
        Ok(page)
    }
}

fn begin_write(db: &Database) -> MetaResult<WriteTransaction> {
    // redb waits for the active writer before returning a write transaction.
    let mut txn = db.begin_write().map_err(redb_error)?;
    txn.set_durability(COMMIT_DURABILITY).map_err(redb_error)?;
    Ok(txn)
}

fn begin_read(db: &Database, opt: ReadOptions) -> MetaResult<(ReadTransaction, Revision)> {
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

fn read_value(
    kv: &impl ReadableTable<&'static [u8], (u64, &'static [u8])>,
    key: &[u8],
) -> MetaResult<Option<Bytes>> {
    Ok(kv
        .get(key)
        .map_err(redb_error)?
        .map(|entry| Bytes::copy_from_slice(entry.value().1)))
}

fn redb_error(err: impl Display) -> MetaError {
    MetaError::Internal(format!("redb metadata: {err}"))
}
