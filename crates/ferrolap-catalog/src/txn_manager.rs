use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_common::{DbId, Error, ErrorKind, Result, TableId, TxnId};

use crate::{
    AbortReason, BatchOutcome, BeginTxn, CommitExtras, CommittedVersion, IdSequence, KeyRange,
    LabelRecord, MetaError, MetaExpect, MetaKey, MetaOp, MetaStore, MetaWrite, ReadOptions,
    TxnConflict, TxnHandle, TxnInfo, TxnKind, TxnManager, TxnOwner, TxnState, decode_label_record,
    encode_label_record,
    record::{TxnRecord, decode_txn_record, encode_txn_record},
    table_head_key,
    txn_keys::{
        EXP_PREFIX, RUN_PREFIX, TXN_PREFIX, exp_key, indexed_txn, label_key, run_key, txn_key,
    },
};

const MAX_ATTEMPTS: usize = 3;
// Covers compact v1 JSON with full-width u64 fields and the canonical
// db_<id>/tbl_<id>/snapshot/<version>_<uuid>.json path.
const TABLE_HEAD_VALUE_BUDGET: usize = 256;
const MAX_ENCODED_REASON_BYTES: usize = 16;
const LONG_ABORT_REASON: &str = "reason too long";
const PAGE_SIZE: usize = 128;
const UNLABELED_KEEP_MS: u64 = 60 * 60 * 1000;
const LABELED_KEEP_MS: u64 = 3 * 24 * UNLABELED_KEEP_MS;

/// Transaction manager backed by the supplied [`MetaStore`].
///
/// Transaction state and indexes are shared through that store. With an
/// in-memory store, this manager is intended for development and tests.
///
/// In phase 0, reaping temporarily scans all transaction records for
/// PREPARED entries and uses `deadline_ms` as a proxy for `prepared_deadline`.
/// The commit callback is a no-op because this manager has no local cache.
pub struct MetaTxnManager<S: MetaStore + ?Sized> {
    store: Arc<S>,
    owner: TxnOwner,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    txn_timeout: Duration,
}

impl<S: MetaStore + ?Sized> MetaTxnManager<S> {
    /// Uses the given transaction owner, Unix millisecond clock, and timeout cap.
    pub fn new(
        store: Arc<S>,
        owner: TxnOwner,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
        txn_timeout: Duration,
    ) -> Self {
        Self {
            store,
            owner,
            clock,
            txn_timeout,
        }
    }

    /// Lists up to `limit` transactions in `db` whose kind is in `kinds`,
    /// ordered by descending transaction ID.
    pub async fn list_db_txns(
        &self,
        db: DbId,
        kinds: &[TxnKind],
        limit: usize,
    ) -> Result<Vec<TxnInfo>> {
        if limit == 0 || kinds.is_empty() {
            return Ok(Vec::new());
        }
        let range = KeyRange::prefix(TXN_PREFIX);
        let mut cursor = None;
        let mut recent = VecDeque::with_capacity(limit);
        loop {
            let page = self
                .store
                .list(range.clone(), PAGE_SIZE, cursor, ReadOptions::default())
                .await
                .map_err(store_error)?;
            for (_, raw) in page.pairs {
                let record = decode_txn_record(&raw)?;
                if record.db_id == db && kinds.contains(&record.kind) {
                    if recent.len() == limit {
                        recent.pop_front();
                    }
                    recent.push_back(TxnInfo::from(record));
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        let mut rows: Vec<TxnInfo> = recent.into_iter().collect();
        rows.sort_by_key(|a| std::cmp::Reverse(a.txn_id.0));
        Ok(rows)
    }

    async fn read(&self, key: &MetaKey) -> Result<Option<Bytes>> {
        self.store
            .get(key.as_slice(), ReadOptions::default())
            .await
            .map_err(store_error)
    }

    async fn apply(&self, ops: Vec<MetaOp>) -> Result<BatchOutcome> {
        self.store.write_batch(ops).await.map_err(store_error)
    }

    async fn read_txn(&self, txn: TxnId) -> Result<Option<(TxnRecord, Bytes)>> {
        self.read(&txn_key(txn))
            .await?
            .map(|raw| Ok((decode_txn_record(&raw)?, raw)))
            .transpose()
    }

    async fn abort_handle(
        &self,
        handle: TxnHandle,
        reason: AbortReason,
        ext: Option<Bytes>,
    ) -> Result<()> {
        let txn = handle.txn();
        let raw = handle.prepare_bytes().clone();
        let mut record = decode_txn_record(&raw)?;
        if let Some(ext) = ext {
            record.ext = ext.to_vec();
        }
        match self
            .abort_record(record, raw, &reason.message, (self.clock)())
            .await
        {
            Ok(outcome) => abort_outcome(outcome),
            Err(error) if error.kind() == &ErrorKind::InvalidArgument => {
                // The size check runs before the PREPARE expectation, so an
                // already-ABORTED record never reaches the conflict arm.
                self.oversize_abort(txn, error).await
            }
            Err(error) => Err(error),
        }
    }

    async fn oversize_abort(&self, txn: TxnId, error: Error) -> Result<()> {
        match self.read_txn(txn).await? {
            Some((record, _)) if record.state == TxnState::Aborted => Ok(()),
            Some((record, _)) if record.state == TxnState::Visible => {
                Err(Error::conflict("transaction is already VISIBLE"))
            }
            None => Err(Error::internal("transaction record missing during abort")),
            // PREPARED is included. An oversized abort_with_ext returns
            // InvalidArgument. A normal abort returns Conflict, because its
            // expectation is still the PREPARE bytes.
            Some(_) => Err(error),
        }
    }

    async fn abort_record(
        &self,
        mut record: TxnRecord,
        raw: Bytes,
        reason: &str,
        finish_ms: u64,
    ) -> Result<BatchOutcome> {
        record.state = TxnState::Aborted;
        // Bound the encoded payload, including JSON escaping but excluding quotes.
        record.reason = if reason.len() <= MAX_ENCODED_REASON_BYTES
            && serde_json::to_vec(reason)
                .is_ok_and(|json| json.len() <= MAX_ENCODED_REASON_BYTES + 2)
        {
            reason.to_owned()
        } else {
            LONG_ABORT_REASON.to_owned()
        };
        record.finish_ms = finish_ms;
        let ops = terminal_ops(&record, raw, None)?;
        // TooLarge is an argument error, same as begin. A batch that does not
        // fit is not applied, so a still-PREPARE record stays PREPARE.
        self.store.write_batch(ops).await.map_err(begin_error)
    }

    async fn abort_running(&self, reason: &str, now_ms: u64, timed_out_only: bool) -> Result<u64> {
        let range = KeyRange::prefix(RUN_PREFIX);
        let mut cursor = None;
        let mut count = 0;
        loop {
            let page = self
                .store
                .list(range.clone(), PAGE_SIZE, cursor, ReadOptions::default())
                .await
                .map_err(store_error)?;
            for (key, _) in page.pairs {
                let txn = indexed_txn(&key, RUN_PREFIX)?;
                if let Some((record, raw)) = self.read_txn(txn).await?
                    && record.state == TxnState::Prepare
                    && (!timed_out_only || record.deadline_ms < now_ms)
                    && applied(self.abort_record(record, raw, reason, now_ms).await?)
                {
                    count += 1;
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(count);
            }
        }
    }

    async fn abort_expired_prepared(&self, now_ms: u64) -> Result<u64> {
        // v1 has no separate prepared_deadline. Treat deadline_ms as the cap
        // for a PREPARED record until 2PC supplies its own deadline and index.
        let range = KeyRange::prefix(TXN_PREFIX);
        let mut cursor = None;
        let mut count = 0;
        loop {
            let page = self
                .store
                .list(range.clone(), PAGE_SIZE, cursor, ReadOptions::default())
                .await
                .map_err(store_error)?;
            for (_, raw) in page.pairs {
                let record = decode_txn_record(&raw)?;
                if record.state == TxnState::Prepared
                    && record.deadline_ms < now_ms
                    && applied(self.abort_record(record, raw, "timeout", now_ms).await?)
                {
                    count += 1;
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(count);
            }
        }
    }

    async fn remove_expired(&self, key: MetaKey, txn: TxnId) -> Result<bool> {
        for _ in 0..MAX_ATTEMPTS {
            let txn_key = txn_key(txn);
            let Some((record, raw)) = self.read_txn(txn).await? else {
                // Another reaper may already have removed this transaction.
                return Ok(false);
            };
            if !matches!(record.state, TxnState::Visible | TxnState::Aborted)
                || key != exp_key(expiration(&record), txn)
            {
                return Ok(false);
            }
            let mut ops = vec![
                MetaOp::Expect {
                    key: txn_key.clone(),
                    expected: Some(raw),
                },
                MetaOp::Delete { key: txn_key },
                MetaOp::Delete { key: key.clone() },
            ];
            if !record.label.is_empty() {
                let key = label_key(record.db_id, &record.label);
                if let Some(raw) = self.read(&key).await?
                    && decode_label_record(&raw)?.txn_id == txn
                {
                    ops.push(MetaOp::Expect {
                        key: key.clone(),
                        expected: Some(raw),
                    });
                    ops.push(MetaOp::Delete { key });
                }
            }
            if applied(self.apply(ops).await?) {
                return Ok(true);
            }
        }
        // A later sweep can retry a contended entry.
        Ok(false)
    }
}

#[async_trait]
impl<S: MetaStore + ?Sized> TxnManager for MetaTxnManager<S> {
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle> {
        req.validate()?;
        let txn = TxnId(
            self.store
                .next_id(IdSequence::Txn, 1)
                .await
                .map_err(store_error)?
                .start,
        );
        let mut record = TxnRecord::new(
            txn,
            req.db,
            req.tables,
            req.label.as_deref().unwrap_or_default(),
            req.kind,
            TxnState::Prepare,
            self.owner,
        );
        record.start_ms = (self.clock)();
        let timeout = match req.kind {
            TxnKind::Compaction | TxnKind::ManifestMerge | TxnKind::RowCompaction => {
                self.txn_timeout
            }
            _ => req.timeout.min(self.txn_timeout),
        };
        record.deadline_ms = record.start_ms.saturating_add(millis(timeout));
        record.ext = req.ext.to_vec();
        let prepare = Bytes::from(encode_txn_record(&record)?);
        let label = req
            .label
            .as_ref()
            .map(|label| {
                Ok::<_, Error>(MetaExpect {
                    key: label_key(req.db, label),
                    expected: Some(encode_label_record(&LabelRecord::new(txn))?.into()),
                })
            })
            .transpose()?;

        // A u64 timestamp can use all 20 decimal digits. Check the actual
        // encoded records and include the original PREPARE bytes in both batches.
        let limits = self.store.limits();
        record.finish_ms = u64::MAX;
        record.state = TxnState::Visible;
        let mut commit = terminal_ops(&record, prepare.clone(), label.clone())?;
        let head_key = table_head_key(TableId(0));
        let head_value = Bytes::from_static(&[0; TABLE_HEAD_VALUE_BUDGET]);
        commit.extend([
            MetaOp::Expect {
                key: head_key.clone(),
                expected: Some(head_value.clone()),
            },
            MetaOp::Put {
                key: head_key,
                value: head_value,
            },
        ]);
        limits.check_batch(&commit).map_err(begin_error)?;
        record.state = TxnState::Aborted;
        record.reason = "x".repeat(MAX_ENCODED_REASON_BYTES);
        limits
            .check_batch(&terminal_ops(&record, prepare.clone(), None)?)
            .map_err(begin_error)?;

        let handle = TxnHandle::new(txn, req.db, req.label, record.deadline_ms, prepare.clone())?;

        for _ in 0..MAX_ATTEMPTS {
            let mut ops = Vec::new();
            if let Some(MetaExpect { key, expected }) = &label {
                let name = handle.label().expect("labeled transaction");
                let raw = self.read(key).await?;
                ops.push(MetaOp::Expect {
                    key: key.clone(),
                    expected: raw.clone(),
                });
                if let Some(raw) = raw {
                    let old = decode_label_record(&raw)?.txn_id;
                    let Some((previous, previous_raw)) = self.read_txn(old).await? else {
                        // Expiry can remove the label and transaction between reads.
                        continue;
                    };
                    if previous.state != TxnState::Aborted {
                        return Err(Error::label_already_exists(
                            req.db,
                            name,
                            old,
                            previous.state,
                        ));
                    }
                    ops.push(MetaOp::Expect {
                        key: txn_key(old),
                        expected: Some(previous_raw),
                    });
                }
                ops.push(MetaOp::Put {
                    key: key.clone(),
                    value: expected.clone().expect("encoded label reservation"),
                });
            }
            ops.push(MetaOp::Put {
                key: txn_key(txn),
                value: prepare.clone(),
            });
            ops.push(MetaOp::Put {
                key: run_key(record.start_ms, txn),
                value: Bytes::new(),
            });
            // Reuse adds the previous ABORTED record and the label's original
            // bytes to the batch. Recheck the exact bytes on every CAS attempt.
            limits.check_batch(&ops).map_err(|error| {
                Error::invalid_argument(format!("begin batch exceeds store limits: {error}"))
            })?;
            if applied(self.store.write_batch(ops).await.map_err(begin_error)?) {
                return Ok(handle);
            }
        }
        Err(
            Error::conflict("transaction label reservation changed concurrently")
                .with_retryable(true),
        )
    }

    fn commit_extras(&self, handle: &TxnHandle) -> CommitExtras {
        let mut record = decode_txn_record(handle.prepare_bytes()).expect("valid PREPARE handle");
        record.state = TxnState::Visible;
        record.finish_ms = (self.clock)();
        let mut expects = Vec::new();
        if let Some(label) = handle.label() {
            let raw =
                encode_label_record(&LabelRecord::new(handle.txn())).expect("valid label record");
            expects.push(MetaExpect {
                key: label_key(handle.db(), label),
                expected: Some(raw.into()),
            });
        }
        expects.push(MetaExpect {
            key: txn_key(handle.txn()),
            expected: Some(handle.prepare_bytes().clone()),
        });
        CommitExtras {
            expects,
            writes: terminal_writes(&record)
                .expect("valid VISIBLE record")
                .into(),
        }
    }

    fn on_committed(&self, _handle: TxnHandle, _committed: &CommittedVersion) {
        // The commit batch already published the state. There is no local cache.
    }

    async fn abort(&self, handle: TxnHandle, reason: AbortReason) -> Result<()> {
        self.abort_handle(handle, reason, None).await
    }

    async fn abort_with_ext(
        &self,
        handle: TxnHandle,
        reason: AbortReason,
        ext: Bytes,
    ) -> Result<()> {
        // PREPARED (2PC, not implemented here): an oversized call returns
        // InvalidArgument. `abort` returns Conflict when the stored record is
        // no longer the PREPARE bytes.
        self.abort_handle(handle, reason, Some(ext)).await
    }

    async fn oldest_active_start(&self) -> Result<Option<SystemTime>> {
        let range = KeyRange::prefix(RUN_PREFIX);
        let mut cursor = None;
        loop {
            let page = self
                .store
                .list(range.clone(), 1, cursor, ReadOptions::default())
                .await
                .map_err(store_error)?;
            for (key, _) in page.pairs {
                let txn = indexed_txn(&key, RUN_PREFIX)?;
                if let Some((record, _)) = self.read_txn(txn).await?
                    && record.state == TxnState::Prepare
                {
                    return Ok(Some(UNIX_EPOCH + Duration::from_millis(record.start_ms)));
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(None);
            }
        }
    }

    async fn prepared_manifests(&self, _table: TableId) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn recover_on_startup(&self) -> Result<u64> {
        self.abort_running("server restarted", (self.clock)(), false)
            .await
    }

    async fn reap_expired(&self, now: SystemTime) -> Result<u64> {
        let now_ms = millis(
            now.duration_since(UNIX_EPOCH)
                .map_err(|_| Error::invalid_argument("reap time precedes the Unix epoch"))?,
        );
        let mut count = self.abort_running("timeout", now_ms, true).await?;
        count += self.abort_expired_prepared(now_ms).await?;
        let range = KeyRange::new(EXP_PREFIX, exp_key(now_ms, TxnId(0)).0);
        let mut cursor = None;
        loop {
            let page = self
                .store
                .list(range.clone(), PAGE_SIZE, cursor, ReadOptions::default())
                .await
                .map_err(store_error)?;
            for (key, _) in page.pairs {
                let txn = indexed_txn(&key, EXP_PREFIX)?;
                count += u64::from(self.remove_expired(key, txn).await?);
            }
            cursor = page.next;
            if cursor.is_none() {
                return Ok(count);
            }
        }
    }

    async fn get(&self, txn: TxnId) -> Result<Option<TxnInfo>> {
        Ok(self.read_txn(txn).await?.map(|(record, _)| record.into()))
    }

    async fn by_label(&self, db: DbId, label: &str) -> Result<Option<TxnInfo>> {
        let key = label_key(db, label);
        for _ in 0..MAX_ATTEMPTS {
            let Some(raw) = self.read(&key).await? else {
                return Ok(None);
            };
            let txn = decode_label_record(&raw)?.txn_id;
            let (_, values) = self
                .store
                .get_many(&[key.clone(), txn_key(txn)], ReadOptions::default())
                .await
                .map_err(store_error)?;
            if values[0].as_ref() == Some(&raw) {
                let record = values[1]
                    .as_ref()
                    .ok_or_else(|| Error::internal("label points to a missing transaction"))?;
                return Ok(Some(decode_txn_record(record)?.into()));
            }
        }
        Err(Error::conflict("transaction label changed during lookup").with_retryable(true))
    }

    fn classify_conflict(
        &self,
        handle: &TxnHandle,
        key: &MetaKey,
        actual: Option<&Bytes>,
    ) -> TxnConflict {
        if let Some(raw) = actual {
            if *key == txn_key(handle.txn()) {
                return match decode_txn_record(raw).map(|record| record.state) {
                    Ok(TxnState::Visible) => TxnConflict::AlreadyVisible,
                    Ok(TxnState::Aborted) => TxnConflict::Aborted,
                    _ => TxnConflict::Unclassified,
                };
            }
            if let Some(label) = handle.label()
                && *key == label_key(handle.db(), label)
                && decode_label_record(raw).is_ok_and(|record| record.txn_id != handle.txn())
            {
                return TxnConflict::LabelTaken;
            }
        }
        TxnConflict::Unclassified
    }
}

fn expiration(record: &TxnRecord) -> u64 {
    let keep = if record.label.is_empty() {
        UNLABELED_KEEP_MS
    } else {
        LABELED_KEEP_MS
    };
    record.finish_ms.saturating_add(keep)
}

fn terminal_writes(record: &TxnRecord) -> Result<[MetaWrite; 3]> {
    Ok([
        MetaWrite::Put {
            key: txn_key(record.txn_id),
            value: encode_txn_record(record)?.into(),
        },
        MetaWrite::Delete {
            key: run_key(record.start_ms, record.txn_id),
        },
        MetaWrite::Put {
            key: exp_key(expiration(record), record.txn_id),
            value: Bytes::new(),
        },
    ])
}

fn terminal_ops(
    record: &TxnRecord,
    prepare: Bytes,
    label: Option<MetaExpect>,
) -> Result<Vec<MetaOp>> {
    let mut ops = Vec::new();
    if let Some(MetaExpect { key, expected }) = label {
        ops.push(MetaOp::Expect { key, expected });
    }
    ops.push(MetaOp::Expect {
        key: txn_key(record.txn_id),
        expected: Some(prepare),
    });
    ops.extend(terminal_writes(record)?.into_iter().map(write_op));
    Ok(ops)
}

fn write_op(write: MetaWrite) -> MetaOp {
    match write {
        MetaWrite::Put { key, value } => MetaOp::Put { key, value },
        MetaWrite::Delete { key } => MetaOp::Delete { key },
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn applied(outcome: BatchOutcome) -> bool {
    matches!(outcome, BatchOutcome::Applied { .. })
}

fn abort_outcome(outcome: BatchOutcome) -> Result<()> {
    match outcome {
        BatchOutcome::Applied { .. } => Ok(()),
        BatchOutcome::Conflict {
            actual: Some(raw), ..
        } => match decode_txn_record(&raw)?.state {
            TxnState::Aborted => Ok(()),
            TxnState::Visible => Err(Error::conflict("transaction is already VISIBLE")),
            state => Err(Error::conflict(format!("transaction changed to {state}"))),
        },
        BatchOutcome::Conflict { actual: None, .. } => {
            Err(Error::internal("transaction record missing during abort"))
        }
    }
}

fn begin_error(error: MetaError) -> Error {
    match error {
        MetaError::TooLarge { .. } => Error::invalid_argument(error.to_string()),
        _ => store_error(error),
    }
}

fn store_error(error: MetaError) -> Error {
    match error {
        MetaError::Timeout | MetaError::Unavailable => Error::backend_transient(error.to_string()),
        _ => Error::internal(error.to_string()),
    }
}

#[cfg(all(test, feature = "mem-store"))]
mod tests;
