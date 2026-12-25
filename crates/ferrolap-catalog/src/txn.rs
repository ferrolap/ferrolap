use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::{DbId, Error, Result, TableId, TxnId, Version};

use crate::{MetaExpect, MetaKey, MetaWrite, TxnOwner, TxnState, record::TxnRecord};

/// Extra metadata writes committed in the same `MetaStore::write_batch` as the
/// table head. `Committer` does not interpret labels or transaction state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitExtras {
    /// Preconditions checked before the commit writes.
    pub expects: Vec<MetaExpect>,
    /// Writes applied atomically with the table head.
    pub writes: Vec<MetaWrite>,
}

/// Version published by a successful commit. Owned by the catalog so
/// `TxnManager` does not depend on the storage crate.
///
/// `ferrolap-storage-api` implements `From<&CommitResult>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedVersion {
    /// Table whose head was updated.
    pub table: TableId,
    /// Published snapshot version.
    pub version: Version,
    /// Object path of the published snapshot.
    pub snapshot_path: String,
}

/// Handle constructed only by [`TxnManager::begin`] and read-only once created.
///
/// `#[non_exhaustive]` lets future versions add fields without a breaking change.
///
/// A label is reserved at begin. Commit must use
/// `Expect(x/lbl/{db}/{label} == txn)` and must never expect an absent label.
///
/// ```rust,compile_fail
/// use ferrolap_catalog::TxnHandle;
/// use ferrolap_common::{DbId, TxnId};
///
/// let _handle = TxnHandle {
///     txn: TxnId(1),
///     db: DbId(1),
///     label: None,
///     deadline_ms: 1_000,
///     prepare_bytes: Default::default(),
/// };
/// ```
///
/// The constructor is crate-private.
///
/// ```rust,compile_fail,E0624
/// use ferrolap_catalog::TxnHandle;
/// use ferrolap_common::{DbId, TxnId};
///
/// let _handle = TxnHandle::new(TxnId(1), DbId(1), None, 1_000, Default::default());
/// ```
///
/// ```rust
/// use ferrolap_catalog::{BeginTxn, TxnHandle, TxnManager};
/// use ferrolap_common::{DbId, Result, TxnId};
///
/// async fn begin_and_read_ids(
///     manager: &dyn TxnManager,
///     request: BeginTxn,
/// ) -> Result<(DbId, TxnId)> {
///     let handle: TxnHandle = manager.begin(request).await?;
///     Ok((handle.db(), handle.txn()))
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TxnHandle {
    txn: TxnId,
    db: DbId,
    label: Option<String>,
    deadline_ms: u64,
    prepare_bytes: Bytes,
}

impl TxnHandle {
    /// Builds a handle for a transaction registered by `begin`.
    pub(crate) fn new(
        txn: TxnId,
        db: DbId,
        label: Option<String>,
        deadline_ms: u64,
        prepare_bytes: Bytes,
    ) -> Result<Self> {
        validate_label(label.as_deref())?;
        Ok(Self {
            txn,
            db,
            label,
            deadline_ms,
            prepare_bytes,
        })
    }

    /// Identifier allocated at begin.
    pub fn txn(&self) -> TxnId {
        self.txn
    }

    /// Database that owns the transaction and its label namespace.
    pub fn db(&self) -> DbId {
        self.db
    }

    /// Reserved label, or `None` for an unlabeled transaction.
    pub fn label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    /// Transaction deadline in Unix milliseconds.
    pub fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }

    /// Original encoded PREPARE record used by the commit precondition.
    pub fn prepare_bytes(&self) -> &Bytes {
        &self.prepare_bytes
    }
}

/// Operation that starts a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnKind {
    /// SQL INSERT.
    Insert,
    /// HTTP Stream Load.
    StreamLoad,
    /// Ingestion through the FILES table function.
    Files,
    /// File ingestion through COPY.
    Copy,
    /// Continuous ingestion through Routine Load.
    RoutineLoad,
    /// Data compaction.
    Compaction,
    /// Manifest consolidation.
    ManifestMerge,
    /// Write that inserts or updates rows by key.
    Upsert,
    /// Row deletion.
    Delete,
    /// Row-store compaction.
    RowCompaction,
    /// Other internal operation.
    Internal,
}

impl TxnKind {
    /// Returns the canonical lowercase string name for this transaction kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::StreamLoad => "stream_load",
            Self::Files => "files",
            Self::Copy => "copy",
            Self::RoutineLoad => "routine_load",
            Self::Compaction => "compaction",
            Self::ManifestMerge => "manifest_merge",
            Self::Upsert => "upsert",
            Self::Delete => "delete",
            Self::RowCompaction => "row_compaction",
            Self::Internal => "internal",
        }
    }
}

/// Request to begin a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BeginTxn {
    /// Database that owns the transaction.
    pub db: DbId,
    /// Tables involved in the transaction.
    pub tables: Vec<TableId>,
    /// Kind of operation that opens the transaction.
    pub kind: TxnKind,
    /// Optional nonempty label. Ingestion can supply a generated label.
    pub label: Option<String>,
    /// Requested timeout, subject to the limits for the transaction kind.
    pub timeout: Duration,
    /// Ingestion-defined bytes exposed in [`TxnInfo::ext`] without catalog interpretation.
    pub ext: Bytes,
}

impl BeginTxn {
    /// Rejects an empty label with an invalid-argument error.
    pub fn validate(&self) -> Result<()> {
        validate_label(self.label.as_deref())
    }
}

fn validate_label(label: Option<&str>) -> Result<()> {
    if label == Some("") {
        return Err(Error::invalid_argument(
            "transaction label must not be empty",
        ));
    }
    Ok(())
}

/// Diagnostic supplied when aborting a transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortReason {
    /// Human-readable explanation of the abort.
    pub message: String,
}

/// Transaction information returned by a [`TxnManager`] lookup.
///
/// The transaction wire record is internal to the catalog.
///
/// ```compile_fail
/// use ferrolap_catalog::TxnRecord;
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnInfo {
    /// Transaction ID.
    pub txn_id: TxnId,
    /// Database that owns the transaction.
    pub db_id: DbId,
    /// Tables involved in the transaction.
    pub tables: Vec<TableId>,
    /// Reserved label, if any.
    pub label: Option<String>,
    /// Kind of operation that opened the transaction.
    pub kind: TxnKind,
    /// Current transaction state.
    pub state: TxnState,
    /// Node and process incarnation that own the transaction.
    pub owner: TxnOwner,
    /// Start time in Unix milliseconds.
    pub start_ms: u64,
    /// Deadline in Unix milliseconds.
    pub deadline_ms: u64,
    /// Finish time in Unix milliseconds, if the transaction has finished.
    pub finish_ms: Option<u64>,
    /// Table versions published by the transaction. Empty in M1.
    pub committed: Vec<(TableId, Version)>,
    /// Abort reason, if supplied.
    pub reason: Option<String>,
    /// Opaque ingestion-defined bytes.
    pub ext: Vec<u8>,
}

impl From<TxnRecord> for TxnInfo {
    fn from(record: TxnRecord) -> Self {
        Self {
            txn_id: record.txn_id,
            db_id: record.db_id,
            tables: record.tables,
            label: (!record.label.is_empty()).then_some(record.label),
            kind: record.kind,
            state: record.state,
            owner: record.owner,
            start_ms: record.start_ms,
            deadline_ms: record.deadline_ms,
            finish_ms: (record.finish_ms != 0).then_some(record.finish_ms),
            committed: record.committed,
            reason: (!record.reason.is_empty()).then_some(record.reason),
            ext: record.ext,
        }
    }
}

/// Interpretation of a failed transaction or label precondition at commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnConflict {
    /// The transaction is already VISIBLE, so the replay counts as success.
    AlreadyVisible,
    /// The transaction is already ABORTED.
    Aborted,
    /// Another transaction has reused the label.
    ///
    /// This variant carries no transaction state. Callers identify it from
    /// [`TxnManager::classify_conflict`] alone and do not read the job to fill
    /// `ExistingJobStatus`.
    LabelTaken,
    /// The cause could not be determined.
    Unclassified,
}

/// Manages transaction state, label reservations, and transaction inputs to GC.
///
/// P2 freezes the signatures of [`Self::begin`], [`Self::commit_extras`],
/// [`Self::on_committed`], [`Self::abort`], [`Self::oldest_active_start`],
/// [`Self::prepared_manifests`], [`Self::recover_on_startup`],
/// [`Self::reap_expired`], [`Self::get`], [`Self::by_label`], and
/// [`Self::classify_conflict`], with [`Self::prepare`] excluded from the freeze.
/// [`Self::commit_extras_with_ext`] and [`Self::abort_with_ext`] are additive
/// and do not change those signatures.
#[async_trait]
pub trait TxnManager: Send + Sync {
    /// Allocates a transaction ID and registers its PREPARE record and
    /// `x/run/` index entry in one batch. The batch also reserves a supplied
    /// label under `x/lbl/{db}/{label}` if it is absent or points to an ABORTED
    /// transaction. Reuse checks the original bytes of both records.
    /// An occupied label returns `AlreadyExists(Label { db, label, existing_txn, existing_state })`.
    /// An empty label returns `InvalidArgument`. [`crate::MetaTxnManager`] also
    /// returns it when the begin, commit, or abort batch exceeds the store
    /// limits. As a review precaution, the commit preflight reserves two
    /// operations for a single table-head Expect and Put, including both keys
    /// and 256 bytes per value for compact v1 JSON. When reusing an ABORTED
    /// label, the begin preflight counts both previous records' original bytes.
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle>;

    /// Returns conditions and writes for the Committer's table-head batch.
    /// The extras must contain all of the following.
    ///
    /// - For a labeled transaction, `Expect(x/lbl/{db}/{label} == txn)`
    ///   using the reservation made at begin. An absence check is invalid.
    /// - `Expect(x/txn/{id} == PREPARE)` using the handle's original bytes.
    /// - A put of the VISIBLE transaction record, a delete of its `x/run/`
    ///   entry, and a put of its `x/exp/` entry.
    fn commit_extras(&self, handle: &TxnHandle) -> CommitExtras;

    /// Returns [`Self::commit_extras`] with the VISIBLE record's `ext` replaced.
    ///
    /// `ext` has the same meaning as [`BeginTxn::ext`]: raw ingestion bytes,
    /// not base64. The catalog encodes them in the transaction record (standard
    /// padded base64). The whole value is replaced; fields are not merged.
    /// [`Self::commit_extras`] is unchanged and keeps the bytes stored at begin.
    /// The result is still one commit batch for `Committer::commit`.
    ///
    /// Returns [`ferrolap_common::ErrorKind::Internal`] when `commit_extras` did
    /// not emit a put of this transaction. That is an implementation fault, not
    /// a bad caller argument. The supplied `ext` is never dropped.
    fn commit_extras_with_ext(&self, handle: &TxnHandle, ext: Bytes) -> Result<CommitExtras> {
        replace_committed_ext(self.commit_extras(handle), handle.txn(), &ext)
    }

    /// Receives the final [`CommittedVersion`] after the commit batch succeeds.
    /// [`crate::MetaTxnManager`] has no local cache to update in M1.
    fn on_committed(&self, handle: TxnHandle, committed: &CommittedVersion);

    /// Changes PREPARE to ABORTED with the given reason, conditional on the
    /// record still being PREPARE. VISIBLE transactions remain unchanged.
    /// [`crate::MetaTxnManager`] substitutes a short fallback when the JSON-encoded
    /// reason exceeds 16 bytes excluding the surrounding quotes.
    async fn abort(&self, handle: TxnHandle, reason: AbortReason) -> Result<()>;

    /// Aborts like [`Self::abort`] and stores `ext` on that same ABORTED record.
    ///
    /// `ext` replaces the begin-time bytes entirely. See
    /// [`Self::commit_extras_with_ext`] for the encoding. A transaction that is
    /// already ABORTED stays unchanged, matching [`Self::abort`], even when the
    /// replacement would exceed the metadata batch limits. If the transaction
    /// is still PREPARE and the abort batch is too large, [`crate::MetaTxnManager`]
    /// returns `InvalidArgument` and leaves the record PREPARE.
    ///
    /// PREPARED (phase-1 two-phase commit, not implemented here) differs.
    /// An oversized [`Self::abort_with_ext`] returns `InvalidArgument`, because
    /// the size check fails before the PREPARE expectation is evaluated.
    /// A normal [`Self::abort`] of that same record returns `Conflict`: the
    /// stored bytes are no longer the PREPARE value the expectation requires.
    ///
    /// The default implementation returns `Unsupported`. [`crate::MetaTxnManager`]
    /// writes the state and `ext` in one batch.
    async fn abort_with_ext(
        &self,
        handle: TxnHandle,
        reason: AbortReason,
        ext: Bytes,
    ) -> Result<()> {
        let _ = (handle, reason, ext);
        Err(Error::unsupported(
            "TxnManager::abort_with_ext is not implemented",
        ))
    }

    /// Returns the earliest `start_ms` among PREPARE transactions for GC, or
    /// `None` if there are none. Only PREPARE contributes to this result.
    async fn oldest_active_start(&self) -> Result<Option<SystemTime>>;

    /// Returns manifests referenced by PREPARED transactions on this table
    /// for inclusion in the GC reachable set. Always empty in phase 0.
    async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>>;

    /// Aborts PREPARE transactions with reason `server restarted` and retains
    /// unexpired PREPARED transactions. Expired PREPARED transactions are
    /// rolled back by [`Self::reap_expired`] during or after recovery.
    async fn recover_on_startup(&self) -> Result<u64>;

    /// Aborts PREPARE and PREPARED transactions past their respective
    /// deadlines with reason `timeout`, and removes expired terminal records.
    async fn reap_expired(&self, now: SystemTime) -> Result<u64>;

    /// Returns the [`TxnInfo`] view for a transaction ID, or `None` if absent.
    /// The default implementation returns `Unsupported`.
    async fn get(&self, _txn: TxnId) -> Result<Option<TxnInfo>> {
        Err(Error::unsupported(
            "TxnManager::get is not implemented in the phase-0 scaffold",
        ))
    }

    /// Returns the [`TxnInfo`] view for the transaction currently referenced by a
    /// database label, or `None` if absent. Used by SHOW LOAD and retry decisions.
    /// The default implementation returns `Unsupported`.
    async fn by_label(&self, _db: DbId, _label: &str) -> Result<Option<TxnInfo>> {
        Err(Error::unsupported(
            "TxnManager::by_label is not implemented in the phase-0 scaffold",
        ))
    }

    /// Interprets a commit `PreconditionFailed` on a transaction or label key
    /// using the observed value. A label value that names another transaction
    /// is [`TxnConflict::LabelTaken`], which has no state. Classification does
    /// not read the job. Defaults to [`TxnConflict::Unclassified`].
    fn classify_conflict(
        &self,
        _h: &TxnHandle,
        _key: &MetaKey,
        _actual: Option<&Bytes>,
    ) -> TxnConflict {
        TxnConflict::Unclassified
    }

    /// Placeholder for phase-1 two-phase commit, outside the P2 signature freeze.
    ///
    /// In phase 1, the signature will change to accept pending commit contents
    /// (including Manifest references) as specified in Storage r3.14 §5.8.
    /// Following that section, `prepare` will compute `prepared_deadline` and
    /// write it to the PREPARED record. Callers must not rely on the current
    /// signature.
    ///
    /// The default implementation returns `Unsupported`.
    async fn prepare(&self, handle: &TxnHandle) -> Result<()> {
        let _ = handle;
        Err(Error::unsupported(
            "two_phase_commit is not implemented in phase 0",
        ))
    }
}

/// Replaces `ext` on the VISIBLE transaction put inside one [`CommitExtras`].
fn replace_committed_ext(mut extras: CommitExtras, txn: TxnId, ext: &[u8]) -> Result<CommitExtras> {
    let key = crate::txn_keys::txn_key(txn);
    for write in &mut extras.writes {
        if let MetaWrite::Put {
            key: put_key,
            value,
        } = write
            && *put_key == key
        {
            let mut record = crate::record::decode_txn_record(value)
                .expect("commit extras put a transaction record");
            record.ext = ext.to_vec();
            *value = crate::record::encode_txn_record(&record)
                .expect("replaced transaction ext encodes")
                .into();
            return Ok(extras);
        }
    }
    Err(Error::internal(
        "commit_extras_with_ext: commit extras have no transaction put; refusing to drop ext",
    ))
}

/// Phase-0 scaffold manager with unsupported transaction lifecycle operations.
#[derive(Debug, Default)]
pub struct StubTxnManager;

#[async_trait]
impl TxnManager for StubTxnManager {
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle> {
        req.validate()?;
        Err(Error::unsupported(
            "TxnManager::begin is not implemented in the phase-0 scaffold",
        ))
    }

    fn commit_extras(&self, _handle: &TxnHandle) -> CommitExtras {
        CommitExtras::default()
    }

    fn on_committed(&self, _handle: TxnHandle, _committed: &CommittedVersion) {}

    async fn abort(&self, _handle: TxnHandle, _reason: AbortReason) -> Result<()> {
        Err(Error::unsupported(
            "TxnManager::abort is not implemented in the phase-0 scaffold",
        ))
    }

    async fn oldest_active_start(&self) -> Result<Option<SystemTime>> {
        Err(Error::unsupported(
            "TxnManager::oldest_active_start is not implemented in the phase-0 scaffold",
        ))
    }

    async fn prepared_manifests(&self, _table: TableId) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn recover_on_startup(&self) -> Result<u64> {
        Err(Error::unsupported(
            "TxnManager::recover_on_startup is not implemented in the phase-0 scaffold",
        ))
    }

    async fn reap_expired(&self, _now: SystemTime) -> Result<u64> {
        Err(Error::unsupported(
            "TxnManager::reap_expired is not implemented in the phase-0 scaffold",
        ))
    }
}

#[cfg(test)]
mod tests {
    use ferrolap_common::ErrorKind;

    use super::*;

    #[test]
    fn txn_info_from_record_maps_wire_sentinels() {
        let cases = [
            (
                TxnKind::Insert,
                TxnState::Prepare,
                None,
                None,
                None,
                &[][..],
            ),
            (
                TxnKind::StreamLoad,
                TxnState::Prepared,
                Some("load"),
                None,
                None,
                &[],
            ),
            (
                TxnKind::Files,
                TxnState::Aborted,
                None,
                Some("timeout"),
                None,
                &[],
            ),
            (TxnKind::Copy, TxnState::Visible, None, None, Some(30), &[]),
            (
                TxnKind::RoutineLoad,
                TxnState::Prepare,
                None,
                None,
                None,
                &[0, 255],
            ),
            (
                TxnKind::Compaction,
                TxnState::Visible,
                Some("雪"),
                None,
                Some(30),
                &[42],
            ),
            (
                TxnKind::ManifestMerge,
                TxnState::Visible,
                None,
                None,
                Some(30),
                &[],
            ),
            (
                TxnKind::Upsert,
                TxnState::Visible,
                None,
                None,
                Some(30),
                &[],
            ),
            (
                TxnKind::Delete,
                TxnState::Aborted,
                Some("delete"),
                Some("cancelled"),
                Some(30),
                &[1],
            ),
            (
                TxnKind::RowCompaction,
                TxnState::Visible,
                None,
                None,
                Some(30),
                &[],
            ),
            (TxnKind::Internal, TxnState::Prepare, None, None, None, &[]),
        ];
        let owner = TxnOwner {
            node_id: 4,
            incarnation: 8,
        };
        for (kind, state, label, reason, finish_ms, ext) in cases {
            let mut record = TxnRecord::new(
                TxnId(1),
                DbId(2),
                vec![TableId(3), TableId(4)],
                label.unwrap_or_default(),
                kind,
                state,
                owner,
            );
            record.start_ms = 10;
            record.deadline_ms = 40;
            record.finish_ms = finish_ms.unwrap_or_default();
            record.reason = reason.unwrap_or_default().to_owned();
            record.ext = ext.to_vec();
            if state == TxnState::Visible {
                record.committed = vec![(TableId(3), Version(5)), (TableId(4), Version(6))];
            }

            let expected = TxnInfo {
                txn_id: TxnId(1),
                db_id: DbId(2),
                tables: vec![TableId(3), TableId(4)],
                label: label.map(str::to_owned),
                kind,
                state,
                owner,
                start_ms: 10,
                deadline_ms: 40,
                finish_ms,
                committed: record.committed.clone(),
                reason: reason.map(str::to_owned),
                ext: ext.to_vec(),
            };
            assert_eq!(TxnInfo::from(record), expected);
        }
    }

    #[tokio::test]
    async fn begin_validates_label_before_returning_unsupported() {
        let manager = StubTxnManager;
        let mut req = BeginTxn {
            db: DbId(1),
            tables: vec![TableId(1)],
            kind: TxnKind::Insert,
            label: Some(String::new()),
            timeout: Duration::from_secs(1),
            ext: Bytes::new(),
        };
        let err = req.validate().unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert_eq!(manager.begin(req.clone()).await.unwrap_err(), err);

        for label in [Some("x".to_owned()), None] {
            req.label = label;
            req.validate().unwrap();
            let err = manager.begin(req.clone()).await.unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
        }
    }

    #[tokio::test]
    async fn prepare_is_unsupported_and_prepared_manifests_are_empty() {
        let manager = StubTxnManager;
        let handle = TxnHandle::new(TxnId(1), DbId(1), None, 1_000, Bytes::new()).unwrap();
        let err = manager.prepare(&handle).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("two_phase_commit"));
        assert!(
            manager
                .prepared_manifests(TableId(1))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn txn_handle_accessors_return_constructor_values() {
        let prepare_bytes = Bytes::from_static(b"prepare record");
        let handle = TxnHandle::new(
            TxnId(1),
            DbId(2),
            Some("load".to_owned()),
            1_000,
            prepare_bytes.clone(),
        )
        .unwrap();

        assert_eq!(handle.txn(), TxnId(1));
        assert_eq!(handle.db(), DbId(2));
        assert_eq!(handle.label(), Some("load"));
        assert_eq!(handle.deadline_ms(), 1_000);
        assert_eq!(handle.prepare_bytes(), &prepare_bytes);
    }

    #[test]
    fn txn_handle_constructor_rejects_empty_label() {
        let error = TxnHandle::new(TxnId(1), DbId(2), Some(String::new()), 1_000, Bytes::new())
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
    }

    #[tokio::test]
    async fn stub_transaction_lookup_and_conflict_defaults() {
        let manager = StubTxnManager;
        let handle = TxnHandle::new(TxnId(1), DbId(2), None, 1_000, Bytes::new()).unwrap();
        assert_eq!(handle.label(), None);
        let get_error = manager.get(handle.txn()).await.unwrap_err();
        assert_eq!(get_error.kind(), &ErrorKind::Unsupported);
        assert!(get_error.message().contains("phase-0 scaffold"));
        let label_error = manager.by_label(handle.db(), "load").await.unwrap_err();
        assert_eq!(label_error.kind(), &ErrorKind::Unsupported);
        assert!(label_error.message().contains("phase-0 scaffold"));
        assert_eq!(
            manager.classify_conflict(&handle, &MetaKey(Bytes::from_static(b"x/txn/1")), None),
            TxnConflict::Unclassified,
        );
    }

    #[tokio::test]
    async fn txn_manager_implementation_can_omit_default_methods() {
        struct MinimalManager;

        #[async_trait]
        impl TxnManager for MinimalManager {
            async fn begin(&self, req: BeginTxn) -> Result<TxnHandle> {
                StubTxnManager.begin(req).await
            }

            fn commit_extras(&self, handle: &TxnHandle) -> CommitExtras {
                StubTxnManager.commit_extras(handle)
            }

            fn on_committed(&self, handle: TxnHandle, committed: &CommittedVersion) {
                StubTxnManager.on_committed(handle, committed);
            }

            async fn abort(&self, handle: TxnHandle, reason: AbortReason) -> Result<()> {
                StubTxnManager.abort(handle, reason).await
            }

            async fn oldest_active_start(&self) -> Result<Option<SystemTime>> {
                StubTxnManager.oldest_active_start().await
            }

            async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>> {
                StubTxnManager.prepared_manifests(table).await
            }

            async fn recover_on_startup(&self) -> Result<u64> {
                StubTxnManager.recover_on_startup().await
            }

            async fn reap_expired(&self, now: SystemTime) -> Result<u64> {
                StubTxnManager.reap_expired(now).await
            }
        }

        let manager: &dyn TxnManager = &MinimalManager;
        let err = manager.get(TxnId(1)).await.unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        let handle = TxnHandle::new(TxnId(1), DbId(1), None, 1_000, Bytes::new()).unwrap();
        let err = manager
            .commit_extras_with_ext(&handle, Bytes::from_static(b"{}"))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Internal);
        assert!(err.message().contains("refusing to drop ext"));
        assert!(!err.retryable());
        let err = manager
            .abort_with_ext(
                handle,
                AbortReason {
                    message: "x".into(),
                },
                Bytes::from_static(b"{}"),
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("abort_with_ext"));
    }
}
