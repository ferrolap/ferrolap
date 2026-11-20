use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::{DbId, Error, Result, TableId, TxnId, Version};

use crate::{MetaExpect, MetaWrite};

/// Extra metadata writes committed in the same `MetaStore::write_batch` as the
/// table head. `Committer` does not interpret labels or transaction state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommitExtras {
    pub expects: Vec<MetaExpect>,
    pub writes: Vec<MetaWrite>,
}

/// Version published by a successful commit. Owned by the catalog so
/// `TxnManager` does not depend on the storage crate.
///
/// `ferrolap-storage-api` implements `From<&CommitResult>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommittedVersion {
    pub table: TableId,
    pub version: Version,
    pub snapshot_path: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxnHandle {
    pub txn: TxnId,
    pub prepare_bytes: Bytes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnKind {
    Insert,
    StreamLoad,
    Files,
    Copy,
    RoutineLoad,
    Compaction,
    ManifestMerge,
    Upsert,
    Delete,
    RowCompaction,
    Internal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BeginTxn {
    pub db: DbId,
    pub tables: Vec<TableId>,
    pub kind: TxnKind,
    pub label: Option<String>,
    pub timeout: Duration,
}

impl BeginTxn {
    pub fn validate(&self) -> Result<()> {
        if self.label.as_deref() == Some("") {
            return Err(Error::invalid_argument(
                "transaction label must not be empty",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortReason {
    pub message: String,
}

#[async_trait]
pub trait TxnManager: Send + Sync {
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle>;

    fn commit_extras(&self, handle: &TxnHandle) -> CommitExtras;

    fn on_committed(&self, handle: TxnHandle, committed: &CommittedVersion);

    async fn abort(&self, handle: TxnHandle, reason: AbortReason) -> Result<()>;

    async fn oldest_active_start(&self) -> Result<Option<SystemTime>>;

    /// Phase 0 has no `PREPARED` transactions, so this is empty once implemented.
    async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>>;

    async fn recover_on_startup(&self) -> Result<u64>;

    async fn reap_expired(&self, now: SystemTime) -> Result<u64>;

    /// Two-phase commit is phase 1. The default is an explicit error.
    async fn prepare(&self, handle: &TxnHandle) -> Result<()> {
        let _ = handle;
        Err(Error::unsupported(
            "two_phase_commit is not implemented in phase 0",
        ))
    }
}

/// Scaffold manager. It does not persist transactions and does not report success.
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

    #[tokio::test]
    async fn begin_validates_label_before_returning_unsupported() {
        let manager = StubTxnManager;
        let mut req = BeginTxn {
            db: DbId(1),
            tables: vec![TableId(1)],
            kind: TxnKind::Insert,
            label: Some(String::new()),
            timeout: Duration::from_secs(1),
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
        let handle = TxnHandle {
            txn: TxnId(1),
            prepare_bytes: Bytes::new(),
        };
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
}
