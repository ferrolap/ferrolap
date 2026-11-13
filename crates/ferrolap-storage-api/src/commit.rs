use std::time::{Duration, Instant};

use async_trait::async_trait;

use ferrolap_catalog::CommitExtras;
use ferrolap_common::{Error, Result, TableId, TxnId};

use crate::{DataFileEntry, ManifestRef, Version};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WriteStats {
    pub rows: u64,
    pub bytes: u64,
    pub files: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PendingCommit {
    pub txn: TxnId,
    pub base_version: Version,
    pub expected_schema_version: u32,
    pub expected_data_epoch: u64,
    pub op: CommitOp,
    pub stats: WriteStats,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CommitOp {
    Append {
        manifests: Vec<ManifestRef>,
    },
    Replace {
        remove: Vec<String>,
        add: Vec<ManifestRef>,
    },
    Truncate,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed(CommitResult),
    PreconditionFailed {
        key: ferrolap_catalog::MetaKey,
        actual: Option<bytes::Bytes>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitResult {
    pub version: Version,
    pub snapshot_path: String,
    pub base_version: Version,
    pub retries: u32,
    pub lock_wait: Duration,
    pub commit_time: Duration,
    pub stats: WriteStats,
}

#[derive(Clone, Debug)]
pub struct WriteOptions {
    pub expected_schema_version: u32,
    pub source: WriteSource,
    pub memory_quota: Option<u64>,
    pub deadline: Option<Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteSource {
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
}

#[async_trait]
pub trait Committer: Send + Sync {
    async fn commit(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome>;
}

/// Scaffold committer. It has no `TxnManager` parameter.
#[derive(Debug, Default)]
pub struct RejectingCommitter;

#[async_trait]
impl Committer for RejectingCommitter {
    async fn commit(
        &self,
        _table: TableId,
        _pending: PendingCommit,
        _extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        Err(Error::unsupported(
            "Committer is not implemented in the phase-0 scaffold",
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileChanges {
    pub added: Vec<DataFileEntry>,
    pub removed: Vec<DataFileEntry>,
    pub truncated: bool,
}

#[async_trait]
pub trait SnapshotDiff: Send + Sync {
    async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges>;
}
