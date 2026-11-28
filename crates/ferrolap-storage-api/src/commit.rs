use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use ferrolap_catalog::CommitExtras;
use ferrolap_common::{Error, Result, TableId, TxnId};

use crate::{DataFileEntry, ManifestRef, TableHeadGauges, Version};

/// Statistics for a write operation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WriteStats {
    /// Number of rows written.
    pub rows: u64,
    /// Number of bytes written.
    pub bytes: u64,
    /// Number of files written.
    pub files: u32,
}

/// Prepared data change awaiting publication by the committer.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PendingCommit {
    /// Transaction that prepared the change.
    pub txn: TxnId,
    /// Snapshot version on which the change was prepared.
    pub base_version: Version,
    /// Schema version expected by the writer.
    pub expected_schema_version: u32,
    /// Data epoch expected by the writer.
    pub expected_data_epoch: u64,
    /// Change to the table's manifest set.
    pub op: CommitOp,
    /// Statistics reported by the writer.
    pub stats: WriteStats,
}

/// Operation to publish in a new snapshot.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CommitOp {
    /// Add manifests to the current snapshot.
    Append {
        /// Manifest references to append.
        manifests: Vec<ManifestRef>,
    },
    /// Remove and add manifests in one change.
    Replace {
        /// Object paths of manifests to remove.
        remove: Vec<String>,
        /// Manifest references to add.
        add: Vec<ManifestRef>,
    },
    /// Clear the table and advance its data epoch.
    Truncate,
}

/// Result of attempting to publish a commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    /// The new snapshot was published.
    Committed(CommitResult),
    /// A required metadata precondition failed.
    PreconditionFailed {
        /// Key for the failed precondition.
        key: ferrolap_catalog::MetaKey,
        /// Observed bytes, or absence when `None`.
        actual: Option<bytes::Bytes>,
    },
}

/// Details of a published commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitResult {
    /// Table updated by the commit.
    pub table: TableId,
    /// Version of the published snapshot.
    pub version: Version,
    /// Object path of the published snapshot.
    pub snapshot_path: String,
    /// Base snapshot version reported by the commit.
    pub base_version: Version,
    /// Number of retries before success.
    pub retries: u32,
    /// Time spent waiting for commit locks.
    pub lock_wait: Duration,
    /// Time reported for the commit.
    pub commit_time: Duration,
    /// Statistics for the committed write.
    pub stats: WriteStats,
}

impl From<&CommitResult> for ferrolap_catalog::CommittedVersion {
    fn from(result: &CommitResult) -> Self {
        Self {
            table: result.table,
            version: result.version,
            snapshot_path: result.snapshot_path.clone(),
        }
    }
}

/// Execution constraints and source information for a table writer.
#[derive(Clone, Debug)]
pub struct WriteOptions {
    /// Schema version the writer expects.
    pub expected_schema_version: u32,
    /// Operation initiating the write.
    pub source: WriteSource,
    /// Optional memory budget in bytes.
    pub memory_quota: Option<u64>,
    /// Optional deadline for the write.
    pub deadline: Option<Instant>,
}

/// Operation that supplies data to a table writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteSource {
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
}

/// Publishes a prepared change and its metadata extras as one batch.
///
/// After the step 3 table-head `get` in storage design §5.5, use
/// [`table_head_expect_from_get`](crate::table_head_expect_from_get) to build the
/// `Expect` from the original bytes returned by the read. Re-encoding the head
/// can change the bytes used for comparison.
#[async_trait]
pub trait Committer: Send + Sync {
    /// Publish the prepared change for the table together with its metadata extras.
    async fn commit(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome>;
}

/// 带发布前检查的提交器：引擎的 INSERT 发布闸门经由它提交（M4 Q7）。
///
/// `check` 在每次 CAS 尝试的发布点执行，返回错误则本次不发布。memory
/// 元数据存储在持有元数据锁、前置条件通过之后执行它；其他存储在提交批次
/// 前一刻执行，调用方必须把一次通过的检查视为最终结论（见
/// `ferrolap-session` 的 INSERT 发布闸门）。`check` 不得访问元数据存储。
/// 同时要求 [`SnapshotDiff`]，引擎据此提供 `changes_between`。
#[async_trait]
pub trait CheckedCommitter: Committer + SnapshotDiff {
    /// 提交 `pending` 及其元数据附加写；发布前调用 `check`。
    async fn commit_with_check(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
        check: &(dyn Fn() -> Result<()> + Send + Sync),
    ) -> Result<CommitOutcome>;

    /// 把当前表头运维 gauge 接到本提交器，供提交发布时维护。
    ///
    /// 默认空操作。`MemCommitter` 与列存提交器在成功发布后写入
    /// `num_files` / `num_manifests`，不在刮取时加载 Snapshot。
    fn attach_table_head_gauges(&self, _gauges: Arc<TableHeadGauges>) {}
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

/// File changes between two snapshot versions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileChanges {
    /// Data files added across the range.
    pub added: Vec<DataFileEntry>,
    /// Data files removed across the range.
    pub removed: Vec<DataFileEntry>,
    /// Whether the range includes a truncate.
    pub truncated: bool,
}

/// Computes file changes across snapshot versions.
#[async_trait]
pub trait SnapshotDiff: Send + Sync {
    /// Return changes after `from` through `to` for the specified table.
    async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges>;
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use ferrolap_catalog::CommittedVersion;
    use ferrolap_common::TableId;

    use super::*;

    #[test]
    fn commit_result_converts_to_committed_version() {
        let result = CommitResult {
            table: TableId(4),
            version: Version(9),
            snapshot_path: "snapshot/9.json".to_owned(),
            base_version: Version(8),
            retries: 1,
            lock_wait: Duration::from_millis(1),
            commit_time: Duration::from_millis(2),
            stats: WriteStats::default(),
        };
        let committed = CommittedVersion::from(&result);
        assert_eq!(committed.table, TableId(4));
        assert_eq!(committed.version, Version(9));
        assert_eq!(committed.snapshot_path, "snapshot/9.json");
    }
}
