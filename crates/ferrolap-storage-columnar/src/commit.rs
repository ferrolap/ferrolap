//! Columnar committer: table lock, published-object checks, and snapshot cache fill.

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_catalog::MetaStore;
use ferrolap_common::{Error, Result, TableId, Version};
use ferrolap_storage_api::{
    AfterHeadRead, CheckedCommitter, CommitExtras, CommitHooks, CommitOutcome, Committer,
    FileChanges, MemCommitter, PendingCommit, SnapshotDiff, TableHead,
};
use object_store::ObjectStore;

use crate::handle::{FormatState, read_published_head, resolve_snapshot};
use crate::objects::LoadError;

/// Publishes columnar commits through the shared object-store Committer.
///
/// Holds the per-table submit lock around steps 3–5. Each CAS attempt loads
/// the current published Snapshot and its Manifests; missing or corrupt
/// objects mark the table unavailable and abort without moving the head.
/// After the metadata batch applies, the attempt's `ResolvedSnapshot` is
/// inserted into the format's snapshot cache (step 6).
pub struct ColumnarCommitter {
    inner: MemCommitter,
    state: Arc<FormatState>,
}

struct ColumnarHooks {
    state: Arc<FormatState>,
    store: Arc<dyn ObjectStore>,
}

enum PublishedStatus {
    Same,
    Moved,
    Unknown,
}

impl ColumnarHooks {
    async fn published_status(&self, table: TableId, head: &TableHead) -> PublishedStatus {
        let Some(meta) = self.state.meta() else {
            return PublishedStatus::Unknown;
        };
        match read_published_head(meta.as_ref(), table).await {
            Ok(published)
                if published.snapshot_path == head.snapshot_path
                    && published.version == head.version =>
            {
                PublishedStatus::Same
            }
            Ok(_) => PublishedStatus::Moved,
            Err(_) => PublishedStatus::Unknown,
        }
    }
}

impl ColumnarCommitter {
    pub(crate) fn new(
        meta: Arc<dyn MetaStore>,
        store: Arc<dyn ObjectStore>,
        state: Arc<FormatState>,
    ) -> Self {
        let hooks = Arc::new(ColumnarHooks {
            state: Arc::clone(&state),
            store: Arc::clone(&store),
        });
        let max_files = state.write_config().max_files_per_table;
        let inner = MemCommitter::new(meta, store)
            .with_hooks(hooks)
            .with_max_files(max_files);
        Self { inner, state }
    }
}

#[async_trait]
impl CommitHooks for ColumnarHooks {
    async fn after_head_read(&self, table: TableId, head: &TableHead) -> Result<AfterHeadRead> {
        if let Some(overlay) = self.state.overlay()
            && overlay.after_head_read(table, head).await? == AfterHeadRead::Retry
        {
            return Ok(AfterHeadRead::Retry);
        }
        self.state.clear_unavailable_if_moved(table, head);
        if let Some(reason) = self.state.unavailable(table, head) {
            return Err(Error::internal(reason));
        }
        match resolve_snapshot(self.store.as_ref(), table, head).await {
            Ok(_) => Ok(AfterHeadRead::Proceed),
            Err(LoadError::Recovery { error, .. }) => {
                match self.published_status(table, head).await {
                    PublishedStatus::Same => {
                        self.state.mark_unavailable(table, head, error.to_string());
                        Err(error)
                    }
                    PublishedStatus::Moved => {
                        // Re-read the new published head; do not load the old
                        // Snapshot again (it may already be gone).
                        Ok(AfterHeadRead::Retry)
                    }
                    PublishedStatus::Unknown => Err(Error::internal(format!(
                        "could not re-read table head after snapshot load failure for table {}",
                        table.0
                    ))),
                }
            }
            Err(LoadError::Other(error)) => Err(error),
        }
    }

    async fn after_snapshot_put(&self) -> Result<()> {
        self.state.faults.after_snapshot_put().await
    }

    async fn before_meta_batch(&self) -> Result<()> {
        self.state.faults.before_meta_batch().await?;
        if let Some(overlay) = self.state.overlay() {
            overlay.before_meta_batch().await?;
        }
        Ok(())
    }

    async fn after_meta_batch(&self) -> Result<()> {
        self.state.faults.after_meta_batch().await
    }

    async fn on_head_conflict(&self, retries: u32) -> Result<()> {
        self.state.faults.on_head_conflict(retries).await
    }

    async fn before_publish(&self) -> Result<()> {
        self.state.faults.before_publish().await
    }

    async fn publish_resolved(&self, table: TableId, head: &TableHead) -> Result<()> {
        if let Ok(resolved) = resolve_snapshot(self.store.as_ref(), table, head).await {
            self.state.cache.insert(table, resolved);
        }
        Ok(())
    }
}

#[async_trait]
impl Committer for ColumnarCommitter {
    async fn commit(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        let lock = self.state.locks.get(table);
        let _guard = lock.lock().await;
        let txn = pending.txn;
        let outcome = self.inner.commit(table, pending, extras).await;
        // The PendingCommit is consumed: its segments are published or left
        // to GC, so they no longer count toward the in-write file check.
        self.state.release_txn(table, txn);
        outcome
    }
}

#[async_trait]
impl CheckedCommitter for ColumnarCommitter {
    /// 与 [`Committer::commit`] 相同（持表级提交锁、提交后填快照缓存），
    /// 只是发布点改为经 `check` 判定；用于引擎的 INSERT 发布闸门。
    async fn commit_with_check(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
        check: &(dyn Fn() -> Result<()> + Send + Sync),
    ) -> Result<CommitOutcome> {
        let lock = self.state.locks.get(table);
        let _guard = lock.lock().await;
        let txn = pending.txn;
        let outcome = self
            .inner
            .commit_checked(table, pending, extras, check)
            .await;
        self.state.release_txn(table, txn);
        outcome
    }
}

#[async_trait]
impl SnapshotDiff for ColumnarCommitter {
    async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges> {
        self.inner.changes_between(table, from, to).await
    }
}
