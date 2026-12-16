//! Columnar committer: table lock, published-object checks, and snapshot cache fill.

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_catalog::MetaStore;
use ferrolap_common::{Error, Result, TableId, TxnId, Version};
use ferrolap_storage_api::{
    AfterHeadRead, CheckedCommitter, CommitExtras, CommitHooks, CommitOp, CommitOutcome, Committer,
    FileChanges, MemCommitter, PendingCommit, SnapshotDiff, TableHead, TableHeadGauges,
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

/// 提交尝试结束（返回或 future 被丢弃）时释放该事务的写入预算。
///
/// `PendingCommit` 已被消费：其中的段要么已发布，要么留给 GC，不再计入写入中
/// 的文件数预检。只有追加 / 替换段的提交才持有预算；TRUNCATE 不写段，其
/// `TxnId` 来自查询编号，可能与同表并发 INSERT 的事务编号相同，所以不释放，
/// 以免误删后者的预算条目。
struct TxnRelease<'a> {
    state: &'a FormatState,
    table: TableId,
    txn: Option<TxnId>,
}

impl<'a> TxnRelease<'a> {
    fn new(state: &'a FormatState, table: TableId, pending: &PendingCommit) -> Self {
        let txn = match pending.op {
            CommitOp::Truncate => None,
            CommitOp::Append { .. } | CommitOp::Replace { .. } => Some(pending.txn),
        };
        Self { state, table, txn }
    }
}

impl Drop for TxnRelease<'_> {
    fn drop(&mut self) {
        if let Some(txn) = self.txn {
            self.state.release_txn(self.table, txn);
        }
    }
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
        let max_files = state.write_options().max_files_per_table;
        let inner = MemCommitter::new(meta, store)
            .with_hooks(hooks)
            .with_max_files(max_files);
        Self { inner, state }
    }

    /// 设置表头 CAS 冲突重试次数（`storage.commit_max_retries`，存储设计
    /// §5.5）：不含首次尝试，总尝试次数为 `max_retries + 1`；默认 10。
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.inner = self.inner.with_max_retries(max_retries);
        self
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
        // 服务端为行存 INSERT 族提交附加的钩子（唯一键复检）在列存检查通过后执行。
        if let Some(extra) = ferrolap_storage_api::extra_commit_hooks()
            && extra.after_head_read(table, head).await? == AfterHeadRead::Retry
        {
            return Ok(AfterHeadRead::Retry);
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
        // 先装释放守卫再等锁：等锁或提交途中 future 被丢弃时同样释放。
        let _release = TxnRelease::new(&self.state, table, &pending);
        let lock = self.state.locks.get(table);
        let _guard = lock.lock().await;
        self.inner.commit(table, pending, extras).await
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
        let _release = TxnRelease::new(&self.state, table, &pending);
        let lock = self.state.locks.get(table);
        let _guard = lock.lock().await;
        self.inner
            .commit_checked(table, pending, extras, check)
            .await
    }

    fn attach_table_head_gauges(&self, gauges: Arc<TableHeadGauges>) {
        self.inner.attach_table_head_gauges(gauges);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handle::FormatState;
    use ferrolap_storage_api::WriteStats;

    fn pending(txn: u64, op: CommitOp) -> PendingCommit {
        PendingCommit {
            txn: TxnId(txn),
            base_version: Version(0),
            expected_schema_version: 0,
            expected_data_epoch: 0,
            op,
            stats: WriteStats::default(),
        }
    }

    /// TRUNCATE 的 `TxnId` 与并发 INSERT 的事务编号相同时，不能删掉后者的
    /// 预算；追加提交经 `commit` / `commit_with_check` 入口在等表锁时被丢弃
    /// 也会释放自己的预算。
    #[tokio::test]
    async fn txn_budget_is_released_only_by_its_own_append_commit() {
        use ferrolap_catalog::{CommitExtras, MemMetaStore};
        use object_store::memory::InMemory;

        let meta = Arc::new(MemMetaStore::new());
        let store = Arc::new(InMemory::new());
        let state = FormatState::new(Some(meta.clone()), 4);
        let committer = ColumnarCommitter::new(meta, store, Arc::clone(&state));
        let table = TableId(1);
        let budget = state.txn_shared(table, TxnId(7));
        let extras = CommitExtras {
            expects: Vec::new(),
            writes: Vec::new(),
        };

        let _ = committer
            .commit(table, pending(7, CommitOp::Truncate), extras.clone())
            .await;
        assert!(Arc::ptr_eq(&budget, &state.txn_shared(table, TxnId(7))));

        // 表锁被占用时，经提交入口进入的 future 被丢弃也要释放预算。
        let lock = state.locks.get(table);
        let held = lock.lock().await;
        let waiting = committer.commit(
            table,
            pending(
                7,
                CommitOp::Append {
                    manifests: Vec::new(),
                },
            ),
            extras.clone(),
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), waiting)
                .await
                .is_err()
        );
        drop(held);
        assert!(!Arc::ptr_eq(&budget, &state.txn_shared(table, TxnId(7))));

        let budget = state.txn_shared(table, TxnId(8));
        let held = lock.lock().await;
        let waiting = committer.commit_with_check(
            table,
            pending(
                8,
                CommitOp::Append {
                    manifests: Vec::new(),
                },
            ),
            extras,
            &|| Ok(()),
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), waiting)
                .await
                .is_err()
        );
        drop(held);
        assert!(!Arc::ptr_eq(&budget, &state.txn_shared(table, TxnId(8))));
    }
}
