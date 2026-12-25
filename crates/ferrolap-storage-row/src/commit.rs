//! 行存 INSERT 族提交的唯一键复检提交器（S1-AB 评审 B1）。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_catalog::{
    CatalogStore, CommitExtras, KeysType, MetaCatalogStore, MetaStore, MetaTxnManager, Orientation,
    TableMeta, TxnKind, TxnManager, TxnOwner,
};
use ferrolap_common::{Result, TableId, Version};
use ferrolap_storage_api::{
    CheckedCommitter, CommitOutcome, Committer, FileChanges, PendingCommit, SnapshotDiff,
    TableHeadGauges, with_extra_commit_hooks,
};
use object_store::ObjectStore;

use crate::writer::InsertUniqueHooks;

/// 在既有提交器外包一层：行存表的 INSERT 族提交在每次 CAS 尝试读取表头后
/// 复检唯一键。
///
/// 判定条件：
/// - 表为 `orientation=row` 且键模型为 PRIMARY KEY / UNIQUE KEY（与
///   `MultiFormat` 把表交给行存的口径一致）；其余表直接交给内层提交器；
/// - 提交事务的种类属于 INSERT 族（SQL INSERT、Stream Load、FILES、COPY、
///   Routine Load）。UPSERT / UPDATE / DELETE、Compaction、Manifest 合并等
///   不复检，保留覆盖与墓碑语义；
/// - 待提交内容含存活主键（纯墓碑或空提交无需复检）。
///
/// 满足条件时把 [`InsertUniqueHooks`] 作为附加钩子挂到本次提交任务上，内层
/// 列存提交器在每次读取表头后调用它：基于该次读到的最新 Snapshot 合并
/// PkIndex，若待插入主键已存在且未墓碑化，则以 `AlreadyExists(UniqueKey)`
/// （协议层映射 1062 / 23000）拒绝提交。表头 CAS 冲突重试时同样复检。
/// 其余提交行为（表级提交锁、已发布对象检查、快照缓存、重试次数、
/// `changes_between`、表头 gauge）全部由内层提交器保持。
pub struct RowInsertUniqueCommitter {
    inner: Arc<dyn CheckedCommitter>,
    catalog: MetaCatalogStore<dyn MetaStore>,
    txns: MetaTxnManager<dyn MetaStore>,
    objects: Arc<dyn ObjectStore>,
    /// 可选的行存 serving 缓存，仅复用已解码的不可变 PkIndex 文件。
    cache: Option<Arc<crate::cache::RowServingCache>>,
}

impl RowInsertUniqueCommitter {
    /// 包装 `inner`；`meta` 与 `objects` 须与 `inner` 使用的存储一致。
    pub fn new(
        inner: Arc<dyn CheckedCommitter>,
        meta: Arc<dyn MetaStore>,
        objects: Arc<dyn ObjectStore>,
    ) -> Self {
        Self::with_optional_cache(inner, meta, objects, None)
    }

    /// 同 [`Self::new`]，唯一键复检时复用 `cache` 中已解码的 PkIndex 文件。
    ///
    /// 复检仍基于每次 CAS 尝试读到的最新表头所指向 Snapshot 引用的索引文件
    /// 集合；缓存按不可变文件路径命中，不改变复检结果。
    pub fn with_serving_cache(
        inner: Arc<dyn CheckedCommitter>,
        meta: Arc<dyn MetaStore>,
        objects: Arc<dyn ObjectStore>,
        cache: Arc<crate::cache::RowServingCache>,
    ) -> Self {
        Self::with_optional_cache(inner, meta, objects, Some(cache))
    }

    fn with_optional_cache(
        inner: Arc<dyn CheckedCommitter>,
        meta: Arc<dyn MetaStore>,
        objects: Arc<dyn ObjectStore>,
        cache: Option<Arc<crate::cache::RowServingCache>>,
    ) -> Self {
        Self {
            inner,
            catalog: MetaCatalogStore::new(Arc::clone(&meta)),
            // 只读取事务记录的种类，owner / 时钟 / 超时不参与。
            txns: MetaTxnManager::new(
                meta,
                TxnOwner {
                    node_id: 0,
                    incarnation: 0,
                },
                Arc::new(|| 0),
                Duration::ZERO,
            ),
            objects,
            cache,
        }
    }

    /// 若本次提交需要唯一键复检，返回对应钩子。
    async fn insert_hooks(
        &self,
        table: TableId,
        pending: &PendingCommit,
    ) -> Result<Option<Arc<InsertUniqueHooks>>> {
        let Some(meta) = self.catalog.get_table(table).await? else {
            return Ok(None);
        };
        if !is_row_table(&meta) {
            return Ok(None);
        }
        let Some(txn) = self.txns.get(pending.txn).await? else {
            return Ok(None);
        };
        if !is_insert_family(txn.kind) {
            return Ok(None);
        }
        InsertUniqueHooks::from_pending_cached(
            Arc::clone(&self.objects),
            meta,
            pending,
            self.cache.clone(),
        )
        .await
    }
}

/// 行存承载的表：`orientation=row` 且为 PRIMARY KEY / UNIQUE KEY。
fn is_row_table(table: &TableMeta) -> bool {
    table.orientation == Orientation::Row
        && matches!(
            table.keys_type,
            KeysType::PrimaryKeys | KeysType::UniqueKeys
        )
}

/// INSERT 族事务：不允许与已存在主键冲突。
fn is_insert_family(kind: TxnKind) -> bool {
    matches!(
        kind,
        TxnKind::Insert
            | TxnKind::StreamLoad
            | TxnKind::Files
            | TxnKind::Copy
            | TxnKind::RoutineLoad
    )
}

#[async_trait]
impl Committer for RowInsertUniqueCommitter {
    async fn commit(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
    ) -> Result<CommitOutcome> {
        match self.insert_hooks(table, &pending).await? {
            Some(hooks) => {
                with_extra_commit_hooks(hooks, self.inner.commit(table, pending, extras)).await
            }
            None => self.inner.commit(table, pending, extras).await,
        }
    }
}

#[async_trait]
impl CheckedCommitter for RowInsertUniqueCommitter {
    async fn commit_with_check(
        &self,
        table: TableId,
        pending: PendingCommit,
        extras: CommitExtras,
        check: &(dyn Fn() -> Result<()> + Send + Sync),
    ) -> Result<CommitOutcome> {
        match self.insert_hooks(table, &pending).await? {
            Some(hooks) => {
                with_extra_commit_hooks(
                    hooks,
                    self.inner.commit_with_check(table, pending, extras, check),
                )
                .await
            }
            None => {
                self.inner
                    .commit_with_check(table, pending, extras, check)
                    .await
            }
        }
    }

    fn attach_table_head_gauges(&self, gauges: Arc<TableHeadGauges>) {
        self.inner.attach_table_head_gauges(gauges);
    }
}

#[async_trait]
impl SnapshotDiff for RowInsertUniqueCommitter {
    async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges> {
        self.inner.changes_between(table, from, to).await
    }
}
