//! MemEngine 行存 INSERT 族提交的唯一键复检（S1-L1 评审阻塞 2）。
//!
//! 嵌入式引擎（Engine::open）的 MemEngine 每次写入基于绑定时的表头生成索引，
//! 并以 CommitOp::Append 提交；Append 在表头前进后仍可提交。并发的 INSERT 族
//! 写入因此可能都通过写入时的检查并都提交成功。这里在每次读取表头后，基于该次
//! 读到的最新 Snapshot 合并 MemPkIndex，若本次写入的键已存在且未墓碑化，则以
//! AlreadyExists(UniqueKey)（协议层映射 1062 / 23000）拒绝提交。

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ferrolap_catalog::{
    CatalogStore, CommitExtras, KeysType, MetaCatalogStore, MetaStore, MetaTxnManager, Orientation,
    TableMeta, TxnKind, TxnManager, TxnOwner,
};
use ferrolap_common::{AlreadyExistsTarget, Error, Result, TableId, Version};

use object_store::ObjectStore;

use crate::mem::ipc_reader;
use crate::mem_commit::{get_object, read_manifest, read_snapshot};
use crate::mem_lookup::encode_keys;
use crate::{
    AfterHeadRead, CheckedCommitter, CommitHooks, CommitOp, CommitOutcome, Committer, FileChanges,
    ManifestKind, PendingCommit, SegmentFormatId, SnapshotDiff, TableHead, TableHeadGauges,
    with_extra_commit_hooks,
};

/// 包在嵌入式引擎的提交器外：MemEngine 行表的 INSERT 族提交在每次读取表头后
/// 复检唯一键。其余提交直接交给内层提交器。
pub struct MemInsertUniqueCommitter {
    inner: Arc<dyn CheckedCommitter>,
    catalog: MetaCatalogStore<dyn MetaStore>,
    txns: MetaTxnManager<dyn MetaStore>,
    objects: Arc<dyn ObjectStore>,
}

impl MemInsertUniqueCommitter {
    /// 包装 inner；meta 与 objects 须与 inner 使用的存储一致。
    pub fn new(
        inner: Arc<dyn CheckedCommitter>,
        meta: Arc<dyn MetaStore>,
        objects: Arc<dyn ObjectStore>,
    ) -> Self {
        Self {
            inner,
            catalog: MetaCatalogStore::new(Arc::clone(&meta)),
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
        }
    }

    async fn insert_hooks(
        &self,
        table: TableId,
        pending: &PendingCommit,
    ) -> Result<Option<Arc<MemInsertUniqueHooks>>> {
        let Some(meta) = self.catalog.get_table(table).await? else {
            return Ok(None);
        };
        if meta.orientation != Orientation::Row
            || !matches!(meta.keys_type, KeysType::PrimaryKeys | KeysType::UniqueKeys)
            || meta.primary_key.is_empty()
        {
            return Ok(None);
        }
        let Some(txn) = self.txns.get(pending.txn).await? else {
            return Ok(None);
        };
        if !matches!(
            txn.kind,
            TxnKind::Insert
                | TxnKind::StreamLoad
                | TxnKind::Files
                | TxnKind::Copy
                | TxnKind::RoutineLoad
        ) {
            return Ok(None);
        }
        MemInsertUniqueHooks::from_pending(Arc::clone(&self.objects), meta, pending).await
    }
}

struct MemInsertUniqueHooks {
    store: Arc<dyn ObjectStore>,
    keys: BTreeSet<String>,
}

impl MemInsertUniqueHooks {
    /// 从待提交的 MemEngine RowSegment（每段一行）提取本次写入的键。
    /// 待提交内容不含 MemEngine 行段时返回 None。
    async fn from_pending(
        store: Arc<dyn ObjectStore>,
        table: TableMeta,
        pending: &PendingCommit,
    ) -> Result<Option<Arc<Self>>> {
        let manifests = match &pending.op {
            CommitOp::Append { manifests } => manifests.as_slice(),
            CommitOp::Replace { add, .. } => add.as_slice(),
            CommitOp::Truncate => return Ok(None),
        };
        let pk_indices = table
            .primary_key
            .iter()
            .map(|id| {
                table
                    .columns
                    .iter()
                    .position(|column| column.id == *id)
                    .ok_or_else(|| Error::internal(format!("unknown primary key column {}", id.0)))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut keys = BTreeSet::new();
        let mut saw_mem_rows = false;
        for reference in manifests
            .iter()
            .filter(|reference| reference.kind == ManifestKind::RowSegment)
        {
            let manifest = read_manifest(store.as_ref(), table.id, reference).await?;
            for file in &manifest.files {
                if file.format != SegmentFormatId::MemIpc {
                    continue;
                }
                saw_mem_rows = true;
                let mut reader = ipc_reader(get_object(store.as_ref(), &file.path).await?)?;
                while let Some(batch) = reader.next().transpose().map_err(|err| {
                    Error::internal(format!("decode MemEngine row segment {}: {err}", file.path))
                })? {
                    let projected = batch.project(&pk_indices).map_err(|err| {
                        Error::internal(format!("project MemEngine primary key: {err}"))
                    })?;
                    keys.extend(encode_keys(&projected)?);
                }
            }
        }
        if !saw_mem_rows || keys.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self { store, keys })))
    }
}

#[async_trait]
impl CommitHooks for MemInsertUniqueHooks {
    async fn after_head_read(&self, table: TableId, head: &TableHead) -> Result<AfterHeadRead> {
        let snapshot = read_snapshot(
            self.store.as_ref(),
            table,
            head.version,
            &head.snapshot_path,
        )
        .await?;
        let mut manifests = Vec::with_capacity(snapshot.manifests.len());
        for reference in &snapshot.manifests {
            manifests.push(read_manifest(self.store.as_ref(), table, reference).await?);
        }
        // 只看 MemEngine 索引；其他格式的表不在这里复检。
        if manifests
            .iter()
            .filter(|manifest| manifest.kind == ManifestKind::PkIndex)
            .flat_map(|manifest| &manifest.files)
            .any(|file| file.format != SegmentFormatId::MemPkIndex)
        {
            return Ok(AfterHeadRead::Proceed);
        }
        let index = crate::mem_lookup::load_index(self.store.as_ref(), manifests.iter()).await?;
        for key in &self.keys {
            if matches!(index.get(key), Some(Some(_))) {
                return Err(Error::already_exists(
                    AlreadyExistsTarget::UniqueKey,
                    "Duplicate entry for key",
                ));
            }
        }
        Ok(AfterHeadRead::Proceed)
    }
}

#[async_trait]
impl Committer for MemInsertUniqueCommitter {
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
impl CheckedCommitter for MemInsertUniqueCommitter {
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
impl SnapshotDiff for MemInsertUniqueCommitter {
    async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges> {
        self.inner.changes_between(table, from, to).await
    }
}
