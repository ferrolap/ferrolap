//! 后台 Manifest 合并任务（存储设计 §6.5 (b)、S5a）。

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use std::any::Any;

use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, MemMetaStore, MetaCatalogStore, MetaStore, MetaTxnManager,
    ReadOptions, TxnHandle, TxnKind, TxnManager, table_head_key,
};
use ferrolap_common::{Error, ErrorKind, Result, TableId, TxnId};
use ferrolap_storage_api::{
    CheckedCommitter, CommitOutcome, TableFormat, decode_table_head, select_manifests_to_merge,
};
use futures::FutureExt;
use object_store::ObjectStore;
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

use super::Engine;
use super::background::Background;
use super::cleanup::CleanupSender;

/// 提交成功后给合并循环的唤醒句柄。可在脱离请求 Future 的 publish 任务里使用。
#[derive(Clone)]
pub(crate) struct ManifestMergeWake {
    enabled: bool,
    dirty: Arc<Mutex<HashSet<TableId>>>,
    notify: Arc<Notify>,
}

impl ManifestMergeWake {
    pub(crate) fn schedule(&self, table: TableId) {
        if !self.enabled {
            return;
        }
        self.dirty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(table);
        self.notify.notify_one();
    }
}

/// 一轮或一次按表合并的计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ManifestMergeStats {
    /// 检查过的表数。
    pub tables_examined: u32,
    /// 成功提交的合并次数。
    pub merges_committed: u32,
    /// 因 Replace 输入已不在最新 Snapshot（或 data_epoch 变化）而放弃的次数。
    pub merges_abandoned: u32,
}

impl Engine {
    pub(crate) fn manifest_merge_wake(&self) -> ManifestMergeWake {
        ManifestMergeWake {
            enabled: self.compaction.manifest_merge,
            dirty: Arc::clone(&self.manifest_merge_dirty),
            notify: Arc::clone(&self.manifest_merge_notify),
        }
    }

    /// 提交成功后唤醒该表的 Manifest 合并检查（§6.1）。
    ///
    /// `manifest_merge = false` 时为空操作。不开启数据 Compaction。
    pub(crate) fn schedule_manifest_merge(&self, table: TableId) {
        if !self.compaction.manifest_merge {
            return;
        }
        self.manifest_merge_wake().schedule(table);
        self.spawn_manifest_merge_loop();
    }

    fn merge_cleanup(&self) -> Option<CleanupSender> {
        if (self.metadata.as_ref() as &dyn Any).is::<MemMetaStore>() {
            None
        } else {
            Some(self.cleanup.sender())
        }
    }

    pub(crate) fn spawn_manifest_merge_loop(&self) {
        if !self.compaction.manifest_merge {
            return;
        }
        if self
            .manifest_merge_started
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let objects = self.objects.clone();
        let metadata = self.metadata.clone();
        let format = Arc::clone(&self.format);
        let committer = Arc::clone(&self.committer);
        let transactions = Arc::clone(&self.transactions);
        let dirty = Arc::clone(&self.manifest_merge_dirty);
        let notify = Arc::clone(&self.manifest_merge_notify);
        let lock = Arc::clone(&self.manifest_merge_lock);
        let max_manifests = self.compaction.max_manifests;
        let txn_timeout = self.txn_timeout;
        let cleanup = self.merge_cleanup();
        drop(self.background.spawn(async move {
            loop {
                let has_work = !dirty
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty();
                if !has_work {
                    notify.notified().await;
                    continue;
                }
                // 取得执行锁后再领取脏表，避免收口返回后仍有预先取走的在途合并。
                let _guard = lock.lock().await;
                let tables: Vec<TableId> = {
                    let mut guard = dirty
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.drain().collect()
                };
                if tables.is_empty() {
                    continue;
                }
                let catalog = MetaCatalogStore::new(metadata.clone());
                for table in tables {
                    let env = MergeEnv {
                        metadata: metadata.clone(),
                        format: Arc::clone(&format),
                        objects: objects.clone(),
                        committer: Arc::clone(&committer),
                        transactions: Arc::clone(&transactions),
                        cleanup: cleanup.clone(),
                        background: None,
                        max_manifests,
                        txn_timeout,
                    };
                    // 失败不立即重试，避免单表持续出错时空转占住执行锁；
                    // 下一次成功提交或恢复入队会再次唤醒。
                    let _ = merge_table_until_within_limit(&catalog, &env, table, None).await;
                }
            }
            #[allow(unreachable_code)]
            Ok(())
        }));
    }

    /// 对当前所有可见表以及待处理队列中的表执行 Manifest 合并，直到各自
    /// Manifest 数不超过 `max_manifests`。
    ///
    /// `manifest_merge = false` 时直接返回零计数。与后台循环共用执行锁：返回时
    /// 本轮相关合并已结束，收口期间到达的新通知也会被处理，不会被清空丢弃。
    /// 线上路径在提交成功后经后台任务唤醒。
    pub async fn merge_due_manifests(&self) -> Result<ManifestMergeStats> {
        if !self.compaction.manifest_merge {
            return Ok(ManifestMergeStats::default());
        }
        self.spawn_manifest_merge_loop();
        let _guard = self.manifest_merge_lock.lock().await;
        let databases = self.catalog.list_databases().await?;
        let mut tables = HashSet::new();
        for database in databases {
            tables.extend(
                self.catalog
                    .list_tables(database.id)
                    .await?
                    .into_iter()
                    .map(|table| table.id),
            );
        }
        {
            let mut dirty = self
                .manifest_merge_dirty
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tables.extend(dirty.drain());
        }
        let mut returning = DirtyReturn::new(
            Arc::clone(&self.manifest_merge_dirty),
            Arc::clone(&self.manifest_merge_notify),
        );
        returning.hold(tables.iter().copied());
        let mut stats = ManifestMergeStats::default();
        loop {
            let mut remaining: Vec<TableId> = tables.into_iter().collect();
            while let Some(table) = remaining.pop() {
                returning.hold(remaining.iter().copied().chain(std::iter::once(table)));
                stats.tables_examined = stats.tables_examined.saturating_add(1);
                #[cfg(test)]
                let hook = self.after_manifest_merge_begin;
                #[cfg(not(test))]
                let hook: Option<fn(&Engine, TxnId)> = None;
                let env = MergeEnv {
                    metadata: self.metadata.clone(),
                    format: Arc::clone(&self.format),
                    objects: self.objects.clone(),
                    committer: Arc::clone(&self.committer),
                    transactions: Arc::clone(&self.transactions),
                    cleanup: self.merge_cleanup(),
                    background: Some(&self.background),
                    max_manifests: self.compaction.max_manifests,
                    txn_timeout: self.txn_timeout,
                };
                match merge_table_until_within_limit(
                    &self.catalog,
                    &env,
                    table,
                    hook.map(|hook| (self, hook)),
                )
                .await
                {
                    Ok(one) => {
                        returning.hold(remaining.iter().copied());
                        stats.merges_committed =
                            stats.merges_committed.saturating_add(one.merges_committed);
                        stats.merges_abandoned =
                            stats.merges_abandoned.saturating_add(one.merges_abandoned);
                    }
                    Err(error) => return Err(error),
                }
            }
            tables = {
                let mut dirty = self
                    .manifest_merge_dirty
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                dirty.drain().collect()
            };
            if tables.is_empty() {
                returning.disarm();
                break;
            }
            returning.hold(tables.iter().copied());
        }
        Ok(stats)
    }

    /// 启动恢复结束后启动合并循环，并把已有表送进检查队列。
    pub(crate) fn start_manifest_merge_after_recovery(&self) {
        if !self.compaction.manifest_merge {
            return;
        }
        self.spawn_manifest_merge_loop();
        let metadata = self.metadata.clone();
        let dirty = Arc::clone(&self.manifest_merge_dirty);
        let notify = Arc::clone(&self.manifest_merge_notify);
        drop(self.background.spawn(async move {
            let catalog = MetaCatalogStore::new(metadata);
            if let Ok(databases) = catalog.list_databases().await {
                let mut found = Vec::new();
                for database in databases {
                    if let Ok(tables) = catalog.list_tables(database.id).await {
                        found.extend(tables.into_iter().map(|table| table.id));
                    }
                }
                if !found.is_empty() {
                    dirty
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend(found);
                    notify.notify_one();
                }
            }
            Ok(())
        }));
    }
}

type MergeBeginHook<'a> = Option<(&'a Engine, fn(&Engine, TxnId))>;

/// 同步收口被取消时，把已取走但尚未处理完的表交还脏队列。
struct DirtyReturn {
    dirty: Arc<Mutex<HashSet<TableId>>>,
    notify: Arc<Notify>,
    held: HashSet<TableId>,
    disarmed: bool,
}

impl DirtyReturn {
    fn new(dirty: Arc<Mutex<HashSet<TableId>>>, notify: Arc<Notify>) -> Self {
        Self {
            dirty,
            notify,
            held: HashSet::new(),
            disarmed: false,
        }
    }

    fn hold(&mut self, tables: impl IntoIterator<Item = TableId>) {
        self.held = tables.into_iter().collect();
    }

    fn disarm(&mut self) {
        self.held.clear();
        self.disarmed = true;
    }
}

impl Drop for DirtyReturn {
    fn drop(&mut self) {
        if self.disarmed || self.held.is_empty() {
            return;
        }
        self.dirty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(self.held.drain());
        self.notify.notify_one();
    }
}

struct MergeEnv<'a> {
    metadata: Arc<dyn MetaStore>,
    format: Arc<dyn TableFormat>,
    objects: Arc<dyn ObjectStore>,
    committer: Arc<dyn CheckedCommitter>,
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    cleanup: Option<CleanupSender>,
    /// 同步收口经此把 `begin` 放到引擎后台执行，避免取消发生在登记已发出、守卫尚未建立的窗口。
    background: Option<&'a Background>,
    max_manifests: u32,
    txn_timeout: Duration,
}

/// 登记后尚未提交或 abort 的合并事务：调用方 Future 被取消时走与 INSERT 相同的清理路径。
struct MergeTxnGuard {
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    handle: Option<TxnHandle>,
    cleanup: Option<CleanupSender>,
}

impl MergeTxnGuard {
    fn new(
        transactions: Arc<MetaTxnManager<dyn MetaStore>>,
        handle: TxnHandle,
        cleanup: Option<CleanupSender>,
    ) -> Self {
        Self {
            transactions,
            handle: Some(handle),
            cleanup,
        }
    }

    fn txn(&self) -> TxnId {
        self.handle.as_ref().expect("open merge transaction").txn()
    }

    fn deadline_ms(&self) -> u64 {
        self.handle
            .as_ref()
            .expect("open merge transaction")
            .deadline_ms()
    }

    fn handle(&self) -> &TxnHandle {
        self.handle.as_ref().expect("open merge transaction")
    }

    fn take(&mut self) -> TxnHandle {
        self.handle.take().expect("open merge transaction")
    }
}

impl Drop for MergeTxnGuard {
    fn drop(&mut self) {
        let Some(handle) = self.handle.take() else {
            return;
        };
        let transactions = Arc::clone(&self.transactions);
        let abort = async move {
            let _ = transactions
                .abort(
                    handle,
                    AbortReason {
                        message: "manifest merge dropped".into(),
                    },
                )
                .await;
        };
        match &self.cleanup {
            None => {
                let _ = abort.now_or_never();
            }
            Some(cleanup) => cleanup.submit(async move {
                let _ = abort.await;
            }),
        }
    }
}

async fn begin_merge_txn(
    background: &Background,
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    cleanup: Option<CleanupSender>,
    request: BeginTxn,
) -> Result<MergeTxnGuard> {
    let (sender, receiver) = oneshot::channel();
    drop(background.spawn(async move {
        let result = transactions
            .begin(request)
            .await
            .map(|handle| MergeTxnGuard::new(transactions, handle, cleanup));
        let _ = sender.send(result);
        Ok(())
    }));
    receiver
        .await
        .map_err(|_| Error::internal("manifest merge begin task stopped"))?
}

fn unix_now_ms() -> u64 {
    let elapsed = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn merge_txn_timed_out(deadline_ms: u64) -> bool {
    unix_now_ms() >= deadline_ms
}

fn merge_txn_timeout_error() -> Error {
    Error::new(ErrorKind::Timeout, "manifest merge transaction timed out")
}

fn remaining_until_deadline(deadline_ms: u64) -> Duration {
    Duration::from_millis(deadline_ms.saturating_sub(unix_now_ms()))
}

async fn abort_merge_txn(
    transactions: &MetaTxnManager<dyn MetaStore>,
    handle: TxnHandle,
    message: String,
) {
    let _ = transactions.abort(handle, AbortReason { message }).await;
}

/// 同一张表在一次调用里因输入失效而重读的次数上限，避免持锁期间无限重试。
const MAX_INPUT_CONFLICT_REREADS: u32 = 8;

async fn merge_table_until_within_limit<'a, C>(
    catalog: &C,
    env: &MergeEnv<'a>,
    table: TableId,
    hook: MergeBeginHook<'a>,
) -> Result<ManifestMergeStats>
where
    C: CatalogStore,
{
    let MergeEnv {
        metadata,
        format,
        objects,
        committer,
        transactions,
        cleanup,
        background,
        max_manifests,
        txn_timeout,
    } = env;
    let max_manifests = *max_manifests;
    let txn_timeout = *txn_timeout;
    let mut stats = ManifestMergeStats::default();
    let mut input_conflicts: u32 = 0;
    loop {
        let Some(meta) = catalog.get_table(table).await? else {
            return Ok(stats);
        };
        let Some(raw) = metadata
            .get(table_head_key(table).as_slice(), ReadOptions::default())
            .await
            .map_err(|err| Error::internal(format!("read table head: {err}")))?
        else {
            return Ok(stats);
        };
        let head = decode_table_head(&raw)?;
        let handle = format.open(&meta, objects.clone())?;
        let resolved = handle.load_snapshot(&head).await?;
        let Some(selected) = select_manifests_to_merge(&resolved.snapshot.manifests, max_manifests)
        else {
            return Ok(stats);
        };
        let request = BeginTxn {
            db: meta.db_id,
            tables: vec![table],
            kind: TxnKind::ManifestMerge,
            label: None,
            timeout: txn_timeout,
            ext: Default::default(),
        };
        let mut txn = if let Some(background) = background {
            begin_merge_txn(
                background,
                Arc::clone(transactions),
                cleanup.clone(),
                request,
            )
            .await?
        } else {
            MergeTxnGuard::new(
                Arc::clone(transactions),
                transactions.begin(request).await?,
                cleanup.clone(),
            )
        };
        if let Some((engine, hook)) = hook {
            hook(engine, txn.txn());
        }
        let deadline_ms = txn.deadline_ms();
        if merge_txn_timed_out(deadline_ms) {
            let error = merge_txn_timeout_error();
            abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
            return Err(error);
        }
        let pending = match timeout(
            remaining_until_deadline(deadline_ms),
            handle.merge_manifests(txn.txn(), &head, &selected),
        )
        .await
        {
            Ok(Ok(pending)) => pending,
            Ok(Err(error)) => {
                abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Err(error);
            }
            Err(_elapsed) => {
                let error = merge_txn_timeout_error();
                abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Err(error);
            }
        };
        if merge_txn_timed_out(deadline_ms) {
            let error = merge_txn_timeout_error();
            abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
            return Err(error);
        }
        match committer
            .commit_with_check(
                table,
                pending,
                transactions.commit_extras(txn.handle()),
                &|| {
                    if merge_txn_timed_out(deadline_ms) {
                        return Err(merge_txn_timeout_error());
                    }
                    Ok(())
                },
            )
            .await
        {
            Ok(CommitOutcome::Committed(committed)) => {
                transactions.on_committed(txn.take(), &(&committed).into());
                stats.merges_committed = stats.merges_committed.saturating_add(1);
            }
            Ok(CommitOutcome::PreconditionFailed { .. }) => {
                abort_merge_txn(
                    transactions,
                    txn.take(),
                    "manifest merge precondition failed".into(),
                )
                .await;
                stats.merges_abandoned = stats.merges_abandoned.saturating_add(1);
                return Ok(stats);
            }
            Err(error) if error.kind() == &ErrorKind::Conflict && error.retryable() => {
                // 表头 CAS 重试耗尽：结束本表本轮，等待后续提交唤醒，避免持锁空转。
                abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Ok(stats);
            }
            Err(error) if error.kind() == &ErrorKind::Conflict => {
                abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
                stats.merges_abandoned = stats.merges_abandoned.saturating_add(1);
                input_conflicts = input_conflicts.saturating_add(1);
                if input_conflicts >= MAX_INPUT_CONFLICT_REREADS {
                    return Ok(stats);
                }
                // 可能是 TRUNCATE 或并发合并已改掉输入；再读一次最新快照后决定是否继续。
                continue;
            }
            Err(error) if error.kind() == &ErrorKind::Timeout => {
                abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Err(error);
            }
            Err(error) => {
                abort_merge_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Err(error);
            }
        }
    }
}
