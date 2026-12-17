//! 后台 size-tiered 数据 Compaction 与手动触发入口（存储设计 §6.5 (a)、M6）。

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, KeysType, MemMetaStore, MetaCatalogStore, MetaStore,
    MetaTxnManager, Orientation, ReadOptions, TableMeta, TxnHandle, TxnKind, TxnManager,
    table_head_key,
};
use ferrolap_common::{
    CompactionKind, CompactionStatus, DbId, Error, ErrorKind, OpsMetrics, Result, TableId, TxnId,
};
use ferrolap_storage_api::{
    CheckedCommitter, CommitOutcome, CompactionParams, DataFileEntry, TableFormat, WriteStats,
    columnar_data_files, decode_table_head, ensure_table_write, select_compaction_group,
    select_row_compaction_files,
};
use futures::FutureExt;
use object_store::ObjectStore;
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;

use super::Engine;
use super::background::Background;
use super::cleanup::CleanupSender;

/// 提交成功后给数据 Compaction 循环的唤醒句柄。
#[derive(Clone)]
pub(crate) struct DataCompactionWake {
    enabled: bool,
    dirty: Arc<Mutex<HashSet<TableId>>>,
    notify: Arc<Notify>,
}

impl DataCompactionWake {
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

/// INSERT 发布成功后同时唤醒 Manifest 合并与（若开启）数据 Compaction。
#[derive(Clone)]
pub(crate) struct PostCommitWake {
    pub(crate) manifest: super::manifest_merge::ManifestMergeWake,
    pub(crate) compaction: DataCompactionWake,
}

impl PostCommitWake {
    pub(crate) fn schedule(&self, table: TableId) {
        self.manifest.schedule(table);
        self.compaction.schedule(table);
    }
}

/// 一轮或一次按表 Compaction 的计数。
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactionStats {
    /// 检查过的表数。
    pub tables_examined: u32,
    /// 成功提交的合并次数。
    pub merges_committed: u32,
    /// 因 Replace 输入已不在最新 Snapshot（或 data_epoch 变化）而放弃的次数。
    pub merges_abandoned: u32,
}

/// 手动触发数据 Compaction 的立即结果，不等待合并结束。
///
/// 不受 `storage.compaction.enabled` 限制。`ADMIN COMPACT TABLE` 与该入口共用。
/// HTTP `POST /api/{db}/{table}/_compact` 由协议侧调用本入口，本模块不实现该路由。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataCompactionStart {
    /// 已登记维护事务并启动后台任务。
    Started {
        /// 本次登记的维护事务。
        txn_id: TxnId,
    },
    /// 该表已有 Compaction 在运行，未再启动。
    AlreadyRunning {
        /// 该表进行中的维护事务。
        txn_id: TxnId,
    },
    /// 当前 Snapshot 没有可合并的文件组，未登记事务。
    NotNeeded,
}

impl Engine {
    pub(crate) fn data_compaction_wake(&self) -> DataCompactionWake {
        DataCompactionWake {
            enabled: self.compaction.enabled,
            dirty: Arc::clone(&self.compaction_dirty),
            notify: Arc::clone(&self.compaction_notify),
        }
    }

    pub(crate) fn post_commit_wake(&self) -> PostCommitWake {
        PostCommitWake {
            manifest: self.manifest_merge_wake(),
            compaction: self.data_compaction_wake(),
        }
    }

    pub(crate) fn schedule_data_compaction(&self, table: TableId) {
        if !self.compaction.enabled {
            return;
        }
        self.data_compaction_wake().schedule(table);
        self.spawn_compaction_loop();
    }

    fn compaction_params(&self) -> Result<CompactionParams> {
        Ok(CompactionParams {
            target_file_size: self.compaction.target_file_size_bytes()?,
            tier_base_size: self.compaction.tier_base_size_bytes()?,
            tier_fanout: self.compaction.tier_fanout,
            min_merge_count: self.compaction.min_merge_count,
            max_merge_count: self.compaction.max_merge_count,
        })
    }

    fn compact_cleanup(&self) -> Option<CleanupSender> {
        if (self.metadata.as_ref() as &dyn Any).is::<MemMetaStore>() {
            None
        } else {
            Some(self.cleanup.sender())
        }
    }

    pub(crate) fn spawn_compaction_loop(&self) {
        if !self.compaction.enabled {
            return;
        }
        if self
            .compaction_started
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let objects = self.objects.clone();
        let metadata = self.metadata.clone();
        let format = Arc::clone(&self.format);
        let committer = Arc::clone(&self.committer);
        let transactions = Arc::clone(&self.transactions);
        let dirty = Arc::clone(&self.compaction_dirty);
        let notify = Arc::clone(&self.compaction_notify);
        let inflight = Arc::clone(&self.compaction_inflight);
        let params = match self.compaction_params() {
            Ok(params) => params,
            Err(_) => return,
        };
        let txn_timeout = self.txn_timeout;
        let cleanup = self.compact_cleanup();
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
                let tables: Vec<TableId> = {
                    let mut guard = dirty
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.drain().collect()
                };
                let tables_len = tables.len();
                let catalog = MetaCatalogStore::new(metadata.clone());
                let mut deferred = Vec::new();
                for table in tables {
                    if peek_inflight(&inflight, table).is_some() {
                        deferred.push(table);
                        continue;
                    }
                    let env = CompactEnv {
                        metadata: metadata.clone(),
                        format: Arc::clone(&format),
                        objects: objects.clone(),
                        committer: Arc::clone(&committer),
                        transactions: Arc::clone(&transactions),
                        cleanup: cleanup.clone(),
                        background: None,
                        params,
                        txn_timeout,
                        inflight: Arc::clone(&inflight),
                        notify: Arc::clone(&notify),
                        dirty: Some(Arc::clone(&dirty)),
                    };
                    let _ =
                        compact_table_until_idle(&catalog, &env, table, None, None, false).await;
                }
                if !deferred.is_empty() {
                    dirty
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend(deferred.iter().copied());
                }
                // 若本轮只碰到已在运行的表，等待占用释放或新的脏通知，避免空转。
                if !deferred.is_empty() && deferred.len() == tables_len {
                    let wait = notify.notified();
                    if deferred
                        .iter()
                        .all(|table| peek_inflight(&inflight, *table).is_some())
                    {
                        wait.await;
                    }
                }
            }
            #[allow(unreachable_code)]
            Ok(())
        }));
    }

    /// 对当前可见表以及脏队列中的表执行数据 Compaction，直到各自没有可合并组。
    ///
    /// `enabled = false` 时直接返回零计数。供测试同步收口；线上路径在提交成功后
    /// 经后台任务唤醒。
    pub async fn compact_due_tables(&self) -> Result<CompactionStats> {
        if !self.compaction.enabled {
            return Ok(CompactionStats::default());
        }
        self.spawn_compaction_loop();
        let params = self.compaction_params()?;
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
                .compaction_dirty
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tables.extend(dirty.drain());
        }
        let mut stats = CompactionStats::default();
        for table in tables {
            if peek_inflight(&self.compaction_inflight, table).is_some() {
                continue;
            }
            stats.tables_examined = stats.tables_examined.saturating_add(1);
            #[cfg(test)]
            let hook = self.after_compaction_begin;
            #[cfg(not(test))]
            let hook: Option<fn(TxnId)> = None;
            let env = CompactEnv {
                metadata: self.metadata.clone(),
                format: Arc::clone(&self.format),
                objects: self.objects.clone(),
                committer: Arc::clone(&self.committer),
                transactions: Arc::clone(&self.transactions),
                cleanup: self.compact_cleanup(),
                background: Some(&self.background),
                params,
                txn_timeout: self.txn_timeout,
                inflight: Arc::clone(&self.compaction_inflight),
                notify: Arc::clone(&self.compaction_notify),
                dirty: None,
            };
            let one =
                compact_table_until_idle(&self.catalog, &env, table, hook, None, false).await?;
            stats.merges_committed = stats.merges_committed.saturating_add(one.merges_committed);
            stats.merges_abandoned = stats.merges_abandoned.saturating_add(one.merges_abandoned);
        }
        Ok(stats)
    }

    /// 启动恢复结束后，若自动 Compaction 开启，则启动循环并把已有表送进检查队列。
    pub(crate) fn start_compaction_after_recovery(&self) {
        if !self.compaction.enabled {
            return;
        }
        self.spawn_compaction_loop();
        let metadata = self.metadata.clone();
        let dirty = Arc::clone(&self.compaction_dirty);
        let notify = Arc::clone(&self.compaction_notify);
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

    /// 手动触发一张表的数据 Compaction，不受 `storage.compaction.enabled` 限制。
    ///
    /// 与 `ADMIN COMPACT TABLE` 共用。马上返回，不等待合并结束。
    /// 同一表已有任务在运行时返回 [`DataCompactionStart::AlreadyRunning`]，
    /// 并带上该表进行中的维护事务编号。没有可合并文件时返回
    /// [`DataCompactionStart::NotNeeded`]，不登记事务。
    /// 表已删除或不支持的类型等错误通过 `Result::Err` 返回。
    ///
    /// 立即结果记入 `ferrolap_compaction_requests_total{kind="data"}`：
    /// `started`、`already_running`、`success`（没有可合并文件）、`fail`（错误）。
    /// 已启动的任务使 `ferrolap_compaction_in_flight{kind="data"}` 加 1，
    /// 结束时按任务结果再记 `success` 或 `fail`，并把 gauge 减 1。
    pub async fn start_data_compaction(&self, table: &TableMeta) -> Result<DataCompactionStart> {
        let result = self.start_data_compaction_inner(table).await;
        self.record_data_compaction_result(&result);
        result
    }

    async fn start_data_compaction_inner(&self, table: &TableMeta) -> Result<DataCompactionStart> {
        loop {
            if self.catalog.get_table(table.id).await?.is_none() {
                return Err(Error::new(
                    ErrorKind::TableNotFound,
                    format!("table '{}' not found", table.name),
                ));
            }
            ensure_table_write(table)?;
            if let Some(txn_id) = peek_inflight(&self.compaction_inflight, table.id) {
                return Ok(DataCompactionStart::AlreadyRunning { txn_id });
            }
            let params = self.compaction_params()?;
            let head_raw = self
                .metadata
                .get(table_head_key(table.id).as_slice(), ReadOptions::default())
                .await
                .map_err(|err| Error::internal(format!("read table head: {err}")))?;
            let Some(raw) = head_raw else {
                return Ok(DataCompactionStart::NotNeeded);
            };
            let head = decode_table_head(&raw)?;
            let handle = self.format.open(table, self.objects.clone())?;
            let resolved = handle.load_snapshot(&head).await?;
            if select_data_compaction_files(table, &resolved, &params).is_none() {
                return Ok(DataCompactionStart::NotNeeded);
            }
            let request = BeginTxn {
                db: table.db_id,
                tables: vec![table.id],
                kind: compaction_txn_kind(table),
                label: None,
                timeout: self.txn_timeout,
                ext: Default::default(),
            };
            let mut first = begin_compact_txn(
                &self.background,
                Arc::clone(&self.transactions),
                self.compact_cleanup(),
                request,
            )
            .await?;
            let txn_id = first.txn();
            #[cfg(test)]
            if let Some(hook) = self.before_compaction_try_occupy {
                hook(txn_id);
            }
            let guard = match try_occupy(
                &self.compaction_inflight,
                &self.compaction_notify,
                table.id,
                txn_id,
            ) {
                Ok(guard) => guard,
                Err(existing) => {
                    #[cfg(test)]
                    if let Some(hook) = self.after_compaction_occupy_fail {
                        hook(existing);
                    }
                    #[cfg(not(test))]
                    let _ = existing;
                    abort_compact_txn(
                        &self.transactions,
                        first.take(),
                        "compaction already running on this table".into(),
                    )
                    .await;
                    if let Some(txn_id) = peek_inflight(&self.compaction_inflight, table.id) {
                        return Ok(DataCompactionStart::AlreadyRunning { txn_id });
                    }
                    // 中止等待期间该表任务可能已经结束并释放占用，重新走启动路径。
                    continue;
                }
            };
            #[cfg(test)]
            let hook = self.after_compaction_begin;
            let env_objects = self.objects.clone();
            let env_metadata = self.metadata.clone();
            let env_format = Arc::clone(&self.format);
            let env_committer = Arc::clone(&self.committer);
            let env_transactions = Arc::clone(&self.transactions);
            let env_cleanup = self.compact_cleanup();
            let env_timeout = self.txn_timeout;
            let inflight = Arc::clone(&self.compaction_inflight);
            let env_notify = Arc::clone(&self.compaction_notify);
            let table_id = table.id;
            let ops = Arc::clone(&self.ops);
            let inflight_metric = DataCompactionInFlight::arm(Arc::clone(&ops));
            drop(self.background.spawn(async move {
                let _guard = guard;
                let _inflight_metric = inflight_metric;
                let catalog = MetaCatalogStore::new(env_metadata.clone());
                let env = CompactEnv {
                    metadata: env_metadata,
                    format: env_format,
                    objects: env_objects,
                    committer: env_committer,
                    transactions: env_transactions,
                    cleanup: env_cleanup,
                    background: None,
                    params,
                    txn_timeout: env_timeout,
                    inflight,
                    notify: env_notify,
                    dirty: None,
                };
                #[cfg(not(test))]
                let hook = None;
                let outcome =
                    compact_table_until_idle(&catalog, &env, table_id, hook, Some(first), true)
                        .await;
                let status = if outcome.is_ok() {
                    CompactionStatus::Success
                } else {
                    CompactionStatus::Fail
                };
                ops.record_compaction(CompactionKind::Data, status);
                Ok(())
            }));
            return Ok(DataCompactionStart::Started { txn_id });
        }
    }

    fn record_data_compaction_result(&self, result: &Result<DataCompactionStart>) {
        let status = match result {
            Ok(DataCompactionStart::Started { .. }) => CompactionStatus::Started,
            Ok(DataCompactionStart::AlreadyRunning { .. }) => CompactionStatus::AlreadyRunning,
            Ok(DataCompactionStart::NotNeeded) => CompactionStatus::Success,
            Err(_) => CompactionStatus::Fail,
        };
        self.ops.record_compaction(CompactionKind::Data, status);
    }
}

/// 手动数据 Compaction 的 in-flight gauge。创建时加 1，Drop 时减 1。
struct DataCompactionInFlight {
    ops: Arc<OpsMetrics>,
}

impl DataCompactionInFlight {
    fn arm(ops: Arc<OpsMetrics>) -> Self {
        ops.compaction_started(CompactionKind::Data);
        Self { ops }
    }
}

impl Drop for DataCompactionInFlight {
    fn drop(&mut self) {
        self.ops.compaction_finished(CompactionKind::Data);
    }
}

type InflightMap = Arc<Mutex<HashMap<TableId, TxnId>>>;

fn peek_inflight(inflight: &Mutex<HashMap<TableId, TxnId>>, table: TableId) -> Option<TxnId> {
    inflight
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&table)
        .copied()
}

/// 登记该表的进行中事务。若已被其他事务占用，返回已有编号。
fn try_occupy(
    inflight: &InflightMap,
    notify: &Arc<Notify>,
    table: TableId,
    txn: TxnId,
) -> std::result::Result<InflightGuard, TxnId> {
    let mut guard = inflight
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(&existing) = guard.get(&table) {
        if existing != txn {
            return Err(existing);
        }
    } else {
        guard.insert(table, txn);
    }
    drop(guard);
    Ok(InflightGuard {
        inflight: Arc::clone(inflight),
        notify: Arc::clone(notify),
        table,
    })
}

fn set_inflight(inflight: &Mutex<HashMap<TableId, TxnId>>, table: TableId, txn: TxnId) {
    inflight
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(table, txn);
}

struct InflightGuard {
    inflight: InflightMap,
    notify: Arc<Notify>,
    table: TableId,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.table);
        self.notify.notify_one();
    }
}

type CompactBeginHook = Option<fn(TxnId)>;

/// 输出数据文件数或总大小相对本轮输入有下降，才算有进展。
fn compaction_made_progress(inputs: &[DataFileEntry], stats: &WriteStats) -> bool {
    let input_files = u32::try_from(inputs.len()).unwrap_or(u32::MAX);
    let input_bytes = inputs
        .iter()
        .map(|file| file.file_size)
        .fold(0, u64::saturating_add);
    stats.files < input_files || stats.bytes < input_bytes
}

async fn begin_compaction_txn(
    background: Option<&Background>,
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    cleanup: Option<CleanupSender>,
    db: DbId,
    table: TableId,
    txn_timeout: Duration,
    kind: TxnKind,
) -> Result<CompactTxnGuard> {
    let request = BeginTxn {
        db,
        tables: vec![table],
        kind,
        label: None,
        timeout: txn_timeout,
        ext: Default::default(),
    };
    if let Some(background) = background {
        begin_compact_txn(background, transactions, cleanup, request).await
    } else {
        Ok(CompactTxnGuard::new(
            Arc::clone(&transactions),
            transactions.begin(request).await?,
            cleanup,
        ))
    }
}

async fn abort_pending_compact_txn(
    transactions: &Arc<MetaTxnManager<dyn MetaStore>>,
    txn: Option<CompactTxnGuard>,
    message: String,
) {
    if let Some(mut txn) = txn {
        abort_compact_txn(transactions, txn.take(), message).await;
    }
}

struct CompactEnv<'a> {
    metadata: Arc<dyn MetaStore>,
    format: Arc<dyn TableFormat>,
    objects: Arc<dyn ObjectStore>,
    committer: Arc<dyn CheckedCommitter>,
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    cleanup: Option<CleanupSender>,
    background: Option<&'a Background>,
    params: CompactionParams,
    txn_timeout: Duration,
    inflight: InflightMap,
    notify: Arc<Notify>,
    dirty: Option<Arc<Mutex<HashSet<TableId>>>>,
}

struct CompactTxnGuard {
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    handle: Option<TxnHandle>,
    cleanup: Option<CleanupSender>,
}

impl CompactTxnGuard {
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
        self.handle
            .as_ref()
            .expect("open compaction transaction")
            .txn()
    }

    fn deadline_ms(&self) -> u64 {
        self.handle
            .as_ref()
            .expect("open compaction transaction")
            .deadline_ms()
    }

    fn handle(&self) -> &TxnHandle {
        self.handle.as_ref().expect("open compaction transaction")
    }

    fn take(&mut self) -> TxnHandle {
        self.handle.take().expect("open compaction transaction")
    }
}

impl Drop for CompactTxnGuard {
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
                        message: "data compaction dropped".into(),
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

async fn begin_compact_txn(
    background: &Background,
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    cleanup: Option<CleanupSender>,
    request: BeginTxn,
) -> Result<CompactTxnGuard> {
    let (sender, receiver) = oneshot::channel();
    drop(background.spawn(async move {
        let result = transactions
            .begin(request)
            .await
            .map(|handle| CompactTxnGuard::new(transactions, handle, cleanup));
        let _ = sender.send(result);
        Ok(())
    }));
    receiver
        .await
        .map_err(|_| Error::internal("data compaction begin task stopped"))?
}

fn unix_now_ms() -> u64 {
    let elapsed = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

fn compact_txn_timed_out(deadline_ms: u64) -> bool {
    unix_now_ms() >= deadline_ms
}

fn compact_txn_timeout_error() -> Error {
    Error::new(ErrorKind::Timeout, "data compaction transaction timed out")
}

fn remaining_until_deadline(deadline_ms: u64) -> Duration {
    Duration::from_millis(deadline_ms.saturating_sub(unix_now_ms()))
}

async fn abort_compact_txn(
    transactions: &MetaTxnManager<dyn MetaStore>,
    handle: TxnHandle,
    message: String,
) {
    let _ = transactions.abort(handle, AbortReason { message }).await;
}

const MAX_INPUT_CONFLICT_REREADS: u32 = 8;

fn is_row_pk_table(table: &TableMeta) -> bool {
    table.orientation == Orientation::Row
        && matches!(
            table.keys_type,
            KeysType::PrimaryKeys | KeysType::UniqueKeys
        )
        && !table.primary_key.is_empty()
}

fn compaction_txn_kind(table: &TableMeta) -> TxnKind {
    if is_row_pk_table(table) {
        TxnKind::RowCompaction
    } else {
        TxnKind::Compaction
    }
}

fn select_data_compaction_files(
    table: &TableMeta,
    resolved: &ferrolap_storage_api::ResolvedSnapshot,
    params: &CompactionParams,
) -> Option<Vec<DataFileEntry>> {
    if is_row_pk_table(table) {
        select_row_compaction_files(resolved)
    } else {
        select_compaction_group(&columnar_data_files(resolved), params).map(|group| group.files)
    }
}

async fn compact_table_until_idle<'a, C>(
    catalog: &C,
    env: &CompactEnv<'a>,
    table: TableId,
    hook: CompactBeginHook,
    mut first: Option<CompactTxnGuard>,
    mut already_owned: bool,
) -> Result<CompactionStats>
where
    C: CatalogStore,
{
    let CompactEnv {
        metadata,
        format,
        objects,
        committer,
        transactions,
        cleanup,
        background,
        params,
        txn_timeout,
        inflight,
        notify,
        dirty,
    } = env;
    let params = *params;
    let txn_timeout = *txn_timeout;
    let mut stats = CompactionStats::default();
    let mut input_conflicts: u32 = 0;
    let mut auto_guard: Option<InflightGuard> = None;
    loop {
        let Some(meta) = catalog.get_table(table).await? else {
            abort_pending_compact_txn(
                transactions,
                first.take(),
                "table no longer in catalog".into(),
            )
            .await;
            return Ok(stats);
        };
        if let Err(error) = ensure_table_write(&meta) {
            abort_pending_compact_txn(transactions, first.take(), error.message().to_owned()).await;
            if error.kind() == &ErrorKind::Unsupported {
                return Ok(stats);
            }
            return Err(error);
        }
        let Some(raw) = metadata
            .get(table_head_key(table).as_slice(), ReadOptions::default())
            .await
            .map_err(|err| Error::internal(format!("read table head: {err}")))?
        else {
            abort_pending_compact_txn(transactions, first.take(), "table head missing".into())
                .await;
            return Ok(stats);
        };
        let head = decode_table_head(&raw)?;
        let handle = format.open(&meta, objects.clone())?;
        let resolved = handle.load_snapshot(&head).await?;
        let Some(selected_files) = select_data_compaction_files(&meta, &resolved, &params) else {
            if let Some(mut txn) = first.take() {
                abort_compact_txn(
                    transactions,
                    txn.take(),
                    "no compaction needed after snapshot changed".into(),
                )
                .await;
            }
            return Ok(stats);
        };
        let mut txn = if let Some(existing) = first.take() {
            existing
        } else {
            let request = BeginTxn {
                db: meta.db_id,
                tables: vec![table],
                kind: compaction_txn_kind(&meta),
                label: None,
                timeout: txn_timeout,
                ext: Default::default(),
            };
            if let Some(background) = background {
                begin_compact_txn(
                    background,
                    Arc::clone(transactions),
                    cleanup.clone(),
                    request,
                )
                .await?
            } else {
                CompactTxnGuard::new(
                    Arc::clone(transactions),
                    transactions.begin(request).await?,
                    cleanup.clone(),
                )
            }
        };
        if already_owned {
            set_inflight(inflight, table, txn.txn());
        } else {
            match try_occupy(inflight, notify, table, txn.txn()) {
                Ok(guard) => {
                    // 插入即占用；守卫一直持有到函数返回，Drop 时释放 in-flight。
                    let _prev = auto_guard.insert(guard);
                    already_owned = true;
                }
                Err(_existing) => {
                    abort_compact_txn(
                        transactions,
                        txn.take(),
                        "compaction already running on this table".into(),
                    )
                    .await;
                    // 本次唤醒已被消费；把表放回脏队列，等占用释放后再查。
                    if let Some(dirty) = dirty {
                        dirty
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .insert(table);
                    }
                    return Ok(stats);
                }
            }
        }
        if let Some(hook) = hook {
            hook(txn.txn());
        }
        let deadline_ms = txn.deadline_ms();
        if compact_txn_timed_out(deadline_ms) {
            let error = compact_txn_timeout_error();
            abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
            return Err(error);
        }
        let pending = match timeout(
            remaining_until_deadline(deadline_ms),
            handle.compact_files(txn.txn(), &head, &selected_files, params.target_file_size),
        )
        .await
        {
            Ok(Ok(pending)) => pending,
            Ok(Err(error)) => {
                abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Err(error);
            }
            Err(_elapsed) => {
                let error = compact_txn_timeout_error();
                abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                return Err(error);
            }
        };
        if compact_txn_timed_out(deadline_ms) {
            let error = compact_txn_timeout_error();
            abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
            return Err(error);
        }
        // 若本轮有进展、还会继续，先登记下一笔并更新占用编号，再提交本轮。
        // 这样提交把本轮事务标为结束后，inflight 已经是仍在进行中的下一笔，
        // 不会在 begin 等待期间把已结束的编号交给 AlreadyRunning。
        let will_continue = compaction_made_progress(&selected_files, &pending.stats);
        let mut next = None;
        if will_continue {
            let upcoming = begin_compaction_txn(
                *background,
                Arc::clone(transactions),
                cleanup.clone(),
                meta.db_id,
                table,
                txn_timeout,
                compaction_txn_kind(&meta),
            )
            .await?;
            set_inflight(inflight, table, upcoming.txn());
            next = Some(upcoming);
        }
        match committer
            .commit_with_check(
                table,
                pending,
                transactions.commit_extras(txn.handle()),
                &|| {
                    if compact_txn_timed_out(deadline_ms) {
                        return Err(compact_txn_timeout_error());
                    }
                    Ok(())
                },
            )
            .await
        {
            Ok(CommitOutcome::Committed(committed)) => {
                transactions.on_committed(txn.take(), &(&committed).into());
                stats.merges_committed = stats.merges_committed.saturating_add(1);
                if !will_continue {
                    return Ok(stats);
                }
                first = next;
            }
            Ok(CommitOutcome::PreconditionFailed { .. }) => {
                abort_compact_txn(
                    transactions,
                    txn.take(),
                    "data compaction precondition failed".into(),
                )
                .await;
                abort_pending_compact_txn(
                    transactions,
                    next,
                    "data compaction precondition failed".into(),
                )
                .await;
                stats.merges_abandoned = stats.merges_abandoned.saturating_add(1);
                return Ok(stats);
            }
            Err(error) if error.kind() == &ErrorKind::Conflict && error.retryable() => {
                abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                abort_pending_compact_txn(transactions, next, error.message().to_owned()).await;
                return Ok(stats);
            }
            Err(error) if error.kind() == &ErrorKind::Conflict => {
                stats.merges_abandoned = stats.merges_abandoned.saturating_add(1);
                input_conflicts = input_conflicts.saturating_add(1);
                if input_conflicts >= MAX_INPUT_CONFLICT_REREADS {
                    abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                    abort_pending_compact_txn(transactions, next, error.message().to_owned()).await;
                    return Ok(stats);
                }
                // 先发布仍在进行中的接替事务编号，再中止 inflight 当前指向的事务。
                let retry = begin_compaction_txn(
                    *background,
                    Arc::clone(transactions),
                    cleanup.clone(),
                    meta.db_id,
                    table,
                    txn_timeout,
                    compaction_txn_kind(&meta),
                )
                .await?;
                set_inflight(inflight, table, retry.txn());
                abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                abort_pending_compact_txn(transactions, next, error.message().to_owned()).await;
                first = Some(retry);
                continue;
            }
            Err(error) if error.kind() == &ErrorKind::Timeout => {
                abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                abort_pending_compact_txn(transactions, next, error.message().to_owned()).await;
                return Err(error);
            }
            Err(error) => {
                abort_compact_txn(transactions, txn.take(), error.message().to_owned()).await;
                abort_pending_compact_txn(transactions, next, error.message().to_owned()).await;
                return Err(error);
            }
        }
    }
}
