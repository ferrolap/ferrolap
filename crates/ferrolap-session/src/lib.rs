//! Session facade and `QueryBackend` implementation.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.2 and §7.4.
//! The backend calls into `ferrolap-query`. It does not depend on a protocol
//! implementation or on a concrete table format.

#![deny(missing_docs)]

mod processlist;
mod show;
mod variables;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::{Future, poll_fn};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::{Duration, SystemTime};

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow::compute::{filter, like};
use async_trait::async_trait;
pub use distributed_sql::{DistributedPathStats, DistributedSqlRuntime};
use ferrolap_catalog::{
    CatalogStore, CommitExtras, DatabaseMeta, EnvAndFileMasterKeyProvider, MasterKeyProvider,
    MemMetaStore, MetaCatalogStore, MetaStore, MetaTxnManager, ReadOptions, SecretStore, TableMeta,
    TxnManager, TxnOwner, table_head_key,
};
use ferrolap_common::{
    AlreadyExistsTarget, Config, DbId, Error, ErrorKind, LoadJob, LoadStatus, OpsMetrics,
    QueryStatus, Result, SchedulingGroupId, StmtKind, StorageCompactionConfig, TableId, TxnId,
    WireProtocol, parse_duration,
};
use ferrolap_protocol::{
    Credential, IdentifierPolicyKind, PreparedInfo, Principal, ProtocolConnection, QueryBackend,
    QueryOutput, ScalarParam, SessionHandle, SessionOptions, SqlDialectKind, StmtId,
};
pub use ferrolap_query::distributed;
/// 列存扫描入口（存储设计 §9.4），由组装方填入 [`EngineStorage::parquet_scan`]。
pub use ferrolap_query::{BuildParquetExec, ParquetScan};
use ferrolap_query::{
    DataFusionExecutor, INFORMATION_SCHEMA_NAME, PreparedParam, PreparedPlan, QueryCatalog,
    QueryContext, QueryExecutor, SystemVariables, ViewValidation, matches_schema_name,
    show_table_names,
};
use ferrolap_sql::{ParsedStatement, ShowTableStatus, parse_statements};
use ferrolap_storage_api::{
    CheckedCommitter, CommitOp, CommitOutcome, DdlExecutor, DdlOutcome, DurableLocalFileSystem,
    FileChanges, GcContext, MemCommitter, MemEngine, MultiFormat, PendingCommit,
    StagedOrphanGcStats, TableFormat, Version, collect_drop_gc, collect_table_gc,
    collect_unowned_prefix_gc, decode_table_head,
};

pub use compaction::{CompactionStats, DataCompactionStart};
/// Parquet 元数据缓存与缓存键查找计数（存储设计 §7）。
pub use ferrolap_query::{CountingMetadataCache, MetadataCacheMetrics};
/// 暂存 GC 与当前表头运维指标（存储设计 r3.19 §7.4）。
pub use ferrolap_storage_api::{
    DropGcStats, SnapshotPinRegistry, StagingGcMetrics, StagingGcMetricsSnapshot, TableGcGauge,
    TableGcMetrics, TableGcStats, TableHeadGauge, TableHeadGauges, UnownedPrefixGcStats,
};
/// Snapshot cache sized by `[storage.cache]` (storage design §7).
pub use ferrolap_storage_api::{SnapshotCache, SnapshotCacheMetrics};
use ferrolap_types::attach_logical_type_metadata;
pub use manifest_merge::ManifestMergeStats;
use object_store::{ObjectStore, memory::InMemory};
use sqlparser::ast::{
    BeginTransactionKind, DescribeAlias, Ident, KillType, ObjectName, SetExpr, ShowCreateObject,
    ShowStatementOptions, Statement, Use,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep_until, timeout_at};
use tokio_util::sync::CancellationToken;

mod auth;
mod background;
mod cleanup;
mod compaction;
mod distributed_sql;
mod dml;
mod insert;
mod manifest_merge;
mod routine_load;

#[derive(Clone, Copy)]
enum Admission {
    Query,
    Values,
    InsertSelect,
}

/// 在已挂接的本地后端上执行一轮 `#<n>` 收集，并在成功返回时记下完成墙钟。
///
/// 删除判定使用调用方传入的 `now`。完成时间在收集返回后立即读取，避免等待
/// 方晚调度把 `last_run` 记到下一秒。整轮失败只记跳过，不更新 `last_run`。
fn collect_and_record_staging_gc(
    store: &DurableLocalFileSystem,
    now: SystemTime,
    grace: Duration,
    margin: Duration,
    oldest_active_start: Option<SystemTime>,
    staging_gc: &StagingGcMetrics,
) -> Result<StagedOrphanGcStats> {
    match store.collect_unpublished_staging(now, grace, margin, oldest_active_start) {
        Ok(stats) => {
            staging_gc.record_completed(&stats, SystemTime::now());
            Ok(stats)
        }
        Err(err) => {
            staging_gc.record_skipped();
            Err(err)
        }
    }
}

/// Process-local engine with shared metadata and an in-memory object store.
pub struct Engine {
    executor: DataFusionExecutor,
    catalog: MetaCatalogStore<dyn MetaStore>,
    metadata: Arc<dyn MetaStore>,
    master_key_provider: Arc<dyn MasterKeyProvider>,
    format: Arc<dyn TableFormat>,
    committer: Arc<dyn CheckedCommitter>,
    /// `Some` 时查询经 DataFusion 直接读 Parquet 数据文件（列存生产路径）；
    /// `None` 时沿用表格式自身的 `TableReader::scan`（memory 路径）。
    parquet_scan: Option<ParquetScan>,
    #[cfg(test)]
    before_insert_publish: Option<fn(&Engine, u64)>,
    /// Publish attempts of an in-memory INSERT, including the call that runs
    /// [`Self::before_insert_publish`]. One successful statement increments it
    /// once.
    #[cfg(test)]
    insert_publish_count: AtomicU64,
    #[cfg(test)]
    after_gc_list: Option<fn()>,
    #[cfg(test)]
    after_gc_listed_objects: Option<fn()>,
    #[cfg(test)]
    after_gc_listed_parents: Option<fn()>,
    #[cfg(test)]
    gc_fail_delete: Option<fn(&str) -> bool>,
    #[cfg(test)]
    after_gc_delete: Option<fn()>,
    #[cfg(test)]
    after_gc_published: Option<fn()>,
    #[cfg(test)]
    after_gc_staging: Option<fn()>,
    #[cfg(test)]
    before_gc_leftover_list: Option<fn()>,
    #[cfg(test)]
    before_gc_remove_empty_dirs: Option<fn()>,
    #[cfg(test)]
    after_gc_remove_empty_dirs: Option<fn()>,
    #[cfg(test)]
    after_gc_open_prefix_for_residual: Option<fn()>,
    #[cfg(test)]
    after_gc_expired_snapshots: Option<fn() -> Result<()>>,
    #[cfg(test)]
    after_gc_stale_manifests: Option<fn() -> Result<()>>,
    #[cfg(test)]
    after_manifest_merge_begin: Option<fn(&Engine, TxnId)>,
    #[cfg(test)]
    after_compaction_begin: Option<fn(TxnId)>,
    #[cfg(test)]
    before_compaction_try_occupy: Option<fn(TxnId)>,
    #[cfg(test)]
    after_compaction_occupy_fail: Option<fn(TxnId)>,
    transactions: Arc<MetaTxnManager<dyn MetaStore>>,
    txn_timeout: Duration,
    objects: Arc<dyn ObjectStore>,
    create_max_age: Duration,
    next_id: AtomicU64,
    sessions: Mutex<BTreeMap<u64, String>>,
    protocol_sessions: Mutex<BTreeMap<u64, Arc<SessionState>>>,
    queries: Mutex<BTreeMap<u64, RunningQuery>>,
    /// 连接、查询、导入与 Compaction 计数。刮取时只读原子量。
    ops: Arc<OpsMetrics>,
    query_slots: Semaphore,
    load_slots: Arc<Semaphore>,
    background_load_slots: Arc<Semaphore>,
    max_concurrent_queries: usize,
    queue_timeout: Duration,
    query_timeout: Duration,
    memory_limit_percent: u8,
    cleanup: cleanup::Cleanup,
    background: background::Background,
    accounts: auth::Accounts,
    /// 进程快照缓存，容量取 `[storage.cache] snapshot_cache_entries`。
    /// memory 路径不往里放条目；列存生产路径经
    /// `ColumnarFormat::with_snapshot_cache` 共用这个实例。
    snapshot_cache: Arc<SnapshotCache>,
    /// 置位后拒绝新的协议会话；由 [`Engine::close_all_sessions`] 设置。
    shutting_down: AtomicBool,
    /// S1-E6 内部、用户不可见的进程内分布式 SQL 开关。
    distributed_sql: distributed_sql::DistributedSqlSlot,
    /// `[storage] orphan_grace_period`，用于 §5.7 `#<n>` 残留收集。
    orphan_grace_period: Duration,
    /// `[storage] gc_clock_skew_margin`。
    gc_clock_skew_margin: Duration,
    /// `[storage] snapshot_retention`，默认 24h。
    snapshot_retention: Duration,
    /// 本地后端挂接后用于遍历并删除泄漏的 `#<n>`；memory 路径保持 `None`。
    staging: Mutex<Option<Arc<DurableLocalFileSystem>>>,
    /// 是否已在后台运行时启动 `#<n>` 收集循环。
    staged_orphan_gc_started: AtomicBool,
    /// 是否已启动按表 GC + DROP 回收循环。
    table_gc_started: AtomicBool,
    /// 是否已启动无主前缀回收循环（与按表 GC 分开，同为 24h 初始间隔）。
    unowned_prefix_gc_started: AtomicBool,
    /// 泄漏 `#`+数字暂存 GC 的进程级累计指标。
    staging_gc: Arc<StagingGcMetrics>,
    /// 当前表头运维 gauge，提交发布时写入，DROP 时撤掉。
    table_head_gauges: Arc<TableHeadGauges>,
    /// 完整 S4 按表系列，按表 GC 完成时维护，刮取时不加载 Snapshot。
    table_gc: Arc<TableGcMetrics>,
    /// 查询固定 Snapshot 的内存注册表。
    snapshot_pins: Arc<SnapshotPinRegistry>,
    /// `[storage.compaction]`。
    compaction: StorageCompactionConfig,
    /// 是否已启动 Manifest 合并后台循环。
    manifest_merge_started: AtomicBool,
    /// 等待合并检查的表。
    manifest_merge_dirty: Arc<Mutex<HashSet<TableId>>>,
    /// 唤醒合并循环。
    manifest_merge_notify: Arc<Notify>,
    /// 串行化后台合并与同步收口，避免收口返回后仍有在途对象读取。
    manifest_merge_lock: Arc<tokio::sync::Mutex<()>>,
    /// 是否已启动数据 Compaction 后台循环。
    compaction_started: std::sync::atomic::AtomicBool,
    /// 等待自动数据 Compaction 检查的表。
    compaction_dirty: Arc<Mutex<HashSet<TableId>>>,
    /// 唤醒自动数据 Compaction 循环。
    compaction_notify: Arc<Notify>,
    /// 正在执行数据 Compaction 的表及其当前维护事务。
    compaction_inflight: Arc<Mutex<HashMap<TableId, TxnId>>>,
}

/// 引擎使用的表格式、提交器与扫描入口（M4 Q7）。
///
/// `ferrolap-session` 不依赖具体表格式：`ferrolapd` 带 `data_dir` 启动时由
/// `ferrolap-server` 组装列存（`ColumnarFormat`、其提交器与
/// `build_parquet_exec`）；[`Engine::open`] 等构造函数仍用 memory 路径。
pub struct EngineStorage {
    /// 建表、打开表、写入所用的表格式。
    pub format: Arc<dyn TableFormat>,
    /// INSERT 与 TRUNCATE 的提交器，须与 `format` 共用元数据存储和对象存储。
    pub committer: Arc<dyn CheckedCommitter>,
    /// DataFusion 直接读 Parquet 的扫描入口；`None` 时走 `TableReader::scan`。
    pub parquet_scan: Option<ParquetScan>,
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shut_down();
    }
}

struct RunningQuery {
    session: u64,
    /// Session username copied at registration so every row of the session,
    /// including `Cancelling` rows after close, reports it.
    user: String,
    group: SchedulingGroupId,
    start: Instant,
    memory_bytes: Option<u64>,
    cancel: CancellationToken,
}

struct QueryRegistration<'a> {
    engine: &'a Engine,
    id: u64,
    cancel: CancellationToken,
}

impl Drop for QueryRegistration<'_> {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.engine.queries.lock().unwrap().remove(&self.id);
    }
}

/// Per-session state shared by embedded and protocol sessions.
struct SessionState {
    /// Username from [`Principal`]. Empty for trusted embedded sessions.
    user: String,
    database: Mutex<Option<String>>,
    variables: Mutex<SystemVariables>,
    connection: Option<Arc<ProtocolConnection>>,
    host: String,
    /// Parent token cancelled by [`Engine::close_session`]. In-flight and
    /// just-starting statements hold a child token so disconnect aborts them.
    cancel: CancellationToken,
    /// Session-local prepared statements (QE §3.5). Not shared across sessions.
    prepared: Mutex<PreparedCache>,
    /// Diagnostics from the previous statement for `SHOW WARNINGS` (MVP §6.7 / M7).
    last_warnings: Mutex<Vec<variables::SessionWarning>>,
}

/// Per-session prepared statement ids and cached logical plans.
struct PreparedCache {
    next_id: u32,
    plans: HashMap<u32, PreparedPlan>,
}

impl Default for PreparedCache {
    fn default() -> Self {
        Self {
            // MySQL statement ids are often treated as non-zero by clients.
            next_id: 1,
            plans: HashMap::new(),
        }
    }
}

impl SessionState {
    fn new(id: u64, user: String, database: Option<String>) -> Self {
        Self {
            user,
            database: Mutex::new(database),
            variables: Mutex::new(SystemVariables::for_session(id)),
            connection: None,
            host: String::new(),
            cancel: CancellationToken::new(),
            prepared: Mutex::new(PreparedCache::default()),
            last_warnings: Mutex::new(Vec::new()),
        }
    }
}

/// An embedded SQL session with its own current database and system variable values.
pub struct EmbeddedSession<'a> {
    engine: &'a Engine,
    id: u64,
    state: Arc<SessionState>,
    /// Embedded sessions leave the process list when dropped. Protocol
    /// sessions are borrowed per statement and leave it in `close_session`.
    owns_registration: bool,
}

impl Drop for EmbeddedSession<'_> {
    fn drop(&mut self) {
        if self.owns_registration {
            self.engine.sessions.lock().unwrap().remove(&self.id);
        }
    }
}

impl Engine {
    /// Refuse a listen address that this engine's accounts do not allow.
    ///
    /// MVP §6.2 / Q-T12 as tightened on 2026-11-27: if any account (including
    /// the implicit root) has an empty password, only a loopback address may
    /// serve clients. `Config::validate` checks the configuration; this checks
    /// the engine actually being served, which a caller may have built from a
    /// different configuration.
    pub fn check_listen_address(&self, listen: std::net::IpAddr) -> Result<()> {
        match self.accounts.first_empty_password_user() {
            Some(name) if !listen.is_loopback() => Err(Error::new(
                ErrorKind::AccessDenied,
                format!(
                    "refusing to start: user {name:?} has an empty password and listen_host {listen} is not loopback"
                ),
            )),
            _ => Ok(()),
        }
    }

    /// Construct an in-memory engine using the default configuration.
    pub fn open() -> Self {
        Self::open_with_config(&Config::default()).expect("valid default engine configuration")
    }

    /// Construct an in-memory engine with the supplied admission and query limits.
    pub fn open_with_config(config: &Config) -> Result<Self> {
        Self::open_with_config_and_store(config, Arc::new(MemMetaStore::new()))
    }

    /// Construct an engine using the supplied metadata store and in-memory objects.
    ///
    /// 始终使用 memory 表格式（[`MemEngine`]）。注入对象存储并走生产列存格式
    /// 的路径在 `ferrolap-server`（`run_with_objects` / `open_columnar_engine`），
    /// 不经过本构造函数。
    pub fn open_with_config_and_store(
        config: &Config,
        metadata: Arc<dyn MetaStore>,
    ) -> Result<Self> {
        let objects = Arc::new(InMemory::new());
        let memory_metadata = metadata.clone();
        let memory_objects = objects.clone();
        let commit_max_retries = config.storage.commit_max_retries;
        Self::open_with_storage(config, metadata, objects, move |_| {
            Ok(EngineStorage {
                format: Arc::new(MultiFormat::new(
                    Arc::new(MemEngine::column(
                        memory_objects.clone(),
                        memory_metadata.clone(),
                    )),
                    Arc::new(MemEngine::row_with_meta(
                        memory_objects.clone(),
                        memory_metadata.clone(),
                    )),
                )),
                // MemEngine 行表的 INSERT 族提交外包一层唯一键复检，
                // 与生产路径的 RowInsertUniqueCommitter 保持一致。
                committer: Arc::new(ferrolap_storage_api::MemInsertUniqueCommitter::new(
                    Arc::new(
                        MemCommitter::new(Arc::clone(&memory_metadata), memory_objects.clone())
                            .with_max_retries(commit_max_retries),
                    ),
                    Arc::clone(&memory_metadata),
                    memory_objects.clone() as Arc<dyn object_store::ObjectStore>,
                )),
                parquet_scan: None,
            })
        })
    }

    /// 用调用方组装的表格式与提交器构造引擎（M4 Q7 列存生产路径）。
    ///
    /// `storage` 收到引擎按 `[storage.cache] snapshot_cache_entries` 建好的
    /// 进程快照缓存，组装方应把它交给表格式（例如
    /// `ColumnarFormat::with_snapshot_cache`），使 `/metrics` 读到的就是
    /// 表格式实际使用的缓存。`metadata`、`objects` 必须与 `storage` 里的
    /// 表格式和提交器是同一组存储。
    pub fn open_with_storage(
        config: &Config,
        metadata: Arc<dyn MetaStore>,
        objects: Arc<dyn ObjectStore>,
        storage: impl FnOnce(Arc<SnapshotCache>) -> Result<EngineStorage>,
    ) -> Result<Self> {
        Self::open_with_ops(
            config,
            metadata,
            objects,
            storage,
            Arc::new(OpsMetrics::new()),
        )
    }

    /// 与 [`Self::open_with_storage`] 相同，但使用调用方的指标注册表。
    ///
    /// HTTP 在 MetaStore 打开之前就要计数，因此进程先建好注册表再交给引擎。
    pub fn open_with_ops(
        config: &Config,
        metadata: Arc<dyn MetaStore>,
        objects: Arc<dyn ObjectStore>,
        storage: impl FnOnce(Arc<SnapshotCache>) -> Result<EngineStorage>,
        ops: Arc<OpsMetrics>,
    ) -> Result<Self> {
        config.validate()?;
        let concurrency = config.server.max_concurrent_queries;
        if concurrency > Semaphore::MAX_PERMITS {
            return Err(Error::invalid_argument(
                "server.max_concurrent_queries exceeds the semaphore limit",
            ));
        }

        let loads = config.server.max_concurrent_loads;
        if loads > Semaphore::MAX_PERMITS {
            return Err(Error::invalid_argument(
                "server.max_concurrent_loads exceeds the semaphore limit",
            ));
        }
        let background_loads = config.server.max_concurrent_background_loads;
        if background_loads > Semaphore::MAX_PERMITS {
            return Err(Error::invalid_argument(
                "server.max_concurrent_background_loads exceeds the semaphore limit",
            ));
        }
        let txn_timeout = parse_duration(&config.storage.txn_timeout)?;
        let orphan_grace_period = parse_duration(&config.storage.orphan_grace_period)?;
        let gc_clock_skew_margin = parse_duration(&config.storage.gc_clock_skew_margin)?;
        let snapshot_retention = parse_duration(&config.storage.snapshot_retention)?;
        let create_max_age = orphan_grace_period / 2;
        if create_max_age >= orphan_grace_period {
            return Err(Error::invalid_argument(
                "refusing to start: create_table_max_age must be strictly less than storage.orphan_grace_period",
            ));
        }
        let memory_limit_percent = config.query.memory_limit_percent()?;
        let metadata_cache = config.storage.cache.metadata_cache_bytes()?;
        let accounts = auth::Accounts::from_config(&config.auth.users)?;
        let snapshot_cache = Arc::new(SnapshotCache::new(
            config.storage.cache.snapshot_cache_entries,
        ));
        let EngineStorage {
            format,
            committer,
            parquet_scan,
        } = storage(Arc::clone(&snapshot_cache))?;
        let table_head_gauges = Arc::new(TableHeadGauges::new());
        let table_gc = Arc::new(TableGcMetrics::new());
        committer.attach_table_head_gauges(Arc::clone(&table_head_gauges));
        let catalog = MetaCatalogStore::new(metadata.clone());
        let master_key_provider: Arc<dyn MasterKeyProvider> =
            Arc::new(EnvAndFileMasterKeyProvider::new(
                config
                    .security
                    .master_key_file
                    .as_deref()
                    .map(std::path::PathBuf::from),
            ));
        {
            let gauges = Arc::clone(&table_head_gauges);
            let table_gc = Arc::clone(&table_gc);
            catalog.set_on_table_dropped(Arc::new(move |table| {
                gauges.remove(table);
                table_gc.remove(table);
            }));
        }
        Ok(Self {
            accounts,
            snapshot_cache,
            staging_gc: Arc::new(StagingGcMetrics::new()),
            table_head_gauges,
            table_gc,
            snapshot_pins: Arc::new(SnapshotPinRegistry::new()),
            catalog,
            master_key_provider: Arc::clone(&master_key_provider),
            executor: DataFusionExecutor::with_memory_percent_and_metadata_cache(
                memory_limit_percent,
                metadata_cache,
            )
            .with_files_allowed_dirs(
                config
                    .storage
                    .files_allowed_dirs
                    .iter()
                    .map(std::path::PathBuf::from)
                    .collect(),
            )
            .with_master_key_provider(Arc::clone(&master_key_provider)),
            format,
            committer,
            parquet_scan,
            #[cfg(test)]
            before_insert_publish: None,
            #[cfg(test)]
            insert_publish_count: AtomicU64::new(0),
            #[cfg(test)]
            after_gc_list: None,
            #[cfg(test)]
            after_gc_listed_objects: None,
            #[cfg(test)]
            after_gc_listed_parents: None,
            #[cfg(test)]
            gc_fail_delete: None,
            #[cfg(test)]
            after_gc_delete: None,
            #[cfg(test)]
            after_gc_published: None,
            #[cfg(test)]
            after_gc_staging: None,
            #[cfg(test)]
            before_gc_leftover_list: None,
            #[cfg(test)]
            before_gc_remove_empty_dirs: None,
            #[cfg(test)]
            after_gc_remove_empty_dirs: None,
            #[cfg(test)]
            after_gc_open_prefix_for_residual: None,
            #[cfg(test)]
            after_gc_expired_snapshots: None,
            #[cfg(test)]
            after_gc_stale_manifests: None,
            #[cfg(test)]
            after_manifest_merge_begin: None,
            #[cfg(test)]
            after_compaction_begin: None,
            #[cfg(test)]
            before_compaction_try_occupy: None,
            #[cfg(test)]
            after_compaction_occupy_fail: None,
            transactions: Arc::new(MetaTxnManager::new(
                metadata.clone(),
                TxnOwner {
                    node_id: 0,
                    incarnation: 0,
                },
                Arc::new(|| {
                    let elapsed = SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default();
                    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
                }),
                txn_timeout,
            )),
            txn_timeout,
            metadata,
            objects,
            create_max_age,
            next_id: AtomicU64::new(1),
            sessions: Mutex::new(BTreeMap::new()),
            protocol_sessions: Mutex::new(BTreeMap::new()),
            queries: Mutex::new(BTreeMap::new()),
            ops,
            query_slots: Semaphore::new(concurrency),
            load_slots: Arc::new(Semaphore::new(loads)),
            background_load_slots: Arc::new(Semaphore::new(background_loads)),
            max_concurrent_queries: concurrency,
            queue_timeout: parse_duration(&config.server.queue_timeout)?,
            query_timeout: parse_duration(&config.query.query_timeout)?,
            memory_limit_percent,
            cleanup: cleanup::Cleanup::default(),
            background: background::Background::default(),
            shutting_down: AtomicBool::new(false),
            distributed_sql: Mutex::new(None),
            orphan_grace_period,
            gc_clock_skew_margin,
            snapshot_retention,
            staging: Mutex::new(None),
            staged_orphan_gc_started: AtomicBool::new(false),
            table_gc_started: AtomicBool::new(false),
            unowned_prefix_gc_started: AtomicBool::new(false),
            compaction: config.storage.compaction.clone(),
            manifest_merge_started: AtomicBool::new(false),
            manifest_merge_dirty: Arc::new(Mutex::new(HashSet::new())),
            manifest_merge_notify: Arc::new(Notify::new()),
            manifest_merge_lock: Arc::new(tokio::sync::Mutex::new(())),
            compaction_started: std::sync::atomic::AtomicBool::new(false),
            compaction_dirty: Arc::new(Mutex::new(HashSet::new())),
            compaction_notify: Arc::new(Notify::new()),
            compaction_inflight: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// 取消在途协议会话并逐个 [`Self::close_session`]，然后取消并 join 全部后台任务。
    ///
    /// 幂等。覆盖 begin、publish、cleanup，以及后续接入同一运行时的 GC、
    /// Manifest 合并与快照过期任务。
    pub fn shut_down(&self) {
        self.close_all_sessions();
        self.background.shut_down();
        self.cleanup.drain();
    }

    /// 进程是否已开始拒绝新会话。
    pub fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    /// 连接、查询、导入与 Compaction 计数。与 `/metrics` 读的是同一份。
    pub fn ops_metrics(&self) -> Arc<OpsMetrics> {
        Arc::clone(&self.ops)
    }

    /// 当前已认证的协议会话数。
    pub fn protocol_session_count(&self) -> u64 {
        u64::try_from(self.protocol_sessions.lock().unwrap().len()).unwrap_or(u64::MAX)
    }

    /// 按库名和表名解析导入或 Compaction 的目标表。
    pub async fn load_target(&self, database: &str, table: &str) -> Result<TableMeta> {
        self.catalog_table(database, table).await
    }

    /// 本进程的事务管理器。Stream Load 用它保留 label。
    pub fn txn_manager(&self) -> &dyn TxnManager {
        self.transactions.as_ref()
    }

    /// 打开这张表的存储句柄。对象存储与进程组装时用的是同一份。
    pub fn open_load_handle(
        &self,
        table: &TableMeta,
    ) -> Result<Arc<dyn ferrolap_storage_api::TableHandle>> {
        self.format.open(table, Arc::clone(&self.objects))
    }

    /// 本进程的提交器。
    pub fn load_committer(&self) -> &dyn ferrolap_storage_api::Committer {
        self.committer.as_ref()
    }

    /// 占用一个同步导入名额。名额随返回值的 Drop 释放，任务被取消也不会漏掉。
    ///
    /// 名额已满时返回 `ResourceExhausted`，消息与 SQL `INSERT` 相同。
    pub fn try_acquire_load_slot(&self) -> Result<OwnedSemaphorePermit> {
        self.load_slots.clone().try_acquire_owned().map_err(|_| {
            Error::new(
                ErrorKind::ResourceExhausted,
                "server.max_concurrent_loads is full",
            )
        })
    }

    /// 占用一个后台导入（Routine Load）名额，与同步 `max_concurrent_loads` 隔离。
    pub fn try_acquire_background_load_slot(&self) -> Result<OwnedSemaphorePermit> {
        self.background_load_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| {
                Error::new(
                    ErrorKind::ResourceExhausted,
                    "server.max_concurrent_background_loads is full",
                )
            })
    }

    /// 返回后台导入并发信号量供 Routine Load 调度器共享。
    pub fn background_load_slots(&self) -> Arc<Semaphore> {
        Arc::clone(&self.background_load_slots)
    }

    /// 非阻塞地拒绝新的后台任务和清理提交，不 join 工作线程。
    ///
    /// 供 `Server` 的 Drop 兜底使用：在取消会话之前先封住新写入入口，
    /// 避免 abort 被送进仍在运行的清理线程。
    pub fn fence_background_work(&self) {
        self.cleanup.close_nowait();
        self.background.close_nowait();
    }

    /// 取消全部协议会话并对每个会话调用关闭逻辑（与 M5 Q12 的 `close_session` 相同）。
    ///
    /// 先拒绝新的协议会话，再取消在途语句的 `CancellationToken`。可重复调用。
    pub fn close_all_sessions(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        let ids: Vec<u64> = self
            .protocol_sessions
            .lock()
            .unwrap()
            .keys()
            .copied()
            .collect();
        for id in ids {
            self.close_session_sync(SessionHandle { id });
        }
        for query in self.queries.lock().unwrap().values() {
            query.cancel.cancel();
        }
    }

    fn close_session_sync(&self, session: SessionHandle) {
        let mut protocol_sessions = self.protocol_sessions.lock().unwrap();
        let mut sessions = self.sessions.lock().unwrap();
        let state = protocol_sessions.remove(&session.id);
        if state.is_some() {
            sessions.remove(&session.id);
        }
        drop(sessions);
        drop(protocol_sessions);
        if let Some(state) = state {
            state.cancel.cancel();
        }
    }

    /// The metadata store this engine reads and writes.
    ///
    /// Hidden from the product API; tests use it to inspect persisted state.
    #[doc(hidden)]
    pub fn metadata_store(&self) -> Arc<dyn MetaStore> {
        self.metadata.clone()
    }

    /// Recover interrupted transactions and database drops before serving requests.
    pub async fn recover_on_startup(&self) -> Result<()> {
        self.transactions.recover_on_startup().await?;
        self.ddl_executor().resume_database_drops().await?;
        // Q8 `#<n>` 仍在启动恢复后先跑一轮；失败不得阻断启动。
        // 完整 S4（按表、DROP、无主前缀）不进入启动关键路径，由后台任务在
        // 恢复返回后执行首轮及后续扫描（§5.6 懒加载、§5.7 后台调度）。
        let _ = self.collect_staged_orphans().await;
        self.spawn_staged_orphan_gc_loop();
        self.spawn_table_gc_loop();
        self.spawn_unowned_prefix_gc_loop();
        self.start_manifest_merge_after_recovery();
        self.start_compaction_after_recovery();
        Ok(())
    }

    /// 挂接本地对象存储，供启动与后台收集泄漏的 `#<n>` 暂存。
    ///
    /// memory 路径与 [`Engine::open`] 不调用本方法。可重复调用，后一次覆盖前一次。
    pub fn attach_staged_orphan_gc(&self, store: Arc<DurableLocalFileSystem>) {
        *self.staging.lock().unwrap_or_else(PoisonError::into_inner) = Some(store);
    }

    /// 按当前配置的宽限期、时钟余量和 `oldest_active_start()` 收集 `#<n>` 残留。
    ///
    /// 未挂接本地存储时返回全零计数。读不到事务状态时返回错误，由调用方跳过本轮。
    pub async fn collect_staged_orphans(&self) -> Result<StagedOrphanGcStats> {
        self.collect_staged_orphans_at(
            SystemTime::now(),
            self.orphan_grace_period,
            self.gc_clock_skew_margin,
        )
        .await
    }

    /// 用调用方给定的时刻与宽限参数收集 `#<n>` 残留，供测试覆盖在途事务保护。
    #[doc(hidden)]
    pub async fn collect_staged_orphans_at(
        &self,
        now: SystemTime,
        grace: Duration,
        margin: Duration,
    ) -> Result<StagedOrphanGcStats> {
        let Some(store) = self
            .staging
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
        else {
            return Ok(StagedOrphanGcStats::default());
        };
        let oldest = match self.transactions.oldest_active_start().await {
            Ok(oldest) => oldest,
            Err(err) => {
                self.staging_gc.record_skipped();
                return Err(err);
            }
        };
        let staging_gc = Arc::clone(&self.staging_gc);
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => match handle
                .spawn_blocking(move || {
                    collect_and_record_staging_gc(
                        store.as_ref(),
                        now,
                        grace,
                        margin,
                        oldest,
                        &staging_gc,
                    )
                })
                .await
            {
                Ok(result) => result,
                Err(err) => Err(Error::internal(format!("staged orphan gc join: {err}"))),
            },
            Err(_) => collect_and_record_staging_gc(
                store.as_ref(),
                now,
                grace,
                margin,
                oldest,
                &self.staging_gc,
            ),
        }
    }

    fn spawn_staged_orphan_gc_loop(&self) {
        let store = self
            .staging
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(store) = store else {
            return;
        };
        if self.staged_orphan_gc_started.swap(true, Ordering::SeqCst) {
            return;
        }
        // §5.7 只为无主前缀给出了 24 小时的低频初始周期，未单独规定 `#<n>`
        // 收集间隔，也未新增配置项。本循环沿用该已写明的初始值，正式间隔待确认。
        const STAGED_ORPHAN_GC_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
        let grace = self.orphan_grace_period;
        let margin = self.gc_clock_skew_margin;
        let transactions = Arc::clone(&self.transactions);
        let staging_gc = Arc::clone(&self.staging_gc);
        drop(self.background.spawn(async move {
            loop {
                tokio::time::sleep(STAGED_ORPHAN_GC_INTERVAL).await;
                let oldest = match transactions.oldest_active_start().await {
                    Ok(oldest) => oldest,
                    Err(_) => {
                        staging_gc.record_skipped();
                        continue;
                    }
                };
                let now = SystemTime::now();
                let store = Arc::clone(&store);
                let staging_gc_for_collect = Arc::clone(&staging_gc);
                let _ = tokio::task::spawn_blocking(move || {
                    collect_and_record_staging_gc(
                        store.as_ref(),
                        now,
                        grace,
                        margin,
                        oldest,
                        &staging_gc_for_collect,
                    )
                })
                .await;
            }
            #[allow(unreachable_code)]
            Ok(())
        }));
    }

    /// 按当前配置执行一轮按表快照过期与已发布孤儿回收。
    pub async fn collect_table_gc(&self) -> Result<TableGcStats> {
        self.collect_table_gc_at(
            SystemTime::now(),
            self.snapshot_retention,
            self.orphan_grace_period,
            self.gc_clock_skew_margin,
        )
        .await
    }

    /// 用调用方给定的时刻与保留 / 宽限参数执行按表 GC。
    #[doc(hidden)]
    pub async fn collect_table_gc_at(
        &self,
        now: SystemTime,
        retention: Duration,
        grace: Duration,
        margin: Duration,
    ) -> Result<TableGcStats> {
        let staging = self.attached_staging();
        collect_table_gc(&self.gc_context(now, retention, grace, margin, staging.as_deref())).await
    }

    /// 按当前配置扫描 `g/drop/` 并在保留期之后回收前缀。
    pub async fn collect_drop_gc(&self) -> Result<DropGcStats> {
        self.collect_drop_gc_at(
            SystemTime::now(),
            self.snapshot_retention,
            self.orphan_grace_period,
            self.gc_clock_skew_margin,
        )
        .await
    }

    /// 用调用方给定的时刻与保留参数执行 DROP 前缀回收。
    #[doc(hidden)]
    pub async fn collect_drop_gc_at(
        &self,
        now: SystemTime,
        retention: Duration,
        grace: Duration,
        margin: Duration,
    ) -> Result<DropGcStats> {
        let staging = self.attached_staging();
        collect_drop_gc(&self.gc_context(now, retention, grace, margin, staging.as_deref())).await
    }

    /// 按当前配置执行一轮无主表前缀回收。
    pub async fn collect_unowned_prefix_gc(&self) -> Result<UnownedPrefixGcStats> {
        self.collect_unowned_prefix_gc_at(
            SystemTime::now(),
            self.snapshot_retention,
            self.orphan_grace_period,
            self.gc_clock_skew_margin,
        )
        .await
    }

    /// 用调用方给定的时刻与宽限参数执行无主前缀回收。
    #[doc(hidden)]
    pub async fn collect_unowned_prefix_gc_at(
        &self,
        now: SystemTime,
        retention: Duration,
        grace: Duration,
        margin: Duration,
    ) -> Result<UnownedPrefixGcStats> {
        let staging = self.attached_staging();
        collect_unowned_prefix_gc(&self.gc_context(
            now,
            retention,
            grace,
            margin,
            staging.as_deref(),
        ))
        .await
    }

    fn attached_staging(&self) -> Option<Arc<DurableLocalFileSystem>> {
        self.staging
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn gc_context<'a>(
        &'a self,
        now: SystemTime,
        retention: Duration,
        grace: Duration,
        margin: Duration,
        staging: Option<&'a DurableLocalFileSystem>,
    ) -> GcContext<'a> {
        GcContext {
            objects: self.objects.as_ref(),
            metadata: self.metadata.as_ref(),
            transactions: self.transactions.as_ref(),
            pins: self.snapshot_pins.as_ref(),
            now,
            retention,
            grace,
            margin,
            metrics: Some(self.table_gc.as_ref()),
            staging,
            after_list: {
                #[cfg(test)]
                {
                    self.after_gc_list
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_listed_objects: {
                #[cfg(test)]
                {
                    self.after_gc_listed_objects
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_listed_parents: {
                #[cfg(test)]
                {
                    self.after_gc_listed_parents
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            fail_delete: {
                #[cfg(test)]
                {
                    self.gc_fail_delete
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_delete: {
                #[cfg(test)]
                {
                    self.after_gc_delete
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_published: {
                #[cfg(test)]
                {
                    self.after_gc_published
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_staging: {
                #[cfg(test)]
                {
                    self.after_gc_staging
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            before_leftover_list: {
                #[cfg(test)]
                {
                    self.before_gc_leftover_list
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            before_remove_empty_dirs: {
                #[cfg(test)]
                {
                    self.before_gc_remove_empty_dirs
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_remove_empty_dirs: {
                #[cfg(test)]
                {
                    self.after_gc_remove_empty_dirs
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_open_prefix_for_residual: {
                #[cfg(test)]
                {
                    self.after_gc_open_prefix_for_residual
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_expired_snapshot_deletes: {
                #[cfg(test)]
                {
                    self.after_gc_expired_snapshots
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
            after_stale_manifest_deletes: {
                #[cfg(test)]
                {
                    self.after_gc_stale_manifests
                }
                #[cfg(not(test))]
                {
                    None
                }
            },
        }
    }

    fn spawn_table_gc_loop(&self) {
        if self.table_gc_started.swap(true, Ordering::SeqCst) {
            return;
        }
        // 未单独给出按表 GC 间隔配置；沿用 §5.7 已写明的 24 小时低频初始值，
        // 不新增配置项。与无主前缀循环分开调度。
        const TABLE_GC_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
        let objects = self.objects.clone();
        let metadata = self.metadata.clone();
        let transactions = Arc::clone(&self.transactions);
        let pins = Arc::clone(&self.snapshot_pins);
        let metrics = Arc::clone(&self.table_gc);
        let staging = self.attached_staging();
        let retention = self.snapshot_retention;
        let grace = self.orphan_grace_period;
        let margin = self.gc_clock_skew_margin;
        drop(self.background.spawn(async move {
            loop {
                let ctx = GcContext {
                    objects: objects.as_ref(),
                    metadata: metadata.as_ref(),
                    transactions: transactions.as_ref(),
                    pins: pins.as_ref(),
                    now: SystemTime::now(),
                    retention,
                    grace,
                    margin,
                    metrics: Some(metrics.as_ref()),
                    staging: staging.as_deref(),
                    after_list: None,
                    after_listed_objects: None,
                    after_listed_parents: None,
                    fail_delete: None,
                    after_delete: None,
                    after_published: None,
                    after_staging: None,
                    before_leftover_list: None,
                    before_remove_empty_dirs: None,
                    after_remove_empty_dirs: None,
                    after_open_prefix_for_residual: None,
                    after_expired_snapshot_deletes: None,
                    after_stale_manifest_deletes: None,
                };
                let _ = collect_table_gc(&ctx).await;
                let _ = collect_drop_gc(&ctx).await;
                tokio::time::sleep(TABLE_GC_INTERVAL).await;
            }
            #[allow(unreachable_code)]
            Ok(())
        }));
    }

    fn spawn_unowned_prefix_gc_loop(&self) {
        if self.unowned_prefix_gc_started.swap(true, Ordering::SeqCst) {
            return;
        }
        // §5.7：无主前缀初始值每 24 小时一轮，与按表 GC 分开限速；不新增配置项。
        const UNOWNED_PREFIX_GC_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
        let objects = self.objects.clone();
        let metadata = self.metadata.clone();
        let transactions = Arc::clone(&self.transactions);
        let pins = Arc::clone(&self.snapshot_pins);
        let metrics = Arc::clone(&self.table_gc);
        let staging = self.attached_staging();
        let retention = self.snapshot_retention;
        let grace = self.orphan_grace_period;
        let margin = self.gc_clock_skew_margin;
        drop(self.background.spawn(async move {
            loop {
                let ctx = GcContext {
                    objects: objects.as_ref(),
                    metadata: metadata.as_ref(),
                    transactions: transactions.as_ref(),
                    pins: pins.as_ref(),
                    now: SystemTime::now(),
                    retention,
                    grace,
                    margin,
                    metrics: Some(metrics.as_ref()),
                    staging: staging.as_deref(),
                    after_list: None,
                    after_listed_objects: None,
                    after_listed_parents: None,
                    fail_delete: None,
                    after_delete: None,
                    after_published: None,
                    after_staging: None,
                    before_leftover_list: None,
                    before_remove_empty_dirs: None,
                    after_remove_empty_dirs: None,
                    after_open_prefix_for_residual: None,
                    after_expired_snapshot_deletes: None,
                    after_stale_manifest_deletes: None,
                };
                let _ = collect_unowned_prefix_gc(&ctx).await;
                tokio::time::sleep(UNOWNED_PREFIX_GC_INTERVAL).await;
            }
            #[allow(unreachable_code)]
            Ok(())
        }));
    }

    fn ddl_executor(&self) -> DdlExecutor<'_> {
        DdlExecutor::new(
            &self.catalog,
            self.metadata.as_ref(),
            self.format.as_ref(),
            self.objects.clone(),
            self.create_max_age,
        )
    }

    /// Return the configured query executor's name.
    pub fn executor_name(&self) -> &'static str {
        self.executor.name()
    }

    /// 进程快照缓存，容量取 `[storage.cache] snapshot_cache_entries`。
    ///
    /// 列存生产路径（[`Self::open_with_storage`]）把同一实例交给
    /// `ColumnarFormat::with_snapshot_cache`，引擎与表格式共用容量和命中 /
    /// 未命中计数。`Engine::open()` 仍是 memory 路径，此时缓存保持为空。
    pub fn snapshot_cache(&self) -> Arc<SnapshotCache> {
        Arc::clone(&self.snapshot_cache)
    }

    /// Snapshot cache hit / miss counters and capacity (storage design §7).
    pub fn snapshot_cache_metrics(&self) -> SnapshotCacheMetrics {
        self.snapshot_cache.metrics()
    }

    /// 表在 `(from, to]` 版本区间内增删的数据文件（存储设计 §3.4
    /// `changes_between`），经引擎的提交器读取已发布的 Snapshot。
    pub async fn changes_between(
        &self,
        table: TableId,
        from: Version,
        to: Version,
    ) -> Result<FileChanges> {
        self.committer.changes_between(table, from, to).await
    }

    /// 查询是否经 DataFusion 直接读 Parquet 数据文件（列存生产路径）。
    pub fn reads_parquet_directly(&self) -> bool {
        self.parquet_scan.is_some()
    }

    /// Parquet 元数据缓存（执行器 `RuntimeEnv` 中的同一实例，容量来自
    /// `[storage.cache].metadata_cache_size`，存储设计 §7）。
    pub fn metadata_cache(&self) -> Arc<CountingMetadataCache> {
        self.executor.metadata_cache()
    }

    /// Parquet 元数据缓存的缓存键查找命中 / 未命中次数、条目数与容量（存储设计 §7）。
    pub fn metadata_cache_metrics(&self) -> MetadataCacheMetrics {
        self.executor.metadata_cache().metrics()
    }

    /// 泄漏 `#`+数字暂存 GC 的累计指标（存储设计 §7.4）。
    pub fn staging_gc(&self) -> Arc<StagingGcMetrics> {
        Arc::clone(&self.staging_gc)
    }

    /// 暂存 GC 指标的一次读数。
    pub fn staging_gc_metrics(&self) -> StagingGcMetricsSnapshot {
        self.staging_gc.snapshot()
    }

    /// 当前表头运维 gauge（提交发布时维护，刮取时不加载 Snapshot）。
    pub fn table_head_gauges(&self) -> Arc<TableHeadGauges> {
        Arc::clone(&self.table_head_gauges)
    }

    /// 完整 S4 按表 GC 指标（按表 GC 完成时维护，刮取时不加载 Snapshot）。
    pub fn table_gc_metrics(&self) -> Arc<TableGcMetrics> {
        Arc::clone(&self.table_gc)
    }

    /// 查询固定 Snapshot 的内存注册表。
    pub fn snapshot_pins(&self) -> Arc<SnapshotPinRegistry> {
        Arc::clone(&self.snapshot_pins)
    }

    /// 引擎使用的对象存储，供测试写入未提交对象。
    #[doc(hidden)]
    pub fn object_store(&self) -> Arc<dyn ObjectStore> {
        self.objects.clone()
    }

    /// Return the configured concurrency limit, queue timeout, and execution timeout, in that order.
    pub fn query_limits(&self) -> (usize, Duration, Duration) {
        (
            self.max_concurrent_queries,
            self.queue_timeout,
            self.query_timeout,
        )
    }

    /// Builds metadata for an empty column-oriented Duplicate table in the given database.
    pub fn duplicate_column_table(id: TableId, db_id: DbId, name: &str) -> TableMeta {
        TableMeta::duplicate_column(id, db_id, name, Vec::new())
    }

    /// 返回绑定到本引擎元数据存储与主密钥提供方的 [`SecretStore`]。
    pub fn secret_store(&self) -> SecretStore<'_> {
        SecretStore::new(self.metadata.as_ref(), self.master_key_provider.as_ref())
    }

    /// 替换引擎及查询执行器的主密钥提供方（供单测注入固定密钥，避免修改环境变量）。
    #[cfg(test)]
    pub(crate) fn with_master_key_provider(mut self, provider: Arc<dyn MasterKeyProvider>) -> Self {
        self.master_key_provider = Arc::clone(&provider);
        self.executor.set_master_key_provider(provider);
        self
    }

    /// Open a trusted process-local session. Dropping it removes it from the process list.
    pub fn open_embedded_session(&self) -> EmbeddedSession<'_> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let state = Arc::new(SessionState::new(id, String::new(), None));
        let mut sessions = self.sessions.lock().unwrap();
        if self.shutting_down.load(Ordering::SeqCst) {
            state.cancel.cancel();
            drop(sessions);
            return EmbeddedSession {
                engine: self,
                id,
                state,
                owns_registration: false,
            };
        }
        sessions.insert(id, String::new());
        EmbeddedSession {
            engine: self,
            id,
            state,
            owns_registration: true,
        }
    }

    /// Execute one statement in a fresh embedded session.
    pub async fn execute_sql(&self, sql: &str) -> Result<QueryOutput> {
        self.open_embedded_session().execute_sql(sql).await
    }

    // The MVP has no CPU fairness between queries. The semaphore only bounds concurrency.
    async fn run_query<T, F: Future<Output = Result<T>>>(
        &self,
        session: &EmbeddedSession<'_>,
        run: impl FnOnce(QueryContext) -> F,
    ) -> Result<T> {
        self.run_admitted(session, Admission::Query, |ctx| {
            run_cancellable(
                ctx.cancel.clone(),
                Instant::from_std(ctx.deadline.unwrap()),
                run(ctx),
            )
        })
        .await
    }

    async fn run_admitted<T, F: Future<Output = Result<T>>>(
        &self,
        session: &EmbeddedSession<'_>,
        admission: Admission,
        run: impl FnOnce(QueryContext) -> F,
    ) -> Result<T> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::internal("engine is shut down"));
        }
        let _load_permit = match admission {
            Admission::Values | Admission::InsertSelect => {
                Some(self.load_slots.try_acquire().map_err(|_| {
                    Error::new(
                        ErrorKind::ResourceExhausted,
                        "server.max_concurrent_loads is full",
                    )
                })?)
            }
            Admission::Query => None,
        };
        let _query_permit = match admission {
            Admission::Query | Admission::InsertSelect => {
                let queue_deadline =
                    Instant::now()
                        .checked_add(self.queue_timeout)
                        .ok_or_else(|| {
                            Error::invalid_argument("queue timeout exceeds the supported deadline")
                        })?;
                let admission_timeout =
                    || Error::new(ErrorKind::Timeout, "query admission timed out");
                // A queued statement also stops waiting when its session closes,
                // so a closed connection does not hold a load slot or a queue place.
                let acquire = timeout_at(queue_deadline, self.query_slots.acquire());
                let permit = tokio::select! {
                    biased;
                    () = session.state.cancel.cancelled() => {
                        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
                    }
                    permit = acquire => permit
                        .map_err(|_| admission_timeout())?
                        .map_err(|_| Error::internal("query admission closed"))?,
                };
                if Instant::now() >= queue_deadline {
                    return Err(admission_timeout());
                }
                Some(permit)
            }
            Admission::Values => None,
        };
        let start = Instant::now();
        let deadline = start.checked_add(self.query_timeout).ok_or_else(|| {
            Error::invalid_argument("query timeout exceeds the supported deadline")
        })?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let cancel = session.state.cancel.child_token();
        let group = SchedulingGroupId::Default;
        {
            let mut queries = self.queries.lock().unwrap();
            if self.shutting_down.load(Ordering::SeqCst) {
                return Err(Error::internal("engine is shut down"));
            }
            queries.insert(
                id,
                RunningQuery {
                    session: session.id,
                    user: session.state.user.clone(),
                    group,
                    start,
                    memory_bytes: None,
                    cancel: cancel.clone(),
                },
            );
        }
        let _registration = QueryRegistration {
            engine: self,
            id,
            cancel: cancel.clone(),
        };
        if let Some(connection) = &session.state.connection {
            connection.set_query_id(id);
        }
        let ctx = QueryContext {
            query_id: id,
            group,
            memory_limit: None,
            memory_limit_percent: Some(self.memory_limit_percent),
            deadline: Some(deadline.into_std()),
            cancel: cancel.clone(),
            snapshots: Arc::default(),
        };

        run(ctx).await
    }

    fn kill_query(&self, id: u64) -> Result<QueryOutput> {
        let cancel = self
            .queries
            .lock()
            .unwrap()
            .get(&id)
            .map(|query| query.cancel.clone())
            .ok_or_else(|| Error::invalid_argument(format!("query {id} is not running")))?;
        cancel.cancel();
        Ok(command_complete())
    }

    fn processlist(&self) -> Result<QueryOutput> {
        let mut sessions = self.sessions.lock().unwrap().clone();
        let queries = self.queries.lock().unwrap();
        let mut session_ids = Vec::new();
        let mut query_ids = Vec::new();
        let mut groups = Vec::new();
        let mut states = Vec::new();
        let mut elapsed_seconds = Vec::new();
        let mut memory_bytes = Vec::new();
        let mut users = Vec::new();
        for (&id, query) in queries.iter() {
            // Sessions with a running row are not also listed as Idle.
            sessions.remove(&query.session);
            users.push(query.user.clone());
            session_ids.push(query.session);
            query_ids.push(Some(id));
            groups.push(Some(match query.group {
                SchedulingGroupId::Default => "default",
                SchedulingGroupId::Background => "background",
            }));
            states.push(if query.cancel.is_cancelled() {
                "Cancelling"
            } else {
                "Running"
            });
            elapsed_seconds.push(Some(query.start.elapsed().as_secs()));
            memory_bytes.push(query.memory_bytes);
        }
        for (id, user) in sessions {
            session_ids.push(id);
            query_ids.push(None);
            groups.push(None);
            states.push("Idle");
            elapsed_seconds.push(None);
            memory_bytes.push(None);
            users.push(user);
        }
        drop(queries);
        rows(RecordBatch::try_from_iter([
            ("SessionId", Arc::new(UInt64Array::from(session_ids)) as _),
            ("QueryId", Arc::new(UInt64Array::from(query_ids)) as _),
            ("Group", Arc::new(StringArray::from(groups)) as _),
            ("State", Arc::new(StringArray::from(states)) as _),
            ("Time", Arc::new(UInt64Array::from(elapsed_seconds)) as _),
            (
                "MemoryBytes",
                Arc::new(UInt64Array::from(memory_bytes)) as _,
            ),
            ("User", Arc::new(StringArray::from(users)) as _),
        ]))
    }

    fn protocol_session(&self, session: &SessionHandle) -> Result<Arc<SessionState>> {
        self.protocol_sessions
            .lock()
            .unwrap()
            .get(&session.id)
            .cloned()
            .ok_or_else(|| Error::invalid_argument(format!("session {} is not open", session.id)))
    }

    async fn select_session_database(&self, state: &SessionState, name: &str) -> Result<()> {
        let name = if matches_schema_name(name) {
            INFORMATION_SCHEMA_NAME
        } else if name.contains(":::") {
            name
        } else {
            self.database(name).await?;
            name
        };
        *state.database.lock().unwrap() = Some(name.to_owned());
        Ok(())
    }

    async fn database(&self, name: &str) -> Result<DatabaseMeta> {
        self.catalog.database_by_name(name).await?.ok_or_else(|| {
            Error::new(
                ErrorKind::DatabaseNotFound,
                format!("database '{name}' not found"),
            )
        })
    }

    async fn truncate(&self, id: TableId, txn: TxnId) -> Result<()> {
        let not_found = || {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table {} not found", id.0),
            )
        };
        let table = self.catalog.get_table(id).await?.ok_or_else(not_found)?;
        let raw = self
            .metadata
            .get(table_head_key(id).as_slice(), ReadOptions::default())
            .await
            .map_err(|error| {
                Error::internal(format!("could not read table head for TRUNCATE: {error}"))
            })?
            .ok_or_else(not_found)?;
        let head = decode_table_head(&raw)?;
        let pending = PendingCommit {
            txn,
            base_version: head.version,
            expected_schema_version: table.schema_version,
            expected_data_epoch: head.data_epoch,
            op: CommitOp::Truncate,
            stats: Default::default(),
        };
        match self
            .committer
            .commit(id, pending, CommitExtras::default())
            .await?
        {
            CommitOutcome::Committed(_) => Ok(()),
            CommitOutcome::PreconditionFailed { .. } => {
                Err(Error::conflict("TRUNCATE precondition failed"))
            }
        }
    }
}

async fn run_cancellable<T>(
    cancel: CancellationToken,
    deadline: Instant,
    run: impl Future<Output = Result<T>>,
) -> Result<T> {
    let execution = async {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::new(ErrorKind::Cancelled, "query cancelled")),
            result = run => result,
        }
    };
    tokio::pin!(execution);
    let timer = sleep_until(deadline);
    tokio::pin!(timer);
    poll_fn(|cx| {
        // Check the clock even if Tokio has yet to wake the deadline timer.
        if Instant::now() >= deadline || timer.as_mut().poll(cx).is_ready() {
            cancel.cancel();
            Poll::Ready(Err(Error::new(
                ErrorKind::Timeout,
                "query execution timed out",
            )))
        } else {
            execution.as_mut().poll(cx)
        }
    })
    .await
}

impl EmbeddedSession<'_> {
    /// Return this process-local session's identifier.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Parse and execute one SQL statement using this session's current database.
    ///
    /// 查询计数由 MySQL 协议在语句终态写入。这里不记 `ferrolap_queries_total`，
    /// 嵌入式调用因此不会被标成 `protocol=mysql`。`INSERT` 的导入计数仍在语句返回时写入。
    pub async fn execute_sql(&self, sql: &str) -> Result<QueryOutput> {
        // M9-6B：本语句内的 Iceberg 缓存 / 裁剪计数归入本 Engine 的 OpsMetrics。
        let result = ferrolap_query::iceberg::cache::with_ops_metrics(
            Arc::clone(&self.engine.ops),
            self.execute_sql_inner(sql),
        )
        .await;
        if ferrolap_sql::statement_kind(sql) == StmtKind::Insert {
            let load_status = match &result {
                Ok(_) => LoadStatus::Success,
                Err(error) => LoadStatus::from_error_kind(error.kind()),
            };
            self.engine
                .ops
                .record_load_request(LoadJob::Insert, load_status);
        }
        result
    }

    async fn execute_sql_inner(&self, sql: &str) -> Result<QueryOutput> {
        if self.engine.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::internal("engine is shut down"));
        }
        let mut statements = parse_statements(sql)?;
        if statements.is_empty() {
            return Err(Error::parse("expected a SQL statement"));
        }
        if statements.len() != 1 {
            return Err(Error::unsupported(
                "multiple SQL statements per request are not implemented in M2",
            ));
        }
        let statement = statements.pop().unwrap();
        // MySQL diagnostics: replace the previous statement's warnings unless this
        // statement is SHOW WARNINGS (which only reads them).
        if !preserves_session_warnings(&statement) {
            self.state.last_warnings.lock().unwrap().clear();
        }
        // Control statements remain available while all query slots are occupied.
        let statement = match statement {
            ParsedStatement::Sql(ast) => match *ast {
                Statement::ShowProcessList { full } => {
                    return if self.state.connection.is_some() {
                        self.engine.protocol_processlist(full)
                    } else {
                        self.engine.processlist()
                    };
                }
                // MVP §6.7: transaction statements are accepted, but every
                // statement still commits on its own; ROLLBACK undoes nothing.
                Statement::StartTransaction {
                    modes,
                    transaction:
                        None | Some(BeginTransactionKind::Transaction | BeginTransactionKind::Work),
                    modifier: None,
                    statements,
                    exception: None,
                    has_end_keyword: false,
                    ..
                } if modes.is_empty() && statements.is_empty() => return Ok(command_complete()),
                Statement::Commit {
                    chain: false,
                    end: false,
                    modifier: None,
                }
                | Statement::Rollback {
                    chain: false,
                    savepoint: None,
                } => return Ok(command_complete()),
                Statement::StartTransaction { .. }
                | Statement::Commit { .. }
                | Statement::Rollback { .. }
                | Statement::Savepoint { .. }
                | Statement::ReleaseSavepoint { .. } => {
                    return Err(Error::unsupported(
                        "only plain BEGIN / START TRANSACTION / COMMIT / ROLLBACK are accepted in phase 0, and each statement commits independently",
                    ));
                }
                Statement::Kill { modifier, id } => {
                    if let Some(connection) = &self.state.connection {
                        return self.engine.kill_connection(
                            connection.id(),
                            modifier.unwrap_or(KillType::Connection),
                            &id.to_string(),
                        );
                    }
                    if matches!(modifier, None | Some(KillType::Query)) {
                        return self.engine.kill_query(id);
                    }
                    ParsedStatement::Sql(ast)
                }
                Statement::Update(update) => {
                    return self
                        .engine
                        .run_admitted(self, Admission::Values, |ctx| {
                            Box::pin(self.update(update, ctx))
                        })
                        .await;
                }
                Statement::Delete(delete) => {
                    return self
                        .engine
                        .run_admitted(self, Admission::Values, |ctx| {
                            Box::pin(self.delete(delete, ctx))
                        })
                        .await;
                }
                Statement::Insert(insert) => {
                    if insert.replace_into {
                        return self
                            .engine
                            .run_admitted(self, Admission::Values, |ctx| {
                                Box::pin(self.replace_into(insert, ctx))
                            })
                            .await;
                    }
                    let admission = insert_admission(&insert);
                    return self
                        .engine
                        .run_admitted(self, admission, |ctx| {
                            Box::pin(self.insert(insert, None, ctx))
                        })
                        .await;
                }
                _ => ParsedStatement::Sql(ast),
            },
            ParsedStatement::InsertWithLabel { insert, label } => {
                let admission = insert_admission(&insert);
                return self
                    .engine
                    .run_admitted(self, admission, |ctx| {
                        Box::pin(self.insert(*insert, Some(label), ctx))
                    })
                    .await;
            }
            ddl => ddl,
        };
        // Box 避免把 dispatch 的大 future 再嵌入收集器的 future，导致测试线程栈溢出。
        let (result, warnings) = ferrolap_query::collect_statement_warnings(Box::pin(
            self.engine
                .run_query(self, |ctx| self.dispatch(statement, ctx)),
        ))
        .await;
        if result.is_ok() && !warnings.is_empty() {
            // M9-4B：查询期间产生的警告（如 information_schema 跳过不可达外部目录）
            // 写入会话诊断区，供 SHOW WARNINGS 读取。
            let mut last = self.state.last_warnings.lock().unwrap();
            last.extend(
                warnings
                    .into_iter()
                    .map(|message| variables::SessionWarning {
                        level: "Warning".to_owned(),
                        // 外部目录不可达或列举失败属于执行期一般性失败，不是“尚不支持”，
                        // 使用 1105（ER_UNKNOWN_ERROR，HY000）而不是 1235。
                        code: 1105,
                        message,
                    }),
            );
        }
        result
    }

    async fn dispatch(&self, statement: ParsedStatement, ctx: QueryContext) -> Result<QueryOutput> {
        let engine = self.engine;
        let current = self.state.database.lock().unwrap().clone();
        match statement {
            ParsedStatement::Ddl(ferrolap_catalog::Ddl::AdminCompactTable { name }) => {
                self.admin_compact(name).await
            }
            ParsedStatement::Ddl(ferrolap_catalog::Ddl::CreateSecret {
                name,
                if_not_exists,
                payload,
            }) => {
                engine
                    .secret_store()
                    .create_secret(&name, &payload, if_not_exists)
                    .await?;
                Ok(command_complete())
            }
            ParsedStatement::Ddl(ferrolap_catalog::Ddl::DropSecret { name, if_exists }) => {
                engine.secret_store().drop_secret(&name, if_exists).await?;
                Ok(command_complete())
            }
            ParsedStatement::Ddl(ddl) => {
                if let ferrolap_catalog::Ddl::CreateDatabase {
                    name,
                    if_not_exists,
                } = &ddl
                    && matches_schema_name(name)
                {
                    if *if_not_exists {
                        return Ok(command_complete());
                    }
                    return Err(Error::already_exists(
                        AlreadyExistsTarget::Database,
                        format!("database '{name}' already exists"),
                    ));
                }
                if let ferrolap_catalog::Ddl::DropDatabase {
                    name, if_exists, ..
                } = &ddl
                {
                    // Prefer the virtual schema. Drop an exact-name user database if one
                    // exists; otherwise refuse to drop the virtual schema.
                    if matches_schema_name(name)
                        && engine.catalog.database_by_name(name).await?.is_none()
                    {
                        if *if_exists {
                            return Ok(command_complete());
                        }
                        return Err(Error::new(
                            ErrorKind::DatabaseNotFound,
                            format!("database '{name}' not found"),
                        ));
                    }
                }
                // CREATE VIEW validates under the catalog's name claim, so an
                // invalid CREATE OR REPLACE leaves the previous definition in place.
                let validator = ViewValidation {
                    executor: &engine.executor,
                    source: QueryCatalog {
                        catalog: &engine.catalog,
                        metadata: engine.metadata.as_ref(),
                        format: engine.format.as_ref(),
                        objects: engine.objects.clone(),
                        parquet_scan: engine.parquet_scan,
                        snapshot_pins: Some(std::sync::Arc::clone(&engine.snapshot_pins)),
                    },
                };
                let drop_external = match &ddl {
                    ferrolap_catalog::Ddl::DropExternalCatalog { name, .. } => Some(name.clone()),
                    _ => None,
                };
                let executor = engine.ddl_executor().with_view_validator(&validator);
                if let DdlOutcome::TruncateTarget(Some(id)) =
                    executor.execute(ddl, current.as_deref()).await?
                {
                    engine.truncate(id, TxnId(ctx.query_id)).await?;
                }
                // M9-2C §4.2: DROP EXTERNAL CATALOG immediately clears that catalog's cache.
                if let Some(name) = drop_external {
                    ferrolap_query::iceberg::invalidate_catalog(&name);
                }
                Ok(command_complete())
            }
            ParsedStatement::ShowTableStatus(show) => {
                list_show_table_status(engine, current.as_deref(), show).await
            }
            ParsedStatement::ShowExternalCatalogs => {
                let mut rows = engine.catalog.list_external_catalogs().await?;
                rows.sort_by(|a, b| a.name.cmp(&b.name));
                let names_list = rows.into_iter().map(|meta| meta.name).collect();
                names("Catalog", names_list)
            }
            ParsedStatement::ShowLoad(show) => {
                show::show_load(engine, current.as_deref(), show).await
            }
            ParsedStatement::InsertWithLabel { .. } => {
                unreachable!("INSERT WITH LABEL is dispatched before run_query")
            }
            ParsedStatement::ShowSecrets => {
                let secrets = engine.secret_store().list_secrets().await?;
                let names_col: Vec<String> = secrets.iter().map(|s| s.name.clone()).collect();
                let kinds_col: Vec<String> = secrets.iter().map(|s| s.kind.to_string()).collect();
                let created_col: Vec<i64> =
                    secrets.iter().map(|s| s.created_at_ms as i64).collect();
                let key_ids_col: Vec<String> = secrets.iter().map(|s| s.key_id.clone()).collect();
                rows(RecordBatch::try_from_iter([
                    ("name", Arc::new(StringArray::from(names_col)) as _),
                    ("kind", Arc::new(StringArray::from(kinds_col)) as _),
                    (
                        "created_at",
                        Arc::new(arrow::array::Int64Array::from(created_col)) as _,
                    ),
                    ("key_id", Arc::new(StringArray::from(key_ids_col)) as _),
                ]))
            }
            ParsedStatement::RoutineLoad(stmt) => {
                routine_load::execute_routine_load(engine, current.as_deref(), stmt).await
            }
            ParsedStatement::ShowComputeNodes => show::show_compute_nodes(engine).await,
            ParsedStatement::Sql(ast) => match *ast {
                Statement::Use(Use::Object(name)) => {
                    // USE database, or USE catalog.namespace for an external catalog.
                    let selected = match name.0.as_slice() {
                        [part] => {
                            let name = part
                                .as_ident()
                                .ok_or_else(|| {
                                    Error::invalid_argument("expected a single database name")
                                })?
                                .value
                                .as_str();
                            name.to_owned()
                        }
                        [catalog, namespace] => {
                            let catalog = catalog
                                .as_ident()
                                .ok_or_else(|| {
                                    Error::invalid_argument("expected an external catalog name")
                                })?
                                .value
                                .clone();
                            let namespace = namespace
                                .as_ident()
                                .ok_or_else(|| {
                                    Error::invalid_argument("expected an external namespace name")
                                })?
                                .value
                                .clone();
                            let meta = engine
                                .catalog
                                .get_external_catalog(&catalog)
                                .await?
                                .ok_or_else(|| {
                                    Error::new(
                                        ErrorKind::DatabaseNotFound,
                                        format!("external catalog '{catalog}' not found"),
                                    )
                                })?;
                            // M9-4B：只含 credential 的 REST 目录在访问时报同一错误。
                            ferrolap_query::iceberg::check_rest_auth(&meta)?;
                            format!("{catalog}:::{namespace}")
                        }
                        _ => {
                            return Err(Error::invalid_argument(
                                "expected USE database or USE catalog.namespace",
                            ));
                        }
                    };
                    engine
                        .select_session_database(&self.state, &selected)
                        .await?;
                    Ok(command_complete())
                }

                Statement::ShowDatabases {
                    terse: false,
                    history: false,
                    show_options,
                } if plain_show(&show_options) => {
                    let mut names_list: Vec<String> = engine
                        .catalog
                        .list_databases()
                        .await?
                        .into_iter()
                        .map(|db| db.name)
                        .collect();
                    names_list.push(INFORMATION_SCHEMA_NAME.to_owned());
                    names_list.sort();
                    names("Database", names_list)
                }
                // M9-5C：`SHOW {DATABASES | SCHEMAS} {FROM | IN} <catalog>` 列出外部目录的单级命名空间。
                Statement::ShowDatabases {
                    terse: false,
                    history: false,
                    show_options,
                }
                | Statement::ShowSchemas {
                    terse: false,
                    history: false,
                    show_options,
                } if external_show_databases_catalog(&show_options).is_some() => {
                    let catalog =
                        external_show_databases_catalog(&show_options).expect("guard checked Some");
                    // 内部库与 information_schema 保持现有 Unsupported 行为。
                    let external = engine.catalog.get_external_catalog(&catalog).await?;
                    if external.is_none() {
                        let internal = catalog.eq_ignore_ascii_case(INFORMATION_SCHEMA_NAME)
                            || engine
                                .catalog
                                .list_databases()
                                .await?
                                .iter()
                                .any(|db| db.name == catalog);
                        if internal {
                            return Err(Error::unsupported(
                                "statement is not implemented in the M2 session",
                            ));
                        }
                    }
                    let namespaces = ferrolap_query::iceberg::list_external_namespaces(
                        &engine.catalog,
                        &catalog,
                    )
                    .await?;
                    names("Database", namespaces)
                }
                Statement::ShowTables {
                    terse: false,
                    history: false,
                    extended: false,
                    full,
                    external: false,
                    mut show_options,
                } => match show_tables_target(current.as_deref(), &mut show_options)? {
                    ShowTablesTarget::Internal(db_name) => {
                        list_show_tables(engine, &db_name, full).await
                    }
                    ShowTablesTarget::External { catalog, namespace } => {
                        let mut tables = ferrolap_query::iceberg::list_external_tables(
                            &engine.catalog,
                            &catalog,
                            &namespace,
                        )
                        .await?;
                        tables.sort();
                        let column = format!("Tables_in_{catalog}.{namespace}");
                        if full {
                            names_with_types(
                                &column,
                                tables
                                    .into_iter()
                                    .map(|name| (name, "BASE TABLE".to_owned()))
                                    .collect(),
                            )
                        } else {
                            names(&column, tables)
                        }
                    }
                },
                Statement::ExplainTable {
                    describe_alias: DescribeAlias::Desc | DescribeAlias::Describe,
                    hive_format: None,
                    has_table_keyword: false,
                    table_name,
                } => {
                    if let Some(schema) = engine
                        .external_show_schema(current.as_deref(), &table_name)
                        .await?
                    {
                        show::external_columns(&schema, false)
                    } else {
                        engine
                            .show_columns_target(current.as_deref(), &table_name)
                            .await?
                            .columns(false)
                    }
                }
                Statement::ShowColumns {
                    extended: false,
                    full,
                    mut show_options,
                } => {
                    let table_name = show_options
                        .show_in
                        .take()
                        .and_then(|parent| parent.parent_name);
                    let table_name = table_name
                        .filter(|_| plain_show(&show_options))
                        .ok_or_else(|| {
                            Error::unsupported("expected SHOW [FULL] COLUMNS FROM table")
                        })?;
                    if let Some(schema) = engine
                        .external_show_schema(current.as_deref(), &table_name)
                        .await?
                    {
                        show::external_columns(&schema, full)
                    } else {
                        engine
                            .show_columns_target(current.as_deref(), &table_name)
                            .await?
                            .columns(full)
                    }
                }
                Statement::ShowCreate {
                    obj_type: ShowCreateObject::Table,
                    obj_name,
                } => {
                    if engine
                        .external_show_schema(current.as_deref(), &obj_name)
                        .await?
                        .is_some()
                    {
                        return Err(Error::unsupported(
                            "SHOW CREATE TABLE for an external table is unsupported",
                        ));
                    }
                    show::create_table(&engine.show_table(current.as_deref(), &obj_name).await?)
                }
                Statement::ShowVariables { global, filter, .. } => {
                    variables::show(&self.state.variables.lock().unwrap(), global, filter)
                }
                Statement::ShowVariable { variable } if is_show_warnings(&variable) => {
                    variables::show_warnings(&self.state.last_warnings.lock().unwrap())
                }
                Statement::Set(set) => {
                    let mut vars = self.state.variables.lock().unwrap();
                    let mut warnings = self.state.last_warnings.lock().unwrap();
                    variables::set(&mut vars, set, &mut warnings)
                }
                statement @ (Statement::Query(_) | Statement::Explain { .. }) => {
                    // S1-E6：仅在内部开关启用时尝试分布式路径；默认分支保持原样（并行 M9-3B 友好）。
                    // 取消令牌必须用本语句的 ctx.cancel（与 kill_query / run_admitted 同一枚），
                    // 不能另开 session 子 token，否则 KILL QUERY 取消不到分布式 fragment。
                    if let Statement::Query(_) = &statement
                        && engine.distributed_sql_runtime().is_some()
                        && let Some(output) = distributed_sql::try_distributed_query(
                            engine,
                            &statement,
                            current.as_deref(),
                            ctx.cancel.clone(),
                        )
                        .await?
                    {
                        return Ok(output);
                    }
                    let variables = self.state.variables.lock().unwrap().clone();
                    // Boxed so the dispatch future does not inline the whole planner.
                    let (schema, stream) = Box::pin(engine.executor.execute_sql_with_variables(
                        statement,
                        ctx,
                        current.as_deref(),
                        QueryCatalog {
                            catalog: &engine.catalog,
                            metadata: engine.metadata.as_ref(),
                            format: engine.format.as_ref(),
                            objects: engine.objects.clone(),
                            parquet_scan: engine.parquet_scan,
                            snapshot_pins: Some(std::sync::Arc::clone(&engine.snapshot_pins)),
                        },
                        variables,
                    ))
                    .await?;
                    Ok(QueryOutput::Rows { schema, stream })
                }
                _ => Err(Error::unsupported(
                    "statement is not implemented in the M2 session",
                )),
            },
        }
    }

    async fn prepare_sql(&self, sql: &str) -> Result<PreparedInfo> {
        ferrolap_query::iceberg::cache::with_ops_metrics(
            Arc::clone(&self.engine.ops),
            self.prepare_sql_inner(sql),
        )
        .await
    }

    async fn prepare_sql_inner(&self, sql: &str) -> Result<PreparedInfo> {
        if self.engine.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::internal("engine is shut down"));
        }
        let mut statements = parse_statements(sql)?;
        if statements.is_empty() {
            return Err(Error::parse("expected a SQL statement"));
        }
        if statements.len() != 1 {
            return Err(Error::unsupported(
                "multiple SQL statements per request are not implemented in M2",
            ));
        }
        let statement = match statements.pop().unwrap() {
            ParsedStatement::Sql(ast) => match *ast {
                statement @ Statement::Query(_) => statement,
                _ => {
                    return Err(Error::unsupported(
                        "prepared statements currently accept SELECT only",
                    ));
                }
            },
            ParsedStatement::Ddl(_)
            | ParsedStatement::ShowTableStatus(_)
            | ParsedStatement::ShowExternalCatalogs
            | ParsedStatement::ShowLoad(_)
            | ParsedStatement::InsertWithLabel { .. }
            | ParsedStatement::ShowSecrets
            | ParsedStatement::RoutineLoad(_)
            | ParsedStatement::ShowComputeNodes => {
                return Err(Error::unsupported(
                    "prepared statements currently accept SELECT only",
                ));
            }
        };
        let plan = self
            .engine
            .run_query(self, |ctx| {
                let current = self.state.database.lock().unwrap().clone();
                let variables = self.state.variables.lock().unwrap().clone();
                let engine = self.engine;
                async move {
                    engine
                        .executor
                        .prepare_sql_with_variables(
                            statement,
                            ctx,
                            current.as_deref(),
                            QueryCatalog {
                                catalog: &engine.catalog,
                                metadata: engine.metadata.as_ref(),
                                format: engine.format.as_ref(),
                                objects: engine.objects.clone(),
                                parquet_scan: engine.parquet_scan,
                                snapshot_pins: Some(std::sync::Arc::clone(&engine.snapshot_pins)),
                            },
                            variables,
                        )
                        .await
                }
            })
            .await?;
        let param_count = plan.param_count();
        let columns = plan.result_schema();
        let mut cache = self.state.prepared.lock().unwrap();
        if cache.next_id == 0 {
            return Err(Error::internal("prepared statement id space exhausted"));
        }
        let id = cache.next_id;
        // wrapping_add: when ids wrap to 0, the next prepare hits the exhausted check.
        cache.next_id = cache.next_id.wrapping_add(1);
        cache.plans.insert(id, plan);
        Ok(PreparedInfo {
            id: StmtId(id),
            param_count,
            columns,
        })
    }

    async fn execute_prepared_sql(
        &self,
        id: StmtId,
        params: Vec<ScalarParam>,
    ) -> Result<QueryOutput> {
        ferrolap_query::iceberg::cache::with_ops_metrics(
            Arc::clone(&self.engine.ops),
            self.execute_prepared_sql_inner(id, params),
        )
        .await
    }

    async fn execute_prepared_sql_inner(
        &self,
        id: StmtId,
        params: Vec<ScalarParam>,
    ) -> Result<QueryOutput> {
        if self.engine.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::internal("engine is shut down"));
        }
        let plan = self
            .state
            .prepared
            .lock()
            .unwrap()
            .plans
            .get(&id.0)
            .cloned()
            .ok_or_else(|| {
                Error::invalid_argument(format!("unknown prepared statement id {}", id.0))
            })?;
        let prepared_params = params.into_iter().map(to_prepared_param).collect();
        let (schema, stream) = self
            .engine
            .run_query(self, |ctx| {
                let current = self.state.database.lock().unwrap().clone();
                let variables = self.state.variables.lock().unwrap().clone();
                let engine = self.engine;
                async move {
                    engine
                        .executor
                        .execute_prepared_with_variables(
                            &plan,
                            prepared_params,
                            ctx,
                            current.as_deref(),
                            variables,
                        )
                        .await
                }
            })
            .await?;
        Ok(QueryOutput::Rows { schema, stream })
    }

    fn close_prepared_sql(&self, id: StmtId) {
        self.state.prepared.lock().unwrap().plans.remove(&id.0);
    }
}

impl EmbeddedSession<'_> {
    async fn admin_compact(&self, name: ferrolap_catalog::TableName) -> Result<QueryOutput> {
        let current = self.state.database.lock().unwrap().clone();
        let database = name
            .database
            .as_deref()
            .or(current.as_deref())
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
        let meta = self
            .engine
            .catalog
            .table_by_name(self.engine.database(database).await?.id, &name.table)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::TableNotFound,
                    format!("table '{database}.{}' not found", name.table),
                )
            })?;
        let started = self.engine.start_data_compaction(&meta).await?;
        let (status, txn, message) = match started {
            crate::DataCompactionStart::Started { txn_id } => (
                "STARTED",
                txn_id.0.to_string(),
                "compaction started".to_owned(),
            ),
            crate::DataCompactionStart::AlreadyRunning { txn_id } => (
                "RUNNING",
                txn_id.0.to_string(),
                "compaction already running on this table".to_owned(),
            ),
            crate::DataCompactionStart::NotNeeded => {
                ("OK", String::new(), "no compaction needed".to_owned())
            }
        };
        rows(RecordBatch::try_from_iter([
            (
                "Status",
                Arc::new(arrow::array::StringArray::from(vec![status])) as _,
            ),
            (
                "TxnId",
                Arc::new(arrow::array::StringArray::from(vec![txn.as_str()])) as _,
            ),
            (
                "Message",
                Arc::new(arrow::array::StringArray::from(vec![message.as_str()])) as _,
            ),
        ]))
    }
}

fn insert_admission(insert: &sqlparser::ast::Insert) -> Admission {
    if insert.source.as_ref().is_some_and(|query| {
        let mut body = query.body.as_ref();
        while let SetExpr::Query(query) = body {
            body = query.body.as_ref();
        }
        matches!(body, SetExpr::Values(_))
    }) {
        Admission::Values
    } else {
        Admission::InsertSelect
    }
}

fn database_name(name: &ObjectName) -> Result<&str> {
    match name.0.as_slice() {
        [part] => part.as_ident().map(|ident| ident.value.as_str()),
        _ => None,
    }
    .ok_or_else(|| Error::invalid_argument("expected a single database name"))
}

fn preserves_session_warnings(statement: &ParsedStatement) -> bool {
    match statement {
        ParsedStatement::Sql(ast) => match ast.as_ref() {
            Statement::ShowVariable { variable } => is_show_warnings(variable),
            _ => false,
        },
        _ => false,
    }
}

fn is_show_warnings(variable: &[Ident]) -> bool {
    matches!(
        variable,
        [name] if name.value.eq_ignore_ascii_case("WARNINGS")
    )
}

fn plain_show(options: &ShowStatementOptions) -> bool {
    options.show_in.is_none()
        && options.starts_with.is_none()
        && options.limit.is_none()
        && options.limit_from.is_none()
        && options.filter_position.is_none()
}

fn command_complete() -> QueryOutput {
    QueryOutput::Affected {
        rows: 0,
        last_insert_id: None,
        warnings: 0,
    }
}

/// M9-5C：`SHOW {DATABASES | SCHEMAS} {FROM | IN} <catalog>` 中的单个目录名。
///
/// 带 `LIKE` / `WHERE` 等其他选项、带父类型限定或多段名时返回 `None`，交给既有分支，
/// 保持现有行为。
fn external_show_databases_catalog(options: &ShowStatementOptions) -> Option<String> {
    let show_in = options.show_in.as_ref()?;
    if show_in.parent_type.is_some()
        || options.starts_with.is_some()
        || options.limit.is_some()
        || options.limit_from.is_some()
        || options.filter_position.is_some()
    {
        return None;
    }
    let name = show_in.parent_name.as_ref()?;
    let [part] = name.0.as_slice() else {
        return None;
    };
    part.as_ident().map(|ident| ident.value.clone())
}

/// `SHOW TABLES` 的目标：内部库，或外部目录的命名空间（M9-4B）。
enum ShowTablesTarget {
    Internal(String),
    External { catalog: String, namespace: String },
}

/// 解析 `SHOW TABLES [{FROM | IN} ...]`：`FROM <catalog>.<namespace>` 指向外部
/// 命名空间；无 `FROM` 且会话经 `USE <catalog>.<namespace>` 选中外部命名空间时同理。
fn show_tables_target(
    current: Option<&str>,
    options: &mut ShowStatementOptions,
) -> Result<ShowTablesTarget> {
    if let Some(show_in) = options.show_in.as_ref()
        && show_in.parent_type.is_none()
        && let Some(name) = show_in.parent_name.as_ref()
        && let [catalog, namespace] = name.0.as_slice()
    {
        let part = |p: &sqlparser::ast::ObjectNamePart| -> Result<String> {
            p.as_ident()
                .map(|ident| ident.value.clone())
                .ok_or_else(|| Error::invalid_argument("expected a single database name"))
        };
        let target = ShowTablesTarget::External {
            catalog: part(catalog)?,
            namespace: part(namespace)?,
        };
        options.show_in.take();
        if !plain_show(options) {
            return Err(Error::unsupported(
                "statement is not implemented in the M2 session",
            ));
        }
        return Ok(target);
    }
    let db_name = show_tables_database(current, options)?;
    if let Some((catalog, namespace)) = db_name.split_once(":::") {
        return Ok(ShowTablesTarget::External {
            catalog: catalog.to_owned(),
            namespace: namespace.to_owned(),
        });
    }
    Ok(ShowTablesTarget::Internal(db_name))
}

fn show_tables_database(
    current: Option<&str>,
    options: &mut ShowStatementOptions,
) -> Result<String> {
    let from_db = match options.show_in.take() {
        None => None,
        Some(show_in) => {
            // SHOW [FULL] TABLES FROM|IN <db>. Other parent-type forms stay
            // unimplemented.
            if show_in.parent_type.is_some() {
                return Err(Error::unsupported(
                    "statement is not implemented in the M2 session",
                ));
            }
            let name = show_in.parent_name.ok_or_else(|| {
                Error::unsupported("statement is not implemented in the M2 session")
            })?;
            Some(database_name(&name)?.to_owned())
        }
    };
    if !plain_show(options) {
        return Err(Error::unsupported(
            "statement is not implemented in the M2 session",
        ));
    }
    match from_db {
        Some(name) => Ok(name),
        None => current
            .map(str::to_owned)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected")),
    }
}

async fn list_show_tables(engine: &Engine, db_name: &str, full: bool) -> Result<QueryOutput> {
    if matches_schema_name(db_name) {
        let table_names = show_table_names();
        let column = format!("Tables_in_{INFORMATION_SCHEMA_NAME}");
        if full {
            names_with_types(
                &column,
                table_names
                    .into_iter()
                    .map(|name| (name, "VIEW".to_owned()))
                    .collect(),
            )
        } else {
            names(&column, table_names)
        }
    } else {
        let db = engine.database(db_name).await?;
        let table_names: Vec<String> = engine
            .catalog
            .list_tables(db.id)
            .await?
            .into_iter()
            .map(|table| table.name)
            .collect();
        let column = format!("Tables_in_{}", db.name);
        if full {
            names_with_types(
                &column,
                table_names
                    .into_iter()
                    .map(|name| (name, "BASE TABLE".to_owned()))
                    .collect(),
            )
        } else {
            names(&column, table_names)
        }
    }
}

async fn list_show_table_status(
    engine: &Engine,
    current: Option<&str>,
    show: ShowTableStatus,
) -> Result<QueryOutput> {
    let db_name = match show.database {
        Some(name) => database_name(&name)?.to_owned(),
        None => current
            .map(str::to_owned)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?,
    };

    let mut table_names: Vec<String> = if matches_schema_name(&db_name) {
        show_table_names()
    } else {
        let db = engine.database(&db_name).await?;
        engine
            .catalog
            .list_tables(db.id)
            .await?
            .into_iter()
            .map(|table| table.name)
            .collect()
    };

    if let Some(pattern) = show.like.as_deref() {
        let names = StringArray::from(table_names.clone());
        let keep = like(&names, &StringArray::new_scalar(pattern))
            .map_err(|error| Error::internal(format!("SHOW TABLE STATUS LIKE: {error}")))?;
        let filtered = filter(&names, &keep)
            .map_err(|error| Error::internal(format!("SHOW TABLE STATUS LIKE: {error}")))?;
        let filtered = filtered
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| Error::internal("SHOW TABLE STATUS LIKE filter type"))?;
        table_names = filtered
            .iter()
            .map(|value| value.unwrap_or_default().to_owned())
            .collect();
    }

    show_table_status_rows(table_names)
}

/// Build the MySQL `SHOW TABLE STATUS` column shape.
///
/// Values follow `information_schema.tables`: Engine and size fields are NULL,
/// Comment is an empty string. Do not invent engine names or sizes.
fn show_table_status_rows(table_names: Vec<String>) -> Result<QueryOutput> {
    let n = table_names.len();
    let null_i64 = Arc::new(Int64Array::from(vec![None; n])) as ArrayRef;
    let null_str = Arc::new(StringArray::from(vec![None::<&str>; n])) as ArrayRef;
    let empty_comment = Arc::new(StringArray::from(vec![""; n])) as ArrayRef;
    let names = Arc::new(StringArray::from(table_names)) as ArrayRef;
    rows(RecordBatch::try_from_iter_with_nullable([
        ("Name", names, false),
        ("Engine", Arc::clone(&null_str), true),
        ("Version", Arc::clone(&null_i64), true),
        ("Row_format", Arc::clone(&null_str), true),
        ("Rows", Arc::clone(&null_i64), true),
        ("Avg_row_length", Arc::clone(&null_i64), true),
        ("Data_length", Arc::clone(&null_i64), true),
        ("Max_data_length", Arc::clone(&null_i64), true),
        ("Index_length", Arc::clone(&null_i64), true),
        ("Data_free", Arc::clone(&null_i64), true),
        ("Auto_increment", Arc::clone(&null_i64), true),
        ("Create_time", Arc::clone(&null_str), true),
        ("Update_time", Arc::clone(&null_str), true),
        ("Check_time", Arc::clone(&null_str), true),
        ("Collation", Arc::clone(&null_str), true),
        ("Checksum", Arc::clone(&null_i64), true),
        ("Create_options", Arc::clone(&null_str), true),
        ("Comment", empty_comment, false),
    ]))
}

fn names(column: &str, values: Vec<String>) -> Result<QueryOutput> {
    rows(RecordBatch::try_from_iter([(
        column,
        Arc::new(StringArray::from(values)) as _,
    )]))
}

fn names_with_types(column: &str, values: Vec<(String, String)>) -> Result<QueryOutput> {
    let (table_names, table_types): (Vec<_>, Vec<_>) = values.into_iter().unzip();
    rows(RecordBatch::try_from_iter([
        (column, Arc::new(StringArray::from(table_names)) as _),
        ("Table_type", Arc::new(StringArray::from(table_types)) as _),
    ]))
}

fn to_prepared_param(param: ScalarParam) -> PreparedParam {
    match param {
        ScalarParam::Null => PreparedParam::Null,
        ScalarParam::Bool(value) => PreparedParam::Bool(value),
        ScalarParam::Int64(value) => PreparedParam::Int64(value),
        ScalarParam::Utf8(value) => PreparedParam::Utf8(value),
        ScalarParam::Float64(value) => PreparedParam::Float64(value),
        ScalarParam::Date(value) => PreparedParam::Date(value),
        ScalarParam::Datetime(value) => PreparedParam::Datetime(value),
        ScalarParam::Binary(value) => PreparedParam::Binary(value),
    }
}

fn rows(batch: std::result::Result<RecordBatch, arrow::error::ArrowError>) -> Result<QueryOutput> {
    let batch = batch.map_err(|error| Error::internal(format!("build SQL result: {error}")))?;
    let schema = attach_logical_type_metadata(batch.schema());
    let batch = batch
        .with_schema(schema.clone())
        .map_err(|error| Error::internal(format!("annotate SQL result: {error}")))?;
    Ok(QueryOutput::Rows {
        schema,
        stream: Box::pin(futures::stream::iter([Ok(batch)])),
    })
}

impl Engine {
    async fn open_backend_session(
        &self,
        who: Principal,
        opts: SessionOptions,
        connection: Option<Arc<ProtocolConnection>>,
    ) -> Result<SessionHandle> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::internal("engine is shut down"));
        }
        if opts.dialect != SqlDialectKind::MySql || opts.ident_policy != IdentifierPolicyKind::MySql
        {
            return Err(Error::unsupported(
                "only MySQL dialect and identifier rules are implemented in phase 0; PostgreSQL is planned for phase 3",
            ));
        }
        let initial_db = match opts.initial_db {
            Some(name) if matches_schema_name(&name) => Some(INFORMATION_SCHEMA_NAME.to_owned()),
            Some(name) => {
                self.database(&name).await?;
                Some(name)
            }
            None => None,
        };
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let user = who.user;
        let function_id = connection
            .as_ref()
            .map_or(id, |connection| u64::from(connection.id()));
        let mut state = SessionState::new(function_id, user.clone(), initial_db);
        state.connection = connection;
        state.host = opts.client.host;
        let state = Arc::new(state);
        // Lock order everywhere: protocol_sessions, then sessions. Both maps
        // change under both locks so close_session cannot interleave.
        let mut protocol_sessions = self.protocol_sessions.lock().unwrap();
        let mut sessions = self.sessions.lock().unwrap();
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(Error::internal("engine is shut down"));
        }
        protocol_sessions.insert(id, state);
        sessions.insert(id, user);
        Ok(SessionHandle { id })
    }
}

#[async_trait]
impl QueryBackend for Engine {
    /// Check a login against `[[auth.users]]` (MVP §6.2).
    ///
    /// Wire protocols pass `mysql_native_password` with the scramble and the
    /// client response; other plugins are refused. Unknown users and wrong
    /// passwords both return [`ErrorKind::AccessDenied`] with the same text.
    async fn authenticate(&self, cred: &Credential) -> Result<Principal> {
        let user = self.accounts.verify(cred)?;
        Ok(Principal { user })
    }

    fn on_statement_finished(
        &self,
        protocol: WireProtocol,
        kind: StmtKind,
        status: QueryStatus,
        elapsed: Duration,
    ) {
        self.ops.record_query(protocol, kind, status, elapsed);
    }

    fn on_connection_event(&self, event: ferrolap_protocol::ConnectionEvent) {
        use ferrolap_common::RejectReason as OpsReason;
        use ferrolap_protocol::{ConnectionEvent, RejectReason};
        match event {
            ConnectionEvent::Accepted => self.ops.connection_accepted(WireProtocol::Mysql),
            ConnectionEvent::Closed => self.ops.connection_closed(WireProtocol::Mysql),
            ConnectionEvent::Rejected(reason) => {
                let reason = match reason {
                    RejectReason::AccessDenied => OpsReason::AccessDenied,
                    RejectReason::Limit => OpsReason::Limit,
                    RejectReason::Closing => OpsReason::Closing,
                    RejectReason::Invalid => OpsReason::Invalid,
                };
                self.ops.connection_rejected(WireProtocol::Mysql, reason);
            }
        }
    }

    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle> {
        self.open_backend_session(who, opts, None).await
    }

    async fn open_protocol_session(
        &self,
        who: Principal,
        opts: SessionOptions,
        connection: Arc<ProtocolConnection>,
    ) -> Result<SessionHandle> {
        self.open_backend_session(who, opts, Some(connection)).await
    }

    async fn select_database(&self, session: &SessionHandle, name: &str) -> Result<()> {
        let state = self.protocol_session(session)?;
        self.select_session_database(&state, name).await
    }

    async fn execute(&self, session: &SessionHandle, sql: &str) -> Result<QueryOutput> {
        let state = self.protocol_session(session)?;
        if let Some(connection) = &state.connection
            && let Some((mode, id)) = ferrolap_sql::protocol_kill(sql)?
        {
            return self.kill_connection(connection.id(), mode, &id);
        }
        EmbeddedSession {
            engine: self,
            id: session.id,
            state,
            owns_registration: false,
        }
        .execute_sql(sql)
        .await
    }

    async fn table_schema(
        &self,
        session: &SessionHandle,
        database: Option<&str>,
        table: &str,
    ) -> Result<(String, arrow::datatypes::SchemaRef)> {
        let state = self.protocol_session(session)?;
        let current = state.database.lock().unwrap().clone();
        let database = database
            .or(current.as_deref())
            .ok_or_else(|| Error::new(ErrorKind::NoDatabaseSelected, "no database selected"))?;
        let table = self.catalog_table(database, table).await?;
        Ok((table.name.clone(), ferrolap_query::table_schema(&table)))
    }

    async fn prepare(&self, session: &SessionHandle, sql: &str) -> Result<PreparedInfo> {
        let state = self.protocol_session(session)?;
        EmbeddedSession {
            engine: self,
            id: session.id,
            state,
            owns_registration: false,
        }
        .prepare_sql(sql)
        .await
    }

    async fn execute_prepared(
        &self,
        session: &SessionHandle,
        id: StmtId,
        params: Vec<ScalarParam>,
    ) -> Result<QueryOutput> {
        let state = self.protocol_session(session)?;
        EmbeddedSession {
            engine: self,
            id: session.id,
            state,
            owns_registration: false,
        }
        .execute_prepared_sql(id, params)
        .await
    }

    async fn close_prepared(&self, session: &SessionHandle, id: StmtId) -> Result<()> {
        let state = self.protocol_session(session)?;
        EmbeddedSession {
            engine: self,
            id: session.id,
            state,
            owns_registration: false,
        }
        .close_prepared_sql(id);
        Ok(())
    }

    fn session_warning_count(&self, session: &SessionHandle) -> u16 {
        self.protocol_session(session)
            .map(|state| {
                state
                    .last_warnings
                    .lock()
                    .unwrap()
                    .len()
                    .min(u16::MAX as usize) as u16
            })
            .unwrap_or(0)
    }

    async fn close_session(&self, session: SessionHandle) {
        // Every admitted statement holds a child of this token, including one
        // registered after this point, so no scan of `queries` is needed.
        self.close_session_sync(session);
    }
}

#[cfg(test)]
mod alter_column_tests;
#[cfg(test)]
mod backend_tests;
#[cfg(test)]
mod df55_correctness;
#[cfg(test)]
mod files_tests;
#[cfg(test)]
mod float_cmp_tests;
#[cfg(test)]
mod gui_compat_tests;
#[cfg(test)]
mod information_schema_tests;
#[cfg(test)]
mod issue268_row_dml_literal_tests;
#[cfg(test)]
mod issue286_unary_minus_tests;
#[cfg(test)]
mod issue_274_tests;
#[cfg(test)]
mod jdbc_metadata_coverage_tests;
#[cfg(test)]
mod jdbc_metadata_planning_tests;
#[cfg(test)]
mod m9_2a_s3_tests;
#[cfg(test)]
mod m9_3b_time_travel_tests;
#[cfg(test)]
mod m9_4a_schema_evolution_tests;
#[cfg(test)]
mod m9_4b_tests;
#[cfg(test)]
mod m9_5b_tests;
#[cfg(test)]
mod m9_7a_tests;
#[cfg(test)]
mod m9_9a_tests;
#[cfg(test)]
mod m9_iceberg_tests;
#[cfg(test)]
mod mysql_function_tests;
#[cfg(test)]
mod s1b_pk_dml_tests;
#[cfg(test)]
mod s1e6_session_distributed_tests;
#[cfg(test)]
mod s1e9_hsap_upsert_lookup_tests;
#[cfg(test)]
mod s1e_distributed_tests;
#[cfg(test)]
mod s1l2_files_json_tests;
#[cfg(test)]
mod s1l3_files_csv_tests;
#[cfg(test)]
mod s1l6_files_s3_tests;
#[cfg(test)]
mod s4_gc_phase_tests;
#[cfg(test)]
mod s4_gc_tests;
#[cfg(test)]
mod s5a_manifest_merge_tests;
#[cfg(test)]
mod s6_compaction_tests;
#[cfg(test)]
mod staged_gc_tests;
#[cfg(test)]
mod tests;
