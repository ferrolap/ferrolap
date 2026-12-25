//! DataFusion query planning and execution over statement-bound snapshots.

#![deny(missing_docs)]

mod catalog;
pub mod distributed;
pub mod iceberg;
mod information_schema;
mod nlj_spill;
mod warnings;
pub use catalog::table_schema;
pub use information_schema::{
    SCHEMA_NAME as INFORMATION_SCHEMA_NAME, VirtualViewColumn, canonical_view_name,
    external_column_type, matches_schema_name, show_table_names, virtual_view_columns,
};
pub use warnings::{collect_statement_warnings, push_statement_warning};
mod files;
mod float_cmp;
mod identifiers;
mod insert;
mod metadata_cache;
mod pk_lookup;
mod point_lookup_exec;
mod pushdown;
mod scan_exec;
mod table_version;
mod variables;

pub use metadata_cache::{CountingMetadataCache, MetadataCacheMetrics};
pub use prepared::{PreparedParam, PreparedPlan};
pub use variables::SystemVariables;
mod mysql_functions;
mod prepared;
mod result_types;

use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::DataFusionError;
use datafusion::common::error::SchemaError;
use datafusion::execution::cache::cache_manager::CacheManagerConfig;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream, execute_stream};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::variable::VarType;
use ferrolap_catalog::{
    CatalogStore, DatabaseMeta, EnvAndFileMasterKeyProvider, MasterKeyProvider, MetaStore,
    StoredView, ViewValidator,
};
use ferrolap_common::{Error, ErrorKind, Result, SchedulingGroupId};
use ferrolap_storage_api::{ScanPlan, SnapshotSet, TableFormat};
use ferrolap_types::{align_batch_to_schema, result_schema_with_logical_types};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use sqlparser::ast::{Query, Statement};
use tokio_util::sync::CancellationToken;

/// Statement execution context supplied to the query executor.
///
/// ```
/// use ferrolap_common::SchedulingGroupId;
/// use ferrolap_query::QueryContext;
/// use tokio_util::sync::CancellationToken;
///
/// let context = QueryContext {
///     query_id: 1,
///     group: SchedulingGroupId::Default,
///     memory_limit: None,
///     memory_limit_percent: None,
///     deadline: None,
///     cancel: CancellationToken::new(),
///     snapshots: Default::default(),
/// };
/// assert_eq!(context.query_id, 1);
/// ```
#[derive(Clone, Debug)]
pub struct QueryContext {
    /// Query identifier.
    pub query_id: u64,
    /// Scheduling group assigned to the query.
    pub group: SchedulingGroupId,
    /// Optional query memory limit in bytes.
    pub memory_limit: Option<usize>,
    /// Configured process query memory budget as a percentage, before pool sizing.
    pub memory_limit_percent: Option<u8>,
    /// Optional deadline for the query.
    pub deadline: Option<Instant>,
    /// Cancellation token for the query.
    pub cancel: CancellationToken,
    /// Table snapshots bound to this query.
    pub snapshots: Arc<SnapshotSet>,
}

/// Executes SQL against the snapshots and limits in a query context.
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    /// Return the executor name.
    fn name(&self) -> &'static str;

    /// Execute SQL using the supplied statement context.
    async fn execute(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _ctx: QueryContext,
    ) -> Result<SendableRecordBatchStream>;
}

struct MasterKeyHolder(Arc<dyn MasterKeyProvider>);

impl std::fmt::Debug for MasterKeyHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MasterKeyProvider([REDACTED])")
    }
}

/// DataFusion executor with a memory pool shared by its statements.
#[derive(Debug)]
pub struct DataFusionExecutor {
    runtime: Arc<RuntimeEnv>,
    metadata_cache: Arc<CountingMetadataCache>,
    /// 串行化存储根的检查与注册（见 [`ParquetScan`]）。
    storage_root: std::sync::Mutex<()>,
    /// `storage.files_allowed_dirs`。空列表表示拒绝本地 `FILES()`。
    files_allowed_dirs: std::sync::Arc<[std::path::PathBuf]>,
    /// 主密钥提供方（供 `FILES()` 解析 S3 Secret 凭据）。
    master_key_provider: MasterKeyHolder,
    /// 测试注入的默认 S3 凭据（未显式传 `credential` 时替代进程环境变量，避免并行测试改 env）。
    default_s3_credentials: Option<ferrolap_storage_api::s3::Credentials>,
    /// 覆盖 DataFusion `target_partitions`。`None` 时沿用其默认值（进程并行度）。
    target_partitions: Option<usize>,
}

impl Default for DataFusionExecutor {
    fn default() -> Self {
        Self::new()
    }
}

impl DataFusionExecutor {
    /// Name reported by the DataFusion executor.
    pub const NAME: &'static str = "datafusion";

    /// Construct an executor using the default 70% query memory budget.
    pub fn new() -> Self {
        Self::with_memory_percent(70)
    }

    /// Size the query pool as a percentage of the detected system memory.
    pub fn with_memory_percent(percent: u8) -> Self {
        Self::with_memory_limit(memory_percent_bytes(percent))
    }

    /// Size the query pool as a percentage of system memory and the Parquet
    /// metadata cache (`storage.cache.metadata_cache_size`, storage design §7)
    /// in bytes.
    pub fn with_memory_percent_and_metadata_cache(percent: u8, metadata_cache: usize) -> Self {
        Self::with_limits(memory_percent_bytes(percent), Some(metadata_cache))
    }

    /// Construct an executor with the given shared memory budget in bytes.
    pub fn with_memory_limit(bytes: usize) -> Self {
        Self::with_limits(bytes, None)
    }

    fn with_limits(bytes: usize, metadata_cache: Option<usize>) -> Self {
        // 显式提供带命中计数的 FileMetadataCache（存储设计 §7）；容量未配置时
        // 沿用 DataFusion 默认值。
        let mut caches = CacheManagerConfig::default();
        if let Some(limit) = metadata_cache {
            caches = caches.with_metadata_cache_limit(limit);
        }
        let counting = Arc::new(CountingMetadataCache::new(caches.metadata_cache_limit));
        caches = caches.with_file_metadata_cache(Some(counting.as_file_metadata_cache()));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(nlj_spill::pool(bytes.max(1)))
            .with_cache_manager(caches)
            .build()
            .expect("valid DataFusion runtime");
        Self {
            runtime: Arc::new(runtime),
            metadata_cache: counting,
            storage_root: std::sync::Mutex::new(()),
            files_allowed_dirs: std::sync::Arc::from([]),
            master_key_provider: MasterKeyHolder(Arc::new(EnvAndFileMasterKeyProvider::new(None))),
            default_s3_credentials: None,
            target_partitions: None,
        }
    }

    /// 规划时使用固定的 `target_partitions`，而不是 DataFusion 按 CPU 数取的默认值。
    ///
    /// 不设置时行为不变。嵌套循环探测侧是否多分区取决于这个值，测试用它把
    /// 计划钉死，避免结果随机器核数变化。
    #[doc(hidden)]
    pub fn with_target_partitions(mut self, partitions: usize) -> Self {
        self.target_partitions = Some(partitions.max(1));
        self
    }

    /// Replace the directories `FILES()` may read.
    ///
    /// An empty list disables `FILES()`. Callers pass
    /// `storage.files_allowed_dirs` from the process configuration.
    pub fn with_files_allowed_dirs(mut self, dirs: Vec<std::path::PathBuf>) -> Self {
        self.files_allowed_dirs = dirs.into();
        self
    }

    /// 设置 `FILES()` 读取 S3 Secret 时使用的主密钥提供方。
    pub fn with_master_key_provider(mut self, provider: Arc<dyn MasterKeyProvider>) -> Self {
        self.master_key_provider = MasterKeyHolder(provider);
        self
    }

    /// 原地替换 `FILES()` 读取 S3 Secret 时使用的主密钥提供方。
    pub fn set_master_key_provider(&mut self, provider: Arc<dyn MasterKeyProvider>) {
        self.master_key_provider = MasterKeyHolder(provider);
    }

    /// 测试辅助：为未指定 `credential` 的 `FILES('path'='s3://...')` 注入默认 S3 凭据。
    #[doc(hidden)]
    pub fn with_default_s3_credentials(
        mut self,
        credentials: ferrolap_storage_api::s3::Credentials,
    ) -> Self {
        self.default_s3_credentials = Some(credentials);
        self
    }

    /// 测试辅助：原地注入未指定 `credential` 时的默认 S3 凭据。
    #[doc(hidden)]
    pub fn set_default_s3_credentials(
        &mut self,
        credentials: ferrolap_storage_api::s3::Credentials,
    ) {
        self.default_s3_credentials = Some(credentials);
    }

    /// 走 [`ParquetScan`] 时，把 `source.objects` 绑定到共享 `RuntimeEnv` 的存储根。
    ///
    /// 执行期 `DataSourceExec` 从任务的 `RuntimeEnv` 按地址取对象存储，所以必须
    /// 注册在执行器共享的运行时上。已绑定同一个对象存储时不做任何事；已绑定
    /// 另一个时报错，不覆盖（否则并发查询可能从别的存储读文件）。
    fn bind_storage_root(&self, source: &QueryCatalog<'_>) -> Result<()> {
        if source.parquet_scan.is_none() {
            return Ok(());
        }
        self.bind_object_store(&source.objects)
    }

    /// 检查并注册存储根；检查与注册在同一把互斥锁内完成。
    fn bind_object_store(&self, objects: &Arc<dyn ObjectStore>) -> Result<()> {
        let url = ObjectStoreUrl::parse(ferrolap_storage_api::STORAGE_OBJECT_STORE_URL)
            .map_err(query_error)?;
        let _guard = self
            .storage_root
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match self.runtime.object_store(&url) {
            Ok(bound) if std::ptr::addr_eq(Arc::as_ptr(&bound), Arc::as_ptr(objects)) => Ok(()),
            Ok(_) => Err(Error::internal(
                "query executor storage root is already bound to another object store",
            )),
            Err(_) => {
                self.runtime
                    .register_object_store(url.as_ref(), Arc::clone(objects));
                Ok(())
            }
        }
    }

    /// Capacity of DataFusion's file metadata cache in bytes.
    pub fn metadata_cache_limit(&self) -> usize {
        self.runtime.cache_manager.get_metadata_cache_limit()
    }

    /// Parquet 元数据缓存（与 `RuntimeEnv` 中的是同一实例），供 `/metrics` 读取命中计数。
    pub fn metadata_cache(&self) -> Arc<CountingMetadataCache> {
        Arc::clone(&self.metadata_cache)
    }

    /// Bind and execute a read-only SQL statement, collecting its result while
    /// the caller holds its admission slot and enforces cancellation. The
    /// returned stream reserves memory for the buffered result until dropped.
    pub async fn execute_sql(
        &self,
        statement: Statement,
        ctx: QueryContext,
        database: Option<&str>,
        source: QueryCatalog<'_>,
    ) -> Result<(SchemaRef, BoxStream<'static, Result<RecordBatch>>)> {
        self.execute_sql_with_variables(
            statement,
            ctx,
            database,
            source,
            SystemVariables::default(),
        )
        .await
    }

    /// Execute a read-only SQL statement using a snapshot of the session variables.
    pub async fn execute_sql_with_variables(
        &self,
        mut statement: Statement,
        mut ctx: QueryContext,
        database: Option<&str>,
        source: QueryCatalog<'_>,
        variables: SystemVariables,
    ) -> Result<(SchemaRef, BoxStream<'static, Result<RecordBatch>>)> {
        let query = match &mut statement {
            Statement::Query(query) => query,
            Statement::Explain { statement, .. } => match statement.as_mut() {
                Statement::Query(query) => query,
                _ => return Err(Error::unsupported("EXPLAIN supports SELECT in M2")),
            },
            _ => return Err(Error::unsupported("expected SELECT or EXPLAIN")),
        };
        let session =
            Box::pin(self.bind_query(query, &mut ctx, database, source, variables)).await?;
        let state = session.state();
        // DataFusion's planner futures are large; box them so debug builds stay
        // within the default 2 MiB thread stack.
        let logical =
            Box::pin(state.statement_to_plan(DfStatement::Statement(Box::new(statement))))
                .await
                .map_err(query_error)?;
        let physical = Box::pin(state.create_physical_plan(&logical))
            .await
            .map_err(query_error)?;
        let mut stream = self.execute(physical, ctx).await?;
        // Labels come from the output expressions, not from metadata
        // DataFusion forwarded through CAST or UNION (see `result_types`).
        let declared = result_types::declared_columns(&logical);
        let schema = result_schema_with_logical_types(&stream.schema(), &declared);
        let reservation =
            MemoryConsumer::new("embedded query result").register(&self.runtime.memory_pool);
        let mut batches = Vec::new();
        while let Some(batch) = stream.try_next().await.map_err(query_error)? {
            // Align at the result boundary so an incompatible batch is an
            // error here instead of a panic in the returned stream.
            let batch = align_batch_to_schema(batch, &schema)?;
            reservation
                .try_grow(batch.get_array_memory_size())
                .map_err(query_error)?;
            batches.push(batch);
        }
        let result = stream::iter(batches).map(move |batch| {
            // Keep the buffered result charged to the pool for the stream's lifetime.
            let _reservation = &reservation;
            Ok(batch)
        });
        Ok((schema, result.boxed()))
    }

    /// Validate a view definition before CREATE VIEW publishes it.
    ///
    /// The definition is bound and planned exactly as a later SELECT would see
    /// it, with `view` shadowing any published view of the same name. This
    /// checks the read-only rule, that every dependency exists, that the column
    /// list matches the query's output, and that the view graph has no cycle.
    pub async fn validate_view(
        &self,
        database: &str,
        view: StoredView,
        source: QueryCatalog<'_>,
    ) -> Result<()> {
        let mut config = SessionConfig::new()
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema("ferrolap", database);
        config.options_mut().sql_parser.enable_ident_normalization = false;
        let session = float_cmp::session_context(config, self.runtime.clone());
        mysql_functions::register(&session, Some(database), 0);
        session.register_variable(VarType::System, Arc::new(SystemVariables::default()));
        let name = sqlparser::ast::ObjectName::from(vec![
            sqlparser::ast::Ident::new(database),
            sqlparser::ast::Ident::new(view.name.clone()),
        ]);
        let candidate = catalog::CandidateView {
            database: database.to_owned(),
            view,
        };
        self.bind_storage_root(&source)?;
        let mut refs = crate::identifiers::TableRefs::new();
        refs.insert(name, crate::iceberg::SnapshotSelector::Current);
        Box::pin(catalog::bind_tables(
            &session,
            Some(database),
            source,
            refs,
            Some(&candidate),
        ))
        .await?;
        Ok(())
    }

    /// Checks `FILES()` arguments of an `INSERT` source against
    /// `storage.files_allowed_dirs` without binding or reading the source.
    pub fn check_insert_files(&self, insert: &sqlparser::ast::Insert) -> Result<()> {
        match insert.source.as_deref() {
            Some(query) => files::check_files(query, &self.files_allowed_dirs),
            None => Ok(()),
        }
    }

    async fn bind_query(
        &self,
        query: &mut Query,
        ctx: &mut QueryContext,
        database: Option<&str>,
        source: QueryCatalog<'_>,
        variables: SystemVariables,
    ) -> Result<SessionContext> {
        identifiers::check_read_only(query)?;
        let references = identifiers::resolve_tables(query, database)?;

        let mut config = SessionConfig::new()
            .with_create_default_catalog_and_schema(false)
            .with_default_catalog_and_schema("ferrolap", database.unwrap_or(""));
        if let Some(partitions) = self.target_partitions {
            config = config.with_target_partitions(partitions);
        }
        config.options_mut().sql_parser.enable_ident_normalization = false;
        let session = float_cmp::session_context(config, self.runtime.clone());
        mysql_functions::register(&session, database, variables.session_id);
        session.register_variable(VarType::System, Arc::new(variables));
        mysql_functions::rewrite_intervals(query)?;
        mysql_functions::rewrite_collate(query)?;
        self.bind_storage_root(&source)?;
        let metadata = source.metadata;
        // Boxed: binding may plan views, which keeps the caller's future small.
        let (mut schemas, snapshots) = Box::pin(catalog::bind_tables(
            &session, database, source, references, None,
        ))
        .await?;
        let bind_ctx = files::FilesBindContext {
            allowed: &self.files_allowed_dirs,
            metadata,
            master_key_provider: self.master_key_provider.0.as_ref(),
            default_s3_credentials: self.default_s3_credentials.as_ref(),
        };
        files::bind_files(query, &session, database, &bind_ctx, &mut schemas).await?;
        ctx.snapshots = Arc::new(snapshots);
        identifiers::rewrite(query, database, &schemas, &session.state())?;
        Ok(session)
    }
}

/// In-process catalog, metadata and storage used to bind query snapshots.
#[derive(Clone)]
pub struct QueryCatalog<'a> {
    /// Catalog used for exact name lookup.
    pub catalog: &'a dyn CatalogStore,
    /// Metadata store from which table heads are read.
    pub metadata: &'a dyn MetaStore,
    /// Format used to open the tables.
    pub format: &'a dyn TableFormat,
    /// Object store used by this format.
    pub objects: Arc<dyn ObjectStore>,
    /// 由 DataFusion 直接读取 Parquet 数据文件的扫描构造器（存储设计 §9.4）。
    /// `None` 时沿用表格式自身的 `TableReader::scan`（memory 路径）。
    pub parquet_scan: Option<ParquetScan>,
    /// 查询固定 Snapshot 时向 GC 登记的注册表；`None` 时不登记（测试替身）。
    pub snapshot_pins: Option<std::sync::Arc<ferrolap_storage_api::SnapshotPinRegistry>>,
}

/// 构造列存扫描执行计划的函数，签名与存储设计 §9.4 的 `build_parquet_exec` 一致。
///
/// 参数依次为：已裁剪的扫描计划、表的完整 schema、投影下标、基于完整 schema
/// 的物理谓词、limit、取对象存储与元数据缓存的 `RuntimeEnv`。
pub type BuildParquetExec = fn(
    &ScanPlan,
    SchemaRef,
    Option<&[usize]>,
    Option<Arc<dyn PhysicalExpr>>,
    Option<usize>,
    &RuntimeEnv,
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>>;

/// 表格式提供的 Parquet 扫描入口。
///
/// `ferrolap-query` 不依赖具体表格式：由组装方（测试、Q7 的列存生产路径）
/// 把 `ferrolap-storage-columnar` 的 `build_parquet_exec` 填进来。绑定表前，
/// 执行器把 `QueryCatalog.objects` 注册到 `RuntimeEnv` 的
/// [`ferrolap_storage_api::STORAGE_OBJECT_STORE_URL`] 下；一个执行器只绑定
/// 一个对象存储，换成另一个会报错，避免并发查询互相覆盖注册。
#[derive(Clone, Copy, Debug)]
pub struct ParquetScan {
    /// 构造 `DataSourceExec` 的函数。
    pub build: BuildParquetExec,
}

/// [`ViewValidator`] that binds and plans a candidate view with DataFusion.
///
/// Pass it to `DdlExecutor::with_view_validator` so CREATE VIEW checks the
/// definition while the catalog holds its name claim.
pub struct ViewValidation<'a> {
    /// Executor whose runtime plans the candidate.
    pub executor: &'a DataFusionExecutor,
    /// Catalog, metadata and storage the candidate binds against.
    pub source: QueryCatalog<'a>,
}

#[async_trait]
impl ViewValidator for ViewValidation<'_> {
    async fn validate(&self, database: &DatabaseMeta, view: &StoredView) -> Result<()> {
        Box::pin(
            self.executor
                .validate_view(&database.name, view.clone(), self.source.clone()),
        )
        .await
    }
}

#[async_trait]
impl QueryExecutor for DataFusionExecutor {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    async fn execute(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        ctx: QueryContext,
    ) -> Result<SendableRecordBatchStream> {
        use datafusion::execution::TaskContext;
        if ctx.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
        }
        let task = TaskContext::default().with_runtime(self.runtime.clone());
        execute_stream(plan, Arc::new(task)).map_err(query_error)
    }
}

fn query_error(error: DataFusionError) -> Error {
    let kind = match error.find_root() {
        // 与嵌套循环守卫共用同一条消息，用户只会看到一种内存超限文案。
        // 原始算子/申请量/池大小写入 tracing，不进入对外消息。
        DataFusionError::ResourcesExhausted(_) => {
            nlj_spill::log_exhausted_diagnostics(&error, None);
            return nlj_spill::memory_limit_error();
        }
        DataFusionError::NotImplemented(_) => ErrorKind::Unsupported,
        DataFusionError::SchemaError(schema, ..)
            if matches!(schema.as_ref(), SchemaError::AmbiguousReference { .. }) =>
        {
            ErrorKind::AmbiguousColumn
        }
        DataFusionError::SchemaError(..) => ErrorKind::ColumnNotFound,
        DataFusionError::Plan(_) => ErrorKind::InvalidArgument,
        DataFusionError::External(source) => {
            if let Some(error) = source.downcast_ref::<Error>() {
                return error.clone();
            }
            ErrorKind::Internal
        }
        _ => ErrorKind::Internal,
    };
    Error::new(kind, error.to_string())
}

fn memory_percent_bytes(percent: u8) -> usize {
    let bytes = system_memory_bytes() as u128 * u128::from(percent) / 100;
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

fn system_memory_bytes() -> usize {
    // Linux reports KiB in /proc/meminfo. Respect the process's cgroup v2 ceiling
    // when both the hierarchy and the ceiling are available.
    let physical = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|info| {
            info.lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))?
                .split_whitespace()
                .next()?
                .parse::<usize>()
                .ok()
        })
        .map(|kib| kib.saturating_mul(1024));
    let cgroup = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|info| {
            let path = info.lines().find_map(|line| line.strip_prefix("0::"))?;
            let dir = std::path::Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/'));
            dir.ancestors()
                .take_while(|dir| dir.starts_with("/sys/fs/cgroup"))
                .filter_map(|dir| {
                    std::fs::read_to_string(dir.join("memory.max"))
                        .ok()?
                        .trim()
                        .parse::<usize>()
                        .ok()
                })
                .min()
        });
    physical
        .into_iter()
        .chain(cgroup)
        .min()
        .unwrap_or(1024 * 1024 * 1024)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executor_name_is_datafusion() {
        assert_eq!(DataFusionExecutor::new().name(), "datafusion");
    }

    /// 并发首次绑定（PR #75 评审非阻断项）：两个独立线程在屏障处汇合后同时
    /// 绑定各自的对象存储，每轮恰好一方成功，且最终绑定的就是胜方的存储。
    /// 去掉 `storage_root` 互斥锁时，两方可能都通过「尚未绑定」检查并各自
    /// 注册，后注册者覆盖前者。屏障只让两线程同时进入绑定函数，不控制检查与
    /// 注册之间的交错，所以这是靠重复轮数提高命中率的并发用例，不是确定性
    /// 用例；本地反验（去掉锁）在前几轮就出现两方都成功而失败。
    #[test]
    fn concurrent_first_bind_has_exactly_one_winner() {
        use object_store::memory::InMemory;
        use std::sync::Barrier;

        const ROUNDS: usize = 2_000;
        for round in 0..ROUNDS {
            let executor = DataFusionExecutor::with_memory_limit(1 << 20);
            let stores: [Arc<dyn ObjectStore>; 2] =
                [Arc::new(InMemory::new()), Arc::new(InMemory::new())];
            let barrier = Barrier::new(2);
            let results: Vec<Result<()>> = std::thread::scope(|scope| {
                let handles: Vec<_> = stores
                    .iter()
                    .map(|store| {
                        let (executor, barrier) = (&executor, &barrier);
                        scope.spawn(move || {
                            barrier.wait();
                            executor.bind_object_store(store)
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|handle| handle.join().expect("绑定线程不应 panic"))
                    .collect()
            });
            let winners: Vec<usize> = (0..2).filter(|&i| results[i].is_ok()).collect();
            assert_eq!(winners.len(), 1, "第 {round} 轮：{results:?}");
            let loser = 1 - winners[0];
            let error = results[loser].as_ref().unwrap_err();
            assert!(error.message().contains("another object store"), "{error}");
            let url =
                ObjectStoreUrl::parse(ferrolap_storage_api::STORAGE_OBJECT_STORE_URL).unwrap();
            let bound = executor.runtime.object_store(&url).unwrap();
            assert!(
                std::ptr::addr_eq(Arc::as_ptr(&bound), Arc::as_ptr(&stores[winners[0]])),
                "第 {round} 轮：绑定被败方覆盖"
            );
            // 胜方再次绑定是幂等的，败方仍被拒绝。
            executor.bind_object_store(&stores[winners[0]]).unwrap();
            assert!(executor.bind_object_store(&stores[loser]).is_err());
        }
    }

    /// 捕获 tracing 事件，锁定 `query_error` 路径上的诊断去向。
    #[derive(Clone, Default)]
    struct QueryErrorCapture {
        events: std::sync::Arc<std::sync::Mutex<Vec<QueryErrorCaptured>>>,
    }

    #[derive(Clone, Debug, Default)]
    struct QueryErrorCaptured {
        message: String,
        original: String,
    }

    #[derive(Default)]
    struct QueryErrorFields {
        captured: QueryErrorCaptured,
    }

    impl tracing::field::Visit for QueryErrorFields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            let rendered = format!("{value:?}");
            match field.name() {
                "message" => self.captured.message = rendered,
                "original" => self.captured.original = rendered,
                _ => {}
            }
        }

        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            match field.name() {
                "message" => self.captured.message = value.to_owned(),
                "original" => self.captured.original = value.to_owned(),
                _ => {}
            }
        }
    }

    impl tracing::Subscriber for QueryErrorCapture {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut collector = QueryErrorFields::default();
            event.record(&mut collector);
            self.events
                .lock()
                .expect("query_error capture lock")
                .push(collector.captured);
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    #[test]
    fn query_error_logs_original_resources_exhausted_and_keeps_unified_message() {
        let original = datafusion::error::DataFusionError::ResourcesExhausted(
            "Failed to allocate additional 128.0 B for HashJoinInput[0] with 0.0 B already allocated for this reservation - 0.0 B remain available for the total memory pool: fair(pool_size: 64.0 B)".to_owned(),
        );
        let capture = QueryErrorCapture::default();
        let events = std::sync::Arc::clone(&capture.events);
        let error = tracing::subscriber::with_default(capture, || query_error(original));
        assert_eq!(error.kind(), &ErrorKind::ResourceExhausted);
        assert_eq!(error.message(), "query memory limit exceeded");
        assert_eq!(
            error.to_string(),
            "resource exhausted: query memory limit exceeded"
        );
        let captured = events.lock().expect("query_error capture lock").clone();
        assert_eq!(captured.len(), 1, "{captured:?}");
        assert!(
            captured[0]
                .message
                .contains("original diagnostics retained"),
            "{captured:?}"
        );
        assert!(
            captured[0].original.contains("HashJoinInput[0]"),
            "{captured:?}"
        );
        assert!(
            captured[0].original.contains("fair(pool_size: 64.0 B)"),
            "{captured:?}"
        );
    }
}
