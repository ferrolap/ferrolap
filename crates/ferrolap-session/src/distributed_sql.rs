//! S1-E6：经内部开关把会话 SQL 接到进程内分布式规划与调度。
//!
//! 设计：`docs/design/phase1-batch3-slices.md` §3。
//! - 默认会话始终走单机 DataFusion；仅内部、用户不可见开关启用分布式路径。
//! - 不新增配置键 / SQL 语法 / 会话变量；不因 NodeRegistry 有条目而自动切换。
//! - 活跃计算节点为空或不支持的算子：静默回退单机，并用路径计数器区分。
//! - `ScanPushDown` 仍仅 `projection` + `filter_i64_eq`；本模块文档化子集边界。
//!
//! ## 分布式 SQL 子集（其余静默回退单机）
//! - `SELECT * FROM t` 或 `SELECT * FROM t WHERE col = N`（`col` 为 Arrow Int64 / BIGINT）
//! - `SELECT g, SUM(v) AS alias FROM t GROUP BY g`（`g`/`v` 均为 Int64）
//! - `SELECT <显式列> FROM l JOIN r ON l.k = r.k`（等值键为 Int64；`SELECT *` JOIN 回退）
//! - S1-E7：`SELECT <列> [, <列> ...] FROM t [WHERE col = N]`（投影项为列引用或列引用加别名，
//!   列类型为 Int64；输出列表达式名重复时回退单机）
//!
//! S1-E7 扫描投影与过滤顺序（`docs/design/phase1-batch5-slices.md` §3、§8 裁定 5）：
//! 扫描投影取输出列与过滤列的去重并集（按表列序）；计算节点先按 `filter_i64_eq` 过滤，
//! 再投影到扫描投影；汇总后在协调侧按请求的顺序与别名投影到输出列。过滤列不在输出列中时，
//! 扫描投影仍包含过滤列，输出投影在过滤之后进行，输出中不含过滤列。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use ferrolap_catalog::{NodeInfo, NodeState, ReadOptions, TableMeta, table_head_key};
use ferrolap_common::{Error, ErrorKind, QueryId, Result, TableId};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::distributed::{
    AssignPolicy, CancelReason, ComputeExecutor, ConsistentHashScanAssigner, FragmentDispatcher,
    FragmentId, InProcessDispatcher, InstanceAssignment, InstanceId, LocalChannelExchange,
    QueryExecResult, QueryHandle, RowVisibilityContext, ScanFileRef, ScanPushDown,
    SegmentBatchReader, SharedObjectStore, TableSnapshotRef, bind_scan_plan, split_scan_gather_dag,
    split_scan_hash_gather_dag,
};
use ferrolap_storage_api::{
    ManifestKind, PlannedFile, PruningMetrics, ScanPlan, SegmentFormatId, decode_manifest,
    decode_snapshot, decode_table_head,
};
use ferrolap_types::{BUCKET_SCHEME_V1, LogicalType};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    JoinConstraint, JoinOperator, ObjectName, Query, Select, SelectItem, SetExpr, Statement,
    TableFactor, Value, ValueWithSpan,
};
use tokio_util::sync::CancellationToken;

use crate::Engine;

/// 内部路径标记：区分分布式执行与各类回退（§3.2 / §7.1）。
#[derive(Debug, Default)]
pub struct DistributedPathStats {
    /// 实际走完进程内分布式路径的 SELECT 次数。
    pub distributed_ok: AtomicU64,
    /// 因 SQL 不在分布式子集而回退单机。
    pub fallback_unsupported: AtomicU64,
    /// 内部开关已开但无活跃计算节点，回退单机（不向用户抛 ResourceExhausted）。
    pub fallback_no_nodes: AtomicU64,
}

impl DistributedPathStats {
    /// 新建全零计数器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 分布式成功次数。
    pub fn distributed_ok(&self) -> u64 {
        self.distributed_ok.load(Ordering::SeqCst)
    }

    /// 不支持算子回退次数。
    pub fn fallback_unsupported(&self) -> u64 {
        self.fallback_unsupported.load(Ordering::SeqCst)
    }

    /// 无活跃节点回退次数。
    pub fn fallback_no_nodes(&self) -> u64 {
        self.fallback_no_nodes.load(Ordering::SeqCst)
    }
}

/// 进程内分布式 SQL 运行时（仅由内部开关注入，非用户配置）。
pub struct DistributedSqlRuntime {
    /// 已注册计算节点上的调度器。
    pub dispatcher: Arc<InProcessDispatcher>,
    /// 与 dispatcher 对应的活跃计算节点列表（分配用；亦可为空以测回退）。
    pub nodes: Vec<NodeInfo>,
    /// 路径标记。
    pub path_stats: Arc<DistributedPathStats>,
    /// 注入的 [`SegmentBatchReader`] 是否声明支持主键 / 唯一键行表可见性扫描（S1-E8）。
    row_visibility_supported: bool,
}

impl DistributedSqlRuntime {
    /// 由调度器与节点列表构造。
    pub fn new(dispatcher: Arc<InProcessDispatcher>, nodes: Vec<NodeInfo>) -> Arc<Self> {
        let row_visibility_supported = dispatcher.supports_row_visibility();
        Arc::new(Self {
            dispatcher,
            nodes,
            path_stats: Arc::new(DistributedPathStats::new()),
            row_visibility_supported,
        })
    }

    /// 在共享 ObjectStore 上为 `nodes` 构造进程内调度器。
    ///
    /// `reader` 为 `Some` 时注入到每个 [`ComputeExecutor`]（行存 RowSegment 等）；
    /// `None` 时使用默认 [`ObjectStoreSegmentReader`]（仅 Parquet / MemIpc）。
    pub fn new_with_shared_store(
        store: SharedObjectStore,
        nodes: Vec<NodeInfo>,
        reader: Option<Arc<dyn SegmentBatchReader>>,
    ) -> Arc<Self> {
        let row_visibility_supported = reader.as_ref().is_some_and(|r| r.supports_row_visibility());
        let mut executors = std::collections::HashMap::new();
        for node in &nodes {
            let executor = match &reader {
                Some(r) => ComputeExecutor::with_reader(
                    format!("c{}", node.node_id.0),
                    Arc::clone(&store),
                    Arc::clone(r),
                ),
                None => ComputeExecutor::new(format!("c{}", node.node_id.0), Arc::clone(&store)),
            };
            executors.insert(node.node_id, Arc::new(executor));
        }
        let dispatcher = Arc::new(InProcessDispatcher::new(
            executors,
            Arc::new(LocalChannelExchange::new(16)),
        ));
        Arc::new(Self {
            dispatcher,
            nodes,
            path_stats: Arc::new(DistributedPathStats::new()),
            row_visibility_supported,
        })
    }

    /// 是否已注入支持主键 / 唯一键行表可见性扫描的读取器（S1-E8）。
    pub fn supports_row_visibility(&self) -> bool {
        self.row_visibility_supported
    }
}

/// Engine 上的内部开关槽位。
pub(crate) type DistributedSqlSlot = Mutex<Option<Arc<DistributedSqlRuntime>>>;

/// 分布式子集内的只读计划（与 `distributed/ops.rs` 能力对齐）。
enum DistPlan {
    /// `SELECT * FROM t [WHERE col = lit]`（过滤列须为 Int64；无 WHERE 时 `filter` 为 None），
    /// 或 S1-E7 显式列投影 `SELECT <列> [, <列> ...] FROM t [WHERE col = lit]`。
    Scan {
        table: TableMeta,
        filter: Option<(usize, i64)>,
        /// 显式输出列：`(表列下标, 输出列名)`，按请求顺序，可重复引用同一列（别名不同）。
        /// `None` 表示 `SELECT *`。
        projection: Option<Vec<(usize, String)>>,
    },
    /// `SELECT g, SUM(v) AS alias FROM t GROUP BY g`。
    GroupSum {
        table: TableMeta,
        group_col: usize,
        sum_col: usize,
        group_name: String,
        sum_alias: String,
        /// 分组列在目录中的可空性；单机 GROUP BY 输出沿用该可空性。
        group_nullable: bool,
    },
    /// 显式投影的等值 JOIN。
    EquiJoin {
        left: TableMeta,
        right: TableMeta,
        left_key: usize,
        right_key: usize,
        projection: Vec<JoinOutCol>,
        out_names: Vec<String>,
    },
}

#[derive(Clone, Copy)]
enum JoinOutCol {
    Left(usize),
    Right(usize),
}

impl Engine {
    /// S1-E6 内部开关：启用进程内分布式 SELECT。非配置键、非会话变量。
    #[doc(hidden)]
    pub fn enable_in_process_distributed_sql(&self, runtime: Arc<DistributedSqlRuntime>) {
        *self
            .distributed_sql
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(runtime);
    }

    /// 关闭内部分布式开关，恢复默认单机路径。
    #[doc(hidden)]
    pub fn disable_in_process_distributed_sql(&self) {
        *self
            .distributed_sql
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;
    }

    /// 读取路径计数器（测试用）。
    #[doc(hidden)]
    pub fn distributed_sql_path_stats(&self) -> Option<Arc<DistributedPathStats>> {
        self.distributed_sql
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|rt| Arc::clone(&rt.path_stats))
    }

    /// 本引擎共享的对象存储（测试注入计算节点时复用）。
    #[doc(hidden)]
    pub fn shared_object_store(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.objects)
    }

    /// 进程内分布式 SQL 是否已启用。只读观测，不改变执行路径。
    #[doc(hidden)]
    pub fn distributed_sql_enabled(&self) -> bool {
        self.distributed_sql_runtime().is_some()
    }

    pub(crate) fn distributed_sql_runtime(&self) -> Option<Arc<DistributedSqlRuntime>> {
        self.distributed_sql
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

/// 若内部开关已启用，尝试分布式执行；`Ok(None)` 表示应回退单机。
pub(crate) async fn try_distributed_query(
    engine: &Engine,
    statement: &Statement,
    current_db: Option<&str>,
    cancel: CancellationToken,
) -> Result<Option<QueryOutput>> {
    let Some(runtime) = engine.distributed_sql_runtime() else {
        return Ok(None);
    };
    let Statement::Query(query) = statement else {
        return Ok(None);
    };

    let plan = match classify_distributed_select(engine, query.as_ref(), current_db).await {
        Ok(Some(plan)) => plan,
        Ok(None) => {
            runtime
                .path_stats
                .fallback_unsupported
                .fetch_add(1, Ordering::SeqCst);
            return Ok(None);
        }
        Err(err) => return Err(err),
    };

    // S1-E8：主键 / 唯一键表含 PkIndex 时，仅当已注入声明支持可见性扫描的
    // SegmentBatchReader 且快照为 RowSegmentV0 + PkIndexV0 时放行分布式路径；
    // 未注入或不支持（含 MemPkIndex / 读取快照失败）时一律静默回退单机。
    match plan_pk_visibility_mode(engine, &plan).await {
        PkVisibilityMode::None => {}
        PkVisibilityMode::RowPkIndex if runtime.supports_row_visibility() => {}
        PkVisibilityMode::RowPkIndex | PkVisibilityMode::Unsupported => {
            runtime
                .path_stats
                .fallback_unsupported
                .fetch_add(1, Ordering::SeqCst);
            return Ok(None);
        }
    }

    let active: Vec<NodeInfo> = runtime
        .nodes
        .iter()
        .filter(|n| n.state == NodeState::Active)
        .cloned()
        .collect();
    if active.is_empty() {
        runtime
            .path_stats
            .fallback_no_nodes
            .fetch_add(1, Ordering::SeqCst);
        return Ok(None);
    }

    let query_id = QueryId(engine.next_id.fetch_add(1, Ordering::Relaxed));
    // 外层 run_cancellable 在 KILL QUERY / 超时 / 调用方丢弃 future 时会直接丢弃本 future，
    // await_dist_handle 的清理分支不会再被轮询。守卫在被丢弃时同步取消 query token，
    // 并 spawn dispatcher.cancel 清理 running 与 exchange channel。
    let mut guard = DistQueryDropGuard {
        armed: true,
        query_id,
        dispatcher: Arc::clone(&runtime.dispatcher),
        query_cancel: None,
    };
    let output = match execute_dist_plan(
        engine, &runtime, &plan, &active, query_id, cancel, &mut guard,
    )
    .await
    {
        Ok(out) => out,
        // 仅分配器「无活跃计算节点」回退单机；其它 ResourceExhausted（如缺 executor）原样上抛。
        Err(err)
            if *err.kind() == ErrorKind::ResourceExhausted
                && err
                    .message()
                    .contains("no active compute nodes available for scan assignment") =>
        {
            runtime
                .path_stats
                .fallback_no_nodes
                .fetch_add(1, Ordering::SeqCst);
            return Ok(None);
        }
        Err(err) => return Err(err),
    };
    runtime
        .path_stats
        .distributed_ok
        .fetch_add(1, Ordering::SeqCst);
    Ok(Some(output))
}

async fn classify_distributed_select(
    engine: &Engine,
    query: &Query,
    current_db: Option<&str>,
) -> Result<Option<DistPlan>> {
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Ok(None);
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(None);
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.into.is_some()
        || select.having.is_some()
        || select.qualify.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.named_window.is_empty()
        || !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.exclude.is_some()
        || select.value_table_mode.is_some()
        || select.select_modifiers.is_some()
        || !select.optimizer_hints.is_empty()
    {
        return Ok(None);
    }

    if select.from.len() == 1 && !select.from[0].joins.is_empty() {
        return classify_equi_join(engine, select, current_db).await;
    }

    if select.from.len() != 1 || !select.from[0].joins.is_empty() {
        return Ok(None);
    }
    let Some(table_name) = simple_table_name(&select.from[0].relation) else {
        return Ok(None);
    };
    let Some(table) = resolve_internal_table(engine, table_name, current_db).await else {
        return Ok(None);
    };
    let alias = table_alias(&select.from[0].relation);
    let relation = SingleRelation {
        qualifier: alias.clone().unwrap_or_else(|| table.name.clone()),
        has_alias: alias.is_some(),
    };

    match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty() => {
            classify_scan(select, table, &relation)
        }
        GroupByExpr::Expressions(exprs, modifiers)
            if exprs.len() == 1 && modifiers.is_empty() && select.selection.is_none() =>
        {
            classify_group_sum(select, table, &exprs[0], &relation)
        }
        _ => Ok(None),
    }
}

fn classify_scan(
    select: &Select,
    table: TableMeta,
    relation: &SingleRelation,
) -> Result<Option<DistPlan>> {
    let is_star =
        select.projection.len() == 1 && matches!(&select.projection[0], SelectItem::Wildcard(_));
    let projection = if is_star {
        None
    } else {
        match classify_scan_projection(select, &table, relation) {
            Some(items) => Some(items),
            None => return Ok(None),
        }
    };
    match &select.selection {
        None => Ok(Some(DistPlan::Scan {
            table,
            filter: None,
            projection,
        })),
        Some(expr) => {
            // WHERE 中限定符大小写不符（如 N.grp）时单机会报 ColumnNotFound，回退单机。
            if !filter_qualifiers_match(expr, relation, &table) {
                return Ok(None);
            }
            let Some((col_name, lit)) = parse_i64_eq(expr) else {
                return Ok(None);
            };
            let Some(col) = column_index_i64(&table, &col_name) else {
                return Ok(None);
            };
            // S1-E9：完整单列 Int64 主键等值交给单机 PointLookupExec，避免分布式全扫描。
            if is_full_single_int64_primary_key_eq(&table, col) {
                return Ok(None);
            }
            Ok(Some(DistPlan::Scan {
                table,
                filter: Some((col, lit)),
                projection,
            }))
        }
    }
}

/// 单列 Int64 主键 / 唯一键行表上，`WHERE pk = ?` 是否构成完整主键等值（S1-E9）。
fn is_full_single_int64_primary_key_eq(table: &TableMeta, col: usize) -> bool {
    if table.orientation != ferrolap_catalog::Orientation::Row {
        return false;
    }
    if !matches!(
        table.keys_type,
        ferrolap_catalog::KeysType::PrimaryKeys | ferrolap_catalog::KeysType::UniqueKeys
    ) {
        return false;
    }
    table.primary_key.len() == 1
        && table
            .columns
            .get(col)
            .is_some_and(|column| column.id == table.primary_key[0])
}

/// S1-E7：解析单表显式列投影。
///
/// 每个投影项须为列引用（`col`、`t.col`）或列引用加别名（`col AS alias` / `col alias`），
/// 且列类型为 Int64。`*`、限定通配符、表达式、非 Int64 列、无法解析的列或限定符，以及
/// 输出表达式名重复（单机报 “Projections require unique expression names”）时返回 None，
/// 回退单机，由单机给出结果或错误。
fn classify_scan_projection(
    select: &Select,
    table: &TableMeta,
    relation: &SingleRelation,
) -> Option<Vec<(usize, String)>> {
    if select.projection.is_empty() {
        return None;
    }
    let mut items = Vec::with_capacity(select.projection.len());
    // 单机按表达式名（而非输出列名）检查投影是否重名。
    let mut unique_keys: Vec<String> = Vec::with_capacity(select.projection.len());
    // 每个输出字段 `(是否保留限定, 输出列名)`，用于检查限定 / 非限定同名冲突。
    let mut fields: Vec<(bool, String)> = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => return None,
        };
        if !column_qualifier_matches(expr, relation, table) {
            return None;
        }
        let written = column_ident(expr)?;
        let idx = column_index_i64(table, &written.value)?;
        let catalog_name = table.columns.get(idx)?.name.as_str();
        // 单机输出列名：有别名时为别名；否则为书写的列名（保留大小写与引号形式）。
        let out_name = match alias {
            Some(alias) => alias.value.clone(),
            None => written.value.clone(),
        };
        // 单机重复名检查用的表达式名（schema_name）：
        // - 有别名：别名与目录列名完全相同时不添加别名，表达式名仍为限定列名；否则为别名本身；
        // - 无别名：书写列名与目录列名不同时，标识符解析会补上以书写列名为名的别名，表达式名
        //   即书写列名；否则为限定列名（如 `m.a`）。
        // 标识符规范化已关闭，别名与列名均按原样比较。
        let qualified = format!("{}.{catalog_name}", relation.qualifier);
        let key = match alias {
            Some(alias) if alias.value == catalog_name => qualified,
            Some(alias) => alias.value.clone(),
            None if written.value != catalog_name => written.value.clone(),
            None => qualified,
        };
        unique_keys.push(key);
        // 输出字段是否保留关系限定：表达式仍为列引用（未加别名）时保留，加了别名时不保留。
        let qualified_field = match alias {
            Some(alias) => alias.value == catalog_name,
            None => written.value == catalog_name,
        };
        fields.push((qualified_field, out_name.clone()));
        items.push((idx, out_name));
    }
    for (i, key) in unique_keys.iter().enumerate() {
        if unique_keys[..i].contains(key) {
            return None;
        }
    }
    // 同一输出名既作为限定字段（如 `m.b`）又作为非限定字段（如别名 `b`）出现时，单机在构造
    // 输出 schema 时报 AmbiguousColumn；回退单机给出同样错误。
    for (qualified, name) in &fields {
        if *qualified
            && fields
                .iter()
                .any(|(other_qualified, other)| !other_qualified && other == name)
        {
            return None;
        }
    }
    Some(items)
}

/// 列引用书写的列标识符（不含限定符）；非列引用返回 None。
fn column_ident(expr: &SqlExpr) -> Option<&sqlparser::ast::Ident> {
    match expr {
        SqlExpr::Identifier(ident) => Some(ident),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 1 || parts.len() == 2 => parts.last(),
        _ => None,
    }
}

fn classify_group_sum(
    select: &Select,
    table: TableMeta,
    group_expr: &SqlExpr,
    relation: &SingleRelation,
) -> Result<Option<DistPlan>> {
    if select.projection.len() != 2 {
        return Ok(None);
    }
    if !column_qualifier_matches(group_expr, relation, &table) {
        return Ok(None);
    }
    let Some(group_name) = expr_column_name(group_expr) else {
        return Ok(None);
    };
    let Some(group_col) = column_index_i64(&table, &group_name) else {
        return Ok(None);
    };

    // 单机输出的表达式名（用于重复名检查）；输出列名另取。
    let mut unique_keys = Vec::with_capacity(2);

    // projection[0] = group col (optionally aliased)
    let (proj_group, _) = match &select.projection[0] {
        SelectItem::UnnamedExpr(expr) => {
            if !column_qualifier_matches(expr, relation, &table) {
                return Ok(None);
            }
            let Some(name) = expr_column_name(expr) else {
                return Ok(None);
            };
            if !name.eq_ignore_ascii_case(&group_name) {
                return Ok(None);
            }
            unique_keys.push(column_schema_name(expr));
            (name, group_name.clone())
        }
        SelectItem::ExprWithAlias { expr, alias } => {
            if !column_qualifier_matches(expr, relation, &table) {
                return Ok(None);
            }
            let Some(name) = expr_column_name(expr) else {
                return Ok(None);
            };
            if !name.eq_ignore_ascii_case(&group_name) {
                return Ok(None);
            }
            unique_keys.push(aliased_schema_name(expr, &alias.value));
            (alias.value.clone(), name)
        }
        _ => return Ok(None),
    };

    // projection[1] = SUM(col) [AS alias]
    // 输出列名沿用单机规则：未起别名时为 SQL 原文（如 SUM(n.val)、sum(val)、SUM(`VAL`)）。
    let (sum_col_name, sum_alias) = match &select.projection[1] {
        SelectItem::UnnamedExpr(expr) => {
            let Some(col) = parse_sum_arg(expr) else {
                return Ok(None);
            };
            if !sum_arg_qualifier_matches(expr, relation, &table) {
                return Ok(None);
            }
            unique_keys.push(expr.to_string());
            (col, expr.to_string())
        }
        SelectItem::ExprWithAlias { expr, alias } => {
            let Some(col) = parse_sum_arg(expr) else {
                return Ok(None);
            };
            if !sum_arg_qualifier_matches(expr, relation, &table) {
                return Ok(None);
            }
            unique_keys.push(alias.value.clone());
            (col, alias.value.clone())
        }
        _ => return Ok(None),
    };
    let Some(sum_col) = column_index_i64(&table, &sum_col_name) else {
        return Ok(None);
    };
    // 重复输出表达式名时单机报错，回退单机给出原错误。
    if unique_keys.len() == 2 && unique_keys[0] == unique_keys[1] {
        return Ok(None);
    }
    let group_nullable = table
        .columns
        .get(group_col)
        .map(|c| c.nullable)
        .unwrap_or(true);
    Ok(Some(DistPlan::GroupSum {
        table,
        group_col,
        sum_col,
        group_name: proj_group,
        sum_alias,
        group_nullable,
    }))
}

async fn classify_equi_join(
    engine: &Engine,
    select: &Select,
    current_db: Option<&str>,
) -> Result<Option<DistPlan>> {
    if select.selection.is_some() {
        return Ok(None);
    }
    if !matches!(
        &select.group_by,
        GroupByExpr::Expressions(exprs, modifiers) if exprs.is_empty() && modifiers.is_empty()
    ) {
        return Ok(None);
    }
    let from = &select.from[0];
    if from.joins.len() != 1 {
        return Ok(None);
    }
    let join = &from.joins[0];
    let constraint = match &join.join_operator {
        JoinOperator::Join(c) | JoinOperator::Inner(c) => c,
        _ => return Ok(None),
    };
    let JoinConstraint::On(on_expr) = constraint else {
        return Ok(None);
    };

    let Some(left_name) = simple_table_name(&from.relation) else {
        return Ok(None);
    };
    let Some(right_name) = simple_table_name(&join.relation) else {
        return Ok(None);
    };
    let left_alias = table_alias(&from.relation);
    let right_alias = table_alias(&join.relation);
    let Some(left) = resolve_internal_table(engine, left_name, current_db).await else {
        return Ok(None);
    };
    let Some(right) = resolve_internal_table(engine, right_name, current_db).await else {
        return Ok(None);
    };

    let Some((lk, rk)) = parse_join_eq(
        on_expr,
        left_alias.as_deref().unwrap_or(left.name.as_str()),
        left_alias.is_some(),
        &left,
        right_alias.as_deref().unwrap_or(right.name.as_str()),
        right_alias.is_some(),
        &right,
    ) else {
        return Ok(None);
    };

    // SELECT * JOIN：与 DataFusion 列布局（含右侧键）不一致，静默回退。
    if select.projection.len() == 1 && matches!(&select.projection[0], SelectItem::Wildcard(_)) {
        return Ok(None);
    }

    let mut projection = Vec::new();
    let mut out_names = Vec::new();
    // 单机按表达式名（而非输出列名）检查投影是否重名。
    let mut unique_keys: Vec<String> = Vec::new();
    for item in &select.projection {
        let (qualifier, col, out_name) = match item {
            SelectItem::UnnamedExpr(expr) => {
                let Some((q, c)) = compound_or_simple_column(expr) else {
                    return Ok(None);
                };
                let out = c.clone();
                unique_keys.push(column_schema_name(expr));
                (q, c, out)
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let Some((q, c)) = compound_or_simple_column(expr) else {
                    return Ok(None);
                };
                unique_keys.push(aliased_schema_name(expr, &alias.value));
                (q, c, alias.value.clone())
            }
            _ => return Ok(None),
        };
        let left_q = left_alias.as_deref().unwrap_or(left.name.as_str());
        let right_q = right_alias.as_deref().unwrap_or(right.name.as_str());
        if let Some(q) = qualifier {
            if qualifier_matches_relation(&q, left_q, left_alias.is_some(), &left) {
                let Some(idx) =
                    column_index_i64(&left, &col).or_else(|| column_index_any(&left, &col))
                else {
                    return Ok(None);
                };
                // JOIN 输出列仍要求最终能从 Int64 join 结果投影；非 Int64 列回退。
                if left.columns.get(idx).map(|c| c.arrow_type()) != Some(DataType::Int64) {
                    return Ok(None);
                }
                projection.push(JoinOutCol::Left(idx));
                out_names.push(out_name);
            } else if qualifier_matches_relation(&q, right_q, right_alias.is_some(), &right) {
                let Some(idx) =
                    column_index_i64(&right, &col).or_else(|| column_index_any(&right, &col))
                else {
                    return Ok(None);
                };
                if right.columns.get(idx).map(|c| c.arrow_type()) != Some(DataType::Int64) {
                    return Ok(None);
                }
                projection.push(JoinOutCol::Right(idx));
                out_names.push(out_name);
            } else {
                return Ok(None);
            }
        } else {
            return Ok(None);
        }
    }

    // 重复输出列名（如 u.id, u.id 或 t.id AS x, u.id AS x）：单机报
    // “Projections require unique expression names”，回退单机给出原错误。
    for (i, key) in unique_keys.iter().enumerate() {
        if unique_keys[..i].contains(key) {
            return Ok(None);
        }
    }

    Ok(Some(DistPlan::EquiJoin {
        left,
        right,
        left_key: lk,
        right_key: rk,
        projection,
        out_names,
    }))
}

async fn execute_dist_plan(
    engine: &Engine,
    runtime: &DistributedSqlRuntime,
    plan: &DistPlan,
    nodes: &[NodeInfo],
    query_id: QueryId,
    session_cancel: CancellationToken,
    guard: &mut DistQueryDropGuard,
) -> Result<QueryOutput> {
    let assigner = ConsistentHashScanAssigner;
    match plan {
        DistPlan::Scan {
            table,
            filter,
            projection,
        } => {
            let (bound, assignments) =
                bind_and_assign(engine, table, query_id, &assigner, nodes).await?;
            // 扫描投影 = 输出列 ∪ 过滤列（去重、按表列序）。过滤列不在输出列中时也必须保留，
            // 因为计算节点在扫描投影之前按原表列下标执行 filter_i64_eq。
            let scan_projection = projection.as_ref().map(|items| {
                let mut cols: Vec<usize> = items.iter().map(|(idx, _)| *idx).collect();
                if let Some((col, _)) = filter {
                    cols.push(*col);
                }
                cols.sort_unstable();
                cols.dedup();
                cols
            });
            let pushdown = ScanPushDown {
                projection: scan_projection.clone(),
                filter_i64_eq: *filter,
            };
            let dag = split_scan_gather_dag(query_id, &bound, &assignments, pushdown);
            let instances = instance_assignments(query_id, &assignments);
            let handle = runtime.dispatcher.exec(query_id, &dag, &instances).await?;
            let result =
                await_dist_handle(handle, session_cancel, runtime.dispatcher.as_ref(), guard)
                    .await?;
            match (projection, scan_projection) {
                (Some(items), Some(scan_cols)) => {
                    // 输出投影在过滤与扫描投影之后进行：按请求顺序与别名取输出列。
                    let projected =
                        project_scan_output(&result.gathered, table, &scan_cols, items)?;
                    batches_to_output(&projected, || scan_output_schema(table, items))
                }
                // 空表（从未写入或 TRUNCATE 后）没有任何 batch，仍须返回与单机一致的表 schema。
                _ => batches_to_output(&result.gathered, || table_scan_schema(table)),
            }
        }
        DistPlan::GroupSum {
            table,
            group_col,
            sum_col,
            group_name,
            sum_alias,
            group_nullable,
        } => {
            let (bound, assignments) =
                bind_and_assign(engine, table, query_id, &assigner, nodes).await?;
            let partitions = nodes.len().max(1) as u32;
            let dag = split_scan_hash_gather_dag(
                query_id,
                &bound,
                &assignments,
                partitions,
                vec![*group_col],
                ScanPushDown::default(),
            );
            let instances = instance_assignments(query_id, &assignments);
            let handle = runtime
                .dispatcher
                .exec_group_sum(query_id, &dag, &instances, *group_col, *sum_col)
                .await?;
            let result =
                await_dist_handle(handle, session_cancel, runtime.dispatcher.as_ref(), guard)
                    .await?;
            let projected =
                project_group_sum(&result.gathered, group_name, sum_alias, *group_nullable)?;
            batches_to_output(&projected, || {
                group_sum_output_schema(group_name, sum_alias, *group_nullable)
            })
        }
        DistPlan::EquiJoin {
            left,
            right,
            left_key,
            right_key,
            projection,
            out_names,
        } => {
            // 左右叶共用同一 query_id，保证 session cancel → dispatcher.cancel(query_id)
            // 能清掉两侧 fragment / exchange channel（与 #205 一致）。
            let (left_bound, left_assign) =
                bind_and_assign(engine, left, query_id, &assigner, nodes).await?;
            let (right_bound, right_assign) =
                bind_and_assign(engine, right, query_id, &assigner, nodes).await?;
            let partitions = nodes.len().max(1) as u32;
            let left_dag = split_scan_hash_gather_dag(
                query_id,
                &left_bound,
                &left_assign,
                partitions,
                vec![*left_key],
                ScanPushDown::default(),
            );
            let right_dag = split_scan_hash_gather_dag(
                query_id,
                &right_bound,
                &right_assign,
                partitions,
                vec![*right_key],
                ScanPushDown::default(),
            );
            let left_instances = instance_assignments(query_id, &left_assign);
            let right_instances = instance_assignments(query_id, &right_assign);
            let handle = runtime
                .dispatcher
                .exec_hash_join(
                    query_id,
                    &left_dag,
                    &left_instances,
                    &right_dag,
                    &right_instances,
                    *left_key,
                    *right_key,
                    partitions,
                    BUCKET_SCHEME_V1,
                )
                .await?;
            let result =
                await_dist_handle(handle, session_cancel, runtime.dispatcher.as_ref(), guard)
                    .await?;
            let projected = project_join_output(
                &result.gathered,
                left,
                right,
                *left_key,
                *right_key,
                projection,
                out_names,
            )?;
            batches_to_output(&projected, || {
                join_output_schema(left, right, projection, out_names)
            })
        }
    }
}

/// 分布式查询的丢弃清理守卫。
///
/// 正常结束（成功、错误或 await_dist_handle 自行处理取消）后解除。若分布式分支的
/// future 在结束前被整体丢弃（外层 run_cancellable 的取消 / 超时分支，或调用方丢弃
/// execute_sql future），Drop 同步取消 query token，使进行中的 read_file 被打断并丢弃；
/// 再 spawn dispatcher.cancel 移除 running 项并清理该 query 的 exchange channel。
/// 尚未拿到 handle 时（exec 进行中被丢弃），也由 spawn 的 dispatcher.cancel 兜底。
struct DistQueryDropGuard {
    armed: bool,
    query_id: QueryId,
    dispatcher: Arc<InProcessDispatcher>,
    query_cancel: Option<CancellationToken>,
}

impl DistQueryDropGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DistQueryDropGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(token) = &self.query_cancel {
            token.cancel();
        }
        let dispatcher = Arc::clone(&self.dispatcher);
        let query_id = self.query_id;
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    let _ = dispatcher.cancel(query_id, CancelReason::Client).await;
                });
            }
            Err(_) => {
                // runtime 之外被丢弃：无法 spawn。先用不依赖 runtime、不阻塞的 try_lock
                // 清理；锁被占用的部分交给独立线程新建的临时 runtime 补做异步取消。
                let pending = dispatcher.cancel_detached(query_id);
                if pending.is_pending() {
                    spawn_detached_cancel_fallback(dispatcher, query_id);
                }
            }
        }
    }
}

/// 在独立线程上用临时 runtime 执行 dispatcher.cancel。
///
/// 仅当 runtime 外丢弃且 try_lock 遇到锁竞争时使用。线程创建失败时放弃补做，不影响
/// 调用方；不等待线程结束。
fn spawn_detached_cancel_fallback(dispatcher: Arc<InProcessDispatcher>, query_id: QueryId) {
    let _ = std::thread::Builder::new()
        .name("ferrolap-dist-cancel".into())
        .spawn(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                rt.block_on(async move {
                    let _ = dispatcher.cancel(query_id, CancelReason::Client).await;
                });
            }
        });
}

/// 将会话取消接到分布式 QueryHandle：取消 fragment 并等待清理，行为不弱于 #205。
async fn await_dist_handle(
    handle: QueryHandle,
    session_cancel: CancellationToken,
    dispatcher: &InProcessDispatcher,
    guard: &mut DistQueryDropGuard,
) -> Result<QueryExecResult> {
    let query_cancel = handle.cancel.clone();
    guard.query_cancel = Some(query_cancel.clone());
    let query_id = handle.query_id;
    if session_cancel.is_cancelled() {
        query_cancel.cancel();
        let _ = dispatcher.cancel(query_id, CancelReason::Client).await;
        let _ = handle.cancel().await;
        guard.disarm();
        return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
    }
    let join_fut = handle.join();
    tokio::pin!(join_fut);
    let result = tokio::select! {
        // 优先响应会话 / KILL 取消，避免与极快完成的 join 竞态漏取消。
        biased;
        _ = session_cancel.cancelled() => {
            query_cancel.cancel();
            let _ = dispatcher.cancel(query_id, CancelReason::Client).await;
            let _ = join_fut.await;
            Err(Error::new(ErrorKind::Cancelled, "query cancelled"))
        }
        result = &mut join_fut => result,
    };
    guard.disarm();
    result
}

async fn bind_and_assign(
    engine: &Engine,
    table: &TableMeta,
    query_id: QueryId,
    assigner: &ConsistentHashScanAssigner,
    nodes: &[NodeInfo],
) -> Result<(
    ferrolap_query::distributed::BoundScanPlan,
    Vec<ferrolap_query::distributed::ScanAssignment>,
)> {
    let (snapshot, planned, formats, pk_index_files) =
        planned_files_from_table(engine, table.id).await?;
    let mut bound = bind_scan_plan(snapshot, empty_scan_plan(planned));
    if !pk_index_files.is_empty() {
        bound = bound.with_row_visibility(RowVisibilityContext {
            schema: table_scan_schema(table),
            pk_index_files,
        });
    }
    let mut assignments =
        bound.assign_to_nodes(query_id, assigner, nodes, AssignPolicy::default())?;
    // PlannedFile 不携带 format；必须从 manifest 映射补回。
    // 找不到时显式报错，绝不能留下 ScanFileRef::from 的默认 ParquetV0（会把 RowSegment
    // 当 Parquet 解导致挂起）。
    for assignment in &mut assignments {
        for file in &mut assignment.files {
            file.format = resolve_segment_format(&formats, &file.path)?;
        }
    }
    Ok((bound, assignments))
}

fn resolve_segment_format(
    formats: &std::collections::HashMap<String, SegmentFormatId>,
    path: &str,
) -> Result<SegmentFormatId> {
    if let Some(fmt) = formats.get(path) {
        return Ok(*fmt);
    }
    let as_path = Path::from(path);
    for (k, fmt) in formats {
        if Path::from(k.as_str()) == as_path || k == path {
            return Ok(*fmt);
        }
    }
    Err(Error::internal(format!(
        "segment format missing for scan file {path}; refusing default Parquet"
    )))
}

/// 计划对 PkIndex 可见性扫描的需求分类（S1-E8）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PkVisibilityMode {
    /// 不涉及含 PkIndex 的主键 / 唯一键表。
    None,
    /// 涉及含 `PkIndexV0` + `RowSegmentV0` 的主键 / 唯一键行表，需注入支持可见性的 reader。
    RowPkIndex,
    /// 涉及不可通过行存可见性扫描处理的 PkIndex（如 `MemPkIndex` 或快照读取失败），一律回退单机。
    Unsupported,
}

/// 检查计划涉及的表中是否有依赖 PkIndex 可见性的表。
///
/// 读取 snapshot 失败时保守地返回 `Unsupported`，由单机路径给出结果或错误。
async fn plan_pk_visibility_mode(engine: &Engine, plan: &DistPlan) -> PkVisibilityMode {
    let tables: Vec<&TableMeta> = match plan {
        DistPlan::Scan { table, .. } | DistPlan::GroupSum { table, .. } => vec![table],
        DistPlan::EquiJoin { left, right, .. } => vec![left, right],
    };
    let mut needs_row_visibility = false;
    for table in tables {
        if matches!(
            table.keys_type,
            ferrolap_catalog::KeysType::PrimaryKeys | ferrolap_catalog::KeysType::UniqueKeys
        ) {
            match snapshot_pk_index_mode(engine, table.id).await {
                Ok(PkVisibilityMode::None) => {}
                Ok(PkVisibilityMode::RowPkIndex) => needs_row_visibility = true,
                Ok(PkVisibilityMode::Unsupported) | Err(_) => {
                    return PkVisibilityMode::Unsupported;
                }
            }
        }
    }
    if needs_row_visibility {
        PkVisibilityMode::RowPkIndex
    } else {
        PkVisibilityMode::None
    }
}

async fn snapshot_pk_index_mode(engine: &Engine, table: TableId) -> Result<PkVisibilityMode> {
    let meta = engine.metadata_store();
    let Some(raw) = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("read table head: {err}")))?
    else {
        return Ok(PkVisibilityMode::None);
    };
    let head = decode_table_head(&raw)?;
    let store = engine.shared_object_store();
    let snap_bytes = store
        .get(&Path::from(head.snapshot_path.as_str()))
        .await
        .map_err(|err| Error::internal(format!("get snapshot: {err}")))?
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("snapshot bytes: {err}")))?;
    let snapshot = decode_snapshot(&head.snapshot_path, &snap_bytes)?;
    let mut has_pk_index = false;
    let mut all_pk_v0 = true;
    let mut all_data_row_v0 = true;
    for mref in &snapshot.manifests {
        let bytes = store
            .get(&Path::from(mref.path.as_str()))
            .await
            .map_err(|err| Error::internal(format!("get manifest: {err}")))?
            .bytes()
            .await
            .map_err(|err| Error::internal(format!("manifest bytes: {err}")))?;
        let manifest = decode_manifest(&mref.path, &bytes)?;
        if manifest.kind == ManifestKind::PkIndex {
            has_pk_index = true;
            for f in &manifest.files {
                if f.format != SegmentFormatId::PkIndexV0 {
                    all_pk_v0 = false;
                }
            }
        } else {
            for f in &manifest.files {
                if matches!(
                    f.format,
                    SegmentFormatId::PkIndexV0 | SegmentFormatId::MemPkIndex
                ) {
                    has_pk_index = true;
                    if f.format != SegmentFormatId::PkIndexV0 {
                        all_pk_v0 = false;
                    }
                } else if f.format != SegmentFormatId::RowSegmentV0 {
                    all_data_row_v0 = false;
                }
            }
        }
    }
    if !has_pk_index {
        return Ok(PkVisibilityMode::None);
    }
    if all_pk_v0 && all_data_row_v0 {
        Ok(PkVisibilityMode::RowPkIndex)
    } else {
        Ok(PkVisibilityMode::Unsupported)
    }
}

async fn planned_files_from_table(
    engine: &Engine,
    table: TableId,
) -> Result<(
    TableSnapshotRef,
    Vec<PlannedFile>,
    std::collections::HashMap<String, SegmentFormatId>,
    Vec<ScanFileRef>,
)> {
    let meta = engine.metadata_store();
    let raw = meta
        .get(table_head_key(table).as_slice(), ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("read table head: {err}")))?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table {} has no head", table.0),
            )
        })?;
    let head = decode_table_head(&raw)?;
    let store = engine.shared_object_store();
    let snap_bytes = store
        .get(&Path::from(head.snapshot_path.as_str()))
        .await
        .map_err(|err| Error::internal(format!("get snapshot: {err}")))?
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("snapshot bytes: {err}")))?;
    let snapshot = decode_snapshot(&head.snapshot_path, &snap_bytes)?;
    let mut planned = Vec::new();
    let mut formats = std::collections::HashMap::new();
    let mut pk_index_files = Vec::new();
    for mref in &snapshot.manifests {
        let bytes = store
            .get(&Path::from(mref.path.as_str()))
            .await
            .map_err(|err| Error::internal(format!("get manifest: {err}")))?
            .bytes()
            .await
            .map_err(|err| Error::internal(format!("manifest bytes: {err}")))?;
        let manifest = decode_manifest(&mref.path, &bytes)?;
        let is_pk_manifest = manifest.kind == ManifestKind::PkIndex;
        for file in manifest.files {
            if is_pk_manifest
                || matches!(
                    file.format,
                    SegmentFormatId::PkIndexV0 | SegmentFormatId::MemPkIndex
                )
            {
                pk_index_files.push(ScanFileRef {
                    path: file.path,
                    size: file.file_size,
                    bucket_id: file.bucket_id,
                    format: file.format,
                });
                continue;
            }
            formats.insert(file.path.clone(), file.format);
            planned.push(PlannedFile {
                path: Path::from(file.path.as_str()),
                size: file.file_size,
                last_modified: UNIX_EPOCH,
                footer_size_hint: file.footer_size as usize,
                bucket_id: file.bucket_id,
                stats: Default::default(),
                row_groups: None,
            });
        }
    }
    let snap_ref = TableSnapshotRef {
        table_id: table,
        version: head.version,
        snapshot_path: head.snapshot_path,
        schema_version: snapshot.schema_version,
    };
    Ok((snap_ref, planned, formats, pk_index_files))
}

fn empty_scan_plan(files: Vec<PlannedFile>) -> ScanPlan {
    ScanPlan {
        file_groups: if files.is_empty() {
            Vec::new()
        } else {
            vec![files]
        },
        statistics: Default::default(),
        pruning: PruningMetrics {
            manifests_before: 0,
            manifests_after: 0,
            files_before: 0,
            files_after: 0,
            bytes_before: 0,
            bytes_after: 0,
        },
        pushdown: Vec::new(),
        agg_result: None,
        output_order: None,
    }
}

fn instance_assignments(
    query_id: QueryId,
    assignments: &[ferrolap_query::distributed::ScanAssignment],
) -> Vec<InstanceAssignment> {
    assignments
        .iter()
        .enumerate()
        .map(|(idx, a)| InstanceAssignment {
            instance: InstanceId {
                query: query_id,
                fragment: FragmentId(idx as u32),
                index: 0,
            },
            node: a.node_id,
            files: a.files.clone(),
            row_visibility: a.row_visibility.clone(),
        })
        .collect()
}

fn batches_to_output(
    batches: &[RecordBatch],
    empty_schema: impl FnOnce() -> SchemaRef,
) -> Result<QueryOutput> {
    if batches.is_empty() {
        // 没有任何 batch 时不能返回零列 schema，按计划推导与单机一致的输出 schema。
        let schema = empty_schema();
        return Ok(QueryOutput::Rows {
            schema,
            stream: Box::pin(futures::stream::iter(
                std::iter::empty::<Result<RecordBatch>>(),
            )),
        });
    }
    let schema = batches[0].schema();
    let owned: Vec<Result<RecordBatch>> = batches.iter().cloned().map(Ok).collect();
    Ok(QueryOutput::Rows {
        schema,
        stream: Box::pin(futures::stream::iter(owned)),
    })
}

/// `SELECT `*`` 的输出 schema：按目录列顺序给出列名、类型与可空性。
fn table_scan_schema(table: &TableMeta) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.arrow_type(), c.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// S1-E7 显式列投影的输出 schema：列名按请求（书写形式或别名），类型与可空性沿用目录列。
fn scan_output_schema(table: &TableMeta, items: &[(usize, String)]) -> SchemaRef {
    Arc::new(Schema::new(
        items
            .iter()
            .map(|(idx, name)| {
                let col = &table.columns[*idx];
                Field::new(name, col.arrow_type(), col.nullable)
            })
            .collect::<Vec<_>>(),
    ))
}

/// S1-E7：把过滤并按 `scan_cols` 扫描投影后的 batch 投影到输出列。
///
/// `scan_cols[j]` 是扫描输出第 j 列对应的表列下标；输出第 k 列取 `items[k].0` 在
/// `scan_cols` 中的位置，并命名为 `items[k].1`。同一列可被多次输出（别名不同）。
fn project_scan_output(
    batches: &[RecordBatch],
    table: &TableMeta,
    scan_cols: &[usize],
    items: &[(usize, String)],
) -> Result<Vec<RecordBatch>> {
    let mut positions = Vec::with_capacity(items.len());
    for (idx, _) in items {
        let Some(pos) = scan_cols.iter().position(|c| c == idx) else {
            return Err(Error::internal("scan projection missing output column"));
        };
        positions.push(pos);
    }
    let schema = scan_output_schema(table, items);
    if batches.is_empty() {
        return Ok(vec![RecordBatch::new_empty(schema)]);
    }
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(positions.len());
        for &pos in &positions {
            if pos >= batch.num_columns() {
                return Err(Error::internal("scan projection out of range"));
            }
            cols.push(Arc::clone(batch.column(pos)));
        }
        out.push(
            RecordBatch::try_new(Arc::clone(&schema), cols)
                .map_err(|err| Error::internal(format!("scan project: {err}")))?,
        );
    }
    Ok(out)
}

/// GROUP BY 输出 schema：分组列沿用目录可空性，SUM 恒为可空 Int64。
fn group_sum_output_schema(group_name: &str, sum_alias: &str, group_nullable: bool) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(group_name, DataType::Int64, group_nullable),
        Field::new(sum_alias, DataType::Int64, true),
    ]))
}

fn project_group_sum(
    batches: &[RecordBatch],
    group_name: &str,
    sum_alias: &str,
    group_nullable: bool,
) -> Result<Vec<RecordBatch>> {
    if batches.is_empty() {
        let schema = group_sum_output_schema(group_name, sum_alias, group_nullable);
        return Ok(vec![RecordBatch::new_empty(schema)]);
    }
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_columns() < 2 {
            return Err(Error::internal("group-sum batch missing columns"));
        }
        let schema = group_sum_output_schema(group_name, sum_alias, group_nullable);
        out.push(
            RecordBatch::try_new(
                schema,
                vec![Arc::clone(batch.column(0)), Arc::clone(batch.column(1))],
            )
            .map_err(|err| Error::internal(format!("project group-sum: {err}")))?,
        );
    }
    Ok(out)
}

/// JOIN 投影输出 schema：内连接不补 NULL，输出列沿用源列的目录可空性。
fn join_output_schema(
    left: &TableMeta,
    right: &TableMeta,
    projection: &[JoinOutCol],
    out_names: &[String],
) -> SchemaRef {
    let fields: Vec<Field> = projection
        .iter()
        .zip(out_names.iter())
        .map(|(col, name)| {
            let (dt, nullable) = match col {
                JoinOutCol::Left(i) => (left.columns[*i].arrow_type(), left.columns[*i].nullable),
                JoinOutCol::Right(i) => {
                    (right.columns[*i].arrow_type(), right.columns[*i].nullable)
                }
            };
            Field::new(name, dt, nullable)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn project_join_output(
    batches: &[RecordBatch],
    left: &TableMeta,
    right: &TableMeta,
    left_key: usize,
    right_key: usize,
    projection: &[JoinOutCol],
    out_names: &[String],
) -> Result<Vec<RecordBatch>> {
    // hash_join_i64 输出 = left 全列 + right 去掉 right_key 后的列。
    let left_cols = left.columns.len();
    let map_right = |ri: usize| -> Result<usize> {
        if ri == right_key {
            // 右侧键列不在 join 输出中；等值内连接的匹配行左右键相等，取左侧键列。
            return Ok(left_key);
        }
        if ri < right_key {
            Ok(left_cols + ri)
        } else {
            Ok(left_cols + ri - 1)
        }
    };

    let schema = join_output_schema(left, right, projection, out_names);

    if batches.is_empty() {
        return Ok(vec![RecordBatch::new_empty(Arc::clone(&schema))]);
    }

    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.len());
        for col in projection {
            let idx = match col {
                JoinOutCol::Left(i) => *i,
                JoinOutCol::Right(i) => map_right(*i)?,
            };
            if idx >= batch.num_columns() {
                return Err(Error::internal("join projection out of range"));
            }
            cols.push(Arc::clone(batch.column(idx)));
        }
        out.push(
            RecordBatch::try_new(Arc::clone(&schema), cols)
                .map_err(|err| Error::internal(format!("join project: {err}")))?,
        );
    }
    Ok(out)
}

/// 分类阶段解析分布式内部表。
///
/// 名字无法解析为内部目录表（视图、information_schema、三段式外部目录名、
/// 不存在的库 / 表等）时返回 None，由分类视为「不在分布式子集」并回退单机，
/// 不把分类阶段的解析错误返回给调用方。回退后由原单机路径给出结果或错误。
/// 仅用于分类阶段；执行阶段的错误处理不受影响。
async fn resolve_internal_table(
    engine: &Engine,
    name: &ObjectName,
    current_db: Option<&str>,
) -> Option<TableMeta> {
    resolve_table(engine, name, current_db).await.ok()
}

async fn resolve_table(
    engine: &Engine,
    name: &ObjectName,
    current_db: Option<&str>,
) -> Result<TableMeta> {
    let parsed = ferrolap_sql::table_name(name)?;
    let database = parsed
        .database
        .as_deref()
        .or(current_db)
        .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
    engine.load_target(database, &parsed.table).await
}

fn simple_table_name(factor: &TableFactor) -> Option<&ObjectName> {
    match factor {
        TableFactor::Table {
            name,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_hints,
            ..
        } if with_hints.is_empty() && partitions.is_empty() && index_hints.is_empty() => Some(name),
        _ => None,
    }
}

/// 单表查询中可用于限定列名的关系名。
///
/// 有别名时只能用别名限定，别名会遮蔽表名；无别名时用表名。单机对限定符区分
/// 大小写（`N.grp` 报 ColumnNotFound），但别名限定符不区分大小写。
struct SingleRelation {
    qualifier: String,
    has_alias: bool,
}

impl SingleRelation {
    fn matches(&self, q: &str, table: &TableMeta) -> bool {
        qualifier_matches_relation(q, &self.qualifier, self.has_alias, table)
    }
}

/// 限定符是否指向该关系。
///
/// - 别名：不区分大小写；
/// - 表名：区分大小写；
/// - 有别名时表名被遮蔽，不再接受表名限定。
fn qualifier_matches_relation(q: &str, relation: &str, has_alias: bool, table: &TableMeta) -> bool {
    if has_alias {
        q.eq_ignore_ascii_case(relation)
    } else {
        q == table.name
    }
}

/// 列引用的限定符是否可解析到单表关系；未限定视为可解析。
///
/// 限定为 `db.table` 等其它形态时返回 false，回退单机由单机判定。
fn column_qualifier_matches(expr: &SqlExpr, relation: &SingleRelation, table: &TableMeta) -> bool {
    match expr {
        SqlExpr::Identifier(_) => true,
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 1 => true,
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
            relation.matches(&parts[0].value, table)
        }
        SqlExpr::Nested(inner) => column_qualifier_matches(inner, relation, table),
        _ => false,
    }
}

/// `WHERE col = N` 两侧列引用的限定符检查。无法识别的形态交给 parse_i64_eq 判为不支持。
fn filter_qualifiers_match(expr: &SqlExpr, relation: &SingleRelation, table: &TableMeta) -> bool {
    let SqlExpr::BinaryOp { left, right, .. } = expr else {
        return true;
    };
    [left.as_ref(), right.as_ref()].iter().all(|e| {
        matches!(e, SqlExpr::Identifier(_) | SqlExpr::CompoundIdentifier(_))
            .then(|| column_qualifier_matches(e, relation, table))
            .unwrap_or(true)
    })
}

/// SUM(col) 参数列的限定符检查。
fn sum_arg_qualifier_matches(expr: &SqlExpr, relation: &SingleRelation, table: &TableMeta) -> bool {
    let SqlExpr::Function(func) = expr else {
        return false;
    };
    let FunctionArguments::List(list) = &func.args else {
        return false;
    };
    match list.args.first() {
        Some(FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))) => {
            column_qualifier_matches(inner, relation, table)
        }
        _ => false,
    }
}

/// 列引用按书写形式组成的表达式名（`u.id` 或 `id`），与单机重复名检查一致。
fn column_schema_name(expr: &SqlExpr) -> String {
    match expr {
        SqlExpr::Identifier(ident) => ident.value.clone(),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
            format!("{}.{}", parts[0].value, parts[1].value)
        }
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 1 => parts[0].value.clone(),
        SqlExpr::Nested(inner) => column_schema_name(inner),
        other => other.to_string(),
    }
}

/// 带别名投影的表达式名。
///
/// 单机在别名与列名完全相同时不添加别名（例如 `u.id AS id` 的表达式名仍是 `u.id`），
/// 因此 `u.id, u.id AS id` 会被判为重名。
fn aliased_schema_name(expr: &SqlExpr, alias: &str) -> String {
    if expr_column_name(expr).as_deref() == Some(alias) {
        column_schema_name(expr)
    } else {
        alias.to_string()
    }
}

fn table_alias(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { alias: Some(a), .. } => Some(a.name.value.clone()),
        _ => None,
    }
}

fn column_index_i64(table: &TableMeta, name: &str) -> Option<usize> {
    table.columns.iter().position(|c| {
        c.name.eq_ignore_ascii_case(name) && matches!(c.logical_type, LogicalType::BigInt)
    })
}

fn column_index_any(table: &TableMeta, name: &str) -> Option<usize> {
    table
        .columns
        .iter()
        .position(|c| c.name.eq_ignore_ascii_case(name))
}

fn expr_column_name(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Identifier(ident) => Some(ident.value.clone()),
        SqlExpr::CompoundIdentifier(parts) if !parts.is_empty() => {
            Some(parts.last().unwrap().value.clone())
        }
        _ => None,
    }
}

fn compound_or_simple_column(expr: &SqlExpr) -> Option<(Option<String>, String)> {
    match expr {
        SqlExpr::Identifier(ident) => Some((None, ident.value.clone())),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((Some(parts[0].value.clone()), parts[1].value.clone()))
        }
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 1 => {
            Some((None, parts[0].value.clone()))
        }
        _ => None,
    }
}

fn parse_i64_eq(expr: &SqlExpr) -> Option<(String, i64)> {
    let SqlExpr::BinaryOp { left, op, right } = expr else {
        return None;
    };
    if *op != BinaryOperator::Eq {
        return None;
    }
    if let (Some(name), Some(lit)) = (expr_column_name(left), parse_i64_lit(right)) {
        return Some((name, lit));
    }
    if let (Some(lit), Some(name)) = (parse_i64_lit(left), expr_column_name(right)) {
        return Some((name, lit));
    }
    None
}

fn parse_i64_lit(expr: &SqlExpr) -> Option<i64> {
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::Number(text, _),
            ..
        }) => text.parse().ok(),
        SqlExpr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => parse_i64_lit(expr).map(|v| -v),
        _ => None,
    }
}

fn parse_sum_arg(expr: &SqlExpr) -> Option<String> {
    let SqlExpr::Function(func) = expr else {
        return None;
    };
    let name = func.name.0.last()?.as_ident()?.value.as_str();
    if !name.eq_ignore_ascii_case("sum") {
        return None;
    }
    if func.filter.is_some() || func.over.is_some() || !func.within_group.is_empty() {
        return None;
    }
    let FunctionArguments::List(list) = &func.args else {
        return None;
    };
    if list.args.len() != 1 || list.duplicate_treatment.is_some() {
        return None;
    }
    match &list.args[0] {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)) => expr_column_name(inner),
        _ => None,
    }
}

fn parse_join_eq(
    expr: &SqlExpr,
    left_q: &str,
    left_has_alias: bool,
    left: &TableMeta,
    right_q: &str,
    right_has_alias: bool,
    right: &TableMeta,
) -> Option<(usize, usize)> {
    let SqlExpr::BinaryOp {
        left: l,
        op,
        right: r,
    } = expr
    else {
        return None;
    };
    if *op != BinaryOperator::Eq {
        return None;
    }
    let try_pair = |a: &SqlExpr, b: &SqlExpr| -> Option<(usize, usize)> {
        let (aq, an) = compound_or_simple_column(a)?;
        let (bq, bn) = compound_or_simple_column(b)?;
        let a_is_left = match aq.as_deref() {
            Some(q) => qualifier_matches_relation(q, left_q, left_has_alias, left),
            None => column_index_i64(left, &an).is_some(),
        };
        let b_is_right = match bq.as_deref() {
            Some(q) => qualifier_matches_relation(q, right_q, right_has_alias, right),
            None => column_index_i64(right, &bn).is_some(),
        };
        if a_is_left && b_is_right {
            let li = column_index_i64(left, &an)?;
            let ri = column_index_i64(right, &bn)?;
            return Some((li, ri));
        }
        None
    };
    try_pair(l, r).or_else(|| try_pair(r, l).map(|(a, b)| (b, a)))
}
