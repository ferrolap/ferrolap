//! 多计算节点编排下的分布式 SQL 规划与远程控制面执行辅助（S1-E3）。
//!
//! 将分布式 SQL 子集（`SELECT * / 显式列投影 [WHERE col = N]` 与 `SELECT g, SUM(v) [AS alias] FROM t GROUP BY g`）
//! 解析为快照绑定的 [`FragmentSpecDag`]，按 [`ConsistentHashScanAssigner`] 分配到
//! `NodeRegistry` 活跃计算节点，并经 [`GrpcFragmentDispatcher`] 下发执行。
//! 子集之外的 SQL 返回 `Ok(None)`，由调用方回退单机执行。

use std::sync::Arc;
use std::time::UNIX_EPOCH;

use datafusion::arrow::array::{ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use ferrolap_catalog::{
    CatalogStore, ColumnMeta, KeysType, MetaCatalogStore, MetaStore, NodeInfo, Orientation,
    ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{Error, QueryId, Result};
use ferrolap_storage_api::{
    ManifestKind, PlannedFile, PruningMetrics, ScanPlan, SegmentFormatId, decode_manifest,
    decode_snapshot, decode_table_head,
};
use ferrolap_types::{BUCKET_SCHEME_V1, LogicalType};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    ObjectName, Query, Select, SelectItem, SetExpr, Statement, TableFactor, Value, ValueWithSpan,
};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;

use crate::distributed::assigner::{AssignPolicy, ConsistentHashScanAssigner};
use crate::distributed::compute::{ScanPushDown, SharedObjectStore};
use crate::distributed::dispatcher::{FragmentDispatcher, InstanceAssignment};
use crate::distributed::fragment::{
    FragmentId, InstanceId, split_scan_gather_dag, split_scan_hash_gather_dag,
};
use crate::distributed::grpc_dispatcher::GrpcFragmentDispatcher;
use crate::distributed::ops::merge_group_sums_i64;
use crate::distributed::plan::{TableSnapshotRef, bind_scan_plan};
use crate::distributed::shuffle::concat_batches;

/// 跨节点控制面 SQL 执行结果。
#[derive(Clone, Debug)]
pub struct RemoteSqlResult {
    /// 与单机一致的输出 Schema（含空结果集）。
    pub schema: SchemaRef,
    /// 汇聚后的输出批次。
    pub batches: Vec<RecordBatch>,
    /// 本次参与执行的计算节点分配数。
    pub assignments_count: usize,
}

enum RemotePlan {
    Scan {
        table: TableMeta,
        filter: Option<(usize, i64)>,
        projection: Option<Vec<(usize, String)>>,
    },
    GroupSum {
        table: TableMeta,
        group_col: usize,
        value_col: usize,
        group_name: String,
        sum_alias: String,
        group_nullable: bool,
    },
}

/// 判断 SQL 是否为单条 `SELECT` 查询（用于回退计数器分类）。
pub fn is_select_sql(sql: &str) -> bool {
    let Ok(mut stmts) = Parser::parse_sql(&MySqlDialect {}, sql) else {
        return false;
    };
    stmts.len() == 1 && matches!(stmts.pop(), Some(Statement::Query(_)))
}

/// 尝试将单条 SQL 经 [`GrpcFragmentDispatcher`] 分发到 `active_nodes` 执行。
///
/// 返回 `Ok(None)` 表示 SQL 不在分布式子集内，调用方应静默回退单机执行。
pub async fn execute_distributed_sql_on_nodes<S: MetaStore + 'static>(
    sql: &str,
    default_db: &str,
    meta: &Arc<S>,
    store: &SharedObjectStore,
    active_nodes: &[NodeInfo],
    dispatcher: &GrpcFragmentDispatcher,
    query_id: QueryId,
) -> Result<Option<RemoteSqlResult>> {
    if active_nodes.is_empty() {
        return Ok(None);
    }
    let Ok(mut stmts) = Parser::parse_sql(&MySqlDialect {}, sql) else {
        return Ok(None);
    };
    if stmts.len() != 1 {
        return Ok(None);
    }
    let Some(Statement::Query(query)) = stmts.pop() else {
        return Ok(None);
    };

    let catalog = MetaCatalogStore::new(Arc::clone(meta));
    let Some(plan) = plan_query(&query, default_db, &catalog).await? else {
        return Ok(None);
    };

    match plan {
        RemotePlan::Scan {
            table,
            filter,
            projection,
        } => {
            let (bound, file_formats) = load_bound_scan_plan(&table, meta, store).await?;
            let assigner = ConsistentHashScanAssigner;
            let mut assignments = bound.assign_to_nodes(
                query_id,
                &assigner,
                active_nodes,
                AssignPolicy::default(),
            )?;
            let out_schema = match &projection {
                None => crate::table_schema(&table),
                Some(cols) => projected_schema(&table, cols),
            };
            if assignments.is_empty() {
                return Ok(Some(RemoteSqlResult {
                    schema: out_schema,
                    batches: Vec::new(),
                    assignments_count: 0,
                }));
            }
            patch_assignment_formats(&mut assignments, &file_formats);

            // 若有显式投影，扫描投影取输出列与过滤列的去重并集（按表列序）。
            let (scan_proj, out_remap) = match &projection {
                None => (None, None),
                Some(cols) => {
                    let mut scan_cols: Vec<usize> = cols.iter().map(|(idx, _)| *idx).collect();
                    if let Some((fcol, _)) = filter {
                        scan_cols.push(fcol);
                    }
                    scan_cols.sort_unstable();
                    scan_cols.dedup();
                    let remap: Vec<(usize, String)> = cols
                        .iter()
                        .filter_map(|(tbl_idx, alias)| {
                            scan_cols
                                .iter()
                                .position(|c| c == tbl_idx)
                                .map(|pos| (pos, alias.clone()))
                        })
                        .collect();
                    (Some(scan_cols), Some(remap))
                }
            };

            let pushdown = ScanPushDown {
                projection: scan_proj,
                filter_i64_eq: filter,
            };
            let dag = split_scan_gather_dag(query_id, &bound, &assignments, pushdown);
            let instances = to_instance_assignments(query_id, &assignments);
            let assignments_count = instances.len();
            let exec_res = dispatcher
                .exec(query_id, &dag, &instances)
                .await?
                .join()
                .await?;

            let batches = match out_remap {
                None => exec_res.gathered,
                Some(remap) => {
                    let mut projected = Vec::with_capacity(exec_res.gathered.len());
                    for batch in &exec_res.gathered {
                        let arrays: Vec<ArrayRef> = remap
                            .iter()
                            .map(|(pos, _)| Arc::clone(batch.column(*pos)))
                            .collect();
                        projected.push(
                            RecordBatch::try_new(Arc::clone(&out_schema), arrays)
                                .map_err(|err| Error::internal(format!("project output: {err}")))?,
                        );
                    }
                    projected
                }
            };
            let final_batches = if let Some(first) = batches.first() {
                vec![concat_batches(first.schema(), &batches)?]
            } else {
                Vec::new()
            };
            Ok(Some(RemoteSqlResult {
                schema: out_schema,
                batches: final_batches,
                assignments_count,
            }))
        }
        RemotePlan::GroupSum {
            table,
            group_col,
            value_col,
            group_name,
            sum_alias,
            group_nullable,
        } => {
            let (bound, file_formats) = load_bound_scan_plan(&table, meta, store).await?;
            let assigner = ConsistentHashScanAssigner;
            let mut assignments = bound.assign_to_nodes(
                query_id,
                &assigner,
                active_nodes,
                AssignPolicy::default(),
            )?;
            let out_schema = Arc::new(Schema::new(vec![
                Field::new(group_name, DataType::Int64, group_nullable),
                Field::new(sum_alias, DataType::Int64, true),
            ]));
            if assignments.is_empty() {
                return Ok(Some(RemoteSqlResult {
                    schema: out_schema,
                    batches: Vec::new(),
                    assignments_count: 0,
                }));
            }
            patch_assignment_formats(&mut assignments, &file_formats);
            let dag = split_scan_hash_gather_dag(
                query_id,
                &bound,
                &assignments,
                4,
                vec![0],
                ScanPushDown::default(),
            );
            let instances = to_instance_assignments(query_id, &assignments);
            let assignments_count = instances.len();
            let exec_res = dispatcher
                .exec_group_sum(query_id, &dag, &instances, group_col, value_col)
                .await?
                .join()
                .await?;
            let batches = if exec_res.gathered.is_empty() {
                Vec::new()
            } else {
                let merged = merge_group_sums_i64(&exec_res.gathered)?;
                let renamed = RecordBatch::try_new(
                    Arc::clone(&out_schema),
                    vec![Arc::clone(merged.column(0)), Arc::clone(merged.column(1))],
                )
                .map_err(|err| Error::internal(format!("rename group sum batch: {err}")))?;
                vec![renamed]
            };
            Ok(Some(RemoteSqlResult {
                schema: out_schema,
                batches,
                assignments_count,
            }))
        }
    }
}

fn to_instance_assignments(
    query_id: QueryId,
    assignments: &[crate::distributed::plan::ScanAssignment],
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

fn patch_assignment_formats(
    assignments: &mut [crate::distributed::plan::ScanAssignment],
    formats: &std::collections::HashMap<String, SegmentFormatId>,
) {
    for a in assignments {
        for f in &mut a.files {
            if let Some(&fmt) = formats.get(&f.path) {
                f.format = fmt;
            }
        }
    }
}

async fn load_bound_scan_plan<S: MetaStore>(
    table: &TableMeta,
    meta: &Arc<S>,
    store: &SharedObjectStore,
) -> Result<(
    crate::distributed::plan::BoundScanPlan,
    std::collections::HashMap<String, SegmentFormatId>,
)> {
    let head_key = table_head_key(table.id);
    let head_bytes = meta
        .get(head_key.as_slice(), ReadOptions::default())
        .await
        .map_err(|err| Error::internal(format!("read table head: {err}")))?
        .ok_or_else(|| Error::internal(format!("table {} has no head", table.name)))?;
    let head = decode_table_head(&head_bytes)?;

    let snap_bytes = store
        .get(&Path::from(head.snapshot_path.as_str()))
        .await
        .map_err(|err| Error::internal(format!("get snapshot {}: {err}", head.snapshot_path)))?
        .bytes()
        .await
        .map_err(|err| Error::internal(format!("read snapshot bytes: {err}")))?;
    let snapshot = decode_snapshot(&head.snapshot_path, &snap_bytes)?;

    let mut planned = Vec::new();
    let mut formats = std::collections::HashMap::new();
    for mref in &snapshot.manifests {
        if mref.kind == ManifestKind::PkIndex {
            continue;
        }
        let mbytes = store
            .get(&Path::from(mref.path.as_str()))
            .await
            .map_err(|err| Error::internal(format!("get manifest {}: {err}", mref.path)))?
            .bytes()
            .await
            .map_err(|err| Error::internal(format!("read manifest bytes: {err}")))?;
        let manifest = decode_manifest(&mref.path, &mbytes)?;
        if manifest.kind == ManifestKind::PkIndex {
            continue;
        }
        for file in manifest.files {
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
        table_id: table.id,
        version: head.version,
        snapshot_path: head.snapshot_path,
        schema_version: snapshot.schema_version,
    };
    let scan_plan = ScanPlan {
        file_groups: if planned.is_empty() {
            Vec::new()
        } else {
            vec![planned]
        },
        output_order: None,
        pushdown: Vec::new(),
        pruning: PruningMetrics::default(),
        agg_result: None,
        statistics: Default::default(),
    };
    let mut bound = bind_scan_plan(snap_ref, scan_plan);
    bound.bucket_scheme_version = BUCKET_SCHEME_V1;
    Ok((bound, formats))
}

async fn plan_query<S: MetaStore>(
    query: &Query,
    default_db: &str,
    catalog: &MetaCatalogStore<S>,
) -> Result<Option<RemotePlan>> {
    // 查询级 / SELECT 级子句守卫与 distributed_sql.rs 的 classify_distributed_select 对齐：
    // 任一不在子集内的子句都返回 Ok(None)，由调用方回退单机。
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
    if select.from.len() != 1 {
        return Ok(None);
    }
    let from = &select.from[0];
    if !from.joins.is_empty() {
        return Ok(None);
    }
    let Some((name, alias)) = plain_table_factor(&from.relation) else {
        return Ok(None);
    };
    let Some(table) = resolve_table(name, default_db, catalog).await? else {
        return Ok(None);
    };
    // 有别名时只能用别名限定列名（别名遮蔽表名）；无别名时用表名。
    let relation = SingleRelation {
        qualifier: alias
            .as_ref()
            .map_or_else(|| table.name.clone(), |a| a.name.value.clone()),
        has_alias: alias.is_some(),
    };
    // 与 check_read_model 对齐：仅列存 DUPLICATE KEY 表走多进程分布式路径；
    // 行存 / hybrid 的 DUPLICATE KEY、以及主键/唯一键行表（含 S1-E8 可见性扫描）一律回退单机。
    if table.orientation != Orientation::Column || table.keys_type != KeysType::DupKeys {
        return Ok(None);
    }

    let group_exprs = match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if modifiers.is_empty() => exprs.as_slice(),
        _ => return Ok(None),
    };

    if !group_exprs.is_empty() {
        return Ok(plan_group_sum(select, group_exprs, table, &relation));
    }

    let filter = match &select.selection {
        None => None,
        Some(expr) => match parse_i64_eq_filter(expr, &table, &relation) {
            Some(f) => Some(f),
            None => return Ok(None),
        },
    };

    if select.projection.len() == 1 && matches!(select.projection[0], SelectItem::Wildcard(_)) {
        return Ok(Some(RemotePlan::Scan {
            table,
            filter,
            projection: None,
        }));
    }

    let Some(cols) = classify_scan_projection(select, &table, &relation) else {
        return Ok(None);
    };
    if cols.is_empty() {
        return Ok(None);
    }
    Ok(Some(RemotePlan::Scan {
        table,
        filter,
        projection: Some(cols),
    }))
}

fn plan_group_sum(
    select: &Select,
    group_exprs: &[SqlExpr],
    table: TableMeta,
    relation: &SingleRelation,
) -> Option<RemotePlan> {
    if select.selection.is_some() || group_exprs.len() != 1 || select.projection.len() != 2 {
        return None;
    }
    let grp_ident = extract_ident(&group_exprs[0], relation, &table)?;
    let (group_col, grp_meta) = find_i64_column(&table, &grp_ident)?;

    // 输出表达式名（用于重复名检查）与 distributed_sql.rs 的 classify_group_sum 对齐。
    let mut unique_keys = Vec::with_capacity(2);

    // 分组列输出是否保留关系限定：与 classify_scan_projection 相同，
    // 未起别名且书写列名与目录列名相同，或别名与目录列名相同，则保留限定。
    let (group_name, group_qualified) = match &select.projection[0] {
        SelectItem::UnnamedExpr(expr) => {
            let written = extract_ident(expr, relation, &table)?;
            if !written.eq_ignore_ascii_case(&grp_meta.name) {
                return None;
            }
            unique_keys.push(column_schema_name(expr));
            // 未起别名时输出列名沿用书写形式（保留大小写）。
            let out = column_ident(expr)?.value.clone();
            let qualified = out == grp_meta.name;
            (out, qualified)
        }
        SelectItem::ExprWithAlias { expr, alias } => {
            let written = extract_ident(expr, relation, &table)?;
            if !written.eq_ignore_ascii_case(&grp_meta.name) {
                return None;
            }
            unique_keys.push(aliased_schema_name(expr, &alias.value));
            let qualified = alias.value == grp_meta.name;
            (alias.value.clone(), qualified)
        }
        _ => return None,
    };

    let (p1_expr, sum_alias) = match &select.projection[1] {
        SelectItem::UnnamedExpr(expr) => {
            unique_keys.push(expr.to_string());
            // 未起别名时沿用 SQL 原文（如 SUM(val)、SUM(m.val)），与单机一致。
            (expr, expr.to_string())
        }
        SelectItem::ExprWithAlias { expr, alias } => {
            unique_keys.push(alias.value.clone());
            (expr, alias.value.clone())
        }
        _ => return None,
    };
    let SqlExpr::Function(func) = p1_expr else {
        return None;
    };
    if !func.name.to_string().eq_ignore_ascii_case("sum") {
        return None;
    }
    // 聚合修饰符与 distributed_sql.rs 的 parse_sum_arg 对齐：SUM(DISTINCT ...)、FILTER、窗口、
    // WITHIN GROUP、参数子句都会改变语义，一律回退单机，避免被当作普通 SUM 静默计算。
    if func.filter.is_some() || func.over.is_some() || !func.within_group.is_empty() {
        return None;
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.args.len() != 1
        || arg_list.duplicate_treatment.is_some()
        || !arg_list.clauses.is_empty()
    {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_expr)) = &arg_list.args[0] else {
        return None;
    };
    let val_ident = extract_ident(arg_expr, relation, &table)?;
    let (value_col, _) = find_i64_column(&table, &val_ident)?;
    // 重复输出表达式名时单机报错，回退单机给出原错误。
    if unique_keys.len() == 2 && unique_keys[0] == unique_keys[1] {
        return None;
    }
    // 分组列输出保留限定（如 m.grp）而 SUM 输出为非限定同名（如 SUM(val) AS grp）时，
    // 单机构造输出 Schema 报 AmbiguousColumn；回退单机给出同样错误。SUM 输出从不保留限定。
    if group_qualified && group_name == sum_alias {
        return None;
    }
    let group_nullable = grp_meta.nullable;
    Some(RemotePlan::GroupSum {
        table,
        group_col,
        value_col,
        group_name,
        sum_alias,
        group_nullable,
    })
}

/// 显式列投影规划，口径与 distributed_sql.rs 的 classify_scan_projection 对齐：
/// 输出列名未起别名时保留书写形式；按表达式名做重复检查；限定字段与非限定字段同名时回退单机。
fn classify_scan_projection(
    select: &Select,
    table: &TableMeta,
    relation: &SingleRelation,
) -> Option<Vec<(usize, String)>> {
    if select.projection.is_empty() {
        return None;
    }
    let mut items = Vec::with_capacity(select.projection.len());
    let mut unique_keys: Vec<String> = Vec::with_capacity(select.projection.len());
    let mut fields: Vec<(bool, String)> = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(expr) => (expr, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => return None,
        };
        let written = column_ident(expr)?;
        let col_name = extract_ident(expr, relation, table)?;
        let (idx, col) = find_i64_column(table, &col_name)?;
        let catalog_name = col.name.as_str();
        let out_name = match alias {
            Some(alias) => alias.value.clone(),
            None => written.value.clone(),
        };
        let qualified = format!("{}.{catalog_name}", relation.qualifier);
        let key = match alias {
            Some(alias) if alias.value == catalog_name => qualified,
            Some(alias) => alias.value.clone(),
            None if written.value != catalog_name => written.value.clone(),
            None => qualified,
        };
        unique_keys.push(key);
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

fn column_ident(expr: &SqlExpr) -> Option<&sqlparser::ast::Ident> {
    match expr {
        SqlExpr::Identifier(ident) => Some(ident),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 1 || parts.len() == 2 => parts.last(),
        SqlExpr::Nested(inner) => column_ident(inner),
        _ => None,
    }
}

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

fn aliased_schema_name(expr: &SqlExpr, alias: &str) -> String {
    match extract_ident_unqualified(expr) {
        Some(name) if name == alias => column_schema_name(expr),
        _ => alias.to_string(),
    }
}

fn extract_ident_unqualified(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Identifier(id) => Some(id.value.clone()),
        SqlExpr::CompoundIdentifier(parts) if !parts.is_empty() => {
            Some(parts.last()?.value.clone())
        }
        SqlExpr::Nested(inner) => extract_ident_unqualified(inner),
        _ => None,
    }
}

/// 受支持的单表 FROM 因子，口径与 distributed_sql.rs 的 simple_table_name 对齐并额外检查别名：
/// 表函数参数、WITH 提示、版本（时间旅行）、WITH ORDINALITY、PARTITION 分区选择、JSON 路径、
/// TABLESAMPLE、索引提示任一出现，或别名带列清单 / AT 索引别名时返回 None，调用方回退单机。
/// 不使用 `..`，以便解析库新增字段时在此显式决定是否支持。
fn plain_table_factor(
    factor: &TableFactor,
) -> Option<(&ObjectName, &Option<sqlparser::ast::TableAlias>)> {
    match factor {
        TableFactor::Table {
            name,
            alias,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
            sample: None,
            index_hints,
        } if with_hints.is_empty()
            && partitions.is_empty()
            && index_hints.is_empty()
            && alias
                .as_ref()
                .is_none_or(|a| a.columns.is_empty() && a.at.is_none()) =>
        {
            Some((name, alias))
        }
        _ => None,
    }
}

async fn resolve_table<S: MetaStore>(
    name: &ObjectName,
    default_db: &str,
    catalog: &MetaCatalogStore<S>,
) -> Result<Option<TableMeta>> {
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|p| p.as_ident().map(|id| id.value.clone()))
        .collect();
    let (db_name, tbl_name) = match parts.as_slice() {
        [tbl] => (default_db.to_string(), tbl.clone()),
        [db, tbl] => (db.clone(), tbl.clone()),
        _ => return Ok(None),
    };
    let Some(db) = catalog.database_by_name(&db_name).await? else {
        return Ok(None);
    };
    catalog.table_by_name(db.id, &tbl_name).await
}

/// 单表查询中可用于限定列名的关系名（语义同 distributed_sql.rs 的 SingleRelation）。
struct SingleRelation {
    qualifier: String,
    has_alias: bool,
}

impl SingleRelation {
    /// 限定符是否指向该关系：别名不区分大小写；表名区分大小写；有别名时表名被遮蔽。
    fn matches(&self, q: &str, table: &TableMeta) -> bool {
        if self.has_alias {
            q.eq_ignore_ascii_case(&self.qualifier)
        } else {
            q == table.name
        }
    }
}

/// 解析列引用并返回列名；限定符无法解析到 FROM 关系（如 WRONG.col、db.table.col）
/// 或非列引用时返回 None，调用方回退单机。
fn extract_ident(expr: &SqlExpr, relation: &SingleRelation, table: &TableMeta) -> Option<String> {
    match expr {
        SqlExpr::Identifier(id) => Some(id.value.clone()),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 1 => Some(parts[0].value.clone()),
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => relation
            .matches(&parts[0].value, table)
            .then(|| parts[1].value.clone()),
        SqlExpr::Nested(inner) => extract_ident(inner, relation, table),
        _ => None,
    }
}

fn find_i64_column<'a>(table: &'a TableMeta, name: &str) -> Option<(usize, &'a ColumnMeta)> {
    table.columns.iter().enumerate().find(|(_, c)| {
        c.name.eq_ignore_ascii_case(name) && matches!(c.logical_type, LogicalType::BigInt)
    })
}

fn parse_i64_eq_filter(
    expr: &SqlExpr,
    table: &TableMeta,
    relation: &SingleRelation,
) -> Option<(usize, i64)> {
    let SqlExpr::BinaryOp { left, op, right } = expr else {
        return None;
    };
    if *op != BinaryOperator::Eq {
        return None;
    }
    if let (Some(col), Some(lit)) = (extract_ident(left, relation, table), parse_i64_lit(right)) {
        return find_i64_column(table, &col).map(|(idx, _)| (idx, lit));
    }
    if let (Some(lit), Some(col)) = (parse_i64_lit(left), extract_ident(right, relation, table)) {
        return find_i64_column(table, &col).map(|(idx, _)| (idx, lit));
    }
    None
}

fn parse_i64_lit(expr: &SqlExpr) -> Option<i64> {
    match expr {
        SqlExpr::Value(ValueWithSpan {
            value: Value::Number(n, _),
            ..
        }) => n.parse::<i64>().ok(),
        SqlExpr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => parse_i64_lit(expr).and_then(i64::checked_neg),
        _ => None,
    }
}

fn projected_schema(table: &TableMeta, cols: &[(usize, String)]) -> SchemaRef {
    let base = crate::table_schema(table);
    Arc::new(Schema::new(
        cols.iter()
            .map(|(idx, alias)| {
                let f = base.field(*idx);
                Field::new(alias, f.data_type().clone(), f.is_nullable())
            })
            .collect::<Vec<_>>(),
    ))
}

/// 跨节点 Hash Join 的执行结果（S1-E4 阶段 B）。
///
/// 仅供 S1-E4 阶段 B 验收测试使用，不属于对外稳定接口，生产查询路径不会调用。
#[derive(Clone, Debug)]
pub struct RemoteJoinResult {
    /// Join 输出批次（左表全部列 + 右表去掉 Join 键后的列）。
    pub batches: Vec<RecordBatch>,
    /// 参与执行的左右两侧扫描分配数之和。
    pub assignments_count: usize,
}

async fn resolve_table_by_name<S: MetaStore>(
    name: &str,
    default_db: &str,
    catalog: &MetaCatalogStore<S>,
) -> Result<TableMeta> {
    let (db_name, tbl_name) = match name.split_once('.') {
        Some((db, tbl)) => (db.to_string(), tbl.to_string()),
        None => (default_db.to_string(), name.to_string()),
    };
    let db = catalog
        .database_by_name(&db_name)
        .await?
        .ok_or_else(|| Error::internal(format!("database {db_name} not found")))?;
    catalog
        .table_by_name(db.id, &tbl_name)
        .await?
        .ok_or_else(|| Error::internal(format!("table {name} not found")))
}

/// 经 [`GrpcFragmentDispatcher::exec_hash_join`] 在活跃计算节点上执行两表 Int64 等值 Hash Join。
///
/// 两侧扫描 leaf 在计算节点上按 Join 键 Hash 分区，并经各自 `NodeAddrs::flight` 发布；
/// 协调端按分区经 `do_get` 拉取后执行分区内 Join。仅支持列存 DUPLICATE KEY 表与 BIGINT 键列，
/// 其它情况返回 `ErrorKind::Unsupported`。本函数不改变远程 SQL 子集判定：SQL 文本中的 JOIN
/// 仍由调用方回退单机执行。
///
/// 仅供 S1-E4 阶段 B 验收测试使用，不属于对外稳定接口，生产查询路径不会调用。
#[allow(clippy::too_many_arguments)]
pub async fn execute_distributed_hash_join_on_nodes<S: MetaStore + 'static>(
    left_table: &str,
    right_table: &str,
    left_key: &str,
    right_key: &str,
    default_db: &str,
    meta: &Arc<S>,
    store: &SharedObjectStore,
    active_nodes: &[NodeInfo],
    dispatcher: &GrpcFragmentDispatcher,
    query_id: QueryId,
) -> Result<RemoteJoinResult> {
    if active_nodes.is_empty() {
        return Err(Error::unsupported(
            "no active compute nodes for distributed hash join",
        ));
    }
    let catalog = MetaCatalogStore::new(Arc::clone(meta));
    let left = resolve_table_by_name(left_table, default_db, &catalog).await?;
    let right = resolve_table_by_name(right_table, default_db, &catalog).await?;
    for table in [&left, &right] {
        if table.orientation != Orientation::Column || table.keys_type != KeysType::DupKeys {
            return Err(Error::unsupported(format!(
                "distributed hash join supports columnar DUPLICATE KEY tables only: {}",
                table.name
            )));
        }
    }
    let (lk, _) = find_i64_column(&left, left_key).ok_or_else(|| {
        Error::unsupported(format!("left join key {left_key} must be a BIGINT column"))
    })?;
    let (rk, _) = find_i64_column(&right, right_key).ok_or_else(|| {
        Error::unsupported(format!(
            "right join key {right_key} must be a BIGINT column"
        ))
    })?;

    let assigner = ConsistentHashScanAssigner;
    let mut sides = Vec::new();
    for table in [&left, &right] {
        let (bound, formats) = load_bound_scan_plan(table, meta, store).await?;
        let mut assignments =
            bound.assign_to_nodes(query_id, &assigner, active_nodes, AssignPolicy::default())?;
        patch_assignment_formats(&mut assignments, &formats);
        let dag = split_scan_gather_dag(query_id, &bound, &assignments, ScanPushDown::default());
        let instances = to_instance_assignments(query_id, &assignments);
        sides.push((dag, instances));
    }
    let (right_dag, right_instances) = sides.pop().expect("right side planned");
    let (left_dag, left_instances) = sides.pop().expect("left side planned");
    let assignments_count = left_instances.len() + right_instances.len();
    let result = dispatcher
        .exec_hash_join(
            query_id,
            &left_dag,
            &left_instances,
            &right_dag,
            &right_instances,
            lk,
            rk,
            4,
            ferrolap_types::BUCKET_SCHEME_V1,
        )
        .await?
        .join()
        .await?;
    Ok(RemoteJoinResult {
        batches: result.gathered,
        assignments_count,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use ferrolap_catalog::ColumnMeta;
    use ferrolap_common::{ColumnId, DbId, TableId};
    use sqlparser::dialect::GenericDialect;

    use super::*;

    fn metrics_table() -> TableMeta {
        let col = |id: u64, name: &str| ColumnMeta {
            id: ColumnId(id),
            name: name.into(),
            logical_type: LogicalType::BigInt,
            nullable: true,
            comment: None,
        };
        TableMeta::duplicate_column(
            TableId(1),
            DbId(1),
            "metrics",
            vec![col(1, "id"), col(2, "grp"), col(3, "val")],
        )
    }

    /// 用 GenericDialect 解析（MySQL 方言不接受 FILTER / QUALIFY 等语法），返回单条查询。
    fn parse_query(sql: &str) -> Query {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        assert_eq!(stmts.len(), 1);
        match stmts.pop().unwrap() {
            Statement::Query(q) => *q,
            other => panic!("expected query, got {other:?}"),
        }
    }

    fn select_of(query: &Query) -> &Select {
        match query.body.as_ref() {
            SetExpr::Select(select) => select,
            other => panic!("expected select, got {other:?}"),
        }
    }

    fn relation(alias: Option<&str>) -> SingleRelation {
        SingleRelation {
            qualifier: alias.unwrap_or("metrics").to_string(),
            has_alias: alias.is_some(),
        }
    }

    fn group_sum_plan(sql: &str) -> Option<RemotePlan> {
        let query = parse_query(sql);
        let select = select_of(&query);
        let group_exprs = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs.clone(),
            _ => panic!("expected group by expressions"),
        };
        plan_group_sum(select, &group_exprs, metrics_table(), &relation(None))
    }

    #[test]
    fn plain_group_sum_is_supported() {
        assert!(matches!(
            group_sum_plan("SELECT grp, SUM(val) AS total FROM metrics GROUP BY grp"),
            Some(RemotePlan::GroupSum { .. })
        ));
    }

    #[test]
    fn sum_distinct_is_rejected_for_standalone_fallback() {
        assert!(
            group_sum_plan("SELECT grp, SUM(DISTINCT val) AS total FROM metrics GROUP BY grp")
                .is_none()
        );
    }

    #[test]
    fn sum_filter_clause_is_rejected_for_standalone_fallback() {
        assert!(
            group_sum_plan(
                "SELECT grp, SUM(val) FILTER (WHERE id > 1) AS total FROM metrics GROUP BY grp"
            )
            .is_none()
        );
    }

    #[test]
    fn sum_over_window_is_rejected_for_standalone_fallback() {
        assert!(
            group_sum_plan(
                "SELECT grp, SUM(val) OVER (PARTITION BY grp) AS total FROM metrics GROUP BY grp"
            )
            .is_none()
        );
    }

    #[test]
    fn qualify_and_fetch_clauses_are_detected_for_standalone_fallback() {
        let qualify = parse_query("SELECT id, val FROM metrics QUALIFY id > 1");
        assert!(select_of(&qualify).qualify.is_some());
        let fetch = parse_query("SELECT id, val FROM metrics FETCH FIRST 2 ROWS ONLY");
        assert!(fetch.fetch.is_some());
    }

    #[test]
    fn column_qualifiers_must_resolve_to_from_relation() {
        let table = metrics_table();
        let ident = |sql: &str| -> SqlExpr {
            let q = parse_query(sql);
            match &select_of(&q).projection[0] {
                SelectItem::UnnamedExpr(e) => e.clone(),
                other => panic!("expected expr, got {other:?}"),
            }
        };
        let plain = relation(None);
        assert_eq!(
            extract_ident(&ident("SELECT id FROM metrics"), &plain, &table).as_deref(),
            Some("id")
        );
        assert_eq!(
            extract_ident(&ident("SELECT metrics.id FROM metrics"), &plain, &table).as_deref(),
            Some("id")
        );
        assert_eq!(
            extract_ident(&ident("SELECT wrong_table.id FROM metrics"), &plain, &table),
            None
        );
        assert_eq!(
            extract_ident(&ident("SELECT METRICS.id FROM metrics"), &plain, &table),
            None
        );
        assert_eq!(
            extract_ident(&ident("SELECT db.metrics.id FROM metrics"), &plain, &table),
            None
        );

        let aliased = relation(Some("m"));
        assert_eq!(
            extract_ident(&ident("SELECT m.id FROM metrics m"), &aliased, &table).as_deref(),
            Some("id")
        );
        assert_eq!(
            extract_ident(&ident("SELECT M.id FROM metrics m"), &aliased, &table).as_deref(),
            Some("id")
        );
        // 有别名时表名被遮蔽。
        assert_eq!(
            extract_ident(&ident("SELECT metrics.id FROM metrics m"), &aliased, &table),
            None
        );
    }

    /// 解析 SQL 并返回 FROM 的唯一表因子是否被判定为普通单表。
    fn plain_factor_supported(
        sql: &str,
        dialect: &dyn sqlparser::dialect::Dialect,
    ) -> Option<bool> {
        let mut stmts = Parser::parse_sql(dialect, sql).ok()?;
        if stmts.len() != 1 {
            return None;
        }
        let Statement::Query(q) = stmts.pop()? else {
            return None;
        };
        let SetExpr::Select(select) = q.body.as_ref() else {
            return None;
        };
        Some(plain_table_factor(&select.from.first()?.relation).is_some())
    }

    #[test]
    fn plain_table_factors_are_supported() {
        for sql in [
            "SELECT * FROM metrics",
            "SELECT * FROM s1e3fb.metrics",
            "SELECT * FROM metrics AS m",
            "SELECT * FROM metrics m",
        ] {
            assert_eq!(
                plain_factor_supported(sql, &GenericDialect {}),
                Some(true),
                "{sql}"
            );
            assert_eq!(
                plain_factor_supported(sql, &MySqlDialect {}),
                Some(true),
                "{sql}"
            );
        }
    }

    #[test]
    fn alias_column_lists_are_rejected_for_standalone_fallback() {
        for sql in [
            "SELECT * FROM metrics AS m (a, b, c)",
            "SELECT * FROM metrics AS m (a, b)",
            "SELECT * FROM metrics m (a, b, c)",
        ] {
            assert_eq!(
                plain_factor_supported(sql, &GenericDialect {}),
                Some(false),
                "{sql}"
            );
        }
    }

    #[test]
    fn partition_selection_and_index_hints_are_rejected_for_standalone_fallback() {
        for sql in [
            "SELECT * FROM metrics PARTITION (p0)",
            "SELECT * FROM metrics PARTITION (p0, p1)",
            "SELECT * FROM metrics USE INDEX (idx)",
            "SELECT * FROM metrics FORCE INDEX (idx)",
            "SELECT * FROM metrics IGNORE INDEX (idx)",
        ] {
            assert_eq!(
                plain_factor_supported(sql, &MySqlDialect {}),
                Some(false),
                "{sql}"
            );
        }
    }

    #[test]
    fn other_table_factor_modifiers_are_rejected_for_standalone_fallback() {
        // 能被解析且带表因子修饰的形态必须判为不支持；解析失败的形态由调用方按非 SELECT 走单机。
        let cases = [
            "SELECT * FROM metrics TABLESAMPLE BERNOULLI(10)",
            "SELECT * FROM metrics TABLESAMPLE SYSTEM (10 PERCENT)",
            "SELECT * FROM metrics WITH (NOLOCK)",
            "SELECT * FROM metrics(1)",
            "SELECT * FROM generate_series(1, 10) WITH ORDINALITY",
            "SELECT * FROM metrics FOR SYSTEM_TIME AS OF '2020-01-01'",
        ];
        let mut rejected = 0;
        for sql in cases {
            for dialect in [
                &GenericDialect {} as &dyn sqlparser::dialect::Dialect,
                &MySqlDialect {},
            ] {
                if let Some(supported) = plain_factor_supported(sql, dialect) {
                    assert!(!supported, "{sql}");
                    rejected += 1;
                }
            }
        }
        assert!(rejected > 0, "no table factor modifier case was parsed");
    }

    #[test]
    fn duplicate_group_sum_output_names_are_rejected_for_standalone_fallback() {
        assert!(group_sum_plan("SELECT grp, SUM(val) AS grp FROM metrics GROUP BY grp").is_none());
        assert!(
            group_sum_plan("SELECT grp AS total, SUM(val) AS total FROM metrics GROUP BY grp")
                .is_none()
        );
    }

    #[test]
    fn unaliased_sum_output_name_uses_sql_source_text() {
        match group_sum_plan("SELECT grp, SUM(val) FROM metrics GROUP BY grp") {
            Some(RemotePlan::GroupSum { sum_alias, .. }) => {
                assert_eq!(sum_alias, "SUM(val)");
            }
            _ => panic!("expected GroupSum"),
        }
        let query = parse_query("SELECT grp, SUM(m.val) FROM metrics AS m GROUP BY grp");
        let select = select_of(&query);
        let group_exprs = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs.clone(),
            _ => panic!("expected group by"),
        };
        let plan = plan_group_sum(select, &group_exprs, metrics_table(), &relation(Some("m")));
        match plan {
            Some(RemotePlan::GroupSum {
                sum_alias,
                group_name,
                ..
            }) => {
                assert_eq!(group_name, "grp");
                assert_eq!(sum_alias, "SUM(m.val)");
            }
            _ => panic!("expected GroupSum with alias relation"),
        }
    }

    #[test]
    fn unaliased_projection_and_group_names_preserve_written_case() {
        let table = metrics_table();
        let query = parse_query("SELECT ID FROM metrics");
        let select = select_of(&query);
        let cols = classify_scan_projection(select, &table, &relation(None)).expect("projection");
        assert_eq!(cols, vec![(0, "ID".to_string())]);

        match group_sum_plan("SELECT GRP, SUM(val) AS total FROM metrics GROUP BY grp") {
            Some(RemotePlan::GroupSum { group_name, .. }) => {
                assert_eq!(group_name, "GRP");
            }
            _ => panic!("expected GroupSum"),
        }
    }

    #[test]
    fn group_sum_preserves_catalog_nullability() {
        let mut table = metrics_table();
        table.columns[1].nullable = false;
        let query = parse_query("SELECT grp, SUM(val) AS total FROM metrics GROUP BY grp");
        let select = select_of(&query);
        let group_exprs = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs.clone(),
            _ => panic!("expected group by"),
        };
        match plan_group_sum(select, &group_exprs, table, &relation(None)) {
            Some(RemotePlan::GroupSum { group_nullable, .. }) => {
                assert!(!group_nullable);
            }
            _ => panic!("expected GroupSum"),
        }
    }

    #[test]
    fn duplicate_scan_projection_names_are_rejected_for_standalone_fallback() {
        let table = metrics_table();
        let query = parse_query("SELECT id AS x, grp AS x FROM metrics");
        let select = select_of(&query);
        assert!(classify_scan_projection(select, &table, &relation(None)).is_none());
    }

    #[test]
    fn qualified_group_column_with_same_unqualified_sum_alias_is_rejected() {
        let plan = |sql: &str, alias: Option<&str>| {
            let query = parse_query(sql);
            let select = select_of(&query);
            let group_exprs = match &select.group_by {
                GroupByExpr::Expressions(exprs, _) => exprs.clone(),
                _ => panic!("expected group by expressions"),
            };
            plan_group_sum(select, &group_exprs, metrics_table(), &relation(alias))
        };
        // 评审探针：m.grp 保留限定，SUM 别名 grp 非限定，同名歧义。
        assert!(
            plan(
                "SELECT m.grp, SUM(val) AS grp FROM metrics AS m GROUP BY m.grp",
                Some("m")
            )
            .is_none()
        );
        assert!(
            plan(
                "SELECT m.grp, SUM(m.val) AS grp FROM metrics AS m GROUP BY m.grp",
                Some("m")
            )
            .is_none()
        );
        // 表名限定同样保留限定。
        assert!(
            plan(
                "SELECT metrics.grp, SUM(val) AS grp FROM metrics GROUP BY metrics.grp",
                None
            )
            .is_none()
        );
        // 别名与目录列名相同：输出仍保留限定。
        assert!(
            plan(
                "SELECT m.grp AS grp, SUM(val) AS grp FROM metrics AS m GROUP BY m.grp",
                Some("m")
            )
            .is_none()
        );
        // 分组列别名不同于目录列名：输出非限定，两个非限定同名由表达式名重复检查拦截。
        assert!(
            plan(
                "SELECT m.grp AS g, SUM(val) AS g FROM metrics AS m GROUP BY m.grp",
                Some("m")
            )
            .is_none()
        );
        // 限定分组列与不同名 SUM 别名仍受支持。
        assert!(matches!(
            plan(
                "SELECT m.grp, SUM(val) AS total FROM metrics AS m GROUP BY m.grp",
                Some("m")
            ),
            Some(RemotePlan::GroupSum { .. })
        ));
        // 书写大小写与目录列名不同：输出不保留限定，列名 GRP 与 grp 不同，不受歧义检查影响。
        assert!(matches!(
            plan(
                "SELECT m.GRP, SUM(val) AS grp FROM metrics AS m GROUP BY m.grp",
                Some("m")
            ),
            Some(RemotePlan::GroupSum { .. })
        ));
    }
}
