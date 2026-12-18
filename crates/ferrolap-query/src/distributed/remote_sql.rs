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
    CatalogStore, ColumnMeta, KeysType, MetaCatalogStore, MetaStore, NodeInfo, ReadOptions,
    TableMeta, table_head_key,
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
                Field::new(group_name, DataType::Int64, true),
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
    if query.with.is_some()
        || query.order_by.is_some()
        || query.limit_clause.is_some()
        || !query.locks.is_empty()
    {
        return Ok(None);
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Ok(None);
    };
    if select.distinct.is_some() || select.having.is_some() || select.from.len() != 1 {
        return Ok(None);
    }
    let from = &select.from[0];
    if !from.joins.is_empty() {
        return Ok(None);
    }
    let TableFactor::Table { name, .. } = &from.relation else {
        return Ok(None);
    };
    let Some(table) = resolve_table(name, default_db, catalog).await? else {
        return Ok(None);
    };
    // 仅列存 DUPLICATE KEY 表走默认 ObjectStoreSegmentReader（主键行表留给单机 / S1-E8）。
    if table.keys_type != KeysType::DupKeys {
        return Ok(None);
    }

    let group_exprs = match &select.group_by {
        GroupByExpr::Expressions(exprs, modifiers) if modifiers.is_empty() => exprs.as_slice(),
        _ => return Ok(None),
    };

    if !group_exprs.is_empty() {
        return Ok(plan_group_sum(select, group_exprs, table));
    }

    let filter = match &select.selection {
        None => None,
        Some(expr) => match parse_i64_eq_filter(expr, &table) {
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

    let mut cols = Vec::with_capacity(select.projection.len());
    let mut seen_names = std::collections::HashSet::new();
    for item in &select.projection {
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            _ => return Ok(None),
        };
        let Some(col_name) = extract_ident(expr) else {
            return Ok(None);
        };
        let Some((idx, col)) = find_i64_column(&table, &col_name) else {
            return Ok(None);
        };
        let out_name = alias.unwrap_or_else(|| col.name.clone());
        if !seen_names.insert(out_name.to_ascii_lowercase()) {
            return Ok(None);
        }
        cols.push((idx, out_name));
    }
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
) -> Option<RemotePlan> {
    if select.selection.is_some() || group_exprs.len() != 1 || select.projection.len() != 2 {
        return None;
    }
    let grp_ident = extract_ident(&group_exprs[0])?;
    let (group_col, grp_meta) = find_i64_column(&table, &grp_ident)?;

    let (p0_expr, p0_alias) = match &select.projection[0] {
        SelectItem::UnnamedExpr(e) => (e, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
        _ => return None,
    };
    if !extract_ident(p0_expr)?.eq_ignore_ascii_case(&grp_meta.name) {
        return None;
    }
    let group_name = p0_alias.unwrap_or_else(|| grp_meta.name.clone());

    let (p1_expr, p1_alias) = match &select.projection[1] {
        SelectItem::UnnamedExpr(e) => (e, None),
        SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
        _ => return None,
    };
    let SqlExpr::Function(func) = p1_expr else {
        return None;
    };
    if !func.name.to_string().eq_ignore_ascii_case("sum") {
        return None;
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return None;
    };
    if arg_list.args.len() != 1 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_expr)) = &arg_list.args[0] else {
        return None;
    };
    let val_ident = extract_ident(arg_expr)?;
    let (value_col, val_meta) = find_i64_column(&table, &val_ident)?;
    let sum_alias = p1_alias.unwrap_or_else(|| format!("sum({})", val_meta.name));
    Some(RemotePlan::GroupSum {
        table,
        group_col,
        value_col,
        group_name,
        sum_alias,
    })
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

fn extract_ident(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Identifier(id) => Some(id.value.clone()),
        SqlExpr::CompoundIdentifier(parts) => parts.last().map(|id| id.value.clone()),
        _ => None,
    }
}

fn find_i64_column<'a>(table: &'a TableMeta, name: &str) -> Option<(usize, &'a ColumnMeta)> {
    table.columns.iter().enumerate().find(|(_, c)| {
        c.name.eq_ignore_ascii_case(name) && matches!(c.logical_type, LogicalType::BigInt)
    })
}

fn parse_i64_eq_filter(expr: &SqlExpr, table: &TableMeta) -> Option<(usize, i64)> {
    let SqlExpr::BinaryOp { left, op, right } = expr else {
        return None;
    };
    if *op != BinaryOperator::Eq {
        return None;
    }
    if let (Some(col), Some(lit)) = (extract_ident(left), parse_i64_lit(right)) {
        return find_i64_column(table, &col).map(|(idx, _)| (idx, lit));
    }
    if let (Some(lit), Some(col)) = (parse_i64_lit(left), extract_ident(right)) {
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
