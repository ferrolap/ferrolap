//! FLOAT / DOUBLE 谓词比较：IEEE-754 数值序（存储 r3.20 §8.6，查询引擎门禁 A）。
//!
//! DataFusion / Arrow 默认比较走 totalOrder。本模块在进入该路径之前，把
//! FLOAT / DOUBLE 的比较、`IN`（含 `IN (SELECT …)`）、`BETWEEN` 改写成内部
//! IEEE 关系运算，使残余 `FilterExec`、常量折叠与 `IN` 走同一条路。内部函数
//! 不注册到 SQL 名空间，不是产品承诺的语法。

use std::ops::Not;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanBuilder, Float32Array, Float64Array,
};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ExprSchema, ScalarValue};
use datafusion::common::{Result as DfResult, exec_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::ExprFunctionExt;
use datafusion::logical_expr::ExprSchemable;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::logical_expr::exists;
use datafusion::logical_expr::expr::{Between, Case, InList, InSubquery, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{EmptyRelation, FetchType, Join, SkipType, Subquery};
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::optimizer::{AnalyzerRule, ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule};
use datafusion::prelude::{SessionConfig, SessionContext};

/// 内部 UDF 名前缀。不注册到会话函数表，SQL 不能按名调用。
const IEEE_EQ: &str = "ferrolap_ieee_eq";
const IEEE_NE: &str = "ferrolap_ieee_ne";
const IEEE_LT: &str = "ferrolap_ieee_lt";
const IEEE_LE: &str = "ferrolap_ieee_le";
const IEEE_GT: &str = "ferrolap_ieee_gt";
const IEEE_GE: &str = "ferrolap_ieee_ge";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
enum IeeeOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

impl IeeeOp {
    fn from_operator(op: Operator) -> Option<Self> {
        match op {
            Operator::Eq => Some(Self::Eq),
            Operator::NotEq => Some(Self::NotEq),
            Operator::Lt => Some(Self::Lt),
            Operator::LtEq => Some(Self::LtEq),
            Operator::Gt => Some(Self::Gt),
            Operator::GtEq => Some(Self::GtEq),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Eq => IEEE_EQ,
            Self::NotEq => IEEE_NE,
            Self::Lt => IEEE_LT,
            Self::LtEq => IEEE_LE,
            Self::Gt => IEEE_GT,
            Self::GtEq => IEEE_GE,
        }
    }

    fn apply<T: Copy + PartialEq + PartialOrd>(self, left: T, right: T) -> bool {
        // Rust 的 f32/f64 关系运算即 IEEE-754：NaN 参与 =/< /<=/>/>= 为 false，
        // != 为 true（含 NaN != NaN）；-0.0 == +0.0。
        match self {
            Self::Eq => left == right,
            Self::NotEq => left != right,
            Self::Lt => left < right,
            Self::LtEq => left <= right,
            Self::Gt => left > right,
            Self::GtEq => left >= right,
        }
    }
}

fn udf_for(op: IeeeOp) -> &'static ScalarUDF {
    static EQ: LazyLock<ScalarUDF> = LazyLock::new(|| udf(IeeeOp::Eq));
    static NE: LazyLock<ScalarUDF> = LazyLock::new(|| udf(IeeeOp::NotEq));
    static LT: LazyLock<ScalarUDF> = LazyLock::new(|| udf(IeeeOp::Lt));
    static LE: LazyLock<ScalarUDF> = LazyLock::new(|| udf(IeeeOp::LtEq));
    static GT: LazyLock<ScalarUDF> = LazyLock::new(|| udf(IeeeOp::Gt));
    static GE: LazyLock<ScalarUDF> = LazyLock::new(|| udf(IeeeOp::GtEq));
    match op {
        IeeeOp::Eq => &EQ,
        IeeeOp::NotEq => &NE,
        IeeeOp::Lt => &LT,
        IeeeOp::LtEq => &LE,
        IeeeOp::Gt => &GT,
        IeeeOp::GtEq => &GE,
    }
}

fn udf(op: IeeeOp) -> ScalarUDF {
    ScalarUDF::new_from_impl(IeeeCompare {
        op,
        signature: Signature::uniform(
            2,
            vec![DataType::Float32, DataType::Float64],
            Volatility::Immutable,
        ),
    })
}

fn call_ieee(op: IeeeOp, left: Expr, right: Expr) -> Expr {
    udf_for(op).call(vec![left, right])
}

fn is_ieee_udf(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(ScalarFunction { func, .. }) => {
            matches!(
                func.name(),
                IEEE_EQ | IEEE_NE | IEEE_LT | IEEE_LE | IEEE_GT | IEEE_GE
            )
        }
        _ => false,
    }
}

/// 为查询会话装上分析期与优化期的浮点比较改写（须在 SimplifyExpressions 之前）。
pub(super) fn session_context(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> SessionContext {
    let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        vec![Arc::new(RewriteFloatComparisons)];
    rules.extend(Optimizer::new().rules.iter().cloned());
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_analyzer_rule(Arc::new(RewriteFloatComparisons))
        .with_optimizer_rules(rules)
        .build();
    SessionContext::new_with_state(state)
}

/// 从交给 `ParquetSource` 的谓词里去掉浮点比较（含已改写的内部 IEEE 函数）。
///
/// 页 / row group 级统计若仍按 Arrow totalOrder 跳过，会与执行器数值序不一致；
/// 门禁 A 对此保持保守：这些合取项不用于 Parquet 统计裁剪，由残余 Filter 求值。
pub(super) fn strip_float_cmp_for_parquet(
    expr: Expr,
    schema: &datafusion::common::DFSchema,
) -> DfResult<Option<Expr>> {
    let kept: Vec<Expr> = split_conjunction(&expr)
        .into_iter()
        .filter(|part| !is_float_pruning_unsafe(part, schema))
        .cloned()
        .collect();
    Ok(conjunction(kept))
}

fn is_float_pruning_unsafe(expr: &Expr, schema: &DFSchema) -> bool {
    let mut unsafe_cmp = false;
    let _ = expr.apply(|node| {
        if is_ieee_udf(node) {
            unsafe_cmp = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        match node {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                if IeeeOp::from_operator(*op).is_some()
                    && (expr_is_float(left, schema) || expr_is_float(right, schema))
                {
                    unsafe_cmp = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Expr::InList(InList { expr: inner, .. }) if expr_is_float(inner, schema) => {
                unsafe_cmp = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Expr::Between(Between { expr: inner, .. }) if expr_is_float(inner, schema) => {
                unsafe_cmp = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Expr::InSubquery(InSubquery {
                expr: inner,
                subquery,
                ..
            }) if expr_is_float(inner, schema) || subquery_output_is_float(subquery) => {
                unsafe_cmp = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    unsafe_cmp
}

/// 在 TypeCoercion 之后、以及优化器各轮中，把浮点比较改写成 IEEE UDF。
#[derive(Debug)]
pub(super) struct RewriteFloatComparisons;

impl RewriteFloatComparisons {
    fn rewrite_node(&self, plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
        let schema = input_schema(&plan)?;
        let name_preserver = NamePreserver::new(&plan);
        let exprs = plan.map_expressions(|expr| {
            let saved = name_preserver.save(&expr);
            rewrite_expr_tree(expr, &schema)
                .map(|transformed| transformed.update_data(|expr| saved.restore(expr)))
        })?;
        let join = rewrite_float_join_keys(exprs.data)?;
        if exprs.transformed || join.transformed {
            Ok(Transformed::yes(join.data))
        } else {
            Ok(Transformed::no(join.data))
        }
    }
}

impl AnalyzerRule for RewriteFloatComparisons {
    fn name(&self) -> &str {
        "ferrolap_rewrite_float_comparisons"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| self.rewrite_node(plan))?
            .data)
    }
}

impl OptimizerRule for RewriteFloatComparisons {
    fn name(&self) -> &str {
        "ferrolap_rewrite_float_comparisons"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DfResult<Transformed<LogicalPlan>> {
        self.rewrite_node(plan)
    }
}

fn input_schema(plan: &LogicalPlan) -> DfResult<DFSchema> {
    let mut schema = DFSchema::empty();
    for input in plan.inputs() {
        schema.merge(input.schema());
    }
    if let LogicalPlan::TableScan(scan) = plan {
        let source =
            DFSchema::try_from_qualified_schema(scan.table_name.clone(), &scan.source.schema())?;
        schema.merge(&source);
    }
    Ok(schema)
}

fn rewrite_expr_tree(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    expr.transform_up(|expr| rewrite_one(expr, schema))
}

fn rewrite_one(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    if is_ieee_udf(&expr) {
        return Ok(Transformed::no(expr));
    }
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let Some(ieee) = IeeeOp::from_operator(op) else {
                return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                    left,
                    op,
                    right,
                })));
            };
            if expr_is_float(&left, schema) || expr_is_float(&right, schema) {
                Ok(Transformed::yes(call_ieee(ieee, *left, *right)))
            } else {
                Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                    left,
                    op,
                    right,
                })))
            }
        }
        Expr::InList(InList {
            expr: inner,
            list,
            negated,
        }) => {
            if !expr_is_float(&inner, schema)
                && !list.iter().any(|item| expr_is_float(item, schema))
            {
                return Ok(Transformed::no(Expr::InList(InList {
                    expr: inner,
                    list,
                    negated,
                })));
            }
            let mut equals = list
                .into_iter()
                .map(|item| call_ieee(IeeeOp::Eq, (*inner).clone(), item));
            let Some(first) = equals.next() else {
                // 空列表：IN () 为 FALSE，NOT IN () 为 TRUE。
                return Ok(Transformed::yes(lit(negated)));
            };
            let disjunction = equals.fold(first, |acc, item| acc.or(item));
            Ok(Transformed::yes(if negated {
                disjunction.not()
            } else {
                disjunction
            }))
        }
        Expr::InSubquery(InSubquery {
            expr: inner,
            subquery,
            negated,
        }) => {
            if !expr_is_float(&inner, schema) && !subquery_output_is_float(&subquery) {
                return Ok(Transformed::no(Expr::InSubquery(InSubquery {
                    expr: inner,
                    subquery,
                    negated,
                })));
            }
            Ok(Transformed::yes(rewrite_in_subquery(
                *inner, subquery, negated, schema,
            )?))
        }
        Expr::Between(Between {
            expr: inner,
            negated,
            low,
            high,
        }) => {
            if !(expr_is_float(&inner, schema)
                || expr_is_float(&low, schema)
                || expr_is_float(&high, schema))
            {
                return Ok(Transformed::no(Expr::Between(Between {
                    expr: inner,
                    negated,
                    low,
                    high,
                })));
            }
            let lower = call_ieee(IeeeOp::GtEq, (*inner).clone(), *low);
            let upper = call_ieee(IeeeOp::LtEq, *inner, *high);
            let both = lower.and(upper);
            Ok(Transformed::yes(if negated { both.not() } else { both }))
        }
        other => Ok(Transformed::no(other)),
    }
}

fn expr_is_float(expr: &Expr, schema: &DFSchema) -> bool {
    match expr.get_type(schema) {
        Ok(DataType::Float32 | DataType::Float64) => true,
        Ok(DataType::Dictionary(_, inner)) => {
            matches!(inner.as_ref(), DataType::Float32 | DataType::Float64)
        }
        _ => matches!(
            expr,
            Expr::Literal(ScalarValue::Float32(_) | ScalarValue::Float64(_), _)
        ),
    }
}

fn subquery_output_is_float(subquery: &Subquery) -> bool {
    subquery
        .subquery
        .schema()
        .fields()
        .first()
        .is_some_and(|field| matches!(field.data_type(), DataType::Float32 | DataType::Float64))
}

fn to_outer_reference(expr: Expr, outer_schema: &DFSchema) -> DfResult<Expr> {
    expr.transform_up(|expr| match expr {
        Expr::Column(col) => {
            let field = outer_schema.field_from_column(&col)?;
            Ok(Transformed::yes(Expr::OuterReferenceColumn(
                Arc::clone(field),
                col,
            )))
        }
        Expr::OuterReferenceColumn(_, _) => Ok(Transformed::no(expr)),
        _ => Ok(Transformed::no(expr)),
    })
    .map(|transformed| transformed.data)
}

/// 相关等式里的内侧列，用作替换 LIMIT 时的 `ROW_NUMBER` 分区键，使
/// OFFSET/LIMIT 在去相关之后仍按「每个相关组」生效。
fn correlation_partition_keys(plan: &LogicalPlan) -> Vec<Expr> {
    let mut keys = Vec::new();
    let _ = plan.apply(|node| {
        let _ = node.apply_expressions(|expr| {
            let _ = expr.apply(|e| {
                if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e
                    && *op == Operator::Eq
                {
                    match (left.as_ref(), right.as_ref()) {
                        (Expr::Column(col), Expr::OuterReferenceColumn(_, _))
                        | (Expr::OuterReferenceColumn(_, _), Expr::Column(col)) => {
                            let key = Expr::Column(col.clone());
                            if !keys.contains(&key) {
                                keys.push(key);
                            }
                        }
                        _ => {}
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            });
            Ok(TreeNodeRecursion::Continue)
        });
        Ok(TreeNodeRecursion::Continue)
    });
    keys
}

/// 把 LIMIT/OFFSET 换成按相关键分区的 `ROW_NUMBER` 过滤，避免 Decorrelate
/// 在 EXISTS 路径上丢掉 Limit 节点。
fn apply_row_number_limit(
    plan: LogicalPlan,
    skip: usize,
    fetch: Option<usize>,
) -> DfResult<LogicalPlan> {
    match plan {
        LogicalPlan::Projection(projection) => {
            // 去相关会把相关等式提到 JOIN，必须保留分区键列，否则
            // `__correlated_sq.id = a.id` 在只投影了比较列时找不到字段。
            let keys = correlation_partition_keys(projection.input.as_ref());
            let input = apply_row_number_limit(projection.input.as_ref().clone(), skip, fetch)?;
            let mut exprs = projection.expr;
            for key in keys {
                let already = exprs.iter().any(|expr| match (expr, &key) {
                    (Expr::Column(left), Expr::Column(right)) => {
                        left.name == right.name && left.relation == right.relation
                    }
                    _ => expr == &key,
                });
                if !already {
                    exprs.push(key);
                }
            }
            Ok(LogicalPlan::Projection(
                datafusion::logical_expr::Projection::try_new(exprs, Arc::new(input))?,
            ))
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let input = apply_row_number_limit(alias.input.as_ref().clone(), skip, fetch)?;
            Ok(LogicalPlan::SubqueryAlias(
                datafusion::logical_expr::logical_plan::SubqueryAlias::try_new(
                    Arc::new(input),
                    alias.alias,
                )?,
            ))
        }
        LogicalPlan::Sort(sort) => {
            // 保留原 ORDER BY，作为 ROW_NUMBER 的次序。
            apply_row_number_on(sort.input.as_ref().clone(), skip, fetch, Some(sort.expr))
        }
        other => apply_row_number_on(other, skip, fetch, None),
    }
}

fn apply_row_number_on(
    input: LogicalPlan,
    skip: usize,
    fetch: Option<usize>,
    order_by: Option<Vec<datafusion::logical_expr::SortExpr>>,
) -> DfResult<LogicalPlan> {
    let output_cols: Vec<Expr> = input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    let partitions = correlation_partition_keys(&input);
    let mut builder = row_number().partition_by(partitions);
    builder = match order_by {
        Some(order) if !order.is_empty() => builder.order_by(order),
        _ => builder.order_by(vec![lit(1i64).sort(true, false)]),
    };
    let rn = builder.build()?.alias("__ferrolap_ieee_rn");
    let rn_col = Expr::Column(Column::from_name("__ferrolap_ieee_rn"));
    // row_number() 的结果是 UInt64，比较字面量必须同型，否则物理层区间比较会失败。
    let mut pred = rn_col
        .clone()
        .gt(lit(u64::try_from(skip).unwrap_or(u64::MAX)));
    if let Some(fetch) = fetch {
        let high = skip.saturating_add(fetch);
        pred = pred.and(rn_col.lt_eq(lit(u64::try_from(high).unwrap_or(u64::MAX))));
    }
    LogicalPlanBuilder::from(input)
        .window(vec![rn])?
        .filter(pred)?
        .project(output_cols)?
        .build()
}

fn replace_limits_with_row_number(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    plan.transform_up(|plan| {
        let LogicalPlan::Limit(limit) = plan else {
            return Ok(Transformed::no(plan));
        };
        let skip = match limit.get_skip_type()? {
            SkipType::Literal(skip) => skip,
            SkipType::UnsupportedExpr => {
                return Ok(Transformed::no(LogicalPlan::Limit(limit)));
            }
        };
        let fetch = match limit.get_fetch_type()? {
            FetchType::Literal(fetch) => fetch,
            FetchType::UnsupportedExpr => {
                return Ok(Transformed::no(LogicalPlan::Limit(limit)));
            }
        };
        if skip == 0 && fetch.is_none() {
            return Ok(Transformed::yes(limit.input.as_ref().clone()));
        }
        if fetch == Some(0) {
            return Ok(Transformed::yes(LogicalPlan::EmptyRelation(
                EmptyRelation {
                    produce_one_row: false,
                    schema: Arc::clone(limit.input.schema()),
                },
            )));
        }
        let rewritten = apply_row_number_limit(limit.input.as_ref().clone(), skip, fetch)?;
        Ok(Transformed::yes(rewritten))
    })
    .map(|transformed| transformed.data)
}

/// 先把原子子查询（含 LIMIT/OFFSET）做成派生表，再在其结果上做 IEEE 成员比较。
///
/// DataFusion 55.2 对相关 EXISTS 会丢掉非零 LIMIT 节点。因此先把 LIMIT/OFFSET
/// 改写成按相关键分区的 `ROW_NUMBER` 过滤，再套 EXISTS，这样去相关后行集仍正确。
fn membership_after_rowset(
    subquery: &Subquery,
    left: Expr,
    wrap: impl FnOnce(Expr) -> Expr,
) -> DfResult<Expr> {
    let source = replace_limits_with_row_number(subquery.subquery.as_ref().clone())?;
    let aliased = LogicalPlanBuilder::from(source)
        .alias("__ferrolap_ieee_in")?
        .build()?;
    let right = Expr::Column(Column::from(aliased.schema().qualified_field(0)));
    let plan = LogicalPlanBuilder::from(aliased)
        .filter(wrap(call_ieee(IeeeOp::Eq, left, right)))?
        .build()?;
    Ok(exists(Arc::new(plan)))
}

/// 把浮点 `IN (SELECT …)` / `NOT IN` 改写成在原子行集上的 IEEE 成员比较，并保留
/// 右侧含 NULL 时的三值逻辑。随后 Decorrelate 即使做成半连接，也不会再抽出
/// 原生浮点 `=` 作为连接键。
fn rewrite_in_subquery(
    inner: Expr,
    subquery: Subquery,
    negated: bool,
    outer_schema: &DFSchema,
) -> DfResult<Expr> {
    if subquery.subquery.schema().fields().is_empty() {
        return datafusion::common::plan_err!("IN 子查询需要单个输出表达式");
    }
    let left = to_outer_reference(inner, outer_schema)?;
    let true_exists =
        membership_after_rowset(&subquery, left.clone(), |eq| Expr::IsTrue(Box::new(eq)))?;
    let null_exists = membership_after_rowset(&subquery, left, |eq| Expr::IsNull(Box::new(eq)))?;
    Ok(Expr::Case(Case {
        expr: None,
        when_then_expr: vec![
            (Box::new(true_exists), Box::new(lit(!negated))),
            (
                Box::new(null_exists),
                Box::new(Expr::Literal(ScalarValue::Boolean(None), None)),
            ),
        ],
        else_expr: Some(Box::new(lit(negated))),
    }))
}

/// 优化器后轮次里，若浮点相等已被抽成连接键（仍走 Arrow totalOrder），
/// 把它移到 join filter，改走 IEEE 相等。
fn rewrite_float_join_keys(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let LogicalPlan::Join(join) = plan else {
        return Ok(Transformed::no(plan));
    };
    let Join {
        left,
        right,
        on,
        filter,
        join_type,
        join_constraint,
        schema,
        null_equality,
        null_aware,
    } = join;
    let mut kept_on = Vec::with_capacity(on.len());
    let mut ieee_filters = Vec::new();
    for (left_expr, right_expr) in on {
        if expr_is_float(&left_expr, left.schema()) || expr_is_float(&right_expr, right.schema()) {
            ieee_filters.push(call_ieee(IeeeOp::Eq, left_expr, right_expr));
        } else {
            kept_on.push((left_expr, right_expr));
        }
    }
    if ieee_filters.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Join(Join {
            left,
            right,
            on: kept_on,
            filter,
            join_type,
            join_constraint,
            schema,
            null_equality,
            null_aware,
        })));
    }
    let filter = match filter {
        Some(existing) => Some(
            ieee_filters
                .into_iter()
                .fold(existing, |acc, item| acc.and(item)),
        ),
        None => conjunction(ieee_filters),
    };
    Ok(Transformed::yes(LogicalPlan::Join(Join {
        left,
        right,
        on: kept_on,
        filter,
        join_type,
        join_constraint,
        schema,
        null_equality,
        null_aware,
    })))
}

#[derive(Debug, Eq, PartialEq, Hash)]
struct IeeeCompare {
    op: IeeeOp,
    signature: Signature,
}

impl ScalarUDFImpl for IeeeCompare {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return exec_err!(
                "{} expects 2 arguments, got {}",
                self.op.name(),
                args.args.len()
            );
        };
        let left = to_array(left, args.number_rows)?;
        let right = to_array(right, args.number_rows)?;
        let result = match (left.data_type(), right.data_type()) {
            (DataType::Float64, DataType::Float64) => Arc::new(cmp_f64(
                left.as_primitive::<Float64Type>(),
                right.as_primitive::<Float64Type>(),
                self.op,
            )) as ArrayRef,
            (DataType::Float32, DataType::Float32) => Arc::new(cmp_f32(
                left.as_primitive::<Float32Type>(),
                right.as_primitive::<Float32Type>(),
                self.op,
            )) as ArrayRef,
            (DataType::Float32, DataType::Float64) => {
                let left = f32_as_f64(left.as_primitive::<Float32Type>());
                Arc::new(cmp_f64(&left, right.as_primitive::<Float64Type>(), self.op)) as ArrayRef
            }
            (DataType::Float64, DataType::Float32) => {
                let right = f32_as_f64(right.as_primitive::<Float32Type>());
                Arc::new(cmp_f64(left.as_primitive::<Float64Type>(), &right, self.op)) as ArrayRef
            }
            (l, r) => {
                return exec_err!("{} does not support {l} and {r}", self.op.name());
            }
        };
        Ok(ColumnarValue::Array(result))
    }
}

fn to_array(value: &ColumnarValue, rows: usize) -> DfResult<ArrayRef> {
    match value {
        ColumnarValue::Array(array) => Ok(array.clone()),
        ColumnarValue::Scalar(scalar) => Ok(scalar.to_array_of_size(rows)?),
    }
}

fn f32_as_f64(array: &Float32Array) -> Float64Array {
    // 与存储 r3.20 §8.6 / 定案问 1.6 一致：FLOAT 先 f64::from(f32) 再按 DOUBLE 比。
    array.iter().map(|v| v.map(f64::from)).collect()
}

fn cmp_f64(
    left: &Float64Array,
    right: &Float64Array,
    op: IeeeOp,
) -> datafusion::arrow::array::BooleanArray {
    debug_assert_eq!(left.len(), right.len());
    let mut builder = BooleanBuilder::with_capacity(left.len());
    for i in 0..left.len() {
        if left.is_null(i) || right.is_null(i) {
            builder.append_null();
        } else {
            builder.append_value(op.apply(left.value(i), right.value(i)));
        }
    }
    builder.finish()
}

fn cmp_f32(
    left: &Float32Array,
    right: &Float32Array,
    op: IeeeOp,
) -> datafusion::arrow::array::BooleanArray {
    debug_assert_eq!(left.len(), right.len());
    let mut builder = BooleanBuilder::with_capacity(left.len());
    for i in 0..left.len() {
        if left.is_null(i) || right.is_null(i) {
            builder.append_null();
        } else {
            builder.append_value(op.apply(left.value(i), right.value(i)));
        }
    }
    builder.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Float64Array};
    use datafusion::arrow::compute::kernels::cmp::{
        eq as arrow_eq, gt as arrow_gt, lt as arrow_lt,
    };
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::col;

    fn block_on<F: std::future::Future>(fut: F) -> F::Output {
        futures::executor::block_on(fut)
    }

    const QNAN: f64 = f64::NAN;
    const PAYLOAD_NAN: f64 = f64::from_bits(0x7FF8_0000_0000_0001);
    const NEG_NAN: f64 = f64::from_bits(0xFFF8_0000_0000_0000);
    const SUBNORMAL: f64 = f64::from_bits(1);

    fn apply_f64(op: IeeeOp, left: f64, right: f64) -> bool {
        op.apply(left, right)
    }

    #[test]
    fn ieee_kernel_locks_zeros_inf_nan_subnormal_and_null_is_not_this_kernel() {
        assert!(apply_f64(IeeeOp::Eq, -0.0, 0.0));
        assert!(!apply_f64(IeeeOp::Lt, -0.0, 0.0));
        assert!(!apply_f64(IeeeOp::Gt, 0.0, -0.0));
        assert!(!apply_f64(IeeeOp::Gt, f64::INFINITY, f64::INFINITY));
        assert!(!apply_f64(IeeeOp::Gt, 1.0, f64::INFINITY));
        assert!(!apply_f64(IeeeOp::Lt, -1.0, f64::NEG_INFINITY));
        assert!(apply_f64(IeeeOp::Lt, f64::NEG_INFINITY, SUBNORMAL));
        assert!(apply_f64(IeeeOp::Lt, SUBNORMAL, f64::INFINITY));
        for nan in [QNAN, PAYLOAD_NAN, NEG_NAN] {
            for other in [
                0.0,
                1.0,
                f64::INFINITY,
                f64::NEG_INFINITY,
                QNAN,
                PAYLOAD_NAN,
                NEG_NAN,
            ] {
                assert!(!apply_f64(IeeeOp::Eq, nan, other), "{nan:?} = {other:?}");
                assert!(!apply_f64(IeeeOp::Lt, nan, other), "{nan:?} < {other:?}");
                assert!(!apply_f64(IeeeOp::Gt, nan, other), "{nan:?} > {other:?}");
                assert!(!apply_f64(IeeeOp::LtEq, nan, other), "{nan:?} <= {other:?}");
                assert!(!apply_f64(IeeeOp::GtEq, nan, other), "{nan:?} >= {other:?}");
                assert!(apply_f64(IeeeOp::NotEq, nan, other), "{nan:?} <> {other:?}");
            }
        }
        // 合入门禁：这三项默认库行为在 IEEE 下都不是 TRUE。
        assert!(!apply_f64(IeeeOp::Gt, QNAN, f64::INFINITY));
        assert!(!apply_f64(IeeeOp::Lt, NEG_NAN, f64::NEG_INFINITY));
        assert!(!apply_f64(IeeeOp::Eq, QNAN, QNAN));
    }

    #[test]
    fn default_arrow_total_order_differs_on_the_three_gate_cases() {
        let pos_nan = Float64Array::from(vec![QNAN]);
        let neg_nan = Float64Array::from(vec![NEG_NAN]);
        let pos_inf = Float64Array::from(vec![f64::INFINITY]);
        let neg_inf = Float64Array::from(vec![f64::NEG_INFINITY]);
        assert_eq!(
            arrow_gt(&pos_nan, &pos_inf).unwrap(),
            BooleanArray::from(vec![true]),
            "默认 Arrow totalOrder：+NaN > +Inf 为 TRUE"
        );
        assert_eq!(
            arrow_lt(&neg_nan, &neg_inf).unwrap(),
            BooleanArray::from(vec![true]),
            "默认 Arrow totalOrder：-NaN < -Inf 为 TRUE"
        );
        assert_eq!(
            arrow_eq(&pos_nan, &pos_nan).unwrap(),
            BooleanArray::from(vec![true]),
            "默认 Arrow totalOrder：同载荷 NaN = NaN 为 TRUE"
        );
    }

    async fn ieee_ctx() -> SessionContext {
        session_context(SessionConfig::new(), RuntimeEnv::default().into())
    }

    async fn default_ctx() -> SessionContext {
        SessionContext::new()
    }

    fn specials_batch() -> RecordBatch {
        let ids =
            datafusion::arrow::array::Int32Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
        let values = Float64Array::from(vec![
            Some(0.0),
            Some(-0.0),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(QNAN),
            Some(PAYLOAD_NAN),
            Some(NEG_NAN),
            Some(SUBNORMAL),
            None,
            Some(1.0),
            Some(-1.0),
        ]);
        RecordBatch::try_new(
            Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("d", DataType::Float64, true),
            ])),
            vec![Arc::new(ids), Arc::new(values)],
        )
        .unwrap()
    }

    async fn register_specials(ctx: &SessionContext) {
        let batch = specials_batch();
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
    }

    async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i32> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            out.extend(col.values().iter().copied());
        }
        out
    }

    async fn bools(ctx: &SessionContext, sql: &str) -> Vec<Option<bool>> {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap();
            out.extend((0..col.len()).map(|i| {
                if col.is_null(i) {
                    None
                } else {
                    Some(col.value(i))
                }
            }));
        }
        out
    }

    #[test]
    fn default_datafusion_where_truth_shows_the_three_library_behaviors() {
        block_on(async {
            let ctx = default_ctx().await;
            register_specials(&ctx).await;
            // 对齐之前：默认库行为会出现在 WHERE 真值里。
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d > CAST('Infinity' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![5, 6],
                "+NaN > +Inf 被默认库当作 TRUE（正 NaN：规范 qNaN 与另一载荷）"
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d < CAST('-Infinity' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![7],
                "-NaN < -Inf 被默认库当作 TRUE"
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d = CAST('NaN' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![5],
                "同载荷 NaN = NaN 被默认库当作 TRUE"
            );
        })
    }

    #[test]
    fn ieee_session_where_rejects_the_three_library_behaviors() {
        block_on(async {
            let ctx = ieee_ctx().await;
            register_specials(&ctx).await;
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d > CAST('Infinity' AS DOUBLE) ORDER BY id"
                )
                .await
                .is_empty()
            );
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d < CAST('-Infinity' AS DOUBLE) ORDER BY id"
                )
                .await
                .is_empty()
            );
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d = CAST('NaN' AS DOUBLE) ORDER BY id"
                )
                .await
                .is_empty()
            );
        })
    }

    #[test]
    fn ieee_session_table_covers_zeros_inf_nans_subnormal_null_constants_in_and_isnan() {
        block_on(async {
            let ctx = ieee_ctx().await;
            register_specials(&ctx).await;

            // 符号零：-0.0 == +0.0，WHERE 保留两行零。
            assert_eq!(
                ids(&ctx, "SELECT id FROM t WHERE d = 0 ORDER BY id").await,
                vec![1, 2]
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d = CAST('-0.0' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![1, 2]
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d > CAST('-0.0' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![3, 8, 10]
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d < CAST('0.0' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![4, 11]
            );

            // ±Inf 为端点：col > +Inf、col < -Inf 不为 TRUE。
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d > CAST('Infinity' AS DOUBLE)"
                )
                .await
                .is_empty()
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d = CAST('Infinity' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![3]
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d = CAST('-Infinity' AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![4]
            );

            // 次正规按有限值。
            assert_eq!(
                    ids(&ctx, "SELECT id FROM t WHERE d = CAST('4.9406564584124654e-324' AS DOUBLE) ORDER BY id")
                        .await,
                    vec![8]
                );
            assert_eq!(
                ids(&ctx, "SELECT id FROM t WHERE d > 0 AND d < 1 ORDER BY id").await,
                vec![8]
            );

            // 任意载荷 NaN：= 不为 TRUE；<> 为 TRUE（含 NaN <> NaN）。NULL 不进 WHERE。
            let nan_ids = vec![5, 6, 7];
            assert!(
                ids(&ctx, "SELECT id FROM t WHERE d = CAST('NaN' AS DOUBLE)")
                    .await
                    .is_empty()
            );
            let ne_nan = ids(
                &ctx,
                "SELECT id FROM t WHERE d <> CAST('NaN' AS DOUBLE) ORDER BY id",
            )
            .await;
            assert!(ne_nan.contains(&5) && ne_nan.contains(&6) && ne_nan.contains(&7));
            assert!(!ne_nan.contains(&9), "NULL <> x 为 UNKNOWN，WHERE 不保留");
            let not_eq = ids(
                &ctx,
                "SELECT id FROM t WHERE NOT (d = CAST('NaN' AS DOUBLE)) ORDER BY id",
            )
            .await;
            assert_eq!(ne_nan, not_eq);

            // 整数常量提升。
            assert_eq!(
                ids(&ctx, "SELECT id FROM t WHERE d = 1 ORDER BY id").await,
                vec![10]
            );

            // IN 与 BETWEEN。
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d IN (1, CAST('Infinity' AS DOUBLE)) ORDER BY id"
                )
                .await,
                vec![3, 10]
            );
            assert!(
                ids(&ctx, "SELECT id FROM t WHERE d IN (CAST('NaN' AS DOUBLE))")
                    .await
                    .is_empty()
            );
            assert_eq!(
                ids(&ctx, "SELECT id FROM t WHERE d BETWEEN 0 AND 1 ORDER BY id").await,
                vec![1, 2, 8, 10]
            );

            // isnan 若可见：三种 NaN 为 TRUE，其余有限 / Inf / NULL 不是 TRUE。
            let isnan_ids = ids(&ctx, "SELECT id FROM t WHERE isnan(d) ORDER BY id").await;
            assert_eq!(isnan_ids, nan_ids);
        })
    }

    #[test]
    fn constant_folding_uses_ieee_not_total_order() {
        block_on(async {
            let ctx = ieee_ctx().await;
            assert_eq!(
                bools(&ctx, "SELECT CAST('NaN' AS DOUBLE) = CAST('NaN' AS DOUBLE)").await,
                vec![Some(false)]
            );
            assert_eq!(
                bools(
                    &ctx,
                    "SELECT CAST('NaN' AS DOUBLE) <> CAST('NaN' AS DOUBLE)"
                )
                .await,
                vec![Some(true)]
            );
            assert_eq!(
                bools(
                    &ctx,
                    "SELECT CAST('NaN' AS DOUBLE) > CAST('Infinity' AS DOUBLE)"
                )
                .await,
                vec![Some(false)]
            );
            assert_eq!(
                bools(
                    &ctx,
                    "SELECT CAST('-NaN' AS DOUBLE) < CAST('-Infinity' AS DOUBLE)"
                )
                .await,
                vec![Some(false)]
            );
            assert_eq!(
                bools(
                    &ctx,
                    "SELECT CAST('-0.0' AS DOUBLE) = CAST('0.0' AS DOUBLE)"
                )
                .await,
                vec![Some(true)]
            );
            // NULL 比较仍是 UNKNOWN。
            assert_eq!(
                bools(&ctx, "SELECT CAST(NULL AS DOUBLE) = 0").await,
                vec![None]
            );
            assert_eq!(
                bools(&ctx, "SELECT CAST(NULL AS DOUBLE) <> 0").await,
                vec![None]
            );
        })
    }

    #[test]
    fn float_vs_double_constants_follow_executor_cast() {
        block_on(async {
            let ctx = ieee_ctx().await;
            let batch = RecordBatch::try_new(
                Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("f", DataType::Float32, true),
                    Field::new("d", DataType::Float64, true),
                ])),
                vec![
                    Arc::new(datafusion::arrow::array::Int32Array::from(vec![1, 2])),
                    Arc::new(datafusion::arrow::array::Float32Array::from(vec![
                        Some(1.0),
                        Some(0.1),
                    ])),
                    Arc::new(Float64Array::from(vec![Some(1.0), Some(0.1)])),
                ],
            )
            .unwrap();
            let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
            ctx.register_table("td", Arc::new(table)).unwrap();
            // 整数常量提升到列类型。
            assert_eq!(
                ids(&ctx, "SELECT id FROM td WHERE d = 1 ORDER BY id").await,
                vec![1]
            );
            assert_eq!(
                ids(&ctx, "SELECT id FROM td WHERE f = 1 ORDER BY id").await,
                vec![1]
            );
            // FLOAT 列对 FLOAT 常量在 f32 域（或提升后等价）比较。
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM td WHERE f = CAST(0.1 AS FLOAT) ORDER BY id"
                )
                .await,
                vec![2]
            );
            // 0.1 两个提升方向：f32(0.1) 提升为 f64 后与双精度字面量 0.1 不相等。
            assert_ne!(f64::from(0.1f32), 0.1f64);
            // FLOAT 列对 DOUBLE 常量：列先提升为 f64 再比，f32(0.1) 不等于 0.1f64。
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM td WHERE f = CAST(0.1 AS DOUBLE) ORDER BY id"
                )
                .await
                .is_empty()
            );
            // DOUBLE 列对 FLOAT 常量：常量按 f32 舍入后再提升为 f64。
            // 行 2 的 d 是 0.1f64，不应命中；下面另建一行锁住舍入后的值。
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM td WHERE d = CAST(0.1 AS FLOAT) ORDER BY id"
                )
                .await
                .is_empty()
            );
            let rounded = RecordBatch::try_new(
                Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("d", DataType::Float64, true),
                ])),
                vec![
                    Arc::new(datafusion::arrow::array::Int32Array::from(vec![1, 2])),
                    Arc::new(Float64Array::from(vec![
                        Some(0.1f64),
                        Some(f64::from(0.1f32)),
                    ])),
                ],
            )
            .unwrap();
            let rounded_table = MemTable::try_new(rounded.schema(), vec![vec![rounded]]).unwrap();
            ctx.register_table("tr", Arc::new(rounded_table)).unwrap();
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM tr WHERE d = CAST(0.1 AS FLOAT) ORDER BY id"
                )
                .await,
                vec![2]
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM tr WHERE d = CAST(0.1 AS DOUBLE) ORDER BY id"
                )
                .await,
                vec![1]
            );
        })
    }

    #[test]
    fn float_in_subquery_is_rewritten_to_ieee_eq_before_join_keys() {
        // 子查询物理执行需要 tokio 运行时，本 crate 不用 tokio 跑执行；
        // 真值与三值逻辑由 ferrolap-session 与 SLT 锁定。这里锁住优化后的
        // 计划：成员比较走 IEEE，而不是被抽成原生等值连接键。
        block_on(async {
            let ctx = ieee_ctx().await;
            register_specials(&ctx).await;
            let plan = ctx
                .sql("SELECT id FROM t WHERE d IN (SELECT d FROM t WHERE id = 5)")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap();
            let text = plan.display_indent().to_string();
            assert!(
                text.contains("ferrolap_ieee_eq"),
                "IN 子查询应改写为 IEEE 相等：{text}"
            );
            for needle in [
                "Join: t.d =",
                "Join: d =",
                "LeftSemi Join: t.d",
                "LeftMark Join: t.d",
            ] {
                assert!(
                    !text.contains(needle),
                    "不得把浮点 IN 抽成原生等值连接键（含 {needle}）：{text}"
                );
            }

            let not_in = ctx
                .sql("SELECT id FROM t WHERE d NOT IN (SELECT d FROM t WHERE id IN (9, 10))")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap();
            let not_in_text = not_in.display_indent().to_string();
            assert!(
                not_in_text.contains("ferrolap_ieee_eq"),
                "NOT IN 子查询也应走 IEEE 相等：{not_in_text}"
            );

            // 相关子查询带 OFFSET 时，成员比较必须在行集确定之后；计划里应保留跳过。
            let offset = ctx
                .sql(
                    "SELECT id FROM t a WHERE a.d IN (SELECT b.d FROM t b WHERE b.id = a.id LIMIT 1 OFFSET 1)",
                )
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap();
            let offset_text = offset.display_indent().to_string();
            assert!(
                offset_text.contains("ferrolap_ieee_eq"),
                "带 OFFSET 的 IN 子查询仍应走 IEEE 相等：{offset_text}"
            );
            // LIMIT/OFFSET 已改写成按相关键分区的 ROW_NUMBER 过滤，避免 EXISTS
            // 去相关丢掉 Limit 节点。OFFSET 1 LIMIT 1 对应 rn > 1 AND rn <= 2。
            assert!(
                offset_text.contains("__ferrolap_ieee_rn")
                    && offset_text.contains("row_number()")
                    && offset_text.contains("__ferrolap_ieee_rn > UInt64(1)")
                    && offset_text.contains("__ferrolap_ieee_rn <= UInt64(2)"),
                "带 OFFSET 的原子行集不得被去相关丢掉：{offset_text}"
            );
        })
    }

    #[test]
    fn default_datafusion_in_subquery_matches_same_payload_nan() {
        block_on(async {
            let ctx = default_ctx().await;
            register_specials(&ctx).await;
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM t WHERE d IN (SELECT d FROM t WHERE id = 5) ORDER BY id"
                )
                .await,
                vec![5],
                "对齐之前：默认库把同载荷 NaN IN 子查询当成匹配"
            );
        })
    }

    #[test]
    fn ieee_session_float_column_compares_specials() {
        block_on(async {
            let ctx = ieee_ctx().await;
            let ids_arr =
                datafusion::arrow::array::Int32Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
            let f = datafusion::arrow::array::Float32Array::from(vec![
                Some(0.0),
                Some(-0.0),
                Some(f32::INFINITY),
                Some(f32::NEG_INFINITY),
                Some(f32::NAN),
                Some(f32::from_bits(0x7FC0_0001)),
                Some(f32::from_bits(0xFFC0_0000)),
                Some(f32::from_bits(1)),
                None,
                Some(1.0),
                Some(-1.0),
            ]);
            let batch = RecordBatch::try_new(
                Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("f", DataType::Float32, true),
                ])),
                vec![Arc::new(ids_arr), Arc::new(f)],
            )
            .unwrap();
            let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
            ctx.register_table("tf", Arc::new(table)).unwrap();
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM tf WHERE f > CAST('Infinity' AS FLOAT)"
                )
                .await
                .is_empty()
            );
            assert!(
                ids(
                    &ctx,
                    "SELECT id FROM tf WHERE f < CAST('-Infinity' AS FLOAT)"
                )
                .await
                .is_empty()
            );
            assert!(
                ids(&ctx, "SELECT id FROM tf WHERE f = CAST('NaN' AS FLOAT)")
                    .await
                    .is_empty()
            );
            assert_eq!(
                ids(
                    &ctx,
                    "SELECT id FROM tf WHERE f <> CAST('NaN' AS FLOAT) ORDER BY id"
                )
                .await,
                vec![1, 2, 3, 4, 5, 6, 7, 8, 10, 11]
            );
            assert_eq!(
                ids(&ctx, "SELECT id FROM tf WHERE f < 0 ORDER BY id").await,
                vec![4, 11]
            );
            assert_eq!(
                ids(&ctx, "SELECT id FROM tf WHERE f > 0 ORDER BY id").await,
                vec![3, 8, 10]
            );
        })
    }

    #[test]
    fn in_list_and_between_keep_null_three_valued_logic() {
        block_on(async {
            let ctx = ieee_ctx().await;
            assert_eq!(
                bools(&ctx, "SELECT CAST(NULL AS DOUBLE) IN (1.0)").await,
                vec![None]
            );
            assert_eq!(
                bools(&ctx, "SELECT 1.0 IN (CAST(NULL AS DOUBLE))").await,
                vec![None]
            );
            assert_eq!(
                bools(&ctx, "SELECT 1.0 NOT IN (CAST(NULL AS DOUBLE))").await,
                vec![None]
            );
            assert_eq!(
                bools(&ctx, "SELECT 1.0 NOT IN (1.0, CAST(NULL AS DOUBLE))").await,
                vec![Some(false)]
            );
            assert_eq!(
                bools(&ctx, "SELECT 1.0 BETWEEN 0 AND CAST(NULL AS DOUBLE)").await,
                vec![None]
            );
        })
    }

    #[test]
    fn strip_float_predicates_keeps_integer_conjuncts_only() {
        let schema = DFSchema::try_from(datafusion::arrow::datatypes::Schema::new(vec![
            Field::new("i", DataType::Int64, true),
            Field::new("d", DataType::Float64, true),
        ]))
        .unwrap();
        let expr = col("i").eq(lit(1i64)).and(col("d").gt(lit(0.0)));
        let kept = strip_float_cmp_for_parquet(expr, &schema).unwrap().unwrap();
        assert_eq!(kept, col("i").eq(lit(1i64)));
        let only_float = col("d").gt(lit(0.0));
        assert!(
            strip_float_cmp_for_parquet(only_float, &schema)
                .unwrap()
                .is_none()
        );
    }
}
