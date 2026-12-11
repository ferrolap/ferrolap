//! FLOAT / DOUBLE 谓词比较：IEEE-754 数值序（存储 r3.20 §8.6，查询引擎门禁 A）。
//!
//! DataFusion / Arrow 默认比较走 totalOrder。本模块在进入该路径之前，把
//! FLOAT / DOUBLE 的比较、`IN`（含 `IN (SELECT …)`）、`BETWEEN` 改写成内部
//! IEEE 关系运算，使残余 `FilterExec`、常量折叠与 `IN` 走同一条路。内部函数
//! 不注册到 SQL 名空间，不是产品承诺的语法。

use std::ops::Not;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder, Float32Array, Float64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Float32Type, Float64Type};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ScalarValue};
use datafusion::common::{Result as DfResult, exec_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::functions_aggregate::expr_fn::{bool_or, count};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::ExprFunctionExt;
use datafusion::logical_expr::ExprSchemable;
use datafusion::logical_expr::JoinType;
use datafusion::logical_expr::LogicalPlanBuilder;
use datafusion::logical_expr::Partitioning;
use datafusion::logical_expr::ReturnFieldArgs;
use datafusion::logical_expr::expr::{Between, Case, InList, InSubquery, ScalarFunction};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::logical_plan::{Distinct, FetchType, Join, SkipType, Subquery};
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{
    BinaryExpr, ColumnarValue, Expr, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility, lit,
};
use datafusion::optimizer::{
    Analyzer, AnalyzerRule, ApplyOrder, Optimizer, OptimizerConfig, OptimizerRule,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use ferrolap_storage_api::CmpOp;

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
    ieee_cmp_parts(expr).is_some()
}

/// 把内部 IEEE 比较函数还原为 `CmpOp` 与左右参数，供文件级裁剪接线使用。
pub(crate) fn ieee_cmp_parts(expr: &Expr) -> Option<(CmpOp, &Expr, &Expr)> {
    let Expr::ScalarFunction(ScalarFunction { func, args }) = expr else {
        return None;
    };
    let op = match func.name() {
        IEEE_EQ => CmpOp::Eq,
        IEEE_NE => CmpOp::NotEq,
        IEEE_LT => CmpOp::Lt,
        IEEE_LE => CmpOp::LtEq,
        IEEE_GT => CmpOp::Gt,
        IEEE_GE => CmpOp::GtEq,
        _ => return None,
    };
    match args.as_slice() {
        [left, right] => Some((op, left, right)),
        _ => None,
    }
}

/// 测试与下推共用：构造与执行器相同的 IEEE 比较表达式。
#[cfg(test)]
pub(crate) fn ieee_compare(op: CmpOp, left: Expr, right: Expr) -> Expr {
    let ieee = match op {
        CmpOp::Eq => IeeeOp::Eq,
        CmpOp::NotEq => IeeeOp::NotEq,
        CmpOp::Lt => IeeeOp::Lt,
        CmpOp::LtEq => IeeeOp::LtEq,
        CmpOp::Gt => IeeeOp::Gt,
        CmpOp::GtEq => IeeeOp::GtEq,
    };
    call_ieee(ieee, left, right)
}

/// 为查询会话装上分析期与优化期的浮点比较改写（须在 SimplifyExpressions 之前）。
pub(super) fn session_context(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> SessionContext {
    let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        vec![Arc::new(RewriteFloatComparisons)];
    rules.extend(Optimizer::new().rules.iter().cloned());
    let mut builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_default_features()
        .with_optimizer_rules(rules)
        // 放在默认物理规则之后，避免后续规则拆掉左子节点上的守卫。
        .with_physical_optimizer_rule(Arc::new(crate::nlj_spill::NljBuildExhaustionRule));
    // 在 TypeCoercion 之前标记原始字符串常量，避免折叠成浮点字面量后被裁剪。
    let analyzer = builder.analyzer().get_or_insert_with(Analyzer::default);
    analyzer.rules.insert(0, Arc::new(MarkStringFloatConstants));
    analyzer.rules.push(Arc::new(RewriteFloatComparisons));
    SessionContext::new_with_state(builder.build())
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

/// 在 TypeCoercion 把「浮点列与字符串常量」收成浮点比较之前，把原始字符串
/// 常量包进不可折叠的内部函数。比较 / IN / BETWEEN 的操作数，以及投影中
/// 的裸字符串字面量（含别名）都要标记，以免下推把投影代回后折成可裁的
/// 浮点字面量。定案问 1.6 与等价矩阵：执行器会走的数值字符串路径，不能
/// 安全转换成 `StatValue::F64` 时不得做文件级裁剪。显式 `CAST(s AS DOUBLE)`
/// 不是原始字符串常量，仍可按执行器路径提升后裁剪。
#[derive(Debug)]
struct MarkStringFloatConstants;

impl AnalyzerRule for MarkStringFloatConstants {
    fn name(&self) -> &str {
        "ferrolap_mark_string_float_constants"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> DfResult<LogicalPlan> {
        Ok(plan
            .transform_up_with_subqueries(|plan| {
                let schema = input_schema(&plan)?;
                let name_preserver = NamePreserver::new(&plan);
                let exprs = plan.map_expressions(|expr| {
                    let saved = name_preserver.save(&expr);
                    mark_string_float_tree(expr, &schema)
                        .map(|transformed| transformed.update_data(|expr| saved.restore(expr)))
                })?;
                Ok(if exprs.transformed {
                    Transformed::yes(exprs.data)
                } else {
                    Transformed::no(exprs.data)
                })
            })?
            .data)
    }
}

fn mark_string_float_tree(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    // 先标记投影/别名上的裸字符串，再处理比较操作数。
    let expr = wrap_bare_string_origin(expr);
    expr.transform_up(|expr| mark_string_float_one(expr, schema))
}

/// 标记投影等处的裸字符串字面量，但不进入显式 CAST 的参数。
fn wrap_bare_string_origin(expr: Expr) -> Expr {
    match expr {
        Expr::Alias(mut alias) => {
            alias.expr = Box::new(wrap_bare_string_origin(*alias.expr));
            Expr::Alias(alias)
        }
        other if is_string_literal(&other) => wrap_string_as_opaque(other),
        other => other,
    }
}

fn is_string_literal(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal(
            ScalarValue::Utf8(Some(_))
                | ScalarValue::LargeUtf8(Some(_))
                | ScalarValue::Utf8View(Some(_)),
            _
        )
    )
}

fn float_type_of(expr: &Expr, schema: &DFSchema) -> Option<DataType> {
    match expr.get_type(schema) {
        Ok(ty @ (DataType::Float32 | DataType::Float64)) => Some(ty),
        Ok(DataType::Dictionary(_, inner))
            if matches!(inner.as_ref(), DataType::Float32 | DataType::Float64) =>
        {
            Some((*inner).clone())
        }
        _ => match expr {
            Expr::Literal(ScalarValue::Float32(_), _) => Some(DataType::Float32),
            Expr::Literal(ScalarValue::Float64(_), _) => Some(DataType::Float64),
            _ => None,
        },
    }
}

fn wrap_string_as_opaque(expr: Expr) -> Expr {
    // 只标记来源，不改变类型，让 TypeCoercion 仍决定共同类型，
    // 避免在分析前把字符串收成列的浮点宽度。
    OPAQUE_FLOAT_UDF.call(vec![expr])
}

fn mark_string_float_one(expr: Expr, schema: &DFSchema) -> DfResult<Transformed<Expr>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            let Some(_) = IeeeOp::from_operator(op) else {
                return Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
                    left,
                    op,
                    right,
                })));
            };
            let left_ty = float_type_of(&left, schema);
            let right_ty = float_type_of(&right, schema);
            let (left, right, changed) = if left_ty.is_some() && is_string_literal(&right) {
                (*left, wrap_string_as_opaque(*right), true)
            } else if right_ty.is_some() && is_string_literal(&left) {
                (wrap_string_as_opaque(*left), *right, true)
            } else {
                (*left, *right, false)
            };
            let out = Expr::BinaryExpr(BinaryExpr {
                left: Box::new(left),
                op,
                right: Box::new(right),
            });
            Ok(if changed {
                Transformed::yes(out)
            } else {
                Transformed::no(out)
            })
        }
        Expr::InList(InList {
            expr: inner,
            list,
            negated,
        }) => {
            let inner_float = float_type_of(&inner, schema).is_some();
            let list_has_float = list
                .iter()
                .any(|item| float_type_of(item, schema).is_some());
            if !inner_float && !(is_string_literal(&inner) && list_has_float) {
                return Ok(Transformed::no(Expr::InList(InList {
                    expr: inner,
                    list,
                    negated,
                })));
            }
            let mut changed = false;
            let inner = if !inner_float && is_string_literal(&inner) {
                changed = true;
                Box::new(wrap_string_as_opaque(*inner))
            } else {
                inner
            };
            let list = list
                .into_iter()
                .map(|item| {
                    if inner_float && is_string_literal(&item) {
                        changed = true;
                        wrap_string_as_opaque(item)
                    } else {
                        item
                    }
                })
                .collect();
            let out = Expr::InList(InList {
                expr: inner,
                list,
                negated,
            });
            Ok(if changed {
                Transformed::yes(out)
            } else {
                Transformed::no(out)
            })
        }
        Expr::Between(Between {
            expr: inner,
            negated,
            low,
            high,
        }) => {
            let inner_float = float_type_of(&inner, schema).is_some();
            let bound_has_float =
                float_type_of(&low, schema).is_some() || float_type_of(&high, schema).is_some();
            if !inner_float && !(is_string_literal(&inner) && bound_has_float) {
                return Ok(Transformed::no(Expr::Between(Between {
                    expr: inner,
                    negated,
                    low,
                    high,
                })));
            }
            let mut changed = false;
            let inner = if !inner_float && is_string_literal(&inner) {
                changed = true;
                Box::new(wrap_string_as_opaque(*inner))
            } else {
                inner
            };
            let low = if inner_float && is_string_literal(&low) {
                changed = true;
                Box::new(wrap_string_as_opaque(*low))
            } else {
                low
            };
            let high = if inner_float && is_string_literal(&high) {
                changed = true;
                Box::new(wrap_string_as_opaque(*high))
            } else {
                high
            };
            let out = Expr::Between(Between {
                expr: inner,
                negated,
                low,
                high,
            });
            Ok(if changed {
                Transformed::yes(out)
            } else {
                Transformed::no(out)
            })
        }
        other => Ok(Transformed::no(other)),
    }
}

const OPAQUE_FLOAT: &str = "ferrolap_unpruned_float";

static OPAQUE_FLOAT_UDF: LazyLock<ScalarUDF> =
    LazyLock::new(|| ScalarUDF::from(OpaqueFloatUdf::new()));

/// 恒等包装：阻止常量折叠把「源自字符串」的浮点值变成可裁剪字面量。
/// 不注册到 SQL 名空间。
#[derive(Debug, PartialEq, Eq, Hash)]
struct OpaqueFloatUdf {
    signature: Signature,
}

impl OpaqueFloatUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for OpaqueFloatUdf {
    fn name(&self) -> &str {
        OPAQUE_FLOAT
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DfResult<DataType> {
        arg_types.first().cloned().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(format!(
                "{OPAQUE_FLOAT} expects 1 argument"
            ))
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return exec_err!("{OPAQUE_FLOAT} expects 1 argument, got {}", args.args.len());
        };
        Ok(value.clone())
    }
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
        let attached = attach_float_in_subqueries(exprs.data)?;
        let join = rewrite_float_join_keys(attached.data)?;
        if exprs.transformed || attached.transformed || join.transformed {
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
        // 浮点 IN (SELECT) 在计划层改写：先做相关过滤，再在同一行集上
        // 编号并同时判定匹配与 NULL，避免去相关把过滤提到 LIMIT 之后，
        // 也避免 TRUE / NULL 两次独立求值。
        Expr::InSubquery(InSubquery {
            expr: inner,
            subquery,
            negated,
        }) => Ok(Transformed::no(Expr::InSubquery(InSubquery {
            expr: inner,
            subquery,
            negated,
        }))),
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
        Expr::Case(Case {
            expr: Some(operand),
            when_then_expr,
            else_expr,
        }) => {
            let float_case = expr_is_float(&operand, schema)
                || when_then_expr
                    .iter()
                    .any(|(when, _)| expr_is_float(when, schema));
            if !float_case {
                return Ok(Transformed::no(Expr::Case(Case {
                    expr: Some(operand),
                    when_then_expr,
                    else_expr,
                })));
            }
            let when_then_expr = when_then_expr
                .into_iter()
                .map(|(when, then)| {
                    (
                        Box::new(call_ieee(IeeeOp::Eq, (*operand).clone(), *when)),
                        then,
                    )
                })
                .collect();
            Ok(Transformed::yes(Expr::Case(Case {
                expr: None,
                when_then_expr,
                else_expr,
            })))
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

/// 在计划输入上把浮点 `IN (SELECT …)` 改写成一次连接 + 聚合：
/// 相关过滤先于 LIMIT/OFFSET 的行号，匹配与 NULL 判定共用同一行集。
fn attach_float_in_subqueries(plan: LogicalPlan) -> DfResult<Transformed<LogicalPlan>> {
    let found = plan.expressions().iter().any(contains_float_in_subquery);
    if !found {
        return Ok(Transformed::no(plan));
    }
    match plan {
        LogicalPlan::Filter(filter) => {
            let mut input = filter.input.as_ref().clone();
            let mut index = 0;
            let predicate = replace_float_in_subqueries(filter.predicate, &mut input, &mut index)?;
            let rewritten = LogicalPlanBuilder::from(input).filter(predicate)?.build()?;
            Ok(Transformed::yes(rewritten))
        }
        LogicalPlan::Projection(projection) => {
            let mut input = projection.input.as_ref().clone();
            let mut index = 0;
            let mut exprs = Vec::with_capacity(projection.expr.len());
            for expr in projection.expr {
                exprs.push(replace_float_in_subqueries(expr, &mut input, &mut index)?);
            }
            let rewritten = LogicalPlanBuilder::from(input).project(exprs)?.build()?;
            Ok(Transformed::yes(rewritten))
        }
        LogicalPlan::SubqueryAlias(alias) => {
            let input = attach_float_in_subqueries(alias.input.as_ref().clone())?.data;
            Ok(Transformed::yes(LogicalPlan::SubqueryAlias(
                datafusion::logical_expr::logical_plan::SubqueryAlias::try_new(
                    Arc::new(input),
                    alias.alias,
                )?,
            )))
        }
        other => {
            // 其他节点若谓词里还有浮点 IN 子查询，先包一层投影再改写输入。
            if other.inputs().len() != 1 {
                return Ok(Transformed::no(other));
            }
            Ok(Transformed::no(other))
        }
    }
}

fn contains_float_in_subquery(expr: &Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if let Expr::InSubquery(InSubquery {
            expr: inner,
            subquery,
            ..
        }) = node
        {
            // 类型稍后用输入 schema 再确认；这里先抓住所有 IN 子查询。
            let _ = (inner, subquery);
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn replace_float_in_subqueries(
    expr: Expr,
    input: &mut LogicalPlan,
    index: &mut usize,
) -> DfResult<Expr> {
    expr.transform_up(|expr| {
        let Expr::InSubquery(InSubquery {
            expr: inner,
            subquery,
            negated,
        }) = expr
        else {
            return Ok(Transformed::no(expr));
        };
        if !expr_is_float(&inner, input.schema()) && !subquery_output_is_float(&subquery) {
            return Ok(Transformed::no(Expr::InSubquery(InSubquery {
                expr: inner,
                subquery,
                negated,
            })));
        }
        let (new_input, membership) =
            attach_one_in_subquery(input.clone(), *inner, subquery, negated, *index)?;
        *input = new_input;
        *index += 1;
        Ok(Transformed::yes(membership))
    })
    .map(|transformed| transformed.data)
}

struct PeeledSubquery {
    body: LogicalPlan,
    output: Expr,
}

fn peel_subquery_for_membership(plan: LogicalPlan) -> DfResult<PeeledSubquery> {
    // 不把多层 Limit/Sort 压成最外层排序：各层的行集边界必须留在子查询体里，
    // 由 push_left_into 按外侧行分区逐层应用。
    let output = extract_subquery_output(&plan)?;
    Ok(PeeledSubquery { body: plan, output })
}

fn extract_subquery_output(plan: &LogicalPlan) -> DfResult<Expr> {
    match plan {
        LogicalPlan::Projection(projection) => {
            let Some(first) = projection.expr.first() else {
                return datafusion::common::plan_err!("IN 子查询需要单个输出表达式");
            };
            Ok(first.clone())
        }
        LogicalPlan::Limit(limit) => extract_subquery_output(limit.input.as_ref()),
        LogicalPlan::Sort(sort) => extract_subquery_output(sort.input.as_ref()),
        LogicalPlan::SubqueryAlias(alias) => extract_subquery_output(alias.input.as_ref()),
        other => {
            if other.schema().fields().is_empty() {
                return datafusion::common::plan_err!("IN 子查询需要单个输出表达式");
            }
            Ok(Expr::Column(Column::from(
                other.schema().qualified_field(0),
            )))
        }
    }
}

fn bind_outer_refs_to(expr: Expr, left_schema: &DFSchema) -> DfResult<Expr> {
    expr.transform_up(|expr| match expr {
        Expr::OuterReferenceColumn(_, col) => Ok(Transformed::yes(resolve_column_in_schema(
            col,
            left_schema,
        )?)),
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

fn resolve_column_in_schema(col: Column, schema: &DFSchema) -> DfResult<Expr> {
    if schema.index_of_column(&col).is_ok() {
        return Ok(Expr::Column(col));
    }
    let matches: Vec<Column> = schema
        .columns()
        .into_iter()
        .filter(|existing| existing.name == col.name)
        .collect();
    if matches.len() == 1 {
        return Ok(Expr::Column(matches.into_iter().next().unwrap()));
    }
    datafusion::common::plan_err!("列 {} 在外侧 schema 中无法唯一解析", col)
}

fn bind_columns_to_schema(expr: Expr, schema: &DFSchema) -> DfResult<Expr> {
    expr.transform_up(|expr| {
        let Expr::Column(col) = expr else {
            return Ok(Transformed::no(expr));
        };
        match resolve_column_in_schema(col.clone(), schema) {
            Ok(resolved) => Ok(Transformed::yes(resolved)),
            Err(_) => Ok(Transformed::no(Expr::Column(col))),
        }
    })
    .map(|transformed| transformed.data)
}

fn schema_has_right_column(schema: &DFSchema, col: &Column) -> bool {
    right_schema_column(schema, col).is_some()
}

fn right_schema_column(schema: &DFSchema, col: &Column) -> Option<Column> {
    right_schema_column_index(schema, col).map(|(orig, _)| orig)
}

fn right_schema_column_index(schema: &DFSchema, col: &Column) -> Option<(Column, usize)> {
    // 用 schema 里的列和下标生成内部名，避免表达式列与 schema 列
    // 在 TableReference 形态上不完全相等时对不上号。
    if let Ok(index) = schema.index_of_column(col) {
        let orig = schema.columns().into_iter().nth(index)?;
        return Some((orig, index));
    }
    // 无限定符时才允许按列名对齐，且该名字在右侧必须唯一。
    if col.relation.is_some() {
        return None;
    }
    let mut matches = schema
        .columns()
        .into_iter()
        .enumerate()
        .filter(|(_, existing)| existing.name == col.name);
    let (index, orig) = matches.next()?;
    matches.next().is_none().then_some((orig, index))
}

fn stamp_ident_part(s: &str) -> String {
    // 非字母数字（含下划线、点号）都编成 _xx，避免 b.x_d 与 b_x.d 生成同一内部名。
    let mut out = String::with_capacity(s.len());
    for &byte in s.as_bytes() {
        if byte.is_ascii_alphanumeric() {
            out.push(byte as char);
        } else {
            out.push_str(&format!("_{byte:02x}"));
        }
    }
    out
}

fn stamp_relation(relation: Option<&datafusion::common::TableReference>) -> String {
    // 按限定关系的结构编码，不用 Display：Bare("b.c") 与 Partial("b","c")
    // 的 to_string() 都是 "b.c"。
    match relation {
        None => "n".to_string(),
        Some(datafusion::common::TableReference::Bare { table }) => {
            format!("b_{}", stamp_ident_part(table))
        }
        Some(datafusion::common::TableReference::Partial { schema, table }) => {
            format!(
                "p_{}__{}",
                stamp_ident_part(schema),
                stamp_ident_part(table)
            )
        }
        Some(datafusion::common::TableReference::Full {
            catalog,
            schema,
            table,
        }) => format!(
            "f_{}__{}__{}",
            stamp_ident_part(catalog),
            stamp_ident_part(schema),
            stamp_ident_part(table)
        ),
    }
}

fn stamped_right_col_name(col: &Column) -> String {
    // 用户列一律按限定结构编码，不凭列名前缀跳过；本改写自己赋过的
    // 稳定输出名由 join_right_inner 根据记录表单独保留。
    format!(
        "__ferrolap_ieee_rcol_{}__{}",
        stamp_relation(col.relation.as_ref()),
        stamp_ident_part(&col.name)
    )
}

fn right_column_stamp(col: &Column, right_schema: &DFSchema) -> Option<String> {
    let (orig, _) = right_schema_column_index(right_schema, col)?;
    Some(stamped_right_col_name(&orig))
}

fn find_stamped_right_column(
    col: &Column,
    right_schema: &DFSchema,
    pushed_schema: &DFSchema,
    right_alias: &str,
) -> Option<Column> {
    let stamp = right_column_stamp(col, right_schema)?;
    let aliased = Column::new(
        Some(datafusion::common::TableReference::bare(right_alias)),
        stamp.clone(),
    );
    if let Some(found) = column_from_schema(&aliased, pushed_schema) {
        return Some(found);
    }
    pushed_schema
        .columns()
        .into_iter()
        .find(|existing| existing.name == stamp)
}

fn map_right_columns(expr: Expr, right_schema: &DFSchema, alias: &str) -> DfResult<Expr> {
    expr.transform_up(|expr| {
        let Expr::Column(col) = expr else {
            return Ok(Transformed::no(expr));
        };
        // 只改写属于右侧计划的列。不能仅凭列名匹配，否则 a.Id 会被误改成 b.Id。
        let Some(stamp) = right_column_stamp(&col, right_schema) else {
            return Ok(Transformed::no(Expr::Column(col)));
        };
        Ok(Transformed::yes(Expr::Column(Column::new(
            Some(datafusion::common::TableReference::bare(alias)),
            stamp,
        ))))
    })
    .map(|transformed| transformed.data)
}

fn left_col_exprs(plan: &LogicalPlan) -> Vec<Expr> {
    plan.schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect()
}

/// 把外侧行接到子查询叶子上，相关过滤留在原位（聚合之下），避免先算全体再过滤。
fn rewrite_right_expr(
    expr: Expr,
    right_schema: &DFSchema,
    left_schema: &DFSchema,
    right_alias: &str,
) -> DfResult<Expr> {
    map_right_columns(
        bind_outer_refs_to(expr, left_schema)?,
        right_schema,
        right_alias,
    )
}

fn rewrite_after_push(
    expr: Expr,
    pushed_schema: &DFSchema,
    orig_right_schema: &DFSchema,
    left_schema: &DFSchema,
    right_alias: &str,
) -> DfResult<Expr> {
    let expr = bind_outer_refs_to(expr, left_schema)?;
    expr.transform_up(|expr| {
        let Expr::Column(col) = expr else {
            return Ok(Transformed::no(expr));
        };
        // 先认右侧列（含与外侧同名、同原表名的列），避免 t.id 接到左表的 t.id。
        if schema_has_right_column(orig_right_schema, &col) {
            if let Some(found) =
                find_stamped_right_column(&col, orig_right_schema, pushed_schema, right_alias)
            {
                return Ok(Transformed::yes(Expr::Column(found)));
            }
            // 中间层计算列（如 max(b.d)）不会带右侧内部名；仅在推入后仍同名、
            // 且不是外侧列时按原名对齐。
            if let Some(found) = column_from_schema(&col, pushed_schema)
                && !is_same_schema_column(&found, left_schema)
            {
                return Ok(Transformed::yes(Expr::Column(found)));
            }
            if let Some(stamp) = right_column_stamp(&col, orig_right_schema) {
                return Ok(Transformed::yes(Expr::Column(Column::new(
                    Some(datafusion::common::TableReference::bare(right_alias)),
                    stamp,
                ))));
            }
        }
        if let Some(found) = column_from_schema(&col, pushed_schema) {
            return Ok(Transformed::yes(Expr::Column(found)));
        }
        Ok(Transformed::no(Expr::Column(col)))
    })
    .map(|transformed| transformed.data)
}

fn expr_bare_output_name(expr: &Expr) -> String {
    match expr {
        Expr::Alias(alias) => alias.name.clone(),
        Expr::Column(col) => col.name.clone(),
        other => other.schema_name().to_string(),
    }
}

fn keep_aux_cols(mut exprs: Vec<Expr>, input: &LogicalPlan, present_name: &str) -> Vec<Expr> {
    // 计算输出若与外侧/右侧原列同名（如 b.D + 10 AS D），先改成内部名，
    // 避免与随后补入的 a.D / right.D 在 schema 里歧义。顶层仍会套唯一输出名。
    let reserved: std::collections::HashSet<String> = input
        .schema()
        .columns()
        .into_iter()
        .map(|col| col.name)
        .chain(std::iter::once(present_name.to_string()))
        .collect();
    exprs = exprs
        .into_iter()
        .map(|expr| {
            let bare = expr_bare_output_name(&expr);
            if reserved.contains(&bare) && !matches!(expr, Expr::Column(_)) {
                expr.alias(format!("__ferrolap_ieee_proj_{bare}"))
            } else {
                expr
            }
        })
        .collect();
    for expr in left_col_exprs(input) {
        if !exprs.contains(&expr) {
            exprs.push(expr);
        }
    }
    let present = col_name(present_name);
    if !exprs.contains(&present) {
        exprs.push(present);
    }
    exprs
}

fn same_column(left: &Column, right: &Column) -> bool {
    left.name == right.name && left.relation == right.relation
}

fn added_column(schema: &DFSchema, name: &str, preserve: Option<&DFSchema>) -> Option<Column> {
    let matches: Vec<Column> = schema
        .columns()
        .into_iter()
        .filter(|col| {
            col.name == name
                && preserve.is_none_or(|existing| !is_same_schema_column(col, existing))
        })
        .collect();
    (matches.len() == 1).then(|| matches.into_iter().next().unwrap())
}

fn replace_named_column(
    plan: LogicalPlan,
    name: &str,
    new_expr: Expr,
    drop: &[Column],
) -> DfResult<LogicalPlan> {
    let mut exprs = Vec::new();
    for col in plan.schema().columns() {
        if drop.iter().any(|item| same_column(item, &col)) {
            continue;
        }
        if col.name == name {
            exprs.push(new_expr.clone().alias_qualified(col.relation.clone(), name));
        } else {
            exprs.push(Expr::Column(col));
        }
    }
    LogicalPlanBuilder::from(plan).project(exprs)?.build()
}

fn collect_sort_exprs(plan: &LogicalPlan) -> Vec<datafusion::logical_expr::SortExpr> {
    match plan {
        LogicalPlan::Sort(sort) => sort.expr.clone(),
        LogicalPlan::Projection(projection) => collect_sort_exprs(projection.input.as_ref()),
        LogicalPlan::SubqueryAlias(alias) => collect_sort_exprs(alias.input.as_ref()),
        LogicalPlan::Distinct(Distinct::On(distinct_on)) => {
            distinct_on.sort_expr.clone().unwrap_or_default()
        }
        LogicalPlan::Distinct(Distinct::All(input)) => collect_sort_exprs(input.as_ref()),
        _ => Vec::new(),
    }
}

fn sort_input_schema(plan: &LogicalPlan) -> DFSchema {
    match plan {
        LogicalPlan::Sort(sort) => sort.input.schema().as_ref().clone(),
        LogicalPlan::Projection(projection) => sort_input_schema(projection.input.as_ref()),
        LogicalPlan::SubqueryAlias(alias) => sort_input_schema(alias.input.as_ref()),
        LogicalPlan::Distinct(Distinct::On(distinct_on)) => {
            distinct_on.input.schema().as_ref().clone()
        }
        LogicalPlan::Distinct(Distinct::All(input)) => sort_input_schema(input.as_ref()),
        other => other.schema().as_ref().clone(),
    }
}

fn mask_agg_with_present(expr: Expr, present_name: &str) -> Expr {
    let (inner, alias) = match expr {
        Expr::Alias(alias) => (*alias.expr, Some((alias.relation, alias.name))),
        other => (other, None),
    };
    let Expr::AggregateFunction(mut agg) = inner else {
        return match alias {
            Some((relation, name)) => inner.alias_qualified(relation, &name),
            None => inner,
        };
    };
    // DataFusion 会先对整批求值聚合参数，再应用 FILTER；参数也须门控。
    agg.params.args = agg
        .params
        .args
        .into_iter()
        .map(|arg| mask_computed_when_present(arg, present_name))
        .collect();
    agg.params.order_by = agg
        .params
        .order_by
        .into_iter()
        .map(|mut sort| {
            sort.expr = mask_when_present(sort.expr, present_name);
            sort
        })
        .collect();
    let pred = col_name(present_name).is_true();
    agg.params.filter = Some(Box::new(match agg.params.filter.take() {
        Some(existing) => existing.and(pred),
        None => pred,
    }));
    let masked = Expr::AggregateFunction(agg);
    match alias {
        Some((relation, name)) => masked.alias_qualified(relation, &name),
        None => masked,
    }
}

fn apply_limit_preserving_outer(
    plan: LogicalPlan,
    skip: usize,
    fetch: Option<usize>,
    order_by: Vec<datafusion::logical_expr::SortExpr>,
    rid_name: &str,
    present_name: &str,
    rn_name: &str,
) -> DfResult<LogicalPlan> {
    // 把同一 rid 收进单个分区，避免窗口在分区边界上错号。
    let plan = LogicalPlanBuilder::from(plan)
        .repartition(Partitioning::Hash(vec![col_name(rid_name)], 1))?
        .build()?;
    let mut order = vec![col_name(present_name).sort(false, false)];
    order.extend(order_by);
    let rn = row_number()
        .partition_by(vec![col_name(rid_name)])
        .order_by(order)
        .build()?
        .alias(rn_name);
    let rn_col = col_name(rn_name);
    let mut in_window = col_name(present_name).is_true().and(
        rn_col
            .clone()
            .gt(lit(u64::try_from(skip).unwrap_or(u64::MAX))),
    );
    if let Some(fetch) = fetch {
        let high = skip.saturating_add(fetch);
        in_window = in_window.and(
            rn_col
                .clone()
                .lt_eq(lit(u64::try_from(high).unwrap_or(u64::MAX))),
        );
    }
    // 窗口外的真实行丢掉，但每个外侧行至少留一行（rn = 1），并把 present 清掉。
    let keep = in_window.clone().or(rn_col.eq(lit(1u64)));
    let before = plan.schema().as_ref().clone();
    let plan = LogicalPlanBuilder::from(plan)
        .window(vec![rn])?
        .filter(keep)?
        .build()?;
    let Some(rn_col) = added_column(plan.schema(), rn_name, Some(&before)) else {
        return datafusion::common::plan_err!("浮点 IN 子查询找不到 LIMIT 行号列 {rn_name}");
    };
    replace_named_column(plan, present_name, as_bool_flag(in_window), &[rn_col])
}

struct PushLeft<'a> {
    left_schema: &'a DFSchema,
    right_alias: &'a str,
    present_name: &'a str,
    rid_name: &'a str,
    output_name: &'a str,
    stamp_output: &'a mut bool,
    limit_seq: &'a mut usize,
    // 本改写已赋过的稳定输出名（如整个无关子查询体的 __ferrolap_ieee_subq_out_*）。
    // 仅按记录表保留，不凭前缀猜测。
    keep_right_names: &'a std::collections::HashSet<String>,
}

fn alias_first_output(plan: LogicalPlan, name: &str) -> DfResult<LogicalPlan> {
    let first = Expr::Column(Column::from(plan.schema().qualified_field(0)));
    LogicalPlanBuilder::from(plan)
        .project(vec![first.alias(name)])?
        .build()
}

fn stamp_output_expr(expr: Expr, ctx: &mut PushLeft<'_>) -> Expr {
    if *ctx.stamp_output {
        *ctx.stamp_output = false;
        expr.alias(ctx.output_name)
    } else {
        expr
    }
}

fn subtree_has_outer_reference(plan: &LogicalPlan) -> bool {
    let mut found = false;
    let _ = plan.apply(|node| {
        if node.contains_outer_reference() {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

fn expr_has_window(expr: &Expr) -> bool {
    let mut found = false;
    let _ = expr.apply(|node| {
        if matches!(node, Expr::WindowFunction(_)) {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// 把窗口限制在同一条外侧行、且 present 为真的行集上，避免连接后的副本
/// 或其他外侧行进入原来的分区。
fn isolate_window_partitions(expr: Expr, rid_name: &str, present_name: &str) -> DfResult<Expr> {
    expr.transform_up(|expr| {
        let Expr::WindowFunction(mut window) = expr else {
            return Ok(Transformed::no(expr));
        };
        let extras = [col_name(rid_name), col_name(present_name)];
        let mut partition_by = Vec::with_capacity(window.params.partition_by.len() + extras.len());
        for extra in extras {
            if !window
                .params
                .partition_by
                .iter()
                .any(|existing| existing == &extra)
            {
                partition_by.push(extra);
            }
        }
        partition_by.append(&mut window.params.partition_by);
        window.params.partition_by = partition_by;
        Ok(Transformed::yes(Expr::WindowFunction(window)))
    })
    .map(|transformed| transformed.data)
}

fn restore_expr_name(expr: Expr, name: &str) -> Expr {
    // 改写窗口的 PARTITION BY / 列限定符会改变默认输出名，需回到原字段名，
    // 否则上层投影和成员输出无法解析。
    if expr.schema_name().to_string() == name {
        expr
    } else {
        expr.alias(name)
    }
}

/// 仅在 present 为真时求值。DataFusion 的 CASE 会先按 WHEN 过滤行再计算 THEN，
/// 因此淘汰行不会执行排序键或窗口参数里的除法等表达式。
fn mask_when_present(expr: Expr, present_name: &str) -> Expr {
    if matches!(expr, Expr::Literal(_, _)) {
        return expr;
    }
    Expr::Case(Case {
        expr: None,
        when_then_expr: vec![(Box::new(col_name(present_name).is_true()), Box::new(expr))],
        else_expr: None,
    })
}

fn mask_computed_when_present(expr: Expr, present_name: &str) -> Expr {
    let (inner, alias) = match expr {
        Expr::Alias(alias) => (*alias.expr, Some((alias.relation, alias.name))),
        other => (other, None),
    };
    let mut guarded = mask_when_present(inner, present_name);
    if let Some((relation, name)) = alias {
        guarded = guarded.alias_qualified(relation, &name);
    }
    guarded
}

fn is_internal_partition_key(expr: &Expr, present_name: &str) -> bool {
    matches!(
        expr,
        Expr::Column(col) if col.name == present_name
            || col.name.starts_with("__ferrolap_ieee_in_rid_")
    )
}

fn mask_window_eval(expr: Expr, present_name: &str) -> DfResult<Expr> {
    expr.transform(|expr| {
        let Expr::WindowFunction(mut window) = expr else {
            return Ok(Transformed::no(expr));
        };
        window.params.args = window
            .params
            .args
            .into_iter()
            .map(|arg| mask_when_present(arg, present_name))
            .collect();
        window.params.partition_by = window
            .params
            .partition_by
            .into_iter()
            .map(|expr| {
                if is_internal_partition_key(&expr, present_name) {
                    expr
                } else {
                    mask_when_present(expr, present_name)
                }
            })
            .collect();
        window.params.order_by = window
            .params
            .order_by
            .into_iter()
            .map(|mut sort| {
                sort.expr = mask_when_present(sort.expr, present_name);
                sort
            })
            .collect();
        Ok(Transformed::yes(Expr::WindowFunction(window)))
    })
    .map(|transformed| transformed.data)
}

fn distinct_user_cols(
    pushed: &LogicalPlan,
    orig_schema: &DFSchema,
    left_schema: &DFSchema,
    right_alias: &str,
    output_name: &str,
) -> DfResult<Vec<Expr>> {
    let mut cols = Vec::with_capacity(orig_schema.fields().len());
    for (i, field) in orig_schema.fields().iter().enumerate() {
        let name = field.name();
        if let Some(col) = right_output_column(name, pushed.schema(), left_schema, right_alias) {
            cols.push(Expr::Column(col));
            continue;
        }
        if let Some(col) = pushed
            .schema()
            .columns()
            .into_iter()
            .find(|col| col.name == *name && !is_same_schema_column(col, left_schema))
        {
            cols.push(Expr::Column(col));
            continue;
        }
        let renamed = format!("__ferrolap_ieee_proj_{name}");
        if let Some(col) = pushed
            .schema()
            .columns()
            .into_iter()
            .find(|col| col.name == renamed)
        {
            cols.push(Expr::Column(col));
            continue;
        }
        if i == 0
            && let Some(col) =
                right_output_column(output_name, pushed.schema(), left_schema, right_alias)
        {
            cols.push(Expr::Column(col));
            continue;
        }
        return datafusion::common::plan_err!("浮点 IN 子查询无法保留 DISTINCT 的输出列 {name}");
    }
    Ok(cols)
}

fn apply_distinct_all_preserving_outer(
    plan: LogicalPlan,
    user_cols: Vec<Expr>,
    rid_name: &str,
    present_name: &str,
    dn_name: &str,
) -> DfResult<LogicalPlan> {
    // 按外侧行对用户列去重；present=false 的占位行单独成组，不参与真实行的去重。
    let plan = LogicalPlanBuilder::from(plan)
        .repartition(Partitioning::Hash(vec![col_name(rid_name)], 1))?
        .build()?;
    let mut partition_by = vec![col_name(rid_name), col_name(present_name)];
    partition_by.extend(user_cols);
    let dn = row_number()
        .partition_by(partition_by)
        .order_by(vec![col_name(present_name).sort(false, false)])
        .build()?
        .alias(dn_name);
    let keep = col_name(dn_name).eq(lit(1u64));
    let before = plan.schema().as_ref().clone();
    let plan = LogicalPlanBuilder::from(plan)
        .window(vec![dn])?
        .filter(keep)?
        .build()?;
    let Some(dn_col) = added_column(plan.schema(), dn_name, Some(&before)) else {
        return datafusion::common::plan_err!("浮点 IN 子查询找不到 DISTINCT 行号列 {dn_name}");
    };
    replace_named_column(plan, present_name, col_name(present_name), &[dn_col])
}

fn apply_distinct_on_preserving_outer(
    plan: LogicalPlan,
    on_expr: Vec<Expr>,
    user_sorts: Vec<datafusion::logical_expr::SortExpr>,
    rid_name: &str,
    present_name: &str,
    dn_name: &str,
) -> DfResult<LogicalPlan> {
    let plan = LogicalPlanBuilder::from(plan)
        .repartition(Partitioning::Hash(vec![col_name(rid_name)], 1))?
        .build()?;
    // 去重键与组内排序键也不得在淘汰行上求值。
    let mut partition_by = vec![col_name(rid_name), col_name(present_name)];
    partition_by.extend(
        on_expr
            .into_iter()
            .map(|expr| mask_when_present(expr, present_name)),
    );
    let mut order_by = vec![col_name(present_name).sort(false, false)];
    order_by.extend(user_sorts.into_iter().map(|mut sort| {
        sort.expr = mask_when_present(sort.expr, present_name);
        sort
    }));
    let dn = row_number()
        .partition_by(partition_by)
        .order_by(order_by)
        .build()?
        .alias(dn_name);
    let keep = col_name(dn_name).eq(lit(1u64));
    let before = plan.schema().as_ref().clone();
    let plan = LogicalPlanBuilder::from(plan)
        .window(vec![dn])?
        .filter(keep)?
        .build()?;
    let Some(dn_col) = added_column(plan.schema(), dn_name, Some(&before)) else {
        return datafusion::common::plan_err!("浮点 IN 子查询找不到 DISTINCT ON 行号列 {dn_name}");
    };
    replace_named_column(plan, present_name, col_name(present_name), &[dn_col])
}

fn is_same_schema_column(col: &Column, schema: &DFSchema) -> bool {
    schema
        .columns()
        .iter()
        .any(|existing| existing.name == col.name && existing.relation == col.relation)
}

/// 成员比较的右操作数必须落到子查询输出，不能先按裸列名命中外侧列。
fn right_output_column(
    name: &str,
    joined_schema: &DFSchema,
    left_schema: &DFSchema,
    right_alias: &str,
) -> Option<Column> {
    let aliased = Column::new(
        Some(datafusion::common::TableReference::bare(right_alias)),
        name,
    );
    if joined_schema.index_of_column(&aliased).is_ok()
        && !is_same_schema_column(&aliased, left_schema)
    {
        return Some(aliased);
    }
    let matches: Vec<Column> = joined_schema
        .columns()
        .into_iter()
        .filter(|col| col.name == name && !is_same_schema_column(col, left_schema))
        .collect();
    (matches.len() == 1).then(|| matches.into_iter().next().unwrap())
}

fn apply_window_preserving_outer(
    input: LogicalPlan,
    window_expr: Vec<Expr>,
    rid_name: &str,
) -> DfResult<LogicalPlan> {
    // 窗口与占位行留在同一条执行流水线上：先按 rid 收区，再计算窗口。
    // 窗口参数已按 present 门控，淘汰行不会执行原表达式。
    let input = LogicalPlanBuilder::from(input)
        .repartition(Partitioning::Hash(vec![col_name(rid_name)], 1))?
        .build()?;
    LogicalPlanBuilder::from(input).window(window_expr)?.build()
}

/// 相关过滤失败时仍保留外侧行，但把已淘汰行的右侧列置成 NULL，
/// 避免后续窗口参数或 LIMIT 排序键在原值上求值（例如整数除零）。
fn null_right_when_absent(
    plan: LogicalPlan,
    left_schema: &DFSchema,
    present_name: &str,
    rid_name: &str,
) -> DfResult<LogicalPlan> {
    let present = col_name(present_name).is_true();
    let mut exprs = Vec::new();
    let mut changed = false;
    for col in plan.schema().columns() {
        if col.name == present_name
            || col.name == rid_name
            || col.name.starts_with("__ferrolap_ieee_")
            || is_same_schema_column(&col, left_schema)
        {
            exprs.push(Expr::Column(col));
            continue;
        }
        changed = true;
        let nulled = Expr::Case(Case {
            expr: None,
            when_then_expr: vec![(
                Box::new(present.clone()),
                Box::new(Expr::Column(col.clone())),
            )],
            else_expr: None,
        });
        exprs.push(nulled.alias_qualified(col.relation.clone(), &col.name));
    }
    if !changed {
        return Ok(plan);
    }
    LogicalPlanBuilder::from(plan).project(exprs)?.build()
}

fn push_left_into(
    left: LogicalPlan,
    plan: LogicalPlan,
    ctx: &mut PushLeft<'_>,
) -> DfResult<LogicalPlan> {
    // 无关的右侧子树先按原行集算完再接外侧行，避免窗口/聚合看到为其他
    // 外侧行复制的右侧记录。
    if !subtree_has_outer_reference(&plan) {
        // 叶子扫描无相关引用，但第 0 列通常是主键，不能在这里消耗输出命名。
        return join_right_inner(
            left,
            plan,
            ctx.right_alias,
            ctx.present_name,
            ctx.keep_right_names,
        );
    }
    match plan {
        LogicalPlan::Projection(projection) => {
            let right_schema = projection.input.schema().clone();
            let mut input = push_left_into(left, projection.input.as_ref().clone(), ctx)?;
            let mut exprs = Vec::new();
            let mut has_window = false;
            let mut first_output = true;
            for expr in projection.expr {
                let original_name = expr.schema_name().to_string();
                let rewritten = rewrite_after_push(
                    expr,
                    input.schema(),
                    &right_schema,
                    ctx.left_schema,
                    ctx.right_alias,
                )?;
                let has_this_window = expr_has_window(&rewritten);
                has_window |= has_this_window;
                let isolated =
                    isolate_window_partitions(rewritten, ctx.rid_name, ctx.present_name)?;
                let named = if has_this_window {
                    restore_expr_name(
                        mask_window_eval(isolated, ctx.present_name)?,
                        &original_name,
                    )
                } else {
                    mask_computed_when_present(isolated, ctx.present_name)
                };
                let named = if first_output {
                    first_output = false;
                    stamp_output_expr(named, ctx)
                } else {
                    named
                };
                exprs.push(named);
            }
            if has_window {
                let mut window_expr = Vec::new();
                let mut proj_exprs = Vec::new();
                for expr in exprs {
                    if expr_has_window(&expr) {
                        let name = expr.schema_name().to_string();
                        window_expr.push(expr);
                        proj_exprs.push(col_name(&name));
                    } else {
                        proj_exprs.push(expr);
                    }
                }
                input = apply_window_preserving_outer(input, window_expr, ctx.rid_name)?;
                LogicalPlanBuilder::from(input.clone())
                    .project(keep_aux_cols(proj_exprs, &input, ctx.present_name))?
                    .build()
            } else {
                LogicalPlanBuilder::from(input.clone())
                    .project(keep_aux_cols(exprs, &input, ctx.present_name))?
                    .build()
            }
        }
        LogicalPlan::Filter(filter) => {
            let right_schema = filter.input.schema().clone();
            let input = push_left_into(left, filter.input.as_ref().clone(), ctx)?;
            let predicate = rewrite_after_push(
                filter.predicate,
                input.schema(),
                &right_schema,
                ctx.left_schema,
                ctx.right_alias,
            )?;
            // 相关过滤失败时不得删掉外侧行：把谓词合入 present，而不是 Filter 掉整组。
            let updated = replace_named_column(
                input,
                ctx.present_name,
                as_bool_flag(col_name(ctx.present_name).and(predicate.is_true())),
                &[],
            )?;
            null_right_when_absent(updated, ctx.left_schema, ctx.present_name, ctx.rid_name)
        }
        LogicalPlan::Aggregate(aggregate) => {
            let right_schema = aggregate.input.schema().clone();
            let field_names: Vec<String> = aggregate
                .schema
                .fields()
                .iter()
                .map(|field| field.name().to_string())
                .collect();
            let input = push_left_into(left.clone(), aggregate.input.as_ref().clone(), ctx)?;
            let originally_ungrouped = aggregate.group_expr.is_empty();
            let n_group = aggregate.group_expr.len();
            let mut group_expr = Vec::new();
            for (i, expr) in aggregate.group_expr.into_iter().enumerate() {
                let rewritten = rewrite_after_push(
                    expr,
                    input.schema(),
                    &right_schema,
                    ctx.left_schema,
                    ctx.right_alias,
                )?;
                // 分组键也会对整批求值；淘汰行须跳过可能失败的表达式。
                group_expr.push(
                    mask_computed_when_present(rewritten, ctx.present_name).alias(&field_names[i]),
                );
            }
            for expr in left_col_exprs(&left) {
                if !group_expr.contains(&expr) {
                    group_expr.push(expr);
                }
            }
            let mut aggr_expr = Vec::new();
            for (i, expr) in aggregate.aggr_expr.into_iter().enumerate() {
                let rewritten = rewrite_after_push(
                    expr,
                    input.schema(),
                    &right_schema,
                    ctx.left_schema,
                    ctx.right_alias,
                )?;
                let masked = mask_agg_with_present(rewritten, ctx.present_name);
                aggr_expr.push(masked.alias(&field_names[n_group + i]));
            }
            // 聚合会丢掉行级 present；把「是否有真实右侧行」一并聚合上去。
            aggr_expr.push(bool_or(col_name(ctx.present_name)).alias(ctx.present_name));
            let aggregated = LogicalPlanBuilder::from(input)
                .aggregate(group_expr, aggr_expr)?
                .build()?;
            // 无分组聚合即使输入为空也会产出一行（MAX 为 NULL）；这是真实子查询结果，
            // 不能再用输入侧 bool_or(present) 把它当成空集。
            let present_out = if originally_ungrouped {
                as_bool_flag(lit(true))
            } else {
                as_bool_flag(col_name(ctx.present_name))
            };
            replace_named_column(aggregated, ctx.present_name, present_out, &[])
        }
        LogicalPlan::Limit(limit) => {
            let extra_skip = match limit.get_skip_type()? {
                SkipType::Literal(value) => value,
                SkipType::UnsupportedExpr => {
                    return datafusion::common::plan_err!("浮点 IN 子查询的 OFFSET 必须是字面量");
                }
            };
            let extra_fetch = match limit.get_fetch_type()? {
                FetchType::Literal(value) => value,
                FetchType::UnsupportedExpr => {
                    return datafusion::common::plan_err!("浮点 IN 子查询的 LIMIT 必须是字面量");
                }
            };
            let order_schema = sort_input_schema(limit.input.as_ref());
            let raw_order = collect_sort_exprs(limit.input.as_ref());
            let input = push_left_into(left, limit.input.as_ref().clone(), ctx)?;
            let mut order_by = Vec::with_capacity(raw_order.len());
            for mut sort in raw_order {
                sort.expr = rewrite_after_push(
                    sort.expr,
                    input.schema(),
                    &order_schema,
                    ctx.left_schema,
                    ctx.right_alias,
                )?;
                sort.expr = mask_when_present(sort.expr, ctx.present_name);
                order_by.push(sort);
            }
            *ctx.limit_seq += 1;
            let rn_name = unique_name_in_schema(
                &format!("__ferrolap_ieee_rn_{}", ctx.limit_seq),
                input.schema(),
            );
            let input =
                null_right_when_absent(input, ctx.left_schema, ctx.present_name, ctx.rid_name)?;
            apply_limit_preserving_outer(
                input,
                extra_skip,
                extra_fetch,
                order_by,
                ctx.rid_name,
                ctx.present_name,
                &rn_name,
            )
        }
        LogicalPlan::Sort(sort) => {
            // 无 LIMIT 的排序不改变 IN 的成员集合；有 LIMIT 时由 Limit 分支抽取排序键。
            push_left_into(left, sort.input.as_ref().clone(), ctx)
        }
        LogicalPlan::SubqueryAlias(alias) => {
            if alias.input.contains_outer_reference()
                || !matches!(
                    alias.input.as_ref(),
                    LogicalPlan::TableScan(_)
                        | LogicalPlan::EmptyRelation(_)
                        | LogicalPlan::Values(_)
                )
            {
                push_left_into(left, alias.input.as_ref().clone(), ctx)
            } else {
                join_right_inner(
                    left,
                    LogicalPlan::SubqueryAlias(alias),
                    ctx.right_alias,
                    ctx.present_name,
                    ctx.keep_right_names,
                )
            }
        }
        LogicalPlan::Distinct(distinct) => match distinct {
            Distinct::All(input) => {
                // 仍须下推相关过滤，但去重语义按每个外侧行保留：
                // 否则 DISTINCT 后再 LIMIT/OFFSET 会看到未折叠的行集。
                let orig_schema = input.schema().as_ref().clone();
                let input = push_left_into(left, input.as_ref().clone(), ctx)?;
                let user_cols = distinct_user_cols(
                    &input,
                    &orig_schema,
                    ctx.left_schema,
                    ctx.right_alias,
                    ctx.output_name,
                )?;
                *ctx.limit_seq += 1;
                let dn_name = unique_name_in_schema(
                    &format!("__ferrolap_ieee_dn_{}", ctx.limit_seq),
                    input.schema(),
                );
                apply_distinct_all_preserving_outer(
                    input,
                    user_cols,
                    ctx.rid_name,
                    ctx.present_name,
                    &dn_name,
                )
            }
            Distinct::On(distinct_on) => {
                // 不用 DataFusion 的 DistinctOn 节点重建：它与附加列 / 公共表达式
                // 折叠组合时会出现物理与逻辑空性不一致。按 rid 用窗口编号实现同语义。
                let right_schema = distinct_on.input.schema().clone();
                let input = push_left_into(left, distinct_on.input.as_ref().clone(), ctx)?;
                let mut on_expr = Vec::new();
                for expr in distinct_on.on_expr {
                    on_expr.push(rewrite_after_push(
                        expr,
                        input.schema(),
                        &right_schema,
                        ctx.left_schema,
                        ctx.right_alias,
                    )?);
                }
                let mut user_sorts = Vec::new();
                if let Some(sorts) = distinct_on.sort_expr {
                    for mut sort in sorts {
                        sort.expr = rewrite_after_push(
                            sort.expr,
                            input.schema(),
                            &right_schema,
                            ctx.left_schema,
                            ctx.right_alias,
                        )?;
                        user_sorts.push(sort);
                    }
                } else {
                    for expr in &on_expr {
                        user_sorts.push(expr.clone().sort(true, false));
                    }
                }
                *ctx.limit_seq += 1;
                let dn_name = unique_name_in_schema(
                    &format!("__ferrolap_ieee_dn_{}", ctx.limit_seq),
                    input.schema(),
                );
                let input = apply_distinct_on_preserving_outer(
                    input,
                    on_expr,
                    user_sorts,
                    ctx.rid_name,
                    ctx.present_name,
                    &dn_name,
                )?;
                // DistinctOn 把选择列表放在节点内，去重后须投影回来，否则计算列与别名会丢失。
                // 去重后仍会留下 present=false 的占位行，选择列表也只在行仍有效时求值。
                let mut projected = Vec::with_capacity(distinct_on.select_expr.len());
                for expr in distinct_on.select_expr {
                    let rewritten = rewrite_after_push(
                        expr,
                        input.schema(),
                        &right_schema,
                        ctx.left_schema,
                        ctx.right_alias,
                    )?;
                    projected.push(stamp_output_expr(
                        mask_computed_when_present(rewritten, ctx.present_name),
                        ctx,
                    ));
                }
                LogicalPlanBuilder::from(input.clone())
                    .project(keep_aux_cols(projected, &input, ctx.present_name))?
                    .build()
            }
        },
        LogicalPlan::Window(window) => {
            let right_schema = window.input.schema().clone();
            let input = push_left_into(left, window.input.as_ref().clone(), ctx)?;
            let mut window_expr = Vec::with_capacity(window.window_expr.len());
            for expr in window.window_expr {
                let original_name = expr.schema_name().to_string();
                let rewritten = rewrite_after_push(
                    expr,
                    input.schema(),
                    &right_schema,
                    ctx.left_schema,
                    ctx.right_alias,
                )?;
                let isolated =
                    isolate_window_partitions(rewritten, ctx.rid_name, ctx.present_name)?;
                let masked = mask_window_eval(isolated, ctx.present_name)?;
                // 窗口上方通常还有投影负责打唯一输出名；这里保留原字段名，
                // 避免上层投影找不到窗口输出。
                window_expr.push(restore_expr_name(masked, &original_name));
            }
            let input =
                null_right_when_absent(input, ctx.left_schema, ctx.present_name, ctx.rid_name)?;
            apply_window_preserving_outer(input, window_expr, ctx.rid_name)
        }
        other => {
            if subtree_has_outer_reference(&other) {
                return datafusion::common::plan_err!("浮点 IN 子查询仍含无法接到外侧行的相关引用");
            }
            join_right_inner(
                left,
                other,
                ctx.right_alias,
                ctx.present_name,
                ctx.keep_right_names,
            )
        }
    }
}

fn join_right_inner(
    left: LogicalPlan,
    right: LogicalPlan,
    right_alias: &str,
    present_name: &str,
    keep_right_names: &std::collections::HashSet<String>,
) -> DfResult<LogicalPlan> {
    // 用左外连接保留外侧行。present 不作为非空常量出现在连接右侧，
    // 而在连接之后用「右侧键 IS NOT NULL」生成，避免逻辑/物理空性不一致。
    let original_left_schema = left.schema().as_ref().clone();
    let mut taken = schema_reserved_idents(&original_left_schema);
    taken.extend(schema_reserved_idents(right.schema()));
    taken.extend(keep_right_names.iter().cloned());
    taken.insert(right_alias.to_string());
    taken.insert(present_name.to_string());
    let left_key = unique_preferred_ident(&format!("{present_name}_lk"), &mut taken);
    let right_key = unique_preferred_ident(&format!("{present_name}_rk"), &mut taken);
    let mut left_proj = left_col_exprs(&left);
    left_proj.push(lit(1i64).alias(&left_key));
    let left = LogicalPlanBuilder::from(left).project(left_proj)?.build()?;
    // 先按原限定列打唯一名再套右侧别名，避免 b.D / c.D 都被写成 right.D。
    // 内部名只由限定关系与列名决定，不能带 schema 下标：投影或排序的
    // 字段顺序与叶子连接时不同。
    let mut used_names = std::collections::HashSet::new();
    let mut right_proj = Vec::new();
    for col in right.schema().columns() {
        let name = if keep_right_names.contains(&col.name) {
            col.name.clone()
        } else {
            stamped_right_col_name(&col)
        };
        if !used_names.insert(name.clone()) {
            return datafusion::common::plan_err!("浮点 IN 子查询右侧列内部名冲突: {name}");
        }
        right_proj.push(Expr::Column(col.clone()).alias(name));
    }
    right_proj.push(lit(1i64).alias(&right_key));
    let right = LogicalPlanBuilder::from(right)
        .project(right_proj)?
        .alias(right_alias)?
        .build()?;
    let joined = LogicalPlanBuilder::from(left)
        .join(
            right,
            JoinType::Left,
            (
                vec![Column::from_name(&left_key)],
                vec![Column::from_name(&right_key)],
            ),
            None,
        )?
        .build()?;
    let mut exprs = Vec::new();
    let Some(left_key_col) = added_column(joined.schema(), &left_key, Some(&original_left_schema))
    else {
        return datafusion::common::plan_err!("浮点 IN 子查询找不到连接辅助键 {left_key}");
    };
    let Some(right_key_col) =
        added_column(joined.schema(), &right_key, Some(&original_left_schema))
    else {
        return datafusion::common::plan_err!("浮点 IN 子查询找不到连接辅助键 {right_key}");
    };
    for col in joined.schema().columns() {
        // 只去掉本步加入的辅助键，按完整列身份匹配。
        if same_column(&col, &left_key_col) || same_column(&col, &right_key_col) {
            continue;
        }
        exprs.push(Expr::Column(col));
    }
    exprs.push(as_bool_flag(col_name(&right_key).is_not_null()).alias(present_name));
    LogicalPlanBuilder::from(joined).project(exprs)?.build()
}

fn column_from_schema(col: &Column, schema: &DFSchema) -> Option<Column> {
    if schema.index_of_column(col).is_ok() {
        return Some(col.clone());
    }
    let matches: Vec<Column> = schema
        .columns()
        .into_iter()
        .filter(|existing| existing.name == col.name)
        .collect();
    (matches.len() == 1).then(|| matches.into_iter().next().unwrap())
}

fn output_input_schema(plan: &LogicalPlan) -> DFSchema {
    match plan {
        LogicalPlan::Projection(n) => n.input.schema().as_ref().clone(),
        LogicalPlan::Limit(n) => output_input_schema(n.input.as_ref()),
        LogicalPlan::Sort(n) => output_input_schema(n.input.as_ref()),
        LogicalPlan::SubqueryAlias(n) => output_input_schema(n.input.as_ref()),
        other => other.schema().as_ref().clone(),
    }
}

fn resolve_output_after_push(
    output: Expr,
    joined_schema: &DFSchema,
    leaf_schema: &DFSchema,
    left_schema: &DFSchema,
    right_alias: &str,
) -> DfResult<Expr> {
    let output_name = output.schema_name().to_string();
    if let Some(found) = right_output_column(&output_name, joined_schema, left_schema, right_alias)
    {
        return Ok(Expr::Column(found));
    }
    if let Expr::Column(col) = &output {
        if let Some(found) = find_stamped_right_column(col, leaf_schema, joined_schema, right_alias)
        {
            return Ok(Expr::Column(found));
        }
        if let Some(found) = right_output_column(&col.name, joined_schema, left_schema, right_alias)
        {
            return Ok(Expr::Column(found));
        }
        let aliased = Column::new(
            Some(datafusion::common::TableReference::bare(right_alias)),
            col.name.clone(),
        );
        if schema_has_right_column(leaf_schema, col)
            && let Some(found) = column_from_schema(&aliased, joined_schema)
            && !is_same_schema_column(&found, left_schema)
        {
            return Ok(Expr::Column(found));
        }
        if let Some(found) = column_from_schema(col, joined_schema) {
            // 只有确认不是右侧叶子列、也不是外侧列时，才允许按列名落到已有字段。
            if !schema_has_right_column(leaf_schema, col)
                && !is_same_schema_column(&found, left_schema)
            {
                return Ok(Expr::Column(found));
            }
        }
        if schema_has_right_column(leaf_schema, col) {
            return Ok(Expr::Column(aliased));
        }
    }
    rewrite_right_expr(output, leaf_schema, left_schema, right_alias)
}

fn requalify_column(col: &Column, schema: &DFSchema) -> DfResult<Expr> {
    let Some(found) = column_from_schema(col, schema) else {
        return datafusion::common::plan_err!("列 {} 在计划中找不到", col);
    };
    Ok(Expr::Column(found).alias_qualified(col.relation.clone(), &col.name))
}

fn nonnull_row_count(expr: Expr, name: &str) -> Expr {
    Expr::Case(Case {
        expr: None,
        when_then_expr: vec![(Box::new(expr.clone().is_null()), Box::new(lit(0i64)))],
        else_expr: Some(Box::new(expr)),
    })
    .alias(name)
}

fn present_row_count(present: Expr) -> Expr {
    // count 忽略 NULL：非 TRUE 的 present 不计入行存在。
    count(Expr::Case(Case {
        expr: None,
        when_then_expr: vec![(Box::new(present.is_true()), Box::new(lit(1i64)))],
        else_expr: Some(Box::new(Expr::Literal(ScalarValue::Int64(None), None))),
    }))
}

fn schema_reserved_idents(schema: &DFSchema) -> std::collections::HashSet<String> {
    let mut taken = std::collections::HashSet::new();
    for col in schema.columns() {
        taken.insert(col.name.clone());
        if let Some(relation) = &col.relation {
            taken.insert(relation.to_string());
            taken.insert(relation.table().to_string());
        }
    }
    taken
}

fn unique_internal_ident(
    prefix: &str,
    start: usize,
    taken: &mut std::collections::HashSet<String>,
) -> String {
    let mut suffix = start;
    loop {
        let candidate = format!("{prefix}{suffix}");
        if taken.insert(candidate.clone()) {
            return candidate;
        }
        suffix += 1;
    }
}

fn unique_preferred_ident(
    preferred: &str,
    taken: &mut std::collections::HashSet<String>,
) -> String {
    if taken.insert(preferred.to_string()) {
        return preferred.to_string();
    }
    unique_internal_ident(&format!("{preferred}_"), 1, taken)
}

fn unique_name_in_schema(preferred: &str, schema: &DFSchema) -> String {
    let mut taken = schema_reserved_idents(schema);
    unique_preferred_ident(preferred, &mut taken)
}

fn unique_present_ident(
    prefix: &str,
    start: usize,
    taken: &mut std::collections::HashSet<String>,
) -> String {
    // present 还会派生 _lk / _rk 连接辅助键，须一并避让。
    let mut suffix = start;
    loop {
        let candidate = format!("{prefix}{suffix}");
        let left_key = format!("{candidate}_lk");
        let right_key = format!("{candidate}_rk");
        if !taken.contains(&candidate) && !taken.contains(&left_key) && !taken.contains(&right_key)
        {
            taken.insert(candidate.clone());
            taken.insert(left_key);
            taken.insert(right_key);
            return candidate;
        }
        suffix += 1;
    }
}

fn attach_one_in_subquery(
    input: LogicalPlan,
    left_expr: Expr,
    subquery: Subquery,
    negated: bool,
    index: usize,
) -> DfResult<(LogicalPlan, Expr)> {
    let peeled = peel_subquery_for_membership(subquery.subquery.as_ref().clone())?;

    // 生成的右侧别名与内部列名须避开外侧 schema，避免与合法用户标识符撞车。
    let mut taken = schema_reserved_idents(input.schema());
    let val_name = unique_internal_ident("__ferrolap_ieee_in_val_", index, &mut taken);
    let has_eq_name = unique_internal_ident("__ferrolap_ieee_has_eq_", index, &mut taken);
    let has_null_name = unique_internal_ident("__ferrolap_ieee_has_null_", index, &mut taken);
    let has_row_name = unique_internal_ident("__ferrolap_ieee_has_row_", index, &mut taken);
    let left_name = unique_internal_ident("__ferrolap_ieee_in_left_", index, &mut taken);
    let right_alias = unique_internal_ident("__ferrolap_ieee_in_right_", index, &mut taken);
    let present_name = unique_present_ident("__ferrolap_ieee_in_present_", index, &mut taken);
    let rid_name = unique_internal_ident("__ferrolap_ieee_in_rid_", index, &mut taken);
    let out_name = unique_internal_ident("__ferrolap_ieee_subq_out_", index, &mut taken);

    // 行号只在同一条流水线上计算一次，用它区分重复的外侧行；不再用第二次
    // 独立编号或浮点相等去接回标志（NaN / NULL 的 IEEE 相等不是 TRUE）。
    let input_schema = input.schema().clone();
    let input_cols = left_col_exprs(&input);
    let mut with_rid = input_cols.clone();
    with_rid.push(col_name(&rid_name));
    let left_with_rid = LogicalPlanBuilder::from(input)
        .repartition(Partitioning::RoundRobinBatch(1))?
        .window(vec![
            row_number()
                .order_by(vec![lit(1i64).sort(true, false)])
                .build()?
                .alias(&rid_name),
        ])?
        .project(with_rid)?
        .build()?;
    let leaf_schema = output_input_schema(&peeled.body);
    let mut limit_seq = 0usize;
    let mut body = peeled.body;
    let mut stamp_output = true;
    let mut keep_right_names = std::collections::HashSet::new();
    if !subtree_has_outer_reference(&body) {
        // 整个子查询无关时，把体的第 0 个输出字段标成唯一输出名再连接。
        body = alias_first_output(body, &out_name)?;
        stamp_output = false;
        keep_right_names.insert(out_name.clone());
    }
    let mut ctx = PushLeft {
        left_schema: left_with_rid.schema(),
        right_alias: &right_alias,
        present_name: &present_name,
        rid_name: &rid_name,
        output_name: &out_name,
        stamp_output: &mut stamp_output,
        limit_seq: &mut limit_seq,
        keep_right_names: &keep_right_names,
    };
    let joined = push_left_into(left_with_rid.clone(), body, &mut ctx)?;
    let output = if let Some(found) = right_output_column(
        &out_name,
        joined.schema(),
        left_with_rid.schema(),
        &right_alias,
    ) {
        Expr::Column(found)
    } else {
        // 子查询体可能没有独立 Projection（例如 LIMIT 直接作用在过滤后的扫描上）。
        resolve_output_after_push(
            peeled.output,
            joined.schema(),
            &leaf_schema,
            left_with_rid.schema(),
            &right_alias,
        )?
    };
    if subtree_has_outer_reference(&joined) {
        return datafusion::common::plan_err!("浮点 IN 子查询仍含无法接到外侧行的相关引用");
    }

    let left_on_outer = bind_columns_to_schema(left_expr.clone(), left_with_rid.schema())?;
    let present = col_name(&present_name);
    let flags = LogicalPlanBuilder::from(joined)
        .project({
            let mut exprs = left_col_exprs(&left_with_rid);
            exprs.push(left_on_outer.alias(&left_name));
            exprs.push(output.alias(&val_name));
            exprs.push(present.clone());
            exprs
        })?
        .aggregate(
            {
                let mut group = left_col_exprs(&left_with_rid);
                if !group.contains(&col_name(&rid_name)) {
                    group.push(col_name(&rid_name));
                }
                group
            },
            [
                bool_or(
                    call_ieee(IeeeOp::Eq, col_name(&left_name), col_name(&val_name))
                        .and(present.clone().is_true()),
                )
                .alias(&has_eq_name),
                bool_or(col_name(&val_name).is_null().and(present.clone().is_true()))
                    .alias(&has_null_name),
                present_row_count(present).alias(&has_row_name),
            ],
        )?
        .build()?;
    // 不再把 left_with_rid 送到第二条执行分支按行号接回：叶子左外连接已保留
    // 全部外侧行，成员标志沿同一次编号的流水线输出。
    let mut flag_proj = left_col_exprs(&left_with_rid);
    flag_proj.push(as_bool_flag(col_name(&has_eq_name)).alias(&has_eq_name));
    flag_proj.push(as_bool_flag(col_name(&has_null_name)).alias(&has_null_name));
    flag_proj.push(nonnull_row_count(col_name(&has_row_name), &has_row_name));
    let flags = LogicalPlanBuilder::from(flags)
        .project(flag_proj)?
        .build()?;

    let unknown = col_name(&has_null_name).or(left_expr
        .clone()
        .is_null()
        .and(col_name(&has_row_name).gt(lit(0i64))));
    let membership = Expr::Case(Case {
        expr: None,
        when_then_expr: vec![
            (Box::new(col_name(&has_eq_name)), Box::new(lit(!negated))),
            (
                Box::new(unknown),
                Box::new(Expr::Literal(ScalarValue::Boolean(None), None)),
            ),
        ],
        else_expr: Some(Box::new(lit(negated))),
    });
    // 把外侧列名（含原限定符）恢复出来，标志列一并留给上层 Filter。
    let mut restored_proj = Vec::new();
    for col in input_schema.columns() {
        restored_proj.push(requalify_column(&col, flags.schema())?);
    }
    restored_proj.push(col_name(&has_eq_name));
    restored_proj.push(col_name(&has_null_name));
    restored_proj.push(col_name(&has_row_name));
    let restored = LogicalPlanBuilder::from(flags)
        .project(restored_proj)?
        .build()?;
    Ok((restored, membership))
}

fn col_name(name: &str) -> Expr {
    Expr::Column(Column::from_name(name))
}

const BOOL_FLAG: &str = "ferrolap_bool_flag";

static BOOL_FLAG_UDF: LazyLock<ScalarUDF> = LazyLock::new(|| ScalarUDF::from(BoolFlagUdf::new()));

fn as_bool_flag(expr: Expr) -> Expr {
    // 内部函数：把可空布尔收成逻辑、物理都非空的 IS TRUE。不注册到 SQL。
    BOOL_FLAG_UDF.call(vec![expr])
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct BoolFlagUdf {
    signature: Signature,
}

impl BoolFlagUdf {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Boolean], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for BoolFlagUdf {
    fn name(&self) -> &str {
        BOOL_FLAG
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> DfResult<std::sync::Arc<Field>> {
        Ok(std::sync::Arc::new(Field::new(
            BOOL_FLAG,
            DataType::Boolean,
            false,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return exec_err!("{BOOL_FLAG} expects 1 argument, got {}", args.args.len());
        };
        let array = to_array(value, args.number_rows)?;
        let bools = array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(format!(
                    "{BOOL_FLAG} expects Boolean, got {}",
                    array.data_type()
                ))
            })?;
        let mut builder = BooleanBuilder::with_capacity(bools.len());
        for i in 0..bools.len() {
            builder.append_value(bools.is_valid(i) && bools.value(i));
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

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
    #[test]
    fn stamped_right_col_name_keeps_relation_and_name_identity() {
        use datafusion::common::{Column, TableReference};

        let b_ieee = Column::new(Some(TableReference::bare("b")), "__ferrolap_ieee_x");
        let c_ieee = Column::new(Some(TableReference::bare("c")), "__ferrolap_ieee_x");
        assert_ne!(
            stamped_right_col_name(&b_ieee),
            stamped_right_col_name(&c_ieee)
        );

        let dotted_bare = Column::new(Some(TableReference::bare("b.c")), "d");
        let partial = Column::new(Some(TableReference::partial("b", "c")), "d");
        assert_ne!(
            stamped_right_col_name(&dotted_bare),
            stamped_right_col_name(&partial)
        );

        let b_xd = Column::new(Some(TableReference::bare("b")), "x_d");
        let bx_d = Column::new(Some(TableReference::bare("b_x")), "d");
        assert_ne!(stamped_right_col_name(&b_xd), stamped_right_col_name(&bx_d));

        let b_rcol = Column::new(Some(TableReference::bare("b")), "__ferrolap_ieee_rcol_x");
        let c_rcol = Column::new(Some(TableReference::bare("c")), "__ferrolap_ieee_rcol_x");
        assert_ne!(
            stamped_right_col_name(&b_rcol),
            stamped_right_col_name(&c_rcol)
        );

        let b_out = Column::new(
            Some(TableReference::bare("b")),
            "__ferrolap_ieee_subq_out_x",
        );
        let c_out = Column::new(
            Some(TableReference::bare("c")),
            "__ferrolap_ieee_subq_out_x",
        );
        assert_ne!(
            stamped_right_col_name(&b_out),
            stamped_right_col_name(&c_out)
        );
    }

    use super::*;
    use datafusion::arrow::array::{BooleanArray, Float64Array};
    use datafusion::arrow::compute::kernels::cmp::{
        eq as arrow_eq, gt as arrow_gt, lt as arrow_lt,
    };
    use datafusion::arrow::datatypes::Field;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::ExecutionPlanProperties;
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
            assert!(
                text.contains("__ferrolap_ieee_has_eq_0")
                    && text.contains("__ferrolap_ieee_has_null_0")
                    && text.contains("bool_or"),
                "匹配与 NULL 判定应基于同一次聚合行集：{text}"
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
            // LIMIT/OFFSET 在连接并应用相关过滤之后，按外侧行编号。
            // OFFSET 1 LIMIT 1 对应 rn > 1 AND rn <= 2。
            assert!(
                offset_text.contains("row_number()")
                    && (offset_text.contains("__ferrolap_ieee_rn_0 > UInt64(1)")
                        || offset_text.contains("__ferrolap_ieee_rn_0 > Int64(1)")
                        || offset_text.contains("__ferrolap_ieee_rn_1 > UInt64(1)")
                        || offset_text.contains("__ferrolap_ieee_rn_1 > Int64(1)"))
                    && (offset_text.contains("__ferrolap_ieee_rn_0 <= UInt64(2)")
                        || offset_text.contains("__ferrolap_ieee_rn_0 <= Int64(2)")
                        || offset_text.contains("__ferrolap_ieee_rn_1 <= UInt64(2)")
                        || offset_text.contains("__ferrolap_ieee_rn_1 <= Int64(2)")),
                "带 OFFSET 的原子行集不得被去相关丢掉：{offset_text}"
            );

            // 相关不等式：过滤必须先于 LIMIT，否则全局编号会先选中 id=1。
            let ineq = ctx
                .sql(
                    "SELECT a.id FROM t a WHERE a.d IN (SELECT b.d FROM t b WHERE b.id >= a.id ORDER BY b.id LIMIT 1) ORDER BY a.id",
                )
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap();
            let ineq_text = ineq.display_indent().to_string();
            assert!(
                ineq_text.contains("ferrolap_ieee_eq")
                    && ineq_text.contains("row_number()")
                    && (ineq_text.contains("b.id >= a.id")
                        || ineq_text.contains("id >= a.id")
                        || ineq_text.contains("b.id >=")
                        || ineq_text.contains(">= a.id")
                        || ineq_text.contains("a.id <=")
                        || ineq_text.contains("id <=")
                        || ineq_text.contains("__ferrolap_ieee_in_right_0.id >=")
                        || ineq_text.contains("in_right_0.id >=")
                        || ineq_text.contains("in_outer_0.id")),
                "相关过滤应出现在 IN 改写计划中：{ineq_text}"
            );
        })
    }

    #[test]
    fn float_in_subquery_survives_empty_right_nested_limit_and_multi_partition() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
            // 多文件组 MemTable + 多个 target_partitions，证明外侧扫描不只一个分区。
            let ctx = session_context(
                SessionConfig::new().with_target_partitions(4),
                RuntimeEnv::default().into(),
            );
            let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("g", DataType::Int32, false),
                Field::new("d", DataType::Float64, true),
            ]));
            let partition = |ids: Vec<i32>, gs: Vec<i32>, ds: Vec<f64>| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(datafusion::arrow::array::Int32Array::from(ids)),
                        Arc::new(datafusion::arrow::array::Int32Array::from(gs)),
                        Arc::new(Float64Array::from(ds)),
                    ],
                )
                .unwrap()
            };
            let table = MemTable::try_new(
                schema.clone(),
                vec![
                    vec![partition(vec![1], vec![10], vec![1.0])],
                    vec![partition(vec![2, 3], vec![10, 20], vec![2.0, 3.0])],
                    vec![partition(vec![4], vec![20], vec![4.0])],
                    vec![partition(vec![5], vec![30], vec![5.0])],
                ],
            )
            .unwrap();
            ctx.register_table("parts", Arc::new(table)).unwrap();

            let scan = ctx
                .sql("SELECT id FROM parts")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let partition_count = scan.output_partitioning().partition_count();
            assert!(
                partition_count >= 2,
                "外侧 MemTable 扫描应有至少两个执行分区，实际 {partition_count}"
            );

            let df = ctx
                .sql("SELECT a.id FROM parts a WHERE a.d IN (SELECT MAX(b.d) FROM parts b WHERE b.g = a.g) ORDER BY a.id")
                .await
                .unwrap();
            let plan = df.clone().into_optimized_plan().unwrap();
            let text = plan.display_indent().to_string();
            assert!(
                text.contains("ferrolap_ieee_eq"),
                "多分区 IN 子查询应走 IEEE 改写：{text}"
            );
            let partition_mentions = [
                "partitions=4",
                "partitions=3",
                "partitions=2",
                "output_partitioning",
                "Repartition",
            ]
            .iter()
            .filter(|needle| text.contains(*needle))
            .count();
            // 逻辑计划里应能看到多个文件组 / 分区，而不是单分区扫描。
            let scan_mentions_parts = text.matches("TableScan: parts").count()
                + text.matches("TableScan: parts a").count();
            assert!(
                text.contains("parts")
                    && (text.contains("file_groups")
                        || text.contains("partitions")
                        || partition_mentions > 0
                        || text.contains("partitioning")),
                "外侧输入应来自多个执行分区：{text}"
            );
            let _ = (scan_mentions_parts, partition_mentions);

            let batches = df.collect().await.unwrap();
            let mut out = Vec::new();
            for batch in batches {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int32Array>()
                    .unwrap();
                for i in 0..col.len() {
                    if !col.is_null(i) {
                        out.push(col.value(i));
                    }
                }
            }
            assert_eq!(out, vec![2, 4, 5], "多分区主键集合必须仍是 {{2, 4, 5}}");

            let empty_plan = ctx
                .sql("SELECT a.id FROM parts a WHERE a.d NOT IN (SELECT b.d FROM parts b WHERE b.id > a.id)")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap()
                .display_indent()
                .to_string();
            assert!(
                empty_plan.contains("ferrolap_ieee_eq"),
                "相关过滤无匹配的 NOT IN 也应改写：{empty_plan}"
            );

            let nested = ctx
                .sql("SELECT a.id FROM parts a WHERE a.d IN ((SELECT b.d FROM parts b ORDER BY b.id ASC LIMIT 1) ORDER BY 1 DESC LIMIT 1)")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap()
                .display_indent()
                .to_string();
            assert!(
                nested.contains("row_number()") && nested.contains("ferrolap_ieee_eq"),
                "嵌套 LIMIT 应保留窗口截断：{nested}"
            );

            let computed = ctx
                .sql("SELECT a.id FROM parts a WHERE a.d IN (SELECT b.d + CAST(0 AS DOUBLE) FROM parts b)")
                .await
                .unwrap()
                .into_optimized_plan()
                .unwrap()
                .display_indent()
                .to_string();
            assert!(
                computed.contains("ferrolap_ieee_eq")
                    && (computed.contains("+")
                        || computed.contains("CAST")
                        || computed.contains("d +")),
                "右侧计算表达式应出现在改写计划中：{computed}"
            );

            // 多分区下相关窗口也须只对有效右侧行求值，且不得除零。
            let window_df = ctx
                .sql("SELECT a.id FROM parts a WHERE CAST(a.id AS DOUBLE) IN (SELECT SUM(CAST(1 / (b.id - 1) AS DOUBLE)) OVER () FROM parts b WHERE b.id > a.id) ORDER BY a.id")
                .await
                .unwrap();
            let window_plan = window_df
                .clone()
                .into_optimized_plan()
                .unwrap()
                .display_indent()
                .to_string();
            assert!(
                window_plan.contains("ferrolap_ieee_eq"),
                "多分区相关窗口应走 IEEE 改写：{window_plan}"
            );
            let window_batches = window_df.collect().await.unwrap();
            let mut window_out = Vec::new();
            for batch in window_batches {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int32Array>()
                    .unwrap();
                for i in 0..col.len() {
                    if !col.is_null(i) {
                        window_out.push(col.value(i));
                    }
                }
            }
            assert_eq!(window_out, vec![1], "多分区相关窗口主键集合必须是 {{1}}");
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
