//! Decide which result columns keep a declared `ferrolap.logical_type` label.
//!
//! DataFusion forwards field metadata through some expressions (for example
//! `CAST`), and `UNION ALL` may merge one branch's metadata into the output.
//! A declared type such as `VARCHAR(10)` or `JSON` is only kept when the
//! output column is a plain column reference (optionally aliased) that traces
//! back to a table scan through row-preserving operators. Every other column
//! gets a type derived from its Arrow output type.

use datafusion::common::JoinType;
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
use ferrolap_types::LOGICAL_TYPE_METADATA_KEY;

/// For each output column of `plan`, whether its declared logical type may be kept.
pub(crate) fn declared_columns(plan: &LogicalPlan) -> Vec<bool> {
    let width = plan.schema().fields().len();
    let flags = match plan {
        LogicalPlan::TableScan(_) => vec![true; width],
        LogicalPlan::Projection(projection) => {
            let input = declared_columns(&projection.input);
            projection
                .expr
                .iter()
                .map(|expr| column_flag(expr, &projection.input, &input))
                .collect()
        }
        LogicalPlan::Filter(filter) => declared_columns(&filter.input),
        LogicalPlan::Sort(sort) => declared_columns(&sort.input),
        LogicalPlan::Limit(limit) => declared_columns(&limit.input),
        LogicalPlan::SubqueryAlias(alias) => declared_columns(&alias.input),
        LogicalPlan::Repartition(repartition) => declared_columns(&repartition.input),
        LogicalPlan::Distinct(Distinct::All(input)) => declared_columns(input),
        LogicalPlan::Window(window) => {
            let mut flags = declared_columns(&window.input);
            flags.resize(width, false);
            flags
        }
        LogicalPlan::Aggregate(aggregate) => {
            let input = declared_columns(&aggregate.input);
            let mut flags: Vec<bool> = aggregate
                .group_expr
                .iter()
                .map(|expr| column_flag(expr, &aggregate.input, &input))
                .collect();
            flags.resize(width, false);
            flags
        }
        LogicalPlan::Join(join) => {
            let left = declared_columns(&join.left);
            let right = declared_columns(&join.right);
            match join.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    left.into_iter().chain(right).collect()
                }
                JoinType::LeftSemi | JoinType::LeftAnti => left,
                JoinType::RightSemi | JoinType::RightAnti => right,
                _ => vec![false; width],
            }
        }
        LogicalPlan::Union(union) => {
            let inputs: Vec<Vec<bool>> = union
                .inputs
                .iter()
                .map(|input| declared_columns(input))
                .collect();
            (0..width)
                .map(|index| {
                    let mut labels = union.inputs.iter().map(|input| {
                        let fields = input.schema().fields();
                        fields
                            .get(index)
                            .and_then(|field| field.metadata().get(LOGICAL_TYPE_METADATA_KEY))
                    });
                    let first = labels.next().flatten();
                    first.is_some()
                        && labels.all(|label| label == first)
                        && inputs
                            .iter()
                            .all(|flags| flags.get(index).copied().unwrap_or(false))
                })
                .collect()
        }
        _ => vec![false; width],
    };
    if flags.len() == width {
        flags
    } else {
        vec![false; width]
    }
}

fn column_flag(expr: &Expr, input: &LogicalPlan, flags: &[bool]) -> bool {
    let mut expr = expr;
    while let Expr::Alias(alias) = expr {
        expr = &alias.expr;
    }
    match expr {
        Expr::Column(column) => input
            .schema()
            .index_of_column(column)
            .ok()
            .and_then(|index| flags.get(index).copied())
            .unwrap_or(false),
        _ => false,
    }
}
