//! Decide which result columns keep a declared `ferrolap.logical_type` label.
//!
//! DataFusion forwards field metadata through some expressions (for example
//! `CAST`), and `UNION ALL` may merge one branch's metadata into the output.
//! A declared type such as `VARCHAR(10)` or `JSON` is only kept when the
//! output column is a plain column reference (optionally aliased) that traces
//! back to a table scan through row-preserving operators. Every other column
//! gets a type derived from its Arrow output type.
//!
//! Views: the SQL planner inlines a `ViewTable`'s plan as a `SubqueryAlias`,
//! so view columns are judged by the view's own output expressions. A
//! `TableScan` over a `ViewTable` (not produced by the pinned planner) is
//! handled the same way by walking the view plan.

use std::any::Any;

use datafusion::common::JoinType;
use datafusion::datasource::{ViewTable, source_as_provider};
use datafusion::logical_expr::{Distinct, Expr, LogicalPlan};
use ferrolap_types::LOGICAL_TYPE_METADATA_KEY;

/// For each output column of `plan`, whether its declared logical type may be kept.
pub(crate) fn declared_columns(plan: &LogicalPlan) -> Vec<bool> {
    let width = plan.schema().fields().len();
    let flags = match plan {
        LogicalPlan::TableScan(scan) => {
            let view = source_as_provider(&scan.source).ok().and_then(|provider| {
                (provider.as_ref() as &dyn Any)
                    .downcast_ref::<ViewTable>()
                    .map(|view| declared_columns(view.logical_plan()))
            });
            match (view, &scan.projection) {
                (None, _) => vec![true; width],
                (Some(flags), None) => flags,
                (Some(flags), Some(projection)) => projection
                    .iter()
                    .map(|&index| flags.get(index).copied().unwrap_or(false))
                    .collect(),
            }
        }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::{ViewTable, provider_as_source};
    use datafusion::logical_expr::{LogicalPlan, TableScanBuilder, cast, col, table_scan};

    use super::declared_columns;

    #[test]
    fn view_table_scan_uses_the_view_output_expressions() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
        let view_plan = table_scan(Some("t"), &schema, None)
            .unwrap()
            .project(vec![col("k"), cast(col("k"), DataType::Int64).alias("kb")])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(declared_columns(&view_plan), [true, false]);
        let view = provider_as_source(Arc::new(ViewTable::new(view_plan, None)));

        // `LogicalPlanBuilder::scan` would inline the view; build the
        // TableScan directly so the ViewTable branch is what is tested.
        let scan = |projection: Option<Vec<usize>>| {
            LogicalPlan::TableScan(
                TableScanBuilder::new("v", Arc::clone(&view))
                    .with_projection(projection)
                    .build()
                    .unwrap(),
            )
        };
        assert_eq!(declared_columns(&scan(None)), [true, false]);
        assert_eq!(declared_columns(&scan(Some(vec![1, 0]))), [false, true]);
        assert_eq!(declared_columns(&scan(Some(vec![1]))), [false]);
    }
}
