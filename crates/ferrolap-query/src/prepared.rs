//! Prepare / execute path for session-scoped prepared statements (QE §3.5).
//!
//! `prepare` binds a read-only SELECT into a `LogicalPlan` that still contains
//! `Placeholder` nodes and caches that plan. `execute` substitutes parameter
//! values with [`LogicalPlan::with_param_values`] and only then optimizes and
//! runs the plan. Optimized-plan caching is intentionally not done here.

use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionConfig;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::variable::VarType;
use ferrolap_common::{Error, Result};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use sqlparser::ast::{Query, Statement, Value, ValueWithSpan, VisitMut, VisitorMut};

use super::{
    DataFusionExecutor, QueryCatalog, QueryContext, QueryExecutor, SystemVariables, float_cmp,
    mysql_functions, query_error, result_types,
};
use ferrolap_types::{align_batch_to_schema, result_schema_with_logical_types};

/// Positional parameter value for a prepared statement.
///
/// Mirrors the protocol `ScalarParam` set without
/// pulling `ferrolap-protocol` into the query crate.
#[derive(Clone, Debug, PartialEq)]
pub enum PreparedParam {
    /// SQL NULL.
    Null,
    /// Boolean value.
    Bool(bool),
    /// Signed 64-bit integer.
    Int64(i64),
    /// UTF-8 text.
    Utf8(String),
    /// IEEE-754 binary64 float.
    Float64(f64),
    /// Calendar date as Arrow `Date32` days since 1970-01-01.
    Date(i32),
    /// Timestamp as microseconds since 1970-01-01 00:00:00 (no time zone).
    Datetime(i64),
    /// Raw binary bytes (including non-UTF-8).
    Binary(Vec<u8>),
}

/// A bound logical plan with placeholders, ready for parameter substitution.
#[derive(Clone, Debug)]
pub struct PreparedPlan {
    plan: LogicalPlan,
    param_count: u16,
}

impl PreparedPlan {
    /// Number of positional parameter slots (`$1` .. `$N`).
    pub fn param_count(&self) -> u16 {
        self.param_count
    }

    /// Result schema of the bound plan, with logical-type metadata attached.
    ///
    /// Uses the same `declared_columns` / `result_schema_with_logical_types`
    /// path as execute, but reads types from the logical plan rather than the
    /// physical stream. Placeholder expressions may still widen after bind.
    pub fn result_schema(&self) -> SchemaRef {
        let schema = Arc::clone(self.plan.schema().inner());
        let declared = result_types::declared_columns(&self.plan);
        result_schema_with_logical_types(&schema, &declared)
    }
}

impl DataFusionExecutor {
    /// Parse/bind a read-only SELECT into a logical plan that still has placeholders.
    ///
    /// MySQL `?` placeholders are rewritten to DataFusion's `$1` .. `$N` form
    /// before planning. Only `Statement::Query` is accepted.
    pub async fn prepare_sql_with_variables(
        &self,
        mut statement: Statement,
        mut ctx: QueryContext,
        database: Option<&str>,
        source: QueryCatalog<'_>,
        variables: SystemVariables,
    ) -> Result<PreparedPlan> {
        let query = match &mut statement {
            Statement::Query(query) => query,
            _ => {
                return Err(Error::unsupported(
                    "prepared statements currently accept SELECT only",
                ));
            }
        };
        rewrite_mysql_placeholders(query)?;
        let session =
            Box::pin(self.bind_query(query, &mut ctx, database, source, variables)).await?;
        let state = session.state();
        let logical =
            Box::pin(state.statement_to_plan(DfStatement::Statement(Box::new(statement))))
                .await
                .map_err(query_error)?;
        let param_count = positional_param_count(&logical)?;
        Ok(PreparedPlan {
            plan: logical,
            param_count,
        })
    }

    /// Substitute parameters into a prepared plan, optimize, and collect results.
    pub async fn execute_prepared_with_variables(
        &self,
        prepared: &PreparedPlan,
        params: Vec<PreparedParam>,
        ctx: QueryContext,
        database: Option<&str>,
        variables: SystemVariables,
    ) -> Result<(SchemaRef, BoxStream<'static, Result<RecordBatch>>)> {
        if params.len() != usize::from(prepared.param_count) {
            return Err(Error::invalid_argument(format!(
                "prepared statement expects {} parameters, got {}",
                prepared.param_count,
                params.len()
            )));
        }
        let values = bind_param_values(&prepared.plan, &params)?;
        let logical = prepared
            .plan
            .clone()
            .with_param_values(ParamValues::from(values))
            .map_err(query_error)?;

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
        let state = session.state();
        let physical = Box::pin(state.create_physical_plan(&logical))
            .await
            .map_err(query_error)?;
        let mut stream = self.execute(physical, ctx).await?;
        let declared = result_types::declared_columns(&logical);
        let schema = result_schema_with_logical_types(&stream.schema(), &declared);
        let reservation =
            MemoryConsumer::new("embedded prepared result").register(&self.runtime.memory_pool);
        let mut batches = Vec::new();
        while let Some(batch) = stream.try_next().await.map_err(query_error)? {
            let batch = align_batch_to_schema(batch, &schema)?;
            reservation
                .try_grow(batch.get_array_memory_size())
                .map_err(query_error)?;
            batches.push(batch);
        }
        let result = stream::iter(batches).map(move |batch| {
            let _reservation = &reservation;
            Ok(batch)
        });
        Ok((schema, result.boxed()))
    }
}

/// Rewrite bare MySQL `?` placeholders into DataFusion positional `$1` .. `$N`.
///
/// Numbered forms such as `?1` are left unchanged: DataFusion already treats
/// `param[1..]` as the positional index for those ids.
fn rewrite_mysql_placeholders(query: &mut Query) -> Result<()> {
    struct Rewriter {
        next: u32,
    }

    impl VisitorMut for Rewriter {
        type Break = Error;

        fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<Error> {
            if let Value::Placeholder(name) = &mut value.value
                && name == "?"
            {
                self.next = self.next.saturating_add(1);
                if self.next > u32::from(u16::MAX) {
                    return ControlFlow::Break(Error::invalid_argument(
                        "prepared statement has too many parameters",
                    ));
                }
                *name = format!("${}", self.next);
            }
            ControlFlow::Continue(())
        }
    }

    let mut rewriter = Rewriter { next: 0 };
    match query.visit(&mut rewriter) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

fn positional_param_count(plan: &LogicalPlan) -> Result<u16> {
    let names = plan.get_parameter_names().map_err(query_error)?;
    let mut max = 0u16;
    for name in names {
        let index = parse_positional_index(&name)?;
        max = max.max(index);
    }
    Ok(max)
}

fn parse_positional_index(name: &str) -> Result<u16> {
    if name.len() < 2 {
        return Err(Error::invalid_argument(format!(
            "unsupported placeholder id {name:?}"
        )));
    }
    // DataFusion positional ids are `$N` or `?N`; the index is the trailing digits.
    let digits = &name[1..];
    let index: u32 = digits
        .parse()
        .map_err(|_| Error::invalid_argument(format!("unsupported placeholder id {name:?}")))?;
    if index == 0 || index > u32::from(u16::MAX) {
        return Err(Error::invalid_argument(format!(
            "unsupported placeholder id {name:?}"
        )));
    }
    Ok(index as u16)
}

fn bind_param_values(plan: &LogicalPlan, params: &[PreparedParam]) -> Result<Vec<ScalarValue>> {
    let types = plan.get_parameter_types().map_err(query_error)?;
    let mut values = Vec::with_capacity(params.len());
    for (offset, param) in params.iter().enumerate() {
        let id = format!("${}", offset + 1);
        let expected = types.get(&id).and_then(Option::as_ref);
        // Also accept `?N` ids left over from numbered MySQL placeholders.
        let expected = expected.or_else(|| {
            types
                .get(&format!("?{}", offset + 1))
                .and_then(Option::as_ref)
        });
        values.push(scalar_param_value(param, expected)?);
    }
    Ok(values)
}

fn scalar_param_value(param: &PreparedParam, expected: Option<&DataType>) -> Result<ScalarValue> {
    match param {
        PreparedParam::Null => match expected {
            Some(data_type) => ScalarValue::try_from(data_type).map_err(query_error),
            None => Ok(ScalarValue::Null),
        },
        PreparedParam::Bool(value) => Ok(ScalarValue::Boolean(Some(*value))),
        PreparedParam::Int64(value) => match expected {
            Some(DataType::Boolean) => match *value {
                0 => Ok(ScalarValue::Boolean(Some(false))),
                1 => Ok(ScalarValue::Boolean(Some(true))),
                other => Err(Error::invalid_argument(format!(
                    "BOOLEAN prepared parameter must be 0 or 1, got {other}"
                ))),
            },
            _ => Ok(ScalarValue::Int64(Some(*value))),
        },
        PreparedParam::Utf8(value) => match expected {
            Some(ty) if is_binary_data_type(ty) => {
                Ok(ScalarValue::Binary(Some(value.as_bytes().to_vec())))
            }
            _ => Ok(ScalarValue::Utf8(Some(value.clone()))),
        },
        PreparedParam::Float64(value) => Ok(ScalarValue::Float64(Some(*value))),
        PreparedParam::Date(days) => Ok(ScalarValue::Date32(Some(*days))),
        PreparedParam::Datetime(micros) => {
            Ok(ScalarValue::TimestampMicrosecond(Some(*micros), None))
        }
        PreparedParam::Binary(bytes) => match expected {
            Some(DataType::Utf8) | Some(DataType::LargeUtf8) | Some(DataType::Utf8View) => Err(
                Error::unsupported("prepared parameter binary value is not valid UTF-8"),
            ),
            Some(DataType::Binary) | Some(DataType::BinaryView) | None => {
                Ok(ScalarValue::Binary(Some(bytes.clone())))
            }
            Some(DataType::LargeBinary) => Ok(ScalarValue::LargeBinary(Some(bytes.clone()))),
            Some(DataType::FixedSizeBinary(_)) => Ok(ScalarValue::Binary(Some(bytes.clone()))),
            Some(other) => Err(Error::invalid_argument(format!(
                "binary prepared parameter is incompatible with {other}"
            ))),
        },
    }
}

fn is_binary_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::BinaryView
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::ast::VisitMut;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    #[test]
    fn rewrites_bare_question_marks_in_order() {
        let sql = "SELECT a FROM t WHERE b = ? AND c IN (?, ?)";
        let mut statements = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        let Statement::Query(query) = &mut statements[0] else {
            panic!("expected query");
        };
        rewrite_mysql_placeholders(query).unwrap();
        let mut seen = Vec::new();
        struct Collect<'a>(&'a mut Vec<String>);
        impl VisitorMut for Collect<'_> {
            type Break = ();
            fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<()> {
                if let Value::Placeholder(name) = &value.value {
                    self.0.push(name.clone());
                }
                ControlFlow::Continue(())
            }
        }
        let _ = query.visit(&mut Collect(&mut seen));
        assert_eq!(
            seen,
            vec!["$1".to_owned(), "$2".to_owned(), "$3".to_owned()]
        );
    }

    #[test]
    fn binds_tiny_int_to_boolean_expected_type() {
        assert_eq!(
            scalar_param_value(&PreparedParam::Int64(0), Some(&DataType::Boolean)).unwrap(),
            ScalarValue::Boolean(Some(false))
        );
        assert_eq!(
            scalar_param_value(&PreparedParam::Int64(1), Some(&DataType::Boolean)).unwrap(),
            ScalarValue::Boolean(Some(true))
        );
        let err =
            scalar_param_value(&PreparedParam::Int64(2), Some(&DataType::Boolean)).unwrap_err();
        assert!(matches!(
            err.kind(),
            ferrolap_common::ErrorKind::InvalidArgument
        ));
        // SELECT ?：无期望类型时保持 Int64。
        assert_eq!(
            scalar_param_value(&PreparedParam::Int64(1), None).unwrap(),
            ScalarValue::Int64(Some(1))
        );
    }

    #[test]
    fn utf8_binds_as_binary_when_expected_varbinary() {
        let value = scalar_param_value(
            &PreparedParam::Utf8("ab".to_owned()),
            Some(&DataType::Binary),
        )
        .unwrap();
        assert_eq!(value, ScalarValue::Binary(Some(b"ab".to_vec())));
    }

    #[test]
    fn binary_rejected_for_character_expected_type() {
        let err = scalar_param_value(
            &PreparedParam::Binary(vec![0x00, 0xff]),
            Some(&DataType::Utf8),
        )
        .unwrap_err();
        assert!(matches!(
            err.kind(),
            ferrolap_common::ErrorKind::Unsupported
        ));
    }
}
