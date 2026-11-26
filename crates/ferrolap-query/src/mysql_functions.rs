use datafusion::arrow::datatypes::DataType::{self, Boolean, Float64, Int64, Null, Utf8};
use datafusion::common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion::functions::{core, datetime, regex};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility, lit, try_cast,
    when,
};
use datafusion::prelude::SessionContext;

mod temporal;
pub(super) fn rewrite_intervals(query: &mut sqlparser::ast::Query) -> ferrolap_common::Result<()> {
    temporal::rewrite_intervals(query)
}

pub(super) fn register(session: &SessionContext, database: Option<&str>, session_id: u64) {
    session.register_udf(
        datetime::current_date()
            .as_ref()
            .clone()
            .with_aliases(["curdate"]),
    );
    session.register_udf(
        core::version()
            .as_ref()
            .clone()
            .with_aliases(["datafusion_version"]),
    );
    session.register_udf(Conditional::new(false).into());
    session.register_udf(Conditional::new(true).into());
    session.register_udf(
        SubstringIndex(Signature::exact(
            vec![Utf8, Utf8, Int64],
            Volatility::Immutable,
        ))
        .into(),
    );
    for (name, value) in [
        ("database", ScalarValue::Utf8(database.map(str::to_owned))),
        (
            "version",
            ScalarValue::from(concat!("8.0.0-Ferrolap-", env!("CARGO_PKG_VERSION"))),
        ),
        ("connection_id", ScalarValue::UInt64(Some(session_id))),
        ("last_insert_id", ScalarValue::UInt64(Some(0))),
    ] {
        session.register_udf(
            SessionValue {
                name,
                value,
                signature: Signature::nullary(Volatility::Stable),
            }
            .into(),
        );
    }
    temporal::register(session);
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SessionValue {
    name: &'static str,
    value: ScalarValue,
    signature: Signature,
}

impl ScalarUDFImpl for SessionValue {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.value.data_type())
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(ColumnarValue::Scalar(self.value.clone()))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Conditional {
    is_if: bool,
    signature: Signature,
}

impl Conditional {
    fn new(is_if: bool) -> Self {
        Self {
            is_if,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Conditional {
    fn name(&self) -> &str {
        if self.is_if { "if" } else { "ifnull" }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let (condition, branches) = match (self.is_if, types) {
            (true, [condition, branches @ ..]) if branches.len() == 2 => {
                let condition_type = match condition {
                    Boolean | Null => Boolean,
                    ty if ty.is_numeric() => Float64,
                    ty if ty.is_string() => Utf8,
                    _ => {
                        return plan_err!(
                            "if condition must be boolean, numeric or a string, got {condition}"
                        );
                    }
                };
                (Some(condition_type), branches)
            }
            (false, [_, _]) => (None, types),
            _ => {
                return plan_err!(
                    "{} expects {} arguments",
                    self.name(),
                    if self.is_if { 3 } else { 2 }
                );
            }
        };
        let branches = if branches.iter().any(DataType::is_string) {
            vec![Utf8; 2]
        } else {
            core::coalesce().coerce_types(branches)?
        };
        Ok(condition.into_iter().chain(branches).collect())
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        Ok(self.coerce_types(types)?[usize::from(self.is_if)].clone())
    }

    fn conditional_arguments<'a>(
        &self,
        args: &'a [Expr],
    ) -> Option<(Vec<&'a Expr>, Vec<&'a Expr>)> {
        let (first, rest) = args.split_first()?;
        Some((vec![first], rest.iter().collect()))
    }

    fn short_circuits(&self) -> bool {
        true
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let expr = if self.is_if {
            let [condition, yes, no] = args
                .try_into()
                .map_err(|_| datafusion::common::plan_datafusion_err!("if expects 3 arguments"))?;
            let condition = match info.get_data_type(&condition)? {
                Utf8 => {
                    // MySQL tests the numeric prefix of a string condition.
                    let prefix = regex::regexp_replace().call(vec![
                        condition,
                        lit(r"(?s)^[[:space:]]*([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)?.*$"),
                        lit(r"\1"),
                    ]);
                    try_cast(prefix, Float64).not_eq(lit(0.0))
                }
                Float64 => condition.not_eq(lit(0.0)),
                _ => condition,
            };
            when(condition, yes).otherwise(no)?
        } else {
            core::coalesce().call(args)
        };
        Ok(ExprSimplifyResult::Simplified(expr))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("{} should be simplified before execution", self.name())
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SubstringIndex(Signature);

impl ScalarUDFImpl for SubstringIndex {
    fn name(&self) -> &str {
        "substring_index"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        map_rows(&args, |values| {
            let [
                ScalarValue::Utf8(Some(text)),
                ScalarValue::Utf8(Some(delimiter)),
                ScalarValue::Int64(Some(count)),
            ] = values
            else {
                return exec_err!("substring_index expects two strings and an integer");
            };
            let result = if *count == 0 || delimiter.is_empty() {
                ""
            } else {
                let index = usize::try_from(count.unsigned_abs() - 1).unwrap_or(usize::MAX);
                if *count > 0 {
                    text.match_indices(delimiter)
                        .nth(index)
                        .map_or(text.as_str(), |(end, _)| &text[..end])
                } else {
                    // Count forward matches first so overlapping delimiters use
                    // the same non-overlapping matches in either direction.
                    let matches = text.matches(delimiter).count();
                    matches
                        .checked_sub(index.saturating_add(1))
                        .and_then(|offset| text.match_indices(delimiter).nth(offset))
                        .map_or(text.as_str(), |(start, _)| &text[start + delimiter.len()..])
                }
            };
            Ok(ScalarValue::from(result))
        })
    }
}

fn map_rows(
    args: &ScalarFunctionArgs,
    evaluate: impl Fn(&[ScalarValue]) -> Result<ScalarValue>,
) -> Result<ColumnarValue> {
    let evaluate = |row: &[ScalarValue]| {
        if row.iter().any(ScalarValue::is_null) {
            ScalarValue::try_from(args.return_type())
        } else {
            evaluate(row)
        }
    };
    if let Some(values) = args
        .args
        .iter()
        .map(|arg| match arg {
            ColumnarValue::Scalar(value) => Some(value.clone()),
            ColumnarValue::Array(_) => None,
        })
        .collect::<Option<Vec<_>>>()
    {
        return Ok(ColumnarValue::Scalar(evaluate(&values)?));
    }
    let arrays = ColumnarValue::values_to_arrays(&args.args)?;
    if args.number_rows == 0 {
        return Ok(ColumnarValue::Array(
            datafusion::arrow::array::new_empty_array(args.return_type()),
        ));
    }
    let mut row = Vec::with_capacity(arrays.len());
    let values = (0..args.number_rows).map(|index| {
        row.clear();
        for array in &arrays {
            row.push(ScalarValue::try_from_array(array, index)?);
        }
        evaluate(&row)
    });
    Ok(ColumnarValue::Array(ScalarValue::iter_to_array(
        values.collect::<Result<Vec<_>>>()?,
    )?))
}
