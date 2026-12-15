use std::ops::ControlFlow;

use datafusion::arrow::compute::kernels::length::length as byte_length;
use datafusion::arrow::datatypes::DataType::{
    self, Binary, BinaryView, Boolean, Dictionary, FixedSizeBinary, Float64, Int32, Int64,
    LargeBinary, LargeUtf8, Null, Utf8, Utf8View,
};
use datafusion::common::utils::take_function_args;
use datafusion::common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion::functions::{core, datetime, regex};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility, lit, try_cast,
    when,
};
use datafusion::prelude::SessionContext;
use ferrolap_common::Error;
use sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, Ident, ObjectName, ObjectNamePart, Query, VisitMut, VisitorMut,
};

mod temporal;
pub(super) fn rewrite_intervals(query: &mut Query) -> ferrolap_common::Result<()> {
    temporal::rewrite_intervals(query)
}

/// Accept expression-level COLLATE utf8mb4_general_ci used by Connector/J 9.7.0.
///
/// Comparisons under that collation are ASCII case-insensitive. Other collation
/// names stay unsupported. Predicates without COLLATE are unchanged.
pub(super) fn rewrite_collate(query: &mut Query) -> ferrolap_common::Result<()> {
    struct CollateRewrite;
    impl VisitorMut for CollateRewrite {
        type Break = Error;

        // Rewrite comparisons before children strip Collate nodes.
        fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Error> {
            match rewrite_collate_comparison(expr) {
                Ok(()) => ControlFlow::Continue(()),
                Err(error) => ControlFlow::Break(error),
            }
        }

        fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Error> {
            if let SqlExpr::Collate {
                expr: inner,
                collation,
            } = expr
            {
                if let Err(error) = ensure_general_ci(collation) {
                    return ControlFlow::Break(error);
                }
                *expr = *inner.clone();
            }
            ControlFlow::Continue(())
        }
    }
    match query.visit(&mut CollateRewrite) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

fn rewrite_collate_comparison(expr: &mut SqlExpr) -> ferrolap_common::Result<()> {
    match expr {
        SqlExpr::BinaryOp { left, op, right } => {
            let left_ci = take_general_ci(left)?;
            let right_ci = take_general_ci(right)?;
            if left_ci || right_ci {
                match op {
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq => {
                        **left = upper_call(*left.clone());
                        **right = upper_call(*right.clone());
                    }
                    _ => {}
                }
            }
        }
        SqlExpr::Like {
            negated,
            any,
            expr: target,
            pattern,
            escape_char,
        } => {
            if take_general_ci(target)? {
                *expr = SqlExpr::ILike {
                    negated: *negated,
                    any: *any,
                    expr: target.clone(),
                    pattern: pattern.clone(),
                    escape_char: escape_char.clone(),
                };
            }
        }
        _ => {}
    }
    Ok(())
}

fn take_general_ci(expr: &mut SqlExpr) -> ferrolap_common::Result<bool> {
    if let SqlExpr::Collate {
        expr: inner,
        collation,
    } = expr
    {
        ensure_general_ci(collation)?;
        *expr = *inner.clone();
        return Ok(true);
    }
    Ok(false)
}

fn ensure_general_ci(collation: &ObjectName) -> ferrolap_common::Result<()> {
    let name = collation
        .0
        .iter()
        .filter_map(ObjectNamePart::as_ident)
        .map(|part| part.value.as_str())
        .collect::<Vec<_>>()
        .join(".");
    if name.eq_ignore_ascii_case("utf8mb4_general_ci") {
        Ok(())
    } else {
        Err(Error::unsupported(format!(
            "COLLATE {name} is not supported"
        )))
    }
}

fn upper_call(expr: SqlExpr) -> SqlExpr {
    SqlExpr::Function(Function {
        name: ObjectName::from(vec![Ident::new("upper")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))],
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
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
    session.register_udf(Locate(Signature::exact(vec![Utf8, Utf8], Volatility::Immutable)).into());
    session.register_udf(MysqlUpper(Signature::user_defined(Volatility::Immutable)).into());
    session.register_udf(MysqlLower(Signature::user_defined(Volatility::Immutable)).into());
    // Overwrites only the built-in `length` alias of `character_length`; the
    // `character_length` and `char_length` entries keep the character count.
    session.register_udf(MysqlLength(Signature::user_defined(Volatility::Immutable)).into());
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

/// MySQL UPPER: coerce non-strings to Utf8 before uppercasing (Connector/J getColumns).
#[derive(Debug, PartialEq, Eq, Hash)]
struct MysqlUpper(Signature);

impl ScalarUDFImpl for MysqlUpper {
    fn name(&self) -> &str {
        "upper"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [_] => Ok(vec![Utf8]),
            _ => plan_err!("upper expects 1 argument"),
        }
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(Utf8)
    }

    fn simplify(&self, args: Vec<Expr>, _: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let [arg] = args
            .try_into()
            .map_err(|_| datafusion::common::plan_datafusion_err!("upper expects 1 argument"))?;
        Ok(ExprSimplifyResult::Simplified(
            datafusion::functions::string::upper().call(vec![try_cast(arg, Utf8)]),
        ))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("upper should be simplified before execution")
    }
}

/// MySQL LCASE: LOWER alias with Utf8 coercion (Connector/J getVersionColumns).
#[derive(Debug, PartialEq, Eq, Hash)]
struct MysqlLower(Signature);

impl ScalarUDFImpl for MysqlLower {
    fn name(&self) -> &str {
        "lcase"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [_] => Ok(vec![Utf8]),
            _ => plan_err!("lcase expects 1 argument"),
        }
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(Utf8)
    }

    fn simplify(&self, args: Vec<Expr>, _: &SimplifyContext) -> Result<ExprSimplifyResult> {
        let [arg] = args
            .try_into()
            .map_err(|_| datafusion::common::plan_datafusion_err!("lcase expects 1 argument"))?;
        Ok(ExprSimplifyResult::Simplified(
            datafusion::functions::string::lower().call(vec![try_cast(arg, Utf8)]),
        ))
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("lcase should be simplified before execution")
    }
}

/// MySQL LENGTH: UTF-8 byte count of a string (same as `octet_length`), byte
/// count of a binary value. Other argument types are cast to Utf8 first, as
/// the built-in `character_length` coercion did.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MysqlLength(Signature);

impl ScalarUDFImpl for MysqlLength {
    fn name(&self) -> &str {
        "length"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        match types {
            [kind] if counts_bytes(kind) => Ok(vec![kind.clone()]),
            [_] => Ok(vec![Utf8]),
            _ => plan_err!("length expects 1 argument"),
        }
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [kind] => byte_length_type(kind),
            _ => plan_err!("length expects 1 argument"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = take_function_args(self.name(), args.args)?;
        match arg {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(byte_length(array.as_ref())?)),
            ColumnarValue::Scalar(value) => {
                let lengths = byte_length(value.to_array()?.as_ref())?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &lengths, 0,
                )?))
            }
        }
    }
}

fn counts_bytes(kind: &DataType) -> bool {
    match kind {
        Utf8 | LargeUtf8 | Utf8View | Binary | LargeBinary | BinaryView | FixedSizeBinary(_) => {
            true
        }
        Dictionary(_, value) => counts_bytes(value),
        _ => false,
    }
}

/// Same widths as the built-in string length functions: 64-bit only for large offsets.
fn byte_length_type(kind: &DataType) -> Result<DataType> {
    Ok(match kind {
        Utf8 | Utf8View | Binary | BinaryView | FixedSizeBinary(_) => Int32,
        LargeUtf8 | LargeBinary => Int64,
        Dictionary(key, value) => Dictionary(key.clone(), Box::new(byte_length_type(value)?)),
        other => return plan_err!("length expects a string or binary argument, got {other}"),
    })
}

/// MySQL two-argument LOCATE(substr, str): substring first, then haystack.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Locate(Signature);

impl ScalarUDFImpl for Locate {
    fn name(&self) -> &str {
        "locate"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(Int32)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let evaluate = |values: &[ScalarValue]| -> Result<ScalarValue> {
            let [substr, haystack] = values else {
                return exec_err!("locate expects two string arguments");
            };
            let (Some(substr), Some(haystack)) = (utf8_value(substr)?, utf8_value(haystack)?)
            else {
                return Ok(ScalarValue::Int32(None));
            };
            if substr.is_empty() {
                return Ok(ScalarValue::Int32(Some(1)));
            }
            let position = match haystack.find(substr) {
                Some(byte_index) => {
                    i32::try_from(haystack[..byte_index].chars().count() + 1).unwrap_or(i32::MAX)
                }
                None => 0,
            };
            Ok(ScalarValue::Int32(Some(position)))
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
}

fn utf8_value(value: &ScalarValue) -> Result<Option<&str>> {
    match value {
        ScalarValue::Utf8(value) | ScalarValue::LargeUtf8(value) | ScalarValue::Utf8View(value) => {
            Ok(value.as_deref())
        }
        ScalarValue::Null => Ok(None),
        other => exec_err!("locate expects strings, got {other}"),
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
