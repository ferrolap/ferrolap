//! DataFusion `Expr` → storage `ScanPredicate` IR (storage design §9.3, O2).
//!
//! Only "column op constant" shapes are converted: comparisons, IN,
//! IS [NOT] NULL, BETWEEN and AND / OR / NOT of them. Every constant is
//! converted to the column's *declared* type first (C1 / C3 of the PR #65
//! ruling): DATE becomes `Int64` days, DATETIME `Int64` microseconds,
//! DECIMAL a base-ten text; a constant that does not convert losslessly
//! drops the predicate. FLOAT / DOUBLE columns are never converted (C2).
//! A cast on the column is accepted only when it widens one integer type to
//! another (order preserving). The storage IR is used for conservative
//! file-level pruning only; DataFusion keeps the exact filter
//! (`TableProviderFilterPushDown::Inexact`).

use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Between, BinaryExpr, Expr, Operator, expr::InList};
use ferrolap_common::ColumnId;
use ferrolap_storage_api::{CmpOp, ScanPredicate, StatValue};
use ferrolap_types::LogicalType;

/// Table columns as the converter sees them.
pub(crate) struct ScanColumns<'a> {
    pub schema: &'a SchemaRef,
    pub ids: &'a [ColumnId],
    pub types: &'a [LogicalType],
}

impl ScanColumns<'_> {
    /// Convert one filter. Conjuncts that do not convert are dropped (the
    /// remaining conjunction is weaker, so pruning stays conservative).
    pub(crate) fn convert_filter(&self, expr: &Expr) -> Option<ScanPredicate> {
        let mut parts: Vec<ScanPredicate> = split_conjunction(expr)
            .into_iter()
            .filter_map(|part| self.convert(part))
            .collect();
        match parts.len() {
            0 => None,
            1 => parts.pop(),
            _ => Some(ScanPredicate::And(parts)),
        }
    }

    /// Full conversion: `None` unless every sub-expression converts.
    fn convert(&self, expr: &Expr) -> Option<ScanPredicate> {
        match expr {
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
                Operator::And => Some(ScanPredicate::And(vec![
                    self.convert(left)?,
                    self.convert(right)?,
                ])),
                Operator::Or => Some(ScanPredicate::Or(vec![
                    self.convert(left)?,
                    self.convert(right)?,
                ])),
                _ => {
                    let op = cmp_op(*op)?;
                    if let (Some(index), Some(value)) = (self.column(left), literal(right)) {
                        self.compare(index, op, value)
                    } else if let (Some(value), Some(index)) = (literal(left), self.column(right)) {
                        self.compare(index, flip(op), value)
                    } else {
                        None
                    }
                }
            },
            Expr::Not(inner) => Some(ScanPredicate::Not(Box::new(self.convert(inner)?))),
            Expr::IsNull(inner) => Some(ScanPredicate::IsNull {
                col: self.ids[self.column(inner)?],
                negated: false,
            }),
            Expr::IsNotNull(inner) => Some(ScanPredicate::IsNull {
                col: self.ids[self.column(inner)?],
                negated: true,
            }),
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => {
                let index = self.column(expr)?;
                let values = list
                    .iter()
                    .map(|item| self.constant(index, literal(item)?))
                    .collect::<Option<Vec<_>>>()?;
                Some(ScanPredicate::InList {
                    col: self.ids[index],
                    values,
                    negated: *negated,
                })
            }
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => {
                let index = self.column(expr)?;
                let between = ScanPredicate::Between {
                    col: self.ids[index],
                    low: self.constant(index, literal(low)?)?,
                    high: self.constant(index, literal(high)?)?,
                };
                Some(if *negated {
                    ScanPredicate::Not(Box::new(between))
                } else {
                    between
                })
            }
            _ => None,
        }
    }

    fn compare(&self, index: usize, op: CmpOp, value: &ScalarValue) -> Option<ScanPredicate> {
        Some(ScanPredicate::Compare {
            col: self.ids[index],
            op,
            value: self.constant(index, value)?,
        })
    }

    /// Column index of a column reference, or of an integer column under
    /// widening integer casts. Each CAST is checked against its *immediate*
    /// input type (the column's declared type, or the previous CAST's
    /// target), so a widen-then-narrow nest is rejected.
    fn column(&self, expr: &Expr) -> Option<usize> {
        match expr {
            Expr::Column(column) => self.schema.index_of(&column.name).ok(),
            Expr::Cast(cast) => {
                let index = self.column(&cast.expr)?;
                let input = integer_width_of(&cast.expr, &self.types[index])?;
                widens_width(input, cast.field.data_type()).then_some(index)
            }
            _ => None,
        }
    }

    fn constant(&self, index: usize, value: &ScalarValue) -> Option<StatValue> {
        constant_for(&self.types[index], value)
    }
}

fn literal(expr: &Expr) -> Option<&ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value),
        _ => None,
    }
}

fn cmp_op(op: Operator) -> Option<CmpOp> {
    Some(match op {
        Operator::Eq => CmpOp::Eq,
        Operator::NotEq => CmpOp::NotEq,
        Operator::Lt => CmpOp::Lt,
        Operator::LtEq => CmpOp::LtEq,
        Operator::Gt => CmpOp::Gt,
        Operator::GtEq => CmpOp::GtEq,
        _ => return None,
    })
}

fn flip(op: CmpOp) -> CmpOp {
    match op {
        CmpOp::Lt => CmpOp::Gt,
        CmpOp::LtEq => CmpOp::GtEq,
        CmpOp::Gt => CmpOp::Lt,
        CmpOp::GtEq => CmpOp::LtEq,
        other => other,
    }
}

fn integer_width(logical: &LogicalType) -> Option<u8> {
    Some(match logical {
        LogicalType::TinyInt => 8,
        LogicalType::SmallInt => 16,
        LogicalType::Int => 32,
        LogicalType::BigInt => 64,
        _ => return None,
    })
}

fn arrow_integer_width(data_type: &DataType) -> Option<u8> {
    Some(match data_type {
        DataType::Int8 => 8,
        DataType::Int16 => 16,
        DataType::Int32 => 32,
        DataType::Int64 => 64,
        _ => return None,
    })
}

/// Integer width of `expr`, which is already known to be `declared` or a
/// widening integer CAST of it.
fn integer_width_of(expr: &Expr, declared: &LogicalType) -> Option<u8> {
    match expr {
        Expr::Column(_) => integer_width(declared),
        Expr::Cast(cast) => arrow_integer_width(cast.field.data_type()),
        _ => None,
    }
}

fn widens_width(input: u8, target: &DataType) -> bool {
    arrow_integer_width(target).is_some_and(|target| input <= target)
}

/// The IR constant for `value` against a column of declared type `logical`,
/// or `None` when the conversion is not lossless or not supported.
pub(crate) fn constant_for(logical: &LogicalType, value: &ScalarValue) -> Option<StatValue> {
    if value.is_null() {
        return None;
    }
    match logical {
        LogicalType::TinyInt | LogicalType::SmallInt | LogicalType::Int | LogicalType::BigInt => {
            match value {
                ScalarValue::Decimal128(Some(unscaled), _, scale) => {
                    Some(StatValue::Decimal(decimal_text(*unscaled, *scale)?))
                }
                _ => integer_scalar(value).map(StatValue::Int64),
            }
        }
        LogicalType::Decimal { .. } => match value {
            ScalarValue::Decimal128(Some(unscaled), _, scale) => {
                Some(StatValue::Decimal(decimal_text(*unscaled, *scale)?))
            }
            _ => integer_scalar(value).map(|value| StatValue::Decimal(value.to_string())),
        },
        // C3: DATE is Int64 days since the epoch.
        LogicalType::Date => match value {
            ScalarValue::Date32(Some(days)) => Some(StatValue::Int64(i64::from(*days))),
            _ => None,
        },
        // C3: DATETIME is Int64 microseconds, no time zone.
        LogicalType::Datetime => match value {
            ScalarValue::TimestampMicrosecond(Some(micros), None) => {
                Some(StatValue::Int64(*micros))
            }
            ScalarValue::TimestampMillisecond(Some(millis), None) => {
                millis.checked_mul(1_000).map(StatValue::Int64)
            }
            ScalarValue::TimestampSecond(Some(seconds), None) => {
                seconds.checked_mul(1_000_000).map(StatValue::Int64)
            }
            ScalarValue::TimestampNanosecond(Some(nanos), None) if nanos % 1_000 == 0 => {
                Some(StatValue::Int64(nanos / 1_000))
            }
            _ => None,
        },
        LogicalType::Boolean => match value {
            ScalarValue::Boolean(Some(value)) => Some(StatValue::Bool(*value)),
            _ => None,
        },
        LogicalType::Char { .. }
        | LogicalType::Varchar { .. }
        | LogicalType::String
        | LogicalType::Json => match value {
            ScalarValue::Utf8(Some(text))
            | ScalarValue::LargeUtf8(Some(text))
            | ScalarValue::Utf8View(Some(text)) => Some(StatValue::Utf8(text.clone())),
            _ => None,
        },
        LogicalType::Varbinary => match value {
            ScalarValue::Binary(Some(bytes))
            | ScalarValue::LargeBinary(Some(bytes))
            | ScalarValue::BinaryView(Some(bytes))
            | ScalarValue::FixedSizeBinary(_, Some(bytes)) => Some(StatValue::Bytes(bytes.clone())),
            _ => None,
        },
        // C2: no min/max pruning on FLOAT / DOUBLE.
        LogicalType::Float32 | LogicalType::Float64 => None,
    }
}

fn integer_scalar(value: &ScalarValue) -> Option<i64> {
    Some(match value {
        ScalarValue::Int8(Some(value)) => i64::from(*value),
        ScalarValue::Int16(Some(value)) => i64::from(*value),
        ScalarValue::Int32(Some(value)) => i64::from(*value),
        ScalarValue::Int64(Some(value)) => *value,
        ScalarValue::UInt8(Some(value)) => i64::from(*value),
        ScalarValue::UInt16(Some(value)) => i64::from(*value),
        ScalarValue::UInt32(Some(value)) => i64::from(*value),
        ScalarValue::UInt64(Some(value)) => i64::try_from(*value).ok()?,
        _ => return None,
    })
}

/// Base-ten text of an unscaled decimal at `scale` (exactly `scale`
/// fractional digits); `None` for a negative scale.
fn decimal_text(unscaled: i128, scale: i8) -> Option<String> {
    let scale = usize::try_from(scale).ok()?;
    let digits = unscaled.unsigned_abs().to_string();
    let sign = if unscaled < 0 { "-" } else { "" };
    if scale == 0 {
        return Some(format!("{sign}{digits}"));
    }
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (integer, fraction) = padded.split_at(padded.len() - scale);
    Some(format!("{sign}{integer}.{fraction}"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::prelude::{cast, col, lit};

    use std::ops::Not;

    use super::*;

    fn columns() -> (SchemaRef, Vec<ColumnId>, Vec<LogicalType>) {
        let types = vec![
            LogicalType::TinyInt,
            LogicalType::BigInt,
            LogicalType::Decimal {
                precision: 10,
                scale: 2,
            },
            LogicalType::Date,
            LogicalType::Datetime,
            LogicalType::Varchar { chars: 100 },
            LogicalType::Float64,
            LogicalType::Varbinary,
        ];
        let names = ["t", "b", "d", "dt", "ts", "s", "f", "v"];
        let schema = Arc::new(Schema::new(
            names
                .iter()
                .zip(&types)
                .map(|(name, logical)| Field::new(*name, logical.to_arrow(), true))
                .collect::<Vec<_>>(),
        ));
        let ids = (1..=types.len() as u64).map(ColumnId).collect();
        (schema, ids, types)
    }

    fn convert(expr: Expr) -> Option<ScanPredicate> {
        let (schema, ids, types) = columns();
        ScanColumns {
            schema: &schema,
            ids: &ids,
            types: &types,
        }
        .convert_filter(&expr)
    }

    fn compare(col: u64, op: CmpOp, value: StatValue) -> ScanPredicate {
        ScanPredicate::Compare {
            col: ColumnId(col),
            op,
            value,
        }
    }

    #[test]
    fn column_op_constant_converts_to_the_declared_type() {
        assert_eq!(
            convert(col("b").eq(lit(5_i32))),
            Some(compare(2, CmpOp::Eq, StatValue::Int64(5)))
        );
        // constant on the left flips the operator
        assert_eq!(
            convert(lit(5_i64).lt(col("b"))),
            Some(compare(2, CmpOp::Gt, StatValue::Int64(5)))
        );
        // a widening integer cast on the column is order preserving
        assert_eq!(
            convert(cast(col("t"), DataType::Int64).gt_eq(lit(3_i64))),
            Some(compare(1, CmpOp::GtEq, StatValue::Int64(3)))
        );
        // two successive widening casts: each layer widens its immediate input
        assert_eq!(
            convert(cast(cast(col("t"), DataType::Int32), DataType::Int64).eq(lit(3_i64))),
            Some(compare(1, CmpOp::Eq, StatValue::Int64(3)))
        );
        // DECIMAL: exact base-ten text at the literal's scale
        assert_eq!(
            convert(col("d").eq(lit(ScalarValue::Decimal128(Some(-1505), 10, 3)))),
            Some(compare(3, CmpOp::Eq, StatValue::Decimal("-1.505".into())))
        );
        // C3: DATE as Int64 days, DATETIME as Int64 microseconds
        assert_eq!(
            convert(col("dt").lt(lit(ScalarValue::Date32(Some(19_000))))),
            Some(compare(4, CmpOp::Lt, StatValue::Int64(19_000)))
        );
        assert_eq!(
            convert(col("ts").eq(lit(ScalarValue::TimestampMillisecond(Some(7), None)))),
            Some(compare(5, CmpOp::Eq, StatValue::Int64(7_000)))
        );
        assert_eq!(
            convert(col("ts").eq(lit(ScalarValue::TimestampNanosecond(Some(7_000), None)))),
            Some(compare(5, CmpOp::Eq, StatValue::Int64(7)))
        );
        assert_eq!(
            convert(col("s").in_list(vec![lit("a"), lit("b")], false)),
            Some(ScanPredicate::InList {
                col: ColumnId(6),
                values: vec![StatValue::Utf8("a".into()), StatValue::Utf8("b".into())],
                negated: false,
            })
        );
        assert_eq!(
            convert(col("s").eq(lit(ScalarValue::Utf8View(Some("x".into()))))),
            Some(compare(6, CmpOp::Eq, StatValue::Utf8("x".into())))
        );
        assert_eq!(
            convert(col("s").eq(lit(ScalarValue::LargeUtf8(Some("x".into()))))),
            Some(compare(6, CmpOp::Eq, StatValue::Utf8("x".into())))
        );
        assert_eq!(
            convert(col("v").eq(lit(ScalarValue::Binary(Some(vec![1, 2]))))),
            Some(compare(8, CmpOp::Eq, StatValue::Bytes(vec![1, 2])))
        );
        assert_eq!(
            convert(col("b").between(lit(1_i64), lit(9_i64)).not()),
            Some(ScanPredicate::Not(Box::new(ScanPredicate::Between {
                col: ColumnId(2),
                low: StatValue::Int64(1),
                high: StatValue::Int64(9),
            })))
        );
        assert_eq!(
            convert(col("f").is_null()),
            Some(ScanPredicate::IsNull {
                col: ColumnId(7),
                negated: false,
            })
        );
    }

    #[test]
    fn lossy_or_unsupported_shapes_are_not_converted() {
        // C2: no min/max predicates on FLOAT / DOUBLE
        assert_eq!(convert(col("f").gt(lit(1.5_f64))), None);
        // narrowing / non-integer casts are not order preserving
        assert_eq!(convert(cast(col("b"), DataType::Int8).eq(lit(1_i8))), None);
        assert_eq!(convert(cast(col("b"), DataType::Utf8).eq(lit("1"))), None);
        // a widen then narrow must not use the declared type to skip the
        // narrow step (SMALLINT via BIGINT back to SMALLINT, or to INT).
        assert_eq!(
            convert(cast(cast(col("t"), DataType::Int64), DataType::Int8).eq(lit(1_i8))),
            None
        );
        assert_eq!(
            convert(cast(cast(col("t"), DataType::Int64), DataType::Int16).eq(lit(1_i16))),
            None
        );
        // NULL constants, time-zone timestamps, sub-microsecond nanoseconds
        assert_eq!(convert(col("b").eq(lit(ScalarValue::Int64(None)))), None);
        assert_eq!(
            convert(col("ts").eq(lit(ScalarValue::TimestampMicrosecond(
                Some(1),
                Some("+00:00".into())
            )))),
            None
        );
        assert_eq!(
            convert(col("ts").eq(lit(ScalarValue::TimestampNanosecond(Some(1_001), None)))),
            None
        );
        // a type that does not match the declared type
        assert_eq!(convert(col("dt").eq(lit("2024-01-01"))), None);
        assert_eq!(convert(col("b").eq(lit(u64::MAX))), None);
        // column op column, LIKE
        assert_eq!(convert(col("b").eq(col("t"))), None);
        assert_eq!(convert(col("s").like(lit("a%"))), None);
        // OR / NOT need every branch; IN needs every value
        assert_eq!(
            convert(col("b").eq(lit(1_i64)).or(col("f").eq(lit(1.0_f64)))),
            None
        );
        assert_eq!(convert(col("f").eq(lit(1.0_f64)).not()), None);
        assert_eq!(
            convert(col("b").in_list(vec![lit(1_i64), lit(ScalarValue::Int64(None))], false)),
            None
        );
    }

    #[test]
    fn top_level_conjuncts_convert_independently() {
        assert_eq!(
            convert(
                col("b")
                    .eq(lit(1_i64))
                    .and(col("f").eq(lit(1.0_f64)))
                    .and(col("s").gt(lit("m")))
            ),
            Some(ScanPredicate::And(vec![
                compare(2, CmpOp::Eq, StatValue::Int64(1)),
                compare(6, CmpOp::Gt, StatValue::Utf8("m".into())),
            ]))
        );
        assert_eq!(
            convert(col("f").eq(lit(1.0_f64)).and(col("f").lt(lit(2.0_f64)))),
            None
        );
    }
}
