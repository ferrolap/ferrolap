//! DataFusion `Expr` → 存储 `ScanPredicate` IR（存储设计 §9.3，O2）。
//!
//! 只转换「列 op 常量」形态：比较、IN、IS [NOT] NULL、BETWEEN，以及它们的
//! AND / OR / NOT。常量须先转成列的声明类型（PR #65 定案 C1 / C3）：DATE 为
//! `Int64` 天数，DATETIME 为 `Int64` 微秒，DECIMAL 为十进制文本；无法无损
//! 转换则丢弃该谓词。FLOAT / DOUBLE 常量按执行器路径提升为 `StatValue::F64`
//!（FLOAT 先 `f64::from(f32)`）；NaN 常量与无法按该路径转换的（DECIMAL、原始
//! 字符串等）仍返回 `None`。列上的 CAST：接受整数拓宽（保序），以及浮点同宽
//! 转换和 `FLOAT → DOUBLE`（与执行器、`StatValue::F64` 数值序相同）；收窄
//! 转换不接受。存储 IR 只用于保守的文件级裁剪；DataFusion 仍保留精确过滤
//!（`TableProviderFilterPushDown::Inexact`）。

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
        if let Some((op, left, right)) = crate::float_cmp::ieee_cmp_parts(expr) {
            return self.compare_args(op, left, right);
        }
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
                    self.compare_args(op, left, right)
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

    fn compare_args(&self, op: CmpOp, left: &Expr, right: &Expr) -> Option<ScanPredicate> {
        if let (Some(index), Some(value)) = (self.column(left), literal(right)) {
            self.compare(index, op, value)
        } else if let (Some(value), Some(index)) = (literal(left), self.column(right)) {
            self.compare(index, flip(op), value)
        } else {
            None
        }
    }

    fn compare(&self, index: usize, op: CmpOp, value: &ScalarValue) -> Option<ScanPredicate> {
        Some(ScanPredicate::Compare {
            col: self.ids[index],
            op,
            value: self.constant(index, value)?,
        })
    }

    /// 列引用，或列上被接受的 CAST 的下标。整数接受拓宽（保序）；浮点接受
    /// 同宽转换和 `FLOAT → DOUBLE`。每层 CAST 都按直接输入类型检查（列的声明
    /// 类型，或上一层 CAST 的目标类型），先拓宽再收窄的嵌套会被拒绝。
    fn column(&self, expr: &Expr) -> Option<usize> {
        match expr {
            Expr::Column(column) => self.schema.index_of(&column.name).ok(),
            Expr::Cast(cast) => {
                let index = self.column(&cast.expr)?;
                if let Some(input) = integer_width_of(&cast.expr, &self.types[index]) {
                    return widens_width(input, cast.field.data_type()).then_some(index);
                }
                // FLOAT→DOUBLE 提升与执行器、`StatValue::F64` 数值序相同。
                let input = float_width_of(&cast.expr, &self.types[index])?;
                widens_or_same_float(input, cast.field.data_type()).then_some(index)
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

/// 浮点列或其已被接受的 CAST 的位宽（32 或 64）。
fn float_width(logical: &LogicalType) -> Option<u8> {
    match logical {
        LogicalType::Float32 => Some(32),
        LogicalType::Float64 => Some(64),
        _ => None,
    }
}

fn arrow_float_width(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Float32 => Some(32),
        DataType::Float64 => Some(64),
        _ => None,
    }
}

fn float_width_of(expr: &Expr, declared: &LogicalType) -> Option<u8> {
    match expr {
        Expr::Column(_) => float_width(declared),
        Expr::Cast(cast) => arrow_float_width(cast.field.data_type()),
        _ => None,
    }
}

/// 允许同宽或提升到 DOUBLE；拒绝 DOUBLE→FLOAT 收窄。
fn widens_or_same_float(input: u8, target: &DataType) -> bool {
    arrow_float_width(target).is_some_and(|target| input <= target)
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
        // 问 1.6：按执行器路径提升为 StatValue::F64。NaN 不进入裁剪 IR。
        LogicalType::Float32 | LogicalType::Float64 => float_constant(logical, value),
    }
}

/// 把常量变成与执行器相同的 f64 位型。FLOAT 先 `f64::from(f32)`；DOUBLE 列上
/// 的整数按 DataFusion 数值提升写成 f64。FLOAT 列上的整数走执行器的
/// `Float32` 强制转换（先收成 f32 再 `f64::from`），以便捕获 `16777217` 这类
/// 舍入。无法沿该路径转换（含 NaN、DECIMAL、字符串）则返回 `None`。
fn float_constant(logical: &LogicalType, value: &ScalarValue) -> Option<StatValue> {
    let bits = match value {
        ScalarValue::Float32(Some(value)) => {
            if value.is_nan() {
                return None;
            }
            f64::from(*value).to_bits()
        }
        ScalarValue::Float64(Some(value)) => {
            if value.is_nan() {
                return None;
            }
            value.to_bits()
        }
        _ if matches!(logical, LogicalType::Float32) => {
            let value = integer_as_f32(value)?;
            f64::from(value).to_bits()
        }
        ScalarValue::Int8(Some(value)) => f64::from(*value).to_bits(),
        ScalarValue::Int16(Some(value)) => f64::from(*value).to_bits(),
        ScalarValue::Int32(Some(value)) => f64::from(*value).to_bits(),
        ScalarValue::Int64(Some(value)) => (*value as f64).to_bits(),
        ScalarValue::UInt8(Some(value)) => f64::from(*value).to_bits(),
        ScalarValue::UInt16(Some(value)) => f64::from(*value).to_bits(),
        ScalarValue::UInt32(Some(value)) => f64::from(*value).to_bits(),
        ScalarValue::UInt64(Some(value)) => (*value as f64).to_bits(),
        _ => return None,
    };
    Some(StatValue::F64(bits))
}

fn integer_as_f32(value: &ScalarValue) -> Option<f32> {
    Some(match value {
        ScalarValue::Int8(Some(value)) => f32::from(*value),
        ScalarValue::Int16(Some(value)) => f32::from(*value),
        ScalarValue::Int32(Some(value)) => *value as f32,
        ScalarValue::Int64(Some(value)) => *value as f32,
        ScalarValue::UInt8(Some(value)) => f32::from(*value),
        ScalarValue::UInt16(Some(value)) => f32::from(*value),
        ScalarValue::UInt32(Some(value)) => *value as f32,
        ScalarValue::UInt64(Some(value)) => *value as f32,
        _ => return None,
    })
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
            LogicalType::Float32,
        ];
        let names = ["t", "b", "d", "dt", "ts", "s", "f", "v", "g"];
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
        // FLOAT/DOUBLE：常量提升为 F64（整数、f32、f64）；NaN 不进入 IR。
        assert_eq!(
            convert(col("f").gt(lit(1.5_f64))),
            Some(compare(7, CmpOp::Gt, StatValue::F64(1.5f64.to_bits())))
        );
        assert_eq!(
            convert(col("f").eq(lit(1_i64))),
            Some(compare(7, CmpOp::Eq, StatValue::F64(1.0f64.to_bits())))
        );
        assert_eq!(
            convert(col("f").eq(lit(0.1_f32))),
            Some(compare(
                7,
                CmpOp::Eq,
                StatValue::F64(f64::from(0.1f32).to_bits())
            ))
        );
        assert_eq!(
            convert(col("f").eq(lit(-0.0_f64))),
            Some(compare(7, CmpOp::Eq, StatValue::F64((-0.0f64).to_bits())))
        );
        assert_eq!(
            convert(lit(2.0_f64).lt(col("f"))),
            Some(compare(7, CmpOp::Gt, StatValue::F64(2.0f64.to_bits())))
        );
        assert_eq!(
            convert(col("f").in_list(vec![lit(1.0_f64), lit(2_i32)], false)),
            Some(ScanPredicate::InList {
                col: ColumnId(7),
                values: vec![
                    StatValue::F64(1.0f64.to_bits()),
                    StatValue::F64(2.0f64.to_bits()),
                ],
                negated: false,
            })
        );
        assert_eq!(
            convert(col("f").eq(lit(1.0_f64)).not()),
            Some(ScanPredicate::Not(Box::new(compare(
                7,
                CmpOp::Eq,
                StatValue::F64(1.0f64.to_bits())
            ))))
        );
        // 执行器把浮点比较改写成内部 IEEE 函数后，下推须识别同一形状。
        assert_eq!(
            convert(crate::float_cmp::ieee_compare(
                CmpOp::Gt,
                col("f"),
                lit(1.5_f64)
            )),
            Some(compare(7, CmpOp::Gt, StatValue::F64(1.5f64.to_bits())))
        );
        assert_eq!(
            convert(crate::float_cmp::ieee_compare(
                CmpOp::Eq,
                lit(1_i64),
                col("f")
            )),
            Some(compare(7, CmpOp::Eq, StatValue::F64(1.0f64.to_bits())))
        );
        assert_eq!(
            convert(
                crate::float_cmp::ieee_compare(CmpOp::GtEq, col("f"), lit(1.0_f64)).and(
                    crate::float_cmp::ieee_compare(CmpOp::LtEq, col("f"), lit(2.0_f64))
                )
            ),
            Some(ScanPredicate::And(vec![
                compare(7, CmpOp::GtEq, StatValue::F64(1.0f64.to_bits())),
                compare(7, CmpOp::LtEq, StatValue::F64(2.0f64.to_bits())),
            ]))
        );
        assert_eq!(
            convert(
                crate::float_cmp::ieee_compare(CmpOp::Eq, col("f"), lit(7.0_f64))
                    .or(crate::float_cmp::ieee_compare(
                        CmpOp::Eq,
                        col("f"),
                        lit(10.0_f64)
                    ))
                    .not()
            ),
            Some(ScanPredicate::Not(Box::new(ScanPredicate::Or(vec![
                compare(7, CmpOp::Eq, StatValue::F64(7.0f64.to_bits())),
                compare(7, CmpOp::Eq, StatValue::F64(10.0f64.to_bits())),
            ]))))
        );
        // FLOAT 列被提升为 DOUBLE 再与 DOUBLE 常量比：与执行器路径相同，可裁。
        assert_eq!(
            convert(crate::float_cmp::ieee_compare(
                CmpOp::Eq,
                cast(col("g"), DataType::Float64),
                lit(0.1_f64)
            )),
            Some(compare(9, CmpOp::Eq, StatValue::F64(0.1f64.to_bits())))
        );
        assert_eq!(
            convert(cast(col("g"), DataType::Float64).eq(lit(0.1_f64))),
            Some(compare(9, CmpOp::Eq, StatValue::F64(0.1f64.to_bits())))
        );
    }

    #[test]
    fn lossy_or_unsupported_shapes_are_not_converted() {
        // NaN 与无法按执行器路径提升的常量（DECIMAL、字符串）不进入裁剪 IR。
        assert_eq!(convert(col("f").eq(lit(f64::NAN))), None);
        assert_eq!(
            convert(col("f").eq(lit(ScalarValue::Float32(Some(f32::NAN))))),
            None
        );
        assert_eq!(
            convert(col("f").eq(lit(ScalarValue::Decimal128(Some(10), 10, 1)))),
            None
        );
        assert_eq!(convert(col("f").eq(lit("1.5"))), None);
        // narrowing / non-integer casts are not order preserving
        assert_eq!(convert(cast(col("b"), DataType::Int8).eq(lit(1_i8))), None);
        assert_eq!(convert(cast(col("b"), DataType::Utf8).eq(lit("1"))), None);
        // DOUBLE 列收到 FLOAT 的收窄 CAST，不按 F64 边界裁。
        assert_eq!(
            convert(cast(col("f"), DataType::Float32).eq(lit(1.0_f32))),
            None
        );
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
            convert(col("b").in_list(vec![lit(1_i64), lit(ScalarValue::Int64(None))], false)),
            None
        );
        // OR 的一枝无法转换则整枝放弃。
        assert_eq!(
            convert(col("b").eq(lit(1_i64)).or(col("f").eq(lit(f64::NAN)))),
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
                compare(7, CmpOp::Eq, StatValue::F64(1.0f64.to_bits())),
                compare(6, CmpOp::Gt, StatValue::Utf8("m".into())),
            ]))
        );
        assert_eq!(
            convert(col("f").eq(lit(1.0_f64)).and(col("f").lt(lit(2.0_f64)))),
            Some(ScanPredicate::And(vec![
                compare(7, CmpOp::Eq, StatValue::F64(1.0f64.to_bits())),
                compare(7, CmpOp::Lt, StatValue::F64(2.0f64.to_bits())),
            ]))
        );
    }

    #[test]
    fn float32_integer_constant_follows_f32_rounding() {
        // 16777217 在 f32 中收成 16777216；若按 f64 直接提升会得到不同值。
        let int = ScalarValue::Int64(Some(16_777_217));
        assert_eq!(
            constant_for(&LogicalType::Float32, &int),
            Some(StatValue::F64(f64::from(16_777_217_i64 as f32).to_bits()))
        );
        assert_eq!(
            constant_for(&LogicalType::Float64, &int),
            Some(StatValue::F64((16_777_217.0_f64).to_bits()))
        );
        assert_ne!(
            constant_for(&LogicalType::Float32, &int),
            constant_for(&LogicalType::Float64, &int)
        );
        assert_eq!(
            convert(col("g").eq(lit(16_777_217_i64))),
            Some(compare(
                9,
                CmpOp::Eq,
                StatValue::F64(f64::from(16_777_216.0_f32).to_bits())
            ))
        );
        assert_eq!(
            convert(col("f").eq(lit(16_777_217_i64))),
            Some(compare(
                7,
                CmpOp::Eq,
                StatValue::F64((16_777_217.0_f64).to_bits())
            ))
        );
    }
}
