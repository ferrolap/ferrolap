//! Iceberg v2 single-value binary decoding and partition / stats pruning (M9-2B / M9-3C).

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};
use ferrolap_common::Result;
use serde_json::Value;

use super::meta::{IcebergPartitionSpec, IcebergTableMetadata};
use super::types::{
    DataFileEntry, ManifestContent, ManifestFileEntry, PruneMetrics, RAW_PARTITION_PREFIX,
};

/// Decode one Iceberg single-value binary bound into a comparable scalar.
///
/// Unsupported / malformed values return `None` (caller must keep the file).
pub fn decode_bound(bytes: &[u8], iceberg_type: &Value) -> Option<ScalarValue> {
    match iceberg_type {
        Value::String(name) => match name.as_str() {
            "boolean" => {
                if bytes.len() != 1 {
                    return None;
                }
                Some(ScalarValue::Boolean(Some(bytes[0] != 0)))
            }
            "int" => {
                if bytes.len() != 4 {
                    return None;
                }
                let v = i32::from_le_bytes(bytes.try_into().ok()?);
                Some(ScalarValue::Int32(Some(v)))
            }
            "long" | "time" => {
                if bytes.len() != 8 {
                    return None;
                }
                let v = i64::from_le_bytes(bytes.try_into().ok()?);
                Some(ScalarValue::Int64(Some(v)))
            }
            "float" => {
                if bytes.len() != 4 {
                    return None;
                }
                let v = f32::from_le_bytes(bytes.try_into().ok()?);
                if v.is_nan() {
                    return None;
                }
                Some(ScalarValue::Float32(Some(v)))
            }
            "double" => {
                if bytes.len() != 8 {
                    return None;
                }
                let v = f64::from_le_bytes(bytes.try_into().ok()?);
                if v.is_nan() {
                    return None;
                }
                Some(ScalarValue::Float64(Some(v)))
            }
            "date" => {
                if bytes.len() != 4 {
                    return None;
                }
                let v = i32::from_le_bytes(bytes.try_into().ok()?);
                Some(ScalarValue::Date32(Some(v)))
            }
            "timestamp" => {
                if bytes.len() != 8 {
                    return None;
                }
                let v = i64::from_le_bytes(bytes.try_into().ok()?);
                Some(ScalarValue::TimestampMicrosecond(Some(v), None))
            }
            "timestamptz" => {
                if bytes.len() != 8 {
                    return None;
                }
                let v = i64::from_le_bytes(bytes.try_into().ok()?);
                Some(ScalarValue::TimestampMicrosecond(
                    Some(v),
                    Some(Arc::<str>::from("UTC")),
                ))
            }
            "string" | "uuid" => {
                let s = std::str::from_utf8(bytes).ok()?;
                Some(ScalarValue::Utf8(Some(s.to_owned())))
            }
            "binary" | "fixed" => Some(ScalarValue::Binary(Some(bytes.to_vec()))),
            // #284: string form "decimal(P, S)" / "decimal(P,S)" (M9-9A).
            other => match decimal_type_params(&Value::String(other.to_owned())) {
                Some((precision, scale)) => {
                    let precision = u8::try_from(precision).ok()?;
                    let scale = i8::try_from(scale).ok()?;
                    let unscaled = big_endian_i128(bytes)?;
                    Some(ScalarValue::Decimal128(Some(unscaled), precision, scale))
                }
                None => None,
            },
        },
        Value::Object(map) => {
            let type_name = map.get("type").and_then(Value::as_str)?;
            match type_name {
                "decimal" => {
                    // Iceberg stores unscaled value as big-endian two's complement.
                    let precision =
                        map.get("precision").and_then(Value::as_u64).unwrap_or(38) as u8;
                    let scale = map.get("scale").and_then(Value::as_i64).unwrap_or(0) as i8;
                    let unscaled = big_endian_i128(bytes)?;
                    Some(ScalarValue::Decimal128(Some(unscaled), precision, scale))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn big_endian_i128(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let mut buf = [0u8; 16];
    let start = 16 - bytes.len();
    // Sign-extend.
    if bytes[0] & 0x80 != 0 {
        buf[..start].fill(0xff);
    }
    buf[start..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(buf))
}

/// Encode a primitive literal into Iceberg single-value bytes (test helper).
pub fn encode_bound_i64(v: i64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

/// Encode a UTF-8 string bound.
pub fn encode_bound_string(v: &str) -> Vec<u8> {
    v.as_bytes().to_vec()
}

#[derive(Clone, Debug)]
enum BoundLiteral {
    Scalar(ScalarValue),
}

impl BoundLiteral {
    fn from_expr(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Literal(value, _) => {
                if matches!(value, ScalarValue::Float32(Some(v)) if v.is_nan())
                    || matches!(value, ScalarValue::Float64(Some(v)) if v.is_nan())
                {
                    return None;
                }
                Some(Self::Scalar(value.clone()))
            }
            Expr::Alias(alias) => Self::from_expr(&alias.expr),
            Expr::Cast(cast) => Self::from_expr(&cast.expr),
            Expr::TryCast(cast) => Self::from_expr(&cast.expr),
            _ => None,
        }
    }

    fn as_display_string(&self) -> Option<String> {
        match &self {
            Self::Scalar(ScalarValue::Utf8(Some(s)))
            | Self::Scalar(ScalarValue::LargeUtf8(Some(s))) => Some(s.clone()),
            Self::Scalar(ScalarValue::Int32(Some(v))) => Some(v.to_string()),
            Self::Scalar(ScalarValue::Int64(Some(v))) => Some(v.to_string()),
            Self::Scalar(ScalarValue::Boolean(Some(v))) => Some(v.to_string()),
            Self::Scalar(other) => Some(other.to_string()),
        }
    }
}

fn column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(col) => Some(col.name.clone()),
        Expr::Alias(alias) => column_name(&alias.expr),
        Expr::Cast(cast) => column_name(&cast.expr),
        Expr::TryCast(cast) => column_name(&cast.expr),
        _ => None,
    }
}

/// A conjunct extracted from pushed-down filters.
#[derive(Clone, Debug)]
pub enum FilterConjunct {
    /// `col op lit`
    Compare {
        /// Column name.
        column: String,
        /// Comparison operator.
        op: Operator,
        /// Literal.
        literal: ScalarValue,
    },
    /// `col IN (lits...)` (`negated` for NOT IN — always conservative).
    InList {
        /// Column name.
        column: String,
        /// Literals.
        literals: Vec<ScalarValue>,
        /// Whether the list is negated.
        negated: bool,
    },
    /// `col IS NULL` / `IS NOT NULL`.
    IsNull {
        /// Column name.
        column: String,
        /// True for IS NULL, false for IS NOT NULL.
        is_null: bool,
    },
    /// `col BETWEEN low AND high` (`negated` always conservative).
    Between {
        /// Column name.
        column: String,
        /// Low bound.
        low: ScalarValue,
        /// High bound.
        high: ScalarValue,
        /// Whether negated.
        negated: bool,
    },
    /// Unknown / unsafe expression — never prune.
    Unknown,
}

/// Flatten AND-connected filters into conjuncts (OR / NOT remain Unknown).
pub fn extract_conjuncts(filters: &[Expr]) -> Vec<FilterConjunct> {
    let mut out = Vec::new();
    for filter in filters {
        flatten_expr(filter, &mut out);
    }
    out
}

fn flatten_expr(expr: &Expr, out: &mut Vec<FilterConjunct>) {
    match expr {
        Expr::BinaryExpr(bin) if bin.op == Operator::And => {
            flatten_expr(&bin.left, out);
            flatten_expr(&bin.right, out);
        }
        Expr::Alias(alias) => flatten_expr(&alias.expr, out),
        other => out.push(classify_conjunct(other)),
    }
}

fn classify_conjunct(expr: &Expr) -> FilterConjunct {
    match expr {
        Expr::BinaryExpr(bin) => {
            if matches!(
                bin.op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
            ) {
                if let (Some(col), Some(lit)) =
                    (column_name(&bin.left), BoundLiteral::from_expr(&bin.right))
                {
                    return FilterConjunct::Compare {
                        column: col,
                        op: bin.op,
                        literal: match lit {
                            BoundLiteral::Scalar(v) => v,
                        },
                    };
                }
                if let (Some(col), Some(lit)) =
                    (column_name(&bin.right), BoundLiteral::from_expr(&bin.left))
                {
                    // Flip operator for `lit op col`.
                    let op = match bin.op {
                        Operator::Lt => Operator::Gt,
                        Operator::LtEq => Operator::GtEq,
                        Operator::Gt => Operator::Lt,
                        Operator::GtEq => Operator::LtEq,
                        other => other,
                    };
                    return FilterConjunct::Compare {
                        column: col,
                        op,
                        literal: match lit {
                            BoundLiteral::Scalar(v) => v,
                        },
                    };
                }
            }
            FilterConjunct::Unknown
        }
        Expr::InList(list) => {
            let Some(col) = column_name(&list.expr) else {
                return FilterConjunct::Unknown;
            };
            let mut literals = Vec::new();
            for item in &list.list {
                match BoundLiteral::from_expr(item) {
                    Some(BoundLiteral::Scalar(v)) => literals.push(v),
                    None => return FilterConjunct::Unknown,
                }
            }
            FilterConjunct::InList {
                column: col,
                literals,
                negated: list.negated,
            }
        }
        Expr::IsNull(inner) => {
            let Some(col) = column_name(inner) else {
                return FilterConjunct::Unknown;
            };
            FilterConjunct::IsNull {
                column: col,
                is_null: true,
            }
        }
        Expr::IsNotNull(inner) => {
            let Some(col) = column_name(inner) else {
                return FilterConjunct::Unknown;
            };
            FilterConjunct::IsNull {
                column: col,
                is_null: false,
            }
        }
        Expr::Between(between) => {
            let Some(col) = column_name(&between.expr) else {
                return FilterConjunct::Unknown;
            };
            let (Some(BoundLiteral::Scalar(low)), Some(BoundLiteral::Scalar(high))) = (
                BoundLiteral::from_expr(&between.low),
                BoundLiteral::from_expr(&between.high),
            ) else {
                return FilterConjunct::Unknown;
            };
            FilterConjunct::Between {
                column: col,
                low,
                high,
                negated: between.negated,
            }
        }
        _ => FilterConjunct::Unknown,
    }
}

/// Parsed Iceberg partition transform (M9-3C).
#[derive(Clone, Debug, PartialEq, Eq)]
enum ParsedTransform {
    Identity,
    Bucket(u32),
    Truncate(u32),
    Year,
    Month,
    Day,
    Hour,
    /// Unknown / unparseable — never prune.
    Unsupported,
}

fn parse_transform(raw: &str) -> ParsedTransform {
    match raw {
        "identity" => ParsedTransform::Identity,
        "year" => ParsedTransform::Year,
        "month" => ParsedTransform::Month,
        "day" => ParsedTransform::Day,
        "hour" => ParsedTransform::Hour,
        other => {
            if let Some(inner) = other.strip_prefix("bucket[")
                && let Some(n) = inner.strip_suffix(']')
            {
                return match n.parse::<u32>() {
                    Ok(v) if v > 0 => ParsedTransform::Bucket(v),
                    _ => ParsedTransform::Unsupported,
                };
            }
            if let Some(inner) = other.strip_prefix("truncate[")
                && let Some(n) = inner.strip_suffix(']')
            {
                return match n.parse::<u32>() {
                    Ok(v) if v > 0 => ParsedTransform::Truncate(v),
                    _ => ParsedTransform::Unsupported,
                };
            }
            ParsedTransform::Unsupported
        }
    }
}

/// Find the partition field whose source column matches the filter column (M9-5A).
///
/// Matching is only by source_id looked up in the current schema. A partition
/// field keeps the name it had when the partition was created, so matching by
/// partition field name could bind the filter column to another source column
/// after renames / name reuse. There is deliberately no fallback by partition
/// field name.
///
/// When several partition fields share one source column, the first field in
/// spec order whose transform is not void is used (a single field is enough to
/// prove a contradiction, which is conservative). If the source column was
/// dropped from the current schema, or every matching field is void, no
/// partition field is returned and the conjunct does not prune by partition.
/// Manifest-level summary pruning and file-level partition-value pruning share
/// this rule.
fn partition_field_for_column<'a>(
    spec: &'a IcebergPartitionSpec,
    column: &str,
    field_names: &BTreeMap<i32, String>,
) -> Option<&'a super::meta::IcebergPartitionField> {
    spec.fields.iter().find(|f| {
        f.transform != "void" && field_names.get(&f.source_id).map(String::as_str) == Some(column)
    })
}

const MICROS_PER_DAY: i64 = 86_400 * 1_000_000;
const MICROS_PER_HOUR: i64 = 3_600 * 1_000_000;

/// MurmurHash3 x86_32, seed 0 (Iceberg Appendix B).
fn murmur3_x86_32(data: &[u8]) -> i32 {
    const C1: u32 = 0xcc9e2d51;
    const C2: u32 = 0x1b873593;
    let mut h1: u32 = 0;
    let len = data.len();
    let nblocks = len / 4;
    for i in 0..nblocks {
        let mut k1 = u32::from_le_bytes(data[i * 4..i * 4 + 4].try_into().unwrap());
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
        h1 = h1.rotate_left(13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    let tail = &data[nblocks * 4..];
    let mut k1: u32 = 0;
    if tail.len() >= 3 {
        k1 ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        k1 ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        k1 ^= tail[0] as u32;
        k1 = k1.wrapping_mul(C1);
        k1 = k1.rotate_left(15);
        k1 = k1.wrapping_mul(C2);
        h1 ^= k1;
    }
    h1 ^= len as u32;
    h1 ^= h1 >> 16;
    h1 = h1.wrapping_mul(0x85ebca6b);
    h1 ^= h1 >> 13;
    h1 = h1.wrapping_mul(0xc2b2ae35);
    h1 ^= h1 >> 16;
    h1 as i32
}

fn hash_bytes(data: &[u8]) -> i32 {
    murmur3_x86_32(data)
}
fn hash_long(v: i64) -> i32 {
    hash_bytes(&v.to_le_bytes())
}
fn bucket_n(hash: i32, n: u32) -> i32 {
    ((hash as u32) & 0x7fff_ffff) as i32 % (n as i32)
}

fn truncate_i64(v: i64, width: u32) -> i64 {
    let w = i64::from(width);
    v - (((v % w) + w) % w)
}

fn truncate_string(v: &str, width: u32) -> String {
    let w = width as usize;
    if v.chars().count() <= w {
        v.to_owned()
    } else {
        v.chars().take(w).collect()
    }
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m as u32, d as u32)
}

fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if m > 2 {
        (m - 3) as u64
    } else {
        (m + 9) as u64
    };
    let doy = (153 * mp + 2) / 5 + u64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    i64::from(era) * 146_097 + doe as i64 - 719_468
}

fn years_from_epoch_days(days: i64) -> i32 {
    let (y, _, _) = civil_from_days(days);
    y - 1970
}
fn months_from_epoch_days(days: i64) -> i32 {
    let (y, m, _) = civil_from_days(days);
    (y - 1970) * 12 + (m as i32 - 1)
}

fn source_type_name(ty: &Value) -> Option<&str> {
    match ty {
        Value::String(s) => Some(s.as_str()),
        Value::Object(map) => map.get("type").and_then(Value::as_str),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq)]
enum PartKey {
    Int(i32),
    Long(i64),
    Str(String),
}

impl PartKey {
    fn as_scalar(&self) -> ScalarValue {
        match self {
            Self::Int(v) => ScalarValue::Int32(Some(*v)),
            Self::Long(v) => ScalarValue::Int64(Some(*v)),
            Self::Str(s) => ScalarValue::Utf8(Some(s.clone())),
        }
    }

    fn display(&self) -> String {
        match self {
            Self::Int(v) => v.to_string(),
            Self::Long(v) => v.to_string(),
            Self::Str(s) => s.clone(),
        }
    }
}

fn parse_part_key(raw: &str, transform: &ParsedTransform) -> Option<PartKey> {
    if raw.is_empty() || raw == "null" {
        return None;
    }
    match transform {
        ParsedTransform::Identity => {
            if let Ok(v) = raw.parse::<i64>() {
                Some(PartKey::Long(v))
            } else {
                Some(PartKey::Str(raw.to_owned()))
            }
        }
        ParsedTransform::Bucket(_)
        | ParsedTransform::Year
        | ParsedTransform::Month
        | ParsedTransform::Day
        | ParsedTransform::Hour => raw.parse::<i32>().ok().map(PartKey::Int),
        ParsedTransform::Truncate(_) => {
            if let Ok(v) = raw.parse::<i64>() {
                Some(PartKey::Long(v))
            } else {
                Some(PartKey::Str(raw.to_owned()))
            }
        }
        ParsedTransform::Unsupported => None,
    }
}

fn transform_result_type(transform: &ParsedTransform, source_ty: &Value) -> Value {
    match transform {
        ParsedTransform::Identity | ParsedTransform::Truncate(_) => source_ty.clone(),
        ParsedTransform::Bucket(_)
        | ParsedTransform::Year
        | ParsedTransform::Month
        | ParsedTransform::Hour => Value::String("int".into()),
        ParsedTransform::Day => Value::String("int".into()),
        ParsedTransform::Unsupported => source_ty.clone(),
    }
}

fn transform_literal(
    transform: &ParsedTransform,
    literal: &ScalarValue,
    source_ty: Option<&Value>,
) -> Option<PartKey> {
    match transform {
        ParsedTransform::Identity => BoundLiteral::Scalar(literal.clone())
            .as_display_string()
            .map(|s| {
                if let Ok(v) = s.parse::<i64>() {
                    PartKey::Long(v)
                } else {
                    PartKey::Str(s)
                }
            }),
        ParsedTransform::Bucket(n) => {
            let hash = hash_scalar(literal, source_ty)?;
            Some(PartKey::Int(bucket_n(hash, *n)))
        }
        ParsedTransform::Truncate(w) => truncate_literal(literal, *w, source_ty),
        ParsedTransform::Year => temporal_component(literal, TemporalComp::Year).map(PartKey::Int),
        ParsedTransform::Month => {
            temporal_component(literal, TemporalComp::Month).map(PartKey::Int)
        }
        ParsedTransform::Day => temporal_component(literal, TemporalComp::Day).map(PartKey::Int),
        ParsedTransform::Hour => temporal_component(literal, TemporalComp::Hour).map(PartKey::Int),
        ParsedTransform::Unsupported => None,
    }
}

fn hash_scalar(literal: &ScalarValue, source_ty: Option<&Value>) -> Option<i32> {
    let type_name = source_ty.and_then(source_type_name);
    // uuid is hashed over its 16 big-endian bytes and decimal over the minimal
    // big-endian two's complement of its unscaled value. Neither encoding is
    // implemented here, and literals may arrive in another physical form
    // (uuid as Utf8, decimal as Int64), so bucket predicates on these source
    // columns cannot be evaluated safely: keep files and manifests.
    if matches!(type_name, Some("uuid") | Some("decimal")) {
        return None;
    }
    match literal {
        ScalarValue::Int32(Some(v)) => match type_name {
            // Reject int literals against string/binary sources (type mismatch → keep).
            Some("string") | Some("binary") | Some("date") | Some("timestamp")
            | Some("timestamptz") => None,
            _ => Some(hash_long(i64::from(*v))),
        },
        ScalarValue::Int64(Some(v)) => match type_name {
            Some("string") | Some("binary") | Some("date") | Some("timestamp")
            | Some("timestamptz") => None,
            _ => Some(hash_long(*v)),
        },
        ScalarValue::Date32(Some(v)) => match type_name {
            Some("string") | Some("binary") | Some("int") | Some("long") => None,
            _ => Some(hash_long(i64::from(*v))),
        },
        ScalarValue::TimestampMicrosecond(Some(v), _) => match type_name {
            Some("string") | Some("binary") | Some("int") | Some("long") | Some("date") => None,
            _ => Some(hash_long(*v)),
        },
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => match type_name {
            Some("int") | Some("long") | Some("date") | Some("timestamp") | Some("timestamptz")
            | Some("decimal") => None,
            _ => Some(hash_bytes(s.as_bytes())),
        },
        ScalarValue::Binary(Some(b)) => match type_name {
            Some("int") | Some("long") | Some("date") | Some("timestamp") | Some("timestamptz")
            | Some("string") | Some("decimal") => None,
            _ => Some(hash_bytes(b)),
        },
        _ => None,
    }
}

fn truncate_literal(
    literal: &ScalarValue,
    width: u32,
    source_ty: Option<&Value>,
) -> Option<PartKey> {
    let type_name = source_ty.and_then(source_type_name);
    match literal {
        ScalarValue::Int32(Some(v)) => match type_name {
            Some("string") | Some("binary") => None,
            _ => Some(PartKey::Long(truncate_i64(i64::from(*v), width))),
        },
        ScalarValue::Int64(Some(v)) => match type_name {
            Some("string") | Some("binary") => None,
            _ => Some(PartKey::Long(truncate_i64(*v, width))),
        },
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => match type_name {
            Some("int") | Some("long") | Some("decimal") => None,
            _ => Some(PartKey::Str(truncate_string(s, width))),
        },
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum TemporalComp {
    Year,
    Month,
    Day,
    Hour,
}

fn temporal_component(literal: &ScalarValue, comp: TemporalComp) -> Option<i32> {
    match literal {
        ScalarValue::Date32(Some(d)) => {
            let days = i64::from(*d);
            match comp {
                TemporalComp::Hour => None,
                TemporalComp::Year => Some(years_from_epoch_days(days)),
                TemporalComp::Month => Some(months_from_epoch_days(days)),
                TemporalComp::Day => Some(*d),
            }
        }
        ScalarValue::TimestampMicrosecond(Some(us), _) => match comp {
            TemporalComp::Year => Some(years_from_epoch_days(us.div_euclid(MICROS_PER_DAY))),
            TemporalComp::Month => Some(months_from_epoch_days(us.div_euclid(MICROS_PER_DAY))),
            TemporalComp::Day => Some(us.div_euclid(MICROS_PER_DAY) as i32),
            TemporalComp::Hour => Some(us.div_euclid(MICROS_PER_HOUR) as i32),
        },
        _ => None,
    }
}

fn temporal_source_range(
    transform: &ParsedTransform,
    part: i32,
    timestamp: bool,
) -> Option<(i64, i64)> {
    match transform {
        ParsedTransform::Year => {
            let y = 1970 + part;
            let lo_days = days_from_civil(y, 1, 1);
            let hi_days = days_from_civil(y + 1, 1, 1);
            if timestamp {
                Some((lo_days * MICROS_PER_DAY, hi_days * MICROS_PER_DAY))
            } else {
                Some((lo_days, hi_days))
            }
        }
        ParsedTransform::Month => {
            let y = 1970 + part.div_euclid(12);
            let m = (part.rem_euclid(12) as u32) + 1;
            let lo_days = days_from_civil(y, m, 1);
            let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
            let hi_days = days_from_civil(ny, nm, 1);
            if timestamp {
                Some((lo_days * MICROS_PER_DAY, hi_days * MICROS_PER_DAY))
            } else {
                Some((lo_days, hi_days))
            }
        }
        ParsedTransform::Day => {
            let lo = i64::from(part);
            let hi = lo + 1;
            if timestamp {
                Some((lo * MICROS_PER_DAY, hi * MICROS_PER_DAY))
            } else {
                Some((lo, hi))
            }
        }
        ParsedTransform::Hour => {
            if !timestamp {
                return None;
            }
            let lo = i64::from(part) * MICROS_PER_HOUR;
            Some((lo, lo + MICROS_PER_HOUR))
        }
        _ => None,
    }
}

fn source_is_timestamp(ty: Option<&Value>) -> bool {
    matches!(
        ty.and_then(source_type_name),
        Some("timestamp") | Some("timestamptz")
    )
}

fn literal_as_source_i64(literal: &ScalarValue, timestamp: bool) -> Option<i64> {
    match literal {
        ScalarValue::Date32(Some(d)) if !timestamp => Some(i64::from(*d)),
        ScalarValue::Date32(Some(d)) if timestamp => Some(i64::from(*d) * MICROS_PER_DAY),
        ScalarValue::TimestampMicrosecond(Some(us), _) if timestamp => Some(*us),
        ScalarValue::TimestampMicrosecond(Some(us), _) if !timestamp => {
            Some(us.div_euclid(MICROS_PER_DAY))
        }
        _ => None,
    }
}

fn half_open_contradicts(op: Operator, lit: i64, lo: i64, hi: i64) -> bool {
    if lo >= hi {
        return false;
    }
    let max = hi - 1;
    match op {
        Operator::Eq => lit < lo || lit >= hi,
        Operator::NotEq => false,
        Operator::Lt => lo >= lit,
        Operator::LtEq => lo > lit,
        Operator::Gt => max <= lit,
        Operator::GtEq => max < lit,
        _ => false,
    }
}

fn part_keys_equal(a: &PartKey, b: &PartKey) -> bool {
    match (a, b) {
        (PartKey::Int(x), PartKey::Int(y)) => x == y,
        (PartKey::Long(x), PartKey::Long(y)) => x == y,
        (PartKey::Str(x), PartKey::Str(y)) => x == y,
        (PartKey::Int(x), PartKey::Long(y)) | (PartKey::Long(y), PartKey::Int(x)) => {
            i64::from(*x) == *y
        }
        _ => a.display() == b.display(),
    }
}

/// True when the conjunct cannot possibly match this partition summary.
fn manifest_summary_contradicts(
    conjunct: &FilterConjunct,
    spec: &IcebergPartitionSpec,
    summaries: &[super::types::PartitionFieldSummary],
    field_types: &BTreeMap<i32, Value>,
    field_names: &BTreeMap<i32, String>,
) -> bool {
    let column = match conjunct {
        FilterConjunct::Compare { column, .. }
        | FilterConjunct::InList { column, .. }
        | FilterConjunct::IsNull { column, .. }
        | FilterConjunct::Between { column, .. } => column.as_str(),
        FilterConjunct::Unknown => return false,
    };
    let Some(field) = partition_field_for_column(spec, column, field_names) else {
        return false;
    };
    let transform = parse_transform(&field.transform);
    if matches!(transform, ParsedTransform::Unsupported) {
        return false;
    }
    let idx = spec
        .fields
        .iter()
        .position(|f| f.field_id == field.field_id);
    let Some(idx) = idx else {
        return false;
    };
    let Some(summary) = summaries.get(idx) else {
        return false;
    };
    let source_type = field_types.get(&field.source_id);
    let result_ty = source_type
        .map(|ty| transform_result_type(&transform, ty))
        .unwrap_or_else(|| Value::String("int".into()));

    match conjunct {
        FilterConjunct::IsNull { is_null: true, .. } => !summary.contains_null,
        FilterConjunct::IsNull { is_null: false, .. } => {
            summary.lower_bound.is_none()
                && summary.upper_bound.is_none()
                && summary.contains_null
                && summary.contains_nan != Some(true)
        }
        FilterConjunct::Compare { op, literal, .. } => {
            if summary.contains_nan == Some(true) {
                return false;
            }
            match &transform {
                ParsedTransform::Identity => {
                    let lower = summary
                        .lower_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    let upper = summary
                        .upper_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    range_contradicts(
                        *op,
                        literal,
                        lower.as_ref(),
                        upper.as_ref(),
                        summary.contains_null,
                    )
                }
                ParsedTransform::Bucket(_) => {
                    // Range predicates on bucket always keep.
                    if !matches!(*op, Operator::Eq | Operator::NotEq) {
                        return false;
                    }
                    if matches!(*op, Operator::NotEq) {
                        return false;
                    }
                    let Some(key) = transform_literal(&transform, literal, source_type) else {
                        return false;
                    };
                    let lower = summary
                        .lower_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    let upper = summary
                        .upper_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    range_contradicts(
                        Operator::Eq,
                        &key.as_scalar(),
                        lower.as_ref(),
                        upper.as_ref(),
                        false,
                    )
                }
                ParsedTransform::Truncate(_) => {
                    // Only = / IN for truncate (IN handled below). Ranges keep.
                    if !matches!(*op, Operator::Eq) {
                        return false;
                    }
                    let Some(key) = transform_literal(&transform, literal, source_type) else {
                        return false;
                    };
                    let lower = summary
                        .lower_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    let upper = summary
                        .upper_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    range_contradicts(
                        Operator::Eq,
                        &key.as_scalar(),
                        lower.as_ref(),
                        upper.as_ref(),
                        false,
                    )
                }
                ParsedTransform::Year
                | ParsedTransform::Month
                | ParsedTransform::Day
                | ParsedTransform::Hour => temporal_summary_contradicts(
                    &transform,
                    *op,
                    literal,
                    summary,
                    source_type,
                    &result_ty,
                ),
                ParsedTransform::Unsupported => false,
            }
        }
        FilterConjunct::Between {
            low, high, negated, ..
        } => {
            if *negated || summary.contains_nan == Some(true) {
                return false;
            }
            match &transform {
                ParsedTransform::Identity => {
                    let lower = summary
                        .lower_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    let upper = summary
                        .upper_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    range_contradicts(
                        Operator::GtEq,
                        low,
                        lower.as_ref(),
                        upper.as_ref(),
                        summary.contains_null,
                    ) || range_contradicts(
                        Operator::LtEq,
                        high,
                        lower.as_ref(),
                        upper.as_ref(),
                        summary.contains_null,
                    )
                }
                ParsedTransform::Year
                | ParsedTransform::Month
                | ParsedTransform::Day
                | ParsedTransform::Hour => {
                    temporal_summary_contradicts(
                        &transform,
                        Operator::GtEq,
                        low,
                        summary,
                        source_type,
                        &result_ty,
                    ) || temporal_summary_contradicts(
                        &transform,
                        Operator::LtEq,
                        high,
                        summary,
                        source_type,
                        &result_ty,
                    )
                }
                // bucket / truncate: range-like Between keeps
                _ => false,
            }
        }
        FilterConjunct::InList {
            literals, negated, ..
        } => {
            if *negated || summary.contains_nan == Some(true) || literals.is_empty() {
                return false;
            }
            match &transform {
                ParsedTransform::Identity => {
                    let lower = summary
                        .lower_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    let upper = summary
                        .upper_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    literals.iter().all(|lit| {
                        range_contradicts(Operator::Eq, lit, lower.as_ref(), upper.as_ref(), false)
                    })
                }
                ParsedTransform::Bucket(_) | ParsedTransform::Truncate(_) => {
                    let lower = summary
                        .lower_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    let upper = summary
                        .upper_bound
                        .as_deref()
                        .and_then(|b| decode_bound(b, &result_ty));
                    literals.iter().all(|lit| {
                        let Some(key) = transform_literal(&transform, lit, source_type) else {
                            return false; // undecodable lit → do not claim all outside
                        };
                        range_contradicts(
                            Operator::Eq,
                            &key.as_scalar(),
                            lower.as_ref(),
                            upper.as_ref(),
                            false,
                        )
                    })
                }
                ParsedTransform::Year
                | ParsedTransform::Month
                | ParsedTransform::Day
                | ParsedTransform::Hour => literals.iter().all(|lit| {
                    temporal_summary_contradicts(
                        &transform,
                        Operator::Eq,
                        lit,
                        summary,
                        source_type,
                        &result_ty,
                    )
                }),
                ParsedTransform::Unsupported => false,
            }
        }
        FilterConjunct::Unknown => false,
    }
}

fn temporal_summary_contradicts(
    transform: &ParsedTransform,
    op: Operator,
    literal: &ScalarValue,
    summary: &super::types::PartitionFieldSummary,
    source_type: Option<&Value>,
    result_ty: &Value,
) -> bool {
    let timestamp = source_is_timestamp(source_type);
    let Some(lit_src) = literal_as_source_i64(literal, timestamp) else {
        return false;
    };
    let lower = summary
        .lower_bound
        .as_deref()
        .and_then(|b| decode_bound(b, result_ty))
        .and_then(|s| match s {
            ScalarValue::Int32(Some(v)) => Some(v),
            ScalarValue::Int64(Some(v)) => i32::try_from(v).ok(),
            ScalarValue::Date32(Some(v)) => Some(v),
            _ => None,
        });
    let upper = summary
        .upper_bound
        .as_deref()
        .and_then(|b| decode_bound(b, result_ty))
        .and_then(|s| match s {
            ScalarValue::Int32(Some(v)) => Some(v),
            ScalarValue::Int64(Some(v)) => i32::try_from(v).ok(),
            ScalarValue::Date32(Some(v)) => Some(v),
            _ => None,
        });
    // Expand [lower_part, upper_part] to source-space union of covers.
    let (Some(lp), Some(up)) = (lower, upper) else {
        return false;
    };
    if lp > up {
        return false;
    }
    let Some((src_lo, _)) = temporal_source_range(transform, lp, timestamp) else {
        return false;
    };
    let Some((_, src_hi)) = temporal_source_range(transform, up, timestamp) else {
        return false;
    };
    half_open_contradicts(op, lit_src, src_lo, src_hi)
}

fn partition_value_contradicts(
    conjunct: &FilterConjunct,
    partition: &BTreeMap<String, String>,
    spec: Option<&IcebergPartitionSpec>,
    field_types: &BTreeMap<i32, Value>,
    field_names: &BTreeMap<i32, String>,
) -> bool {
    let Some(spec) = spec else {
        return false;
    };
    let column = match conjunct {
        FilterConjunct::Compare { column, .. }
        | FilterConjunct::InList { column, .. }
        | FilterConjunct::IsNull { column, .. }
        | FilterConjunct::Between { column, .. } => column.as_str(),
        FilterConjunct::Unknown => return false,
    };
    let Some(field) = partition_field_for_column(spec, column, field_names) else {
        return false;
    };
    let transform = parse_transform(&field.transform);
    if matches!(transform, ParsedTransform::Unsupported) {
        return false;
    }
    let Some(raw) = partition.get(&field.name) else {
        return false;
    };
    if raw.starts_with(RAW_PARTITION_PREFIX) {
        // #284: undecoded binary partition value; unknown, never prune.
        return false;
    }
    let source_type = field_types.get(&field.source_id);

    match conjunct {
        FilterConjunct::IsNull { is_null: true, .. } => !raw.is_empty() && raw != "null",
        FilterConjunct::IsNull { is_null: false, .. } => raw.is_empty() || raw == "null",
        FilterConjunct::Compare { op, literal, .. } => match &transform {
            ParsedTransform::Identity => {
                if let Some((precision, scale)) = source_type.and_then(decimal_type_params) {
                    decimal_identity_compare(raw, *op, literal, precision, scale)
                } else {
                    identity_partition_compare(raw, *op, literal)
                }
            }
            ParsedTransform::Bucket(_) => {
                if !matches!(*op, Operator::Eq) {
                    return false; // ranges / != keep
                }
                let Some(part) = parse_part_key(raw, &transform) else {
                    return false;
                };
                let Some(key) = transform_literal(&transform, literal, source_type) else {
                    return false;
                };
                !part_keys_equal(&part, &key)
            }
            ParsedTransform::Truncate(_) => {
                if !matches!(*op, Operator::Eq) {
                    return false;
                }
                let Some(part) = parse_part_key(raw, &transform) else {
                    return false;
                };
                let Some(key) = transform_literal(&transform, literal, source_type) else {
                    return false;
                };
                !part_keys_equal(&part, &key)
            }
            ParsedTransform::Year
            | ParsedTransform::Month
            | ParsedTransform::Day
            | ParsedTransform::Hour => {
                let Some(PartKey::Int(part)) = parse_part_key(raw, &transform) else {
                    return false;
                };
                let timestamp = source_is_timestamp(source_type);
                let Some(lit_src) = literal_as_source_i64(literal, timestamp) else {
                    return false;
                };
                let Some((lo, hi)) = temporal_source_range(&transform, part, timestamp) else {
                    return false;
                };
                half_open_contradicts(*op, lit_src, lo, hi)
            }
            ParsedTransform::Unsupported => false,
        },
        FilterConjunct::InList {
            literals, negated, ..
        } => {
            if *negated {
                return false;
            }
            match &transform {
                ParsedTransform::Identity => {
                    if let Some((precision, scale)) = source_type.and_then(decimal_type_params) {
                        return literals.iter().all(|lit| {
                            decimal_identity_compare(raw, Operator::Eq, lit, precision, scale)
                        });
                    }
                    let set: Vec<String> = literals
                        .iter()
                        .filter_map(|l| BoundLiteral::Scalar(l.clone()).as_display_string())
                        .collect();
                    !set.iter().any(|s| s == raw)
                }
                ParsedTransform::Bucket(_) | ParsedTransform::Truncate(_) => {
                    let Some(part) = parse_part_key(raw, &transform) else {
                        return false;
                    };
                    // Keep if any literal fails to transform (uncertain).
                    let mut keys = Vec::new();
                    for lit in literals {
                        match transform_literal(&transform, lit, source_type) {
                            Some(k) => keys.push(k),
                            None => return false,
                        }
                    }
                    !keys.iter().any(|k| part_keys_equal(&part, k))
                }
                ParsedTransform::Year
                | ParsedTransform::Month
                | ParsedTransform::Day
                | ParsedTransform::Hour => {
                    let Some(PartKey::Int(part)) = parse_part_key(raw, &transform) else {
                        return false;
                    };
                    let timestamp = source_is_timestamp(source_type);
                    let Some((lo, hi)) = temporal_source_range(&transform, part, timestamp) else {
                        return false;
                    };
                    literals
                        .iter()
                        .all(|lit| match literal_as_source_i64(lit, timestamp) {
                            Some(v) => half_open_contradicts(Operator::Eq, v, lo, hi),
                            None => false,
                        })
                }
                ParsedTransform::Unsupported => false,
            }
        }
        FilterConjunct::Between {
            low, high, negated, ..
        } => {
            if *negated {
                return false;
            }
            match &transform {
                ParsedTransform::Identity => {
                    if let Some((precision, scale)) = source_type.and_then(decimal_type_params) {
                        return decimal_identity_compare(raw, Operator::Lt, low, precision, scale)
                            || decimal_identity_compare(raw, Operator::Gt, high, precision, scale);
                    }
                    let Some(lo) = BoundLiteral::Scalar(low.clone()).as_display_string() else {
                        return false;
                    };
                    let Some(hi) = BoundLiteral::Scalar(high.clone()).as_display_string() else {
                        return false;
                    };
                    let below = compare_partition_strings(raw, &lo)
                        .map(|o| matches!(o, std::cmp::Ordering::Less))
                        .unwrap_or(false);
                    let above = compare_partition_strings(raw, &hi)
                        .map(|o| matches!(o, std::cmp::Ordering::Greater))
                        .unwrap_or(false);
                    below || above
                }
                ParsedTransform::Year
                | ParsedTransform::Month
                | ParsedTransform::Day
                | ParsedTransform::Hour => {
                    let Some(PartKey::Int(part)) = parse_part_key(raw, &transform) else {
                        return false;
                    };
                    let timestamp = source_is_timestamp(source_type);
                    let Some((lo, hi)) = temporal_source_range(&transform, part, timestamp) else {
                        return false;
                    };
                    let Some(low_v) = literal_as_source_i64(low, timestamp) else {
                        return false;
                    };
                    let Some(high_v) = literal_as_source_i64(high, timestamp) else {
                        return false;
                    };
                    // Empty intersection of [lo,hi) with [low_v, high_v].
                    hi <= low_v || lo > high_v
                }
                _ => false,
            }
        }
        FilterConjunct::Unknown => false,
    }
}

// ---------------------------------------------------------------------------
// #284: decimal partition values
// ---------------------------------------------------------------------------

/// A decimal number as an unscaled integer with its scale.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DecimalNum {
    unscaled: i128,
    scale: u32,
}

/// Decode Iceberg decimal bytes: big-endian two's complement, minimal length.
pub(crate) fn decode_decimal_be(bytes: &[u8]) -> Option<i128> {
    big_endian_i128(bytes)
}

/// Format an unscaled decimal as plain decimal text with exactly the given
/// number of fractional digits, e.g. 1234 at scale 2 -> "12.34".
pub(crate) fn format_decimal_unscaled(unscaled: i128, scale: u32) -> String {
    let negative = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let scale = scale as usize;
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    if scale == 0 {
        out.push_str(&digits);
        return out;
    }
    if digits.len() <= scale {
        out.push('0');
        out.push('.');
        for _ in 0..(scale - digits.len()) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        let split = digits.len() - scale;
        out.push_str(&digits[..split]);
        out.push('.');
        out.push_str(&digits[split..]);
    }
    out
}

/// Decode decimal partition bytes and render them as decimal text.
pub(crate) fn format_decimal_partition_bytes(bytes: &[u8], scale: u32) -> Option<String> {
    let unscaled = decode_decimal_be(bytes)?;
    Some(format_decimal_unscaled(unscaled, scale))
}

fn hex_decode(hex: &str) -> Option<Vec<u8>> {
    if hex.is_empty() || !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

/// Display form used before #284 for bytes / fixed partition values.
fn legacy_bytes_display(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) if text.chars().all(|c| !c.is_control()) => text.to_owned(),
        _ => {
            let mut out = String::with_capacity(bytes.len() * 2);
            for byte in bytes {
                out.push_str(&format!("{byte:02x}"));
            }
            out
        }
    }
}

/// Parse plain decimal text ("-12.34", "50", "+0.5") into an unscaled value.
fn parse_decimal_text(text: &str) -> Option<DecimalNum> {
    let text = text.strip_prefix('+').unwrap_or(text);
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return None;
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scale = u32::try_from(frac_part.len()).ok()?;
    if scale > 38 {
        return None;
    }
    let digits = format!("{int_part}{frac_part}");
    let magnitude: i128 = digits.parse().ok()?;
    let unscaled = if negative { -magnitude } else { magnitude };
    Some(DecimalNum { unscaled, scale })
}

fn decimal_digit_count(unscaled: i128) -> u32 {
    unscaled.unsigned_abs().to_string().len() as u32
}

/// Compare two decimals numerically, aligning scales. None on overflow.
fn cmp_decimal_nums(a: DecimalNum, b: DecimalNum) -> Option<std::cmp::Ordering> {
    let scale = a.scale.max(b.scale);
    let rescale = |d: DecimalNum| -> Option<i128> {
        let diff = scale - d.scale;
        let factor = 10i128.checked_pow(diff)?;
        d.unscaled.checked_mul(factor)
    };
    Some(rescale(a)?.cmp(&rescale(b)?))
}

/// Decimal type (precision, scale) from an Iceberg schema type, accepting both
/// the object form and the string form "decimal(P, S)".
fn decimal_type_params(ty: &Value) -> Option<(u32, u32)> {
    match ty {
        Value::Object(map) => {
            if map.get("type").and_then(Value::as_str) != Some("decimal") {
                return None;
            }
            let precision = map.get("precision").and_then(Value::as_u64)? as u32;
            let scale = map.get("scale").and_then(Value::as_u64)? as u32;
            Some((precision, scale))
        }
        Value::String(name) => {
            let inner = name.strip_prefix("decimal(")?.strip_suffix(')')?;
            let (p, s) = inner.split_once(',')?;
            let p = p.trim_matches(' ').parse::<u32>().ok()?;
            let s = s.trim_matches(' ').parse::<u32>().ok()?;
            Some((p, s))
        }
        _ => None,
    }
}

/// Numeric value of a filter literal, when it is a decimal or an integer.
fn literal_decimal(literal: &ScalarValue) -> Option<DecimalNum> {
    match literal {
        ScalarValue::Decimal128(Some(v), _, scale) => {
            let scale = u32::try_from(*scale).ok()?;
            Some(DecimalNum {
                unscaled: *v,
                scale,
            })
        }
        ScalarValue::Decimal64(Some(v), _, scale) => {
            let scale = u32::try_from(*scale).ok()?;
            Some(DecimalNum {
                unscaled: i128::from(*v),
                scale,
            })
        }
        ScalarValue::Int8(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::Int16(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::Int32(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::Int64(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::UInt8(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::UInt16(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::UInt32(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        ScalarValue::UInt64(Some(v)) => Some(DecimalNum {
            unscaled: i128::from(*v),
            scale: 0,
        }),
        _ => None,
    }
}

/// Decode a stored identity decimal partition value. Returns None when the
/// value cannot be decoded or does not fit the source precision / scale; the
/// caller must then keep the file.
fn decimal_partition_num(raw: &str, precision: u32, scale: u32) -> Option<DecimalNum> {
    if raw.starts_with(RAW_PARTITION_PREFIX) {
        return None;
    }
    let num = parse_decimal_text(raw)?;
    // The stored text is rendered with the source scale; anything else is suspect.
    if num.scale != scale {
        return None;
    }
    if decimal_digit_count(num.unscaled) > precision {
        return None;
    }
    Some(num)
}

/// Whether "partition <op> literal" cannot hold for an identity decimal
/// partition. Returns false (keep) whenever either side cannot be interpreted.
fn decimal_identity_compare(
    raw: &str,
    op: Operator,
    literal: &ScalarValue,
    precision: u32,
    scale: u32,
) -> bool {
    let Some(part) = decimal_partition_num(raw, precision, scale) else {
        return false;
    };
    let Some(lit) = literal_decimal(literal) else {
        return false;
    };
    let Some(ord) = cmp_decimal_nums(part, lit) else {
        return false;
    };
    use std::cmp::Ordering::{Equal, Greater, Less};
    match op {
        Operator::Eq => ord != Equal,
        Operator::NotEq => ord == Equal,
        Operator::Lt => ord != Less,
        Operator::LtEq => ord == Greater,
        Operator::Gt => ord != Greater,
        Operator::GtEq => ord == Less,
        _ => false,
    }
}

fn source_decimal_params(
    field: &super::meta::IcebergPartitionField,
    field_types: &BTreeMap<i32, Value>,
) -> Option<(u32, u32)> {
    if !matches!(parse_transform(&field.transform), ParsedTransform::Identity) {
        return None;
    }
    decimal_type_params(field_types.get(&field.source_id)?)
}

/// Replace raw binary partition markers with display text, rendering decimal
/// identity partition values as decimal text (#284).
///
/// Values without the marker (string, numeric, boolean partitions, JSON
/// manifests, in-memory test entries) are left unchanged.
pub fn normalize_partition_values(
    metadata: &IcebergTableMetadata,
    spec_id: i32,
    files: &mut [DataFileEntry],
) {
    if !files.iter().any(|f| {
        f.partition
            .values()
            .any(|v| v.starts_with(RAW_PARTITION_PREFIX))
    }) {
        return;
    }
    let spec = metadata.partition_specs.get(&spec_id);
    let field_types = metadata.field_types_by_id().unwrap_or_default();
    for file in files {
        for (name, value) in file.partition.iter_mut() {
            let Some(hex) = value.strip_prefix(RAW_PARTITION_PREFIX) else {
                continue;
            };
            let Some(bytes) = hex_decode(hex) else {
                // Malformed marker: the value is unknown. Keep the marker so
                // pruning never treats it as NULL or as a comparable value.
                continue;
            };
            let decimal = spec.and_then(|spec| {
                let field = spec.fields.iter().find(|f| &f.name == name)?;
                source_decimal_params(field, &field_types)
            });
            *value = match decimal {
                Some((_, scale)) => match format_decimal_partition_bytes(&bytes, scale) {
                    Some(text) => text,
                    // Undecodable decimal bytes: keep the marker (unknown).
                    None => continue,
                },
                None => legacy_bytes_display(&bytes),
            };
        }
    }
}

fn identity_partition_compare(raw: &str, op: Operator, literal: &ScalarValue) -> bool {
    let Some(lit_s) = BoundLiteral::Scalar(literal.clone()).as_display_string() else {
        return false;
    };
    match op {
        Operator::Eq => raw != lit_s,
        Operator::NotEq => raw == lit_s,
        Operator::Lt => compare_partition_strings(raw, &lit_s)
            .map(|o| !matches!(o, std::cmp::Ordering::Less))
            .unwrap_or(false),
        Operator::LtEq => compare_partition_strings(raw, &lit_s)
            .map(|o| matches!(o, std::cmp::Ordering::Greater))
            .unwrap_or(false),
        Operator::Gt => compare_partition_strings(raw, &lit_s)
            .map(|o| !matches!(o, std::cmp::Ordering::Greater))
            .unwrap_or(false),
        Operator::GtEq => compare_partition_strings(raw, &lit_s)
            .map(|o| matches!(o, std::cmp::Ordering::Less))
            .unwrap_or(false),
        _ => false,
    }
}

fn cmp_scalars(a: &ScalarValue, b: &ScalarValue) -> Option<std::cmp::Ordering> {
    // Reject NaN.
    if matches!(a, ScalarValue::Float32(Some(v)) if v.is_nan())
        || matches!(a, ScalarValue::Float64(Some(v)) if v.is_nan())
        || matches!(b, ScalarValue::Float32(Some(v)) if v.is_nan())
        || matches!(b, ScalarValue::Float64(Some(v)) if v.is_nan())
    {
        return None;
    }
    a.partial_cmp(b)
}

/// Return true when `col op lit` cannot hold for any value in [lower, upper].
fn range_contradicts(
    op: Operator,
    lit: &ScalarValue,
    lower: Option<&ScalarValue>,
    upper: Option<&ScalarValue>,
    contains_null: bool,
) -> bool {
    // Nulls: comparison predicates do not match NULL rows, but IS NULL is handled
    // separately. For comparisons we can still prune on bounds when no nulls needed.
    let _ = contains_null;
    match op {
        Operator::Eq => {
            if let Some(lo) = lower {
                if let Some(ord) = cmp_scalars(lit, lo) {
                    if ord == std::cmp::Ordering::Less {
                        return true;
                    }
                } else {
                    return false;
                }
            }
            if let Some(hi) = upper {
                if let Some(ord) = cmp_scalars(lit, hi) {
                    if ord == std::cmp::Ordering::Greater {
                        return true;
                    }
                } else {
                    return false;
                }
            }
            false
        }
        Operator::NotEq => {
            // Only when lower == upper == lit and no nulls.
            if contains_null {
                return false;
            }
            match (lower, upper) {
                (Some(lo), Some(hi)) => {
                    cmp_scalars(lo, hi) == Some(std::cmp::Ordering::Equal)
                        && cmp_scalars(lo, lit) == Some(std::cmp::Ordering::Equal)
                }
                _ => false,
            }
        }
        Operator::Lt => match lower {
            Some(lo) => matches!(
                cmp_scalars(lo, lit),
                Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
            ),
            None => false,
        },
        Operator::LtEq => match lower {
            Some(lo) => cmp_scalars(lo, lit) == Some(std::cmp::Ordering::Greater),
            None => false,
        },
        Operator::Gt => match upper {
            Some(hi) => matches!(
                cmp_scalars(hi, lit),
                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
            ),
            None => false,
        },
        Operator::GtEq => match upper {
            Some(hi) => cmp_scalars(hi, lit) == Some(std::cmp::Ordering::Less),
            None => false,
        },
        _ => false,
    }
}
fn compare_partition_strings(a: &str, b: &str) -> Option<std::cmp::Ordering> {
    if let (Ok(ai), Ok(bi)) = (a.parse::<i64>(), b.parse::<i64>()) {
        return Some(ai.cmp(&bi));
    }
    if let (Ok(af), Ok(bf)) = (a.parse::<f64>(), b.parse::<f64>()) {
        if af.is_nan() || bf.is_nan() {
            return None;
        }
        return af.partial_cmp(&bf);
    }
    Some(a.cmp(b))
}

fn file_stats_contradicts(
    conjunct: &FilterConjunct,
    file: &DataFileEntry,
    field_types: &BTreeMap<i32, Value>,
    field_names: &BTreeMap<i32, String>,
) -> bool {
    let column = match conjunct {
        FilterConjunct::Compare { column, .. }
        | FilterConjunct::InList { column, .. }
        | FilterConjunct::IsNull { column, .. }
        | FilterConjunct::Between { column, .. } => column.as_str(),
        FilterConjunct::Unknown => return false,
    };
    let Some((&field_id, _)) = field_names.iter().find(|(_, name)| name.as_str() == column) else {
        return false;
    };
    let ty = field_types.get(&field_id);
    match conjunct {
        FilterConjunct::IsNull { is_null: true, .. } => {
            file.null_value_counts.get(&field_id) == Some(&0)
        }
        FilterConjunct::IsNull { is_null: false, .. } => {
            match (
                file.value_counts.get(&field_id),
                file.null_value_counts.get(&field_id),
            ) {
                (Some(&vc), Some(&nc)) => vc == nc,
                _ => false,
            }
        }
        FilterConjunct::Compare { op, literal, .. } => {
            let Some(ty) = ty else {
                return false;
            };
            let lower = file
                .lower_bounds
                .get(&field_id)
                .and_then(|b| decode_bound(b, ty));
            let upper = file
                .upper_bounds
                .get(&field_id)
                .and_then(|b| decode_bound(b, ty));
            // Missing null counts are unknown: treat as "may contain nulls".
            let nulls = file.null_value_counts.get(&field_id).is_none_or(|&n| n > 0);
            range_contradicts(*op, literal, lower.as_ref(), upper.as_ref(), nulls)
        }
        FilterConjunct::Between {
            low, high, negated, ..
        } => {
            if *negated {
                return false;
            }
            let Some(ty) = ty else {
                return false;
            };
            let lower = file
                .lower_bounds
                .get(&field_id)
                .and_then(|b| decode_bound(b, ty));
            let upper = file
                .upper_bounds
                .get(&field_id)
                .and_then(|b| decode_bound(b, ty));
            range_contradicts(Operator::GtEq, low, lower.as_ref(), upper.as_ref(), false)
                || range_contradicts(Operator::LtEq, high, lower.as_ref(), upper.as_ref(), false)
        }
        FilterConjunct::InList {
            literals, negated, ..
        } => {
            if *negated || literals.is_empty() {
                return false;
            }
            let Some(ty) = ty else {
                return false;
            };
            let lower = file
                .lower_bounds
                .get(&field_id)
                .and_then(|b| decode_bound(b, ty));
            let upper = file
                .upper_bounds
                .get(&field_id)
                .and_then(|b| decode_bound(b, ty));
            literals.iter().all(|lit| {
                range_contradicts(Operator::Eq, lit, lower.as_ref(), upper.as_ref(), false)
            })
        }
        FilterConjunct::Unknown => false,
    }
}

/// Result of pruning manifests and data files.
#[derive(Clone, Debug)]
pub struct PrunedFiles {
    /// Surviving data files.
    pub data_files: Vec<DataFileEntry>,
    /// Delete files retained for read-time merge (never partition-pruned).
    pub delete_files: Vec<DataFileEntry>,
    /// Diagnostic counters.
    pub metrics: PruneMetrics,
}

/// Two-level pruning: Manifest List summaries then DataFile partition/stats.
pub fn prune_files(
    metadata: &IcebergTableMetadata,
    manifests: &[ManifestFileEntry],
    files_by_manifest: &BTreeMap<String, Vec<DataFileEntry>>,
    filters: &[Expr],
) -> Result<PrunedFiles> {
    let conjuncts = extract_conjuncts(filters);
    let field_types = metadata.field_types_by_id()?;
    let field_names = metadata.field_names_by_id()?;
    let mut metrics = PruneMetrics::default();
    let mut data_files = Vec::new();
    let mut delete_files = Vec::new();

    metrics.manifests_total = manifests.len();
    for manifest in manifests {
        let is_delete_manifest = manifest.content == ManifestContent::Deletes;
        // M9-5A: interpret each manifest with its own partition spec only. A
        // manifest list entry without partition-spec-id parses as 0, which is
        // the format default and is used when spec 0 exists. When the spec id is
        // absent from partition-specs, the spec is missing: summaries and
        // partition values are not used for pruning (no fallback to the default
        // spec, whose field order may differ). File-level column stats still apply.
        let spec = metadata.partition_specs.get(&manifest.partition_spec_id);
        // Delete manifests must not be partition-pruned: that would drop deletes
        // and produce wrong (under-deleted) scan results.
        let prune_manifest = if is_delete_manifest {
            false
        } else if let Some(spec) = spec {
            !conjuncts.is_empty()
                && conjuncts.iter().any(|c| {
                    manifest_summary_contradicts(
                        c,
                        spec,
                        &manifest.partitions,
                        &field_types,
                        &field_names,
                    )
                })
        } else {
            false
        };
        if prune_manifest {
            metrics.manifests_pruned += 1;
            continue;
        }
        let Some(files) = files_by_manifest.get(&manifest.manifest_path) else {
            continue;
        };
        for file in files {
            match file.content {
                super::types::DataFileContent::Data => {
                    metrics.files_total += 1;
                    let prune_file = !conjuncts.is_empty()
                        && conjuncts.iter().any(|c| {
                            // Prefer exact partition-value pruning for identity cols.
                            let by_part = partition_value_contradicts(
                                c,
                                &file.partition,
                                spec,
                                &field_types,
                                &field_names,
                            );
                            let by_stats =
                                file_stats_contradicts(c, file, &field_types, &field_names);
                            by_part || by_stats
                        });
                    if prune_file {
                        metrics.files_pruned += 1;
                    } else {
                        data_files.push(file.clone());
                    }
                }
                // Keep all delete files for read-time merge (M9-3A).
                super::types::DataFileContent::PositionDeletes
                | super::types::DataFileContent::EqualityDeletes => {
                    delete_files.push(file.clone());
                }
            }
        }
    }
    Ok(PrunedFiles {
        data_files,
        delete_files,
        metrics,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decodes_int_long_string_and_rejects_nan_float() {
        assert_eq!(
            decode_bound(&1i32.to_le_bytes(), &json!("int")),
            Some(ScalarValue::Int32(Some(1)))
        );
        assert_eq!(
            decode_bound(&7i64.to_le_bytes(), &json!("long")),
            Some(ScalarValue::Int64(Some(7)))
        );
        assert_eq!(
            decode_bound(b"east", &json!("string")),
            Some(ScalarValue::Utf8(Some("east".into())))
        );
        let nan = f64::NAN.to_le_bytes();
        assert_eq!(decode_bound(&nan, &json!("double")), None);
    }

    #[test]
    fn range_eq_outside_bounds_contradicts() {
        let lo = ScalarValue::Int64(Some(10));
        let hi = ScalarValue::Int64(Some(20));
        let lit = ScalarValue::Int64(Some(5));
        assert!(range_contradicts(
            Operator::Eq,
            &lit,
            Some(&lo),
            Some(&hi),
            false
        ));
        let lit2 = ScalarValue::Int64(Some(15));
        assert!(!range_contradicts(
            Operator::Eq,
            &lit2,
            Some(&lo),
            Some(&hi),
            false
        ));
    }

    #[test]
    fn murmur3_matches_iceberg_appendix_b_vectors() {
        assert_eq!(murmur3_x86_32(b"iceberg"), 1_210_000_089);
        assert_eq!(hash_long(34), 2_017_239_379);
        assert_eq!(bucket_n(hash_bytes(b"east"), 4), 1);
        assert_eq!(truncate_i64(1, 10), 0);
        assert_eq!(truncate_i64(-1, 10), -10);
        assert_eq!(truncate_string("iceberg", 3), "ice");
        assert_eq!(years_from_epoch_days(18_276), 50); // 2020-01-15
        assert_eq!(months_from_epoch_days(18_779), 617); // 2021-06-01
        assert_eq!(
            parse_transform("truncate[abc]"),
            ParsedTransform::Unsupported
        );
        assert_eq!(parse_transform("bucket[0]"), ParsedTransform::Unsupported);
    }

    #[test]
    fn fix_284_decodes_twos_complement_decimal_bytes() {
        // 正数，最小长度编码：1234 = 0x04D2
        assert_eq!(decode_decimal_be(&[0x04, 0xd2]), Some(1234));
        // 负数：-1234 = 0xFB2E
        assert_eq!(decode_decimal_be(&[0xfb, 0x2e]), Some(-1234));
        // 单字节最小长度
        assert_eq!(decode_decimal_be(&[0x7f]), Some(127));
        assert_eq!(decode_decimal_be(&[0x80]), Some(-128));
        assert_eq!(decode_decimal_be(&[0x00]), Some(0));
        assert_eq!(decode_decimal_be(&[0xff]), Some(-1));
        // 符号扩展：0x00 前缀保持正数，0xFF 前缀保持负数
        assert_eq!(decode_decimal_be(&[0x00, 0x80]), Some(128));
        assert_eq!(decode_decimal_be(&[0xff, 0x7f]), Some(-129));
        assert_eq!(decode_decimal_be(&[0xff, 0xff, 0xfb, 0x2e]), Some(-1234));
        // 16 字节
        let mut max = [0xffu8; 16];
        max[0] = 0x7f;
        assert_eq!(decode_decimal_be(&max), Some(i128::MAX));
        let mut min = [0x00u8; 16];
        min[0] = 0x80;
        assert_eq!(decode_decimal_be(&min), Some(i128::MIN));
        let mut neg = [0xffu8; 16];
        neg[14] = 0xfb;
        neg[15] = 0x2e;
        assert_eq!(decode_decimal_be(&neg), Some(-1234));
        // 非法长度
        assert_eq!(decode_decimal_be(&[]), None);
        assert_eq!(decode_decimal_be(&[0u8; 17]), None);
    }

    #[test]
    fn fix_284_formats_decimal_partition_text() {
        assert_eq!(
            format_decimal_partition_bytes(&[0x04, 0xd2], 2).as_deref(),
            Some("12.34")
        );
        assert_eq!(
            format_decimal_partition_bytes(&[0xfb, 0x2e], 2).as_deref(),
            Some("-12.34")
        );
        assert_eq!(
            format_decimal_partition_bytes(&[0x00], 2).as_deref(),
            Some("0.00")
        );
        assert_eq!(
            format_decimal_partition_bytes(&[0x05], 2).as_deref(),
            Some("0.05")
        );
        assert_eq!(
            format_decimal_partition_bytes(&[0xfb], 2).as_deref(),
            Some("-0.05")
        );
        assert_eq!(
            format_decimal_partition_bytes(&[0x7b], 0).as_deref(),
            Some("123")
        );
    }

    #[test]
    fn fix_284_decimal_identity_compare_is_numeric_and_conservative() {
        let lit = |s: &str, scale: i8| {
            ScalarValue::Decimal128(Some(s.parse::<i128>().unwrap()), 10, scale)
        };
        // 分区值 12.34
        assert!(!decimal_identity_compare(
            "12.34",
            Operator::Eq,
            &lit("1234", 2),
            10,
            2
        ));
        assert!(decimal_identity_compare(
            "-12.34",
            Operator::Eq,
            &lit("1234", 2),
            10,
            2
        ));
        // 字面量 scale 不同：12.340
        assert!(!decimal_identity_compare(
            "12.34",
            Operator::Eq,
            &lit("12340", 3),
            10,
            2
        ));
        // 负分区值 -12.34 < 0
        assert!(!decimal_identity_compare(
            "-12.34",
            Operator::Lt,
            &lit("0", 2),
            10,
            2
        ));
        assert!(decimal_identity_compare(
            "12.34",
            Operator::Lt,
            &lit("0", 2),
            10,
            2
        ));
        assert!(!decimal_identity_compare(
            "50.00",
            Operator::Gt,
            &lit("0", 2),
            10,
            2
        ));
        // 整数字面量
        assert!(decimal_identity_compare(
            "-12.34",
            Operator::Gt,
            &ScalarValue::Int64(Some(0)),
            10,
            2
        ));
        // 未解码的原始标记、非十进制文本、scale 不符、超出 precision：保守保留
        assert!(!decimal_identity_compare(
            "\u{1e}raw:04d2",
            Operator::Eq,
            &lit("9999", 2),
            10,
            2
        ));
        assert!(!decimal_identity_compare(
            "04d2",
            Operator::Eq,
            &lit("9999", 2),
            10,
            2
        ));
        assert!(!decimal_identity_compare(
            "12.3",
            Operator::Eq,
            &lit("9999", 2),
            10,
            2
        ));
        assert!(!decimal_identity_compare(
            "123456789.01",
            Operator::Eq,
            &lit("9999", 2),
            10,
            2
        ));
        // 字符串形态 decimal 类型的 bound 解码
        assert_eq!(decimal_type_params(&json!("decimal(10, 2)")), Some((10, 2)));
        assert_eq!(
            decode_bound(&[0xfb, 0x2e], &json!("decimal(10,2)")),
            Some(ScalarValue::Decimal128(Some(-1234), 10, 2))
        );
    }

    #[test]
    fn fix_284_undecodable_marked_partition_value_is_never_pruned() {
        use datafusion::logical_expr::{col, lit};
        let metadata = super::super::parse_metadata_json(
            br#"{
              "format-version": 2,
              "location": "file:///tmp/t",
              "current-schema-id": 0,
              "schemas": [{"schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"},
                {"id": 2, "name": "amount", "required": false, "type": "decimal(10, 2)"}
              ]}],
              "default-spec-id": 0,
              "partition-specs": [{"spec-id": 0, "fields": [
                {"source-id": 2, "field-id": 1000, "name": "amount", "transform": "identity"}
              ]}],
              "current-snapshot-id": 10,
              "snapshots": [{"snapshot-id": 10, "manifest-list": "x", "schema-id": 0}]
            }"#,
        )
        .unwrap();
        let file = |path: &str, value: &str| super::super::types::DataFileEntry {
            content: super::super::types::DataFileContent::Data,
            file_path: path.to_owned(),
            file_format: super::super::types::IcebergFileFormat::Parquet,
            record_count: 1,
            file_size_in_bytes: 1,
            sequence_number: 1,
            equality_ids: Vec::new(),
            partition: BTreeMap::from([("amount".to_owned(), value.to_owned())]),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        };
        let manifest = super::super::types::ManifestFileEntry {
            manifest_path: "m".to_owned(),
            manifest_length: 1,
            partition_spec_id: 0,
            content: super::super::types::ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: None,
            added_files_count: Some(3),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        };
        // 标记后的十六进制非法；17 字节超出 decimal 解码上限。
        let too_long = format!("{RAW_PARTITION_PREFIX}{}", "01".repeat(17));
        let bad_hex = format!("{RAW_PARTITION_PREFIX}zz");
        let mut files = vec![
            file("bad-hex.parquet", &bad_hex),
            file("too-long.parquet", &too_long),
            file("ok.parquet", &format!("{RAW_PARTITION_PREFIX}04d2")),
        ];
        normalize_partition_values(&metadata, 0, &mut files);
        assert_eq!(files[0].partition["amount"], bad_hex);
        assert_eq!(files[1].partition["amount"], too_long);
        assert_eq!(files[2].partition["amount"], "12.34");

        let map = BTreeMap::from([("m".to_owned(), files)]);
        let kept = |filters: &[Expr]| -> Vec<String> {
            let mut paths: Vec<String> =
                prune_files(&metadata, std::slice::from_ref(&manifest), &map, filters)
                    .unwrap()
                    .data_files
                    .iter()
                    .map(|f| f.file_path.clone())
                    .collect();
            paths.sort();
            paths
        };
        let all = vec![
            "bad-hex.parquet".to_owned(),
            "ok.parquet".to_owned(),
            "too-long.parquet".to_owned(),
        ];
        // IS NOT NULL：未知值不能被当作 NULL 裁掉；已解码的非 NULL 值保留。
        assert_eq!(kept(&[col("amount").is_not_null()]), all);
        // IS NULL：未知值必须保留；已解码的非 NULL 值 12.34 可以裁掉。
        assert_eq!(
            kept(&[col("amount").is_null()]),
            vec!["bad-hex.parquet".to_owned(), "too-long.parquet".to_owned()]
        );
        // 等值：正常值 12.34 的文件保留，未知值文件也保留。
        let eq = ScalarValue::Decimal128(Some(1234), 10, 2);
        assert_eq!(kept(&[col("amount").eq(lit(eq.clone()))]), all);
        // 等值 99.99 不匹配已解码的 12.34：该文件被裁掉，未知值文件仍保留。
        let other = ScalarValue::Decimal128(Some(9999), 10, 2);
        assert_eq!(
            kept(&[col("amount").eq(lit(other))]),
            vec!["bad-hex.parquet".to_owned(), "too-long.parquet".to_owned()]
        );
    }
}
