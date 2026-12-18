//! Iceberg v2 single-value binary decoding and partition / stats pruning (M9-2B).

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};
use ferrolap_common::Result;
use serde_json::Value;

use super::meta::{IcebergPartitionSpec, IcebergTableMetadata};
use super::types::{DataFileEntry, ManifestContent, ManifestFileEntry, PruneMetrics};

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
            _ => None,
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

fn identity_partition_field<'a>(
    spec: &'a IcebergPartitionSpec,
    column: &str,
) -> Option<&'a super::meta::IcebergPartitionField> {
    spec.fields
        .iter()
        .find(|f| f.transform == "identity" && (f.name == column))
}

/// True when the conjunct cannot possibly match this partition summary.
fn manifest_summary_contradicts(
    conjunct: &FilterConjunct,
    spec: &IcebergPartitionSpec,
    summaries: &[super::types::PartitionFieldSummary],
    field_types: &BTreeMap<i32, Value>,
    _field_names: &BTreeMap<i32, String>,
) -> bool {
    let (column, _) = match conjunct {
        FilterConjunct::Compare { column, .. }
        | FilterConjunct::InList { column, .. }
        | FilterConjunct::IsNull { column, .. }
        | FilterConjunct::Between { column, .. } => (column.as_str(), ()),
        FilterConjunct::Unknown => return false,
    };
    let Some(field) = identity_partition_field(spec, column) else {
        return false; // non-identity or unknown column: keep
    };
    // PartitionFieldSummary order matches partition-spec fields order.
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
    match conjunct {
        FilterConjunct::IsNull { is_null: true, .. } => !summary.contains_null,
        FilterConjunct::IsNull { is_null: false, .. } => {
            // Only prune when clearly all-null: no bounds and contains_null.
            summary.lower_bound.is_none()
                && summary.upper_bound.is_none()
                && summary.contains_null
                && summary.contains_nan != Some(true)
        }
        FilterConjunct::Compare { op, literal, .. } => {
            if summary.contains_nan == Some(true) {
                return false;
            }
            let Some(ty) = source_type else {
                return false;
            };
            let lower = summary
                .lower_bound
                .as_deref()
                .and_then(|b| decode_bound(b, ty));
            let upper = summary
                .upper_bound
                .as_deref()
                .and_then(|b| decode_bound(b, ty));
            range_contradicts(
                *op,
                literal,
                lower.as_ref(),
                upper.as_ref(),
                summary.contains_null,
            )
        }
        FilterConjunct::Between {
            low, high, negated, ..
        } => {
            if *negated || summary.contains_nan == Some(true) {
                return false;
            }
            let Some(ty) = source_type else {
                return false;
            };
            let lower = summary
                .lower_bound
                .as_deref()
                .and_then(|b| decode_bound(b, ty));
            let upper = summary
                .upper_bound
                .as_deref()
                .and_then(|b| decode_bound(b, ty));
            // BETWEEN low AND high <=> col >= low AND col <= high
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
        FilterConjunct::InList {
            literals, negated, ..
        } => {
            if *negated || summary.contains_nan == Some(true) || literals.is_empty() {
                return false;
            }
            let Some(ty) = source_type else {
                return false;
            };
            let lower = summary
                .lower_bound
                .as_deref()
                .and_then(|b| decode_bound(b, ty));
            let upper = summary
                .upper_bound
                .as_deref()
                .and_then(|b| decode_bound(b, ty));
            // Prune only when every literal is outside [lower, upper].
            literals.iter().all(|lit| {
                range_contradicts(Operator::Eq, lit, lower.as_ref(), upper.as_ref(), false)
            })
        }
        FilterConjunct::Unknown => false,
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
            // (`contains_null` is passed as true when null counts are unknown.)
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
        Operator::Lt => {
            // col < lit impossible when lower >= lit
            match lower {
                Some(lo) => matches!(
                    cmp_scalars(lo, lit),
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                ),
                None => false,
            }
        }
        Operator::LtEq => {
            // col <= lit impossible when lower > lit
            match lower {
                Some(lo) => cmp_scalars(lo, lit) == Some(std::cmp::Ordering::Greater),
                None => false,
            }
        }
        Operator::Gt => {
            // col > lit impossible when upper <= lit
            match upper {
                Some(hi) => matches!(
                    cmp_scalars(hi, lit),
                    Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                ),
                None => false,
            }
        }
        Operator::GtEq => {
            // col >= lit impossible when upper < lit
            match upper {
                Some(hi) => cmp_scalars(hi, lit) == Some(std::cmp::Ordering::Less),
                None => false,
            }
        }
        _ => false,
    }
}

fn partition_value_contradicts(
    conjunct: &FilterConjunct,
    partition: &BTreeMap<String, String>,
    spec: Option<&IcebergPartitionSpec>,
) -> bool {
    // Partition values are only compared for `identity` transforms whose
    // partition field keeps the source column name; anything else is kept.
    let Some(spec) = spec else {
        return false;
    };
    let (column, _) = match conjunct {
        FilterConjunct::Compare { column, .. }
        | FilterConjunct::InList { column, .. }
        | FilterConjunct::IsNull { column, .. }
        | FilterConjunct::Between { column, .. } => (column.as_str(), ()),
        FilterConjunct::Unknown => return false,
    };
    if identity_partition_field(spec, column).is_none() {
        return false;
    }
    let Some(raw) = partition.get(column) else {
        // Missing partition value: keep.
        return false;
    };
    // Partition map stores display strings; compare via string form of literals.
    match conjunct {
        FilterConjunct::IsNull { is_null: true, .. } => !raw.is_empty() && raw != "null",
        FilterConjunct::IsNull { is_null: false, .. } => raw.is_empty() || raw == "null",
        FilterConjunct::Compare { op, literal, .. } => {
            let Some(lit_s) = BoundLiteral::Scalar(literal.clone()).as_display_string() else {
                return false;
            };
            match op {
                Operator::Eq => raw != &lit_s,
                Operator::NotEq => raw == &lit_s,
                Operator::Lt => {
                    // Lexicographic / numeric string compare is best-effort for identity
                    // partitions written as display strings; prefer numeric when both parse.
                    compare_partition_strings(raw, &lit_s)
                        .map(|o| !matches!(o, std::cmp::Ordering::Less))
                        .unwrap_or(false)
                }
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
        FilterConjunct::InList {
            literals, negated, ..
        } => {
            if *negated {
                return false;
            }
            let set: Vec<String> = literals
                .iter()
                .filter_map(|l| BoundLiteral::Scalar(l.clone()).as_display_string())
                .collect();
            !set.iter().any(|s| s == raw)
        }
        FilterConjunct::Between {
            low, high, negated, ..
        } => {
            if *negated {
                return false;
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
        FilterConjunct::Unknown => false,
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
        let spec = metadata
            .partition_specs
            .get(&manifest.partition_spec_id)
            .or_else(|| metadata.partition_specs.get(&metadata.default_spec_id));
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
                            let by_part = partition_value_contradicts(c, &file.partition, spec);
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
}
