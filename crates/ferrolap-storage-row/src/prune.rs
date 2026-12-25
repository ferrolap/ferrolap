//! 行存扫描裁剪：主键谓词裁剪、Hash 分桶裁剪与下推分类（阶段 1 S1-F3）。
//!
//! 设计依据：docs/design/phase1-batch6-slices.md 第 2 节（S1-F3）与第 9 节架构裁定。
//!
//! - **主键谓词裁剪**：对单列主键或复合主键的连续前缀列提取 `Eq` / `In` / `Lt` /
//!   `Le` / `Gt` / `Ge` / `Between` 常量边界，经 Arrow `RowConverter` 编码为
//!   memcomparable 字节区间，在加载 RowSegment 页前对有序 `live` 键列表二分裁剪。
//! - **Hash 分桶裁剪**：`RowReader::plan` 与 `scan_snapshot` 共用同一裁剪函数；
//!   仅当表为 `BucketScheme::Hash`（`BUCKET_SCHEME_V1`）且全部发桶列都有可无损转换的
//!   等值 / 有限 `InList` 常量时生效。存量兼容保护：`bucket_id == 0` 永远保留，
//!   仅跳过 `bucket_id > 0` 且不在目标集合中的段。
//! - **保守兜底**：遇到非前缀列、不支持的操作符、NULL 比较、类型不匹配或超出上限的
//!   `InList` 时保守保留，不漏行；上层 `FilterExec` 继续兜底。

use std::collections::BTreeSet;
use std::ops::{Bound, Range};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Int8Array, Int16Array,
    Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::row::RowConverter;
use ferrolap_catalog::{BucketScheme, TableMeta};
use ferrolap_common::{ColumnId, Result};
use ferrolap_storage_api::{CmpOp, DataFileEntry, PushdownKind, ScanPredicate, StatValue};
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, LogicalType, bucket_id};

use crate::keys::{pk_indices, pk_prefix_converter};
use crate::pk_index::PkIndexEntry;

/// `InList` 参与主键裁剪与分桶裁剪时的单列最大常量数；超过则保守放弃。
const MAX_IN_LIST_VALUES: usize = 1024;

/// 多列 Hash 分桶笛卡尔积最大组合数；超过则保守放弃分桶裁剪。
const MAX_BUCKET_KEYS: usize = 1024;

/// 主键 memcomparable 字节区间。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct KeyRange {
    pub(crate) lower: Bound<Vec<u8>>,
    pub(crate) upper: Bound<Vec<u8>>,
}

impl KeyRange {
    fn unbounded() -> Self {
        Self {
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        }
    }

    fn is_empty(&self) -> bool {
        match (&self.lower, &self.upper) {
            (Bound::Included(l), Bound::Included(u)) => l > u,
            (Bound::Included(l), Bound::Excluded(u))
            | (Bound::Excluded(l), Bound::Included(u))
            | (Bound::Excluded(l), Bound::Excluded(u)) => l >= u,
            _ => false,
        }
    }

    fn intersect(&self, other: &Self) -> Self {
        Self {
            lower: max_lower(&self.lower, &other.lower),
            upper: min_upper(&self.upper, &other.upper),
        }
    }
}

/// 谓词常量无损转换后的列声明类型值。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum KeyValue {
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Date32(i32),
    TimestampMicros(i64),
    Decimal128(i128),
    Boolean(bool),
    Utf8(String),
    Binary(Vec<u8>),
}

impl KeyValue {
    /// 将 `StatValue` 无损转换为列声明的 `LogicalType`；NULL、浮点、类型不匹配
    /// 或超出值域时返回 `None`（保守不裁剪）。
    pub(crate) fn convert(logical: &LogicalType, value: &StatValue) -> Option<Self> {
        match logical {
            LogicalType::TinyInt => i8::try_from(integer(value)?).ok().map(Self::Int8),
            LogicalType::SmallInt => i16::try_from(integer(value)?).ok().map(Self::Int16),
            LogicalType::Int => i32::try_from(integer(value)?).ok().map(Self::Int32),
            LogicalType::BigInt => integer(value).map(Self::Int64),
            LogicalType::Date => match value {
                StatValue::Int64(days) => i32::try_from(*days).ok().map(Self::Date32),
                _ => None,
            },
            LogicalType::Datetime => match value {
                StatValue::Int64(micros) => Some(Self::TimestampMicros(*micros)),
                _ => None,
            },
            LogicalType::Decimal { precision, scale } => {
                unscaled_decimal(value, *precision, *scale).map(Self::Decimal128)
            }
            LogicalType::Boolean => match value {
                StatValue::Bool(v) => Some(Self::Boolean(*v)),
                _ => None,
            },
            LogicalType::Char { .. }
            | LogicalType::Varchar { .. }
            | LogicalType::String
            | LogicalType::Json => match value {
                StatValue::Utf8(text) => Some(Self::Utf8(text.clone())),
                _ => None,
            },
            LogicalType::Varbinary => match value {
                StatValue::Bytes(bytes) => Some(Self::Binary(bytes.clone())),
                _ => None,
            },
            // 浮点列存在 -0.0 / +0.0 与 NaN 编码差异，且不可作 Hash 分布列，保守不裁剪。
            LogicalType::Float32 | LogicalType::Float64 => None,
        }
    }

    fn as_bucket_value(&self) -> BucketValue<'_> {
        match self {
            Self::Int8(v) => BucketValue::Int8(*v),
            Self::Int16(v) => BucketValue::Int16(*v),
            Self::Int32(v) => BucketValue::Int32(*v),
            Self::Int64(v) => BucketValue::Int64(*v),
            Self::Date32(v) => BucketValue::Date32(*v),
            Self::TimestampMicros(v) => BucketValue::TimestampMicros(*v),
            Self::Decimal128(v) => BucketValue::Decimal128(*v),
            Self::Boolean(v) => BucketValue::Boolean(*v),
            Self::Utf8(v) => BucketValue::Utf8(v),
            Self::Binary(v) => BucketValue::Binary(v),
        }
    }

    fn to_single_array(&self, data_type: &DataType) -> Option<ArrayRef> {
        match (self, data_type) {
            (Self::Int8(v), DataType::Int8) => Some(Arc::new(Int8Array::from(vec![*v]))),
            (Self::Int16(v), DataType::Int16) => Some(Arc::new(Int16Array::from(vec![*v]))),
            (Self::Int32(v), DataType::Int32) => Some(Arc::new(Int32Array::from(vec![*v]))),
            (Self::Int64(v), DataType::Int64) => Some(Arc::new(Int64Array::from(vec![*v]))),
            (Self::Date32(v), DataType::Date32) => Some(Arc::new(Date32Array::from(vec![*v]))),
            (
                Self::TimestampMicros(v),
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
            ) => Some(Arc::new(TimestampMicrosecondArray::from(vec![*v]))),
            (Self::Decimal128(v), DataType::Decimal128(p, s)) => Decimal128Array::from(vec![*v])
                .with_precision_and_scale(*p, *s)
                .ok()
                .map(|arr| Arc::new(arr) as ArrayRef),
            (Self::Boolean(v), DataType::Boolean) => Some(Arc::new(BooleanArray::from(vec![*v]))),
            (Self::Utf8(v), DataType::Utf8) => Some(Arc::new(StringArray::from(vec![v.as_str()]))),
            (Self::Binary(v), DataType::Binary) => {
                Some(Arc::new(BinaryArray::from(vec![v.as_slice()])))
            }
            _ => None,
        }
    }
}

/// 由谓词推导 Hash 分桶目标集合（`RowReader::plan` 与 `scan_snapshot` 共用）。
///
/// 仅当表为 `BucketScheme::Hash`（`BUCKET_SCHEME_V1`）且全部分桶列均给出可无损
/// 转换的等值或有限 `InList` 常量时返回 `Some(targets)`；否则返回 `None`（不裁剪）。
pub(crate) fn derive_target_buckets(
    table: &TableMeta,
    predicates: &[ScanPredicate],
) -> Option<BTreeSet<u32>> {
    let BucketScheme::Hash { columns, buckets } = &table.bucket_scheme else {
        return None;
    };
    if table.bucket_scheme_version != BUCKET_SCHEME_V1 || columns.is_empty() || *buckets == 0 {
        return None;
    }
    let mut conjuncts = Vec::new();
    flatten_and(predicates, &mut conjuncts);

    let mut candidates: Vec<Vec<KeyValue>> = Vec::with_capacity(columns.len());
    let mut combinations = 1usize;
    for col_id in columns {
        let logical = &table
            .columns
            .iter()
            .find(|column| column.id == *col_id)?
            .logical_type;
        let values = intersected_equality_values(&conjuncts, *col_id, logical)?;
        combinations = combinations.checked_mul(values.len())?;
        if combinations > MAX_BUCKET_KEYS {
            return None;
        }
        candidates.push(values);
    }

    let mut selected = BTreeSet::new();
    if candidates.iter().any(Vec::is_empty) {
        return Some(selected);
    }
    let mut key = Vec::with_capacity(candidates.len());
    collect_buckets(&candidates, &mut key, *buckets, &mut selected)?;
    Some(selected)
}

/// 判断给定 `bucket_id` 的 RowSegment 在目标分桶集合下是否需要保留。
///
/// 存量兼容保护：S1-F2 之前写入的存量段统一为 `bucket_id == 0`，因此永远保留
/// `bucket_id == 0` 的段，仅跳过 `bucket_id > 0` 且不在目标集合中的段。
pub(crate) fn keep_segment_bucket(bucket_id: u32, target_buckets: Option<&BTreeSet<u32>>) -> bool {
    match target_buckets {
        None => true,
        Some(targets) => bucket_id == 0 || targets.contains(&bucket_id),
    }
}

/// 按共享分桶裁剪规则过滤 RowSegment 列表（`RowReader::plan` 使用）。
pub(crate) fn prune_row_segments<'a>(
    files: &[&'a DataFileEntry],
    target_buckets: Option<&BTreeSet<u32>>,
) -> Vec<&'a DataFileEntry> {
    files
        .iter()
        .copied()
        .filter(|file| keep_segment_bucket(file.bucket_id, target_buckets))
        .collect()
}

/// 为 `RowReader::plan` 分类每条谓词的下推级别。
///
/// 仅当某条谓词被单列主键的精确范围 / 等值 / `InList` 条件完全吸收时返回
/// `PushdownKind::Inexact`（保留上层 `FilterExec` 兜底），其余返回
/// `PushdownKind::Unsupported`。
pub(crate) fn classify_pushdown(
    table: &TableMeta,
    predicates: &[ScanPredicate],
) -> Vec<PushdownKind> {
    if table.primary_key.len() != 1 {
        return vec![PushdownKind::Unsupported; predicates.len()];
    }
    let pk_col = table.primary_key[0];
    let Some(pk_logical) = table
        .columns
        .iter()
        .find(|column| column.id == pk_col)
        .map(|column| &column.logical_type)
    else {
        return vec![PushdownKind::Unsupported; predicates.len()];
    };
    predicates
        .iter()
        .map(|pred| {
            if is_single_pk_absorbed(pred, pk_col, pk_logical) {
                PushdownKind::Inexact
            } else {
                PushdownKind::Unsupported
            }
        })
        .collect()
}

fn is_single_pk_absorbed(pred: &ScanPredicate, pk_col: ColumnId, logical: &LogicalType) -> bool {
    match pred {
        ScanPredicate::Compare { col, op, value } if *col == pk_col => {
            matches!(
                op,
                CmpOp::Eq | CmpOp::Lt | CmpOp::LtEq | CmpOp::Gt | CmpOp::GtEq
            ) && KeyValue::convert(logical, value).is_some()
        }
        ScanPredicate::Between { col, low, high } if *col == pk_col => {
            KeyValue::convert(logical, low).is_some() && KeyValue::convert(logical, high).is_some()
        }
        ScanPredicate::InList {
            col,
            values,
            negated: false,
        } if *col == pk_col && !values.is_empty() && values.len() <= MAX_IN_LIST_VALUES => values
            .iter()
            .all(|value| KeyValue::convert(logical, value).is_some()),
        ScanPredicate::And(children) if !children.is_empty() => children
            .iter()
            .all(|child| is_single_pk_absorbed(child, pk_col, logical)),
        _ => false,
    }
}

/// 从谓词提取主键有序字节区间。
///
/// - 返回 `Ok(None)`：无法按主键裁剪，保守保留全部 live 键。
/// - 返回 `Ok(Some(ranges))`：升序、互不相交的字节区间列表；若列表为空表示谓词矛盾，
///   命中 0 行，无需加载任何 RowSegment 页。
pub(crate) fn extract_pk_ranges(
    table: &TableMeta,
    schema: &SchemaRef,
    predicates: &[ScanPredicate],
) -> Result<Option<Vec<KeyRange>>> {
    if predicates.is_empty() || table.primary_key.is_empty() {
        return Ok(None);
    }
    let pk_pos = pk_indices(table, schema)?;
    let total_pk_cols = pk_pos.len();
    let mut conjuncts = Vec::new();
    flatten_and(predicates, &mut conjuncts);

    let mut eq_prefix: Vec<KeyValue> = Vec::new();
    let mut last_col: Option<(usize, ColConstraints)> = None;

    for (i, &col_id) in table.primary_key.iter().enumerate() {
        let Some(col_meta) = table.columns.iter().find(|c| c.id == col_id) else {
            break;
        };
        let constraints = collect_col_constraints(&conjuncts, col_id, &col_meta.logical_type);
        if constraints.is_empty() {
            break;
        }
        if !constraints.eqs.is_empty() {
            let first = &constraints.eqs[0];
            if constraints.eqs.iter().any(|v| v != first) {
                return Ok(Some(Vec::new()));
            }
            // 检查该等值常量是否同时满足同列上的 InList 与范围约束。
            if constraints
                .in_lists
                .iter()
                .any(|list| !list.iter().any(|v| v == first))
            {
                return Ok(Some(Vec::new()));
            }
            if !constraints.bounds.is_empty() {
                let single_conv = RowConverter::new(vec![arrow::row::SortField::new(
                    schema.field(pk_pos[i]).data_type().clone(),
                )])
                .ok();
                if let Some(conv) = single_conv
                    && let Some(eq_bytes) =
                        encode_values(&conv, &[first], &[schema.field(pk_pos[i]).data_type()])
                {
                    for (op, bound_val) in &constraints.bounds {
                        if let Some(b_bytes) = encode_values(
                            &conv,
                            &[bound_val],
                            &[schema.field(pk_pos[i]).data_type()],
                        ) {
                            let ok = match op {
                                RangeOp::Lt => eq_bytes < b_bytes,
                                RangeOp::LtEq => eq_bytes <= b_bytes,
                                RangeOp::Gt => eq_bytes > b_bytes,
                                RangeOp::GtEq => eq_bytes >= b_bytes,
                            };
                            if !ok {
                                return Ok(Some(Vec::new()));
                            }
                        }
                    }
                }
            }
            eq_prefix.push(first.clone());
            continue;
        }
        last_col = Some((i, constraints));
        break;
    }

    if eq_prefix.is_empty() && last_col.is_none() {
        return Ok(None);
    }

    let Some((col_idx, constraints)) = last_col else {
        // 只有等值前缀（单列或多列）。
        let prefix_len = eq_prefix.len();
        let converter = pk_prefix_converter(table, schema, prefix_len)?;
        let types: Vec<&DataType> = pk_pos[..prefix_len]
            .iter()
            .map(|&idx| schema.field(idx).data_type())
            .collect();
        let refs: Vec<&KeyValue> = eq_prefix.iter().collect();
        let Some(encoded) = encode_values(&converter, &refs, &types) else {
            return Ok(None);
        };
        let range = if prefix_len == total_pk_cols {
            KeyRange {
                lower: Bound::Included(encoded.clone()),
                upper: Bound::Included(encoded),
            }
        } else {
            let upper = next_prefix_upper(&encoded);
            KeyRange {
                lower: Bound::Included(encoded),
                upper,
            }
        };
        return Ok(Some(vec![range]));
    };

    // 前 col_idx 列为等值前缀，第 col_idx 列有范围和/或 InList。
    let prefix_len = col_idx + 1;
    let is_full = prefix_len == total_pk_cols;
    let converter = pk_prefix_converter(table, schema, prefix_len)?;
    let types: Vec<&DataType> = pk_pos[..prefix_len]
        .iter()
        .map(|&idx| schema.field(idx).data_type())
        .collect();

    // 基础区间：由 eq_prefix（若有）与第 col_idx 列的范围边界共同收紧。
    let mut base = if eq_prefix.is_empty() {
        KeyRange::unbounded()
    } else {
        let eq_conv = pk_prefix_converter(table, schema, col_idx)?;
        let eq_refs: Vec<&KeyValue> = eq_prefix.iter().collect();
        let Some(p0) = encode_values(&eq_conv, &eq_refs, &types[..col_idx]) else {
            return Ok(None);
        };
        let upper = next_prefix_upper(&p0);
        KeyRange {
            lower: Bound::Included(p0),
            upper,
        }
    };

    for (op, bound_val) in &constraints.bounds {
        let mut refs: Vec<&KeyValue> = Vec::with_capacity(prefix_len);
        refs.extend(eq_prefix.iter());
        refs.push(bound_val);
        let Some(encoded) = encode_values(&converter, &refs, &types) else {
            continue;
        };
        match op {
            RangeOp::GtEq => {
                base.lower = max_lower(&base.lower, &Bound::Included(encoded));
            }
            RangeOp::Gt => {
                if is_full {
                    base.lower = max_lower(&base.lower, &Bound::Excluded(encoded));
                } else {
                    match next_prefix_bytes(&encoded) {
                        Some(next) => {
                            base.lower = max_lower(&base.lower, &Bound::Included(next));
                        }
                        None => return Ok(Some(Vec::new())),
                    }
                }
            }
            RangeOp::LtEq => {
                if is_full {
                    base.upper = min_upper(&base.upper, &Bound::Included(encoded));
                } else {
                    let upper = next_prefix_upper(&encoded);
                    base.upper = min_upper(&base.upper, &upper);
                }
            }
            RangeOp::Lt => {
                base.upper = min_upper(&base.upper, &Bound::Excluded(encoded));
            }
        }
    }

    if base.is_empty() {
        return Ok(Some(Vec::new()));
    }

    if constraints.in_lists.is_empty() {
        return Ok(Some(vec![base]));
    }

    // 多个 InList 取交集。
    let mut cand = constraints.in_lists[0].clone();
    for list in &constraints.in_lists[1..] {
        cand.retain(|v| list.iter().any(|other| other == v));
    }

    let mut ranges = Vec::with_capacity(cand.len());
    for val in &cand {
        let mut refs: Vec<&KeyValue> = Vec::with_capacity(prefix_len);
        refs.extend(eq_prefix.iter());
        refs.push(val);
        let Some(encoded) = encode_values(&converter, &refs, &types) else {
            return Ok(None);
        };
        let point_range = if is_full {
            KeyRange {
                lower: Bound::Included(encoded.clone()),
                upper: Bound::Included(encoded),
            }
        } else {
            let upper = next_prefix_upper(&encoded);
            KeyRange {
                lower: Bound::Included(encoded),
                upper,
            }
        };
        let intersected = base.intersect(&point_range);
        if !intersected.is_empty() {
            ranges.push(intersected);
        }
    }

    Ok(Some(merge_ranges(ranges)))
}

/// 在按主键升序排列的 `live` 列表上二分查找命中 `ranges` 的下标切片。
pub(crate) fn prune_live_indices(
    live: &[(Vec<u8>, PkIndexEntry)],
    ranges: &[KeyRange],
) -> Vec<Range<usize>> {
    let mut slices = Vec::with_capacity(ranges.len());
    for range in ranges {
        let start = match &range.lower {
            Bound::Unbounded => 0,
            Bound::Included(bound) => {
                live.partition_point(|(k, _)| k.as_slice() < bound.as_slice())
            }
            Bound::Excluded(bound) => {
                live.partition_point(|(k, _)| k.as_slice() <= bound.as_slice())
            }
        };
        let end = match &range.upper {
            Bound::Unbounded => live.len(),
            Bound::Included(bound) => {
                live.partition_point(|(k, _)| k.as_slice() <= bound.as_slice())
            }
            Bound::Excluded(bound) => {
                live.partition_point(|(k, _)| k.as_slice() < bound.as_slice())
            }
        };
        if start < end {
            slices.push(start..end);
        }
    }
    slices
}

#[derive(Clone, Copy, Debug)]
enum RangeOp {
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Default)]
struct ColConstraints {
    eqs: Vec<KeyValue>,
    in_lists: Vec<Vec<KeyValue>>,
    bounds: Vec<(RangeOp, KeyValue)>,
}

impl ColConstraints {
    fn is_empty(&self) -> bool {
        self.eqs.is_empty() && self.in_lists.is_empty() && self.bounds.is_empty()
    }
}

fn collect_col_constraints(
    conjuncts: &[&ScanPredicate],
    col_id: ColumnId,
    logical: &LogicalType,
) -> ColConstraints {
    let mut out = ColConstraints::default();
    for pred in conjuncts {
        match pred {
            ScanPredicate::Compare { col, op, value } if *col == col_id => {
                let Some(kv) = KeyValue::convert(logical, value) else {
                    continue;
                };
                match op {
                    CmpOp::Eq => out.eqs.push(kv),
                    CmpOp::Lt => out.bounds.push((RangeOp::Lt, kv)),
                    CmpOp::LtEq => out.bounds.push((RangeOp::LtEq, kv)),
                    CmpOp::Gt => out.bounds.push((RangeOp::Gt, kv)),
                    CmpOp::GtEq => out.bounds.push((RangeOp::GtEq, kv)),
                    CmpOp::NotEq => {}
                }
            }
            ScanPredicate::Between { col, low, high } if *col == col_id => {
                if let (Some(lo), Some(hi)) = (
                    KeyValue::convert(logical, low),
                    KeyValue::convert(logical, high),
                ) {
                    out.bounds.push((RangeOp::GtEq, lo));
                    out.bounds.push((RangeOp::LtEq, hi));
                }
            }
            ScanPredicate::InList {
                col,
                values,
                negated: false,
            } if *col == col_id && !values.is_empty() && values.len() <= MAX_IN_LIST_VALUES => {
                let mut list = Vec::with_capacity(values.len());
                let mut all_ok = true;
                for value in values {
                    let Some(kv) = KeyValue::convert(logical, value) else {
                        all_ok = false;
                        break;
                    };
                    if !list.contains(&kv) {
                        list.push(kv);
                    }
                }
                if all_ok {
                    out.in_lists.push(list);
                }
            }
            _ => {}
        }
    }
    out
}

fn encode_values(
    converter: &RowConverter,
    values: &[&KeyValue],
    types: &[&DataType],
) -> Option<Vec<u8>> {
    let mut arrays = Vec::with_capacity(values.len());
    for (val, data_type) in values.iter().zip(types.iter()) {
        arrays.push(val.to_single_array(data_type)?);
    }
    let rows = converter.convert_columns(&arrays).ok()?;
    Some(rows.row(0).as_ref().to_vec())
}

/// 严格前缀的最小严格上界：找到最后一个小于 `0xFF` 的字节加 1 并截断后续字节。
/// 若全为 `0xFF` 返回 `None`（代表无上界）。
fn next_prefix_bytes(prefix: &[u8]) -> Option<Vec<u8>> {
    let pos = prefix.iter().rposition(|&b| b < u8::MAX)?;
    let mut next = prefix[..=pos].to_vec();
    next[pos] += 1;
    Some(next)
}

fn next_prefix_upper(prefix: &[u8]) -> Bound<Vec<u8>> {
    match next_prefix_bytes(prefix) {
        Some(next) => Bound::Excluded(next),
        None => Bound::Unbounded,
    }
}

fn max_lower(a: &Bound<Vec<u8>>, b: &Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    match (a, b) {
        (Bound::Unbounded, other) | (other, Bound::Unbounded) => other.clone(),
        (Bound::Included(x), Bound::Included(y)) => {
            if x >= y {
                Bound::Included(x.clone())
            } else {
                Bound::Included(y.clone())
            }
        }
        (Bound::Excluded(x), Bound::Excluded(y)) => {
            if x >= y {
                Bound::Excluded(x.clone())
            } else {
                Bound::Excluded(y.clone())
            }
        }
        (Bound::Included(x), Bound::Excluded(y)) => {
            if x > y {
                Bound::Included(x.clone())
            } else {
                Bound::Excluded(y.clone())
            }
        }
        (Bound::Excluded(x), Bound::Included(y)) => {
            if y > x {
                Bound::Included(y.clone())
            } else {
                Bound::Excluded(x.clone())
            }
        }
    }
}

fn min_upper(a: &Bound<Vec<u8>>, b: &Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    match (a, b) {
        (Bound::Unbounded, other) | (other, Bound::Unbounded) => other.clone(),
        (Bound::Included(x), Bound::Included(y)) => {
            if x <= y {
                Bound::Included(x.clone())
            } else {
                Bound::Included(y.clone())
            }
        }
        (Bound::Excluded(x), Bound::Excluded(y)) => {
            if x <= y {
                Bound::Excluded(x.clone())
            } else {
                Bound::Excluded(y.clone())
            }
        }
        (Bound::Included(x), Bound::Excluded(y)) => {
            if x < y {
                Bound::Included(x.clone())
            } else {
                Bound::Excluded(y.clone())
            }
        }
        (Bound::Excluded(x), Bound::Included(y)) => {
            if y < x {
                Bound::Included(y.clone())
            } else {
                Bound::Excluded(x.clone())
            }
        }
    }
}

fn max_upper(a: &Bound<Vec<u8>>, b: &Bound<Vec<u8>>) -> Bound<Vec<u8>> {
    match (a, b) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => Bound::Unbounded,
        (Bound::Included(x), Bound::Included(y)) => {
            if x >= y {
                Bound::Included(x.clone())
            } else {
                Bound::Included(y.clone())
            }
        }
        (Bound::Excluded(x), Bound::Excluded(y)) => {
            if x >= y {
                Bound::Excluded(x.clone())
            } else {
                Bound::Excluded(y.clone())
            }
        }
        (Bound::Included(x), Bound::Excluded(y)) => {
            if x >= y {
                Bound::Included(x.clone())
            } else {
                Bound::Excluded(y.clone())
            }
        }
        (Bound::Excluded(x), Bound::Included(y)) => {
            if y >= x {
                Bound::Included(y.clone())
            } else {
                Bound::Excluded(x.clone())
            }
        }
    }
}

fn cmp_lower(a: &Bound<Vec<u8>>, b: &Bound<Vec<u8>>) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Bound::Unbounded, Bound::Unbounded) => Ordering::Equal,
        (Bound::Unbounded, _) => Ordering::Less,
        (_, Bound::Unbounded) => Ordering::Greater,
        (Bound::Included(x), Bound::Included(y)) | (Bound::Excluded(x), Bound::Excluded(y)) => {
            x.cmp(y)
        }
        (Bound::Included(x), Bound::Excluded(y)) => x.cmp(y).then(Ordering::Less),
        (Bound::Excluded(x), Bound::Included(y)) => x.cmp(y).then(Ordering::Greater),
    }
}

fn ranges_overlap(left_upper: &Bound<Vec<u8>>, right_lower: &Bound<Vec<u8>>) -> bool {
    match (left_upper, right_lower) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
        (Bound::Included(u), Bound::Included(l)) => l <= u,
        (Bound::Included(u), Bound::Excluded(l))
        | (Bound::Excluded(u), Bound::Included(l))
        | (Bound::Excluded(u), Bound::Excluded(l)) => l < u,
    }
}

fn merge_ranges(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.retain(|r| !r.is_empty());
    ranges.sort_by(|a, b| cmp_lower(&a.lower, &b.lower));
    let mut merged: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        if let Some(last) = merged.last_mut()
            && ranges_overlap(&last.upper, &range.lower)
        {
            last.upper = max_upper(&last.upper, &range.upper);
            continue;
        }
        merged.push(range);
    }
    merged
}

fn flatten_and<'a>(predicates: &'a [ScanPredicate], out: &mut Vec<&'a ScanPredicate>) {
    for predicate in predicates {
        match predicate {
            ScanPredicate::And(children) => flatten_and(children, out),
            other => out.push(other),
        }
    }
}

fn intersected_equality_values(
    conjuncts: &[&ScanPredicate],
    col: ColumnId,
    logical: &LogicalType,
) -> Option<Vec<KeyValue>> {
    let mut acc: Option<Vec<KeyValue>> = None;
    for predicate in conjuncts {
        let Some(values) = equality_values(predicate, col, logical) else {
            continue;
        };
        match &mut acc {
            None => acc = Some(values),
            Some(existing) => {
                existing.retain(|v| values.iter().any(|other| other == v));
            }
        }
    }
    acc
}

fn equality_values(
    predicate: &ScanPredicate,
    col: ColumnId,
    logical: &LogicalType,
) -> Option<Vec<KeyValue>> {
    let values: Vec<&StatValue> = match predicate {
        ScanPredicate::Compare {
            col: column,
            op: CmpOp::Eq,
            value,
        } if *column == col => vec![value],
        ScanPredicate::InList {
            col: column,
            values,
            negated: false,
        } if *column == col && !values.is_empty() && values.len() <= MAX_IN_LIST_VALUES => {
            values.iter().collect()
        }
        _ => return None,
    };
    let mut out: Vec<KeyValue> = Vec::with_capacity(values.len());
    for value in values {
        let key = KeyValue::convert(logical, value)?;
        if !out.contains(&key) {
            out.push(key);
        }
    }
    Some(out)
}

fn collect_buckets(
    candidates: &[Vec<KeyValue>],
    key: &mut Vec<usize>,
    buckets: u32,
    out: &mut BTreeSet<u32>,
) -> Option<()> {
    if key.len() == candidates.len() {
        let values: Vec<BucketValue<'_>> = key
            .iter()
            .zip(candidates)
            .map(|(&index, values)| values[index].as_bucket_value())
            .collect();
        out.insert(bucket_id(BUCKET_SCHEME_V1, &values, buckets).ok()?);
        return Some(());
    }
    for index in 0..candidates[key.len()].len() {
        key.push(index);
        collect_buckets(candidates, key, buckets, out)?;
        key.pop();
    }
    Some(())
}

fn integer(value: &StatValue) -> Option<i64> {
    match value {
        StatValue::Int64(value) => Some(*value),
        StatValue::Decimal(text) => {
            let (negative, digits) = decimal_digits(text, 0)?;
            let magnitude = i64::try_from(digits).ok();
            match (negative, magnitude) {
                (false, Some(value)) => Some(value),
                (true, Some(value)) => Some(-value),
                (true, None) if digits == 1u128 << 63 => Some(i64::MIN),
                _ => None,
            }
        }
        _ => None,
    }
}

fn unscaled_decimal(value: &StatValue, precision: u8, scale: i8) -> Option<i128> {
    let scale = u32::try_from(scale).ok()?;
    let (negative, magnitude) = match value {
        StatValue::Int64(value) => (
            *value < 0,
            u128::from(value.unsigned_abs()).checked_mul(10u128.checked_pow(scale)?)?,
        ),
        StatValue::Decimal(text) => decimal_digits(text, scale)?,
        _ => return None,
    };
    if magnitude >= 10u128.checked_pow(u32::from(precision))? {
        return None;
    }
    let magnitude = i128::try_from(magnitude).ok()?;
    Some(if negative { -magnitude } else { magnitude })
}

fn decimal_digits(text: &str, scale: u32) -> Option<(bool, u128)> {
    let (negative, body) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (integer, fraction) = body.split_once('.').unwrap_or((body, ""));
    if (integer.is_empty() && fraction.is_empty())
        || !integer
            .bytes()
            .chain(fraction.bytes())
            .all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let keep = usize::try_from(scale).ok()?;
    let (kept, dropped) = fraction.split_at(fraction.len().min(keep));
    if dropped.bytes().any(|byte| byte != b'0') {
        return None;
    }
    let mut magnitude = 0u128;
    for byte in integer.bytes().chain(kept.bytes()) {
        magnitude = magnitude
            .checked_mul(10)?
            .checked_add(u128::from(byte - b'0'))?;
    }
    for _ in kept.len()..keep {
        magnitude = magnitude.checked_mul(10)?;
    }
    Some((negative && magnitude != 0, magnitude))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::ColumnMeta;
    use ferrolap_common::{DbId, TableId};

    fn make_table(
        cols: Vec<(u64, &str, LogicalType)>,
        pk: Vec<u64>,
        bucket_scheme: BucketScheme,
    ) -> TableMeta {
        let columns = cols
            .into_iter()
            .map(|(id, name, logical_type)| ColumnMeta {
                id: ColumnId(id),
                name: name.to_owned(),
                logical_type,
                nullable: false,
                comment: None,
            })
            .collect();
        let mut meta = TableMeta::primary_key_row(
            TableId(1),
            DbId(1),
            "t",
            pk.into_iter().map(ColumnId).collect(),
            columns,
        );
        meta.bucket_scheme = bucket_scheme;
        meta
    }

    #[test]
    fn next_prefix_bytes_handles_trailing_ff_and_all_ff() {
        assert_eq!(next_prefix_bytes(&[0x01, 0x05]), Some(vec![0x01, 0x06]));
        assert_eq!(next_prefix_bytes(&[0x01, 0xff]), Some(vec![0x02]));
        assert_eq!(next_prefix_bytes(&[0xff, 0xff]), None);
    }

    #[test]
    fn keep_segment_bucket_always_preserves_legacy_bucket_zero() {
        let targets = BTreeSet::from([2u32, 3u32]);
        assert!(keep_segment_bucket(0, Some(&targets)));
        assert!(!keep_segment_bucket(1, Some(&targets)));
        assert!(keep_segment_bucket(2, Some(&targets)));
        assert!(keep_segment_bucket(3, Some(&targets)));
        assert!(keep_segment_bucket(1, None));
        let empty = BTreeSet::new();
        assert!(keep_segment_bucket(0, Some(&empty)));
        assert!(!keep_segment_bucket(1, Some(&empty)));
    }

    #[test]
    fn classify_pushdown_only_marks_single_column_pk_predicates_inexact() {
        let single = make_table(
            vec![
                (1, "pk", LogicalType::BigInt),
                (2, "val", LogicalType::BigInt),
            ],
            vec![1],
            BucketScheme::Random { buckets: 4 },
        );
        let preds = vec![
            ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::Eq,
                value: StatValue::Int64(10),
            },
            ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(99),
            },
            ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::Eq,
                value: StatValue::Null,
            },
            ScanPredicate::Between {
                col: ColumnId(1),
                low: StatValue::Int64(1),
                high: StatValue::Int64(5),
            },
            ScanPredicate::InList {
                col: ColumnId(1),
                values: vec![StatValue::Int64(1), StatValue::Int64(2)],
                negated: false,
            },
            ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::NotEq,
                value: StatValue::Int64(3),
            },
        ];
        assert_eq!(
            classify_pushdown(&single, &preds),
            vec![
                PushdownKind::Inexact,
                PushdownKind::Unsupported,
                PushdownKind::Unsupported,
                PushdownKind::Inexact,
                PushdownKind::Inexact,
                PushdownKind::Unsupported,
            ]
        );

        let composite = make_table(
            vec![
                (1, "k1", LogicalType::BigInt),
                (2, "k2", LogicalType::BigInt),
            ],
            vec![1, 2],
            BucketScheme::Random { buckets: 4 },
        );
        assert_eq!(
            classify_pushdown(&composite, &preds[..1]),
            vec![PushdownKind::Unsupported]
        );
    }

    #[test]
    fn derive_target_buckets_computes_v1_hash_and_skips_incomplete() {
        let table = make_table(
            vec![
                (1, "k1", LogicalType::BigInt),
                (2, "k2", LogicalType::String),
            ],
            vec![1, 2],
            BucketScheme::Hash {
                columns: vec![ColumnId(1), ColumnId(2)],
                buckets: 4,
            },
        );
        // 仅给出一个分布列，不能裁剪。
        let partial = vec![ScanPredicate::Compare {
            col: ColumnId(1),
            op: CmpOp::Eq,
            value: StatValue::Int64(42),
        }];
        assert_eq!(derive_target_buckets(&table, &partial), None);

        // 两个分布列均给出等值/InList，精确推导。
        let full = vec![
            ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::Eq,
                value: StatValue::Int64(42),
            },
            ScanPredicate::InList {
                col: ColumnId(2),
                values: vec![StatValue::Utf8("a".into()), StatValue::Utf8("b".into())],
                negated: false,
            },
        ];
        let expected_a = bucket_id(
            BUCKET_SCHEME_V1,
            &[BucketValue::Int64(42), BucketValue::Utf8("a")],
            4,
        )
        .unwrap();
        let expected_b = bucket_id(
            BUCKET_SCHEME_V1,
            &[BucketValue::Int64(42), BucketValue::Utf8("b")],
            4,
        )
        .unwrap();
        assert_eq!(
            derive_target_buckets(&table, &full),
            Some(BTreeSet::from([expected_a, expected_b]))
        );
    }
}
