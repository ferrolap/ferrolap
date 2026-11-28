//! Write-time file statistics (storage design §5.3, §8.6).
//!
//! Covered columns follow Q10: sort-key columns, every fixed-width numeric /
//! date column, and the first 32 string columns. The `stats_columns` table
//! property is not represented in `TableMeta` yet, so it cannot override the
//! default set.
//!
//! String bounds are cut to at most 64 UTF-8 bytes on a code-point boundary.
//! A cut `min` is the prefix. A cut `max` is rounded up by treating the prefix
//! as an unsigned big-endian integer and adding one to the last byte with
//! carry; if every byte is `0xFF`, or the rounded bytes are not UTF-8, `max`
//! is `None` (no upper bound). NDV sketches are `ferrolap-stats` HLL bytes
//! (`lg_k` = 12) and are opaque to `storage-api`.

use std::cmp::Ordering;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute;
use arrow::datatypes::{
    DataType, Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    TimeUnit, TimestampMicrosecondType,
};
use ferrolap_catalog::TableMeta;
use ferrolap_common::{ColumnId, Error, Result};
use ferrolap_storage_api::{ColumnRange, ColumnStats, StatValue};
use ferrolap_types::LogicalType;

/// Maximum byte length of a stored string bound (storage Q10).
pub(crate) const STRING_STAT_MAX_BYTES: usize = 64;
/// Number of leading string columns covered by default (storage Q10).
const MAX_STRING_STAT_COLUMNS: usize = 32;

/// Positions (schema order) of the columns that carry statistics.
pub(crate) fn covered_columns(table: &TableMeta) -> Vec<usize> {
    let mut strings = 0usize;
    let mut covered = Vec::new();
    for (index, column) in table.columns.iter().enumerate() {
        let sort_key = table.clustering_key.contains(&column.id);
        let fixed = matches!(
            column.logical_type,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Int
                | LogicalType::BigInt
                | LogicalType::Float32
                | LogicalType::Float64
                | LogicalType::Decimal { .. }
                | LogicalType::Date
                | LogicalType::Datetime
        );
        let string = matches!(
            column.logical_type,
            LogicalType::Char { .. } | LogicalType::Varchar { .. } | LogicalType::String
        );
        let string_slot = string && strings < MAX_STRING_STAT_COLUMNS;
        if string {
            strings += 1;
        }
        if sort_key || fixed || string_slot {
            covered.push(index);
        }
    }
    covered
}

/// Statistics of one column over all rows of a data file.
///
/// `uncompressed_bytes` comes from the written Parquet column chunks.
pub(crate) fn column_stats(
    column_id: ColumnId,
    array: &ArrayRef,
    uncompressed_bytes: u64,
) -> Result<ColumnStats> {
    let (min, max) = bounds(array)?;
    let mut values = Vec::with_capacity(array.len() - array.null_count());
    let mut scratch = Vec::new();
    for row in 0..array.len() {
        if ferrolap_types::bucket_value_at(array.as_ref(), row)?.encode_v1(&mut scratch) {
            values.push(scratch.clone());
        }
    }
    Ok(ColumnStats {
        column_id,
        min,
        max,
        null_count: array.null_count() as u64,
        uncompressed_bytes,
        ndv_sketch: Some(ferrolap_stats::encode_ndv(values)?),
    })
}

fn bounds(array: &ArrayRef) -> Result<(Option<StatValue>, Option<StatValue>)> {
    if array.null_count() == array.len() {
        return Ok((None, None));
    }
    let int =
        |min: Option<i64>, max: Option<i64>| (min.map(StatValue::Int64), max.map(StatValue::Int64));
    Ok(match array.data_type() {
        DataType::Boolean => {
            let array = array.as_boolean();
            (
                compute::min_boolean(array).map(StatValue::Bool),
                compute::max_boolean(array).map(StatValue::Bool),
            )
        }
        DataType::Int8 => {
            let array = array.as_primitive::<Int8Type>();
            int(
                compute::min(array).map(i64::from),
                compute::max(array).map(i64::from),
            )
        }
        DataType::Int16 => {
            let array = array.as_primitive::<Int16Type>();
            int(
                compute::min(array).map(i64::from),
                compute::max(array).map(i64::from),
            )
        }
        DataType::Int32 => {
            let array = array.as_primitive::<Int32Type>();
            int(
                compute::min(array).map(i64::from),
                compute::max(array).map(i64::from),
            )
        }
        DataType::Int64 => {
            let array = array.as_primitive::<Int64Type>();
            int(compute::min(array), compute::max(array))
        }
        // Arrow physical value: days since the Unix epoch.
        DataType::Date32 => {
            let array = array.as_primitive::<Date32Type>();
            int(
                compute::min(array).map(i64::from),
                compute::max(array).map(i64::from),
            )
        }
        // Arrow physical value: microseconds since the Unix epoch.
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            let array = array.as_primitive::<TimestampMicrosecondType>();
            int(compute::min(array), compute::max(array))
        }
        DataType::Float32 => {
            let array = array.as_primitive::<Float32Type>();
            float_bounds(array.iter().flatten().map(f64::from))
        }
        DataType::Float64 => {
            let array = array.as_primitive::<Float64Type>();
            float_bounds(array.iter().flatten())
        }
        DataType::Decimal128(_, scale) => {
            let array = array.as_primitive::<arrow::datatypes::Decimal128Type>();
            (
                compute::min(array).map(|value| StatValue::Decimal(format_decimal(value, *scale))),
                compute::max(array).map(|value| StatValue::Decimal(format_decimal(value, *scale))),
            )
        }
        DataType::Utf8 => {
            let array = array.as_string::<i32>();
            (
                compute::min_string(array).map(truncate_min_utf8),
                compute::max_string(array).and_then(truncate_max_utf8),
            )
        }
        DataType::Binary => {
            let array = array.as_binary::<i32>();
            let min = compute::min_binary(array);
            let max = compute::max_binary(array);
            // `StatValue::Bytes` has no precision marker, so a cut binary
            // bound would read back as exact. Store bounds only when exact.
            if min.is_some_and(|v| v.len() > STRING_STAT_MAX_BYTES)
                || max.is_some_and(|v| v.len() > STRING_STAT_MAX_BYTES)
            {
                (None, None)
            } else {
                (
                    min.map(|v| StatValue::Bytes(v.to_vec())),
                    max.map(|v| StatValue::Bytes(v.to_vec())),
                )
            }
        }
        other => {
            return Err(Error::unsupported(format!(
                "columnar statistics do not support Arrow type {other}"
            )));
        }
    })
}

/// Plain base-ten text with exactly `scale` fractional digits.
pub(crate) fn format_decimal(value: i128, scale: i8) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let mut text = if scale <= 0 {
        let mut text = digits;
        if text != "0" {
            text.extend(std::iter::repeat_n('0', usize::from(scale.unsigned_abs())));
        }
        text
    } else {
        let scale = scale as usize;
        let padded = format!("{digits:0>width$}", width = scale + 1);
        let (integer, fraction) = padded.split_at(padded.len() - scale);
        format!("{integer}.{fraction}")
    };
    if negative {
        text.insert(0, '-');
    }
    text
}

fn utf8_prefix(value: &str) -> &str {
    let mut end = STRING_STAT_MAX_BYTES.min(value.len());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

pub(crate) fn truncate_min_utf8(value: &str) -> StatValue {
    StatValue::Utf8(utf8_prefix(value).to_owned())
}

pub(crate) fn truncate_max_utf8(value: &str) -> Option<StatValue> {
    if value.len() <= STRING_STAT_MAX_BYTES {
        return Some(StatValue::Utf8(value.to_owned()));
    }
    let mut bytes = utf8_prefix(value).as_bytes().to_vec();
    let mut index = bytes.len();
    loop {
        if index == 0 {
            // Every byte was 0xFF: no finite upper bound.
            return None;
        }
        index -= 1;
        if bytes[index] == 0xFF {
            bytes[index] = 0;
        } else {
            bytes[index] += 1;
            break;
        }
    }
    String::from_utf8(bytes).ok().map(StatValue::Utf8)
}

fn compare(left: &StatValue, right: &StatValue) -> Option<Ordering> {
    match (left, right) {
        (StatValue::Bool(a), StatValue::Bool(b)) => Some(a.cmp(b)),
        (StatValue::Int64(a), StatValue::Int64(b)) => Some(a.cmp(b)),
        (StatValue::Utf8(a), StatValue::Utf8(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (StatValue::Bytes(a), StatValue::Bytes(b)) => Some(a.cmp(b)),
        (StatValue::Decimal(a), StatValue::Decimal(b)) => {
            Some(decimal_units(a)?.cmp(&decimal_units(b)?))
        }
        (StatValue::F64(a), StatValue::F64(b)) => compare_f64_bits(*a, *b),
        _ => None,
    }
}

/// 从 Arrow 数组收集 FLOAT/DOUBLE 的 min/max。NaN 排除在外；无剩余值则两端为 None。
fn float_bounds(values: impl Iterator<Item = f64>) -> (Option<StatValue>, Option<StatValue>) {
    let mut min_bits: Option<u64> = None;
    let mut max_bits: Option<u64> = None;
    for value in values {
        if value.is_nan() {
            continue;
        }
        let bits = value.to_bits();
        min_bits = Some(match min_bits {
            None => bits,
            Some(current) => pick_f64_bound(current, bits, Ordering::Less),
        });
        max_bits = Some(match max_bits {
            None => bits,
            Some(current) => pick_f64_bound(current, bits, Ordering::Greater),
        });
    }
    (min_bits.map(StatValue::F64), max_bits.map(StatValue::F64))
}

/// IEEE-754 数值序（不是位型序）：`-Inf < 有限 < +Inf`，`-0.0 == +0.0`。
/// 任一端是 NaN 则不可比。
fn compare_f64_bits(left: u64, right: u64) -> Option<Ordering> {
    f64::from_bits(left).partial_cmp(&f64::from_bits(right))
}

/// `keep == Less` 取数值更小者，零值优先 `-0.0`；`keep == Greater` 取数值更大者，零值优先 `+0.0`。
fn pick_f64_bound(current: u64, candidate: u64, keep: Ordering) -> u64 {
    match compare_f64_bits(candidate, current) {
        Some(order) if order == keep => candidate,
        Some(Ordering::Equal) => prefer_signed_zero(current, candidate, keep),
        Some(_) => current,
        None => current,
    }
}

/// 数值相等且均为 0 时：min 优先 `-0.0`，max 优先 `+0.0`。
fn prefer_signed_zero(current: u64, candidate: u64, keep: Ordering) -> u64 {
    let current_f = f64::from_bits(current);
    let candidate_f = f64::from_bits(candidate);
    if current_f != 0.0 || candidate_f != 0.0 {
        return current;
    }
    match keep {
        Ordering::Less => {
            if current_f.is_sign_negative() || candidate_f.is_sign_negative() {
                (-0.0f64).to_bits()
            } else {
                0.0f64.to_bits()
            }
        }
        Ordering::Greater => {
            if current_f.is_sign_positive() || candidate_f.is_sign_positive() {
                0.0f64.to_bits()
            } else {
                (-0.0f64).to_bits()
            }
        }
        Ordering::Equal => current,
    }
}

/// Unscaled integer of a decimal written by [`format_decimal`] (same column,
/// same scale).
fn decimal_units(text: &str) -> Option<i128> {
    text.replace('.', "").parse().ok()
}

/// One input to [`merge_stats`]: a file's or Manifest's rows and statistics.
pub(crate) struct StatsPart<'a> {
    pub num_rows: u64,
    pub columns: &'a [ColumnStats],
}

/// Merge per-column statistics across files of one Manifest.
///
/// A part whose column has non-NULL values but no bound makes the merged
/// bound unknown. All-NULL parts do not contribute bounds.
pub(crate) fn merge_stats(
    column_ids: &[ColumnId],
    parts: &[StatsPart<'_>],
) -> Result<Vec<ColumnStats>> {
    let mut merged = Vec::with_capacity(column_ids.len());
    for &column_id in column_ids {
        let mut min: Option<StatValue> = None;
        let mut max: Option<StatValue> = None;
        let mut min_known = true;
        let mut max_known = true;
        let mut null_count = 0u64;
        let mut uncompressed_bytes = 0u64;
        let mut sketches = Vec::new();
        let mut sketch_known = true;
        let mut present = false;
        for part in parts {
            let Some(stats) = part
                .columns
                .iter()
                .find(|stats| stats.column_id == column_id)
            else {
                min_known = false;
                max_known = false;
                sketch_known = false;
                continue;
            };
            present = true;
            null_count = null_count.saturating_add(stats.null_count);
            uncompressed_bytes = uncompressed_bytes.saturating_add(stats.uncompressed_bytes);
            match &stats.ndv_sketch {
                Some(sketch) if !sketch.is_empty() => sketches.push(sketch.clone()),
                _ => sketch_known = false,
            }
            if stats.null_count >= part.num_rows {
                continue;
            }
            merge_bound(&mut min, &mut min_known, stats.min.as_ref(), Ordering::Less);
            merge_bound(
                &mut max,
                &mut max_known,
                stats.max.as_ref(),
                Ordering::Greater,
            );
        }
        if !present {
            continue;
        }
        let ndv_sketch = if sketch_known && !sketches.is_empty() {
            Some(ferrolap_stats::merge_ndv(&sketches)?)
        } else {
            None
        };
        merged.push(ColumnStats {
            column_id,
            min: if min_known { min } else { None },
            max: if max_known { max } else { None },
            null_count,
            uncompressed_bytes,
            ndv_sketch,
        });
    }
    Ok(merged)
}

fn is_f64_nan(value: &StatValue) -> bool {
    matches!(value, StatValue::F64(bits) if f64::from_bits(*bits).is_nan())
}

fn merge_bound(
    acc: &mut Option<StatValue>,
    known: &mut bool,
    value: Option<&StatValue>,
    keep: Ordering,
) {
    if !*known {
        return;
    }
    let Some(value) = value else {
        *known = false;
        return;
    };
    // 边界中不应出现 NaN；若出现，该侧合并后变为未知。
    if is_f64_nan(value) {
        *known = false;
        return;
    }
    match acc {
        None => *acc = Some(value.clone()),
        Some(current) => match compare(value, current) {
            Some(order) if order == keep => *acc = Some(value.clone()),
            Some(Ordering::Equal) => {
                if let (StatValue::F64(current_bits), StatValue::F64(value_bits)) = (current, value)
                {
                    *acc = Some(StatValue::F64(prefer_signed_zero(
                        *current_bits,
                        *value_bits,
                        keep,
                    )));
                }
            }
            Some(_) => {}
            None => *known = false,
        },
    }
}

/// Manifest-level ranges for the sort-key columns (storage design §5.3).
pub(crate) fn sort_key_ranges(sort_key: &[ColumnId], merged: &[ColumnStats]) -> Vec<ColumnRange> {
    sort_key
        .iter()
        .filter_map(|id| merged.iter().find(|stats| stats.column_id == *id))
        .map(|stats| ColumnRange {
            column_id: stats.column_id,
            min: stats.min.clone(),
            max: stats.max.clone(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::ArrayRef;
    use ferrolap_common::ColumnId;

    #[test]
    fn short_strings_are_exact() {
        assert_eq!(truncate_min_utf8("abc"), StatValue::Utf8("abc".into()));
        assert_eq!(
            truncate_max_utf8("abc"),
            Some(StatValue::Utf8("abc".into()))
        );
        let exactly = "a".repeat(64);
        assert_eq!(
            truncate_max_utf8(&exactly),
            Some(StatValue::Utf8(exactly.clone()))
        );
    }

    #[test]
    fn long_strings_cut_on_code_point_and_round_max_up() {
        // 21 three-byte characters = 63 bytes, then one more starts at byte 63.
        let value = format!("{}{}", "雪".repeat(21), "雪雪");
        let StatValue::Utf8(min) = truncate_min_utf8(&value) else {
            panic!()
        };
        assert_eq!(min.len(), 63);
        assert!(min.as_bytes() <= value.as_bytes());
        let StatValue::Utf8(max) = truncate_max_utf8(&value).unwrap() else {
            panic!()
        };
        assert_eq!(max.len(), 63);
        assert!(max.as_bytes() > value.as_bytes());
        let long = format!("{}zz", "a".repeat(64));
        let StatValue::Utf8(max) = truncate_max_utf8(&long).unwrap() else {
            panic!()
        };
        assert_eq!(max, format!("{}b", "a".repeat(63)));
    }

    #[test]
    fn round_up_that_is_not_utf8_is_unbounded() {
        // 0x7F + 1 = 0x80 is not UTF-8 on its own: record no upper bound
        // rather than a wrong one. (Valid UTF-8 never contains 0xFF, so the
        // all-0xFF case cannot occur for strings.)
        let value = "\u{7f}".repeat(70);
        assert_eq!(truncate_max_utf8(&value), None);
        // "¿" is C2 BF; the carry gives C2 C0, which is not UTF-8 either.
        let value = format!("{}¿zz", "a".repeat(62));
        assert_eq!(truncate_max_utf8(&value), None);
        assert_eq!(
            truncate_min_utf8(&value),
            StatValue::Utf8(format!("{}¿", "a".repeat(62)))
        );
        let value = format!("{}a", "b".repeat(70));
        let StatValue::Utf8(max) = truncate_max_utf8(&value).unwrap() else {
            panic!()
        };
        assert_eq!(max, format!("{}c", "b".repeat(63)));
    }

    #[test]
    fn decimal_text_keeps_scale() {
        assert_eq!(format_decimal(12345, 2), "123.45");
        assert_eq!(format_decimal(-5, 3), "-0.005");
        assert_eq!(format_decimal(7, 0), "7");
        assert_eq!(format_decimal(7, -2), "700");
        assert_eq!(
            compare(
                &StatValue::Decimal("-0.005".into()),
                &StatValue::Decimal("1.000".into())
            ),
            Some(Ordering::Less)
        );
    }

    fn f64_val(value: f64) -> StatValue {
        StatValue::F64(value.to_bits())
    }

    fn float_array_f32(values: Vec<Option<f32>>) -> ArrayRef {
        std::sync::Arc::new(arrow::array::Float32Array::from(values))
    }

    fn float_array_f64(values: Vec<Option<f64>>) -> ArrayRef {
        std::sync::Arc::new(arrow::array::Float64Array::from(values))
    }

    #[test]
    fn float_bounds_follow_q10_numeric_order_and_signed_zero() {
        let pos0 = 0.0f64;
        let neg0 = -0.0f64;
        assert_eq!(
            bounds(&float_array_f64(vec![
                Some(1.0),
                Some(pos0),
                Some(neg0),
                Some(2.0)
            ]))
            .unwrap(),
            (Some(f64_val(neg0)), Some(f64_val(2.0)))
        );
        assert_eq!(
            bounds(&float_array_f64(vec![Some(pos0), Some(neg0)])).unwrap(),
            (Some(f64_val(neg0)), Some(f64_val(pos0)))
        );
        assert_eq!(
            bounds(&float_array_f64(vec![Some(neg0)])).unwrap(),
            (Some(f64_val(neg0)), Some(f64_val(neg0)))
        );
        assert_eq!(
            bounds(&float_array_f64(vec![Some(-1.0), Some(neg0), Some(pos0)])).unwrap(),
            (Some(f64_val(-1.0)), Some(f64_val(pos0)))
        );
        assert_eq!(
            bounds(&float_array_f64(vec![
                Some(f64::NEG_INFINITY),
                Some(-1.0),
                Some(f64::INFINITY)
            ]))
            .unwrap(),
            (
                Some(f64_val(f64::NEG_INFINITY)),
                Some(f64_val(f64::INFINITY))
            )
        );
        let sub = f64::from_bits(1);
        assert_eq!(
            bounds(&float_array_f64(vec![Some(sub), Some(1.0)])).unwrap(),
            (Some(StatValue::F64(1)), Some(f64_val(1.0)))
        );
        assert_ne!(f64_val(pos0), f64_val(neg0));
        assert_eq!(
            compare(&f64_val(neg0), &f64_val(pos0)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare(&f64_val(f64::NEG_INFINITY), &f64_val(f64::INFINITY)),
            Some(Ordering::Less)
        );
    }

    #[test]
    fn nan_is_excluded_from_float_bounds() {
        assert_eq!(
            bounds(&float_array_f64(vec![
                Some(f64::NAN),
                Some(1.0),
                Some(f64::NAN)
            ]))
            .unwrap(),
            (Some(f64_val(1.0)), Some(f64_val(1.0)))
        );
        assert_eq!(
            bounds(&float_array_f64(vec![Some(f64::NAN), Some(f64::NAN)])).unwrap(),
            (None, None)
        );
        assert_eq!(
            bounds(&float_array_f64(vec![Some(f64::NAN), None])).unwrap(),
            (None, None)
        );
        // 全 NULL 仍为 None（与全 NaN 同一表示，靠 null_count 区分）。
        assert_eq!(
            bounds(&float_array_f64(vec![None, None])).unwrap(),
            (None, None)
        );
    }

    #[test]
    fn float32_is_promoted_then_encoded_like_double() {
        let pos0 = 0.0f32;
        let neg0 = -0.0f32;
        let sub32 = f32::from_bits(1);
        assert_eq!(
            bounds(&float_array_f32(vec![Some(1.0)])).unwrap(),
            (Some(f64_val(f64::from(1.0f32))), Some(f64_val(1.0)))
        );
        assert_eq!(
            bounds(&float_array_f32(vec![Some(pos0), Some(neg0)])).unwrap(),
            (Some(f64_val(-0.0)), Some(f64_val(0.0)))
        );
        assert_eq!(
            bounds(&float_array_f32(vec![
                Some(f32::NEG_INFINITY),
                Some(f32::INFINITY)
            ]))
            .unwrap(),
            (
                Some(f64_val(f64::NEG_INFINITY)),
                Some(f64_val(f64::INFINITY))
            )
        );
        let promoted_sub = f64::from(sub32).to_bits();
        assert_eq!(
            bounds(&float_array_f32(vec![Some(sub32)])).unwrap(),
            (
                Some(StatValue::F64(promoted_sub)),
                Some(StatValue::F64(promoted_sub))
            )
        );
        assert_eq!(
            bounds(&float_array_f32(vec![Some(f32::NAN), Some(2.0), None])).unwrap(),
            (Some(f64_val(2.0)), Some(f64_val(2.0)))
        );
        assert_eq!(
            bounds(&float_array_f32(vec![Some(f32::NAN), None])).unwrap(),
            (None, None)
        );
    }

    fn part_f64(
        rows: u64,
        min: Option<StatValue>,
        max: Option<StatValue>,
        nulls: u64,
    ) -> (u64, ColumnStats) {
        (
            rows,
            ColumnStats {
                column_id: ColumnId(1),
                min,
                max,
                null_count: nulls,
                uncompressed_bytes: 8,
                ndv_sketch: None,
            },
        )
    }

    #[test]
    fn merge_stats_uses_numeric_order_and_signed_zero_for_f64() {
        let left = part_f64(2, Some(f64_val(-0.0)), Some(f64_val(1.0)), 0);
        let right = part_f64(2, Some(f64_val(0.0)), Some(f64_val(2.0)), 0);
        let parts = [
            StatsPart {
                num_rows: left.0,
                columns: std::slice::from_ref(&left.1),
            },
            StatsPart {
                num_rows: right.0,
                columns: std::slice::from_ref(&right.1),
            },
        ];
        let merged = merge_stats(&[ColumnId(1)], &parts).unwrap();
        assert_eq!(merged[0].min, Some(f64_val(-0.0)));
        assert_eq!(merged[0].max, Some(f64_val(2.0)));

        let only_zeros_a = part_f64(1, Some(f64_val(0.0)), Some(f64_val(-0.0)), 0);
        let only_zeros_b = part_f64(1, Some(f64_val(-0.0)), Some(f64_val(0.0)), 0);
        let parts = [
            StatsPart {
                num_rows: only_zeros_a.0,
                columns: std::slice::from_ref(&only_zeros_a.1),
            },
            StatsPart {
                num_rows: only_zeros_b.0,
                columns: std::slice::from_ref(&only_zeros_b.1),
            },
        ];
        let merged = merge_stats(&[ColumnId(1)], &parts).unwrap();
        assert_eq!(merged[0].min, Some(f64_val(-0.0)));
        assert_eq!(merged[0].max, Some(f64_val(0.0)));

        // 边界中出现 NaN：比较不可比，合并后边界变为未知。
        let nan = StatValue::F64(0x7ff8_0000_0000_0000);
        // 仅一个输入、且只有 min 为 NaN 时：min 变为未知，max 仍保留。
        let one_sided = part_f64(1, Some(nan.clone()), Some(f64_val(2.0)), 0);
        let parts = [StatsPart {
            num_rows: one_sided.0,
            columns: std::slice::from_ref(&one_sided.1),
        }];
        let merged = merge_stats(&[ColumnId(1)], &parts).unwrap();
        assert_eq!(merged[0].min, None);
        assert_eq!(merged[0].max, Some(f64_val(2.0)));

        let only_nan = part_f64(1, Some(nan.clone()), Some(nan.clone()), 0);
        let parts = [StatsPart {
            num_rows: only_nan.0,
            columns: std::slice::from_ref(&only_nan.1),
        }];
        let merged = merge_stats(&[ColumnId(1)], &parts).unwrap();
        assert_eq!((merged[0].min.clone(), merged[0].max.clone()), (None, None));

        let with_nan = part_f64(1, Some(nan.clone()), Some(nan), 0);
        let finite = part_f64(1, Some(f64_val(1.0)), Some(f64_val(2.0)), 0);
        let parts = [
            StatsPart {
                num_rows: with_nan.0,
                columns: std::slice::from_ref(&with_nan.1),
            },
            StatsPart {
                num_rows: finite.0,
                columns: std::slice::from_ref(&finite.1),
            },
        ];
        let merged = merge_stats(&[ColumnId(1)], &parts).unwrap();
        assert_eq!((merged[0].min.clone(), merged[0].max.clone()), (None, None));

        // 与其它变体不可比。
        let mixed = part_f64(1, Some(StatValue::Int64(1)), Some(StatValue::Int64(2)), 0);
        let parts = [
            StatsPart {
                num_rows: finite.0,
                columns: std::slice::from_ref(&finite.1),
            },
            StatsPart {
                num_rows: mixed.0,
                columns: std::slice::from_ref(&mixed.1),
            },
        ];
        let merged = merge_stats(&[ColumnId(1)], &parts).unwrap();
        assert_eq!((merged[0].min.clone(), merged[0].max.clone()), (None, None));
    }
}
