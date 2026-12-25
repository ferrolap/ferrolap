//! Distributed operator helpers executed on compute fragments (S1-E2).
//!
//! These are not test-only utilities: leaf fragments run [`partial_group_sum_i64`]
//! / filters before shuffle; hash-partition consumers run [`merge_group_sums_i64`]
//! or [`hash_join_i64`] after receiving their partition.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use ferrolap_common::{Error, ErrorKind, Result};

use crate::distributed::shuffle::hash_partition_batch;

/// Schema of a partial / final group-sum batch: `grp`, `sum`, `cnt`.
pub fn group_sum_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, true),
        Field::new("sum", DataType::Int64, true),
        Field::new("cnt", DataType::Int64, false),
    ]))
}

/// Local (leaf-side) GROUP BY `group_col` + SUM(`sum_col`) over Int64 columns.
pub fn partial_group_sum_i64(
    batch: &RecordBatch,
    group_col: usize,
    sum_col: usize,
) -> Result<RecordBatch> {
    if group_col >= batch.num_columns() || sum_col >= batch.num_columns() {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "group/sum column out of range",
        ));
    }
    let groups = batch
        .column(group_col)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "group col must be Int64"))?;
    let values = batch
        .column(sum_col)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "sum col must be Int64"))?;

    // SQL SUM 语义：NULL 值不计入求和，但该行仍属于所在分组。分组内 SUM 列全为
    // NULL 时，分组保留且 SUM 输出 NULL（sum 为 None），不能丢弃该分组。
    // 求和溢出时按单机语义做二补码回绕（wrapping_add）；模 2^64 加法满足结合律与
    // 交换律，因此分片与合并顺序不影响结果。
    let mut acc: BTreeMap<Option<i64>, (Option<i64>, i64)> = BTreeMap::new();
    for i in 0..batch.num_rows() {
        let key = if groups.is_null(i) {
            None
        } else {
            Some(groups.value(i))
        };
        let entry = acc.entry(key).or_insert((None, 0));
        if values.is_null(i) {
            continue;
        }
        entry.0 = Some(entry.0.unwrap_or(0).wrapping_add(values.value(i)));
        entry.1 = entry.1.saturating_add(1);
    }
    group_sum_batch_from_map(&acc)
}

fn group_sum_batch_from_map(
    acc: &BTreeMap<Option<i64>, (Option<i64>, i64)>,
) -> Result<RecordBatch> {
    let mut grps = Vec::with_capacity(acc.len());
    let mut sums = Vec::with_capacity(acc.len());
    let mut cnts = Vec::with_capacity(acc.len());
    for (k, (sum, cnt)) in acc {
        grps.push(*k);
        sums.push(*sum);
        cnts.push(*cnt);
    }
    RecordBatch::try_new(
        group_sum_schema(),
        vec![
            Arc::new(Int64Array::from(grps)),
            Arc::new(Int64Array::from(sums)),
            Arc::new(Int64Array::from(cnts)),
        ],
    )
    .map_err(|err| Error::internal(format!("build group-sum batch: {err}")))
}

/// Final merge of partial group-sum batches (same schema as [`group_sum_schema`]).
pub fn merge_group_sums_i64(batches: &[RecordBatch]) -> Result<RecordBatch> {
    let mut acc: BTreeMap<Option<i64>, (Option<i64>, i64)> = BTreeMap::new();
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::internal("partial grp col"))?;
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::internal("partial sum col"))?;
        let cnts = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::internal("partial cnt col"))?;
        for i in 0..batch.num_rows() {
            let key = if groups.is_null(i) {
                None
            } else {
                Some(groups.value(i))
            };
            let cnt = cnts.value(i);
            let entry = acc.entry(key).or_insert((None, 0));
            // partial 的 sum 为 NULL 表示该分片内此分组没有非 NULL 值；只有出现非 NULL
            // 的 partial 时合并结果才非 NULL。
            if !sums.is_null(i) {
                entry.0 = Some(entry.0.unwrap_or(0).wrapping_add(sums.value(i)));
            }
            entry.1 = entry.1.saturating_add(cnt);
        }
    }
    group_sum_batch_from_map(&acc)
}

/// Apply partial group-sum to every batch, concatenating empty-safe.
pub fn partial_group_sum_batches(
    batches: &[RecordBatch],
    group_col: usize,
    sum_col: usize,
) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        out.push(partial_group_sum_i64(batch, group_col, sum_col)?);
    }
    Ok(out)
}

/// Equi-join on Int64 key columns; output schema = left cols + right cols
/// (right key column omitted to avoid duplicate).
pub fn hash_join_i64(
    left: &RecordBatch,
    right: &RecordBatch,
    left_key: usize,
    right_key: usize,
) -> Result<RecordBatch> {
    if left_key >= left.num_columns() || right_key >= right.num_columns() {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "join key out of range",
        ));
    }
    let lkeys = left
        .column(left_key)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "left key must be Int64"))?;
    let rkeys = right
        .column(right_key)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "right key must be Int64"))?;

    let mut index: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
    for i in 0..right.num_rows() {
        if rkeys.is_null(i) {
            continue;
        }
        index.entry(rkeys.value(i)).or_default().push(i);
    }

    let mut out_fields = left.schema().fields().iter().cloned().collect::<Vec<_>>();
    for (i, field) in right.schema().fields().iter().enumerate() {
        if i == right_key {
            continue;
        }
        out_fields.push(field.clone());
    }
    let out_schema = Arc::new(Schema::new(out_fields));

    if left.num_rows() == 0 || right.num_rows() == 0 {
        return Ok(RecordBatch::new_empty(out_schema));
    }

    // Build row indices for take.
    let mut left_rows: Vec<u32> = Vec::new();
    let mut right_rows: Vec<u32> = Vec::new();
    for li in 0..left.num_rows() {
        if lkeys.is_null(li) {
            continue;
        }
        if let Some(matches) = index.get(&lkeys.value(li)) {
            for &ri in matches {
                left_rows.push(li as u32);
                right_rows.push(ri as u32);
            }
        }
    }
    if left_rows.is_empty() {
        return Ok(RecordBatch::new_empty(out_schema));
    }

    let left_idx = datafusion::arrow::array::UInt32Array::from(left_rows);
    let right_idx = datafusion::arrow::array::UInt32Array::from(right_rows);
    let mut columns = Vec::new();
    for col in left.columns() {
        columns.push(
            datafusion::arrow::compute::take(col.as_ref(), &left_idx, None)
                .map_err(|err| Error::internal(format!("join take left: {err}")))?,
        );
    }
    for (i, col) in right.columns().iter().enumerate() {
        if i == right_key {
            continue;
        }
        columns.push(
            datafusion::arrow::compute::take(col.as_ref(), &right_idx, None)
                .map_err(|err| Error::internal(format!("join take right: {err}")))?,
        );
    }
    RecordBatch::try_new(out_schema, columns)
        .map_err(|err| Error::internal(format!("join batch: {err}")))
}

/// Hash-partition each batch and return `partitions` lists of batches.
pub fn partition_batches(
    batches: &[RecordBatch],
    key_columns: &[usize],
    partitions: u32,
    scheme: u32,
) -> Result<Vec<Vec<RecordBatch>>> {
    let mut out: Vec<Vec<RecordBatch>> = (0..partitions as usize).map(|_| Vec::new()).collect();
    for batch in batches {
        let parts = hash_partition_batch(batch, key_columns, partitions, scheme)?;
        for (p, part) in parts.into_iter().enumerate() {
            if part.num_rows() > 0 {
                out[p].push(part);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(grps: Vec<Option<i64>>, vals: Vec<Option<i64>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, true),
            Field::new("val", DataType::Int64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(grps)),
                Arc::new(Int64Array::from(vals)),
            ],
        )
        .unwrap()
    }

    fn rows(batch: &RecordBatch) -> Vec<(Option<i64>, Option<i64>, i64)> {
        let g = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let s = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let c = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        (0..batch.num_rows())
            .map(|i| {
                (
                    if g.is_null(i) { None } else { Some(g.value(i)) },
                    if s.is_null(i) { None } else { Some(s.value(i)) },
                    c.value(i),
                )
            })
            .collect()
    }

    /// partial 聚合在 i64 溢出时按单机语义回绕，而不是饱和到边界。
    #[test]
    fn partial_group_sum_wraps_on_i64_overflow() {
        let b = input(
            vec![Some(1), Some(1), Some(2), Some(2), Some(3), Some(3)],
            vec![
                Some(i64::MAX),
                Some(10),
                Some(i64::MIN),
                Some(-10),
                Some(i64::MAX),
                Some(i64::MAX),
            ],
        );
        let got = partial_group_sum_i64(&b, 0, 1).unwrap();
        assert_eq!(
            rows(&got),
            vec![
                (Some(1), Some(i64::MAX.wrapping_add(10)), 2),
                (Some(2), Some(i64::MIN.wrapping_add(-10)), 2),
                (Some(3), Some(i64::MAX.wrapping_add(i64::MAX)), 2),
            ]
        );
        assert_eq!(i64::MAX.wrapping_add(10), -9223372036854775799);
        assert_eq!(i64::MIN.wrapping_add(-10), 9223372036854775798);
    }

    /// 各分片 partial 自身不溢出，合并时才溢出：merge 同样回绕。
    #[test]
    fn merge_group_sums_wraps_on_i64_overflow() {
        let p1 = partial_group_sum_i64(
            &input(
                vec![Some(1), Some(2), Some(3)],
                vec![Some(i64::MAX), Some(i64::MIN), Some(i64::MAX)],
            ),
            0,
            1,
        )
        .unwrap();
        let p2 = partial_group_sum_i64(
            &input(vec![Some(1), Some(2)], vec![Some(4), Some(-4)]),
            0,
            1,
        )
        .unwrap();
        let p3 = partial_group_sum_i64(
            &input(
                vec![Some(1), Some(2), Some(3), Some(4)],
                vec![Some(6), Some(-6), Some(i64::MAX), None],
            ),
            0,
            1,
        )
        .unwrap();
        // 先确认各 partial 自身没有溢出。
        assert_eq!(rows(&p1)[0].1, Some(i64::MAX));
        let merged = merge_group_sums_i64(&[p1.clone(), p2.clone(), p3.clone()]).unwrap();
        assert_eq!(
            rows(&merged),
            vec![
                (Some(1), Some(-9223372036854775799), 3),
                (Some(2), Some(9223372036854775798), 3),
                (Some(3), Some(-2), 2),
                // 全 NULL 分组：合并后仍保留且 SUM 为 NULL。
                (Some(4), None, 0),
            ]
        );
        // 合并顺序不影响回绕结果。
        let reordered = merge_group_sums_i64(&[p3, p1, p2]).unwrap();
        assert_eq!(rows(&reordered), rows(&merged));
    }
}
