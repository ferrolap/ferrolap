use std::cmp::Ordering;
use std::ops::Not;

use ferrolap_common::ColumnId;

use crate::{
    CmpOp, ColumnStats, DataFileEntry, Precision, PruningMetrics, ScanPredicate, StatValue,
};

/// Whether a file can be skipped when applying a filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PruneResult {
    /// At least one row might satisfy the filter.
    Keep,
    /// No row can satisfy the filter.
    Prune,
}

/// Evaluates a predicate against file or manifest statistics.
///
/// SQL WHERE keeps only TRUE, so a file can be pruned when every possible
/// outcome is FALSE or NULL. If TRUE is still possible, the file is kept for
/// residual row filtering.
///
/// # Statistics requirements
///
/// Each column's statistics must cover the same row set counted by `num_rows`.
/// The `null_count` must be exact. Omit the column from `columns` if its
/// statistics are missing or unreliable, including when the null count is
/// unknown. A count of zero means the column has no NULLs.
/// Bounds must use the same comparison ordering as the actual predicate.
/// Set missing or unreliable bounds to `None`.
///
/// 只有一侧边界时（例如 C5 的 max 为 `None`）只用该侧裁剪，缺的一侧按无界
/// 处理（架构师 M4 Q6b 定案第 2 条）；单侧边界不能证明每行都满足。
pub fn evaluate_predicate(
    predicate: &ScanPredicate,
    columns: &[ColumnStats],
    num_rows: u64,
) -> PruneResult {
    if evaluate(predicate, columns, num_rows).can_true {
        PruneResult::Keep
    } else {
        PruneResult::Prune
    }
}

/// Applies conjunctive predicates and returns the selected files in input order.
///
/// Updates the file counts and bytes in `metrics`; manifest counts belong to
/// the caller. Totals saturate if they exceed the metric's integer capacity.
///
/// # Statistics requirements
///
/// For each file, column statistics must cover the same row set counted by
/// its `num_rows`, with exact `null_count` values. Omit missing or unreliable
/// column statistics from the file's `columns`. A count of zero means the
/// column has no NULLs. Bounds must use the same comparison ordering as the
/// actual predicates. Set missing or unreliable bounds to `None`.
pub fn prune_files<'a>(
    files: &'a [DataFileEntry],
    predicates: &[ScanPredicate],
    metrics: &mut PruningMetrics,
) -> Vec<&'a DataFileEntry> {
    metrics.files_before = u32::try_from(files.len()).unwrap_or(u32::MAX);
    metrics.bytes_before = 0;
    metrics.bytes_after = 0;
    let mut kept = Vec::new();
    for file in files {
        metrics.bytes_before = metrics.bytes_before.saturating_add(file.file_size);
        if predicates.iter().all(|predicate| {
            evaluate_predicate(predicate, &file.columns, file.num_rows) == PruneResult::Keep
        }) {
            metrics.bytes_after = metrics.bytes_after.saturating_add(file.file_size);
            kept.push(file);
        }
    }
    metrics.files_after = u32::try_from(kept.len()).unwrap_or(u32::MAX);
    kept
}

// A range describes possible row outcomes. Combining these independently
// overapproximates correlations between predicates on the same row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Truth {
    can_true: bool,
    can_false: bool,
    can_null: bool,
}

impl Truth {
    const TRUE: Self = Self::new(true, false, false);
    const FALSE: Self = Self::new(false, true, false);
    const NULL: Self = Self::new(false, false, true);
    const UNKNOWN: Self = Self::new(true, true, true);

    const fn new(can_true: bool, can_false: bool, can_null: bool) -> Self {
        Self {
            can_true,
            can_false,
            can_null,
        }
    }

    fn and(self, other: Self) -> Self {
        Self::new(
            self.can_true && other.can_true,
            self.can_false || other.can_false,
            self.can_null && (other.can_true || other.can_null) || other.can_null && self.can_true,
        )
    }

    fn or(self, other: Self) -> Self {
        !(!self).and(!other)
    }
}

impl Not for Truth {
    type Output = Self;

    fn not(self) -> Self {
        Self::new(self.can_false, self.can_true, self.can_null)
    }
}

fn evaluate(predicate: &ScanPredicate, columns: &[ColumnStats], num_rows: u64) -> Truth {
    use ScanPredicate::*;

    let column = |id: ColumnId| {
        columns
            .iter()
            .find(|stats| stats.column_id == id && stats.null_count <= num_rows)
    };
    let compare = |col, op, value: &StatValue| {
        if *value == StatValue::Null {
            return Truth::NULL;
        }
        column(col).map_or(Truth::UNKNOWN, |stats| {
            compare_column(stats, num_rows, op, value)
        })
    };

    match predicate {
        Compare { col, op, value } => compare(*col, *op, value),
        Between { col, low, high } => {
            compare(*col, CmpOp::GtEq, low).and(compare(*col, CmpOp::LtEq, high))
        }
        InList {
            col,
            values,
            negated,
        } => {
            let result = values.iter().fold(Truth::FALSE, |result, value| {
                result.or(compare(*col, CmpOp::Eq, value))
            });
            if *negated { !result } else { result }
        }
        IsNull { col, negated } => column(*col).map_or(Truth::UNKNOWN, |stats| {
            let result = Truth::new(stats.null_count > 0, stats.null_count < num_rows, false);
            if *negated { !result } else { result }
        }),
        StartsWith { col, .. } => {
            // Prefix matching is outside PredicateOps::mvp().
            if column(*col).is_some_and(|stats| stats.null_count == num_rows) {
                Truth::NULL
            } else {
                Truth::UNKNOWN
            }
        }
        And(predicates) => predicates.iter().fold(Truth::TRUE, |result, predicate| {
            result.and(evaluate(predicate, columns, num_rows))
        }),
        Or(predicates) => predicates.iter().fold(Truth::FALSE, |result, predicate| {
            result.or(evaluate(predicate, columns, num_rows))
        }),
        Not(predicate) => !evaluate(predicate, columns, num_rows),
        Runtime(_) => Truth::UNKNOWN,
    }
}

fn compare_column(stats: &ColumnStats, num_rows: u64, op: CmpOp, value: &StatValue) -> Truth {
    if stats.null_count == num_rows {
        return Truth::NULL;
    }
    // Inexact bounds (C4: `Utf8` of 61 bytes or more, possibly truncated) are
    // still valid bounds: a truncated min is <= the true min and a rounded-up
    // max is >= the true max. They can show that no row satisfies the
    // comparison, but never that every row does.
    let (min, max, exact) = match (stats.min_precision(), stats.max_precision()) {
        (Precision::Exact(min), Precision::Exact(max)) => (min, max, true),
        (
            Precision::Exact(min) | Precision::Inexact(min),
            Precision::Exact(max) | Precision::Inexact(max),
        ) => (min, max, false),
        (Precision::Exact(min) | Precision::Inexact(min), Precision::Absent) => {
            return compare_one_sided(stats, op, value, Bound::Lower(min));
        }
        (Precision::Absent, Precision::Exact(max) | Precision::Inexact(max)) => {
            return compare_one_sided(stats, op, value, Bound::Upper(max));
        }
        (Precision::Absent, Precision::Absent) => return Truth::UNKNOWN,
    };
    if !matches!(
        compare_values(min, max),
        Some(Ordering::Less | Ordering::Equal)
    ) {
        return Truth::UNKNOWN;
    }
    let Some((min, max)) = compare_values(min, value).zip(compare_values(max, value)) else {
        return Truth::UNKNOWN;
    };
    use Ordering::{Equal, Greater, Less};
    let (can_true, can_false) = match op {
        CmpOp::Eq => (min != Greater && max != Less, min != Equal || max != Equal),
        CmpOp::NotEq => (min != Equal || max != Equal, min != Greater && max != Less),
        CmpOp::Lt => (min == Less, max != Less),
        CmpOp::LtEq => (min != Greater, max == Greater),
        CmpOp::Gt => (max == Greater, min != Greater),
        CmpOp::GtEq => (max != Less, min == Less),
    };
    let (can_true, can_false) = if exact {
        (can_true, can_false)
    } else {
        // `min == max == value` on inexact bounds does not mean every row
        // equals `value`.
        (can_true || op == CmpOp::NotEq, true)
    };
    // 无 has_nan：F64 边界不能证明「每行都满足」。NotEq 在 min == max == value
    // 时不得判不满足，否则会错跳可能夹有 NaN 的文件（IEEE 下 NaN <> x 为真）。
    let (can_true, can_false) = if matches!(value, StatValue::F64(_)) {
        (can_true || op == CmpOp::NotEq, true)
    } else {
        (can_true, can_false)
    };
    Truth::new(can_true, can_false, stats.null_count > 0)
}

/// 只有一侧边界时保留的那一侧。
enum Bound<'a> {
    /// 只有下界（例如 C5：进位后不是合法 UTF-8，max 为 `None`）。
    Lower(&'a StatValue),
    /// 只有上界。
    Upper(&'a StatValue),
}

/// 单侧裁剪（架构师 M4 Q6b 定案第 2 条）：缺的一侧按无界处理。
///
/// 保留的一侧必须是真实边界：精确边界，或 C4 截断后的字符串（截断的 min
/// 不大于真实 min，进位的 max 不小于真实 max），并与执行器用同一种比较方式
/// （[`compare_values`] 只比较同类值，类型不同时不裁剪）。单侧边界只能证明
/// 「没有行满足」，不能证明「每行都满足」，所以 `can_false` 一律为真。
fn compare_one_sided(stats: &ColumnStats, op: CmpOp, value: &StatValue, bound: Bound<'_>) -> Truth {
    use Ordering::{Greater, Less};
    let can_true = match bound {
        Bound::Lower(min) => {
            let Some(order) = compare_values(min, value) else {
                return Truth::UNKNOWN;
            };
            match op {
                CmpOp::Eq | CmpOp::LtEq => order != Greater,
                CmpOp::Lt => order == Less,
                CmpOp::NotEq | CmpOp::Gt | CmpOp::GtEq => true,
            }
        }
        Bound::Upper(max) => {
            let Some(order) = compare_values(max, value) else {
                return Truth::UNKNOWN;
            };
            match op {
                CmpOp::Eq | CmpOp::GtEq => order != Less,
                CmpOp::Gt => order == Greater,
                CmpOp::NotEq | CmpOp::Lt | CmpOp::LtEq => true,
            }
        }
    };
    Truth::new(can_true, true, stats.null_count > 0)
}

fn compare_values(left: &StatValue, right: &StatValue) -> Option<Ordering> {
    use StatValue::*;

    match (left, right) {
        (Bool(left), Bool(right)) => Some(left.cmp(right)),
        (Int64(left), Int64(right)) => Some(left.cmp(right)),
        (Utf8(left), Utf8(right)) => Some(left.cmp(right)),
        (Bytes(left), Bytes(right)) => Some(left.cmp(right)),
        (Decimal(left), Decimal(right)) => compare_decimals(left, right),
        // 与 storage-columnar `stats::compare_f64_bits` 相同：IEEE 数值序，
        // 任一侧是 NaN 则不可比。
        (F64(left), F64(right)) => f64::from_bits(*left).partial_cmp(&f64::from_bits(*right)),
        _ => None,
    }
}

// Decimal values are plain base-ten text. Compare normalized magnitudes
// without imposing a precision limit or rounding through a floating type.
fn compare_decimals(left: &str, right: &str) -> Option<Ordering> {
    fn parts(value: &str) -> Option<(bool, &str, &str)> {
        let (negative, digits) = match value.as_bytes().first()? {
            b'-' => (true, &value[1..]),
            b'+' => (false, &value[1..]),
            _ => (false, value),
        };
        let (integer, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        if (integer.is_empty() && fraction.is_empty())
            || !integer
                .bytes()
                .chain(fraction.bytes())
                .all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        let integer = integer.trim_start_matches('0');
        let fraction = fraction.trim_end_matches('0');
        Some((
            negative && !(integer.is_empty() && fraction.is_empty()),
            integer,
            fraction,
        ))
    }

    let (left_negative, left_int, left_frac) = parts(left)?;
    let (right_negative, right_int, right_frac) = parts(right)?;
    let magnitude = left_int
        .len()
        .cmp(&right_int.len())
        .then_with(|| left_int.cmp(right_int))
        .then_with(|| left_frac.cmp(right_frac));
    Some(match (left_negative, right_negative) {
        (true, true) => magnitude.reverse(),
        (false, false) => magnitude,
        _ => right_negative.cmp(&left_negative),
    })
}

#[cfg(test)]
mod tests {
    use ferrolap_types::BUCKET_SCHEME_V1;

    use super::*;
    use crate::{PredicateOps, SegmentFormatId};

    const COL: ColumnId = ColumnId(1);
    const ROWS: u64 = 2;

    fn stats(min: StatValue, max: StatValue, null_count: u64) -> ColumnStats {
        ColumnStats {
            column_id: COL,
            min: (min != StatValue::Null).then_some(min),
            max: (max != StatValue::Null).then_some(max),
            null_count,
            uncompressed_bytes: 0,
            ndv_sketch: None,
        }
    }

    fn singleton(value: StatValue, null_count: u64) -> ColumnStats {
        stats(value.clone(), value, null_count)
    }

    fn comparison(op: CmpOp, value: StatValue) -> ScanPredicate {
        ScanPredicate::Compare {
            col: COL,
            op,
            value,
        }
    }

    fn integer(op: CmpOp, value: i64) -> ScanPredicate {
        comparison(op, StatValue::Int64(value))
    }

    fn between(low: StatValue, high: StatValue) -> ScanPredicate {
        ScanPredicate::Between {
            col: COL,
            low,
            high,
        }
    }

    fn in_list(values: Vec<StatValue>, negated: bool) -> ScanPredicate {
        ScanPredicate::InList {
            col: COL,
            values,
            negated,
        }
    }

    /// 架构师 M4 Q6b 定案第 2 条：缺一侧边界时只用另一侧裁剪，缺的一侧按
    /// 无界处理；单侧边界永远不能证明「每行都满足」。
    #[test]
    fn one_sided_bounds_prune_only_from_the_present_side() {
        use CmpOp::*;
        use PruneResult::{Keep, Prune};
        use StatValue::{Int64, Null, Utf8};

        let eval = |columns: &[ColumnStats], predicate: &ScanPredicate| {
            evaluate_predicate(predicate, columns, ROWS)
        };
        // 只有 min = 10（max 为 None，C5）：取值范围 [10, +∞)。
        let lower = [stats(Int64(10), Null, 0)];
        for (predicate, expected) in [
            (integer(Eq, 9), Prune),
            (integer(Eq, 10), Keep),
            (integer(Eq, 1_000), Keep),
            (integer(Lt, 10), Prune),
            (integer(Lt, 11), Keep),
            (integer(LtEq, 9), Prune),
            (integer(LtEq, 10), Keep),
            (integer(Gt, 1_000), Keep),
            (integer(GtEq, 1_000), Keep),
            (integer(NotEq, 10), Keep),
            (between(Int64(1), Int64(9)), Prune),
            (between(Int64(1), Int64(10)), Keep),
            (between(Int64(500), Int64(600)), Keep),
            (in_list(vec![Int64(1), Int64(9)], false), Prune),
            (in_list(vec![Int64(1), Int64(99)], false), Keep),
            // NOT IN 与 NOT 都不能靠单侧边界证明全部不满足。
            (in_list(vec![Int64(10)], true), Keep),
            (ScanPredicate::Not(Box::new(integer(GtEq, 10))), Keep),
        ] {
            assert_eq!(
                eval(&lower, &predicate),
                expected,
                "min only: {predicate:?}"
            );
        }
        // 只有 max = 10：取值范围 (-∞, 10]。
        let upper = [stats(Null, Int64(10), 0)];
        for (predicate, expected) in [
            (integer(Eq, 11), Prune),
            (integer(Eq, 10), Keep),
            (integer(Eq, -1_000), Keep),
            (integer(Gt, 10), Prune),
            (integer(Gt, 9), Keep),
            (integer(GtEq, 11), Prune),
            (integer(GtEq, 10), Keep),
            (integer(Lt, -1_000), Keep),
            (integer(LtEq, -1_000), Keep),
            (between(Int64(11), Int64(20)), Prune),
            (between(Int64(-5), Int64(-1)), Keep),
            (in_list(vec![Int64(11), Int64(12)], false), Prune),
            (in_list(vec![Int64(11), Int64(-3)], false), Keep),
        ] {
            assert_eq!(
                eval(&upper, &predicate),
                expected,
                "max only: {predicate:?}"
            );
        }
        // 截断（不精确，C4）的字符串 min 仍是有效下界。
        let truncated = "\u{7f}".repeat(64);
        let inexact = [stats(Utf8(truncated.clone()), Null, 0)];
        assert_eq!(
            inexact[0].min_precision(),
            Precision::Inexact(&Utf8(truncated.clone()))
        );
        for (predicate, expected) in [
            (comparison(Lt, Utf8("\u{7f}".into())), Prune),
            (comparison(Eq, Utf8("a".into())), Prune),
            (comparison(LtEq, Utf8(truncated.clone())), Keep),
            (comparison(Eq, Utf8("\u{7f}".repeat(70))), Keep),
            (comparison(Gt, Utf8("\u{7f}".repeat(90))), Keep),
        ] {
            assert_eq!(eval(&inexact, &predicate), expected, "{predicate:?}");
        }
        // 类型不同的常量不裁剪；NULL 计数照常参与。
        assert_eq!(eval(&lower, &comparison(Eq, Utf8("x".into()))), Keep);
        let with_nulls = [stats(Int64(10), Null, 1)];
        assert_eq!(
            eval(
                &with_nulls,
                &ScanPredicate::IsNull {
                    col: COL,
                    negated: false
                }
            ),
            Keep
        );
        assert_eq!(eval(&with_nulls, &integer(Lt, 10)), Prune);
        // 含 NULL 的文件上的 NOT IN：单侧边界不能证明全部不满足，保留；列表
        // 含 NULL 时 `x NOT IN (..., NULL)` 对任何行都不为真（三值逻辑），
        // 裁掉是正确的，与单侧边界无关。
        assert_eq!(eval(&with_nulls, &in_list(vec![Int64(1)], true)), Keep);
        assert_eq!(
            eval(&with_nulls, &in_list(vec![Int64(10), Null], true)),
            Prune
        );
        // 负 Decimal 的单侧边界沿用数值比较（-10.5 < -10.25 < -10）。
        use StatValue::Decimal;
        let decimal_lower = [stats(Decimal("-10.25".into()), Null, 0)];
        let decimal_upper = [stats(Null, Decimal("-10.25".into()), 0)];
        for (columns, op, operand, expected) in [
            (&decimal_lower, Lt, "-10.25", Prune),
            (&decimal_lower, LtEq, "-10.5", Prune),
            (&decimal_lower, Eq, "-10.250", Keep),
            (&decimal_lower, LtEq, "-10.25", Keep),
            (&decimal_lower, Gt, "-1000", Keep),
            (&decimal_upper, Gt, "-10.25", Prune),
            (&decimal_upper, GtEq, "-10", Prune),
            (&decimal_upper, Eq, "-10.2500", Keep),
            (&decimal_upper, GtEq, "-10.5", Keep),
            (&decimal_upper, Lt, "1000", Keep),
        ] {
            let predicate = comparison(op, Decimal(operand.into()));
            assert_eq!(eval(columns, &predicate), expected, "{predicate:?}");
        }
    }

    #[test]
    fn mvp_predicate_pruning_matrix() {
        use CmpOp::*;
        use PruneResult::{Keep, Prune};
        use ScanPredicate::{And, IsNull, Not, Or};
        use StatValue::{Int64, Null};

        assert_eq!(
            PredicateOps::mvp(),
            PredicateOps {
                compare: true,
                between: true,
                in_list: true,
                is_null: true,
                boolean: true
            }
        );
        let full = [singleton(Int64(5), 0)];
        let mixed = [singleton(Int64(5), 1)];
        let all_null = [singleton(Null, ROWS)];
        let mut cases: Vec<_> = [
            (Eq, 5, 6),
            (NotEq, 6, 5),
            (Lt, 6, 5),
            (LtEq, 5, 4),
            (Gt, 4, 5),
            (GtEq, 5, 6),
        ]
        .into_iter()
        .map(|(op, hit, miss)| (integer(op, hit), integer(op, miss), comparison(op, Null)))
        .collect();
        cases.extend([
            (
                between(Int64(5), Int64(6)),
                between(Int64(6), Int64(8)),
                between(Null, Int64(6)),
            ),
            (
                in_list(vec![Int64(5), Int64(7)], false),
                in_list(vec![Int64(6)], false),
                in_list(vec![Null], false),
            ),
            (
                in_list(vec![Int64(6)], true),
                in_list(vec![Int64(5), Int64(7)], true),
                in_list(vec![Int64(6), Null], true),
            ),
            (
                And(vec![integer(Eq, 5), integer(Gt, 4)]),
                And(vec![integer(Eq, 5), integer(Gt, 5)]),
                And(vec![integer(Eq, 5), comparison(Eq, Null)]),
            ),
            (
                Or(vec![integer(Eq, 6), integer(Eq, 5)]),
                Or(vec![integer(Eq, 6), integer(Eq, 4)]),
                Or(vec![integer(Eq, 6), comparison(Eq, Null)]),
            ),
            (
                Not(Box::new(integer(Eq, 6))),
                Not(Box::new(integer(Eq, 5))),
                Not(Box::new(comparison(Eq, Null))),
            ),
        ]);

        for (hit, miss, null_literal) in cases {
            for (predicate, columns, expected) in [
                (&hit, full.as_slice(), Keep),
                (&miss, full.as_slice(), Prune),
                (&miss, &[], Keep),
                (&hit, all_null.as_slice(), Prune),
                (&miss, all_null.as_slice(), Prune),
                (&hit, mixed.as_slice(), Keep),
                (&miss, mixed.as_slice(), Prune),
                (&null_literal, full.as_slice(), Prune),
                (&null_literal, mixed.as_slice(), Prune),
            ] {
                assert_eq!(
                    evaluate_predicate(predicate, columns, ROWS),
                    expected,
                    "{predicate:?} with {columns:?}"
                );
            }
        }

        for (columns, expected) in [
            (full.as_slice(), [Prune, Keep]),
            (&[], [Keep, Keep]),
            (all_null.as_slice(), [Keep, Prune]),
            (mixed.as_slice(), [Keep, Keep]),
        ] {
            for (negated, expected) in [false, true].into_iter().zip(expected) {
                let predicate = IsNull { col: COL, negated };
                assert_eq!(evaluate_predicate(&predicate, columns, ROWS), expected);
            }
        }
    }

    #[test]
    fn boolean_three_valued_truth_tables() {
        use ScanPredicate::{And, Not, Or};
        use Truth as T;

        let columns = [
            singleton(StatValue::Int64(5), 0),
            ColumnStats {
                column_id: ColumnId(2),
                ..singleton(StatValue::Null, ROWS)
            },
        ];
        let predicates = [
            integer(CmpOp::Eq, 5),
            integer(CmpOp::Eq, 6),
            ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(5),
            },
        ];
        let and = [
            [T::TRUE, T::FALSE, T::NULL],
            [T::FALSE, T::FALSE, T::FALSE],
            [T::NULL, T::FALSE, T::NULL],
        ];
        let or = [
            [T::TRUE, T::TRUE, T::TRUE],
            [T::TRUE, T::FALSE, T::NULL],
            [T::TRUE, T::NULL, T::NULL],
        ];
        for (i, left) in predicates.iter().enumerate() {
            assert_eq!(
                evaluate(&Not(Box::new(left.clone())), &columns, ROWS),
                [T::FALSE, T::TRUE, T::NULL][i]
            );
            for (j, right) in predicates.iter().enumerate() {
                assert_eq!(
                    evaluate(&And(vec![left.clone(), right.clone()]), &columns, ROWS),
                    and[i][j]
                );
                assert_eq!(
                    evaluate(&Or(vec![left.clone(), right.clone()]), &columns, ROWS),
                    or[i][j]
                );
            }
        }
        let runtime = ScanPredicate::Runtime(1);
        assert_eq!(evaluate(&runtime, &columns, ROWS), T::UNKNOWN);
        assert_eq!(
            evaluate(&Not(Box::new(runtime)), &columns, ROWS),
            T::UNKNOWN
        );
        assert_eq!(evaluate(&And(vec![]), &columns, ROWS), T::TRUE);
        assert_eq!(evaluate(&Or(vec![]), &columns, ROWS), T::FALSE);
    }

    #[test]
    fn null_literals_follow_sql_three_valued_logic() {
        use PruneResult::{Keep, Prune};
        use ScanPredicate::Not;
        use StatValue::{Int64, Null};

        let columns = [singleton(Int64(7), 0)];
        for (predicate, truth, negated_truth, negated_pruning) in [
            (between(Null, Int64(7)), Truth::NULL, Truth::NULL, Prune),
            (between(Int64(7), Null), Truth::NULL, Truth::NULL, Prune),
            (between(Null, Int64(6)), Truth::FALSE, Truth::TRUE, Keep),
            (between(Int64(8), Null), Truth::FALSE, Truth::TRUE, Keep),
        ] {
            assert_eq!(evaluate(&predicate, &columns, ROWS), truth, "{predicate:?}");
            assert_eq!(evaluate_predicate(&predicate, &columns, ROWS), Prune);
            let negated = Not(Box::new(predicate));
            assert_eq!(evaluate(&negated, &columns, ROWS), negated_truth);
            assert_eq!(
                evaluate_predicate(&negated, &columns, ROWS),
                negated_pruning
            );
            assert_eq!(evaluate_predicate(&negated, &[], ROWS), Keep);
        }

        let null_comparison = comparison(CmpOp::Eq, Null);
        for predicate in [null_comparison.clone(), Not(Box::new(null_comparison))] {
            assert_eq!(evaluate(&predicate, &[], ROWS), Truth::NULL);
            assert_eq!(evaluate_predicate(&predicate, &[], ROWS), Prune);
        }
    }

    #[test]
    fn comparisons_at_non_singleton_i64_extreme_bounds() {
        use CmpOp::*;
        use StatValue::Int64;

        let columns = [stats(Int64(i64::MIN), Int64(i64::MAX), 0)];
        let both = Truth::new(true, true, false);
        for (op, at_min, at_max) in [
            (Eq, both, both),
            (NotEq, both, both),
            (Lt, Truth::FALSE, both),
            (LtEq, both, Truth::TRUE),
            (Gt, both, Truth::FALSE),
            (GtEq, Truth::TRUE, both),
        ] {
            for (value, expected) in [(i64::MIN, at_min), (i64::MAX, at_max)] {
                assert_eq!(
                    evaluate(&integer(op, value), &columns, ROWS),
                    expected,
                    "{op:?} {value}"
                );
            }
        }
    }

    #[test]
    fn reversed_between_respects_range_uncertainty() {
        use PruneResult::{Keep, Prune};
        use StatValue::Int64;

        let predicate = between(Int64(8), Int64(6));
        let singleton = [singleton(Int64(7), 0)];
        let spanning = [stats(Int64(6), Int64(8), 0)];
        assert_eq!(evaluate_predicate(&predicate, &singleton, ROWS), Prune);
        assert_eq!(evaluate_predicate(&predicate, &spanning, ROWS), Keep);
        let negated = ScanPredicate::Not(Box::new(predicate));
        assert_eq!(evaluate_predicate(&negated, &singleton, ROWS), Keep);
    }

    #[test]
    fn empty_in_list_is_false_before_negation() {
        let all_null = [singleton(StatValue::Null, ROWS)];
        for columns in [&[][..], all_null.as_slice()] {
            assert_eq!(
                evaluate_predicate(&in_list(vec![], false), columns, ROWS),
                PruneResult::Prune
            );
            assert_eq!(
                evaluate_predicate(&in_list(vec![], true), columns, ROWS),
                PruneResult::Keep
            );
        }
    }

    #[test]
    fn starts_with_missing_stats_and_negation() {
        let predicate = ScanPredicate::StartsWith {
            col: COL,
            prefix: "a".into(),
        };
        let all_null = [singleton(StatValue::Null, ROWS)];
        for predicate in [predicate.clone(), ScanPredicate::Not(Box::new(predicate))] {
            assert_eq!(evaluate_predicate(&predicate, &[], ROWS), PruneResult::Keep);
            assert_eq!(
                evaluate_predicate(&predicate, &all_null, ROWS),
                PruneResult::Prune
            );
        }
    }

    #[test]
    fn unusable_bounds_keep_files_under_negation() {
        use StatValue::{Int64, Null, Utf8};

        let prefix = "a".repeat(61);
        let value = Utf8(format!("{prefix}🦀"));
        let rounded = Utf8(format!("{}b", "a".repeat(60)));
        for (column, value) in [
            (stats(Utf8(prefix.clone()), rounded, 0), value.clone()),
            (stats(Utf8(prefix.clone()), Null, 0), value),
            (singleton(Utf8(prefix.clone()), 0), Utf8(prefix)),
            (singleton(Int64(5), 0), Utf8("5".into())),
            (stats(Int64(6), Int64(5), 0), Int64(5)),
            (stats(Int64(5), Null, 0), Int64(5)),
            (singleton(Int64(5), ROWS + 1), Int64(5)),
        ] {
            let predicate = comparison(CmpOp::Eq, value);
            for predicate in [predicate.clone(), ScanPredicate::Not(Box::new(predicate))] {
                assert_eq!(
                    evaluate_predicate(&predicate, std::slice::from_ref(&column), ROWS),
                    PruneResult::Keep
                );
            }
        }
        let exact = singleton(Utf8("ab".into()), 0);
        assert_eq!(
            evaluate_predicate(&comparison(CmpOp::Eq, Utf8("abc".into())), &[exact], ROWS),
            PruneResult::Prune
        );
    }

    #[test]
    fn inexact_utf8_bounds_prune_but_never_prove_a_match() {
        use StatValue::Utf8;

        // C4: 61+ byte Utf8 bounds are possibly truncated (inexact). A file
        // whose bounds lie wholly on one side of the operand is still pruned.
        let low = Utf8("m".repeat(61));
        let high = Utf8(format!("{}n", "m".repeat(60)));
        let inexact = [stats(low.clone(), high.clone(), 0)];
        assert!(matches!(inexact[0].min_precision(), Precision::Inexact(_)));
        for (predicate, expected) in [
            (comparison(CmpOp::Eq, Utf8("a".into())), PruneResult::Prune),
            (comparison(CmpOp::Eq, Utf8("z".into())), PruneResult::Prune),
            (comparison(CmpOp::Lt, Utf8("m".into())), PruneResult::Prune),
            (comparison(CmpOp::Gt, Utf8("n".into())), PruneResult::Prune),
            (
                between(Utf8("a".into()), Utf8("b".into())),
                PruneResult::Prune,
            ),
            (comparison(CmpOp::Eq, low.clone()), PruneResult::Keep),
            (comparison(CmpOp::Gt, Utf8("m".into())), PruneResult::Keep),
        ] {
            assert_eq!(
                evaluate_predicate(&predicate, &inexact, ROWS),
                expected,
                "{predicate:?}"
            );
        }
        // Negative: inexact bounds never prove that every row matches, so a
        // negated comparison and `!=` keep the file where exact bounds prune.
        let same = Utf8("q".repeat(64));
        let inexact_singleton = [singleton(same.clone(), 0)];
        let short = Utf8("q".repeat(60));
        let exact_singleton = [singleton(short.clone(), 0)];
        for (columns, value, expected) in [
            (&inexact_singleton, same, PruneResult::Keep),
            (&exact_singleton, short, PruneResult::Prune),
        ] {
            let eq = comparison(CmpOp::Eq, value.clone());
            for predicate in [
                ScanPredicate::Not(Box::new(eq)),
                comparison(CmpOp::NotEq, value),
            ] {
                assert_eq!(
                    evaluate_predicate(&predicate, columns.as_slice(), ROWS),
                    expected,
                    "{predicate:?}"
                );
            }
        }
    }

    #[test]
    fn decimal_bounds_compare_at_full_precision() {
        use StatValue::Decimal;

        let bounds = [stats(Decimal("-10.001".into()), Decimal("-10".into()), 0)];
        for (operand, expected) in [
            ("-10.01", PruneResult::Prune),
            ("-010.0000", PruneResult::Keep),
            ("-10.0001", PruneResult::Keep),
            ("-9.999", PruneResult::Prune),
            ("unusable", PruneResult::Keep),
        ] {
            assert_eq!(
                evaluate_predicate(
                    &comparison(CmpOp::Eq, Decimal(operand.into())),
                    &bounds,
                    ROWS
                ),
                expected
            );
        }
        assert_eq!(compare_decimals("-0.00", "+0"), Some(Ordering::Equal));
        assert_eq!(
            compare_decimals(
                "100000000000000000000000000000000000001",
                "100000000000000000000000000000000000000"
            ),
            Some(Ordering::Greater)
        );
    }

    #[test]
    fn prune_files_preserves_order_and_updates_metrics() {
        let entry = |path: &str, file_size, columns| DataFileEntry {
            path: path.into(),
            format: SegmentFormatId::ParquetV0,
            bucket_id: 0,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            partition_id: None,
            num_rows: ROWS,
            file_size,
            footer_size: 0,
            created_ms: 0,
            columns,
            sort_key: vec![],
            deletion_vector: None,
        };
        let files = [
            entry("unknown", 3, vec![]),
            entry("pruned", 5, vec![singleton(StatValue::Int64(1), 0)]),
            entry("match", 7, vec![singleton(StatValue::Int64(2), 0)]),
        ];
        let mut metrics = PruningMetrics {
            manifests_before: 4,
            manifests_after: 3,
            ..Default::default()
        };
        assert_eq!(
            prune_files(
                &files,
                &[integer(CmpOp::Gt, 0), integer(CmpOp::Eq, 2)],
                &mut metrics
            ),
            vec![&files[0], &files[2]],
        );
        assert_eq!(
            metrics,
            PruningMetrics {
                manifests_before: 4,
                manifests_after: 3,
                files_before: 3,
                files_after: 2,
                bytes_before: 15,
                bytes_after: 10,
            }
        );
        assert_eq!(prune_files(&files, &[], &mut metrics).len(), 3);
        assert_eq!(metrics.bytes_after, 15);
        assert!(prune_files(&[], &[], &mut metrics).is_empty());
        assert_eq!(
            (
                metrics.files_before,
                metrics.files_after,
                metrics.bytes_before,
                metrics.bytes_after
            ),
            (0, 0, 0, 0)
        );
    }

    fn f64v(value: f64) -> StatValue {
        StatValue::F64(value.to_bits())
    }

    fn float_cmp(op: CmpOp, value: f64) -> ScanPredicate {
        comparison(op, f64v(value))
    }

    /// 门禁 B/C：F64 用 IEEE 数值序；无 has_nan 时 NotEq / NOT (=) / 否定 IN 保守保留。
    #[test]
    fn f64_bounds_use_numeric_order_and_keep_not_eq_conservative() {
        use CmpOp::*;
        use PruneResult::{Keep, Prune};

        let eval = |columns: &[ColumnStats], predicate: &ScanPredicate| {
            evaluate_predicate(predicate, columns, ROWS)
        };

        // 有限闭区间 [1, 10]。
        let finite = [stats(f64v(1.0), f64v(10.0), 0)];
        for (predicate, expected) in [
            (float_cmp(Eq, 0.0), Prune),
            (float_cmp(Eq, 5.0), Keep),
            (float_cmp(Eq, 11.0), Prune),
            (float_cmp(Lt, 1.0), Prune),
            (float_cmp(Lt, 1.5), Keep),
            (float_cmp(Gt, 10.0), Prune),
            (float_cmp(Gt, 9.0), Keep),
            (float_cmp(GtEq, 11.0), Prune),
            (float_cmp(LtEq, 0.0), Prune),
            (between(f64v(11.0), f64v(12.0)), Prune),
            (between(f64v(0.0), f64v(0.5)), Prune),
            (between(f64v(9.0), f64v(11.0)), Keep),
            (in_list(vec![f64v(0.0), f64v(11.0)], false), Prune),
            (in_list(vec![f64v(0.0), f64v(5.0)], false), Keep),
            // 浮点 <> / NOT (=) / 否定 IN：即使区间与常量不相交也须保留（可能有 NaN）。
            (float_cmp(NotEq, 5.0), Keep),
            (float_cmp(NotEq, 0.0), Keep),
            (ScanPredicate::Not(Box::new(float_cmp(Eq, 5.0))), Keep),
            (ScanPredicate::Not(Box::new(float_cmp(Eq, 0.0))), Keep),
            (in_list(vec![f64v(5.0)], true), Keep),
            (in_list(vec![f64v(0.0)], true), Keep),
        ] {
            assert_eq!(eval(&finite, &predicate), expected, "{predicate:?}");
        }

        // min == max == 5：等值可保留（不能证明没有 NaN）；不等于 5 也必须保留；
        // 等于区间外的有限值可裁。
        let same = [singleton(f64v(5.0), 0)];
        assert_eq!(eval(&same, &float_cmp(Eq, 5.0)), Keep);
        assert_eq!(eval(&same, &float_cmp(Eq, 6.0)), Prune);
        assert_eq!(eval(&same, &float_cmp(NotEq, 5.0)), Keep);
        assert_eq!(eval(&same, &float_cmp(NotEq, 6.0)), Keep);
        assert_eq!(
            eval(&same, &ScanPredicate::Not(Box::new(float_cmp(Eq, 5.0)))),
            Keep
        );
        assert_eq!(eval(&same, &in_list(vec![f64v(5.0)], true)), Keep);
        assert_eq!(eval(&same, &float_cmp(Lt, 0.0)), Prune);
        assert_eq!(eval(&same, &float_cmp(Gt, 5.0)), Prune);

        // ±0 数值相等：= 0 / = -0 保留；> -0 与 < +0 可裁。
        let zeros = [stats(f64v(-0.0), f64v(0.0), 0)];
        assert_eq!(eval(&zeros, &float_cmp(Eq, 0.0)), Keep);
        assert_eq!(eval(&zeros, &float_cmp(Eq, -0.0)), Keep);
        assert_eq!(eval(&zeros, &float_cmp(Gt, -0.0)), Prune);
        assert_eq!(eval(&zeros, &float_cmp(Lt, 0.0)), Prune);
        assert_eq!(eval(&zeros, &float_cmp(NotEq, 0.0)), Keep);

        // min = max = +Inf：col < 0 与 col > +Inf 可裁；= +Inf 保留；<> 保守。
        let pos_inf = [singleton(f64v(f64::INFINITY), 0)];
        assert_eq!(eval(&pos_inf, &float_cmp(Lt, 0.0)), Prune);
        assert_eq!(eval(&pos_inf, &float_cmp(Gt, f64::INFINITY)), Prune);
        assert_eq!(eval(&pos_inf, &float_cmp(Eq, f64::INFINITY)), Keep);
        assert_eq!(eval(&pos_inf, &float_cmp(NotEq, f64::INFINITY)), Keep);

        // min = max = -Inf：col > 0 与 col < -Inf 可裁。
        let neg_inf = [singleton(f64v(f64::NEG_INFINITY), 0)];
        assert_eq!(eval(&neg_inf, &float_cmp(Gt, 0.0)), Prune);
        assert_eq!(eval(&neg_inf, &float_cmp(Lt, f64::NEG_INFINITY)), Prune);
        assert_eq!(eval(&neg_inf, &float_cmp(Eq, f64::NEG_INFINITY)), Keep);

        // 次正规按有限值比较。
        let sub = f64::from_bits(1);
        let subnormal = [singleton(f64v(sub), 0)];
        assert_eq!(eval(&subnormal, &float_cmp(Eq, sub)), Keep);
        assert_eq!(eval(&subnormal, &float_cmp(Lt, 0.0)), Prune);
        assert_eq!(eval(&subnormal, &float_cmp(Gt, 1.0)), Prune);

        // min=max=None 且 null_count < num_rows：不得推断为全 NaN，比较一律保留。
        let all_nan = [stats(StatValue::Null, StatValue::Null, 0)];
        assert_eq!(all_nan[0].min, None);
        assert_eq!(all_nan[0].max, None);
        for predicate in [
            float_cmp(Eq, 0.0),
            float_cmp(Gt, 0.0),
            float_cmp(NotEq, 0.0),
            float_cmp(Eq, f64::NAN),
        ] {
            assert_eq!(eval(&all_nan, &predicate), Keep, "{predicate:?}");
        }
        // 整列全 NULL 仍按 null_count 裁掉比较谓词。
        let all_null = [stats(StatValue::Null, StatValue::Null, ROWS)];
        assert_eq!(eval(&all_null, &float_cmp(Eq, 1.0)), Prune);
        assert_eq!(eval(&all_null, &float_cmp(NotEq, 1.0)), Prune);

        // 单侧边界：与 Q6b 相同，缺的一侧按无界；NotEq 仍保守。
        let lower = [stats(f64v(10.0), StatValue::Null, 0)];
        assert_eq!(eval(&lower, &float_cmp(Eq, 9.0)), Prune);
        assert_eq!(eval(&lower, &float_cmp(Eq, 11.0)), Keep);
        assert_eq!(eval(&lower, &float_cmp(Lt, 10.0)), Prune);
        assert_eq!(eval(&lower, &float_cmp(Gt, 100.0)), Keep);
        assert_eq!(eval(&lower, &float_cmp(NotEq, 10.0)), Keep);
        let upper = [stats(StatValue::Null, f64v(10.0), 0)];
        assert_eq!(eval(&upper, &float_cmp(Eq, 11.0)), Prune);
        assert_eq!(eval(&upper, &float_cmp(Gt, 10.0)), Prune);
        assert_eq!(eval(&upper, &float_cmp(Lt, -100.0)), Keep);
        assert_eq!(eval(&upper, &float_cmp(NotEq, 10.0)), Keep);

        // 异型 StatValue 不可比，不裁。
        assert_eq!(eval(&finite, &integer(Eq, 5)), Keep);
        assert_eq!(
            eval(&finite, &comparison(Eq, StatValue::Int64(1_000))),
            Keep
        );

        // 谓词里的 NaN 位型不可比，保守保留（常量提升路径不应写出 NaN）。
        let nan = StatValue::F64(f64::NAN.to_bits());
        assert_eq!(eval(&finite, &comparison(Eq, nan.clone())), Keep);
        assert_eq!(eval(&same, &comparison(NotEq, nan)), Keep);

        // 数值序：-Inf < 次正规 < 有限 < +Inf；-0 == +0。
        assert_eq!(
            compare_values(&f64v(f64::NEG_INFINITY), &f64v(sub)),
            Some(Ordering::Less)
        );
        assert_eq!(
            compare_values(&f64v(-0.0), &f64v(0.0)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            compare_values(&f64v(1.0), &f64v(f64::INFINITY)),
            Some(Ordering::Less)
        );
        assert_eq!(compare_values(&f64v(f64::NAN), &f64v(1.0)), None);
        assert_eq!(compare_values(&f64v(1.0), &StatValue::Int64(1)), None);
    }
}
