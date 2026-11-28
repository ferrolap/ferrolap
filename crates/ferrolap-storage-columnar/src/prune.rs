//! Scan planning: multi-level pruning (storage design §8.3) and file groups
//! (§9.5).
//!
//! Levels, all on statistics already held by the bound `ResolvedSnapshot`
//! (no data-file IO): bucket → Manifest (`ManifestRef.buckets` and merged
//! column statistics) → data file (`ColumnStats`). Row group / page / Bloom
//! pruning belongs to the Parquet reader.
//!
//! Every level is conservative: a file is skipped only when no row of it can
//! satisfy the conjunctive predicates; anything undecidable is kept and the
//! residual filter above the scan does the exact work.
//!
//! Rules frozen by the architect ruling on PR #65:
//! - C1: bucket pruning converts each constant to the distribution column's
//!   *declared* type first and then hashes it through
//!   `ferrolap_types::bucket_id`; a constant that does not convert losslessly
//!   disables bucket pruning for the scan.
//! - C2 / Q6b：FLOAT / DOUBLE 虽然按 Q10 写出 min/max，但文件级裁剪仍关闭，只使用它们的
//!   NULL 计数（见 `strip_floats`）。
//! - C3: DATE / DATETIME bounds are `Int64` days / microseconds; the IR
//!   constant must already use the same unit.
//! - C4: `Utf8` bounds of 61 bytes or more are inexact: they prune but never
//!   prove a match (`ferrolap_storage_api::evaluate_predicate`) and are not
//!   MIN/MAX results (`ColumnStats::aggregate_min` / `aggregate_max`).
//! - C5: a `None` max is unbounded and does not prune upward.
//!
//! 单侧裁剪（架构师 M4 Q6b 定案第 2 条，M4 Q7 实现于
//! `ferrolap_storage_api::evaluate_predicate`）：统计缺 max 时只用 min 裁剪，
//! 缺 min 时只用 max 裁剪，缺的一侧按无界处理。前提是保留的一侧是真实边界
//! （精确边界，或 C4 截断后的字符串：截断的 min 仍是有效下界），且与执行器
//! 用同一种比较方式（同类 `StatValue` 之间比较，类型不同时不裁剪）。单侧边界
//! 只能证明没有行满足，不能证明每行都满足。FLOAT / DOUBLE 仍按 C2 不用
//! min/max（见 `strip_floats`），NULL 计数照常使用。谓词仍按 `Inexact` 下推、
//! 保留精确过滤；有残余过滤时不把 `LIMIT` 传给扫描。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::{Duration, UNIX_EPOCH};

use ferrolap_catalog::{BucketScheme, TableMeta};
use ferrolap_common::{ColumnId, Error, Result};
use ferrolap_storage_api::{
    CmpOp, ColumnStats, DataFileEntry, FileColumnStats, ManifestKind, PlannedFile, Precision,
    PruneResult, PruningMetrics, PushdownKind, ResolvedSnapshot, ScanPlan, ScanPredicate,
    ScanRequest, SegmentFormatId, StatValue, TableScanStats, evaluate_predicate,
};
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, LogicalType, bucket_id};

use crate::stats::{StatsPart, merge_stats};

/// Upper bound on the distribution-key combinations hashed for one scan;
/// beyond it bucket pruning is skipped (the scan stays correct).
pub(crate) const MAX_BUCKET_KEYS: usize = 4096;

/// A planned scan: the [`ScanPlan`] and the selected files in read order.
pub(crate) struct PlannedScan {
    pub plan: ScanPlan,
    pub files: Vec<DataFileEntry>,
}

/// Plan a scan of `bound` for `req` (multi-level pruning + file groups).
pub(crate) fn plan_scan(
    table: &TableMeta,
    bound: &ResolvedSnapshot,
    req: &ScanRequest,
) -> Result<PlannedScan> {
    plan_scan_inner(table, bound, req, true)
}

/// 只做多级裁剪，返回保留的文件（读取顺序），不构造文件分组。
///
/// 逐文件读取路径用它：段格式与对象路径在读到该文件时才校验，
/// `LIMIT` 提前满足时不会因后面的文件报错。
pub(crate) fn pruned_files(
    table: &TableMeta,
    bound: &ResolvedSnapshot,
    req: &ScanRequest,
) -> Result<Vec<DataFileEntry>> {
    Ok(plan_scan_inner(table, bound, req, false)?.files)
}

fn plan_scan_inner(
    table: &TableMeta,
    bound: &ResolvedSnapshot,
    req: &ScanRequest,
    build_groups: bool,
) -> Result<PlannedScan> {
    let floats: HashSet<ColumnId> = table
        .columns
        .iter()
        .filter(|column| {
            matches!(
                column.logical_type,
                LogicalType::Float32 | LogicalType::Float64
            )
        })
        .map(|column| column.id)
        .collect();
    // Buckets named by the caller (scheduler splits) always restrict the
    // scan; buckets derived from predicates (C1) only apply to files hashed
    // with the table's scheme.
    let requested: Option<BTreeSet<u32>> = req
        .buckets
        .as_ref()
        .map(|buckets| buckets.iter().copied().collect());
    let derived = derive_buckets(table, &req.predicates);
    let in_buckets = |bucket: u32, version: u32| {
        requested
            .as_ref()
            .is_none_or(|buckets| buckets.contains(&bucket))
            && (version != table.bucket_scheme_version
                || derived
                    .as_ref()
                    .is_none_or(|buckets| buckets.contains(&bucket)))
    };
    let mut pruning = PruningMetrics::default();
    let mut manifests_before = 0usize;
    let mut manifests_after = 0usize;
    let mut files_before = 0usize;
    let mut kept: Vec<DataFileEntry> = Vec::new();
    for (index, manifest) in bound.manifests.iter().enumerate() {
        if manifest.kind != ManifestKind::ColumnSegment {
            continue;
        }
        manifests_before += 1;
        files_before += manifest.files.len();
        for file in &manifest.files {
            pruning.bytes_before = pruning.bytes_before.saturating_add(file.file_size);
        }
        // Manifest level, only when the reference lines up with the decoded
        // Manifest; otherwise go straight to the files.
        if let Some(reference) = bound
            .snapshot
            .manifests
            .get(index)
            .filter(|reference| reference_matches(reference, manifest))
        {
            let version = manifest
                .files
                .first()
                .map_or(table.bucket_scheme_version, |file| {
                    file.bucket_scheme_version
                });
            // The summary is trusted only when it covers every file's bucket
            // (a summary that disagrees with the file list falls back to the
            // file level).
            if !reference.buckets.is_empty()
                && manifest.files.iter().all(|file| {
                    file.bucket_scheme_version == version
                        && reference.buckets.contains(&file.bucket_id)
                })
                && reference
                    .buckets
                    .iter()
                    .all(|bucket| !in_buckets(*bucket, version))
            {
                continue;
            }
            let columns = manifest_columns(&reference.columns, &manifest.files, &floats);
            if !keeps(&req.predicates, &columns, reference.num_rows) {
                continue;
            }
        }
        manifests_after += 1;
        for file in &manifest.files {
            if !in_buckets(file.bucket_id, file.bucket_scheme_version) {
                continue;
            }
            // 只在裁剪判断时去掉浮点边界；保留的文件仍带写入的 min/max。
            let columns = strip_floats(&file.columns, &floats);
            if keeps(&req.predicates, &columns, file.num_rows) {
                kept.push(file.clone());
            }
        }
    }
    pruning.manifests_before = saturate(manifests_before);
    pruning.manifests_after = saturate(manifests_after);
    pruning.files_before = saturate(files_before);
    pruning.files_after = saturate(kept.len());
    pruning.bytes_after = kept
        .iter()
        .fold(0u64, |sum, file| sum.saturating_add(file.file_size));

    let rows = kept
        .iter()
        .fold(0u64, |sum, file| sum.saturating_add(file.num_rows));
    let column_ids: Vec<ColumnId> = table.columns.iter().map(|column| column.id).collect();
    let parts: Vec<StatsPart<'_>> = kept
        .iter()
        .map(|file| StatsPart {
            num_rows: file.num_rows,
            columns: &file.columns,
        })
        .collect();
    let columns = merge_stats(&column_ids, &parts)?;
    let exact = req.predicates.is_empty();
    let statistics = TableScanStats {
        // Rows of the selected files; with predicates the residual filter
        // drops more, so the estimate is inexact.
        est_rows: if exact {
            Precision::Exact(rows)
        } else {
            Precision::Inexact(rows)
        },
        bytes: Precision::Exact(pruning.bytes_after),
        columns,
    };
    // S2: a predicate is reported as used only when some file carries the
    // statistics it needs, or it selected the buckets.
    let mut bounded: HashSet<ColumnId> = HashSet::new();
    let mut counted: HashSet<ColumnId> = HashSet::new();
    for manifest in &bound.manifests {
        if manifest.kind != ManifestKind::ColumnSegment {
            continue;
        }
        for file in &manifest.files {
            for stats in &file.columns {
                counted.insert(stats.column_id);
                if !floats.contains(&stats.column_id)
                    && (stats.min.is_some() || stats.max.is_some())
                {
                    bounded.insert(stats.column_id);
                }
            }
        }
    }
    let hash_columns: HashSet<ColumnId> = match (&table.bucket_scheme, &derived) {
        (BucketScheme::Hash { columns, .. }, Some(_)) => columns.iter().copied().collect(),
        _ => HashSet::new(),
    };
    let stats = UsableStats {
        bounded: &bounded,
        counted: &counted,
        hash_columns: &hash_columns,
    };
    let pushdown = req
        .predicates
        .iter()
        .map(|predicate| {
            if stats.usable(predicate) {
                PushdownKind::Inexact
            } else {
                PushdownKind::Unsupported
            }
        })
        .collect();
    let file_groups = if build_groups {
        group_by_bucket(&kept, req.target_partitions)?
    } else {
        Vec::new()
    };
    Ok(PlannedScan {
        plan: ScanPlan {
            file_groups,
            statistics,
            pruning,
            pushdown,
            agg_result: None,
            output_order: None,
        },
        files: kept,
    })
}

/// Whether a `ManifestRef` describes the decoded Manifest at the same index.
fn reference_matches(
    reference: &ferrolap_storage_api::ManifestRef,
    manifest: &ferrolap_storage_api::Manifest,
) -> bool {
    reference.kind == manifest.kind
        && usize::try_from(reference.num_files).is_ok_and(|files| files == manifest.files.len())
        && reference.num_rows
            == manifest
                .files
                .iter()
                .fold(0u64, |sum, file| sum.saturating_add(file.num_rows))
}

fn saturate(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}

fn keeps(predicates: &[ScanPredicate], columns: &[ColumnStats], num_rows: u64) -> bool {
    predicates
        .iter()
        .all(|predicate| evaluate_predicate(predicate, columns, num_rows) == PruneResult::Keep)
}

/// C2 / Q6b：去掉 FLOAT / DOUBLE 列的 min/max，保留 NULL 计数。本片不打开文件级浮点裁剪。
fn strip_floats(columns: &[ColumnStats], floats: &HashSet<ColumnId>) -> Vec<ColumnStats> {
    columns
        .iter()
        .map(|stats| {
            if floats.contains(&stats.column_id) {
                ColumnStats {
                    min: None,
                    max: None,
                    ..stats.clone()
                }
            } else {
                stats.clone()
            }
        })
        .collect()
}

/// Manifest-level statistics usable for pruning: a column only when every
/// file of the Manifest has statistics for it (so its NULL count is exact).
fn manifest_columns(
    columns: &[ColumnStats],
    files: &[DataFileEntry],
    floats: &HashSet<ColumnId>,
) -> Vec<ColumnStats> {
    let complete: Vec<ColumnStats> = columns
        .iter()
        .filter(|stats| {
            files.iter().all(|file| {
                file.columns
                    .iter()
                    .any(|column| column.column_id == stats.column_id)
            })
        })
        .cloned()
        .collect();
    strip_floats(&complete, floats)
}

/// Columns whose statistics the planner could use (for `ScanPlan.pushdown`,
/// S2).
struct UsableStats<'a> {
    /// Non-float columns with a min or max in some file.
    bounded: &'a HashSet<ColumnId>,
    /// Columns with statistics (NULL counts) in some file.
    counted: &'a HashSet<ColumnId>,
    /// Distribution columns, when the predicates selected buckets.
    hash_columns: &'a HashSet<ColumnId>,
}

impl UsableStats<'_> {
    /// Whether bucket or file-level pruning used the predicate.
    fn usable(&self, predicate: &ScanPredicate) -> bool {
        use ScanPredicate::*;
        match predicate {
            Compare {
                col, op: CmpOp::Eq, ..
            }
            | InList {
                col,
                negated: false,
                ..
            } if self.hash_columns.contains(col) => true,
            Compare { col, .. } | Between { col, .. } | InList { col, .. } => {
                self.bounded.contains(col)
            }
            IsNull { col, .. } => self.counted.contains(col),
            StartsWith { .. } | Runtime(_) => false,
            And(children) => children.iter().any(|child| self.usable(child)),
            Or(children) => children.iter().all(|child| self.usable(child)),
            Not(child) => self.usable(child),
        }
    }
}

/// C1: buckets that can hold rows matching the conjunctive equality / IN
/// predicates on every distribution column, or `None` when that cannot be
/// decided losslessly.
pub(crate) fn derive_buckets(
    table: &TableMeta,
    predicates: &[ScanPredicate],
) -> Option<BTreeSet<u32>> {
    let BucketScheme::Hash { columns, buckets } = &table.bucket_scheme else {
        return None;
    };
    if table.bucket_scheme_version != BUCKET_SCHEME_V1 || columns.is_empty() {
        return None;
    }
    let mut conjuncts = Vec::new();
    flatten_and(predicates, &mut conjuncts);
    let mut candidates: Vec<Vec<KeyValue>> = Vec::with_capacity(columns.len());
    let mut combinations = 1usize;
    for id in columns {
        let logical = &table
            .columns
            .iter()
            .find(|column| column.id == *id)?
            .logical_type;
        let values = conjuncts
            .iter()
            .find_map(|predicate| equality_values(predicate, *id, logical))?;
        combinations = combinations.checked_mul(values.len())?;
        if combinations > MAX_BUCKET_KEYS {
            return None;
        }
        candidates.push(values);
    }
    let mut selected = BTreeSet::new();
    let mut key = Vec::with_capacity(candidates.len());
    collect_buckets(&candidates, &mut key, *buckets, &mut selected)?;
    Some(selected)
}

fn flatten_and<'a>(predicates: &'a [ScanPredicate], out: &mut Vec<&'a ScanPredicate>) {
    for predicate in predicates {
        match predicate {
            ScanPredicate::And(children) => flatten_and(children, out),
            other => out.push(other),
        }
    }
}

/// Candidate key values of `col` from `col = v` or `col IN (..)`; `None`
/// when the predicate is of another shape or any value is not losslessly
/// convertible to the column's declared type (including NULL).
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
        } if *column == col && !values.is_empty() => values.iter().collect(),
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

/// A constant converted to a distribution column's declared type.
#[derive(Clone, Debug, PartialEq)]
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
    /// Lossless conversion of an IR constant to the declared type, or `None`.
    pub(crate) fn convert(logical: &LogicalType, value: &StatValue) -> Option<Self> {
        match logical {
            LogicalType::TinyInt => i8::try_from(integer(value)?).ok().map(Self::Int8),
            LogicalType::SmallInt => i16::try_from(integer(value)?).ok().map(Self::Int16),
            LogicalType::Int => i32::try_from(integer(value)?).ok().map(Self::Int32),
            LogicalType::BigInt => integer(value).map(Self::Int64),
            // C3: DATE / DATETIME constants are already days / microseconds.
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
                StatValue::Bool(value) => Some(Self::Boolean(*value)),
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
            // FLOAT / DOUBLE cannot be distribution columns (Q-T14) and have
            // no `StatValue`; never bucket-prune on them.
            LogicalType::Float32 | LogicalType::Float64 => None,
        }
    }

    fn as_bucket_value(&self) -> BucketValue<'_> {
        match self {
            Self::Int8(value) => BucketValue::Int8(*value),
            Self::Int16(value) => BucketValue::Int16(*value),
            Self::Int32(value) => BucketValue::Int32(*value),
            Self::Int64(value) => BucketValue::Int64(*value),
            Self::Date32(value) => BucketValue::Date32(*value),
            Self::TimestampMicros(value) => BucketValue::TimestampMicros(*value),
            Self::Decimal128(value) => BucketValue::Decimal128(*value),
            Self::Boolean(value) => BucketValue::Boolean(*value),
            Self::Utf8(value) => BucketValue::Utf8(value),
            Self::Binary(value) => BucketValue::Binary(value),
        }
    }
}

/// An integer constant: `Int64`, or a decimal text with no fractional value.
fn integer(value: &StatValue) -> Option<i64> {
    match value {
        StatValue::Int64(value) => Some(*value),
        StatValue::Decimal(text) => {
            let (negative, digits) = decimal_digits(text, 0)?;
            let magnitude = i64::try_from(digits).ok();
            match (negative, magnitude) {
                (false, Some(value)) => Some(value),
                (true, Some(value)) => Some(-value),
                // -2^63 does not fit the positive magnitude.
                (true, None) if digits == 1u128 << 63 => Some(i64::MIN),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The unscaled `i128` of `value` at the declared `scale`, when exact and
/// within `precision` digits.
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

/// Parse `[+-]digits[.digits]` into (negative, magnitude at `scale`),
/// rejecting texts whose dropped fractional digits are not all zero.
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

/// Group files by bucket (§9.5): one bucket never spans two groups; buckets
/// go to the currently smallest of at most `target_partitions` groups,
/// largest bucket first.
fn group_by_bucket(
    files: &[DataFileEntry],
    target_partitions: usize,
) -> Result<Vec<Vec<PlannedFile>>> {
    let mut by_bucket: BTreeMap<u32, Vec<&DataFileEntry>> = BTreeMap::new();
    for file in files {
        by_bucket.entry(file.bucket_id).or_default().push(file);
    }
    let count = by_bucket.len().min(target_partitions.max(1));
    if count == 0 {
        return Ok(Vec::new());
    }
    let mut buckets: Vec<(u64, Vec<&DataFileEntry>)> = by_bucket
        .into_values()
        .map(|files| {
            let bytes = files
                .iter()
                .fold(0u64, |sum, file| sum.saturating_add(file.file_size));
            (bytes, files)
        })
        .collect();
    // Stable: equal sizes keep bucket order.
    buckets.sort_by_key(|bucket| std::cmp::Reverse(bucket.0));
    let mut groups: Vec<(u64, Vec<PlannedFile>)> = vec![(0, Vec::new()); count];
    for (bytes, files) in buckets {
        let target = (0..groups.len())
            .min_by_key(|&index| (groups[index].0, index))
            .unwrap_or(0);
        let group = &mut groups[target];
        group.0 = group.0.saturating_add(bytes);
        for file in files {
            group.1.push(planned_file(file)?);
        }
    }
    Ok(groups.into_iter().map(|(_, files)| files).collect())
}

/// 与逐文件读取路径一致：只接受 `ParquetV0` 段，对象路径按 `Path::parse`
/// 解析（不重新编码），解析失败即报错。
fn planned_file(file: &DataFileEntry) -> Result<PlannedFile> {
    if file.format != SegmentFormatId::ParquetV0 {
        return Err(Error::internal(format!(
            "unsupported columnar segment {}",
            file.path
        )));
    }
    Ok(PlannedFile {
        path: crate::objects::parse_path(&file.path)?,
        size: file.file_size,
        last_modified: UNIX_EPOCH + Duration::from_millis(file.created_ms.max(0) as u64),
        footer_size_hint: file.footer_size as usize,
        bucket_id: file.bucket_id,
        stats: FileColumnStats {
            num_rows: file.num_rows,
            columns: file.columns.clone(),
        },
        row_groups: None,
    })
}

#[cfg(test)]
mod tests {
    use ferrolap_catalog::ColumnMeta;
    use ferrolap_common::{DbId, TableId};

    use super::*;

    fn decimal(precision: u8, scale: i8) -> LogicalType {
        LogicalType::Decimal { precision, scale }
    }

    fn table(columns: Vec<(u64, LogicalType)>, hash: Vec<u64>, buckets: u32) -> TableMeta {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(1),
            "t",
            columns
                .into_iter()
                .map(|(id, logical_type)| ColumnMeta {
                    id: ColumnId(id),
                    name: format!("c{id}"),
                    logical_type,
                    nullable: true,
                    comment: None,
                })
                .collect(),
        );
        table.bucket_scheme = BucketScheme::Hash {
            columns: hash.into_iter().map(ColumnId).collect(),
            buckets,
        };
        table
    }

    fn eq(col: u64, value: StatValue) -> ScanPredicate {
        ScanPredicate::Compare {
            col: ColumnId(col),
            op: CmpOp::Eq,
            value,
        }
    }

    fn bucket(values: &[BucketValue<'_>], buckets: u32) -> u32 {
        bucket_id(BUCKET_SCHEME_V1, values, buckets).unwrap()
    }

    #[test]
    fn constants_convert_losslessly_to_the_declared_type() {
        use KeyValue as K;
        use StatValue as S;
        let ok = [
            (LogicalType::TinyInt, S::Int64(-128), K::Int8(-128)),
            (
                LogicalType::SmallInt,
                S::Decimal("300.00".into()),
                K::Int16(300),
            ),
            (LogicalType::Int, S::Decimal("-0".into()), K::Int32(0)),
            (
                LogicalType::BigInt,
                S::Decimal("-9223372036854775808".into()),
                K::Int64(i64::MIN),
            ),
            (decimal(10, 2), S::Decimal("1.5".into()), K::Decimal128(150)),
            (
                decimal(10, 2),
                S::Decimal("-1.500".into()),
                K::Decimal128(-150),
            ),
            (decimal(10, 2), S::Int64(7), K::Decimal128(700)),
            (LogicalType::Date, S::Int64(19_000), K::Date32(19_000)),
            (LogicalType::Datetime, S::Int64(-1), K::TimestampMicros(-1)),
            (LogicalType::Boolean, S::Bool(true), K::Boolean(true)),
            (
                LogicalType::Char { chars: 3 },
                S::Utf8("ab".into()),
                K::Utf8("ab".into()),
            ),
            (
                LogicalType::Varbinary,
                S::Bytes(vec![0]),
                K::Binary(vec![0]),
            ),
        ];
        for (logical, value, expected) in ok {
            assert_eq!(
                KeyValue::convert(&logical, &value),
                Some(expected),
                "{logical}"
            );
        }
        let lossy = [
            (LogicalType::TinyInt, S::Int64(300)),
            (LogicalType::Int, S::Decimal("1.5".into())),
            (
                LogicalType::BigInt,
                S::Decimal("9223372036854775808".into()),
            ),
            (LogicalType::BigInt, S::Utf8("1".into())),
            (decimal(10, 2), S::Decimal("1.505".into())),
            (decimal(4, 2), S::Decimal("100".into())),
            (decimal(10, 2), S::Decimal("1e2".into())),
            (decimal(10, -1), S::Int64(10)),
            (LogicalType::Date, S::Int64(i64::from(i32::MAX) + 1)),
            (LogicalType::Date, S::Utf8("2024-01-01".into())),
            (LogicalType::Varchar { chars: 3 }, S::Bytes(vec![b'a'])),
            (LogicalType::Varbinary, S::Utf8("a".into())),
            (LogicalType::Float64, S::Int64(1)),
            (LogicalType::Float32, S::Decimal("1".into())),
        ];
        for (logical, value) in lossy {
            assert_eq!(
                KeyValue::convert(&logical, &value),
                None,
                "{logical} {value:?}"
            );
        }
    }

    #[test]
    fn derived_buckets_hash_the_converted_key() {
        let t = table(
            vec![
                (1, LogicalType::TinyInt),
                (2, decimal(10, 2)),
                (3, LogicalType::String),
            ],
            vec![1, 2],
            16,
        );
        // TINYINT 5 and DECIMAL(10,2) "1.5" hash as Int8(5), unscaled 150.
        let derived = derive_buckets(
            &t,
            &[
                ScanPredicate::And(vec![
                    eq(1, StatValue::Int64(5)),
                    eq(3, StatValue::Utf8("x".into())),
                ]),
                eq(2, StatValue::Decimal("1.50".into())),
            ],
        );
        assert_eq!(
            derived,
            Some(BTreeSet::from([bucket(
                &[BucketValue::Int8(5), BucketValue::Decimal128(150)],
                16
            )]))
        );
        let in_list = ScanPredicate::InList {
            col: ColumnId(1),
            values: vec![
                StatValue::Int64(1),
                StatValue::Int64(2),
                StatValue::Int64(1),
            ],
            negated: false,
        };
        let expected: BTreeSet<u32> = [1i8, 2]
            .iter()
            .map(|k| bucket(&[BucketValue::Int8(*k), BucketValue::Decimal128(-7)], 16))
            .collect();
        assert_eq!(
            derive_buckets(&t, &[in_list, eq(2, StatValue::Decimal("-0.07".into()))]),
            Some(expected)
        );
    }

    #[test]
    fn bucket_pruning_is_skipped_when_undecidable() {
        let t = table(
            vec![(1, LogicalType::TinyInt), (2, decimal(10, 2))],
            vec![1, 2],
            16,
        );
        let key = eq(2, StatValue::Decimal("1.5".into()));
        for predicates in [
            // lossy constant
            vec![eq(1, StatValue::Int64(300)), key.clone()],
            vec![
                eq(1, StatValue::Int64(1)),
                eq(2, StatValue::Decimal("1.505".into())),
            ],
            // one hash column unconstrained
            vec![eq(1, StatValue::Int64(1))],
            // not an equality
            vec![
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::LtEq,
                    value: StatValue::Int64(1),
                },
                key.clone(),
            ],
            vec![
                ScanPredicate::InList {
                    col: ColumnId(1),
                    values: vec![StatValue::Int64(1)],
                    negated: true,
                },
                key.clone(),
            ],
            // under OR / NOT
            vec![
                ScanPredicate::Or(vec![eq(1, StatValue::Int64(1))]),
                key.clone(),
            ],
            vec![
                ScanPredicate::Not(Box::new(eq(1, StatValue::Int64(1)))),
                key.clone(),
            ],
        ] {
            assert_eq!(derive_buckets(&t, &predicates), None, "{predicates:?}");
        }
        // too many combinations
        let wide = ScanPredicate::InList {
            col: ColumnId(1),
            values: (-128..128).map(StatValue::Int64).collect(),
            negated: false,
        };
        let many = ScanPredicate::InList {
            col: ColumnId(2),
            values: (0..17).map(StatValue::Int64).collect(),
            negated: false,
        };
        const { assert!(256 * 17 > MAX_BUCKET_KEYS) };
        assert_eq!(derive_buckets(&t, &[wide.clone(), many]), None);
        assert!(derive_buckets(&t, &[wide, key.clone()]).is_some());
        // RANDOM distribution and an unknown scheme version
        let mut random = t.clone();
        random.bucket_scheme = BucketScheme::Random { buckets: 16 };
        assert_eq!(
            derive_buckets(&random, &[eq(1, StatValue::Int64(1)), key.clone()]),
            None
        );
        let mut future = t;
        future.bucket_scheme_version = BUCKET_SCHEME_V1 + 1;
        assert_eq!(
            derive_buckets(&future, &[eq(1, StatValue::Int64(1)), key]),
            None
        );
    }

    #[test]
    fn float_bounds_never_prune_but_integer_bounds_do() {
        let floats = HashSet::from([ColumnId(2)]);
        let stats = |id, min, max| ColumnStats {
            column_id: ColumnId(id),
            min: Some(min),
            max: Some(max),
            null_count: 0,
            uncompressed_bytes: 8,
            ndv_sketch: None,
        };
        let columns = strip_floats(
            &[
                stats(1, StatValue::Int64(0), StatValue::Int64(1)),
                stats(
                    2,
                    StatValue::F64(0.0f64.to_bits()),
                    StatValue::F64(1.0f64.to_bits()),
                ),
            ],
            &floats,
        );
        assert_eq!(columns[1].min, None);
        assert_eq!(columns[1].max, None);
        let gt = |col, value| ScanPredicate::Compare {
            col: ColumnId(col),
            op: CmpOp::Gt,
            value,
        };
        assert!(
            !keeps(&[gt(1, StatValue::Int64(10))], &columns, 4),
            "BIGINT bounds prune"
        );
        assert!(
            keeps(&[gt(2, StatValue::F64(10.0f64.to_bits()))], &columns, 4),
            "C2 / Q6b: FLOAT bounds are stripped and still do not prune"
        );
        let bounded = HashSet::from([ColumnId(1)]);
        let counted = HashSet::from([ColumnId(1), ColumnId(2)]);
        let none = HashSet::new();
        let stats = UsableStats {
            bounded: &bounded,
            counted: &counted,
            hash_columns: &none,
        };
        assert!(stats.usable(&gt(1, StatValue::Int64(10))));
        assert!(!stats.usable(&gt(2, StatValue::F64(10.0f64.to_bits()))));
        assert!(
            !stats.usable(&gt(3, StatValue::Int64(10))),
            "no statistics for column 3"
        );
        // NULL counts still apply to FLOAT columns.
        let is_null = ScanPredicate::IsNull {
            col: ColumnId(2),
            negated: false,
        };
        assert!(!keeps(std::slice::from_ref(&is_null), &columns, 4));
        assert!(stats.usable(&is_null));
        assert!(!stats.usable(&ScanPredicate::IsNull {
            col: ColumnId(3),
            negated: false,
        }));
    }

    #[test]
    fn groups_never_split_a_bucket() {
        let file = |bucket: u32, size: u64| DataFileEntry {
            bucket_id: bucket,
            file_size: size,
            ..test_file()
        };
        let files = [
            file(0, 10),
            file(1, 50),
            file(0, 30),
            file(2, 5),
            file(1, 1),
        ];
        let groups = group_by_bucket(&files, 2).unwrap();
        assert_eq!(groups.len(), 2);
        for group in &groups {
            let buckets: BTreeSet<u32> = group.iter().map(|f| f.bucket_id).collect();
            for other in &groups {
                if !std::ptr::eq(group, other) {
                    assert!(other.iter().all(|f| !buckets.contains(&f.bucket_id)));
                }
            }
        }
        assert_eq!(groups.iter().map(Vec::len).sum::<usize>(), 5);
        assert_eq!(group_by_bucket(&files, 8).unwrap().len(), 3);
        assert!(group_by_bucket(&[], 4).unwrap().is_empty());
    }

    #[test]
    fn planned_files_keep_the_reader_checks() {
        // 非 ParquetV0 段与逐文件读取路径一样被拒绝。
        let mut native = test_file();
        native.format = SegmentFormatId::NativeV1;
        let err = group_by_bucket(&[native], 1).unwrap_err();
        assert!(
            err.to_string().contains("unsupported columnar segment"),
            "{err}"
        );
        // 对象键按 Path::parse 原样使用，`%` 不被重新编码。
        let mut percent = test_file();
        percent.path = "t/data/a%2Fb.parquet".to_owned();
        let groups = group_by_bucket(std::slice::from_ref(&percent), 1).unwrap();
        assert_eq!(groups[0][0].path.as_ref(), "t/data/a%2Fb.parquet");
        // 非法对象键报错，不静默改写。
        let mut invalid = test_file();
        invalid.path = "t//data/f.parquet".to_owned();
        assert!(group_by_bucket(&[invalid], 1).is_err());
    }

    fn test_file() -> DataFileEntry {
        DataFileEntry {
            path: "t/data/f.parquet".to_owned(),
            format: ferrolap_storage_api::SegmentFormatId::ParquetV0,
            bucket_id: 0,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            partition_id: None,
            num_rows: 1,
            file_size: 1,
            footer_size: 0,
            created_ms: 0,
            columns: Vec::new(),
            sort_key: Vec::new(),
            deletion_vector: None,
        }
    }
}
