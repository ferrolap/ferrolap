use std::time::SystemTime;

use arrow::array::RecordBatch;
use ferrolap_common::ColumnId;
use object_store::path::Path;

use crate::{ColumnStats, StatValue};

/// Asynchronous stream of Arrow record batches or scan errors.
pub type SendableBatchStream =
    futures::stream::BoxStream<'static, ferrolap_common::Result<RecordBatch>>;

/// Legacy scalar representation. Convert to [`StatValue`] for scan predicates.
#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    /// SQL NULL.
    Null,
    /// Boolean value.
    Boolean(bool),
    /// Signed 64-bit integer.
    Int64(i64),
    /// UTF-8 string.
    Utf8(String),
    /// Binary value.
    Binary(Vec<u8>),
}

impl From<Scalar> for StatValue {
    fn from(value: Scalar) -> Self {
        match value {
            Scalar::Null => Self::Null,
            Scalar::Boolean(value) => Self::Bool(value),
            Scalar::Int64(value) => Self::Int64(value),
            Scalar::Utf8(value) => Self::Utf8(value),
            Scalar::Binary(value) => Self::Bytes(value),
        }
    }
}

/// Comparison operator for a scan predicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    /// Equal to.
    Eq,
    /// Not equal to.
    NotEq,
    /// Less than.
    Lt,
    /// Less than or equal to.
    LtEq,
    /// Greater than.
    Gt,
    /// Greater than or equal to.
    GtEq,
}

/// Storage-independent predicate passed to a scan.
#[derive(Clone, Debug, PartialEq)]
pub enum ScanPredicate {
    /// Compare one column with a scalar value.
    Compare {
        /// Column to compare.
        col: ColumnId,
        /// Comparison operator.
        op: CmpOp,
        /// Scalar operand.
        value: StatValue,
    },
    /// Test whether a column is within an inclusive range.
    Between {
        /// Column to test.
        col: ColumnId,
        /// Inclusive lower bound.
        low: StatValue,
        /// Inclusive upper bound.
        high: StatValue,
    },
    /// Test membership in a list of scalar values.
    InList {
        /// Column to test.
        col: ColumnId,
        /// Candidate values.
        values: Vec<StatValue>,
        /// Whether to apply NOT IN.
        negated: bool,
    },
    /// Test whether a column value is NULL.
    IsNull {
        /// Column to test.
        col: ColumnId,
        /// Whether to apply IS NOT NULL.
        negated: bool,
    },
    /// Test a string column for a prefix.
    StartsWith {
        /// Column to test.
        col: ColumnId,
        /// Required prefix.
        prefix: String,
    },
    /// Conjunction of predicates.
    And(Vec<ScanPredicate>),
    /// Disjunction of predicates.
    Or(Vec<ScanPredicate>),
    /// Negation of a predicate.
    Not(Box<ScanPredicate>),
    /// Reference to a runtime filter by ID.
    Runtime(u64),
}

/// Buckets selected for a scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketSet {
    /// Selected bucket IDs.
    pub buckets: Vec<u32>,
}

/// Aggregate operation requested from a scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggPushdown {
    /// Count all rows.
    CountStar,
    /// Find the minimum value.
    Min {
        /// Column to aggregate.
        col: ColumnId,
    },
    /// Find the maximum value.
    Max {
        /// Column to aggregate.
        col: ColumnId,
    },
}

/// Reference to a runtime filter supplied to the scan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeFilterHandle {
    /// Identifier of the runtime filter.
    pub id: u64,
}

/// Scan options for a reader bound to a snapshot.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanRequest {
    /// Columns to return, or all columns when absent.
    pub projection: Option<Vec<ColumnId>>,
    /// Conjunctive filters in pushdown reporting order.
    pub predicates: Vec<ScanPredicate>,
    /// Row limit. File selection may use it only without residual filters.
    pub limit: Option<usize>,
    /// Restrict the scan to these buckets when present.
    pub buckets: Option<Vec<BucketId>>,
    /// Desired parallelism, used as an input when grouping files by bucket.
    pub target_partitions: usize,
}

/// Classification of predicate pushdown for a scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushdownKind {
    /// The reader fully evaluates the predicate. No residual filter is needed.
    Exact,
    /// The reader uses the predicate to narrow the scan. A residual filter is required.
    Inexact,
    /// The reader does not apply the predicate. A residual filter is required.
    Unsupported,
}

/// Manifest and file totals before and after scan pruning.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruningMetrics {
    /// Number of manifests considered for pruning.
    pub manifests_before: u32,
    /// Number of manifests retained after pruning.
    pub manifests_after: u32,
    /// Number of files considered for pruning.
    pub files_before: u32,
    /// Number of files retained after pruning.
    pub files_after: u32,
    /// Total size in bytes of the files considered for pruning.
    pub bytes_before: u64,
    /// Total size in bytes of the files retained after pruning.
    pub bytes_after: u64,
}

/// Bucket identifier within the table's bucketing scheme.
pub type BucketId = u32;

/// Precision of a planner statistic.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Precision<T> {
    /// The value is known exactly.
    Exact(T),
    /// The value is an estimate.
    Inexact(T),
    /// No value is available.
    #[default]
    Absent,
}

impl ColumnStats {
    /// Lower bound with the precision inferable from the current manifest format.
    pub fn min_precision(&self) -> Precision<&StatValue> {
        bound_precision(self.min.as_ref())
    }

    /// Upper bound with the precision inferable from the current manifest format.
    pub fn max_precision(&self) -> Precision<&StatValue> {
        bound_precision(self.max.as_ref())
    }

    /// Lower bound usable as a MIN aggregate result (S10): only an exact
    /// bound. Inexact `Utf8` bounds (61 bytes or more, C4) may still prune
    /// but are never returned here.
    pub fn aggregate_min(&self) -> Option<&StatValue> {
        match self.min_precision() {
            Precision::Exact(value) => Some(value),
            Precision::Inexact(_) | Precision::Absent => None,
        }
    }

    /// Upper bound usable as a MAX aggregate result (S10); see
    /// [`Self::aggregate_min`].
    pub fn aggregate_max(&self) -> Option<&StatValue> {
        match self.max_precision() {
            Precision::Exact(value) => Some(value),
            Precision::Inexact(_) | Precision::Absent => None,
        }
    }
}

fn bound_precision(bound: Option<&StatValue>) -> Precision<&StatValue> {
    match bound {
        None | Some(StatValue::Null) => Precision::Absent,
        // A 64-byte UTF-8 cutoff can leave as few as 61 bytes before a
        // four-byte code point. The manifest has no explicit precision marker.
        Some(value @ StatValue::Utf8(text)) if text.len() >= 61 => Precision::Inexact(value),
        Some(value) => Precision::Exact(value),
    }
}

/// Statistics for the files selected by a scan.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableScanStats {
    /// Row count after file selection, before residual filtering.
    pub est_rows: Precision<u64>,
    /// Total size in bytes of the selected files.
    pub bytes: Precision<u64>,
    /// Column statistics merged across the selected files.
    pub columns: Vec<ColumnStats>,
}

/// Statistics for an individual planned file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileColumnStats {
    /// Row count of the file.
    pub num_rows: u64,
    /// Column statistics for the file.
    pub columns: Vec<ColumnStats>,
}

/// A file selected for scanning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedFile {
    /// Object path relative to the storage root.
    pub path: Path,
    /// Object size in bytes.
    pub size: u64,
    /// Object timestamp derived from the manifest creation time.
    pub last_modified: SystemTime,
    /// Footer size in bytes, used to plan the metadata read.
    pub footer_size_hint: usize,
    /// Bucket containing the file.
    pub bucket_id: BucketId,
    /// Statistics for the file.
    pub stats: FileColumnStats,
    /// Optional subset of row groups to scan.
    pub row_groups: Option<Vec<usize>>,
}

/// Batch containing the result of an aggregate answered by storage statistics.
pub type AggPushdownResult = RecordBatch;

/// 执行器扫描数据文件时，存储后端对象存储的注册地址（存储设计 §9.4 的“存储根”）。
///
/// `PlannedFile.path` 是相对这个根的对象路径。登记方（`ferrolap-query`）与
/// 计划构造方（`ferrolap-storage-columnar` 的 `build_parquet_exec`）都只用这一处定义。
pub const STORAGE_OBJECT_STORE_URL: &str = "ferrolap-storage://root";

/// File selection and statistics for a scan.
#[derive(Clone, Debug, PartialEq)]
pub struct ScanPlan {
    /// Files grouped by execution partition.
    pub file_groups: Vec<Vec<PlannedFile>>,
    /// Statistics after pruning.
    pub statistics: TableScanStats,
    /// Counts and bytes before and after pruning.
    pub pruning: PruningMetrics,
    /// Pushdown handling for each request predicate, in request order.
    pub pushdown: Vec<PushdownKind>,
    /// An aggregate result when statistics can answer the entire aggregate.
    pub agg_result: Option<AggPushdownResult>,
    /// Column order guaranteed by the scan, when available.
    pub output_order: Option<Vec<ColumnId>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_exact_bounds_answer_min_max_aggregates() {
        let stats = |min: &str, max: &str| ColumnStats {
            column_id: ColumnId(1),
            min: Some(StatValue::Utf8(min.into())),
            max: Some(StatValue::Utf8(max.into())),
            null_count: 0,
            uncompressed_bytes: 0,
            ndv_sketch: None,
        };
        // Positive: < 61 bytes is exact and may answer MIN / MAX.
        let short = stats("a", &"z".repeat(60));
        assert_eq!(short.aggregate_min(), Some(&StatValue::Utf8("a".into())));
        assert_eq!(
            short.aggregate_max(),
            Some(&StatValue::Utf8("z".repeat(60)))
        );
        // Negative: >= 61 bytes is inexact and must not answer MIN / MAX.
        let long = stats(&"a".repeat(61), &"z".repeat(64));
        assert!(matches!(long.min_precision(), Precision::Inexact(_)));
        assert_eq!((long.aggregate_min(), long.aggregate_max()), (None, None));
        // Bytes bounds are always exact (C4); missing bounds answer nothing.
        let bytes = ColumnStats {
            min: Some(StatValue::Bytes(vec![0; 64])),
            max: None,
            ..short.clone()
        };
        assert_eq!(bytes.aggregate_min(), Some(&StatValue::Bytes(vec![0; 64])));
        assert_eq!(bytes.aggregate_max(), None);
    }

    #[test]
    fn scan_request_and_grouped_plan_construction() {
        let column = ColumnId(1);
        let request = ScanRequest {
            projection: Some(vec![column]),
            predicates: vec![ScanPredicate::Compare {
                col: column,
                op: CmpOp::Eq,
                value: Scalar::Int64(8).into(),
            }],
            limit: None,
            buckets: Some(vec![1, 2]),
            target_partitions: 2,
        };
        let file = |bucket_id| PlannedFile {
            path: Path::from(format!("bucket-{bucket_id}/segment")),
            size: 10,
            last_modified: SystemTime::UNIX_EPOCH,
            footer_size_hint: 4,
            bucket_id,
            stats: FileColumnStats {
                num_rows: 6,
                columns: vec![],
            },
            row_groups: Some(vec![0]),
        };
        let plan = ScanPlan {
            file_groups: vec![vec![file(1)], vec![file(2)]],
            statistics: TableScanStats {
                est_rows: Precision::Inexact(12),
                bytes: Precision::Exact(20),
                columns: vec![],
            },
            pruning: PruningMetrics {
                files_after: 2,
                bytes_after: 20,
                ..Default::default()
            },
            pushdown: vec![PushdownKind::Inexact],
            output_order: None,
            agg_result: None,
        };
        assert_eq!(plan.file_groups.len(), request.target_partitions);
        assert_eq!(plan.pushdown.len(), request.predicates.len());
        assert_eq!(plan.file_groups[1][0].bucket_id, 2);
        assert_eq!(
            plan.file_groups[1][0].row_groups.as_deref(),
            Some([0].as_slice())
        );
        assert_eq!(
            plan.statistics.bytes,
            Precision::Exact(plan.pruning.bytes_after)
        );
        assert!(matches!(
            request.predicates[0],
            ScanPredicate::Compare {
                value: StatValue::Int64(8),
                ..
            }
        ));
    }
}
