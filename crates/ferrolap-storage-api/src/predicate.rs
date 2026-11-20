use std::sync::Arc;

use arrow::array::RecordBatch;
use ferrolap_common::ColumnId;

pub type SendableBatchStream =
    futures::stream::BoxStream<'static, ferrolap_common::Result<RecordBatch>>;

#[derive(Clone, Debug, PartialEq)]
pub enum Scalar {
    Null,
    Boolean(bool),
    Int64(i64),
    Utf8(String),
    Binary(Vec<u8>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ScanPredicate {
    Compare {
        col: ColumnId,
        op: CmpOp,
        value: Scalar,
    },
    Between {
        col: ColumnId,
        low: Scalar,
        high: Scalar,
    },
    InList {
        col: ColumnId,
        values: Arc<[Scalar]>,
        negated: bool,
    },
    IsNull {
        col: ColumnId,
        negated: bool,
    },
    StartsWith {
        col: ColumnId,
        prefix: String,
    },
    And(Vec<ScanPredicate>),
    Or(Vec<ScanPredicate>),
    Not(Box<ScanPredicate>),
    Runtime(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketSet {
    pub buckets: Vec<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggPushdown {
    CountStar,
    Min { col: ColumnId },
    Max { col: ColumnId },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeFilterHandle {
    pub id: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScanRequest {
    pub projection: Vec<ColumnId>,
    pub filters: Vec<ScanPredicate>,
    pub limit: Option<usize>,
    pub aggregate: Option<AggPushdown>,
    pub bucket_filter: Option<BucketSet>,
    pub runtime_filters: Vec<RuntimeFilterHandle>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushdownKind {
    Exact,
    Inexact,
    Unsupported,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PruningMetrics {
    pub manifests_before: u32,
    pub manifests_after: u32,
    pub files_before: u32,
    pub files_after: u32,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Estimate {
    pub rows: f64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanSplit {
    pub path: String,
    pub file_size: u64,
    pub bucket_id: u32,
    pub row_groups: Option<Vec<usize>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScanPlan {
    pub files: Vec<ScanSplit>,
    pub pushdown: Vec<PushdownKind>,
    pub pruning: PruningMetrics,
    pub est_rows: Estimate,
    pub output_order: Option<Vec<ColumnId>>,
    pub agg_result: Option<RecordBatch>,
}
