//! Read-only wrapper that reports storage pruning in `EXPLAIN` (storage
//! design §9.6 O6 / S2: `ScanPlan.pruning` and per-predicate `pushdown`).

use std::fmt;
use std::sync::Arc;

use datafusion::common::Result as DfResult;
use datafusion::common::Statistics;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet};
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, StatisticsArgs,
};
use ferrolap_storage_api::{PruningMetrics, PushdownKind};

/// Pass-through node above a storage scan that carries its pruning counts.
///
/// It neither changes rows nor partitioning: limits push through it,
/// statistics come from the input, and the counts are also operator
/// metrics (`EXPLAIN ANALYZE`).
#[derive(Debug)]
pub(crate) struct StorageScanExec {
    input: Arc<dyn ExecutionPlan>,
    pruning: PruningMetrics,
    pushdown: Vec<PushdownKind>,
    /// 实际传给扫描的行数上限；有残余过滤时为 `None`。
    scan_limit: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
}

impl StorageScanExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        pruning: PruningMetrics,
        pushdown: Vec<PushdownKind>,
        scan_limit: Option<usize>,
    ) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        for (name, value) in [
            ("manifests_before", u64::from(pruning.manifests_before)),
            ("manifests_after", u64::from(pruning.manifests_after)),
            ("files_before", u64::from(pruning.files_before)),
            ("files_after", u64::from(pruning.files_after)),
            ("bytes_before", pruning.bytes_before),
            ("bytes_after", pruning.bytes_after),
        ] {
            MetricBuilder::new(&metrics)
                .global_counter(name)
                .add(usize::try_from(value).unwrap_or(usize::MAX));
        }
        Self {
            input,
            pruning,
            pushdown,
            scan_limit,
            metrics,
        }
    }
}

/// `pushdown=[..]` 逐条对应传给存储层的谓词，取自 `ScanPlan.pushdown`：
/// `Inexact` 表示分桶或文件级统计可用于裁剪该谓词，`Unsupported` 表示
/// 没有可用的统计（例如列上没有 min/max 与 NULL 计数）。两者都不改变结果，
/// 扫描之上始终保留精确过滤；查询层对 DataFusion 的下推契约见
/// `SnapshotTable::supports_filters_pushdown`。
impl DisplayAs for StorageScanExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let PruningMetrics {
            manifests_before,
            manifests_after,
            files_before,
            files_after,
            bytes_before,
            bytes_after,
        } = self.pruning;
        let pushdown: Vec<&str> = self
            .pushdown
            .iter()
            .map(|kind| match kind {
                PushdownKind::Exact => "Exact",
                PushdownKind::Inexact => "Inexact",
                PushdownKind::Unsupported => "Unsupported",
            })
            .collect();
        let scan_limit = self
            .scan_limit
            .map(|limit| limit.to_string())
            .unwrap_or_else(|| "none".to_owned());
        write!(
            f,
            "StorageScanExec: manifests={manifests_after}/{manifests_before}, \
             files={files_after}/{files_before}, bytes={bytes_after}/{bytes_before}, \
             scan_limit={scan_limit}, pushdown=[{}]",
            pushdown.join(", ")
        )
    }
}

impl ExecutionPlan for StorageScanExec {
    fn name(&self) -> &'static str {
        "StorageScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        CardinalityEffect::Equal
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DfResult<Arc<Statistics>> {
        Ok(input_stats
            .first()
            .cloned()
            .unwrap_or_else(|| Arc::new(Statistics::new_unknown(&self.input.schema()))))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|_| {
            datafusion::common::DataFusionError::Internal(
                "StorageScanExec needs exactly one child".to_owned(),
            )
        })?;
        Ok(Arc::new(Self::new(
            input,
            self.pruning,
            self.pushdown.clone(),
            self.scan_limit,
        )))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}
