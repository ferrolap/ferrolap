//! Read-only wrapper that reports storage pruning in `EXPLAIN` (storage
//! design §9.6 O6 / S2: `ScanPlan.pruning` and per-predicate `pushdown`).

use std::fmt;
use std::sync::Arc;

use datafusion::common::Result as DfResult;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, ReplaceChildrenOptions,
    SendableRecordBatchStream,
};
use ferrolap_storage_api::{PruningMetrics, PushdownKind};

/// Pass-through node above a storage scan that carries its pruning counts.
#[derive(Debug)]
pub(crate) struct StorageScanExec {
    input: Arc<dyn ExecutionPlan>,
    pruning: PruningMetrics,
    pushdown: Vec<PushdownKind>,
}

impl StorageScanExec {
    pub(crate) fn new(
        input: Arc<dyn ExecutionPlan>,
        pruning: PruningMetrics,
        pushdown: Vec<PushdownKind>,
    ) -> Self {
        Self {
            input,
            pruning,
            pushdown,
        }
    }
}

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
        write!(
            f,
            "StorageScanExec: manifests={manifests_after}/{manifests_before}, \
             files={files_after}/{files_before}, bytes={bytes_after}/{bytes_before}, \
             pushdown=[{}]",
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
        Ok(Arc::new(Self {
            input,
            pruning: self.pruning,
            pushdown: self.pushdown.clone(),
        }))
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
