//! DataFusion 55.3.0 的 `NestedLoopJoinExec` 在内存不够时会溢写，这条路径会多出行、
//! 少出行或 panic。内连接同样不再溢写，内存不足时直接报错，与上游关掉溢写的做法一致：
//! <https://github.com/apache/datafusion/pull/27583>。
//!
//! 两处拦截，缺一不可：
//! - 算子自己的预约名以 `NestedLoopJoin` 开头（上游是 `NestedLoopJoinLoad[`、
//!   `NestedLoopJoinLoad[fallback]` 和 `NestedLoopJoinGlobalRightBitmaps`）。
//!   预约失败时把 `ResourcesExhausted` 改成 Ferrolap 的资源耗尽。
//! - 左子树里其他算子（例如分区哈希连接的构建侧）的失败不走这个名字。物理优化规则
//!   把每个 `NestedLoopJoinExec` 的左子节点包进 [`NljBuildExhaustionGuard`]，
//!   在流上把根为 `ResourcesExhausted` 的错误改写成 `External`。`find_root`
//!   停在 `External`，`can_fallback_to_spill` 因此为假。

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use datafusion::common::Statistics;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::config::ConfigOptions;
use datafusion::error::DataFusionError;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::CardinalityEffect;
use datafusion::physical_plan::joins::NestedLoopJoinExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildStats, ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream, StatisticsArgs,
};
use ferrolap_common::{Error, ErrorKind};
use futures::StreamExt;

/// 上游 55.3.0 构建侧预约名的公共前缀。`NestedLoopJoinLoad[` 是分区预约。
const NLJ_CONSUMER_PREFIX: &str = "NestedLoopJoin";

/// 内存超限时用户看到的统一消息。嵌套循环守卫和查询错误映射（`query_error`）共用，
/// 不带上游的预约名、字节数或算子名。对应 MySQL 错误码 1105 / HY000 不变。
const EXHAUSTED_MESSAGE: &str = "query memory limit exceeded";

/// 统一的查询内存超限错误。上游 `ResourcesExhausted` 的原文含内部预约名和
/// 字节数，对用户没有可操作的信息，统一成这一条。
pub(super) fn memory_limit_error() -> Error {
    Error::new(ErrorKind::ResourceExhausted, EXHAUSTED_MESSAGE)
}

fn masks_nlj_consumer(name: &str) -> bool {
    name.starts_with(NLJ_CONSUMER_PREFIX)
}

fn query_memory_exhausted() -> DataFusionError {
    DataFusionError::External(Box::new(memory_limit_error()))
}

fn mask_resources_exhausted(error: DataFusionError) -> DataFusionError {
    if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
        query_memory_exhausted()
    } else {
        error
    }
}

#[derive(Debug)]
pub(super) struct NljSpillGuard {
    inner: FairSpillPool,
}

impl NljSpillGuard {
    pub(super) fn new(pool_size: usize) -> Self {
        Self {
            inner: FairSpillPool::new(pool_size),
        }
    }
}

impl Display for NljSpillGuard {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(&self.inner, f)
    }
}

impl MemoryPool for NljSpillGuard {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(
        &self,
        reservation: &MemoryReservation,
        additional: usize,
    ) -> datafusion::error::Result<()> {
        match self.inner.try_grow(reservation, additional) {
            Err(error)
                if masks_nlj_consumer(reservation.consumer().name())
                    && matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) =>
            {
                Err(query_memory_exhausted())
            }
            other => other,
        }
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

pub(super) fn pool(bytes: usize) -> Arc<dyn MemoryPool> {
    Arc::new(NljSpillGuard::new(bytes))
}

/// 包住嵌套循环连接的左子树。分区、排序和统计都原样来自子节点。
///
/// 流里根为 `ResourcesExhausted` 的错误改写成 Ferrolap 资源耗尽，避免
/// `can_fallback_to_spill` 把左子树里其他算子的失败当成可以溢写。
#[derive(Debug)]
pub(super) struct NljBuildExhaustionGuard {
    input: Arc<dyn ExecutionPlan>,
}

impl NljBuildExhaustionGuard {
    fn new(input: Arc<dyn ExecutionPlan>) -> Self {
        Self { input }
    }
}

impl DisplayAs for NljBuildExhaustionGuard {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NljBuildExhaustionGuard")
    }
}

impl ExecutionPlan for NljBuildExhaustionGuard {
    fn name(&self) -> &str {
        "NljBuildExhaustionGuard"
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
    ) -> datafusion::common::Result<Arc<Statistics>> {
        Ok(input_stats
            .first()
            .cloned()
            .unwrap_or_else(|| Arc::new(Statistics::new_unknown(&self.input.schema()))))
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::common::Result<TreeNodeRecursion>,
    ) -> datafusion::common::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] = children.try_into().map_err(|_| {
            DataFusionError::Internal("NljBuildExhaustionGuard needs exactly one child".to_owned())
        })?;
        Ok(Arc::new(Self::new(input)))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let input = self
            .input
            .execute(partition, context)
            .map_err(mask_resources_exhausted)?;
        let schema = input.schema();
        let guarded = input.map(|batch| batch.map_err(mask_resources_exhausted));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, guarded)))
    }
}

/// 在其他物理规则之后，给每个嵌套循环连接的左子节点套上守卫。
#[derive(Debug)]
pub(super) struct NljBuildExhaustionRule;

impl PhysicalOptimizerRule for NljBuildExhaustionRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        guard_nlj_build(plan)
    }

    fn name(&self) -> &str {
        "nlj_build_exhaustion_guard"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn guard_nlj_build(
    plan: Arc<dyn ExecutionPlan>,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    let old: Vec<Arc<dyn ExecutionPlan>> = plan.children().into_iter().map(Arc::clone).collect();
    let mut rewritten = Vec::with_capacity(old.len());
    let mut changed = false;
    for child in &old {
        let next = guard_nlj_build(Arc::clone(child))?;
        changed |= !Arc::ptr_eq(child, &next);
        rewritten.push(next);
    }
    let plan = if changed {
        plan.replace_children(
            rewritten,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?
    } else {
        plan
    };
    let (left, right) = {
        let Some(join) = plan.downcast_ref::<NestedLoopJoinExec>() else {
            return Ok(plan);
        };
        if join.left().is::<NljBuildExhaustionGuard>() {
            return Ok(plan);
        }
        (
            Arc::new(NljBuildExhaustionGuard::new(Arc::clone(join.left())))
                as Arc<dyn ExecutionPlan>,
            Arc::clone(join.right()),
        )
    };
    plan.replace_children(
        vec![left, right],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_build_consumer_name_is_still_masked() {
        for name in [
            "NestedLoopJoinLoad[0]",
            "NestedLoopJoinLoad[fallback]",
            "NestedLoopJoinGlobalRightBitmaps",
        ] {
            assert!(
                name.starts_with("NestedLoopJoinLoad[")
                    || name == "NestedLoopJoinGlobalRightBitmaps",
                "{name}"
            );
            assert!(masks_nlj_consumer(name), "{name}");
        }
        assert!(!masks_nlj_consumer("HashJoinInput[0]"));
    }
}
