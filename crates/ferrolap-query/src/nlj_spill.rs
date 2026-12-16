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
/// 原始诊断通过 [`log_exhausted_diagnostics`] 写入 tracing，不进入对外消息。
const EXHAUSTED_MESSAGE: &str = "query memory limit exceeded";

/// 统一的查询内存超限错误。上游 `ResourcesExhausted` 的原文含内部预约名和
/// 字节数，对用户没有可操作的信息，统一成这一条。
pub(super) fn memory_limit_error() -> Error {
    Error::new(ErrorKind::ResourceExhausted, EXHAUSTED_MESSAGE)
}

/// 在统一对外报错之前，把原始 `ResourcesExhausted` 文本和可选的配置池上限
/// 记入 tracing，便于排查算子、申请量和池大小。
pub(super) fn log_exhausted_diagnostics(error: &DataFusionError, pool_limit_bytes: Option<usize>) {
    let original = error.to_string();
    match pool_limit_bytes {
        Some(pool_limit_bytes) => {
            tracing::warn!(
                original = %original,
                pool_limit_bytes,
                "query memory limit exceeded; original diagnostics retained"
            );
        }
        None => {
            tracing::warn!(
                original = %original,
                "query memory limit exceeded; original diagnostics retained"
            );
        }
    }
}

fn masks_nlj_consumer(name: &str) -> bool {
    name.starts_with(NLJ_CONSUMER_PREFIX)
}

fn query_memory_exhausted() -> DataFusionError {
    DataFusionError::External(Box::new(memory_limit_error()))
}

fn mask_resources_exhausted(error: DataFusionError) -> DataFusionError {
    if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
        log_exhausted_diagnostics(&error, None);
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
                let pool_limit_bytes = match self.memory_limit() {
                    MemoryLimit::Finite(bytes) => Some(bytes),
                    MemoryLimit::Infinite | MemoryLimit::Unknown => None,
                };
                log_exhausted_diagnostics(&error, pool_limit_bytes);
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
    use std::sync::{Arc, Mutex};

    use datafusion::execution::memory_pool::MemoryConsumer;
    use tracing::field::{Field, Visit};
    use tracing::span::{Attributes, Id, Record};
    use tracing::{Event, Metadata, Subscriber};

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

    /// 捕获 tracing 事件，锁定内存超限诊断去向，不依赖 tracing-subscriber。
    #[derive(Clone, Default)]
    struct Capture {
        events: Arc<Mutex<Vec<Captured>>>,
    }

    #[derive(Clone, Debug, Default)]
    struct Captured {
        message: String,
        original: String,
        pool_limit_bytes: Option<u64>,
    }

    #[derive(Default)]
    struct FieldCollector {
        captured: Captured,
    }

    impl Visit for FieldCollector {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            let rendered = format!("{value:?}");
            match field.name() {
                "message" => self.captured.message = rendered,
                "original" => self.captured.original = rendered,
                _ => {}
            }
        }

        fn record_str(&mut self, field: &Field, value: &str) {
            match field.name() {
                "message" => self.captured.message = value.to_owned(),
                "original" => self.captured.original = value.to_owned(),
                _ => {}
            }
        }

        fn record_u64(&mut self, field: &Field, value: u64) {
            if field.name() == "pool_limit_bytes" {
                self.captured.pool_limit_bytes = Some(value);
            }
        }

        fn record_i64(&mut self, field: &Field, value: i64) {
            if field.name() == "pool_limit_bytes" {
                self.captured.pool_limit_bytes = Some(value as u64);
            }
        }
    }

    impl Subscriber for Capture {
        fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _span: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }

        fn record(&self, _span: &Id, _values: &Record<'_>) {}

        fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

        fn event(&self, event: &Event<'_>) {
            let mut collector = FieldCollector::default();
            event.record(&mut collector);
            self.events
                .lock()
                .expect("diagnostics capture lock")
                .push(collector.captured);
        }

        fn enter(&self, _span: &Id) {}

        fn exit(&self, _span: &Id) {}
    }

    fn with_capture<R>(f: impl FnOnce() -> R) -> (R, Vec<Captured>) {
        let capture = Capture::default();
        let events = Arc::clone(&capture.events);
        let result = tracing::subscriber::with_default(capture, f);
        let captured = events.lock().expect("diagnostics capture lock").clone();
        (result, captured)
    }

    #[test]
    fn mask_resources_exhausted_logs_original_and_keeps_unified_message() {
        let original = DataFusionError::ResourcesExhausted(
            "Failed to allocate additional 64.0 B for NestedLoopJoinLoad[0] with 0.0 B already allocated for this reservation - 0.0 B remain available for the total memory pool: fair(pool_size: 32.0 B)".to_owned(),
        );
        let (masked, events) = with_capture(|| mask_resources_exhausted(original));
        let external = match masked {
            DataFusionError::External(source) => source,
            other => panic!("expected External, got {other}"),
        };
        let error = external
            .downcast_ref::<Error>()
            .expect("External should wrap ferrolap Error");
        assert_eq!(error.kind(), &ErrorKind::ResourceExhausted);
        assert_eq!(error.message(), EXHAUSTED_MESSAGE);
        assert_eq!(
            error.to_string(),
            format!("resource exhausted: {EXHAUSTED_MESSAGE}")
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(
            events[0].message.contains("original diagnostics retained"),
            "{events:?}"
        );
        assert!(
            events[0].original.contains("NestedLoopJoinLoad[0]"),
            "{events:?}"
        );
        assert!(
            events[0].original.contains("fair(pool_size: 32.0 B)"),
            "{events:?}"
        );
        assert!(events[0].pool_limit_bytes.is_none(), "{events:?}");
    }

    #[test]
    fn mask_resources_exhausted_ignores_non_exhausted_errors() {
        let original = DataFusionError::Internal("not exhausted".to_owned());
        let (masked, events) = with_capture(|| mask_resources_exhausted(original));
        assert!(matches!(masked, DataFusionError::Internal(_)), "{masked}");
        assert!(events.is_empty(), "{events:?}");
    }

    #[test]
    fn nlj_try_grow_logs_original_with_configured_pool_limit() {
        let pool: Arc<dyn MemoryPool> = Arc::new(NljSpillGuard::new(64));
        let consumer = MemoryConsumer::new("NestedLoopJoinLoad[0]");
        let reservation = consumer.register(&pool);
        reservation.try_grow(64).expect("fill the pool");
        let (error, events) = with_capture(|| {
            reservation
                .try_grow(1)
                .expect_err("second grow should exhaust")
        });
        let external = match error {
            DataFusionError::External(source) => source,
            other => panic!("expected External, got {other}"),
        };
        let masked = external
            .downcast_ref::<Error>()
            .expect("External should wrap ferrolap Error");
        assert_eq!(masked.message(), EXHAUSTED_MESSAGE);
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(
            events[0].original.contains("NestedLoopJoinLoad[0]"),
            "{events:?}"
        );
        assert!(
            events[0].original.contains("Failed to allocate"),
            "{events:?}"
        );
        assert_eq!(events[0].pool_limit_bytes, Some(64), "{events:?}");
    }
}
