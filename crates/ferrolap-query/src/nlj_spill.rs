//! DataFusion 55.3.0 的 `NestedLoopJoinExec` 在内存不够时会溢写，这条路径会多出行、
//! 少出行或 panic。这里把该算子自己的内存申请失败改成普通资源耗尽，让它走
//! 溢写回退之前的失败路径。
//!
//! 上游在 55.x 上的处理是关掉溢写：<https://github.com/apache/datafusion/pull/27583>。

use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use ferrolap_common::{Error, ErrorKind};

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
                if reservation.consumer().name().starts_with("NestedLoopJoin")
                    && matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) =>
            {
                Err(DataFusionError::External(Box::new(Error::new(
                    ErrorKind::ResourceExhausted,
                    format!(
                        "NestedLoopJoinExec will not spill after the memory pool is exhausted \
                         (https://github.com/apache/datafusion/pull/27583): {error}"
                    ),
                ))))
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
