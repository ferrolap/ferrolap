//! Deterministic commit-step fault injection (storage design §5.5, test plan §2.7).

use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use ferrolap_common::{Error, Result};
use ferrolap_storage_api::CommitHooks;

/// Points in the create / write / commit path where a test can inject a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FaultPoint {
    /// After the Parquet segment has been written (commit step 1).
    AfterDataFile,
    /// After the Manifest object has been written (commit step 2).
    AfterManifest,
    /// After the Snapshot object has been written (commit step 3).
    AfterSnapshot,
    /// Before the metadata write batch (commit step 4, before the commit point).
    BeforeMetaBatch,
    /// After the metadata write batch has applied (commit step 4, after the commit point).
    AfterMetaBatch,
    /// After a table-head CAS conflict, before the next retry (commit step 5).
    OnConflictRetry,
    /// After a successful commit point, before returning and caching (commit step 6).
    BeforePublish,
}

/// Shared injector that fails the next occurrence of selected points.
#[derive(Clone, Default)]
pub struct FaultInjector {
    inner: Arc<Mutex<Vec<FaultPoint>>>,
}

impl FaultInjector {
    /// Create an injector with no scheduled failures.
    pub fn new() -> Self {
        Self::default()
    }

    /// Fail the next check of `point` once.
    pub fn fail_once(&self, point: FaultPoint) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(point);
    }

    /// Return an error if `point` has a pending failure, consuming one occurrence.
    pub fn check(&self, point: FaultPoint) -> Result<()> {
        let mut pending = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(index) = pending.iter().position(|item| *item == point) {
            pending.remove(index);
            return Err(Error::internal(format!(
                "injected failure at commit step {point:?}"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl CommitHooks for FaultInjector {
    async fn after_snapshot_put(&self) -> Result<()> {
        self.check(FaultPoint::AfterSnapshot)
    }

    async fn before_meta_batch(&self) -> Result<()> {
        self.check(FaultPoint::BeforeMetaBatch)
    }

    async fn after_meta_batch(&self) -> Result<()> {
        self.check(FaultPoint::AfterMetaBatch)
    }

    async fn on_head_conflict(&self, _retries: u32) -> Result<()> {
        self.check(FaultPoint::OnConflictRetry)
    }

    async fn before_publish(&self) -> Result<()> {
        self.check(FaultPoint::BeforePublish)
    }
}
