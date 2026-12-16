//! Single-node in-memory channel stub: `MetaStore` → command encode → apply.
//!
//! Writes are serialized through a tokio mutex so propose order matches apply
//! order. Reads go directly to the state-machine store (linearizable on one
//! node). This is the S1-C1 stand-in for openraft propose/commit.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor, ListPage, MetaError,
    MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore, ReadOptions, Revision, WatchStart,
    WatchStream,
};
use tokio::sync::Mutex;

use crate::command::RaftCommand;
use crate::state_machine::{ApplyOutcome, MetaStateMachine};

/// `MetaStore` facade that encodes mutating calls as [`RaftCommand`]s.
#[derive(Debug)]
pub struct ChannelMetaStore<S> {
    machine: MetaStateMachine<S>,
    /// Serializes propose/apply so concurrent writers observe a total order.
    propose: Mutex<()>,
}

impl<S: MetaStore> ChannelMetaStore<S> {
    /// Creates a channel stub over an existing state machine.
    pub fn new(machine: MetaStateMachine<S>) -> Self {
        Self {
            machine,
            propose: Mutex::new(()),
        }
    }

    /// Borrows the apply backend (e.g. for tests that inspect redb directly).
    pub fn backend(&self) -> &Arc<S> {
        self.machine.store()
    }

    async fn propose(&self, command: RaftCommand) -> MetaResult<ApplyOutcome> {
        // Encode validates ≤1 MiB / ≤1024 ops before apply.
        let _encoded = command.encode()?;
        let _guard = self.propose.lock().await;
        // Re-encode under the lock so validation stays paired with apply.
        let _encoded = command.encode()?;
        self.machine.apply(command).await
    }
}

#[async_trait]
impl<S: MetaStore> MetaStore for ChannelMetaStore<S> {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.machine.store().get(key, opt).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.machine.store().list(range, limit, cursor, opt).await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        match self.propose(RaftCommand::write_batch(&ops)).await? {
            ApplyOutcome::Batch(outcome) => Ok(outcome),
            other => Err(MetaError::Internal(format!(
                "write_batch produced unexpected apply outcome: {other:?}"
            ))),
        }
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        match self
            .propose(RaftCommand::NextId { seq: seq.into(), n })
            .await?
        {
            ApplyOutcome::Ids(range) => Ok(range),
            other => Err(MetaError::Internal(format!(
                "next_id produced unexpected apply outcome: {other:?}"
            ))),
        }
    }

    fn limits(&self) -> MetaLimits {
        self.machine.store().limits()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.machine.store().get_many(keys, opt).await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
        match self.propose(RaftCommand::LeaseGrant { ttl_ms }).await? {
            ApplyOutcome::Lease(info) => Ok(info),
            other => Err(MetaError::Internal(format!(
                "lease_grant produced unexpected apply outcome: {other:?}"
            ))),
        }
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        match self
            .propose(RaftCommand::LeaseKeepAlive { id: id.0 })
            .await?
        {
            ApplyOutcome::Lease(info) => Ok(info),
            other => Err(MetaError::Internal(format!(
                "lease_keep_alive produced unexpected apply outcome: {other:?}"
            ))),
        }
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        match self.propose(RaftCommand::LeaseRevoke { id: id.0 }).await? {
            ApplyOutcome::Revoked => Ok(()),
            other => Err(MetaError::Internal(format!(
                "lease_revoke produced unexpected apply outcome: {other:?}"
            ))),
        }
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        self.machine.store().watch(range, start).await
    }
}
