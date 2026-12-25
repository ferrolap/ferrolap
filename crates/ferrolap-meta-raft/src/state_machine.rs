//! Applies [`RaftCommand`] to a `MetaStore` backend (redb via meta-local in S1-C1).

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use ferrolap_catalog::{
    BatchOutcome, IdSequence, LeaseId, LeaseInfo, MetaOp, MetaResult, MetaStore,
};

use crate::command::{MetaOpWire, RaftCommand};

/// Outcome of applying one Raft command to the state machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// `write_batch` result.
    Batch(BatchOutcome),
    /// Lease grant / keep-alive result.
    Lease(LeaseInfo),
    /// Lease revoke completed.
    Revoked,
    /// `next_id` allocation.
    Ids(Range<u64>),
}

/// Applies validated Raft commands to an underlying [`MetaStore`].
///
/// S1-C1 uses [`ferrolap_meta_local::RedbMetaStore`] (or `MemMetaStore` in tests)
/// as the durable/apply target. S1-C2 will drive the same apply path from openraft.
#[derive(Debug)]
pub struct MetaStateMachine<S> {
    store: Arc<S>,
}

impl<S> Clone for MetaStateMachine<S> {
    fn clone(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
        }
    }
}

impl<S: MetaStore> MetaStateMachine<S> {
    /// Wraps a metastore used as the Raft state-machine backend.
    pub fn new(store: Arc<S>) -> Self {
        Self { store }
    }

    /// Returns the underlying store (for linearizable reads in the S1-C1 stub).
    pub fn store(&self) -> &Arc<S> {
        &self.store
    }

    /// Applies one command. The command must already pass [`RaftCommand::encode`] checks.
    pub async fn apply(&self, command: RaftCommand) -> MetaResult<ApplyOutcome> {
        match command {
            RaftCommand::WriteBatch { ops } => {
                let ops: Vec<MetaOp> = ops.into_iter().map(MetaOpWire::into_op).collect();
                let outcome = self.store.write_batch(ops).await?;
                Ok(ApplyOutcome::Batch(outcome))
            }
            RaftCommand::LeaseGrant { ttl_ms } => {
                let info = self
                    .store
                    .lease_grant(Duration::from_millis(ttl_ms))
                    .await?;
                Ok(ApplyOutcome::Lease(info))
            }
            RaftCommand::LeaseKeepAlive { id } => {
                let info = self.store.lease_keep_alive(LeaseId(id)).await?;
                Ok(ApplyOutcome::Lease(info))
            }
            RaftCommand::LeaseRevoke { id } => {
                self.store.lease_revoke(LeaseId(id)).await?;
                Ok(ApplyOutcome::Revoked)
            }
            RaftCommand::NextId { seq, n } => {
                let range = self.store.next_id(IdSequence::from(seq), n).await?;
                Ok(ApplyOutcome::Ids(range))
            }
        }
    }
}
