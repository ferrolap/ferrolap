//! Openraft type configuration for Ferrolap metadata Raft.

use std::fmt;
use std::ops::Range;

use ferrolap_catalog::BatchOutcome;
use ferrolap_catalog::LeaseInfo;
use openraft::declare_raft_types;
use serde::Deserialize;
use serde::Serialize;

use crate::command::RaftCommand;
use crate::state_machine::ApplyOutcome;

/// Application response after applying a [`RaftCommand`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AppResponse {
    /// Successful write batch.
    BatchApplied {
        /// New store revision.
        revision: u64,
    },
    /// CAS conflict from `Expect`.
    BatchConflict {
        /// Conflicting key.
        key: Vec<u8>,
        /// Observed value, if any.
        actual: Option<Vec<u8>>,
    },
    /// Lease grant / keep-alive.
    Lease {
        /// Lease id.
        id: u64,
        /// TTL milliseconds.
        ttl_ms: u64,
    },
    /// Lease revoked or blank/membership placeholder.
    Ok,
    /// Allocated id range `[start, end)`.
    Ids {
        /// Inclusive start.
        start: u64,
        /// Exclusive end.
        end: u64,
    },
    /// Application-level MetaError from apply (does not fail Raft).
    MetaErr {
        /// Wire error payload.
        err: crate::grpc::kv_svc::WireMetaError,
    },
}

impl AppResponse {
    /// Convert an apply outcome into the raft response wire type.
    pub fn from_outcome(outcome: ApplyOutcome) -> Self {
        match outcome {
            ApplyOutcome::Batch(BatchOutcome::Applied { revision }) => Self::BatchApplied {
                revision: revision.0,
            },
            ApplyOutcome::Batch(BatchOutcome::Conflict { key, actual }) => Self::BatchConflict {
                key: key.as_slice().to_vec(),
                actual: actual.as_ref().map(|b| b.to_vec()),
            },
            ApplyOutcome::Lease(LeaseInfo { id, ttl }) => Self::Lease {
                id: id.0,
                ttl_ms: ttl.as_millis().min(u128::from(u64::MAX)) as u64,
            },
            ApplyOutcome::Revoked => Self::Ok,
            ApplyOutcome::Ids(Range { start, end }) => Self::Ids { start, end },
        }
    }
}

impl fmt::Display for RaftCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaftCommand::WriteBatch { ops } => write!(f, "WriteBatch(ops={})", ops.len()),
            RaftCommand::LeaseGrant { ttl_ms } => write!(f, "LeaseGrant(ttl_ms={})", ttl_ms),
            RaftCommand::LeaseKeepAlive { id } => write!(f, "LeaseKeepAlive(id={})", id),
            RaftCommand::LeaseRevoke { id } => write!(f, "LeaseRevoke(id={})", id),
            RaftCommand::NextId { seq, n } => write!(f, "NextId({:?},n={})", seq, n),
        }
    }
}

impl fmt::Display for AppResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

declare_raft_types!(
    /// Type config for Ferrolap metadata Raft (S1-C2).
    pub TypeConfig:
        D = RaftCommand,
        R = AppResponse,
        AsyncRuntime = openraft_rt_tokio::TokioRuntime,
);
