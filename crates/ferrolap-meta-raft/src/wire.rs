//! Serde wire wrappers for openraft RPC results that lack serde.

use openraft::alias::LogIdOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::VoteOf;
use openraft::raft::AppendError;
use openraft::raft::AppendResult;
use serde::Deserialize;
use serde::Serialize;

use crate::type_config::TypeConfig;

/// Serializable form of [`AppendResult`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireAppendResult {
    /// Follower accepted through this log id (None = empty ack / heartbeat).
    Ok(Option<LogIdOf<TypeConfig>>),
    /// Log conflict at prev_log_id.
    Conflict {
        /// Rejected prev_log_id.
        log_id: LogIdOf<TypeConfig>,
    },
    /// Follower has a higher vote.
    HigherVote(VoteOf<TypeConfig>),
}

impl WireAppendResult {
    /// Convert from openraft result.
    pub fn from_append(result: AppendResult<TypeConfig>) -> Self {
        match result {
            Ok(id) => Self::Ok(id),
            Err(AppendError::Conflict { log_id, hint: _ }) => Self::Conflict { log_id },
            Err(AppendError::HigherVote(v)) => Self::HigherVote(v),
        }
    }

    /// Convert back to openraft result (drops conflict hints).
    pub fn into_append(self) -> AppendResult<TypeConfig> {
        match self {
            Self::Ok(id) => Ok(id),
            Self::Conflict { log_id } => Err(AppendError::Conflict { log_id, hint: None }),
            Self::HigherVote(v) => Err(AppendError::HigherVote(v)),
        }
    }
}

/// Snapshot install request body.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireSnapshot {
    /// Leader vote used for the install.
    pub vote: VoteOf<TypeConfig>,
    /// Snapshot meta JSON fields.
    pub meta: SnapshotMetaOf<TypeConfig>,
    /// Snapshot bytes.
    pub data: Vec<u8>,
}
