//! Raft log command codec and pre-validation (`metadata.md` §2 / §1.7).
//!
//! A single log entry must contain at most 1024 operations and serialize to at
//! most 1 MiB. Violations return [`MetaError::TooLarge`] before propose/apply.

use bytes::Bytes;
use ferrolap_catalog::{
    IdSequence, LeaseId, LimitKind, MetaError, MetaKey, MetaLimits, MetaOp, MetaResult,
};
use serde::{Deserialize, Serialize};

/// Maximum serialized Raft log entry size (1 MiB).
pub const MAX_LOG_ENTRY_BYTES: usize = 1024 * 1024;

/// Maximum operations in one write-batch command.
pub const MAX_LOG_ENTRY_OPS: usize = 1024;

/// Raft log command covering the MetaStore write surface needed for S1-C1.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum RaftCommand {
    /// Atomic conditional batch (`write_batch`).
    WriteBatch {
        /// Operations in batch order.
        ops: Vec<MetaOpWire>,
    },
    /// `lease_grant`.
    LeaseGrant {
        /// TTL in milliseconds.
        ttl_ms: u64,
    },
    /// `lease_keep_alive`.
    LeaseKeepAlive {
        /// Lease id.
        id: u64,
    },
    /// `lease_revoke`.
    LeaseRevoke {
        /// Lease id.
        id: u64,
    },
    /// `next_id`.
    NextId {
        /// Sequence discriminant (see [`IdSequenceWire`]).
        seq: IdSequenceWire,
        /// Number of ids to allocate.
        n: u64,
    },
}

/// Wire form of [`MetaOp`] using owned byte vectors (no `bytes` serde feature).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum MetaOpWire {
    /// Insert or replace.
    Put {
        /// Key bytes.
        key: Vec<u8>,
        /// Value bytes.
        value: Vec<u8>,
    },
    /// Delete.
    Delete {
        /// Key bytes.
        key: Vec<u8>,
    },
    /// Exact-byte precondition.
    Expect {
        /// Key bytes.
        key: Vec<u8>,
        /// Required value, or absence when `None`.
        expected: Option<Vec<u8>>,
    },
    /// Write bound to a lease.
    PutLeased {
        /// Key bytes.
        key: Vec<u8>,
        /// Value bytes.
        value: Vec<u8>,
        /// Lease id.
        lease: u64,
    },
}

/// Wire discriminant for [`IdSequence`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum IdSequenceWire {
    /// Databases.
    Db,
    /// Tables.
    Table,
    /// Partitions.
    Partition,
    /// Transactions.
    Txn,
    /// Stages.
    Stage,
    /// Routine Load jobs.
    RlJob,
    /// Nodes.
    Node,
    /// Snapshot pins.
    Pin,
    /// External catalogs (M9).
    ExternalCatalog,
}

impl From<IdSequence> for IdSequenceWire {
    fn from(seq: IdSequence) -> Self {
        match seq {
            IdSequence::Db => Self::Db,
            IdSequence::Table => Self::Table,
            IdSequence::Partition => Self::Partition,
            IdSequence::Txn => Self::Txn,
            IdSequence::Stage => Self::Stage,
            IdSequence::RlJob => Self::RlJob,
            IdSequence::Node => Self::Node,
            IdSequence::Pin => Self::Pin,
            IdSequence::ExternalCatalog => Self::ExternalCatalog,
        }
    }
}

impl From<IdSequenceWire> for IdSequence {
    fn from(seq: IdSequenceWire) -> Self {
        match seq {
            IdSequenceWire::Db => Self::Db,
            IdSequenceWire::Table => Self::Table,
            IdSequenceWire::Partition => Self::Partition,
            IdSequenceWire::Txn => Self::Txn,
            IdSequenceWire::Stage => Self::Stage,
            IdSequenceWire::RlJob => Self::RlJob,
            IdSequenceWire::Node => Self::Node,
            IdSequenceWire::Pin => Self::Pin,
            IdSequenceWire::ExternalCatalog => Self::ExternalCatalog,
        }
    }
}

impl MetaOpWire {
    /// Converts a runtime op into the wire form.
    pub fn from_op(op: &MetaOp) -> Self {
        match op {
            MetaOp::Put { key, value } => Self::Put {
                key: key.as_slice().to_vec(),
                value: value.to_vec(),
            },
            MetaOp::Delete { key } => Self::Delete {
                key: key.as_slice().to_vec(),
            },
            MetaOp::Expect { key, expected } => Self::Expect {
                key: key.as_slice().to_vec(),
                expected: expected.as_ref().map(|b| b.to_vec()),
            },
            MetaOp::PutLeased { key, value, lease } => Self::PutLeased {
                key: key.as_slice().to_vec(),
                value: value.to_vec(),
                lease: lease.0,
            },
        }
    }

    /// Converts wire form back into a runtime op.
    pub fn into_op(self) -> MetaOp {
        match self {
            Self::Put { key, value } => MetaOp::Put {
                key: MetaKey::new(key),
                value: Bytes::from(value),
            },
            Self::Delete { key } => MetaOp::Delete {
                key: MetaKey::new(key),
            },
            Self::Expect { key, expected } => MetaOp::Expect {
                key: MetaKey::new(key),
                expected: expected.map(Bytes::from),
            },
            Self::PutLeased { key, value, lease } => MetaOp::PutLeased {
                key: MetaKey::new(key),
                value: Bytes::from(value),
                lease: LeaseId(lease),
            },
        }
    }
}

impl RaftCommand {
    /// Builds a write-batch command from runtime ops.
    pub fn write_batch(ops: &[MetaOp]) -> Self {
        Self::WriteBatch {
            ops: ops.iter().map(MetaOpWire::from_op).collect(),
        }
    }

    /// Serializes and pre-validates the command.
    ///
    /// Checks operation count (≤ 1024), `MetaLimits::phase0` batch limits for
    /// write batches, and encoded size (≤ 1 MiB).
    pub fn encode(&self) -> MetaResult<Vec<u8>> {
        self.validate_pre_encode()?;
        let bytes = serde_json::to_vec(self)
            .map_err(|err| MetaError::Internal(format!("encode raft command: {err}")))?;
        if bytes.len() > MAX_LOG_ENTRY_BYTES {
            return Err(MetaError::TooLarge {
                limit: LimitKind::BatchBytes,
                actual: bytes.len() as u64,
            });
        }
        Ok(bytes)
    }

    /// Decodes a previously encoded command.
    pub fn decode(bytes: &[u8]) -> MetaResult<Self> {
        if bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
            return Err(MetaError::Internal(
                "raft command must be a JSON object".into(),
            ));
        }
        let cmd: Self = serde_json::from_slice(bytes)
            .map_err(|err| MetaError::Internal(format!("decode raft command: {err}")))?;
        cmd.validate_pre_encode()?;
        if bytes.len() > MAX_LOG_ENTRY_BYTES {
            return Err(MetaError::TooLarge {
                limit: LimitKind::BatchBytes,
                actual: bytes.len() as u64,
            });
        }
        Ok(cmd)
    }

    fn validate_pre_encode(&self) -> MetaResult<()> {
        match self {
            Self::WriteBatch { ops } => {
                if ops.len() > MAX_LOG_ENTRY_OPS {
                    return Err(MetaError::TooLarge {
                        limit: LimitKind::BatchOps,
                        actual: ops.len() as u64,
                    });
                }
                let runtime: Vec<MetaOp> = ops.iter().cloned().map(MetaOpWire::into_op).collect();
                MetaLimits::phase0().check_batch(&runtime)?;
            }
            Self::LeaseGrant { .. }
            | Self::LeaseKeepAlive { .. }
            | Self::LeaseRevoke { .. }
            | Self::NextId { .. } => {}
        }
        Ok(())
    }
}
