use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::Error;

/// MetaStore key. Compared as raw bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MetaKey(pub Bytes);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LeaseId(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseInfo {
    pub id: LeaseId,
    pub ttl: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaOp {
    Put {
        key: MetaKey,
        value: Bytes,
    },
    Delete {
        key: MetaKey,
    },
    /// Current bytes must equal `expected`. `None` means the key is absent.
    Expect {
        key: MetaKey,
        expected: Option<Bytes>,
    },
    /// Phase 1. The redb scaffold rejects it.
    PutLeased {
        key: MetaKey,
        value: Bytes,
        lease: LeaseId,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetaExpect {
    pub key: MetaKey,
    pub expected: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaWrite {
    Put { key: MetaKey, value: Bytes },
    Delete { key: MetaKey },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOutcome {
    Applied {
        revision: Revision,
    },
    /// First failing `Expect`, in batch order. This is not [`Error`].
    Conflict {
        key: MetaKey,
        actual: Option<Bytes>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadConsistency {
    Linearizable,
    LeaseRead,
    Local,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    pub consistency: ReadConsistency,
    pub min_revision: Option<Revision>,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            consistency: ReadConsistency::Linearizable,
            min_revision: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRange {
    pub start: MetaKey,
    pub end: MetaKey,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListCursor(pub Bytes);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    pub revision: Revision,
    pub pairs: Vec<(MetaKey, Bytes)>,
    pub next: Option<ListCursor>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdSequence {
    Db,
    Table,
    Partition,
    Txn,
    Stage,
    RlJob,
    Node,
    Pin,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetaLimits {
    pub max_batch_ops: usize,
    pub max_batch_bytes: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
}

impl MetaLimits {
    pub const fn phase0() -> Self {
        Self {
            max_batch_ops: 1024,
            max_batch_bytes: 1024 * 1024,
            max_key_bytes: 1024,
            max_value_bytes: 256 * 1024,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchStart {
    Now,
    FromRevision(Revision),
    InitialSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    Put {
        key: MetaKey,
        value: Bytes,
        revision: Revision,
    },
    Delete {
        key: MetaKey,
        revision: Revision,
    },
    Synced {
        revision: Revision,
    },
    Compacted {
        oldest_available: Revision,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MetaError {
    #[error("metadata timeout")]
    Timeout,
    #[error("metadata unavailable")]
    Unavailable,
    #[error("metadata batch exceeds {limit:?}: actual {actual}")]
    TooLarge { limit: LimitKind, actual: u64 },
    #[error("lease {0:?} was not found")]
    LeaseNotFound(LeaseId),
    #[error("metadata write outcome is unknown")]
    OutcomeUnknown,
    #[error("metadata operation is not implemented: {0}")]
    Unsupported(String),
    #[error("metadata internal: {0}")]
    Internal(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitKind {
    BatchOps,
    BatchBytes,
    KeyBytes,
    ValueBytes,
}

impl From<Error> for MetaError {
    fn from(err: Error) -> Self {
        Self::Internal(err.to_string())
    }
}

pub type MetaResult<T> = std::result::Result<T, MetaError>;

pub type WatchStream = futures::stream::BoxStream<'static, MetaResult<WatchEvent>>;

#[async_trait]
pub trait MetaStore: Send + Sync + 'static {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>>;

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage>;

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome>;

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>>;

    fn limits(&self) -> MetaLimits;

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)>;

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo>;

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo>;

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()>;

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream>;
}
