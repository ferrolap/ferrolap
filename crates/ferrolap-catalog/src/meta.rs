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

/// Length of the all-`0xFF` exclusive upper bound for keys up to 1 KiB.
pub const KEY_SPACE_END_LEN: usize = 1025;

/// A half-open range `[start, end)` in lexicographic raw byte order.
/// The empty byte string is the smallest bound.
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

    /// Validates batch sizes for both writes and transaction admission.
    pub(crate) fn check_batch(self, ops: &[MetaOp]) -> MetaResult<()> {
        check_limit(LimitKind::BatchOps, ops.len(), self.max_batch_ops)?;
        for op in ops {
            check_limit(LimitKind::KeyBytes, sizes(op).0, self.max_key_bytes)?;
        }
        let mut total = 0usize;
        for op in ops {
            let (key, value) = sizes(op);
            if matches!(op, MetaOp::Put { .. } | MetaOp::PutLeased { .. }) {
                check_limit(LimitKind::ValueBytes, value, self.max_value_bytes)?;
            }
            total = total.saturating_add(key).saturating_add(value);
        }
        check_limit(LimitKind::BatchBytes, total, self.max_batch_bytes)
    }
}

fn sizes(op: &MetaOp) -> (usize, usize) {
    match op {
        MetaOp::Put { key, value } | MetaOp::PutLeased { key, value, .. } => {
            (key.0.len(), value.len())
        }
        MetaOp::Delete { key } => (key.0.len(), 0),
        MetaOp::Expect { key, expected } => (key.0.len(), expected.as_ref().map_or(0, Bytes::len)),
    }
}

fn check_limit(limit: LimitKind, actual: usize, max: usize) -> MetaResult<()> {
    if actual > max {
        return Err(MetaError::TooLarge {
            limit,
            actual: actual as u64,
        });
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchStart {
    Now,
    FromRevision(Revision),
    /// Emit puts in key order and a sync marker, all at the snapshot revision.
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

impl MetaKey {
    /// Wraps a raw byte key.
    pub fn new(bytes: impl Into<Bytes>) -> Self {
        Self(bytes.into())
    }

    /// Borrows the raw bytes of this key.
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }
}

impl KeyRange {
    /// Builds a half-open range from raw byte bounds.
    pub fn new(start: impl Into<Bytes>, end: impl Into<Bytes>) -> Self {
        Self {
            start: MetaKey::new(start),
            end: MetaKey::new(end),
        }
    }

    /// Builds a range of keys starting with `prefix`.
    ///
    /// An empty or all-`0xFF` prefix uses a finite exclusive end of
    /// [`KEY_SPACE_END_LEN`] bytes of `0xFF`. This bound is exact for accepted
    /// keys when the store's `max_key_bytes` is at most 1024.
    pub fn prefix(prefix: &[u8]) -> Self {
        let end = prefix
            .iter()
            .rposition(|&byte| byte != u8::MAX)
            .map_or_else(
                || vec![u8::MAX; KEY_SPACE_END_LEN],
                |last| {
                    let mut end = prefix[..=last].to_vec();
                    end[last] += 1;
                    end
                },
            );
        Self::new(Bytes::copy_from_slice(prefix), end)
    }

    /// Builds a range covering all accepted keys when the store's
    /// `max_key_bytes` is at most 1024.
    ///
    /// The exclusive end is [`KEY_SPACE_END_LEN`] bytes of `0xFF`, as in
    /// [`Self::prefix`] with an empty prefix.
    pub fn all() -> Self {
        Self::prefix(b"")
    }

    /// Tests whether the raw byte key falls within the range.
    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && key < self.end.as_slice()
    }

    /// Tests whether the bounds describe an empty range.
    pub fn is_empty_range(&self) -> bool {
        self.start.as_slice() >= self.end.as_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_bounds_and_membership() {
        let end = [u8::MAX; KEY_SPACE_END_LEN];
        let largest_key = &end[..KEY_SPACE_END_LEN - 1];
        for (prefix, end, inside, outside) in [
            (&b"ab"[..], &b"ac"[..], &b"abz"[..], Some(&b"ac"[..])),
            (b"ab\xff\xff", b"ac", b"ab\xff\xffz", Some(b"ac")),
            (b"\xff\xff", &end[..], largest_key, Some(b"\xff")),
            (b"", &end[..], largest_key, Some(&end[..])),
        ] {
            let range = KeyRange::prefix(prefix);
            assert_eq!(range.start.as_slice(), prefix);
            assert_eq!(range.end.as_slice(), end);
            assert!(!range.is_empty_range());
            assert!(range.contains(prefix));
            assert!(range.contains(inside));
            if let Some(outside) = outside {
                assert!(!range.contains(outside));
            }
        }
    }

    #[test]
    fn explicit_ranges_are_half_open() {
        let range = KeyRange::new("b", "d");
        assert!(!range.contains(b"a"));
        assert!(range.contains(b"b"));
        assert!(range.contains(b"c"));
        assert!(!range.contains(b"d"));
        for range in [
            KeyRange::new("b", "b"),
            KeyRange::new("c", "b"),
            KeyRange::new("", ""),
            KeyRange::new("b", ""),
        ] {
            assert!(range.is_empty_range());
            assert!(!range.contains(b""));
            assert!(!range.contains(b"b"));
            assert!(!range.contains(b"\xff"));
        }
    }
}
