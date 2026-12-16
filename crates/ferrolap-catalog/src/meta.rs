use std::any::Any;
use std::ops::Range;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;

use ferrolap_common::Error;

/// MetaStore key. Compared as raw bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MetaKey(pub Bytes);

/// Revision identifying a metadata view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(pub u64);

/// Identifier assigned to a lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LeaseId(pub u64);

/// Identity and lifetime of a granted or renewed lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseInfo {
    /// Lease identifier.
    pub id: LeaseId,
    /// Granted time to live.
    pub ttl: Duration,
}

/// Operation in an atomic metadata batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaOp {
    /// Insert or replace a value.
    Put {
        /// Key to write.
        key: MetaKey,
        /// Bytes to write.
        value: Bytes,
    },
    /// Remove a value.
    Delete {
        /// Key to remove.
        key: MetaKey,
    },
    /// Current bytes must equal `expected`. `None` means the key is absent.
    Expect {
        /// Key whose value is checked.
        key: MetaKey,
        /// Required bytes, or absence when `None`.
        expected: Option<Bytes>,
    },
    /// Phase 1. The redb scaffold rejects it.
    PutLeased {
        /// Key to attach to the lease.
        key: MetaKey,
        /// Bytes to write.
        value: Bytes,
        /// Lease that governs the key's lifetime.
        lease: LeaseId,
    },
}

/// An exact-byte precondition for a metadata batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetaExpect {
    /// Key whose value is checked.
    pub key: MetaKey,
    /// Required bytes, or absence when `None`.
    pub expected: Option<Bytes>,
}

/// Metadata mutation without a precondition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MetaWrite {
    /// Insert or replace a value.
    Put {
        /// Key to write.
        key: MetaKey,
        /// Bytes to write.
        value: Bytes,
    },
    /// Remove a value.
    Delete {
        /// Key to remove.
        key: MetaKey,
    },
}

/// Result of evaluating the preconditions and applying a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOutcome {
    /// All preconditions passed and the batch was applied.
    Applied {
        /// Revision after applying the batch.
        revision: Revision,
    },
    /// First failing `Expect`, in batch order. This is not [`Error`].
    Conflict {
        /// Key of the first failed precondition.
        key: MetaKey,
        /// Actual bytes observed, or `None` if the key was absent.
        actual: Option<Bytes>,
    },
}

/// Consistency requested for a metadata read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadConsistency {
    /// Read from a linearizable view.
    Linearizable,
    /// Read under a valid backend read lease.
    LeaseRead,
    /// Read from the local replica's view.
    Local,
}

/// Consistency and revision requirements for a metadata read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadOptions {
    /// Requested read consistency.
    pub consistency: ReadConsistency,
    /// Minimum acceptable revision, if specified.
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
    /// Inclusive lower bound.
    pub start: MetaKey,
    /// Exclusive upper bound.
    pub end: MetaKey,
}

/// Continuation token returned by a metadata listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListCursor(pub Bytes);

/// Page of metadata entries in raw key order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    /// Revision of the page's read view.
    pub revision: Revision,
    /// Key and value pairs in ascending key order.
    pub pairs: Vec<(MetaKey, Bytes)>,
    /// Continuation token if another page is available.
    pub next: Option<ListCursor>,
}

/// Independent namespaces for allocating IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdSequence {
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

/// Size limits enforced by the metadata store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetaLimits {
    /// Maximum number of operations per batch.
    pub max_batch_ops: usize,
    /// Maximum total key and value bytes per batch, including expected bytes.
    pub max_batch_bytes: usize,
    /// Maximum size of a key in bytes.
    pub max_key_bytes: usize,
    /// Maximum size of a written value in bytes.
    pub max_value_bytes: usize,
}

impl MetaLimits {
    /// Return the stage 0 limits.
    pub const fn phase0() -> Self {
        Self {
            max_batch_ops: 1024,
            max_batch_bytes: 1024 * 1024,
            max_key_bytes: 1024,
            max_value_bytes: 256 * 1024,
        }
    }

    /// Validates batch sizes for both writes and transaction admission.
    pub fn check_batch(self, ops: &[MetaOp]) -> MetaResult<()> {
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

/// Starting point for a metadata watch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchStart {
    /// Observe changes made after registration.
    Now,
    /// Replay available changes starting at the specified revision, inclusive.
    FromRevision(Revision),
    /// Emit puts in key order and a sync marker, all at the snapshot revision.
    InitialSnapshot,
}

/// Notification from a metadata watch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    /// A value was written or included in the initial snapshot.
    Put {
        /// Key of the entry.
        key: MetaKey,
        /// Value bytes.
        value: Bytes,
        /// Write or snapshot revision.
        revision: Revision,
    },
    /// A key was deleted.
    Delete {
        /// Deleted key.
        key: MetaKey,
        /// Revision at which the deletion was applied.
        revision: Revision,
    },
    /// The initial snapshot has been sent.
    Synced {
        /// Revision of the initial snapshot.
        revision: Revision,
    },
    /// Requested history was compacted.
    Compacted {
        /// Oldest revision available for replay.
        oldest_available: Revision,
    },
}

/// Errors returned by metadata operations.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MetaError {
    /// The operation timed out.
    #[error("metadata timeout")]
    Timeout,
    /// The backend cannot currently serve the request.
    #[error("metadata unavailable")]
    Unavailable,
    /// A metadata size limit was exceeded.
    #[error("metadata batch exceeds {limit:?}: actual {actual}")]
    TooLarge {
        /// Limit that was exceeded.
        limit: LimitKind,
        /// Observed size in the units of that limit.
        actual: u64,
    },
    /// The specified lease is unknown or expired.
    #[error("lease {0:?} was not found")]
    LeaseNotFound(LeaseId),
    /// The caller cannot tell whether the write was applied.
    #[error("metadata write outcome is unknown")]
    OutcomeUnknown,
    /// The backend does not support this operation.
    #[error("metadata operation is not implemented: {0}")]
    Unsupported(String),
    /// An internal metadata failure.
    #[error("metadata internal: {0}")]
    Internal(String),
}

/// Metadata size limit identified in a size error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitKind {
    /// Number of operations in a batch.
    BatchOps,
    /// Total bytes in a batch.
    BatchBytes,
    /// Bytes in a single key.
    KeyBytes,
    /// Bytes in a single written value.
    ValueBytes,
}

impl From<Error> for MetaError {
    fn from(err: Error) -> Self {
        Self::Internal(err.to_string())
    }
}

/// Result of a metadata operation.
pub type MetaResult<T> = std::result::Result<T, MetaError>;

/// Asynchronous stream of metadata watch events or errors.
pub type WatchStream = futures::stream::BoxStream<'static, MetaResult<WatchEvent>>;

/// Builds a watch stream from an asynchronous step function and its state.
///
/// Return the next event and updated state to continue, or `None` to end the stream.
pub fn watch_stream_from_fn<S, F, Fut>(state: S, step: F) -> WatchStream
where
    S: Send + 'static,
    F: FnMut(S) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Option<(MetaResult<WatchEvent>, S)>> + Send + 'static,
{
    Box::pin(futures::stream::unfold(state, step))
}

/// Byte-keyed metadata service with atomic conditional batches and ID allocation.
#[async_trait]
pub trait MetaStore: Send + Sync + Any {
    /// Read a key under the requested consistency and revision constraints.
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>>;

    /// Read a page of entries in key order, optionally resuming from a prior cursor.
    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage>;

    /// Check all preconditions against the pre-batch state and apply writes atomically.
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome>;

    /// Reserve a contiguous half-open range of IDs in the requested sequence.
    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>>;

    /// Return the size limits enforced by this backend.
    fn limits(&self) -> MetaLimits;

    /// Read keys in input order from a single revision, including absent entries.
    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)>;

    /// Grant a lease with the requested time to live.
    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo>;

    /// Renew a lease and return its current lease information.
    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo>;

    /// Revoke a lease and remove its attached keys.
    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()>;

    /// Watch changes in the given key range from the requested starting point.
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
