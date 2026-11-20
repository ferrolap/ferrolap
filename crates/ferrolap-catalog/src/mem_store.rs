//! In-memory implementation of `docs/design/metadata.md` §1.3, with the
//! single-node guarantees in §1.4 and batch limits in §1.7.
//!
//! Not for production use; see [`MemMetaStore`]. Compiled only with the
//! `mem-store` cargo feature.

use std::collections::{BTreeMap, VecDeque};
use std::ops::{Deref, DerefMut, Range};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LockResult, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_common::{Error, Result};
use futures::Stream;

use crate::{
    BatchOutcome, IdSequence, KEY_SPACE_END_LEN, KeyRange, LeaseId, LeaseInfo, LimitKind,
    ListCursor, ListPage, MetaError, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore,
    ReadOptions, Revision, WatchEvent, WatchStart, WatchStream,
};

fn millis(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

/// A shared clock that starts at zero and advances in whole milliseconds.
#[derive(Clone, Debug, Default)]
pub struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    /// Creates a clock at zero milliseconds.
    pub fn new() -> Self {
        Self::default()
    }

    /// Advances by the duration truncated to milliseconds, saturating at `u64::MAX`.
    pub fn advance(&self, duration: Duration) {
        let delta = millis(duration);
        let mut now = self.now_ms();
        loop {
            match self.0.compare_exchange_weak(
                now,
                now.saturating_add(delta),
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(current) => now = current,
            }
        }
    }

    /// Returns the current elapsed milliseconds.
    pub fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Debug)]
enum Clock {
    Real(Instant),
    Manual(ManualClock),
}

impl Clock {
    fn now_ms(&self) -> u64 {
        match self {
            Self::Real(start) => millis(start.elapsed()),
            Self::Manual(clock) => clock.now_ms(),
        }
    }
}

#[derive(Debug)]
struct Entry {
    value: Bytes,
    lease: Option<LeaseId>,
}

#[derive(Debug)]
struct Lease {
    ttl: Duration,
    deadline: u64,
}

#[derive(Debug)]
struct WatchShared {
    inner: Mutex<WatchQueue>,
}

impl WatchShared {
    fn lock(&self) -> MutexGuard<'_, WatchQueue> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Debug, Default)]
struct WatchQueue {
    queue: VecDeque<MetaResult<WatchEvent>>,
    waker: Option<Waker>,
    closed: bool,
    ended: bool,
}

struct WatchReceiver(Arc<WatchShared>);

impl Stream for WatchReceiver {
    type Item = MetaResult<WatchEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let waker = cx.waker().clone();
        let mut queue = self.0.lock();
        if let Some(item) = queue.queue.pop_front() {
            Poll::Ready(Some(item))
        } else if queue.ended {
            Poll::Ready(None)
        } else {
            let previous = queue.waker.replace(waker);
            drop(queue);
            drop(previous);
            Poll::Pending
        }
    }
}

impl Drop for WatchReceiver {
    fn drop(&mut self) {
        let mut queue = self.0.lock();
        queue.closed = true;
        let waker = queue.waker.take();
        let items = std::mem::take(&mut queue.queue);
        drop(queue);
        drop(waker);
        drop(items);
    }
}

#[derive(Debug)]
struct Subscriber {
    range: KeyRange,
    first_revision: Revision,
    shared: Arc<WatchShared>,
}

#[derive(Debug, Default)]
struct State {
    entries: BTreeMap<Bytes, Entry>,
    revision: u64,
    next_ids: [u64; 8],
    last_lease_id: u64,
    leases: BTreeMap<u64, Lease>,
    history: VecDeque<(Revision, WatchEvent)>,
    compacted_through: u64,
    subscribers: Vec<Subscriber>,
    pending_wakers: Vec<Waker>,
}

// Publishing enqueues under the state lock. Waking may reenter the store.
struct Locked<'a> {
    guard: Option<MutexGuard<'a, State>>,
}

impl Deref for Locked<'_> {
    type Target = State;

    fn deref(&self) -> &State {
        match &self.guard {
            Some(state) => state,
            None => unreachable!("state guard is present until drop"),
        }
    }
}

impl DerefMut for Locked<'_> {
    fn deref_mut(&mut self) -> &mut State {
        match &mut self.guard {
            Some(state) => state,
            None => unreachable!("state guard is present until drop"),
        }
    }
}

impl Drop for Locked<'_> {
    fn drop(&mut self) {
        if let Some(mut state) = self.guard.take() {
            let wakers = std::mem::take(&mut state.pending_wakers);
            drop(state);
            for waker in wakers {
                waker.wake();
            }
        }
    }
}

impl State {
    fn advance_revision(&mut self) -> MetaResult<Revision> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| MetaError::Internal("metadata revision overflow".into()))?;
        Ok(Revision(self.revision))
    }

    fn read_revision(&self, opt: ReadOptions) -> MetaResult<Revision> {
        let current = Revision(self.revision);
        if opt.min_revision.is_some_and(|minimum| minimum > current) {
            return Err(MetaError::Unavailable);
        }
        Ok(current)
    }

    fn is_visible(&self, entry: &Entry, now: u64) -> bool {
        entry.lease.is_none_or(|id| {
            self.leases
                .get(&id.0)
                .is_some_and(|lease| lease.deadline > now)
        })
    }

    fn value(&self, key: &[u8], now: u64) -> Option<Bytes> {
        self.entries
            .get(key)
            .filter(|entry| self.is_visible(entry, now))
            .map(|entry| entry.value.clone())
    }

    fn reap_expired(&mut self, now: u64, capacity: usize) -> MetaResult<usize> {
        let expired: Vec<_> = self
            .leases
            .iter()
            .filter(|(_, lease)| now >= lease.deadline)
            .map(|(&id, _)| LeaseId(id))
            .collect();
        for &id in &expired {
            self.remove_lease(id, capacity)?;
        }
        Ok(expired.len())
    }

    fn publish(&mut self, revision: Revision, events: Vec<(MetaKey, WatchEvent)>, capacity: usize) {
        self.subscribers
            .retain(|subscriber| !subscriber.shared.lock().closed);
        for (key, event) in events {
            self.subscribers.retain(|subscriber| {
                if revision < subscriber.first_revision
                    || !subscriber.range.contains(key.as_slice())
                {
                    return true;
                }
                let mut queue = subscriber.shared.lock();
                if queue.closed {
                    return false;
                }
                queue.queue.push_back(Ok(event.clone()));
                self.pending_wakers.extend(queue.waker.take());
                true
            });
            self.history.push_back((revision, event));
        }
        self.trim_history(capacity);
    }

    fn trim_history(&mut self, capacity: usize) {
        while self.history.len() > capacity {
            if let Some((dropped, _)) = self.history.pop_front() {
                while self.history.front().is_some_and(|(rev, _)| *rev == dropped) {
                    self.history.pop_front();
                }
                self.compacted_through = dropped.0;
            }
        }
    }

    fn remove_lease(&mut self, id: LeaseId, capacity: usize) -> MetaResult<()> {
        let keys: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.lease == Some(id))
            .map(|(key, _)| MetaKey(key.clone()))
            .collect();
        if !keys.is_empty() {
            let revision = self.advance_revision()?;
            let mut events = Vec::with_capacity(keys.len());
            for key in keys {
                self.entries.remove(&key.0);
                events.push((key.clone(), WatchEvent::Delete { key, revision }));
            }
            self.publish(revision, events, capacity);
        }
        self.leases.remove(&id.0);
        Ok(())
    }
}

fn index(seq: IdSequence) -> usize {
    match seq {
        IdSequence::Db => 0,
        IdSequence::Table => 1,
        IdSequence::Partition => 2,
        IdSequence::Txn => 3,
        IdSequence::Stage => 4,
        IdSequence::RlJob => 5,
        IdSequence::Node => 6,
        IdSequence::Pin => 7,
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

/// A single-node, volatile metadata store with one lock for reads and writes.
///
/// Reads and initial snapshots hide keys whose leases have expired or are
/// unknown, without allocating a revision. Batch and lease writes reap expired
/// leases first. Call [`Self::reap_expired`] periodically for timely watch events.
/// Expiration occurs at or after the deadline, in ascending lease-ID order.
/// Deadlines use saturating millisecond arithmetic, so a zero TTL expires
/// immediately. Renewal resets the deadline using the original TTL.
/// Each removal with bound keys gets a revision and emits deletes in key order.
/// Batch limits and lease references are checked before expectations, which all
/// see the pre-batch state. Every applied batch gets one revision, including
/// empty and expectation-only batches.
///
/// All read consistencies are equivalent. A future minimum revision returns
/// `Unavailable` immediately. Each list page is a snapshot of its own revision.
/// Its cursor is the inclusive first unreturned key. Paging across calls can
/// observe changes between pages. ID allocation is per sequence, starts at one,
/// and leaves the metadata revision unchanged.
///
/// # Not for production use
///
/// `MemMetaStore` keeps all state in process memory and writes nothing to disk;
/// every key, lease and ID counter is lost when the process exits. It exists
/// for tests and the in-memory development setup (M1/M2). It may only be paired
/// with the memory object-store backend (`storage.backend = memory`): table
/// heads in this store point at snapshots in the object store, and the two
/// must share a lifetime. The factory/startup check that rejects other
/// pairings belongs to the storage backend factory (P9), not to this type.
/// The durable single-node implementation is `ferrolap-meta-local` (M3).
///
/// Watches enqueue replay or a key-ordered snapshot under the same lock that
/// publishes live events. Snapshot puts and the sync marker share the snapshot
/// revision. Live queues are unbounded. Replay
/// history discards whole revisions, so a revision larger than the configured
/// capacity can leave the history empty. A watch from a revision includes that
/// revision, or emits a single compaction marker and closes if the requested
/// revision is at or below the compaction watermark.
#[derive(Debug)]
pub struct MemMetaStore {
    state: Mutex<State>,
    limits: MetaLimits,
    watch_capacity: usize,
    clock: Clock,
}

impl MemMetaStore {
    /// Creates a store with phase-zero limits, 10,000 retained watch events and a real clock.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                next_ids: [1; 8],
                ..State::default()
            }),
            limits: MetaLimits::phase0(),
            watch_capacity: 10_000,
            clock: Clock::Real(Instant::now()),
        }
    }

    /// Sets the limits used to validate write batches.
    ///
    /// # Errors
    ///
    /// Returns `InvalidArgument` if `limits.max_key_bytes` exceeds 1024.
    /// The finite upper bound used by [`KeyRange::all`] and all-`0xFF` prefixes
    /// requires keys shorter than [`KEY_SPACE_END_LEN`].
    pub fn with_limits(mut self, limits: MetaLimits) -> Result<Self> {
        if limits.max_key_bytes >= KEY_SPACE_END_LEN {
            return Err(Error::invalid_argument(format!(
                "max_key_bytes must be at most {} (got {})",
                KEY_SPACE_END_LEN - 1,
                limits.max_key_bytes
            )));
        }
        self.limits = limits;
        Ok(self)
    }

    /// Sets the replay history capacity in events and trims existing history.
    pub fn with_watch_capacity(mut self, events: usize) -> Self {
        self.watch_capacity = events;
        if let Ok(state) = self.state.get_mut() {
            state.trim_history(events);
        }
        self
    }

    /// Uses a manual clock, rebasing existing deadlines to preserve remaining TTL.
    pub fn with_manual_clock(mut self, clock: ManualClock) -> Self {
        let previous_now = self.clock.now_ms();
        let now = clock.now_ms();
        if let Ok(state) = self.state.get_mut() {
            for lease in state.leases.values_mut() {
                lease.deadline = now.saturating_add(lease.deadline.saturating_sub(previous_now));
            }
        }
        self.clock = Clock::Manual(clock);
        self
    }

    /// Returns the last allocated revision (initially zero) without reaping leases.
    pub fn revision(&self) -> Revision {
        let state = match self.lock_state() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        Revision(state.revision)
    }

    /// Removes expired leases and publishes deletes for their bound keys.
    ///
    /// Returns the number of leases removed. A deployment that needs timely
    /// expiry events must call this periodically (a background task is out of
    /// scope for this test store). The same transition runs before every batch
    /// and lease write.
    pub fn reap_expired(&self) -> MetaResult<usize> {
        let (mut state, now) = self.state_at_now()?;
        state.reap_expired(now, self.watch_capacity)
    }

    fn lock_state(&self) -> LockResult<Locked<'_>> {
        let wrap = |guard| Locked { guard: Some(guard) };
        self.state
            .lock()
            .map(wrap)
            .map_err(|poisoned| PoisonError::new(wrap(poisoned.into_inner())))
    }

    fn state_at_now(&self) -> MetaResult<(Locked<'_>, u64)> {
        let state = self
            .lock_state()
            .map_err(|_| MetaError::Internal("metadata lock poisoned".into()))?;
        Ok((state, self.clock.now_ms()))
    }

    fn state_for_write(&self) -> MetaResult<(Locked<'_>, u64)> {
        let (mut state, now) = self.state_at_now()?;
        state.reap_expired(now, self.watch_capacity)?;
        Ok((state, now))
    }

    fn check_sizes(&self, ops: &[MetaOp]) -> MetaResult<()> {
        check_limit(LimitKind::BatchOps, ops.len(), self.limits.max_batch_ops)?;
        for op in ops {
            check_limit(LimitKind::KeyBytes, sizes(op).0, self.limits.max_key_bytes)?;
        }
        let mut total = 0usize;
        for op in ops {
            let (key, value) = sizes(op);
            if matches!(op, MetaOp::Put { .. } | MetaOp::PutLeased { .. }) {
                check_limit(LimitKind::ValueBytes, value, self.limits.max_value_bytes)?;
            }
            total = total.saturating_add(key).saturating_add(value);
        }
        check_limit(LimitKind::BatchBytes, total, self.limits.max_batch_bytes)
    }
}

impl Drop for MemMetaStore {
    fn drop(&mut self) {
        let state = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        for subscriber in &state.subscribers {
            let waker = {
                let mut queue = subscriber.shared.lock();
                queue.ended = true;
                queue.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

impl Default for MemMetaStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl MetaStore for MemMetaStore {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        let (state, now) = self.state_at_now()?;
        state.read_revision(opt)?;
        Ok(state.value(key, now))
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        let (state, now) = self.state_at_now()?;
        let revision = state.read_revision(opt)?;
        Ok((
            revision,
            keys.iter()
                .map(|key| state.value(key.as_slice(), now))
                .collect(),
        ))
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        // Caller-owned bytes are re-homed before locking (see `write_batch`).
        let range = own_range(range);
        let cursor = cursor.map(|cursor| ListCursor(own_bytes(&cursor.0)));
        let (state, now) = self.state_at_now()?;
        if limit == 0 {
            return Err(MetaError::Internal("list limit must be > 0".into()));
        }
        let revision = state.read_revision(opt)?;
        if range.is_empty_range() {
            return Ok(ListPage {
                revision,
                pairs: Vec::new(),
                next: None,
            });
        }
        if cursor
            .as_ref()
            .is_some_and(|cursor| !range.contains(&cursor.0))
        {
            return Err(MetaError::Internal(
                "list cursor is outside the range".into(),
            ));
        }
        let start = cursor.map_or(range.start.0, |cursor| cursor.0);
        let mut entries = state
            .entries
            .range(start..range.end.0)
            .filter(|(_, entry)| state.is_visible(entry, now));
        let pairs = entries
            .by_ref()
            .take(limit)
            .map(|(key, entry)| (MetaKey(key.clone()), entry.value.clone()))
            .collect();
        let next = entries.next().map(|(key, _)| ListCursor(key.clone()));
        Ok(ListPage {
            revision,
            pairs,
            next,
        })
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        // Re-home caller bytes before taking the lock: a custom `Bytes` owner's `Drop`
        // may call back into the store, so nothing caller-owned may be freed under it.
        let ops = own_ops(ops);
        let (mut state, now) = self.state_for_write()?;
        self.check_sizes(&ops)?;
        for op in &ops {
            if let MetaOp::PutLeased { lease, .. } = op
                && !state.leases.contains_key(&lease.0)
            {
                return Err(MetaError::LeaseNotFound(*lease));
            }
        }
        for op in &ops {
            if let MetaOp::Expect { key, expected } = op {
                let actual = state.value(key.as_slice(), now);
                if actual != *expected {
                    return Ok(BatchOutcome::Conflict {
                        key: key.clone(),
                        actual,
                    });
                }
            }
        }

        let revision = state.advance_revision()?;
        let mut events = Vec::new();
        for op in ops {
            let (key, value, lease) = match op {
                MetaOp::Put { key, value } => (key, value, None),
                MetaOp::PutLeased { key, value, lease } => (key, value, Some(lease)),
                MetaOp::Delete { key } => {
                    if state.entries.remove(&key.0).is_some() {
                        events.push((key.clone(), WatchEvent::Delete { key, revision }));
                    }
                    continue;
                }
                MetaOp::Expect { .. } => continue,
            };
            state.entries.insert(
                key.0.clone(),
                Entry {
                    value: value.clone(),
                    lease,
                },
            );
            events.push((
                key.clone(),
                WatchEvent::Put {
                    key,
                    value,
                    revision,
                },
            ));
        }
        state.publish(revision, events, self.watch_capacity);
        Ok(BatchOutcome::Applied { revision })
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        let (mut state, _) = self.state_at_now()?;
        let next = &mut state.next_ids[index(seq)];
        let start = *next;
        let end = start
            .checked_add(n)
            .ok_or_else(|| MetaError::Internal("metadata ID overflow".into()))?;
        *next = end;
        Ok(start..end)
    }

    fn limits(&self) -> MetaLimits {
        self.limits
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        let (mut state, now) = self.state_for_write()?;
        let id = state
            .last_lease_id
            .checked_add(1)
            .ok_or_else(|| MetaError::Internal("lease ID overflow".into()))?;
        state.last_lease_id = id;
        state.leases.insert(
            id,
            Lease {
                ttl,
                deadline: now.saturating_add(millis(ttl)),
            },
        );
        Ok(LeaseInfo {
            id: LeaseId(id),
            ttl,
        })
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        let (mut state, now) = self.state_for_write()?;
        let lease = state
            .leases
            .get_mut(&id.0)
            .ok_or(MetaError::LeaseNotFound(id))?;
        lease.deadline = now.saturating_add(millis(lease.ttl));
        Ok(LeaseInfo { id, ttl: lease.ttl })
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        let (mut state, _) = self.state_for_write()?;
        if !state.leases.contains_key(&id.0) {
            return Err(MetaError::LeaseNotFound(id));
        }
        state.remove_lease(id, self.watch_capacity)
    }

    /// Starts a watch over the half-open range. An initial snapshot ends with
    /// a sync marker at the same revision as its key-ordered puts.
    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        let range = own_range(range);
        let (mut state, now) = self.state_at_now()?;
        let mut queue = WatchQueue::default();
        let snapshot_revision = Revision(state.revision);
        let mut first_revision = Revision(state.revision.saturating_add(1));
        match start {
            WatchStart::Now => {}
            WatchStart::FromRevision(revision) => {
                if revision.0 <= state.compacted_through {
                    queue.queue.push_back(Ok(WatchEvent::Compacted {
                        oldest_available: Revision(state.compacted_through.saturating_add(1)),
                    }));
                    queue.ended = true;
                } else {
                    first_revision = first_revision.max(revision);
                    for (rev, event) in &state.history {
                        if *rev >= revision
                            && let WatchEvent::Put { key, .. } | WatchEvent::Delete { key, .. } =
                                event
                            && range.contains(key.as_slice())
                        {
                            queue.queue.push_back(Ok(event.clone()));
                        }
                    }
                }
            }
            WatchStart::InitialSnapshot => {
                for (key, entry) in &state.entries {
                    if range.contains(key) && state.is_visible(entry, now) {
                        queue.queue.push_back(Ok(WatchEvent::Put {
                            key: MetaKey(key.clone()),
                            value: entry.value.clone(),
                            revision: snapshot_revision,
                        }));
                    }
                }
                queue.queue.push_back(Ok(WatchEvent::Synced {
                    revision: snapshot_revision,
                }));
            }
        }
        let ended = queue.ended;
        let shared = Arc::new(WatchShared {
            inner: Mutex::new(queue),
        });
        if !ended {
            state.subscribers.push(Subscriber {
                range,
                first_revision,
                shared: Arc::clone(&shared),
            });
        }
        Ok(Box::pin(WatchReceiver(shared)))
    }
}

fn own_bytes(bytes: &Bytes) -> Bytes {
    Bytes::copy_from_slice(bytes)
}

fn own_key(key: MetaKey) -> MetaKey {
    MetaKey(own_bytes(&key.0))
}

fn own_range(range: KeyRange) -> KeyRange {
    KeyRange::new(own_bytes(&range.start.0), own_bytes(&range.end.0))
}

fn own_ops(ops: Vec<MetaOp>) -> Vec<MetaOp> {
    ops.into_iter()
        .map(|op| match op {
            MetaOp::Put { key, value } => MetaOp::Put {
                key: own_key(key),
                value: own_bytes(&value),
            },
            MetaOp::Delete { key } => MetaOp::Delete { key: own_key(key) },
            MetaOp::Expect { key, expected } => MetaOp::Expect {
                key: own_key(key),
                expected: expected.as_ref().map(own_bytes),
            },
            MetaOp::PutLeased { key, value, lease } => MetaOp::PutLeased {
                key: own_key(key),
                value: own_bytes(&value),
                lease,
            },
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use futures::{FutureExt, StreamExt, future::join_all};
    use tokio::sync::Barrier;
    use tokio::task::yield_now;
    use tokio::time::timeout;

    use super::*;
    use crate::ReadConsistency;

    fn put(key: &'static str, value: impl Into<Bytes>) -> MetaOp {
        MetaOp::Put {
            key: MetaKey::new(key),
            value: value.into(),
        }
    }

    fn leased(key: &'static str, lease: LeaseId) -> MetaOp {
        MetaOp::PutLeased {
            key: MetaKey::new(key),
            value: Bytes::from_static(b"value"),
            lease,
        }
    }

    async fn apply(store: &MemMetaStore, ops: Vec<MetaOp>) -> Revision {
        let BatchOutcome::Applied { revision } = store.write_batch(ops).await.unwrap() else {
            panic!("expected applied batch");
        };
        revision
    }

    async fn event(watch: &mut WatchStream) -> WatchEvent {
        timeout(Duration::from_secs(5), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn memory_store_passes_conformance_suite() {
        timeout(
            Duration::from_secs(10),
            crate::conformance::run_all(|| Arc::new(MemMetaStore::new())),
        )
        .await
        .expect("memory store conformance suite timed out");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cas_snapshot_reads_and_id_allocations() {
        let store = Arc::new(MemMetaStore::new());
        let start = Arc::new(Barrier::new(32));
        let tasks = (0..32).map(|index| {
            let (store, start) = (Arc::clone(&store), Arc::clone(&start));
            tokio::spawn(async move {
                start.wait().await;
                store
                    .write_batch(vec![
                        MetaOp::Expect {
                            key: MetaKey::new("race"),
                            expected: None,
                        },
                        put("race", index.to_string()),
                    ])
                    .await
                    .unwrap()
            })
        });
        let winners = join_all(tasks)
            .await
            .into_iter()
            .map(|result| result.unwrap())
            .filter(|outcome| matches!(outcome, BatchOutcome::Applied { .. }))
            .count();
        assert_eq!(winners, 1);

        let start = Arc::new(Barrier::new(4));
        let writer = {
            let (store, start) = (Arc::clone(&store), Arc::clone(&start));
            tokio::spawn(async move {
                start.wait().await;
                for counter in 0..200 {
                    let value = Bytes::from(counter.to_string());
                    apply(&store, vec![put("a", value.clone()), put("b", value)]).await;
                    yield_now().await;
                }
            })
        };
        let readers = (0..3).map(|_| {
            let (store, start) = (Arc::clone(&store), Arc::clone(&start));
            tokio::spawn(async move {
                let keys = [MetaKey::new("a"), MetaKey::new("b")];
                let mut previous = Revision(0);
                start.wait().await;
                for _ in 0..500 {
                    let (revision, values) =
                        store.get_many(&keys, ReadOptions::default()).await.unwrap();
                    assert_eq!(
                        values[0], values[1],
                        "read observed a partially applied batch"
                    );
                    assert!(revision >= previous, "read revision decreased");
                    previous = revision;
                    yield_now().await;
                }
            })
        });
        for result in join_all(readers).await {
            result.unwrap();
        }
        writer.await.unwrap();

        let start = Arc::new(Barrier::new(8));
        let allocators = (0..8).map(|_| {
            let (store, start) = (Arc::clone(&store), Arc::clone(&start));
            tokio::spawn(async move {
                let mut ids = Vec::new();
                start.wait().await;
                for _ in 0..50 {
                    ids.extend(store.next_id(IdSequence::Txn, 1).await.unwrap());
                    yield_now().await;
                }
                ids
            })
        });
        let ids: std::collections::BTreeSet<_> = join_all(allocators)
            .await
            .into_iter()
            .flat_map(|result| result.unwrap())
            .collect();
        assert_eq!(ids, (1..=400).collect());
    }

    #[tokio::test]
    async fn lease_expiry_respects_renewal_and_emits_delete() {
        let clock = ManualClock::new();
        let store = MemMetaStore::new().with_manual_clock(clock.clone());
        let lease = store.lease_grant(Duration::from_secs(10)).await.unwrap();
        let written = apply(&store, vec![leased("leased", lease.id)]).await;
        let mut watch = store.watch(KeyRange::all(), WatchStart::Now).await.unwrap();
        clock.advance(Duration::from_millis(9_999));
        assert!(
            store
                .get(b"leased", ReadOptions::default())
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(store.lease_keep_alive(lease.id).await, Ok(lease.clone()));
        clock.advance(Duration::from_millis(2));
        assert!(
            store
                .get(b"leased", ReadOptions::default())
                .await
                .unwrap()
                .is_some()
        );
        clock.advance(Duration::from_millis(9_999));
        assert_eq!(
            store.get(b"leased", ReadOptions::default()).await.unwrap(),
            None
        );
        assert_eq!(
            store.lease_keep_alive(lease.id).await,
            Err(MetaError::LeaseNotFound(lease.id))
        );
        let revision = Revision(written.0 + 1);
        assert_eq!(store.revision(), revision);
        assert_eq!(
            event(&mut watch).await,
            WatchEvent::Delete {
                key: MetaKey::new("leased"),
                revision
            }
        );
        assert!(watch.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn expired_keys_are_hidden_until_explicit_reap_notifies_watchers() {
        let clock = ManualClock::new();
        let store = MemMetaStore::new().with_manual_clock(clock.clone());
        let lease = store.lease_grant(Duration::from_secs(10)).await.unwrap();
        let written = apply(&store, vec![leased("leased", lease.id)]).await;
        let range = KeyRange::prefix(b"leased");
        let mut watch = store.watch(range.clone(), WatchStart::Now).await.unwrap();
        clock.advance(Duration::from_secs(11));

        let opt = ReadOptions::default();
        assert_eq!(store.get(b"leased", opt).await, Ok(None));
        assert_eq!(
            store.get_many(&[MetaKey::new("leased")], opt).await,
            Ok((written, vec![None]))
        );
        assert_eq!(
            store.list(range.clone(), 1, None, opt).await,
            Ok(ListPage {
                revision: written,
                pairs: vec![],
                next: None,
            })
        );
        let mut snapshot = store
            .watch(range.clone(), WatchStart::InitialSnapshot)
            .await
            .unwrap();
        assert_eq!(
            event(&mut snapshot).await,
            WatchEvent::Synced { revision: written }
        );
        let mut replay = store
            .watch(range, WatchStart::FromRevision(written))
            .await
            .unwrap();
        assert_eq!(
            event(&mut replay).await,
            WatchEvent::Put {
                key: MetaKey::new("leased"),
                value: Bytes::from_static(b"value"),
                revision: written,
            }
        );
        assert_eq!(store.revision(), written);
        assert_eq!(store.next_id(IdSequence::Pin, 1).await, Ok(1..2));
        assert_eq!(store.revision(), written);
        assert!(watch.next().now_or_never().is_none());

        assert_eq!(store.reap_expired(), Ok(1));
        let revision = Revision(written.0 + 1);
        assert_eq!(
            event(&mut watch).await,
            WatchEvent::Delete {
                key: MetaKey::new("leased"),
                revision,
            }
        );
        assert_eq!(store.reap_expired(), Ok(0));
        assert_eq!(store.revision(), revision);
    }

    #[tokio::test]
    async fn write_reaps_expired_keys_before_checking_expectations() {
        let clock = ManualClock::new();
        let store = MemMetaStore::new().with_manual_clock(clock.clone());
        let lease = store.lease_grant(Duration::from_secs(1)).await.unwrap();
        let previous = apply(&store, vec![leased("key", lease.id)]).await;
        let mut watch = store.watch(KeyRange::all(), WatchStart::Now).await.unwrap();
        clock.advance(Duration::from_secs(1));

        let key = MetaKey::new("key");
        let revision = apply(
            &store,
            vec![
                MetaOp::Expect {
                    key: key.clone(),
                    expected: None,
                },
                put("key", "replacement"),
            ],
        )
        .await;
        assert_eq!(revision, Revision(previous.0 + 2));
        assert_eq!(store.revision(), revision);
        assert_eq!(
            event(&mut watch).await,
            WatchEvent::Delete {
                key: key.clone(),
                revision: Revision(previous.0 + 1),
            }
        );
        assert_eq!(
            event(&mut watch).await,
            WatchEvent::Put {
                key,
                value: Bytes::from_static(b"replacement"),
                revision,
            }
        );
    }

    #[tokio::test]
    async fn simultaneous_expiry_is_ordered_by_lease_id_and_zero_ttl_expires_immediately() {
        let clock = ManualClock::new();
        let store = MemMetaStore::new().with_manual_clock(clock.clone());
        let first = store.lease_grant(Duration::from_secs(1)).await.unwrap().id;
        let second = store.lease_grant(Duration::from_secs(1)).await.unwrap().id;
        assert_eq!(first, LeaseId(1));
        assert_eq!(second, LeaseId(2));
        let written = apply(
            &store,
            vec![leased("a", second), leased("z", first), leased("b", first)],
        )
        .await;
        let mut watch = store.watch(KeyRange::all(), WatchStart::Now).await.unwrap();
        clock.advance(Duration::from_secs(1));
        let (revision, values) = store
            .get_many(&["a", "b", "z"].map(MetaKey::new), ReadOptions::default())
            .await
            .unwrap();
        assert_eq!(values, [None, None, None]);
        assert_eq!(revision, written);
        assert_eq!(store.reap_expired(), Ok(2));
        let revision = Revision(written.0 + 2);
        for (key, offset) in [("b", 1), ("z", 1), ("a", 2)] {
            assert_eq!(
                event(&mut watch).await,
                WatchEvent::Delete {
                    key: MetaKey::new(key),
                    revision: Revision(written.0 + offset)
                }
            );
        }
        let zero = store.lease_grant(Duration::ZERO).await.unwrap().id;
        assert_eq!(
            store.write_batch(vec![leased("zero", zero)]).await,
            Err(MetaError::LeaseNotFound(zero))
        );
        assert_eq!(store.revision(), revision);
        assert!(watch.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn watch_compaction_trims_whole_revisions() {
        let store = MemMetaStore::new().with_watch_capacity(3);
        let range = KeyRange::all();
        for i in 1..=6 {
            assert_eq!(
                apply(&store, vec![put("key", i.to_string())]).await,
                Revision(i)
            );
        }
        let mut compacted = store
            .watch(range.clone(), WatchStart::FromRevision(Revision(1)))
            .await
            .unwrap();
        let oldest = Revision(4);
        assert_eq!(
            event(&mut compacted).await,
            WatchEvent::Compacted {
                oldest_available: oldest
            }
        );
        assert_eq!(compacted.next().now_or_never(), Some(None));

        let mut replay = store
            .watch(range.clone(), WatchStart::FromRevision(oldest))
            .await
            .unwrap();
        for i in 4..=6 {
            assert_eq!(
                event(&mut replay).await,
                WatchEvent::Put {
                    key: MetaKey::new("key"),
                    value: Bytes::from(i.to_string()),
                    revision: Revision(i),
                }
            );
        }
        assert!(replay.next().now_or_never().is_none());
        let large = apply(&store, (0..5).map(|i| put("key", i.to_string())).collect()).await;
        let next = Revision(large.0 + 1);
        let mut compacted = store
            .watch(range.clone(), WatchStart::FromRevision(large))
            .await
            .unwrap();
        assert_eq!(
            event(&mut compacted).await,
            WatchEvent::Compacted {
                oldest_available: next
            }
        );
        assert_eq!(compacted.next().now_or_never(), Some(None));
        assert!(store.lock_state().unwrap().history.is_empty());

        let mut watch = store
            .watch(range, WatchStart::FromRevision(next))
            .await
            .unwrap();
        assert!(watch.next().now_or_never().is_none());
        apply(&store, vec![put("key", "live")]).await;
        assert_eq!(
            event(&mut watch).await,
            WatchEvent::Put {
                key: MetaKey::new("key"),
                value: Bytes::from_static(b"live"),
                revision: next,
            }
        );
    }

    #[test]
    fn watch_waker_can_reenter_store() {
        use futures::task::{ArcWake, waker_ref};

        struct Reenter(Arc<MemMetaStore>, std::sync::atomic::AtomicBool);

        impl ArcWake for Reenter {
            fn wake_by_ref(this: &Arc<Self>) {
                assert_eq!(
                    this.0.get(b"key", ReadOptions::default()).now_or_never(),
                    Some(Ok(Some(Bytes::from_static(b"value"))))
                );
                this.1.store(true, Ordering::Relaxed);
            }
        }

        let store = Arc::new(MemMetaStore::new());
        let mut watch = store
            .watch(KeyRange::all(), WatchStart::Now)
            .now_or_never()
            .unwrap()
            .unwrap();
        let reenter = Arc::new(Reenter(
            Arc::clone(&store),
            std::sync::atomic::AtomicBool::new(false),
        ));
        let waker = waker_ref(&reenter);
        assert!(
            watch
                .as_mut()
                .poll_next(&mut Context::from_waker(&waker))
                .is_pending()
        );

        let (done, result) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let outcome = store.write_batch(vec![put("key", "value")]).now_or_never();
            assert!(matches!(
                watch.next().now_or_never(),
                Some(Some(Ok(WatchEvent::Put { .. })))
            ));
            done.send(outcome).unwrap();
        });
        assert_eq!(
            result
                .recv_timeout(Duration::from_secs(5))
                .expect("write blocked while waking watcher"),
            Some(Ok(BatchOutcome::Applied {
                revision: Revision(1)
            }))
        );
        writer.join().unwrap();
        assert!(reenter.1.load(Ordering::Relaxed));
    }

    #[test]
    fn with_limits_rejects_keys_beyond_the_finite_key_space_bound() {
        let mut limits = MetaLimits {
            max_key_bytes: 1024,
            ..MetaLimits::phase0()
        };
        let store = MemMetaStore::new().with_limits(limits).unwrap();
        assert_eq!(store.limits().max_key_bytes, 1024);

        limits.max_key_bytes = 1025;
        let err = MemMetaStore::new().with_limits(limits).err().unwrap();
        assert_eq!(err.kind(), &ferrolap_common::ErrorKind::InvalidArgument);
    }

    #[test]
    fn caller_owned_bytes_are_never_dropped_under_the_store_lock() {
        struct Reenter {
            data: &'static [u8],
            store: Arc<MemMetaStore>,
        }

        impl AsRef<[u8]> for Reenter {
            fn as_ref(&self) -> &[u8] {
                self.data
            }
        }

        impl Drop for Reenter {
            fn drop(&mut self) {
                let _ = self.store.revision();
            }
        }

        let store = Arc::new(MemMetaStore::new());
        fn owned(store: &Arc<MemMetaStore>, data: &'static [u8]) -> Bytes {
            Bytes::from_owner(Reenter {
                data,
                store: Arc::clone(store),
            })
        }

        let worker = {
            let store = Arc::clone(&store);
            let (start, end) = (owned(&store, b"a"), owned(&store, b"z"));
            let (key, value) = (owned(&store, b"k"), owned(&store, b"v"));
            std::thread::spawn(move || {
                let mut watch = store
                    .watch(KeyRange::new(start, end), WatchStart::Now)
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                store
                    .write_batch(vec![MetaOp::Put {
                        key: MetaKey::new(key.clone()),
                        value,
                    }])
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                store
                    .write_batch(vec![MetaOp::Delete {
                        key: MetaKey::new(key),
                    }])
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                store
                    .write_batch(vec![put("b", "1"), put("c", "2")])
                    .now_or_never()
                    .unwrap()
                    .unwrap();
                for cursor in [None, Some(ListCursor(owned(&store, b"b")))] {
                    store
                        .list(
                            KeyRange::new(owned(&store, b"a"), owned(&store, b"z")),
                            10,
                            cursor,
                            ReadOptions::default(),
                        )
                        .now_or_never()
                        .unwrap()
                        .unwrap();
                }
                drop(watch.next().now_or_never());
                drop(watch);
                store
                    .write_batch(vec![put("m", "1")])
                    .now_or_never()
                    .unwrap()
                    .unwrap();
            })
        };
        let (done, result) = std::sync::mpsc::channel();
        std::thread::spawn(move || done.send(worker.join()).unwrap());
        result
            .recv_timeout(Duration::from_secs(5))
            .expect("store lock held while dropping caller-owned bytes")
            .unwrap();
    }

    #[tokio::test]
    async fn dropped_watch_is_pruned_on_write() {
        let store = MemMetaStore::new();
        let watch = store
            .watch(KeyRange::prefix(b"other"), WatchStart::Now)
            .await
            .unwrap();
        drop(watch);
        assert_eq!(apply(&store, vec![put("key", "value")]).await, Revision(1));
        assert!(store.lock_state().unwrap().subscribers.is_empty());
    }

    #[tokio::test]
    async fn no_op_batches_advance_revision_without_watch_events() {
        let store = MemMetaStore::new();
        let mut watch = store.watch(KeyRange::all(), WatchStart::Now).await.unwrap();
        assert_eq!(apply(&store, vec![]).await, Revision(1));
        let key = MetaKey::new("absent");
        assert_eq!(
            apply(
                &store,
                vec![MetaOp::Expect {
                    key: key.clone(),
                    expected: None
                }]
            )
            .await,
            Revision(2)
        );
        assert_eq!(
            apply(&store, vec![MetaOp::Delete { key }]).await,
            Revision(3)
        );
        assert!(watch.next().now_or_never().is_none());
    }

    #[tokio::test]
    async fn list_bounds_and_inclusive_cursor() {
        let store = MemMetaStore::new();
        let revision = apply(&store, vec![put("a", "a"), put("b", "b")]).await;
        let opt = ReadOptions::default();
        let range = KeyRange::new("a", "c");
        let first = store.list(range.clone(), 1, None, opt).await.unwrap();
        assert_eq!(first.next, Some(ListCursor(Bytes::from_static(b"b"))));
        let second = store.list(range.clone(), 1, first.next, opt).await.unwrap();
        assert_eq!(
            second.pairs,
            [(MetaKey::new("b"), Bytes::from_static(b"b"))]
        );
        assert_eq!(second.next, None);
        assert!(matches!(
            store
                .list(range, 1, Some(ListCursor(Bytes::from_static(b"c"))), opt)
                .await,
            Err(MetaError::Internal(_))
        ));
        for range in [KeyRange::new("a", "a"), KeyRange::new("b", "a")] {
            assert_eq!(
                store.list(range, 1, None, opt).await,
                Ok(ListPage {
                    revision,
                    pairs: vec![],
                    next: None
                })
            );
        }
    }

    #[tokio::test]
    async fn list_all_covers_the_accepted_key_space() {
        let store = MemMetaStore::new();
        let largest = MetaKey::new(vec![u8::MAX; store.limits().max_key_bytes]);
        let expected = [MetaKey::new(""), MetaKey::new("a"), largest];
        apply(
            &store,
            expected
                .iter()
                .rev()
                .map(|key| MetaOp::Put {
                    key: key.clone(),
                    value: Bytes::from_static(b"value"),
                })
                .collect(),
        )
        .await;
        let page = store
            .list(KeyRange::all(), 3, None, ReadOptions::default())
            .await
            .unwrap();
        assert_eq!(
            page.pairs
                .into_iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(page.next, None);
    }

    #[tokio::test]
    async fn id_allocation_starts_at_one_and_overflow_preserves_state() {
        let store = MemMetaStore::new();
        let seq = IdSequence::Db;
        assert_eq!(store.next_id(seq, 0).await.unwrap(), 1..1);
        assert!(matches!(
            store.next_id(seq, u64::MAX).await,
            Err(MetaError::Internal(_))
        ));
        assert_eq!(store.next_id(seq, 1).await.unwrap(), 1..2);
        assert_eq!(store.next_id(seq, 0).await.unwrap(), 2..2);
        assert_eq!(store.next_id(seq, 2).await.unwrap(), 2..4);
        assert_eq!(store.revision(), Revision(0));
    }

    #[tokio::test]
    async fn limit_checks_follow_precedence_and_count_expected_bytes() {
        let limits = MetaLimits {
            max_batch_ops: 4,
            max_batch_bytes: 64,
            max_key_bytes: 8,
            max_value_bytes: 16,
        };
        let store = MemMetaStore::new().with_limits(limits).unwrap();
        assert_eq!(store.limits(), limits);
        let long_key = put("too-long!", vec![0; 65]);
        let long_value = put("long", vec![0; 65]);
        let cases = [
            (vec![long_key.clone(); 5], LimitKind::BatchOps, 5),
            (vec![long_value.clone(), long_key], LimitKind::KeyBytes, 9),
            (vec![long_value], LimitKind::ValueBytes, 65),
            (
                vec![
                    put("valid", "v"),
                    MetaOp::Expect {
                        key: MetaKey::new("unknown"),
                        expected: Some(Bytes::from(vec![0; 52])),
                    },
                ],
                LimitKind::BatchBytes,
                65,
            ),
        ];
        for (ops, limit, actual) in cases {
            assert_eq!(
                store.write_batch(ops).await,
                Err(MetaError::TooLarge { limit, actual })
            );
        }
        assert_eq!(store.revision(), Revision(0));
        assert!(
            store
                .list(KeyRange::all(), 10, None, ReadOptions::default())
                .await
                .unwrap()
                .pairs
                .is_empty()
        );
    }

    #[tokio::test]
    async fn reads_require_minimum_revision() {
        let store = MemMetaStore::new();
        let revision = apply(&store, vec![put("key", "value")]).await;
        let keys = [MetaKey::new("key")];
        for consistency in [
            ReadConsistency::Linearizable,
            ReadConsistency::LeaseRead,
            ReadConsistency::Local,
        ] {
            let mut opt = ReadOptions {
                consistency,
                min_revision: Some(Revision(revision.0 + 1)),
            };
            assert_eq!(store.get(b"key", opt).await, Err(MetaError::Unavailable));
            assert_eq!(
                store.get_many(&keys, opt).await,
                Err(MetaError::Unavailable)
            );
            assert_eq!(
                store.list(KeyRange::all(), 1, None, opt).await,
                Err(MetaError::Unavailable)
            );
            for minimum in [Revision(0), revision] {
                opt.min_revision = Some(minimum);
                let value = Bytes::from_static(b"value");
                assert_eq!(store.get(b"key", opt).await, Ok(Some(value.clone())));
                assert_eq!(
                    store.get_many(&keys, opt).await,
                    Ok((revision, vec![Some(value.clone())]))
                );
                assert_eq!(
                    store.list(KeyRange::all(), 1, None, opt).await,
                    Ok(ListPage {
                        revision,
                        pairs: vec![(keys[0].clone(), value)],
                        next: None,
                    })
                );
            }
        }
    }
}
