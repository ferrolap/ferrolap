//! Transaction-wide write budget (storage design §6.2 "本事务写缓冲",
//! §6.3 "本事务已写文件数"; S11 allows several writers per transaction).
//!
//! Every reservation is an RAII guard released exactly once: on success,
//! on error, or when a `write()` / `finish()` future is dropped mid-await.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Write-buffer bytes and written-but-uncommitted segment count shared by
/// all live writers of one transaction on one table.
///
/// Writers hold the `Arc`; the entry disappears with the last live writer.
/// Segments of writers that already finished are not counted for writers
/// opened later in the same transaction; the commit-time check still applies.
#[derive(Debug, Default)]
pub(crate) struct TxnShared {
    memory: AtomicU64,
    files: AtomicU64,
}

impl TxnShared {
    /// Bytes currently reserved by the transaction's writers.
    #[cfg(test)]
    pub(crate) fn memory(&self) -> u64 {
        self.memory.load(Ordering::Acquire)
    }

    /// Reserve `bytes` only if the total stays within `quota` (atomic CAS).
    pub(crate) fn try_reserve(
        self: &Arc<Self>,
        bytes: u64,
        quota: Option<u64>,
    ) -> Option<MemReservation> {
        let reserved = cas(&self.memory, |current| {
            let next = current.saturating_add(bytes);
            quota.is_none_or(|quota| next <= quota).then_some(next)
        })
        .is_ok();
        reserved.then(|| MemReservation {
            shared: Arc::clone(self),
            bytes,
        })
    }

    /// Reserve `bytes` unconditionally, for memory that already exists.
    pub(crate) fn force_reserve(self: &Arc<Self>, bytes: u64) -> MemReservation {
        self.memory.fetch_add(bytes, Ordering::AcqRel);
        MemReservation {
            shared: Arc::clone(self),
            bytes,
        }
    }

    /// Atomically claim one segment slot if `published + claimed + 1 <= max`.
    pub(crate) fn try_claim_file(
        self: &Arc<Self>,
        published: u64,
        max: u32,
    ) -> Result<FileSlot, u64> {
        cas(&self.files, |claimed| {
            let total = published.saturating_add(claimed).saturating_add(1);
            (total <= u64::from(max)).then_some(claimed + 1)
        })
        .map(|_| FileSlot {
            shared: Some(Arc::clone(self)),
        })
        .map_err(|claimed| published.saturating_add(claimed).saturating_add(1))
    }
}

/// Compare-and-swap loop: apply `update` atomically, or return the current
/// value if `update` refuses it.
fn cas(cell: &AtomicU64, update: impl Fn(u64) -> Option<u64>) -> Result<u64, u64> {
    let mut current = cell.load(Ordering::Acquire);
    loop {
        let next = update(current).ok_or(current)?;
        match cell.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(previous) => return Ok(previous),
            Err(actual) => current = actual,
        }
    }
}

/// Reserved write-buffer bytes; released on drop.
#[derive(Debug)]
pub(crate) struct MemReservation {
    shared: Arc<TxnShared>,
    bytes: u64,
}

impl MemReservation {
    pub(crate) fn empty(shared: &Arc<TxnShared>) -> Self {
        Self {
            shared: Arc::clone(shared),
            bytes: 0,
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Fold another reservation of the same transaction into this one.
    pub(crate) fn absorb(&mut self, mut other: MemReservation) {
        self.bytes = self.bytes.saturating_add(other.bytes);
        other.bytes = 0;
    }

    /// Grow or shrink to `bytes` (for memory that already exists).
    pub(crate) fn resize(&mut self, bytes: u64) {
        if bytes > self.bytes {
            self.shared
                .memory
                .fetch_add(bytes - self.bytes, Ordering::AcqRel);
        } else {
            self.shared
                .memory
                .fetch_sub(self.bytes - bytes, Ordering::AcqRel);
        }
        self.bytes = bytes;
    }
}

impl Drop for MemReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.shared.memory.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}

/// A claimed segment slot. Released on drop unless [`FileSlot::keep`] is
/// called after the segment has been stored.
#[derive(Debug)]
pub(crate) struct FileSlot {
    shared: Option<Arc<TxnShared>>,
}

impl FileSlot {
    /// The segment exists: keep it counted for the transaction.
    pub(crate) fn keep(mut self) {
        self.shared = None;
    }
}

impl Drop for FileSlot {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            shared.files.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservations_are_released_exactly_once() {
        let shared = Arc::new(TxnShared::default());
        let first = shared.try_reserve(60, Some(100)).unwrap();
        assert!(
            shared.try_reserve(50, Some(100)).is_none(),
            "CAS refuses overflow"
        );
        let mut table = MemReservation::empty(&shared);
        table.absorb(first);
        table.absorb(shared.try_reserve(40, Some(100)).unwrap());
        assert_eq!((table.bytes(), shared.memory()), (100, 100));
        let mut encoded = shared.force_reserve(10);
        encoded.resize(30);
        assert_eq!(shared.memory(), 130);
        drop(table);
        drop(encoded);
        assert_eq!(shared.memory(), 0);
    }

    #[test]
    fn file_slots_are_claimed_atomically_and_released_unless_kept() {
        let shared = Arc::new(TxnShared::default());
        let kept = shared.try_claim_file(1, 3).unwrap();
        let pending = shared.try_claim_file(1, 3).unwrap();
        assert_eq!(shared.try_claim_file(1, 3).unwrap_err(), 4);
        kept.keep();
        drop(pending);
        let again = shared.try_claim_file(1, 3).unwrap();
        assert_eq!(shared.try_claim_file(1, 3).unwrap_err(), 4);
        drop(again);
    }
}
