//! Single-node `MetaStore` on redb.
//!
//! Design: `docs/design/metadata.md` §1.5 and `docs/design/storage-layer.md` §3.6.2.

#![deny(missing_docs)]

mod kv_engine;
mod leases;
mod lock;
mod raft_snap;
mod watch;

pub use kv_engine::KvEngine;
pub use lock::{DataDirLock, DataDirLockError};
pub use raft_snap::MetaSnapshotData;

use std::fs::OpenOptions;
use std::io::ErrorKind;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor, ListPage, MetaError,
    MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore, ReadOptions, Revision, WatchEvent,
    WatchStart, WatchStream,
};

use kv_engine::{begin_read, begin_write};
use redb::backends::FileBackend;
use redb::{Database, DatabaseError, StorageError, WriteTransaction};
use watch::Watches;

/// Durability of a redb metadata commit.
pub const COMMIT_DURABILITY: redb::Durability = redb::Durability::Immediate;

type WriteInFlightHook = Arc<dyn Fn() + Send + Sync>;

static WRITE_IN_FLIGHT_HOOK: Mutex<Option<WriteInFlightHook>> = Mutex::new(None);

/// Test-only hook run after a committable write is applied and before `commit`.
///
/// Unset, this is a no-op. Hidden from the product API; integration tests use it
/// to prove a batch has entered the write path and has not yet returned.
///
/// Only set this from an isolated helper process. The hook runs while a redb
/// write transaction and the watch publish lock are still held, so re-entering
/// the same store's write or watch paths may deadlock.
#[doc(hidden)]
pub fn set_write_in_flight_hook(hook: Option<Arc<dyn Fn() + Send + Sync>>) {
    let previous = std::mem::replace(&mut *WRITE_IN_FLIGHT_HOOK.lock().unwrap(), hook);
    drop(previous);
}

/// Single-node metadata store backed by a redb file.
///
/// [`RedbMetaStore::close`] fences the store: it waits for operations already
/// running on blocking threads, then closes the database file. Later
/// operations return [`MetaError::Unavailable`]. Handles held by tasks that
/// outlive their server therefore cannot write after its data directory lock
/// is released.
pub struct RedbMetaStore {
    db: Arc<RwLock<Option<redb::Database>>>,
    watches: Arc<Watches>,
    /// 拒绝新操作的非阻塞标志。`reject_new` 只置位；`close` 置位后再等待
    /// 在途操作并释放文件。
    closed: Arc<AtomicBool>,
}

impl RedbMetaStore {
    /// Open or create a redb database at the given file path.
    pub fn open(path: impl AsRef<Path>) -> MetaResult<Self> {
        let path = path.as_ref();
        let db = Self::open_database(path)
            .map_err(|err| MetaError::Internal(format!("open redb {}: {err}", path.display())))?;
        KvEngine::initialize(&db)?;
        let (_, revision) = begin_read(&db, ReadOptions::default())?;
        Ok(Self {
            db: Arc::new(RwLock::new(Some(db))),
            watches: Arc::new(Watches::new(revision)),
            closed: Arc::new(AtomicBool::new(false)),
        })
    }

    /// 非阻塞：拒绝后续新操作，不等待在途操作，也不关闭数据库文件。
    ///
    /// 给 `Server` Drop 兜底用，避免在显式 `close` 之前产生新写入。
    /// 在途操作仍可完成。可重复调用。
    pub fn reject_new(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    /// Wait for running operations, then close the database file.
    ///
    /// Blocks the calling thread until operations that already hold the fence
    /// finish; they run on blocking threads and do not need the caller's
    /// runtime. Every later operation returns [`MetaError::Unavailable`].
    /// Idempotent. Must not be called from the write-in-flight hook, which
    /// runs while the fence is held.
    pub fn close(&self) {
        self.reject_new();
        let mut guard = self.db.write().unwrap_or_else(PoisonError::into_inner);
        // Destroy the database under the write lock, so a concurrent `close`
        // returns only after redb has released the file.
        drop(guard.take());
        drop(guard);
    }

    fn open_database(path: &Path) -> Result<Database, DatabaseError> {
        match Database::open(path) {
            Err(DatabaseError::Storage(StorageError::Io(err)))
                if err.kind() == ErrorKind::NotFound => {}
            result => return result,
        }

        // Initialize only a file created exclusively by this call.
        let file = match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::AlreadyExists => return Database::open(path),
            Err(err) => return Err(err.into()),
        };
        Database::builder().create_with_backend(FileBackend::new(file)?)
    }

    /// Run `operation` under the same fence as async helpers, on the calling thread.
    fn with_db_sync<T>(
        &self,
        operation: impl FnOnce(&redb::Database) -> MetaResult<T>,
    ) -> MetaResult<T> {
        if self.closed.load(Ordering::Acquire) {
            return Err(MetaError::Unavailable);
        }
        let guard = self.db.read().unwrap_or_else(PoisonError::into_inner);
        if self.closed.load(Ordering::Acquire) {
            return Err(MetaError::Unavailable);
        }
        match guard.as_ref() {
            Some(db) => operation(db),
            None => Err(MetaError::Unavailable),
        }
    }

    async fn blocking<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&redb::Database) -> MetaResult<T> + Send + 'static,
    ) -> MetaResult<T> {
        let db = Arc::clone(&self.db);
        let closed = Arc::clone(&self.closed);
        tokio::task::spawn_blocking(move || {
            // Hold the fence for the whole operation so `close` waits for it.
            if closed.load(Ordering::Acquire) {
                return Err(MetaError::Unavailable);
            }
            let guard = db.read().unwrap_or_else(PoisonError::into_inner);
            if closed.load(Ordering::Acquire) {
                return Err(MetaError::Unavailable);
            }
            match guard.as_ref() {
                Some(db) => operation(db),
                None => Err(MetaError::Unavailable),
            }
        })
        .await
        .map_err(|err| MetaError::Internal(format!("spawn_blocking: {err}")))?
    }

    async fn write<T: Send + 'static>(
        &self,
        operation: impl Fn(&WriteTransaction, u64, &mut Vec<WatchEvent>) -> MetaResult<T>
        + Send
        + 'static,
        should_commit: impl FnOnce(&T) -> bool + Send + 'static,
    ) -> MetaResult<T> {
        let watches = Arc::clone(&self.watches);
        self.blocking(move |db| {
            watches.write(|committed| {
                let mut txn = begin_write(db)?;
                let now = leases::now_ms();
                let mut events = Vec::new();
                if leases::reap(&txn, now, &mut events)? {
                    // Reclamation is independent of the outcome of the requested write.
                    txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
                    committed.append(&mut events);
                    txn = begin_write(db)?;
                }

                let result = operation(&txn, now, &mut events)?;
                if should_commit(&result) {
                    let hook = WRITE_IN_FLIGHT_HOOK.lock().unwrap().clone();
                    if let Some(hook) = hook {
                        hook();
                    }
                    txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
                    committed.extend(events);
                } else {
                    txn.abort().map_err(kv_engine::redb_error)?;
                }
                Ok(result)
            })
        })
        .await
    }
}

/// State-machine side effect applied together with Raft applied-meta persistence.
#[derive(Debug)]
pub enum RaftApplyOp {
    /// Blank or membership-only entry (no MetaStore mutation).
    None,
    /// `write_batch`.
    WriteBatch(Vec<MetaOp>),
    /// `lease_grant`.
    LeaseGrant {
        /// Lease TTL.
        ttl: Duration,
    },
    /// `lease_keep_alive`.
    LeaseKeepAlive {
        /// Lease id.
        id: LeaseId,
    },
    /// `lease_revoke`.
    LeaseRevoke {
        /// Lease id.
        id: LeaseId,
    },
    /// `next_id`.
    NextId {
        /// Sequence namespace.
        seq: IdSequence,
        /// How many ids to allocate.
        n: u64,
    },
}

/// Result of [`RedbMetaStore::apply_with_raft_meta`].
#[derive(Debug)]
pub enum RaftApplyResult {
    /// No MetaStore mutation (blank / membership).
    None,
    /// Batch outcome (Applied or Conflict).
    Batch(BatchOutcome),
    /// Lease grant / keep-alive.
    Lease(LeaseInfo),
    /// Lease revoke completed.
    Revoked,
    /// Allocated id range.
    Ids(Range<u64>),
    /// Application-level error from the op; Raft applied-meta was still committed.
    MetaErr(MetaError),
}

impl RedbMetaStore {
    /// Load opaque Raft `last_applied` / `last_membership` blobs, if any.
    pub async fn load_raft_meta(&self) -> MetaResult<Option<(Vec<u8>, Vec<u8>)>> {
        self.blocking(kv_engine::get_raft_meta).await
    }

    /// Synchronous variant of [`Self::load_raft_meta`] for store `open` paths.
    pub fn load_raft_meta_sync(&self) -> MetaResult<Option<(Vec<u8>, Vec<u8>)>> {
        self.with_db_sync(kv_engine::get_raft_meta)
    }

    /// Apply a Raft command side effect and persist applied-meta in the **same**
    /// redb write transaction (crash-safe with `NextId` / leases).
    ///
    /// On `BatchOutcome::Conflict` the batch mutations are not applied, but the
    /// Raft meta (and any lease reap performed while checking) is still committed
    /// so `last_applied` stays aligned with the Raft log.
    pub async fn apply_with_raft_meta(
        &self,
        op: RaftApplyOp,
        applied: Vec<u8>,
        membership: Vec<u8>,
    ) -> MetaResult<RaftApplyResult> {
        let watches = Arc::clone(&self.watches);
        self.blocking(move |db| {
            watches.write(|committed| {
                let mut txn = begin_write(db)?;
                let now = leases::now_ms();
                let mut events = Vec::new();
                if leases::reap(&txn, now, &mut events)? {
                    txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
                    committed.append(&mut events);
                    txn = begin_write(db)?;
                }

                kv_engine::put_raft_meta(&txn, &applied, &membership)?;
                let result = match op {
                    RaftApplyOp::None => RaftApplyResult::None,
                    RaftApplyOp::WriteBatch(ops) => {
                        match KvEngine::apply_at(&txn, &ops, now, &mut events) {
                            Ok(outcome) => RaftApplyResult::Batch(outcome),
                            Err(err) => RaftApplyResult::MetaErr(err),
                        }
                    }
                    RaftApplyOp::LeaseGrant { ttl } => match leases::grant(&txn, ttl, now) {
                        Ok(info) => RaftApplyResult::Lease(info),
                        Err(err) => RaftApplyResult::MetaErr(err),
                    },
                    RaftApplyOp::LeaseKeepAlive { id } => match leases::keep_alive(&txn, id, now) {
                        Ok(info) => RaftApplyResult::Lease(info),
                        Err(err) => RaftApplyResult::MetaErr(err),
                    },
                    RaftApplyOp::LeaseRevoke { id } => {
                        match leases::revoke(&txn, id, now, &mut events) {
                            Ok(()) => RaftApplyResult::Revoked,
                            Err(err) => RaftApplyResult::MetaErr(err),
                        }
                    }
                    RaftApplyOp::NextId { seq, n } => {
                        match kv_engine::next_id_in_txn(&txn, seq, n) {
                            Ok(range) => RaftApplyResult::Ids(range),
                            Err(err) => RaftApplyResult::MetaErr(err),
                        }
                    }
                };

                // Conflict: drop batch mutations by aborting and rewriting only raft meta
                // (+ any prior committed reap). Applied/other outcomes commit in place.
                if matches!(
                    &result,
                    RaftApplyResult::Batch(BatchOutcome::Conflict { .. })
                ) {
                    txn.abort().map_err(kv_engine::redb_error)?;
                    let txn = begin_write(db)?;
                    kv_engine::put_raft_meta(&txn, &applied, &membership)?;
                    txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
                    return Ok(result);
                }

                let hook = WRITE_IN_FLIGHT_HOOK.lock().unwrap().clone();
                if let Some(hook) = hook {
                    hook();
                }
                txn.commit().map_err(|_| MetaError::OutcomeUnknown)?;
                committed.extend(events);
                Ok(result)
            })
        })
        .await
    }

    /// Export all durable tables for a Raft snapshot (metadata.md §2.5).
    pub async fn export_meta_snapshot(&self) -> MetaResult<MetaSnapshotData> {
        self.blocking(raft_snap::export_snapshot).await
    }

    /// Atomically replace all durable tables from a snapshot and rebuild the
    /// watch buffer (subscribers observe compaction through the new revision).
    pub async fn install_meta_snapshot(&self, data: MetaSnapshotData) -> MetaResult<()> {
        let watches = Arc::clone(&self.watches);
        self.blocking(move |db| {
            let revision = raft_snap::install_snapshot(db, &data)?;
            watches.reset(revision)?;
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl MetaStore for RedbMetaStore {
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        let key = Bytes::copy_from_slice(key);
        self.blocking(move |db| KvEngine::get(db, &key, opt)).await
    }

    async fn list(
        &self,
        range: KeyRange,
        limit: usize,
        cursor: Option<ListCursor>,
        opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.blocking(move |db| KvEngine::list(db, range, limit, cursor, opt))
            .await
    }

    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        self.write(
            move |txn, now, events| KvEngine::apply_at(txn, &ops, now, events),
            |outcome| matches!(outcome, BatchOutcome::Applied { .. }),
        )
        .await
    }

    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<Range<u64>> {
        self.blocking(move |db| KvEngine::next_id(db, seq, n)).await
    }

    fn limits(&self) -> MetaLimits {
        MetaLimits::phase0()
    }

    async fn get_many(
        &self,
        keys: &[MetaKey],
        opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        let keys = keys.to_vec();
        self.blocking(move |db| KvEngine::read_many(db, &keys, opt))
            .await
    }

    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo> {
        self.write(move |txn, now, _| leases::grant(txn, ttl, now), |_| true)
            .await
    }

    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo> {
        self.write(
            move |txn, now, _| leases::keep_alive(txn, id, now),
            |_| true,
        )
        .await
    }

    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()> {
        self.write(
            move |txn, now, events| leases::revoke(txn, id, now, events),
            |_| true,
        )
        .await
    }

    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<WatchStream> {
        let watches = Arc::clone(&self.watches);
        self.blocking(move |db| watches.subscribe(db, range, start))
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    struct ScratchDir(std::path::PathBuf);

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn open_touches_redb_and_missing_get_is_none() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("ferrolap-redb-{}-{nanos}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        let dir = ScratchDir(path);
        let store = RedbMetaStore::open(dir.0.join("meta.redb")).unwrap();
        assert_eq!(store.limits(), MetaLimits::phase0());
        assert!(matches!(COMMIT_DURABILITY, redb::Durability::Immediate));
        let missing = store
            .get(b"t/head/", ReadOptions::default())
            .await
            .expect("get of a missing key must succeed");
        assert_eq!(missing, None);
    }

    #[tokio::test]
    async fn close_refuses_later_operations_and_frees_the_file() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-redb-close-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir(&path).unwrap();
        let dir = ScratchDir(path);
        let file = dir.0.join("meta.redb");
        let store = RedbMetaStore::open(&file).unwrap();
        store.next_id(IdSequence::Txn, 1).await.unwrap();
        store.close();
        store.close();
        assert!(matches!(
            store.get(b"k", ReadOptions::default()).await,
            Err(MetaError::Unavailable)
        ));
        assert!(matches!(
            store.next_id(IdSequence::Txn, 1).await,
            Err(MetaError::Unavailable)
        ));
        // The closed store no longer holds redb's file lock, while the old
        // handle is still alive.
        let reopened = RedbMetaStore::open(&file).unwrap();
        assert_eq!(reopened.next_id(IdSequence::Txn, 1).await.unwrap(), 2..3);
        drop(store);
    }

    #[tokio::test]
    async fn reject_new_refuses_writes_without_releasing_the_file() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-redb-reject-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir(&path).unwrap();
        let dir = ScratchDir(path);
        let file = dir.0.join("meta.redb");
        let store = RedbMetaStore::open(&file).unwrap();
        store.next_id(IdSequence::Txn, 1).await.unwrap();
        store.reject_new();
        store.reject_new();
        assert!(matches!(
            store.get(b"k", ReadOptions::default()).await,
            Err(MetaError::Unavailable)
        ));
        assert!(matches!(
            store.next_id(IdSequence::Txn, 1).await,
            Err(MetaError::Unavailable)
        ));
        // reject_new 不关闭文件；显式 close 之后才能按关闭语义重开。
        store.close();
        let reopened = RedbMetaStore::open(&file).unwrap();
        assert_eq!(reopened.next_id(IdSequence::Txn, 1).await.unwrap(), 2..3);
    }
}
