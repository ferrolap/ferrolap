//! Single-node `MetaStore` on redb.
//!
//! Design: `docs/design/metadata.md` §1.5 and `docs/design/storage-layer.md` §3.6.2.
//! This scaffold opens a redb database and checks read-transaction access with
//! `tokio::task::spawn_blocking`. Metadata reads and writes are scheduled for M3.

#![deny(missing_docs)]

mod lock;

pub use lock::{DataDirLock, DataDirLockError};

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, IdSequence, KeyRange, LeaseId, LeaseInfo, ListCursor, ListPage, MetaError,
    MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore, ReadOptions, Revision, WatchStart,
    WatchStream,
};
use redb::ReadableDatabase;

/// Durability of a redb commit. The scaffold records the required level even
/// though the batch writer is not implemented yet.
pub const COMMIT_DURABILITY: redb::Durability = redb::Durability::Immediate;

/// Redb-backed metadata scaffold. Metadata operations currently return unsupported errors.
pub struct RedbMetaStore {
    db: Arc<redb::Database>,
}

impl RedbMetaStore {
    /// Open or create the database used by the scaffold.
    pub fn open(path: impl AsRef<Path>) -> MetaResult<Self> {
        let db = redb::Database::create(path.as_ref()).map_err(|err| {
            MetaError::Internal(format!("open redb {}: {err}", path.as_ref().display()))
        })?;
        Ok(Self { db: Arc::new(db) })
    }

    async fn touch(&self) -> MetaResult<()> {
        let db = Arc::clone(&self.db);
        let joined = tokio::task::spawn_blocking(move || {
            db.begin_read()
                .map(|_| ())
                .map_err(|err| MetaError::Internal(format!("redb begin_read: {err}")))
        })
        .await
        .map_err(|err| MetaError::Internal(format!("spawn_blocking: {err}")))?;
        let _ = COMMIT_DURABILITY;
        joined
    }

    fn not_implemented(&self, op: &str) -> MetaError {
        MetaError::Unsupported(format!(
            "phase-0 scaffold: redb MetaStore::{op} is not implemented"
        ))
    }
}

#[async_trait]
impl MetaStore for RedbMetaStore {
    async fn get(&self, _key: &[u8], _opt: ReadOptions) -> MetaResult<Option<Bytes>> {
        self.touch().await?;
        Err(self.not_implemented("get"))
    }

    async fn list(
        &self,
        _range: KeyRange,
        _limit: usize,
        _cursor: Option<ListCursor>,
        _opt: ReadOptions,
    ) -> MetaResult<ListPage> {
        self.touch().await?;
        Err(self.not_implemented("list"))
    }

    async fn write_batch(&self, _ops: Vec<MetaOp>) -> MetaResult<BatchOutcome> {
        self.touch().await?;
        Err(self.not_implemented("write_batch"))
    }

    async fn next_id(&self, _seq: IdSequence, _n: u64) -> MetaResult<Range<u64>> {
        self.touch().await?;
        Err(self.not_implemented("next_id"))
    }

    fn limits(&self) -> MetaLimits {
        MetaLimits::phase0()
    }

    async fn get_many(
        &self,
        _keys: &[MetaKey],
        _opt: ReadOptions,
    ) -> MetaResult<(Revision, Vec<Option<Bytes>>)> {
        self.touch().await?;
        Err(self.not_implemented("get_many"))
    }

    async fn lease_grant(&self, _ttl: Duration) -> MetaResult<LeaseInfo> {
        self.touch().await?;
        Err(self.not_implemented("lease_grant"))
    }

    async fn lease_keep_alive(&self, _id: LeaseId) -> MetaResult<LeaseInfo> {
        self.touch().await?;
        Err(self.not_implemented("lease_keep_alive"))
    }

    async fn lease_revoke(&self, _id: LeaseId) -> MetaResult<()> {
        self.touch().await?;
        Err(self.not_implemented("lease_revoke"))
    }

    async fn watch(&self, _range: KeyRange, _start: WatchStart) -> MetaResult<WatchStream> {
        self.touch().await?;
        Err(self.not_implemented("watch"))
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
    async fn open_touches_redb_and_get_is_not_implemented() {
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
        let err = store
            .get(b"t/head/", ReadOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(err, MetaError::Unsupported(message) if message.contains("not implemented"))
        );
    }
}
