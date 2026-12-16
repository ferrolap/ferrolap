//! Openraft [`RaftStateMachine`] backed by [`MetaStateMachine`].

use std::io;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use ferrolap_meta_local::RedbMetaStore;
use futures::Stream;
use futures::TryStreamExt;
use openraft::EntryPayload;
use openraft::OptionalSend;
use openraft::alias::LogIdOf;
use openraft::alias::SnapshotMetaOf;
use openraft::alias::SnapshotOf;
use openraft::alias::StoredMembershipOf;
use openraft::storage::EntryResponder;
use openraft::storage::RaftSnapshotBuilder;
use openraft::storage::RaftStateMachine;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::RwLock;

use crate::state_machine::MetaStateMachine;
use crate::type_config::AppResponse;
use crate::type_config::TypeConfig;

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct SmSnapState {
    last_applied_log: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
}

/// Raft state machine applying [`RaftCommand`] into a [`RedbMetaStore`].
pub struct RedbRaftStateMachine {
    meta: MetaStateMachine<RedbMetaStore>,
    applied: Arc<RwLock<SmSnapState>>,
    current_snapshot: Arc<RwLock<Option<Vec<u8>>>>,
    kv_path: std::path::PathBuf,
}

impl Clone for RedbRaftStateMachine {
    fn clone(&self) -> Self {
        Self {
            meta: self.meta.clone(),
            applied: Arc::clone(&self.applied),
            current_snapshot: Arc::clone(&self.current_snapshot),
            kv_path: self.kv_path.clone(),
        }
    }
}

impl std::fmt::Debug for RedbRaftStateMachine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedbRaftStateMachine")
            .field("kv_path", &self.kv_path)
            .finish()
    }
}

impl RedbRaftStateMachine {
    /// Open the KV state-machine database at `kv_path`.
    pub fn open(kv_path: impl AsRef<Path>) -> io::Result<Self> {
        let kv_path = kv_path.as_ref().to_path_buf();
        let store = RedbMetaStore::open(&kv_path).map_err(io_err)?;
        Ok(Self {
            meta: MetaStateMachine::new(Arc::new(store)),
            applied: Arc::new(RwLock::new(SmSnapState::default())),
            current_snapshot: Arc::new(RwLock::new(None)),
            kv_path,
        })
    }

    /// Access the underlying metastore for local reads.
    pub fn store(&self) -> &Arc<RedbMetaStore> {
        self.meta.store()
    }
}

fn io_err(err: impl std::fmt::Display) -> io::Error {
    io::Error::other(err.to_string())
}

impl RaftSnapshotBuilder<TypeConfig> for RedbRaftStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>, io::Error> {
        let applied = self.applied.read().await.clone();
        // Snapshot payload is the applied metadata; KV durability is the redb file itself.
        let data = serde_json::to_vec(&applied)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: applied.last_applied_log,
            last_membership: applied.last_membership.clone(),
        };
        *self.current_snapshot.write().await = Some(data.clone());
        Ok(SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for RedbRaftStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let applied = self.applied.read().await;
        Ok((applied.last_applied_log, applied.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let mut applied = self.applied.write().await;
            applied.last_applied_log = Some(entry.log_id);
            let response = match entry.payload {
                EntryPayload::Blank => AppResponse::Ok,
                EntryPayload::Normal(cmd) => match self.meta.apply(cmd).await {
                    Ok(outcome) => AppResponse::from_outcome(outcome),
                    Err(e) => AppResponse::MetaErr {
                        err: crate::grpc::kv_svc::WireMetaError::from(&e),
                    },
                },
                EntryPayload::Membership(ref mem) => {
                    applied.last_membership =
                        StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), mem.clone());
                    AppResponse::Ok
                }
            };
            drop(applied);
            if let Some(responder) = responder {
                responder.send(response);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let state: SmSnapState = serde_json::from_slice(&data)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        {
            let mut applied = self.applied.write().await;
            *applied = state;
            // Ensure membership matches snapshot meta.
            applied.last_applied_log = meta.last_log_id;
            applied.last_membership = meta.last_membership.clone();
        }
        *self.current_snapshot.write().await = Some(data);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        let data = self.current_snapshot.read().await.clone();
        let Some(data) = data else {
            return Ok(None);
        };
        let applied = self.applied.read().await;
        Ok(Some(SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
            meta: SnapshotMetaOf::<TypeConfig> {
                last_log_id: applied.last_applied_log,
                last_membership: applied.last_membership.clone(),
            },
            snapshot: Cursor::new(data),
        }))
    }
}
