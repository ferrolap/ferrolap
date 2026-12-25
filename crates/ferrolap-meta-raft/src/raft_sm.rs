//! Openraft [`RaftStateMachine`] backed by [`MetaStateMachine`] / [`RedbMetaStore`].

use std::io;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ferrolap_catalog::IdSequence;
use ferrolap_catalog::LeaseId;
use ferrolap_meta_local::MetaSnapshotData;
use ferrolap_meta_local::RaftApplyOp;
use ferrolap_meta_local::RaftApplyResult;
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
use sha2::Digest;
use sha2::Sha256;
use tokio::sync::RwLock;

use crate::command::MetaOpWire;
use crate::command::RaftCommand;
use crate::state_machine::ApplyOutcome;
use crate::state_machine::MetaStateMachine;
use crate::type_config::AppResponse;
use crate::type_config::TypeConfig;

const SNAPSHOT_FORMAT_VERSION: u32 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
struct SmSnapState {
    last_applied_log: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
}

/// Snapshot payload before checksum wrapping (metadata.md §2.5).
#[derive(Clone, Debug, Serialize, Deserialize)]
struct SnapshotPayload {
    applied: SmSnapState,
    meta: MetaSnapshotData,
}

/// Versioned snapshot envelope with SHA-256 over `payload`.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct SnapshotEnvelope {
    format_version: u32,
    /// SHA-256 digest of `payload`.
    checksum_sha256: [u8; 32],
    /// JSON-encoded [`SnapshotPayload`].
    payload: Vec<u8>,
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
    /// Open the KV state-machine database at `kv_path`, restoring Raft applied
    /// meta when previously persisted.
    pub fn open(kv_path: impl AsRef<Path>) -> io::Result<Self> {
        let kv_path = kv_path.as_ref().to_path_buf();
        let store = RedbMetaStore::open(&kv_path).map_err(io_err)?;
        let applied = load_applied_blocking(&store)?.unwrap_or_default();
        Ok(Self {
            meta: MetaStateMachine::new(Arc::new(store)),
            applied: Arc::new(RwLock::new(applied)),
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

fn load_applied_blocking(store: &RedbMetaStore) -> io::Result<Option<SmSnapState>> {
    let loaded = store.load_raft_meta_sync().map_err(io_err)?;
    let Some((applied_bytes, membership_bytes)) = loaded else {
        return Ok(None);
    };
    let last_applied_log = serde_json::from_slice(&applied_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let last_membership = serde_json::from_slice(&membership_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok(Some(SmSnapState {
        last_applied_log,
        last_membership,
    }))
}

fn encode_applied_blobs(state: &SmSnapState) -> io::Result<(Vec<u8>, Vec<u8>)> {
    let applied = serde_json::to_vec(&state.last_applied_log)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let membership = serde_json::to_vec(&state.last_membership)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    Ok((applied, membership))
}

fn command_to_op(command: RaftCommand) -> RaftApplyOp {
    match command {
        RaftCommand::WriteBatch { ops } => {
            RaftApplyOp::WriteBatch(ops.into_iter().map(MetaOpWire::into_op).collect())
        }
        RaftCommand::LeaseGrant { ttl_ms } => RaftApplyOp::LeaseGrant {
            ttl: Duration::from_millis(ttl_ms),
        },
        RaftCommand::LeaseKeepAlive { id } => RaftApplyOp::LeaseKeepAlive { id: LeaseId(id) },
        RaftCommand::LeaseRevoke { id } => RaftApplyOp::LeaseRevoke { id: LeaseId(id) },
        RaftCommand::NextId { seq, n } => RaftApplyOp::NextId {
            seq: IdSequence::from(seq),
            n,
        },
    }
}

fn result_to_response(result: RaftApplyResult) -> AppResponse {
    match result {
        RaftApplyResult::None => AppResponse::Ok,
        RaftApplyResult::Batch(outcome) => AppResponse::from_outcome(ApplyOutcome::Batch(outcome)),
        RaftApplyResult::Lease(info) => AppResponse::from_outcome(ApplyOutcome::Lease(info)),
        RaftApplyResult::Revoked => AppResponse::Ok,
        RaftApplyResult::Ids(range) => AppResponse::from_outcome(ApplyOutcome::Ids(range)),
        RaftApplyResult::MetaErr(err) => AppResponse::MetaErr {
            err: crate::grpc::kv_svc::WireMetaError::from(&err),
        },
    }
}

fn build_envelope(payload: &SnapshotPayload) -> io::Result<Vec<u8>> {
    let payload_bytes = serde_json::to_vec(payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    let mut hasher = Sha256::new();
    hasher.update(&payload_bytes);
    let digest = hasher.finalize();
    let mut checksum = [0u8; 32];
    checksum.copy_from_slice(&digest);
    let envelope = SnapshotEnvelope {
        format_version: SNAPSHOT_FORMAT_VERSION,
        checksum_sha256: checksum,
        payload: payload_bytes,
    };
    serde_json::to_vec(&envelope)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

fn decode_envelope(data: &[u8]) -> io::Result<SnapshotPayload> {
    let envelope: SnapshotEnvelope = serde_json::from_slice(data)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
    if envelope.format_version != SNAPSHOT_FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "unsupported raft snapshot format version {}",
                envelope.format_version
            ),
        ));
    }
    let mut hasher = Sha256::new();
    hasher.update(&envelope.payload);
    let digest = hasher.finalize();
    if digest.as_slice() != envelope.checksum_sha256.as_slice() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "raft snapshot checksum mismatch",
        ));
    }
    serde_json::from_slice(&envelope.payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
}

impl RaftSnapshotBuilder<TypeConfig> for RedbRaftStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>, io::Error> {
        let applied = self.applied.read().await.clone();
        let meta = self.store().export_meta_snapshot().await.map_err(io_err)?;
        // Keep raft blobs inside the table dump aligned with in-memory applied.
        let (applied_bytes, membership_bytes) = encode_applied_blobs(&applied)?;
        let mut meta = meta;
        meta.raft_applied = Some(applied_bytes);
        meta.raft_membership = Some(membership_bytes);

        let payload = SnapshotPayload { applied, meta };
        let data = build_envelope(&payload)?;
        let meta = SnapshotMetaOf::<TypeConfig> {
            last_log_id: payload.applied.last_applied_log,
            last_membership: payload.applied.last_membership.clone(),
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
            let mut next = self.applied.read().await.clone();
            next.last_applied_log = Some(entry.log_id);
            let (op, response_override) = match entry.payload {
                EntryPayload::Blank => (RaftApplyOp::None, None),
                EntryPayload::Normal(cmd) => (command_to_op(cmd), None),
                EntryPayload::Membership(ref mem) => {
                    next.last_membership =
                        StoredMembershipOf::<TypeConfig>::new(Some(entry.log_id), mem.clone());
                    (RaftApplyOp::None, Some(AppResponse::Ok))
                }
            };
            let (applied_bytes, membership_bytes) = encode_applied_blobs(&next)?;
            let result = self
                .store()
                .apply_with_raft_meta(op, applied_bytes, membership_bytes)
                .await
                .map_err(io_err)?;
            {
                let mut applied = self.applied.write().await;
                *applied = next;
            }
            let response = response_override.unwrap_or_else(|| result_to_response(result));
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
        let payload = decode_envelope(&data)?;
        self.store()
            .install_meta_snapshot(payload.meta)
            .await
            .map_err(io_err)?;
        let state = SmSnapState {
            last_applied_log: meta.last_log_id,
            last_membership: meta.last_membership.clone(),
        };
        // Prefer openraft snapshot meta, then re-persist so restart matches.
        let (applied_bytes, membership_bytes) = encode_applied_blobs(&state)?;
        self.store()
            .apply_with_raft_meta(RaftApplyOp::None, applied_bytes, membership_bytes)
            .await
            .map_err(io_err)?;
        {
            let mut applied = self.applied.write().await;
            *applied = state;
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
