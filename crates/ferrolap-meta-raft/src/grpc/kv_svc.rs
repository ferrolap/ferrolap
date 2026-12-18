//! KvApi: MetaStore proxy over gRPC with leader-redirect metadata.

use std::convert::Infallible;
use std::time::Duration;

use bytes::Bytes;
use ferrolap_catalog::BatchOutcome;
use ferrolap_catalog::KeyRange;
use ferrolap_catalog::LeaseId;
use ferrolap_catalog::LeaseInfo;
use ferrolap_catalog::LimitKind;
use ferrolap_catalog::ListCursor;
use ferrolap_catalog::ListPage;
use ferrolap_catalog::MetaError;
use ferrolap_catalog::MetaKey;
use ferrolap_catalog::MetaStore;
use ferrolap_catalog::ReadConsistency;
use ferrolap_catalog::ReadOptions;
use ferrolap_catalog::Revision;
use ferrolap_catalog::WatchEvent;
use ferrolap_catalog::WatchStart;
use futures::StreamExt;
use openraft::ReadPolicy;
use openraft::error::ClientWriteError;
use openraft::error::ForwardToLeader;
use openraft::error::LinearizableReadError;
use openraft::error::RaftError;
use serde::Deserialize;
use serde::Serialize;
use tonic::Code;
use tonic::Request as TonicRequest;
use tonic::Response as TonicResponse;
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::BoxFuture;
use tonic::codegen::Service;
use tonic::codegen::http;
use tonic::codegen::{Context, Poll};
use tonic::server::NamedService;
use tonic::server::ServerStreamingService;
use tonic::server::UnaryService;
use tonic_prost::ProstCodec;

use crate::chunk::MAX_DECODING_MESSAGE_SIZE;
use crate::command::IdSequenceWire;
use crate::command::MetaOpWire;
use crate::command::RaftCommand;
use crate::grpc::messages::BytesMsg;
use crate::grpc::raft_svc::MetaRaft;
use crate::network::NodeAddrs;
use crate::raft_sm::RedbRaftStateMachine;
use crate::type_config::AppResponse;
use crate::type_config::TypeConfig;

const SVC: &str = "ferrolap.meta.KvApi";

/// Leader redirect info returned to clients.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LeaderHint {
    /// Leader node id, if known.
    pub leader_id: Option<u64>,
    /// Leader gRPC address, if known.
    pub addr: Option<String>,
}

/// Wire read options.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireReadOptions {
    /// Consistency.
    pub consistency: WireConsistency,
    /// Min revision.
    pub min_revision: Option<u64>,
}

/// Wire consistency.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireConsistency {
    /// Linearizable.
    Linearizable,
    /// LeaseRead.
    LeaseRead,
    /// Local.
    Local,
}

impl From<&ReadOptions> for WireReadOptions {
    fn from(opt: &ReadOptions) -> Self {
        Self {
            consistency: match opt.consistency {
                ReadConsistency::Linearizable => WireConsistency::Linearizable,
                ReadConsistency::LeaseRead => WireConsistency::LeaseRead,
                ReadConsistency::Local => WireConsistency::Local,
            },
            min_revision: opt.min_revision.map(|r| r.0),
        }
    }
}

impl WireReadOptions {
    /// Convert to catalog options.
    pub fn into_options(self) -> ReadOptions {
        ReadOptions {
            consistency: match self.consistency {
                WireConsistency::Linearizable => ReadConsistency::Linearizable,
                WireConsistency::LeaseRead => ReadConsistency::LeaseRead,
                WireConsistency::Local => ReadConsistency::Local,
            },
            min_revision: self.min_revision.map(Revision),
        }
    }
}

/// KvApi request.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum KvRequest {
    /// get
    Get {
        /// Key.
        key: Vec<u8>,
        /// Read options.
        opt: WireReadOptions,
    },
    /// list / scan
    List {
        /// Start inclusive.
        start: Vec<u8>,
        /// End exclusive.
        end: Vec<u8>,
        /// Page size.
        limit: usize,
        /// Cursor.
        cursor: Option<Vec<u8>>,
        /// Read options.
        opt: WireReadOptions,
    },
    /// get_many
    GetMany {
        /// Keys.
        keys: Vec<Vec<u8>>,
        /// Read options.
        opt: WireReadOptions,
    },
    /// write_batch
    WriteBatch {
        /// Ops.
        ops: Vec<MetaOpWire>,
    },
    /// lease_grant
    LeaseGrant {
        /// TTL ms.
        ttl_ms: u64,
    },
    /// lease_keep_alive
    LeaseKeepAlive {
        /// Lease id.
        id: u64,
    },
    /// lease_revoke
    LeaseRevoke {
        /// Lease id.
        id: u64,
    },
    /// next_id
    NextId {
        /// Sequence.
        seq: IdSequenceWire,
        /// Count.
        n: u64,
    },
    /// watch (streaming)
    Watch {
        /// Start inclusive.
        start: Vec<u8>,
        /// End exclusive.
        end: Vec<u8>,
        /// Watch start mode: now / revision / snapshot.
        mode: WireWatchStart,
    },
}

/// Watch start wire form.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireWatchStart {
    /// Now.
    Now,
    /// From revision.
    FromRevision(u64),
    /// Initial snapshot.
    InitialSnapshot,
}

/// KvApi response.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum KvResponse {
    /// Success payload as JSON bytes of the concrete result.
    Ok {
        /// Inner JSON.
        body: Vec<u8>,
    },
    /// MetaError JSON.
    Err {
        /// Error JSON.
        body: Vec<u8>,
    },
    /// Not leader.
    Redirect(LeaderHint),
}

/// Wire form of LimitKind.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireLimitKind {
    /// Batch ops.
    BatchOps,
    /// Batch bytes.
    BatchBytes,
    /// Key bytes.
    KeyBytes,
    /// Value bytes.
    ValueBytes,
}

impl From<LimitKind> for WireLimitKind {
    fn from(limit: LimitKind) -> Self {
        match limit {
            LimitKind::BatchOps => Self::BatchOps,
            LimitKind::BatchBytes => Self::BatchBytes,
            LimitKind::KeyBytes => Self::KeyBytes,
            LimitKind::ValueBytes => Self::ValueBytes,
        }
    }
}

impl From<WireLimitKind> for LimitKind {
    fn from(limit: WireLimitKind) -> Self {
        match limit {
            WireLimitKind::BatchOps => Self::BatchOps,
            WireLimitKind::BatchBytes => Self::BatchBytes,
            WireLimitKind::KeyBytes => Self::KeyBytes,
            WireLimitKind::ValueBytes => Self::ValueBytes,
        }
    }
}

/// Serializable MetaError.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireMetaError {
    /// Timeout.
    Timeout,
    /// Unavailable.
    Unavailable,
    /// Too large.
    TooLarge {
        /// Limit kind.
        limit: WireLimitKind,
        /// Actual.
        actual: u64,
    },
    /// Lease not found.
    LeaseNotFound(u64),
    /// Outcome unknown.
    OutcomeUnknown,
    /// Unsupported.
    Unsupported(String),
    /// Internal.
    Internal(String),
}

impl From<&MetaError> for WireMetaError {
    fn from(err: &MetaError) -> Self {
        match err {
            MetaError::Timeout => Self::Timeout,
            MetaError::Unavailable => Self::Unavailable,
            MetaError::TooLarge { limit, actual } => Self::TooLarge {
                limit: WireLimitKind::from(*limit),
                actual: *actual,
            },
            MetaError::LeaseNotFound(id) => Self::LeaseNotFound(id.0),
            MetaError::OutcomeUnknown => Self::OutcomeUnknown,
            MetaError::Unsupported(s) => Self::Unsupported(s.clone()),
            MetaError::Internal(s) => Self::Internal(s.clone()),
        }
    }
}

impl From<WireMetaError> for MetaError {
    fn from(err: WireMetaError) -> Self {
        match err {
            WireMetaError::Timeout => MetaError::Timeout,
            WireMetaError::Unavailable => MetaError::Unavailable,
            WireMetaError::TooLarge { limit, actual } => MetaError::TooLarge {
                limit: LimitKind::from(limit),
                actual,
            },
            WireMetaError::LeaseNotFound(id) => MetaError::LeaseNotFound(LeaseId(id)),
            WireMetaError::OutcomeUnknown => MetaError::OutcomeUnknown,
            WireMetaError::Unsupported(s) => MetaError::Unsupported(s),
            WireMetaError::Internal(s) => MetaError::Internal(s),
        }
    }
}

/// Wire list page.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireListPage {
    /// Revision.
    pub revision: u64,
    /// Pairs.
    pub pairs: Vec<(Vec<u8>, Vec<u8>)>,
    /// Next cursor.
    pub next: Option<Vec<u8>>,
}

impl From<ListPage> for WireListPage {
    fn from(page: ListPage) -> Self {
        Self {
            revision: page.revision.0,
            pairs: page
                .pairs
                .into_iter()
                .map(|(k, v)| (k.as_slice().to_vec(), v.to_vec()))
                .collect(),
            next: page.next.map(|c| c.0.to_vec()),
        }
    }
}

/// Wire watch event.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireWatchEvent {
    /// Put.
    Put {
        /// Key.
        key: Vec<u8>,
        /// Value.
        value: Vec<u8>,
        /// Revision.
        revision: u64,
    },
    /// Delete.
    Delete {
        /// Key.
        key: Vec<u8>,
        /// Revision.
        revision: u64,
    },
    /// Synced.
    Synced {
        /// Revision.
        revision: u64,
    },
    /// Compacted.
    Compacted {
        /// Oldest available.
        oldest_available: u64,
    },
}

impl From<WatchEvent> for WireWatchEvent {
    fn from(ev: WatchEvent) -> Self {
        match ev {
            WatchEvent::Put {
                key,
                value,
                revision,
            } => Self::Put {
                key: key.as_slice().to_vec(),
                value: value.to_vec(),
                revision: revision.0,
            },
            WatchEvent::Delete { key, revision } => Self::Delete {
                key: key.as_slice().to_vec(),
                revision: revision.0,
            },
            WatchEvent::Synced { revision } => Self::Synced {
                revision: revision.0,
            },
            WatchEvent::Compacted { oldest_available } => Self::Compacted {
                oldest_available: oldest_available.0,
            },
        }
    }
}

impl From<WireWatchEvent> for WatchEvent {
    fn from(ev: WireWatchEvent) -> Self {
        match ev {
            WireWatchEvent::Put {
                key,
                value,
                revision,
            } => WatchEvent::Put {
                key: MetaKey::new(key),
                value: Bytes::from(value),
                revision: Revision(revision),
            },
            WireWatchEvent::Delete { key, revision } => WatchEvent::Delete {
                key: MetaKey::new(key),
                revision: Revision(revision),
            },
            WireWatchEvent::Synced { revision } => WatchEvent::Synced {
                revision: Revision(revision),
            },
            WireWatchEvent::Compacted { oldest_available } => WatchEvent::Compacted {
                oldest_available: Revision(oldest_available),
            },
        }
    }
}

/// Wire batch outcome.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WireBatchOutcome {
    /// Applied.
    Applied {
        /// Revision.
        revision: u64,
    },
    /// Conflict.
    Conflict {
        /// Key.
        key: Vec<u8>,
        /// Actual.
        actual: Option<Vec<u8>>,
    },
}

impl From<&BatchOutcome> for WireBatchOutcome {
    fn from(outcome: &BatchOutcome) -> Self {
        match outcome {
            BatchOutcome::Applied { revision } => Self::Applied {
                revision: revision.0,
            },
            BatchOutcome::Conflict { key, actual } => Self::Conflict {
                key: key.as_slice().to_vec(),
                actual: actual.as_ref().map(|b| b.to_vec()),
            },
        }
    }
}

impl From<WireBatchOutcome> for BatchOutcome {
    fn from(outcome: WireBatchOutcome) -> Self {
        match outcome {
            WireBatchOutcome::Applied { revision } => BatchOutcome::Applied {
                revision: Revision(revision),
            },
            WireBatchOutcome::Conflict { key, actual } => BatchOutcome::Conflict {
                key: MetaKey::new(key),
                actual: actual.map(Bytes::from),
            },
        }
    }
}

/// Wire lease info.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WireLeaseInfo {
    /// Id.
    pub id: u64,
    /// TTL ms.
    pub ttl_ms: u64,
}

impl From<&LeaseInfo> for WireLeaseInfo {
    fn from(info: &LeaseInfo) -> Self {
        Self {
            id: info.id.0,
            ttl_ms: u64::try_from(info.ttl.as_millis()).unwrap_or(u64::MAX),
        }
    }
}

impl From<WireLeaseInfo> for LeaseInfo {
    fn from(info: WireLeaseInfo) -> Self {
        Self {
            id: LeaseId(info.id),
            ttl: Duration::from_millis(info.ttl_ms),
        }
    }
}

/// Map a raft client-write API error to MetaError / redirect.
pub fn map_client_write_error(err: ClientWriteError<TypeConfig>) -> Result<LeaderHint, MetaError> {
    match err {
        ClientWriteError::ForwardToLeader(fwd) => Ok(hint_from_forward(&fwd)),
        ClientWriteError::LogEntryDiscarded(_fwd) => Err(MetaError::OutcomeUnknown),
        ClientWriteError::ChangeMembershipError(e) => {
            Err(MetaError::Internal(format!("change membership: {e}")))
        }
        ClientWriteError::PreconditionFailed(e) => {
            Err(MetaError::Internal(format!("raft precondition: {e}")))
        }
    }
}

fn hint_from_forward(fwd: &ForwardToLeader<TypeConfig>) -> LeaderHint {
    let addr = fwd.leader_node.as_ref().map(|n| n.addr.clone());
    LeaderHint {
        leader_id: fwd.leader_id,
        addr,
    }
}

fn ok_resp<T: Serialize>(v: &T) -> KvResponse {
    KvResponse::Ok {
        body: serde_json::to_vec(v).unwrap_or_default(),
    }
}

fn meta_err_resp(err: MetaError) -> KvResponse {
    KvResponse::Err {
        body: serde_json::to_vec(&WireMetaError::from(&err)).unwrap_or_default(),
    }
}

/// Decode Ok body or Err into MetaResult.
#[allow(dead_code)]
pub fn decode_ok_body<T: for<'de> Deserialize<'de>>(resp: KvResponse) -> Result<T, MetaError> {
    match resp {
        KvResponse::Ok { body } => serde_json::from_slice(&body)
            .map_err(|e| MetaError::Internal(format!("decode kv ok: {e}"))),
        KvResponse::Err { body } => {
            let w: WireMetaError = serde_json::from_slice(&body)
                .map_err(|e| MetaError::Internal(format!("decode kv err: {e}")))?;
            Err(MetaError::from(w))
        }
        KvResponse::Redirect(_) => Err(MetaError::Unavailable),
    }
}

/// gRPC KvApi server.
#[derive(Clone)]
pub struct KvApiServer {
    raft: MetaRaft,
    store: RedbRaftStateMachine,
    addrs: NodeAddrs,
}

impl KvApiServer {
    /// Create server.
    pub fn new(raft: MetaRaft, store: RedbRaftStateMachine, addrs: NodeAddrs) -> Self {
        Self { raft, store, addrs }
    }

    async fn leader_hint(&self, fwd: &ForwardToLeader<TypeConfig>) -> LeaderHint {
        let mut hint = hint_from_forward(fwd);
        if hint.addr.is_none()
            && let Some(id) = hint.leader_id
        {
            hint.addr = self.addrs.get(id).await;
        }
        hint
    }
}

impl NamedService for KvApiServer {
    const NAME: &'static str = SVC;
}

impl Service<http::Request<Body>> for KvApiServer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let this = self.clone();
        Box::pin(async move {
            let path = req.uri().path();
            match path {
                "/ferrolap.meta.KvApi/Call" => {
                    let mut grpc =
                        tonic::server::Grpc::new(ProstCodec::<BytesMsg, BytesMsg>::default())
                            .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE);
                    Ok(grpc.unary(KvCallHandler { server: this }, req).await)
                }
                "/ferrolap.meta.KvApi/Watch" => {
                    let mut grpc =
                        tonic::server::Grpc::new(ProstCodec::<BytesMsg, BytesMsg>::default())
                            .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE);
                    Ok(grpc
                        .server_streaming(KvWatchHandler { server: this }, req)
                        .await)
                }
                _ => {
                    let mut res = http::Response::new(Body::default());
                    *res.status_mut() = http::StatusCode::NOT_FOUND;
                    Ok(res)
                }
            }
        })
    }
}

struct KvCallHandler {
    server: KvApiServer,
}

impl UnaryService<BytesMsg> for KvCallHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let server = self.server.clone();
        Box::pin(async move {
            let req: KvRequest = request
                .into_inner()
                .decode_json()
                .map_err(Status::invalid_argument)?;
            let resp = server.handle_call(req).await;
            let msg = BytesMsg::encode_json(&resp).map_err(Status::internal)?;
            Ok(TonicResponse::new(msg))
        })
    }
}

struct KvWatchHandler {
    server: KvApiServer,
}

impl ServerStreamingService<BytesMsg> for KvWatchHandler {
    type Response = BytesMsg;
    type ResponseStream = futures::stream::BoxStream<'static, Result<BytesMsg, Status>>;
    type Future = BoxFuture<TonicResponse<Self::ResponseStream>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let server = self.server.clone();
        Box::pin(async move {
            let req: KvRequest = request
                .into_inner()
                .decode_json()
                .map_err(Status::invalid_argument)?;
            let stream = server.handle_watch(req).await?;
            Ok(TonicResponse::new(stream))
        })
    }
}

impl KvApiServer {
    async fn handle_call(&self, req: KvRequest) -> KvResponse {
        match req {
            KvRequest::Get { key, opt } => self.read_get(key, opt).await,
            KvRequest::List {
                start,
                end,
                limit,
                cursor,
                opt,
            } => self.read_list(start, end, limit, cursor, opt).await,
            KvRequest::GetMany { keys, opt } => self.read_get_many(keys, opt).await,
            KvRequest::WriteBatch { ops } => self.propose(RaftCommand::WriteBatch { ops }).await,
            KvRequest::LeaseGrant { ttl_ms } => {
                self.propose(RaftCommand::LeaseGrant { ttl_ms }).await
            }
            KvRequest::LeaseKeepAlive { id } => {
                self.propose(RaftCommand::LeaseKeepAlive { id }).await
            }
            KvRequest::LeaseRevoke { id } => self.propose(RaftCommand::LeaseRevoke { id }).await,
            KvRequest::NextId { seq, n } => self.propose(RaftCommand::NextId { seq, n }).await,
            KvRequest::Watch { .. } => {
                meta_err_resp(MetaError::Internal("watch must use Watch RPC".into()))
            }
        }
    }

    async fn propose(&self, cmd: RaftCommand) -> KvResponse {
        if let Err(e) = cmd.encode() {
            return meta_err_resp(e);
        }
        match self.raft.client_write(cmd).await {
            Ok(resp) => self.map_app_response(resp.data),
            Err(RaftError::APIError(err)) => match map_client_write_error(err) {
                Ok(hint) => {
                    let mut h = hint;
                    if h.addr.is_none()
                        && let Some(id) = h.leader_id
                    {
                        h.addr = self.addrs.get(id).await;
                    }
                    KvResponse::Redirect(h)
                }
                Err(e) => meta_err_resp(e),
            },
            Err(RaftError::Fatal(e)) => {
                meta_err_resp(MetaError::Internal(format!("raft fatal: {e}")))
            }
        }
    }

    fn map_app_response(&self, data: AppResponse) -> KvResponse {
        match data {
            AppResponse::BatchApplied { revision } => {
                ok_resp(&WireBatchOutcome::Applied { revision })
            }
            AppResponse::BatchConflict { key, actual } => {
                ok_resp(&WireBatchOutcome::Conflict { key, actual })
            }
            AppResponse::Lease { id, ttl_ms } => ok_resp(&WireLeaseInfo { id, ttl_ms }),
            AppResponse::Ok => ok_resp(&()),
            AppResponse::Ids { start, end } => ok_resp(&(start, end)),
            AppResponse::MetaErr { err } => KvResponse::Err {
                body: serde_json::to_vec(&err).unwrap_or_default(),
            },
        }
    }

    async fn ensure_read(&self, opt: &WireReadOptions) -> Result<(), KvResponse> {
        match opt.consistency {
            WireConsistency::Local => Ok(()),
            WireConsistency::Linearizable => {
                match self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await {
                    Ok(_) => Ok(()),
                    Err(RaftError::APIError(e)) => Err(self.map_read_err(e).await),
                    Err(RaftError::Fatal(e)) => {
                        Err(meta_err_resp(MetaError::Internal(e.to_string())))
                    }
                }
            }
            WireConsistency::LeaseRead => {
                match self.raft.ensure_linearizable(ReadPolicy::LeaseRead).await {
                    Ok(_) => Ok(()),
                    Err(RaftError::APIError(e)) => Err(self.map_read_err(e).await),
                    Err(RaftError::Fatal(e)) => {
                        Err(meta_err_resp(MetaError::Internal(e.to_string())))
                    }
                }
            }
        }
    }

    async fn map_read_err(&self, err: LinearizableReadError<TypeConfig>) -> KvResponse {
        match err {
            LinearizableReadError::ForwardToLeader(fwd) => {
                KvResponse::Redirect(self.leader_hint(&fwd).await)
            }
            LinearizableReadError::QuorumNotEnough(_) => meta_err_resp(MetaError::Unavailable),
        }
    }

    async fn read_get(&self, key: Vec<u8>, opt: WireReadOptions) -> KvResponse {
        if let Err(resp) = self.ensure_read(&opt).await {
            return resp;
        }
        let options = opt.into_options();
        match self.store.store().get(&key, options).await {
            Ok(v) => ok_resp(&v.map(|b| b.to_vec())),
            Err(e) => meta_err_resp(e),
        }
    }

    async fn read_list(
        &self,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: usize,
        cursor: Option<Vec<u8>>,
        opt: WireReadOptions,
    ) -> KvResponse {
        if let Err(resp) = self.ensure_read(&opt).await {
            return resp;
        }
        let range = KeyRange::new(start, end);
        let cur = cursor.map(|c| ListCursor(Bytes::from(c)));
        let options = opt.into_options();
        match self.store.store().list(range, limit, cur, options).await {
            Ok(page) => ok_resp(&WireListPage::from(page)),
            Err(e) => meta_err_resp(e),
        }
    }

    async fn read_get_many(&self, keys: Vec<Vec<u8>>, opt: WireReadOptions) -> KvResponse {
        if let Err(resp) = self.ensure_read(&opt).await {
            return resp;
        }
        let meta_keys: Vec<MetaKey> = keys.into_iter().map(MetaKey::new).collect();
        let options = opt.into_options();
        match self.store.store().get_many(&meta_keys, options).await {
            Ok((rev, vals)) => {
                let wire: (u64, Vec<Option<Vec<u8>>>) = (
                    rev.0,
                    vals.into_iter().map(|v| v.map(|b| b.to_vec())).collect(),
                );
                ok_resp(&wire)
            }
            Err(e) => meta_err_resp(e),
        }
    }

    async fn handle_watch(
        &self,
        req: KvRequest,
    ) -> Result<futures::stream::BoxStream<'static, Result<BytesMsg, Status>>, Status> {
        let KvRequest::Watch { start, end, mode } = req else {
            return Err(Status::invalid_argument("expected Watch request"));
        };
        let range = KeyRange::new(start, end);
        let start = match mode {
            WireWatchStart::Now => WatchStart::Now,
            WireWatchStart::FromRevision(r) => WatchStart::FromRevision(Revision(r)),
            WireWatchStart::InitialSnapshot => WatchStart::InitialSnapshot,
        };
        let stream = self
            .store
            .store()
            .watch(range, start)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let mapped = stream.map(|item| {
            let resp = match item {
                Ok(ev) => ok_resp(&WireWatchEvent::from(ev)),
                Err(e) => meta_err_resp(e),
            };
            BytesMsg::encode_json(&resp).map_err(Status::internal)
        });
        Ok(Box::pin(mapped))
    }
}

/// KvApi client.
#[derive(Clone, Debug)]
pub struct KvApiClient {
    inner: tonic::client::Grpc<tonic::transport::Channel>,
    addr: String,
}

impl KvApiClient {
    /// Connect.
    pub async fn connect(addr: impl AsRef<str>) -> Result<Self, tonic::transport::Error> {
        let addr = addr.as_ref().to_string();
        let endpoint = format!("http://{addr}");
        let channel = tonic::transport::Endpoint::from_shared(endpoint)?
            .connect()
            .await?;
        Ok(Self {
            inner: tonic::client::Grpc::new(channel)
                .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE),
            addr,
        })
    }

    /// Remote address.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Unary Call RPC.
    pub async fn call(&mut self, req: KvRequest) -> Result<KvResponse, Status> {
        self.inner
            .ready()
            .await
            .map_err(|e| Status::new(Code::Unknown, format!("Service was not ready: {e}")))?;
        let path = http::uri::PathAndQuery::try_from("/ferrolap.meta.KvApi/Call")
            .map_err(|e| Status::internal(e.to_string()))?;
        let msg = BytesMsg::encode_json(&req).map_err(Status::internal)?;
        let codec = ProstCodec::<BytesMsg, BytesMsg>::default();
        let resp: TonicResponse<BytesMsg> = self
            .inner
            .unary(TonicRequest::new(msg), path, codec)
            .await?;
        resp.into_inner().decode_json().map_err(Status::internal)
    }

    /// Server-streaming Watch RPC.
    pub async fn watch(&mut self, req: KvRequest) -> Result<tonic::Streaming<BytesMsg>, Status> {
        self.inner
            .ready()
            .await
            .map_err(|e| Status::new(Code::Unknown, format!("Service was not ready: {e}")))?;
        let path = http::uri::PathAndQuery::try_from("/ferrolap.meta.KvApi/Watch")
            .map_err(|e| Status::internal(e.to_string()))?;
        let msg = BytesMsg::encode_json(&req).map_err(Status::internal)?;
        let codec = ProstCodec::<BytesMsg, BytesMsg>::default();
        let resp: TonicResponse<tonic::Streaming<BytesMsg>> = self
            .inner
            .server_streaming(TonicRequest::new(msg), path, codec)
            .await?;
        Ok(resp.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::error::ForwardReason;

    #[test]
    fn log_entry_discarded_maps_to_outcome_unknown() {
        let fwd = ForwardToLeader {
            leader_id: Some(2),
            leader_node: None,
            reason: ForwardReason::NotLeader,
        };
        let err = ClientWriteError::LogEntryDiscarded(fwd);
        let mapped = map_client_write_error(err);
        assert!(matches!(mapped, Err(MetaError::OutcomeUnknown)));
    }

    #[test]
    fn forward_to_leader_maps_to_hint() {
        let fwd = ForwardToLeader {
            leader_id: Some(1),
            leader_node: Some(openraft::BasicNode {
                addr: "127.0.0.1:9".into(),
            }),
            reason: ForwardReason::NotLeader,
        };
        let err = ClientWriteError::ForwardToLeader(fwd);
        let mapped = map_client_write_error(err).expect("redirect");
        assert_eq!(mapped.leader_id, Some(1));
        assert_eq!(mapped.addr.as_deref(), Some("127.0.0.1:9"));
    }
}
