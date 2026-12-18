//! RaftService: inter-node append / vote / install_snapshot.

use std::convert::Infallible;
use std::io::Cursor;

use openraft::Raft;
use openraft::alias::SnapshotOf;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::VoteRequest;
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
use tonic::server::UnaryService;
use tonic_prost::ProstCodec;

use crate::chunk::MAX_DECODING_MESSAGE_SIZE;
use crate::grpc::messages::BytesMsg;
use crate::raft_sm::RedbRaftStateMachine;
use crate::type_config::TypeConfig;
use crate::wire::WireAppendResult;
use crate::wire::WireSnapshot;

const SVC: &str = "ferrolap.meta.RaftService";

/// Raft handle used by RaftService / KvApi.
pub type MetaRaft = Raft<TypeConfig, RedbRaftStateMachine>;

/// gRPC server wrapping an openraft [`Raft`] handle.
#[derive(Clone)]
pub struct RaftServiceServer {
    raft: MetaRaft,
}

impl RaftServiceServer {
    /// Create a server for `raft`.
    pub fn new(raft: MetaRaft) -> Self {
        Self { raft }
    }
}

impl NamedService for RaftServiceServer {
    const NAME: &'static str = SVC;
}

impl Service<http::Request<Body>> for RaftServiceServer {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let raft = self.raft.clone();
        Box::pin(async move {
            let path = req.uri().path();
            let mut grpc = tonic::server::Grpc::new(ProstCodec::<BytesMsg, BytesMsg>::default())
                .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE);
            let resp = match path {
                "/ferrolap.meta.RaftService/AppendEntries" => {
                    grpc.unary(AppendEntriesHandler { raft }, req).await
                }
                "/ferrolap.meta.RaftService/Vote" => grpc.unary(VoteHandler { raft }, req).await,
                "/ferrolap.meta.RaftService/InstallSnapshot" => {
                    grpc.unary(InstallSnapshotHandler { raft }, req).await
                }
                _ => {
                    let mut res = http::Response::new(Body::default());
                    *res.status_mut() = http::StatusCode::NOT_FOUND;
                    res
                }
            };
            Ok(resp)
        })
    }
}

struct AppendEntriesHandler {
    raft: MetaRaft,
}

impl UnaryService<BytesMsg> for AppendEntriesHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let raft = self.raft.clone();
        Box::pin(async move {
            let rpc: AppendEntriesRequest<TypeConfig> = request
                .into_inner()
                .decode_json()
                .map_err(Status::invalid_argument)?;
            let result = raft
                .append_entries(rpc)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            let wire = WireAppendResult::from_append(result);
            let msg = BytesMsg::encode_json(&wire).map_err(Status::internal)?;
            Ok(TonicResponse::new(msg))
        })
    }
}

struct VoteHandler {
    raft: MetaRaft,
}

impl UnaryService<BytesMsg> for VoteHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let raft = self.raft.clone();
        Box::pin(async move {
            let rpc: VoteRequest<TypeConfig> = request
                .into_inner()
                .decode_json()
                .map_err(Status::invalid_argument)?;
            let resp = raft
                .vote(rpc)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            let msg = BytesMsg::encode_json(&resp).map_err(Status::internal)?;
            Ok(TonicResponse::new(msg))
        })
    }
}

struct InstallSnapshotHandler {
    raft: MetaRaft,
}

impl UnaryService<BytesMsg> for InstallSnapshotHandler {
    type Response = BytesMsg;
    type Future = BoxFuture<TonicResponse<Self::Response>, Status>;

    fn call(&mut self, request: TonicRequest<BytesMsg>) -> Self::Future {
        let raft = self.raft.clone();
        Box::pin(async move {
            let wire: WireSnapshot = request
                .into_inner()
                .decode_json()
                .map_err(Status::invalid_argument)?;
            let snapshot = SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
                meta: wire.meta,
                snapshot: Cursor::new(wire.data),
            };
            let resp = raft
                .install_full_snapshot(wire.vote, snapshot)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            let msg = BytesMsg::encode_json(&resp).map_err(Status::internal)?;
            Ok(TonicResponse::new(msg))
        })
    }
}

/// Thin RaftService client over a tonic channel.
#[derive(Clone, Debug)]
pub struct RaftServiceClient {
    inner: tonic::client::Grpc<tonic::transport::Channel>,
}

impl RaftServiceClient {
    /// Connect to `addr` like `127.0.0.1:1234`.
    pub async fn connect(addr: impl AsRef<str>) -> Result<Self, tonic::transport::Error> {
        let endpoint = format!("http://{}", addr.as_ref());
        let channel = tonic::transport::Endpoint::from_shared(endpoint)?
            .connect()
            .await?;
        Ok(Self {
            inner: tonic::client::Grpc::new(channel)
                .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE),
        })
    }

    /// Create from an existing channel.
    pub fn new(channel: tonic::transport::Channel) -> Self {
        Self {
            inner: tonic::client::Grpc::new(channel)
                .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE),
        }
    }

    async fn unary(&mut self, method: &str, msg: BytesMsg) -> Result<BytesMsg, Status> {
        self.inner
            .ready()
            .await
            .map_err(|e| Status::new(Code::Unknown, format!("Service was not ready: {e}")))?;
        let path = http::uri::PathAndQuery::try_from(method)
            .map_err(|e| Status::internal(e.to_string()))?;
        let codec = ProstCodec::default();
        let req = TonicRequest::new(msg);
        let resp = self.inner.unary(req, path, codec).await?;
        Ok(resp.into_inner())
    }

    /// AppendEntries RPC.
    pub async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
    ) -> Result<WireAppendResult, Status> {
        let msg = BytesMsg::encode_json(&rpc).map_err(Status::internal)?;
        let out = self
            .unary("/ferrolap.meta.RaftService/AppendEntries", msg)
            .await?;
        out.decode_json().map_err(Status::internal)
    }

    /// Vote RPC.
    pub async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
    ) -> Result<openraft::raft::VoteResponse<TypeConfig>, Status> {
        let msg = BytesMsg::encode_json(&rpc).map_err(Status::internal)?;
        let out = self.unary("/ferrolap.meta.RaftService/Vote", msg).await?;
        out.decode_json().map_err(Status::internal)
    }

    /// Install full snapshot RPC.
    pub async fn install_snapshot(
        &mut self,
        wire: WireSnapshot,
    ) -> Result<openraft::raft::SnapshotResponse<TypeConfig>, Status> {
        let msg = BytesMsg::encode_json(&wire).map_err(Status::internal)?;
        let out = self
            .unary("/ferrolap.meta.RaftService/InstallSnapshot", msg)
            .await?;
        out.decode_json().map_err(Status::internal)
    }
}
