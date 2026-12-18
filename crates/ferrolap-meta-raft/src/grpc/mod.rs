//! Hand-written tonic RaftService and KvApi.

pub mod kv_svc;
pub(crate) mod messages;
pub mod raft_svc;

pub use kv_svc::{KvApiClient, KvApiServer};
pub use raft_svc::{RaftServiceClient, RaftServiceServer};
