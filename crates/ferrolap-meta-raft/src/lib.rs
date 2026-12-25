//! Raft metadata store for stage 1 (S1-C2).
//!
//! Builds on the S1-C1 command codec and apply path, adding openraft storage,
//! tonic `RaftService` / `KvApi`, and `MetaClient`.
//!
//! Design: `docs/design/metadata.md` §2 / §4.

#![deny(missing_docs)]
#![forbid(unsafe_code)]

mod channel_store;
mod chunk;
mod client;
mod command;
mod grpc;
mod log_store;
mod network;
mod node;
mod raft_sm;
mod state_machine;
mod type_config;
mod wire;

pub use channel_store::ChannelMetaStore;
pub use chunk::{APPEND_CHUNK_BYTES, MAX_DECODING_MESSAGE_SIZE, truncate_append_entries_to_budget};
pub use client::MetaClient;
#[doc(hidden)]
pub use client::WatchTestFault;
pub use command::{
    IdSequenceWire, MAX_LOG_ENTRY_BYTES, MAX_LOG_ENTRY_OPS, MetaOpWire, RaftCommand,
};
pub use grpc::kv_svc::{KvApiClient, KvApiServer, LeaderHint, map_client_write_error};
pub use grpc::raft_svc::{MetaRaft, RaftServiceClient, RaftServiceServer};
pub use log_store::RedbLogStore;
pub use network::{GrpcNetworkFactory, NodeAddrs};
pub use node::{MembershipError, MetaNode, RaftClusterStatus, RaftRole, start_three_node_cluster};
pub use raft_sm::RedbRaftStateMachine;
pub use state_machine::{ApplyOutcome, MetaStateMachine};
pub use type_config::{AppResponse, TypeConfig};
