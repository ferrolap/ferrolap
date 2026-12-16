//! Raft metadata scaffold for stage 1 (S1-C1).
//!
//! This crate intentionally depends only on workspace-pinned crates. `openraft`,
//! `tonic`, and `prost` land in S1-C2 after explicit approval.
//!
//! Design: `docs/design/metadata.md` §2 / §4 and
//! `docs/design/phase1-batch1-slices.md` §4 (S1-C1).

#![deny(missing_docs)]
#![forbid(unsafe_code)]

mod channel_store;
mod command;
mod state_machine;

pub use channel_store::ChannelMetaStore;
pub use command::{
    IdSequenceWire, MAX_LOG_ENTRY_BYTES, MAX_LOG_ENTRY_OPS, MetaOpWire, RaftCommand,
};
pub use state_machine::{ApplyOutcome, MetaStateMachine};
