//! Catalog objects, `MetaStore`, and `TxnManager`.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §5.5, `docs/design/metadata.md`
//! (r2.5), and `docs/design/storage-layer.md` §3.6.
//!
//! `CommitExtras` lives here so `TxnManager::commit_extras` does not depend on
//! `ferrolap-storage-api`. The storage crate re-exports it. `Committer` accepts
//! only `CommitExtras` and does not take a `TxnManager`.

mod keys;
mod meta;
mod record;
mod table;
mod txn;

pub use keys::table_head_key;
pub use meta::{
    BatchOutcome, IdSequence, KeyRange, LeaseId, LeaseInfo, LimitKind, ListCursor, ListPage,
    MetaError, MetaExpect, MetaKey, MetaLimits, MetaOp, MetaResult, MetaStore, MetaWrite,
    ReadConsistency, ReadOptions, Revision, WatchEvent, WatchStart, WatchStream,
};
pub use record::{
    CommittedTableVersion, LABEL_RECORD_FORMAT_VERSION, LabelRecord, TXN_RECORD_FORMAT_VERSION,
    TxnRecord, TxnState, decode_label_record, decode_txn_record, encode_label_record,
    encode_txn_record,
};
pub use table::{ColumnMeta, KeysType, Orientation, TableMeta};
pub use txn::{
    AbortReason, BeginTxn, CommitExtras, CommittedVersion, StubTxnManager, TxnHandle, TxnKind,
    TxnManager,
};
