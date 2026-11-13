//! Table-format traits, snapshots, and the phase-0 row-store test double.
//!
//! Design: `docs/design/storage-layer.md` (r3.12) §3 and §5, and
//! `docs/design/phase1-standalone-mvp.md` §5. When those documents disagree
//! about a storage type, r3.12 wins.
//!
//! `TableHead` is exactly `version`, `snapshot_path`, and `data_epoch`.
//! NDV sketch bytes on column statistics are opaque; only `ferrolap-stats`
//! encodes or decodes them. This crate does not depend on DataFusion.

mod commit;
mod format;
mod head;
mod manifest;
mod mem;
mod phase0;
mod predicate;

pub use commit::{
    CommitOp, CommitOutcome, CommitResult, Committer, FileChanges, PendingCommit,
    RejectingCommitter, SnapshotDiff, WriteOptions, WriteSource, WriteStats,
};
pub use ferrolap_common::Version;
pub use format::{
    FormatCaps, PointLookup, PredicateOps, RowStore, SegmentFormat, SegmentWriteContext,
    SegmentWriter, TableFormat, TableHandle, TableReader, TableWriter,
};
pub use head::EngineKind;
pub use manifest::{
    ColumnRange, ColumnStats, DataFileEntry, DeletionVectorRef, FileId, Manifest, ManifestKind,
    ManifestOrigin, ManifestRef, ResolvedSnapshot, SNAPSHOT_FORMAT_VERSION, SegmentFormatId,
    Snapshot, SnapshotOp, SnapshotSet, StatValue, TableHead, TableSummary, new_file_id,
};
pub use mem::MemEngine;
pub use phase0::{PHASE0_PK_UNIQUE_WRITE, ensure_phase0_write};
pub use predicate::{
    AggPushdown, BucketSet, CmpOp, Estimate, PruningMetrics, PushdownKind, RuntimeFilterHandle,
    Scalar, ScanPlan, ScanPredicate, ScanRequest, ScanSplit, SendableBatchStream,
};

pub use ferrolap_catalog::{CommitExtras, MetaExpect, MetaKey, MetaOp, MetaWrite};
