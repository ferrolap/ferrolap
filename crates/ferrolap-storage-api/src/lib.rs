//! Table-format traits, snapshots, and the phase-0 row-store test double.
//!
//! Design: `docs/design/storage-layer.md` (r3.14) §3 and §5, and
//! `docs/design/phase1-standalone-mvp.md` §5. When those documents disagree
//! about a storage type, r3.14 wins.
//!
//! `TableHead` state is `version`, `snapshot_path`, and `data_epoch`.
//! `format_version` is only the encoding version of that value.
//! NDV sketch bytes on column statistics are opaque; only `ferrolap-stats`
//! encodes or decodes them. This crate does not depend on DataFusion.
//!
//! Initial table creation uses [`TableFormat::create`], [`initial_head_extras`],
//! and [`check_create_age`]. [`MergePolicy`] defines sorted-batch merging,
//! with [`Duplicate`] preserving all rows. Catalog orientation converts to [`EngineKind`].

#![deny(missing_docs)]

mod backend;
mod codec;
mod commit;
mod compaction;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod create;
mod ddl;
mod file_codec;
mod format;
mod gc;
mod head;
mod local;
mod manifest;
mod manifest_merge;
mod mem;
mod mem_commit;
mod mem_lookup;
mod multi_format;
mod phase0;
mod predicate;
mod prune;
pub mod s3;
mod snapshot_cache;
mod staging_gc;
mod storage_metrics;
mod store_close;

pub use backend::{
    MetaStoreKind, build_object_store, build_object_store_binding, build_object_store_binding_for,
    build_object_store_for, check_meta_object_store_pairing, probe_backend,
};
pub use codec::{decode_table_head, encode_table_head, table_head_expect_from_get};
pub use commit::{
    CheckedCommitter, CommitOp, CommitOutcome, CommitResult, Committer, FileChanges, PendingCommit,
    RejectingCommitter, SnapshotDiff, WriteOptions, WriteSource, WriteStats,
};
pub use compaction::{
    CompactionCandidate, CompactionGroup, CompactionParams, CompactionReplacePlan,
    ROW_COMPACTION_MIN_PK_INDEXES, ROW_COMPACTION_MIN_SEGMENTS, columnar_data_files,
    pk_index_files, plan_compaction_replace, row_segment_files, select_compaction_group,
    select_row_compaction_files, size_tier,
};
pub use create::{check_create_age, initial_head_extras, prefix_from_snapshot_path, snapshot_path};
pub use ddl::{DdlExecutor, DdlOutcome};
pub use ferrolap_common::Version;
pub use file_codec::{decode_manifest, decode_snapshot, encode_manifest, encode_snapshot};
pub use format::{
    Duplicate, FormatCaps, MergePolicy, PointLookup, PredicateOps, RowStore, SegmentFormat,
    SegmentWriteContext, SegmentWriter, TableFormat, TableHandle, TableReader, TableWriter,
    conform_write_batch,
};
pub use gc::{
    DropGcStats, GcContext, LOAD_ERROR_LOG_DIR, LOAD_ERROR_LOG_RETENTION, SnapshotPinGuard,
    SnapshotPinRegistry, TableGcStats, UnownedPrefixGcStats, collect_drop_gc, collect_table_gc,
    collect_unowned_prefix_gc, delete_expired_load_error_logs, is_load_error_log_object,
    load_error_log_expired, load_error_log_path,
};
pub use head::EngineKind;
pub use local::DurableLocalFileSystem;

/// 当前平台是否对本地 S4 清扫启用了已核验的句柄或约定回退。
pub fn local_s4_directory_sweep_supported() -> bool {
    staging_gc::local_dir_flags_supported()
}

pub use manifest::{
    ColumnRange, ColumnStats, DataFileEntry, DeletionVectorRef, FileId, MANIFEST_FORMAT_VERSION,
    Manifest, ManifestKind, ManifestOrigin, ManifestRef, ResolvedSnapshot, SNAPSHOT_FORMAT_VERSION,
    SegmentFormatId, Snapshot, SnapshotOp, SnapshotSet, StatValue, TABLE_HEAD_FORMAT_VERSION,
    TableHead, TableSummary, new_file_id,
};
pub use manifest_merge::{
    aggregate_manifest_refs, concat_manifest_files, replace_pending, select_manifests_to_merge,
    write_merged_manifest,
};

mod mem_unique;

pub use mem::MemEngine;
pub use mem_commit::{
    AfterHeadRead, CommitHooks, MemCommitter, extra_commit_hooks, with_extra_commit_hooks,
};
pub use mem_unique::MemInsertUniqueCommitter;
pub use multi_format::MultiFormat;
pub use phase0::{PHASE0_PK_UNIQUE_WRITE, ensure_phase0_write, ensure_table_write};
pub use predicate::{
    AggPushdown, AggPushdownResult, BucketId, BucketSet, CmpOp, FileColumnStats, PlannedFile,
    Precision, PruningMetrics, PushdownKind, RuntimeFilterHandle, STORAGE_OBJECT_STORE_URL, Scalar,
    ScanPlan, ScanPredicate, ScanRequest, SendableBatchStream, TableScanStats,
};

pub use prune::{PruneResult, evaluate_predicate, prune_files};
pub use snapshot_cache::{SnapshotCache, SnapshotCacheMetrics};
pub use staging_gc::{
    StagedOrphanGcStats, is_unpublished_staging_name, should_collect_staged_orphan,
};
pub use storage_metrics::{
    StagingGcMetrics, StagingGcMetricsSnapshot, TableGcExport, TableGcGauge, TableGcMetrics,
    TableHeadGauge, TableHeadGauges,
};
pub use store_close::{
    FencedObjectStore, NoopStoreClose, ObjectStoreBinding, ObjectStoreClose, bind_object_store,
};

pub use ferrolap_catalog::{CommitExtras, MetaExpect, MetaKey, MetaOp, MetaWrite};
