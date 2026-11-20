use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch};
use async_trait::async_trait;
use object_store::ObjectStore;

use ferrolap_catalog::{KeysType, TableMeta};
use ferrolap_common::{Result, TxnId};

use crate::{
    DataFileEntry, EngineKind, PendingCommit, ResolvedSnapshot, ScanPlan, ScanRequest,
    SendableBatchStream, TableHead, WriteOptions,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PredicateOps {
    pub compare: bool,
    pub between: bool,
    pub in_list: bool,
    pub is_null: bool,
    pub boolean: bool,
}

impl PredicateOps {
    pub const fn mvp() -> Self {
        Self {
            compare: true,
            between: true,
            in_list: true,
            is_null: true,
            boolean: true,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FormatCaps {
    pub key_models: &'static [KeysType],
    pub predicate_ops: PredicateOps,
    pub point_lookup: bool,
    pub deletion_vector: bool,
}

/// Opens table handles and creates the initial snapshot for a storage format.
#[async_trait]
pub trait TableFormat: Send + Sync {
    fn kind(&self) -> EngineKind;
    fn capabilities(&self) -> FormatCaps;
    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>>;

    /// Writes an empty version-zero Snapshot with `PutMode::Create` and returns
    /// its unpublished table head. Creation fixes the object prefix using
    /// `table.db_id`. The caller publishes the head separately through the catalog.
    /// Thereafter the head's `snapshot_path` and GC tombstones' `storage_prefix`
    /// are authoritative and must never be recomputed from `table.db_id`.
    /// A future cross-database RENAME changes only `db_id` and leaves objects
    /// at their original paths. That operation is outside the scope of M1.
    /// M1 uses an in-memory object store and its contents are lost on process exit.
    ///
    /// Call once per table ID. Each attempt generates a fresh snapshot path.
    /// An existing object at that path is an `Internal` error. Storage S1 will
    /// add an exception for S3 retries that receive 412 / `AlreadyExists` after
    /// a conditional PUT times out. The retry will read the object back and
    /// accept it if its bytes match. If publication fails, the snapshot is
    /// eligible for orphan GC (storage design §5.7).
    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead>;
}

/// Merge strategy for sorted batches during writes and compaction (storage design §3.7).
pub trait MergePolicy: Send + Sync {
    /// Returns the table key model handled by this policy.
    fn keys_type(&self) -> KeysType;

    /// Applies the policy to a batch already sorted by the table's sort key.
    fn merge_sorted(&self, batch: RecordBatch) -> Result<RecordBatch>;
}

/// Merge policy for Duplicate tables. Preserves every row and the input order.
pub struct Duplicate;

impl MergePolicy for Duplicate {
    fn keys_type(&self) -> KeysType {
        KeysType::DupKeys
    }

    fn merge_sorted(&self, batch: RecordBatch) -> Result<RecordBatch> {
        Ok(batch)
    }
}

#[async_trait]
pub trait TableHandle: Send + Sync {
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>>;
    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>>;
    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>>;
    /// `None` when [`FormatCaps::point_lookup`] is false. Callers must not swap
    /// the snapshot bound by [`TableHandle::reader`].
    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        None
    }
}

pub trait TableReader: Send {
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan>;
    fn scan(&self, req: ScanRequest) -> Result<SendableBatchStream>;
    /// Uses the snapshot passed to [`TableHandle::reader`]. Implementations
    /// return `None` when the format cannot point-lookup.
    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        None
    }
}

/// Point lookup against one already-bound snapshot.
///
/// `found[i] == false` means the key is missing or hidden by a tombstone.
/// Passing a snapshot other than the bound one is an internal error: the
/// caller handed the reader the wrong snapshot. That is not `Unsupported`,
/// which means the format has no point-lookup capability.
#[async_trait]
pub trait PointLookup: Send + Sync {
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)>;
}

#[async_trait]
pub trait TableWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    async fn finish(self: Box<Self>) -> Result<PendingCommit>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// Row-store write.
///
/// `apply` writes an invisible row segment and primary-key index, then returns
/// a [`PendingCommit`](crate::PendingCommit). The caller submits that commit
/// through [`Committer`](crate::Committer).
/// The implementation must not open its own transaction or make the rows
/// visible. Tombstones, latest-row-wins, and `data_epoch` belong on this path.
/// The phase-0 scaffold may return a neutral not-implemented error; that error
/// is not the user-facing primary-key write gate.
#[async_trait]
pub trait RowStore: Send + Sync {
    async fn apply(
        &self,
        txn: TxnId,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<PendingCommit>;

    fn point_lookup(&self) -> &dyn PointLookup;
}

pub trait SegmentFormat: Send + Sync {
    fn format_id(&self) -> crate::SegmentFormatId;
    fn extension(&self) -> &'static str;
    fn writer(
        &self,
        store: Arc<dyn ObjectStore>,
        path: object_store::path::Path,
        ctx: SegmentWriteContext,
    ) -> Result<Box<dyn SegmentWriter>>;
}

#[derive(Clone, Debug)]
pub struct SegmentWriteContext {
    pub txn: TxnId,
}

#[async_trait]
pub trait SegmentWriter: Send {
    async fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    fn bytes_written(&self) -> u64;
    async fn finish(self: Box<Self>) -> Result<DataFileEntry>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;

    #[test]
    fn duplicate_merge_preserves_all_rows_in_order() {
        let batch = RecordBatch::try_from_iter([
            ("key", Arc::new(Int64Array::from(vec![1, 1, 2])) as _),
            (
                "value",
                Arc::new(Int64Array::from(vec![Some(3), None, Some(4)])) as _,
            ),
        ])
        .unwrap();
        let policy = Duplicate;
        assert_eq!(policy.keys_type(), KeysType::DupKeys);
        assert_eq!(policy.merge_sorted(batch.clone()).unwrap(), batch);
    }
}
