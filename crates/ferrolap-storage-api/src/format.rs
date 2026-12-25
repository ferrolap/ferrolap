use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch, RecordBatchOptions};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use object_store::ObjectStore;

use ferrolap_catalog::{KeysType, TableMeta};
use ferrolap_common::{Error, Result, TxnId};

use crate::{
    DataFileEntry, EngineKind, ManifestRef, PendingCommit, ResolvedSnapshot, ScanPlan, ScanRequest,
    SendableBatchStream, TableHead, WriteOptions,
};

/// Predicate operations supported by a table format.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PredicateOps {
    /// Scalar comparisons.
    pub compare: bool,
    /// Range predicates using BETWEEN.
    pub between: bool,
    /// Set membership predicates using IN.
    pub in_list: bool,
    /// NULL tests.
    pub is_null: bool,
    /// Boolean combinations of predicates.
    pub boolean: bool,
}

impl PredicateOps {
    /// Return the predicate capabilities defined for the MVP.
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

/// Capabilities advertised by a table format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FormatCaps {
    /// Supported table key models.
    pub key_models: &'static [KeysType],
    /// Supported predicate operations.
    pub predicate_ops: PredicateOps,
    /// Whether readers can perform point lookups.
    pub point_lookup: bool,
    /// Whether the format supports deletion vectors.
    pub deletion_vector: bool,
}

/// Opens table handles and creates the initial snapshot for a storage format.
#[async_trait]
pub trait TableFormat: Send + Sync {
    /// Return the table engine kind.
    fn kind(&self) -> EngineKind;
    /// Return the capabilities advertised by the format.
    fn capabilities(&self) -> FormatCaps;
    /// Open an existing table with the supplied metadata and object store.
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

/// Reads snapshots and creates readers and writers for a table.
#[async_trait]
pub trait TableHandle: Send + Sync {
    /// Resolve a table head to its snapshot and manifests.
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>>;
    /// Create a reader bound to the supplied snapshot.
    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>>;
    /// Start a writer for the transaction with the supplied write options.
    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>>;
    /// `None` when [`FormatCaps::point_lookup`] is false. Callers must not swap
    /// the snapshot bound by [`TableHandle::reader`].
    fn point_lookup(&self) -> Option<&dyn PointLookup> {
        None
    }

    /// `None` when the handle is not a row store. Used for primary-key
    /// INSERT / UPSERT / DELETE via [`RowStore::apply`].
    fn row_store(&self) -> Option<&dyn RowStore> {
        None
    }

    /// 将同一 `ManifestKind` 的若干 Manifest 合并为一份新 Manifest，只改写元数据。
    ///
    /// 实现必须把选出的 Manifest 文件条目拼进新对象，并以
    /// `CommitOp::Replace` 返回待提交记录（存储设计 §6.5 (b)）。默认返回
    /// `Unsupported`；内存表格式与列存格式提供实现。
    async fn merge_manifests(
        &self,
        txn: TxnId,
        head: &TableHead,
        selected: &[ManifestRef],
    ) -> Result<PendingCommit> {
        let _ = (txn, head, selected);
        Err(Error::unsupported(
            "manifest merge is not supported by this table format",
        ))
    }

    /// 将同一 bucket 的若干数据文件按排序键归并写出，并以
    /// `CommitOp::Replace` 返回待提交记录（存储设计 §6.5 (a)）。
    ///
    /// `selected` 须属于同一 `bucket_id`，且来自当前 `head` 指向的 Snapshot。
    /// 新文件的目标大小为 `target_file_size`。默认返回 `Unsupported`；
    /// 内存表格式与列存格式提供实现。
    async fn compact_files(
        &self,
        txn: TxnId,
        head: &TableHead,
        selected: &[DataFileEntry],
        target_file_size: u64,
    ) -> Result<PendingCommit> {
        let _ = (txn, head, selected, target_file_size);
        Err(Error::unsupported(
            "data compaction is not supported by this table format",
        ))
    }
}

/// Plans and executes reads against a bound snapshot.
pub trait TableReader: Send {
    /// Plan a scan for the request without streaming its batches.
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan>;
    /// Execute a scan and return its record-batch stream.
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
    /// Look up keys with the requested projection and return a parallel found mask.
    async fn lookup(
        &self,
        keys: &RecordBatch,
        snapshot: &ResolvedSnapshot,
        projection: &[usize],
    ) -> Result<(RecordBatch, BooleanArray)>;
}

/// Check a batch passed to [`TableWriter::write`] against the table schema
/// and re-label it with that schema.
///
/// Column names, Arrow types and nullability must match in order. Field
/// metadata may differ: query results and scans carry
/// `ferrolap.logical_type`, which the storage schema does not. A batch whose
/// schema already equals `schema` is returned unchanged.
pub fn conform_write_batch(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema_ref() == schema {
        return Ok(batch);
    }
    let got = batch.schema();
    let same_shape = got.fields().len() == schema.fields().len()
        && got.fields().iter().zip(schema.fields()).all(|(got, want)| {
            got.name() == want.name()
                && got.data_type() == want.data_type()
                && got.is_nullable() == want.is_nullable()
        });
    if !same_shape {
        return Err(Error::invalid_argument(
            "write batch fields differ from the table schema",
        ));
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), batch.columns().to_vec(), &options)
        .map_err(|error| Error::invalid_argument(error.to_string()))
}

/// Prepares batches for publication in a table commit.
#[async_trait]
pub trait TableWriter: Send {
    /// Add a record batch to the pending write.
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// Finish preparing the write and return a change for the committer.
    async fn finish(self: Box<Self>) -> Result<PendingCommit>;
    /// Abandon the write before publication.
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
    /// Apply keyed row mutations and return the prepared change.
    async fn apply(
        &self,
        txn: TxnId,
        upserts: &RecordBatch,
        deletes: &RecordBatch,
    ) -> Result<PendingCommit>;

    /// Return the lookup interface for the row-store handle.
    fn point_lookup(&self) -> &dyn PointLookup;
}

/// Creates writers for data segments of a specific format.
pub trait SegmentFormat: Send + Sync {
    /// Return the format identifier recorded in manifests.
    fn format_id(&self) -> crate::SegmentFormatId;
    /// Return the filename extension for this format.
    fn extension(&self) -> &'static str;
    /// Create a segment writer for the supplied destination and transaction.
    fn writer(
        &self,
        store: Arc<dyn ObjectStore>,
        path: object_store::path::Path,
        ctx: SegmentWriteContext,
    ) -> Result<Box<dyn SegmentWriter>>;
}

/// Transaction context supplied to a segment writer.
#[derive(Clone, Debug)]
pub struct SegmentWriteContext {
    /// Transaction that owns this write.
    pub txn: TxnId,
}

/// Writes a single data segment and returns its manifest entry.
#[async_trait]
pub trait SegmentWriter: Send {
    /// Append a batch to the segment.
    async fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    /// Report the number of bytes written so far.
    fn bytes_written(&self) -> u64;
    /// Finish the segment and return its file metadata.
    async fn finish(self: Box<Self>) -> Result<DataFileEntry>;
    /// Abandon the unfinished segment.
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
