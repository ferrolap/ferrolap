//! Compute-side executor with no MetaStore handle (S1-E2 / QE-12).
//!
//! [`ComputeExecutor`] only sees a shared [`ObjectStore`] (plus an optional
//! [`SegmentBatchReader`]) and the [`ScanFileRef`] list embedded in a fragment.
//! The type system guarantees compute execution never calls MetaStore.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::ipc::reader::StreamReader;
use ferrolap_common::{Error, ErrorKind, QueryId, Result};
use ferrolap_storage_api::SegmentFormatId;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio_util::sync::CancellationToken;

use crate::distributed::fragment::FragmentId;
use crate::distributed::plan::{ScanFileRef, TableSnapshotRef};
use crate::distributed::shuffle::{filter_i64_eq, project_batch};

/// Shared object-store handle used by every in-process compute node.
pub type SharedObjectStore = Arc<dyn ObjectStore>;

/// Reads immutable segment files from object storage into [`RecordBatch`]es.
///
/// Implementations must not hold a `MetaStore` handle. Production compute uses
/// [`ObjectStoreSegmentReader`] (Parquet + MemIpc); integration crates that
/// already depend on row-store may wrap RowSegmentV0 decode behind this trait.
#[async_trait]
pub trait SegmentBatchReader: Send + Sync {
    /// Reads `file` into record batches.
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>>;
}

/// Default reader: ParquetV0 via the `parquet` crate and MemIpc via Arrow IPC.
pub struct ObjectStoreSegmentReader {
    store: SharedObjectStore,
}

impl ObjectStoreSegmentReader {
    /// Builds a reader over `store`.
    pub fn new(store: SharedObjectStore) -> Self {
        Self { store }
    }

    async fn get_bytes(&self, path: &str) -> Result<Bytes> {
        let location = object_store::path::Path::from(path);
        let result = self
            .store
            .get(&location)
            .await
            .map_err(|err| Error::internal(format!("object store get {path}: {err}")))?;
        result
            .bytes()
            .await
            .map_err(|err| Error::internal(format!("object store bytes {path}: {err}")))
    }
}

#[async_trait]
impl SegmentBatchReader for ObjectStoreSegmentReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<RecordBatch>> {
        let bytes = self.get_bytes(&file.path).await?;
        match file.format {
            SegmentFormatId::ParquetV0 => read_parquet_bytes(bytes),
            SegmentFormatId::MemIpc => read_mem_ipc_bytes(bytes),
            other => Err(Error::new(
                ErrorKind::Unsupported,
                format!(
                    "ObjectStoreSegmentReader does not decode {other:?}; inject a SegmentBatchReader"
                ),
            )),
        }
    }
}

fn read_parquet_bytes(bytes: Bytes) -> Result<Vec<RecordBatch>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(|err| Error::internal(format!("parquet open: {err}")))?;
    let reader = builder
        .build()
        .map_err(|err| Error::internal(format!("parquet build: {err}")))?;
    let mut out = Vec::new();
    for batch in reader {
        out.push(batch.map_err(|err| Error::internal(format!("parquet row group: {err}")))?);
    }
    Ok(out)
}

fn read_mem_ipc_bytes(bytes: Bytes) -> Result<Vec<RecordBatch>> {
    let reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)
        .map_err(|err| Error::internal(format!("mem ipc open: {err}")))?;
    let mut out = Vec::new();
    for batch in reader {
        out.push(batch.map_err(|err| Error::internal(format!("mem ipc batch: {err}")))?);
    }
    Ok(out)
}

/// Optional push-down applied after a leaf finishes reading files.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScanPushDown {
    /// Column indices to keep (`None` = all columns).
    pub projection: Option<Vec<usize>>,
    /// Keep rows where `column == literal` (Int64 only in this slice).
    pub filter_i64_eq: Option<(usize, i64)>,
}

/// Scan request delivered to a compute executor.
#[derive(Clone, Debug)]
pub struct ComputeExecRequest {
    /// Owning query.
    pub query_id: QueryId,
    /// Fragment being executed.
    pub fragment_id: FragmentId,
    /// Snapshot identity from the bound plan (never resolved via MetaStore).
    pub snapshot: TableSnapshotRef,
    /// Files to read from object storage.
    pub files: Vec<ScanFileRef>,
    /// Bucket scheme version of the files.
    pub bucket_scheme_version: u32,
    /// Optional projection / filter push-down.
    pub pushdown: ScanPushDown,
    /// Cancellation token.
    pub cancel: CancellationToken,
}

/// Result of a compute-side scan leaf (real batches, not byte counters).
#[derive(Clone, Debug)]
pub struct ComputeScanResult {
    /// Node-local fragment id.
    pub fragment_id: FragmentId,
    /// Snapshot path that was scanned (proves bind-time identity was used).
    pub snapshot_path: String,
    /// Schema version from the bound snapshot.
    pub schema_version: u32,
    /// Number of files the leaf attempted to touch.
    pub files_seen: u64,
    /// Total bytes across those files (from plan metadata).
    pub bytes_seen: u64,
    /// Paths successfully read.
    pub present_paths: Vec<String>,
    /// Paths missing from object storage.
    pub missing_paths: Vec<String>,
    /// Decoded record batches (post push-down).
    pub batches: Vec<RecordBatch>,
}

/// In-process compute executor: object-store IO only, no MetaStore field.
pub struct ComputeExecutor {
    /// Stable node label for diagnostics.
    pub node_label: String,
    store: SharedObjectStore,
    reader: Arc<dyn SegmentBatchReader>,
    /// Counts of object-store read attempts (not MetaStore).
    object_store_ops: AtomicU64,
}

impl ComputeExecutor {
    /// Builds an executor over a shared object store with the default reader.
    pub fn new(node_label: impl Into<String>, store: SharedObjectStore) -> Self {
        let reader = Arc::new(ObjectStoreSegmentReader::new(Arc::clone(&store)));
        Self::with_reader(node_label, store, reader)
    }

    /// Builds an executor with a custom [`SegmentBatchReader`] (still no MetaStore).
    pub fn with_reader(
        node_label: impl Into<String>,
        store: SharedObjectStore,
        reader: Arc<dyn SegmentBatchReader>,
    ) -> Self {
        Self {
            node_label: node_label.into(),
            store,
            reader,
            object_store_ops: AtomicU64::new(0),
        }
    }

    /// Shared object store handle.
    pub fn store(&self) -> SharedObjectStore {
        Arc::clone(&self.store)
    }

    /// Number of object-store operations performed by this executor.
    pub fn object_store_ops(&self) -> u64 {
        self.object_store_ops.load(Ordering::Relaxed)
    }

    /// Executes a scan leaf against the shared object store.
    ///
    /// Intentionally has no `MetaStore` parameter or field.
    pub async fn execute_scan(&self, request: ComputeExecRequest) -> Result<ComputeScanResult> {
        if request.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "compute scan cancelled"));
        }

        let mut present = Vec::new();
        let mut missing = Vec::new();
        let mut bytes_seen = 0u64;
        let mut seen_paths = BTreeSet::new();
        let mut batches = Vec::new();

        for file in &request.files {
            if request.cancel.is_cancelled() {
                return Err(Error::new(ErrorKind::Cancelled, "compute scan cancelled"));
            }
            if !seen_paths.insert(file.path.clone()) {
                continue;
            }
            bytes_seen = bytes_seen.saturating_add(file.size);
            let path = object_store::path::Path::from(file.path.as_str());
            self.object_store_ops.fetch_add(1, Ordering::Relaxed);
            match self.store.head(&path).await {
                Ok(_) => {
                    self.object_store_ops.fetch_add(1, Ordering::Relaxed);
                    // read_file 可能阻塞（慢对象存储 / 测试门闩）；与 cancel 竞速，避免取消后挂死。
                    let mut file_batches = tokio::select! {
                        biased;
                        _ = request.cancel.cancelled() => {
                            return Err(Error::new(ErrorKind::Cancelled, "compute scan cancelled"));
                        }
                        result = self.reader.read_file(file) => result?,
                    };
                    if let Some((col, lit)) = request.pushdown.filter_i64_eq {
                        let mut filtered = Vec::with_capacity(file_batches.len());
                        for batch in file_batches {
                            filtered.push(filter_i64_eq(&batch, col, lit)?);
                        }
                        file_batches = filtered;
                    }
                    if let Some(projection) = request.pushdown.projection.as_ref() {
                        let mut projected = Vec::with_capacity(file_batches.len());
                        for batch in file_batches {
                            projected.push(project_batch(&batch, projection)?);
                        }
                        file_batches = projected;
                    }
                    batches.extend(file_batches);
                    present.push(file.path.clone());
                }
                Err(object_store::Error::NotFound { .. }) => missing.push(file.path.clone()),
                Err(err) => {
                    return Err(Error::internal(format!(
                        "compute node {} object store head {}: {err}",
                        self.node_label, file.path
                    )));
                }
            }
        }

        Ok(ComputeScanResult {
            fragment_id: request.fragment_id,
            snapshot_path: request.snapshot.snapshot_path.clone(),
            schema_version: request.snapshot.schema_version,
            files_seen: seen_paths.len() as u64,
            bytes_seen,
            present_paths: present,
            missing_paths: missing,
            batches,
        })
    }
}
