//! Compute-side executor with no MetaStore handle (S1-E2 / QE-12).
//!
//! [`ComputeExecutor`] only sees a shared [`ObjectStore`] and the
//! [`ScanFileRef`] list embedded in a fragment. Tests assert that planning
//! supplies everything needed so execution never calls MetaStore.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ferrolap_common::{Error, ErrorKind, QueryId, Result};
use object_store::{ObjectStore, ObjectStoreExt};
use tokio_util::sync::CancellationToken;

use crate::distributed::fragment::FragmentId;
use crate::distributed::plan::{ScanFileRef, TableSnapshotRef};

/// Shared object-store handle used by every in-process compute node.
pub type SharedObjectStore = Arc<dyn ObjectStore>;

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
    /// Cancellation token.
    pub cancel: CancellationToken,
}

/// Result of a compute-side scan leaf.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComputeScanResult {
    /// Node-local fragment id.
    pub fragment_id: FragmentId,
    /// Snapshot path that was scanned (proves bind-time identity was used).
    pub snapshot_path: String,
    /// Schema version from the bound snapshot.
    pub schema_version: u32,
    /// Number of files the leaf attempted to touch.
    pub files_seen: u64,
    /// Total bytes across those files.
    pub bytes_seen: u64,
    /// Paths that existed in the shared object store at execution time.
    pub present_paths: Vec<String>,
    /// Paths missing from object storage (still counted, for diagnostics).
    pub missing_paths: Vec<String>,
}

/// In-process compute executor: object-store IO only, no MetaStore field.
pub struct ComputeExecutor {
    /// Stable node label for diagnostics.
    pub node_label: String,
    store: SharedObjectStore,
    /// Counts of object-store HEAD/GET attempts (not MetaStore).
    object_store_ops: AtomicU64,
}

impl ComputeExecutor {
    /// Builds an executor over a shared object store.
    pub fn new(node_label: impl Into<String>, store: SharedObjectStore) -> Self {
        Self {
            node_label: node_label.into(),
            store,
            object_store_ops: AtomicU64::new(0),
        }
    }

    /// Number of object-store operations performed by this executor.
    pub fn object_store_ops(&self) -> u64 {
        self.object_store_ops.load(Ordering::Relaxed)
    }

    /// Executes a scan leaf against the shared object store.
    ///
    /// Intentionally has no `MetaStore` parameter or field: the type system
    /// guarantees compute execution cannot touch metadata.
    pub async fn execute_scan(&self, request: ComputeExecRequest) -> Result<ComputeScanResult> {
        if request.cancel.is_cancelled() {
            return Err(Error::new(ErrorKind::Cancelled, "compute scan cancelled"));
        }

        let mut present = Vec::new();
        let mut missing = Vec::new();
        let mut bytes_seen = 0u64;
        let mut seen_paths = BTreeSet::new();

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
                Ok(_) => present.push(file.path.clone()),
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
        })
    }
}
