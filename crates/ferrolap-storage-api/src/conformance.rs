//! Reusable Duplicate-table consistency cases for storage backends.
//!
//! Supply a fresh, published version-zero table with a non-null Int64 column
//! named `id` for each case. The suite uses the normal writer, committer,
//! snapshot reader and diff entry points.

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use bytes::Bytes;
use futures::{TryStreamExt, future::join_all};

use ferrolap_catalog::{MetaOp, MetaStore, ReadOptions, table_head_key};
use ferrolap_common::{ColumnId, ErrorKind, TableId, TxnId};

use crate::{
    CommitExtras, CommitOp, CommitOutcome, CommitResult, Committer, MetaExpect, MetaKey, MetaWrite,
    PendingCommit, Precision, PushdownKind, ScanPredicate, ScanRequest, SnapshotDiff, TableHandle,
    TableReader, TableWriter, Version, WriteOptions, WriteSource, decode_table_head,
};

/// Connects one fresh Duplicate table to its backend for the conformance cases.
pub struct DuplicateSuite {
    table: TableId,
    schema_version: u32,
    meta: Arc<dyn MetaStore>,
    handle: Arc<dyn TableHandle>,
    committer: Arc<dyn Committer>,
    diff: Arc<dyn SnapshotDiff>,
}

impl DuplicateSuite {
    /// Uses the published table and its storage and metadata interfaces.
    pub fn new(
        table: TableId,
        schema_version: u32,
        meta: Arc<dyn MetaStore>,
        handle: Arc<dyn TableHandle>,
        committer: Arc<dyn Committer>,
        diff: Arc<dyn SnapshotDiff>,
    ) -> Self {
        Self {
            table,
            schema_version,
            meta,
            handle,
            committer,
            diff,
        }
    }

    async fn get(&self, key: &MetaKey) -> Option<Bytes> {
        self.meta
            .get(key.as_slice(), ReadOptions::default())
            .await
            .unwrap()
    }

    async fn writer(&self, txn: u64) -> Box<dyn TableWriter> {
        self.handle
            .writer(
                TxnId(txn),
                WriteOptions {
                    expected_schema_version: self.schema_version,
                    source: WriteSource::Insert,
                    memory_quota: None,
                    deadline: None,
                },
            )
            .await
            .unwrap()
    }

    async fn prepare(&self, txn: u64, batches: &[&[i64]]) -> PendingCommit {
        let mut writer = self.writer(txn).await;
        for values in batches {
            writer.write(batch(values)).await.unwrap();
        }
        writer.finish().await.unwrap()
    }

    async fn commit(&self, pending: PendingCommit, extras: CommitExtras) -> CommitOutcome {
        self.committer
            .commit(self.table, pending, extras)
            .await
            .unwrap()
    }

    async fn append(&self, txn: u64, rows: &[i64]) -> CommitResult {
        let pending = self.prepare(txn, &[rows]).await;
        committed(self.commit(pending, CommitExtras::default()).await)
    }

    async fn truncate(&self, txn: u64) -> CommitResult {
        let mut pending = self.prepare(txn, &[]).await;
        pending.op = CommitOp::Truncate;
        committed(self.commit(pending, CommitExtras::default()).await)
    }

    async fn reader(&self) -> Box<dyn TableReader> {
        let raw = self.get(&table_head_key(self.table)).await.unwrap();
        let snapshot = self
            .handle
            .load_snapshot(&decode_table_head(&raw).unwrap())
            .await
            .unwrap();
        self.handle.reader(snapshot).unwrap()
    }

    /// Checks that a new reader sees every committed Duplicate row, including repeated keys.
    pub async fn write_then_read_consistent(&self) {
        let pending = self.prepare(1, &[&[1, 2], &[1, 3]]).await;
        assert!(rows(self.reader().await.as_ref()).await.is_empty());
        committed(self.commit(pending, CommitExtras::default()).await);
        assert_eq!(rows(self.reader().await.as_ref()).await, [1, 1, 2, 3]);
    }

    /// Checks that an existing reader retains its snapshot across append and truncate.
    pub async fn bound_snapshot_isolated(&self) {
        self.append(1, &[1]).await;
        let bound = self.reader().await;
        self.append(2, &[2]).await;
        assert_eq!(rows(self.reader().await.as_ref()).await, [1, 2]);
        assert_eq!(rows(bound.as_ref()).await, [1]);
        self.truncate(3).await;
        assert!(rows(self.reader().await.as_ref()).await.is_empty());
        assert_eq!(rows(bound.as_ref()).await, [1]);
    }

    /// Checks that a failed extra expectation leaves the head and all extras
    /// untouched and that a successful retry publishes both writers and extras.
    pub async fn commit_is_atomic_with_extras(&self) {
        let mut pending = self.prepare(1, &[&[1]]).await;
        let other = self.prepare(1, &[&[2]]).await;
        let CommitOp::Append { manifests } = &mut pending.op else {
            panic!("expected Append")
        };
        let CommitOp::Append {
            manifests: additional,
        } = other.op
        else {
            panic!("expected Append")
        };
        manifests.extend(additional);
        pending.stats.rows += other.stats.rows;
        pending.stats.bytes += other.stats.bytes;
        pending.stats.files += other.stats.files;
        let key = MetaKey::new("l/conformance");
        let value = Bytes::from_static(b"visible");
        let mut extras = CommitExtras {
            expects: vec![MetaExpect {
                key: key.clone(),
                expected: Some(Bytes::from_static(b"prepare")),
            }],
            writes: vec![MetaWrite::Put {
                key: key.clone(),
                value: value.clone(),
            }],
        };
        let head_key = table_head_key(self.table);
        let before = self.get(&head_key).await;
        assert_eq!(
            self.commit(pending.clone(), extras.clone()).await,
            CommitOutcome::PreconditionFailed {
                key: key.clone(),
                actual: None
            },
        );
        assert_eq!(self.get(&head_key).await, before);
        assert!(self.get(&key).await.is_none());
        assert!(rows(self.reader().await.as_ref()).await.is_empty());
        extras.expects[0].expected = None;
        committed(self.commit(pending, extras).await);
        let (_, observed) = self
            .meta
            .get_many(&[head_key, key], ReadOptions::default())
            .await
            .unwrap();
        assert_ne!(observed[0], before);
        assert_eq!(observed[1], Some(value));
        assert_eq!(rows(self.reader().await.as_ref()).await, [1, 2]);
    }

    /// Checks that abort neither moves the head nor exposes buffered rows.
    pub async fn abort_is_invisible(&self) {
        let before = self.get(&table_head_key(self.table)).await;
        let mut writer = self.writer(1).await;
        writer.write(batch(&[1, 2])).await.unwrap();
        writer.abort().await.unwrap();
        assert_eq!(self.get(&table_head_key(self.table)).await, before);
        assert!(rows(self.reader().await.as_ref()).await.is_empty());
    }

    /// Checks that concurrent writes bound to the same version keep exactly
    /// the rows of the successful commits.
    pub async fn concurrent_duplicate_commits_keep_successful_rows(&self) {
        let pending = join_all((1..=6).map(|txn| async move {
            let row = txn as i64;
            self.prepare(txn, &[&[row, row]]).await
        }))
        .await;
        assert!(
            pending
                .iter()
                .all(|commit| commit.base_version == Version(0))
        );
        let outcomes = join_all(pending.into_iter().map(|commit| {
            self.committer
                .commit(self.table, commit, CommitExtras::default())
        }))
        .await;
        let mut expected = Vec::new();
        let mut versions = Vec::new();
        for (row, outcome) in (1..).zip(outcomes) {
            match outcome {
                Ok(CommitOutcome::Committed(result)) => {
                    expected.extend([row; 2]);
                    versions.push(result.version);
                }
                Err(error) if error.kind() == &ErrorKind::Conflict && error.retryable() => {}
                other => panic!("unexpected commit outcome {other:?}"),
            }
        }
        versions.sort_unstable();
        assert!(
            versions.len() > 1,
            "stale same-epoch appends must be able to rebase"
        );
        assert_eq!(
            versions,
            (1..=versions.len() as u64).map(Version).collect::<Vec<_>>()
        );
        assert_eq!(rows(self.reader().await.as_ref()).await, expected);
    }

    /// Checks that a pretty-printed table head still CAS-matches by original bytes.
    pub async fn noncompact_table_head_cas_uses_original_bytes(&self) {
        let key = table_head_key(self.table);
        let original = self.get(&key).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&original).unwrap();
        let pretty = Bytes::from(serde_json::to_vec_pretty(&json).unwrap());
        assert_ne!(original, pretty);
        self.meta
            .write_batch(vec![MetaOp::Put { key, value: pretty }])
            .await
            .unwrap();
        let result = self.append(1, &[1]).await;
        assert_eq!(result.retries, 0);
        assert_eq!(rows(self.reader().await.as_ref()).await, [1]);
    }

    /// Checks that scan planning honors column ids, bucket filters, and safe limits.
    pub async fn scan_applies_column_ids_buckets_and_safe_limits(&self) {
        self.append(1, &[1, 2, 3]).await;
        let reader = self.reader().await;
        let mut request = ScanRequest {
            projection: Some(vec![]),
            predicates: vec![],
            limit: Some(2),
            buckets: Some(vec![0]),
            target_partitions: 2,
        };
        let plan = reader.plan(&request).unwrap();
        assert_eq!(plan.file_groups.len(), 1);
        assert_eq!(plan.statistics.est_rows, Precision::Exact(3));
        let projected: Vec<_> = reader
            .scan(request.clone())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(projected[0].num_rows(), 2);
        assert_eq!(projected[0].num_columns(), 0);
        request.predicates = vec![ScanPredicate::Runtime(1)];
        assert_eq!(
            reader.plan(&request).unwrap().pushdown,
            [PushdownKind::Unsupported]
        );
        let batches: Vec<_> = reader
            .scan(request.clone())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches[0].num_rows(), 3);
        request.buckets = Some(vec![1]);
        assert!(reader.plan(&request).unwrap().file_groups.is_empty());
        assert!(
            reader
                .scan(request.clone())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
                .is_empty()
        );
        request.projection = Some(vec![ColumnId(2)]);
        assert!(reader.scan(request).is_err());
    }

    /// Checks that append and truncate publish sequential versions.
    pub async fn versions_increase_monotonically(&self) {
        assert_eq!(self.append(1, &[1]).await.version, Version(1));
        assert_eq!(self.append(2, &[2]).await.version, Version(2));
        assert_eq!(self.truncate(3).await.version, Version(3));
        assert_eq!(self.append(4, &[3]).await.version, Version(4));
    }

    /// Checks that equal endpoints have no changes.
    pub async fn changes_between_equal_versions(&self) {
        self.append(1, &[1]).await;
        let changes = self
            .diff
            .changes_between(self.table, Version(1), Version(1))
            .await
            .unwrap();
        assert!(changes.added.is_empty() && changes.removed.is_empty() && !changes.truncated);
    }

    /// Checks that reverse ranges are invalid arguments.
    pub async fn changes_between_rejects_reverse_range(&self) {
        let error = self
            .diff
            .changes_between(self.table, Version(1), Version(0))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
    }

    /// Checks that an unpublished version is an invalid argument (M4-D08).
    pub async fn changes_between_rejects_missing_version(&self) {
        self.append(1, &[1]).await;
        let error = self
            .diff
            .changes_between(self.table, Version(9), Version(9))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
    }

    /// Checks that an end version past the table head is an invalid argument (M4-D08).
    pub async fn changes_between_rejects_end_past_head(&self) {
        self.append(1, &[1]).await;
        let error = self
            .diff
            .changes_between(self.table, Version(0), Version(9))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
    }

    /// Checks net file changes and the truncate marker for a historical range.
    pub async fn changes_between_crosses_truncate(&self) {
        self.append(1, &[1]).await;
        self.append(2, &[2, 2]).await;
        self.truncate(3).await;
        self.append(4, &[3, 3, 3]).await;
        self.append(5, &[4]).await;
        let changes = self
            .diff
            .changes_between(self.table, Version(1), Version(4))
            .await
            .unwrap();
        assert!(changes.truncated);
        assert_eq!(changes.removed.len(), 1);
        assert_eq!(changes.removed[0].num_rows, 1);
        assert_eq!(changes.added.len(), 1);
        assert_eq!(changes.added[0].num_rows, 3);
        let changes = self
            .diff
            .changes_between(self.table, Version(3), Version(4))
            .await
            .unwrap();
        assert!(!changes.truncated);
        assert!(changes.removed.is_empty());
    }

    /// Checks that a stale writer cannot commit after truncate changes the epoch.
    pub async fn epoch_change_conflict_is_not_retryable(&self) {
        let pending = self.prepare(1, &[&[1]]).await;
        self.truncate(2).await;
        let head_key = table_head_key(self.table);
        let before = self.get(&head_key).await;
        let error = self
            .committer
            .commit(self.table, pending, CommitExtras::default())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Conflict);
        assert!(!error.retryable());
        assert_eq!(self.get(&head_key).await, before);
        assert!(rows(self.reader().await.as_ref()).await.is_empty());
    }

    /// Opens the published initial snapshot and checks it is empty and scannable.
    pub async fn version_zero_is_readable_and_empty(&self) {
        let raw = self.get(&table_head_key(self.table)).await.unwrap();
        let head = decode_table_head(&raw).unwrap();
        let snapshot = self.handle.load_snapshot(&head).await.unwrap();
        assert_eq!(head.version, Version(0));
        assert_eq!(snapshot.snapshot.version, Version(0));
        assert!(snapshot.manifests.is_empty());
        assert!(
            rows(self.handle.reader(snapshot).unwrap().as_ref())
                .await
                .is_empty()
        );
    }

    /// Checks generated append, abort, truncate, and read sequences against an
    /// in-memory model. Each step's value is also the appended Duplicate key.
    pub async fn operation_sequence_matches_model(&self, operations: &[(u8, i64)]) {
        let mut expected = Vec::new();
        let mut version = 0;
        for (index, &(operation, value)) in operations.iter().enumerate() {
            let txn = index as u64 + 1;
            match operation % 4 {
                0 => {
                    expected.extend([value; 2]);
                    expected.sort_unstable();
                    version += 1;
                    assert_eq!(
                        self.append(txn, &[value, value]).await.version,
                        Version(version)
                    );
                }
                1 => {
                    let mut writer = self.writer(txn).await;
                    writer.write(batch(&[value])).await.unwrap();
                    writer.abort().await.unwrap();
                }
                2 => {
                    expected.clear();
                    version += 1;
                    assert_eq!(self.truncate(txn).await.version, Version(version));
                }
                _ => {}
            }
            assert_eq!(rows(self.reader().await.as_ref()).await, expected);
        }
    }
}

fn batch(values: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))]).unwrap()
}

async fn rows(reader: &dyn TableReader) -> Vec<i64> {
    let batches: Vec<_> = reader
        .scan(ScanRequest {
            projection: None,
            predicates: Vec::new(),
            limit: None,
            buckets: None,
            target_partitions: 2,
        })
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut values = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    values.sort_unstable();
    values
}

fn committed(outcome: CommitOutcome) -> CommitResult {
    match outcome {
        CommitOutcome::Committed(result) => result,
        other => panic!("expected a successful commit, got {other:?}"),
    }
}

#[cfg(test)]
pub(crate) mod tests;
