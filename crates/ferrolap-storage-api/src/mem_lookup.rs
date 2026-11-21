use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch, RecordBatchOptions, new_null_array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::row::{RowConverter, SortField};
use base64::{Engine, engine::general_purpose::STANDARD};
use object_store::ObjectStore;

use ferrolap_common::{Error, Result};

use crate::mem::{ipc_error, ipc_reader};
use crate::mem_commit::get_object;
use crate::{Manifest, ManifestKind, ResolvedSnapshot, SegmentFormatId};

// A delta maps encoded keys to one-row IPC objects. Null entries shadow
// older versions of the same key. Only the test fixture produces these deltas.
pub(super) type IndexDelta = BTreeMap<String, Option<String>>;

fn encode_keys(keys: &RecordBatch) -> Result<Vec<String>> {
    let fields = keys
        .schema()
        .fields()
        .iter()
        .map(|field| SortField::new(field.data_type().clone()))
        .collect();
    let converter = RowConverter::new(fields).map_err(ipc_error)?;
    let rows = converter
        .convert_columns(keys.columns())
        .map_err(ipc_error)?;
    Ok(rows
        .iter()
        .map(|row| STANDARD.encode(row.as_ref()))
        .collect())
}

pub(super) async fn load_index<'a>(
    store: &dyn ObjectStore,
    manifests: impl Iterator<Item = &'a Manifest>,
) -> Result<IndexDelta> {
    let mut index = IndexDelta::new();
    for file in manifests
        .filter(|manifest| manifest.kind == ManifestKind::PkIndex)
        .flat_map(|manifest| &manifest.files)
    {
        if file.format != SegmentFormatId::MemPkIndex {
            return Err(Error::internal(format!(
                "invalid MemEngine point index {}",
                file.path
            )));
        }
        let delta: IndexDelta = serde_json::from_slice(&get_object(store, &file.path).await?)
            .map_err(|err| {
                Error::internal(format!("decode MemEngine point index {}: {err}", file.path))
            })?;
        index.extend(delta);
    }
    Ok(index)
}

pub(super) async fn lookup(
    store: &dyn ObjectStore,
    schema: &SchemaRef,
    keys: &RecordBatch,
    snapshot: &ResolvedSnapshot,
    projection: &[usize],
) -> Result<(RecordBatch, BooleanArray)> {
    let fields = projection
        .iter()
        .map(|&index| {
            schema
                .fields()
                .get(index)
                .map(|field| field.as_ref().clone().with_nullable(true))
                .ok_or_else(|| Error::internal("point_lookup projection is out of range"))
        })
        .collect::<Result<Vec<_>>>()?;
    let output = Arc::new(Schema::new(fields));
    let count = keys.num_rows();
    let options = RecordBatchOptions::new().with_row_count(Some(count));
    let index = load_index(store, snapshot.manifests.iter()).await?;
    if index.is_empty() || count == 0 {
        let columns = output
            .fields()
            .iter()
            .map(|field| new_null_array(field.data_type(), count))
            .collect();
        let batch =
            RecordBatch::try_new_with_options(output, columns, &options).map_err(ipc_error)?;
        return Ok((batch, BooleanArray::from(vec![false; count])));
    }

    let mut found = Vec::with_capacity(count);
    let mut rows = Vec::with_capacity(count);
    for key in encode_keys(keys)? {
        let row = if let Some(Some(path)) = index.get(&key) {
            let mut reader = ipc_reader(get_object(store, path).await?)?;
            let batch = reader
                .next()
                .transpose()
                .map_err(ipc_error)?
                .ok_or_else(|| Error::internal("point index references an empty IPC object"))?;
            if batch.num_rows() != 1 || reader.next().is_some() {
                return Err(Error::internal(
                    "point index must reference exactly one IPC row",
                ));
            }
            found.push(true);
            batch
                .project(projection)
                .map_err(ipc_error)?
                .columns()
                .to_vec()
        } else {
            found.push(false);
            output
                .fields()
                .iter()
                .map(|field| new_null_array(field.data_type(), 1))
                .collect()
        };
        rows.push(row);
    }
    let columns = (0..projection.len())
        .map(|index| {
            let arrays = rows
                .iter()
                .map(|row| row[index].as_ref())
                .collect::<Vec<_>>();
            arrow::compute::concat(&arrays).map_err(ipc_error)
        })
        .collect::<Result<Vec<_>>>()?;
    let batch = RecordBatch::try_new_with_options(output, columns, &options).map_err(ipc_error)?;
    Ok((batch, BooleanArray::from(found)))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, Int64Array};
    use arrow::datatypes::DataType;
    use ferrolap_catalog::{
        BatchOutcome, CatalogStore, ColumnMeta, KeysType, MemMetaStore, MetaCatalogStore, MetaOp,
        MetaStore, Orientation, TableMeta, table_head_key,
    };
    use ferrolap_common::{ColumnId, ErrorKind, TxnId};
    use ferrolap_types::LogicalType;
    use object_store::memory::InMemory;

    use super::*;
    use crate::conformance::tests::CommitGate;
    use crate::mem::encode_batches;
    use crate::mem_commit::{MAX_RETRIES, put_object, read_head};
    use crate::{
        CommitExtras, CommitOp, CommitOutcome, Committer, DataFileEntry, MANIFEST_FORMAT_VERSION,
        Manifest, ManifestOrigin, ManifestRef, MemCommitter, MemEngine, PendingCommit, TableFormat,
        TableHandle, TableHead, WriteStats, encode_manifest, initial_head_extras, new_file_id,
        prefix_from_snapshot_path,
    };

    fn batch(values: &[i64]) -> RecordBatch {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(values.to_vec())) as _)])
            .unwrap()
    }

    fn entry(
        path: String,
        format: SegmentFormatId,
        file_size: u64,
        num_rows: u64,
    ) -> DataFileEntry {
        DataFileEntry {
            path,
            format,
            file_size,
            num_rows,
            bucket_id: 0,
            bucket_scheme_version: 1,
            partition_id: None,
            footer_size: 0,
            created_ms: 0,
            columns: Vec::new(),
            sort_key: Vec::new(),
            deletion_vector: None,
        }
    }

    async fn stage_delta(
        store: &dyn ObjectStore,
        table: &TableMeta,
        head: &TableHead,
        txn: TxnId,
        value: Option<i64>,
    ) -> PendingCommit {
        let prefix = prefix_from_snapshot_path(&head.snapshot_path).unwrap();
        let key = encode_keys(&batch(&[7])).unwrap().pop().unwrap();
        let mut segments = Vec::new();
        let row_path = if let Some(value) = value {
            let batch = RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![7])) as _),
                ("value", Arc::new(Int64Array::from(vec![value])) as _),
            ])
            .unwrap();
            let path = format!("{prefix}data/{}.arrow", new_file_id());
            let payload = encode_batches(batch.schema().as_ref(), &[batch]).unwrap();
            segments.push((
                ManifestKind::RowSegment,
                entry(
                    path.clone(),
                    SegmentFormatId::MemIpc,
                    payload.len() as u64,
                    1,
                ),
            ));
            put_object(store, &path, payload).await.unwrap();
            Some(path)
        } else {
            None
        };
        let index = IndexDelta::from([(key, row_path)]);
        let payload = serde_json::to_vec(&index).unwrap();
        let path = format!("{prefix}data/{}.mem-index", new_file_id());
        segments.push((
            ManifestKind::PkIndex,
            entry(
                path.clone(),
                SegmentFormatId::MemPkIndex,
                payload.len() as u64,
                0,
            ),
        ));
        put_object(store, &path, payload).await.unwrap();

        let mut manifests = Vec::new();
        for (kind, file) in segments {
            let manifest_id = new_file_id();
            let path = format!("{prefix}manifest/{manifest_id}.json");
            manifests.push(ManifestRef {
                path: path.clone(),
                kind,
                added_in_version: head.version,
                num_files: 1,
                num_rows: file.num_rows,
                bytes: file.file_size,
                buckets: vec![0],
                column_ranges: Vec::new(),
                columns: Vec::new(),
            });
            let manifest = Manifest {
                format_version: MANIFEST_FORMAT_VERSION,
                manifest_id,
                table_id: table.id,
                schema_version: table.schema_version,
                kind,
                created_by: ManifestOrigin::Commit { txn },
                files: vec![file],
            };
            put_object(store, &path, encode_manifest(&manifest).unwrap())
                .await
                .unwrap();
        }
        PendingCommit {
            txn,
            base_version: head.version,
            expected_schema_version: table.schema_version,
            expected_data_epoch: head.data_epoch,
            stats: WriteStats {
                rows: u64::from(value.is_some()),
                bytes: manifests.iter().map(|reference| reference.bytes).sum(),
                files: manifests.len() as u32,
            },
            op: CommitOp::Append { manifests },
        }
    }

    async fn create_hsap_table(
        store: &Arc<dyn ObjectStore>,
        meta: Arc<MemMetaStore>,
        orientation: Orientation,
    ) -> (TableMeta, TableHead, Arc<dyn TableHandle>) {
        let catalog = MetaCatalogStore::new(meta);
        let db = catalog.create_database("db").await.unwrap();
        let table_id = catalog.allocate_table_id().await.unwrap();
        let mut table = TableMeta::duplicate_column(
            table_id,
            db,
            "t",
            ["id", "value"]
                .into_iter()
                .enumerate()
                .map(|(i, name)| ColumnMeta {
                    id: ColumnId(i as u64 + 1),
                    name: name.to_owned(),
                    logical_type: LogicalType::BigInt,
                    nullable: false,
                    comment: None,
                })
                .collect(),
        );
        table.keys_type = KeysType::PrimaryKeys;
        table.orientation = orientation;
        table.primary_key = vec![ColumnId(1)];
        let engine = match orientation {
            Orientation::Row => MemEngine::row(store.clone()),
            Orientation::Hybrid => MemEngine::hybrid(store.clone()),
            Orientation::Column => unreachable!(),
        };
        let head = engine.create(&table, store.clone()).await.unwrap();
        catalog
            .create_table(
                db,
                table.clone(),
                initial_head_extras(table_id, &head).unwrap(),
            )
            .await
            .unwrap();
        let handle = engine.open(&table, store.clone()).unwrap();
        (table, head, handle)
    }

    #[tokio::test]
    async fn hsap_tombstone_is_visible_only_in_new_snapshot() {
        for orientation in [Orientation::Row, Orientation::Hybrid] {
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let meta = Arc::new(MemMetaStore::new());
            let (table, mut head, handle) =
                create_hsap_table(&store, meta.clone(), orientation).await;
            let table_id = table.id;
            let committer = MemCommitter::new(meta.clone(), store.clone());
            let mut snapshots = vec![handle.load_snapshot(&head).await.unwrap()];
            for (txn, value) in [(1, Some(10)), (2, Some(20)), (3, None)] {
                let pending = stage_delta(store.as_ref(), &table, &head, TxnId(txn), value).await;
                let unpublished = handle.load_snapshot(&head).await.unwrap();
                assert_eq!(unpublished, *snapshots.last().unwrap());
                assert!(matches!(
                    committer
                        .commit(table_id, pending, CommitExtras::default())
                        .await
                        .unwrap(),
                    CommitOutcome::Committed(_)
                ));
                (_, head) = read_head(meta.as_ref(), table_id).await.unwrap();
                snapshots.push(handle.load_snapshot(&head).await.unwrap());
                assert_eq!(
                    snapshots.last().unwrap().snapshot.summary.num_rows,
                    u64::from(value.is_some())
                );
            }
            let keys = batch(&[7, 9, 7]);
            for (snapshot, value) in snapshots.iter().zip([None, Some(10), Some(20), None]) {
                let reader = handle.reader(snapshot.clone()).unwrap();
                let lookup = reader.point_lookup().unwrap();
                let (rows, found) = lookup.lookup(&keys, snapshot, &[1]).await.unwrap();
                assert_eq!(
                    found,
                    BooleanArray::from(vec![value.is_some(), false, value.is_some()])
                );
                assert_eq!(*rows.column(0).data_type(), DataType::Int64);
                let values = rows
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(values.iter().collect::<Vec<_>>(), [value, None, value]);
                assert!(values.is_null(1));
                let (empty, found_empty) = lookup.lookup(&keys, snapshot, &[]).await.unwrap();
                assert_eq!((empty.num_rows(), empty.num_columns()), (3, 0));
                assert_eq!(found_empty, found);
            }
            let old = handle.reader(snapshots[1].clone()).unwrap();
            let error = old
                .point_lookup()
                .unwrap()
                .lookup(&keys, &snapshots[3], &[1])
                .await
                .unwrap_err();
            assert_eq!(error.kind(), &ErrorKind::Internal);
        }
    }

    #[tokio::test]
    async fn hsap_truncate_at_final_cas_is_not_retryable() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (gate, mut attempts) = CommitGate::controlled();
        let gate = Arc::new(gate);
        let meta = &gate.store;
        let (table, head, handle) = create_hsap_table(&store, meta.clone(), Orientation::Row).await;
        let committer = MemCommitter::new(meta.clone(), store.clone());
        let initial = stage_delta(store.as_ref(), &table, &head, TxnId(1), Some(10)).await;
        assert!(matches!(
            committer
                .commit(table.id, initial, CommitExtras::default())
                .await
                .unwrap(),
            CommitOutcome::Committed(_)
        ));
        let (raw, head) = read_head(meta.as_ref(), table.id).await.unwrap();
        let before = handle.load_snapshot(&head).await.unwrap();
        let reader = handle.reader(before.clone()).unwrap();
        let keys = batch(&[7]);
        let (_, found) = reader
            .point_lookup()
            .unwrap()
            .lookup(&keys, &before, &[1])
            .await
            .unwrap();
        assert!(found.value(0));

        let pending = stage_delta(store.as_ref(), &table, &head, TxnId(2), Some(20)).await;
        let truncate = PendingCommit {
            txn: TxnId(3),
            op: CommitOp::Truncate,
            stats: WriteStats::default(),
            ..pending.clone()
        };
        let gated_committer = MemCommitter::new(gate.clone(), store.clone());
        let (result, truncated) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(
                gated_committer.commit(table.id, pending, CommitExtras::default()),
                async {
                    let mut raw = raw.to_vec();
                    for _ in 0..MAX_RETRIES {
                        let resume = attempts.recv().await.unwrap();
                        // Change the expected bytes while keeping the same head and epoch.
                        raw.push(b' ');
                        assert!(matches!(
                            meta.write_batch(vec![MetaOp::Put {
                                key: table_head_key(table.id),
                                value: raw.clone().into(),
                            }])
                            .await
                            .unwrap(),
                            BatchOutcome::Applied { .. }
                        ));
                        resume.send(()).unwrap();
                    }
                    let resume = attempts.recv().await.unwrap();
                    let truncated = committer
                        .commit(table.id, truncate, CommitExtras::default())
                        .await
                        .unwrap();
                    resume.send(()).unwrap();
                    truncated
                }
            )
        })
        .await
        .unwrap();
        let error = result.unwrap_err();
        assert_eq!(error.kind(), &ErrorKind::Conflict);
        assert!(!error.retryable());
        let CommitOutcome::Committed(truncated) = truncated else {
            panic!("TRUNCATE did not commit");
        };
        let (_, current) = read_head(meta.as_ref(), table.id).await.unwrap();
        assert_eq!(current.data_epoch, head.data_epoch + 1);
        assert_eq!(current.snapshot_path, truncated.snapshot_path);
        let snapshot = handle.load_snapshot(&current).await.unwrap();
        let reader = handle.reader(snapshot.clone()).unwrap();
        let (_, found) = reader
            .point_lookup()
            .unwrap()
            .lookup(&keys, &snapshot, &[1])
            .await
            .unwrap();
        assert!(!found.value(0));
    }
}
