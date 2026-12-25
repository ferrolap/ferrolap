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

pub(super) fn encode_keys(keys: &RecordBatch) -> Result<Vec<String>> {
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_mutations(
    store: &dyn ObjectStore,
    table: &ferrolap_catalog::TableMeta,
    schema: &SchemaRef,
    head: &crate::TableHead,
    txn: ferrolap_common::TxnId,
    upserts: &RecordBatch,
    deletes: &RecordBatch,
    insert_only: bool,
) -> Result<crate::PendingCommit> {
    use crate::mem::{encode_batches, ipc_error};
    use crate::{
        CommitOp, DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin,
        ManifestRef, PendingCommit, SegmentFormatId, WriteStats, encode_manifest, new_file_id,
        prefix_from_snapshot_path,
    };
    use ferrolap_common::AlreadyExistsTarget;

    if !matches!(
        table.keys_type,
        ferrolap_catalog::KeysType::PrimaryKeys | ferrolap_catalog::KeysType::UniqueKeys
    ) {
        return Err(Error::unsupported(
            "MemEngine row apply requires PRIMARY KEY or UNIQUE KEY tables",
        ));
    }
    if table.primary_key.is_empty() {
        return Err(Error::unsupported(
            "MemEngine row apply requires a non-empty primary key",
        ));
    }

    let pk_indices = table
        .primary_key
        .iter()
        .map(|id| {
            table
                .columns
                .iter()
                .position(|column| column.id == *id)
                .ok_or_else(|| Error::internal(format!("unknown primary key column {}", id.0)))
        })
        .collect::<Result<Vec<_>>>()?;

    let resolved_manifests = {
        let snapshot =
            crate::mem_commit::read_snapshot(store, table.id, head.version, &head.snapshot_path)
                .await?;
        let mut manifests = Vec::with_capacity(snapshot.manifests.len());
        for reference in &snapshot.manifests {
            manifests.push(crate::mem_commit::read_manifest(store, table.id, reference).await?);
        }
        manifests
    };
    let mut index = load_index(store, resolved_manifests.iter()).await?;
    let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;

    let project_keys = |batch: &RecordBatch| -> Result<RecordBatch> {
        let columns = pk_indices
            .iter()
            .map(|&index| {
                if index >= batch.num_columns() {
                    return Err(Error::invalid_argument(
                        "row mutation batch missing primary key column",
                    ));
                }
                Ok(std::sync::Arc::clone(batch.column(index)))
            })
            .collect::<Result<Vec<_>>>()?;
        let fields = pk_indices
            .iter()
            .map(|&index| batch.schema().field(index).clone())
            .collect::<Vec<_>>();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(ipc_error)
    };

    if insert_only && upserts.num_rows() > 0 {
        let keys = project_keys(upserts)?;
        let mut seen = std::collections::BTreeSet::new();
        for key in encode_keys(&keys)? {
            if matches!(index.get(&key), Some(Some(_))) {
                return Err(Error::already_exists(
                    AlreadyExistsTarget::UniqueKey,
                    "Duplicate entry for key 'PRIMARY'",
                ));
            }
            // 与行存一致：同一次写入内重复出现的键使整个写入失败，
            // 不能让后出现的行覆盖先出现的行。
            if !seen.insert(key) {
                return Err(Error::already_exists(
                    AlreadyExistsTarget::UniqueKey,
                    "Duplicate entry for key within the same statement",
                ));
            }
        }
    }

    let mut segments: Vec<(ManifestKind, DataFileEntry)> = Vec::new();
    let mut rows_written = 0_u64;

    let mut deletes_applied = 0_u64;
    if deletes.num_rows() > 0 {
        let keys = project_keys(deletes)?;
        for key in encode_keys(&keys)? {
            // Only keys visible before this delete count as affected rows.
            if matches!(index.get(&key), Some(Some(_))) {
                deletes_applied += 1;
            }
            // Tombstone even when the key was absent: latest-wins still hides it.
            index.insert(key, None);
        }
    }

    if upserts.num_rows() > 0 {
        let conformed = crate::conform_write_batch(upserts.clone(), schema)?;
        let keys = project_keys(&conformed)?;
        let encoded = encode_keys(&keys)?;
        for (row_idx, key) in encoded.into_iter().enumerate() {
            let row = conformed.slice(row_idx, 1);
            let path = format!("{prefix}data/{}.arrow", new_file_id());
            let payload = encode_batches(schema.as_ref(), &[row])?;
            segments.push((
                ManifestKind::RowSegment,
                DataFileEntry {
                    path: path.clone(),
                    format: SegmentFormatId::MemIpc,
                    bucket_id: 0,
                    bucket_scheme_version: 1,
                    partition_id: None,
                    num_rows: 1,
                    file_size: payload.len() as u64,
                    footer_size: 0,
                    created_ms: 0,
                    columns: Vec::new(),
                    sort_key: Vec::new(),
                    deletion_vector: None,
                },
            ));
            crate::mem_commit::put_object(store, &path, payload).await?;
            index.insert(key, Some(path));
            rows_written += 1;
        }
    }

    let index_payload = serde_json::to_vec(&index)
        .map_err(|err| Error::internal(format!("encode MemEngine point index: {err}")))?;
    let index_path = format!("{prefix}data/{}.mem-index", new_file_id());
    segments.push((
        ManifestKind::PkIndex,
        DataFileEntry {
            path: index_path.clone(),
            format: SegmentFormatId::MemPkIndex,
            bucket_id: 0,
            bucket_scheme_version: 1,
            partition_id: None,
            num_rows: 0,
            file_size: index_payload.len() as u64,
            footer_size: 0,
            created_ms: 0,
            columns: Vec::new(),
            sort_key: Vec::new(),
            deletion_vector: None,
        },
    ));
    crate::mem_commit::put_object(store, &index_path, index_payload).await?;

    let mut manifests = Vec::with_capacity(segments.len());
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
        crate::mem_commit::put_object(store, &path, encode_manifest(&manifest)?).await?;
    }

    let bytes = manifests.iter().map(|reference| reference.bytes).sum();
    let files = manifests.len() as u32;
    // DELETE-only reports keys that were visible before the delete; upserts report written rows.
    let stats_rows = if rows_written > 0 {
        rows_written
    } else {
        deletes_applied
    };
    Ok(PendingCommit {
        txn,
        base_version: head.version,
        expected_schema_version: table.schema_version,
        expected_data_epoch: head.data_epoch,
        stats: WriteStats {
            rows: stats_rows,
            bytes,
            files,
        },
        op: CommitOp::Append { manifests },
    })
}

pub(super) async fn scan_index_rows(
    store: &dyn ObjectStore,
    schema: &SchemaRef,
    snapshot: &ResolvedSnapshot,
    projection: Option<&[usize]>,
    limit: usize,
) -> Result<Vec<RecordBatch>> {
    use crate::mem::{ipc_error, ipc_reader};
    use crate::mem_commit::get_object;

    let index = load_index(store, snapshot.manifests.iter()).await?;
    let mut batches = Vec::new();
    let mut remaining = limit;
    for path in index.values().flatten() {
        if remaining == 0 {
            break;
        }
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
        let mut batch = if let Some(projection) = projection {
            batch.project(projection).map_err(ipc_error)?
        } else {
            batch
        };
        if batch.num_rows() > remaining {
            batch = batch.slice(0, remaining);
        }
        remaining -= batch.num_rows();
        batches.push(batch);
    }
    // Align empty result to projected schema when nothing is visible.
    if batches.is_empty() {
        let fields = match projection {
            Some(indices) => indices
                .iter()
                .map(|&index| schema.field(index).as_ref().clone())
                .collect::<Vec<_>>(),
            None => schema.fields().iter().map(|f| f.as_ref().clone()).collect(),
        };
        let empty_schema = Arc::new(Schema::new(fields));
        let columns = empty_schema
            .fields()
            .iter()
            .map(|field| new_null_array(field.data_type(), 0))
            .collect();
        let options = RecordBatchOptions::new().with_row_count(Some(0));
        batches.push(
            RecordBatch::try_new_with_options(empty_schema, columns, &options)
                .map_err(ipc_error)?,
        );
    }
    Ok(batches)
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

    #[tokio::test]
    async fn s1b_delete_counts_only_previously_visible_keys() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let meta = Arc::new(MemMetaStore::new());
        let catalog = MetaCatalogStore::new(meta.clone());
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
        table.orientation = Orientation::Row;
        table.primary_key = vec![ColumnId(1)];
        let meta_dyn: Arc<dyn MetaStore> = meta.clone();
        let engine = MemEngine::row_with_meta(store.clone(), meta_dyn);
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
        let row_store = handle.row_store().expect("row store");
        let committer = MemCommitter::new(meta.clone(), store.clone());

        let rows = |ids: &[i64]| {
            RecordBatch::try_from_iter([
                (
                    "id",
                    Arc::new(Int64Array::from(ids.to_vec())) as Arc<dyn Array>,
                ),
                (
                    "value",
                    Arc::new(Int64Array::from(vec![1; ids.len()])) as Arc<dyn Array>,
                ),
            ])
            .unwrap()
        };
        let empty = rows(&[]);
        let commit = |pending| {
            let committer = &committer;
            async move {
                assert!(matches!(
                    committer
                        .commit(table_id, pending, CommitExtras::default())
                        .await
                        .unwrap(),
                    CommitOutcome::Committed(_)
                ));
            }
        };

        let pending = row_store
            .apply(TxnId(1), &rows(&[1, 2]), &empty)
            .await
            .unwrap();
        assert_eq!(pending.stats.rows, 2);
        commit(pending).await;

        // Never existed.
        let pending = row_store
            .apply(TxnId(2), &empty, &rows(&[99]))
            .await
            .unwrap();
        assert_eq!(pending.stats.rows, 0);
        commit(pending).await;

        // Visible key.
        let pending = row_store
            .apply(TxnId(3), &empty, &rows(&[1]))
            .await
            .unwrap();
        assert_eq!(pending.stats.rows, 1);
        commit(pending).await;

        // Already deleted, plus a duplicate visible key counted once.
        let pending = row_store
            .apply(TxnId(4), &empty, &rows(&[1, 2, 2, 99]))
            .await
            .unwrap();
        assert_eq!(pending.stats.rows, 1);
        commit(pending).await;

        let (_, head) = read_head(meta.as_ref(), table_id).await.unwrap();
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let (_, found) = row_store
            .point_lookup()
            .lookup(&batch(&[1, 2]), &snapshot, &[1])
            .await
            .unwrap();
        assert!(!found.value(0) && !found.value(1));
    }
}
