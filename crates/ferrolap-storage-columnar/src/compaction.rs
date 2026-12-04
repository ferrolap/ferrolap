//! 列存 size-tiered 数据 Compaction（存储设计 §6.5 (a)）。

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::{SortColumn, SortOptions, concat_batches, lexsort_to_indices, take};
use ferrolap_common::{Error, Result, TxnId};
use ferrolap_storage_api::{
    DataFileEntry, MANIFEST_FORMAT_VERSION, Manifest, ManifestKind, ManifestOrigin, ManifestRef,
    PendingCommit, SegmentFormatId, TableHandle, TableHead, WriteStats, encode_manifest,
    new_file_id, plan_compaction_replace, prefix_from_snapshot_path, replace_pending,
};
use object_store::ObjectStore;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::handle::{ColumnarHandle, create_age_timestamp_fallback};
use crate::objects::{get_object, put_create};
use crate::segment::{encode_segment, segment_schema, sort_positions, table_properties};
use crate::stats::{column_stats, covered_columns, merge_stats, sort_key_ranges};

pub(crate) async fn compact_columnar_files(
    handle: &ColumnarHandle,
    txn: TxnId,
    head: &TableHead,
    selected: &[DataFileEntry],
    target_file_size: u64,
) -> Result<PendingCommit> {
    if selected.is_empty() {
        return Err(Error::internal("compaction requires at least one file"));
    }
    let bucket = selected[0].bucket_id;
    if selected.iter().any(|file| file.bucket_id != bucket) {
        return Err(Error::internal("compaction must not cross buckets"));
    }
    let resolved = handle.load_snapshot(head).await?;
    let plan = plan_compaction_replace(&resolved, selected)?;
    let schema = handle.schema_ref();
    let table = handle.table.clone();
    let store = handle.store();
    let sort = sort_positions(&table)?;
    let config = handle.state.write_options();
    let props = table_properties(&table, &sort, &config);
    let segment_schema = segment_schema(&table);
    let covered = covered_columns(&table);
    let mut batches = Vec::new();
    for file in selected {
        if file.format != SegmentFormatId::ParquetV0 {
            return Err(Error::internal(format!(
                "unsupported columnar segment {}",
                file.path
            )));
        }
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(get_object(store.as_ref(), &file.path).await?)
                .map_err(|err| Error::internal(format!("Parquet segment: {err}")))?
                .build()
                .map_err(|err| Error::internal(format!("Parquet segment: {err}")))?;
        for batch in reader {
            let batch = batch.map_err(|err| Error::internal(format!("Parquet segment: {err}")))?;
            let batch = RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec())
                .map_err(|err| Error::internal(format!("Parquet segment: {err}")))?;
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
    }
    if batches.len() > 1 {
        let combined = concat_batches(&schema, &batches)
            .map_err(|err| Error::internal(format!("columnar compaction: {err}")))?;
        batches = vec![sort_batch(&sort, combined)?];
    } else if let Some(only) = batches.pop() {
        batches.push(sort_batch(&sort, only)?);
    }
    let prefix = prefix_from_snapshot_path(&head.snapshot_path)?;
    let new_files = write_columnar_compaction_files(
        store.as_ref(),
        &schema,
        &segment_schema,
        &props,
        &table,
        &sort,
        &covered,
        &prefix,
        bucket,
        table.bucket_scheme_version,
        batches,
        target_file_size,
    )
    .await?;
    let mut files = plan.kept;
    files.extend(new_files.iter().cloned());
    let column_ids: Vec<_> = table.columns.iter().map(|column| column.id).collect();
    let parts: Vec<crate::stats::StatsPart<'_>> = files
        .iter()
        .map(|file| crate::stats::StatsPart {
            num_rows: file.num_rows,
            columns: &file.columns,
        })
        .collect();
    let merged = merge_stats(&column_ids, &parts)?;
    let column_ranges = sort_key_ranges(&table.clustering_key, &merged);
    let manifest_id = new_file_id();
    let manifest_path = format!("{prefix}manifest/{manifest_id}.json");
    let manifest = Manifest {
        format_version: MANIFEST_FORMAT_VERSION,
        manifest_id,
        table_id: table.id,
        schema_version: plan.schema_version,
        kind: ManifestKind::ColumnSegment,
        created_by: ManifestOrigin::Compaction,
        files,
    };
    put_create(store.as_ref(), &manifest_path, encode_manifest(&manifest)?).await?;
    let stats = WriteStats {
        rows: new_files
            .iter()
            .map(|file| file.num_rows)
            .fold(0, u64::saturating_add),
        bytes: new_files
            .iter()
            .map(|file| file.file_size)
            .fold(0, u64::saturating_add),
        files: u32::try_from(new_files.len()).unwrap_or(u32::MAX),
    };
    let mut buckets: Vec<u32> = manifest.files.iter().map(|file| file.bucket_id).collect();
    buckets.sort_unstable();
    buckets.dedup();
    let add = ManifestRef {
        path: manifest_path,
        kind: ManifestKind::ColumnSegment,
        added_in_version: head.version,
        num_files: u32::try_from(manifest.files.len()).unwrap_or(u32::MAX),
        num_rows: manifest
            .files
            .iter()
            .map(|file| file.num_rows)
            .fold(0, u64::saturating_add),
        bytes: manifest
            .files
            .iter()
            .map(|file| file.file_size)
            .fold(0, u64::saturating_add),
        buckets,
        column_ranges,
        columns: merged,
    };
    Ok(replace_pending(
        txn,
        head,
        plan.schema_version,
        plan.remove,
        vec![add],
        stats,
    ))
}

fn sort_batch(sort: &[usize], batch: RecordBatch) -> Result<RecordBatch> {
    if sort.is_empty() || batch.num_rows() < 2 {
        return Ok(batch);
    }
    let keys = sort
        .iter()
        .map(|&index| SortColumn {
            values: Arc::clone(batch.column(index)),
            options: Some(SortOptions {
                descending: false,
                nulls_first: true,
            }),
        })
        .collect::<Vec<_>>();
    let indices = lexsort_to_indices(&keys, None)
        .map_err(|err| Error::internal(format!("columnar compaction: {err}")))?;
    let columns = batch
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| Error::internal(format!("columnar compaction: {err}")))?;
    RecordBatch::try_new(batch.schema(), columns)
        .map_err(|err| Error::internal(format!("columnar compaction: {err}")))
}

#[allow(clippy::too_many_arguments)]
async fn write_columnar_compaction_files(
    store: &dyn ObjectStore,
    schema: &arrow::datatypes::SchemaRef,
    segment_schema: &arrow::datatypes::SchemaRef,
    props: &parquet::file::properties::WriterProperties,
    table: &ferrolap_catalog::TableMeta,
    _sort: &[usize],
    covered: &[usize],
    prefix: &str,
    bucket_id: u32,
    bucket_scheme_version: u32,
    batches: Vec<RecordBatch>,
    target_file_size: u64,
) -> Result<Vec<DataFileEntry>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let combined = if batches.len() == 1 {
        batches.into_iter().next().expect("one batch")
    } else {
        concat_batches(schema, &batches)
            .map_err(|err| Error::internal(format!("columnar compaction: {err}")))?
    };
    let total_rows = combined.num_rows();
    if total_rows == 0 {
        return Ok(Vec::new());
    }
    let mut files = Vec::new();
    let mut start = 0usize;
    while start < total_rows {
        let mut low = start + 1;
        let mut high = total_rows;
        while low < high {
            let mid = (low + high).div_ceil(2);
            let slice = combined.slice(start, mid - start);
            let encoded = encode_segment(segment_schema, props, &slice, |_| {})?;
            if (encoded.bytes.len() as u64) <= target_file_size || mid == start + 1 {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let end = if low == start { start + 1 } else { low };
        let slice = combined.slice(start, end - start);
        let encoded = encode_segment(segment_schema, props, &slice, |_| {})?;
        let mut columns = Vec::with_capacity(covered.len());
        for &index in covered {
            columns.push(column_stats(
                table.columns[index].id,
                slice.column(index),
                encoded.uncompressed.get(index).copied().unwrap_or_default(),
            )?);
        }
        let data_id = new_file_id();
        let path = format!("{prefix}data/{data_id}.parquet");
        let entry = DataFileEntry {
            path: path.clone(),
            format: SegmentFormatId::ParquetV0,
            bucket_id,
            bucket_scheme_version,
            partition_id: None,
            num_rows: slice.num_rows() as u64,
            file_size: encoded.bytes.len() as u64,
            footer_size: encoded.footer_size,
            created_ms: create_age_timestamp_fallback(data_id).unwrap_or_default() as i64,
            columns,
            sort_key: table.clustering_key.clone(),
            deletion_vector: None,
        };
        put_create(store, &path, encoded.bytes).await?;
        files.push(entry);
        start = end;
    }
    Ok(files)
}
