//! In-memory HashPartition / Gather helpers over RecordBatch (S1-E2).

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, UInt32Array,
};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::row::{RowConverter, SortField};
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, HashInput, bucket_hash, bucket_value_at};

/// Splits `batch` into `partitions` buckets using [`BUCKET_SCHEME_V1`] over `key_columns`.
///
/// NULL key components hash as [`HashInput::Null`]. Empty batches yield `partitions`
/// empty batches with the same schema. `partitions == 0` and out-of-range column
/// indices return `InvalidArgument`.
pub fn hash_partition_batch(
    batch: &RecordBatch,
    key_columns: &[usize],
    partitions: u32,
    hash_scheme_version: u32,
) -> Result<Vec<RecordBatch>> {
    if partitions == 0 {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "HashPartition partitions must be > 0",
        ));
    }
    if hash_scheme_version != BUCKET_SCHEME_V1 {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("unsupported hash scheme version {hash_scheme_version}"),
        ));
    }
    for &idx in key_columns {
        if idx >= batch.num_columns() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!(
                    "HashPartition key column index {idx} out of range (ncols={})",
                    batch.num_columns()
                ),
            ));
        }
    }

    let schema = batch.schema();
    let nparts = partitions as usize;
    if batch.num_rows() == 0 {
        return Ok((0..nparts)
            .map(|_| RecordBatch::new_empty(Arc::clone(&schema)))
            .collect());
    }

    let mut part_ids = Vec::with_capacity(batch.num_rows());
    let mut owned_bytes: Vec<Vec<u8>> = Vec::new();
    for row in 0..batch.num_rows() {
        owned_bytes.clear();
        let mut scratch = Vec::new();
        for &col in key_columns {
            let array = batch.column(col).as_ref();
            let value = arrow_bucket_value(array, row)?;
            if value.encode_v1(&mut scratch) {
                owned_bytes.push(scratch.clone());
            } else {
                owned_bytes.push(Vec::new());
            }
        }
        let mut inputs = Vec::with_capacity(key_columns.len());
        for (i, &col) in key_columns.iter().enumerate() {
            let array = batch.column(col).as_ref();
            if array.is_null(row) {
                inputs.push(HashInput::Null);
            } else {
                inputs.push(HashInput::Bytes(owned_bytes[i].as_slice()));
            }
        }
        let pid = bucket_hash(hash_scheme_version, &inputs, partitions)
            .map_err(|err| Error::internal(format!("bucket hash: {err}")))?;
        part_ids.push(pid);
    }

    let mut indices: Vec<Vec<u32>> = (0..nparts).map(|_| Vec::new()).collect();
    for (row, pid) in part_ids.into_iter().enumerate() {
        indices[pid as usize].push(row as u32);
    }

    let mut out = Vec::with_capacity(nparts);
    for part_rows in indices {
        out.push(take_rows(batch, &part_rows)?);
    }
    Ok(out)
}

fn arrow_bucket_value(
    array: &dyn datafusion::arrow::array::Array,
    row: usize,
) -> Result<BucketValue<'_>> {
    bucket_value_at(array, row).map_err(|err| {
        Error::new(
            ErrorKind::InvalidArgument,
            format!("unsupported HashPartition key: {err}"),
        )
    })
}

fn take_rows(batch: &RecordBatch, rows: &[u32]) -> Result<RecordBatch> {
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(batch.schema()));
    }
    let indices = UInt32Array::from(rows.to_vec());
    let columns: Result<Vec<ArrayRef>> = batch
        .columns()
        .iter()
        .map(|col| {
            take(col.as_ref(), &indices, None)
                .map_err(|err| Error::internal(format!("take rows: {err}")))
        })
        .collect();
    RecordBatch::try_new(batch.schema(), columns?)
        .map_err(|err| Error::internal(format!("rebuild partitioned batch: {err}")))
}

/// Concatenates non-empty batches that share a schema (Gather helper).
pub fn concat_batches(schema: Arc<Schema>, batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    datafusion::arrow::compute::concat_batches(&schema, batches)
        .map_err(|err| Error::internal(format!("concat batches: {err}")))
}

/// Builds a boolean mask selecting rows where `column == literal` (Int64).
pub fn filter_i64_eq(batch: &RecordBatch, column: usize, literal: i64) -> Result<RecordBatch> {
    if column >= batch.num_columns() {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("filter column {column} out of range"),
        ));
    }
    let typed = batch
        .column(column)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::new(ErrorKind::InvalidArgument, "filter expects Int64"))?;
    let mask = BooleanArray::from(
        (0..typed.len())
            .map(|i| Some(!typed.is_null(i) && typed.value(i) == literal))
            .collect::<Vec<_>>(),
    );
    let filtered = datafusion::arrow::compute::filter_record_batch(batch, &mask)
        .map_err(|err| Error::internal(format!("filter batch: {err}")))?;
    Ok(filtered)
}

/// Projects `batch` onto `columns` (order preserved).
pub fn project_batch(batch: &RecordBatch, columns: &[usize]) -> Result<RecordBatch> {
    for &idx in columns {
        if idx >= batch.num_columns() {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                format!("projection column {idx} out of range"),
            ));
        }
    }
    let fields: Vec<_> = columns
        .iter()
        .map(|&i| batch.schema().field(i).clone())
        .collect();
    let arrays: Vec<ArrayRef> = columns
        .iter()
        .map(|&i| Arc::clone(batch.column(i)))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays)
        .map_err(|err| Error::internal(format!("project batch: {err}")))
}

/// Stable row fingerprint for equality assertions (NULL-aware).
pub fn batch_row_fingerprints(batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    let fields: Vec<SortField> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    let converter = RowConverter::new(fields)
        .map_err(|err| Error::internal(format!("row converter: {err}")))?;
    let rows = converter
        .convert_columns(batch.columns())
        .map_err(|err| Error::internal(format!("convert rows: {err}")))?;
    Ok(rows.iter().map(|r| r.as_ref().to_vec()).collect())
}
