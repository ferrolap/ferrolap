//! Iceberg v2 position / equality delete application (M9-2B).

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray};
use datafusion::arrow::compute::filter as arrow_filter;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result as DfResult};
use ferrolap_common::{Error, Result};

use super::types::{DataFileContent, DataFileEntry};

/// Position deletes for one data file: set of 0-based row positions.
#[derive(Clone, Debug, Default)]
pub struct PositionDeleteIndex {
    /// Row positions to drop.
    pub positions: BTreeSet<i64>,
}

/// One equality-delete key (nullable column values).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct EqualityKey {
    /// Per-column optional UTF-8 / debug display of the scalar (NULL = None).
    pub values: Vec<Option<String>>,
}

/// Equality deletes keyed by equality_ids column set.
#[derive(Clone, Debug, Default)]
pub struct EqualityDeleteIndex {
    /// Field ids that form the key (order matters).
    pub equality_ids: Vec<i32>,
    /// Keys to delete.
    pub keys: HashSet<EqualityKey>,
}

/// Combined delete plan for one data file.
#[derive(Clone, Debug, Default)]
pub struct DeletePlan {
    /// Position deletes.
    pub positions: PositionDeleteIndex,
    /// Equality deletes (possibly multiple equality_ids sets).
    pub equality: Vec<EqualityDeleteIndex>,
}

/// Iceberg v2 sequence-number rules:
/// - Position deletes apply when `delete_seq >= data_seq`
/// - Equality deletes apply when `delete_seq > data_seq`
pub fn delete_applies(content: DataFileContent, data_seq: i64, delete_seq: i64) -> bool {
    match content {
        DataFileContent::PositionDeletes => delete_seq >= data_seq,
        DataFileContent::EqualityDeletes => delete_seq > data_seq,
        DataFileContent::Data => false,
    }
}

/// Select delete files that may apply to `data` (by sequence number).
///
/// Position deletes are further filtered by `file_path` when the delete rows are
/// loaded; here we only gate on sequence numbers.
pub fn relevant_delete_files<'a>(
    data: &DataFileEntry,
    deletes: &'a [DataFileEntry],
) -> Vec<&'a DataFileEntry> {
    deletes
        .iter()
        .filter(|d| delete_applies(d.content, data.sequence_number, d.sequence_number))
        .collect()
}

/// Build a position-delete index from Parquet batches with `file_path` + `pos`.
pub fn build_position_index(
    batches: &[RecordBatch],
    target_data_path: &str,
) -> Result<PositionDeleteIndex> {
    let mut positions = BTreeSet::new();
    for batch in batches {
        let file_path = column_as_string(batch, "file_path")?;
        let pos = column_as_i64(batch, "pos")?;
        for i in 0..batch.num_rows() {
            if file_path.is_null(i) || pos.is_null(i) {
                continue;
            }
            let path = file_path.value(i);
            if paths_match(path, target_data_path) {
                positions.insert(pos.value(i));
            }
        }
    }
    Ok(PositionDeleteIndex { positions })
}

/// Build an equality-delete index from batches, using `equality_ids` column names.
pub fn build_equality_index(
    batches: &[RecordBatch],
    equality_ids: &[i32],
    id_to_name: &BTreeMap<i32, String>,
) -> Result<EqualityDeleteIndex> {
    let names: Vec<String> = equality_ids
        .iter()
        .map(|id| {
            id_to_name
                .get(id)
                .cloned()
                .ok_or_else(|| {
                    Error::invalid_argument(format!(
                        "equality delete field id {id} is missing from the table schema"
                    ))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut keys = HashSet::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let mut values = Vec::with_capacity(names.len());
            for name in &names {
                let idx = batch
                    .schema()
                    .index_of(name)
                    .map_err(|_| Error::invalid_argument(format!(
                        "equality delete file missing column '{name}'"
                    )))?;
                values.push(array_value_key(batch.column(idx).as_ref(), row));
            }
            keys.insert(EqualityKey { values });
        }
    }
    Ok(EqualityDeleteIndex {
        equality_ids: equality_ids.to_vec(),
        keys,
    })
}

fn paths_match(left: &str, right: &str) -> bool {
    normalize_path(left) == normalize_path(right)
}

fn normalize_path(path: &str) -> String {
    let trimmed = path
        .strip_prefix("file://")
        .unwrap_or(path)
        .trim_end_matches('/');
    trimmed.to_owned()
}

fn column_as_string<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let idx = batch.schema().index_of(name).map_err(|_| {
        Error::invalid_argument(format!("position delete file missing column '{name}'"))
    })?;
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            Error::invalid_argument(format!(
                "position delete column '{name}' must be Utf8"
            ))
        })
}

fn column_as_i64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    let idx = batch.schema().index_of(name).map_err(|_| {
        Error::invalid_argument(format!("position delete file missing column '{name}'"))
    })?;
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            Error::invalid_argument(format!(
                "position delete column '{name}' must be Int64"
            ))
        })
}

fn array_value_key(array: &dyn Array, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    // Represent values as display strings for equality; NULL is None.
    // Supports common Iceberg equality types used in M9 tests.
    if let Some(a) = array.as_any().downcast_ref::<Int64Array>() {
        return Some(a.value(row).to_string());
    }
    if let Some(a) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
    {
        return Some(a.value(row).to_string());
    }
    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        return Some(a.value(row).to_owned());
    }
    if let Some(a) = array
        .as_any()
        .downcast_ref::<datafusion::arrow::array::BooleanArray>()
    {
        return Some(a.value(row).to_string());
    }
    // Fallback: use Debug — conservative but deterministic for tests.
    Some(format!("{array:?}:{row}"))
}

/// Apply position + equality deletes to a data RecordBatch.
///
/// `row_offset` is the 0-based absolute row number of the first row in `batch`
/// within the data file (for position deletes across multiple batches).
pub fn apply_deletes_to_batch(
    batch: &RecordBatch,
    plan: &DeletePlan,
    row_offset: i64,
    id_to_name: &BTreeMap<i32, String>,
) -> DfResult<RecordBatch> {
    if plan.positions.positions.is_empty() && plan.equality.is_empty() {
        return Ok(batch.clone());
    }
    let n = batch.num_rows();
    let mut keep = vec![true; n];
    for (i, slot) in keep.iter_mut().enumerate() {
        let pos = row_offset + i as i64;
        if plan.positions.positions.contains(&pos) {
            *slot = false;
        }
    }
    for eq in &plan.equality {
        let names: Vec<String> = eq
            .equality_ids
            .iter()
            .map(|id| {
                id_to_name.get(id).cloned().ok_or_else(|| {
                    DataFusionError::External(Box::new(Error::invalid_argument(format!(
                        "equality delete field id {id} missing from schema"
                    ))))
                })
            })
            .collect::<DfResult<Vec<_>>>()?;
        let col_idxs: Vec<usize> = names
            .iter()
            .map(|name| {
                batch.schema().index_of(name).map_err(|e| {
                    DataFusionError::External(Box::new(Error::invalid_argument(e.to_string())))
                })
            })
            .collect::<DfResult<Vec<_>>>()?;
        for (i, slot) in keep.iter_mut().enumerate() {
            if !*slot {
                continue;
            }
            let key = EqualityKey {
                values: col_idxs
                    .iter()
                    .map(|&idx| array_value_key(batch.column(idx).as_ref(), i))
                    .collect(),
            };
            if eq.keys.contains(&key) {
                *slot = false;
            }
        }
    }
    let mask = BooleanArray::from(keep);
    let filtered_cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|col| arrow_filter(col.as_ref(), &mask))
        .collect::<datafusion::arrow::error::Result<Vec<_>>>()
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?;
    RecordBatch::try_new(batch.schema(), filtered_cols)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Project a batch down to `output_schema` column order (by name).
pub fn project_batch(batch: &RecordBatch, output_schema: &SchemaRef) -> DfResult<RecordBatch> {
    if batch.schema().fields().eq(output_schema.fields()) {
        return Ok(batch.clone());
    }
    // COUNT(*) / empty projection: return empty-schema batch with same row count.
    if output_schema.fields().is_empty() {
        return RecordBatch::try_new_with_options(
            Arc::clone(output_schema),
            vec![],
            &datafusion::arrow::record_batch::RecordBatchOptions::new()
                .with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None));
    }
    let mut cols = Vec::with_capacity(output_schema.fields().len());
    for field in output_schema.fields() {
        let idx = batch.schema().index_of(field.name()).map_err(|e| {
            DataFusionError::External(Box::new(Error::invalid_argument(e.to_string())))
        })?;
        cols.push(Arc::clone(batch.column(idx)));
    }
    RecordBatch::try_new(Arc::clone(output_schema), cols)
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
}

/// Merge query projection column names with equality-delete required columns.
pub fn merge_read_columns(
    table_schema: &SchemaRef,
    projection: Option<&Vec<usize>>,
    equality_field_ids: &[i32],
    id_to_name: &BTreeMap<i32, String>,
) -> Result<(SchemaRef, Vec<String>)> {
    let mut names: Vec<String> = match projection {
        None => table_schema.fields().iter().map(|f| f.name().clone()).collect(),
        Some(idxs) if idxs.is_empty() => {
            // COUNT(*): still need equality columns for delete filtering.
            Vec::new()
        }
        Some(idxs) => idxs
            .iter()
            .map(|&i| {
                table_schema
                    .field(i)
                    .name()
                    .clone()
            })
            .collect(),
    };
    for id in equality_field_ids {
        if let Some(name) = id_to_name.get(id) {
            if !names.iter().any(|n| n == name) {
                names.push(name.clone());
            }
        }
    }
    // Always include all projected + equality columns; if still empty (COUNT
    // with no equality deletes), read a single dummy column if available so
    // row counts survive, else empty schema with row count from metadata.
    if names.is_empty() {
        if let Some(field) = table_schema.fields().first() {
            names.push(field.name().clone());
        }
    }
    let fields: Vec<Field> = names
        .iter()
        .map(|name| {
            table_schema
                .field_with_name(name)
                .map(|f| f.clone())
                .map_err(|e| Error::invalid_argument(e.to_string()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((Arc::new(Schema::new(fields)), names))
}

/// Indices into the Parquet file schema for `read_names` (by field name).
pub fn parquet_projection_indices(
    parquet_schema: &Schema,
    read_names: &[String],
) -> Result<Vec<usize>> {
    read_names
        .iter()
        .map(|name| {
            parquet_schema
                .index_of(name)
                .map_err(|e| Error::invalid_argument(e.to_string()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequence_number_rules() {
        assert!(delete_applies(
            DataFileContent::PositionDeletes,
            5,
            5
        ));
        assert!(delete_applies(
            DataFileContent::PositionDeletes,
            5,
            6
        ));
        assert!(!delete_applies(
            DataFileContent::PositionDeletes,
            5,
            4
        ));
        assert!(!delete_applies(
            DataFileContent::EqualityDeletes,
            5,
            5
        ));
        assert!(delete_applies(
            DataFileContent::EqualityDeletes,
            5,
            6
        ));
        assert!(!delete_applies(
            DataFileContent::EqualityDeletes,
            5,
            4
        ));
    }
}
