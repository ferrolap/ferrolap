//! Iceberg v2 delete-file read-time merge (M9-3A).
//!
//! Applies position deletes (`file_path` + `pos`) and equality deletes
//! (`equality_ids` columns) when scanning data files. Sequence-number rules
//! follow the Iceberg v2 spec: position deletes apply when
//! `delete_seq >= data_seq`; equality deletes when `delete_seq > data_seq`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, UInt32Array,
};
use datafusion::arrow::compute;
use datafusion::arrow::datatypes::DataType;
use ferrolap_common::{Error, Result};

use super::meta::IcebergTableMetadata;
use super::types::{DataFileContent, DataFileEntry};

/// Loaded delete indexes for one planned scan.
#[derive(Clone, Debug, Default)]
pub struct DeleteIndex {
    /// `data_file_path -> set of deleted row positions`, already filtered by
    /// sequence number when associated with a specific data file.
    pub position_by_path: HashMap<String, HashSet<i64>>,
    /// Equality delete groups that apply to a given data file (caller filters).
    pub equality_groups: Vec<EqualityDeleteGroup>,
}

/// One equality-delete file's decoded rows plus applicability metadata.
#[derive(Clone, Debug)]
pub struct EqualityDeleteGroup {
    pub sequence_number: i64,
    pub partition: BTreeMap<String, String>,
    /// Column names (schema field names) in equality key order.
    pub column_names: Vec<String>,
    /// Parallel arrays: one ArrayRef per equality column, same length.
    pub keys: Vec<ArrayRef>,
    pub num_rows: usize,
}

/// Validate that every equality delete file's `equality_ids` map to supported
/// scalar columns in the table schema. Nested / missing / unsupported → error.
pub fn validate_equality_delete_fields(
    metadata: &IcebergTableMetadata,
    delete_files: &[DataFileEntry],
) -> Result<()> {
    let arrow = metadata.arrow_schema()?;
    for file in delete_files {
        if file.content != DataFileContent::EqualityDeletes {
            continue;
        }
        if file.equality_ids.is_empty() {
            return Err(Error::unsupported(
                "Iceberg equality delete file missing equality_ids",
            ));
        }
        for field_id in &file.equality_ids {
            let Some(field) = metadata.field_by_id(*field_id) else {
                return Err(Error::unsupported(format!(
                    "Iceberg equality delete field id {field_id} not in table schema"
                )));
            };
            let Some(arrow_field) = arrow.column_with_name(&field.name) else {
                return Err(Error::unsupported(format!(
                    "Iceberg equality delete column '{}' not in Arrow schema",
                    field.name
                )));
            };
            if !is_supported_equality_type(arrow_field.1.data_type()) {
                return Err(Error::unsupported(format!(
                    "Iceberg equality delete column '{}' has unsupported type {:?}",
                    field.name,
                    arrow_field.1.data_type()
                )));
            }
            // Nested Iceberg types never reach arrow_schema (rejected earlier),
            // but guard on the JSON type name for clarity. A decimal is also a
            // JSON object ({"type": "decimal", ...}) yet maps to the scalar
            // Decimal128, so it stays supported.
            if is_nested_iceberg_type(&field.field_type) {
                return Err(Error::unsupported(format!(
                    "Iceberg equality delete nested key '{}' is unsupported",
                    field.name
                )));
            }
        }
    }
    Ok(())
}

/// True for Iceberg nested types (list / map / struct) encoded as JSON objects.
fn is_nested_iceberg_type(field_type: &serde_json::Value) -> bool {
    field_type
        .as_object()
        .and_then(|map| map.get("type"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|name| matches!(name, "list" | "map" | "struct"))
}

fn is_supported_equality_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Decimal128(_, _)
            | DataType::Boolean
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::Date32
            | DataType::Date64
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
    )
}

/// Normalize a data/delete file path for position-delete matching.
pub fn normalize_path(path: &str) -> String {
    path.strip_prefix("file://").unwrap_or(path).to_owned()
}

/// Whether an Iceberg delete file applies to `data` by sequence number.
pub fn delete_applies(delete: &DataFileEntry, data: &DataFileEntry) -> bool {
    match delete.content {
        DataFileContent::PositionDeletes => delete.sequence_number >= data.sequence_number,
        DataFileContent::EqualityDeletes => delete.sequence_number > data.sequence_number,
        DataFileContent::Data => false,
    }
}

/// Partition match: empty delete partition is global; otherwise exact match.
pub fn partitions_match(delete: &DataFileEntry, data: &DataFileEntry) -> bool {
    if delete.partition.is_empty() {
        return true;
    }
    delete.partition == data.partition
}

/// Iceberg reserved field id of `file_path` in position delete files.
const POSITION_DELETE_FILE_PATH_ID: i32 = 2_147_483_546;
/// Iceberg reserved field id of `pos` in position delete files.
const POSITION_DELETE_POS_ID: i32 = 2_147_483_545;

/// Ingest position-delete Parquet batches (`file_path`, `pos`) into the index.
pub fn ingest_position_delete_batches(
    index: &mut DeleteIndex,
    batches: &[RecordBatch],
    delete_file: &DataFileEntry,
    data_files: &[DataFileEntry],
    table_label: &str,
) -> Result<()> {
    // Only keep positions for data files this delete applies to.
    let applicable: HashSet<String> = data_files
        .iter()
        .filter(|d| delete_applies(delete_file, d) && partitions_match(delete_file, d))
        .map(|d| normalize_path(&d.file_path))
        .collect();
    if applicable.is_empty() {
        return Ok(());
    }

    for batch in batches {
        // 架构裁定：部分列带 field id 的 delete 文件整份返回 Unsupported。
        super::schema_evolution::check_delete_file_field_ids(
            &batch.schema(),
            table_label,
            &delete_file.file_path,
        )?;
        // M9-4A：保留列先按保留 field id（file_path=2147483546，pos=2147483545）定位，再按名称。
        let batch_schema = batch.schema();
        let path_idx = super::schema_evolution::position_delete_column_index(
            &batch_schema,
            POSITION_DELETE_FILE_PATH_ID,
            "file_path",
        )
        .ok_or_else(|| Error::invalid_argument("position delete missing file_path column"))?;
        let pos_idx = super::schema_evolution::position_delete_column_index(
            &batch_schema,
            POSITION_DELETE_POS_ID,
            "pos",
        )
        .ok_or_else(|| Error::invalid_argument("position delete missing pos column"))?;
        let paths = batch
            .column(path_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                Error::invalid_argument("position delete file_path must be Utf8 string")
            })?;
        let positions = batch
            .column(pos_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| Error::invalid_argument("position delete pos must be Int64"))?;
        for i in 0..batch.num_rows() {
            if paths.is_null(i) || positions.is_null(i) {
                continue;
            }
            let path = normalize_path(paths.value(i));
            if !applicable.contains(&path) {
                continue;
            }
            index
                .position_by_path
                .entry(path)
                .or_default()
                .insert(positions.value(i));
        }
    }
    Ok(())
}

/// Ingest equality-delete batches into the index (applicability checked at apply).
pub fn ingest_equality_delete_batches(
    index: &mut DeleteIndex,
    batches: &[RecordBatch],
    delete_file: &DataFileEntry,
    metadata: &IcebergTableMetadata,
    read_schema: Option<&super::schema_evolution::ReadSchema>,
) -> Result<()> {
    if batches.is_empty() {
        // Still record an empty group so sequence/partition rules stay visible.
        let column_names = equality_column_names(metadata, delete_file)?;
        index.equality_groups.push(EqualityDeleteGroup {
            sequence_number: delete_file.sequence_number,
            partition: delete_file.partition.clone(),
            column_names,
            keys: Vec::new(),
            num_rows: 0,
        });
        return Ok(());
    }

    let column_names = equality_column_names(metadata, delete_file)?;
    let key_ids = delete_file.equality_ids.clone();
    // Concatenate all batches into one set of key columns.
    let mut key_builders: Vec<Vec<ArrayRef>> = column_names.iter().map(|_| Vec::new()).collect();
    let mut num_rows = 0usize;
    for batch in batches {
        let batch_schema = batch.schema();
        // 架构裁定：部分列带 field id 的 delete 文件整份返回 Unsupported。
        let label = read_schema
            .map(|r| r.table_label.as_str())
            .unwrap_or(metadata.location.as_str());
        super::schema_evolution::check_delete_file_field_ids(
            &batch_schema,
            label,
            &delete_file.file_path,
        )?;
        for (i, name) in column_names.iter().enumerate() {
            // M9-4A：equality delete 文件的键列按 field id 定位（改名后文件仍是旧列名）。
            let idx = super::schema_evolution::equality_delete_column_index(
                &batch_schema,
                key_ids[i],
                read_schema,
                &delete_file.file_path,
            )?
            .ok_or_else(|| {
                // 解析后仍找不到 equality 键列：返回 Unsupported。
                Error::unsupported(format!(
                    "equality delete file '{}' missing column '{name}' (field id {})",
                    delete_file.file_path, key_ids[i]
                ))
            })?;
            let column = Arc::clone(batch.column(idx));
            let column = match (read_schema, metadata.arrow_schema()) {
                (Some(read), Ok(arrow)) => {
                    let target = arrow
                        .fields()
                        .iter()
                        .zip(read.fields.iter())
                        .find(|(_, f)| f.id == key_ids[i])
                        .map(|(af, _)| af.data_type().clone());
                    match target {
                        Some(target) => super::schema_evolution::promote_delete_key(
                            &column, &target, name, read,
                        )?,
                        None => column,
                    }
                }
                _ => column,
            };
            key_builders[i].push(column);
        }
        num_rows += batch.num_rows();
    }
    let keys: Result<Vec<ArrayRef>> = key_builders
        .into_iter()
        .map(|cols| {
            if cols.is_empty() {
                return Err(Error::invalid_argument(
                    "equality delete produced no key columns",
                ));
            }
            if cols.len() == 1 {
                return Ok(cols.into_iter().next().expect("len checked"));
            }
            let refs: Vec<&dyn Array> = cols.iter().map(|a| a.as_ref()).collect();
            compute::concat(&refs)
                .map_err(|e| Error::invalid_argument(format!("concat equality delete keys: {e}")))
        })
        .collect();
    index.equality_groups.push(EqualityDeleteGroup {
        sequence_number: delete_file.sequence_number,
        partition: delete_file.partition.clone(),
        column_names,
        keys: keys?,
        num_rows,
    });
    Ok(())
}

fn equality_column_names(
    metadata: &IcebergTableMetadata,
    delete_file: &DataFileEntry,
) -> Result<Vec<String>> {
    let mut names = Vec::with_capacity(delete_file.equality_ids.len());
    for id in &delete_file.equality_ids {
        let field = metadata.field_by_id(*id).ok_or_else(|| {
            Error::unsupported(format!(
                "Iceberg equality delete field id {id} not in table schema"
            ))
        })?;
        names.push(field.name.clone());
    }
    Ok(names)
}

/// Filter a data-file batch: drop rows deleted by position or equality deletes.
///
/// `file_row_offset` is the starting pos of this batch within the data file
/// (Iceberg position deletes use file-absolute row numbers).
pub fn apply_deletes_to_batch(
    batch: &RecordBatch,
    data_file: &DataFileEntry,
    index: &DeleteIndex,
    file_row_offset: i64,
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(batch.clone());
    }
    let mut keep = vec![true; n];

    // Position deletes.
    let norm = normalize_path(&data_file.file_path);
    if let Some(positions) = index.position_by_path.get(&norm) {
        for (i, slot) in keep.iter_mut().enumerate() {
            let pos = file_row_offset + i as i64;
            if positions.contains(&pos) {
                *slot = false;
            }
        }
    }

    // Equality deletes.
    for group in &index.equality_groups {
        if group.num_rows == 0 {
            continue;
        }
        // Reconstruct a temporary delete entry for the applicability helpers.
        let stub = DataFileEntry {
            content: DataFileContent::EqualityDeletes,
            file_path: String::new(),
            file_format: data_file.file_format,
            record_count: group.num_rows as i64,
            file_size_in_bytes: 0,
            sequence_number: group.sequence_number,
            equality_ids: Vec::new(),
            partition: group.partition.clone(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        };
        if !delete_applies(&stub, data_file) || !partitions_match(&stub, data_file) {
            continue;
        }
        mark_equality_hits(batch, group, &mut keep)?;
    }

    filter_batch(batch, &keep)
}

fn mark_equality_hits(
    batch: &RecordBatch,
    group: &EqualityDeleteGroup,
    keep: &mut [bool],
) -> Result<()> {
    // For each delete row, mark matching data rows. Nested loops are fine for
    // M9 fixture sizes; avoid building a hash of arbitrary Arrow values.
    let data_cols: Result<Vec<ArrayRef>> = group
        .column_names
        .iter()
        .map(|name| {
            let idx = batch.schema().index_of(name).map_err(|_| {
                Error::invalid_argument(format!(
                    "data batch missing equality column '{name}' needed for delete merge"
                ))
            })?;
            Ok(Arc::clone(batch.column(idx)))
        })
        .collect();
    let data_cols = data_cols?;

    for del_row in 0..group.num_rows {
        for (data_row, slot) in keep.iter_mut().enumerate() {
            if !*slot {
                continue;
            }
            let mut matched = true;
            for (col_i, data_col) in data_cols.iter().enumerate() {
                let del_col = &group.keys[col_i];
                if !scalar_eq(data_col.as_ref(), data_row, del_col.as_ref(), del_row) {
                    matched = false;
                    break;
                }
            }
            if matched {
                *slot = false;
            }
        }
    }
    Ok(())
}

fn scalar_eq(left: &dyn Array, li: usize, right: &dyn Array, ri: usize) -> bool {
    if left.is_null(li) && right.is_null(ri) {
        return true;
    }
    if left.is_null(li) || right.is_null(ri) {
        return false;
    }
    // Use Arrow's equality kernel on single-row slices when possible.
    let l = compute::take(left, &UInt32Array::from(vec![li as u32]), None).ok();
    let r = compute::take(right, &UInt32Array::from(vec![ri as u32]), None).ok();
    match (l, r) {
        (Some(l), Some(r)) => match compute::kernels::cmp::eq(&l, &r) {
            Ok(b) => b.value(0),
            Err(_) => false,
        },
        _ => false,
    }
}

fn filter_batch(batch: &RecordBatch, keep: &[bool]) -> Result<RecordBatch> {
    if keep.iter().all(|k| *k) {
        return Ok(batch.clone());
    }
    let filter = BooleanArray::from(keep.to_vec());
    let filtered = compute::filter_record_batch(batch, &filter)
        .map_err(|e| Error::invalid_argument(format!("filter deleted rows: {e}")))?;
    Ok(filtered)
}
