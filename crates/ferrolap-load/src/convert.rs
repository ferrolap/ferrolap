//! Cast CSV fields onto the table schema.
//!
//! Values go through Arrow's safe cast. A non-NULL source that becomes NULL is
//! a conversion failure: `strict_mode` filters it, otherwise the NULL is kept
//! when the column allows NULL. `\N` is already NULL and is not a conversion
//! failure. VARCHAR/CHAR overflow and a NULL landing in a NOT NULL column
//! always filter the row.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BinaryBuilder, BooleanArray, RecordBatch, StringBuilder, UInt32Array,
};
use arrow::compute::{CastOptions, cast_with_options, take};
use arrow::datatypes::{Schema, SchemaRef};
use ferrolap_catalog::{ColumnMeta, TableMeta};
use ferrolap_common::{Error, Result};
use ferrolap_types::{LogicalType, VarcharCheck, check_varchar_chars};

use crate::csv::{CsvField, CsvRow};
use crate::error_log::FilteredDetail;
use crate::options::ColumnBinding;

/// One filtered row, already formatted for the response sample.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowError {
    /// 1-based physical row number.
    pub line: u64,
    /// Reason, including a short preview of the row.
    pub reason: String,
}

/// Rows converted from one decoder batch.
#[derive(Debug)]
pub struct ChunkOutcome {
    /// Rows that passed filtering. `None` when nothing was loaded.
    pub batch: Option<RecordBatch>,
    /// Rows kept in [`Self::batch`].
    pub loaded: u64,
    /// Rows rejected from this chunk, including those after the ratio tripped.
    pub filtered: u64,
    /// Rows unselected by `where`.
    pub unselected: u64,
    /// Samples, capped by the caller's remaining budget.
    pub errors: Vec<RowError>,
    /// Every filtered row in this chunk, with the original bytes kept for the
    /// error log. Stops at the row that trips `max_filter_ratio`.
    pub details: Vec<FilteredDetail>,
    /// `max_filter_ratio` tripped while converting this chunk.
    pub ratio_exceeded: bool,
}

/// Convert `rows`, stopping once `max_filter_ratio_ppm` is exceeded.
#[expect(
    clippy::too_many_arguments,
    reason = "the running totals and sample budget are per call, not part of the table binding"
)]
pub fn convert_chunk(
    rows: &mut [CsvRow],
    table: &TableMeta,
    binding: &ColumnBinding,
    strict_mode: bool,
    max_filter_ratio_ppm: u64,
    filtered_so_far: u64,
    loaded_so_far: u64,
    error_budget: usize,
) -> Result<ChunkOutcome> {
    // Structural failures and conversion failures are decided for every row
    // first, then counted in the original row order. Counting a later bad row
    // before an earlier good row is loaded makes the ratio depend on chunking.
    let mut convertible: Vec<&CsvRow> = Vec::new();
    let mut structural = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        structural.push(structural_reason(row, binding));
        if structural.last().unwrap().is_none() {
            convertible.push(row);
        }
    }
    let prepared = if convertible.is_empty() {
        None
    } else {
        Some(prepare_columns(&convertible, table, binding)?)
    };
    let mut verdicts = Vec::with_capacity(rows.len());
    let mut convertible_index = 0usize;
    for (index, (row, structural)) in rows.iter().zip(structural).enumerate() {
        if let Some(reason) = structural {
            verdicts.push(RowVerdict::Filter {
                index,
                stem: reason,
            });
            continue;
        }
        let prepared = prepared.as_ref().expect("convertible rows were prepared");
        if let Some(stem) = reject_reason(convertible_index, row, table, strict_mode, prepared) {
            verdicts.push(RowVerdict::Filter { index, stem });
        } else {
            let prepared_index = u32::try_from(convertible_index)
                .map_err(|_| Error::internal("batch index overflow"))?;
            verdicts.push(RowVerdict::Keep {
                prepared_index,
                index,
            });
        }
        convertible_index += 1;
    }

    let mut errors = Vec::new();
    let mut details = Vec::new();
    let mut filtered = 0u64;
    let mut loaded = 0u64;
    let mut keep = Vec::new();
    let mut exceeded = false;
    for verdict in verdicts {
        match verdict {
            RowVerdict::Filter { index, stem } => {
                let row = &mut rows[index];
                filtered += 1;
                let line = row.line;
                if errors.len() < error_budget {
                    errors.push(RowError {
                        line,
                        reason: format!("{stem}: {}", row.preview),
                    });
                }
                details.push(FilteredDetail {
                    line,
                    reason: stem,
                    raw: std::mem::take(&mut row.raw),
                });
                if ratio_exceeded(
                    filtered_so_far + filtered,
                    loaded_so_far + loaded,
                    max_filter_ratio_ppm,
                ) {
                    exceeded = true;
                    break;
                }
            }
            RowVerdict::Keep {
                prepared_index,
                index,
            } => {
                loaded += 1;
                // Classification is done for this row, so the original bytes
                // can go. Rows still waiting in the batch hold both `raw` and
                // the parsed fields; the batch budget counts both.
                rows[index].raw = Vec::new();
                keep.push(prepared_index);
            }
        }
    }
    let batch = if keep.is_empty() {
        None
    } else {
        let prepared = prepared.expect("kept rows have prepared columns");
        Some(project_batch(table, &prepared, &keep)?)
    };
    for row in rows.iter_mut() {
        row.raw.clear();
    }
    Ok(ChunkOutcome {
        batch,
        loaded,
        filtered,
        unselected: 0,
        errors,
        details,
        ratio_exceeded: exceeded,
    })
}

enum RowVerdict {
    Keep { prepared_index: u32, index: usize },
    Filter { index: usize, stem: String },
}

fn structural_reason(row: &CsvRow, binding: &ColumnBinding) -> Option<String> {
    structural_reason_for_expected(row, binding.expected_fields)
}

pub(crate) fn structural_reason_for_expected(
    row: &CsvRow,
    expected_fields: usize,
) -> Option<String> {
    if let Some(reason) = row.malformed {
        return Some(format!("malformed row ({reason})"));
    }
    if row.fields.len() != expected_fields {
        return Some(format!(
            "column count mismatch ({} != {})",
            row.fields.len(),
            expected_fields
        ));
    }
    None
}

/// `filtered * 1_000_000 > ppm * (filtered + loaded)`, with an empty denominator allowed.
pub fn ratio_exceeded(filtered: u64, loaded: u64, ppm: u64) -> bool {
    let denom = u128::from(filtered) + u128::from(loaded);
    if denom == 0 {
        return false;
    }
    u128::from(filtered) * 1_000_000 > u128::from(ppm) * denom
}

pub(crate) struct PreparedColumn {
    pub(crate) values: ArrayRef,
    /// Source was `\N` or the column was not mapped.
    pub(crate) source_null: BooleanArray,
    /// Non-NULL source that did not convert, before `strict_mode`.
    pub(crate) conversion_failed: Vec<bool>,
    /// UTF-8 character length exceeded the declared CHAR/VARCHAR limit.
    pub(crate) too_long: Vec<Option<(usize, usize)>>,
    /// Source was a JSON object or array. A failed cast into a non-JSON column
    /// filters the row even when `strict_mode` is false.
    pub(crate) structured: Vec<bool>,
    /// Object or array rejected before it can be written, including a JSON
    /// column nested deeper than [`crate::json::JSON_COLUMN_MAX_DEPTH`].
    /// The row is filtered and the value is not stored as NULL.
    pub(crate) structured_reject: Vec<Option<&'static str>>,
}

fn prepare_columns(
    rows: &[&CsvRow],
    table: &TableMeta,
    binding: &ColumnBinding,
) -> Result<Vec<PreparedColumn>> {
    let mut prepared = Vec::with_capacity(table.columns.len());
    for (column_index, column) in table.columns.iter().enumerate() {
        prepared.push(prepare_column(rows, column, binding.sources[column_index])?);
    }
    Ok(prepared)
}

pub(crate) fn prepare_column(
    rows: &[&CsvRow],
    column: &ColumnMeta,
    source: Option<usize>,
) -> Result<PreparedColumn> {
    let len = rows.len();
    let mut source_null = vec![false; len];
    let mut conversion_failed = vec![false; len];
    let mut too_long = vec![None; len];
    let mut structured = vec![false; len];
    let mut structured_reject = vec![None; len];
    let data_type = column.logical_type.to_arrow();

    if matches!(column.logical_type, LogicalType::Varbinary) {
        let mut builder = BinaryBuilder::with_capacity(len, len.saturating_mul(8));
        for (index, row) in rows.iter().enumerate() {
            match field_at(row, source) {
                None | Some(CsvField::Null) => {
                    source_null[index] = true;
                    builder.append_null();
                }
                Some(CsvField::Bytes(bytes)) => builder.append_value(bytes),
                Some(CsvField::Structured(bytes)) => {
                    structured[index] = true;
                    builder.append_value(bytes);
                }
            }
        }
        return Ok(PreparedColumn {
            values: Arc::new(builder.finish()),
            source_null: BooleanArray::from(source_null),
            conversion_failed,
            too_long,
            structured,
            structured_reject,
        });
    }

    let mut builder = StringBuilder::with_capacity(len, len.saturating_mul(8));
    for (index, row) in rows.iter().enumerate() {
        let field = field_at(row, source);
        if matches!(field, Some(CsvField::Structured(_))) {
            structured[index] = true;
        }
        match field {
            None | Some(CsvField::Null) => {
                source_null[index] = true;
                builder.append_null();
            }
            Some(CsvField::Bytes(bytes) | CsvField::Structured(bytes)) => {
                match std::str::from_utf8(bytes) {
                    Err(_) => {
                        conversion_failed[index] = true;
                        builder.append_null();
                    }
                    Ok(text) => {
                        if structured[index] && matches!(column.logical_type, LogicalType::Json) {
                            // Depth is checked before `serde_json::Value`, which
                            // recurses and rejects layer 128.
                            let depth = crate::json::json_container_depth(text);
                            if depth > crate::json::JSON_COLUMN_MAX_DEPTH {
                                structured_reject[index] =
                                    Some("json value is nested deeper than 127");
                                builder.append_null();
                            } else if serde_json::from_str::<serde_json::Value>(text).is_err() {
                                structured_reject[index] =
                                    Some("json object or array does not convert");
                                builder.append_null();
                            } else {
                                builder.append_value(text);
                            }
                            continue;
                        }
                        if let Some(limit) = char_limit(&column.logical_type)
                            && let VarcharCheck::TooManyChars { chars, limit } =
                                check_varchar_chars(text, limit)
                        {
                            too_long[index] = Some((chars, limit));
                        }
                        if matches!(column.logical_type, LogicalType::Json)
                            && serde_json::from_str::<serde_json::Value>(text).is_err()
                        {
                            conversion_failed[index] = true;
                            builder.append_null();
                        } else if matches!(column.logical_type, LogicalType::Boolean) {
                            builder.append_value(text.to_ascii_lowercase());
                        } else {
                            builder.append_value(text);
                        }
                    }
                }
            }
        }
    }
    let source = Arc::new(builder.finish());
    let values = match cast_with_options(
        source.as_ref(),
        &data_type,
        &CastOptions {
            safe: true,
            ..CastOptions::default()
        },
    ) {
        Ok(values) => values,
        Err(_) => arrow::array::new_null_array(&data_type, len),
    };
    for index in 0..len {
        if !source_null[index] && !conversion_failed[index] && values.is_null(index) {
            // A too-long string still casts; length is reported separately.
            if too_long[index].is_none() {
                conversion_failed[index] = true;
            }
        }
    }
    // Safe cast of an invalid value yields NULL. A length failure keeps the
    // original text only for the error sample; the row is not written.
    if values.data_type() != &data_type {
        return Err(Error::internal(format!(
            "cast for column '{}' produced {}",
            column.name,
            values.data_type()
        )));
    }
    Ok(PreparedColumn {
        values,
        source_null: BooleanArray::from(source_null),
        conversion_failed,
        too_long,
        structured,
        structured_reject,
    })
}

fn field_at(row: &CsvRow, source: Option<usize>) -> Option<&CsvField> {
    source.and_then(|index| row.fields.get(index))
}

pub(crate) fn char_limit(logical: &LogicalType) -> Option<usize> {
    match logical {
        LogicalType::Char { chars } | LogicalType::Varchar { chars } => Some(*chars as usize),
        _ => None,
    }
}

pub(crate) fn reject_reason(
    index: usize,
    _row: &CsvRow,
    table: &TableMeta,
    strict_mode: bool,
    prepared: &[PreparedColumn],
) -> Option<String> {
    for (column, prepared) in table.columns.iter().zip(prepared) {
        if let Some((chars, limit)) = prepared.too_long[index] {
            return Some(format!(
                "value for '{}' has {chars} characters, limit is {limit}",
                column.name
            ));
        }
    }
    for (column, prepared) in table.columns.iter().zip(prepared) {
        if let Some(reason) = prepared.structured_reject[index] {
            return Some(format!("{reason} into column '{}'", column.name));
        }
    }
    for (column, prepared) in table.columns.iter().zip(prepared) {
        if prepared.structured[index]
            && prepared.conversion_failed[index]
            && !matches!(column.logical_type, LogicalType::Json)
        {
            return Some(format!(
                "json object or array does not convert into column '{}'",
                column.name
            ));
        }
    }
    for (column, prepared) in table.columns.iter().zip(prepared) {
        if prepared.conversion_failed[index] && (strict_mode || !column.nullable) {
            return Some(format!("conversion failed for column '{}'", column.name));
        }
    }
    for (column, prepared) in table.columns.iter().zip(prepared) {
        let is_null = prepared.source_null.value(index)
            || prepared.conversion_failed[index]
            || prepared.values.is_null(index);
        if is_null && !column.nullable {
            return Some(format!("NULL into NOT NULL column '{}'", column.name));
        }
    }
    None
}

pub(crate) fn project_batch(
    table: &TableMeta,
    prepared: &[PreparedColumn],
    keep: &[u32],
) -> Result<RecordBatch> {
    let indices = UInt32Array::from(keep.to_vec());
    let mut columns = Vec::with_capacity(prepared.len());
    for prepared in prepared {
        let taken = take(prepared.values.as_ref(), &indices, None)
            .map_err(|error| Error::internal(format!("take converted column: {error}")))?;
        columns.push(taken);
    }
    RecordBatch::try_new(write_schema(table), columns)
        .map_err(|error| Error::internal(format!("build load batch: {error}")))
}

/// Arrow schema the table writer accepts: names, types, and nullability only.
pub fn write_schema(table: &TableMeta) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|column| {
                arrow::datatypes::Field::new(
                    column.name.clone(),
                    column.logical_type.to_arrow(),
                    column.nullable,
                )
            })
            .collect::<Vec<_>>(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, Int64Array, StringArray};
    use ferrolap_catalog::ColumnMeta;
    use ferrolap_common::{ColumnId, DbId, TableId};

    fn column(id: u64, name: &str, logical: LogicalType, nullable: bool) -> ColumnMeta {
        ColumnMeta {
            id: ColumnId(id),
            name: name.to_owned(),
            logical_type: logical,
            nullable,
            comment: None,
        }
    }

    fn table(columns: Vec<ColumnMeta>) -> TableMeta {
        TableMeta::duplicate_column(TableId(1), DbId(1), "t", columns)
    }

    fn row(line: u64, fields: Vec<CsvField>) -> CsvRow {
        CsvRow {
            line,
            fields,
            preview: String::new(),
            malformed: None,
            raw: Vec::new(),
        }
    }

    fn binding(n: usize) -> ColumnBinding {
        ColumnBinding {
            sources: (0..n).map(Some).collect(),
            expected_fields: n,
        }
    }

    #[test]
    fn strict_mode_false_writes_null_and_true_filters() {
        let table = table(vec![column(1, "v", LogicalType::Int, true)]);
        let mut rows = vec![row(1, vec![CsvField::Bytes(b"abc".to_vec())])];
        let loose = convert_chunk(&mut rows, &table, &binding(1), false, 0, 0, 0, 10).unwrap();
        assert!(!loose.ratio_exceeded);
        assert_eq!(loose.loaded, 1);
        assert_eq!(loose.filtered, 0);
        let batch = loose.batch.unwrap();
        assert!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .is_null(0)
        );
        let strict =
            convert_chunk(&mut rows, &table, &binding(1), true, 1_000_000, 0, 0, 10).unwrap();
        assert_eq!(strict.loaded, 0);
        assert_eq!(strict.filtered, 1);
        assert!(strict.errors[0].reason.contains("conversion failed"));
    }

    #[test]
    fn null_literal_empty_string_overflow_and_not_null() {
        let schema = table(vec![
            column(1, "id", LogicalType::BigInt, false),
            column(2, "name", LogicalType::Varchar { chars: 1 }, true),
        ]);
        let mut rows = vec![
            row(1, vec![CsvField::Null, CsvField::Bytes(b"".to_vec())]),
            row(
                2,
                vec![
                    CsvField::Bytes(b"2000".to_vec()),
                    CsvField::Bytes("é".as_bytes().to_vec()),
                ],
            ),
            row(
                3,
                vec![
                    CsvField::Bytes(b"3".to_vec()),
                    CsvField::Bytes("éé".as_bytes().to_vec()),
                ],
            ),
            row(4, vec![CsvField::Bytes(b"4".to_vec())]),
        ];
        // id is tiny? 2000 fits bigint. The overflow case uses a separate tinyint below.
        let outcome =
            convert_chunk(&mut rows, &schema, &binding(2), false, 1_000_000, 0, 0, 10).unwrap();
        assert_eq!(outcome.filtered, 3, "{:?}", outcome.errors);
        assert_eq!(outcome.loaded, 1);
        let batch = outcome.batch.unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 2000);
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "é");

        let tiny = table(vec![column(1, "v", LogicalType::TinyInt, true)]);
        let mut overflow_rows = vec![row(1, vec![CsvField::Bytes(b"2000".to_vec())])];
        let overflow = convert_chunk(
            &mut overflow_rows,
            &tiny,
            &binding(1),
            true,
            1_000_000,
            0,
            0,
            10,
        )
        .unwrap();
        assert_eq!(overflow.filtered, 1);
        assert!(overflow.errors[0].reason.contains("conversion failed"));
    }

    #[test]
    fn ratio_counts_an_earlier_good_row_before_a_later_bad_row() {
        let table = table(vec![column(1, "id", LogicalType::BigInt, true)]);
        let mut rows = vec![
            row(1, vec![CsvField::Bytes(b"1".to_vec())]),
            row(
                2,
                vec![
                    CsvField::Bytes(b"2".to_vec()),
                    CsvField::Bytes(b"3".to_vec()),
                ],
            ),
        ];
        let outcome =
            convert_chunk(&mut rows, &table, &binding(1), false, 500_000, 0, 0, 10).unwrap();
        assert!(!outcome.ratio_exceeded, "{:?}", outcome.errors);
        assert_eq!(outcome.loaded, 1);
        assert_eq!(outcome.filtered, 1);
        assert_eq!(outcome.errors.len(), 1);
        assert!(outcome.errors[0].reason.contains("column count"));
    }

    #[test]
    fn ratio_uses_integer_ppm() {
        assert!(!ratio_exceeded(1, 1, 500_000));
        assert!(ratio_exceeded(1, 1, 499_999));
        assert!(!ratio_exceeded(0, 0, 0));
        assert!(ratio_exceeded(1, 0, 0));
    }

    #[test]
    fn missing_mapped_column_is_null_and_filters_not_null() {
        let table = table(vec![
            column(1, "id", LogicalType::BigInt, false),
            column(2, "name", LogicalType::Varchar { chars: 8 }, true),
        ]);
        let binding = ColumnBinding {
            sources: vec![Some(0), None],
            expected_fields: 1,
        };
        let mut rows = vec![row(1, vec![CsvField::Bytes(b"7".to_vec())])];
        let outcome = convert_chunk(&mut rows, &table, &binding, false, 0, 0, 0, 10).unwrap();
        assert_eq!(outcome.loaded, 1);
        let names = outcome.batch.unwrap().column(1).clone();
        assert!(names.is_null(0));

        let binding = ColumnBinding {
            sources: vec![None, Some(0)],
            expected_fields: 1,
        };
        let mut rows = vec![row(1, vec![CsvField::Bytes(b"a".to_vec())])];
        let outcome =
            convert_chunk(&mut rows, &table, &binding, false, 1_000_000, 0, 0, 10).unwrap();
        assert_eq!(outcome.loaded, 0);
        assert!(outcome.errors[0].reason.contains("NOT NULL"));
    }
}
