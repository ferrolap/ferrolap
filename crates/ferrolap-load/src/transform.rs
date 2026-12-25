//! Stream Load `columns` expression evaluation and `where` filtering.
//!
//! Only constructed when `columns` contains an `=` assignment or `where` is
//! present. Pure column mappings bypass this module completely and never
//! instantiate a DataFusion `SessionContext`.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, StringArray, StringBuilder,
};
use arrow::compute::{CastOptions, cast_with_options, concat};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::DFSchema;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Expr as LogicalExpr;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{
    self, Expr as SqlExpr, FunctionArguments, Ident, VisitMut, VisitorMut,
};
use datafusion::sql::sqlparser::dialect::MySqlDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion::sql::sqlparser::tokenizer::Token;
use ferrolap_catalog::{ColumnMeta, TableMeta};
use ferrolap_common::{Error, Result};
use ferrolap_types::{LogicalType, VarcharCheck, check_varchar_chars};

use crate::column_name_key;
use crate::convert::{
    ChunkOutcome, PreparedColumn, RowError, char_limit, prepare_column, project_batch,
    ratio_exceeded, reject_reason, structural_reason_for_expected,
};
use crate::csv::{CsvField, CsvRow};
use crate::error_log::FilteredDetail;

/// One parsed item from the `columns` header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ColumnItem {
    /// Plain positional / key binding (e.g. `id` or `raw_a`).
    Plain(String),
    /// Derived expression assignment (e.g. `total = CAST(raw_b AS BIGINT) * 2`).
    Assign { target: String, expr_sql: String },
}

/// One raw input field bound from CSV by position or from JSON by key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RawInputColumn {
    /// Original name as written in `columns` (or table column name).
    pub(crate) raw_name: String,
    /// Case-folded name for JSON key lookup.
    pub(crate) folded_name: String,
    /// Unique schema field name inside the intermediate DataFusion `RecordBatch`.
    schema_name: String,
    /// Target table column index if this raw input directly supplies a table
    /// column without being overwritten by any assignment.
    direct_target: Option<usize>,
}

/// One compiled `target_col = <sql_expr>` assignment.
#[derive(Clone, Debug)]
struct CompiledAssignment {
    /// Original LHS name for error messages.
    raw_name: String,
    /// Target table column index, or `None` for a temporary derived column.
    target_column: Option<usize>,
    /// Compiled DataFusion physical expression.
    expr: Arc<dyn PhysicalExpr>,
    /// Output Arrow type of `expr`.
    output_type: DataType,
    /// Existing column index replaced in the intermediate batch, or `None` to append.
    replace_index: Option<usize>,
    /// Name of the field in the intermediate schema.
    schema_name: String,
}

/// Final source of each target table column after all assignments run.
#[derive(Clone, Copy, Debug)]
enum TargetSource {
    /// Not mapped by any raw binding or assignment; produces NULL.
    Unmapped,
    /// Directly supplied by raw input `input_idx` (not overwritten).
    DirectRaw { input_idx: usize },
    /// Produced by an assignment at `batch_col_idx` in the post-assignment batch.
    Evaluated { batch_col_idx: usize },
}

/// Compiled Stream Load expression and `where` filter plan.
#[derive(Clone, Debug)]
pub struct LoadTransform {
    /// Raw input columns in positional order (CSV) / key order (JSON).
    inputs: Vec<RawInputColumn>,
    /// Compiled assignments evaluated sequentially.
    assignments: Vec<CompiledAssignment>,
    /// Compiled `where` predicate, if configured.
    where_expr: Option<Arc<dyn PhysicalExpr>>,
    /// Source of each target table column in `table.columns` order.
    target_sources: Vec<TargetSource>,
    /// Folded JSON key names in slot order for `JsonParser`.
    json_keys: Vec<String>,
}

impl LoadTransform {
    /// Number of raw CSV fields each data row must have.
    pub fn expected_fields(&self) -> usize {
        self.inputs.len()
    }

    /// Folded JSON key names corresponding to slots `0..expected_fields()`.
    pub(crate) fn json_input_keys(&self) -> &[String] {
        &self.json_keys
    }

    /// Compile `columns` items and optional `where` SQL against `table`.
    ///
    /// Performs syntax parsing, static whitelist validation (rejecting
    /// subqueries, aggregate/window functions, compound identifiers, and
    /// unknown column references), and DataFusion physical expression planning
    /// before any transaction label is reserved.
    pub(crate) fn prepare(
        items: Option<&[ColumnItem]>,
        where_sql: Option<&str>,
        table: &TableMeta,
    ) -> Result<Self> {
        // Map folded table column name -> column index.
        let mut table_col_by_key: HashMap<String, usize> =
            HashMap::with_capacity(table.columns.len());
        for (index, column) in table.columns.iter().enumerate() {
            table_col_by_key.insert(column_name_key(&column.name), index);
        }

        // Collect plain bindings and assignments.
        let mut raw_plains: Vec<String> = Vec::new();
        let mut raw_assigns: Vec<(String, String)> = Vec::new();
        match items {
            Some(items) => {
                for item in items {
                    match item {
                        ColumnItem::Plain(name) => raw_plains.push(name.clone()),
                        ColumnItem::Assign { target, expr_sql } => {
                            raw_assigns.push((target.clone(), expr_sql.clone()));
                        }
                    }
                }
            }
            None => {
                // Only `where` was provided: default raw inputs are all table columns in order.
                for column in &table.columns {
                    raw_plains.push(column.name.clone());
                }
            }
        }

        // Track which folded names will be overwritten by an assignment.
        let mut assigned_keys: HashSet<String> = HashSet::with_capacity(raw_assigns.len());
        for (target, _) in &raw_assigns {
            assigned_keys.insert(column_name_key(target));
        }

        // Build raw input columns and initial intermediate schema.
        let mut inputs = Vec::with_capacity(raw_plains.len());
        let mut fields: Vec<Field> = Vec::with_capacity(raw_plains.len() + raw_assigns.len());
        let mut visible: HashMap<String, usize> = HashMap::new();
        let mut ambiguous_underscore = false;
        let mut underscore_count = 0usize;

        for raw_name in raw_plains {
            let folded = column_name_key(&raw_name);
            let schema_name = if folded == "_" {
                underscore_count += 1;
                if underscore_count > 1 {
                    ambiguous_underscore = true;
                    format!("__ferrolap_skip_{underscore_count}")
                } else {
                    "_".to_owned()
                }
            } else {
                if visible.contains_key(&folded) {
                    return Err(Error::invalid_argument(format!(
                        "stream load column '{raw_name}' is listed more than once"
                    )));
                }
                folded.clone()
            };

            let direct_target = if !assigned_keys.contains(&folded) {
                table_col_by_key.get(&folded).copied()
            } else {
                None
            };

            let arrow_type = match direct_target {
                Some(col_idx) => table.columns[col_idx].logical_type.to_arrow(),
                None => DataType::Utf8,
            };

            let col_pos = fields.len();
            fields.push(Field::new(&schema_name, arrow_type, true));
            if folded != "_" || underscore_count == 1 {
                visible.insert(folded.clone(), col_pos);
            }
            inputs.push(RawInputColumn {
                raw_name,
                folded_name: folded,
                schema_name,
                direct_target,
            });
        }

        let ctx = SessionContext::new();
        let mut assignments = Vec::with_capacity(raw_assigns.len());

        for (target_raw, expr_sql) in raw_assigns {
            let target_folded = column_name_key(&target_raw);
            let target_column = table_col_by_key.get(&target_folded).copied();

            let normalized_sql =
                parse_and_validate_sql_expr(&expr_sql, &visible, ambiguous_underscore, &ctx)?;

            let arrow_schema = Arc::new(Schema::new(fields.clone()));
            let df_schema = DFSchema::try_from(Arc::clone(&arrow_schema))
                .map_err(|err| Error::invalid_argument(format!("invalid load schema: {err}")))?;

            let phys_expr = compile_physical_expr(
                &ctx,
                &normalized_sql,
                &df_schema,
                &format!("column '{target_raw}'"),
            )?;
            let output_type = phys_expr.data_type(&arrow_schema).map_err(|err| {
                Error::invalid_argument(format!(
                    "failed to determine type for column '{target_raw}': {err}"
                ))
            })?;

            let replace_index = visible.get(&target_folded).copied();
            let schema_name = target_folded.clone();
            if let Some(idx) = replace_index {
                fields[idx] = Field::new(&schema_name, output_type.clone(), true);
            } else {
                let idx = fields.len();
                fields.push(Field::new(&schema_name, output_type.clone(), true));
                visible.insert(target_folded, idx);
            }

            assignments.push(CompiledAssignment {
                raw_name: target_raw,
                target_column,
                expr: phys_expr,
                output_type,
                replace_index,
                schema_name,
            });
        }

        // Compile optional `where` predicate against the post-assignment schema.
        let where_expr = if let Some(where_raw) = where_sql {
            let trimmed = where_raw.trim();
            if trimmed.is_empty() {
                return Err(Error::parse(
                    "stream load where expression must not be empty",
                ));
            }
            let normalized_sql =
                parse_and_validate_sql_expr(trimmed, &visible, ambiguous_underscore, &ctx)?;

            let arrow_schema = Arc::new(Schema::new(fields.clone()));
            let df_schema = DFSchema::try_from(Arc::clone(&arrow_schema))
                .map_err(|err| Error::invalid_argument(format!("invalid load schema: {err}")))?;

            let phys_expr =
                compile_physical_expr(&ctx, &normalized_sql, &df_schema, "where expression")?;
            let where_type = phys_expr.data_type(&arrow_schema).map_err(|err| {
                Error::invalid_argument(format!(
                    "failed to determine type for where expression: {err}"
                ))
            })?;
            if !matches!(where_type, DataType::Boolean | DataType::Null) {
                return Err(Error::invalid_argument(format!(
                    "stream load where expression must evaluate to Boolean, got {where_type}"
                )));
            }
            Some(phys_expr)
        } else {
            None
        };

        // Determine final source for each target table column.
        let mut target_sources = vec![TargetSource::Unmapped; table.columns.len()];
        for (input_idx, input) in inputs.iter().enumerate() {
            if let Some(col_idx) = input.direct_target {
                target_sources[col_idx] = TargetSource::DirectRaw { input_idx };
            }
        }
        for assignment in &assignments {
            if let Some(col_idx) = assignment.target_column {
                let batch_col_idx = *visible
                    .get(&assignment.schema_name)
                    .expect("assigned column is in visible map");
                target_sources[col_idx] = TargetSource::Evaluated { batch_col_idx };
            }
        }

        let json_keys = inputs.iter().map(|c| c.folded_name.clone()).collect();

        Ok(Self {
            inputs,
            assignments,
            where_expr,
            target_sources,
            json_keys,
        })
    }

    /// Transform, filter with `where`, and convert one decoded batch into the
    /// target table schema.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors convert_chunk with running totals and sample budget"
    )]
    pub(crate) fn convert_chunk(
        &self,
        rows: &mut [CsvRow],
        table: &TableMeta,
        strict_mode: bool,
        max_filter_ratio_ppm: u64,
        filtered_so_far: u64,
        loaded_so_far: u64,
        error_budget: usize,
    ) -> Result<ChunkOutcome> {
        let mut convertible: Vec<&CsvRow> = Vec::new();
        let mut structural = Vec::with_capacity(rows.len());
        for row in rows.iter() {
            let reason = structural_reason_for_expected(row, self.inputs.len());
            if reason.is_none() {
                convertible.push(row);
            }
            structural.push(reason);
        }

        let eval = if convertible.is_empty() {
            None
        } else {
            Some(self.evaluate_convertible(&convertible, table, strict_mode)?)
        };

        let mut verdicts = Vec::with_capacity(rows.len());
        let mut convertible_index = 0usize;
        for (index, structural_reason) in structural.into_iter().enumerate() {
            if let Some(reason) = structural_reason {
                verdicts.push(TransformVerdict::Filter {
                    index,
                    stem: reason,
                });
                continue;
            }
            let eval = eval.as_ref().expect("convertible rows were evaluated");
            if let Some(reason) = &eval.row_expr_errors[convertible_index] {
                verdicts.push(TransformVerdict::Filter {
                    index,
                    stem: reason.clone(),
                });
            } else if !eval.selected[convertible_index] {
                // Direct mappings are converted before `where` runs, so a bad
                // value is already NULL while the predicate is evaluated. If
                // that conversion failure would be filtered by `convert.rs`,
                // count the row as filtered instead of unselected.
                if let Some(stem) = self.direct_conversion_reject(
                    convertible_index,
                    table,
                    strict_mode,
                    &eval.prepared_targets,
                ) {
                    verdicts.push(TransformVerdict::Filter { index, stem });
                } else {
                    verdicts.push(TransformVerdict::Unselected { index });
                }
            } else if let Some(stem) = reject_reason(
                convertible_index,
                &rows[index],
                table,
                strict_mode,
                &eval.prepared_targets,
            ) {
                verdicts.push(TransformVerdict::Filter { index, stem });
            } else {
                let prepared_index = u32::try_from(convertible_index)
                    .map_err(|_| Error::internal("batch index overflow"))?;
                verdicts.push(TransformVerdict::Keep {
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
        let mut unselected = 0u64;
        let mut keep = Vec::new();
        let mut exceeded = false;

        for verdict in verdicts {
            match verdict {
                TransformVerdict::Filter { index, stem } => {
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
                TransformVerdict::Unselected { index } => {
                    unselected += 1;
                    rows[index].raw = Vec::new();
                }
                TransformVerdict::Keep {
                    prepared_index,
                    index,
                } => {
                    loaded += 1;
                    rows[index].raw = Vec::new();
                    keep.push(prepared_index);
                }
            }
        }

        let batch = if keep.is_empty() {
            None
        } else {
            let eval = eval.expect("kept rows were evaluated");
            Some(project_batch(table, &eval.prepared_targets, &keep)?)
        };
        for row in rows.iter_mut() {
            row.raw.clear();
        }

        Ok(ChunkOutcome {
            batch,
            loaded,
            filtered,
            unselected,
            errors,
            details,
            ratio_exceeded: exceeded,
        })
    }

    /// Conversion failures on directly mapped target columns that `convert.rs`
    /// would reject. Checked before a row that `where` did not select is
    /// counted as unselected. A source NULL, a length failure, and a nullable
    /// conversion failure under `strict_mode = false` are not included.
    fn direct_conversion_reject(
        &self,
        index: usize,
        table: &TableMeta,
        strict_mode: bool,
        prepared: &[PreparedColumn],
    ) -> Option<String> {
        for (col_idx, (column, prepared)) in table.columns.iter().zip(prepared).enumerate() {
            if !matches!(self.target_sources[col_idx], TargetSource::DirectRaw { .. }) {
                continue;
            }
            if let Some(reason) = prepared.structured_reject[index] {
                return Some(format!("{reason} into column '{}'", column.name));
            }
            if prepared.structured[index]
                && prepared.conversion_failed[index]
                && !matches!(column.logical_type, LogicalType::Json)
            {
                return Some(format!(
                    "json object or array does not convert into column '{}'",
                    column.name
                ));
            }
            if prepared.conversion_failed[index] && (strict_mode || !column.nullable) {
                return Some(format!("conversion failed for column '{}'", column.name));
            }
        }
        None
    }

    fn evaluate_convertible(
        &self,
        rows: &[&CsvRow],
        table: &TableMeta,
        strict_mode: bool,
    ) -> Result<EvaluatedChunk> {
        let len = rows.len();
        let mut fields: Vec<Field> = Vec::with_capacity(self.inputs.len() + self.assignments.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(self.inputs.len() + self.assignments.len());
        let mut direct_prepared: Vec<Option<PreparedColumn>> =
            Vec::with_capacity(self.inputs.len());
        let mut row_expr_errors: Vec<Option<String>> = vec![None; len];

        // Step 1: Build initial intermediate RecordBatch from raw input fields.
        for (input_idx, input) in self.inputs.iter().enumerate() {
            if let Some(col_idx) = input.direct_target {
                let prepared = prepare_column(rows, &table.columns[col_idx], Some(input_idx))?;
                fields.push(Field::new(
                    &input.schema_name,
                    prepared.values.data_type().clone(),
                    true,
                ));
                columns.push(Arc::clone(&prepared.values));
                direct_prepared.push(Some(prepared));
            } else {
                let (array, utf8_errors) = build_raw_utf8_column(rows, input_idx);
                if strict_mode {
                    for (row_idx, had_err) in utf8_errors.into_iter().enumerate() {
                        if had_err && row_expr_errors[row_idx].is_none() {
                            row_expr_errors[row_idx] =
                                Some(format!("invalid UTF-8 in column '{}'", input.raw_name));
                        }
                    }
                }
                fields.push(Field::new(&input.schema_name, DataType::Utf8, true));
                columns.push(array);
                direct_prepared.push(None);
            }
        }

        let mut batch = make_record_batch(&fields, &columns, len)?;

        // Track per-assignment runtime errors so we know if a target column had an expr error.
        let mut col_expr_failed: HashMap<usize, Vec<Option<String>>> = HashMap::new();

        // Step 2: Evaluate each `columns` assignment sequentially.
        for assignment in &self.assignments {
            let (array, errs) = evaluate_expr_with_fallback(
                assignment.expr.as_ref(),
                &batch,
                &assignment.output_type,
            )?;

            let target_is_not_null = assignment
                .target_column
                .is_some_and(|col_idx| !table.columns[col_idx].nullable);

            let has_any_err = errs.iter().any(Option::is_some);
            if has_any_err {
                for (row_idx, maybe_err) in errs.iter().enumerate() {
                    if let Some(err_msg) = maybe_err
                        && (strict_mode || target_is_not_null)
                        && row_expr_errors[row_idx].is_none()
                    {
                        row_expr_errors[row_idx] = Some(format!(
                            "expression failed for column '{}': {err_msg}",
                            assignment.raw_name
                        ));
                    }
                }
            }

            let final_idx = if let Some(idx) = assignment.replace_index {
                fields[idx] = Field::new(&assignment.schema_name, array.data_type().clone(), true);
                columns[idx] = array;
                idx
            } else {
                let idx = fields.len();
                fields.push(Field::new(
                    &assignment.schema_name,
                    array.data_type().clone(),
                    true,
                ));
                columns.push(array);
                idx
            };

            if has_any_err {
                col_expr_failed.insert(final_idx, errs);
            } else {
                col_expr_failed.remove(&final_idx);
            }

            batch = make_record_batch(&fields, &columns, len)?;
        }

        // Step 3: Evaluate optional `where` predicate.
        let mut selected = vec![true; len];
        if let Some(where_expr) = &self.where_expr {
            let (array, errs) =
                evaluate_expr_with_fallback(where_expr.as_ref(), &batch, &DataType::Boolean)?;
            for (row_idx, maybe_err) in errs.into_iter().enumerate() {
                if let Some(err_msg) = maybe_err {
                    if row_expr_errors[row_idx].is_none() {
                        row_expr_errors[row_idx] =
                            Some(format!("where expression failed: {err_msg}"));
                    }
                    selected[row_idx] = false;
                }
            }
            if let Some(bool_arr) = array.as_any().downcast_ref::<BooleanArray>() {
                for (row_idx, slot) in selected.iter_mut().enumerate() {
                    if !bool_arr.is_valid(row_idx) || !bool_arr.value(row_idx) {
                        *slot = false;
                    }
                }
            } else if array.data_type() == &DataType::Null {
                selected.fill(false);
            } else {
                return Err(Error::internal(format!(
                    "where expression produced unexpected type {}",
                    array.data_type()
                )));
            }
        }

        // Step 4: Prepare target table columns in table.columns order.
        let mut prepared_targets = Vec::with_capacity(table.columns.len());
        for (col_idx, column) in table.columns.iter().enumerate() {
            match self.target_sources[col_idx] {
                TargetSource::Unmapped => {
                    prepared_targets.push(prepare_column(rows, column, None)?);
                }
                TargetSource::DirectRaw { input_idx } => {
                    let prepared = direct_prepared[input_idx]
                        .take()
                        .expect("direct_prepared populated for DirectRaw");
                    prepared_targets.push(prepared);
                }
                TargetSource::Evaluated { batch_col_idx } => {
                    let src_array = &columns[batch_col_idx];
                    let failed = col_expr_failed.get(&batch_col_idx).map(Vec::as_slice);
                    prepared_targets.push(prepare_evaluated_column(src_array, column, failed)?);
                }
            }
        }

        Ok(EvaluatedChunk {
            prepared_targets,
            selected,
            row_expr_errors,
        })
    }
}

struct EvaluatedChunk {
    prepared_targets: Vec<PreparedColumn>,
    selected: Vec<bool>,
    row_expr_errors: Vec<Option<String>>,
}

enum TransformVerdict {
    Keep { prepared_index: u32, index: usize },
    Unselected { index: usize },
    Filter { index: usize, stem: String },
}

fn make_record_batch(
    fields: &[Field],
    columns: &[ArrayRef],
    row_count: usize,
) -> Result<RecordBatch> {
    let schema: SchemaRef = Arc::new(Schema::new(fields.to_vec()));
    if columns.is_empty() {
        RecordBatch::try_new_with_options(
            schema,
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(row_count)),
        )
        .map_err(|err| Error::internal(format!("failed to build empty load batch: {err}")))
    } else {
        RecordBatch::try_new(schema, columns.to_vec())
            .map_err(|err| Error::internal(format!("failed to build load batch: {err}")))
    }
}

fn build_raw_utf8_column(rows: &[&CsvRow], input_idx: usize) -> (ArrayRef, Vec<bool>) {
    let len = rows.len();
    let mut builder = StringBuilder::with_capacity(len, len.saturating_mul(8));
    let mut utf8_errors = vec![false; len];
    for (row_idx, row) in rows.iter().enumerate() {
        match row.fields.get(input_idx) {
            None | Some(CsvField::Null) => builder.append_null(),
            Some(CsvField::Bytes(bytes) | CsvField::Structured(bytes)) => {
                match std::str::from_utf8(bytes) {
                    Ok(text) => builder.append_value(text),
                    Err(_) => {
                        utf8_errors[row_idx] = true;
                        builder.append_null();
                    }
                }
            }
        }
    }
    (Arc::new(builder.finish()), utf8_errors)
}

fn evaluate_expr_with_fallback(
    expr: &dyn PhysicalExpr,
    batch: &RecordBatch,
    expected_type: &DataType,
) -> Result<(ArrayRef, Vec<Option<String>>)> {
    let len = batch.num_rows();
    if let Ok(value) = expr.evaluate(batch)
        && let Ok(array) = value.into_array(len)
    {
        return Ok((array, vec![None; len]));
    }

    // Batch evaluation failed on at least one row; isolate failing rows one by one.
    let mut per_row: Vec<ArrayRef> = Vec::with_capacity(len);
    let mut errors: Vec<Option<String>> = vec![None; len];
    for (row_idx, slot) in errors.iter_mut().enumerate() {
        let single = batch.slice(row_idx, 1);
        match expr.evaluate(&single).and_then(|v| v.into_array(1)) {
            Ok(arr) => per_row.push(arr),
            Err(err) => {
                *slot = Some(err.strip_backtrace());
                per_row.push(arrow::array::new_null_array(expected_type, 1));
            }
        }
    }

    let refs: Vec<&dyn Array> = per_row.iter().map(Arc::as_ref).collect();
    let combined = concat(&refs)
        .map_err(|err| Error::internal(format!("failed to concatenate evaluated rows: {err}")))?;
    Ok((combined, errors))
}

fn prepare_evaluated_column(
    src_array: &ArrayRef,
    column: &ColumnMeta,
    expr_failed: Option<&[Option<String>]>,
) -> Result<PreparedColumn> {
    let len = src_array.len();
    let target_type = column.logical_type.to_arrow();
    let mut source_null = vec![false; len];
    let mut conversion_failed = vec![false; len];
    let mut too_long = vec![None; len];
    let structured = vec![false; len];
    let structured_reject = vec![None; len];

    for row_idx in 0..len {
        let had_expr_err = expr_failed.is_some_and(|errs| errs[row_idx].is_some());
        if had_expr_err {
            conversion_failed[row_idx] = true;
        } else if src_array.is_null(row_idx) {
            source_null[row_idx] = true;
        }
    }

    let values: ArrayRef = if src_array.data_type() == &target_type {
        Arc::clone(src_array)
    } else {
        match cast_with_options(
            src_array.as_ref(),
            &target_type,
            &CastOptions {
                safe: true,
                ..CastOptions::default()
            },
        ) {
            Ok(values) => values,
            Err(_) => arrow::array::new_null_array(&target_type, len),
        }
    };

    if values.data_type() != &target_type {
        return Err(Error::internal(format!(
            "cast for column '{}' produced {}",
            column.name,
            values.data_type()
        )));
    }

    // Check VARCHAR/CHAR length and JSON validity on string outputs.
    if let Some(str_arr) = values.as_any().downcast_ref::<StringArray>() {
        let limit = char_limit(&column.logical_type);
        let is_json = matches!(column.logical_type, LogicalType::Json);
        if limit.is_some() || is_json {
            for row_idx in 0..len {
                if str_arr.is_null(row_idx) {
                    continue;
                }
                let text = str_arr.value(row_idx);
                if let Some(limit) = limit
                    && let VarcharCheck::TooManyChars { chars, limit } =
                        check_varchar_chars(text, limit)
                {
                    too_long[row_idx] = Some((chars, limit));
                }
                if is_json {
                    let depth = crate::json::json_container_depth(text);
                    if depth > crate::json::JSON_COLUMN_MAX_DEPTH
                        || serde_json::from_str::<serde_json::Value>(text).is_err()
                    {
                        conversion_failed[row_idx] = true;
                    }
                }
            }
        }
    }

    for row_idx in 0..len {
        if !source_null[row_idx]
            && !conversion_failed[row_idx]
            && values.is_null(row_idx)
            && too_long[row_idx].is_none()
        {
            conversion_failed[row_idx] = true;
        }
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

/// Split the `columns` header into plain bindings and `target = expr`
/// assignments, respecting parentheses and quoted strings.
pub(crate) fn parse_columns_items(raw: &str) -> Result<Vec<ColumnItem>> {
    let parts = split_top_level_commas(raw)?;
    if parts.is_empty() {
        return Err(Error::invalid_argument(
            "stream load columns contains an empty name",
        ));
    }
    let mut items = Vec::with_capacity(parts.len());
    for part in parts {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Err(Error::invalid_argument(
                "stream load columns contains an empty name",
            ));
        }
        if let Some((lhs, rhs)) = split_top_level_assign(trimmed)? {
            let target = parse_single_ident(lhs.trim())?;
            let expr_sql = rhs.trim();
            if expr_sql.is_empty() {
                return Err(Error::parse(format!(
                    "empty expression for stream load column '{target}'"
                )));
            }
            items.push(ColumnItem::Assign {
                target,
                expr_sql: expr_sql.to_owned(),
            });
        } else {
            items.push(ColumnItem::Plain(trimmed.to_owned()));
        }
    }
    Ok(items)
}

/// Validate a plain column name when running in expression / `where` mode.
pub(crate) fn normalize_plain_ident(raw: &str) -> Result<String> {
    parse_single_ident(raw)
}

fn parse_single_ident(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::parse(
            "empty column identifier in stream load columns",
        ));
    }
    let dialect = MySqlDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(trimmed)
        .map_err(|err| Error::parse(format!("invalid column identifier '{trimmed}': {err}")))?;
    let ident = parser
        .parse_identifier()
        .map_err(|err| Error::parse(format!("invalid column identifier '{trimmed}': {err}")))?;
    if parser.peek_token().token != Token::EOF {
        return Err(Error::parse(format!(
            "unexpected tokens in column identifier '{trimmed}'"
        )));
    }
    if ident.value.is_empty() {
        return Err(Error::parse(
            "empty column identifier in stream load columns",
        ));
    }
    Ok(ident.value)
}

fn split_top_level_commas(raw: &str) -> Result<Vec<&str>> {
    let bytes = raw.as_bytes();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut quote: Option<u8> = None;

    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => paren_depth += 1,
            b')' => {
                if paren_depth == 0 {
                    return Err(Error::parse("unmatched ')' in stream load columns"));
                }
                paren_depth -= 1;
            }
            b',' if paren_depth == 0 => {
                parts.push(&raw[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }

    if quote.is_some() {
        return Err(Error::parse("unclosed quote in stream load columns"));
    }
    if paren_depth != 0 {
        return Err(Error::parse("unclosed '(' in stream load columns"));
    }
    parts.push(&raw[start..]);
    Ok(parts)
}

fn split_top_level_assign(item: &str) -> Result<Option<(&str, &str)>> {
    let bytes = item.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut quote: Option<u8> = None;

    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == b'\\' && q != b'`' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => paren_depth += 1,
            b')' => {
                if paren_depth == 0 {
                    return Err(Error::parse("unmatched ')' in stream load columns"));
                }
                paren_depth -= 1;
            }
            b'=' if paren_depth == 0 => {
                let prev = if i > 0 { Some(bytes[i - 1]) } else { None };
                let next = bytes.get(i + 1).copied();
                if matches!(prev, Some(b'!' | b'<' | b'>' | b'=')) || next == Some(b'=') {
                    i += 1;
                    continue;
                }
                return Ok(Some((&item[..i], &item[i + 1..])));
            }
            _ => {}
        }
        i += 1;
    }
    Ok(None)
}

/// Parse `sql` with `sqlparser`, enforce the static scalar whitelist,
/// normalize column identifiers to folded names, and return SQL ready for
/// DataFusion's `sql_to_expr`.
fn parse_and_validate_sql_expr(
    sql: &str,
    visible: &HashMap<String, usize>,
    ambiguous_underscore: bool,
    ctx: &SessionContext,
) -> Result<String> {
    let dialect = MySqlDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(|err| Error::parse(format!("invalid SQL expression '{sql}': {err}")))?;
    let mut expr = parser
        .parse_expr()
        .map_err(|err| Error::parse(format!("invalid SQL expression '{sql}': {err}")))?;
    if parser.peek_token().token != Token::EOF {
        return Err(Error::parse(format!(
            "unexpected trailing tokens in SQL expression '{sql}'"
        )));
    }

    let state = ctx.state();
    let agg_fns = state.aggregate_functions();
    let win_fns = state.window_functions();

    let mut validator = ExprValidator {
        visible,
        ambiguous_underscore,
        agg_fns,
        win_fns,
        error: None,
    };
    let _ = expr.visit(&mut validator);
    if let Some(err) = validator.error {
        return Err(err);
    }

    Ok(expr.to_string())
}

struct ExprValidator<'a> {
    visible: &'a HashMap<String, usize>,
    ambiguous_underscore: bool,
    agg_fns: &'a HashMap<String, Arc<datafusion::logical_expr::AggregateUDF>>,
    win_fns: &'a HashMap<String, Arc<datafusion::logical_expr::WindowUDF>>,
    error: Option<Error>,
}

impl ExprValidator<'_> {
    fn fail(&mut self, err: Error) -> ControlFlow<()> {
        if self.error.is_none() {
            self.error = Some(err);
        }
        ControlFlow::Break(())
    }
}

impl VisitorMut for ExprValidator<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Self::Break> {
        match expr {
            SqlExpr::Subquery(_) | SqlExpr::InSubquery { .. } | SqlExpr::Exists { .. } => {
                return self.fail(Error::invalid_argument(
                    "subqueries are not allowed in stream load expressions",
                ));
            }
            SqlExpr::Wildcard(_) | SqlExpr::QualifiedWildcard(_, _) => {
                return self.fail(Error::invalid_argument(
                    "wildcards are not allowed in stream load expressions",
                ));
            }
            SqlExpr::GroupingSets(_) | SqlExpr::Cube(_) | SqlExpr::Rollup(_) => {
                return self.fail(Error::invalid_argument(
                    "grouping expressions are not allowed in stream load expressions",
                ));
            }
            SqlExpr::CompoundIdentifier(idents) => {
                let joined = idents
                    .iter()
                    .map(|i| i.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".");
                return self.fail(Error::invalid_argument(format!(
                    "qualified identifier '{joined}' is not allowed in stream load expressions"
                )));
            }
            SqlExpr::Identifier(ident) => {
                let folded = column_name_key(&ident.value);
                if folded == "_" && self.ambiguous_underscore {
                    return self.fail(Error::invalid_argument(
                        "column '_' is ambiguous in stream load expression",
                    ));
                }
                if !self.visible.contains_key(&folded) {
                    return self.fail(Error::invalid_argument(format!(
                        "unknown column '{}' in stream load expression",
                        ident.value
                    )));
                }
                // Normalize to double-quoted folded name for DataFusion's default dialect.
                *ident = Ident::with_quote('"', folded);
            }
            SqlExpr::Function(func) => {
                if func.over.is_some() {
                    return self.fail(Error::invalid_argument(format!(
                        "window function '{}' is not allowed in stream load expressions",
                        func.name
                    )));
                }
                if func.filter.is_some() || !func.within_group.is_empty() {
                    return self.fail(Error::invalid_argument(format!(
                        "aggregate function '{}' is not allowed in stream load expressions",
                        func.name
                    )));
                }
                if let FunctionArguments::List(list) = &func.args {
                    if list.duplicate_treatment.is_some() {
                        return self.fail(Error::invalid_argument(format!(
                            "aggregate modifier in '{}' is not allowed in stream load expressions",
                            func.name
                        )));
                    }
                    for arg in &list.args {
                        if matches!(
                            arg,
                            ast::FunctionArg::Unnamed(
                                ast::FunctionArgExpr::Wildcard
                                    | ast::FunctionArgExpr::QualifiedWildcard(_)
                            ) | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Wildcard
                                    | ast::FunctionArgExpr::QualifiedWildcard(_),
                                ..
                            }
                        ) {
                            return self.fail(Error::invalid_argument(format!(
                                "wildcard argument in '{}' is not allowed in stream load expressions",
                                func.name
                            )));
                        }
                    }
                }
                let fn_name = func
                    .name
                    .0
                    .last()
                    .and_then(|part| part.as_ident())
                    .map(|id| id.value.to_ascii_lowercase())
                    .unwrap_or_default();
                if self.agg_fns.contains_key(&fn_name) {
                    return self.fail(Error::invalid_argument(format!(
                        "aggregate function '{}' is not allowed in stream load expressions",
                        func.name
                    )));
                }
                if self.win_fns.contains_key(&fn_name) {
                    return self.fail(Error::invalid_argument(format!(
                        "window function '{}' is not allowed in stream load expressions",
                        func.name
                    )));
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

fn compile_physical_expr(
    ctx: &SessionContext,
    normalized_sql: &str,
    df_schema: &DFSchema,
    context_label: &str,
) -> Result<Arc<dyn PhysicalExpr>> {
    let state = ctx.state();
    let logical_expr = state
        .create_logical_expr(normalized_sql, df_schema)
        .map_err(|err| Error::invalid_argument(format!("invalid {context_label}: {err}")))?;
    validate_logical_expr(&logical_expr)?;

    let simplify_ctx = SimplifyContext::builder()
        .with_schema(Arc::new(df_schema.clone()))
        .with_config_options(Arc::clone(state.config_options()))
        .with_query_execution_start_time(state.execution_props().query_execution_start_time)
        .build();
    let simplifier = ExprSimplifier::new(simplify_ctx);
    let coerced = simplifier
        .coerce(logical_expr, df_schema)
        .map_err(|err| Error::invalid_argument(format!("invalid {context_label}: {err}")))?;
    let simplified = simplifier
        .simplify(coerced)
        .map_err(|err| Error::invalid_argument(format!("invalid {context_label}: {err}")))?;

    ctx.create_physical_expr(simplified, df_schema)
        .map_err(|err| Error::invalid_argument(format!("failed to plan {context_label}: {err}")))
}

fn validate_logical_expr(expr: &LogicalExpr) -> Result<()> {
    let mut err: Option<Error> = None;
    let _ = expr.apply(|node| match node {
        LogicalExpr::AggregateFunction(_) => {
            err = Some(Error::invalid_argument(
                "aggregate functions are not allowed in stream load expressions",
            ));
            Ok(TreeNodeRecursion::Stop)
        }
        LogicalExpr::WindowFunction(_) => {
            err = Some(Error::invalid_argument(
                "window functions are not allowed in stream load expressions",
            ));
            Ok(TreeNodeRecursion::Stop)
        }
        LogicalExpr::ScalarSubquery(_) | LogicalExpr::InSubquery(_) | LogicalExpr::Exists(_) => {
            err = Some(Error::invalid_argument(
                "subqueries are not allowed in stream load expressions",
            ));
            Ok(TreeNodeRecursion::Stop)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    });
    if let Some(err) = err {
        return Err(err);
    }
    Ok(())
}
