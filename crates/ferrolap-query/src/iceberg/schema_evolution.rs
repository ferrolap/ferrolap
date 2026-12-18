//! M9-4A：按 Iceberg field id 把数据文件 / 删除文件的批次对齐到当前 schema。
//!
//! 规则（docs/design/m9-iceberg-slice-4.md §2.1）：
//! - 文件列带 `PARQUET:field_id` 时按 field id 映射；文件不带 field id 时退回按列名
//!   匹配，且仅当当前 schema 的每一列都能按名找到时生效，否则返回 `Unsupported`。
//! - 文件中缺失的列：有 `initial-default` 用默认值，否则补 `NULL`；`required` 且无
//!   默认值时报错。
//! - 文件中存在、当前 schema 已不含的列丢弃；输出列顺序与当前 schema 一致。
//! - 类型提升只接受 `int`→`long`、`float`→`double`、`decimal(P,S)`→`decimal(P',S)`
//!   （`P' > P`）；其他不一致返回 `Unsupported`。

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, new_null_array};
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::compute::cast_with_options;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use ferrolap_common::{Error, Result};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::Value;

use super::meta::{IcebergField, IcebergTableMetadata};

/// 读取对齐所需的当前 schema 信息。
#[derive(Clone, Debug)]
pub struct ReadSchema {
    /// 表标识（用于错误信息）。
    pub table_label: String,
    /// 当前 schema 的 Arrow 形式（含 `PARQUET:field_id` 元数据）。
    pub arrow: SchemaRef,
    /// 与 `arrow` 列一一对应的当前 schema 字段。
    pub fields: Vec<IcebergField>,
    /// 历史 schema 中出现过的 field id → 名称（equality delete 文件不带 field id
    /// 且键列被改名时，按历史名称定位）。
    pub historical_names: HashMap<i32, Vec<String>>,
}

impl ReadSchema {
    pub fn from_metadata(metadata: &IcebergTableMetadata) -> Result<Self> {
        let current = metadata.current_schema()?;
        let mut historical_names: HashMap<i32, Vec<String>> = HashMap::new();
        for schema in metadata.schemas.values() {
            for field in &schema.fields {
                let names = historical_names.entry(field.id).or_default();
                if !names.contains(&field.name) {
                    names.push(field.name.clone());
                }
            }
        }
        Ok(Self {
            table_label: metadata.location.clone(),
            arrow: metadata.arrow_schema()?,
            fields: current.fields.clone(),
            historical_names,
        })
    }
}

fn field_id_of(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|v| v.trim().parse::<i32>().ok())
}

/// 文件是否带 field id：任一顶层列带 `PARQUET:field_id` 即视为带。
fn file_has_field_ids(schema: &Schema) -> bool {
    schema.fields().iter().any(|f| field_id_of(f).is_some())
}

fn unsupported(msg: String) -> Error {
    Error::unsupported(msg)
}

/// 为当前 schema 的每一列找到文件中的列下标（`None` 表示文件缺失该列）。
///
fn resolve_columns(
    read: &ReadSchema,
    file_schema: &Schema,
    file_path: &str,
) -> Result<Vec<Option<usize>>> {
    let by_id = file_has_field_ids(file_schema);
    let mut out = Vec::with_capacity(read.arrow.fields().len());
    let mut unmatched = Vec::new();
    for (target_idx, target) in read.arrow.fields().iter().enumerate() {
        let found = if by_id {
            let target_id = read.fields.get(target_idx).map(|f| f.id);
            let mut hit = None;
            for (i, f) in file_schema.fields().iter().enumerate() {
                if target_id.is_some() && field_id_of(f) == target_id {
                    if hit.is_some() {
                        return Err(unsupported(format!(
                            "Iceberg table '{}': data file '{file_path}' has duplicate field id {:?} for column '{}'",
                            read.table_label,
                            target_id,
                            target.name()
                        )));
                    }
                    hit = Some(i);
                }
            }
            hit
        } else {
            file_schema.index_of(target.name()).ok()
        };
        if found.is_none() && !by_id {
            unmatched.push(target.name().clone());
        }
        out.push(found);
    }
    if !by_id && !unmatched.is_empty() {
        return Err(unsupported(format!(
            "Iceberg table '{}': data file '{file_path}' has no field ids and columns {:?} of the current schema cannot be matched by name; cannot distinguish renamed from added columns",
            read.table_label, unmatched
        )));
    }
    Ok(out)
}

fn is_allowed_promotion(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (DataType::Int32, DataType::Int64) => true,
        (DataType::Float32, DataType::Float64) => true,
        (DataType::Decimal128(p, s), DataType::Decimal128(p2, s2)) => s == s2 && p2 > p,
        _ => false,
    }
}

fn cast_column(
    array: &ArrayRef,
    target: &Field,
    read: &ReadSchema,
    file_path: &str,
) -> Result<ArrayRef> {
    let from = array.data_type();
    let to = target.data_type();
    if from == to {
        return Ok(Arc::clone(array));
    }
    if !is_allowed_promotion(from, to) {
        return Err(unsupported(format!(
            "Iceberg table '{}': data file '{file_path}' column for '{}' has type {from:?}, which cannot be read as current type {to:?} (only int->long, float->double and decimal precision widening are supported)",
            read.table_label,
            target.name()
        )));
    }
    let casted = cast_with_options(
        array.as_ref(),
        to,
        &CastOptions {
            safe: false,
            ..CastOptions::default()
        },
    )
    .map_err(|e| {
        unsupported(format!(
            "Iceberg table '{}': data file '{file_path}' failed to promote column '{}' from {from:?} to {to:?}: {e}",
            read.table_label,
            target.name()
        ))
    })?;
    if casted.null_count() != array.null_count() {
        return Err(unsupported(format!(
            "Iceberg table '{}': data file '{file_path}' column '{}' lost values when promoting from {from:?} to {to:?}",
            read.table_label,
            target.name()
        )));
    }
    Ok(casted)
}

/// 把 JSON 单值（Iceberg 规范 Appendix D）转换为目标类型的标量。
fn default_scalar(
    value: &Value,
    target: &Field,
    read: &ReadSchema,
    file_path: &str,
) -> Result<ScalarValue> {
    let bad = |why: String| {
        Error::invalid_argument(format!(
            "Iceberg table '{}': data file '{file_path}': initial-default of column '{}' {why}",
            read.table_label,
            target.name()
        ))
    };
    let dt = target.data_type();
    let scalar = match dt {
        DataType::Boolean => ScalarValue::Boolean(Some(
            value
                .as_bool()
                .ok_or_else(|| bad("must be a boolean".into()))?,
        )),
        DataType::Int32 => ScalarValue::Int32(Some(
            value
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| bad("must be an int".into()))?,
        )),
        DataType::Int64 => ScalarValue::Int64(Some(
            value.as_i64().ok_or_else(|| bad("must be a long".into()))?,
        )),
        DataType::Float32 => ScalarValue::Float32(Some(
            json_f64(value).ok_or_else(|| bad("must be a float".into()))? as f32,
        )),
        DataType::Float64 => ScalarValue::Float64(Some(
            json_f64(value).ok_or_else(|| bad("must be a double".into()))?,
        )),
        DataType::Utf8 => ScalarValue::Utf8(Some(
            value
                .as_str()
                .ok_or_else(|| bad("must be a string".into()))?
                .to_owned(),
        )),
        DataType::Binary => {
            let hex = value
                .as_str()
                .ok_or_else(|| bad("must be a hex string".into()))?;
            ScalarValue::Binary(Some(
                decode_hex(hex).ok_or_else(|| bad("must be a hex string".into()))?,
            ))
        }
        DataType::Decimal128(p, s) => {
            let text = value
                .as_str()
                .ok_or_else(|| bad("must be a decimal string".into()))?;
            let parsed = ScalarValue::Utf8(Some(text.to_owned()))
                .cast_to(dt)
                .map_err(|e| bad(format!("is not a valid decimal: {e}")))?;
            match &parsed {
                ScalarValue::Decimal128(Some(_), pp, ss) if pp == p && ss == s => parsed,
                _ => return Err(bad("is not a valid decimal".into())),
            }
        }
        DataType::Date32 | DataType::Time64(_) | DataType::Timestamp(_, _) => {
            let text = value
                .as_str()
                .ok_or_else(|| bad("must be a string".into()))?;
            let text = text.strip_suffix("+00:00").unwrap_or(text).to_owned();
            let parsed = ScalarValue::Utf8(Some(text))
                .cast_to(dt)
                .map_err(|e| bad(format!("is not a valid temporal literal: {e}")))?;
            if parsed.is_null() {
                return Err(bad("is not a valid temporal literal".into()));
            }
            parsed
        }
        other => {
            return Err(unsupported(format!(
                "Iceberg table '{}': initial-default for column '{}' of type {other:?} is unsupported",
                read.table_label,
                target.name()
            )));
        }
    };
    Ok(scalar)
}

fn json_f64(value: &Value) -> Option<f64> {
    if let Some(v) = value.as_f64() {
        return Some(v);
    }
    match value.as_str()? {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}

fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

fn missing_column(
    rows: usize,
    target_idx: usize,
    read: &ReadSchema,
    file_path: &str,
) -> Result<ArrayRef> {
    let target = read.arrow.field(target_idx);
    let field = read.fields.get(target_idx);
    if let Some(default) = field.and_then(|f| f.initial_default.as_ref()) {
        let scalar = default_scalar(default, target, read, file_path)?;
        return scalar.to_array_of_size(rows).map_err(|e| {
            Error::invalid_argument(format!(
                "Iceberg table '{}': data file '{file_path}': cannot materialize initial-default of column '{}': {e}",
                read.table_label,
                target.name()
            ))
        });
    }
    if field.is_some_and(|f| f.required) {
        return Err(Error::invalid_argument(format!(
            "Iceberg table '{}': data file '{file_path}' is missing required column '{}' (field id {}) which has no initial-default",
            read.table_label,
            target.name(),
            field.map(|f| f.id).unwrap_or_default()
        )));
    }
    Ok(new_null_array(target.data_type(), rows))
}

/// 把一个数据文件批次对齐到当前 schema。
pub fn align_data_batch(
    batch: &RecordBatch,
    read: &ReadSchema,
    file_path: &str,
) -> Result<RecordBatch> {
    let file_schema = batch.schema();
    let mapping = resolve_columns(read, &file_schema, file_path)?;
    let rows = batch.num_rows();
    let mut columns = Vec::with_capacity(mapping.len());
    for (target_idx, src) in mapping.iter().enumerate() {
        let target = read.arrow.field(target_idx);
        match src {
            Some(i) => columns.push(cast_column(batch.column(*i), target, read, file_path)?),
            None => columns.push(missing_column(rows, target_idx, read, file_path)?),
        }
    }
    RecordBatch::try_new(Arc::clone(&read.arrow), columns).map_err(|e| {
        Error::invalid_argument(format!(
            "Iceberg table '{}': data file '{file_path}' cannot be aligned to the current schema: {e}",
            read.table_label
        ))
    })
}

/// 在 equality delete 文件批次中定位某个 equality 键列。
///
/// 优先按 field id；文件不带 field id 时按当前名称，再按该 id 在历史 schema 中的名称。
pub fn equality_delete_column_index(
    file_schema: &Schema,
    field_id: i32,
    current_name: &str,
    read: Option<&ReadSchema>,
) -> Option<usize> {
    if file_has_field_ids(file_schema) {
        return file_schema
            .fields()
            .iter()
            .position(|f| field_id_of(f) == Some(field_id));
    }
    if let Ok(i) = file_schema.index_of(current_name) {
        return Some(i);
    }
    let read = read?;
    read.historical_names
        .get(&field_id)
        .and_then(|names| names.iter().find_map(|n| file_schema.index_of(n).ok()))
}

/// 在 position delete 文件批次中定位保留列：先按保留 field id，再按名称。
pub fn position_delete_column_index(
    file_schema: &Schema,
    reserved_id: i32,
    name: &str,
) -> Option<usize> {
    if let Some(i) = file_schema
        .fields()
        .iter()
        .position(|f| field_id_of(f) == Some(reserved_id))
    {
        return Some(i);
    }
    file_schema.index_of(name).ok()
}

/// 把 equality delete 键列提升到当前 schema 类型（允许与数据列相同的提升）。
pub fn promote_delete_key(
    array: &ArrayRef,
    target_type: &DataType,
    name: &str,
    read: &ReadSchema,
) -> Result<ArrayRef> {
    if array.data_type() == target_type {
        return Ok(Arc::clone(array));
    }
    let target = Field::new(name, target_type.clone(), true);
    cast_column(array, &target, read, "<equality delete file>")
}
