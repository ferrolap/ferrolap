//! M9-4A：按 Iceberg field id 把数据文件 / 删除文件的批次对齐到当前 schema。
//!
//! 规则（docs/design/m9-iceberg-slice-4.md §2.1）：
//! - 文件所有列带 PARQUET:field_id 时按 field id 映射；文件不带 field id 时，有
//!   schema.name-mapping.default 则按映射解析，否则返回 Unsupported；部分列带
//!   id 返回 Unsupported；field id 元数据无法解析为整数返回 InvalidArgument。
//! - 文件中缺失的列：先取文件自身 partition spec 的 identity 分区值，再取
//!   initial-default，否则补 NULL；required 且无默认值、也不是该 spec 的
//!   identity 分区源列时报错。
//! - 文件中存在、当前 schema 已不含的列丢弃；输出列顺序与当前 schema 一致。
//! - 类型提升只接受 `int`→`long`、`float`→`double`、`decimal(P,S)`→`decimal(P',S)`
//!   （`P' > P`）；其他不一致返回 `Unsupported`。

use std::collections::BTreeMap;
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
    /// `schema.name-mapping.default` 原始值；仅在文件不带 field id 时解析。
    pub name_mapping_raw: Option<Value>,
    /// partition spec id → 该 spec 中 identity transform 的 (source id, 分区字段名)。
    pub identity_partitions: BTreeMap<i32, Vec<(i32, String)>>,
}

impl ReadSchema {
    pub fn from_metadata(metadata: &IcebergTableMetadata) -> Result<Self> {
        let current = metadata.current_schema()?;
        Ok(Self {
            table_label: metadata.location.clone(),
            arrow: metadata.arrow_schema()?,
            fields: current.fields.clone(),
            name_mapping_raw: metadata.name_mapping_raw.clone(),
            identity_partitions: metadata
                .partition_specs
                .iter()
                .map(|(spec_id, spec)| {
                    (
                        *spec_id,
                        spec.fields
                            .iter()
                            .filter(|f| f.transform == "identity")
                            .map(|f| (f.source_id, f.name.clone()))
                            .collect(),
                    )
                })
                .collect(),
        })
    }
}

/// 文件列的 `PARQUET:field_id` 元数据存在但无法解析为整数时，文件非法：
/// 返回 `InvalidArgument`（含表名、文件路径与列名），不把该列当作缺失列补 NULL。
fn check_field_id_metadata(
    schema: &Schema,
    table_label: &str,
    file_kind: &str,
    file_path: &str,
) -> Result<()> {
    for f in schema.fields() {
        if let Some(raw) = f.metadata().get(PARQUET_FIELD_ID_META_KEY)
            && raw.trim().parse::<i32>().is_err()
        {
            return Err(Error::invalid_argument(format!(
                "Iceberg table '{table_label}': {file_kind} '{file_path}' column '{}' has invalid PARQUET:field_id metadata {raw:?}; expected an integer field id",
                f.name()
            )));
        }
    }
    Ok(())
}

fn field_id_of(field: &Field) -> Option<i32> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .and_then(|v| v.trim().parse::<i32>().ok())
}

/// 文件 field id 完整性。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FieldIdPresence {
    /// 所有顶层列都带 field id（空 schema 也归入此类）。
    All,
    /// 所有顶层列都不带 field id。
    None,
}

/// 判定文件 field id 是否完整。部分列带 id 时整份文件返回 `Unsupported`
/// （架构裁定 §6.5），错误信息含表名、文件路径与不带 id 的列名。
fn field_id_presence(
    schema: &Schema,
    table_label: &str,
    file_kind: &str,
    file_path: &str,
) -> Result<FieldIdPresence> {
    check_field_id_metadata(schema, table_label, file_kind, file_path)?;
    let with_id = schema
        .fields()
        .iter()
        .filter(|f| field_id_of(f).is_some())
        .count();
    if with_id == 0 {
        return Ok(FieldIdPresence::None);
    }
    if with_id == schema.fields().len() {
        return Ok(FieldIdPresence::All);
    }
    let missing: Vec<&str> = schema
        .fields()
        .iter()
        .filter(|f| field_id_of(f).is_none())
        .map(|f| f.name().as_str())
        .collect();
    Err(unsupported(format!(
        "Iceberg table '{table_label}': {file_kind} '{file_path}' has field ids on only some columns; columns without field id: {missing:?}"
    )))
}

/// 校验 delete 文件的 field id 完整性（部分列带 id → `Unsupported`）。
pub fn check_delete_file_field_ids(
    schema: &Schema,
    table_label: &str,
    file_path: &str,
) -> Result<()> {
    field_id_presence(schema, table_label, "delete file", file_path).map(|_| ())
}

fn unsupported(msg: String) -> Error {
    Error::unsupported(msg)
}

/// 文件列的 field id 解析方式。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IdSource {
    /// 文件列自带 `PARQUET:field_id`。
    Embedded,
    /// 不带 field id，经 `schema.name-mapping.default` 解析。
    NameMapping,
}

fn no_name_mapping(read: &ReadSchema, file_kind: &str, file_path: &str) -> Error {
    unsupported(format!(
        "Iceberg table '{}': {file_kind} '{file_path}' has no field ids and the table has no schema.name-mapping.default; configure the name mapping (schema.name-mapping.default) to read files without field ids",
        read.table_label
    ))
}

/// 文件不带 field id 时解析名称映射；未配置时返回 `Unsupported`，格式非法返回 `InvalidArgument`。
fn idless_mapping(
    read: &ReadSchema,
    file_kind: &str,
    file_path: &str,
) -> Result<BTreeMap<String, i32>> {
    match &read.name_mapping_raw {
        Some(raw) => super::meta::parse_name_mapping(raw),
        None => Err(no_name_mapping(read, file_kind, file_path)),
    }
}

/// 为文件的每个顶层列解析 field id（`None` 表示该列不对应任何 id，读取时丢弃）。
fn file_column_ids(
    read: &ReadSchema,
    file_schema: &Schema,
    file_kind: &str,
    file_path: &str,
) -> Result<(IdSource, Vec<Option<i32>>)> {
    check_field_id_metadata(file_schema, &read.table_label, file_kind, file_path)?;
    let presence = field_id_presence(file_schema, &read.table_label, file_kind, file_path)?;
    if presence == FieldIdPresence::All {
        return Ok((
            IdSource::Embedded,
            file_schema
                .fields()
                .iter()
                .map(|f| field_id_of(f))
                .collect(),
        ));
    }
    let mapping = idless_mapping(read, file_kind, file_path).map_err(|e| {
        // 映射非法：错误信息补充表名。
        if e.kind() == &ferrolap_common::ErrorKind::InvalidArgument {
            Error::invalid_argument(format!("Iceberg table '{}': {e}", read.table_label))
        } else {
            e
        }
    })?;
    let ids = file_schema
        .fields()
        .iter()
        .map(|f| mapping.get(f.name()).copied())
        .collect();
    Ok((IdSource::NameMapping, ids))
}

/// 为当前 schema 的每一列找到文件中的列下标（`None` 表示文件缺失该列）。
fn resolve_columns(
    read: &ReadSchema,
    file_schema: &Schema,
    file_path: &str,
) -> Result<(IdSource, Vec<Option<usize>>)> {
    check_field_id_metadata(file_schema, &read.table_label, "data file", file_path)?;
    let (source, ids) = file_column_ids(read, file_schema, "data file", file_path)?;
    let mut out = Vec::with_capacity(read.arrow.fields().len());
    for (target_idx, target) in read.arrow.fields().iter().enumerate() {
        let target_id = read.fields.get(target_idx).map(|f| f.id);
        let mut hit = None;
        for (i, id) in ids.iter().enumerate() {
            if target_id.is_some() && *id == target_id {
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
        out.push(hit);
    }
    Ok((source, out))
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
        DataType::FixedSizeBinary(n) => {
            let hex = value
                .as_str()
                .ok_or_else(|| bad("must be a hex string".into()))?;
            let bytes = decode_hex(hex).ok_or_else(|| bad("must be a hex string".into()))?;
            if bytes.len() != (*n).max(0) as usize {
                return Err(bad(format!("must have exactly {n} bytes")));
            }
            ScalarValue::FixedSizeBinary(*n, Some(bytes))
        }
        DataType::Decimal128(p, s) => {
            let text = value
                .as_str()
                .ok_or_else(|| bad("must be a decimal string".into()))?;
            check_decimal_scale(text, *s).map_err(bad)?;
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

/// decimal 文本的小数位不得超过列的 scale；超出时字符串转换会静默舍入，这里直接报错。
fn check_decimal_scale(text: &str, scale: i8) -> std::result::Result<(), String> {
    let t = text.trim();
    let (mantissa, exp) = match t.find(['e', 'E']) {
        Some(i) => (&t[..i], t[i + 1..].parse::<i32>().unwrap_or(0)),
        None => (t, 0),
    };
    let frac_len = mantissa
        .split_once('.')
        .map(|(_, frac)| frac.trim_end_matches('0').len())
        .unwrap_or(0) as i32;
    // 有效小数位 = 小数部分长度 - 指数。
    if frac_len - exp > i32::from(scale) {
        return Err(format!(
            "{text:?} has more fractional digits than the column scale {scale}; rounding is not allowed"
        ));
    }
    Ok(())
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

/// 缺失列的 identity 分区值：该列是某个 identity 分区字段的源列，且文件分区元组中
/// 记录了该分区字段的值。
fn identity_partition_value<'a>(
    read: &ReadSchema,
    target_idx: usize,
    partition: &'a BTreeMap<String, String>,
    spec_id: Option<i32>,
) -> Option<&'a str> {
    let id = read.fields.get(target_idx)?.id;
    // 只使用文件自身 partition spec 中的 identity 分区字段。
    read.identity_partitions
        .get(&spec_id?)?
        .iter()
        .filter(|(source, _)| *source == id)
        .find_map(|(_, name)| partition.get(name).map(String::as_str))
}

fn missing_column(
    rows: usize,
    target_idx: usize,
    read: &ReadSchema,
    file_path: &str,
    partition: &BTreeMap<String, String>,
    spec_id: Option<i32>,
) -> Result<ArrayRef> {
    let target = read.arrow.field(target_idx);
    let field = read.fields.get(target_idx);
    let scalar = if let Some(raw) = identity_partition_value(read, target_idx, partition, spec_id) {
        Some(text_scalar(
            raw,
            target,
            read,
            file_path,
            "identity partition value",
        )?)
    } else if let Some(default) = field.and_then(|f| f.initial_default.as_ref()) {
        Some(default_scalar(default, target, read, file_path)?)
    } else {
        None
    };
    if let Some(scalar) = scalar {
        return scalar.to_array_of_size(rows).map_err(|e| {
            Error::invalid_argument(format!(
                "Iceberg table '{}': data file '{file_path}': cannot materialize fill value of column '{}': {e}",
                read.table_label,
                target.name()
            ))
        });
    }
    let is_identity_source = read.fields.get(target_idx).is_some_and(|f| {
        spec_id
            .and_then(|s| read.identity_partitions.get(&s))
            .is_some_and(|v| v.iter().any(|(source, _)| *source == f.id))
    });
    if field.is_some_and(|f| f.required) && !is_identity_source {
        return Err(Error::invalid_argument(format!(
            "Iceberg table '{}': data file '{file_path}' is missing required column '{}' (field id {}) which has no initial-default and no identity partition value; table metadata and data file are inconsistent",
            read.table_label,
            target.name(),
            field.map(|f| f.id).unwrap_or_default()
        )));
    }
    Ok(new_null_array(target.data_type(), rows))
}

/// 把分区元组中的文本值转换为目标列类型的标量。
fn text_scalar(
    raw: &str,
    target: &Field,
    read: &ReadSchema,
    file_path: &str,
    what: &str,
) -> Result<ScalarValue> {
    let bad = |why: String| {
        Error::invalid_argument(format!(
            "Iceberg table '{}': data file '{file_path}': {what} of column '{}' {why}",
            read.table_label,
            target.name()
        ))
    };
    let scalar = match target.data_type() {
        DataType::Boolean => ScalarValue::Boolean(Some(
            raw.parse::<bool>()
                .map_err(|_| bad("must be a boolean".into()))?,
        )),
        DataType::Int32 => ScalarValue::Int32(Some(
            raw.parse::<i32>()
                .map_err(|_| bad("must be an int".into()))?,
        )),
        DataType::Int64 => ScalarValue::Int64(Some(
            raw.parse::<i64>()
                .map_err(|_| bad("must be a long".into()))?,
        )),
        DataType::Float32 => ScalarValue::Float32(Some(
            raw.parse::<f32>()
                .map_err(|_| bad("must be a float".into()))?,
        )),
        DataType::Float64 => ScalarValue::Float64(Some(
            raw.parse::<f64>()
                .map_err(|_| bad("must be a double".into()))?,
        )),
        DataType::Utf8 => ScalarValue::Utf8(Some(raw.to_owned())),
        DataType::Binary => ScalarValue::Binary(Some(
            decode_hex(raw).ok_or_else(|| bad("must be hex".into()))?,
        )),
        DataType::FixedSizeBinary(n) => {
            let bytes = decode_hex(raw).ok_or_else(|| bad("must be hex".into()))?;
            if bytes.len() != (*n).max(0) as usize {
                return Err(bad(format!("must have exactly {n} bytes")));
            }
            ScalarValue::FixedSizeBinary(*n, Some(bytes))
        }
        dt @ (DataType::Decimal128(_, _)
        | DataType::Date32
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)) => {
            let text = raw.strip_suffix("+00:00").unwrap_or(raw).to_owned();
            let parsed = ScalarValue::Utf8(Some(text))
                .cast_to(dt)
                .map_err(|e| bad(format!("cannot be parsed: {e}")))?;
            if parsed.is_null() {
                return Err(bad("cannot be parsed".into()));
            }
            parsed
        }
        other => {
            return Err(unsupported(format!(
                "Iceberg table '{}': {what} for column '{}' of type {other:?} is unsupported",
                read.table_label,
                target.name()
            )));
        }
    };
    Ok(scalar)
}

/// 在 equality delete 文件批次中定位某个 equality 键列，规则与数据文件一致：
/// 全部列带 field id 时按 id；不带 id 时按 `schema.name-mapping.default` 解析；
/// 不带 id 且无映射、或部分列带 id 时返回 `Unsupported`。
pub fn equality_delete_column_index(
    file_schema: &Schema,
    field_id: i32,
    read: Option<&ReadSchema>,
    file_path: &str,
) -> Result<Option<usize>> {
    let Some(read) = read else {
        // 无元数据的 provider 不支持 equality delete（调用方已拒绝）。
        return Ok(file_schema
            .fields()
            .iter()
            .position(|f| field_id_of(f) == Some(field_id)));
    };
    let (_, ids) = file_column_ids(read, file_schema, "equality delete file", file_path)?;
    Ok(ids.iter().position(|id| *id == Some(field_id)))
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

/// 数据文件的列映射与投影计划（M9-6A）。
///
/// 在构造阶段即对文件的**完整** Arrow schema 执行 M9-4A 合规校验（包括 field id
/// 完整性、`schema.name-mapping.default`、重复 field id、类型提升合法性及缺失
/// required 列），确保投影裁剪与行组裁剪均不会绕过既有校验。
#[derive(Clone, Debug)]
pub struct FileColumnPlan {
    /// 表列下标 → 文件完整 schema 中的顶层列下标（`None` 表示文件缺失该列）。
    table_to_file: Vec<Option<usize>>,
    /// 表列下标 → 是否因 `NameMapping` + identity 分区值而跳过文件物理列。
    partition_overrides: Vec<bool>,
    /// 表列下标 → 本次扫描是否需要真实物化（请求投影列 ∪ 适用 equality-delete 键列）。
    needed_table_cols: Vec<bool>,
    /// 实际需要从 Parquet 解码的物理根列下标（升序去重）。
    physical_indices: Vec<usize>,
    /// 文件完整 schema 列下标 → 投影后 `RecordBatch` 中的列下标。
    file_to_projected: BTreeMap<usize, usize>,
    /// 文件完整 Arrow schema（供行组裁剪检查物理列类型）。
    full_file_schema: SchemaRef,
}

impl FileColumnPlan {
    /// 基于文件完整 schema 与本次扫描需要的表列掩码构建投影计划并完成 M9-4A 校验。
    pub fn build(
        read: &ReadSchema,
        full_file_schema: SchemaRef,
        file_path: &str,
        partition: &BTreeMap<String, String>,
        spec_id: Option<i32>,
        needed_table_cols: Vec<bool>,
    ) -> Result<Self> {
        let (source, table_to_file) = resolve_columns(read, &full_file_schema, file_path)?;
        let num_table_cols = read.arrow.fields().len();
        let mut partition_overrides = Vec::with_capacity(num_table_cols);
        let mut physical_indices = Vec::new();

        for (target_idx, src) in table_to_file.iter().enumerate() {
            let target = read.arrow.field(target_idx);
            let partition_override = source == IdSource::NameMapping
                && identity_partition_value(read, target_idx, partition, spec_id).is_some();
            partition_overrides.push(partition_override);

            match src {
                Some(file_idx) if !partition_override => {
                    // 基于文件完整 schema 检查类型提升合法性，即使列未被投影也不绕过。
                    let from = full_file_schema.field(*file_idx).data_type();
                    let to = target.data_type();
                    if from != to && !is_allowed_promotion(from, to) {
                        return Err(unsupported(format!(
                            "Iceberg table '{}': data file '{file_path}' column for '{}' has type {from:?}, which cannot be read as current type {to:?} (only int->long, float->double and decimal precision widening are supported)",
                            read.table_label,
                            target.name()
                        )));
                    }
                    if needed_table_cols.get(target_idx).copied().unwrap_or(true) {
                        physical_indices.push(*file_idx);
                    }
                }
                _ => {
                    // 缺失列（或分区值覆盖列）以 0 行做前置校验，保持与既有 0 行文件校验一致。
                    missing_column(0, target_idx, read, file_path, partition, spec_id)?;
                }
            }
        }

        physical_indices.sort_unstable();
        physical_indices.dedup();
        let file_to_projected: BTreeMap<usize, usize> = physical_indices
            .iter()
            .enumerate()
            .map(|(proj_idx, &file_idx)| (file_idx, proj_idx))
            .collect();

        Ok(Self {
            table_to_file,
            partition_overrides,
            needed_table_cols,
            physical_indices,
            file_to_projected,
            full_file_schema,
        })
    }

    /// 需要从 Parquet 解码的物理根列下标（升序去重）。
    pub fn physical_indices(&self) -> &[usize] {
        &self.physical_indices
    }

    /// 返回表列 `table_col_idx` 在文件完整 schema 中的物理根列下标与物理 Arrow 类型。
    ///
    /// 若该列缺失于文件或由 identity 分区值覆盖，返回 `None`（行组裁剪保守保留）。
    pub fn physical_column_for_table_col(
        &self,
        table_col_idx: usize,
    ) -> Option<(usize, &DataType)> {
        if self
            .partition_overrides
            .get(table_col_idx)
            .copied()
            .unwrap_or(false)
        {
            return None;
        }
        let file_idx = self.table_to_file.get(table_col_idx).copied().flatten()?;
        let dt = self.full_file_schema.field(file_idx).data_type();
        Some((file_idx, dt))
    }

    /// 行组统计裁剪允许的物理类型与表当前类型关系（M9-6A §6 裁定 3）：
    /// 仅精确一致或无损 `int -> long` 提升允许裁剪；`float -> double`、decimal 精度提升等保守保留。
    pub fn is_rg_pruning_type_compatible(file_dt: &DataType, table_dt: &DataType) -> bool {
        file_dt == table_dt || matches!((file_dt, table_dt), (DataType::Int32, DataType::Int64))
    }
}

/// 为未投影的表列生成廉价占位数组，使分区流仍输出完整表 schema 交由 `StreamingTableExec` 投影。
///
/// - 可空列直接返回 `new_null_array`；
/// - 非空列返回同长度非空零值占位数组，避免 `RecordBatch::try_new` 因非空约束报错。
pub fn placeholder_array(field: &Field, rows: usize) -> Result<ArrayRef> {
    if field.is_nullable() {
        return Ok(new_null_array(field.data_type(), rows));
    }
    use datafusion::arrow::datatypes::TimeUnit;
    let scalar = match field.data_type() {
        DataType::Boolean => ScalarValue::Boolean(Some(false)),
        DataType::Int8 => ScalarValue::Int8(Some(0)),
        DataType::Int16 => ScalarValue::Int16(Some(0)),
        DataType::Int32 => ScalarValue::Int32(Some(0)),
        DataType::Int64 => ScalarValue::Int64(Some(0)),
        DataType::UInt8 => ScalarValue::UInt8(Some(0)),
        DataType::UInt16 => ScalarValue::UInt16(Some(0)),
        DataType::UInt32 => ScalarValue::UInt32(Some(0)),
        DataType::UInt64 => ScalarValue::UInt64(Some(0)),
        DataType::Float32 => ScalarValue::Float32(Some(0.0)),
        DataType::Float64 => ScalarValue::Float64(Some(0.0)),
        DataType::Utf8 => ScalarValue::Utf8(Some(String::new())),
        DataType::LargeUtf8 => ScalarValue::LargeUtf8(Some(String::new())),
        DataType::Binary => ScalarValue::Binary(Some(Vec::new())),
        DataType::LargeBinary => ScalarValue::LargeBinary(Some(Vec::new())),
        DataType::FixedSizeBinary(n) => {
            ScalarValue::FixedSizeBinary(*n, Some(vec![0u8; (*n).max(0) as usize]))
        }
        DataType::Date32 => ScalarValue::Date32(Some(0)),
        DataType::Date64 => ScalarValue::Date64(Some(0)),
        DataType::Time64(TimeUnit::Microsecond) => ScalarValue::Time64Microsecond(Some(0)),
        DataType::Time64(TimeUnit::Nanosecond) => ScalarValue::Time64Nanosecond(Some(0)),
        DataType::Timestamp(TimeUnit::Second, tz) => {
            ScalarValue::TimestampSecond(Some(0), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            ScalarValue::TimestampMillisecond(Some(0), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            ScalarValue::TimestampMicrosecond(Some(0), tz.clone())
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            ScalarValue::TimestampNanosecond(Some(0), tz.clone())
        }
        DataType::Decimal128(p, s) => ScalarValue::Decimal128(Some(0), *p, *s),
        other => {
            return Err(unsupported(format!(
                "cannot construct non-null placeholder array for column '{}' of type {other:?}",
                field.name()
            )));
        }
    };
    scalar.to_array_of_size(rows).map_err(|e| {
        Error::invalid_argument(format!(
            "cannot materialize placeholder array for column '{}': {e}",
            field.name()
        ))
    })
}

/// 把按 `FileColumnPlan` 投影解码后的 Parquet 批次对齐到当前完整表 schema（M9-6A）。
///
/// - 需要的列：按文件完整 schema 映射结果做类型提升或缺失列补值；
/// - 未投影且非 equality-delete 键列：生成廉价占位数组（不误当作文件缺失列补默认值），
///   由上层 `StreamingTableExec` 按 `projection` 裁掉。
pub fn align_projected_batch(
    batch: &RecordBatch,
    plan: &FileColumnPlan,
    read: &ReadSchema,
    file_path: &str,
    partition: &BTreeMap<String, String>,
    spec_id: Option<i32>,
) -> Result<RecordBatch> {
    let rows = batch.num_rows();
    let num_table_cols = read.arrow.fields().len();
    let mut columns = Vec::with_capacity(num_table_cols);

    for target_idx in 0..num_table_cols {
        let target = read.arrow.field(target_idx);
        let needed = plan
            .needed_table_cols
            .get(target_idx)
            .copied()
            .unwrap_or(true);
        if !needed {
            columns.push(placeholder_array(target, rows)?);
            continue;
        }
        let partition_override = plan
            .partition_overrides
            .get(target_idx)
            .copied()
            .unwrap_or(false);
        match plan.table_to_file.get(target_idx).copied().flatten() {
            Some(file_idx) if !partition_override => {
                let proj_idx = *plan.file_to_projected.get(&file_idx).ok_or_else(|| {
                    Error::invalid_argument(format!(
                        "Iceberg table '{}': internal projection plan missing physical column {file_idx} for '{}'",
                        read.table_label,
                        target.name()
                    ))
                })?;
                columns.push(cast_column(
                    batch.column(proj_idx),
                    target,
                    read,
                    file_path,
                )?);
            }
            _ => {
                columns.push(missing_column(
                    rows, target_idx, read, file_path, partition, spec_id,
                )?);
            }
        }
    }

    RecordBatch::try_new(Arc::clone(&read.arrow), columns).map_err(|e| {
        Error::invalid_argument(format!(
            "Iceberg table '{}': data file '{file_path}' cannot be aligned to the current schema: {e}",
            read.table_label
        ))
    })
}
