//! 主键 memcomparable 编码：复用 Arrow `RowConverter`（与 MemEngine 测试替身一致）。
//!
//! 正式编码表后续可下沉到 `ferrolap-types`；S1-A 先在本 crate 内固化，保证写入与点查共用。

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::row::{RowConverter, SortField};
use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, Result};

/// 与 Arrow Parquet field id 元数据键对齐，便于按 `ColumnId` 投影。
pub const FIELD_ID_META_KEY: &str = "PARQUET:field_id";

/// 为表的主键列建立 `RowConverter`。
pub fn pk_converter(table: &TableMeta, schema: &SchemaRef) -> Result<RowConverter> {
    let fields = pk_sort_fields(table, schema)?;
    RowConverter::new(fields).map_err(|err| Error::internal(format!("主键 RowConverter: {err}")))
}

/// 为表的主键前 `prefix_len` 列建立 `RowConverter`（用于复合主键前缀裁剪）。
pub fn pk_prefix_converter(
    table: &TableMeta,
    schema: &SchemaRef,
    prefix_len: usize,
) -> Result<RowConverter> {
    let fields = pk_sort_fields(table, schema)?;
    if prefix_len == 0 || prefix_len > fields.len() {
        return Err(Error::internal(format!(
            "非法主键前缀长度 {prefix_len}（主键共 {} 列）",
            fields.len()
        )));
    }
    RowConverter::new(fields.into_iter().take(prefix_len).collect())
        .map_err(|err| Error::internal(format!("主键前缀 RowConverter: {err}")))
}

/// 主键列在表 schema 中的下标（按 `primary_key` 顺序）。
pub fn pk_indices(table: &TableMeta, schema: &SchemaRef) -> Result<Vec<usize>> {
    let mut indices = Vec::with_capacity(table.primary_key.len());
    for column_id in &table.primary_key {
        let position = table
            .columns
            .iter()
            .position(|column| column.id == *column_id)
            .ok_or_else(|| Error::internal(format!("主键列 {} 不在表元数据中", column_id.0)))?;
        let field = schema.field(position);
        let meta_id = field
            .metadata()
            .get(FIELD_ID_META_KEY)
            .and_then(|value| value.parse::<u64>().ok());
        if meta_id != Some(column_id.0) && *field.name() != table.columns[position].name {
            return Err(Error::internal("主键列与 schema 不一致"));
        }
        indices.push(position);
    }
    if indices.is_empty() {
        return Err(Error::invalid_argument("行存表必须声明主键或唯一键列"));
    }
    Ok(indices)
}

fn pk_sort_fields(table: &TableMeta, schema: &SchemaRef) -> Result<Vec<SortField>> {
    pk_indices(table, schema)?
        .into_iter()
        .map(|index| Ok(SortField::new(schema.field(index).data_type().clone())))
        .collect()
}

/// 将批次中的主键列编码为可比较字节串（每行一条）。
pub fn encode_pk_rows(
    converter: &RowConverter,
    batch: &RecordBatch,
    pk_indices: &[usize],
) -> Result<Vec<Vec<u8>>> {
    let columns: Vec<_> = pk_indices
        .iter()
        .map(|&index| batch.column(index).clone())
        .collect();
    let rows = converter
        .convert_columns(&columns)
        .map_err(|err| Error::internal(format!("编码主键: {err}")))?;
    Ok(rows.iter().map(|row| row.as_ref().to_vec()).collect())
}

/// 从仅含主键列的批次编码（点查输入）。
pub fn encode_key_batch(keys: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    let fields = keys
        .schema()
        .fields()
        .iter()
        .map(|field| SortField::new(field.data_type().clone()))
        .collect();
    let converter =
        RowConverter::new(fields).map_err(|err| Error::internal(format!("点查键转换: {err}")))?;
    let rows = converter
        .convert_columns(keys.columns())
        .map_err(|err| Error::internal(format!("点查键编码: {err}")))?;
    Ok(rows.iter().map(|row| row.as_ref().to_vec()).collect())
}

/// 检查主键列是否存在 NULL（PRIMARY KEY 非空约束）。
pub fn reject_null_primary_keys(batch: &RecordBatch, pk_indices: &[usize]) -> Result<()> {
    for &index in pk_indices {
        let column = batch.column(index);
        if column.null_count() > 0 {
            return Err(Error::invalid_argument("PRIMARY KEY 列不能为 NULL"));
        }
    }
    Ok(())
}
