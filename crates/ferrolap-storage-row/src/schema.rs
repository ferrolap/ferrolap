//! 表元数据 → Arrow schema（带 field id）。

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{Field, Schema, SchemaRef};
use ferrolap_catalog::TableMeta;

use crate::keys::FIELD_ID_META_KEY;

/// 由 `TableMeta` 构造带 `PARQUET:field_id` 的 Arrow schema。
pub fn schema_of(table: &TableMeta) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|column| {
                Field::new(column.name.clone(), column.arrow_type(), column.nullable).with_metadata(
                    HashMap::from([(FIELD_ID_META_KEY.to_owned(), column.id.0.to_string())]),
                )
            })
            .collect::<Vec<_>>(),
    ))
}
