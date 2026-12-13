//! 按 Parquet field id（`ColumnId`）对齐文件 schema 与表 schema 的适配器（O8 / S12）。
//!
//! DataFusion 默认的 [`DefaultPhysicalExprAdapterFactory`] 按列名匹配。Ferrolap
//! 从 MVP 写入起就在每个字段上打 [`PARQUET_FIELD_ID_META_KEY`]（值 = `ColumnId`），
//! 因此本工厂在文件 schema 带有该元数据时，按 field id 把逻辑列解析到物理列，
//! 并在改写后的 [`Column`] 上保留**物理列名**（Parquet 读路径会按名回查文件
//! schema）。缺的列一律补 NULL（含不可空逻辑列）。文件没有任何 field id 时直接走默认按列名匹配。

use std::sync::Arc;

use datafusion::arrow::datatypes::{Field, SchemaRef};
use datafusion::common::metadata::FieldMetadata;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{Result, ScalarValue};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{CastExpr, Column, Literal};
use datafusion::physical_expr_adapter::{
    DefaultPhysicalExprAdapterFactory, PhysicalExprAdapter, PhysicalExprAdapterFactory,
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// 按 `PARQUET_FIELD_ID_META_KEY` 对齐的 [`PhysicalExprAdapterFactory`]。
///
/// 安装在列存 [`crate::build_parquet_exec`] 的 `FileScanConfig` 上。
#[derive(Debug)]
pub struct FieldIdPhysicalExprAdapterFactory;

impl PhysicalExprAdapterFactory for FieldIdPhysicalExprAdapterFactory {
    fn create(
        &self,
        logical_file_schema: SchemaRef,
        physical_file_schema: SchemaRef,
    ) -> Result<Arc<dyn PhysicalExprAdapter>> {
        let physical_has_field_ids = physical_file_schema
            .fields()
            .iter()
            .any(|field| field.metadata().contains_key(PARQUET_FIELD_ID_META_KEY));
        if !physical_has_field_ids {
            return DefaultPhysicalExprAdapterFactory
                .create(logical_file_schema, physical_file_schema);
        }

        Ok(Arc::new(FieldIdPhysicalExprAdapter {
            logical_file_schema,
            physical_file_schema,
        }))
    }
}

#[derive(Debug)]
struct FieldIdPhysicalExprAdapter {
    logical_file_schema: SchemaRef,
    physical_file_schema: SchemaRef,
}

impl PhysicalExprAdapter for FieldIdPhysicalExprAdapter {
    fn rewrite(&self, expr: Arc<dyn PhysicalExpr>) -> Result<Arc<dyn PhysicalExpr>> {
        let logical = Arc::clone(&self.logical_file_schema);
        let physical = Arc::clone(&self.physical_file_schema);
        expr.transform(|expr| rewrite_column(expr, &logical, &physical))
            .data()
    }
}

fn rewrite_column(
    expr: Arc<dyn PhysicalExpr>,
    logical: &SchemaRef,
    physical: &SchemaRef,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    let Some(column) = expr.downcast_ref::<Column>() else {
        return Ok(Transformed::no(expr));
    };

    let logical_field = match logical.field_with_name(column.name()) {
        Ok(field) => field,
        Err(err) => {
            // 与默认适配器一致：逻辑 schema 没有但物理有时，仍可用物理列。
            if physical.field_with_name(column.name()).is_ok() {
                return Ok(Transformed::no(expr));
            }
            return Err(err.into());
        }
    };

    let Some((physical_index, physical_field)) =
        resolve_physical_by_field_id(logical_field, physical)
    else {
        // 裁定：文件缺少逻辑列的 field id 时一律读成 NULL，包括不可空列。
        let null_value = ScalarValue::Null.cast_to(logical_field.data_type())?;
        return Ok(Transformed::yes(Arc::new(Literal::new_with_metadata(
            null_value,
            Some(FieldMetadata::from(logical_field)),
        ))));
    };

    // 必须用物理列名：Parquet projection_read_plan 会按名回查文件 schema。
    let resolved = Column::new(physical_field.name(), physical_index);
    if logical_field == physical_field.as_ref() {
        if resolved.index() == column.index() && resolved.name() == column.name() {
            return Ok(Transformed::no(expr));
        }
        return Ok(Transformed::yes(Arc::new(resolved)));
    }

    Ok(Transformed::yes(Arc::new(CastExpr::new_with_target_field(
        Arc::new(resolved),
        Arc::new(logical_field.clone()),
        None,
    ))))
}

/// 优先按 field id 对齐；逻辑列没有 id 时回退按列名。
fn resolve_physical_by_field_id(
    logical_field: &Field,
    physical: &SchemaRef,
) -> Option<(usize, Arc<Field>)> {
    if let Some(field_id) = logical_field.metadata().get(PARQUET_FIELD_ID_META_KEY) {
        for (index, field) in physical.fields().iter().enumerate() {
            if field.metadata().get(PARQUET_FIELD_ID_META_KEY) == Some(field_id) {
                return Some((index, Arc::clone(field)));
            }
        }
        return None;
    }

    let index = physical.index_of(logical_field.name()).ok()?;
    Some((index, Arc::new(physical.field(index).clone())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use datafusion::arrow::array::{Array, ArrayRef, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::physical_expr_adapter::BatchAdapterFactory;

    fn field(name: &str, data_type: DataType, nullable: bool, field_id: Option<i32>) -> Field {
        let field = Field::new(name, data_type, nullable);
        match field_id {
            Some(id) => field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_owned(),
                id.to_string(),
            )])),
            None => field,
        }
    }

    fn column_index(expr: &Arc<dyn PhysicalExpr>) -> usize {
        expr.downcast_ref::<Column>()
            .expect("expected Column")
            .index()
    }

    fn column_name(expr: &Arc<dyn PhysicalExpr>) -> String {
        expr.downcast_ref::<Column>()
            .expect("expected Column")
            .name()
            .to_owned()
    }

    fn literal_value(expr: &Arc<dyn PhysicalExpr>) -> ScalarValue {
        expr.downcast_ref::<Literal>()
            .expect("expected Literal")
            .value()
            .clone()
    }

    fn unwrap_column(expr: Arc<dyn PhysicalExpr>) -> Arc<dyn PhysicalExpr> {
        expr.downcast_ref::<CastExpr>()
            .map(|cast| Arc::clone(&cast.expr))
            .unwrap_or(expr)
    }

    #[test]
    fn missing_non_nullable_column_rewrites_to_null_literal() {
        let logical = Arc::new(Schema::new(vec![
            field("id", DataType::Int64, false, Some(1)),
            field("extra", DataType::Int64, false, Some(2)),
        ]));
        let physical = Arc::new(Schema::new(vec![field(
            "id",
            DataType::Int64,
            false,
            Some(1),
        )]));
        let adapter = FieldIdPhysicalExprAdapterFactory
            .create(Arc::clone(&logical), Arc::clone(&physical))
            .unwrap();
        let rewritten = adapter.rewrite(Arc::new(Column::new("extra", 1))).unwrap();
        assert_eq!(literal_value(&rewritten), ScalarValue::Int64(None));
    }

    #[test]
    fn missing_nullable_column_rewrites_to_null_literal() {
        let logical = Arc::new(Schema::new(vec![
            field("id", DataType::Int64, true, Some(1)),
            field("extra", DataType::Utf8, true, Some(2)),
        ]));
        let physical = Arc::new(Schema::new(vec![field(
            "id",
            DataType::Int64,
            true,
            Some(1),
        )]));
        let adapter = FieldIdPhysicalExprAdapterFactory
            .create(Arc::clone(&logical), Arc::clone(&physical))
            .unwrap();
        let rewritten = adapter.rewrite(Arc::new(Column::new("extra", 1))).unwrap();
        assert_eq!(literal_value(&rewritten), ScalarValue::Utf8(None));
    }

    #[test]
    fn field_id_alignment_uses_physical_column_name() {
        let logical = Arc::new(Schema::new(vec![
            field("renamed_id", DataType::Int64, true, Some(1)),
            field("renamed_name", DataType::Utf8, true, Some(2)),
        ]));
        let physical = Arc::new(Schema::new(vec![
            field("id", DataType::Int64, true, Some(1)),
            field("name", DataType::Utf8, true, Some(2)),
        ]));
        let adapter = FieldIdPhysicalExprAdapterFactory
            .create(Arc::clone(&logical), Arc::clone(&physical))
            .unwrap();

        let id_col = unwrap_column(
            adapter
                .rewrite(Arc::new(Column::new("renamed_id", 0)))
                .unwrap(),
        );
        assert_eq!(column_index(&id_col), 0);
        assert_eq!(column_name(&id_col), "id");

        let name_col = unwrap_column(
            adapter
                .rewrite(Arc::new(Column::new("renamed_name", 1)))
                .unwrap(),
        );
        assert_eq!(column_index(&name_col), 1);
        assert_eq!(column_name(&name_col), "name");
    }

    #[test]
    fn crossed_names_follow_field_id_not_name() {
        let logical = Arc::new(Schema::new(vec![
            field("a", DataType::Int64, true, Some(1)),
            field("b", DataType::Int64, true, Some(2)),
        ]));
        let physical = Arc::new(Schema::new(vec![
            field("a", DataType::Int64, true, Some(2)),
            field("b", DataType::Int64, true, Some(1)),
        ]));
        let adapter = FieldIdPhysicalExprAdapterFactory
            .create(Arc::clone(&logical), Arc::clone(&physical))
            .unwrap();

        let a = unwrap_column(adapter.rewrite(Arc::new(Column::new("a", 0))).unwrap());
        let b = unwrap_column(adapter.rewrite(Arc::new(Column::new("b", 1))).unwrap());
        assert_eq!(column_index(&a), 1);
        assert_eq!(column_name(&a), "b");
        assert_eq!(column_index(&b), 0);
        assert_eq!(column_name(&b), "a");
    }

    #[test]
    fn files_without_field_ids_match_by_name() {
        let logical = Arc::new(Schema::new(vec![
            field("id", DataType::Int64, true, Some(1)),
            field("name", DataType::Utf8, true, Some(2)),
        ]));
        let physical = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let factory = BatchAdapterFactory::new(Arc::clone(&logical))
            .with_adapter_factory(Arc::new(FieldIdPhysicalExprAdapterFactory));
        let adapter = factory.make_adapter(&physical).unwrap();
        let batch = RecordBatch::try_new(
            Arc::clone(&physical),
            vec![
                Arc::new(Int64Array::from(vec![Some(3)])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("x")])) as ArrayRef,
            ],
        )
        .unwrap();
        let adapted = adapter.adapt_batch(&batch).unwrap();
        assert_eq!(
            adapted
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(
            adapted
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "x"
        );
    }

    #[test]
    fn batch_adapter_fills_missing_column_and_follows_field_id() {
        let logical = Arc::new(Schema::new(vec![
            field("renamed", DataType::Int64, true, Some(1)),
            field("extra", DataType::Utf8, true, Some(2)),
        ]));
        let physical = Arc::new(Schema::new(vec![field(
            "original",
            DataType::Int64,
            true,
            Some(1),
        )]));
        let factory = BatchAdapterFactory::new(Arc::clone(&logical))
            .with_adapter_factory(Arc::new(FieldIdPhysicalExprAdapterFactory));
        let adapter = factory.make_adapter(&physical).unwrap();
        let batch = RecordBatch::try_new(
            Arc::clone(&physical),
            vec![Arc::new(Int64Array::from(vec![Some(7), Some(8)])) as ArrayRef],
        )
        .unwrap();
        let adapted = adapter.adapt_batch(&batch).unwrap();
        assert_eq!(adapted.num_columns(), 2);
        assert_eq!(
            adapted
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[7, 8]
        );
        let extra = adapted
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(Array::is_null(extra, 0));
        assert!(Array::is_null(extra, 1));
    }
}
