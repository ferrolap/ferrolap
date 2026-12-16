//! Recognize primary-key equality / IN filters for point lookup.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, expr::InList};
use ferrolap_catalog::{KeysType, TableMeta};
use ferrolap_common::{Error, Result};

/// Returns the projected key batch when `filters` are exactly a full primary
/// key equality / IN covering and nothing else.
pub(crate) fn point_lookup_keys(
    table: &TableMeta,
    schema: &SchemaRef,
    filters: &[Expr],
) -> Result<Option<RecordBatch>> {
    if !matches!(
        table.keys_type,
        KeysType::PrimaryKeys | KeysType::UniqueKeys
    ) || table.primary_key.is_empty()
    {
        return Ok(None);
    }
    let pk_indices = table
        .primary_key
        .iter()
        .map(|id| {
            table
                .columns
                .iter()
                .position(|column| column.id == *id)
                .ok_or_else(|| Error::internal(format!("unknown primary key column {}", id.0)))
        })
        .collect::<Result<Vec<_>>>()?;
    let pk_names: Vec<&str> = pk_indices
        .iter()
        .map(|&index| schema.field(index).name().as_str())
        .collect();

    let mut eq: BTreeMap<usize, ScalarValue> = BTreeMap::new();
    let mut in_list: Option<(usize, Vec<ScalarValue>)> = None;

    for filter in filters {
        match classify(filter, &pk_names)? {
            Some(PkPred::Eq { index, value }) => {
                if eq.insert(index, value).is_some() || in_list.is_some() {
                    return Ok(None);
                }
            }
            Some(PkPred::In { index, values }) => {
                if in_list.is_some() || !eq.is_empty() || values.is_empty() {
                    return Ok(None);
                }
                in_list = Some((index, values));
            }
            None => return Ok(None),
        }
    }

    if let Some((index, values)) = in_list {
        // Single-column IN covering the whole primary key.
        if pk_indices.len() != 1 || index != 0 {
            return Ok(None);
        }
        // `IN (NULL)` never matches; repeated keys name the same row once.
        let mut unique: Vec<ScalarValue> = Vec::with_capacity(values.len());
        for value in values {
            if value.is_null() || unique.contains(&value) {
                continue;
            }
            unique.push(value);
        }
        return build_single_column_keys(schema, pk_indices[0], &unique);
    }

    if eq.len() != pk_indices.len() {
        return Ok(None);
    }
    // `pk = NULL` (any key column of a composite key) is unknown: zero keys.
    if eq.values().any(ScalarValue::is_null) {
        return build_empty_keys(schema, &pk_indices);
    }
    let fields = pk_indices
        .iter()
        .map(|&index| schema.field(index).clone())
        .collect::<Vec<_>>();
    let columns = pk_indices
        .iter()
        .enumerate()
        .map(|(pk_ord, &_index)| {
            let value = eq.get(&pk_ord).expect("full pk coverage");
            value.to_array_of_size(1).map_err(|error| {
                Error::invalid_argument(format!("point lookup key literal: {error}"))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map(Some)
        .map_err(|error| Error::invalid_argument(format!("point lookup keys: {error}")))
}

fn build_empty_keys(schema: &SchemaRef, pk_indices: &[usize]) -> Result<Option<RecordBatch>> {
    let fields = pk_indices
        .iter()
        .map(|&index| schema.field(index).clone())
        .collect::<Vec<_>>();
    let columns = fields
        .iter()
        .map(|field| datafusion::arrow::array::new_empty_array(field.data_type()))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map(Some)
        .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")))
}

fn build_single_column_keys(
    schema: &SchemaRef,
    index: usize,
    values: &[ScalarValue],
) -> Result<Option<RecordBatch>> {
    let field = schema.field(index).clone();
    let arrays = values
        .iter()
        .map(|value| {
            value.to_array_of_size(1).map_err(|error| {
                Error::invalid_argument(format!("point lookup key literal: {error}"))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let refs = arrays
        .iter()
        .map(|array| array.as_ref())
        .collect::<Vec<_>>();
    if refs.is_empty() {
        let empty = datafusion::arrow::array::new_empty_array(field.data_type());
        return RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![empty])
            .map(Some)
            .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")));
    }
    let column = datafusion::arrow::compute::concat(&refs)
        .map_err(|error| Error::invalid_argument(format!("point lookup keys: {error}")))?;
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column])
        .map(Some)
        .map_err(|error| Error::invalid_argument(format!("point lookup keys: {error}")))
}

enum PkPred {
    Eq {
        index: usize,
        value: ScalarValue,
    },
    In {
        index: usize,
        values: Vec<ScalarValue>,
    },
}

fn classify(expr: &Expr, pk_names: &[&str]) -> Result<Option<PkPred>> {
    match expr {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) if *op == Operator::Eq => {
            if let (Some(index), Some(value)) = (column_index(left, pk_names), literal(right)) {
                return Ok(Some(PkPred::Eq { index, value }));
            }
            if let (Some(value), Some(index)) = (literal(left), column_index(right, pk_names)) {
                return Ok(Some(PkPred::Eq { index, value }));
            }
            Ok(None)
        }
        Expr::InList(InList {
            expr,
            list,
            negated: false,
        }) => {
            let Some(index) = column_index(expr, pk_names) else {
                return Ok(None);
            };
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                let Some(value) = literal(item) else {
                    return Ok(None);
                };
                values.push(value);
            }
            Ok(Some(PkPred::In { index, values }))
        }
        Expr::Alias(alias) => classify(&alias.expr, pk_names),
        _ => Ok(None),
    }
}

fn column_index(expr: &Expr, pk_names: &[&str]) -> Option<usize> {
    match expr {
        Expr::Column(column) => pk_names
            .iter()
            .position(|name| name.eq_ignore_ascii_case(column.name.as_str())),
        Expr::Alias(alias) => column_index(&alias.expr, pk_names),
        Expr::Cast(cast) => column_index(&cast.expr, pk_names),
        Expr::TryCast(cast) => column_index(&cast.expr, pk_names),
        _ => None,
    }
}

fn literal(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value.clone()),
        Expr::Alias(alias) => literal(&alias.expr),
        Expr::Cast(cast) => literal(&cast.expr),
        Expr::TryCast(cast) => literal(&cast.expr),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::Field;
    use datafusion::prelude::{col, lit};
    use ferrolap_catalog::{ColumnMeta, Orientation, TableMeta};
    use ferrolap_common::{ColumnId, DbId, TableId};
    use ferrolap_types::LogicalType;

    use super::*;

    fn pk_table() -> (TableMeta, SchemaRef) {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(1),
            "t",
            vec![
                ColumnMeta {
                    id: ColumnId(1),
                    name: "id".into(),
                    logical_type: LogicalType::BigInt,
                    nullable: false,
                    comment: None,
                },
                ColumnMeta {
                    id: ColumnId(2),
                    name: "label".into(),
                    logical_type: LogicalType::Varchar { chars: 20 },
                    nullable: true,
                    comment: None,
                },
            ],
        );
        table.keys_type = KeysType::PrimaryKeys;
        table.orientation = Orientation::Row;
        table.primary_key = vec![ColumnId(1)];
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", datafusion::arrow::datatypes::DataType::Int64, false),
            Field::new("label", datafusion::arrow::datatypes::DataType::Utf8, true),
        ]));
        (table, schema)
    }

    #[test]
    fn equality_on_pk_builds_one_key_row() {
        let (table, schema) = pk_table();
        let keys = point_lookup_keys(&table, &schema, &[col("id").eq(lit(7_i64))])
            .unwrap()
            .expect("point lookup");
        assert_eq!(keys.num_rows(), 1);
        assert_eq!(keys.num_columns(), 1);
    }

    #[test]
    fn in_list_on_pk_builds_key_rows() {
        let (table, schema) = pk_table();
        let keys = point_lookup_keys(
            &table,
            &schema,
            &[col("id").in_list(vec![lit(1_i64), lit(2_i64)], false)],
        )
        .unwrap()
        .expect("point lookup");
        assert_eq!(keys.num_rows(), 2);
    }

    #[test]
    fn residual_predicate_rejects_point_lookup() {
        let (table, schema) = pk_table();
        assert!(
            point_lookup_keys(
                &table,
                &schema,
                &[col("id").eq(lit(1_i64)), col("label").eq(lit("x"))]
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn in_list_with_duplicate_keys_is_deduplicated() {
        let (table, schema) = pk_table();
        let keys = point_lookup_keys(
            &table,
            &schema,
            &[col("id").in_list(vec![lit(1_i64), lit(1_i64), lit(2_i64)], false)],
        )
        .unwrap()
        .expect("point lookup");
        assert_eq!(keys.num_rows(), 2);
    }

    #[test]
    fn null_key_predicates_build_empty_key_set() {
        use datafusion::common::ScalarValue;
        let (table, schema) = pk_table();
        let null = || datafusion::logical_expr::lit(ScalarValue::Int64(None));
        let keys = point_lookup_keys(&table, &schema, &[col("id").eq(null())])
            .unwrap()
            .expect("point lookup");
        assert_eq!(keys.num_rows(), 0);
        let keys = point_lookup_keys(&table, &schema, &[col("id").in_list(vec![null()], false)])
            .unwrap()
            .expect("point lookup");
        assert_eq!(keys.num_rows(), 0);
        let keys = point_lookup_keys(
            &table,
            &schema,
            &[col("id").in_list(vec![null(), lit(2_i64)], false)],
        )
        .unwrap()
        .expect("point lookup");
        assert_eq!(keys.num_rows(), 1);
    }
}
