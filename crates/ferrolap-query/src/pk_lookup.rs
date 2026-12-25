//! Recognize primary-key equality / IN filters for point lookup.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{BinaryExpr, Expr, Operator, expr::InList};
use ferrolap_catalog::{KeysType, TableMeta};
use ferrolap_common::{Error, Result};

/// Upper bound on the number of point-lookup keys expanded from `IN` /
/// composite `=` + `IN` predicates. Beyond this, the planner falls back to a
/// scan (`Ok(None)`). Internal only — not a config key.
pub(crate) const MAX_POINT_LOOKUP_KEYS: usize = 10_000;

/// Returns the projected key batch when `filters` cover the full primary key
/// with equality / `IN` predicates.
///
/// Residual non-primary-key predicates are ignored here: `PointLookupExec`
/// fetches candidates by key, and DataFusion's `FilterExec` applies the
/// residual predicates for exact semantics.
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
    let mut contradiction = false;

    let flattened: Vec<&Expr> = filters
        .iter()
        .flat_map(|filter| flatten_and(filter))
        .collect();
    for filter in flattened {
        match classify(filter, &pk_names)? {
            Some(PkPred::Eq { index, value }) => {
                if let Some((_, _)) = &in_list
                    && in_list.as_ref().is_some_and(|(in_idx, _)| *in_idx == index)
                {
                    // Same column covered by both `=` and `IN` — not a supported shape.
                    return Ok(None);
                }
                if let Some(prev) = eq.get(&index) {
                    if prev != &value {
                        contradiction = true;
                    }
                } else {
                    eq.insert(index, value);
                }
            }
            Some(PkPred::In { index, values }) => {
                if in_list.is_some() || eq.contains_key(&index) || values.is_empty() {
                    return Ok(None);
                }
                in_list = Some((index, values));
            }
            // Residual (non-PK) predicate: keep extracting PK coverage.
            None => {}
        }
    }

    if contradiction {
        return build_empty_keys(schema, &pk_indices);
    }

    if let Some((index, values)) = in_list {
        let mut unique: Vec<ScalarValue> = Vec::with_capacity(values.len());
        for value in values {
            if value.is_null() || unique.contains(&value) {
                continue;
            }
            unique.push(value);
        }

        // Single-column primary key: `pk IN (...)`.
        if pk_indices.len() == 1 {
            if index != 0 {
                return Ok(None);
            }
            if unique.len() > MAX_POINT_LOOKUP_KEYS {
                return Ok(None);
            }
            return build_single_column_keys(schema, pk_indices[0], &unique);
        }

        // Composite: all other PK columns equal, one column `IN`.
        if eq.len() + 1 != pk_indices.len() {
            return Ok(None);
        }
        for pk_ord in 0..pk_indices.len() {
            if pk_ord == index {
                continue;
            }
            if !eq.contains_key(&pk_ord) {
                return Ok(None);
            }
        }
        if eq.values().any(ScalarValue::is_null) {
            return build_empty_keys(schema, &pk_indices);
        }
        if unique.len() > MAX_POINT_LOOKUP_KEYS {
            return Ok(None);
        }
        return build_composite_in_keys(schema, &pk_indices, &eq, index, &unique);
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

fn build_composite_in_keys(
    schema: &SchemaRef,
    pk_indices: &[usize],
    eq: &BTreeMap<usize, ScalarValue>,
    in_index: usize,
    in_values: &[ScalarValue],
) -> Result<Option<RecordBatch>> {
    let fields = pk_indices
        .iter()
        .map(|&index| schema.field(index).clone())
        .collect::<Vec<_>>();
    if in_values.is_empty() {
        return build_empty_keys(schema, pk_indices);
    }
    let mut columns: Vec<datafusion::arrow::array::ArrayRef> = Vec::with_capacity(pk_indices.len());
    for (pk_ord, &_schema_index) in pk_indices.iter().enumerate() {
        let field = &fields[pk_ord];
        let arrays = if pk_ord == in_index {
            in_values
                .iter()
                .map(|value| {
                    value.to_array_of_size(1).map_err(|error| {
                        Error::invalid_argument(format!("point lookup key literal: {error}"))
                    })
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            let value = eq.get(&pk_ord).expect("eq coverage for non-IN pk col");
            (0..in_values.len())
                .map(|_| {
                    value.to_array_of_size(1).map_err(|error| {
                        Error::invalid_argument(format!("point lookup key literal: {error}"))
                    })
                })
                .collect::<Result<Vec<_>>>()?
        };
        let refs = arrays
            .iter()
            .map(|array| array.as_ref())
            .collect::<Vec<_>>();
        let column = datafusion::arrow::compute::concat(&refs)
            .map_err(|error| Error::invalid_argument(format!("point lookup keys: {error}")))?;
        // Keep field nullability; concat already matches the type.
        let _ = field;
        columns.push(column);
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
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

fn flatten_and(expr: &Expr) -> Vec<&Expr> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) => {
            let mut out = flatten_and(left);
            out.extend(flatten_and(right));
            out
        }
        Expr::Alias(alias) => flatten_and(&alias.expr),
        other => vec![other],
    }
}

/// Whether `expr` (or every conjunct) is a primary-key equality / `IN` that
/// point lookup understands. Used so DataFusion still pushes those filters to
/// `scan` even when storage IR conversion rejects them (e.g. `IN` with NULL).
pub(crate) fn is_point_lookup_pk_filter(
    table: &TableMeta,
    schema: &SchemaRef,
    expr: &Expr,
) -> bool {
    if !matches!(
        table.keys_type,
        KeysType::PrimaryKeys | KeysType::UniqueKeys
    ) || table.primary_key.is_empty()
    {
        return false;
    }
    let Ok(pk_indices) = table
        .primary_key
        .iter()
        .map(|id| {
            table
                .columns
                .iter()
                .position(|column| column.id == *id)
                .ok_or(())
        })
        .collect::<std::result::Result<Vec<_>, _>>()
    else {
        return false;
    };
    let pk_names: Vec<&str> = pk_indices
        .iter()
        .map(|&index| schema.field(index).name().as_str())
        .collect();
    flatten_and(expr)
        .into_iter()
        .all(|part| matches!(classify(part, &pk_names), Ok(Some(_))))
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

    fn composite_pk_table() -> (TableMeta, SchemaRef) {
        let mut table = TableMeta::duplicate_column(
            TableId(2),
            DbId(1),
            "t",
            vec![
                ColumnMeta {
                    id: ColumnId(1),
                    name: "tenant_id".into(),
                    logical_type: LogicalType::BigInt,
                    nullable: false,
                    comment: None,
                },
                ColumnMeta {
                    id: ColumnId(2),
                    name: "order_id".into(),
                    logical_type: LogicalType::BigInt,
                    nullable: false,
                    comment: None,
                },
                ColumnMeta {
                    id: ColumnId(3),
                    name: "label".into(),
                    logical_type: LogicalType::Varchar { chars: 20 },
                    nullable: true,
                    comment: None,
                },
            ],
        );
        table.keys_type = KeysType::PrimaryKeys;
        table.orientation = Orientation::Row;
        table.primary_key = vec![ColumnId(1), ColumnId(2)];
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "tenant_id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
            Field::new(
                "order_id",
                datafusion::arrow::datatypes::DataType::Int64,
                false,
            ),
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
    fn residual_predicate_still_point_looks_up() {
        let (table, schema) = pk_table();
        let keys = point_lookup_keys(
            &table,
            &schema,
            &[col("id").eq(lit(1_i64)), col("label").eq(lit("x"))],
        )
        .unwrap()
        .expect("point lookup with residual");
        assert_eq!(keys.num_rows(), 1);
    }

    #[test]
    fn contradictory_equality_builds_empty_key_set() {
        let (table, schema) = pk_table();
        let keys = point_lookup_keys(
            &table,
            &schema,
            &[col("id").eq(lit(1_i64)), col("id").eq(lit(2_i64))],
        )
        .unwrap()
        .expect("contradiction short-circuits to empty keys");
        assert_eq!(keys.num_rows(), 0);
    }

    #[test]
    fn composite_eq_plus_in_expands_keys() {
        let (table, schema) = composite_pk_table();
        let keys = point_lookup_keys(
            &table,
            &schema,
            &[
                col("tenant_id").eq(lit(1_i64)),
                col("order_id").in_list(vec![lit(10_i64), lit(20_i64), lit(10_i64)], false),
            ],
        )
        .unwrap()
        .expect("composite point lookup");
        assert_eq!(keys.num_rows(), 2);
        assert_eq!(keys.num_columns(), 2);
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
