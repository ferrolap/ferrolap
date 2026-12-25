//! Primary-key UPDATE / DELETE / REPLACE INTO for row tables (S1-B / S1-E9).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef};

use ferrolap_catalog::{
    AbortReason, BeginTxn, CatalogStore, KeysType, Orientation, ReadOptions, TableMeta, TxnKind,
    TxnManager, table_head_key,
};
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::QueryContext;
use ferrolap_storage_api::{CommitOutcome, decode_table_head, ensure_table_write};
use sqlparser::ast::{
    Assignment, Delete, Expr as SqlExpr, FromTable, Insert, ObjectName, ObjectNamePart, SetExpr,
    TableFactor, TableObject, Update, Value, ValueWithSpan,
};
use tokio::time::Instant;

use super::{EmbeddedSession, run_cancellable};

impl EmbeddedSession<'_> {
    pub(super) async fn update(
        &self,
        update: Update,
        mut ctx: QueryContext,
    ) -> Result<QueryOutput> {
        let current = self.state.database.lock().unwrap().clone();
        let (db, name) = resolve_update_target(&update, current.as_deref())?;
        self.mutate_by_pk(
            db,
            name,
            TxnKind::Upsert,
            true,
            &mut ctx,
            |table, schema| build_update_batches(table, schema, &update),
        )
        .await
    }

    /// S1-E9: `REPLACE INTO` true UPSERT for primary-key / unique-key row tables.
    pub(super) async fn replace_into(
        &self,
        insert: Insert,
        mut ctx: QueryContext,
    ) -> Result<QueryOutput> {
        let current = self.state.database.lock().unwrap().clone();
        let (db, name) = resolve_replace_target(&insert, current.as_deref())?;
        self.mutate_by_pk(
            db,
            name,
            TxnKind::Upsert,
            false,
            &mut ctx,
            |table, schema| build_replace_batches(table, schema, &insert),
        )
        .await
    }

    pub(super) async fn delete(
        &self,
        delete: Delete,
        mut ctx: QueryContext,
    ) -> Result<QueryOutput> {
        let current = self.state.database.lock().unwrap().clone();
        let (db, name) = resolve_delete_target(&delete, current.as_deref())?;
        self.mutate_by_pk(
            db,
            name,
            TxnKind::Delete,
            false,
            &mut ctx,
            |table, schema| build_delete_batches(table, schema, &delete),
        )
        .await
    }

    async fn mutate_by_pk(
        &self,
        db: String,
        name: String,
        kind: TxnKind,
        existing_only: bool,
        ctx: &mut QueryContext,
        build: impl FnOnce(&TableMeta, &SchemaRef) -> Result<(RecordBatch, RecordBatch)>,
    ) -> Result<QueryOutput> {
        let engine = self.engine;
        let deadline = Instant::from_std(ctx.deadline.expect("statement deadline"));
        let cancel = ctx.cancel.clone();

        let prepared = run_cancellable(cancel.clone(), deadline, async {
            let database = engine.database(&db).await?;
            let table = engine
                .catalog
                .table_by_name(database.id, &name)
                .await?
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::TableNotFound,
                        format!("table '{db}.{name}' not found"),
                    )
                })?;
            ensure_pk_dml_table(&table)?;
            ensure_table_write(&table)?;
            let now = Instant::now();
            let timeout = deadline
                .saturating_duration_since(now)
                .min(engine.txn_timeout);
            let request = BeginTxn {
                db: database.id,
                tables: vec![table.id],
                kind,
                label: None,
                timeout,
                ext: Default::default(),
            };
            let handle = engine.transactions.begin(request).await?;
            let table_handle = engine.format.open(&table, engine.objects.clone())?;
            Ok((table, table_handle, handle, now + timeout))
        })
        .await;

        let (table, table_handle, txn_handle, deadline) = match prepared {
            Ok(value) => value,
            Err(error) => return Err(error),
        };
        ctx.deadline = Some(deadline.into_std());

        let mut abort_on_drop = Some(txn_handle);
        let result = run_cancellable(cancel.clone(), deadline, async {
            let schema = ferrolap_query::table_schema(&table);
            let (upserts, deletes) = build(&table, &schema)?;
            // `WHERE pk = NULL` never matches: no keys were built, nothing changes.
            if upserts.num_rows() == 0 && deletes.num_rows() == 0 {
                return Ok(affected_output(0));
            }
            let row_store = table_handle.row_store().ok_or_else(|| {
                Error::unsupported("row store is required for primary-key UPDATE/DELETE/REPLACE")
            })?;
            // UPDATE is not an UPSERT: only rewrite keys that are visible now.
            // REPLACE INTO keeps existing_only=false so missing keys are inserted.
            let (upserts, update_matches) = if existing_only {
                let keys = project_pk_columns(&table, &upserts)?;
                let raw = engine
                    .metadata
                    .get(table_head_key(table.id).as_slice(), ReadOptions::default())
                    .await
                    .map_err(|error| {
                        Error::internal(format!("could not read table head for UPDATE: {error}"))
                    })?
                    .ok_or_else(|| {
                        Error::new(
                            ErrorKind::TableNotFound,
                            format!("table '{}' not found", table.name),
                        )
                    })?;
                let head = decode_table_head(&raw)?;
                let snapshot = table_handle.load_snapshot(&head).await?;
                let projection = (0..keys.num_columns()).collect::<Vec<_>>();
                let (_, found) = row_store
                    .point_lookup()
                    .lookup(&keys, snapshot.as_ref(), &projection)
                    .await?;
                let matches = (0..found.len()).filter(|&i| found.value(i)).count();
                if matches == 0 {
                    return Ok(affected_output(0));
                }
                (upserts, Some(matches as u64))
            } else {
                (upserts, None)
            };
            let pending = row_store
                .apply(
                    abort_on_drop.as_ref().expect("open DML transaction").txn(),
                    &upserts,
                    &deletes,
                )
                .await?;
            let affected = update_matches.unwrap_or(pending.stats.rows);
            match engine
                .committer
                .commit_with_check(
                    table.id,
                    pending,
                    engine
                        .transactions
                        .commit_extras(abort_on_drop.as_ref().expect("open DML transaction")),
                    &|| {
                        if Instant::now() >= deadline {
                            return Err(Error::new(
                                ErrorKind::Timeout,
                                "query execution timed out",
                            ));
                        }
                        if cancel.is_cancelled() {
                            return Err(Error::new(ErrorKind::Cancelled, "query cancelled"));
                        }
                        Ok(())
                    },
                )
                .await?
            {
                CommitOutcome::Committed(committed) => {
                    let handle = abort_on_drop.take().expect("open DML transaction");
                    engine
                        .transactions
                        .on_committed(handle, &(&committed).into());
                    Ok(affected_output(affected))
                }
                CommitOutcome::PreconditionFailed { .. } => {
                    Err(Error::conflict("DML precondition failed"))
                }
            }
        })
        .await;

        if let Some(handle) = abort_on_drop.take() {
            let message = match &result {
                Ok(_) => "DML aborted",
                Err(error) => error.message(),
            };
            let _ = engine
                .transactions
                .abort(
                    handle,
                    AbortReason {
                        message: message.to_owned(),
                    },
                )
                .await;
        }
        result
    }
}

fn affected_output(rows: u64) -> QueryOutput {
    QueryOutput::Affected {
        rows,
        last_insert_id: None,
        warnings: 0,
    }
}

/// Project the primary-key columns (in key order) out of a full-schema batch.
fn project_pk_columns(table: &TableMeta, batch: &RecordBatch) -> Result<RecordBatch> {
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
    let fields = pk_indices
        .iter()
        .map(|&index| batch.schema().field(index).clone())
        .collect::<Vec<_>>();
    let columns = pk_indices
        .iter()
        .map(|&index| Arc::clone(batch.column(index)))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| Error::internal(format!("UPDATE keys: {error}")))
}

/// A SQL literal accepted by primary-key UPDATE / DELETE / REPLACE INTO.
///
/// Numbers keep the type the INSERT planner gives them: integers that fit
/// `i64` are `Int64`, larger unsigned integers are `UInt64`, and every other
/// numeric literal (decimals, exponents) is `Float64`. Conversion to the
/// column type then uses the same Arrow cast as INSERT (see [`lit_to_array`]).
#[derive(Clone, Debug)]
enum Lit {
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    Bool(bool),
    Null,
}

/// Convert one literal to `len` copies of the column type.
///
/// The literal is first materialised in its own Arrow type and then cast to
/// the column type with `safe = false`, which is what the INSERT planner does
/// when it casts VALUES columns to the target table schema. Values INSERT
/// rejects (out-of-range integers, invalid dates, incompatible types) are
/// therefore rejected here as well, with `InvalidArgument` (1210).
fn lit_to_array(lit: &Lit, data_type: &arrow::datatypes::DataType, len: usize) -> Result<ArrayRef> {
    use arrow::array::{
        BinaryArray, BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array,
        new_null_array,
    };
    use arrow::compute::CastOptions;
    use arrow::datatypes::DataType;
    let source: ArrayRef = match lit {
        Lit::Null => return Ok(new_null_array(data_type, len)),
        Lit::Int64(v) => Arc::new(Int64Array::from(vec![*v; len])),
        Lit::UInt64(v) => Arc::new(UInt64Array::from(vec![*v; len])),
        Lit::Float64(v) => Arc::new(Float64Array::from(vec![*v; len])),
        Lit::Utf8(text) => Arc::new(StringArray::from(vec![text.as_str(); len])),
        Lit::Binary(bytes) => Arc::new(BinaryArray::from(vec![bytes.as_slice(); len])),
        Lit::Bool(flag) => Arc::new(BooleanArray::from(vec![*flag; len])),
    };
    if source.data_type() == data_type {
        return Ok(source);
    }
    // Keep the previous message for integers that do not fit INT.
    if let (Lit::Int64(v), DataType::Int32) = (lit, data_type)
        && i32::try_from(*v).is_err()
    {
        return Err(Error::invalid_argument(format!(
            "integer literal {v} does not fit INT"
        )));
    }
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    arrow::compute::cast_with_options(source.as_ref(), data_type, &options).map_err(|error| {
        Error::invalid_argument(format!(
            "cannot convert literal to column type {data_type:?}: {error}"
        ))
    })
}

impl Lit {
    fn to_array(&self, data_type: &arrow::datatypes::DataType, len: usize) -> Result<ArrayRef> {
        lit_to_array(self, data_type, len)
    }
}

fn resolve_replace_target(insert: &Insert, current: Option<&str>) -> Result<(String, String)> {
    let TableObject::TableName(name) = &insert.table else {
        return Err(Error::unsupported(
            "REPLACE INTO requires a named target table",
        ));
    };
    resolve_name(name, current)
}

fn build_replace_batches(
    table: &TableMeta,
    schema: &SchemaRef,
    insert: &Insert,
) -> Result<(RecordBatch, RecordBatch)> {
    ensure_pk_dml_table(table)?;
    if insert.source.as_ref().is_some_and(|query| {
        let mut body = query.body.as_ref();
        while let SetExpr::Query(inner) = body {
            body = inner.body.as_ref();
        }
        !matches!(body, SetExpr::Values(_))
    }) {
        return Err(Error::unsupported(
            "REPLACE INTO ... SELECT is unsupported in this slice",
        ));
    }
    let Some(query) = insert.source.as_ref() else {
        return Err(Error::unsupported(
            "REPLACE INTO requires VALUES in this slice",
        ));
    };
    let mut body = query.body.as_ref();
    while let SetExpr::Query(inner) = body {
        body = inner.body.as_ref();
    }
    let SetExpr::Values(values) = body else {
        return Err(Error::unsupported(
            "REPLACE INTO requires VALUES in this slice",
        ));
    };
    if values.rows.is_empty() {
        let empty = RecordBatch::new_empty(Arc::clone(schema));
        return Ok((empty.clone(), empty));
    }

    let col_indices = replace_column_indices(table, &insert.columns)?;
    let mut row_lits: Vec<Vec<Lit>> = Vec::with_capacity(values.rows.len());
    for row in &values.rows {
        if row.len() != col_indices.len() {
            return Err(Error::invalid_argument(format!(
                "REPLACE INTO expected {} value(s) per row, got {}",
                col_indices.len(),
                row.len()
            )));
        }
        let mut full = vec![None; table.columns.len()];
        for (supplied, &col_idx) in row.iter().zip(col_indices.iter()) {
            let lit = sql_literal(supplied)?.ok_or_else(|| {
                Error::invalid_argument("REPLACE INTO VALUES supports literals only".to_string())
            })?;
            full[col_idx] = Some(lit);
        }
        let mut materialized = Vec::with_capacity(table.columns.len());
        for (idx, column) in table.columns.iter().enumerate() {
            match &full[idx] {
                Some(lit) => {
                    if matches!(lit, Lit::Null) && !column.nullable {
                        return Err(Error::invalid_argument(format!(
                            "REPLACE INTO requires a value for NOT NULL column '{}'",
                            column.name
                        )));
                    }
                    materialized.push(lit.clone());
                }
                None => {
                    if table.primary_key.contains(&column.id) {
                        return Err(Error::invalid_argument(format!(
                            "REPLACE INTO requires primary-key column '{}'",
                            column.name
                        )));
                    }
                    if !column.nullable {
                        return Err(Error::invalid_argument(format!(
                            "REPLACE INTO requires a value for NOT NULL column '{}'",
                            column.name
                        )));
                    }
                    materialized.push(Lit::Null);
                }
            }
        }
        row_lits.push(materialized);
    }

    let n = row_lits.len();
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let lits: Vec<&Lit> = row_lits.iter().map(|row| &row[col_idx]).collect();
        columns.push(lits_to_array(&lits, field.data_type(), n)?);
    }
    let rows = RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|error| Error::invalid_argument(format!("REPLACE INTO row: {error}")))?;
    // Same-statement duplicate primary keys: keep the last row, compared on the
    // converted key values so that e.g. `1` and `'1'` name the same INT key.
    let upserts = dedup_replace_rows(table, rows)?;
    let deletes = RecordBatch::new_empty(Arc::clone(schema));
    Ok((upserts, deletes))
}

fn replace_column_indices(table: &TableMeta, columns: &[ObjectName]) -> Result<Vec<usize>> {
    if columns.is_empty() {
        return Ok((0..table.columns.len()).collect());
    }
    let mut supplied = vec![false; table.columns.len()];
    let mut indices = Vec::with_capacity(columns.len());
    for name in columns {
        let ident = match name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] => ident,
            _ => {
                return Err(Error::invalid_argument(
                    "expected an unqualified REPLACE INTO column name",
                ));
            }
        };
        let (index, column) = table
            .columns
            .iter()
            .enumerate()
            .find(|(_, column)| column.name.eq_ignore_ascii_case(ident.value.as_str()))
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ColumnNotFound,
                    format!("REPLACE INTO column '{}' not found", ident.value),
                )
            })?;
        if std::mem::replace(&mut supplied[index], true) {
            return Err(Error::invalid_argument(format!(
                "duplicate REPLACE INTO column '{}'",
                column.name
            )));
        }
        indices.push(index);
    }
    Ok(indices)
}

/// Keep the last row for each primary key inside one REPLACE INTO statement.
fn dedup_replace_rows(table: &TableMeta, batch: RecordBatch) -> Result<RecordBatch> {
    use arrow::array::UInt32Array;
    use arrow::row::{RowConverter, SortField};
    if batch.num_rows() <= 1 {
        return Ok(batch);
    }
    let keys = project_pk_columns(table, &batch)?;
    let converter = RowConverter::new(
        keys.schema()
            .fields()
            .iter()
            .map(|field| SortField::new(field.data_type().clone()))
            .collect(),
    )
    .map_err(|error| Error::internal(format!("REPLACE INTO keys: {error}")))?;
    let encoded = converter
        .convert_columns(keys.columns())
        .map_err(|error| Error::internal(format!("REPLACE INTO keys: {error}")))?;
    let mut order: Vec<u32> = Vec::with_capacity(batch.num_rows());
    let mut seen: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    for index in 0..batch.num_rows() {
        let key = encoded.row(index).as_ref().to_vec();
        if let Some(&position) = seen.get(&key) {
            order[position] = index as u32;
        } else {
            seen.insert(key, order.len());
            order.push(index as u32);
        }
    }
    if order.len() == batch.num_rows() {
        return Ok(batch);
    }
    let indices = UInt32Array::from(order);
    let columns = batch
        .columns()
        .iter()
        .map(|column| {
            arrow::compute::take(column.as_ref(), &indices, None)
                .map_err(|error| Error::internal(format!("REPLACE INTO rows: {error}")))
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(batch.schema(), columns)
        .map_err(|error| Error::internal(format!("REPLACE INTO rows: {error}")))
}

fn lits_to_array(
    lits: &[&Lit],
    data_type: &arrow::datatypes::DataType,
    len: usize,
) -> Result<ArrayRef> {
    assert_eq!(lits.len(), len);
    if lits.is_empty() {
        return Ok(arrow::array::new_empty_array(data_type));
    }
    let arrays = lits
        .iter()
        .map(|lit| lit_to_array(lit, data_type, 1))
        .collect::<Result<Vec<_>>>()?;
    let refs = arrays
        .iter()
        .map(|array| array.as_ref())
        .collect::<Vec<_>>();
    arrow::compute::concat(&refs)
        .map_err(|error| Error::invalid_argument(format!("REPLACE INTO row: {error}")))
}

fn ensure_pk_dml_table(table: &TableMeta) -> Result<()> {
    if table.orientation != Orientation::Row {
        return Err(Error::unsupported(
            "UPDATE/DELETE/REPLACE by primary key requires orientation=row",
        ));
    }
    if !matches!(
        table.keys_type,
        KeysType::PrimaryKeys | KeysType::UniqueKeys
    ) || table.primary_key.is_empty()
    {
        return Err(Error::unsupported(
            "UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table",
        ));
    }
    Ok(())
}

fn resolve_update_target(update: &Update, current: Option<&str>) -> Result<(String, String)> {
    if !update.table.joins.is_empty() {
        return Err(Error::unsupported(
            "UPDATE with JOIN is unsupported; phase 1 is primary-key equality only",
        ));
    }
    match &update.table.relation {
        TableFactor::Table { name, .. } => resolve_name(name, current),
        _ => Err(Error::unsupported("UPDATE requires a named target table")),
    }
}

fn resolve_delete_target(delete: &Delete, current: Option<&str>) -> Result<(String, String)> {
    let tables = match &delete.from {
        FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
    };
    if tables.len() != 1 || !tables[0].joins.is_empty() {
        return Err(Error::unsupported(
            "DELETE with JOIN is unsupported; phase 1 is primary-key equality only",
        ));
    }
    match &tables[0].relation {
        TableFactor::Table { name, .. } => resolve_name(name, current),
        _ => Err(Error::unsupported("DELETE requires a named target table")),
    }
}

fn resolve_name(name: &ObjectName, current: Option<&str>) -> Result<(String, String)> {
    match name.0.as_slice() {
        [table] => {
            let db = current
                .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
            let table = table
                .as_ident()
                .ok_or_else(|| Error::invalid_argument("invalid table name"))?
                .value
                .clone();
            Ok((db.to_owned(), table))
        }
        [db, table] => Ok((
            db.as_ident()
                .ok_or_else(|| Error::invalid_argument("invalid database name"))?
                .value
                .clone(),
            table
                .as_ident()
                .ok_or_else(|| Error::invalid_argument("invalid table name"))?
                .value
                .clone(),
        )),
        _ => Err(Error::invalid_argument("invalid table name")),
    }
}

fn build_delete_batches(
    table: &TableMeta,
    schema: &SchemaRef,
    delete: &Delete,
) -> Result<(RecordBatch, RecordBatch)> {
    let selection = delete
        .selection
        .as_ref()
        .ok_or_else(|| Error::unsupported("DELETE requires a WHERE primary-key predicate"))?;
    let keys = pk_key_batch(table, schema, selection)?;
    // DELETE keys only need PK columns; expand to full schema with nulls for apply().
    let deletes = align_keys_to_schema(schema, &keys, table)?;
    let upserts = RecordBatch::new_empty(Arc::clone(schema));
    Ok((upserts, deletes))
}

fn build_update_batches(
    table: &TableMeta,
    schema: &SchemaRef,
    update: &Update,
) -> Result<(RecordBatch, RecordBatch)> {
    let selection = update
        .selection
        .as_ref()
        .ok_or_else(|| Error::unsupported("UPDATE requires a WHERE primary-key predicate"))?;
    let keys = pk_key_batch(table, schema, selection)?;
    if keys.num_rows() == 0 {
        let empty = RecordBatch::new_empty(Arc::clone(schema));
        return Ok((empty.clone(), empty));
    }
    if keys.num_rows() != 1 {
        return Err(Error::unsupported(
            "UPDATE by primary key currently supports a single equality key",
        ));
    }
    let assignments = assignment_map(&update.assignments)?;
    for name in assignments.keys() {
        let touches_pk = table.primary_key.iter().any(|id| {
            table
                .columns
                .iter()
                .any(|column| column.id == *id && column.name.eq_ignore_ascii_case(name))
        });
        if touches_pk {
            return Err(Error::unsupported(format!(
                "UPDATE SET on primary-key column '{name}' is unsupported"
            )));
        }
    }
    // Build one full row: PK from WHERE, other columns from SET (literal only).
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let column_id = table.columns[index].id;
        if table.primary_key.contains(&column_id) {
            let pk_ord = table
                .primary_key
                .iter()
                .position(|id| *id == column_id)
                .expect("pk column");
            columns.push(Arc::clone(keys.column(pk_ord)));
            continue;
        }
        let Some(value) = assignments.get(field.name()) else {
            return Err(Error::unsupported(format!(
                "UPDATE must assign column '{}'; phase 1 literal SET only covers assigned columns and primary key",
                field.name()
            )));
        };
        columns.push(value.to_array(field.data_type(), 1)?);
    }
    let upserts = RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|error| Error::invalid_argument(format!("UPDATE row: {error}")))?;
    let deletes = RecordBatch::new_empty(Arc::clone(schema));
    Ok((upserts, deletes))
}

fn align_keys_to_schema(
    schema: &SchemaRef,
    keys: &RecordBatch,
    table: &TableMeta,
) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for (index, field) in schema.fields().iter().enumerate() {
        let column_id = table.columns[index].id;
        if let Some(pk_ord) = table.primary_key.iter().position(|id| *id == column_id) {
            columns.push(Arc::clone(keys.column(pk_ord)));
        } else {
            columns.push(arrow::array::new_null_array(
                field.data_type(),
                keys.num_rows(),
            ));
        }
    }
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|error| Error::invalid_argument(format!("DELETE keys: {error}")))
}

fn assignment_map(assignments: &[Assignment]) -> Result<BTreeMap<String, Lit>> {
    let mut map = BTreeMap::new();
    for assignment in assignments {
        let name = match assignment.target {
            sqlparser::ast::AssignmentTarget::ColumnName(ref name) => match name.0.as_slice() {
                [ident] => ident
                    .as_ident()
                    .ok_or_else(|| Error::invalid_argument("invalid UPDATE column"))?
                    .value
                    .clone(),
                _ => {
                    return Err(Error::unsupported(
                        "UPDATE column target must be a simple column name",
                    ));
                }
            },
            _ => {
                return Err(Error::unsupported(
                    "UPDATE column target must be a simple column name",
                ));
            }
        };
        let value = sql_literal(&assignment.value)?
            .ok_or_else(|| Error::unsupported("UPDATE SET currently supports literals only"))?;
        if map.insert(name.clone(), value).is_some() {
            return Err(Error::invalid_argument(format!(
                "duplicate UPDATE assignment for column '{name}'"
            )));
        }
    }
    Ok(map)
}

fn pk_key_batch(table: &TableMeta, schema: &SchemaRef, selection: &SqlExpr) -> Result<RecordBatch> {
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

    let mut eq: BTreeMap<usize, Lit> = BTreeMap::new();
    let mut in_list: Option<(usize, Vec<Lit>)> = None;
    for pred in flatten_and(selection) {
        match classify_pk_pred(pred, &pk_names)? {
            Some(PkPred::Eq { index, value }) => {
                if eq.insert(index, value).is_some() || in_list.is_some() {
                    return Err(unsupported_pk());
                }
            }
            Some(PkPred::In { index, values }) => {
                if in_list.is_some() || !eq.is_empty() || values.is_empty() {
                    return Err(unsupported_pk());
                }
                in_list = Some((index, values));
            }
            None => return Err(unsupported_pk()),
        }
    }

    if let Some((index, mut values)) = in_list {
        if pk_indices.len() != 1 || index != 0 {
            return Err(unsupported_pk());
        }
        // `IN (NULL)` never matches, and repeated keys name the same row once.
        values.retain(|value| !matches!(value, Lit::Null));
        let mut unique: Vec<Lit> = Vec::with_capacity(values.len());
        for value in values {
            if !unique.iter().any(|seen| same_lit(seen, &value)) {
                unique.push(value);
            }
        }
        return build_single_column_keys(schema, pk_indices[0], &unique);
    }
    if eq.len() != pk_indices.len() {
        return Err(unsupported_pk());
    }
    // `pk = NULL` is unknown for every row: build an empty key set.
    if eq.values().any(|value| matches!(value, Lit::Null)) {
        return build_empty_keys(schema, &pk_indices);
    }
    let fields = pk_indices
        .iter()
        .map(|&index| schema.field(index).clone())
        .collect::<Vec<_>>();
    let columns = (0..pk_indices.len())
        .map(|pk_ord| {
            eq.get(&pk_ord)
                .expect("full pk")
                .to_array(fields[pk_ord].data_type(), 1)
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")))
}

fn build_empty_keys(schema: &SchemaRef, pk_indices: &[usize]) -> Result<RecordBatch> {
    let fields = pk_indices
        .iter()
        .map(|&index| schema.field(index).clone())
        .collect::<Vec<_>>();
    let columns = fields
        .iter()
        .map(|field| arrow::array::new_empty_array(field.data_type()))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")))
}

fn build_single_column_keys(
    schema: &SchemaRef,
    index: usize,
    values: &[Lit],
) -> Result<RecordBatch> {
    let field = schema.field(index).clone();
    let arrays = values
        .iter()
        .map(|value| value.to_array(field.data_type(), 1))
        .collect::<Result<Vec<_>>>()?;
    let refs = arrays
        .iter()
        .map(|array| array.as_ref())
        .collect::<Vec<_>>();
    if refs.is_empty() {
        let empty = arrow::array::new_empty_array(field.data_type());
        return RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![empty])
            .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")));
    }
    let column = arrow::compute::concat(&refs)
        .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")))?;
    RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![column])
        .map_err(|error| Error::invalid_argument(format!("pk keys: {error}")))
}

fn same_lit(left: &Lit, right: &Lit) -> bool {
    match (left, right) {
        (Lit::Int64(a), Lit::Int64(b)) => a == b,
        (Lit::UInt64(a), Lit::UInt64(b)) => a == b,
        (Lit::Float64(a), Lit::Float64(b)) => a == b,
        (Lit::Utf8(a), Lit::Utf8(b)) => a == b,
        (Lit::Binary(a), Lit::Binary(b)) => a == b,
        (Lit::Bool(a), Lit::Bool(b)) => a == b,
        (Lit::Null, Lit::Null) => true,
        _ => false,
    }
}

fn unsupported_pk() -> Error {
    Error::unsupported("UPDATE/DELETE requires a complete primary-key equality or IN predicate")
}

fn flatten_and(expr: &SqlExpr) -> Vec<&SqlExpr> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: sqlparser::ast::BinaryOperator::And,
            right,
        } => {
            let mut out = flatten_and(left);
            out.extend(flatten_and(right));
            out
        }
        other => vec![other],
    }
}

enum PkPred {
    Eq { index: usize, value: Lit },
    In { index: usize, values: Vec<Lit> },
}

fn classify_pk_pred(expr: &SqlExpr, pk_names: &[&str]) -> Result<Option<PkPred>> {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: sqlparser::ast::BinaryOperator::Eq,
            right,
        } => {
            if let (Some(index), Some(value)) = (sql_column(left, pk_names), sql_literal(right)?) {
                return Ok(Some(PkPred::Eq { index, value }));
            }
            if let (Some(value), Some(index)) = (sql_literal(left)?, sql_column(right, pk_names)) {
                return Ok(Some(PkPred::Eq { index, value }));
            }
            Ok(None)
        }
        SqlExpr::InList {
            expr,
            list,
            negated: false,
        } => {
            let Some(index) = sql_column(expr, pk_names) else {
                return Ok(None);
            };
            let mut values = Vec::with_capacity(list.len());
            for item in list {
                let Some(value) = sql_literal(item)? else {
                    return Ok(None);
                };
                values.push(value);
            }
            Ok(Some(PkPred::In { index, values }))
        }
        _ => Ok(None),
    }
}

fn sql_column(expr: &SqlExpr, pk_names: &[&str]) -> Option<usize> {
    match expr {
        SqlExpr::Identifier(ident) => pk_names
            .iter()
            .position(|name| name.eq_ignore_ascii_case(ident.value.as_str())),
        SqlExpr::CompoundIdentifier(parts) => {
            let ident = parts.last()?;
            pk_names
                .iter()
                .position(|name| name.eq_ignore_ascii_case(ident.value.as_str()))
        }
        _ => None,
    }
}

/// Parse a DML literal. `Ok(None)` means the expression is not a literal.
///
/// A unary `-` is only applied to numeric literals (and to `NULL`, which stays
/// `NULL`, as in INSERT). In front of any other literal it is an error
/// (`InvalidArgument`, 1210), matching the INSERT planner instead of silently
/// dropping the sign.
fn sql_literal(expr: &SqlExpr) -> Result<Option<Lit>> {
    match expr {
        SqlExpr::Value(ValueWithSpan { value, .. }) => Ok(match value {
            Value::Number(text, _) => parse_number_literal(text, false),
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => {
                Some(Lit::Utf8(text.clone()))
            }
            Value::HexStringLiteral(text) => decode_hex_literal(text).map(Lit::Binary),
            Value::Null => Some(Lit::Null),
            Value::Boolean(flag) => Some(Lit::Bool(*flag)),
            _ => None,
        }),
        SqlExpr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => match expr.as_ref() {
            SqlExpr::Value(ValueWithSpan {
                value: Value::Number(text, _),
                ..
            }) => Ok(parse_number_literal(text, true)),
            SqlExpr::Value(ValueWithSpan {
                value: Value::Null, ..
            }) => Ok(Some(Lit::Null)),
            // `- -1` parses as a unary minus whose operand is another unary
            // minus; INSERT evaluates it to the positive value.
            operand @ SqlExpr::UnaryOp {
                op: sqlparser::ast::UnaryOperator::Minus,
                ..
            } => match sql_literal(operand)? {
                Some(lit) => negate_lit(lit).map(Some),
                None => Ok(None),
            },
            operand => match sql_literal(operand)? {
                Some(_) => Err(Error::invalid_argument(
                    "Unary operator '-' only supports signed numeric, interval and timestamp types"
                        .to_string(),
                )),
                None => Ok(None),
            },
        },
        _ => Ok(None),
    }
}

/// Apply a unary `-` to an already evaluated numeric literal (or `NULL`).
fn negate_lit(lit: Lit) -> Result<Lit> {
    match lit {
        Lit::Int64(value) => value.checked_neg().map(Lit::Int64).ok_or_else(|| {
            Error::invalid_argument(format!("unary minus overflow for literal {value}"))
        }),
        Lit::UInt64(value) => i64::try_from(value)
            .ok()
            .and_then(i64::checked_neg)
            .map(Lit::Int64)
            .ok_or_else(|| {
                Error::invalid_argument(format!("unary minus overflow for literal {value}"))
            }),
        Lit::Float64(value) => Ok(Lit::Float64(-value)),
        Lit::Null => Ok(Lit::Null),
        _ => Err(Error::invalid_argument(
            "Unary operator '-' only supports signed numeric, interval and timestamp types"
                .to_string(),
        )),
    }
}

/// Parse a numeric literal the way the INSERT planner does: `i64` first, then
/// `u64` (non-negative only), then `f64`.
fn parse_number_literal(text: &str, negative: bool) -> Option<Lit> {
    let signed = if negative {
        format!("-{text}")
    } else {
        text.to_owned()
    };
    if let Ok(value) = signed.parse::<i64>() {
        return Some(Lit::Int64(value));
    }
    if !negative && let Ok(value) = text.parse::<u64>() {
        return Some(Lit::UInt64(value));
    }
    signed.parse::<f64>().ok().map(Lit::Float64)
}

/// Decode a `X'..'` literal; an odd leading digit forms the first byte alone.
fn decode_hex_literal(text: &str) -> Option<Vec<u8>> {
    let digits = text.as_bytes();
    let mut out = Vec::with_capacity(digits.len().div_ceil(2));
    let mut index = 0;
    if digits.len() % 2 == 1 {
        out.push((digits[0] as char).to_digit(16)? as u8);
        index = 1;
    }
    while index < digits.len() {
        let high = (digits[index] as char).to_digit(16)?;
        let low = (digits[index + 1] as char).to_digit(16)?;
        out.push(((high << 4) | low) as u8);
        index += 2;
    }
    Some(out)
}
