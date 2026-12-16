//! Primary-key UPDATE / DELETE for row tables (S1-B).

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
use ferrolap_storage_api::{CommitOutcome, WriteSource, decode_table_head, ensure_table_write};
use sqlparser::ast::{
    Assignment, Delete, Expr as SqlExpr, FromTable, ObjectName, TableFactor, Update, Value,
    ValueWithSpan,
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
            WriteSource::Upsert,
            &mut ctx,
            |table, schema| build_update_batches(table, schema, &update),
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
            WriteSource::Delete,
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
        source: WriteSource,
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
            let is_update = source == WriteSource::Upsert;
            // `WHERE pk = NULL` never matches: no keys were built, nothing changes.
            if upserts.num_rows() == 0 && deletes.num_rows() == 0 {
                return Ok(affected_output(0));
            }
            let row_store = table_handle.row_store().ok_or_else(|| {
                Error::unsupported("row store is required for primary-key UPDATE/DELETE")
            })?;
            // UPDATE is not an UPSERT: only rewrite keys that are visible now.
            let (upserts, update_matches) = if is_update {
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

#[derive(Clone, Debug)]
enum Lit {
    Int64(i64),
    Utf8(String),
    Bool(bool),
    Null,
}

impl Lit {
    fn to_array(&self, data_type: &arrow::datatypes::DataType, len: usize) -> Result<ArrayRef> {
        use arrow::array::{BooleanArray, Int32Array, Int64Array, StringArray, new_null_array};
        use arrow::datatypes::DataType;
        match (self, data_type) {
            (Lit::Int64(v), DataType::Int64) => {
                Ok(Arc::new(Int64Array::from(vec![*v; len])) as ArrayRef)
            }
            (Lit::Int64(v), DataType::Int32) => {
                let narrowed = i32::try_from(*v).map_err(|_| {
                    Error::invalid_argument(format!("integer literal {v} does not fit INT"))
                })?;
                Ok(Arc::new(Int32Array::from(vec![narrowed; len])) as ArrayRef)
            }
            (Lit::Utf8(text), DataType::Utf8) => {
                Ok(Arc::new(StringArray::from(vec![text.as_str(); len])) as ArrayRef)
            }
            (Lit::Bool(flag), DataType::Boolean) => {
                Ok(Arc::new(BooleanArray::from(vec![*flag; len])) as ArrayRef)
            }
            (Lit::Null, dt) => Ok(new_null_array(dt, len)),
            _ => Err(Error::invalid_argument(
                "literal type mismatch for UPDATE/DELETE key or SET value".to_string(),
            )),
        }
    }
}

fn ensure_pk_dml_table(table: &TableMeta) -> Result<()> {
    if table.orientation != Orientation::Row {
        return Err(Error::unsupported(
            "UPDATE/DELETE by primary key requires orientation=row",
        ));
    }
    if !matches!(
        table.keys_type,
        KeysType::PrimaryKeys | KeysType::UniqueKeys
    ) || table.primary_key.is_empty()
    {
        return Err(Error::unsupported(
            "UPDATE/DELETE requires a PRIMARY KEY or UNIQUE KEY table",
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
        let value = sql_literal(&assignment.value)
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
        (Lit::Utf8(a), Lit::Utf8(b)) => a == b,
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
            if let (Some(index), Some(value)) = (sql_column(left, pk_names), sql_literal(right)) {
                return Ok(Some(PkPred::Eq { index, value }));
            }
            if let (Some(value), Some(index)) = (sql_literal(left), sql_column(right, pk_names)) {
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
                let Some(value) = sql_literal(item) else {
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

fn sql_literal(expr: &SqlExpr) -> Option<Lit> {
    match expr {
        SqlExpr::Value(ValueWithSpan { value, .. }) => match value {
            Value::Number(text, _) => text.parse::<i64>().ok().map(Lit::Int64),
            Value::SingleQuotedString(text) | Value::DoubleQuotedString(text) => {
                Some(Lit::Utf8(text.clone()))
            }
            Value::Null => Some(Lit::Null),
            Value::Boolean(flag) => Some(Lit::Bool(*flag)),
            _ => None,
        },
        SqlExpr::UnaryOp {
            op: sqlparser::ast::UnaryOperator::Minus,
            expr,
        } => match sql_literal(expr)? {
            Lit::Int64(v) => Some(Lit::Int64(-v)),
            other => Some(other),
        },
        _ => None,
    }
}
