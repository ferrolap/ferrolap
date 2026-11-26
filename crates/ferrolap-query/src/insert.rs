use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::CatalogProvider;
use datafusion::catalog::empty::EmptyTable;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::common::TableReference;
use datafusion::logical_expr::LogicalPlan;
use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_sql::{Ident, IdentifierPolicy, MySqlPolicy};
use ferrolap_storage_api::{PendingCommit, TableWriter};
use futures::TryStreamExt;
use sqlparser::ast::{self, Insert, ObjectNamePart, Statement, TableObject};

use super::{
    DataFusionExecutor, DfStatement, QueryCatalog, QueryContext, QueryExecutor, SystemVariables,
    query_error,
};
use crate::catalog::table_schema;

impl DataFusionExecutor {
    /// Execute a DataFusion INSERT input plan and finish the supplied writer.
    ///
    /// The caller must check the target's write support before opening the writer
    /// and abort any remaining writer if execution fails or is cancelled.
    pub async fn stage_insert(
        &self,
        insert: Insert,
        ctx: QueryContext,
        database: Option<&str>,
        source: QueryCatalog<'_>,
        table: &TableMeta,
        writer: &mut Option<Box<dyn TableWriter>>,
    ) -> Result<PendingCommit> {
        self.stage_insert_with_variables(
            insert,
            ctx,
            database,
            source,
            table,
            writer,
            SystemVariables::default(),
        )
        .await
    }

    /// Execute an INSERT input using the supplied snapshot of session variables.
    ///
    /// The caller must check the target's write support before opening the writer
    /// and abort any remaining writer if execution fails or is cancelled.
    #[expect(
        clippy::too_many_arguments,
        reason = "extends stage_insert with a variable snapshot"
    )]
    pub async fn stage_insert_with_variables(
        &self,
        mut insert: Insert,
        mut ctx: QueryContext,
        database: Option<&str>,
        source: QueryCatalog<'_>,
        table: &TableMeta,
        writer: &mut Option<Box<dyn TableWriter>>,
        variables: SystemVariables,
    ) -> Result<PendingCommit> {
        if insert.overwrite || insert.replace_into || insert.or.is_some() {
            return Err(Error::unsupported("INSERT supports append only in M2"));
        }
        resolve_columns(&mut insert, table)?;
        let query = insert
            .source
            .as_mut()
            .ok_or_else(|| Error::unsupported("INSERT requires VALUES or SELECT in M2"))?;
        let session = self
            .bind_query(query, &mut ctx, database, source, variables)
            .await?;
        let schema = table_schema(table);

        // Give the INSERT planner a schema separate from the source snapshots,
        // including when the source reads the target. The sink checks NOT NULL
        // after casting, so VALUES can pass nulls through to that check.
        let catalog = Arc::new(MemoryCatalogProvider::new());
        catalog
            .register_schema("target", Arc::new(MemorySchemaProvider::new()))
            .map_err(query_error)?;
        session.register_catalog("insert", catalog);
        let fields = schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true));
        session
            .register_table(
                TableReference::full("insert", "target", table.name.as_str()),
                Arc::new(EmptyTable::new(Arc::new(Schema::new(
                    fields.collect::<Vec<_>>(),
                )))),
            )
            .map_err(query_error)?;
        insert.table = TableObject::TableName(
            vec![
                ast::Ident::new("insert"),
                ast::Ident::new("target"),
                ast::Ident::new(&table.name),
            ]
            .into(),
        );

        let state = session.state();
        let LogicalPlan::Dml(dml) = state
            .statement_to_plan(DfStatement::Statement(Box::new(Statement::Insert(insert))))
            .await
            .map_err(query_error)?
        else {
            return Err(Error::internal("expected a DataFusion INSERT plan"));
        };
        let plan = state
            .create_physical_plan(&dml.input)
            .await
            .map_err(query_error)?;
        let mut input = self.execute(plan, ctx).await?;
        InsertSink(writer).write_all(&mut input, schema).await
    }
}

fn resolve_columns(insert: &mut Insert, table: &TableMeta) -> Result<()> {
    if insert.columns.is_empty() {
        return Ok(());
    }
    let mut supplied = vec![false; table.columns.len()];
    for name in &mut insert.columns {
        let ident = match name.0.as_mut_slice() {
            [ObjectNamePart::Identifier(ident)] => Some(ident),
            _ => None,
        }
        .ok_or_else(|| Error::invalid_argument("expected an unqualified INSERT column name"))?;
        let (index, column) = table
            .columns
            .iter()
            .enumerate()
            .find(|(_, column)| MySqlPolicy.column_matches(&Ident::from(&*ident), &column.name))
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::ColumnNotFound,
                    format!("INSERT column '{}' not found", ident.value),
                )
            })?;
        if std::mem::replace(&mut supplied[index], true) {
            return Err(Error::invalid_argument(format!(
                "duplicate INSERT column '{}'",
                column.name
            )));
        }
        ident.value.clone_from(&column.name);
    }
    for (column, supplied) in table.columns.iter().zip(supplied) {
        if !supplied && !column.nullable {
            return Err(null_column(&column.name));
        }
    }
    Ok(())
}

fn null_column(name: &str) -> Error {
    Error::invalid_argument(format!(
        "INSERT requires a value for NOT NULL column '{name}'"
    ))
}

struct InsertSink<'a>(&'a mut Option<Box<dyn TableWriter>>);

impl InsertSink<'_> {
    async fn write_all(
        self,
        input: &mut datafusion::physical_plan::SendableRecordBatchStream,
        schema: SchemaRef,
    ) -> Result<PendingCommit> {
        let writer = self.0.as_deref_mut().expect("open INSERT writer");
        while let Some(batch) = input.try_next().await.map_err(query_error)? {
            for (field, array) in schema.fields().iter().zip(batch.columns()) {
                if !field.is_nullable() && array.null_count() != 0 {
                    return Err(null_column(field.name()));
                }
            }
            let batch = RecordBatch::try_new(schema.clone(), batch.columns().to_vec()).map_err(
                |error| Error::invalid_argument(format!("invalid INSERT batch: {error}")),
            )?;
            writer.write(batch).await?;
        }
        self.0.take().expect("open INSERT writer").finish().await
    }
}
