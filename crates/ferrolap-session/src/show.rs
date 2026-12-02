use std::fmt::Write;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use ferrolap_catalog::{BucketScheme, CatalogStore, KeysType, Orientation, TableMeta};
use ferrolap_common::{ColumnId, Error, ErrorKind, Result};
use ferrolap_protocol::QueryOutput;
use sqlparser::ast::{Ident, ObjectName};

use crate::{Engine, rows};

impl Engine {
    pub(super) async fn show_table(
        &self,
        current: Option<&str>,
        name: &ObjectName,
    ) -> Result<TableMeta> {
        let name = ferrolap_sql::table_name(name)?;
        let database = name
            .database
            .as_deref()
            .or(current)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
        self.catalog_table(database, &name.table).await
    }

    pub(super) async fn catalog_table(&self, database: &str, table: &str) -> Result<TableMeta> {
        let db = self.database(database).await?;
        self.catalog
            .table_by_name(db.id, table)
            .await?
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::TableNotFound,
                    format!("table '{database}.{table}' not found"),
                )
            })
    }
}

pub(super) fn columns(table: &TableMeta, full: bool) -> Result<QueryOutput> {
    let count = table.columns.len();
    let (keys, key_label) = match table.keys_type {
        KeysType::PrimaryKeys => (&table.primary_key, "PRI"),
        KeysType::UniqueKeys => (&table.primary_key, "UNI"),
        KeysType::DupKeys | KeysType::AggregateKeys => (&table.clustering_key, "MUL"),
    };
    let array = |values: Vec<&str>| Arc::new(StringArray::from(values)) as ArrayRef;
    let mut fields = vec![
        (
            "Field",
            false,
            array(table.columns.iter().map(|col| col.name.as_str()).collect()),
        ),
        (
            "Type",
            false,
            Arc::new(StringArray::from_iter_values(
                table.columns.iter().map(|col| col.logical_type.to_string()),
            )) as ArrayRef,
        ),
        (
            "Null",
            false,
            array(
                table
                    .columns
                    .iter()
                    .map(|col| if col.nullable { "YES" } else { "NO" })
                    .collect(),
            ),
        ),
        (
            "Key",
            false,
            array(
                table
                    .columns
                    .iter()
                    .map(|col| {
                        if keys.contains(&col.id) {
                            key_label
                        } else {
                            ""
                        }
                    })
                    .collect(),
            ),
        ),
        ("Default", true, Arc::new(StringArray::new_null(count))),
        ("Extra", false, array(vec![""; count])),
    ];
    if full {
        fields.insert(
            2,
            ("Collation", true, Arc::new(StringArray::new_null(count))),
        );
        fields.extend([
            ("Privileges", false, array(vec![""; count])),
            (
                "Comment",
                false,
                array(
                    table
                        .columns
                        .iter()
                        .map(|col| col.comment.as_deref().unwrap_or(""))
                        .collect(),
                ),
            ),
        ]);
    }
    rows(RecordBatch::try_from_iter_with_nullable(
        fields
            .into_iter()
            .map(|(name, nullable, array)| (name, array, nullable)),
    ))
}

pub(super) fn create_table(table: &TableMeta) -> Result<QueryOutput> {
    let mut sql = format!("CREATE TABLE {} (\n", quoted_name(&table.name));
    for (index, col) in table.columns.iter().enumerate() {
        if index != 0 {
            sql.push_str(",\n");
        }
        write!(sql, "  {} {}", quoted_name(&col.name), col.logical_type).unwrap();
        if !col.nullable {
            sql.push_str(" NOT NULL");
        }
        if let Some(comment) = &col.comment {
            write!(sql, " COMMENT '{}'", comment.replace('\'', "''")).unwrap();
        }
    }
    sql.push_str("\n)");
    let (key_type, keys) = match table.keys_type {
        KeysType::DupKeys => ("DUPLICATE", &table.clustering_key),
        KeysType::UniqueKeys => ("UNIQUE", &table.primary_key),
        KeysType::PrimaryKeys => ("PRIMARY", &table.primary_key),
        KeysType::AggregateKeys => {
            return Err(Error::unsupported("SHOW CREATE TABLE for AGGREGATE KEY"));
        }
    };
    if !keys.is_empty() {
        write!(sql, "\n{key_type} KEY ({})", column_names(table, keys)?).unwrap();
    }
    match &table.bucket_scheme {
        BucketScheme::Random { buckets } => {
            write!(sql, "\nDISTRIBUTED BY RANDOM BUCKETS {buckets}").unwrap()
        }
        BucketScheme::Hash { columns, buckets } => {
            write!(
                sql,
                "\nDISTRIBUTED BY HASH ({}) BUCKETS {buckets}",
                column_names(table, columns)?
            )
            .unwrap();
        }
    }
    let orientation = match table.orientation {
        Orientation::Column => "column",
        Orientation::Row => "row",
        Orientation::Hybrid => "hybrid",
    };
    write!(sql, "\nPROPERTIES (\"orientation\"=\"{orientation}\")").unwrap();
    rows(RecordBatch::try_from_iter([
        (
            "Table",
            Arc::new(StringArray::from(vec![table.name.as_str()])) as ArrayRef,
        ),
        (
            "Create Table",
            Arc::new(StringArray::from(vec![sql])) as ArrayRef,
        ),
    ]))
}

fn quoted_name(name: &str) -> Ident {
    Ident::with_quote('\x60', name)
}

fn column_names(table: &TableMeta, ids: &[ColumnId]) -> Result<String> {
    ids.iter()
        .map(|id| {
            table
                .columns
                .iter()
                .find(|column| column.id == *id)
                .map(|col| quoted_name(&col.name).to_string())
                .ok_or_else(|| {
                    Error::internal(format!(
                        "table '{}' has no column with id {id:?}",
                        table.name
                    ))
                })
        })
        .collect::<Result<Vec<_>>>()
        .map(|names| names.join(", "))
}
