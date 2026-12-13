//! MySQL-compatible `information_schema` views generated from the catalog.
//!
//! Design: phase1 §5.5 and query-engine §2.1 — do not use DataFusion's built-in
//! `information_schema`; expose `schemata`, `tables`, and `columns` from
//! `ferrolap-catalog` so DDL is visible on the next statement.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, TableProvider};
use datafusion::datasource::MemTable;
use ferrolap_catalog::{CatalogStore, ColumnMeta, KeysType, TableMeta};
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_types::LogicalType;

use super::catalog::Schemas;
use super::query_error;

/// Case-sensitive database name of the virtual MySQL `information_schema`.
pub const SCHEMA_NAME: &str = "information_schema";

const CATALOG_NAME: &str = "def";
const CHARSET: &str = "utf8mb4";
const COLLATION: &str = "utf8mb4_general_ci";

/// Register requested `information_schema` tables into the bound DataFusion catalog.
pub(super) async fn register(
    catalog: &MemoryCatalogProvider,
    store: &dyn CatalogStore,
    requested: &BTreeSet<String>,
    schemas: &mut Schemas,
) -> Result<()> {
    if requested.is_empty() {
        return Ok(());
    }
    for name in requested {
        if !matches!(name.as_str(), "schemata" | "tables" | "columns") {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("table '{SCHEMA_NAME}.{name}' not found"),
            ));
        }
    }

    let databases = store.list_databases().await?;
    let mut tables = Vec::new();
    for db in &databases {
        tables.extend(store.list_tables(db.id).await?);
    }

    let providers = [
        ("schemata", schemata_table(&databases)?),
        ("tables", tables_table(&databases, &tables)?),
        ("columns", columns_table(&databases, &tables)?),
    ];

    let schema_provider = match catalog.schema(SCHEMA_NAME) {
        Some(existing) => existing,
        None => {
            let created = Arc::new(MemorySchemaProvider::new());
            catalog
                .register_schema(SCHEMA_NAME, created.clone())
                .map_err(query_error)?;
            created
        }
    };

    for (name, provider) in providers {
        if !requested.contains(name) {
            continue;
        }
        let _ = schema_provider.deregister_table(name);
        schema_provider
            .register_table(name.to_owned(), provider.clone())
            .map_err(query_error)?;
        schemas.insert((SCHEMA_NAME.to_owned(), name.to_owned()), provider.schema());
    }
    Ok(())
}

/// Names exposed by `SHOW TABLES` when the session database is `information_schema`.
pub fn show_table_names() -> Vec<String> {
    vec![
        "columns".to_owned(),
        "schemata".to_owned(),
        "tables".to_owned(),
    ]
}

fn schemata_table(databases: &[ferrolap_catalog::DatabaseMeta]) -> Result<Arc<dyn TableProvider>> {
    let mut catalog_names = vec![CATALOG_NAME.to_owned()];
    let mut schema_names = vec![SCHEMA_NAME.to_owned()];
    let mut charsets = vec![CHARSET.to_owned()];
    let mut collations = vec![COLLATION.to_owned()];
    let mut sql_paths: Vec<Option<String>> = vec![None];

    for db in databases {
        catalog_names.push(CATALOG_NAME.to_owned());
        schema_names.push(db.name.clone());
        charsets.push(CHARSET.to_owned());
        collations.push(COLLATION.to_owned());
        sql_paths.push(None);
    }

    mem_table(
        vec![
            Field::new("CATALOG_NAME", DataType::Utf8, false),
            Field::new("SCHEMA_NAME", DataType::Utf8, false),
            Field::new("DEFAULT_CHARACTER_SET_NAME", DataType::Utf8, false),
            Field::new("DEFAULT_COLLATION_NAME", DataType::Utf8, false),
            Field::new("SQL_PATH", DataType::Utf8, true),
        ],
        vec![
            owned_str_col(catalog_names),
            owned_str_col(schema_names),
            owned_str_col(charsets),
            owned_str_col(collations),
            opt_str_col(sql_paths),
        ],
    )
}

fn tables_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    tables: &[TableMeta],
) -> Result<Arc<dyn TableProvider>> {
    let mut schema_col = Vec::new();
    let mut name_col = Vec::new();
    let mut type_col = Vec::new();

    for name in ["columns", "schemata", "tables"] {
        schema_col.push(SCHEMA_NAME.to_owned());
        name_col.push(name.to_owned());
        type_col.push("SYSTEM VIEW".to_owned());
    }
    for table in tables {
        let Some(db) = databases.iter().find(|db| db.id == table.db_id) else {
            continue;
        };
        schema_col.push(db.name.clone());
        name_col.push(table.name.clone());
        type_col.push("BASE TABLE".to_owned());
    }

    let n = schema_col.len();
    mem_table(
        vec![
            Field::new("TABLE_CATALOG", DataType::Utf8, false),
            Field::new("TABLE_SCHEMA", DataType::Utf8, false),
            Field::new("TABLE_NAME", DataType::Utf8, false),
            Field::new("TABLE_TYPE", DataType::Utf8, false),
            Field::new("ENGINE", DataType::Utf8, true),
            Field::new("VERSION", DataType::Int64, true),
            Field::new("ROW_FORMAT", DataType::Utf8, true),
            Field::new("TABLE_ROWS", DataType::Int64, true),
            Field::new("AVG_ROW_LENGTH", DataType::Int64, true),
            Field::new("DATA_LENGTH", DataType::Int64, true),
            Field::new("MAX_DATA_LENGTH", DataType::Int64, true),
            Field::new("INDEX_LENGTH", DataType::Int64, true),
            Field::new("DATA_FREE", DataType::Int64, true),
            Field::new("AUTO_INCREMENT", DataType::Int64, true),
            Field::new("CREATE_TIME", DataType::Utf8, true),
            Field::new("UPDATE_TIME", DataType::Utf8, true),
            Field::new("CHECK_TIME", DataType::Utf8, true),
            Field::new("TABLE_COLLATION", DataType::Utf8, true),
            Field::new("CHECKSUM", DataType::Int64, true),
            Field::new("CREATE_OPTIONS", DataType::Utf8, true),
            Field::new("TABLE_COMMENT", DataType::Utf8, false),
        ],
        vec![
            owned_str_col(vec![CATALOG_NAME.to_owned(); n]),
            owned_str_col(schema_col),
            owned_str_col(name_col),
            owned_str_col(type_col),
            opt_str_col(vec![None; n]),
            null_i64_col(n),
            opt_str_col(vec![None; n]),
            null_i64_col(n),
            null_i64_col(n),
            null_i64_col(n),
            null_i64_col(n),
            null_i64_col(n),
            null_i64_col(n),
            null_i64_col(n),
            opt_str_col(vec![None; n]),
            opt_str_col(vec![None; n]),
            opt_str_col(vec![None; n]),
            opt_str_col(vec![None; n]),
            null_i64_col(n),
            opt_str_col(vec![None; n]),
            owned_str_col(vec![String::new(); n]),
        ],
    )
}

fn columns_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    tables: &[TableMeta],
) -> Result<Arc<dyn TableProvider>> {
    let mut rows = Vec::new();
    push_virtual_columns(&mut rows);
    for table in tables {
        let Some(db) = databases.iter().find(|db| db.id == table.db_id) else {
            continue;
        };
        let (keys, key_label) = match table.keys_type {
            KeysType::PrimaryKeys => (&table.primary_key, "PRI"),
            KeysType::UniqueKeys => (&table.primary_key, "UNI"),
            KeysType::DupKeys | KeysType::AggregateKeys => (&table.clustering_key, "MUL"),
        };
        for (index, column) in table.columns.iter().enumerate() {
            let key = if keys.contains(&column.id) {
                key_label
            } else {
                ""
            };
            rows.push(user_column_row(&db.name, &table.name, index, column, key));
        }
    }
    build_columns_batch(rows)
}

struct ColumnRow {
    schema: String,
    table: String,
    name: String,
    position: i64,
    nullable: String,
    data_type: String,
    char_max: Option<i64>,
    char_octet: Option<i64>,
    numeric_precision: Option<i64>,
    numeric_scale: Option<i64>,
    datetime_precision: Option<i64>,
    charset: Option<String>,
    collation: Option<String>,
    column_type: String,
    column_key: String,
    comment: String,
}

fn user_column_row(
    schema: &str,
    table: &str,
    index: usize,
    column: &ColumnMeta,
    key: &str,
) -> ColumnRow {
    let (data_type, char_max, char_octet, numeric_precision, numeric_scale, datetime_precision) =
        type_attributes(&column.logical_type);
    let (charset, collation) = match &column.logical_type {
        LogicalType::Char { .. }
        | LogicalType::Varchar { .. }
        | LogicalType::String
        | LogicalType::Json => (Some(CHARSET.to_owned()), Some(COLLATION.to_owned())),
        _ => (None, None),
    };
    ColumnRow {
        schema: schema.to_owned(),
        table: table.to_owned(),
        name: column.name.clone(),
        position: (index + 1) as i64,
        nullable: if column.nullable {
            "YES".to_owned()
        } else {
            "NO".to_owned()
        },
        data_type: data_type.to_owned(),
        char_max,
        char_octet,
        numeric_precision,
        numeric_scale,
        datetime_precision,
        charset,
        collation,
        // Same spelling as SHOW COLUMNS `Type`.
        column_type: column.logical_type.to_string(),
        column_key: key.to_owned(),
        comment: column.comment.clone().unwrap_or_default(),
    }
}

fn push_virtual_columns(rows: &mut Vec<ColumnRow>) {
    const SCHEMATA_COLS: &[&str] = &[
        "CATALOG_NAME",
        "SCHEMA_NAME",
        "DEFAULT_CHARACTER_SET_NAME",
        "DEFAULT_COLLATION_NAME",
        "SQL_PATH",
    ];
    for (index, name) in SCHEMATA_COLS.iter().enumerate() {
        rows.push(virtual_varchar_column(
            "schemata",
            index,
            name,
            *name == "SQL_PATH",
        ));
    }

    const TABLES_META: &[(&str, &str, bool)] = &[
        ("TABLE_CATALOG", "varchar", false),
        ("TABLE_SCHEMA", "varchar", false),
        ("TABLE_NAME", "varchar", false),
        ("TABLE_TYPE", "varchar", false),
        ("ENGINE", "varchar", true),
        ("VERSION", "bigint", true),
        ("ROW_FORMAT", "varchar", true),
        ("TABLE_ROWS", "bigint", true),
        ("AVG_ROW_LENGTH", "bigint", true),
        ("DATA_LENGTH", "bigint", true),
        ("MAX_DATA_LENGTH", "bigint", true),
        ("INDEX_LENGTH", "bigint", true),
        ("DATA_FREE", "bigint", true),
        ("AUTO_INCREMENT", "bigint", true),
        ("CREATE_TIME", "varchar", true),
        ("UPDATE_TIME", "varchar", true),
        ("CHECK_TIME", "varchar", true),
        ("TABLE_COLLATION", "varchar", true),
        ("CHECKSUM", "bigint", true),
        ("CREATE_OPTIONS", "varchar", true),
        ("TABLE_COMMENT", "varchar", false),
    ];
    for (index, (name, data_type, nullable)) in TABLES_META.iter().enumerate() {
        rows.push(virtual_typed_column(
            "tables", index, name, data_type, *nullable,
        ));
    }

    const COLUMNS_META: &[(&str, &str, bool)] = &[
        ("TABLE_CATALOG", "varchar", false),
        ("TABLE_SCHEMA", "varchar", false),
        ("TABLE_NAME", "varchar", false),
        ("COLUMN_NAME", "varchar", false),
        ("ORDINAL_POSITION", "bigint", false),
        ("COLUMN_DEFAULT", "varchar", true),
        ("IS_NULLABLE", "varchar", false),
        ("DATA_TYPE", "varchar", false),
        ("CHARACTER_MAXIMUM_LENGTH", "bigint", true),
        ("CHARACTER_OCTET_LENGTH", "bigint", true),
        ("NUMERIC_PRECISION", "bigint", true),
        ("NUMERIC_SCALE", "bigint", true),
        ("DATETIME_PRECISION", "bigint", true),
        ("CHARACTER_SET_NAME", "varchar", true),
        ("COLLATION_NAME", "varchar", true),
        ("COLUMN_TYPE", "varchar", false),
        ("COLUMN_KEY", "varchar", false),
        ("EXTRA", "varchar", false),
        ("PRIVILEGES", "varchar", false),
        ("COLUMN_COMMENT", "varchar", false),
        ("GENERATION_EXPRESSION", "varchar", false),
        ("SRS_ID", "bigint", true),
    ];
    for (index, (name, data_type, nullable)) in COLUMNS_META.iter().enumerate() {
        rows.push(virtual_typed_column(
            "columns", index, name, data_type, *nullable,
        ));
    }
}

fn virtual_varchar_column(table: &str, index: usize, name: &str, nullable: bool) -> ColumnRow {
    virtual_typed_column(table, index, name, "varchar", nullable)
}

fn virtual_typed_column(
    table: &str,
    index: usize,
    name: &str,
    data_type: &str,
    nullable: bool,
) -> ColumnRow {
    let is_varchar = data_type == "varchar";
    ColumnRow {
        schema: SCHEMA_NAME.to_owned(),
        table: table.to_owned(),
        name: name.to_owned(),
        position: (index + 1) as i64,
        nullable: if nullable {
            "YES".to_owned()
        } else {
            "NO".to_owned()
        },
        data_type: data_type.to_owned(),
        char_max: is_varchar.then_some(1024),
        char_octet: is_varchar.then_some(4096),
        numeric_precision: (!is_varchar).then_some(19),
        numeric_scale: (!is_varchar).then_some(0),
        datetime_precision: None,
        charset: is_varchar.then(|| CHARSET.to_owned()),
        collation: is_varchar.then(|| COLLATION.to_owned()),
        column_type: if is_varchar {
            "VARCHAR(1024)".to_owned()
        } else {
            "BIGINT".to_owned()
        },
        column_key: String::new(),
        comment: String::new(),
    }
}

fn build_columns_batch(rows: Vec<ColumnRow>) -> Result<Arc<dyn TableProvider>> {
    let n = rows.len();
    mem_table(
        vec![
            Field::new("TABLE_CATALOG", DataType::Utf8, false),
            Field::new("TABLE_SCHEMA", DataType::Utf8, false),
            Field::new("TABLE_NAME", DataType::Utf8, false),
            Field::new("COLUMN_NAME", DataType::Utf8, false),
            Field::new("ORDINAL_POSITION", DataType::Int64, false),
            Field::new("COLUMN_DEFAULT", DataType::Utf8, true),
            Field::new("IS_NULLABLE", DataType::Utf8, false),
            Field::new("DATA_TYPE", DataType::Utf8, false),
            Field::new("CHARACTER_MAXIMUM_LENGTH", DataType::Int64, true),
            Field::new("CHARACTER_OCTET_LENGTH", DataType::Int64, true),
            Field::new("NUMERIC_PRECISION", DataType::Int64, true),
            Field::new("NUMERIC_SCALE", DataType::Int64, true),
            Field::new("DATETIME_PRECISION", DataType::Int64, true),
            Field::new("CHARACTER_SET_NAME", DataType::Utf8, true),
            Field::new("COLLATION_NAME", DataType::Utf8, true),
            Field::new("COLUMN_TYPE", DataType::Utf8, false),
            Field::new("COLUMN_KEY", DataType::Utf8, false),
            Field::new("EXTRA", DataType::Utf8, false),
            Field::new("PRIVILEGES", DataType::Utf8, false),
            Field::new("COLUMN_COMMENT", DataType::Utf8, false),
            Field::new("GENERATION_EXPRESSION", DataType::Utf8, false),
            Field::new("SRS_ID", DataType::Int64, true),
        ],
        vec![
            owned_str_col(vec![CATALOG_NAME.to_owned(); n]),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.table.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.name.clone()).collect()),
            i64_col(rows.iter().map(|r| Some(r.position)).collect()),
            opt_str_col(vec![None; n]),
            owned_str_col(rows.iter().map(|r| r.nullable.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.data_type.clone()).collect()),
            i64_col(rows.iter().map(|r| r.char_max).collect()),
            i64_col(rows.iter().map(|r| r.char_octet).collect()),
            i64_col(rows.iter().map(|r| r.numeric_precision).collect()),
            i64_col(rows.iter().map(|r| r.numeric_scale).collect()),
            i64_col(rows.iter().map(|r| r.datetime_precision).collect()),
            opt_str_col(rows.iter().map(|r| r.charset.clone()).collect()),
            opt_str_col(rows.iter().map(|r| r.collation.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.column_type.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.column_key.clone()).collect()),
            owned_str_col(vec![String::new(); n]),
            owned_str_col(vec![String::new(); n]),
            owned_str_col(rows.iter().map(|r| r.comment.clone()).collect()),
            owned_str_col(vec![String::new(); n]),
            null_i64_col(n),
        ],
    )
}

/// DATA_TYPE name plus optional length / precision attributes.
type TypeAttributes = (
    &'static str,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

fn type_attributes(logical: &LogicalType) -> TypeAttributes {
    match logical {
        LogicalType::Boolean => ("boolean", None, None, None, None, None),
        LogicalType::TinyInt => ("tinyint", None, None, Some(3), Some(0), None),
        LogicalType::SmallInt => ("smallint", None, None, Some(5), Some(0), None),
        LogicalType::Int => ("int", None, None, Some(10), Some(0), None),
        LogicalType::BigInt => ("bigint", None, None, Some(19), Some(0), None),
        LogicalType::Float32 => ("float", None, None, Some(12), None, None),
        LogicalType::Float64 => ("double", None, None, Some(22), None, None),
        LogicalType::Decimal { precision, scale } => (
            "decimal",
            None,
            None,
            Some(i64::from(*precision)),
            Some(i64::from(*scale)),
            None,
        ),
        LogicalType::Date => ("date", None, None, None, None, Some(0)),
        LogicalType::Datetime => ("datetime", None, None, None, None, Some(6)),
        LogicalType::Char { chars } => {
            let len = i64::from(*chars);
            (
                "char",
                Some(len),
                Some(len.saturating_mul(4)),
                None,
                None,
                None,
            )
        }
        LogicalType::Varchar { chars } => {
            let len = i64::from(*chars);
            (
                "varchar",
                Some(len),
                Some(len.saturating_mul(4)),
                None,
                None,
                None,
            )
        }
        LogicalType::String => ("string", None, None, None, None, None),
        LogicalType::Varbinary => ("varbinary", None, None, None, None, None),
        LogicalType::Json => ("json", None, None, None, None, None),
    }
}

fn mem_table(fields: Vec<Field>, columns: Vec<ArrayRef>) -> Result<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(fields)) as SchemaRef;
    let batch = RecordBatch::try_new(schema.clone(), columns)
        .map_err(|error| Error::internal(format!("build information_schema batch: {error}")))?;
    let table = MemTable::try_new(schema, vec![vec![batch]])
        .map_err(|error| Error::internal(format!("build information_schema table: {error}")))?;
    Ok(Arc::new(table))
}

fn owned_str_col(values: Vec<String>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

fn opt_str_col(values: Vec<Option<String>>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

fn i64_col(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
}

fn null_i64_col(n: usize) -> ArrayRef {
    Arc::new(Int64Array::from(vec![None; n]))
}
