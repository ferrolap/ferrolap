//! MySQL-compatible `information_schema` views generated from the catalog.
//!
//! Design: phase1 §5.5 and query-engine §2.1 — do not use DataFusion's built-in
//! `information_schema`; expose `schemata`, `tables`, `columns`, and the M7 key /
//! constraint views from `ferrolap-catalog` so DDL is visible on the next statement.

use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::memory::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::catalog::{CatalogProvider, TableProvider};
use datafusion::datasource::MemTable;
use ferrolap_catalog::{CatalogStore, ColumnMeta, KeysType, StoredView, TableMeta};
use ferrolap_common::{ColumnId, Error, ErrorKind, Result};
use ferrolap_types::LogicalType;

use super::catalog::Schemas;
use super::query_error;

/// Canonical (lowercase) database name of the virtual MySQL `information_schema`.
///
/// Callers match incoming names with [`matches_schema_name`] and rewrite to this
/// spelling before binding or registering.
pub const SCHEMA_NAME: &str = "information_schema";

/// Canonical view names in `SHOW TABLES` / `information_schema.tables` order.
const VIRTUAL_VIEW_NAMES: &[&str] = &[
    "columns",
    "key_column_usage",
    "referential_constraints",
    "schemata",
    "statistics",
    "table_constraints",
    "tables",
    "views",
];

/// Returns true when `name` is the virtual schema under ASCII case-folding.
pub fn matches_schema_name(name: &str) -> bool {
    name.eq_ignore_ascii_case(SCHEMA_NAME)
}

/// Canonical lowercase view name when `name` is one of the virtual views.
///
/// Only meaningful after the database has already been resolved as the virtual
/// schema. Unknown names such as `routines` / `ROUTINES` return `None`.
pub fn canonical_view_name(name: &str) -> Option<&'static str> {
    VIRTUAL_VIEW_NAMES
        .iter()
        .copied()
        .find(|view| name.eq_ignore_ascii_case(view))
}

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
    let mut canonical = BTreeSet::new();
    for name in requested {
        let Some(view) = canonical_view_name(name) else {
            return Err(Error::new(
                ErrorKind::TableNotFound,
                format!("table '{SCHEMA_NAME}.{name}' not found"),
            ));
        };
        canonical.insert(view);
    }

    let databases = store.list_databases().await?;
    let mut tables = Vec::new();
    for db in &databases {
        tables.extend(store.list_tables(db.id).await?);
    }

    // S1-P1：information_schema.views 与 information_schema.tables 列出用户视图。
    let mut user_views: Vec<(String, StoredView)> = Vec::new();
    if canonical.contains("views") || canonical.contains("tables") {
        for db in &databases {
            for view in store.list_views(db.id).await? {
                user_views.push((db.name.clone(), view));
            }
        }
        user_views
            .sort_by(|(a_schema, a), (b_schema, b)| (a_schema, &a.name).cmp(&(b_schema, &b.name)));
    }

    // M9-4B：tables / columns 追加外部表行。
    let external = if canonical.contains("tables") || canonical.contains("columns") {
        external_rows(store).await
    } else {
        Vec::new()
    };
    // M9-5C：schemata 追加外部目录的单级命名空间行。
    let external_namespaces = if canonical.contains("schemata") {
        external_namespace_rows(store).await
    } else {
        Vec::new()
    };

    let providers = [
        (
            "schemata",
            schemata_table(&databases, &external_namespaces)?,
        ),
        (
            "tables",
            tables_table(&databases, &tables, &external, &user_views)?,
        ),
        ("columns", columns_table(&databases, &tables, &external)?),
        ("statistics", statistics_table(&databases, &tables)?),
        (
            "key_column_usage",
            key_column_usage_table(&databases, &tables)?,
        ),
        (
            "table_constraints",
            table_constraints_table(&databases, &tables)?,
        ),
        ("referential_constraints", referential_constraints_table()?),
        ("views", views_table(&user_views)?),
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
        if !canonical.contains(name) {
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
    VIRTUAL_VIEW_NAMES
        .iter()
        .map(|name| (*name).to_owned())
        .collect()
}

fn schemata_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    external_namespaces: &[String],
) -> Result<Arc<dyn TableProvider>> {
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
    for name in external_namespaces {
        catalog_names.push(CATALOG_NAME.to_owned());
        schema_names.push(name.clone());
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
    external: &[ExternalTableRow],
    user_views: &[(String, StoredView)],
) -> Result<Arc<dyn TableProvider>> {
    let mut schema_col = Vec::new();
    let mut name_col = Vec::new();
    let mut type_col = Vec::new();

    for name in VIRTUAL_VIEW_NAMES {
        schema_col.push(SCHEMA_NAME.to_owned());
        name_col.push((*name).to_owned());
        type_col.push("VIEW".to_owned());
    }
    for table in tables {
        let Some(db) = databases.iter().find(|db| db.id == table.db_id) else {
            continue;
        };
        schema_col.push(db.name.clone());
        name_col.push(table.name.clone());
        type_col.push("BASE TABLE".to_owned());
    }
    for table in external {
        schema_col.push(table.schema.clone());
        name_col.push(table.table.clone());
        type_col.push("BASE TABLE".to_owned());
    }
    // S1-P1：用户视图列入 information_schema.tables，TABLE_TYPE = 'VIEW'。
    for (schema, view) in user_views {
        schema_col.push(schema.clone());
        name_col.push(view.name.clone());
        type_col.push("VIEW".to_owned());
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

const VIEWS_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("TABLE_CATALOG", false),
    varchar_column("TABLE_SCHEMA", false),
    varchar_column("TABLE_NAME", false),
    varchar_column("VIEW_DEFINITION", false),
    varchar_column("CHECK_OPTION", false),
    varchar_column("IS_UPDATABLE", false),
    varchar_column("DEFINER", false),
    varchar_column("SECURITY_TYPE", false),
    varchar_column("CHARACTER_SET_CLIENT", false),
    varchar_column("COLLATION_CONNECTION", false),
];

/// `information_schema.views`: one row per user view, ordered by
/// (`table_schema`, `table_name`).
fn views_table(user_views: &[(String, StoredView)]) -> Result<Arc<dyn TableProvider>> {
    let n = user_views.len();
    let fixed = |value: &str| owned_str_col(vec![value.to_owned(); n]);
    mem_table(
        VIEWS_COLUMNS
            .iter()
            .map(|def| Field::new(def.name, DataType::Utf8, def.nullable))
            .collect(),
        vec![
            fixed(CATALOG_NAME),
            owned_str_col(
                user_views
                    .iter()
                    .map(|(schema, _)| schema.clone())
                    .collect(),
            ),
            owned_str_col(
                user_views
                    .iter()
                    .map(|(_, view)| view.name.clone())
                    .collect(),
            ),
            owned_str_col(
                user_views
                    .iter()
                    .map(|(_, view)| view.query.clone())
                    .collect(),
            ),
            fixed("NONE"),
            fixed("NO"),
            fixed(""),
            fixed("DEFINER"),
            fixed(CHARSET),
            fixed(COLLATION),
        ],
    )
}

fn columns_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    tables: &[TableMeta],
    external: &[ExternalTableRow],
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
    for table in external {
        for (index, field) in table.columns.iter().enumerate() {
            let logical = arrow_to_logical(field.data_type());
            let (
                data_type,
                char_max,
                char_octet,
                numeric_precision,
                numeric_scale,
                datetime_precision,
            ) = match &logical {
                Some(logical) => type_attributes(logical),
                None => ("", None, None, None, None, None),
            };
            let (charset, collation) = match &logical {
                Some(
                    LogicalType::Char { .. }
                    | LogicalType::Varchar { .. }
                    | LogicalType::String
                    | LogicalType::Json,
                ) => (Some(CHARSET.to_owned()), Some(COLLATION.to_owned())),
                _ => (None, None),
            };
            rows.push(ColumnRow {
                schema: table.schema.clone(),
                table: table.table.clone(),
                name: field.name().clone(),
                position: (index + 1) as i64,
                nullable: if field.is_nullable() { "YES" } else { "NO" }.to_owned(),
                data_type: data_type.to_owned(),
                char_max,
                char_octet,
                numeric_precision,
                numeric_scale,
                datetime_precision,
                charset,
                collation,
                column_type: external_column_type(field.data_type()),
                column_key: String::new(),
                comment: String::new(),
            });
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

/// Definition of one `information_schema` virtual view column.
struct VirtualColumnDef {
    name: &'static str,
    data_type: &'static str,
    nullable: bool,
}

const fn varchar_column(name: &'static str, nullable: bool) -> VirtualColumnDef {
    VirtualColumnDef {
        name,
        data_type: "varchar",
        nullable,
    }
}

const fn bigint_column(name: &'static str, nullable: bool) -> VirtualColumnDef {
    VirtualColumnDef {
        name,
        data_type: "bigint",
        nullable,
    }
}

const SCHEMATA_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("CATALOG_NAME", false),
    varchar_column("SCHEMA_NAME", false),
    varchar_column("DEFAULT_CHARACTER_SET_NAME", false),
    varchar_column("DEFAULT_COLLATION_NAME", false),
    varchar_column("SQL_PATH", true),
];

const TABLES_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("TABLE_CATALOG", false),
    varchar_column("TABLE_SCHEMA", false),
    varchar_column("TABLE_NAME", false),
    varchar_column("TABLE_TYPE", false),
    varchar_column("ENGINE", true),
    bigint_column("VERSION", true),
    varchar_column("ROW_FORMAT", true),
    bigint_column("TABLE_ROWS", true),
    bigint_column("AVG_ROW_LENGTH", true),
    bigint_column("DATA_LENGTH", true),
    bigint_column("MAX_DATA_LENGTH", true),
    bigint_column("INDEX_LENGTH", true),
    bigint_column("DATA_FREE", true),
    bigint_column("AUTO_INCREMENT", true),
    varchar_column("CREATE_TIME", true),
    varchar_column("UPDATE_TIME", true),
    varchar_column("CHECK_TIME", true),
    varchar_column("TABLE_COLLATION", true),
    bigint_column("CHECKSUM", true),
    varchar_column("CREATE_OPTIONS", true),
    varchar_column("TABLE_COMMENT", false),
];

const COLUMNS_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("TABLE_CATALOG", false),
    varchar_column("TABLE_SCHEMA", false),
    varchar_column("TABLE_NAME", false),
    varchar_column("COLUMN_NAME", false),
    bigint_column("ORDINAL_POSITION", false),
    varchar_column("COLUMN_DEFAULT", true),
    varchar_column("IS_NULLABLE", false),
    varchar_column("DATA_TYPE", false),
    bigint_column("CHARACTER_MAXIMUM_LENGTH", true),
    bigint_column("CHARACTER_OCTET_LENGTH", true),
    bigint_column("NUMERIC_PRECISION", true),
    bigint_column("NUMERIC_SCALE", true),
    bigint_column("DATETIME_PRECISION", true),
    varchar_column("CHARACTER_SET_NAME", true),
    varchar_column("COLLATION_NAME", true),
    varchar_column("COLUMN_TYPE", false),
    varchar_column("COLUMN_KEY", false),
    varchar_column("EXTRA", false),
    varchar_column("PRIVILEGES", false),
    varchar_column("COLUMN_COMMENT", false),
    varchar_column("GENERATION_EXPRESSION", false),
    bigint_column("SRS_ID", true),
];

const STATISTICS_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("TABLE_CATALOG", false),
    varchar_column("TABLE_SCHEMA", false),
    varchar_column("TABLE_NAME", false),
    bigint_column("NON_UNIQUE", false),
    varchar_column("INDEX_SCHEMA", false),
    varchar_column("INDEX_NAME", false),
    bigint_column("SEQ_IN_INDEX", false),
    varchar_column("COLUMN_NAME", false),
    varchar_column("COLLATION", true),
    bigint_column("CARDINALITY", true),
    bigint_column("SUB_PART", true),
    varchar_column("PACKED", true),
    varchar_column("NULLABLE", false),
    varchar_column("INDEX_TYPE", false),
    varchar_column("COMMENT", false),
    varchar_column("INDEX_COMMENT", false),
];

const KEY_COLUMN_USAGE_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("CONSTRAINT_CATALOG", false),
    varchar_column("CONSTRAINT_SCHEMA", false),
    varchar_column("CONSTRAINT_NAME", false),
    varchar_column("TABLE_CATALOG", false),
    varchar_column("TABLE_SCHEMA", false),
    varchar_column("TABLE_NAME", false),
    varchar_column("COLUMN_NAME", false),
    bigint_column("ORDINAL_POSITION", false),
    bigint_column("POSITION_IN_UNIQUE_CONSTRAINT", true),
    varchar_column("REFERENCED_TABLE_SCHEMA", true),
    varchar_column("REFERENCED_TABLE_NAME", true),
    varchar_column("REFERENCED_COLUMN_NAME", true),
];

const TABLE_CONSTRAINTS_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("CONSTRAINT_CATALOG", false),
    varchar_column("CONSTRAINT_SCHEMA", false),
    varchar_column("CONSTRAINT_NAME", false),
    varchar_column("TABLE_SCHEMA", false),
    varchar_column("TABLE_NAME", false),
    varchar_column("CONSTRAINT_TYPE", false),
    varchar_column("ENFORCED", false),
];

const REFERENTIAL_CONSTRAINTS_COLUMNS: &[VirtualColumnDef] = &[
    varchar_column("CONSTRAINT_CATALOG", false),
    varchar_column("CONSTRAINT_SCHEMA", false),
    varchar_column("CONSTRAINT_NAME", false),
    varchar_column("UNIQUE_CONSTRAINT_CATALOG", true),
    varchar_column("UNIQUE_CONSTRAINT_SCHEMA", true),
    varchar_column("UNIQUE_CONSTRAINT_NAME", true),
    varchar_column("MATCH_OPTION", false),
    varchar_column("UPDATE_RULE", false),
    varchar_column("DELETE_RULE", false),
    varchar_column("TABLE_NAME", false),
    varchar_column("REFERENCED_TABLE_NAME", false),
];

const VARCHAR_COLUMN_TYPE: &str = "VARCHAR(1024)";
const BIGINT_COLUMN_TYPE: &str = "BIGINT";

fn column_type_of(def: &VirtualColumnDef) -> &'static str {
    if def.data_type == "varchar" {
        VARCHAR_COLUMN_TYPE
    } else {
        BIGINT_COLUMN_TYPE
    }
}

/// One column of an `information_schema` virtual view, as described by
/// `information_schema.columns` and returned by `SHOW COLUMNS` / `DESC`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VirtualViewColumn {
    /// Column name.
    pub name: &'static str,
    /// `COLUMN_TYPE` spelling: `VARCHAR(1024)` or `BIGINT`.
    pub column_type: &'static str,
    /// Whether the column is nullable.
    pub nullable: bool,
}

/// Columns of the `information_schema` virtual view `view`, in ordinal order.
///
/// Returns `None` when `view` is not a known virtual view. Matching is ASCII
/// case-insensitive once the database is the virtual schema.
pub fn virtual_view_columns(view: &str) -> Option<Vec<VirtualViewColumn>> {
    let defs = match canonical_view_name(view)? {
        "schemata" => SCHEMATA_COLUMNS,
        "tables" => TABLES_COLUMNS,
        "columns" => COLUMNS_COLUMNS,
        "statistics" => STATISTICS_COLUMNS,
        "key_column_usage" => KEY_COLUMN_USAGE_COLUMNS,
        "table_constraints" => TABLE_CONSTRAINTS_COLUMNS,
        "referential_constraints" => REFERENTIAL_CONSTRAINTS_COLUMNS,
        "views" => VIEWS_COLUMNS,
        _ => return None,
    };
    Some(
        defs.iter()
            .map(|def| VirtualViewColumn {
                name: def.name,
                column_type: column_type_of(def),
                nullable: def.nullable,
            })
            .collect(),
    )
}

fn push_virtual_columns(rows: &mut Vec<ColumnRow>) {
    for (table, defs) in [
        ("schemata", SCHEMATA_COLUMNS),
        ("tables", TABLES_COLUMNS),
        ("columns", COLUMNS_COLUMNS),
        ("statistics", STATISTICS_COLUMNS),
        ("key_column_usage", KEY_COLUMN_USAGE_COLUMNS),
        ("table_constraints", TABLE_CONSTRAINTS_COLUMNS),
        ("referential_constraints", REFERENTIAL_CONSTRAINTS_COLUMNS),
        ("views", VIEWS_COLUMNS),
    ] {
        for (index, def) in defs.iter().enumerate() {
            rows.push(virtual_typed_column(
                table,
                index,
                def.name,
                def.data_type,
                def.nullable,
            ));
        }
    }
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
            VARCHAR_COLUMN_TYPE.to_owned()
        } else {
            BIGINT_COLUMN_TYPE.to_owned()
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

struct StatisticsRow {
    schema: String,
    table: String,
    non_unique: i64,
    index_name: String,
    seq_in_index: i64,
    column_name: String,
    nullable: String,
}

fn statistics_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    tables: &[TableMeta],
) -> Result<Arc<dyn TableProvider>> {
    let mut rows = Vec::new();
    for table in tables {
        let Some(db) = databases.iter().find(|db| db.id == table.db_id) else {
            continue;
        };
        let Some((index_name, key_cols)) = index_key_columns(table) else {
            continue;
        };
        for (seq, column_id) in key_cols.iter().enumerate() {
            let Some(column) = find_column(table, *column_id) else {
                continue;
            };
            rows.push(StatisticsRow {
                schema: db.name.clone(),
                table: table.name.clone(),
                non_unique: 0,
                index_name: index_name.to_owned(),
                seq_in_index: (seq + 1) as i64,
                column_name: column.name.clone(),
                nullable: if column.nullable {
                    "YES".to_owned()
                } else {
                    String::new()
                },
            });
        }
    }
    let n = rows.len();
    mem_table(
        vec![
            Field::new("TABLE_CATALOG", DataType::Utf8, false),
            Field::new("TABLE_SCHEMA", DataType::Utf8, false),
            Field::new("TABLE_NAME", DataType::Utf8, false),
            Field::new("NON_UNIQUE", DataType::Int64, false),
            Field::new("INDEX_SCHEMA", DataType::Utf8, false),
            Field::new("INDEX_NAME", DataType::Utf8, false),
            Field::new("SEQ_IN_INDEX", DataType::Int64, false),
            Field::new("COLUMN_NAME", DataType::Utf8, false),
            Field::new("COLLATION", DataType::Utf8, true),
            Field::new("CARDINALITY", DataType::Int64, true),
            Field::new("SUB_PART", DataType::Int64, true),
            Field::new("PACKED", DataType::Utf8, true),
            Field::new("NULLABLE", DataType::Utf8, false),
            Field::new("INDEX_TYPE", DataType::Utf8, false),
            Field::new("COMMENT", DataType::Utf8, false),
            Field::new("INDEX_COMMENT", DataType::Utf8, false),
        ],
        vec![
            owned_str_col(vec![CATALOG_NAME.to_owned(); n]),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.table.clone()).collect()),
            i64_col(rows.iter().map(|r| Some(r.non_unique)).collect()),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.index_name.clone()).collect()),
            i64_col(rows.iter().map(|r| Some(r.seq_in_index)).collect()),
            owned_str_col(rows.iter().map(|r| r.column_name.clone()).collect()),
            opt_str_col(vec![Some("A".to_owned()); n]),
            null_i64_col(n),
            null_i64_col(n),
            opt_str_col(vec![None; n]),
            owned_str_col(rows.iter().map(|r| r.nullable.clone()).collect()),
            owned_str_col(vec!["BTREE".to_owned(); n]),
            owned_str_col(vec![String::new(); n]),
            owned_str_col(vec![String::new(); n]),
        ],
    )
}

struct KeyColumnUsageRow {
    schema: String,
    constraint_name: String,
    table: String,
    column_name: String,
    ordinal: i64,
}

fn key_column_usage_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    tables: &[TableMeta],
) -> Result<Arc<dyn TableProvider>> {
    let mut rows = Vec::new();
    for table in tables {
        let Some(db) = databases.iter().find(|db| db.id == table.db_id) else {
            continue;
        };
        let Some((constraint_name, key_cols)) = index_key_columns(table) else {
            continue;
        };
        for (seq, column_id) in key_cols.iter().enumerate() {
            let Some(column) = find_column(table, *column_id) else {
                continue;
            };
            rows.push(KeyColumnUsageRow {
                schema: db.name.clone(),
                constraint_name: constraint_name.to_owned(),
                table: table.name.clone(),
                column_name: column.name.clone(),
                ordinal: (seq + 1) as i64,
            });
        }
    }
    let n = rows.len();
    mem_table(
        vec![
            Field::new("CONSTRAINT_CATALOG", DataType::Utf8, false),
            Field::new("CONSTRAINT_SCHEMA", DataType::Utf8, false),
            Field::new("CONSTRAINT_NAME", DataType::Utf8, false),
            Field::new("TABLE_CATALOG", DataType::Utf8, false),
            Field::new("TABLE_SCHEMA", DataType::Utf8, false),
            Field::new("TABLE_NAME", DataType::Utf8, false),
            Field::new("COLUMN_NAME", DataType::Utf8, false),
            Field::new("ORDINAL_POSITION", DataType::Int64, false),
            Field::new("POSITION_IN_UNIQUE_CONSTRAINT", DataType::Int64, true),
            Field::new("REFERENCED_TABLE_SCHEMA", DataType::Utf8, true),
            Field::new("REFERENCED_TABLE_NAME", DataType::Utf8, true),
            Field::new("REFERENCED_COLUMN_NAME", DataType::Utf8, true),
        ],
        vec![
            owned_str_col(vec![CATALOG_NAME.to_owned(); n]),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.constraint_name.clone()).collect()),
            owned_str_col(vec![CATALOG_NAME.to_owned(); n]),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.table.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.column_name.clone()).collect()),
            i64_col(rows.iter().map(|r| Some(r.ordinal)).collect()),
            null_i64_col(n),
            opt_str_col(vec![None; n]),
            opt_str_col(vec![None; n]),
            opt_str_col(vec![None; n]),
        ],
    )
}

struct TableConstraintRow {
    schema: String,
    constraint_name: String,
    table: String,
    constraint_type: String,
}

fn table_constraints_table(
    databases: &[ferrolap_catalog::DatabaseMeta],
    tables: &[TableMeta],
) -> Result<Arc<dyn TableProvider>> {
    let mut rows = Vec::new();
    for table in tables {
        let Some(db) = databases.iter().find(|db| db.id == table.db_id) else {
            continue;
        };
        let Some((constraint_name, constraint_type)) = table_constraint_identity(table) else {
            continue;
        };
        rows.push(TableConstraintRow {
            schema: db.name.clone(),
            constraint_name: constraint_name.to_owned(),
            table: table.name.clone(),
            constraint_type: constraint_type.to_owned(),
        });
    }
    let n = rows.len();
    mem_table(
        vec![
            Field::new("CONSTRAINT_CATALOG", DataType::Utf8, false),
            Field::new("CONSTRAINT_SCHEMA", DataType::Utf8, false),
            Field::new("CONSTRAINT_NAME", DataType::Utf8, false),
            Field::new("TABLE_SCHEMA", DataType::Utf8, false),
            Field::new("TABLE_NAME", DataType::Utf8, false),
            Field::new("CONSTRAINT_TYPE", DataType::Utf8, false),
            Field::new("ENFORCED", DataType::Utf8, false),
        ],
        vec![
            owned_str_col(vec![CATALOG_NAME.to_owned(); n]),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.constraint_name.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.schema.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.table.clone()).collect()),
            owned_str_col(rows.iter().map(|r| r.constraint_type.clone()).collect()),
            owned_str_col(vec!["YES".to_owned(); n]),
        ],
    )
}

fn referential_constraints_table() -> Result<Arc<dyn TableProvider>> {
    mem_table(
        vec![
            Field::new("CONSTRAINT_CATALOG", DataType::Utf8, false),
            Field::new("CONSTRAINT_SCHEMA", DataType::Utf8, false),
            Field::new("CONSTRAINT_NAME", DataType::Utf8, false),
            Field::new("UNIQUE_CONSTRAINT_CATALOG", DataType::Utf8, true),
            Field::new("UNIQUE_CONSTRAINT_SCHEMA", DataType::Utf8, true),
            Field::new("UNIQUE_CONSTRAINT_NAME", DataType::Utf8, true),
            Field::new("MATCH_OPTION", DataType::Utf8, false),
            Field::new("UPDATE_RULE", DataType::Utf8, false),
            Field::new("DELETE_RULE", DataType::Utf8, false),
            Field::new("TABLE_NAME", DataType::Utf8, false),
            Field::new("REFERENCED_TABLE_NAME", DataType::Utf8, false),
        ],
        vec![
            owned_str_col(Vec::new()),
            owned_str_col(Vec::new()),
            owned_str_col(Vec::new()),
            opt_str_col(Vec::new()),
            opt_str_col(Vec::new()),
            opt_str_col(Vec::new()),
            owned_str_col(Vec::new()),
            owned_str_col(Vec::new()),
            owned_str_col(Vec::new()),
            owned_str_col(Vec::new()),
            owned_str_col(Vec::new()),
        ],
    )
}

/// Index name and key columns for PrimaryKeys / UniqueKeys only.
fn index_key_columns(table: &TableMeta) -> Option<(&'static str, &[ColumnId])> {
    match table.keys_type {
        KeysType::PrimaryKeys => Some(("PRIMARY", table.primary_key.as_slice())),
        KeysType::UniqueKeys => Some(("UNIQUE", table.primary_key.as_slice())),
        KeysType::DupKeys | KeysType::AggregateKeys => None,
    }
}

fn table_constraint_identity(table: &TableMeta) -> Option<(&'static str, &'static str)> {
    match table.keys_type {
        KeysType::PrimaryKeys => Some(("PRIMARY", "PRIMARY KEY")),
        KeysType::UniqueKeys => Some(("UNIQUE", "UNIQUE")),
        KeysType::DupKeys | KeysType::AggregateKeys => None,
    }
}

fn find_column(table: &TableMeta, id: ColumnId) -> Option<&ColumnMeta> {
    table.columns.iter().find(|column| column.id == id)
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

/// 外部表在 `information_schema` 中的一行（含当前 schema 的列）。
struct ExternalTableRow {
    /// `<catalog>.<namespace>`。
    schema: String,
    table: String,
    columns: Vec<datafusion::arrow::datatypes::FieldRef>,
}

/// 列举全部外部目录的单级命名空间，返回 `<catalog>.<namespace>`（M9-5C）。
///
/// 单个目录失败（含不可达、多级命名空间、只提供 `credential`）时该目录的行缺席
/// 并记录警告，不影响其他行，与 `external_rows` 的裁定一致。
async fn external_namespace_rows(store: &dyn CatalogStore) -> Vec<String> {
    let catalogs = match store.list_external_catalogs().await {
        Ok(catalogs) => catalogs,
        Err(error) => {
            crate::push_statement_warning(format!(
                "cannot list external catalogs for information_schema: {error}"
            ));
            return Vec::new();
        }
    };
    let mut rows = Vec::new();
    for meta in catalogs {
        match crate::iceberg::list_external_namespaces(store, &meta.name).await {
            Ok(namespaces) => {
                rows.extend(
                    namespaces
                        .into_iter()
                        .map(|namespace| format!("{}.{}", meta.name, namespace)),
                );
            }
            Err(error) => {
                crate::push_statement_warning(format!(
                    "external catalog '{}' omitted from information_schema.schemata: {error}",
                    meta.name
                ));
            }
        }
    }
    rows
}

/// 列举全部外部目录的表。单个目录失败时该目录的行缺席并记录警告，
/// 不影响内部表结果（M9-4B 架构裁定）。
async fn external_rows(store: &dyn CatalogStore) -> Vec<ExternalTableRow> {
    let catalogs = match store.list_external_catalogs().await {
        Ok(catalogs) => catalogs,
        Err(error) => {
            crate::push_statement_warning(format!(
                "cannot list external catalogs for information_schema: {error}"
            ));
            return Vec::new();
        }
    };
    let mut rows = Vec::new();
    for meta in catalogs {
        let listed = crate::iceberg::list_external_catalog_tables(&meta.name, &meta).await;
        let listed = match listed {
            Ok(listed) => listed,
            Err(error) => {
                crate::push_statement_warning(format!(
                    "external catalog '{}' omitted from information_schema: {error}",
                    meta.name
                ));
                continue;
            }
        };
        for (namespace, table) in listed {
            match crate::iceberg::external_table_schema(store, &meta.name, &namespace, &table).await
            {
                Ok(schema) => rows.push(ExternalTableRow {
                    schema: format!("{}.{}", meta.name, namespace),
                    table,
                    columns: schema.fields().iter().cloned().collect(),
                }),
                Err(error) => {
                    crate::push_statement_warning(format!(
                        "external table '{}.{}.{}' omitted from information_schema: {error}",
                        meta.name, namespace, table
                    ));
                }
            }
        }
    }
    rows
}

/// 外部表 Arrow 类型对应的内部逻辑类型（与 `SHOW COLUMNS` 类型文本一致）。
pub(crate) fn arrow_to_logical(
    data_type: &datafusion::arrow::datatypes::DataType,
) -> Option<LogicalType> {
    use datafusion::arrow::datatypes::{DataType, TimeUnit};
    Some(match data_type {
        DataType::Boolean => LogicalType::Boolean,
        DataType::Int32 => LogicalType::Int,
        DataType::Int64 => LogicalType::BigInt,
        DataType::Float32 => LogicalType::Float32,
        DataType::Float64 => LogicalType::Float64,
        DataType::Decimal128(precision, scale) => LogicalType::Decimal {
            precision: *precision,
            scale: *scale,
        },
        DataType::Date32 => LogicalType::Date,
        DataType::Timestamp(TimeUnit::Microsecond, _) => LogicalType::Datetime,
        DataType::Utf8 => LogicalType::String,
        DataType::Binary => LogicalType::Varbinary,
        _ => return None,
    })
}

/// 外部表列在 `SHOW COLUMNS` / `information_schema.columns` 中的类型文本。
pub fn external_column_type(data_type: &datafusion::arrow::datatypes::DataType) -> String {
    match arrow_to_logical(data_type) {
        Some(logical) => logical.to_string(),
        None => data_type.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SCHEMA_NAME, VIRTUAL_VIEW_NAMES, canonical_view_name, matches_schema_name,
        virtual_view_columns,
    };
    use ferrolap_catalog::{ColumnMeta, KeysType, Orientation, TableMeta};
    use ferrolap_common::{ColumnId, DbId, TableId};
    use ferrolap_types::LogicalType;

    #[test]
    fn schema_name_matches_ascii_case_variants() {
        assert!(matches_schema_name(SCHEMA_NAME));
        assert!(matches_schema_name("INFORMATION_SCHEMA"));
        assert!(matches_schema_name("Information_Schema"));
        assert!(!matches_schema_name("information_schema_x"));
        assert!(!matches_schema_name("Information Schema"));
    }

    #[test]
    fn view_names_match_ascii_case_variants() {
        assert_eq!(canonical_view_name("TABLES"), Some("tables"));
        assert_eq!(canonical_view_name("Columns"), Some("columns"));
        assert_eq!(canonical_view_name("SCHEMATA"), Some("schemata"));
        assert_eq!(canonical_view_name("STATISTICS"), Some("statistics"));
        assert_eq!(
            canonical_view_name("KEY_COLUMN_USAGE"),
            Some("key_column_usage")
        );
        assert_eq!(
            canonical_view_name("TABLE_CONSTRAINTS"),
            Some("table_constraints")
        );
        assert_eq!(
            canonical_view_name("REFERENTIAL_CONSTRAINTS"),
            Some("referential_constraints")
        );
        assert_eq!(canonical_view_name("tables"), Some("tables"));
        assert_eq!(canonical_view_name("views"), Some("views"));
        assert_eq!(canonical_view_name("VIEWS"), Some("views"));
        assert_eq!(canonical_view_name("ROUTINES"), None);
        assert_eq!(canonical_view_name("PARAMETERS"), None);
        assert!(virtual_view_columns("TABLES").is_some());
        assert!(virtual_view_columns("STATISTICS").is_some());
        let views = virtual_view_columns("VIEWS").unwrap();
        assert_eq!(views.len(), 10);
        assert_eq!(views[3].name, "VIEW_DEFINITION");
        assert!(views.iter().all(|column| !column.nullable));
        assert_eq!(VIRTUAL_VIEW_NAMES.len(), 8);
        assert!(VIRTUAL_VIEW_NAMES.windows(2).all(|pair| pair[0] < pair[1]));
    }

    fn sample_table(keys_type: KeysType, key: Vec<ColumnId>) -> TableMeta {
        let mut table = TableMeta::duplicate_column(
            TableId(1),
            DbId(1),
            "t",
            vec![
                ColumnMeta {
                    id: ColumnId(1),
                    name: "id".to_owned(),
                    logical_type: LogicalType::Int,
                    nullable: false,
                    comment: None,
                },
                ColumnMeta {
                    id: ColumnId(2),
                    name: "label".to_owned(),
                    logical_type: LogicalType::Varchar { chars: 20 },
                    nullable: true,
                    comment: None,
                },
            ],
        );
        table.keys_type = keys_type;
        table.orientation = Orientation::Row;
        table.primary_key = key.clone();
        table.clustering_key = key;
        table
    }

    #[test]
    fn index_key_columns_only_for_primary_and_unique() {
        use super::index_key_columns;
        let primary = sample_table(KeysType::PrimaryKeys, vec![ColumnId(1)]);
        let (name, cols) = index_key_columns(&primary).unwrap();
        assert_eq!(name, "PRIMARY");
        assert_eq!(cols, &[ColumnId(1)]);
        let unique = sample_table(KeysType::UniqueKeys, vec![ColumnId(1)]);
        let (name, cols) = index_key_columns(&unique).unwrap();
        assert_eq!(name, "UNIQUE");
        assert_eq!(cols, &[ColumnId(1)]);
        assert!(index_key_columns(&sample_table(KeysType::DupKeys, vec![ColumnId(1)])).is_none());
        assert!(
            index_key_columns(&sample_table(KeysType::AggregateKeys, vec![ColumnId(1)])).is_none()
        );
    }
}
