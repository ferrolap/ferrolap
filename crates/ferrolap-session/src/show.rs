use std::fmt::Write;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use ferrolap_catalog::{
    BucketScheme, CatalogStore, KeysType, Orientation, TableMeta, TxnInfo, TxnKind, TxnManager,
};
use ferrolap_common::{ColumnId, Error, ErrorKind, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::{
    INFORMATION_SCHEMA_NAME, VirtualViewColumn, matches_schema_name, virtual_view_columns,
};
use ferrolap_sql::ShowLoad;
use sqlparser::ast::{Ident, ObjectName};

use crate::{Engine, database_name, rows};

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

    /// Resolves the target of `SHOW [FULL] COLUMNS` / `DESC` / `DESCRIBE`.
    ///
    /// A qualified `information_schema.<view>`, or an unqualified view name when the
    /// session database is `information_schema`, describes the virtual view. Other
    /// names are looked up in the catalog as before.
    pub(super) async fn show_columns_target(
        &self,
        current: Option<&str>,
        name: &ObjectName,
    ) -> Result<ColumnsTarget> {
        let name = ferrolap_sql::table_name(name)?;
        let database = name
            .database
            .as_deref()
            .or(current)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?;
        if matches_schema_name(database) {
            return virtual_view_columns(&name.table)
                .map(ColumnsTarget::Virtual)
                .ok_or_else(|| {
                    Error::new(
                        ErrorKind::TableNotFound,
                        format!("table '{INFORMATION_SCHEMA_NAME}.{}' not found", name.table),
                    )
                });
        }
        self.catalog_table(database, &name.table)
            .await
            .map(ColumnsTarget::Catalog)
    }

    /// M9-4B：若 `DESC` / `SHOW COLUMNS` / `SHOW CREATE TABLE` 的目标是外部表，
    /// 返回其当前 schema；内部表返回 `None`。
    ///
    /// - 三段名 `<catalog>.<namespace>.<table>` 直接指向外部表；
    /// - 会话经 `USE <catalog>.<namespace>` 选中外部命名空间时，一段名是该命名空间
    ///   下的表，两段名 `<namespace>.<table>` 须与当前命名空间一致。
    pub(super) async fn external_show_schema(
        &self,
        current: Option<&str>,
        name: &ObjectName,
    ) -> Result<Option<arrow::datatypes::SchemaRef>> {
        let (catalog, namespace, table) = match ferrolap_sql::show_table_name(name)? {
            ferrolap_sql::ShowTableName::External {
                catalog,
                namespace,
                table,
            } => (catalog, namespace, table),
            ferrolap_sql::ShowTableName::Internal(internal) => {
                let Some((catalog, namespace)) = current.and_then(|c| c.split_once(":::")) else {
                    return Ok(None);
                };
                if let Some(database) = internal.database.as_deref()
                    && database != namespace
                {
                    return Err(Error::new(
                        ErrorKind::DatabaseNotFound,
                        format!("database '{database}' not found"),
                    ));
                }
                (catalog.to_owned(), namespace.to_owned(), internal.table)
            }
        };
        if let Some(schema) = ferrolap_query::iceberg::external_metadata_table_schema(
            &self.catalog,
            &catalog,
            &namespace,
            &table,
        )
        .await?
        {
            return Ok(Some(schema));
        }
        ferrolap_query::iceberg::external_table_schema(&self.catalog, &catalog, &namespace, &table)
            .await
            .map(Some)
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

/// Target resolved for `SHOW [FULL] COLUMNS` / `DESC` / `DESCRIBE`.
/// `SHOW COLUMNS` rows for an external Iceberg table, from its current schema.
pub(super) fn external_columns(
    schema: &arrow::datatypes::SchemaRef,
    full: bool,
) -> Result<QueryOutput> {
    let described = schema
        .fields()
        .iter()
        .map(|field| ColumnDescription {
            name: field.name().as_str(),
            column_type: ferrolap_query::external_column_type(field.data_type()),
            nullable: field.is_nullable(),
            key: "",
            comment: "",
        })
        .collect::<Vec<_>>();
    columns_output(&described, full)
}

pub(super) enum ColumnsTarget {
    /// A user table stored in the catalog.
    Catalog(TableMeta),
    /// An `information_schema` virtual view.
    Virtual(Vec<VirtualViewColumn>),
}

impl ColumnsTarget {
    pub(super) fn columns(&self, full: bool) -> Result<QueryOutput> {
        match self {
            Self::Catalog(table) => columns(table, full),
            Self::Virtual(columns) => virtual_columns(columns, full),
        }
    }
}

/// One row of the `SHOW COLUMNS` result, independent of where the column is defined.
struct ColumnDescription<'a> {
    name: &'a str,
    column_type: String,
    nullable: bool,
    key: &'a str,
    comment: &'a str,
}

pub(super) fn columns(table: &TableMeta, full: bool) -> Result<QueryOutput> {
    let (keys, key_label) = match table.keys_type {
        KeysType::PrimaryKeys => (&table.primary_key, "PRI"),
        KeysType::UniqueKeys => (&table.primary_key, "UNI"),
        KeysType::DupKeys | KeysType::AggregateKeys => (&table.clustering_key, "MUL"),
    };
    let described = table
        .columns
        .iter()
        .map(|col| ColumnDescription {
            name: col.name.as_str(),
            column_type: col.logical_type.to_string(),
            nullable: col.nullable,
            key: if keys.contains(&col.id) {
                key_label
            } else {
                ""
            },
            comment: col.comment.as_deref().unwrap_or(""),
        })
        .collect::<Vec<_>>();
    columns_output(&described, full)
}

/// `SHOW COLUMNS` rows for an `information_schema` virtual view: name, type, and
/// nullability follow the view's rows in `information_schema.columns`; virtual
/// columns have no key and no comment.
fn virtual_columns(columns: &[VirtualViewColumn], full: bool) -> Result<QueryOutput> {
    let described = columns
        .iter()
        .map(|col| ColumnDescription {
            name: col.name,
            column_type: col.column_type.to_owned(),
            nullable: col.nullable,
            key: "",
            comment: "",
        })
        .collect::<Vec<_>>();
    columns_output(&described, full)
}

fn columns_output(columns: &[ColumnDescription<'_>], full: bool) -> Result<QueryOutput> {
    let count = columns.len();
    let array = |values: Vec<&str>| Arc::new(StringArray::from(values)) as ArrayRef;
    let mut fields = vec![
        (
            "Field",
            false,
            array(columns.iter().map(|col| col.name).collect()),
        ),
        (
            "Type",
            false,
            Arc::new(StringArray::from_iter_values(
                columns.iter().map(|col| col.column_type.as_str()),
            )) as ArrayRef,
        ),
        (
            "Null",
            false,
            array(
                columns
                    .iter()
                    .map(|col| if col.nullable { "YES" } else { "NO" })
                    .collect(),
            ),
        ),
        (
            "Key",
            false,
            array(columns.iter().map(|col| col.key).collect()),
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
                array(columns.iter().map(|col| col.comment).collect()),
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

const SHOW_LOAD_MAX_ROWS: usize = 200;

const LOAD_TXN_KINDS: [TxnKind; 3] = [TxnKind::Insert, TxnKind::StreamLoad, TxnKind::Files];

pub(super) async fn show_load(
    engine: &Engine,
    current: Option<&str>,
    show: ShowLoad,
) -> Result<QueryOutput> {
    let db_name = match show.database {
        Some(name) => database_name(&name)?.to_owned(),
        None => current
            .map(str::to_owned)
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?,
    };
    let db = engine.database(&db_name).await?;
    let txns: Vec<TxnInfo> = match show.label.as_deref() {
        Some(label) => engine
            .transactions
            .by_label(db.id, label)
            .await?
            .into_iter()
            .collect(),
        None => {
            engine
                .transactions
                .list_db_txns(db.id, &LOAD_TXN_KINDS, SHOW_LOAD_MAX_ROWS)
                .await?
        }
    };
    show_load_rows(&txns)
}

fn show_load_rows(txns: &[TxnInfo]) -> Result<QueryOutput> {
    let txn_ids = Arc::new(Int64Array::from(
        txns.iter().map(|t| t.txn_id.0 as i64).collect::<Vec<_>>(),
    )) as ArrayRef;
    let labels = Arc::new(StringArray::from(
        txns.iter()
            .map(|t| t.label.as_deref().unwrap_or(""))
            .collect::<Vec<_>>(),
    )) as ArrayRef;
    let states = Arc::new(StringArray::from(
        txns.iter().map(|t| t.state.to_string()).collect::<Vec<_>>(),
    )) as ArrayRef;
    let kinds = Arc::new(StringArray::from(
        txns.iter().map(|t| t.kind.as_str()).collect::<Vec<_>>(),
    )) as ArrayRef;
    let table_ids = Arc::new(Int64Array::from(
        txns.iter()
            .map(|t| t.tables.first().map_or(0, |id| id.0 as i64))
            .collect::<Vec<_>>(),
    )) as ArrayRef;
    let messages = Arc::new(StringArray::from(
        txns.iter()
            .map(|t| t.reason.as_deref().unwrap_or(""))
            .collect::<Vec<_>>(),
    )) as ArrayRef;
    let created_at_ms = Arc::new(Int64Array::from(
        txns.iter().map(|t| t.start_ms as i64).collect::<Vec<_>>(),
    )) as ArrayRef;
    rows(RecordBatch::try_from_iter_with_nullable([
        ("TxnId", txn_ids, false),
        ("Label", labels, false),
        ("State", states, false),
        ("Kind", kinds, false),
        ("TableId", table_ids, false),
        ("Message", messages, false),
        ("CreatedAtMs", created_at_ms, false),
    ]))
}

/// `SHOW COMPUTE NODES` 的固定列，按 `node_id` 升序。
///
/// 单机未注册节点时返回 0 行，列结构不变。状态取 `NodeState` 的实际变体名。
pub(super) async fn show_compute_nodes(engine: &Engine) -> Result<QueryOutput> {
    let nodes = engine.list_registered_nodes().await?;
    let ids = nodes
        .iter()
        .map(|node| i64::try_from(node.node_id.0))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::internal("node id does not fit Int64"))?;
    let states = nodes
        .iter()
        .map(|node| node_state_name(node.state))
        .collect::<Vec<_>>();
    let roles = nodes
        .iter()
        .map(|node| roles_text(node.roles))
        .collect::<Vec<_>>();
    let rpc = nodes
        .iter()
        .map(|node| node.addrs.rpc.clone())
        .collect::<Vec<_>>();
    let flight = nodes
        .iter()
        .map(|node| node.addrs.flight.clone())
        .collect::<Vec<_>>();
    let mysql = nodes
        .iter()
        .map(|node| node.addrs.mysql.clone())
        .collect::<Vec<_>>();
    let http = nodes
        .iter()
        .map(|node| node.addrs.http.clone())
        .collect::<Vec<_>>();
    let cpu = nodes
        .iter()
        .map(|node| i32::try_from(node.resources.cpu_cores))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::internal("cpu_cores does not fit Int32"))?;
    let memory = nodes
        .iter()
        .map(|node| i64::try_from(node.resources.memory_bytes))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| Error::internal("memory_bytes does not fit Int64"))?;
    rows(RecordBatch::try_from_iter([
        (
            "NodeId",
            Arc::new(arrow::array::Int64Array::from(ids)) as ArrayRef,
        ),
        ("State", Arc::new(StringArray::from(states)) as ArrayRef),
        ("Roles", Arc::new(StringArray::from(roles)) as ArrayRef),
        ("RpcAddr", Arc::new(StringArray::from(rpc)) as ArrayRef),
        (
            "FlightAddr",
            Arc::new(StringArray::from(flight)) as ArrayRef,
        ),
        ("MysqlAddr", Arc::new(StringArray::from(mysql)) as ArrayRef),
        ("HttpAddr", Arc::new(StringArray::from(http)) as ArrayRef),
        (
            "CpuCores",
            Arc::new(arrow::array::Int32Array::from(cpu)) as ArrayRef,
        ),
        (
            "MemoryBytes",
            Arc::new(arrow::array::Int64Array::from(memory)) as ArrayRef,
        ),
    ]))
}

/// `NodeState` 的实际变体名，不合并、不改名。
pub fn node_state_name(state: ferrolap_catalog::NodeState) -> &'static str {
    match state {
        ferrolap_catalog::NodeState::Joining => "Joining",
        ferrolap_catalog::NodeState::Active => "Active",
        ferrolap_catalog::NodeState::Draining => "Draining",
        ferrolap_catalog::NodeState::Decommissioned => "Decommissioned",
    }
}

fn roles_text(roles: ferrolap_catalog::RoleSet) -> String {
    match (roles.metadata, roles.compute) {
        (true, true) => "metadata,compute".to_owned(),
        (true, false) => "metadata".to_owned(),
        (false, true) => "compute".to_owned(),
        (false, false) => String::new(),
    }
}

impl Engine {
    /// 读取 `NodeRegistry` 中的全部节点，按 `node_id` 升序。只读。
    #[doc(hidden)]
    pub async fn list_registered_nodes(&self) -> Result<Vec<ferrolap_catalog::NodeInfo>> {
        let store: Arc<dyn ferrolap_catalog::MetaStore> = self.metadata_store();
        let registry = ferrolap_catalog::NodeRegistry::new(Arc::new(store));
        let mut nodes = registry.list_nodes().await?;
        nodes.sort_by_key(|node| node.node_id);
        Ok(nodes)
    }
}
