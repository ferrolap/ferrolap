use ferrolap_common::{ColumnId, DbId, TableId};
use ferrolap_types::BUCKET_SCHEME_V1;

use crate::{BucketScheme, ColumnMeta, KeysType, Orientation, PartitionScheme, TableMeta};

/// Case-sensitive catalog name of a table, with an optional database qualifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableName {
    /// Explicit database name, or the current database when absent.
    pub database: Option<String>,
    /// Table name.
    pub table: String,
}

/// Validated schema and options for CREATE TABLE.
#[derive(Clone, Debug, PartialEq)]
pub struct TableDefinition {
    /// Table name and optional database qualifier.
    pub name: TableName,
    /// Whether an existing table makes this statement a no-op.
    pub if_not_exists: bool,
    /// User-selected key model.
    pub keys_type: KeysType,
    /// Key columns in statement order, or the default Duplicate sort key.
    pub key: Vec<ColumnId>,
    /// Table orientation.
    pub orientation: Orientation,
    /// Bucket routing and bucket count for the default partition.
    pub bucket_scheme: BucketScheme,
    /// Table columns in definition order.
    pub columns: Vec<ColumnMeta>,
}

impl TableDefinition {
    /// Assigns catalog IDs to the validated definition.
    pub fn into_meta(self, db_id: DbId, id: TableId) -> TableMeta {
        TableMeta {
            id,
            db_id,
            name: self.name.table,
            schema_version: 0,
            keys_type: self.keys_type,
            primary_key: match self.keys_type {
                KeysType::PrimaryKeys | KeysType::UniqueKeys => self.key.clone(),
                _ => Vec::new(),
            },
            orientation: self.orientation,
            clustering_key: self.key,
            partition_scheme: PartitionScheme::Default,
            bucket_scheme: self.bucket_scheme,
            bucket_scheme_version: BUCKET_SCHEME_V1,
            columns: self.columns,
        }
    }
}

/// Where to place a newly added column in the current column order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ColumnPosition {
    /// Append after the last current column.
    End,
    /// Insert as the first column.
    First,
    /// Insert immediately after the named column.
    After(String),
}

/// Validated ADD COLUMN payload. The catalog assigns `ColumnId`.
#[derive(Clone, Debug, PartialEq)]
pub struct AddColumnDefinition {
    /// Column name as written by the user.
    pub name: String,
    /// Logical SQL type, already accepted by CREATE TABLE rules.
    pub logical_type: ferrolap_types::LogicalType,
    /// Must be true; NOT NULL is rejected during SQL validation.
    pub nullable: bool,
    /// Optional column comment.
    pub comment: Option<String>,
    /// Placement among current columns.
    pub position: ColumnPosition,
}

/// Validated phase-0 DDL ready for catalog and storage execution.
#[derive(Clone, Debug, PartialEq)]
pub enum Ddl {
    /// Creates a database.
    CreateDatabase {
        /// Original database name.
        name: String,
        /// Whether an existing database makes this statement a no-op.
        if_not_exists: bool,
    },
    /// Drops a database.
    DropDatabase {
        /// Original database name.
        name: String,
        /// Whether an absent database makes this statement a no-op.
        if_exists: bool,
        /// Whether to drop tables in the database.
        force: bool,
    },
    /// Creates a table.
    CreateTable(TableDefinition),
    /// Drops a table.
    DropTable {
        /// Name of the table to drop.
        name: TableName,
        /// Whether an absent table makes this statement a no-op.
        if_exists: bool,
    },
    /// Validates the target of TRUNCATE TABLE.
    TruncateTable {
        /// Name of the table to truncate.
        name: TableName,
        /// Whether an absent table makes this statement a no-op.
        if_exists: bool,
    },
    /// Creates an in-memory view for the process lifetime.
    CreateView(ViewDefinition),
    /// Drops an in-memory view.
    DropView {
        /// Name of the view to drop.
        name: TableName,
        /// Whether an absent view makes this statement a no-op.
        if_exists: bool,
    },
    /// 手动触发一张表的数据 Compaction（`ADMIN COMPACT TABLE`）。
    AdminCompactTable {
        /// 目标表名，可带库名。
        name: TableName,
    },
    /// Adds one nullable column to a base table.
    AlterTableAddColumn {
        /// Target table name.
        name: TableName,
        /// Whether an existing column makes this statement a no-op.
        if_not_exists: bool,
        /// Column to add.
        column: AddColumnDefinition,
    },
    /// Drops one column from a base table.
    AlterTableDropColumn {
        /// Target table name.
        name: TableName,
        /// Whether a missing column makes this statement a no-op.
        if_exists: bool,
        /// Column name to drop.
        column: String,
    },
    /// Creates an external catalog (M9).
    CreateExternalCatalog {
        /// Catalog name.
        name: String,
        /// Whether an existing catalog makes this statement a no-op.
        if_not_exists: bool,
        /// Catalog kind parsed from the type property.
        kind: crate::ExternalCatalogKind,
        /// Validated property map.
        properties: std::collections::BTreeMap<String, String>,
    },
    /// Drops an external catalog (M9).
    DropExternalCatalog {
        /// Catalog name.
        name: String,
        /// Whether an absent catalog makes this statement a no-op.
        if_exists: bool,
    },
    /// 创建加密 Secret（S1-L6）。
    CreateSecret {
        /// Secret 名称。
        name: String,
        /// 同名已存在时是否按无操作成功返回。
        if_not_exists: bool,
        /// 已校验的凭据载荷（`Debug` 输出已脱敏）。
        payload: crate::SecretPayload,
    },
    /// 删除 Secret（S1-L6）。
    DropSecret {
        /// Secret 名称。
        name: String,
        /// 不存在时是否按无操作成功返回。
        if_exists: bool,
    },
}

/// Validated schema and options for CREATE VIEW.
///
/// The defining query is stored as SQL text so this crate does not depend on
/// sqlparser. Views are process-local and are not written to the metadata store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewDefinition {
    /// View name and optional database qualifier.
    pub name: TableName,
    /// Whether to replace an existing view with the same name.
    pub or_replace: bool,
    /// Whether an existing view makes this statement a no-op.
    pub if_not_exists: bool,
    /// Optional column aliases from the view column list.
    pub columns: Vec<String>,
    /// Defining query stored as SQL text.
    pub query: String,
}

/// In-memory view stored by the catalog for the process lifetime.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredView {
    /// View name within its database, using MySQL table-name spelling.
    pub name: String,
    /// Optional column aliases from CREATE VIEW.
    pub columns: Vec<String>,
    /// Defining query SQL.
    pub query: String,
}
