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
}
