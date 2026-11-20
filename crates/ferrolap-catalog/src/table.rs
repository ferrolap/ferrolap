use arrow::datatypes::DataType;

use ferrolap_common::{ColumnId, DbId, TableId};
use ferrolap_types::LogicalType;

/// User-written key model. Storage maps `UNIQUE KEY` onto the primary-key
/// implementation in phase 1; phase 0 still records the original spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeysType {
    /// Duplicate-key model that permits multiple rows per key.
    DupKeys,
    /// Unique-key table model.
    UniqueKeys,
    /// Primary-key table model.
    PrimaryKeys,
    /// Aggregate-key table model.
    AggregateKeys,
}

/// Table orientation. `hybrid` is phase 2 and is never the default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Orientation {
    /// Column-oriented storage.
    #[default]
    Column,
    /// Row-oriented storage.
    Row,
    /// Hybrid row and column storage.
    Hybrid,
}

/// Logical schema metadata for a column.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnMeta {
    /// Column identifier.
    pub id: ColumnId,
    /// Column name.
    pub name: String,
    /// Logical SQL type.
    pub logical_type: LogicalType,
    /// Whether the column permits SQL NULL.
    pub nullable: bool,
}

impl ColumnMeta {
    /// Return the Arrow data type used for this column.
    pub fn arrow_type(&self) -> DataType {
        self.logical_type.to_arrow()
    }
}

/// Catalog metadata for a table.
#[derive(Clone, Debug, PartialEq)]
pub struct TableMeta {
    /// Table identifier.
    pub id: TableId,
    /// Database that currently owns this table.
    ///
    /// The storage layout uses this ID only at creation. The head's
    /// `snapshot_path` and GC tombstones' `storage_prefix` are authoritative
    /// thereafter and must never be recomputed from this field.
    /// A future cross-database RENAME changes only this ID and leaves objects
    /// at their original paths. That operation is outside the scope of M1.
    pub db_id: DbId,
    /// Table name.
    pub name: String,
    /// Version of the table schema.
    pub schema_version: u32,
    /// Key model of the table.
    pub keys_type: KeysType,
    /// Primary-key columns in key order.
    pub primary_key: Vec<ColumnId>,
    /// Physical storage orientation.
    pub orientation: Orientation,
    /// Clustering columns in sort order.
    pub clustering_key: Vec<ColumnId>,
    /// Columns in schema order.
    pub columns: Vec<ColumnMeta>,
}

impl TableMeta {
    /// Builds metadata for a column-oriented Duplicate table.
    pub fn duplicate_column(
        id: TableId,
        db_id: DbId,
        name: impl Into<String>,
        columns: Vec<ColumnMeta>,
    ) -> Self {
        Self {
            id,
            db_id,
            name: name.into(),
            schema_version: 0,
            keys_type: KeysType::DupKeys,
            primary_key: Vec::new(),
            orientation: Orientation::Column,
            clustering_key: Vec::new(),
            columns,
        }
    }

    /// Builds metadata for a row-oriented primary-key table.
    pub fn primary_key_row(
        id: TableId,
        db_id: DbId,
        name: impl Into<String>,
        primary_key: Vec<ColumnId>,
        columns: Vec<ColumnMeta>,
    ) -> Self {
        Self {
            id,
            db_id,
            name: name.into(),
            schema_version: 0,
            keys_type: KeysType::PrimaryKeys,
            primary_key,
            orientation: Orientation::Row,
            clustering_key: Vec::new(),
            columns,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phase0_table_records_key_and_orientation() {
        let column = ColumnMeta {
            id: ColumnId(1),
            name: "id".to_owned(),
            logical_type: LogicalType::BigInt,
            nullable: false,
        };
        let table =
            TableMeta::primary_key_row(TableId(7), DbId(2), "t", vec![ColumnId(1)], vec![column]);
        assert_eq!(table.db_id, DbId(2));
        assert_eq!(table.keys_type, KeysType::PrimaryKeys);
        assert_eq!(table.orientation, Orientation::Row);
        assert_eq!(table.primary_key, vec![ColumnId(1)]);
        assert_eq!(table.columns[0].arrow_type(), DataType::Int64);
    }
}
