use arrow::datatypes::DataType;

use ferrolap_common::{ColumnId, TableId};
use ferrolap_types::LogicalType;

/// User-written key model. Storage maps `UNIQUE KEY` onto the primary-key
/// implementation in phase 1; phase 0 still records the original spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeysType {
    DupKeys,
    UniqueKeys,
    PrimaryKeys,
    AggregateKeys,
}

/// Table orientation. `hybrid` is phase 2 and is never the default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Orientation {
    #[default]
    Column,
    Row,
    Hybrid,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ColumnMeta {
    pub id: ColumnId,
    pub name: String,
    pub logical_type: LogicalType,
    pub nullable: bool,
}

impl ColumnMeta {
    pub fn arrow_type(&self) -> DataType {
        self.logical_type.to_arrow()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TableMeta {
    pub id: TableId,
    pub name: String,
    pub schema_version: u32,
    pub keys_type: KeysType,
    pub primary_key: Vec<ColumnId>,
    pub orientation: Orientation,
    pub clustering_key: Vec<ColumnId>,
    pub columns: Vec<ColumnMeta>,
}

impl TableMeta {
    pub fn duplicate_column(
        id: TableId,
        name: impl Into<String>,
        columns: Vec<ColumnMeta>,
    ) -> Self {
        Self {
            id,
            name: name.into(),
            schema_version: 0,
            keys_type: KeysType::DupKeys,
            primary_key: Vec::new(),
            orientation: Orientation::Column,
            clustering_key: Vec::new(),
            columns,
        }
    }

    pub fn primary_key_row(
        id: TableId,
        name: impl Into<String>,
        primary_key: Vec<ColumnId>,
        columns: Vec<ColumnMeta>,
    ) -> Self {
        Self {
            id,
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
        let table = TableMeta::primary_key_row(TableId(7), "t", vec![ColumnId(1)], vec![column]);
        assert_eq!(table.keys_type, KeysType::PrimaryKeys);
        assert_eq!(table.orientation, Orientation::Row);
        assert_eq!(table.primary_key, vec![ColumnId(1)]);
        assert_eq!(table.columns[0].arrow_type(), DataType::Int64);
    }
}
