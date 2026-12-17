use ferrolap_catalog::{KeysType, Orientation, TableMeta};
use ferrolap_common::{Error, Result};

/// Returned for primary-key, unique-key, and `orientation=row` writes in phase 0.
pub const PHASE0_PK_UNIQUE_WRITE: &str = "phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1";

/// Phase 0 accepts a write only for a Duplicate table with no primary key and
/// `orientation=column`.
///
/// A non-empty `primary_key`, a non-duplicate key model, `orientation=row`, or
/// `orientation=hybrid` returns `ErrorKind::Unsupported`. The function does not
/// return a unique-key conflict and it does not report success.
/// Accepts Duplicate+column (phase 0) and PRIMARY/UNIQUE KEY + row (S1-B).
///
/// Unsupported combinations such as column+primary key or hybrid still return
/// `ErrorKind::Unsupported` and never a unique-key conflict.
pub fn ensure_table_write(table: &TableMeta) -> Result<()> {
    if table.keys_type == KeysType::DupKeys
        && table.primary_key.is_empty()
        && table.orientation == Orientation::Column
    {
        return Ok(());
    }
    if table.orientation == Orientation::Hybrid {
        return Err(Error::unsupported(
            "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly",
        ));
    }
    if table.orientation == Orientation::Row
        && matches!(
            table.keys_type,
            KeysType::PrimaryKeys | KeysType::UniqueKeys
        )
        && !table.primary_key.is_empty()
    {
        return Ok(());
    }
    if table.orientation == Orientation::Column
        && matches!(
            table.keys_type,
            KeysType::PrimaryKeys | KeysType::UniqueKeys
        )
    {
        return Err(Error::unsupported(
            "column orientation with primary key / unique key table writes is not implemented",
        ));
    }
    if !table.primary_key.is_empty()
        || matches!(
            table.keys_type,
            KeysType::PrimaryKeys | KeysType::UniqueKeys
        )
        || table.orientation == Orientation::Row
    {
        return Err(Error::unsupported(PHASE0_PK_UNIQUE_WRITE));
    }
    Err(Error::unsupported(
        "this table model is not implemented for writes",
    ))
}

/// Phase 0 accepts a write only for a Duplicate table with no primary key and
/// `orientation=column`.
///
/// A non-empty `primary_key`, a non-duplicate key model, `orientation=row`, or
/// `orientation=hybrid` returns `ErrorKind::Unsupported`. The function does not
/// return a unique-key conflict and it does not report success.
pub fn ensure_phase0_write(table: &TableMeta) -> Result<()> {
    if table.keys_type == KeysType::DupKeys
        && table.primary_key.is_empty()
        && table.orientation == Orientation::Column
    {
        return Ok(());
    }
    if table.orientation == Orientation::Hybrid {
        return Err(Error::unsupported(
            "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly",
        ));
    }
    if !table.primary_key.is_empty()
        || matches!(
            table.keys_type,
            KeysType::PrimaryKeys | KeysType::UniqueKeys
        )
        || table.orientation == Orientation::Row
    {
        return Err(Error::unsupported(PHASE0_PK_UNIQUE_WRITE));
    }
    Err(Error::unsupported(
        "this table model is not implemented in phase 0",
    ))
}

#[cfg(test)]
mod tests {
    use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId};

    use super::*;

    fn table(keys: KeysType, orientation: Orientation, primary_key: Vec<ColumnId>) -> TableMeta {
        TableMeta {
            keys_type: keys,
            primary_key,
            orientation,
            ..TableMeta::duplicate_column(TableId(1), DbId(8), "t", Vec::new())
        }
    }

    fn assert_rejected(table: &TableMeta) {
        let err = ensure_phase0_write(table).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(!matches!(err.kind(), ErrorKind::AlreadyExists(_)));
        assert!(!matches!(err.kind(), ErrorKind::Conflict));
    }

    #[test]
    fn duplicate_column_without_primary_key_is_allowed() {
        assert!(
            ensure_phase0_write(&table(KeysType::DupKeys, Orientation::Column, Vec::new())).is_ok()
        );
    }

    #[test]
    fn duplicate_column_with_primary_key_is_rejected() {
        let err = ensure_phase0_write(&table(
            KeysType::DupKeys,
            Orientation::Column,
            vec![ColumnId(1)],
        ))
        .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("phase 0"));
        assert!(!matches!(err.kind(), ErrorKind::AlreadyExists(_)));
    }

    #[test]
    fn primary_keys_are_rejected() {
        assert_rejected(&table(
            KeysType::PrimaryKeys,
            Orientation::Column,
            Vec::new(),
        ));
        assert_rejected(&table(
            KeysType::PrimaryKeys,
            Orientation::Row,
            vec![ColumnId(1)],
        ));
    }

    #[test]
    fn unique_keys_are_rejected() {
        assert_rejected(&table(
            KeysType::UniqueKeys,
            Orientation::Column,
            Vec::new(),
        ));
        assert_rejected(&table(
            KeysType::UniqueKeys,
            Orientation::Row,
            vec![ColumnId(1)],
        ));
    }

    #[test]
    fn row_orientation_is_rejected() {
        assert_rejected(&table(KeysType::DupKeys, Orientation::Row, Vec::new()));
    }

    #[test]
    fn hybrid_is_unsupported_and_not_a_duplicate_write() {
        let err = ensure_phase0_write(&table(KeysType::DupKeys, Orientation::Hybrid, Vec::new()))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("hybrid"));
        assert!(!err.message().contains("Duplicate"));
    }

    #[test]
    fn aggregate_keys_are_rejected() {
        assert_rejected(&table(
            KeysType::AggregateKeys,
            Orientation::Column,
            Vec::new(),
        ));
    }
}
