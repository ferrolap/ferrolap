use ferrolap_catalog::{KeysType, Orientation};
use ferrolap_common::{Error, Result};

/// Returned for primary-key, unique-key, and `orientation=row` writes in phase 0.
pub const PHASE0_PK_UNIQUE_WRITE: &str = "phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1";

/// Phase 0 persists Duplicate tables with `orientation=column` only.
///
/// Every other combination returns `ErrorKind::Unsupported`. It does not
/// return a unique-key conflict and it does not report success.
pub fn ensure_phase0_write(keys: KeysType, orientation: Orientation) -> Result<()> {
    if keys == KeysType::DupKeys && orientation == Orientation::Column {
        return Ok(());
    }
    if orientation == Orientation::Hybrid {
        return Err(Error::unsupported(
            "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly",
        ));
    }
    if matches!(keys, KeysType::PrimaryKeys | KeysType::UniqueKeys)
        || orientation == Orientation::Row
    {
        return Err(Error::unsupported(PHASE0_PK_UNIQUE_WRITE));
    }
    Err(Error::unsupported(
        "this table model is not implemented in phase 0",
    ))
}

#[cfg(test)]
mod tests {
    use ferrolap_common::ErrorKind;

    use super::*;

    #[test]
    fn duplicate_column_is_the_only_phase0_write() {
        assert!(ensure_phase0_write(KeysType::DupKeys, Orientation::Column).is_ok());
    }

    #[test]
    fn pk_unique_and_row_writes_are_unsupported() {
        for (keys, orientation) in [
            (KeysType::PrimaryKeys, Orientation::Column),
            (KeysType::PrimaryKeys, Orientation::Row),
            (KeysType::UniqueKeys, Orientation::Column),
            (KeysType::UniqueKeys, Orientation::Row),
            (KeysType::DupKeys, Orientation::Row),
        ] {
            let err = ensure_phase0_write(keys, orientation).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
            assert!(err.message().contains("phase 0"));
            assert!(!matches!(err.kind(), ErrorKind::AlreadyExists(_)));
            assert!(!matches!(err.kind(), ErrorKind::Conflict));
        }
    }

    #[test]
    fn hybrid_is_unsupported_and_not_a_duplicate_write() {
        let err = ensure_phase0_write(KeysType::DupKeys, Orientation::Hybrid).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("hybrid"));
        assert!(!err.message().contains("Duplicate"));
    }
}
