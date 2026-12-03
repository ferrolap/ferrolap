use ferrolap_common::{AlreadyExistsTarget, ErrorKind};

/// MySQL errno and SQLSTATE for one [`ErrorKind`].
///
/// Phase-0 unimplemented primary-key and unique-key writes are
/// [`ErrorKind::Unsupported`] (1235 / 42000). [`AlreadyExistsTarget::UniqueKey`]
/// is reserved for phase-1 conflicts (1062 / 23000) and is not that condition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MysqlMappedError {
    /// Numeric MySQL error code.
    pub errno: u16,
    /// Five-character SQLSTATE.
    pub sqlstate: &'static str,
}

/// Maps invalid arguments to ER_WRONG_ARGUMENTS (1210 / HY000), distinct from
/// parse errors (1064) and unsupported operations (1235).
pub fn map_error_kind(kind: &ErrorKind) -> MysqlMappedError {
    match kind {
        ErrorKind::Parse => MysqlMappedError {
            errno: 1064,
            sqlstate: "42000",
        },
        ErrorKind::InvalidArgument => MysqlMappedError {
            errno: 1210,
            sqlstate: "HY000",
        },
        ErrorKind::NoDatabaseSelected => MysqlMappedError {
            errno: 1046,
            sqlstate: "3D000",
        },
        ErrorKind::DatabaseNotFound => MysqlMappedError {
            errno: 1049,
            sqlstate: "42000",
        },
        ErrorKind::TableNotFound => MysqlMappedError {
            errno: 1146,
            sqlstate: "42S02",
        },
        ErrorKind::AmbiguousColumn => MysqlMappedError {
            errno: 1052,
            sqlstate: "23000",
        },
        ErrorKind::ColumnNotFound => MysqlMappedError {
            errno: 1054,
            sqlstate: "42S22",
        },
        ErrorKind::AlreadyExists(AlreadyExistsTarget::Table) => MysqlMappedError {
            errno: 1050,
            sqlstate: "42S01",
        },
        ErrorKind::AlreadyExists(AlreadyExistsTarget::Database) => MysqlMappedError {
            errno: 1007,
            sqlstate: "HY000",
        },
        ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey) => MysqlMappedError {
            errno: 1062,
            sqlstate: "23000",
        },
        ErrorKind::AccessDenied => MysqlMappedError {
            errno: 1045,
            sqlstate: "28000",
        },
        ErrorKind::Unsupported => MysqlMappedError {
            errno: 1235,
            sqlstate: "42000",
        },
        ErrorKind::AlreadyExists(AlreadyExistsTarget::Label { .. })
        | ErrorKind::Conflict
        | ErrorKind::ResourceExhausted
        | ErrorKind::Internal => MysqlMappedError {
            errno: 1105,
            sqlstate: "HY000",
        },
        ErrorKind::Timeout => MysqlMappedError {
            errno: 3024,
            sqlstate: "HY000",
        },
        ErrorKind::UnknownThread => MysqlMappedError {
            errno: 1094,
            sqlstate: "HY000",
        },
        ErrorKind::Cancelled => MysqlMappedError {
            errno: 1317,
            sqlstate: "70100",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_common::{DbId, Error, TxnId, TxnState};

    #[test]
    fn ambiguous_column_maps_to_mysql_1052() {
        assert_eq!(
            map_error_kind(&ErrorKind::AmbiguousColumn),
            MysqlMappedError {
                errno: 1052,
                sqlstate: "23000",
            }
        );
    }

    #[test]
    fn mapping_separates_exists_conflict_and_unsupported() {
        assert_eq!(
            map_error_kind(&ErrorKind::Unsupported),
            MysqlMappedError {
                errno: 1235,
                sqlstate: "42000",
            }
        );
        assert_eq!(
            map_error_kind(&ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey)),
            MysqlMappedError {
                errno: 1062,
                sqlstate: "23000"
            }
        );
        assert_eq!(
            map_error_kind(&ErrorKind::AlreadyExists(AlreadyExistsTarget::Table)),
            MysqlMappedError {
                errno: 1050,
                sqlstate: "42S01",
            }
        );
        assert_eq!(
            map_error_kind(&ErrorKind::AlreadyExists(AlreadyExistsTarget::Database)),
            MysqlMappedError {
                errno: 1007,
                sqlstate: "HY000",
            }
        );
        assert_eq!(map_error_kind(&ErrorKind::Conflict).errno, 1105);
        assert_eq!(map_error_kind(&ErrorKind::Timeout).errno, 3024);
        assert_eq!(map_error_kind(&ErrorKind::Cancelled).errno, 1317);
    }

    #[test]
    fn label_already_exists_maps_to_1105_hy000() {
        let error = Error::label_already_exists(DbId(7), "load-1", TxnId(42), TxnState::Visible);
        let mapped = map_error_kind(error.kind());
        assert_eq!(
            mapped,
            MysqlMappedError {
                errno: 1105,
                sqlstate: "HY000",
            }
        );
        assert_ne!(mapped.errno, 1062);
    }

    #[test]
    fn invalid_argument_maps_to_1210_hy000() {
        let mapped = map_error_kind(&ErrorKind::InvalidArgument);
        assert_eq!(
            mapped,
            MysqlMappedError {
                errno: 1210,
                sqlstate: "HY000",
            }
        );
        for kind in [
            ErrorKind::Parse,
            ErrorKind::Unsupported,
            ErrorKind::Internal,
        ] {
            assert_ne!(mapped, map_error_kind(&kind));
        }
    }
}
