use std::fmt;

/// What already exists. Protocols map each target to a different MySQL error.
///
/// Unique-key conflicts are a phase-1 condition (errno 1062). Phase 0 does not
/// use this target for unimplemented primary-key or unique-key writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlreadyExistsTarget {
    /// Database already exists. MySQL 1007 / HY000.
    Database,
    /// Table already exists. MySQL 1050 / 42S01.
    Table,
    /// Primary-key or unique-key conflict after those writes exist. MySQL 1062 / 23000.
    UniqueKey,
}

impl fmt::Display for AlreadyExistsTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Database => "database",
            Self::Table => "table",
            Self::UniqueKey => "unique key",
        })
    }
}

/// Error class a protocol frontend maps onto a wire error code.
///
/// Phase-0 primary-key and unique-key writes use [`ErrorKind::Unsupported`],
/// never [`ErrorKind::AlreadyExists`] and never [`ErrorKind::Conflict`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    Parse,
    DatabaseNotFound,
    TableNotFound,
    ColumnNotFound,
    AlreadyExists(AlreadyExistsTarget),
    AccessDenied,
    Unsupported,
    Conflict,
    ResourceExhausted,
    Timeout,
    Cancelled,
    Internal,
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse => f.write_str("parse"),
            Self::DatabaseNotFound => f.write_str("database not found"),
            Self::TableNotFound => f.write_str("table not found"),
            Self::ColumnNotFound => f.write_str("column not found"),
            Self::AlreadyExists(target) => write!(f, "already exists ({target})"),
            Self::AccessDenied => f.write_str("access denied"),
            Self::Unsupported => f.write_str("unsupported"),
            Self::Conflict => f.write_str("conflict"),
            Self::ResourceExhausted => f.write_str("resource exhausted"),
            Self::Timeout => f.write_str("timeout"),
            Self::Cancelled => f.write_str("cancelled"),
            Self::Internal => f.write_str("internal"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{kind}: {message}")]
pub struct Error {
    kind: ErrorKind,
    message: String,
}

impl Error {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn parse(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Parse, message)
    }

    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unsupported, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Conflict, message)
    }

    pub fn already_exists(target: AlreadyExistsTarget, message: impl Into<String>) -> Self {
        Self::new(ErrorKind::AlreadyExists(target), message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }

    pub fn kind(&self) -> &ErrorKind {
        &self.kind
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn already_exists_targets_are_distinct() {
        let database = Error::already_exists(AlreadyExistsTarget::Database, "db");
        let table = Error::already_exists(AlreadyExistsTarget::Table, "t");
        let unique = Error::already_exists(AlreadyExistsTarget::UniqueKey, "pk");
        assert_ne!(database.kind(), table.kind());
        assert_ne!(table.kind(), unique.kind());
        assert_ne!(
            Error::conflict("cas").kind(),
            Error::unsupported("phase 0").kind()
        );
    }
}
