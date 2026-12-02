use std::fmt;

use crate::{DbId, TxnId, TxnState};

/// What already exists. Protocols map each target to a different MySQL error.
///
/// Unique-key conflicts are a phase-1 condition (errno 1062). Phase 0 does not
/// use this target for unimplemented primary-key or unique-key writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AlreadyExistsTarget {
    /// Database already exists. MySQL 1007 / HY000.
    Database,
    /// Table already exists. MySQL 1050 / 42S01.
    Table,
    /// Primary-key or unique-key conflict after those writes exist. MySQL 1062 / 23000.
    UniqueKey,
    /// A transaction already owns the label. MySQL 1105 / HY000.
    Label {
        /// Database that scopes the label.
        db: DbId,
        /// Label already in use.
        label: String,
        /// Transaction that owns the label.
        existing_txn: TxnId,
        /// Current state of the owning transaction.
        existing_state: TxnState,
    },
}

impl fmt::Display for AlreadyExistsTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Database => "database",
            Self::Table => "table",
            Self::UniqueKey => "unique key",
            Self::Label { .. } => "label",
        })
    }
}

/// Error class a protocol frontend maps onto a wire error code.
///
/// Phase-0 primary-key and unique-key writes use [`ErrorKind::Unsupported`],
/// never [`ErrorKind::AlreadyExists`] and never [`ErrorKind::Conflict`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Invalid SQL syntax.
    Parse,
    /// A caller-supplied value or configuration is malformed or out of range
    /// (config parse, listen_ip, duration format, grace-period check, empty label).
    /// Not SQL syntax: that is `Parse`. Format-decode errors of stored data stay `Internal`.
    InvalidArgument,
    /// 会话尚未选择数据库。
    NoDatabaseSelected,
    /// The requested database does not exist.
    DatabaseNotFound,
    /// The requested table does not exist.
    TableNotFound,
    /// The requested column does not exist.
    ColumnNotFound,
    /// A column reference matches multiple columns or aliases. MySQL 1052 / 23000.
    AmbiguousColumn,
    /// The indicated target already exists.
    AlreadyExists(AlreadyExistsTarget),
    /// Authentication or authorization failed.
    AccessDenied,
    /// The operation or feature is unavailable.
    Unsupported,
    /// A concurrent change or incompatible state prevented the operation.
    Conflict,
    /// A resource limit prevented the operation.
    ResourceExhausted,
    /// The operation exceeded its time limit.
    Timeout,
    /// The operation was cancelled.
    Cancelled,
    /// 协议连接编号不存在。
    UnknownThread,
    /// An internal failure, including invalid storage encoding.
    Internal,
}

impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse => f.write_str("parse"),
            Self::InvalidArgument => f.write_str("invalid argument"),
            Self::NoDatabaseSelected => f.write_str("no database selected"),
            Self::DatabaseNotFound => f.write_str("database not found"),
            Self::TableNotFound => f.write_str("table not found"),
            Self::ColumnNotFound => f.write_str("column not found"),
            Self::AmbiguousColumn => f.write_str("ambiguous column"),
            Self::AlreadyExists(target) => write!(f, "already exists ({target})"),
            Self::AccessDenied => f.write_str("access denied"),
            Self::Unsupported => f.write_str("unsupported"),
            Self::Conflict => f.write_str("conflict"),
            Self::ResourceExhausted => f.write_str("resource exhausted"),
            Self::Timeout => f.write_str("timeout"),
            Self::UnknownThread => f.write_str("unknown thread"),
            Self::Cancelled => f.write_str("cancelled"),
            Self::Internal => f.write_str("internal"),
        }
    }
}

/// A categorized Ferrolap error with a diagnostic message and retry guidance.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{kind}: {message}")]
pub struct Error {
    kind: ErrorKind,
    message: String,
    retryable: bool,
}

impl Error {
    /// Construct an error with retries disabled by default.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            retryable: false,
        }
    }

    /// Construct a SQL syntax error.
    pub fn parse(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Parse, message)
    }

    /// Creates an error for a malformed or out-of-range caller argument.
    pub fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidArgument, message)
    }

    /// Construct an error for an unavailable operation or feature.
    pub fn unsupported(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Unsupported, message)
    }

    /// Construct a conflict error with retries disabled by default.
    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Conflict, message)
    }

    /// Construct an error for an existing target.
    pub fn already_exists(target: AlreadyExistsTarget, message: impl Into<String>) -> Self {
        Self::new(ErrorKind::AlreadyExists(target), message)
    }

    /// Creates a non-retryable error for a label owned by an existing transaction.
    ///
    /// M6 will implement the Stream Load HTTP mapping to `Label Already Exists`
    /// with `ExistingJobStatus` set from the existing transaction state.
    pub fn label_already_exists(
        db: DbId,
        label: impl Into<String>,
        existing_txn: TxnId,
        existing_state: TxnState,
    ) -> Self {
        let label = label.into();
        let message = format!(
            "label '{label}' already used by txn {} ({existing_state})",
            existing_txn.0
        );
        Self::already_exists(
            AlreadyExistsTarget::Label {
                db,
                label,
                existing_txn,
                existing_state,
            },
            message,
        )
    }

    /// Construct an internal error.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Internal, message)
    }

    /// Creates a retryable `Internal` error for a backend transient error
    /// after retries, as specified by the storage layer (§3.2).
    pub fn backend_transient(message: impl Into<String>) -> Self {
        Self::internal(message).with_retryable(true)
    }

    /// Sets whether the operation can be retried.
    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    /// Returns whether the operation can be retried.
    pub fn retryable(&self) -> bool {
        self.retryable
    }

    /// Return the error category.
    pub fn kind(&self) -> &ErrorKind {
        &self.kind
    }

    /// Return the diagnostic message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// Result type that defaults to the Ferrolap error.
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

    #[test]
    fn label_already_exists_reports_owner_and_is_not_retryable() {
        for (state, name) in [
            (TxnState::Prepare, "PREPARE"),
            (TxnState::Prepared, "PREPARED"),
            (TxnState::Visible, "VISIBLE"),
            (TxnState::Aborted, "ABORTED"),
        ] {
            let target = AlreadyExistsTarget::Label {
                db: DbId(7),
                label: "load-1".to_owned(),
                existing_txn: TxnId(42),
                existing_state: state,
            };
            let error = Error::label_already_exists(DbId(7), "load-1", TxnId(42), state);

            assert_eq!(target.to_string(), "label");
            let kind = ErrorKind::AlreadyExists(target);
            assert_eq!(kind.to_string(), "already exists (label)");
            assert_eq!(error.kind(), &kind);
            assert_eq!(
                error.message(),
                format!("label 'load-1' already used by txn 42 ({name})")
            );
            assert!(!error.retryable());
        }
    }

    #[test]
    fn retryable_defaults_to_false() {
        for kind in [
            ErrorKind::Parse,
            ErrorKind::InvalidArgument,
            ErrorKind::DatabaseNotFound,
            ErrorKind::TableNotFound,
            ErrorKind::ColumnNotFound,
            ErrorKind::AlreadyExists(AlreadyExistsTarget::Database),
            ErrorKind::AlreadyExists(AlreadyExistsTarget::Table),
            ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
            ErrorKind::AccessDenied,
            ErrorKind::Unsupported,
            ErrorKind::Conflict,
            ErrorKind::ResourceExhausted,
            ErrorKind::Timeout,
            ErrorKind::Cancelled,
            ErrorKind::Internal,
        ] {
            assert!(!Error::new(kind, "x").retryable());
        }

        for error in [
            Error::parse("x"),
            Error::unsupported("x"),
            Error::conflict("x"),
            Error::already_exists(AlreadyExistsTarget::Table, "x"),
            Error::internal("x"),
            Error::invalid_argument("x"),
        ] {
            assert!(!error.retryable());
        }
    }

    #[test]
    fn backend_transient_is_internal_and_retryable() {
        let error = Error::backend_transient("backend unavailable");
        assert_eq!(error.kind(), &ErrorKind::Internal);
        assert!(error.retryable());
        assert_eq!(error.message(), "backend unavailable");
    }

    #[test]
    fn with_retryable_toggles_flag() {
        let error = Error::internal("x").with_retryable(true);
        assert!(error.retryable());
        assert_eq!(error.kind(), &ErrorKind::Internal);
        assert_eq!(error.message(), "x");

        let error = error.with_retryable(false);
        assert!(!error.retryable());
        assert_eq!(error.kind(), &ErrorKind::Internal);
        assert_eq!(error.message(), "x");
    }

    #[test]
    fn retryable_is_part_of_equality_but_not_display() {
        let error = Error::internal("x");
        let retryable = error.clone().with_retryable(true);
        assert_ne!(error, retryable);
        assert_eq!(error.to_string(), retryable.to_string());
    }

    #[test]
    fn invalid_argument_constructor_and_display() {
        let error = Error::invalid_argument("bad");
        assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
        assert_eq!(error.to_string(), "invalid argument: bad");
    }
}
