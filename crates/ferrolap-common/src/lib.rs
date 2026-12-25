//! Shared errors, identifiers, and startup configuration.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.2 and §3.4 (error kinds),
//! §6.6 (how protocols map those kinds), and §7.3 (configuration and Q-T12).

#![deny(missing_docs)]

mod config;
mod error;
mod id;
mod ops_metrics;

pub mod files_messages;

pub use config::{
    AuthConfig, AuthUser, COMMIT_MAX_RETRIES_LIMIT, Config, DEFAULT_COMMIT_MAX_RETRIES, HttpConfig,
    IMPLICIT_ROOT_USER, MysqlConfig, PostgresConfig, QueryConfig, SecurityConfig, ServerConfig,
    StorageBackend, StorageCacheConfig, StorageCompactionConfig, StorageConfig, StorageS3Config,
    effective_auth_users, is_loopback_host, listen_ip, parse_duration, parse_size,
};
pub use error::{AlreadyExistsTarget, Error, ErrorKind, Result};
pub use id::{
    ColumnId, DbId, ExternalCatalogId, JobKind, NodeId, QueryId, SchedulingGroupId, TableId, TxnId,
    TxnState, Version,
};
pub use ops_metrics::{
    CompactionKind, CompactionStatus, LoadJob, LoadPhase, LoadStatus, OpsMetrics, QueryStatus,
    RejectReason, StmtKind, WireProtocol,
};
