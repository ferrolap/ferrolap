//! Catalog objects, `MetaStore`, and `TxnManager`.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §5.5, `docs/design/metadata.md`
//! (r2.5), and `docs/design/storage-layer.md` §3.6.
//!
//! `CommitExtras` lives here so `TxnManager::commit_extras` does not depend on
//! `ferrolap-storage-api`. The storage crate re-exports it. `Committer` accepts
//! only `CommitExtras` and does not take a `TxnManager`.

#![deny(missing_docs)]

#[cfg(any(test, feature = "conformance"))]
pub mod conformance;

mod keys;
#[cfg(feature = "mem-store")]
mod mem_store;
mod meta;
mod record;
mod table;
mod txn;

/// Transaction lifecycle state shared with the common error types.
///
/// ```
/// use ferrolap_catalog::TxnState;
///
/// let state: ferrolap_common::TxnState = TxnState::Prepared;
/// assert_eq!(state.to_string(), "PREPARED");
/// ```
pub use ferrolap_common::TxnState;
pub use keys::table_head_key;
#[cfg(feature = "mem-store")]
pub use mem_store::{ManualClock, MemMetaStore};
pub use meta::{
    BatchOutcome, IdSequence, KEY_SPACE_END_LEN, KeyRange, LeaseId, LeaseInfo, LimitKind,
    ListCursor, ListPage, MetaError, MetaExpect, MetaKey, MetaLimits, MetaOp, MetaResult,
    MetaStore, MetaWrite, ReadConsistency, ReadOptions, Revision, WatchEvent, WatchStart,
    WatchStream, watch_stream_from_fn,
};
pub use record::{
    LABEL_RECORD_FORMAT_VERSION, LabelRecord, TxnOwner, decode_label_record, encode_label_record,
};
pub use table::{BucketScheme, ColumnMeta, KeysType, Orientation, PartitionScheme, TableMeta};
pub use txn::{
    AbortReason, BeginTxn, CommitExtras, CommittedVersion, StubTxnManager, TxnConflict, TxnHandle,
    TxnInfo, TxnKind, TxnManager,
};

mod txn_keys;
mod txn_manager;

pub use txn_manager::MetaTxnManager;
mod catalog;
mod catalog_record;
mod ddl;
mod external;
mod node;
mod secret;

pub use catalog::{
    CatalogStore, HeadPrefix, MetaCatalogStore, ViewValidator, normalize_table_name,
};
pub use catalog_record::{
    DatabaseMeta, DatabaseState, OrphanTombstone, SchemaHistory, TableDropMarker,
    decode_database_meta, decode_external_catalog_meta, decode_external_catalog_name,
    decode_orphan_tombstone, decode_schema_history, decode_table_drop, decode_table_meta,
    encode_database_meta, encode_external_catalog_meta, encode_external_catalog_name,
    encode_orphan_tombstone, encode_schema_history, encode_table_drop, encode_table_meta,
    validate_storage_prefix,
};
pub use ddl::{
    AddColumnDefinition, ColumnPosition, Ddl, StoredView, TableDefinition, TableName,
    ViewDefinition,
};
pub use external::{
    EXTERNAL_CATALOG_PROPERTY_KEYS, ExternalCatalogKind, ExternalCatalogMeta,
    RESERVED_CATALOG_NAMES, is_reserved_catalog_name, is_sensitive_property,
    validate_external_catalog_properties, validate_iceberg_rest_uri, validate_storage_endpoint,
};
pub use keys::{
    database_key, database_name_key, drop_table_key, external_catalog_key,
    external_catalog_name_key, node_key, node_prefix, orphan_database_key, orphan_table_key,
    routine_load_job_key, routine_load_job_name_key, routine_load_job_name_prefix,
    routine_load_job_prefix, routine_load_progress_key, routine_load_progress_prefix,
    schema_history_key, secret_key, secret_prefix, table_key, table_name_key,
};
pub use node::{
    BuildInfo, DEFAULT_NODE_LEASE_TTL, NodeAddrs, NodeInfo, NodeRegistry, NodeResources, NodeState,
    RoleSet, decode_node_info, encode_node_info,
};
pub use secret::{
    EnvAndFileMasterKeyProvider, EnvelopeCipher, KafkaSecretPayload, MASTER_KEY_ENV, MasterKey,
    MasterKeyProvider, S3SecretPayload, SECRET_FORMAT_VERSION, SecretKind, SecretMeta,
    SecretPayload, SecretRecord, SecretStore, StaticMasterKeyProvider, validate_secret_name,
};
