use std::fmt;

use serde::{Deserialize, Serialize};

macro_rules! id_newtype {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub u64);
    };
}

id_newtype!(
    /// Monotonic table version. Zero is the empty snapshot created with the table.
    Version
);
id_newtype!(
    /// Internal database id. `MetaStore::next_id` allocates it.
    DbId
);
id_newtype!(
    /// Internal table id.
    TableId
);
id_newtype!(
    /// Internal external catalog id.
    ExternalCatalogId
);
id_newtype!(
    /// Transaction id allocated by `TxnManager`.
    TxnId
);
id_newtype!(
    /// Stable column id. Parquet field ids use this value.
    ColumnId
);
id_newtype!(
    /// Statement id inside one process.
    QueryId
);
id_newtype!(
    /// Cluster node id. `MetaStore::next_id(IdSequence::Node)` allocates it.
    NodeId
);

/// Transaction lifecycle state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxnState {
    /// In-flight transaction.
    Prepare,
    /// First phase complete, reserved for two-phase commit.
    Prepared,
    /// Transaction committed and its results are visible.
    Visible,
    /// Transaction ended without committing.
    Aborted,
}

impl fmt::Display for TxnState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Prepare => "PREPARE",
            Self::Prepared => "PREPARED",
            Self::Visible => "VISIBLE",
            Self::Aborted => "ABORTED",
        })
    }
}

/// Process-local scheduling group. Phase 0 only distinguishes these two.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SchedulingGroupId {
    /// Foreground work.
    Default,
    /// Background work.
    Background,
}

/// Admission and log classifier. Phase 0 records it; it does not schedule.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JobKind {
    /// Query execution.
    Query,
    /// SQL INSERT.
    Insert,
    /// HTTP Stream Load.
    StreamLoad,
    /// Data compaction.
    Compaction,
    /// Manifest consolidation.
    ManifestMerge,
    /// Garbage collection.
    Gc,
    /// Continuous ingestion via Routine Load.
    RoutineLoad,
}
