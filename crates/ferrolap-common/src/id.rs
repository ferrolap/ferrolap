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

/// Process-local scheduling group. Phase 0 only distinguishes these two.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SchedulingGroupId {
    Default,
    Background,
}

/// Admission and log classifier. Phase 0 records it; it does not schedule.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JobKind {
    Query,
    Insert,
    StreamLoad,
    Compaction,
    ManifestMerge,
    Gc,
    RoutineLoad,
}
