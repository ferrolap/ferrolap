use serde::{Deserialize, Serialize};

/// Monotonic table version. Zero is the empty snapshot created with the table.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Version(pub u64);

/// Storage engine shape. Catalog `orientation` uses the same three values.
/// The previous name of this enum is not part of the API.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EngineKind {
    Column,
    Row,
    Hybrid,
}
