use serde::{Deserialize, Serialize};

/// Storage engine shape. Catalog `orientation` uses the same three values.
/// The previous name of this enum is not part of the API.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EngineKind {
    Column,
    Row,
    Hybrid,
}
