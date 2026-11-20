use ferrolap_catalog::Orientation;
use serde::{Deserialize, Serialize};

/// Storage engine shape. Catalog `orientation` uses the same three values.
/// The previous name of this enum is not part of the API.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EngineKind {
    /// Column-oriented table engine.
    Column,
    /// Row-oriented table engine.
    Row,
    /// Hybrid row and column table engine.
    Hybrid,
}

impl From<Orientation> for EngineKind {
    fn from(orientation: Orientation) -> Self {
        match orientation {
            Orientation::Column => Self::Column,
            Orientation::Row => Self::Row,
            Orientation::Hybrid => Self::Hybrid,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_orientation_maps_to_column() {
        assert_eq!(EngineKind::from(Orientation::Column), EngineKind::Column);
    }

    #[test]
    fn row_orientation_maps_to_row() {
        assert_eq!(EngineKind::from(Orientation::Row), EngineKind::Row);
    }

    #[test]
    fn hybrid_orientation_maps_to_hybrid() {
        assert_eq!(EngineKind::from(Orientation::Hybrid), EngineKind::Hybrid);
    }

    #[test]
    fn orientation_mapping_is_exhaustive_and_one_to_one() {
        for orientation in [Orientation::Column, Orientation::Row, Orientation::Hybrid] {
            let expected = match orientation {
                Orientation::Column => EngineKind::Column,
                Orientation::Row => EngineKind::Row,
                Orientation::Hybrid => EngineKind::Hybrid,
            };
            assert_eq!(EngineKind::from(orientation), expected);
        }
    }
}
