//! NDV sketches. Encode, decode, and merge live only in this crate.
//!
//! Design: `docs/design/query-engine.md` §5 and `docs/design/phase1-standalone-mvp.md`
//! §4.2 (D7). Storage files keep the bytes opaque.
//!
//! The implementation is `datasketches` 0.6.0 HyperLogLog with `lg_k` = 12.

#![deny(missing_docs)]

use std::hash::Hash;

use datasketches::hll::{HllSketch, HllType, HllUnion};
use ferrolap_common::{Error, Result};
use ferrolap_types::LogicalType;

/// Base-two logarithm of the configured HyperLogLog sketch size parameter.
pub const NDV_HLL_LG_K: u8 = 12;

/// Touches the logical-type crate so statistics stay aligned with SQL types
/// without depending on DataFusion.
pub fn stat_type_is_numeric(logical: &LogicalType) -> bool {
    matches!(
        logical,
        LogicalType::TinyInt
            | LogicalType::SmallInt
            | LogicalType::Int
            | LogicalType::BigInt
            | LogicalType::Float32
            | LogicalType::Float64
            | LogicalType::Decimal { .. }
    )
}

/// Build and serialize an NDV sketch from hashable values.
pub fn encode_ndv<T: Hash>(values: impl IntoIterator<Item = T>) -> Result<Vec<u8>> {
    let mut sketch = HllSketch::new(NDV_HLL_LG_K, HllType::Hll8)
        .map_err(|err| Error::internal(err.to_string()))?;
    for value in values {
        sketch.update(value);
    }
    if sketch.lg_config_k() != NDV_HLL_LG_K {
        return Err(Error::internal("ndv sketch lg_k mismatch"));
    }
    Ok(sketch.serialize())
}

/// Decode a sketch and estimate the number of distinct values.
pub fn decode_ndv_estimate(bytes: &[u8]) -> Result<f64> {
    let sketch = load(bytes)?;
    Ok(sketch.estimate())
}

/// Serialize the union of the supplied sketches.
pub fn merge_ndv(parts: &[impl AsRef<[u8]>]) -> Result<Vec<u8>> {
    let mut union = HllUnion::new(NDV_HLL_LG_K).map_err(|err| Error::internal(err.to_string()))?;
    for part in parts {
        union.update(&load(part.as_ref())?);
    }
    Ok(union.to_sketch(HllType::Hll8).serialize())
}

fn load(bytes: &[u8]) -> Result<HllSketch> {
    let sketch = HllSketch::deserialize(bytes).map_err(|err| Error::internal(err.to_string()))?;
    if sketch.lg_config_k() != NDV_HLL_LG_K {
        return Err(Error::internal(format!(
            "ndv sketch lg_k {} is not {NDV_HLL_LG_K}",
            sketch.lg_config_k()
        )));
    }
    Ok(sketch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hll_roundtrip_and_merge_stay_in_this_crate() {
        let left = encode_ndv(["a", "b"]).unwrap();
        let right = encode_ndv(["c"]).unwrap();
        let estimate = decode_ndv_estimate(&left).unwrap();
        assert!(estimate > 1.0 && estimate < 3.0);
        let merged = merge_ndv(&[&left, &right]).unwrap();
        assert!(decode_ndv_estimate(&merged).unwrap() > estimate);
        assert!(stat_type_is_numeric(&LogicalType::BigInt));
        assert!(!stat_type_is_numeric(&LogicalType::String));
    }
}
