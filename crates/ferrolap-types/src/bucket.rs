//! Versioned bucket hash and its per-type value encoding.
//!
//! This module is the single public entry for bucket hashing: the write path,
//! query-side bucket pruning and shuffle all encode values through
//! [`BucketValue`] (or [`bucket_value_at`] for Arrow arrays) and hash them
//! through [`bucket_id`] / [`bucket_hash`]. The encoding below is frozen as
//! [`BUCKET_SCHEME_V1`] (architect ruling on PR #65, C1); any change to it,
//! including the golden vectors in the tests, breaks V1 and needs a new
//! scheme version.
//!
//! V1 encoding of one non-NULL value of the column's *declared* type:
//!
//! - TINYINT / SMALLINT / INT / BIGINT, DATE (Date32 days) and DATETIME
//!   (`Timestamp(Microsecond, None)` microseconds): sign-extended to `i64`,
//!   8 bytes little-endian, no type tag (equal values of different integer
//!   widths hash alike).
//! - FLOAT / DOUBLE: widened to `f64`, bits as 8 bytes little-endian, `-0.0`
//!   folded into `+0.0`, every NaN folded into `0x7FF8000000000000`.
//! - DECIMAL(p, s): the unscaled integer at the column's declared scale,
//!   `i128` 16 bytes little-endian; the scale is not normalised per value.
//! - BOOLEAN: one byte, `false = 0x00`, `true = 0x01`.
//! - CHAR / VARCHAR / STRING (and JSON): the stored UTF-8 bytes, no collation,
//!   trailing spaces kept.
//! - VARBINARY: the raw bytes.
//! - NULL: the [`HashInput::Null`] sentinel.
//!
//! Multi-column keys are fed in definition order; [`bucket_hash_value`] adds
//! the version prefix and per-part tags and lengths, and the bucket id is
//! `hash % buckets` (unsigned).
//!
//! The hash is defined on the declared column type: callers comparing a
//! constant or a join peer must first cast it to the distribution column's
//! declared type (including the DECIMAL scale) and skip bucket pruning when
//! the cast is lossy.

use arrow::array::{Array, AsArray};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimeUnit, TimestampMicrosecondType,
};

use ferrolap_common::{Error, Result};

/// Bucket scheme V1: FNV-1a 64 over the encoding documented in this module.
/// NULL values share one bucket. Strings are UTF-8 bytes.
pub const BUCKET_SCHEME_V1: u32 = 1;

/// Canonical NaN bit pattern of the V1 float encoding.
const CANONICAL_NAN_BITS: u64 = 0x7FF8_0000_0000_0000;

/// One input component of a bucket hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HashInput<'a> {
    /// A SQL NULL component.
    Null,
    /// An encoded non-NULL component.
    Bytes(&'a [u8]),
}

/// One value of a distribution column, typed by the column's declared type.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum BucketValue<'a> {
    /// SQL NULL.
    Null,
    /// TINYINT.
    Int8(i8),
    /// SMALLINT.
    Int16(i16),
    /// INT.
    Int32(i32),
    /// BIGINT.
    Int64(i64),
    /// DATE as days since the Unix epoch (Arrow `Date32`).
    Date32(i32),
    /// DATETIME as microseconds since the Unix epoch, no time zone.
    TimestampMicros(i64),
    /// FLOAT.
    Float32(f32),
    /// DOUBLE.
    Float64(f64),
    /// DECIMAL(p, s) as its unscaled integer at the column's declared scale.
    Decimal128(i128),
    /// BOOLEAN.
    Boolean(bool),
    /// CHAR / VARCHAR / STRING / JSON, as stored (trailing spaces kept).
    Utf8(&'a str),
    /// VARBINARY.
    Binary(&'a [u8]),
}

impl BucketValue<'_> {
    /// Write the V1 encoding of this value into `out` (cleared first).
    ///
    /// Returns `false` for NULL, which has no bytes and hashes as
    /// [`HashInput::Null`].
    pub fn encode_v1(&self, out: &mut Vec<u8>) -> bool {
        out.clear();
        match *self {
            Self::Null => return false,
            Self::Int8(value) => push_i64(out, i64::from(value)),
            Self::Int16(value) => push_i64(out, i64::from(value)),
            Self::Int32(value) | Self::Date32(value) => push_i64(out, i64::from(value)),
            Self::Int64(value) | Self::TimestampMicros(value) => push_i64(out, value),
            Self::Float32(value) => push_f64(out, f64::from(value)),
            Self::Float64(value) => push_f64(out, value),
            Self::Decimal128(value) => out.extend_from_slice(&value.to_le_bytes()),
            Self::Boolean(value) => out.push(u8::from(value)),
            Self::Utf8(value) => out.extend_from_slice(value.as_bytes()),
            Self::Binary(value) => out.extend_from_slice(value),
        }
        true
    }
}

fn push_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_f64(out: &mut Vec<u8>, value: f64) {
    let bits = if value.is_nan() {
        CANONICAL_NAN_BITS
    } else if value == 0.0 {
        // Both `+0.0` and `-0.0`.
        0
    } else {
        value.to_bits()
    };
    out.extend_from_slice(&bits.to_le_bytes());
}

/// Read row `row` of an Arrow array as a [`BucketValue`].
///
/// Supports the Arrow types of the SQL logical types
/// (`LogicalType::to_arrow`); other types are `Unsupported`.
pub fn bucket_value_at(array: &dyn Array, row: usize) -> Result<BucketValue<'_>> {
    if array.is_null(row) {
        return Ok(BucketValue::Null);
    }
    Ok(match array.data_type() {
        DataType::Boolean => BucketValue::Boolean(array.as_boolean().value(row)),
        DataType::Int8 => BucketValue::Int8(array.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => BucketValue::Int16(array.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => BucketValue::Int32(array.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => BucketValue::Int64(array.as_primitive::<Int64Type>().value(row)),
        DataType::Date32 => BucketValue::Date32(array.as_primitive::<Date32Type>().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, None) => BucketValue::TimestampMicros(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
        ),
        DataType::Float32 => BucketValue::Float32(array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => BucketValue::Float64(array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(_, _) => {
            BucketValue::Decimal128(array.as_primitive::<Decimal128Type>().value(row))
        }
        DataType::Utf8 => BucketValue::Utf8(array.as_string::<i32>().value(row)),
        DataType::Binary => BucketValue::Binary(array.as_binary::<i32>().value(row)),
        other => {
            return Err(Error::unsupported(format!(
                "bucket hash does not support Arrow type {other}"
            )));
        }
    })
}

/// 64-bit V1 hash: FNV-1a over a version prefix and tagged parts.
/// Empty bytes and NULL do not collide.
pub fn bucket_hash_value(scheme_version: u32, parts: &[HashInput<'_>]) -> Result<u64> {
    if scheme_version != BUCKET_SCHEME_V1 {
        return Err(Error::unsupported(format!(
            "bucket scheme {scheme_version} is not implemented"
        )));
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&scheme_version.to_le_bytes());
    for part in parts {
        match part {
            HashInput::Null => bytes.push(0),
            HashInput::Bytes(value) => {
                bytes.push(1);
                bytes.extend_from_slice(
                    &(u32::try_from(value.len()).unwrap_or(u32::MAX)).to_le_bytes(),
                );
                bytes.extend_from_slice(value);
            }
        }
    }
    Ok(fnv1a64(&bytes))
}

/// Bucket id of already encoded parts: [`bucket_hash_value`] `% buckets`.
pub fn bucket_hash(scheme_version: u32, parts: &[HashInput<'_>], buckets: u32) -> Result<u32> {
    if buckets == 0 {
        return Err(Error::internal("bucket count must be non-zero"));
    }
    let hash = bucket_hash_value(scheme_version, parts)?;
    Ok(u32::try_from(hash % u64::from(buckets)).unwrap_or(0))
}

/// Bucket id of one distribution key, values in distribution-column order.
pub fn bucket_id(scheme_version: u32, values: &[BucketValue<'_>], buckets: u32) -> Result<u32> {
    let encoded: Vec<Option<Vec<u8>>> = values
        .iter()
        .map(|value| {
            let mut out = Vec::new();
            value.encode_v1(&mut out).then_some(out)
        })
        .collect();
    let parts: Vec<HashInput<'_>> = encoded
        .iter()
        .map(|bytes| match bytes {
            Some(bytes) => HashInput::Bytes(bytes),
            None => HashInput::Null,
        })
        .collect();
    bucket_hash(scheme_version, &parts, buckets)
}

fn fnv1a64(data: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

#[cfg(test)]
mod golden {
    //! Golden vectors of `BUCKET_SCHEME_V1`. A change to any constant here
    //! breaks V1. The hashes were cross-checked against an independent
    //! reference implementation written from the C1 ruling text.

    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
        Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };

    use super::*;
    use BucketValue as V;

    /// `(name, equivalent single values, expected V1 bytes, hash, id % 16, id % 7)`.
    type Vector = (
        &'static str,
        Vec<BucketValue<'static>>,
        Vec<u8>,
        u64,
        u32,
        u32,
    );

    fn le64(bits: u64) -> Vec<u8> {
        bits.to_le_bytes().to_vec()
    }

    fn f32_bits(bits: u32) -> BucketValue<'static> {
        V::Float32(f32::from_bits(bits))
    }

    fn f64_bits(bits: u64) -> BucketValue<'static> {
        V::Float64(f64::from_bits(bits))
    }

    fn vectors() -> Vec<Vector> {
        vec![
            // Integers: sign-extended to i64, no width tag.
            (
                "int 42",
                vec![V::Int8(42), V::Int16(42), V::Int32(42), V::Int64(42)],
                le64(42),
                0x7e31_d1d6_7a9c_f14d,
                13,
                5,
            ),
            (
                "int -1",
                vec![V::Int8(-1), V::Int16(-1), V::Int32(-1), V::Int64(-1)],
                vec![0xff; 8],
                0x81d4_0ad7_ab93_72df,
                15,
                1,
            ),
            (
                "int -128",
                vec![
                    V::Int8(i8::MIN),
                    V::Int16(-128),
                    V::Int32(-128),
                    V::Int64(-128),
                ],
                vec![0x80, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
                0x6bb7_21ef_e31a_5b70,
                0,
                1,
            ),
            (
                "bigint min",
                vec![V::Int64(i64::MIN)],
                vec![0, 0, 0, 0, 0, 0, 0, 0x80],
                0xe4f8_c67e_db18_c9e7,
                7,
                2,
            ),
            // DATE: Date32 days; DATETIME: Timestamp(µs, None) microseconds.
            (
                "date 2022-01-08",
                vec![V::Date32(19_000)],
                le64(19_000),
                0x6083_cdcf_c96d_ed3d,
                13,
                3,
            ),
            (
                "date 1969-12-31",
                vec![V::Date32(-1)],
                vec![0xff; 8],
                0x81d4_0ad7_ab93_72df,
                15,
                1,
            ),
            (
                "datetime 2023-11-14 22:13:20.123456",
                vec![V::TimestampMicros(1_700_000_000_123_456)],
                le64(1_700_000_000_123_456),
                0x7438_3b1c_0dc3_60c5,
                5,
                5,
            ),
            // FLOAT / DOUBLE: f64 bits, -0.0 → +0.0, NaN → 0x7FF8000000000000.
            (
                "double 1.5",
                vec![V::Float32(1.5), V::Float64(1.5)],
                le64(0x3ff8_0000_0000_0000),
                0xe80c_8b7e_ddb5_847e,
                14,
                5,
            ),
            // Finite FLOAT values that round when stored as f32: the f32
            // value is widened exactly, so it differs from the DOUBLE literal.
            (
                "float 0.1 (f32 0x3DCCCCCD)",
                vec![
                    f32_bits(0x3dcc_cccd),
                    V::Float64(f64::from(f32::from_bits(0x3dcc_cccd))),
                ],
                le64(0x3fb9_9999_a000_0000),
                0x04d6_e1f5_7028_eedd,
                13,
                1,
            ),
            (
                "double 0.1",
                vec![V::Float64(0.1)],
                le64(0x3fb9_9999_9999_999a),
                0x7128_78d2_c997_8716,
                6,
                5,
            ),
            (
                "float 16777217 rounds to 16777216 (f32 0x4B800000)",
                vec![f32_bits(0x4b80_0000), V::Float64(16_777_216.0)],
                le64(0x4170_0000_0000_0000),
                0xe674_a57e_dc5a_e3e4,
                4,
                4,
            ),
            (
                "float -0.001 (f32 0xBA83126F)",
                vec![f32_bits(0xba83_126f)],
                le64(0xbf50_624d_e000_0000),
                0xb878_1411_3604_39f9,
                9,
                5,
            ),
            (
                "double ±0",
                vec![
                    V::Float32(0.0),
                    V::Float32(-0.0),
                    V::Float64(0.0),
                    V::Float64(-0.0),
                ],
                le64(0),
                0xe4f8_467e_db17_f067,
                7,
                3,
            ),
            (
                "NaN payloads",
                vec![
                    f64_bits(0x7ff8_0000_0000_0000),
                    f64_bits(0xfff8_0000_0000_0000),
                    f64_bits(0x7ff0_0000_0000_0001),
                    f64_bits(0x7fff_ffff_ffff_ffff),
                    f64_bits(0xffff_ffff_ffff_ffff),
                    f32_bits(0x7fc0_0000),
                    f32_bits(0xffc0_0001),
                    f32_bits(0x7f80_0001),
                ],
                le64(0x7ff8_0000_0000_0000),
                0xe80c_cb7e_ddb5_f13e,
                14,
                1,
            ),
            // DECIMAL: unscaled i128 at the declared scale; no normalisation.
            (
                "decimal 1.50 (scale 2)",
                vec![V::Decimal128(150)],
                150_i128.to_le_bytes().to_vec(),
                0xd966_1ebf_2fa4_c6a9,
                9,
                1,
            ),
            (
                "decimal 1.5 (scale 1)",
                vec![V::Decimal128(15)],
                15_i128.to_le_bytes().to_vec(),
                0x8163_9b41_3fc4_90f0,
                0,
                6,
            ),
            (
                "decimal -1.50 (scale 2)",
                vec![V::Decimal128(-150)],
                (-150_i128).to_le_bytes().to_vec(),
                0xddbb_a82f_aa6a_d6da,
                10,
                6,
            ),
            // BOOLEAN.
            (
                "false",
                vec![V::Boolean(false)],
                vec![0x00],
                0x2115_67d1_0e49_291a,
                10,
                5,
            ),
            (
                "true",
                vec![V::Boolean(true)],
                vec![0x01],
                0x2115_68d1_0e49_2acd,
                13,
                1,
            ),
            // CHAR / VARCHAR / STRING: raw UTF-8, trailing spaces kept.
            (
                "'ab'",
                vec![V::Utf8("ab")],
                b"ab".to_vec(),
                0xa2a8_1a08_5746_5eb2,
                2,
                1,
            ),
            (
                "'ab  '",
                vec![V::Utf8("ab  ")],
                b"ab  ".to_vec(),
                0x3de4_934a_bb34_a514,
                4,
                3,
            ),
            (
                "'café'",
                vec![V::Utf8("café"), V::Binary("café".as_bytes())],
                vec![b'c', b'a', b'f', 0xc3, 0xa9],
                0x3bab_b65a_6879_7e18,
                8,
                3,
            ),
            (
                "''",
                vec![V::Utf8(""), V::Binary(b"")],
                Vec::new(),
                0x5f49_1007_0d44_9e0f,
                15,
                0,
            ),
            // VARBINARY.
            (
                "x'00ff10'",
                vec![V::Binary(&[0x00, 0xff, 0x10])],
                vec![0x00, 0xff, 0x10],
                0x2f4f_1ba3_d8b1_1533,
                3,
                5,
            ),
        ]
    }

    #[test]
    fn single_column_golden_vectors() {
        for (name, values, bytes, hash, b16, b7) in vectors() {
            for value in values {
                let mut out = Vec::new();
                assert!(value.encode_v1(&mut out), "{name}: {value:?}");
                assert_eq!(out, bytes, "{name}: encoding of {value:?}");
                let parts = [HashInput::Bytes(&out)];
                assert_eq!(
                    bucket_hash_value(BUCKET_SCHEME_V1, &parts).unwrap(),
                    hash,
                    "{name}: hash of {value:?}"
                );
                assert_eq!(
                    bucket_id(BUCKET_SCHEME_V1, &[value], 16).unwrap(),
                    b16,
                    "{name}"
                );
                assert_eq!(
                    bucket_id(BUCKET_SCHEME_V1, &[value], 7).unwrap(),
                    b7,
                    "{name}"
                );
            }
        }
    }

    #[test]
    fn null_and_multi_column_golden_vectors() {
        let mut out = vec![1];
        assert!(!V::Null.encode_v1(&mut out));
        assert!(out.is_empty());
        assert_eq!(
            bucket_hash_value(BUCKET_SCHEME_V1, &[HashInput::Null]).unwrap(),
            0xd80d_6cae_a7dc_7eec
        );
        assert_eq!(bucket_id(BUCKET_SCHEME_V1, &[V::Null], 16).unwrap(), 12);
        assert_eq!(bucket_id(BUCKET_SCHEME_V1, &[V::Null], 7).unwrap(), 0);

        // Definition order, version prefix, per-part tags and lengths.
        let key = [V::Int32(7), V::Utf8("x"), V::Null];
        let parts = [
            HashInput::Bytes(&[7, 0, 0, 0, 0, 0, 0, 0]),
            HashInput::Bytes(b"x"),
            HashInput::Null,
        ];
        assert_eq!(
            bucket_hash_value(BUCKET_SCHEME_V1, &parts).unwrap(),
            0xa270_2aab_e205_4eba
        );
        assert_eq!(bucket_id(BUCKET_SCHEME_V1, &key, 16).unwrap(), 10);
        assert_eq!(bucket_id(BUCKET_SCHEME_V1, &key, 7).unwrap(), 1);
        let swapped = [V::Utf8("x"), V::Int64(7), V::Null];
        let swapped_parts = [parts[1], parts[0], parts[2]];
        assert_eq!(
            bucket_hash_value(BUCKET_SCHEME_V1, &swapped_parts).unwrap(),
            0xea23_8e22_d612_f402
        );
        assert_eq!(bucket_id(BUCKET_SCHEME_V1, &swapped, 16).unwrap(), 2);
        assert_eq!(bucket_id(BUCKET_SCHEME_V1, &swapped, 7).unwrap(), 1);
    }

    #[test]
    fn arrow_decimals_of_different_declared_scales_have_fixed_buckets() {
        // 1.50 as DECIMAL(10,2) is unscaled 150; 1.5 as DECIMAL(10,1) is 15.
        // V1 does not normalise the scale, so the buckets differ.
        let cases: [(ArrayRef, u32, u32); 2] = [
            (
                Arc::new(
                    Decimal128Array::from(vec![150])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                9,
                1,
            ),
            (
                Arc::new(
                    Decimal128Array::from(vec![15])
                        .with_precision_and_scale(10, 1)
                        .unwrap(),
                ),
                0,
                6,
            ),
        ];
        for (array, b16, b7) in cases {
            let value = bucket_value_at(array.as_ref(), 0).unwrap();
            assert_eq!(bucket_id(BUCKET_SCHEME_V1, &[value], 16).unwrap(), b16);
            assert_eq!(bucket_id(BUCKET_SCHEME_V1, &[value], 7).unwrap(), b7);
        }
    }

    #[test]
    fn arrow_values_use_the_same_encoding() {
        let cases: Vec<(ArrayRef, BucketValue<'static>)> = vec![
            (Arc::new(Int8Array::from(vec![-1])), V::Int64(-1)),
            (Arc::new(Int16Array::from(vec![42])), V::Int64(42)),
            (Arc::new(Int32Array::from(vec![42])), V::Int64(42)),
            (
                Arc::new(Int64Array::from(vec![i64::MIN])),
                V::Int64(i64::MIN),
            ),
            (Arc::new(Date32Array::from(vec![19_000])), V::Date32(19_000)),
            (
                Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456])),
                V::TimestampMicros(1_700_000_000_123_456),
            ),
            (
                Arc::new(Float32Array::from(vec![f32::from_bits(0xffc0_0001)])),
                f64_bits(0x7ff8_0000_0000_0000),
            ),
            (Arc::new(Float64Array::from(vec![-0.0])), V::Float64(0.0)),
            (
                Arc::new(
                    Decimal128Array::from(vec![150])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                V::Decimal128(150),
            ),
            (Arc::new(BooleanArray::from(vec![true])), V::Boolean(true)),
            (Arc::new(StringArray::from(vec!["ab  "])), V::Utf8("ab  ")),
            (
                Arc::new(BinaryArray::from(vec![&[0x00_u8, 0xff, 0x10][..]])),
                V::Binary(&[0x00, 0xff, 0x10]),
            ),
            (Arc::new(Int32Array::from(vec![None])), V::Null),
        ];
        for (array, expected) in cases {
            let value = bucket_value_at(array.as_ref(), 0).unwrap();
            let (mut got, mut want) = (Vec::new(), Vec::new());
            assert_eq!(
                value.encode_v1(&mut got),
                expected.encode_v1(&mut want),
                "{}",
                array.data_type()
            );
            assert_eq!(got, want, "{}", array.data_type());
        }
        let unsupported: ArrayRef = Arc::new(arrow::array::UInt8Array::from(vec![1]));
        assert_eq!(
            bucket_value_at(unsupported.as_ref(), 0).unwrap_err().kind(),
            &ferrolap_common::ErrorKind::Unsupported
        );
    }
}
