//! Logical types, `VARCHAR(n)` character length, and the versioned bucket hash.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.2 and §7.1 (A3).
//! This crate depends on workspace `arrow` directly and does not depend on DataFusion.
//! Wire protocol type codes live in `ferrolap-protocol-mysql`, not here.

#![deny(missing_docs)]

use std::fmt;

use arrow::datatypes::{DataType, TimeUnit};

use ferrolap_common::{Error, Result};

/// Phase-0 bucket hash. NULL values share one bucket. Strings are UTF-8 bytes.
pub const BUCKET_SCHEME_V1: u32 = 1;

/// SQL logical column types supported by the shared type mapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogicalType {
    /// Boolean value.
    Boolean,
    /// Signed 8-bit integer.
    TinyInt,
    /// Signed 16-bit integer.
    SmallInt,
    /// Signed 32-bit integer.
    Int,
    /// Signed 64-bit integer.
    BigInt,
    /// Single-precision floating-point value.
    Float32,
    /// Double-precision floating-point value.
    Float64,
    /// Fixed-point decimal.
    Decimal {
        /// Total decimal precision in digits.
        precision: u8,
        /// Base-ten scale.
        scale: i8,
    },
    /// Calendar date.
    Date,
    /// Timestamp with microsecond precision and no time zone.
    Datetime,
    /// Fixed-length character string.
    Char {
        /// Declared length in Unicode scalar values.
        chars: u32,
    },
    /// Variable-length character string with a declared limit.
    Varchar {
        /// Declared length in Unicode scalar values.
        chars: u32,
    },
    /// Variable-length UTF-8 text.
    String,
    /// Variable-length binary data.
    Varbinary,
    /// JSON represented as UTF-8 text.
    Json,
}

impl fmt::Display for LogicalType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Boolean => "BOOLEAN",
            Self::TinyInt => "TINYINT",
            Self::SmallInt => "SMALLINT",
            Self::Int => "INT",
            Self::BigInt => "BIGINT",
            Self::Float32 => "FLOAT",
            Self::Float64 => "DOUBLE",
            Self::Decimal { precision, scale } => return write!(f, "DECIMAL({precision},{scale})"),
            Self::Date => "DATE",
            Self::Datetime => "DATETIME",
            Self::Char { chars } => return write!(f, "CHAR({chars})"),
            Self::Varchar { chars } => return write!(f, "VARCHAR({chars})"),
            Self::String => "STRING",
            Self::Varbinary => "VARBINARY",
            Self::Json => "JSON",
        })
    }
}

impl LogicalType {
    /// Return the Arrow in-memory data type for this logical type.
    pub fn to_arrow(&self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::TinyInt => DataType::Int8,
            Self::SmallInt => DataType::Int16,
            Self::Int => DataType::Int32,
            Self::BigInt => DataType::Int64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale),
            Self::Date => DataType::Date32,
            Self::Datetime => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Char { .. } | Self::Varchar { .. } | Self::String | Self::Json => DataType::Utf8,
            Self::Varbinary => DataType::Binary,
        }
    }
}

/// Result of checking a string against a VARCHAR character limit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VarcharCheck {
    /// The value fits within the limit.
    Ok {
        /// Number of Unicode scalar values.
        chars: usize,
        /// Number of UTF-8 bytes.
        bytes: usize,
    },
    /// The value exceeds the character limit.
    TooManyChars {
        /// Actual number of Unicode scalar values.
        chars: usize,
        /// Maximum number allowed.
        limit: usize,
    },
}

/// `VARCHAR(n)` counts Unicode scalar values. UTF-8 then occupies at most `4n` bytes.
pub fn check_varchar_chars(value: &str, limit: usize) -> VarcharCheck {
    let chars = value.chars().count();
    if chars > limit {
        VarcharCheck::TooManyChars { chars, limit }
    } else {
        debug_assert!(value.len() <= limit.saturating_mul(4));
        VarcharCheck::Ok {
            chars,
            bytes: value.len(),
        }
    }
}

/// One input component of a bucket hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HashInput<'a> {
    /// A SQL NULL component.
    Null,
    /// An encoded non-NULL component.
    Bytes(&'a [u8]),
}

/// FNV-1a over a version prefix and tagged parts. Empty bytes and NULL do not collide.
pub fn bucket_hash(scheme_version: u32, parts: &[HashInput<'_>], buckets: u32) -> Result<u32> {
    if buckets == 0 {
        return Err(Error::internal("bucket count must be non-zero"));
    }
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
    let hash = fnv1a64(&bytes);
    Ok(u32::try_from(hash % u64::from(buckets)).unwrap_or(0))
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
mod tests {
    use super::*;

    #[test]
    fn varchar_counts_characters_not_bytes() {
        let emoji = "😀";
        assert_eq!(emoji.len(), 4);
        assert_eq!(
            check_varchar_chars(emoji, 1),
            VarcharCheck::Ok { chars: 1, bytes: 4 }
        );
        assert_eq!(
            check_varchar_chars("ab", 1),
            VarcharCheck::TooManyChars { chars: 2, limit: 1 }
        );
        assert!(matches!(
            check_varchar_chars("é", 1),
            VarcharCheck::Ok { chars: 1, .. }
        ));
    }

    #[test]
    fn nulls_share_a_bucket_and_strings_use_utf8_bytes() {
        let nulls = bucket_hash(BUCKET_SCHEME_V1, &[HashInput::Null, HashInput::Null], 8).unwrap();
        let again = bucket_hash(BUCKET_SCHEME_V1, &[HashInput::Null, HashInput::Null], 8).unwrap();
        assert_eq!(nulls, 4);
        assert_eq!(again, 4);
        let empty = bucket_hash(BUCKET_SCHEME_V1, &[HashInput::Bytes(b"")], 8).unwrap();
        assert_eq!(empty, 7);
        let text = "café";
        let from_str =
            bucket_hash(BUCKET_SCHEME_V1, &[HashInput::Bytes(text.as_bytes())], 16).unwrap();
        let from_bytes = bucket_hash(
            BUCKET_SCHEME_V1,
            &[HashInput::Bytes(&[b'c', b'a', b'f', 0xc3, 0xa9])],
            16,
        )
        .unwrap();
        assert_eq!(from_str, from_bytes);
    }

    #[test]
    fn logical_types_map_to_arrow() {
        assert_eq!(LogicalType::BigInt.to_arrow(), DataType::Int64);
        assert_eq!(LogicalType::Boolean.to_arrow(), DataType::Boolean);
        assert_eq!(
            LogicalType::Varchar { chars: 16 }.to_arrow(),
            DataType::Utf8
        );
        assert_eq!(
            LogicalType::Datetime.to_arrow(),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }
}
