//! Logical types, `VARCHAR(n)` character length, and the versioned bucket hash.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §3.2 and §7.1 (A3).
//! This crate depends on workspace `arrow` directly and does not depend on DataFusion.
//! Wire protocol type codes live in `ferrolap-protocol-mysql`, not here.

#![deny(missing_docs)]

use std::fmt;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

use ferrolap_common::{Error, Result};

/// Phase-0 bucket hash. NULL values share one bucket. Strings are UTF-8 bytes.
pub const BUCKET_SCHEME_V1: u32 = 1;

/// Stable Arrow field metadata key for a result column's [`LogicalType`].
///
/// Written onto `QueryOutput::Rows` schemas so a protocol frontend can call
/// `column_for_field_as` without a separate result API.
pub const LOGICAL_TYPE_METADATA_KEY: &str = "ferrolap.logical_type";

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

    /// Encode this type for Arrow field metadata under [`LOGICAL_TYPE_METADATA_KEY`].
    pub fn metadata_value(&self) -> String {
        self.to_string()
    }

    /// Parse a value produced by [`Self::metadata_value`].
    pub fn from_metadata_value(value: &str) -> Result<Self> {
        parse_logical_type_metadata(value)
    }

    /// Return the logical type written on an Arrow field, if the metadata is present and valid.
    pub fn from_field(field: &Field) -> Option<Self> {
        field
            .metadata()
            .get(LOGICAL_TYPE_METADATA_KEY)
            .and_then(|value| Self::from_metadata_value(value).ok())
    }

    /// Map a result Arrow type to a default logical type when field metadata is absent.
    ///
    /// Unsigned integers and `Null` have no logical-type entry; the MySQL frontend
    /// keeps its existing unsigned / null handling for those columns.
    pub fn from_arrow_result_type(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Dictionary(_, value) => Self::from_arrow_result_type(value),
            DataType::Boolean => Some(Self::Boolean),
            DataType::Int8 => Some(Self::TinyInt),
            DataType::Int16 => Some(Self::SmallInt),
            DataType::Int32 => Some(Self::Int),
            DataType::Int64 => Some(Self::BigInt),
            DataType::Float32 => Some(Self::Float32),
            DataType::Float64 => Some(Self::Float64),
            DataType::Decimal128(precision, scale) => Some(Self::Decimal {
                precision: *precision,
                scale: *scale,
            }),
            DataType::Date32 => Some(Self::Date),
            DataType::Timestamp(
                TimeUnit::Microsecond | TimeUnit::Millisecond | TimeUnit::Second,
                None,
            ) => Some(Self::Datetime),
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Some(Self::String),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                Some(Self::Varbinary)
            }
            _ => None,
        }
    }
}

/// Build an Arrow field that carries [`LOGICAL_TYPE_METADATA_KEY`].
pub fn field_with_logical_type(
    name: impl Into<String>,
    logical: &LogicalType,
    nullable: bool,
) -> Field {
    Field::new(name, logical.to_arrow(), nullable).with_metadata(
        [(
            LOGICAL_TYPE_METADATA_KEY.to_owned(),
            logical.metadata_value(),
        )]
        .into(),
    )
}

/// Write [`LOGICAL_TYPE_METADATA_KEY`] onto every field of a result schema.
///
/// Existing labels are kept when they still match the field's Arrow type, so
/// JSON / `CHAR(n)` / `VARCHAR(n)` survive. Equivalent to
/// [`result_schema_with_logical_types`] with every column declared.
pub fn attach_logical_type_metadata(schema: SchemaRef) -> SchemaRef {
    let declared = vec![true; schema.fields().len()];
    result_schema_with_logical_types(&schema, &declared)
}

/// Rewrite [`LOGICAL_TYPE_METADATA_KEY`] on a result schema.
///
/// `declared[i]` says whether column `i` is a plain column reference whose
/// declared label may be kept. A kept label must also match the field's Arrow
/// type ([`logical_type_matches`]). Every other column is relabelled from its
/// Arrow type with [`LogicalType::from_arrow_result_type`], or left without a
/// label when that has no mapping. Other metadata is preserved.
pub fn result_schema_with_logical_types(schema: &SchemaRef, declared: &[bool]) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            let keep = declared.get(index).copied().unwrap_or(false);
            let logical = LogicalType::from_field(field)
                .filter(|logical| keep && logical_type_matches(logical, field.data_type()))
                .or_else(|| LogicalType::from_arrow_result_type(field.data_type()));
            let mut metadata = field.metadata().clone();
            match logical {
                Some(logical) => {
                    metadata.insert(
                        LOGICAL_TYPE_METADATA_KEY.to_owned(),
                        logical.metadata_value(),
                    );
                }
                None => {
                    metadata.remove(LOGICAL_TYPE_METADATA_KEY);
                }
            }
            field.as_ref().clone().with_metadata(metadata)
        })
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Whether `logical` describes values of Arrow type `data_type`, after
/// treating dictionary, view and large string / binary encodings as their
/// plain form.
pub fn logical_type_matches(logical: &LogicalType, data_type: &DataType) -> bool {
    fn plain(data_type: &DataType) -> &DataType {
        match data_type {
            DataType::Dictionary(_, value) => plain(value),
            DataType::Utf8View | DataType::LargeUtf8 => &DataType::Utf8,
            DataType::BinaryView | DataType::LargeBinary => &DataType::Binary,
            other => other,
        }
    }
    plain(&logical.to_arrow()) == plain(data_type)
}

/// Re-label `batch` with `schema` without copying column data.
///
/// Returns `batch` unchanged when its schema already equals `schema`.
/// Otherwise the column count, field names (in order) and Arrow types must
/// match, so two same-typed columns in the wrong order cannot swap labels;
/// metadata and nullability come from `schema`, and the row count is
/// preserved. A mismatch, or nulls in a column `schema` declares
/// non-nullable, is an internal error.
pub fn align_batch_to_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if batch.schema_ref() == schema {
        return Ok(batch);
    }
    let got = batch.schema();
    let same_shape =
        got.fields().len() == schema.fields().len()
            && got.fields().iter().zip(schema.fields()).all(|(got, want)| {
                got.name() == want.name() && got.data_type() == want.data_type()
            });
    if !same_shape {
        return Err(Error::internal(format!(
            "result batch schema {got:?} does not match the result schema {schema:?}"
        )));
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), batch.columns().to_vec(), &options)
        .map_err(|error| Error::internal(format!("align result batch: {error}")))
}

fn parse_logical_type_metadata(value: &str) -> Result<LogicalType> {
    let invalid = || {
        Error::invalid_argument(format!(
            "invalid {LOGICAL_TYPE_METADATA_KEY} metadata '{value}'"
        ))
    };
    if let Some(inner) = value
        .strip_prefix("DECIMAL(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let (precision, scale) = inner.split_once(',').ok_or_else(invalid)?;
        let precision = precision.trim().parse::<u8>().map_err(|_| invalid())?;
        let scale = scale.trim().parse::<i8>().map_err(|_| invalid())?;
        return Ok(LogicalType::Decimal { precision, scale });
    }
    if let Some(inner) = value
        .strip_prefix("CHAR(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let chars = inner.trim().parse::<u32>().map_err(|_| invalid())?;
        return Ok(LogicalType::Char { chars });
    }
    if let Some(inner) = value
        .strip_prefix("VARCHAR(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let chars = inner.trim().parse::<u32>().map_err(|_| invalid())?;
        return Ok(LogicalType::Varchar { chars });
    }
    Ok(match value {
        "BOOLEAN" => LogicalType::Boolean,
        "TINYINT" => LogicalType::TinyInt,
        "SMALLINT" => LogicalType::SmallInt,
        "INT" => LogicalType::Int,
        "BIGINT" => LogicalType::BigInt,
        "FLOAT" => LogicalType::Float32,
        "DOUBLE" => LogicalType::Float64,
        "DATE" => LogicalType::Date,
        "DATETIME" => LogicalType::Datetime,
        "STRING" => LogicalType::String,
        "VARBINARY" => LogicalType::Varbinary,
        "JSON" => LogicalType::Json,
        _ => return Err(invalid()),
    })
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

    #[test]
    fn logical_type_metadata_roundtrips_and_fills_defaults() {
        let cases = [
            LogicalType::Boolean,
            LogicalType::TinyInt,
            LogicalType::SmallInt,
            LogicalType::Int,
            LogicalType::BigInt,
            LogicalType::Float32,
            LogicalType::Float64,
            LogicalType::Decimal {
                precision: 19,
                scale: -2,
            },
            LogicalType::Date,
            LogicalType::Datetime,
            LogicalType::Char { chars: 4 },
            LogicalType::Varchar { chars: 10 },
            LogicalType::String,
            LogicalType::Varbinary,
            LogicalType::Json,
        ];
        for logical in cases {
            let parsed = LogicalType::from_metadata_value(&logical.metadata_value()).unwrap();
            assert_eq!(parsed, logical);
            let field = field_with_logical_type("c", &logical, true);
            assert_eq!(LogicalType::from_field(&field), Some(logical));
        }

        let utf8 = Field::new("s", DataType::Utf8, true);
        let annotated = attach_logical_type_metadata(Arc::new(Schema::new(vec![
            utf8,
            field_with_logical_type("j", &LogicalType::Json, true),
        ])));
        assert_eq!(
            LogicalType::from_field(annotated.field(0)),
            Some(LogicalType::String)
        );
        assert_eq!(
            LogicalType::from_field(annotated.field(1)),
            Some(LogicalType::Json)
        );
        assert!(LogicalType::from_metadata_value("not-a-type").is_err());
    }

    #[test]
    fn result_schema_keeps_only_declared_matching_labels() {
        let labelled = |name: &str, logical: &LogicalType, data_type: DataType| {
            Field::new(name, data_type, true).with_metadata(
                [(
                    LOGICAL_TYPE_METADATA_KEY.to_owned(),
                    logical.metadata_value(),
                )]
                .into(),
            )
        };
        let schema = Arc::new(Schema::new(vec![
            // Plain column reference: kept.
            labelled("v", &LogicalType::Varchar { chars: 10 }, DataType::Utf8),
            // Same Arrow type but not a column reference (e.g. CAST(json AS VARCHAR)).
            labelled("j", &LogicalType::Json, DataType::Utf8),
            // Stale label forwarded through CAST(int AS BIGINT).
            labelled("k", &LogicalType::Int, DataType::Int64),
            // No logical mapping: label removed.
            labelled("u", &LogicalType::Int, DataType::UInt32),
        ]));
        let result = result_schema_with_logical_types(&schema, &[true, false, true, true]);
        let logical: Vec<_> = result
            .fields()
            .iter()
            .map(|field| LogicalType::from_field(field))
            .collect();
        assert_eq!(
            logical,
            vec![
                Some(LogicalType::Varchar { chars: 10 }),
                Some(LogicalType::String),
                Some(LogicalType::BigInt),
                None,
            ]
        );
        assert!(logical_type_matches(
            &LogicalType::String,
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View))
        ));
    }

    #[test]
    fn align_batch_relabels_without_changing_rows() {
        use arrow::array::{Array, Int32Array};

        let plain = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let batch =
            RecordBatch::try_new(plain.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();
        // Already aligned: returned as is.
        let same = align_batch_to_schema(batch.clone(), &plain).unwrap();
        assert!(Arc::ptr_eq(same.schema_ref(), &plain));

        let annotated = attach_logical_type_metadata(plain.clone());
        let aligned = align_batch_to_schema(batch.clone(), &annotated).unwrap();
        assert_eq!(aligned.schema(), annotated);
        assert_eq!(aligned.num_rows(), 2);

        // Zero columns keep their row count.
        let empty = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let empty_target = Arc::new(Schema::new_with_metadata(
            Vec::<Field>::new(),
            [("k".to_owned(), "v".to_owned())].into(),
        ));
        assert_eq!(
            align_batch_to_schema(empty, &empty_target)
                .unwrap()
                .num_rows(),
            3
        );

        let wrong_type = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
        assert!(align_batch_to_schema(batch, &wrong_type).is_err());

        // Same Arrow types, different declared types, columns out of order:
        // rejected instead of silently swapping the labels.
        let storage = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Utf8, true),
            Field::new("j", DataType::Utf8, true),
        ]));
        let swapped = RecordBatch::try_new(
            storage,
            vec![
                Arc::new(arrow::array::StringArray::from(vec!["hello"])),
                Arc::new(arrow::array::StringArray::from(vec!["{}"])),
            ],
        )
        .unwrap();
        let declared = Arc::new(Schema::new(vec![
            field_with_logical_type("j", &LogicalType::Json, true),
            field_with_logical_type("v", &LogicalType::Varchar { chars: 10 }, true),
        ]));
        assert!(align_batch_to_schema(swapped, &declared).is_err());

        // Nulls in a column the target declares non-nullable: error, not panic.
        let nulls = RecordBatch::try_new(
            plain.clone(),
            vec![Arc::new(Int32Array::from(vec![None, Some(1)]))],
        )
        .unwrap();
        assert_eq!(nulls.column(0).null_count(), 1);
        let not_null = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        assert!(align_batch_to_schema(nulls, &not_null).is_err());
    }
}
