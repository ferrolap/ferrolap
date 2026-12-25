//! Result-set encoding for MySQL text and binary row protocols.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.4 and §6.5.
//! These functions turn Arrow query-result schemas and batches into MySQL
//! column metadata and row values, one [`RecordBatch`] at a time, so a
//! frontend never materialises a whole result set. They do not perform I/O.
//! The §6.5 limits on table column types (for example no unsigned integer
//! columns) still apply; unsigned integers here come from built-in functions
//! such as `connection_id()` and from `SHOW PROCESSLIST`.

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{
    DataType, Date32Type, Field, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Schema, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow::record_batch::RecordBatch;
use ferrolap_common::{Error, Result};
use ferrolap_types::LogicalType;

use crate::{MysqlColumnType, map_logical_column};

/// `NOT_NULL_FLAG` in a MySQL column definition.
pub const NOT_NULL_FLAG: u16 = 1;
/// `UNSIGNED_FLAG` in a MySQL column definition.
pub const UNSIGNED_FLAG: u16 = 32;
/// `BINARY_FLAG` in a MySQL column definition.
pub const BINARY_FLAG: u16 = 128;

/// MySQL `MYSQL_TYPE_NULL`, used for columns whose Arrow type is `Null`.
pub const NULL_TYPE: u8 = 6;
/// Marker byte for SQL NULL in a text-protocol row.
pub const NULL_MARKER: u8 = 0xfb;

/// `decimals` reported for floating-point columns (MySQL `NOT_FIXED_DEC`).
const NOT_FIXED_DEC: u8 = 31;

/// Column metadata for one result column (ColumnDefinition41 fields that
/// depend on the value type).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MysqlColumn {
    /// Column name or alias as produced by the query.
    pub name: String,
    /// Wire type code, character set and reported length.
    pub column_type: MysqlColumnType,
    /// Number of decimal digits reported for the column.
    pub decimals: u8,
    /// Column definition flags.
    pub flags: u16,
}

/// Map an Arrow result schema to MySQL column metadata (§6.5).
///
/// Arrow types outside the §6.5 table return [`ferrolap_common::ErrorKind::Unsupported`].
/// Logical types are read from field metadata under
/// [`ferrolap_types::LOGICAL_TYPE_METADATA_KEY`]. A `Utf8` field without that
/// key is still reported as `STRING`; that fallback is not the final M5 type
/// mapping for JSON / `CHAR(n)` / `VARCHAR(n)`.
pub fn columns_for_schema(schema: &Schema) -> Result<Vec<MysqlColumn>> {
    schema
        .fields()
        .iter()
        .map(|field| column_for_field(field))
        .collect()
}

/// Map one Arrow result field to MySQL column metadata (§6.5).
///
/// Uses [`LogicalType::from_field`] when the query/session result schema wrote
/// [`ferrolap_types::LOGICAL_TYPE_METADATA_KEY`].
pub fn column_for_field(field: &Field) -> Result<MysqlColumn> {
    column_for_field_as(field, LogicalType::from_field(field).as_ref())
}

/// Map one Arrow result field to MySQL column metadata, using `logical` when
/// the caller knows the column's Ferrolap type.
///
/// Arrow carries `CHAR(n)`, `VARCHAR(n)`, `STRING` and `JSON` all as `Utf8`,
/// so only a logical type yields the `JSON` type code or a declared length.
/// `logical` must have the same Arrow type as the field (after the view /
/// large / dictionary normalisation in [`text_rows`]); otherwise this returns
/// an internal error. Query and session code write the type onto the result
/// schema metadata; [`columns_for_schema`] and [`column_for_field`] read it.
pub fn column_for_field_as(field: &Field, logical: Option<&LogicalType>) -> Result<MysqlColumn> {
    let data_type = text_type(field.data_type())?;
    let not_null = if field.is_nullable() || data_type == DataType::Null {
        0
    } else {
        NOT_NULL_FLAG
    };
    let (column_type, decimals, flags) = match (&data_type, logical) {
        (_, Some(logical)) => {
            if text_type(&logical.to_arrow())? != data_type {
                return Err(Error::internal(format!(
                    "logical type {logical:?} does not match result column {} of type {}",
                    field.name(),
                    field.data_type()
                )));
            }
            logical_metadata(logical)
        }
        (DataType::Null, None) => (
            MysqlColumnType {
                type_code: NULL_TYPE,
                charset: 63,
                length: 0,
            },
            0,
            0,
        ),
        (DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64, None) => {
            let (signed, length) = match &data_type {
                DataType::UInt8 => (LogicalType::TinyInt, 3),
                DataType::UInt16 => (LogicalType::SmallInt, 5),
                DataType::UInt32 => (LogicalType::Int, 10),
                _ => (LogicalType::BigInt, 20),
            };
            let mut mapped = map_logical_column(&signed);
            mapped.length = length;
            (mapped, 0, UNSIGNED_FLAG)
        }
        (other, None) => logical_metadata(&default_logical_type(other)?),
    };
    Ok(MysqlColumn {
        name: field.name().clone(),
        column_type,
        decimals,
        flags: flags | not_null,
    })
}

fn logical_metadata(logical: &LogicalType) -> (MysqlColumnType, u8, u16) {
    let decimals = match logical {
        LogicalType::Float32 | LogicalType::Float64 => NOT_FIXED_DEC,
        LogicalType::Decimal { scale, .. } => u8::try_from(*scale).unwrap_or(0),
        LogicalType::Datetime => 6,
        _ => 0,
    };
    let flags = if *logical == LogicalType::Varbinary {
        BINARY_FLAG
    } else {
        0
    };
    (map_logical_column(logical), decimals, flags)
}

/// Text value of one cell: `None` for SQL NULL, otherwise the bytes written
/// as a length-encoded string.
pub type TextValue = Option<Vec<u8>>;

/// Encode every row of `batch` as text-protocol values (§6.4).
///
/// Values are read in place: dictionary, view and large string / binary
/// columns are not cast first, so no intermediate array is built.
/// A `Date32` outside MySQL `DATE` (`1000-01-01` through `9999-12-31`,
/// inclusive) fails the batch with [`ferrolap_common::ErrorKind::Unsupported`].
pub fn text_rows(batch: &RecordBatch) -> Result<Vec<Vec<TextValue>>> {
    let columns = batch
        .columns()
        .iter()
        .map(TextColumn::new)
        .collect::<Result<Vec<_>>>()?;
    (0..batch.num_rows())
        .map(|row| columns.iter().map(|column| column.value(row)).collect())
        .collect()
}

/// Append a length-encoded integer (MySQL `int<lenenc>`).
pub fn put_lenenc_int(out: &mut Vec<u8>, value: u64) {
    if value < 251 {
        out.push(value as u8);
    } else if value < 1 << 16 {
        out.push(0xfc);
        out.extend_from_slice(&(value as u16).to_le_bytes());
    } else if value < 1 << 24 {
        out.push(0xfd);
        out.extend_from_slice(&(value as u32).to_le_bytes()[..3]);
    } else {
        out.push(0xfe);
        out.extend_from_slice(&value.to_le_bytes());
    }
}

/// Append one text-protocol row payload: each value is a length-encoded
/// string, and SQL NULL is the single byte `0xFB`.
pub fn put_text_row(out: &mut Vec<u8>, row: &[TextValue]) {
    for value in row {
        match value {
            None => out.push(NULL_MARKER),
            Some(bytes) => {
                put_lenenc_int(out, bytes.len() as u64);
                out.extend_from_slice(bytes);
            }
        }
    }
}

/// The value type a result column is reported as, or `Unsupported`.
fn text_type(data_type: &DataType) -> Result<DataType> {
    match data_type {
        DataType::Dictionary(_, value) => text_type(value),
        DataType::Utf8View | DataType::LargeUtf8 => Ok(DataType::Utf8),
        DataType::LargeBinary | DataType::BinaryView => Ok(DataType::Binary),
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, None) => {
            Ok(DataType::Timestamp(TimeUnit::Microsecond, None))
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Timestamp(TimeUnit::Microsecond, None)
        | DataType::Utf8
        | DataType::Binary => Ok(data_type.clone()),
        DataType::Decimal128(precision, scale) if *precision <= 38 && *scale >= 0 => {
            Ok(data_type.clone())
        }
        other => Err(Error::unsupported(format!(
            "result column type {other} has no MySQL text encoding in phase 0"
        ))),
    }
}

fn default_logical_type(data_type: &DataType) -> Result<LogicalType> {
    Ok(match data_type {
        DataType::Boolean => LogicalType::Boolean,
        DataType::Int8 => LogicalType::TinyInt,
        DataType::Int16 => LogicalType::SmallInt,
        DataType::Int32 => LogicalType::Int,
        DataType::Int64 => LogicalType::BigInt,
        DataType::Float32 => LogicalType::Float32,
        DataType::Float64 => LogicalType::Float64,
        DataType::Decimal128(precision, scale) => LogicalType::Decimal {
            precision: *precision,
            scale: *scale,
        },
        DataType::Date32 => LogicalType::Date,
        DataType::Timestamp(TimeUnit::Microsecond, None) => LogicalType::Datetime,
        DataType::Utf8 => LogicalType::String,
        DataType::Binary => LogicalType::Varbinary,
        other => {
            return Err(Error::internal(format!(
                "no logical type for result type {other}"
            )));
        }
    })
}

/// A result column prepared for row-by-row text encoding.
enum TextColumn {
    Plain(ArrayRef),
    /// Dictionary keys resolved to value indexes; `None` marks a null key.
    Dictionary {
        keys: Vec<Option<usize>>,
        values: Box<TextColumn>,
    },
}

impl TextColumn {
    fn new(column: &ArrayRef) -> Result<Self> {
        text_type(column.data_type())?;
        match column.as_any_dictionary_opt() {
            None => Ok(Self::Plain(ArrayRef::clone(column))),
            Some(dictionary) => {
                // `normalized_keys` asserts on an empty values array. Such a
                // dictionary is valid only when every key is null.
                let keys = if dictionary.values().is_empty() {
                    vec![None; column.len()]
                } else {
                    dictionary
                        .normalized_keys()
                        .into_iter()
                        .enumerate()
                        .map(|(row, key)| (!column.is_null(row)).then_some(key))
                        .collect()
                };
                Ok(Self::Dictionary {
                    keys,
                    values: Box::new(TextColumn::new(dictionary.values())?),
                })
            }
        }
    }

    fn value(&self, row: usize) -> Result<TextValue> {
        match self {
            Self::Plain(column) => text_value(column, row),
            Self::Dictionary { keys, values } => match keys[row] {
                None => Ok(None),
                Some(key) => values.value(key),
            },
        }
    }
}

fn text_value(column: &ArrayRef, row: usize) -> Result<TextValue> {
    if column.is_null(row) {
        return Ok(None);
    }
    let text = match column.data_type() {
        DataType::Null => return Ok(None),
        DataType::Boolean => if column.as_boolean().value(row) {
            "1"
        } else {
            "0"
        }
        .to_owned(),
        DataType::Int8 => column.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => column.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => column.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::UInt8 => column.as_primitive::<UInt8Type>().value(row).to_string(),
        DataType::UInt16 => column.as_primitive::<UInt16Type>().value(row).to_string(),
        DataType::UInt32 => column.as_primitive::<UInt32Type>().value(row).to_string(),
        DataType::UInt64 => column.as_primitive::<UInt64Type>().value(row).to_string(),
        DataType::Float32 => column.as_primitive::<Float32Type>().value(row).to_string(),
        DataType::Float64 => column.as_primitive::<Float64Type>().value(row).to_string(),
        DataType::Decimal128(..) => column
            .as_primitive::<arrow::datatypes::Decimal128Type>()
            .value_as_string(row),
        DataType::Date32 => {
            let days = column.as_primitive::<Date32Type>().value(row);
            format_mysql_date(i64::from(days))?
        }
        DataType::Timestamp(unit, None) => {
            let (value, scale) = match unit {
                TimeUnit::Second => (
                    column.as_primitive::<TimestampSecondType>().value(row),
                    1_000_000,
                ),
                TimeUnit::Millisecond => (
                    column.as_primitive::<TimestampMillisecondType>().value(row),
                    1_000,
                ),
                TimeUnit::Microsecond => (
                    column.as_primitive::<TimestampMicrosecondType>().value(row),
                    1,
                ),
                TimeUnit::Nanosecond => return Err(unexpected(column)),
            };
            let micros = value.checked_mul(scale).ok_or_else(|| {
                Error::internal(format!("timestamp {value} {unit:?} overflows microseconds"))
            })?;
            format_datetime(micros)
        }
        DataType::Utf8 => {
            return Ok(Some(
                column.as_string::<i32>().value(row).as_bytes().to_vec(),
            ));
        }
        DataType::LargeUtf8 => {
            return Ok(Some(
                column.as_string::<i64>().value(row).as_bytes().to_vec(),
            ));
        }
        DataType::Utf8View => {
            return Ok(Some(column.as_string_view().value(row).as_bytes().to_vec()));
        }
        DataType::Binary => return Ok(Some(column.as_binary::<i32>().value(row).to_vec())),
        DataType::LargeBinary => return Ok(Some(column.as_binary::<i64>().value(row).to_vec())),
        DataType::BinaryView => return Ok(Some(column.as_binary_view().value(row).to_vec())),
        _ => return Err(unexpected(column)),
    };
    Ok(Some(text.into_bytes()))
}

fn unexpected(column: &ArrayRef) -> Error {
    Error::internal(format!(
        "unexpected result column type {} in text encoding",
        column.data_type()
    ))
}

/// Inclusive MySQL `DATE` years (Q11). Four-digit years below 1000 are illegal.
const MYSQL_DATE_MIN_YEAR: i64 = 1000;
const MYSQL_DATE_MAX_YEAR: i64 = 9999;

/// `YYYY-MM-DD` for a `Date32` day count since 1970-01-01.
///
/// Years outside [`MYSQL_DATE_MIN_YEAR`]..=[`MYSQL_DATE_MAX_YEAR`] fail with
/// [`ferrolap_common::ErrorKind::Unsupported`] (mapped to MySQL 1235 / 42000).
/// The value is not saturated and is not written as an ISO date.
fn format_mysql_date(days: i64) -> Result<String> {
    let (year, month, day) = civil_from_days(days);
    if !(MYSQL_DATE_MIN_YEAR..=MYSQL_DATE_MAX_YEAR).contains(&year) {
        return Err(Error::unsupported(format!(
            "DATE year {year} is outside the MySQL DATE range 1000-01-01 through 9999-12-31"
        )));
    }
    Ok(format!("{year:04}-{month:02}-{day:02}"))
}

/// `YYYY-MM-DD` for a day count since 1970-01-01 (proleptic Gregorian).
///
/// Used by DATETIME text encoding. Date32 goes through [`format_mysql_date`].
fn format_date(days: i64) -> String {
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

/// `YYYY-MM-DD HH:MM:SS`, followed by `.ffffff` only when the value has a
/// non-zero sub-second part (§6.4 `[.ffffff]`).
fn format_datetime(micros: i64) -> String {
    let days = micros.div_euclid(86_400_000_000);
    let of_day = micros.rem_euclid(86_400_000_000);
    let seconds = of_day / 1_000_000;
    let fraction = of_day % 1_000_000;
    let mut text = format!(
        "{} {:02}:{:02}:{:02}",
        format_date(days),
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction != 0 {
        text.push_str(&format!(".{fraction:06}"));
    }
    text
}

/// Howard Hinnant's `civil_from_days`.
pub(crate) fn civil_ymd(days: i64) -> (i64, u32, u32) {
    civil_from_days(days)
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Howard Hinnant's `days_from_civil` (inverse of `civil_from_days`).
pub(crate) fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let yoe = year - era * 400;
    let month = i64::from(month);
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// One cell ready for `RowWriter::write_col` under either text or binary protocol.
///
/// Numeric and temporal variants carry native values so binary `COM_STMT_EXECUTE`
/// results encode correctly. String / binary / decimal cells stay as bytes that
/// both protocols accept for those column types.
#[derive(Debug, Clone, PartialEq)]
pub enum MysqlCell {
    /// SQL NULL.
    Null,
    /// Boolean, written as a signed tiny integer.
    Bool(bool),
    /// Signed 8-bit integer.
    Int8(i8),
    /// Signed 16-bit integer.
    Int16(i16),
    /// Signed 32-bit integer.
    Int32(i32),
    /// Signed 64-bit integer.
    Int64(i64),
    /// Unsigned 8-bit integer.
    UInt8(u8),
    /// Unsigned 16-bit integer.
    UInt16(u16),
    /// Unsigned 32-bit integer.
    UInt32(u32),
    /// Unsigned 64-bit integer.
    UInt64(u64),
    /// 32-bit float.
    Float32(f32),
    /// 64-bit float.
    Float64(f64),
    /// UTF-8 or binary / decimal text payload.
    Bytes(Vec<u8>),
    /// Calendar date (`Date32` days since 1970-01-01).
    Date(i32),
    /// Timestamp as microseconds since 1970-01-01 00:00:00.
    Datetime(i64),
}

/// Encode every row of `batch` as typed cells for text or binary row writers.
///
/// Type coverage matches [`text_rows`]. A `Date32` outside MySQL `DATE` fails
/// the batch with [`ferrolap_common::ErrorKind::Unsupported`].
pub fn typed_rows(batch: &RecordBatch) -> Result<Vec<Vec<MysqlCell>>> {
    let columns = batch
        .columns()
        .iter()
        .map(TypedColumn::new)
        .collect::<Result<Vec<_>>>()?;
    (0..batch.num_rows())
        .map(|row| columns.iter().map(|column| column.value(row)).collect())
        .collect()
}

enum TypedColumn {
    Plain(ArrayRef),
    Dictionary {
        keys: Vec<Option<usize>>,
        values: Box<TypedColumn>,
    },
}

impl TypedColumn {
    fn new(column: &ArrayRef) -> Result<Self> {
        text_type(column.data_type())?;
        match column.as_any_dictionary_opt() {
            None => Ok(Self::Plain(ArrayRef::clone(column))),
            Some(dictionary) => {
                let keys = if dictionary.values().is_empty() {
                    vec![None; column.len()]
                } else {
                    dictionary
                        .normalized_keys()
                        .into_iter()
                        .enumerate()
                        .map(|(row, key)| (!column.is_null(row)).then_some(key))
                        .collect()
                };
                Ok(Self::Dictionary {
                    keys,
                    values: Box::new(TypedColumn::new(dictionary.values())?),
                })
            }
        }
    }

    fn value(&self, row: usize) -> Result<MysqlCell> {
        match self {
            Self::Plain(column) => typed_value(column, row),
            Self::Dictionary { keys, values } => match keys[row] {
                None => Ok(MysqlCell::Null),
                Some(key) => values.value(key),
            },
        }
    }
}

fn typed_value(column: &ArrayRef, row: usize) -> Result<MysqlCell> {
    if column.is_null(row) {
        return Ok(MysqlCell::Null);
    }
    Ok(match column.data_type() {
        DataType::Null => MysqlCell::Null,
        DataType::Boolean => MysqlCell::Bool(column.as_boolean().value(row)),
        DataType::Int8 => MysqlCell::Int8(column.as_primitive::<Int8Type>().value(row)),
        DataType::Int16 => MysqlCell::Int16(column.as_primitive::<Int16Type>().value(row)),
        DataType::Int32 => MysqlCell::Int32(column.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => MysqlCell::Int64(column.as_primitive::<Int64Type>().value(row)),
        DataType::UInt8 => MysqlCell::UInt8(column.as_primitive::<UInt8Type>().value(row)),
        DataType::UInt16 => MysqlCell::UInt16(column.as_primitive::<UInt16Type>().value(row)),
        DataType::UInt32 => MysqlCell::UInt32(column.as_primitive::<UInt32Type>().value(row)),
        DataType::UInt64 => MysqlCell::UInt64(column.as_primitive::<UInt64Type>().value(row)),
        DataType::Float32 => MysqlCell::Float32(column.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => MysqlCell::Float64(column.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => MysqlCell::Bytes(
            column
                .as_primitive::<arrow::datatypes::Decimal128Type>()
                .value_as_string(row)
                .into_bytes(),
        ),
        DataType::Date32 => {
            let days = column.as_primitive::<Date32Type>().value(row);
            // Reject out-of-range years early with the same Unsupported as text.
            let _ = format_mysql_date(i64::from(days))?;
            MysqlCell::Date(days)
        }
        DataType::Timestamp(unit, None) => {
            let (value, scale) = match unit {
                TimeUnit::Second => (
                    column.as_primitive::<TimestampSecondType>().value(row),
                    1_000_000,
                ),
                TimeUnit::Millisecond => (
                    column.as_primitive::<TimestampMillisecondType>().value(row),
                    1_000,
                ),
                TimeUnit::Microsecond => (
                    column.as_primitive::<TimestampMicrosecondType>().value(row),
                    1,
                ),
                TimeUnit::Nanosecond => return Err(unexpected(column)),
            };
            let micros = value.checked_mul(scale).ok_or_else(|| {
                Error::internal(format!("timestamp {value} {unit:?} overflows microseconds"))
            })?;
            MysqlCell::Datetime(micros)
        }
        DataType::Utf8 => {
            MysqlCell::Bytes(column.as_string::<i32>().value(row).as_bytes().to_vec())
        }
        DataType::LargeUtf8 => {
            MysqlCell::Bytes(column.as_string::<i64>().value(row).as_bytes().to_vec())
        }
        DataType::Utf8View => {
            MysqlCell::Bytes(column.as_string_view().value(row).as_bytes().to_vec())
        }
        DataType::Binary => MysqlCell::Bytes(column.as_binary::<i32>().value(row).to_vec()),
        DataType::LargeBinary => MysqlCell::Bytes(column.as_binary::<i64>().value(row).to_vec()),
        DataType::BinaryView => MysqlCell::Bytes(column.as_binary_view().value(row).to_vec()),
        _ => return Err(unexpected(column)),
    })
}

#[cfg(test)]
#[path = "resultset_tests.rs"]
mod tests;
