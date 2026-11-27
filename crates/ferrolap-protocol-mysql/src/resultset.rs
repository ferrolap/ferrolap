//! Text result-set encoding.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.4 and §6.5.
//! These functions turn Arrow result schemas and batches into MySQL column
//! metadata and text-protocol row values, one [`RecordBatch`] at a time, so a
//! frontend never materialises a whole result set. They do not perform I/O.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Decimal128Array, RecordBatch, StringArray,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    DataType, Date32Type, Field, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Schema, TimeUnit, TimestampMicrosecondType, UInt8Type, UInt16Type, UInt32Type,
    UInt64Type,
};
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
pub fn columns_for_schema(schema: &Schema) -> Result<Vec<MysqlColumn>> {
    schema
        .fields()
        .iter()
        .map(|f| column_for_field(f))
        .collect()
}

/// Map one Arrow result field to MySQL column metadata (§6.5).
pub fn column_for_field(field: &Field) -> Result<MysqlColumn> {
    let data_type = text_type(field.data_type())?;
    let not_null = if field.is_nullable() {
        0
    } else {
        NOT_NULL_FLAG
    };
    let (column_type, decimals, flags) = match &data_type {
        DataType::Null => (
            MysqlColumnType {
                type_code: NULL_TYPE,
                charset: 63,
                length: 0,
            },
            0,
            0,
        ),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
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
        other => {
            let logical = logical_type(other)?;
            let decimals = match &logical {
                LogicalType::Float32 | LogicalType::Float64 => NOT_FIXED_DEC,
                LogicalType::Decimal { scale, .. } => u8::try_from(*scale).unwrap_or(0),
                LogicalType::Datetime => 6,
                _ => 0,
            };
            let flags = if logical == LogicalType::Varbinary {
                BINARY_FLAG
            } else {
                0
            };
            (map_logical_column(&logical), decimals, flags)
        }
    };
    Ok(MysqlColumn {
        name: field.name().clone(),
        column_type,
        decimals,
        flags: flags | not_null,
    })
}

/// Text value of one cell: `None` for SQL NULL, otherwise the bytes written
/// as a length-encoded string.
pub type TextValue = Option<Vec<u8>>;

/// Encode every row of `batch` as text-protocol values (§6.4).
///
/// Dictionary, `Utf8View` and `LargeUtf8` columns are cast to `Utf8` first;
/// `LargeBinary` and `BinaryView` are cast to `Binary`.
pub fn text_rows(batch: &RecordBatch) -> Result<Vec<Vec<TextValue>>> {
    let columns = batch
        .columns()
        .iter()
        .map(|column| normalize(column))
        .collect::<Result<Vec<_>>>()?;
    (0..batch.num_rows())
        .map(|row| {
            columns
                .iter()
                .map(|column| text_value(column, row))
                .collect()
        })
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

/// The Arrow type a column has after [`normalize`], or `Unsupported`.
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

fn logical_type(data_type: &DataType) -> Result<LogicalType> {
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
                "no logical type for normalized result type {other}"
            )));
        }
    })
}

fn normalize(column: &ArrayRef) -> Result<ArrayRef> {
    let target = text_type(column.data_type())?;
    if &target == column.data_type() {
        return Ok(Arc::clone(column));
    }
    // `safe: false` turns an out-of-range value into an error instead of NULL.
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    cast_with_options(column, &target, &options).map_err(|error| {
        Error::internal(format!(
            "cast result column from {} to {target}: {error}",
            column.data_type()
        ))
    })
}

fn text_value(column: &ArrayRef, row: usize) -> Result<TextValue> {
    if column.is_null(row) {
        return Ok(None);
    }
    let text = match column.data_type() {
        DataType::Null => return Ok(None),
        DataType::Boolean => {
            let array: &BooleanArray = column.as_boolean();
            if array.value(row) { "1" } else { "0" }.to_owned()
        }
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
        DataType::Decimal128(..) => {
            let array: &Decimal128Array = column.as_primitive();
            array.value_as_string(row)
        }
        DataType::Date32 => {
            let days = column.as_primitive::<Date32Type>().value(row);
            format_date(i64::from(days))
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            format_datetime(column.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        DataType::Utf8 => {
            let array: &StringArray = column.as_string();
            return Ok(Some(array.value(row).as_bytes().to_vec()));
        }
        DataType::Binary => {
            let array: &BinaryArray = column.as_binary();
            return Ok(Some(array.value(row).to_vec()));
        }
        other => {
            return Err(Error::internal(format!(
                "unnormalized result column type {other}"
            )));
        }
    };
    Ok(Some(text.into_bytes()))
}

/// `YYYY-MM-DD` for a day count since 1970-01-01 (proleptic Gregorian).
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

#[cfg(test)]
#[path = "resultset_tests.rs"]
mod tests;
