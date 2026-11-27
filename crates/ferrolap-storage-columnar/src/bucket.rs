//! Bucket routing for the write path (storage design §6.1, `BucketScheme`).
//!
//! HASH tables hash the distribution columns through the shared, versioned
//! `ferrolap_types::bucket_hash`. RANDOM tables rotate across buckets one
//! write slice at a time (the whole slice goes to the next bucket, as Doris
//! RANDOM distribution does per batch), so one small INSERT produces one
//! file instead of one file per bucket.
//!
//! The per-type byte encoding fed into `bucket_hash` is not frozen by the
//! design (S8 / QE-2 freeze the function and the NULL / UTF-8 rules only).
//! This module uses the Arrow physical value: integers widened to `i64`
//! little-endian, Decimal128 as `i128` little-endian, floats as `f64` bits
//! little-endian with `-0.0` folded into `0.0` and one canonical NaN, Boolean
//! as one byte, UTF-8 and binary as raw bytes. See the open question in the
//! M4 Q5 PR; query-side bucket pruning must use the same encoding.

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Decimal128Array, Float32Array, Float64Array,
};
use arrow::datatypes::{
    DataType, Date32Type, Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit,
    TimestampMicrosecondType,
};
use ferrolap_catalog::{BucketScheme, TableMeta};
use ferrolap_common::{Error, Result};
use ferrolap_types::{HashInput, bucket_hash};

/// Canonical bytes for one non-NULL value, or `None` for NULL.
///
/// Used for both bucket hashing and NDV sketches so that equal SQL values of
/// one column always produce equal bytes.
pub(crate) fn value_bytes(array: &ArrayRef, row: usize, out: &mut Vec<u8>) -> Result<bool> {
    out.clear();
    if array.is_null(row) {
        return Ok(false);
    }
    match array.data_type() {
        DataType::Boolean => {
            let array: &BooleanArray = array.as_boolean();
            out.push(u8::from(array.value(row)));
        }
        DataType::Int8 => push_i64(out, i64::from(array.as_primitive::<Int8Type>().value(row))),
        DataType::Int16 => push_i64(out, i64::from(array.as_primitive::<Int16Type>().value(row))),
        DataType::Int32 => push_i64(out, i64::from(array.as_primitive::<Int32Type>().value(row))),
        DataType::Int64 => push_i64(out, array.as_primitive::<Int64Type>().value(row)),
        DataType::Date32 => push_i64(
            out,
            i64::from(array.as_primitive::<Date32Type>().value(row)),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            push_i64(
                out,
                array.as_primitive::<TimestampMicrosecondType>().value(row),
            );
        }
        DataType::Float32 => {
            let array = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(downcast)?;
            push_f64(out, f64::from(array.value(row)));
        }
        DataType::Float64 => {
            let array = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(downcast)?;
            push_f64(out, array.value(row));
        }
        DataType::Decimal128(_, _) => {
            let array = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(downcast)?;
            out.extend_from_slice(&array.value(row).to_le_bytes());
        }
        DataType::Utf8 => out.extend_from_slice(array.as_string::<i32>().value(row).as_bytes()),
        DataType::Binary => out.extend_from_slice(array.as_binary::<i32>().value(row)),
        other => {
            return Err(Error::unsupported(format!(
                "columnar write does not support Arrow type {other}"
            )));
        }
    }
    Ok(true)
}

fn push_i64(out: &mut Vec<u8>, value: i64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn push_f64(out: &mut Vec<u8>, value: f64) {
    let value = if value == 0.0 {
        0.0
    } else if value.is_nan() {
        f64::NAN
    } else {
        value
    };
    out.extend_from_slice(&value.to_bits().to_le_bytes());
}

fn downcast() -> Error {
    Error::internal("columnar write: Arrow array type does not match its data type")
}

/// Per-writer bucket router.
pub(crate) struct BucketRouter {
    buckets: u32,
    scheme_version: u32,
    hash_columns: Option<Vec<usize>>,
    next_random: u64,
}

impl BucketRouter {
    pub(crate) fn new(table: &TableMeta, txn_seed: u64) -> Result<Self> {
        let (buckets, hash_columns) = match &table.bucket_scheme {
            BucketScheme::Random { buckets } => (*buckets, None),
            BucketScheme::Hash { columns, buckets } => {
                let positions = columns
                    .iter()
                    .map(|id| {
                        table
                            .columns
                            .iter()
                            .position(|column| column.id == *id)
                            .ok_or_else(|| {
                                Error::internal(format!(
                                    "HASH distribution column {} is not in the table",
                                    id.0
                                ))
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                if positions.is_empty() {
                    return Err(Error::internal("HASH distribution has no columns"));
                }
                (*buckets, Some(positions))
            }
        };
        if buckets == 0 {
            return Err(Error::internal("bucket count must be non-zero"));
        }
        Ok(Self {
            buckets,
            scheme_version: table.bucket_scheme_version,
            hash_columns,
            next_random: txn_seed % u64::from(buckets),
        })
    }

    pub(crate) fn scheme_version(&self) -> u32 {
        self.scheme_version
    }

    /// Bucket id of every row of `columns` (the batch's columns in schema order).
    pub(crate) fn route(&mut self, columns: &[ArrayRef], rows: usize) -> Result<Vec<u32>> {
        let Some(hash_columns) = &self.hash_columns else {
            let bucket = self.next_random as u32;
            self.next_random = (self.next_random + 1) % u64::from(self.buckets);
            return Ok(vec![bucket; rows]);
        };
        let mut scratch: Vec<Vec<u8>> = vec![Vec::new(); hash_columns.len()];
        let mut nulls = vec![false; hash_columns.len()];
        let mut ids = Vec::with_capacity(rows);
        for row in 0..rows {
            for (slot, &column) in hash_columns.iter().enumerate() {
                nulls[slot] = !value_bytes(&columns[column], row, &mut scratch[slot])?;
            }
            let parts: Vec<HashInput<'_>> = scratch
                .iter()
                .zip(&nulls)
                .map(|(bytes, null)| {
                    if *null {
                        HashInput::Null
                    } else {
                        HashInput::Bytes(bytes)
                    }
                })
                .collect();
            ids.push(bucket_hash(self.scheme_version, &parts, self.buckets)?);
        }
        Ok(ids)
    }
}
