//! Bucket routing for the write path (storage design §6.1, `BucketScheme`).
//!
//! HASH tables hash the distribution columns through the shared, versioned
//! `ferrolap_types::bucket_hash`. RANDOM tables rotate across buckets one
//! write slice at a time (the whole slice goes to the next bucket, as Doris
//! RANDOM distribution does per batch), so one small INSERT produces one
//! file instead of one file per bucket.
//!
//! Values are encoded only through the shared V1 entry in `ferrolap-types`
//! (`bucket_value_at` + `BucketValue::encode_v1`, hashed with `bucket_hash`),
//! frozen as `BUCKET_SCHEME_V1` by the architect ruling on PR #65 (C1); this
//! crate keeps no encoding of its own.

use arrow::array::ArrayRef;
use ferrolap_catalog::{BucketScheme, TableMeta};
use ferrolap_common::{Error, Result};
use ferrolap_types::{HashInput, bucket_hash, bucket_value_at};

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
                nulls[slot] =
                    !bucket_value_at(columns[column].as_ref(), row)?.encode_v1(&mut scratch[slot]);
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
