//! 行存分桶路由（阶段 1 S1-F2）。
//!
//! 设计依据：docs/design/phase1-batch4-slices.md §3（S1-F2）与 §8 架构裁定。
//!
//! - \`BucketScheme::Hash { columns, buckets }\`：分布列的值只经 \`ferrolap-types\`
//!   的 \`BUCKET_SCHEME_V1\` 公共入口（\`bucket_value_at\` + \`BucketValue::encode_v1\`
//!   + \`bucket_hash\`）计算 \`bucket_id\`，本 crate 不保留自己的编码。
//! - \`BucketScheme::Random { buckets }\`：沿用列存写入规则，按写入批次轮转 bucket，
//!   起始 bucket 为 \`txn % buckets\`，同一批次的全部行落入同一个 bucket。
//!
//! 只有 RowSegment 按 bucket 切分；PkIndex 保持全局（\`bucket_id = 0\`），
//! 唯一键复检与点查语义不变。

use arrow::array::RecordBatch;
use ferrolap_catalog::{BucketScheme, TableMeta};
use ferrolap_common::{Error, Result, TxnId};
use ferrolap_types::{HashInput, bucket_hash, bucket_value_at};

/// 行存写入 / Compaction 使用的分桶路由器。
pub(crate) struct BucketRouter {
    buckets: u32,
    scheme_version: u32,
    /// HASH 分布列在写入 schema 中的位置；RANDOM 为 \`None\`。
    hash_columns: Option<Vec<usize>>,
    next_random: u64,
    is_hash: bool,
}

impl BucketRouter {
    pub(crate) fn new(table: &TableMeta, txn: TxnId) -> Result<Self> {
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
                                Error::internal(format!("HASH 分布列 {} 不在表中", id.0))
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                if positions.is_empty() {
                    return Err(Error::internal("HASH 分布没有分布列"));
                }
                (*buckets, Some(positions))
            }
        };
        if buckets == 0 {
            return Err(Error::internal("bucket 数不能为 0"));
        }
        Ok(Self {
            buckets,
            scheme_version: table.bucket_scheme_version,
            is_hash: hash_columns.is_some(),
            hash_columns,
            next_random: txn.0 % u64::from(buckets),
        })
    }

    /// 写入文件条目记录的分桶方案版本（取自 \`TableMeta\`，与列存一致）。
    pub(crate) fn scheme_version(&self) -> u32 {
        self.scheme_version
    }

    /// 是否为 HASH 分布。
    pub(crate) fn is_hash(&self) -> bool {
        self.is_hash
    }

    /// 为一个写入批次分配 bucket。
    ///
    /// HASH：逐行按分布列计算；RANDOM：整批落入当前轮转 bucket，然后前进一格。
    pub(crate) fn route_batch(&mut self, batch: &RecordBatch) -> Result<Vec<u32>> {
        let rows = batch.num_rows();
        let Some(hash_columns) = &self.hash_columns else {
            let bucket = u32::try_from(self.next_random)
                .map_err(|_| Error::internal("RANDOM bucket 超出范围"))?;
            self.next_random = (self.next_random + 1) % u64::from(self.buckets);
            return Ok(vec![bucket; rows]);
        };
        let mut ids = Vec::with_capacity(rows);
        for row in 0..rows {
            ids.push(hash_row(
                self.scheme_version,
                batch,
                hash_columns,
                row,
                self.buckets,
            )?);
        }
        Ok(ids)
    }

    /// HASH 分布下单行的 bucket（Compaction 重新分桶使用）。
    pub(crate) fn hash_bucket_of_row(&self, batch: &RecordBatch, row: usize) -> Result<u32> {
        let hash_columns = self
            .hash_columns
            .as_ref()
            .ok_or_else(|| Error::internal("RANDOM 分布不能按行计算 bucket"))?;
        hash_row(self.scheme_version, batch, hash_columns, row, self.buckets)
    }
}

fn hash_row(
    scheme_version: u32,
    batch: &RecordBatch,
    hash_columns: &[usize],
    row: usize,
    buckets: u32,
) -> Result<u32> {
    let mut scratch: Vec<Vec<u8>> = vec![Vec::new(); hash_columns.len()];
    let mut nulls = vec![false; hash_columns.len()];
    for (slot, &column) in hash_columns.iter().enumerate() {
        let array = batch
            .columns()
            .get(column)
            .ok_or_else(|| Error::internal(format!("HASH 分布列位置 {column} 越界")))?;
        nulls[slot] = !bucket_value_at(array.as_ref(), row)?.encode_v1(&mut scratch[slot]);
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
    let bucket = bucket_hash(scheme_version, &parts, buckets)?;
    if bucket >= buckets {
        return Err(Error::internal("bucket id 超出范围"));
    }
    Ok(bucket)
}

/// Manifest 引用中记录的 bucket 集合：去重并升序。
pub(crate) fn manifest_buckets(files: &[ferrolap_storage_api::DataFileEntry]) -> Vec<u32> {
    let mut buckets: Vec<u32> = files.iter().map(|file| file.bucket_id).collect();
    buckets.sort_unstable();
    buckets.dedup();
    buckets
}
