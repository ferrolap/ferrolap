//! M4 Q5 write path: MemTable, bucketing, sort, Parquet `SegmentWriter`,
//! file statistics / NDV, and small-file protection (storage design §6.1–§6.3, §8.6).

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array, StringArray,
};
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use ferrolap_catalog::{
    BatchOutcome, BucketScheme, ColumnMeta, CommitExtras, MemMetaStore, MetaOp, MetaStore,
    MetaWrite, ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, ErrorKind, TableId, TxnId};
use ferrolap_storage_api::{
    ColumnStats, CommitOp, CommitOutcome, Committer, Manifest, PendingCommit, ScanRequest,
    StatValue, TableFormat, TableHandle, TableHead, WriteOptions, WriteSource, decode_manifest,
    decode_table_head, initial_head_extras,
};
use ferrolap_storage_columnar::{
    ColumnarFormat, ColumnarWriteOptions, FaultPoint, SCHEMA_VERSION_KEY, SEGMENT_FORMAT_KEY,
    SEGMENT_FORMAT_PARQUET_V0, TABLE_ID_KEY,
};
use ferrolap_types::{BUCKET_SCHEME_V1, HashInput, LogicalType, bucket_hash};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::reader::{FileReader, SerializedFileReader};

fn col(id: u64, name: &str, logical_type: LogicalType, nullable: bool) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable,
        comment: None,
    }
}

/// `k BIGINT, s STRING, d DECIMAL(10,2), dt DATE, f DOUBLE, n INT NULL`.
fn wide_table(id: u64, scheme: BucketScheme) -> TableMeta {
    let mut table = TableMeta::duplicate_column(
        TableId(id),
        DbId(3),
        "w",
        vec![
            col(1, "k", LogicalType::BigInt, false),
            col(2, "s", LogicalType::String, true),
            col(
                3,
                "d",
                LogicalType::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
            col(4, "dt", LogicalType::Date, true),
            col(5, "f", LogicalType::Float64, true),
            col(6, "n", LogicalType::Int, true),
        ],
    );
    table.clustering_key = vec![ColumnId(1)];
    table.bucket_scheme = scheme;
    table
}

fn schema_of(table: &TableMeta) -> SchemaRef {
    use std::collections::HashMap;
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|c| {
                Field::new(c.name.clone(), c.arrow_type(), c.nullable).with_metadata(HashMap::from(
                    [(PARQUET_FIELD_ID_META_KEY.to_owned(), c.id.0.to_string())],
                ))
            })
            .collect::<Vec<_>>(),
    ))
}

fn wide_batch(table: &TableMeta, keys: &[i64]) -> RecordBatch {
    let strings: Vec<Option<String>> = keys
        .iter()
        .map(|k| (k % 5 != 0).then(|| format!("s{k}")))
        .collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(keys.to_vec())),
        Arc::new(StringArray::from(strings)),
        Arc::new(
            Decimal128Array::from(
                keys.iter()
                    .map(|k| Some(i128::from(*k) * 101))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(10, 2)
            .unwrap(),
        ),
        Arc::new(Date32Array::from(
            keys.iter()
                .map(|k| Some(19_000 + *k as i32))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            keys.iter()
                .map(|k| Some(*k as f64 / 2.0))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int32Array::from(vec![None::<i32>; keys.len()])),
    ];
    RecordBatch::try_new(schema_of(table), columns).unwrap()
}

fn opts(quota: Option<u64>) -> WriteOptions {
    WriteOptions {
        expected_schema_version: 0,
        source: WriteSource::Insert,
        memory_quota: quota,
        deadline: None,
    }
}

async fn publish_head(meta: &dyn MetaStore, table: TableId, head: &TableHead) {
    let extras = initial_head_extras(table, head).unwrap();
    let mut ops = Vec::new();
    for expect in extras.expects {
        ops.push(MetaOp::Expect {
            key: expect.key,
            expected: expect.expected,
        });
    }
    for write in extras.writes {
        ops.push(match write {
            MetaWrite::Put { key, value } => MetaOp::Put { key, value },
            MetaWrite::Delete { key } => MetaOp::Delete { key },
        });
    }
    assert!(matches!(
        meta.write_batch(ops).await.unwrap(),
        BatchOutcome::Applied { .. }
    ));
}

struct Harness {
    meta: Arc<dyn MetaStore>,
    format: ColumnarFormat,
    store: Arc<dyn ObjectStore>,
    table: TableMeta,
}

impl Harness {
    async fn new(table: TableMeta, config: ColumnarWriteOptions) -> Self {
        Self::with_store(table, config, Arc::new(InMemory::new())).await
    }

    async fn with_store(
        table: TableMeta,
        config: ColumnarWriteOptions,
        store: Arc<dyn ObjectStore>,
    ) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(config);
        let head = format.create(&table, Arc::clone(&store)).await.unwrap();
        publish_head(meta.as_ref(), table.id, &head).await;
        Self {
            meta,
            format,
            store,
            table,
        }
    }

    fn handle(&self) -> Arc<dyn TableHandle> {
        self.format
            .open(&self.table, Arc::clone(&self.store))
            .unwrap()
    }

    async fn commit(&self, pending: PendingCommit) -> ferrolap_common::Result<CommitOutcome> {
        self.format
            .committer(Arc::clone(&self.store))
            .unwrap()
            .commit(self.table.id, pending, CommitExtras::default())
            .await
    }

    async fn write(
        &self,
        txn: u64,
        batches: Vec<RecordBatch>,
        quota: Option<u64>,
    ) -> PendingCommit {
        let handle = self.handle();
        let mut writer = handle.writer(TxnId(txn), opts(quota)).await.unwrap();
        for batch in batches {
            writer.write(batch).await.unwrap();
        }
        writer.finish().await.unwrap()
    }

    async fn manifest(&self, pending: &PendingCommit) -> Manifest {
        let CommitOp::Append { manifests } = &pending.op else {
            panic!("{:?}", pending.op)
        };
        assert_eq!(manifests.len(), 1);
        let path = &manifests[0].path;
        decode_manifest(path, &self.get(path).await).unwrap()
    }

    async fn get(&self, path: &str) -> Bytes {
        self.store
            .get(&ObjectPath::from(path))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    }

    async fn head(&self) -> TableHead {
        let raw = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        decode_table_head(&raw).unwrap()
    }

    async fn scan_keys(&self) -> Vec<i64> {
        let handle = self.handle();
        let head = self.head().await;
        let snapshot = handle.load_snapshot(&head).await.unwrap();
        let reader = handle.reader(snapshot).unwrap();
        let batches: Vec<RecordBatch> = reader
            .scan(ScanRequest {
                projection: None,
                predicates: Vec::new(),
                limit: None,
                buckets: None,
                target_partitions: 1,
            })
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut keys: Vec<i64> = batches
            .iter()
            .flat_map(|batch| {
                assert_eq!(
                    batch.schema(),
                    schema_of(&self.table),
                    "scan keeps the table schema"
                );
                let keys = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                keys.values().to_vec()
            })
            .collect();
        keys.sort_unstable();
        keys
    }
}

fn file_keys(bytes: Bytes) -> Vec<i64> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap();
    reader
        .flat_map(|batch| {
            let batch = batch.unwrap();
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

fn stat(columns: &[ColumnStats], id: u64) -> Option<&ColumnStats> {
    columns.iter().find(|stats| stats.column_id == ColumnId(id))
}

fn ndv(stats: &ColumnStats) -> f64 {
    ferrolap_stats::decode_ndv_estimate(stats.ndv_sketch.as_deref().unwrap()).unwrap()
}

fn hash_of_key(key: Option<i64>, buckets: u32) -> u32 {
    let bytes = key.map(i64::to_le_bytes);
    let part = match &bytes {
        Some(bytes) => HashInput::Bytes(bytes),
        None => HashInput::Null,
    };
    bucket_hash(BUCKET_SCHEME_V1, &[part], buckets).unwrap()
}

#[tokio::test]
async fn hash_distribution_routes_rows_with_shared_bucket_hash() {
    let table = wide_table(
        1,
        BucketScheme::Hash {
            columns: vec![ColumnId(1)],
            buckets: 4,
        },
    );
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let keys: Vec<i64> = (0..64).collect();
    let pending = harness
        .write(
            1,
            vec![
                wide_batch(&table, &keys[..40]),
                wide_batch(&table, &keys[40..]),
            ],
            None,
        )
        .await;
    let manifest = harness.manifest(&pending).await;
    let mut seen = BTreeSet::new();
    let mut total = 0;
    for file in &manifest.files {
        assert_eq!(file.bucket_scheme_version, BUCKET_SCHEME_V1);
        assert!(
            seen.insert(file.bucket_id),
            "one file per bucket without early flush"
        );
        for key in file_keys(harness.get(&file.path).await) {
            assert_eq!(hash_of_key(Some(key), 4), file.bucket_id, "key {key}");
            total += 1;
        }
    }
    assert_eq!(total, 64);
    let CommitOp::Append { manifests } = &pending.op else {
        panic!()
    };
    assert_eq!(
        manifests[0].buckets,
        seen.iter().copied().collect::<Vec<_>>()
    );
    assert!(matches!(
        harness.commit(pending).await.unwrap(),
        CommitOutcome::Committed(_)
    ));
    assert_eq!(harness.scan_keys().await, keys);
}

#[tokio::test]
async fn hash_distribution_sends_null_keys_to_one_bucket() {
    let mut table = TableMeta::duplicate_column(
        TableId(2),
        DbId(3),
        "n",
        vec![col(1, "k", LogicalType::BigInt, true)],
    );
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(1)],
        buckets: 8,
    };
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let batch = RecordBatch::try_new(
        schema_of(&table),
        vec![Arc::new(Int64Array::from(vec![None, Some(3), None, None]))],
    )
    .unwrap();
    let pending = harness.write(1, vec![batch], None).await;
    let manifest = harness.manifest(&pending).await;
    let null_bucket = hash_of_key(None, 8);
    let null_file = manifest
        .files
        .iter()
        .find(|file| file.bucket_id == null_bucket)
        .unwrap();
    assert_eq!(stat(&null_file.columns, 1).unwrap().null_count, 3);
}

#[tokio::test]
async fn random_distribution_rotates_whole_batches_across_buckets() {
    let table = wide_table(3, BucketScheme::Random { buckets: 3 });
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let batches = (0..6)
        .map(|i| wide_batch(&table, &[i * 10, i * 10 + 1]))
        .collect();
    let pending = harness.write(7, batches, None).await;
    let manifest = harness.manifest(&pending).await;
    assert_eq!(manifest.files.len(), 3);
    for file in &manifest.files {
        assert_eq!(file.num_rows, 4, "two batches of two rows per bucket");
    }
    let CommitOp::Append { manifests } = &pending.op else {
        panic!()
    };
    assert_eq!(manifests[0].buckets, vec![0, 1, 2]);
    // One small batch lands in exactly one bucket (one file).
    let single = harness.write(8, vec![wide_batch(&table, &[5])], None).await;
    assert_eq!(harness.manifest(&single).await.files.len(), 1);
}

#[tokio::test]
async fn segments_are_sorted_and_carry_parquet_v0_settings() {
    let mut table = wide_table(4, BucketScheme::Random { buckets: 1 });
    table.schema_version = 0;
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let pending = harness
        .write(
            1,
            vec![
                wide_batch(&table, &[9, 3, 7]),
                wide_batch(&table, &[1, 8, 2]),
            ],
            None,
        )
        .await;
    let manifest = harness.manifest(&pending).await;
    assert_eq!(manifest.files.len(), 1);
    let file = &manifest.files[0];
    assert_eq!(file.sort_key, vec![ColumnId(1)]);
    let bytes = harness.get(&file.path).await;
    assert_eq!(file_keys(bytes.clone()), vec![1, 2, 3, 7, 8, 9]);

    // Field IDs on every Arrow / Parquet field.
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
    for (field, column) in builder.schema().fields().iter().zip(&table.columns) {
        assert_eq!(
            field.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&column.id.0.to_string()),
            "{}",
            field.name()
        );
    }
    let descr = builder.parquet_schema();
    for (index, column) in table.columns.iter().enumerate() {
        let info = descr.column(index).self_type().get_basic_info().clone();
        assert_eq!(info.id(), column.id.0 as i32);
    }

    let reader = SerializedFileReader::new(bytes).unwrap();
    let metadata = reader.metadata();
    let kv = metadata.file_metadata().key_value_metadata().unwrap();
    let value = |key: &str| {
        kv.iter()
            .find(|entry| entry.key == key)
            .and_then(|entry| entry.value.clone())
    };
    assert_eq!(
        value(SEGMENT_FORMAT_KEY).as_deref(),
        Some(SEGMENT_FORMAT_PARQUET_V0)
    );
    assert_eq!(value(SCHEMA_VERSION_KEY).as_deref(), Some("0"));
    assert_eq!(value(TABLE_ID_KEY).as_deref(), Some("4"));
    assert_eq!(
        ColumnarWriteOptions::from_segment_footer(kv).as_ref(),
        Some(&ColumnarWriteOptions::default())
    );
    let row_group = metadata.row_group(0);
    let sorting = row_group.sorting_columns().unwrap();
    assert_eq!(sorting.len(), 1);
    assert_eq!(sorting[0].column_idx, 0);
    assert!(!sorting[0].descending);
    for column in row_group.columns() {
        assert!(matches!(column.compression(), Compression::ZSTD(_)));
        assert!(column.offset_index_offset().is_some(), "page index written");
    }
    // Bloom filter only on the first sort-key column; dictionary only on strings.
    assert!(row_group.column(0).bloom_filter_offset().is_some());
    assert!(row_group.column(1).bloom_filter_offset().is_none());
    assert!(row_group.column(1).dictionary_page_offset().is_some());
    assert!(row_group.column(0).dictionary_page_offset().is_none());
    assert_eq!(file.footer_size as usize, {
        let len = harness.get(&file.path).await.len();
        let tail = harness.get(&file.path).await;
        u32::from_le_bytes(tail[len - 8..len - 4].try_into().unwrap()) as usize + 8
    });
}

#[tokio::test]
async fn reader_uses_write_options_recorded_in_the_segment_footer() {
    let table = wide_table(41, BucketScheme::Random { buckets: 1 });
    let options = ColumnarWriteOptions::builder()
        .write_buffer_size(1)
        .max_files_per_table(42)
        .max_row_group_rows(2)
        .data_page_rows(2)
        .column_index_truncate(16)
        .zstd_level(1);
    let harness = Harness::new(table.clone(), options).await;
    let pending = harness
        .write(1, vec![wide_batch(&table, &[3, 1, 2])], None)
        .await;
    let manifest = harness.manifest(&pending).await;
    assert_eq!(manifest.files.len(), 1);
    let bytes = harness.get(&manifest.files[0].path).await;
    let reader = SerializedFileReader::new(bytes.clone()).unwrap();
    let kv = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap();
    assert_eq!(ColumnarWriteOptions::from_segment_footer(kv), Some(options));
    assert!(
        ColumnarWriteOptions::from_segment_footer(&[]).is_none(),
        "missing footer keys must not fall back to process defaults"
    );
    // 读取端按文件自身的 Parquet 元数据解码，不依赖进程内默认写入参数。
    assert_eq!(file_keys(bytes), vec![1, 2, 3]);
}

#[tokio::test]
async fn invalid_zstd_level_is_resolved_before_writing_the_footer() {
    let table = wide_table(42, BucketScheme::Random { buckets: 1 });
    let options = ColumnarWriteOptions::builder().zstd_level(99);
    let harness = Harness::new(table.clone(), options).await;
    let pending = harness.write(1, vec![wide_batch(&table, &[1])], None).await;
    let manifest = harness.manifest(&pending).await;
    let bytes = harness.get(&manifest.files[0].path).await;
    let reader = SerializedFileReader::new(bytes).unwrap();
    let kv = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap();
    let recorded = ColumnarWriteOptions::from_segment_footer(kv).unwrap();
    assert_eq!(
        recorded.zstd_level, 3,
        "footer must record the level actually used"
    );
}

#[tokio::test]
async fn file_and_manifest_statistics_with_ndv_sketches() {
    let table = wide_table(5, BucketScheme::Random { buckets: 2 });
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let first: Vec<i64> = (1..=100).collect();
    let second: Vec<i64> = (51..=150).collect();
    let pending = harness
        .write(
            1,
            vec![wide_batch(&table, &first), wide_batch(&table, &second)],
            None,
        )
        .await;
    let manifest = harness.manifest(&pending).await;
    assert_eq!(manifest.files.len(), 2);
    let mut by_min: Vec<_> = manifest.files.iter().collect();
    by_min.sort_by_key(|file| match &stat(&file.columns, 1).unwrap().min {
        Some(StatValue::Int64(v)) => *v,
        other => panic!("{other:?}"),
    });
    let file = by_min[0];
    let k = stat(&file.columns, 1).unwrap();
    assert_eq!(k.min, Some(StatValue::Int64(1)));
    assert_eq!(k.max, Some(StatValue::Int64(100)));
    assert_eq!(k.null_count, 0);
    assert!(k.uncompressed_bytes > 0);
    assert!((95.0..=105.0).contains(&ndv(k)), "{}", ndv(k));
    let s = stat(&file.columns, 2).unwrap();
    assert_eq!(s.null_count, 20);
    assert_eq!(s.min, Some(StatValue::Utf8("s1".into())));
    assert_eq!(s.max, Some(StatValue::Utf8("s99".into())));
    let d = stat(&file.columns, 3).unwrap();
    assert_eq!(d.min, Some(StatValue::Decimal("1.01".into())));
    assert_eq!(d.max, Some(StatValue::Decimal("101.00".into())));
    let dt = stat(&file.columns, 4).unwrap();
    assert_eq!(dt.min, Some(StatValue::Int64(19_001)));
    let f = stat(&file.columns, 5).unwrap();
    assert_eq!(f.min, Some(StatValue::F64(0.5f64.to_bits())));
    assert_eq!(f.max, Some(StatValue::F64(50.0f64.to_bits())));
    assert!(ndv(f) > 90.0);
    let n = stat(&file.columns, 6).unwrap();
    assert_eq!(
        (n.null_count, n.min.clone(), n.max.clone()),
        (100, None, None)
    );

    let CommitOp::Append { manifests } = &pending.op else {
        panic!()
    };
    let reference = &manifests[0];
    let merged = stat(&reference.columns, 1).unwrap();
    assert_eq!(merged.min, Some(StatValue::Int64(1)));
    assert_eq!(merged.max, Some(StatValue::Int64(150)));
    assert!(
        (140.0..=160.0).contains(&ndv(merged)),
        "union NDV {}",
        ndv(merged)
    );
    let merged_f = stat(&reference.columns, 5).unwrap();
    assert_eq!(merged_f.min, Some(StatValue::F64(0.5f64.to_bits())));
    assert_eq!(merged_f.max, Some(StatValue::F64(75.0f64.to_bits())));
    assert!(ndv(merged_f) > 90.0);
    assert_eq!(stat(&reference.columns, 6).unwrap().null_count, 200);
    assert_eq!(
        reference.column_ranges.len(),
        1,
        "ranges only for the sort key"
    );
    assert_eq!(reference.column_ranges[0].column_id, ColumnId(1));
    assert_eq!(reference.column_ranges[0].max, Some(StatValue::Int64(150)));
}

#[tokio::test]
async fn long_strings_are_truncated_with_rounded_up_max() {
    let mut table = TableMeta::duplicate_column(
        TableId(6),
        DbId(3),
        "s",
        vec![col(1, "s", LogicalType::String, false)],
    );
    table.bucket_scheme = BucketScheme::Random { buckets: 1 };
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let low = format!("{}x", "a".repeat(80));
    let high = format!("{}{}", "b".repeat(63), "雪雪");
    let batch = RecordBatch::try_new(
        schema_of(&table),
        vec![Arc::new(StringArray::from(vec![high.clone(), low.clone()]))],
    )
    .unwrap();
    let pending = harness.write(1, vec![batch], None).await;
    let manifest = harness.manifest(&pending).await;
    let s = stat(&manifest.files[0].columns, 1).unwrap();
    let (Some(StatValue::Utf8(min)), Some(StatValue::Utf8(max))) = (&s.min, &s.max) else {
        panic!("{s:?}")
    };
    assert_eq!(min, &"a".repeat(64));
    assert!(min.as_bytes() <= low.as_bytes());
    // 63 bytes of "b" then a 3-byte code point that does not fit: cut to 63, round up.
    assert_eq!(max, &format!("{}c", "b".repeat(62)));
    assert!(max.as_bytes() > high.as_bytes());
    assert!(matches!(
        s.max_precision(),
        ferrolap_storage_api::Precision::Inexact(_)
    ));
}

#[tokio::test]
async fn write_buffer_size_flushes_each_bucket_memtable() {
    let table = wide_table(7, BucketScheme::Random { buckets: 1 });
    let config = ColumnarWriteOptions::builder().write_buffer_size(1);
    let harness = Harness::new(table.clone(), config).await;
    let pending = harness
        .write(
            1,
            vec![wide_batch(&table, &[5, 4]), wide_batch(&table, &[3, 1, 2])],
            None,
        )
        .await;
    let manifest = harness.manifest(&pending).await;
    assert_eq!(manifest.files.len(), 2, "one segment per flush");
    assert_eq!(pending.stats.files, 2);
    for file in &manifest.files {
        let keys = file_keys(harness.get(&file.path).await);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        assert_eq!(keys, sorted, "each flush is sorted on its own");
    }
    harness.commit(pending).await.unwrap();
    assert_eq!(harness.scan_keys().await, vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn memory_quota_flushes_early_and_slices_oversized_batches() {
    let table = wide_table(8, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let keys: Vec<i64> = (0..2000).collect();
    let big = wide_batch(&table, &keys);
    let quota = big.get_array_memory_size() as u64 / 4;
    let unbounded = harness.write(9, vec![big.clone()], None).await;
    assert_eq!(harness.manifest(&unbounded).await.files.len(), 1);
    let pending = harness.write(1, vec![big], Some(quota)).await;
    let manifest = harness.manifest(&pending).await;
    assert!(manifest.files.len() >= 2, "{} files", manifest.files.len());
    assert_eq!(manifest.files.iter().map(|f| f.num_rows).sum::<u64>(), 2000);
    harness.commit(pending).await.unwrap();
    assert_eq!(harness.scan_keys().await, keys);
}

fn limit(max_files_per_table: u32) -> ColumnarWriteOptions {
    ColumnarWriteOptions::builder()
        .write_buffer_size(1)
        .max_files_per_table(max_files_per_table)
}

#[tokio::test]
async fn max_files_per_table_rejects_at_open() {
    let table = wide_table(9, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(1)).await;
    let pending = harness.write(1, vec![wide_batch(&table, &[1])], None).await;
    harness.commit(pending).await.unwrap();
    let err = match harness.handle().writer(TxnId(2), opts(None)).await {
        Err(err) => err,
        Ok(_) => panic!("writer opened at the file limit"),
    };
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
    assert!(err.message().contains("max_files_per_table"), "{err}");
}

#[tokio::test]
async fn max_files_per_table_fails_during_write_before_finish() {
    let table = wide_table(10, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let handle = harness.handle();
    let mut writer = handle.writer(TxnId(1), opts(None)).await.unwrap();
    writer.write(wide_batch(&table, &[1])).await.unwrap();
    writer.write(wide_batch(&table, &[2])).await.unwrap();
    let err = writer.write(wide_batch(&table, &[3])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
    assert!(err.message().contains("Compaction"), "{err}");
}

#[tokio::test]
async fn max_files_per_table_is_rechecked_at_commit() {
    let table = wide_table(11, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let base = harness.write(1, vec![wide_batch(&table, &[1])], None).await;
    harness.commit(base).await.unwrap();
    // Both writers pass the open and in-write checks against 1 file.
    let a = harness.write(2, vec![wide_batch(&table, &[2])], None).await;
    let b = harness.write(3, vec![wide_batch(&table, &[3])], None).await;
    harness.commit(a).await.unwrap();
    let err = harness.commit(b).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted);
    assert_eq!(harness.scan_keys().await, vec![1, 2]);
}

#[tokio::test]
async fn empty_writer_produces_no_manifest() {
    let table = wide_table(12, BucketScheme::Random { buckets: 4 });
    let harness = Harness::new(table, ColumnarWriteOptions::default()).await;
    let handle = harness.handle();
    let writer = handle.writer(TxnId(1), opts(None)).await.unwrap();
    let pending = writer.finish().await.unwrap();
    let CommitOp::Append { manifests } = &pending.op else {
        panic!()
    };
    assert!(manifests.is_empty());
}

#[tokio::test]
async fn failed_early_flush_poisons_the_writer() {
    let table = wide_table(13, BucketScheme::Random { buckets: 1 });
    let config = ColumnarWriteOptions::builder().write_buffer_size(1);
    let harness = Harness::new(table.clone(), config).await;
    let handle = harness.handle();
    let mut writer = handle.writer(TxnId(1), opts(None)).await.unwrap();
    writer.write(wide_batch(&table, &[1])).await.unwrap();
    harness.format.faults().fail_once(FaultPoint::AfterDataFile);
    let err = writer.write(wide_batch(&table, &[2])).await.unwrap_err();
    assert!(err.message().contains("injected"), "{err}");
    let err = writer.write(wide_batch(&table, &[3])).await.unwrap_err();
    assert!(err.message().contains("abort the transaction"), "{err}");
    let err = writer.finish().await.unwrap_err();
    assert!(err.message().contains("abort the transaction"), "{err}");
}

#[tokio::test]
async fn in_write_file_check_sees_concurrent_commits() {
    let table = wide_table(14, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let handle = harness.handle();
    let mut slow = handle.writer(TxnId(1), opts(None)).await.unwrap();
    let other = harness
        .write(
            2,
            vec![wide_batch(&table, &[1]), wide_batch(&table, &[2])],
            None,
        )
        .await;
    harness.commit(other).await.unwrap();
    let err = slow.write(wide_batch(&table, &[3])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted, "{err}");
}

#[tokio::test]
async fn writers_of_one_transaction_share_the_file_count() {
    let table = wide_table(15, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let handle = harness.handle();
    let mut first = handle.writer(TxnId(1), opts(None)).await.unwrap();
    let mut second = handle.writer(TxnId(1), opts(None)).await.unwrap();
    first.write(wide_batch(&table, &[1])).await.unwrap();
    second.write(wide_batch(&table, &[2])).await.unwrap();
    let err = first.write(wide_batch(&table, &[3])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted, "{err}");
    // Another transaction is not affected by txn 1's pending files.
    let mut other = handle.writer(TxnId(2), opts(None)).await.unwrap();
    other.write(wide_batch(&table, &[4])).await.unwrap();
}

#[tokio::test]
async fn memory_quota_is_shared_by_writers_of_one_transaction() {
    let table = wide_table(16, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), ColumnarWriteOptions::default()).await;
    let keys: Vec<i64> = (0..512).collect();
    let batch = wide_batch(&table, &keys);
    let size = batch.get_array_memory_size() as u64;
    let quota = size * 5 / 2;
    let handle = harness.handle();
    let mut first = handle.writer(TxnId(1), opts(Some(quota))).await.unwrap();
    first.write(batch.clone()).await.unwrap();
    first.write(batch.clone()).await.unwrap();
    let mut second = handle.writer(TxnId(1), opts(Some(quota))).await.unwrap();
    second.write(batch.clone()).await.unwrap();
    second.write(batch.clone()).await.unwrap();
    let pending = second.finish().await.unwrap();
    assert_eq!(
        harness.manifest(&pending).await.files.len(),
        2,
        "second writer flushed early because the transaction buffer was full"
    );
    // A writer of another transaction has its own budget.
    let mut alone = handle.writer(TxnId(2), opts(Some(quota))).await.unwrap();
    alone.write(batch.clone()).await.unwrap();
    alone.write(batch).await.unwrap();
    let pending = alone.finish().await.unwrap();
    assert_eq!(harness.manifest(&pending).await.files.len(), 1);
    drop(first);
}

/// Object store whose data-segment puts hang while `block` is set.
#[derive(Debug)]
struct BlockingStore {
    inner: InMemory,
    block: std::sync::atomic::AtomicBool,
}

impl std::fmt::Display for BlockingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BlockingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for BlockingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if self.block.load(std::sync::atomic::Ordering::SeqCst)
            && location.as_ref().contains("/data/")
        {
            futures::future::pending::<()>().await;
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn cancelled_write_poisons_the_writer_and_releases_its_budget() {
    let table = wide_table(17, BucketScheme::Random { buckets: 1 });
    let store = Arc::new(BlockingStore {
        inner: InMemory::new(),
        block: std::sync::atomic::AtomicBool::new(false),
    });
    let config = ColumnarWriteOptions::builder()
        .write_buffer_size(1)
        .max_files_per_table(3);
    let harness = Harness::with_store(table.clone(), config, store.clone()).await;
    let handle = harness.handle();
    let batch = wide_batch(&table, &[1, 2, 3]);
    let quota = batch.get_array_memory_size() as u64 * 2;
    let mut writer = handle.writer(TxnId(1), opts(Some(quota))).await.unwrap();
    writer.write(wide_batch(&table, &[1])).await.unwrap();
    store.block.store(true, std::sync::atomic::Ordering::SeqCst);
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(50),
        writer.write(batch.clone()),
    )
    .await;
    assert!(cancelled.is_err(), "the segment put was still pending");
    store
        .block
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let err = writer.write(batch.clone()).await.unwrap_err();
    assert!(err.message().contains("abort the transaction"), "{err}");
    // The cancelled flush released its MemTable bytes and its file slot: a
    // second writer of the same transaction can use the full budget and the
    // remaining slots (1 stored + 2 free of 3).
    let mut sibling = handle.writer(TxnId(1), opts(Some(quota))).await.unwrap();
    sibling.write(batch.clone()).await.unwrap();
    sibling.write(batch).await.unwrap();
    let pending = sibling.finish().await.unwrap();
    assert_eq!(harness.manifest(&pending).await.files.len(), 2);
    let err = writer.finish().await.unwrap_err();
    assert!(err.message().contains("abort the transaction"), "{err}");
}

#[tokio::test]
async fn finished_writers_stay_counted_until_the_transaction_commits() {
    let table = wide_table(18, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let handle = harness.handle();
    let mut first = handle.writer(TxnId(1), opts(None)).await.unwrap();
    first.write(wide_batch(&table, &[1])).await.unwrap();
    let pending = first.finish().await.unwrap();
    // A later writer of the same transaction still sees the finished
    // writer's segment.
    let mut later = handle.writer(TxnId(1), opts(None)).await.unwrap();
    later.write(wide_batch(&table, &[2])).await.unwrap();
    let err = later.write(wide_batch(&table, &[3])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted, "{err}");
    later.abort().await.unwrap();
    // After the commit attempt the transaction count is released; the
    // committed segment is now part of the published Snapshot.
    harness.commit(pending).await.unwrap();
    let mut next = handle.writer(TxnId(2), opts(None)).await.unwrap();
    next.write(wide_batch(&table, &[4])).await.unwrap();
    let err = next.write(wide_batch(&table, &[5])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted, "{err}");
}

#[tokio::test]
async fn aborted_writer_returns_only_its_own_file_slots() {
    let table = wide_table(19, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let handle = harness.handle();
    // Writer A finishes with one segment; it stays counted.
    let mut kept = handle.writer(TxnId(1), opts(None)).await.unwrap();
    kept.write(wide_batch(&table, &[1])).await.unwrap();
    let _pending = kept.finish().await.unwrap();
    // Writer B fills the limit and aborts: its slot is returned.
    let mut aborted = handle.writer(TxnId(1), opts(None)).await.unwrap();
    aborted.write(wide_batch(&table, &[2])).await.unwrap();
    aborted.abort().await.unwrap();
    // Writer C gets exactly B's slot back, not A's.
    let mut retry = handle.writer(TxnId(1), opts(None)).await.unwrap();
    retry.write(wide_batch(&table, &[3])).await.unwrap();
    let err = retry.write(wide_batch(&table, &[4])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted, "{err}");
}

#[tokio::test]
async fn failed_or_dropped_writer_returns_its_file_slots() {
    let table = wide_table(41, BucketScheme::Random { buckets: 1 });
    let harness = Harness::new(table.clone(), limit(2)).await;
    let handle = harness.handle();
    // finish() 在写 Manifest 后失败：已写段的槽位立即归还。
    let mut failed = handle.writer(TxnId(1), opts(None)).await.unwrap();
    failed.write(wide_batch(&table, &[1])).await.unwrap();
    harness.format.faults().fail_once(FaultPoint::AfterManifest);
    let err = failed.finish().await.unwrap_err();
    assert!(err.message().contains("injected"), "{err}");
    // 写过段后未 finish 也未 abort 就被析构（例如请求被取消）：同样归还。
    let mut dropped = handle.writer(TxnId(1), opts(None)).await.unwrap();
    dropped.write(wide_batch(&table, &[2])).await.unwrap();
    drop(dropped);
    // 同一事务的新 writer 拿到全部 2 个槽位，第 3 个仍超限（只归还一次）。
    let mut retry = handle.writer(TxnId(1), opts(None)).await.unwrap();
    retry.write(wide_batch(&table, &[3])).await.unwrap();
    retry.write(wide_batch(&table, &[4])).await.unwrap();
    let err = retry.write(wide_batch(&table, &[5])).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::ResourceExhausted, "{err}");
}
