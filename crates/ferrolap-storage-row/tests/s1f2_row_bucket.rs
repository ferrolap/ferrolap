//! S1-F2 行存写入与 Compaction 按 `BUCKET_SCHEME_V1` 分桶验收。
//!
//! 设计依据：docs/design/phase1-batch4-slices.md §3（S1-F2）与 §8 架构裁定 2、3。
//!
//! 存量数据约定（设计 §3.1 第 6 条）：本切片之前写入的行表文件均为 `bucket_id = 0`。
//! - HASH 分布：Compaction 前这些文件继续按 bucket 0 参与扫描分配；Compaction 时按
//!   分布列重新计算每行 bucket，之后重新分桶。
//! - RANDOM 分布：bucket 由写入批次轮转决定，无法由行内容还原，Compaction 沿用存活行
//!   当前所在 RowSegment 的 `bucket_id`，因此存量 RANDOM 文件在 Compaction 后仍为 bucket 0。

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{Field, Schema};
use ferrolap_catalog::{
    BatchOutcome, BucketScheme, ColumnMeta, CommitExtras, KeysType, MemMetaStore, MetaOp,
    MetaStore, MetaWrite, ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, TableId, TxnId};
use ferrolap_storage_api::{
    CommitOutcome, DataFileEntry, ManifestKind, ScanRequest, TableFormat, TableHandle, TableHead,
    WriteOptions, WriteSource, decode_manifest, decode_snapshot, decode_table_head,
    encode_manifest, encode_snapshot, initial_head_extras, select_row_compaction_files,
};
use ferrolap_storage_row::{
    RowFormat, decode_pk_index, decode_row_segment, is_unique_key_conflict,
};
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, LogicalType, bucket_id};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

const FIELD_ID_META_KEY: &str = "PARQUET:field_id";

fn col(id: u64, name: &str, logical_type: LogicalType, nullable: bool) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable,
        comment: None,
    }
}

/// 三列主键表：id（主键）、k（BIGINT 分布列）、s（VARCHAR，可空，用于字符串分布列）。
fn pk_table(id: u64, scheme: BucketScheme) -> TableMeta {
    let mut table = TableMeta::primary_key_row(
        TableId(id),
        DbId(9),
        "t",
        vec![ColumnId(1)],
        vec![
            col(1, "id", LogicalType::BigInt, false),
            col(2, "k", LogicalType::BigInt, true),
            col(3, "s", LogicalType::Varchar { chars: 32 }, true),
        ],
    );
    table.keys_type = KeysType::PrimaryKeys;
    table.bucket_scheme = scheme;
    table.bucket_scheme_version = BUCKET_SCHEME_V1;
    table
}

fn schema_of(table: &TableMeta) -> Arc<Schema> {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|c| {
                Field::new(c.name.clone(), c.arrow_type(), c.nullable).with_metadata(HashMap::from(
                    [(FIELD_ID_META_KEY.to_owned(), c.id.0.to_string())],
                ))
            })
            .collect::<Vec<_>>(),
    ))
}

fn batch(table: &TableMeta, ids: &[i64], ks: &[Option<i64>], ss: &[Option<&str>]) -> RecordBatch {
    RecordBatch::try_new(
        schema_of(table),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(ks.to_vec())),
            Arc::new(StringArray::from(ss.to_vec())),
        ],
    )
    .unwrap()
}

/// 以 id 同时作为 k 的批次。
fn id_batch(table: &TableMeta, ids: &[i64]) -> RecordBatch {
    let ks: Vec<Option<i64>> = ids.iter().map(|v| Some(*v)).collect();
    let ss: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
    batch(table, ids, &ks, &ss)
}

fn key_batch(ids: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "id",
            arrow::datatypes::DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .unwrap()
}

fn opts(source: WriteSource) -> WriteOptions {
    WriteOptions {
        expected_schema_version: 0,
        source,
        memory_quota: None,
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

/// 期望的 V1 bucket：BIGINT 分布列。
fn expect_bigint_bucket(k: Option<i64>, buckets: u32) -> u32 {
    let v = match k {
        Some(v) => BucketValue::Int64(v),
        None => BucketValue::Null,
    };
    bucket_id(BUCKET_SCHEME_V1, &[v], buckets).unwrap()
}

fn expect_utf8_bucket(s: Option<&str>, buckets: u32) -> u32 {
    let v = match s {
        Some(v) => BucketValue::Utf8(v),
        None => BucketValue::Null,
    };
    bucket_id(BUCKET_SCHEME_V1, &[v], buckets).unwrap()
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    id: i64,
    k: Option<i64>,
    s: Option<String>,
}

struct Harness {
    meta: Arc<dyn MetaStore>,
    format: RowFormat,
    store: Arc<dyn ObjectStore>,
    table: TableMeta,
}

impl Harness {
    async fn new(scheme: BucketScheme) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let format = RowFormat::new(Arc::clone(&meta));
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let table = pk_table(77, scheme);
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

    async fn head(&self) -> TableHead {
        let value = self
            .meta
            .get(
                table_head_key(self.table.id).as_slice(),
                ReadOptions::default(),
            )
            .await
            .unwrap()
            .unwrap();
        decode_table_head(value.as_ref()).unwrap()
    }

    /// 一次写入（可含多个批次）并提交，返回提交结果。
    async fn try_write(
        &self,
        txn: u64,
        source: WriteSource,
        batches: Vec<RecordBatch>,
    ) -> ferrolap_common::Result<CommitOutcome> {
        let handle = self.handle();
        let mut writer = handle.writer(TxnId(txn), opts(source)).await.unwrap();
        for b in batches {
            writer.write(b).await.unwrap();
        }
        let pending = writer.finish().await?;
        self.format
            .commit(
                Arc::clone(&self.store),
                &self.table,
                pending,
                source,
                CommitExtras::default(),
            )
            .await
    }

    async fn write_commit(&self, txn: u64, source: WriteSource, data: RecordBatch) {
        let outcome = self.try_write(txn, source, vec![data]).await.unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
    }

    async fn compact(&self, txn: u64) {
        let handle = self.handle();
        let head = self.head().await;
        let resolved = handle.load_snapshot(&head).await.unwrap();
        let selected = select_row_compaction_files(&resolved).expect("应有可合并输入");
        let pending = handle
            .compact_files(TxnId(txn), &head, &selected, 64 * 1024 * 1024)
            .await
            .unwrap();
        let outcome = self
            .format
            .commit(
                Arc::clone(&self.store),
                &self.table,
                pending,
                WriteSource::RowCompaction,
                CommitExtras::default(),
            )
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
    }

    async fn files(&self, kind: ManifestKind) -> Vec<DataFileEntry> {
        let handle = self.handle();
        let head = self.head().await;
        let resolved = handle.load_snapshot(&head).await.unwrap();
        resolved
            .manifests
            .iter()
            .filter(|m| m.kind == kind)
            .flat_map(|m| m.files.iter().cloned())
            .collect()
    }

    /// 当前 Snapshot 中各 Manifest 引用记录的 buckets（按 kind 过滤）。
    async fn manifest_ref_buckets(&self, kind: ManifestKind) -> Vec<Vec<u32>> {
        let head = self.head().await;
        let bytes = self
            .store
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let snapshot = decode_snapshot(&head.snapshot_path, &bytes).unwrap();
        snapshot
            .manifests
            .iter()
            .filter(|m| m.kind == kind)
            .map(|m| m.buckets.clone())
            .collect()
    }

    /// 读取每个 RowSegment 的全部行，返回 (文件 bucket_id, 行)。
    async fn segment_rows(&self) -> Vec<(u32, Row)> {
        let mut out = Vec::new();
        for file in self.files(ManifestKind::RowSegment).await {
            let bytes = self
                .store
                .get(&Path::from(file.path.as_str()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let segment = decode_row_segment(&bytes).unwrap();
            for page in segment.read_all_pages().unwrap() {
                for row in rows_of(&page) {
                    out.push((file.bucket_id, row));
                }
            }
        }
        out
    }

    /// 每个 bucket 当前存放的主键集合（按 RowSegment 内容）。
    async fn ids_by_bucket(&self) -> BTreeMap<u32, BTreeSet<i64>> {
        let mut map: BTreeMap<u32, BTreeSet<i64>> = BTreeMap::new();
        for (bucket, row) in self.segment_rows().await {
            map.entry(bucket).or_default().insert(row.id);
        }
        map
    }

    async fn scan_rows(&self, handle: &Arc<dyn TableHandle>) -> Vec<Row> {
        let head = self.head().await;
        let snap = handle.load_snapshot(&head).await.unwrap();
        let reader = handle.reader(snap).unwrap();
        let mut stream = reader
            .scan(ScanRequest {
                projection: None,
                predicates: Vec::new(),
                buckets: None,
                target_partitions: 1,
                limit: None,
            })
            .unwrap();
        let mut out = Vec::new();
        while let Some(b) = stream.try_next().await.unwrap() {
            out.extend(rows_of(&b));
        }
        out.sort();
        out
    }

    async fn lookup(&self, ids: &[i64]) -> Vec<(bool, Option<Row>)> {
        let handle = self.handle();
        let head = self.head().await;
        let snap = handle.load_snapshot(&head).await.unwrap();
        let lookup = handle.point_lookup().unwrap();
        let (rows, found) = lookup
            .lookup(&key_batch(ids), snap.as_ref(), &[0, 1, 2])
            .await
            .unwrap();
        let decoded = rows_of(&rows);
        (0..ids.len())
            .map(|i| {
                let f = found.value(i);
                (f, if f { Some(decoded[i].clone()) } else { None })
            })
            .collect()
    }

    /// 把当前 Snapshot 中全部 RowSegment 的 bucket_id 与 Manifest 引用 buckets 改写为 0，
    /// 模拟本切片之前写入的存量文件（行内容与 PkIndex 不变）。
    async fn rewrite_segments_as_legacy_bucket0(&self) {
        let head = self.head().await;
        let bytes = self
            .store
            .get(&Path::from(head.snapshot_path.as_str()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let mut snapshot = decode_snapshot(&head.snapshot_path, &bytes).unwrap();
        for reference in snapshot
            .manifests
            .iter_mut()
            .filter(|m| m.kind == ManifestKind::RowSegment)
        {
            let mbytes = self
                .store
                .get(&Path::from(reference.path.as_str()))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let mut manifest = decode_manifest(&reference.path, &mbytes).unwrap();
            for file in &mut manifest.files {
                file.bucket_id = 0;
            }
            self.store
                .put(
                    &Path::from(reference.path.as_str()),
                    encode_manifest(&manifest).unwrap().into(),
                )
                .await
                .unwrap();
            reference.buckets = vec![0];
        }
        self.store
            .put(
                &Path::from(head.snapshot_path.as_str()),
                encode_snapshot(&snapshot).unwrap().into(),
            )
            .await
            .unwrap();
    }
}

fn rows_of(b: &RecordBatch) -> Vec<Row> {
    let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let ks = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    let ss = b.column(2).as_any().downcast_ref::<StringArray>().unwrap();
    (0..b.num_rows())
        .map(|i| Row {
            id: ids.value(i),
            k: if ks.is_null(i) {
                None
            } else {
                Some(ks.value(i))
            },
            s: if ss.is_null(i) {
                None
            } else {
                Some(ss.value(i).to_owned())
            },
        })
        .collect()
}

fn sorted_buckets(files: &[DataFileEntry]) -> Vec<u32> {
    let mut b: Vec<u32> = files.iter().map(|f| f.bucket_id).collect();
    b.sort_unstable();
    b.dedup();
    b
}

#[tokio::test]
async fn hash_writes_split_segments_by_bucket_scheme_v1() {
    const N: u32 = 4;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: N,
    })
    .await;
    let ids: Vec<i64> = (0..40).collect();
    let ks: Vec<Option<i64>> = ids
        .iter()
        .map(|i| if i % 7 == 0 { None } else { Some(i * 3 % 11) })
        .collect();
    let ss: Vec<Option<&str>> = ids.iter().map(|_| Some("x")).collect();
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &ids, &ks, &ss))
        .await;

    let segments = h.files(ManifestKind::RowSegment).await;
    let mut expected_buckets = BTreeSet::new();
    for k in &ks {
        expected_buckets.insert(expect_bigint_bucket(*k, N));
    }
    assert!(expected_buckets.len() > 1, "测试数据应覆盖多个 bucket");
    assert_eq!(
        segments.len(),
        expected_buckets.len(),
        "每个有数据的 bucket 一份 RowSegment"
    );
    assert_eq!(
        sorted_buckets(&segments),
        expected_buckets.iter().copied().collect::<Vec<_>>()
    );
    for file in &segments {
        assert_eq!(file.bucket_scheme_version, BUCKET_SCHEME_V1);
    }
    // 文件内容：每行所在文件的 bucket_id 等于 V1 计算值；同一 k 总在同一 bucket。
    let mut bucket_of_k: HashMap<Option<i64>, u32> = HashMap::new();
    let mut seen = 0;
    for (bucket, row) in h.segment_rows().await {
        assert_eq!(bucket, expect_bigint_bucket(row.k, N), "row={row:?}");
        if let Some(prev) = bucket_of_k.insert(row.k, bucket) {
            assert_eq!(prev, bucket);
        }
        seen += 1;
    }
    assert_eq!(seen, ids.len());
    // Manifest 引用记录实际 bucket 集合。
    let refs = h.manifest_ref_buckets(ManifestKind::RowSegment).await;
    assert_eq!(
        refs,
        vec![expected_buckets.iter().copied().collect::<Vec<_>>()]
    );
    // 架构裁定：PkIndex 保持全局 bucket 0。
    let pk = h.files(ManifestKind::PkIndex).await;
    assert_eq!(pk.len(), 1);
    assert_eq!(pk[0].bucket_id, 0);
    assert_eq!(
        h.manifest_ref_buckets(ManifestKind::PkIndex).await,
        vec![vec![0]]
    );
}

#[tokio::test]
async fn hash_on_string_distribution_column_matches_v1() {
    const N: u32 = 3;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(3)],
        buckets: N,
    })
    .await;
    let ids: Vec<i64> = (0..30).collect();
    let words = ["alpha", "beta", "伽马", "", "delta", "beta "];
    let ss: Vec<Option<&str>> = ids
        .iter()
        .map(|i| {
            if i % 5 == 0 {
                None
            } else {
                Some(words[(*i as usize) % words.len()])
            }
        })
        .collect();
    let ks: Vec<Option<i64>> = ids.iter().map(|i| Some(*i)).collect();
    h.write_commit(1, WriteSource::Insert, batch(&h.table, &ids, &ks, &ss))
        .await;
    let mut seen = 0;
    for (bucket, row) in h.segment_rows().await {
        assert_eq!(bucket, expect_utf8_bucket(row.s.as_deref(), N), "{row:?}");
        seen += 1;
    }
    assert_eq!(seen, ids.len());
}

#[tokio::test]
async fn random_writes_rotate_buckets_like_columnar() {
    const N: u32 = 3;
    let h = Harness::new(BucketScheme::Random { buckets: N }).await;
    // 列存规则：起始 bucket = txn % buckets，每个写入批次整体进入下一个 bucket。
    // txn 1：起始 1；txn 4：起始 1，三个批次依次进入 1、2、0；txn 5：起始 2。
    h.write_commit(1, WriteSource::Insert, id_batch(&h.table, &[10, 11]))
        .await;
    let outcome = h
        .try_write(
            4,
            WriteSource::Insert,
            vec![
                id_batch(&h.table, &[20]),
                id_batch(&h.table, &[21]),
                id_batch(&h.table, &[22]),
            ],
        )
        .await
        .unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));
    h.write_commit(5, WriteSource::Insert, id_batch(&h.table, &[30, 31]))
        .await;

    let by_bucket = h.ids_by_bucket().await;
    let expect: BTreeMap<u32, BTreeSet<i64>> = BTreeMap::from([
        (0, BTreeSet::from([22])),
        (1, BTreeSet::from([10, 11, 20])),
        (2, BTreeSet::from([21, 30, 31])),
    ]);
    assert_eq!(by_bucket, expect);
    let segments = h.files(ManifestKind::RowSegment).await;
    assert_eq!(
        sorted_buckets(&segments),
        vec![0, 1, 2],
        "多次写入分布到多个 bucket"
    );
}

#[tokio::test]
async fn point_lookup_scan_upsert_delete_keep_semantics_with_buckets() {
    const N: u32 = 4;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: N,
    })
    .await;
    let ids: Vec<i64> = (1..=20).collect();
    h.write_commit(1, WriteSource::Insert, id_batch(&h.table, &ids))
        .await;
    let before = h.ids_by_bucket().await;

    // UPSERT：修改分布列会把行移动到新 bucket，旧版本不可见。
    let moved_bucket = expect_bigint_bucket(Some(1003), N);
    h.write_commit(
        2,
        WriteSource::Upsert,
        batch(
            &h.table,
            &[3, 4],
            &[Some(1003), Some(4)],
            &[Some("y"), Some("x")],
        ),
    )
    .await;
    // DELETE 只写 PkIndex 墓碑。
    h.write_commit(3, WriteSource::Delete, key_batch(&[5, 6]))
        .await;
    // 删除后再插入。
    h.write_commit(4, WriteSource::Insert, id_batch(&h.table, &[5]))
        .await;

    let scan = h.scan_rows(&h.handle()).await;
    let scan_ids: Vec<i64> = scan.iter().map(|r| r.id).collect();
    let expect_ids: Vec<i64> = (1..=20).filter(|i| *i != 6).collect();
    assert_eq!(scan_ids, expect_ids);
    let row3 = scan.iter().find(|r| r.id == 3).unwrap();
    assert_eq!(row3.k, Some(1003));

    let look = h.lookup(&[3, 5, 6, 99]).await;
    assert!(look[0].0 && look[1].0 && !look[2].0 && !look[3].0);
    assert_eq!(look[0].1.as_ref().unwrap().s.as_deref(), Some("y"));

    // 行 3 现在位于新 bucket 的文件中，且旧 bucket 文件中的旧版本不被读到。
    let locations: Vec<u32> = h
        .segment_rows()
        .await
        .into_iter()
        .filter(|(_, r)| r.id == 3 && r.k == Some(1003))
        .map(|(b, _)| b)
        .collect();
    assert_eq!(locations, vec![moved_bucket]);
    let _ = before;

    // 唯一键冲突语义不变：重复 INSERT 返回唯一键冲突。
    let err = h
        .try_write(5, WriteSource::Insert, vec![id_batch(&h.table, &[7])])
        .await
        .unwrap_err();
    assert!(is_unique_key_conflict(&err), "{err}");
    // 已删除的键可以重新插入。
    h.write_commit(6, WriteSource::Insert, id_batch(&h.table, &[6]))
        .await;
    // 同一语句内重复键仍冲突。
    let err = h
        .try_write(
            7,
            WriteSource::Insert,
            vec![id_batch(&h.table, &[50]), id_batch(&h.table, &[50])],
        )
        .await
        .unwrap_err();
    assert!(is_unique_key_conflict(&err), "{err}");
}

#[tokio::test]
async fn unique_key_is_global_across_buckets() {
    // 分布列不是主键：同一个主键配不同分布列值也不能重复插入。
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: 8,
    })
    .await;
    h.write_commit(
        1,
        WriteSource::Insert,
        batch(&h.table, &[1], &[Some(1)], &[Some("a")]),
    )
    .await;
    let err = h
        .try_write(
            2,
            WriteSource::Insert,
            vec![batch(&h.table, &[1], &[Some(123_456)], &[Some("b")])],
        )
        .await
        .unwrap_err();
    assert!(is_unique_key_conflict(&err), "{err}");
    assert_eq!(h.scan_rows(&h.handle()).await.len(), 1);
}

#[tokio::test]
async fn compaction_merges_within_bucket_and_keeps_buckets() {
    const N: u32 = 4;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: N,
    })
    .await;
    for txn in 1..=4u64 {
        let ids: Vec<i64> = ((txn as i64 - 1) * 10..(txn as i64) * 10).collect();
        h.write_commit(txn, WriteSource::Insert, id_batch(&h.table, &ids))
            .await;
    }
    h.write_commit(5, WriteSource::Upsert, id_batch(&h.table, &[2, 15]))
        .await;
    h.write_commit(6, WriteSource::Delete, key_batch(&[7, 8]))
        .await;
    let scan_before = h.scan_rows(&h.handle()).await;
    let live_before = h.ids_by_bucket().await;

    h.compact(100).await;

    let segments = h.files(ManifestKind::RowSegment).await;
    let buckets = sorted_buckets(&segments);
    assert_eq!(
        segments.len(),
        buckets.len(),
        "每个 bucket 合并为一份 RowSegment"
    );
    assert!(buckets.len() > 1);
    let pk = h.files(ManifestKind::PkIndex).await;
    assert_eq!(pk.len(), 1, "PkIndex 全量重建为一份 base");
    assert_eq!(pk[0].bucket_id, 0);
    let pk_bytes = h
        .store
        .get(&Path::from(pk[0].path.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let index = decode_pk_index(&pk_bytes).unwrap();
    assert!(index.entries.iter().all(|e| e.is_live()), "墓碑已物理回收");
    assert_eq!(index.entries.len(), scan_before.len());

    for (bucket, row) in h.segment_rows().await {
        assert_eq!(bucket, expect_bigint_bucket(row.k, N));
    }
    // 每个 bucket 的存活主键集合不变。
    let live_after = h.ids_by_bucket().await;
    let deleted: BTreeSet<i64> = BTreeSet::from([7, 8]);
    let expect: BTreeMap<u32, BTreeSet<i64>> = live_before
        .into_iter()
        .map(|(b, ids)| {
            (
                b,
                ids.difference(&deleted).copied().collect::<BTreeSet<_>>(),
            )
        })
        .filter(|(_, ids)| !ids.is_empty())
        .collect();
    assert_eq!(live_after, expect);
    assert_eq!(h.scan_rows(&h.handle()).await, scan_before);
    assert_eq!(
        h.manifest_ref_buckets(ManifestKind::RowSegment).await,
        vec![buckets]
    );
}

#[tokio::test]
async fn random_compaction_keeps_rows_in_their_bucket() {
    const N: u32 = 3;
    let h = Harness::new(BucketScheme::Random { buckets: N }).await;
    for txn in 1..=6u64 {
        h.write_commit(txn, WriteSource::Insert, id_batch(&h.table, &[txn as i64]))
            .await;
    }
    h.write_commit(7, WriteSource::Delete, key_batch(&[2]))
        .await;
    let before = h.ids_by_bucket().await;
    let scan_before = h.scan_rows(&h.handle()).await;
    h.compact(100).await;
    let after = h.ids_by_bucket().await;
    let expect: BTreeMap<u32, BTreeSet<i64>> = before
        .into_iter()
        .map(|(b, ids)| {
            (
                b,
                ids.into_iter().filter(|i| *i != 2).collect::<BTreeSet<_>>(),
            )
        })
        .filter(|(_, ids)| !ids.is_empty())
        .collect();
    assert_eq!(after, expect, "RANDOM 行 Compaction 后仍在原 bucket");
    let segments = h.files(ManifestKind::RowSegment).await;
    assert_eq!(segments.len(), sorted_buckets(&segments).len());
    assert_eq!(h.scan_rows(&h.handle()).await, scan_before);
}

#[tokio::test]
async fn legacy_bucket0_hash_files_coexist_and_are_rebucketed_by_compaction() {
    const N: u32 = 4;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: N,
    })
    .await;
    // 存量数据：写入后把 RowSegment 条目标记改回 bucket 0。
    h.write_commit(
        1,
        WriteSource::Insert,
        id_batch(&h.table, &(0..20).collect::<Vec<_>>()),
    )
    .await;
    h.rewrite_segments_as_legacy_bucket0().await;
    assert_eq!(
        sorted_buckets(&h.files(ManifestKind::RowSegment).await),
        vec![0]
    );
    // 新写入按 bucket 切分，与存量 bucket 0 文件共存。
    h.write_commit(
        2,
        WriteSource::Insert,
        id_batch(&h.table, &(20..40).collect::<Vec<_>>()),
    )
    .await;
    h.write_commit(3, WriteSource::Upsert, id_batch(&h.table, &[1]))
        .await;
    h.write_commit(4, WriteSource::Delete, key_batch(&[2]))
        .await;

    let scan = h.scan_rows(&h.handle()).await;
    let expect: Vec<i64> = (0..40).filter(|i| *i != 2).collect();
    assert_eq!(scan.iter().map(|r| r.id).collect::<Vec<_>>(), expect);
    let look = h.lookup(&[0, 1, 2, 25, 39, 100]).await;
    assert_eq!(
        look.iter().map(|(f, _)| *f).collect::<Vec<_>>(),
        vec![true, true, false, true, true, false]
    );

    // Compaction 后存量数据按 HASH 规则重新分桶。
    h.compact(100).await;
    let segments = h.files(ManifestKind::RowSegment).await;
    assert!(sorted_buckets(&segments).len() > 1);
    assert_eq!(segments.len(), sorted_buckets(&segments).len());
    for (bucket, row) in h.segment_rows().await {
        assert_eq!(bucket, expect_bigint_bucket(row.k, N), "{row:?}");
    }
    assert_eq!(h.scan_rows(&h.handle()).await, scan);
}

#[tokio::test]
async fn legacy_bucket0_random_files_stay_bucket0_after_compaction() {
    let h = Harness::new(BucketScheme::Random { buckets: 3 }).await;
    h.write_commit(1, WriteSource::Insert, id_batch(&h.table, &[1, 2]))
        .await;
    h.rewrite_segments_as_legacy_bucket0().await;
    h.write_commit(2, WriteSource::Insert, id_batch(&h.table, &[3]))
        .await;
    let scan = h.scan_rows(&h.handle()).await;
    assert_eq!(scan.len(), 3);
    h.compact(100).await;
    let by_bucket = h.ids_by_bucket().await;
    assert!(
        by_bucket
            .get(&0)
            .is_some_and(|ids| ids.contains(&1) && ids.contains(&2))
    );
    assert_eq!(h.scan_rows(&h.handle()).await, scan);
}

#[tokio::test]
async fn restart_reads_bucketed_rows_correctly() {
    const N: u32 = 4;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: N,
    })
    .await;
    h.write_commit(
        1,
        WriteSource::Insert,
        id_batch(&h.table, &(0..30).collect::<Vec<_>>()),
    )
    .await;
    h.write_commit(2, WriteSource::Delete, key_batch(&[4]))
        .await;
    h.compact(50).await;
    h.write_commit(3, WriteSource::Upsert, id_batch(&h.table, &[5]))
        .await;
    let before = h.scan_rows(&h.handle()).await;
    let buckets_before = h.ids_by_bucket().await;

    // 模拟重启：新建 format 与 handle，元数据与对象存储保持不变（缓存为空）。
    let format = RowFormat::new(Arc::clone(&h.meta));
    let handle = format.open(&h.table, Arc::clone(&h.store)).unwrap();
    assert_eq!(h.scan_rows(&handle).await, before);
    let head = h.head().await;
    let snap = handle.load_snapshot(&head).await.unwrap();
    let (rows, found) = handle
        .point_lookup()
        .unwrap()
        .lookup(&key_batch(&[4, 5, 29]), snap.as_ref(), &[0])
        .await
        .unwrap();
    assert!(!found.value(0));
    assert!(found.value(1));
    assert!(found.value(2));
    let ids = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(1), 5);
    assert_eq!(ids.value(2), 29);
    assert_eq!(h.ids_by_bucket().await, buckets_before);
    for (bucket, row) in h.segment_rows().await {
        if row.id != 5 {
            assert_eq!(bucket, expect_bigint_bucket(row.k, N));
        }
    }
}

#[tokio::test]
async fn row_store_apply_routes_upserts_by_bucket() {
    const N: u32 = 4;
    let h = Harness::new(BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: N,
    })
    .await;
    let handle = h.handle();
    let store = handle.row_store().expect("行存 handle 暴露 RowStore");
    let empty_delete = key_batch(&[]);
    let pending = store
        .apply(
            TxnId(1),
            &id_batch(&h.table, &(0..16).collect::<Vec<_>>()),
            &empty_delete,
        )
        .await
        .unwrap();
    let outcome = h
        .format
        .commit(
            Arc::clone(&h.store),
            &h.table,
            pending,
            WriteSource::Upsert,
            CommitExtras::default(),
        )
        .await
        .unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));
    let mut seen = 0;
    for (bucket, row) in h.segment_rows().await {
        assert_eq!(bucket, expect_bigint_bucket(row.k, N));
        seen += 1;
    }
    assert_eq!(seen, 16);
}

async fn lookup_k_values(h: &Harness, ids: &[i64]) -> Vec<(bool, Option<i64>)> {
    let handle = h.handle();
    let head = h.head().await;
    let snap = handle.load_snapshot(&head).await.unwrap();
    let (rows, found) = handle
        .point_lookup()
        .unwrap()
        .lookup(&key_batch(ids), snap.as_ref(), &[1])
        .await
        .unwrap();
    let ks = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    (0..ids.len())
        .map(|i| {
            (
                found.value(i),
                if found.value(i) {
                    Some(ks.value(i))
                } else {
                    None
                },
            )
        })
        .collect()
}

/// S1-F1 缓存与 S1-F2 分桶同时存在：多个 bucket 的 RowSegment 被反复点查与扫描时，
/// 各 bucket 的段命中各自的页缓存（页缓存键为文件 id + 页号，各 bucket 的段是不同文件），
/// 结果正确；Compaction 按 bucket 归并后，新段同样被正确缓存与读取。
#[tokio::test]
async fn serving_cache_keeps_bucketed_segments_separate_and_correct() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    /// 计数型对象存储：统计 .row 文件的 GET 次数。
    #[derive(Debug)]
    struct RowGetCounter {
        inner: Arc<dyn ObjectStore>,
        row_gets: AtomicUsize,
    }

    impl std::fmt::Display for RowGetCounter {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("RowGetCounter")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for RowGetCounter {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if location.as_ref().ends_with(".row") {
                self.row_gets.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: RenameOptions,
        ) -> object_store::Result<()> {
            self.inner.rename_opts(from, to, options).await
        }
    }
    use object_store::RenameOptions;

    const N: u32 = 4;
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
    let format = RowFormat::new(Arc::clone(&meta));
    let counter = Arc::new(RowGetCounter {
        inner: Arc::new(InMemory::new()),
        row_gets: AtomicUsize::new(0),
    });
    let store: Arc<dyn ObjectStore> = Arc::clone(&counter) as Arc<dyn ObjectStore>;
    let table = pk_table(
        78,
        BucketScheme::Hash {
            columns: vec![ColumnId(2)],
            buckets: N,
        },
    );
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;
    let h = Harness {
        meta,
        format,
        store,
        table,
    };

    // 多次写入，同一 bucket 在不同提交中各有一段。
    for txn in 1..=3u64 {
        let ids: Vec<i64> = ((txn as i64 - 1) * 12..txn as i64 * 12).collect();
        h.write_commit(txn, WriteSource::Insert, id_batch(&h.table, &ids))
            .await;
    }
    let segments = h.files(ManifestKind::RowSegment).await;
    let buckets = sorted_buckets(&segments);
    assert!(buckets.len() > 1, "应分布到多个 bucket");
    let paths: BTreeSet<&str> = segments.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(paths.len(), segments.len(), "各 bucket 的段是不同文件");

    let ids: Vec<i64> = (0..36).collect();
    let expect: Vec<(bool, Option<i64>)> = ids.iter().map(|i| (true, Some(*i))).collect();
    let first = lookup_k_values(&h, &ids).await;
    assert_eq!(first, expect);
    let after_first = counter.row_gets.load(Ordering::SeqCst);
    assert!(
        after_first >= buckets.len(),
        "首次点查应读取各 bucket 的段: {after_first}"
    );
    for _ in 0..3 {
        assert_eq!(lookup_k_values(&h, &ids).await, expect);
    }
    assert_eq!(
        counter.row_gets.load(Ordering::SeqCst),
        after_first,
        "重复点查应命中各 bucket 段自己的页缓存"
    );
    let cache = h.format.serving_cache();
    assert!(cache.page_len_for_test() >= segments.len());

    // Compaction 按 bucket 归并后，新段被正确读取并缓存。
    let scan_before = h.scan_rows(&h.handle()).await;
    h.compact(100).await;
    let after = h.files(ManifestKind::RowSegment).await;
    assert_eq!(after.len(), sorted_buckets(&after).len());
    assert_eq!(sorted_buckets(&after), buckets);
    let gets_before = counter.row_gets.load(Ordering::SeqCst);
    assert_eq!(lookup_k_values(&h, &ids).await, expect);
    let gets_loaded = counter.row_gets.load(Ordering::SeqCst);
    assert!(gets_loaded > gets_before, "Compaction 输出的新段首次读取");
    assert_eq!(lookup_k_values(&h, &ids).await, expect);
    assert_eq!(counter.row_gets.load(Ordering::SeqCst), gets_loaded);
    assert_eq!(h.scan_rows(&h.handle()).await, scan_before);
    for (bucket, row) in h.segment_rows().await {
        assert_eq!(bucket, expect_bigint_bucket(row.k, N));
    }
}
