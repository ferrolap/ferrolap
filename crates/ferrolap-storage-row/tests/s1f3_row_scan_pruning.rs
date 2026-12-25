//! S1-F3 行存扫描主键谓词裁剪、Hash 分桶裁剪与无谓词 `LIMIT` 早停验收测试。
//!
//! 设计依据：docs/design/phase1-batch6-slices.md §2.4。
//! 使用计数型对象存储（记录精确到段路径的 GET 次数）与 `RowServingCache` 页计数，
//! 验证主键前缀裁剪、分桶裁剪（含 `plan` 与 `scan_snapshot` 一致性及存量 0 号桶与
//! 新第 0 桶共存保护）以及无谓词 `LIMIT` 早停。

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use ferrolap_catalog::{
    BucketScheme, ColumnMeta, CommitExtras, MemMetaStore, MetaStore, ReadOptions, TableMeta,
    table_head_key,
};
use ferrolap_common::{ColumnId, DbId, TableId, TxnId};
use ferrolap_storage_api::{
    CmpOp, ManifestKind, PushdownKind, ScanPredicate, ScanRequest, SnapshotCache, StatValue,
    TableFormat, TableHead, WriteOptions, WriteSource, decode_manifest, decode_snapshot,
    decode_table_head, encode_manifest, encode_snapshot, initial_head_extras,
};
use ferrolap_storage_row::{DEFAULT_PAGE_ROWS, FIELD_ID_META_KEY, RowFormat, RowServingCache};
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, LogicalType, bucket_id};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result as ObjResult,
};

/// 计数型对象存储：统计 `.row` 读取次数并记录被读取过的段路径集合。
#[derive(Debug)]
struct CountingStore {
    inner: Arc<InMemory>,
    row_gets: AtomicUsize,
    pk_gets: AtomicUsize,
    read_row_paths: Mutex<HashSet<String>>,
}

impl CountingStore {
    fn new() -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            row_gets: AtomicUsize::new(0),
            pk_gets: AtomicUsize::new(0),
            read_row_paths: Mutex::new(HashSet::new()),
        }
    }

    fn reset(&self) {
        self.row_gets.store(0, Ordering::SeqCst);
        self.pk_gets.store(0, Ordering::SeqCst);
        self.read_row_paths.lock().unwrap().clear();
    }

    fn row_gets(&self) -> usize {
        self.row_gets.load(Ordering::SeqCst)
    }

    fn read_row_segments(&self) -> HashSet<String> {
        self.read_row_paths.lock().unwrap().clone()
    }

    fn record(&self, location: &StorePath) {
        let path = location.as_ref();
        if path.ends_with(".row") {
            self.row_gets.fetch_add(1, Ordering::SeqCst);
            self.read_row_paths.lock().unwrap().insert(path.to_owned());
        } else if path.ends_with(".pkidx") {
            self.pk_gets.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> ObjResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> ObjResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> ObjResult<GetResult> {
        self.record(location);
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjResult<StorePath>>,
    ) -> BoxStream<'static, ObjResult<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, ObjResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> ObjResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        opts: CopyOptions,
    ) -> ObjResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        opts: RenameOptions,
    ) -> ObjResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

fn col_meta(id: u64, name: &str, logical_type: LogicalType) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable: false,
        comment: None,
    }
}

fn schema_with_ids(fields: Vec<(u64, &str, DataType)>) -> Arc<Schema> {
    Arc::new(Schema::new(
        fields
            .into_iter()
            .map(|(id, name, dt)| {
                Field::new(name, dt, false).with_metadata(
                    [(FIELD_ID_META_KEY.to_owned(), id.to_string())]
                        .into_iter()
                        .collect(),
                )
            })
            .collect::<Vec<_>>(),
    ))
}

struct Env {
    meta: Arc<MemMetaStore>,
    store: Arc<CountingStore>,
    table: TableMeta,
    txn: u64,
}

impl Env {
    async fn new(table: TableMeta) -> Self {
        let meta = Arc::new(MemMetaStore::new());
        let store = Arc::new(CountingStore::new());
        let format = RowFormat::new(Arc::clone(&meta) as Arc<dyn MetaStore>);
        let head = format
            .create(&table, Arc::clone(&store) as Arc<dyn ObjectStore>)
            .await
            .unwrap();
        let extras = initial_head_extras(table.id, &head).unwrap();
        let mut ops = Vec::new();
        for expect in extras.expects {
            ops.push(ferrolap_catalog::MetaOp::Expect {
                key: expect.key,
                expected: expect.expected,
            });
        }
        for write in extras.writes {
            ops.push(match write {
                ferrolap_catalog::MetaWrite::Put { key, value } => {
                    ferrolap_catalog::MetaOp::Put { key, value }
                }
                ferrolap_catalog::MetaWrite::Delete { key } => {
                    ferrolap_catalog::MetaOp::Delete { key }
                }
            });
        }
        assert!(matches!(
            meta.write_batch(ops).await.unwrap(),
            ferrolap_catalog::BatchOutcome::Applied { .. }
        ));
        Self {
            meta,
            store,
            table,
            txn: 1,
        }
    }

    fn next_txn(&mut self) -> TxnId {
        let t = TxnId(self.txn);
        self.txn += 1;
        t
    }

    fn fresh_format(&self) -> RowFormat {
        let cache = Arc::new(RowServingCache::new(Arc::new(SnapshotCache::new(64))));
        RowFormat::with_serving_cache(Arc::clone(&self.meta) as Arc<dyn MetaStore>, cache)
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

    async fn upsert(&mut self, batch: RecordBatch) {
        let format = self.fresh_format();
        let handle = format
            .open(&self.table, Arc::clone(&self.store) as Arc<dyn ObjectStore>)
            .unwrap();
        let txn = self.next_txn();
        let mut writer = handle
            .writer(
                txn,
                WriteOptions {
                    expected_schema_version: self.table.schema_version,
                    source: WriteSource::Upsert,
                    memory_quota: None,
                    deadline: None,
                },
            )
            .await
            .unwrap();
        writer.write(batch).await.unwrap();
        let pending = writer.finish().await.unwrap();
        format
            .commit(
                Arc::clone(&self.store) as Arc<dyn ObjectStore>,
                &self.table,
                pending,
                WriteSource::Upsert,
                CommitExtras::default(),
            )
            .await
            .unwrap();
    }

    async fn delete(&mut self, keys: RecordBatch) {
        let format = self.fresh_format();
        let handle = format
            .open(&self.table, Arc::clone(&self.store) as Arc<dyn ObjectStore>)
            .unwrap();
        let empty = RecordBatch::new_empty(Arc::new(Schema::new(
            self.table
                .columns
                .iter()
                .map(|c| {
                    Field::new(c.name.clone(), c.arrow_type(), c.nullable).with_metadata(
                        [(FIELD_ID_META_KEY.to_owned(), c.id.0.to_string())]
                            .into_iter()
                            .collect(),
                    )
                })
                .collect::<Vec<_>>(),
        )));
        let txn = self.next_txn();
        let pending = handle
            .row_store()
            .unwrap()
            .apply(txn, &empty, &keys)
            .await
            .unwrap();
        format
            .commit(
                Arc::clone(&self.store) as Arc<dyn ObjectStore>,
                &self.table,
                pending,
                WriteSource::Upsert,
                CommitExtras::default(),
            )
            .await
            .unwrap();
    }

    /// 模拟 S1-F2 之前写入的存量段：将当前 Snapshot 中所有 RowSegment 的 bucket_id 改写为 0。
    async fn rewrite_all_segments_as_legacy_bucket0(&self) {
        let head = self.head().await;
        let bytes = self
            .store
            .inner
            .get(&StorePath::from(head.snapshot_path.as_str()))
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
                .inner
                .get(&StorePath::from(reference.path.as_str()))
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
                .inner
                .put(
                    &StorePath::from(reference.path.as_str()),
                    encode_manifest(&manifest).unwrap().into(),
                )
                .await
                .unwrap();
            reference.buckets = vec![0];
        }
        self.store
            .inner
            .put(
                &StorePath::from(head.snapshot_path.as_str()),
                encode_snapshot(&snapshot).unwrap().into(),
            )
            .await
            .unwrap();
    }

    async fn scan_with(
        &self,
        predicates: Vec<ScanPredicate>,
        limit: Option<usize>,
    ) -> (
        ferrolap_storage_api::ScanPlan,
        Vec<RecordBatch>,
        usize,
        usize,
        HashSet<String>,
    ) {
        let format = self.fresh_format();
        let handle = format
            .open(&self.table, Arc::clone(&self.store) as Arc<dyn ObjectStore>)
            .unwrap();
        let head = self.head().await;
        let snap = handle.load_snapshot(&head).await.unwrap();
        let reader = handle.reader(snap).unwrap();
        let req = ScanRequest {
            projection: None,
            predicates,
            limit,
            buckets: None,
            target_partitions: 4,
        };
        let plan = reader.plan(&req).unwrap();
        self.store.reset();
        let batches: Vec<RecordBatch> = reader.scan(req).unwrap().try_collect().await.unwrap();
        // 预填页不算扫描读取：S1-F3 的语义是“扫描只请求命中页”，S1-F4 在页
        // 未命中时会把同段其他页顺带预填进页缓存，因此页缓存条目数会包含被
        // 裁剪或 LIMIT 早停跳过的同段页。这里改用按请求计数的
        // page_requests_for_test，保持“扫描实际请求的页数”这一原有含义，
        // 断言阈值不变。每次扫描使用全新的 serving 缓存，计数从 0 开始。
        let requested_pages = format.serving_cache().page_requests_for_test();
        let row_gets = self.store.row_gets();
        let read_segs = self.store.read_row_segments();
        (plan, batches, requested_pages, row_gets, read_segs)
    }
}

fn collect_i64_pairs(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let c0 = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let c1 = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            out.push((c0.value(i), c1.value(i)));
        }
    }
    out
}

fn collect_i64_triples(batches: &[RecordBatch]) -> Vec<(i64, i64, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let c0 = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let c1 = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let c2 = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            out.push((c0.value(i), c1.value(i), c2.value(i)));
        }
    }
    out
}

fn collect_str_i64_pairs(batches: &[RecordBatch]) -> Vec<(String, i64, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let c0 = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let c1 = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let c2 = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..b.num_rows() {
            out.push((c0.value(i).to_owned(), c1.value(i), c2.value(i)));
        }
    }
    out
}

#[tokio::test]
async fn single_pk_pruning_skips_unmatched_pages_with_tombstones_and_overwrites() {
    let mut table = TableMeta::primary_key_row(
        TableId(101),
        DbId(1),
        "pk_range_t",
        vec![ColumnId(1)],
        vec![
            col_meta(1, "pk", LogicalType::BigInt),
            col_meta(2, "val", LogicalType::BigInt),
        ],
    );
    table.bucket_scheme = BucketScheme::Random { buckets: 4 };

    let mut env = Env::new(table).await;
    let schema = schema_with_ids(vec![
        (1, "pk", DataType::Int64),
        (2, "val", DataType::Int64),
    ]);
    let pk_schema = schema_with_ids(vec![(1, "pk", DataType::Int64)]);

    // 写入 42,000 行（每页 DEFAULT_PAGE_ROWS = 8192 行，共跨 6 页），分成两个段。
    assert_eq!(DEFAULT_PAGE_ROWS, 8192);
    let total = 42_000i64;
    let mid = 22_000i64;
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from((0..mid).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(
                (0..mid).map(|v| v * 10).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    env.upsert(b1).await;

    let b2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from((mid..total).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(
                (mid..total).map(|v| v * 10).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    env.upsert(b2).await;

    // 覆盖更新部分键，并墓碑删除部分键。
    let overwrite = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![5000, 15000, 21000])),
            Arc::new(Int64Array::from(vec![-5000, -15000, -21000])),
        ],
    )
    .unwrap();
    env.upsert(overwrite).await;

    let del = RecordBatch::try_new(
        pk_schema,
        vec![Arc::new(Int64Array::from(vec![5001, 15001, 21001]))],
    )
    .unwrap();
    env.delete(del).await;

    // 全表扫描基准。
    let (_, full_batches, full_pages, _, _) = env.scan_with(vec![], None).await;
    let full_rows = collect_i64_pairs(&full_batches);
    assert_eq!(full_rows.len(), (total - 3) as usize);
    assert!(full_pages >= 6, "期望至少 6 页，实际 {full_pages}");

    // 1) WHERE pk = 15000（覆盖更新后的最新值，仅加载 1 页）
    let (plan, batches, pages, gets, _) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::Eq,
                value: StatValue::Int64(15000),
            }],
            None,
        )
        .await;
    assert_eq!(plan.pushdown, vec![PushdownKind::Inexact]);
    assert_eq!(pages, 1);
    assert_eq!(gets, 1);
    assert_eq!(collect_i64_pairs(&batches), vec![(15000, -15000)]);

    // 2) WHERE pk = 15001（已墓碑删除，0 页加载，0 行返回）
    let (_, batches, pages, gets, _) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::Eq,
                value: StatValue::Int64(15001),
            }],
            None,
        )
        .await;
    assert_eq!(pages, 0);
    assert_eq!(gets, 0);
    assert!(collect_i64_pairs(&batches).is_empty());

    // 3) WHERE pk >= 4998 AND pk <= 5005（含覆盖 5000 与墓碑 5001）
    let (plan, batches, pages, _, _) = env
        .scan_with(
            vec![
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::GtEq,
                    value: StatValue::Int64(4998),
                },
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::LtEq,
                    value: StatValue::Int64(5005),
                },
            ],
            None,
        )
        .await;
    assert_eq!(
        plan.pushdown,
        vec![PushdownKind::Inexact, PushdownKind::Inexact]
    );
    assert!(pages < full_pages, "pages={pages}, full={full_pages}");
    let expected: Vec<_> = full_rows
        .iter()
        .copied()
        .filter(|(k, _)| (4998..=5005).contains(k))
        .collect();
    assert_eq!(collect_i64_pairs(&batches), expected);

    // 4) WHERE pk IN (10, 15000, 15001, 21999)
    let (plan, batches, pages, _, _) = env
        .scan_with(
            vec![ScanPredicate::InList {
                col: ColumnId(1),
                values: vec![
                    StatValue::Int64(10),
                    StatValue::Int64(15000),
                    StatValue::Int64(15001),
                    StatValue::Int64(21999),
                ],
                negated: false,
            }],
            None,
        )
        .await;
    assert_eq!(plan.pushdown, vec![PushdownKind::Inexact]);
    assert!(pages <= 3 && pages < full_pages, "pages={pages}");
    let expected_in: Vec<_> = full_rows
        .iter()
        .copied()
        .filter(|(k, _)| [10, 15000, 15001, 21999].contains(k))
        .collect();
    assert_eq!(collect_i64_pairs(&batches), expected_in);

    // 5) 矛盾谓词 pk >= 100 AND pk <= 50：不加载任何页
    let (_, batches, pages, gets, _) = env
        .scan_with(
            vec![
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::GtEq,
                    value: StatValue::Int64(100),
                },
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::LtEq,
                    value: StatValue::Int64(50),
                },
            ],
            None,
        )
        .await;
    assert_eq!(pages, 0);
    assert_eq!(gets, 0);
    assert!(collect_i64_pairs(&batches).is_empty());

    // 6) NULL 比较保守回退，plan 报 Unsupported，不漏行
    let (plan, batches, pages, _, _) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(1),
                op: CmpOp::Eq,
                value: StatValue::Null,
            }],
            None,
        )
        .await;
    assert_eq!(plan.pushdown, vec![PushdownKind::Unsupported]);
    assert_eq!(pages, full_pages);
    assert_eq!(collect_i64_pairs(&batches).len(), full_rows.len());
}

#[tokio::test]
async fn composite_pk_prefix_pruning_and_non_prefix_fallback() {
    let mut table = TableMeta::primary_key_row(
        TableId(102),
        DbId(1),
        "comp_pk_t",
        vec![ColumnId(1), ColumnId(2)],
        vec![
            col_meta(1, "k1", LogicalType::BigInt),
            col_meta(2, "k2", LogicalType::BigInt),
            col_meta(3, "val", LogicalType::BigInt),
        ],
    );
    table.bucket_scheme = BucketScheme::Random { buckets: 4 };

    let mut env = Env::new(table).await;
    let schema = schema_with_ids(vec![
        (1, "k1", DataType::Int64),
        (2, "k2", DataType::Int64),
        (3, "val", DataType::Int64),
    ]);

    // k1 in 0..10, k2 in 0..2500 -> 25,000 行（每页 8192 行，跨 4 页）。
    let mut k1s = Vec::with_capacity(25_000);
    let mut k2s = Vec::with_capacity(25_000);
    let mut vals = Vec::with_capacity(25_000);
    for k1 in 0..10i64 {
        for k2 in 0..2500i64 {
            k1s.push(k1);
            k2s.push(k2);
            vals.push(k1 * 100_000 + k2);
        }
    }
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(k1s)),
            Arc::new(Int64Array::from(k2s)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .unwrap();
    env.upsert(batch).await;

    let (_, full_batches, full_pages, _, _) = env.scan_with(vec![], None).await;
    let full_rows = collect_i64_triples(&full_batches);
    assert_eq!(full_rows.len(), 25_000);
    assert!(full_pages >= 4, "full_pages={full_pages}");

    // 1) 前缀等值 + 第二列范围：WHERE k1 = 1 AND k2 >= 10
    let (plan, batches, pages, _, _) = env
        .scan_with(
            vec![
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::Eq,
                    value: StatValue::Int64(1),
                },
                ScanPredicate::Compare {
                    col: ColumnId(2),
                    op: CmpOp::GtEq,
                    value: StatValue::Int64(10),
                },
            ],
            None,
        )
        .await;
    // 复合主键按设计保守返回 Unsupported，由扫描层完成页跳过、上层 FilterExec 兜底。
    assert_eq!(
        plan.pushdown,
        vec![PushdownKind::Unsupported, PushdownKind::Unsupported]
    );
    assert!(pages <= 2 && pages < full_pages, "pages={pages}");
    let expected: Vec<_> = full_rows
        .iter()
        .copied()
        .filter(|(k1, k2, _)| *k1 == 1 && *k2 >= 10)
        .collect();
    assert_eq!(collect_i64_triples(&batches), expected);

    // 2) 仅非前缀列：WHERE k2 = 10 -> 保守回退全量扫描，结果完整
    let (_, batches, pages, _, _) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(10),
            }],
            None,
        )
        .await;
    assert_eq!(pages, full_pages);
    let rows = collect_i64_triples(&batches);
    assert_eq!(rows.len(), full_rows.len());
    let filtered: Vec<_> = rows.into_iter().filter(|(_, k2, _)| *k2 == 10).collect();
    assert_eq!(filtered.len(), 10);

    // 3) 仅第一列前缀 IN：WHERE k1 IN (0, 9)
    let (_, batches, pages, _, _) = env
        .scan_with(
            vec![ScanPredicate::InList {
                col: ColumnId(1),
                values: vec![StatValue::Int64(0), StatValue::Int64(9)],
                negated: false,
            }],
            None,
        )
        .await;
    assert!(pages < full_pages, "pages={pages}, full={full_pages}");
    let expected_in: Vec<_> = full_rows
        .iter()
        .copied()
        .filter(|(k1, _, _)| *k1 == 0 || *k1 == 9)
        .collect();
    assert_eq!(collect_i64_triples(&batches), expected_in);
}

#[tokio::test]
async fn composite_pk_utf8_prefix_handles_variable_length_strings() {
    let mut table = TableMeta::primary_key_row(
        TableId(103),
        DbId(1),
        "comp_str_pk_t",
        vec![ColumnId(1), ColumnId(2)],
        vec![
            col_meta(1, "k1", LogicalType::String),
            col_meta(2, "k2", LogicalType::BigInt),
            col_meta(3, "val", LogicalType::BigInt),
        ],
    );
    table.bucket_scheme = BucketScheme::Random { buckets: 2 };

    let mut env = Env::new(table).await;
    let schema = schema_with_ids(vec![
        (1, "k1", DataType::Utf8),
        (2, "k2", DataType::Int64),
        (3, "val", DataType::Int64),
    ]);

    // 包含前缀字符串 "a" 与 "ab"、"b"，验证变长编码的严格前缀边界不串行。
    let keys = ["a", "ab", "abc", "b", "ba"];
    let mut k1s = Vec::new();
    let mut k2s = Vec::new();
    let mut vals = Vec::new();
    for (idx, &k1) in keys.iter().enumerate() {
        for k2 in 0..2000i64 {
            k1s.push(k1);
            k2s.push(k2);
            vals.push((idx as i64) * 10_000 + k2);
        }
    }
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(k1s)),
            Arc::new(Int64Array::from(k2s)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .unwrap();
    env.upsert(batch).await;

    let (_, batches, pages, _, _) = env
        .scan_with(
            vec![
                ScanPredicate::Compare {
                    col: ColumnId(1),
                    op: CmpOp::Eq,
                    value: StatValue::Utf8("a".into()),
                },
                ScanPredicate::Compare {
                    col: ColumnId(2),
                    op: CmpOp::GtEq,
                    value: StatValue::Int64(1990),
                },
            ],
            None,
        )
        .await;
    assert_eq!(pages, 1);
    let got = collect_str_i64_pairs(&batches);
    assert_eq!(got.len(), 10);
    assert!(got.iter().all(|(k1, k2, _)| k1 == "a" && *k2 >= 1990));
}

/// 查找在 `BUCKET_SCHEME_V1` 下分别哈希到 `0..buckets` 的 `i64` 常量值。
fn sample_values_per_bucket(buckets: u32) -> Vec<i64> {
    let mut found: BTreeMap<u32, i64> = BTreeMap::new();
    for v in 1i64..10_000 {
        let b = bucket_id(BUCKET_SCHEME_V1, &[BucketValue::Int64(v)], buckets).unwrap();
        found.entry(b).or_insert(v);
        if found.len() == buckets as usize {
            break;
        }
    }
    assert_eq!(found.len(), buckets as usize);
    (0..buckets).map(|b| found[&b]).collect()
}

#[tokio::test]
async fn hash_bucket_pruning_skips_non_target_segments_and_matches_plan() {
    const BUCKETS: u32 = 4;
    // 主键是 pk (col 1)，Hash 分桶列是非主键 tenant (col 2)，隔离验证分桶裁剪本身。
    let mut table = TableMeta::primary_key_row(
        TableId(104),
        DbId(1),
        "hash_bucket_t",
        vec![ColumnId(1)],
        vec![
            col_meta(1, "pk", LogicalType::BigInt),
            col_meta(2, "tenant", LogicalType::BigInt),
            col_meta(3, "val", LogicalType::BigInt),
        ],
    );
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: BUCKETS,
    };

    let mut env = Env::new(table).await;
    let schema = schema_with_ids(vec![
        (1, "pk", DataType::Int64),
        (2, "tenant", DataType::Int64),
        (3, "val", DataType::Int64),
    ]);
    let pk_schema = schema_with_ids(vec![(1, "pk", DataType::Int64)]);
    let rep = sample_values_per_bucket(BUCKETS);

    // 写入覆盖 4 个 bucket 的行，使每个 bucket 至少有一个独立 RowSegment。
    let mut pks = Vec::new();
    let mut tenants = Vec::new();
    let mut vals = Vec::new();
    for b in 0..BUCKETS {
        for j in 0..50i64 {
            pks.push(i64::from(b) * 1000 + j);
            tenants.push(rep[b as usize]);
            vals.push(i64::from(b) * 100 + j);
        }
    }
    env.upsert(
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(pks)),
                Arc::new(Int64Array::from(tenants)),
                Arc::new(Int64Array::from(vals)),
            ],
        )
        .unwrap(),
    )
    .await;

    // 覆盖更新：把原本在 bucket 1 的 pk=1000 改写为 bucket 2 的 tenant；并删除 bucket 2 的 pk=2001。
    env.upsert(
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1000])),
                Arc::new(Int64Array::from(vec![rep[2]])),
                Arc::new(Int64Array::from(vec![9999])),
            ],
        )
        .unwrap(),
    )
    .await;
    env.delete(
        RecordBatch::try_new(pk_schema, vec![Arc::new(Int64Array::from(vec![2001]))]).unwrap(),
    )
    .await;

    // 全表基准。
    let (full_plan, full_batches, _, _, full_segs) = env.scan_with(vec![], None).await;
    let full_rows = collect_i64_triples(&full_batches);
    let total_files = full_plan.pruning.files_before as usize;
    assert_eq!(total_files, full_segs.len());
    assert!(
        total_files >= 5,
        "期望每个 bucket 至少一个段 + 更新段，实际 {total_files}"
    );

    // 查询 tenant = rep[2]（目标 bucket = 2）：应保留 bucket 0 与 bucket 2，跳过 bucket 1 与 bucket 3。
    let (plan, batches, _, _, read_segs) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(rep[2]),
            }],
            None,
        )
        .await;

    // 1) plan 的 files_after 与 file_groups 一致，且只保留 bucket 0 和 bucket 2。
    let planned_files: Vec<_> = plan.file_groups.iter().flatten().collect();
    assert_eq!(planned_files.len(), plan.pruning.files_after as usize);
    assert!(
        planned_files
            .iter()
            .all(|f| f.bucket_id == 0 || f.bucket_id == 2),
        "file_groups 含非目标非零桶: {planned_files:?}"
    );
    assert!(plan.pruning.files_after < plan.pruning.files_before);
    assert!(plan.pruning.bytes_after < plan.pruning.bytes_before);

    // 2) 实际跳过的段数与 plan.pruning.files_before - files_after 严格一致！
    let actual_skipped = total_files - read_segs.len();
    let planned_skipped = (plan.pruning.files_before - plan.pruning.files_after) as usize;
    assert_eq!(
        actual_skipped, planned_skipped,
        "实际跳过段数 {actual_skipped} != plan 跳过段数 {planned_skipped}"
    );
    let planned_paths: HashSet<String> = planned_files
        .iter()
        .map(|f| f.path.as_ref().to_owned())
        .collect();
    assert_eq!(read_segs, planned_paths);

    // 3) 结果经上层等值过滤后与全表扫描逐行一致（含覆盖迁桶的 pk=1000，不含墓碑 pk=2001）。
    let got_filtered: Vec<_> = collect_i64_triples(&batches)
        .into_iter()
        .filter(|(_, t, _)| *t == rep[2])
        .collect();
    let expected: Vec<_> = full_rows
        .iter()
        .copied()
        .filter(|(_, t, _)| *t == rep[2])
        .collect();
    assert_eq!(got_filtered, expected);
    assert!(
        got_filtered
            .iter()
            .any(|&(pk, _, val)| pk == 1000 && val == 9999)
    );
    assert!(!got_filtered.iter().any(|&(pk, _, _)| pk == 2001));
}

#[tokio::test]
async fn hash_bucket_pruning_preserves_legacy_bucket0_coexisting_with_new_bucket0() {
    const BUCKETS: u32 = 4;
    let mut table = TableMeta::primary_key_row(
        TableId(105),
        DbId(1),
        "legacy_coexist_t",
        vec![ColumnId(1)],
        vec![
            col_meta(1, "pk", LogicalType::BigInt),
            col_meta(2, "tenant", LogicalType::BigInt),
            col_meta(3, "val", LogicalType::BigInt),
        ],
    );
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: BUCKETS,
    };

    let mut env = Env::new(table).await;
    let schema = schema_with_ids(vec![
        (1, "pk", DataType::Int64),
        (2, "tenant", DataType::Int64),
        (3, "val", DataType::Int64),
    ]);
    let rep = sample_values_per_bucket(BUCKETS);

    // 批次 1：覆盖 4 个 bucket 的行，随后改写为存量 bucket_id = 0 段。
    let legacy_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 11, 12, 13])),
            Arc::new(Int64Array::from(vec![rep[0], rep[1], rep[2], rep[3]])),
            Arc::new(Int64Array::from(vec![100, 101, 102, 103])),
        ],
    )
    .unwrap();
    env.upsert(legacy_batch).await;
    env.rewrite_all_segments_as_legacy_bucket0().await;

    // 批次 2：S1-F2 按 BUCKET_SCHEME_V1 写入的新段（包含新的第 0 桶段与 1/2/3 号桶段）。
    let new_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![20, 21, 22, 23])),
            Arc::new(Int64Array::from(vec![rep[0], rep[1], rep[2], rep[3]])),
            Arc::new(Int64Array::from(vec![200, 201, 202, 203])),
        ],
    )
    .unwrap();
    env.upsert(new_batch).await;

    // 全表共有 4 个存量 bucket 0 段 + 4 个新段（bucket 0, 1, 2, 3）= 8 个段。
    let (full_plan, full_batches, _, _, full_segs) = env.scan_with(vec![], None).await;
    assert_eq!(full_plan.pruning.files_before, 8);
    assert_eq!(full_segs.len(), 8);
    let full_rows = collect_i64_triples(&full_batches);
    assert_eq!(full_rows.len(), 8);

    // 场景 A：查 tenant = rep[2]（目标 bucket = 2）。
    // 应保留 4 个存量 bucket 0 段 + 1 个新 bucket 0 段 + 1 个新 bucket 2 段 = 6 段，
    // 跳过新 bucket 1 与新 bucket 3 共 2 段。
    let (plan_b2, batches_b2, _, _, read_segs_b2) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(rep[2]),
            }],
            None,
        )
        .await;
    assert_eq!(plan_b2.pruning.files_before, 8);
    assert_eq!(plan_b2.pruning.files_after, 6);
    assert_eq!(read_segs_b2.len(), 6);
    assert_eq!(
        8 - read_segs_b2.len(),
        (plan_b2.pruning.files_before - plan_b2.pruning.files_after) as usize
    );
    let got_b2: BTreeSet<_> = collect_i64_triples(&batches_b2)
        .into_iter()
        .filter(|(_, t, _)| *t == rep[2])
        .collect();
    // 同时包含存量 0 号桶中的 (12, rep[2], 102) 与新 2 号桶中的 (22, rep[2], 202)！
    assert_eq!(
        got_b2,
        BTreeSet::from([(12, rep[2], 102), (22, rep[2], 202)])
    );

    // 场景 B：查 tenant = rep[0]（目标 bucket = 0）。
    // 应保留 4 个存量 bucket 0 段 + 1 个新 bucket 0 段 = 5 段，跳过新 bucket 1/2/3 共 3 段。
    let (plan_b0, batches_b0, _, _, read_segs_b0) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(rep[0]),
            }],
            None,
        )
        .await;
    assert_eq!(plan_b0.pruning.files_before, 8);
    assert_eq!(plan_b0.pruning.files_after, 5);
    assert_eq!(read_segs_b0.len(), 5);
    let got_b0: BTreeSet<_> = collect_i64_triples(&batches_b0)
        .into_iter()
        .filter(|(_, t, _)| *t == rep[0])
        .collect();
    // 同时包含存量 0 号桶中的 (10, rep[0], 100) 与新 0 号桶中的 (20, rep[0], 200)！
    assert_eq!(
        got_b0,
        BTreeSet::from([(10, rep[0], 100), (20, rep[0], 200)])
    );
}

#[tokio::test]
async fn limit_early_stop_without_predicates_and_no_truncation_with_predicates() {
    let mut table = TableMeta::primary_key_row(
        TableId(106),
        DbId(1),
        "limit_t",
        vec![ColumnId(1)],
        vec![
            col_meta(1, "pk", LogicalType::BigInt),
            col_meta(2, "val", LogicalType::BigInt),
        ],
    );
    table.bucket_scheme = BucketScheme::Random { buckets: 2 };

    let mut env = Env::new(table).await;
    let schema = schema_with_ids(vec![
        (1, "pk", DataType::Int64),
        (2, "val", DataType::Int64),
    ]);
    let pk_schema = schema_with_ids(vec![(1, "pk", DataType::Int64)]);

    // 写入 20,000 行（每页 8192 行，共 3 页），仅末尾 3 行的 val = 99。
    let total = 20_000i64;
    let vals: Vec<i64> = (0..total)
        .map(|k| if k >= total - 3 { 99 } else { 0 })
        .collect();
    env.upsert(
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from((0..total).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(vals)),
            ],
        )
        .unwrap(),
    )
    .await;
    // 删除前两条主键 0, 1，验证早停按 live 行计数，不返回已删行。
    env.delete(
        RecordBatch::try_new(pk_schema, vec![Arc::new(Int64Array::from(vec![0, 1]))]).unwrap(),
    )
    .await;

    // 1) 无谓词 LIMIT 3：只加载覆盖前 3 条 live 行的第 0 页（1 页），返回 pk = 2, 3, 4。
    let (_, batches, pages, gets, _) = env.scan_with(vec![], Some(3)).await;
    assert_eq!(pages, 1);
    assert_eq!(gets, 1);
    assert_eq!(collect_i64_pairs(&batches), vec![(2, 0), (3, 0), (4, 0)]);

    // 2) 无谓词 LIMIT 0：加载 0 页，返回 0 行。
    let (_, batches, pages, gets, _) = env.scan_with(vec![], Some(0)).await;
    assert_eq!(pages, 0);
    assert_eq!(gets, 0);
    assert!(collect_i64_pairs(&batches).is_empty());

    // 3) 带非主键谓词 val = 99 且传入 limit = Some(3)：扫描层不提前截断，
    // 返回全部 live 行，保证上层 FilterExec 能筛选出位于末尾页的 3 条 val = 99 记录。
    let (_, batches, pages, _, _) = env
        .scan_with(
            vec![ScanPredicate::Compare {
                col: ColumnId(2),
                op: CmpOp::Eq,
                value: StatValue::Int64(99),
            }],
            Some(3),
        )
        .await;
    assert_eq!(pages, 3);
    let rows = collect_i64_pairs(&batches);
    assert_eq!(rows.len(), (total - 2) as usize);
    let matched: Vec<_> = rows.into_iter().filter(|(_, v)| *v == 99).collect();
    assert_eq!(matched, vec![(19997, 99), (19998, 99), (19999, 99)]);
}
