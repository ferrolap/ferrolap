//! M4 Q6 scan planning: multi-level pruning (storage design §8.3) under the
//! PR #65 ruling C1–C5, pruning counts, and the snapshot cache (§7).
//!
//! Every pruned scan is checked against a full scan with the same exact
//! row filter applied on top (pruning may only drop files that hold no
//! matching row).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Float64Array, Int8Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::{
    BatchOutcome, BucketScheme, ColumnMeta, CommitExtras, MemMetaStore, MetaOp, MetaStore,
    MetaWrite, ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{ColumnId, DbId, TableId, TxnId};
use ferrolap_storage_api::{
    CmpOp, CommitOutcome, Committer, PendingCommit, Precision, PruningMetrics, PushdownKind,
    ScanPlan, ScanPredicate, ScanRequest, SnapshotCache, StatValue, TableFormat, TableHandle,
    TableHead, WriteOptions, WriteSource, decode_table_head, initial_head_extras,
};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteOptions};
use ferrolap_types::{BUCKET_SCHEME_V1, BucketValue, LogicalType, bucket_id};
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;

fn col(id: u64, name: &str, logical_type: LogicalType) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable: true,
        comment: None,
    }
}

const K: u64 = 1;
const S: u64 = 2;
const D: u64 = 3;
const DT: u64 = 4;
const F: u64 = 5;
const BUCKETS: u32 = 4;

/// `k BIGINT, s STRING, d DECIMAL(10,2), dt DATE, f DOUBLE`, HASH(k) 4.
fn hash_table(id: u64) -> TableMeta {
    let mut table = TableMeta::duplicate_column(
        TableId(id),
        DbId(3),
        "p",
        vec![
            col(K, "k", LogicalType::BigInt),
            col(S, "s", LogicalType::String),
            col(
                D,
                "d",
                LogicalType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            col(DT, "dt", LogicalType::Date),
            col(F, "f", LogicalType::Float64),
        ],
    );
    table.clustering_key = vec![ColumnId(K)];
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(K)],
        buckets: BUCKETS,
    };
    table
}

fn schema_of(table: &TableMeta) -> SchemaRef {
    Arc::new(Schema::new(
        table
            .columns
            .iter()
            .map(|c| Field::new(c.name.clone(), c.arrow_type(), c.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// One decoded row of [`hash_table`].
#[derive(Clone, Debug, PartialEq, PartialOrd)]
struct Row {
    k: i64,
    s: Option<String>,
    d: i128,
    dt: i32,
    f: f64,
}

/// `s` per commit: 0 → short "a…", 1 → 65-byte "y…" (inexact bounds, C4),
/// 2 → short "m…", 3 → NULL.
fn string_for(commit: i64, k: i64) -> Option<String> {
    match commit {
        0 => Some(format!("a{k:05}")),
        1 => Some(format!("{}{k:05}", "y".repeat(60))),
        2 => Some(format!("m{k:05}")),
        _ => None,
    }
}

fn rows_for(commit: i64) -> Vec<Row> {
    (commit * 100..commit * 100 + 24)
        .map(|k| Row {
            k,
            s: string_for(commit, k),
            d: i128::from(k) * 101,
            dt: 19_000 + k as i32,
            f: k as f64 / 2.0,
        })
        .collect()
}

fn batch_of(table: &TableMeta, rows: &[Row]) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.k).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.s.clone()).collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.d).collect::<Vec<_>>())
                .with_precision_and_scale(10, 2)
                .unwrap(),
        ),
        Arc::new(Date32Array::from(
            rows.iter().map(|r| r.dt).collect::<Vec<_>>(),
        )),
        Arc::new(Float64Array::from(
            rows.iter().map(|r| r.f).collect::<Vec<_>>(),
        )),
    ];
    RecordBatch::try_new(schema_of(table), columns).unwrap()
}

fn decode(batches: &[RecordBatch]) -> Vec<Row> {
    let mut rows = Vec::new();
    for batch in batches {
        let k = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let s = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let d = batch
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        let dt = batch
            .column(3)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        let f = batch
            .column(4)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            use arrow::array::Array;
            rows.push(Row {
                k: k.value(i),
                s: (!s.is_null(i)).then(|| s.value(i).to_owned()),
                d: d.value(i),
                dt: dt.value(i),
                f: f.value(i),
            });
        }
    }
    rows.sort_by(|a, b| a.partial_cmp(b).unwrap());
    rows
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
    async fn new(table: TableMeta, store: Arc<dyn ObjectStore>) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(ColumnarWriteOptions::default());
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

    async fn append(&self, txn: u64, batch: RecordBatch) {
        let handle = self.handle();
        let opts = WriteOptions {
            expected_schema_version: 0,
            source: WriteSource::Insert,
            memory_quota: None,
            deadline: None,
        };
        let mut writer = handle.writer(TxnId(txn), opts).await.unwrap();
        writer.write(batch).await.unwrap();
        let pending: PendingCommit = writer.finish().await.unwrap();
        let outcome = self
            .format
            .committer(Arc::clone(&self.store))
            .unwrap()
            .commit(self.table.id, pending, CommitExtras::default())
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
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

    /// Plan and scan with `predicates`; returns the plan and decoded rows.
    async fn scan(&self, predicates: Vec<ScanPredicate>) -> (ScanPlan, Vec<RecordBatch>) {
        let handle = self.handle();
        let snapshot = handle.load_snapshot(&self.head().await).await.unwrap();
        let reader = handle.reader(snapshot).unwrap();
        let req = ScanRequest {
            projection: None,
            predicates,
            limit: None,
            buckets: None,
            target_partitions: 4,
        };
        let plan = reader.plan(&req).unwrap();
        let batches = reader.scan(req).unwrap().try_collect().await.unwrap();
        (plan, batches)
    }
}

async fn four_commit_harness(id: u64) -> Harness {
    let table = hash_table(id);
    let harness = Harness::new(table.clone(), Arc::new(InMemory::new())).await;
    for commit in 0..4 {
        harness
            .append(commit as u64 + 1, batch_of(&table, &rows_for(commit)))
            .await;
    }
    harness
}

fn cmp(col: u64, op: CmpOp, value: StatValue) -> ScanPredicate {
    ScanPredicate::Compare {
        col: ColumnId(col),
        op,
        value,
    }
}

fn utf8(text: &str) -> StatValue {
    StatValue::Utf8(text.to_owned())
}

fn long(k: i64) -> String {
    format!("{}{k:05}", "y".repeat(60))
}

fn key_bucket(k: i64) -> u32 {
    bucket_id(BUCKET_SCHEME_V1, &[BucketValue::Int64(k)], BUCKETS).unwrap()
}

fn planned_buckets(plan: &ScanPlan) -> BTreeSet<u32> {
    plan.file_groups
        .iter()
        .flatten()
        .map(|file| file.bucket_id)
        .collect()
}

type Oracle = fn(&Row) -> bool;

/// Pruned scan ∩ oracle == full scan ∩ oracle, and the pruned scan only
/// returns rows of the full scan.
async fn assert_equivalent(
    harness: &Harness,
    predicate: ScanPredicate,
    oracle: Oracle,
) -> ScanPlan {
    let (_, full) = harness.scan(Vec::new()).await;
    let full = decode(&full);
    let (plan, pruned) = harness.scan(vec![predicate.clone()]).await;
    let pruned = decode(&pruned);
    assert!(pruned.iter().all(|row| full.contains(row)));
    let expected: Vec<&Row> = full.iter().filter(|row| oracle(row)).collect();
    let actual: Vec<&Row> = pruned.iter().filter(|row| oracle(row)).collect();
    assert_eq!(actual, expected, "{predicate:?}");
    let PruningMetrics {
        files_before,
        files_after,
        bytes_before,
        bytes_after,
        manifests_before,
        manifests_after,
    } = plan.pruning;
    assert!(files_after <= files_before && bytes_after <= bytes_before);
    assert!(manifests_after <= manifests_before);
    assert_eq!(
        plan.file_groups.iter().map(Vec::len).sum::<usize>(),
        files_after as usize
    );
    plan
}

#[tokio::test]
async fn pruned_scans_match_full_scans_for_every_rule() {
    let harness = four_commit_harness(1).await;
    let (full_plan, _) = harness.scan(Vec::new()).await;
    assert_eq!(full_plan.pruning.manifests_before, 4);
    assert_eq!(
        full_plan.pruning.files_before,
        full_plan.pruning.files_after
    );
    let all_files = full_plan.pruning.files_before;

    // C1 positive: k = 17 only reads files of bucket(Int64 17).
    let plan = assert_equivalent(&harness, cmp(K, CmpOp::Eq, StatValue::Int64(17)), |r| {
        r.k == 17
    })
    .await;
    assert_eq!(planned_buckets(&plan), BTreeSet::from([key_bucket(17)]));
    assert_eq!(
        plan.pruning.manifests_after, 1,
        "Manifest level: only commit 0"
    );
    assert_eq!(plan.pushdown, vec![PushdownKind::Inexact]);
    // C1 positive: an integral decimal text converts to BIGINT losslessly.
    let plan = assert_equivalent(
        &harness,
        cmp(K, CmpOp::Eq, StatValue::Decimal("117.00".into())),
        |r| r.k == 117,
    )
    .await;
    assert_eq!(planned_buckets(&plan), BTreeSet::from([key_bucket(117)]));
    // C1 positive: IN unions the buckets.
    let plan = assert_equivalent(
        &harness,
        ScanPredicate::InList {
            col: ColumnId(K),
            values: vec![StatValue::Int64(3), StatValue::Int64(305)],
            negated: false,
        },
        |r| r.k == 3 || r.k == 305,
    )
    .await;
    assert_eq!(
        planned_buckets(&plan),
        BTreeSet::from([key_bucket(3), key_bucket(305)])
    );
    // C1 negative: 17.5 is not a BIGINT, so no bucket is selected; the
    // statistics level still keeps every bucket of commit 0.
    let plan = assert_equivalent(
        &harness,
        cmp(K, CmpOp::Eq, StatValue::Decimal("17.5".into())),
        |_| false,
    )
    .await;
    assert!(planned_buckets(&plan).len() > 1, "{plan:?}");
    // C1 negative: an equality under NOT is not a bucket restriction.
    let plan = assert_equivalent(
        &harness,
        ScanPredicate::Not(Box::new(cmp(K, CmpOp::Eq, StatValue::Int64(17)))),
        |r| r.k != 17,
    )
    .await;
    assert_eq!(plan.pruning.files_after, all_files);

    // Statistics, BIGINT range: positive and negative.
    let plan = assert_equivalent(&harness, cmp(K, CmpOp::GtEq, StatValue::Int64(300)), |r| {
        r.k >= 300
    })
    .await;
    assert_eq!(plan.pruning.manifests_after, 1);
    let plan = assert_equivalent(&harness, cmp(K, CmpOp::GtEq, StatValue::Int64(0)), |r| {
        r.k >= 0
    })
    .await;
    assert_eq!(plan.pruning.files_after, all_files);

    // C3: DATE bounds are Int64 days.
    let plan = assert_equivalent(
        &harness,
        ScanPredicate::Between {
            col: ColumnId(DT),
            low: StatValue::Int64(19_100),
            high: StatValue::Int64(19_123),
        },
        |r| (19_100..=19_123).contains(&r.dt),
    )
    .await;
    assert_eq!(plan.pruning.manifests_after, 1);
    let plan = assert_equivalent(
        &harness,
        cmp(DT, CmpOp::Lt, StatValue::Int64(30_000)),
        |r| r.dt < 30_000,
    )
    .await;
    assert_eq!(plan.pruning.files_after, all_files);

    // DECIMAL bounds compare at the declared scale.
    let plan = assert_equivalent(
        &harness,
        cmp(D, CmpOp::Gt, StatValue::Decimal("250.00".into())),
        |r| r.d > 25_000,
    )
    .await;
    assert_eq!(
        plan.pruning.manifests_after, 1,
        "only commit 3 (d >= 303.00)"
    );

    // 浮点范围按数值序裁剪，下推为 Inexact；异型常量仍不可比、不裁。
    let plan = assert_equivalent(
        &harness,
        cmp(F, CmpOp::Gt, StatValue::F64(1_000.0f64.to_bits())),
        |r| r.f > 1_000.0,
    )
    .await;
    assert_eq!(plan.pruning.files_after, 0);
    assert_eq!(plan.pushdown, vec![PushdownKind::Inexact]);
    let plan = assert_equivalent(&harness, cmp(F, CmpOp::Gt, StatValue::Int64(1_000)), |_| {
        true
    })
    .await;
    assert_eq!(plan.pruning.files_after, all_files);
    assert_eq!(plan.pushdown, vec![PushdownKind::Inexact]);
    // ... but FLOAT NULL counts do (no NULL f anywhere).
    let plan = assert_equivalent(
        &harness,
        ScanPredicate::IsNull {
            col: ColumnId(F),
            negated: false,
        },
        |_| false,
    )
    .await;
    assert_eq!(plan.pruning.files_after, 0);

    // C4 positive: a short string predicate prunes the 65-byte commit.
    let plan = assert_equivalent(&harness, cmp(S, CmpOp::Eq, utf8("a00005")), |r| {
        r.s.as_deref() == Some("a00005")
    })
    .await;
    assert_eq!(plan.pruning.manifests_after, 1);
    // C4 positive: inexact 61+ byte bounds still prune other commits.
    let plan = assert_equivalent(&harness, cmp(S, CmpOp::Eq, utf8(&long(105))), |r| {
        r.s.as_deref() == Some(long(105).as_str())
    })
    .await;
    assert_eq!(plan.pruning.manifests_after, 1);
    // C4 negative: inexact bounds never prove a match, so NOT(s = x) and
    // s != x on the long-string commit stay equal to the full scan (the
    // storage-api unit test covers the singleton-bound case).
    let prefix = "y".repeat(60);
    assert_equivalent(
        &harness,
        ScanPredicate::Not(Box::new(cmp(S, CmpOp::Eq, utf8(&prefix)))),
        |r| r.s.as_ref().is_some_and(|s| *s != "y".repeat(60)),
    )
    .await;
    assert_equivalent(&harness, cmp(S, CmpOp::NotEq, utf8(&long(100))), |r| {
        r.s.as_ref().is_some_and(|s| *s != long(100))
    })
    .await;
    assert_equivalent(&harness, cmp(S, CmpOp::Gt, utf8(&prefix)), |r| {
        r.s.as_ref()
            .is_some_and(|s| s.as_str() > "y".repeat(60).as_str())
    })
    .await;
    // NULL-only commit pruned for IS NOT NULL, kept for IS NULL.
    let plan = assert_equivalent(
        &harness,
        ScanPredicate::IsNull {
            col: ColumnId(S),
            negated: false,
        },
        |r| r.s.is_none(),
    )
    .await;
    assert_eq!(plan.pruning.manifests_after, 1);

    // Conjunction: bucket and statistics levels together.
    let plan = assert_equivalent(
        &harness,
        ScanPredicate::And(vec![
            cmp(K, CmpOp::Eq, StatValue::Int64(205)),
            cmp(S, CmpOp::GtEq, utf8("m")),
        ]),
        |r| r.k == 205 && r.s.as_deref().is_some_and(|s| s >= "m"),
    )
    .await;
    assert_eq!(planned_buckets(&plan), BTreeSet::from([key_bucket(205)]));
    assert_eq!(plan.pruning.manifests_after, 1);
    // OR：一枝可裁、一枝因异型常量不可比，整枝保守保留。
    assert_equivalent(
        &harness,
        ScanPredicate::Or(vec![
            cmp(K, CmpOp::Eq, StatValue::Int64(5)),
            cmp(F, CmpOp::Gt, StatValue::Int64(0)),
        ]),
        |r| r.k == 5 || r.f > 0.0,
    )
    .await;
}

#[tokio::test]
async fn min_max_answers_need_exact_bounds() {
    let harness = four_commit_harness(2).await;
    let s_stats = |plan: &ScanPlan| {
        plan.statistics
            .columns
            .iter()
            .find(|stats| stats.column_id == ColumnId(S))
            .cloned()
            .unwrap()
    };
    // Only the short-string commit: exact bounds answer MIN / MAX.
    let (plan, _) = harness.scan(vec![cmp(S, CmpOp::Lt, utf8("b"))]).await;
    let stats = s_stats(&plan);
    assert_eq!(stats.aggregate_min(), Some(&utf8("a00000")));
    assert_eq!(stats.aggregate_max(), Some(&utf8("a00023")));
    // Only the 65-byte commit (C4): bounds still pruned, but no MIN / MAX.
    let (plan, _) = harness.scan(vec![cmp(S, CmpOp::Gt, utf8("x"))]).await;
    assert_eq!(plan.pruning.manifests_after, 1);
    let stats = s_stats(&plan);
    assert!(stats.min.is_some());
    assert_eq!(stats.aggregate_min(), None);
    assert_eq!(stats.aggregate_max(), None);
    // Q10：FLOAT 列写入 min/max；本片打开文件级裁剪，但仍不打开 S10 下推。
    let (plan, _) = harness.scan(Vec::new()).await;
    let f = plan
        .statistics
        .columns
        .iter()
        .find(|stats| stats.column_id == ColumnId(F))
        .unwrap();
    assert_eq!(f.min, Some(StatValue::F64(0.0f64.to_bits())));
    assert_eq!(f.max, Some(StatValue::F64(161.5f64.to_bits())));
    assert!(plan.agg_result.is_none());
}

#[tokio::test]
async fn composite_keys_hash_each_column_at_its_declared_type() {
    let mut table = TableMeta::duplicate_column(
        TableId(3),
        DbId(3),
        "c",
        vec![
            col(1, "t", LogicalType::TinyInt),
            col(
                2,
                "d",
                LogicalType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
        ],
    );
    table.clustering_key = vec![ColumnId(1)];
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(1), ColumnId(2)],
        buckets: 8,
    };
    let harness = Harness::new(table.clone(), Arc::new(InMemory::new())).await;
    let rows: Vec<(i8, i128)> = (0..40)
        .map(|i| ((i % 10) as i8, i128::from(i % 4) * 50))
        .collect();
    let batch = RecordBatch::try_new(
        schema_of(&table),
        vec![
            Arc::new(Int8Array::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(
                Decimal128Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    harness.append(1, batch).await;
    let count = |batches: &[RecordBatch], t: i8, d: i128| {
        batches
            .iter()
            .map(|batch| {
                let ts = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap();
                let ds = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .unwrap();
                (0..batch.num_rows())
                    .filter(|&i| ts.value(i) == t && ds.value(i) == d)
                    .count()
            })
            .sum::<usize>()
    };
    let (full, all) = harness.scan(Vec::new()).await;
    // positive: TINYINT 3 and "1.5" (unscaled 150 at scale 2)
    let key = |d: &str| {
        vec![ScanPredicate::And(vec![
            cmp(1, CmpOp::Eq, StatValue::Int64(3)),
            cmp(2, CmpOp::Eq, StatValue::Decimal(d.into())),
        ])]
    };
    let (plan, batches) = harness.scan(key("1.5")).await;
    let expected = bucket_id(
        BUCKET_SCHEME_V1,
        &[BucketValue::Int8(3), BucketValue::Decimal128(150)],
        8,
    )
    .unwrap();
    assert_eq!(planned_buckets(&plan), BTreeSet::from([expected]));
    assert_eq!(count(&batches, 3, 150), count(&all, 3, 150));
    assert!(count(&all, 3, 150) > 0);
    // negative: "1.005" does not convert to DECIMAL(10,2): no bucket is
    // selected, so only file statistics prune (several buckets stay)
    let (plan, _) = harness.scan(key("1.005")).await;
    assert!(planned_buckets(&plan).len() > 1, "{plan:?}");
    // negative: 3.5 is not a TINYINT: no bucket pruning
    let (plan, _) = harness
        .scan(vec![
            cmp(1, CmpOp::Eq, StatValue::Decimal("3.5".into())),
            cmp(2, CmpOp::Eq, StatValue::Decimal("1.5".into())),
        ])
        .await;
    assert!(planned_buckets(&plan).len() > 1, "{plan:?}");
    assert_eq!(planned_buckets(&full).len(), 8);
}

/// Counts every object GET by path.
#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    record: AtomicBool,
    gets: Mutex<Vec<String>>,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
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
        if self.record.load(Ordering::SeqCst) {
            self.gets.lock().unwrap().push(location.to_string());
        }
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
async fn queries_after_1000_commits_read_no_snapshot_or_manifest() {
    let mut table = hash_table(4);
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(K)],
        buckets: 1,
    };
    let store = Arc::new(CountingStore::default());
    let harness = Harness::new(table.clone(), store.clone()).await;
    for commit in 0..1_000i64 {
        let row = Row {
            k: commit,
            s: Some(format!("s{commit}")),
            d: i128::from(commit),
            dt: 19_000,
            f: 0.5,
        };
        harness
            .append(commit as u64 + 1, batch_of(&table, &[row]))
            .await;
    }
    let head = harness.head().await;
    let before = harness.format.snapshot_cache_metrics();
    store.record.store(true, Ordering::SeqCst);
    for k in [0i64, 500, 999] {
        let (plan, batches) = harness
            .scan(vec![cmp(K, CmpOp::Eq, StatValue::Int64(k))])
            .await;
        assert_eq!(plan.pruning.manifests_before, 1_000);
        assert_eq!(plan.pruning.files_after, 1, "statistics keep one file");
        assert_eq!(decode(&batches).len(), 1);
    }
    store.record.store(false, Ordering::SeqCst);
    let gets = store.gets.lock().unwrap().clone();
    let handle = harness.handle();
    let resolved = handle.load_snapshot(&head).await.unwrap();
    let data: BTreeSet<String> = resolved
        .manifests
        .iter()
        .flat_map(|manifest| manifest.files.iter().map(|file| file.path.clone()))
        .collect();
    let manifests: BTreeSet<&str> = resolved
        .snapshot
        .manifests
        .iter()
        .map(|reference| reference.path.as_str())
        .collect();
    assert_eq!(gets.len(), 3, "one data file per query: {gets:?}");
    for path in &gets {
        assert!(data.contains(path), "only data files are read: {path}");
        assert_ne!(path, &head.snapshot_path);
        assert!(!manifests.contains(path.as_str()));
    }
    let after = harness.format.snapshot_cache_metrics();
    assert!(after.hits >= before.hits + 3, "{before:?} → {after:?}");
    assert_eq!(after.misses, before.misses, "no snapshot cache miss");
    assert_eq!(after.capacity, 1024);
    assert!(after.entries >= 1);
}

#[tokio::test]
async fn snapshot_cache_is_sized_by_storage_cache_config() {
    let config = ferrolap_common::StorageCacheConfig {
        snapshot_cache_entries: 2,
        ..Default::default()
    };
    let format = ColumnarFormat::with_cache_config(&config);
    let metrics = format.snapshot_cache_metrics();
    assert_eq!(
        (
            metrics.capacity,
            metrics.entries,
            metrics.hits,
            metrics.misses
        ),
        (2, 0, 0, 0)
    );
    assert_eq!(
        ColumnarFormat::new().snapshot_cache_metrics().capacity,
        1024
    );
}

#[tokio::test]
async fn columnar_format_shares_an_injected_snapshot_cache() {
    let cache = Arc::new(SnapshotCache::new(2));
    let table = hash_table(8);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
    let format = ColumnarFormat::with_snapshot_cache(Arc::clone(&cache))
        .with_meta(Arc::clone(&meta))
        .with_write_options(ColumnarWriteOptions::default());
    let head = format.create(&table, Arc::clone(&store)).await.unwrap();
    publish_head(meta.as_ref(), table.id, &head).await;
    let harness = Harness {
        meta,
        format: format.clone(),
        store,
        table: table.clone(),
    };
    harness.append(1, batch_of(&table, &rows_for(0))).await;
    let handle = harness.handle();
    let head = harness.head().await;
    handle.load_snapshot(&head).await.unwrap();
    handle.load_snapshot(&head).await.unwrap();
    let metrics = cache.metrics();
    assert_eq!(metrics.capacity, 2);
    assert!(metrics.hits >= 1, "{metrics:?}");
    assert_eq!(format.snapshot_cache_metrics(), metrics);
    assert_eq!(harness.format.snapshot_cache_metrics(), metrics);
}

#[tokio::test]
async fn datetime_bounds_are_microseconds() {
    let mut table = TableMeta::duplicate_column(
        TableId(5),
        DbId(3),
        "ts",
        vec![
            col(1, "k", LogicalType::BigInt),
            col(2, "ts", LogicalType::Datetime),
        ],
    );
    table.clustering_key = vec![ColumnId(1)];
    table.bucket_scheme = BucketScheme::Hash {
        columns: vec![ColumnId(2)],
        buckets: 4,
    };
    let harness = Harness::new(table.clone(), Arc::new(InMemory::new())).await;
    // commit c holds microseconds c*10^9 .. c*10^9 + 9.
    for commit in 0..3i64 {
        let micros: Vec<i64> = (0..10).map(|i| commit * 1_000_000_000 + i).collect();
        let batch = RecordBatch::try_new(
            schema_of(&table),
            vec![
                Arc::new(Int64Array::from(micros.clone())),
                Arc::new(TimestampMicrosecondArray::from(micros)),
            ],
        )
        .unwrap();
        harness.append(commit as u64 + 1, batch).await;
    }
    let rows = |batches: &[RecordBatch]| -> BTreeSet<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    };
    let (_, all) = harness.scan(Vec::new()).await;
    let all = rows(&all);
    // positive: µs range selects commit 1 only
    let (plan, got) = harness
        .scan(vec![ScanPredicate::Between {
            col: ColumnId(2),
            low: StatValue::Int64(1_000_000_000),
            high: StatValue::Int64(1_000_000_009),
        }])
        .await;
    assert_eq!(plan.pruning.manifests_after, 1);
    let expected: BTreeSet<i64> = all
        .iter()
        .copied()
        .filter(|ts| (1_000_000_000..=1_000_000_009).contains(ts))
        .collect();
    assert_eq!(&rows(&got) & &expected, expected);
    // positive (C1 on DATETIME): equality hashes TimestampMicros
    let (plan, got) = harness
        .scan(vec![cmp(2, CmpOp::Eq, StatValue::Int64(2_000_000_003))])
        .await;
    assert_eq!(
        planned_buckets(&plan),
        BTreeSet::from([bucket_id(
            BUCKET_SCHEME_V1,
            &[BucketValue::TimestampMicros(2_000_000_003)],
            4
        )
        .unwrap()])
    );
    assert!(rows(&got).contains(&2_000_000_003));
    // negative: a constant of another type never prunes
    let (plan, _) = harness
        .scan(vec![cmp(2, CmpOp::Eq, utf8("2024-01-01 00:00:00"))])
        .await;
    assert_eq!(plan.pruning.files_after, plan.pruning.files_before);
}

#[tokio::test]
async fn unbounded_utf8_max_does_not_prune_upward() {
    let table = hash_table(6);
    let harness = Harness::new(table.clone(), Arc::new(InMemory::new())).await;
    // C5: 0x7F repeated: the rounded-up 63-byte max is not UTF-8 → None.
    let rows: Vec<Row> = (0..4)
        .map(|k| Row {
            k,
            s: Some(format!("{}{k}", "\u{7f}".repeat(70))),
            d: 0,
            dt: 0,
            f: 0.0,
        })
        .collect();
    harness.append(1, batch_of(&table, &rows)).await;
    harness.append(2, batch_of(&table, &rows_for(1))).await;
    let s_max = |plan: &ScanPlan| {
        plan.statistics
            .columns
            .iter()
            .find(|stats| stats.column_id == ColumnId(S))
            .unwrap()
            .max
            .clone()
    };
    // positive: no max means no upper bound: s > "\x7f…" keeps commit 1.
    let probe = "\u{7f}".repeat(71);
    let plan = assert_equivalent(&harness, cmp(S, CmpOp::Gt, utf8(&probe)), |r| {
        r.s.as_deref()
            .is_some_and(|s| s > "\u{7f}".repeat(71).as_str())
    })
    .await;
    assert_eq!(s_max(&plan), None);
    assert!(plan.pruning.files_after > 0);
    // 架构师 M4 Q6b 定案第 2 条：max 为 None 时只用（截断的）min 做单侧
    // 裁剪；矩阵见 `one_sided_min_prunes_when_max_is_missing`。
    let plan = assert_equivalent(&harness, cmp(S, CmpOp::Lt, utf8("\u{7f}")), |r| {
        r.s.as_deref().is_some_and(|s| s < "\u{7f}")
    })
    .await;
    assert!(plan.pruning.files_after < plan.pruning.files_before);
    // negative: the 65-byte "y" commit has a (rounded-up) max.
    let plan = assert_equivalent(&harness, cmp(K, CmpOp::GtEq, StatValue::Int64(100)), |r| {
        r.k >= 100
    })
    .await;
    assert_eq!(plan.pruning.manifests_after, 1);
    assert!(s_max(&plan).is_some());
}

/// 架构师 M4 Q6b 定案第 2 条的测试矩阵：max 为 None（C5）、min 是截断的
/// 不精确字符串时，`=`、`<`、`<=`、`>`、`BETWEEN`、`IN` 只用 min 单侧裁剪；
/// 每条谓词的结果都与不裁剪的全表扫描逐行一致（`assert_equivalent`）。
#[tokio::test]
async fn one_sided_min_prunes_when_max_is_missing() {
    let table = hash_table(16);
    let harness = Harness::new(table.clone(), Arc::new(InMemory::new())).await;
    // 第 1 次提交：0x7F 重复 70 次 + k，max 进位后不是 UTF-8 → None，min 截断到
    // 64 字节（不精确）。第 2 次提交：65 字节的 "y…"，两端都有（不精确）。
    let rows: Vec<Row> = (0..4)
        .map(|k| Row {
            k,
            s: Some(format!("{}{k}", "\u{7f}".repeat(70))),
            d: 0,
            dt: 0,
            f: 0.0,
        })
        .collect();
    harness.append(1, batch_of(&table, &rows)).await;
    harness.append(2, batch_of(&table, &rows_for(1))).await;
    let resolved = harness
        .handle()
        .load_snapshot(&harness.head().await)
        .await
        .unwrap();
    let one_sided: BTreeSet<String> = resolved.manifests[0]
        .files
        .iter()
        .map(|file| {
            let stats = file
                .columns
                .iter()
                .find(|stats| stats.column_id == ColumnId(S))
                .unwrap();
            assert_eq!(stats.max, None, "C5：max 为 None");
            assert!(
                matches!(stats.min_precision(), Precision::Inexact(_)),
                "min 是截断的不精确下界：{stats:?}"
            );
            file.path.clone()
        })
        .collect();
    assert!(!one_sided.is_empty());
    let keeps_one_sided = |plan: &ScanPlan| {
        let kept: BTreeSet<String> = plan
            .file_groups
            .iter()
            .flatten()
            .map(|file| file.path.to_string())
            .collect();
        let hit = kept.intersection(&one_sided).count();
        assert!(hit == 0 || hit == one_sided.len(), "{kept:?}");
        hit > 0
    };
    let x7f = |n: usize| "\u{7f}".repeat(n);
    let cases: Vec<(ScanPredicate, Oracle, bool)> = vec![
        (
            cmp(S, CmpOp::Eq, utf8("a")),
            |r| r.s.as_deref() == Some("a"),
            false,
        ),
        (
            cmp(S, CmpOp::Eq, utf8(&format!("{}2", x7f(70)))),
            |r| r.s.as_deref() == Some(format!("{}2", "\u{7f}".repeat(70)).as_str()),
            true,
        ),
        (
            cmp(S, CmpOp::Lt, utf8("\u{7f}")),
            |r| r.s.as_deref().is_some_and(|s| s < "\u{7f}"),
            false,
        ),
        (
            cmp(S, CmpOp::LtEq, utf8(&x7f(10))),
            |r| {
                r.s.as_deref()
                    .is_some_and(|s| s <= "\u{7f}".repeat(10).as_str())
            },
            false,
        ),
        (
            // 等于截断后的 min：真实 min 更大，但截断边界不能排除，保留。
            cmp(S, CmpOp::LtEq, utf8(&x7f(64))),
            |r| {
                r.s.as_deref()
                    .is_some_and(|s| s <= "\u{7f}".repeat(64).as_str())
            },
            true,
        ),
        (
            // 缺 max 一侧按无界处理，不向上裁剪。
            cmp(S, CmpOp::Gt, utf8(&x7f(90))),
            |r| {
                r.s.as_deref()
                    .is_some_and(|s| s > "\u{7f}".repeat(90).as_str())
            },
            true,
        ),
        (
            // 确实返回单侧文件中数据的 `>`。
            cmp(S, CmpOp::Gt, utf8(&format!("{}1", x7f(70)))),
            |r| {
                r.s.as_deref()
                    .is_some_and(|s| s > format!("{}1", "\u{7f}".repeat(70)).as_str())
            },
            true,
        ),
        (
            ScanPredicate::InList {
                col: ColumnId(S),
                values: vec![utf8(&format!("{}1", x7f(70)))],
                negated: true,
            },
            |r| {
                r.s.as_deref()
                    .is_some_and(|s| s != format!("{}1", "\u{7f}".repeat(70)))
            },
            true,
        ),
        (
            ScanPredicate::Between {
                col: ColumnId(S),
                low: utf8("a"),
                high: utf8("z"),
            },
            |r| r.s.as_deref().is_some_and(|s| ("a"..="z").contains(&s)),
            false,
        ),
        (
            ScanPredicate::Between {
                col: ColumnId(S),
                low: utf8(&x7f(65)),
                high: utf8(&x7f(100)),
            },
            |r| {
                r.s.as_deref().is_some_and(|s| {
                    s >= "\u{7f}".repeat(65).as_str() && s <= "\u{7f}".repeat(100).as_str()
                })
            },
            true,
        ),
        (
            ScanPredicate::InList {
                col: ColumnId(S),
                values: vec![utf8("a"), utf8("z")],
                negated: false,
            },
            |r| matches!(r.s.as_deref(), Some("a" | "z")),
            false,
        ),
        (
            ScanPredicate::InList {
                col: ColumnId(S),
                values: vec![utf8("a"), utf8(&format!("{}1", x7f(70)))],
                negated: false,
            },
            |r| {
                r.s.as_deref() == Some("a")
                    || r.s.as_deref() == Some(format!("{}1", "\u{7f}".repeat(70)).as_str())
            },
            true,
        ),
    ];
    for (predicate, oracle, kept) in cases {
        let plan = assert_equivalent(&harness, predicate.clone(), oracle).await;
        assert_eq!(keeps_one_sided(&plan), kept, "{predicate:?}");
    }
}

#[tokio::test]
async fn files_of_another_scheme_version_skip_bucket_pruning() {
    let harness = four_commit_harness(7).await;
    let handle = harness.handle();
    let snapshot = handle.load_snapshot(&harness.head().await).await.unwrap();
    let target = key_bucket(17);
    // Pretend one commit-0 file of another bucket was hashed with another
    // scheme: it must not be pruned by the derived bucket.
    let mut mixed = (*snapshot).clone();
    let file = mixed.manifests[0]
        .files
        .iter_mut()
        .find(|file| file.bucket_id != target)
        .unwrap();
    file.bucket_scheme_version = BUCKET_SCHEME_V1 + 1;
    let odd = file.path.clone();
    let req = ScanRequest {
        projection: None,
        predicates: vec![cmp(K, CmpOp::Eq, StatValue::Int64(17))],
        limit: None,
        buckets: None,
        target_partitions: 4,
    };
    let plan = handle.reader(Arc::new(mixed)).unwrap().plan(&req).unwrap();
    let kept: Vec<&str> = plan
        .file_groups
        .iter()
        .flatten()
        .map(|file| file.path.as_ref())
        .collect();
    assert!(kept.contains(&odd.as_str()), "{kept:?}");
    assert!(planned_buckets(&plan).contains(&target));
    // ... while the unmodified snapshot keeps only the target bucket.
    let plan = handle.reader(snapshot).unwrap().plan(&req).unwrap();
    assert_eq!(planned_buckets(&plan), BTreeSet::from([target]));
}

#[tokio::test]
async fn per_file_scan_checks_segment_format_lazily() {
    let harness = four_commit_harness(41).await;
    let handle = harness.handle();
    let mut snapshot = (*handle.load_snapshot(&harness.head().await).await.unwrap()).clone();
    // 读取顺序上的最后一个文件声明为不支持的段格式。
    snapshot
        .manifests
        .last_mut()
        .unwrap()
        .files
        .last_mut()
        .unwrap()
        .format = ferrolap_storage_api::SegmentFormatId::NativeV1;
    let reader = handle.reader(Arc::new(snapshot)).unwrap();
    let req = |limit| ScanRequest {
        projection: None,
        predicates: Vec::new(),
        limit,
        buckets: None,
        target_partitions: 4,
    };
    // 计划路径（列存执行）在构造文件分组时拒绝。
    let err = reader.plan(&req(None)).unwrap_err();
    assert!(
        err.to_string().contains("unsupported columnar segment"),
        "{err}"
    );
    // 逐文件读取：LIMIT 在读到坏文件前满足时照常返回。
    let batches: Vec<RecordBatch> = reader
        .scan(req(Some(1)))
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(batches.iter().map(RecordBatch::num_rows).sum::<usize>() >= 1);
    // 没有 LIMIT 时，读到该文件才报错。
    let stream = reader.scan(req(None)).unwrap();
    let err = stream.try_collect::<Vec<_>>().await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported columnar segment"),
        "{err}"
    );
}
