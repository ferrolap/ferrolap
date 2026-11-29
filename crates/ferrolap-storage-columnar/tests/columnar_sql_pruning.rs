//! SQL → DataFusion → storage IR → columnar pruning, end to end (M4 Q6).
//!
//! The catalog, MetaStore and object store are the in-memory ones; the
//! table format is [`ColumnarFormat`]. Each query's result is compared with
//! a Rust oracle over the inserted rows, and `EXPLAIN` must show the
//! `StorageScanExec` pruning counts.
//!
//! M4 Q6b：同一批用例分别经 `TableReader::scan`（原路径）和
//! `build_parquet_exec`（DataFusion 直接读 Parquet、元数据缓存读取工厂）执行，
//! 结果、`EXPLAIN` 裁剪计数都必须一致；另测元数据缓存命中、footer 不重复读取
//! 以及容量来自 `[storage.cache]`。

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::{
    BucketScheme, CatalogStore, ColumnMeta, CommitExtras, MemMetaStore, MetaCatalogStore,
    MetaStore, ReadOptions, TableMeta, table_head_key,
};
use ferrolap_common::{ColumnId, SchedulingGroupId, TxnId};
use ferrolap_query::{DataFusionExecutor, ParquetScan, QueryCatalog, QueryContext};
use ferrolap_sql::{ParsedStatement, parse_statements};
use ferrolap_storage_api::{
    CommitOutcome, Committer, TableFormat, WriteOptions, WriteSource, decode_table_head,
    initial_head_extras,
};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteOptions, build_parquet_exec};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, PartialEq)]
struct Row {
    k: i64,
    ts: i64,
    s: Option<String>,
    d: i128,
    f: f64,
}

fn col(id: u64, name: &str, logical_type: LogicalType) -> ColumnMeta {
    ColumnMeta {
        id: ColumnId(id),
        name: name.to_owned(),
        logical_type,
        nullable: true,
        comment: None,
    }
}

fn rows_for(commit: i64) -> Vec<Row> {
    (commit * 100..commit * 100 + 16)
        .map(|k| Row {
            k,
            ts: 1_700_000_000_000_000 + k * 1_000_000,
            s: match commit {
                0 => Some(format!("a{k:04}")),
                1 => Some(format!("{}{k:04}", "y".repeat(62))),
                _ => None,
            },
            d: i128::from(k) * 25,
            f: k as f64 / 4.0,
        })
        .collect()
}

struct Fixture {
    meta: Arc<dyn MetaStore>,
    catalog: MetaCatalogStore<dyn MetaStore>,
    format: ColumnarFormat,
    objects: Arc<dyn ObjectStore>,
    executor: Arc<DataFusionExecutor>,
    rows: Vec<Row>,
    /// 为 true 时查询经 `build_parquet_exec` 执行（Q6b），否则走 `TableReader::scan`。
    parquet: AtomicBool,
}

impl Fixture {
    async fn new() -> Self {
        Self::with(
            Arc::new(InMemory::new()),
            Arc::new(DataFusionExecutor::new()),
        )
        .await
    }

    async fn with(objects: Arc<dyn ObjectStore>, executor: Arc<DataFusionExecutor>) -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let catalog = MetaCatalogStore::new(Arc::clone(&meta));
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(ColumnarWriteOptions::default());
        let db = catalog.create_database("db").await.unwrap();
        let id = catalog.allocate_table_id().await.unwrap();
        let mut table = TableMeta::duplicate_column(
            id,
            db,
            "t",
            vec![
                col(1, "k", LogicalType::BigInt),
                col(2, "ts", LogicalType::Datetime),
                col(3, "s", LogicalType::Varchar { chars: 100 }),
                col(
                    4,
                    "d",
                    LogicalType::Decimal {
                        precision: 10,
                        scale: 2,
                    },
                ),
                col(5, "f", LogicalType::Float64),
            ],
        );
        table.clustering_key = vec![ColumnId(1)];
        table.bucket_scheme = BucketScheme::Hash {
            columns: vec![ColumnId(1)],
            buckets: 4,
        };
        let head = format.create(&table, Arc::clone(&objects)).await.unwrap();
        catalog
            .create_table(
                db,
                table.clone(),
                initial_head_extras(table.id, &head).unwrap(),
            )
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(
            table
                .columns
                .iter()
                .map(|c| Field::new(c.name.clone(), c.arrow_type(), true))
                .collect::<Vec<_>>(),
        ));
        let mut rows = Vec::new();
        for commit in 0..3 {
            let batch_rows = rows_for(commit);
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from(
                    batch_rows.iter().map(|r| r.k).collect::<Vec<_>>(),
                )),
                Arc::new(TimestampMicrosecondArray::from(
                    batch_rows.iter().map(|r| r.ts).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    batch_rows.iter().map(|r| r.s.clone()).collect::<Vec<_>>(),
                )),
                Arc::new(
                    Decimal128Array::from(batch_rows.iter().map(|r| r.d).collect::<Vec<_>>())
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(Float64Array::from(
                    batch_rows.iter().map(|r| r.f).collect::<Vec<_>>(),
                )),
            ];
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let handle = format.open(&table, Arc::clone(&objects)).unwrap();
            let mut writer = handle
                .writer(
                    TxnId(commit as u64 + 1),
                    WriteOptions {
                        expected_schema_version: 0,
                        source: WriteSource::Insert,
                        memory_quota: None,
                        deadline: None,
                    },
                )
                .await
                .unwrap();
            writer.write(batch).await.unwrap();
            let pending = writer.finish().await.unwrap();
            let outcome = format
                .committer(Arc::clone(&objects))
                .unwrap()
                .commit(table.id, pending, CommitExtras::default())
                .await
                .unwrap();
            assert!(matches!(outcome, CommitOutcome::Committed(_)));
            rows.extend(batch_rows);
        }
        let raw = meta
            .get(table_head_key(table.id).as_slice(), ReadOptions::default())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decode_table_head(&raw).unwrap().version.0, 3);
        Self {
            meta,
            catalog,
            format,
            objects,
            executor,
            rows,
            parquet: AtomicBool::new(false),
        }
    }

    fn use_parquet_exec(&self, on: bool) {
        self.parquet.store(on, Ordering::SeqCst);
    }

    async fn sql(&self, sql: &str) -> Vec<RecordBatch> {
        let mut statements = parse_statements(sql).unwrap();
        let ParsedStatement::Sql(statement) = statements.remove(0) else {
            panic!("{sql}")
        };
        let ctx = QueryContext {
            query_id: 1,
            group: SchedulingGroupId::Default,
            memory_limit: None,
            memory_limit_percent: None,
            deadline: None,
            cancel: CancellationToken::new(),
            snapshots: Arc::default(),
        };
        let source = QueryCatalog {
            catalog: &self.catalog,
            metadata: self.meta.as_ref(),
            format: &self.format,
            objects: Arc::clone(&self.objects),
            parquet_scan: self.parquet.load(Ordering::SeqCst).then_some(ParquetScan {
                build: build_parquet_exec,
            }),
            snapshot_pins: None,
        };
        let (_, stream) = self
            .executor
            .execute_sql(*statement, ctx, Some("db"), source)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        stream.try_collect().await.unwrap()
    }

    async fn keys(&self, filter: &str) -> Vec<i64> {
        let batches = self
            .sql(&format!("SELECT k FROM t WHERE {filter} ORDER BY k"))
            .await;
        batches
            .iter()
            .flat_map(|batch| {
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

    async fn explain(&self, filter: &str) -> String {
        let batches = self
            .sql(&format!("EXPLAIN SELECT k FROM t WHERE {filter}"))
            .await;
        let mut text = String::new();
        for batch in &batches {
            let plans = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..plans.len() {
                text.push_str(plans.value(row));
                text.push('\n');
            }
        }
        text
    }

    fn oracle(&self, keep: impl Fn(&Row) -> bool) -> Vec<i64> {
        let mut keys: Vec<i64> = self.rows.iter().filter(|r| keep(r)).map(|r| r.k).collect();
        keys.sort_unstable();
        keys
    }
}

/// `(manifests_after, manifests_before, files_after, files_before)` and the
/// pushdown list from the `StorageScanExec` line.
fn counts(explain: &str) -> (u32, u32, u32, u32, String) {
    let line = explain
        .lines()
        .find(|line| line.contains("StorageScanExec:"))
        .unwrap_or_else(|| panic!("{explain}"));
    let field = |name: &str| -> (u32, u32) {
        let start = line.find(&format!("{name}=")).unwrap() + name.len() + 1;
        let rest = &line[start..];
        let end = rest.find(',').unwrap();
        let (after, before) = rest[..end].split_once('/').unwrap();
        (after.parse().unwrap(), before.parse().unwrap())
    };
    let (ma, mb) = field("manifests");
    let (fa, fb) = field("files");
    let pushdown = line[line.find("pushdown=").unwrap()..].to_owned();
    (ma, mb, fa, fb, pushdown)
}

#[tokio::test]
async fn sql_predicates_prune_columnar_files_without_losing_rows() {
    let fx = Fixture::new().await;
    check_pruning_cases(&fx).await;
}

/// Q6b：同一组裁剪用例经 `build_parquet_exec` 执行，结果与裁剪计数不变。
#[tokio::test]
async fn sql_pruning_is_unchanged_through_build_parquet_exec() {
    let fx = Fixture::new().await;
    fx.use_parquet_exec(true);
    check_pruning_cases(&fx).await;
    let explain = fx.explain("k = 7").await;
    assert!(explain.contains("DataSourceExec"), "{explain}");
    assert!(explain.contains("file_type=parquet"), "{explain}");
    assert!(!explain.contains("StreamingTableExec"), "{explain}");
}

async fn check_pruning_cases(fx: &Fixture) {
    let (_, _, _, all_files, _) = counts(&fx.explain("k >= 0").await);
    assert!(all_files >= 8, "{all_files}");

    type Oracle = Box<dyn Fn(&Row) -> bool>;
    // (filter, oracle, expected (manifests_after, files pruned?), pushdown)
    let cases: Vec<(&str, Oracle, Option<u32>, bool, &str)> = vec![
        // C1: bucket + Manifest level
        ("k = 7", Box::new(|r| r.k == 7), Some(1), true, "[Inexact]"),
        (
            "k IN (3, 205)",
            Box::new(|r| r.k == 3 || r.k == 205),
            Some(2),
            true,
            "[Inexact]",
        ),
        // C1 negative: 7.5 is not a BIGINT; DataFusion casts k, nothing is pushed
        ("k = 7.5", Box::new(|_| false), Some(3), false, "[]"),
        // statistics: integer range
        (
            "k >= 200",
            Box::new(|r| r.k >= 200),
            Some(1),
            true,
            "[Inexact]",
        ),
        // C3: DATETIME literal → Int64 µs
        (
            "ts < TIMESTAMP '2023-11-14 22:15:00'",
            Box::new(|r| r.ts < 1_700_000_100_000_000),
            Some(1),
            true,
            "[Inexact]",
        ),
        // DECIMAL at the declared scale
        (
            "d > 49.00",
            Box::new(|r| r.d > 4_900),
            Some(1),
            true,
            "[Inexact]",
        ),
        // C4: short and 61+ byte strings both prune
        (
            "s = 'a0005'",
            Box::new(|r| r.s.as_deref() == Some("a0005")),
            Some(1),
            true,
            "[Inexact]",
        ),
        (
            "s > 'x'",
            Box::new(|r| r.s.as_deref().is_some_and(|s| s > "x")),
            Some(1),
            true,
            "[Inexact]",
        ),
        // C4 negative: inexact bounds never prove a match; only the
        // all-NULL commit is dropped
        (
            "s <> 'zzz'",
            Box::new(|r| r.s.as_deref().is_some_and(|s| s != "zzz")),
            Some(2),
            true,
            "[Inexact]",
        ),
        // 浮点范围：与区间不相交的文件可裁，下推为 Inexact。
        (
            "f > 1000.0",
            Box::new(|r| r.f > 1000.0),
            Some(0),
            true,
            "[Inexact]",
        ),
        ("f < 1.0", Box::new(|r| r.f < 1.0), None, true, "[Inexact]"),
        // NULL counts
        (
            "s IS NULL",
            Box::new(|r| r.s.is_none()),
            Some(1),
            true,
            "[Inexact]",
        ),
        // 合取：整数与浮点都可下推（两个合取项各报 Inexact），k 仍能裁到一个 Manifest。
        (
            "k = 205 AND f > 0.0",
            Box::new(|r| r.k == 205 && r.f > 0.0),
            Some(1),
            true,
            "[Inexact, Inexact]",
        ),
        // OR：两枝都能转换；commit 1（f 在 25..29、k 不取 5）可裁。
        (
            "k = 5 OR f > 50.0",
            Box::new(|r| r.k == 5 || r.f > 50.0),
            None,
            true,
            "[Inexact]",
        ),
    ];
    // The counts are also operator metrics.
    let analyzed = fx.sql("EXPLAIN ANALYZE SELECT k FROM t WHERE k = 7").await;
    let text = format!("{analyzed:?}");
    assert!(
        text.contains("files_after=1") || text.contains("files_after=2"),
        "{text}"
    );
    assert!(
        text.contains(&format!("files_before={all_files}")),
        "{text}"
    );
    for (filter, oracle, manifests, pruned, pushdown) in cases {
        assert_eq!(fx.keys(filter).await, fx.oracle(&oracle), "{filter}");
        let explain = fx.explain(filter).await;
        let (ma, mb, fa, fb, shown) = counts(&explain);
        assert_eq!(mb, 3, "{filter}: {explain}");
        if let Some(manifests) = manifests {
            assert_eq!(ma, manifests, "{filter}: {explain}");
        }
        assert_eq!(fb, all_files, "{filter}");
        assert_eq!(fa < fb, pruned, "{filter}: {explain}");
        assert!(
            shown.starts_with(&format!("pushdown={pushdown}")),
            "{filter}: {explain}"
        );
        // Inexact: the exact filter stays above the scan.
        assert!(explain.contains("FilterExec"), "{filter}: {explain}");
    }
}

fn pretty(batches: &[RecordBatch]) -> String {
    datafusion::arrow::util::pretty::pretty_format_batches(batches)
        .unwrap()
        .to_string()
}

/// 两条路径对同一 SQL 给出相同的结果、相同的 schema 与相同的 `StorageScanExec` 行。
#[tokio::test]
async fn build_parquet_exec_matches_the_reader_path() {
    let fx = Fixture::new().await;
    let queries = [
        "SELECT * FROM t ORDER BY k",
        "SELECT s, k FROM t ORDER BY k",
        "SELECT k, d FROM t WHERE k = 7 ORDER BY k",
        "SELECT k, ts FROM t WHERE k IN (3, 205) ORDER BY k",
        "SELECT k FROM t WHERE k >= 200 ORDER BY k",
        "SELECT k, ts FROM t WHERE ts < TIMESTAMP '2023-11-14 22:15:00' ORDER BY k",
        "SELECT k, d FROM t WHERE d > 49.00 ORDER BY k",
        "SELECT k, s FROM t WHERE s > 'x' ORDER BY k",
        "SELECT k FROM t WHERE s IS NULL ORDER BY k",
        "SELECT k, f FROM t WHERE f > 50.0 ORDER BY k",
        "SELECT k FROM t WHERE k = 205 AND f > 0.0 ORDER BY k",
        "SELECT k FROM t WHERE k = 5 OR f > 50.0 ORDER BY k",
        "SELECT k FROM t WHERE k = 7.5",
        "SELECT count(*), min(k), max(k), sum(d) FROM t",
        "SELECT count(*) FROM t WHERE k >= 100",
        "SELECT count(*) FROM (SELECT k FROM t LIMIT 5) AS l",
    ];
    for sql in queries {
        fx.use_parquet_exec(false);
        let reader = fx.sql(sql).await;
        let reader_explain = fx.sql(&format!("EXPLAIN {sql}")).await;
        fx.use_parquet_exec(true);
        let parquet = fx.sql(sql).await;
        let parquet_explain = fx.sql(&format!("EXPLAIN {sql}")).await;
        assert_eq!(pretty(&parquet), pretty(&reader), "{sql}");
        if let (Some(a), Some(b)) = (parquet.first(), reader.first()) {
            assert_eq!(a.schema(), b.schema(), "{sql}");
        }
        let line = |batches: &[RecordBatch]| {
            pretty(batches)
                .lines()
                .filter_map(|l| {
                    l.find("StorageScanExec:")
                        .map(|at| l[at..].trim_end_matches(['|', ' ']).to_owned())
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(line(&parquet_explain), line(&reader_explain), "{sql}");
    }
    // 非 ORDER BY 的 LIMIT：行数一致，且带残余过滤时仍只返回匹配行。
    for on in [false, true] {
        fx.use_parquet_exec(on);
        let rows: usize = fx
            .sql("SELECT k FROM t LIMIT 5")
            .await
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 5, "parquet={on}");
        let keys: Vec<i64> = fx
            .sql("SELECT k FROM t WHERE k >= 200 LIMIT 3")
            .await
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(keys.len(), 3, "parquet={on}: {keys:?}");
        assert!(keys.iter().all(|&k| k >= 200), "parquet={on}: {keys:?}");
        // 零行结果。
        assert!(fx.keys("k = 7.5").await.is_empty(), "parquet={on}");
        assert!(fx.keys("k = 99").await.is_empty(), "parquet={on}");
    }
}

/// 一个执行器只绑定一个对象存储：换成另一个存储走 Parquet 扫描时报错，
/// 不覆盖已注册的存储；原路径不受影响。
#[tokio::test]
async fn executor_storage_root_is_not_rebound_to_another_store() {
    let fx = Fixture::new().await;
    fx.use_parquet_exec(true);
    let expected = fx.keys("k >= 200").await;
    let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let run = |parquet: bool| {
        let other = Arc::clone(&other);
        let fx = &fx;
        async move {
            let mut statements = parse_statements("SELECT k FROM t ORDER BY k").unwrap();
            let ParsedStatement::Sql(statement) = statements.remove(0) else {
                unreachable!()
            };
            let ctx = QueryContext {
                query_id: 2,
                group: SchedulingGroupId::Default,
                memory_limit: None,
                memory_limit_percent: None,
                deadline: None,
                cancel: CancellationToken::new(),
                snapshots: Arc::default(),
            };
            let source = QueryCatalog {
                catalog: &fx.catalog,
                metadata: fx.meta.as_ref(),
                format: &fx.format,
                objects: other,
                parquet_scan: parquet.then_some(ParquetScan {
                    build: build_parquet_exec,
                }),
                snapshot_pins: None,
            };
            fx.executor
                .execute_sql(*statement, ctx, Some("db"), source)
                .await
                .map(|_| ())
        }
    };
    let error = run(true).await.unwrap_err();
    assert!(
        error.to_string().contains("another object store"),
        "{error}"
    );
    // 原存储仍然绑定，查询照常。
    assert_eq!(fx.keys("k >= 200").await, expected);
    // 不走 Parquet 扫描时不涉及存储根绑定（该存储里没有快照，报的是别的错）。
    let error = run(false).await.unwrap_err();
    assert!(
        !error.to_string().contains("another object store"),
        "{error}"
    );
}

/// 两个不同对象存储并发首次绑定同一执行器：只有一方成功，胜方随后仍能读取。
///
/// 两个独立任务跑在多线程运行时的不同工作线程上，在屏障处汇合后同时发起
/// 完整查询（端到端：解析、绑定、执行）；重复多轮。两条查询到达绑定点的时刻
/// 受前面异步步骤影响，这里不保证能打中检查与注册之间的窗口；能暴露去掉
/// 互斥锁后竞态的用例在 `ferrolap-query` 的
/// `concurrent_first_bind_has_exactly_one_winner`（两个线程加屏障直接调用
/// 绑定函数、重复 2000 轮；本地去掉锁反验时会失败，但仍依赖调度）。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_first_bind_keeps_the_winner_readable() {
    const ROUNDS: usize = 8;
    for round in 0..ROUNDS {
        let executor = Arc::new(DataFusionExecutor::new());
        let a = Arc::new(Fixture::with(Arc::new(InMemory::new()), Arc::clone(&executor)).await);
        let b = Arc::new(Fixture::with(Arc::new(InMemory::new()), Arc::clone(&executor)).await);
        a.use_parquet_exec(true);
        b.use_parquet_exec(true);

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let spawn = |fx: Arc<Fixture>| {
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                try_keys(&fx, "k >= 200").await
            })
        };
        let (task_a, task_b) = (spawn(Arc::clone(&a)), spawn(Arc::clone(&b)));
        let ra = task_a.await.expect("任务 a 不应 panic");
        let rb = task_b.await.expect("任务 b 不应 panic");
        check_first_bind(round, (&a, ra), (&b, rb)).await;
    }
}

type BindOutcome = Result<Vec<i64>, String>;

async fn check_first_bind(round: usize, a: (&Fixture, BindOutcome), b: (&Fixture, BindOutcome)) {
    let ((a, ra), (b, rb)) = (a, b);
    let outcomes = [("a", ra, a), ("b", rb, b)];
    let winners: Vec<_> = outcomes
        .iter()
        .filter_map(|(name, result, fx)| {
            result.as_ref().ok().map(|keys| (*name, keys.clone(), *fx))
        })
        .collect();
    let losers: Vec<_> = outcomes
        .iter()
        .filter_map(|(name, result, fx)| result.as_ref().err().map(|err| (*name, err.clone(), *fx)))
        .collect();
    assert_eq!(
        winners.len(),
        1,
        "第 {round} 轮应恰好一方首次绑定成功：a={:?} b={:?}",
        outcomes[0]
            .1
            .as_ref()
            .map(|k| k.len())
            .map_err(String::as_str),
        outcomes[1]
            .1
            .as_ref()
            .map(|k| k.len())
            .map_err(String::as_str),
    );
    assert_eq!(losers.len(), 1);
    let (win_name, first_keys, winner) = &winners[0];
    let (lose_name, lose_err, loser) = &losers[0];
    assert!(
        lose_err.contains("another object store"),
        "{lose_name} 应按绑定冲突失败：{lose_err}"
    );
    // 胜方随后仍能读取，且与首次成功结果一致。
    assert_eq!(
        winner.keys("k >= 200").await,
        *first_keys,
        "胜方={win_name}"
    );
    // 败方再次走 Parquet 扫描仍应失败，且不得覆盖胜方绑定。
    let again = try_keys(loser, "k >= 200").await;
    let again_err = again.expect_err("败方不得在之后绑定成功");
    assert!(
        again_err.contains("another object store"),
        "{lose_name} 后来绑上了？{again_err}"
    );
    assert_eq!(
        winner.keys("k >= 200").await,
        *first_keys,
        "胜方随后仍应可读"
    );
}

async fn try_keys(fx: &Fixture, filter: &str) -> Result<Vec<i64>, String> {
    let sql = format!("SELECT k FROM t WHERE {filter} ORDER BY k");
    let mut statements = parse_statements(&sql).unwrap();
    let ParsedStatement::Sql(statement) = statements.remove(0) else {
        panic!("{sql}")
    };
    let ctx = QueryContext {
        query_id: 3,
        group: SchedulingGroupId::Default,
        memory_limit: None,
        memory_limit_percent: None,
        deadline: None,
        cancel: CancellationToken::new(),
        snapshots: Arc::default(),
    };
    let source = QueryCatalog {
        catalog: &fx.catalog,
        metadata: fx.meta.as_ref(),
        format: &fx.format,
        objects: Arc::clone(&fx.objects),
        parquet_scan: fx.parquet.load(Ordering::SeqCst).then_some(ParquetScan {
            build: build_parquet_exec,
        }),
        snapshot_pins: None,
    };
    let (_, stream) = fx
        .executor
        .execute_sql(*statement, ctx, Some("db"), source)
        .await
        .map_err(|error| error.to_string())?;
    let batches: Vec<RecordBatch> = stream
        .try_collect()
        .await
        .map_err(|error| error.to_string())?;
    Ok(batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect())
}

/// 记录每次 GET 的路径与范围，用来区分 footer 读取（读到文件末尾）。
#[derive(Debug, Default)]
struct RangeCountingStore {
    inner: InMemory,
    gets: std::sync::Mutex<Vec<(String, Option<object_store::GetRange>)>>,
}

impl std::fmt::Display for RangeCountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RangeCountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RangeCountingStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.gets
            .lock()
            .unwrap()
            .push((location.to_string(), options.range.clone()));
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// 一次查询期间的数据文件 GET：(总次数, 读到文件末尾的 footer 读取次数)。
async fn data_file_gets(
    store: &RangeCountingStore,
    sizes: &BTreeMap<String, u64>,
) -> (usize, usize) {
    let gets = std::mem::take(&mut *store.gets.lock().unwrap());
    let mut total = 0;
    let mut footer = 0;
    for (path, range) in gets {
        let Some(&size) = sizes.get(&path) else {
            continue;
        };
        total += 1;
        let tail = match range {
            None | Some(object_store::GetRange::Suffix(_)) => true,
            Some(object_store::GetRange::Offset(_)) => true,
            Some(object_store::GetRange::Bounded(range)) => range.end >= size,
        };
        footer += usize::from(tail);
    }
    (total, footer)
}

async fn data_file_sizes(fx: &Fixture) -> BTreeMap<String, u64> {
    let mut sizes = BTreeMap::new();
    let mut listing = fx.objects.list(None);
    while let Some(meta) = listing.try_next().await.unwrap() {
        if meta.location.as_ref().ends_with(".parquet") {
            sizes.insert(meta.location.to_string(), meta.size);
        }
    }
    sizes
}

fn executor_for(config: &str) -> Arc<DataFusionExecutor> {
    let config = ferrolap_common::Config::load_str(config).unwrap();
    config.validate().unwrap();
    Arc::new(DataFusionExecutor::with_memory_percent_and_metadata_cache(
        70,
        config.storage.cache.metadata_cache_bytes().unwrap(),
    ))
}

/// 重复查询命中 Parquet 元数据缓存：缓存键查找命中次数增长、未命中不变、不再读 footer。
#[tokio::test]
async fn repeated_queries_hit_the_parquet_metadata_cache() {
    let store = Arc::new(RangeCountingStore::default());
    let fx = Fixture::with(store.clone(), executor_for("")).await;
    let sizes = data_file_sizes(&fx).await;
    assert!(sizes.len() >= 8, "{sizes:?}");
    let files = sizes.len() as u64;
    fx.use_parquet_exec(true);
    let cache = fx.executor.metadata_cache();
    assert_eq!(cache.metrics().capacity_bytes, 512 << 20);
    store.gets.lock().unwrap().clear();

    let sql = "SELECT k, s, d FROM t WHERE k >= 0 ORDER BY k";
    let first = fx.sql(sql).await;
    let (first_gets, first_footers) = data_file_gets(&store, &sizes).await;
    let after_first = cache.metrics();
    assert_eq!(after_first.key_lookup_misses, files, "{after_first:?}");
    assert_eq!(after_first.key_lookup_hits, 0, "{after_first:?}");
    assert_eq!(after_first.entries, files, "{after_first:?}");
    assert!(after_first.used_bytes > 0, "{after_first:?}");
    assert!(first_footers >= sizes.len(), "{first_footers} footer reads");

    for round in 1..=2u64 {
        let again = fx.sql(sql).await;
        assert_eq!(pretty(&again), pretty(&first));
        let (gets, footers) = data_file_gets(&store, &sizes).await;
        let metrics = cache.metrics();
        assert_eq!(metrics.key_lookup_hits, files * round, "{metrics:?}");
        assert_eq!(metrics.key_lookup_misses, files, "no new miss: {metrics:?}");
        assert_eq!(footers, 0, "footer is not read again");
        assert!(gets < first_gets, "{gets} >= {first_gets}");
        assert!(gets > 0, "column chunks are still read");
    }

    // 原路径不经元数据缓存：计数不变。
    fx.use_parquet_exec(false);
    let reader = fx.sql(sql).await;
    assert_eq!(pretty(&reader), pretty(&first));
    assert_eq!(cache.metrics().key_lookup_hits, files * 2);
}

/// 容量来自 `[storage.cache].metadata_cache_size`：容量过小时元数据放不进缓存，
/// 重复查询仍然未命中并重新读取 footer。
#[tokio::test]
async fn metadata_cache_capacity_comes_from_storage_cache_config() {
    let store = Arc::new(RangeCountingStore::default());
    let fx = Fixture::with(
        store.clone(),
        executor_for("[storage.cache]\nmetadata_cache_size = \"1KB\"\n"),
    )
    .await;
    let sizes = data_file_sizes(&fx).await;
    let files = sizes.len() as u64;
    fx.use_parquet_exec(true);
    let cache = fx.executor.metadata_cache();
    assert_eq!(cache.metrics().capacity_bytes, 1024);
    assert_eq!(fx.executor.metadata_cache_limit(), 1024);
    store.gets.lock().unwrap().clear();
    let sql = "SELECT k FROM t WHERE k >= 0 ORDER BY k";
    let first = fx.sql(sql).await;
    data_file_gets(&store, &sizes).await;
    let again = fx.sql(sql).await;
    assert_eq!(pretty(&again), pretty(&first));
    let (_, footers) = data_file_gets(&store, &sizes).await;
    let metrics = cache.metrics();
    assert_eq!(metrics.entries, 0, "{metrics:?}");
    assert_eq!(metrics.key_lookup_hits, 0, "{metrics:?}");
    assert_eq!(metrics.key_lookup_misses, files * 2, "{metrics:?}");
    assert!(footers >= sizes.len(), "footer read again: {footers}");

    let big = executor_for("[storage.cache]\nmetadata_cache_size = \"64MB\"\n");
    assert_eq!(big.metadata_cache().metrics().capacity_bytes, 64 << 20);
    assert_eq!(big.metadata_cache_limit(), 64 << 20);
}
