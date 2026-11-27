//! SQL → DataFusion → storage IR → columnar pruning, end to end (M4 Q6).
//!
//! The catalog, MetaStore and object store are the in-memory ones; the
//! table format is [`ColumnarFormat`]. Each query's result is compared with
//! a Rust oracle over the inserted rows, and `EXPLAIN` must show the
//! `StorageScanExec` pruning counts.

use std::sync::Arc;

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
use ferrolap_query::{DataFusionExecutor, QueryCatalog, QueryContext};
use ferrolap_sql::{ParsedStatement, parse_statements};
use ferrolap_storage_api::{
    CommitOutcome, Committer, TableFormat, WriteOptions, WriteSource, decode_table_head,
    initial_head_extras,
};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteConfig};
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
    executor: DataFusionExecutor,
    rows: Vec<Row>,
}

impl Fixture {
    async fn new() -> Self {
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let catalog = MetaCatalogStore::new(Arc::clone(&meta));
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_config(ColumnarWriteConfig::default());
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
            executor: DataFusionExecutor::new(),
            rows,
        }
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
        // C2: FLOAT is never pushed down
        (
            "f > 1000.0",
            Box::new(|r| r.f > 1000.0),
            Some(3),
            false,
            "[]",
        ),
        ("f < 1.0", Box::new(|r| r.f < 1.0), Some(3), false, "[]"),
        // NULL counts
        (
            "s IS NULL",
            Box::new(|r| r.s.is_none()),
            Some(1),
            true,
            "[Inexact]",
        ),
        // mixed conjunction: the float conjunct is dropped, k still prunes
        (
            "k = 205 AND f > 0.0",
            Box::new(|r| r.k == 205 && r.f > 0.0),
            Some(1),
            true,
            "[Inexact]",
        ),
        // OR with a float branch is not pushed down
        (
            "k = 5 OR f > 50.0",
            Box::new(|r| r.k == 5 || r.f > 50.0),
            Some(3),
            false,
            "[]",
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
