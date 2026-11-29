//! 门禁 A：列存 Parquet 扫描路径上的 FLOAT/DOUBLE IEEE 数值序。
//!
//! 多种 NaN 与有限值写在同一个 row group 的多个带统计的页里，经
//! `build_parquet_exec` 查询。页 / row group 统计若仍按 Arrow totalOrder 跳过，
//! `NaN <> x` 会丢行。门禁 A 对浮点比较保持保守：不把它们交给 `ParquetSource`，
//! 由残余 Filter 按数值序求值；整数合取项仍走统计裁剪。

use std::sync::{Arc, Mutex};

use arrow::array::{ArrayRef, Float64Array, Int64Array};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::{
    CatalogStore, ColumnMeta, CommitExtras, MemMetaStore, MetaCatalogStore, MetaStore, TableMeta,
};
use ferrolap_common::{ColumnId, SchedulingGroupId, TxnId};
use ferrolap_query::{DataFusionExecutor, ParquetScan, QueryCatalog, QueryContext};
use ferrolap_sql::{ParsedStatement, parse_statements};
use ferrolap_storage_api::{
    CommitOutcome, Committer, TableFormat, WriteOptions, WriteSource, initial_head_extras,
};
use ferrolap_storage_columnar::{ColumnarFormat, ColumnarWriteOptions, build_parquet_exec};
use ferrolap_types::LogicalType;
use futures::TryStreamExt;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use parquet::file::page_index::column_index::{ColumnIndexIterators, ColumnIndexMetaData};
use parquet::file::reader::FileReader;
use parquet::file::serialized_reader::{ReadOptionsBuilder, SerializedFileReader};
use tokio_util::sync::CancellationToken;

const QNAN: f64 = f64::NAN;
const PAYLOAD_NAN: f64 = f64::from_bits(0x7FF8_0000_0000_0001);
const NEG_NAN: f64 = f64::from_bits(0xFFF8_0000_0000_0000);

static PARQUET_PREDICATES: Mutex<Vec<Option<String>>> = Mutex::new(Vec::new());

fn build_recording_parquet_exec(
    plan: &ferrolap_storage_api::ScanPlan,
    table_schema: arrow::datatypes::SchemaRef,
    projection: Option<&[usize]>,
    df_predicate: Option<std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>>,
    limit: Option<usize>,
    runtime: &datafusion::execution::runtime_env::RuntimeEnv,
) -> datafusion::error::Result<std::sync::Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    PARQUET_PREDICATES
        .lock()
        .unwrap()
        .push(df_predicate.as_ref().map(|expr| expr.to_string()));
    build_parquet_exec(plan, table_schema, projection, df_predicate, limit, runtime)
}

fn take_predicates() -> Vec<Option<String>> {
    std::mem::take(&mut *PARQUET_PREDICATES.lock().unwrap())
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

struct Fixture {
    meta: Arc<dyn MetaStore>,
    catalog: MetaCatalogStore<dyn MetaStore>,
    format: ColumnarFormat,
    objects: Arc<dyn object_store::ObjectStore>,
    executor: Arc<DataFusionExecutor>,
}

impl Fixture {
    async fn new() -> Self {
        let objects: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let executor = Arc::new(DataFusionExecutor::new());
        let meta: Arc<dyn MetaStore> = Arc::new(MemMetaStore::new());
        let catalog = MetaCatalogStore::new(Arc::clone(&meta));
        let format = ColumnarFormat::new()
            .with_meta(Arc::clone(&meta))
            .with_write_options(
                ColumnarWriteOptions::default()
                    // 同一 row group 内要有多个带统计的浮点页。含 NULL 的
                    // 浮点列在 Parquet 59.3.3 会按 1024 行 mini-batch 物化定义
                    // 层级，九行一次写入往往只有一页。因此先写足够多的非空
                    // 行（一个 RG），NULL 行进下一个 RG；data_page_rows=1。
                    .write_buffer_size(1)
                    .max_row_group_rows(2048)
                    .data_page_rows(1),
            );
        let db = catalog.create_database("db").await.unwrap();
        let id = catalog.allocate_table_id().await.unwrap();
        let table = TableMeta::duplicate_column(
            id,
            db,
            "t",
            vec![
                col(1, "id", LogicalType::BigInt),
                col(2, "d", LogicalType::Float64),
            ],
        );
        let head = format.create(&table, Arc::clone(&objects)).await.unwrap();
        catalog
            .create_table(
                db,
                table.clone(),
                initial_head_extras(table.id, &head).unwrap(),
            )
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", table.columns[0].arrow_type(), true),
            Field::new("d", table.columns[1].arrow_type(), true),
        ]));
        let mut values: Vec<(i64, Option<f64>)> = vec![
            (1, Some(0.0)),
            (2, Some(-0.0)),
            (3, Some(f64::INFINITY)),
            (4, Some(f64::NEG_INFINITY)),
            (5, Some(QNAN)),
            (6, Some(PAYLOAD_NAN)),
            (7, Some(NEG_NAN)),
            (9, Some(1.0)),
        ];
        // 填满超过一个 mini-batch，促使同一 RG 的 d 列切出多个带统计的页。
        for i in 0..2040 {
            values.push((100 + i, Some(2.0)));
        }
        values.push((8, None));
        let batch = |rows: &[(i64, Option<f64>)]| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(
                        rows.iter().map(|(id, _)| Some(*id)).collect::<Vec<_>>(),
                    )) as ArrayRef,
                    Arc::new(Float64Array::from(
                        rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                    )) as ArrayRef,
                ],
            )
            .unwrap()
        };
        let handle = format.open(&table, Arc::clone(&objects)).unwrap();
        let mut writer = handle
            .writer(
                TxnId(1),
                WriteOptions {
                    expected_schema_version: 0,
                    source: WriteSource::Insert,
                    memory_quota: None,
                    deadline: None,
                },
            )
            .await
            .unwrap();
        writer.write(batch(&values)).await.unwrap();
        let pending = writer.finish().await.unwrap();
        let outcome = format
            .committer(Arc::clone(&objects))
            .unwrap()
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
        let fx = Self {
            meta,
            catalog,
            format,
            objects,
            executor,
        };
        fx.assert_d_column_has_multi_stat_pages().await;
        fx
    }

    async fn assert_d_column_has_multi_stat_pages(&self) {
        let mut listing = self.objects.list(None);
        let mut files = 0;
        let mut multi_page_rgs = 0;
        while let Some(meta) = listing.try_next().await.unwrap() {
            if !meta.location.as_ref().ends_with(".parquet") {
                continue;
            }
            files += 1;
            let bytes = self
                .objects
                .get(&meta.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            let options = ReadOptionsBuilder::new().with_page_index().build();
            let reader = SerializedFileReader::new_with_options(bytes, options).unwrap();
            let metadata = reader.metadata();
            let offset_index = metadata
                .offset_index()
                .expect("row group / 页裁剪需要 offset index");
            let column_index = metadata.column_index().expect("页统计需要 column index");
            let d_col = 1;
            for (rg, columns) in offset_index.iter().enumerate() {
                let pages = columns[d_col].page_locations().len();
                let index = column_index
                    .get(rg)
                    .and_then(|cols| cols.get(d_col))
                    .expect("d 列的 column index");
                assert!(
                    matches!(index, ColumnIndexMetaData::DOUBLE(_)),
                    "d 列应为 DOUBLE 页统计，实际为 {index:?}"
                );
                // ColumnIndexMetaData::NONE 也占一个槽位，必须按页检查真实 min/max。
                let with_minmax = f64::min_values_iter(index)
                    .zip(f64::max_values_iter(index))
                    .take(pages)
                    .filter(|(min, max)| min.is_some() && max.is_some())
                    .count();
                if pages > 1 && with_minmax >= 2 {
                    multi_page_rgs += 1;
                }
            }
        }
        assert!(files > 0, "应写出至少一个 Parquet 文件");
        assert!(
            multi_page_rgs > 0,
            "同一 row group 的 d 列必须有多个带统计的页"
        );
    }

    async fn ids(&self, filter: &str) -> Vec<i64> {
        let sql = format!("SELECT id FROM t WHERE {filter} ORDER BY id");
        let mut statements = parse_statements(&sql).unwrap();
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
            parquet_scan: Some(ParquetScan {
                build: build_recording_parquet_exec,
            }),
            snapshot_pins: None,
        };
        let (_, stream) = self
            .executor
            .execute_sql(*statement, ctx, Some("db"), source)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn ids_and_predicates(&self, filter: &str) -> (Vec<i64>, Vec<Option<String>>) {
        take_predicates();
        let ids = self.ids(filter).await;
        (ids, take_predicates())
    }
}

fn mentions_float_parquet_predicate(text: &str) -> bool {
    if text.contains("ferrolap_ieee") || text.to_lowercase().contains("isnan") {
        return true;
    }
    // 列引用形如 `d@1`；不要把 `id@0` 里的子串 `d@` 误判成浮点列。
    let bytes = text.as_bytes();
    for (i, window) in bytes.windows(2).enumerate() {
        if window == b"d@" {
            let starts_token =
                i == 0 || (!bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_');
            if starts_token {
                return true;
            }
        }
    }
    false
}

fn assert_no_float_in_parquet_predicate(predicates: &[Option<String>]) {
    for text in predicates.iter().flatten() {
        assert!(
            !mentions_float_parquet_predicate(text),
            "浮点比较不得交给 ParquetSource：{text}"
        );
    }
}

#[tokio::test]
async fn parquet_scan_uses_ieee_numeric_order_and_keeps_nan_pages() {
    let fx = Fixture::new().await;

    let (ids, predicates) = fx
        .ids_and_predicates("d > CAST('Infinity' AS DOUBLE)")
        .await;
    assert!(ids.is_empty(), "合入门禁：+NaN > +Inf 不得为 TRUE");
    assert!(
        !predicates.is_empty() && predicates.iter().all(|p| p.is_none()),
        "纯浮点比较不得交给 ParquetSource：{predicates:?}"
    );

    let (ids, predicates) = fx
        .ids_and_predicates("d < CAST('-Infinity' AS DOUBLE)")
        .await;
    assert!(ids.is_empty(), "合入门禁：-NaN < -Inf 不得为 TRUE");
    assert!(
        !predicates.is_empty() && predicates.iter().all(|p| p.is_none()),
        "{predicates:?}"
    );

    let (ids, predicates) = fx.ids_and_predicates("d = CAST('NaN' AS DOUBLE)").await;
    assert!(ids.is_empty(), "合入门禁：NaN = NaN 不得为 TRUE");
    assert!(
        !predicates.is_empty() && predicates.iter().all(|p| p.is_none()),
        "{predicates:?}"
    );

    assert_eq!(fx.ids("d = 0").await, vec![1, 2]);
    assert_eq!(fx.ids("d = CAST('Infinity' AS DOUBLE)").await, vec![3]);

    // 同一 RG 内 NaN 页与有限值页共存：<> 必须留下三种 NaN。若页统计按
    // totalOrder 把同载荷 NaN <> NaN 判为假并跳过该页，会丢 5。
    let (ids, predicates) = fx
        .ids_and_predicates("id <= 9 AND d <> CAST('NaN' AS DOUBLE)")
        .await;
    assert_eq!(ids, vec![1, 2, 3, 4, 5, 6, 7, 9]);
    assert!(
        predicates.iter().any(|p| p.is_some()),
        "整数合取项 id <= 9 应仍走 Parquet 统计裁剪：{predicates:?}"
    );
    assert_no_float_in_parquet_predicate(&predicates);
    assert_eq!(
        fx.ids("id <= 9 AND NOT (d = CAST('NaN' AS DOUBLE))").await,
        vec![1, 2, 3, 4, 5, 6, 7, 9]
    );
    let all_ne = fx.ids("d <> CAST('NaN' AS DOUBLE)").await;
    assert!(
        all_ne.contains(&5) && all_ne.contains(&6) && all_ne.contains(&7),
        "NaN 页不得被页统计跳过：{all_ne:?}"
    );
    assert_eq!(fx.ids("isnan(d)").await, vec![5, 6, 7]);

    // 整数合取项仍交给 ParquetSource，浮点合取项被剥掉。
    let (ids, predicates) = fx
        .ids_and_predicates("id = 9 AND d <> CAST('NaN' AS DOUBLE)")
        .await;
    assert_eq!(ids, vec![9]);
    assert!(
        !predicates.is_empty() && predicates.iter().any(|p| p.is_some()),
        "整数合取项应仍走 Parquet 统计裁剪：{predicates:?}"
    );
    assert_no_float_in_parquet_predicate(&predicates);
    assert!(
        predicates.iter().flatten().any(|text| {
            let trimmed = text.trim();
            (trimmed == "id@0 = 9" || trimmed == "id@0 = Int64(9)")
                && !mentions_float_parquet_predicate(trimmed)
        }),
        "交给 ParquetSource 的谓词应是完整的 id = 9 物理表达式：{predicates:?}"
    );

    let (ids, predicates) = fx.ids_and_predicates("id = 9").await;
    assert_eq!(ids, vec![9]);
    assert!(
        predicates.iter().any(|p| p.is_some()),
        "纯整数谓词应交给 ParquetSource：{predicates:?}"
    );
}
