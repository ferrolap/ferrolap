//! 门禁 A：列存 Parquet 扫描路径上的 FLOAT/DOUBLE IEEE 数值序。
//!
//! 把多种 NaN 与有限值写进不同 row group，经 `build_parquet_exec` 查询。
//! 页 / row group 统计若仍按 Arrow totalOrder 跳过，`NaN <> x` 会丢行；
//! 对齐后应由残余 Filter 按数值序得到正确结果（浮点比较不用于 Parquet 统计裁剪）。

use std::sync::Arc;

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
use object_store::memory::InMemory;
use tokio_util::sync::CancellationToken;

const QNAN: f64 = f64::NAN;
const PAYLOAD_NAN: f64 = f64::from_bits(0x7FF8_0000_0000_0001);
const NEG_NAN: f64 = f64::from_bits(0xFFF8_0000_0000_0000);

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
                    .max_row_group_rows(1)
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
        let values: Vec<(i64, Option<f64>)> = vec![
            (1, Some(0.0)),
            (2, Some(-0.0)),
            (3, Some(f64::INFINITY)),
            (4, Some(f64::NEG_INFINITY)),
            (5, Some(QNAN)),
            (6, Some(PAYLOAD_NAN)),
            (7, Some(NEG_NAN)),
            (8, None),
            (9, Some(1.0)),
        ];
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(
                    values.iter().map(|(id, _)| Some(*id)).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Float64Array::from(
                    values.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )) as ArrayRef,
            ],
        )
        .unwrap();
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
        writer.write(batch).await.unwrap();
        let pending = writer.finish().await.unwrap();
        let outcome = format
            .committer(Arc::clone(&objects))
            .unwrap()
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap();
        assert!(matches!(outcome, CommitOutcome::Committed(_)));
        Self {
            meta,
            catalog,
            format,
            objects,
            executor,
        }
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
                build: build_parquet_exec,
            }),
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
}

#[tokio::test]
async fn parquet_scan_uses_ieee_numeric_order_and_does_not_skip_nan_row_groups() {
    let fx = Fixture::new().await;
    assert!(
        fx.ids("d > CAST('Infinity' AS DOUBLE)").await.is_empty(),
        "合入门禁：+NaN > +Inf 不得为 TRUE"
    );
    assert!(
        fx.ids("d < CAST('-Infinity' AS DOUBLE)").await.is_empty(),
        "合入门禁：-NaN < -Inf 不得为 TRUE"
    );
    assert!(
        fx.ids("d = CAST('NaN' AS DOUBLE)").await.is_empty(),
        "合入门禁：NaN = NaN 不得为 TRUE"
    );
    assert_eq!(fx.ids("d = 0").await, vec![1, 2]);
    assert_eq!(fx.ids("d = CAST('Infinity' AS DOUBLE)").await, vec![3]);
    // 三种 NaN 行对 <> 都必须留下；若 row group 按 totalOrder 把 NaN <> NaN 判为假并跳过，会丢 5/6/7。
    assert_eq!(
        fx.ids("d <> CAST('NaN' AS DOUBLE)").await,
        vec![1, 2, 3, 4, 5, 6, 7, 9]
    );
    assert_eq!(
        fx.ids("NOT (d = CAST('NaN' AS DOUBLE))").await,
        vec![1, 2, 3, 4, 5, 6, 7, 9]
    );
    assert_eq!(fx.ids("isnan(d)").await, vec![5, 6, 7]);
}
