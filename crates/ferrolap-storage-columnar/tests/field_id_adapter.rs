//! 列存扫描按 field id 对齐：缺列补 NULL；列名与 field id 不一致时按 id。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{Array, ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use ferrolap_storage_api::{
    FileColumnStats, PlannedFile, Precision, PruningMetrics, ScanPlan, TableScanStats,
};
use ferrolap_storage_columnar::{build_parquet_exec, storage_object_store_url};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_writer::ArrowWriter;

fn field(name: &str, data_type: DataType, nullable: bool, field_id: i32) -> Field {
    Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_owned(),
        field_id.to_string(),
    )]))
}

async fn write_parquet(
    store: &dyn ObjectStore,
    path: &str,
    schema: Arc<Schema>,
    columns: Vec<ArrayRef>,
) -> u64 {
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let mut buffer = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let size = buffer.len() as u64;
    store
        .put(&Path::from(path), PutPayload::from(buffer))
        .await
        .unwrap();
    size
}

async fn collect_scan(
    store: Arc<dyn ObjectStore>,
    plan: &ScanPlan,
    table_schema: Arc<Schema>,
) -> Vec<RecordBatch> {
    let runtime = Arc::new(RuntimeEnvBuilder::new().build().unwrap());
    runtime.register_object_store(storage_object_store_url().as_ref(), store);
    let exec =
        build_parquet_exec(plan, table_schema, None, None, None, runtime.as_ref()).unwrap();
    let ctx = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
    collect(exec, ctx.task_ctx()).await.unwrap()
}

fn single_file_plan(path: &str, size: u64, num_rows: u64) -> ScanPlan {
    ScanPlan {
        file_groups: vec![vec![PlannedFile {
            path: Path::from(path),
            size,
            last_modified: SystemTime::UNIX_EPOCH,
            footer_size_hint: 0,
            bucket_id: 0,
            stats: FileColumnStats {
                num_rows,
                columns: vec![],
            },
            row_groups: None,
        }]],
        statistics: TableScanStats {
            est_rows: Precision::Exact(num_rows),
            bytes: Precision::Exact(size),
            columns: vec![],
        },
        pruning: PruningMetrics::default(),
        pushdown: vec![],
        agg_result: None,
        output_order: None,
    }
}

#[tokio::test]
async fn build_parquet_exec_fills_missing_nullable_column_with_null() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let file_schema = Arc::new(Schema::new(vec![field("id", DataType::Int64, true, 1)]));
    let size = write_parquet(
        store.as_ref(),
        "seg.parquet",
        Arc::clone(&file_schema),
        vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)])) as ArrayRef],
    )
    .await;

    let table_schema = Arc::new(Schema::new(vec![
        field("id", DataType::Int64, true, 1),
        field("extra", DataType::Utf8, true, 2),
    ]));
    let plan = single_file_plan("seg.parquet", size, 2);
    let batches = collect_scan(store, &plan, table_schema).await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 2);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[1, 2]
    );
    let extra = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(Array::is_null(extra, 0) && Array::is_null(extra, 1));
}

#[tokio::test]
async fn build_parquet_exec_matches_by_field_id_not_name() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let file_schema = Arc::new(Schema::new(vec![
        field("old_id", DataType::Int64, true, 1),
        field("old_name", DataType::Utf8, true, 2),
    ]));
    let size = write_parquet(
        store.as_ref(),
        "renamed.parquet",
        Arc::clone(&file_schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(42)])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("alice")])) as ArrayRef,
        ],
    )
    .await;

    let table_schema = Arc::new(Schema::new(vec![
        field("id", DataType::Int64, true, 1),
        field("name", DataType::Utf8, true, 2),
    ]));
    let plan = single_file_plan("renamed.parquet", size, 1);
    let batches = collect_scan(store, &plan, table_schema).await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.schema().field(0).name(), "id");
    assert_eq!(batch.schema().field(1).name(), "name");
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        42
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "alice"
    );
}

#[tokio::test]
async fn build_parquet_exec_without_field_ids_matches_by_name() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let file_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let size = write_parquet(
        store.as_ref(),
        "legacy.parquet",
        Arc::clone(&file_schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(9)])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("bob")])) as ArrayRef,
        ],
    )
    .await;

    let table_schema = Arc::new(Schema::new(vec![
        field("id", DataType::Int64, true, 1),
        field("name", DataType::Utf8, true, 2),
    ]));
    let plan = single_file_plan("legacy.parquet", size, 1);
    let batches = collect_scan(store, &plan, table_schema).await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        9
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "bob"
    );
}
