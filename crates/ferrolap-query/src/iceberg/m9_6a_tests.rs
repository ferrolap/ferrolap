//! M9-6A: Iceberg lazy streaming execution, Parquet column projection pushdown,
//! conservative row-group statistics pushdown, position-delete row offsets, and limit early stop.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, BinaryArray, Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array,
    StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::logical_expr::{col, lit};
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use ferrolap_common::ErrorKind;
use parquet::arrow::ArrowWriter;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::{EnabledStatistics, WriterProperties};

use super::fake_s3::FakeS3;
use super::provider::IcebergTableProvider;
use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, load_external_table, write_manifest_avro, write_manifest_list_avro,
};

fn tmp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ferrolap-m9-6a-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn uri(path: &Path) -> String {
    format!("file://{}", path.display())
}

fn fid(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
    Field::new(name, dt, nullable).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_owned(),
        id.to_string(),
    )]))
}

fn write_parquet_rgs(path: &Path, batches: &[RecordBatch], props: Option<WriterProperties>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batches[0].schema(), props).unwrap();
    for batch in batches {
        writer.write(batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
}

fn parquet_rgs_bytes(batches: &[RecordBatch], props: Option<WriterProperties>) -> Vec<u8> {
    let mut buf = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, batches[0].schema(), props).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
    }
    buf
}

fn data_entry(path: &str, records: i64, seq: i64) -> ManifestEntryWrite {
    ManifestEntryWrite {
        status: 1,
        sequence_number: Some(seq),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path: path.to_owned(),
            file_format: IcebergFileFormat::Parquet,
            record_count: records,
            file_size_in_bytes: 1024,
            sequence_number: seq,
            equality_ids: Vec::new(),
            partition: BTreeMap::new(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        },
    }
}

fn pos_delete_entry(path: &str, records: i64, seq: i64) -> ManifestEntryWrite {
    ManifestEntryWrite {
        status: 1,
        sequence_number: Some(seq),
        file: DataFileEntry {
            content: DataFileContent::PositionDeletes,
            file_path: path.to_owned(),
            file_format: IcebergFileFormat::Parquet,
            record_count: records,
            file_size_in_bytes: 512,
            sequence_number: seq,
            equality_ids: Vec::new(),
            partition: BTreeMap::new(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        },
    }
}

fn eq_delete_entry(path: &str, records: i64, seq: i64, eq_ids: Vec<i32>) -> ManifestEntryWrite {
    ManifestEntryWrite {
        status: 1,
        sequence_number: Some(seq),
        file: DataFileEntry {
            content: DataFileContent::EqualityDeletes,
            file_path: path.to_owned(),
            file_format: IcebergFileFormat::Parquet,
            record_count: records,
            file_size_in_bytes: 512,
            sequence_number: seq,
            equality_ids: eq_ids,
            partition: BTreeMap::new(),
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        },
    }
}

fn write_table_manifests(
    table_dir: &Path,
    schema_fields_json: &str,
    data_entries: &[ManifestEntryWrite],
    delete_entries: &[ManifestEntryWrite],
) {
    let meta_dir = table_dir.join("metadata");
    fs::create_dir_all(&meta_dir).unwrap();

    let mut manifests = Vec::new();

    let data_manifest_bytes = write_manifest_avro(data_entries).unwrap();
    let data_manifest_path = meta_dir.join("m-data.avro");
    fs::write(&data_manifest_path, &data_manifest_bytes).unwrap();
    manifests.push(ManifestFileEntry {
        manifest_path: uri(&data_manifest_path),
        manifest_length: data_manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: None,
        added_files_count: Some(data_entries.len() as i32),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    });

    if !delete_entries.is_empty() {
        let del_manifest_bytes = write_manifest_avro(delete_entries).unwrap();
        let del_manifest_path = meta_dir.join("m-del.avro");
        fs::write(&del_manifest_path, &del_manifest_bytes).unwrap();
        manifests.push(ManifestFileEntry {
            manifest_path: uri(&del_manifest_path),
            manifest_length: del_manifest_bytes.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Deletes,
            sequence_number: 2,
            min_sequence_number: 2,
            added_snapshot_id: None,
            added_files_count: Some(delete_entries.len() as i32),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        });
    }

    let list_bytes = write_manifest_list_avro(&manifests).unwrap();
    let list_path = meta_dir.join("snap-10-list.avro");
    fs::write(&list_path, &list_bytes).unwrap();

    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "m9-6a-test",
          "location": "{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [{schema_fields_json}]}}],
          "default-spec-id": 0,
          "partition-specs": [{{"spec-id": 0, "fields": []}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{}", "schema-id": 0}}]
        }}"#,
        uri(table_dir),
        uri(&list_path),
    );
    fs::write(meta_dir.join("v1.metadata.json"), metadata).unwrap();
}

async fn local_provider(warehouse: &Path, ns: &str, table: &str) -> Arc<dyn TableProvider> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut props = BTreeMap::new();
    props.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    props.insert("warehouse".to_owned(), uri(warehouse));
    catalog
        .create_external_catalog("ext", ExternalCatalogKind::IcebergFilesystem, props)
        .await
        .unwrap();
    load_external_table(catalog.as_ref(), "ext", ns, table)
        .await
        .unwrap()
}

fn assert_ferrolap_err_kind(err: &datafusion::common::DataFusionError, expected: ErrorKind) {
    let root = err.find_root();
    match root {
        datafusion::common::DataFusionError::External(boxed) => {
            let fe = boxed
                .downcast_ref::<ferrolap_common::Error>()
                .expect("expected ferrolap_common::Error");
            assert_eq!(fe.kind(), &expected, "unexpected ErrorKind for error: {fe}");
        }
        other => {
            panic!("expected DataFusionError::External(ferrolap_common::Error), got: {other:?}")
        }
    }
}

fn iceberg_provider(provider: &Arc<dyn TableProvider>) -> &IcebergTableProvider {
    (provider.as_ref() as &dyn std::any::Any)
        .downcast_ref::<IcebergTableProvider>()
        .expect("IcebergTableProvider")
}

async fn query_i64_col(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for b in batches {
        let arr = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..arr.len() {
            out.push(arr.value(i));
        }
    }
    out
}

async fn query_str_col(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for b in batches {
        let arr = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..arr.len() {
            out.push(arr.value(i).to_owned());
        }
    }
    out
}

#[tokio::test]
async fn m9_6a_wide_table_projection_pushdown_with_schema_evolution() {
    let wh = tmp_dir("wide-proj");
    let table_dir = wh.join("ns").join("t");
    let data_path = table_dir.join("data").join("part-0.parquet");

    // File has 4 physical columns:
    // id=1 (Int32 -> promoted to Int64), id=2 (old_name -> renamed_col),
    // id=4 (payload_a), id=5 (payload_b NOT NULL).
    // Table also adds id=3 (added_default_col, NOT NULL, initial-default=42).
    let file_schema = Arc::new(Schema::new(vec![
        fid("c1", DataType::Int32, false, 1),
        fid("old_name", DataType::Utf8, true, 2),
        fid("payload_a", DataType::Utf8, true, 4),
        fid("payload_b", DataType::Float64, false, 5),
    ]));
    let batch = RecordBatch::try_new(
        file_schema,
        vec![
            Arc::new(Int32Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
            Arc::new(StringArray::from(vec!["p1", "p2", "p3"])),
            Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&data_path, &[batch], None);

    let fields_json = r#"
      {"id": 1, "name": "c1", "required": true, "type": "long"},
      {"id": 2, "name": "renamed_col", "required": false, "type": "string"},
      {"id": 3, "name": "added_default_col", "required": true, "type": "int", "initial-default": 42},
      {"id": 4, "name": "payload_a", "required": false, "type": "string"},
      {"id": 5, "name": "payload_b", "required": true, "type": "double"}
    "#;
    write_table_manifests(
        &table_dir,
        fields_json,
        &[data_entry(&uri(&data_path), 3, 1)],
        &[],
    );

    let provider = local_provider(&wh, "ns", "t").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    // 1. Project only c1 (promoted Int32 -> Int64); non-nullable unprojected cols must not error.
    let vals = query_i64_col(&ctx, "SELECT c1 FROM t ORDER BY c1").await;
    assert_eq!(vals, vec![10, 20, 30]);
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.physical_columns_total, 4);
    assert_eq!(m.physical_columns_decoded, 1);

    // 2. Project only added_default_col (missing from file) -> 0 physical columns decoded!
    let batches = ctx
        .sql("SELECT added_default_col FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut defaults = Vec::new();
    for b in batches {
        let arr = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        for i in 0..arr.len() {
            defaults.push(arr.value(i));
        }
    }
    assert_eq!(defaults, vec![42, 42, 42]);
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.physical_columns_decoded, 0);

    // 3. Project renamed_col + c1 -> 2 physical columns decoded, matches full scan.
    let full = ctx
        .sql("SELECT c1, renamed_col, added_default_col, payload_a, payload_b FROM t ORDER BY c1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(full[0].num_columns(), 5);
    assert_eq!(full[0].num_rows(), 3);
    assert_eq!(
        iceberg_provider(&provider)
            .last_scan_metrics()
            .physical_columns_decoded,
        4
    );

    let names = query_str_col(&ctx, "SELECT renamed_col FROM t ORDER BY c1").await;
    assert_eq!(names, vec!["alpha", "beta", "gamma"]);
    assert_eq!(
        iceberg_provider(&provider)
            .last_scan_metrics()
            .physical_columns_decoded,
        2
    );

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_projection_with_equality_delete_keeps_key_column_internally() {
    let wh = tmp_dir("proj-eq-del");
    let table_dir = wh.join("ns").join("t");
    let data_path = table_dir.join("data").join("part-0.parquet");
    let del_path = table_dir.join("data").join("eq-del.parquet");

    let file_schema = Arc::new(Schema::new(vec![
        fid("k", DataType::Int64, false, 1),
        fid("v", DataType::Utf8, true, 2),
        fid("extra", DataType::Int32, false, 3),
    ]));
    let batch = RecordBatch::try_new(
        file_schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec!["keep1", "drop2", "keep3"])),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&data_path, &[batch], None);

    let eq_schema = Arc::new(Schema::new(vec![fid("k", DataType::Int64, false, 1)]));
    let eq_batch =
        RecordBatch::try_new(eq_schema, vec![Arc::new(Int64Array::from(vec![20]))]).unwrap();
    write_parquet_rgs(&del_path, &[eq_batch], None);

    let fields_json = r#"
      {"id": 1, "name": "k", "required": true, "type": "long"},
      {"id": 2, "name": "v", "required": false, "type": "string"},
      {"id": 3, "name": "extra", "required": true, "type": "int"}
    "#;
    write_table_manifests(
        &table_dir,
        fields_json,
        &[data_entry(&uri(&data_path), 3, 1)],
        &[eq_delete_entry(&uri(&del_path), 1, 2, vec![1])],
    );

    let provider = local_provider(&wh, "ns", "t").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    // SELECT v omits k and extra; k must still be decoded for equality delete, extra must be skipped.
    let batches = ctx
        .sql("SELECT v FROM t ORDER BY v")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_columns(), 1);
    let arr = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let vals: Vec<&str> = (0..arr.len()).map(|i| arr.value(i)).collect();
    assert_eq!(vals, vec!["keep1", "keep3"]);

    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.physical_columns_total, 3);
    assert_eq!(m.physical_columns_decoded, 2); // v + k (extra skipped)

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_m9_4a_validation_not_bypassed_by_projection() {
    let wh = tmp_dir("m94a-no-bypass");
    let fields_json = r#"
      {"id": 1, "name": "id", "required": true, "type": "long"},
      {"id": 2, "name": "name", "required": false, "type": "string"},
      {"id": 3, "name": "added", "required": false, "type": "int", "initial-default": 7}
    "#;

    // Case A: Partial field id (id has field_id=1, name has no field_id).
    let partial_dir = wh.join("ns").join("partial");
    let partial_data = partial_dir.join("data").join("part-0.parquet");
    let partial_schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        Field::new("name", DataType::Utf8, true),
    ]));
    let partial_batch = RecordBatch::try_new(
        partial_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&partial_data, &[partial_batch], None);
    write_table_manifests(
        &partial_dir,
        fields_json,
        &[data_entry(&uri(&partial_data), 2, 1)],
        &[],
    );

    let p_partial = local_provider(&wh, "ns", "partial").await;
    let ctx = SessionContext::new();
    ctx.register_table("partial", p_partial).unwrap();

    for sql in ["SELECT id FROM partial", "SELECT added FROM partial"] {
        let err = ctx.sql(sql).await.unwrap().collect().await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("has field ids on only some columns"),
            "expected partial field-id Unsupported for '{sql}', got: {msg}"
        );
        assert_ferrolap_err_kind(&err, ErrorKind::Unsupported);
    }

    // Case B: No field ids and no schema.name-mapping.default.
    let noid_dir = wh.join("ns").join("noid");
    let noid_data = noid_dir.join("data").join("part-0.parquet");
    let noid_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let noid_batch = RecordBatch::try_new(
        noid_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&noid_data, &[noid_batch], None);
    write_table_manifests(
        &noid_dir,
        fields_json,
        &[data_entry(&uri(&noid_data), 2, 1)],
        &[],
    );

    let p_noid = local_provider(&wh, "ns", "noid").await;
    ctx.register_table("noid", p_noid).unwrap();

    for sql in ["SELECT id FROM noid", "SELECT added FROM noid"] {
        let err = ctx.sql(sql).await.unwrap().collect().await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("has no field ids and the table has no schema.name-mapping.default"),
            "expected missing name-mapping Unsupported for '{sql}', got: {msg}"
        );
        assert_ferrolap_err_kind(&err, ErrorKind::Unsupported);
    }

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_row_group_pruning_and_null_and_missing_stats() {
    let wh = tmp_dir("rg-prune");
    let fields_json = r#"
      {"id": 1, "name": "id", "required": true, "type": "long"},
      {"id": 2, "name": "tag", "required": false, "type": "string"}
    "#;
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("tag", DataType::Utf8, true, 2),
    ]));
    let rg0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![None::<&str>, None, None])),
        ],
    )
    .unwrap();
    let rg1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 11, 12])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), Some("c")])),
        ],
    )
    .unwrap();
    let rg2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![20, 21, 22])),
            Arc::new(StringArray::from(vec![Some("d"), None, Some("e")])),
        ],
    )
    .unwrap();
    let rg3 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![30, 31, 32])),
            Arc::new(StringArray::from(vec![Some("f"), Some("g"), Some("h")])),
        ],
    )
    .unwrap();

    // Table with statistics enabled.
    let table_dir = wh.join("ns").join("with_stats");
    let data_path = table_dir.join("data").join("part-0.parquet");
    write_parquet_rgs(
        &data_path,
        &[rg0.clone(), rg1.clone(), rg2.clone(), rg3.clone()],
        None,
    );
    write_table_manifests(
        &table_dir,
        fields_json,
        &[data_entry(&uri(&data_path), 12, 1)],
        &[],
    );

    let provider = local_provider(&wh, "ns", "with_stats").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE id = 11").await,
        vec![11]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_total, 4);
    assert_eq!(m.row_groups_pruned, 3);
    assert_eq!(m.row_groups_kept, 1);

    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE id > 21 ORDER BY id").await,
        vec![22, 30, 31, 32]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 2);

    // IS NULL skips RG 1 and RG 3 (null_count == 0).
    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE tag IS NULL ORDER BY id").await,
        vec![1, 2, 3, 21]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 2);

    // IS NOT NULL skips RG 0 (all rows null).
    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE tag IS NOT NULL ORDER BY id").await,
        vec![10, 11, 12, 20, 22, 30, 31, 32]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 1);
    assert_eq!(m.row_groups_kept, 3);

    // Table with statistics disabled: conservatively keeps all 4 row groups.
    let no_stats_dir = wh.join("ns").join("no_stats");
    let no_stats_path = no_stats_dir.join("data").join("part-0.parquet");
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::None)
        .build();
    write_parquet_rgs(&no_stats_path, &[rg0, rg1, rg2, rg3], Some(props));
    write_table_manifests(
        &no_stats_dir,
        fields_json,
        &[data_entry(&uri(&no_stats_path), 12, 1)],
        &[],
    );

    let p_nostats = local_provider(&wh, "ns", "no_stats").await;
    ctx.register_table("t_nostats", Arc::clone(&p_nostats))
        .unwrap();
    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t_nostats WHERE id = 11").await,
        vec![11]
    );
    let m = iceberg_provider(&p_nostats).last_scan_metrics();
    assert_eq!(m.row_groups_total, 4);
    assert_eq!(m.row_groups_pruned, 0);
    assert_eq!(m.row_groups_kept, 4);

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_type_promotion_rg_pruning_rules() {
    let wh = tmp_dir("promo-rg");
    let table_dir = wh.join("ns").join("t");
    let data_path = table_dir.join("data").join("part-0.parquet");

    // Physical: Int32, Float32, Decimal128(5, 2)
    // Table:    Int64, Float64, Decimal128(10, 2)
    let file_schema = Arc::new(Schema::new(vec![
        fid("i_col", DataType::Int32, false, 1),
        fid("f_col", DataType::Float32, false, 2),
        fid("d_col", DataType::Decimal128(5, 2), false, 3),
    ]));
    let rg0 = RecordBatch::try_new(
        Arc::clone(&file_schema),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            Arc::new(Float32Array::from(vec![1.5, 2.5, 3.5])),
            Arc::new(
                Decimal128Array::from(vec![150, 250, 350])
                    .with_precision_and_scale(5, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let rg1 = RecordBatch::try_new(
        Arc::clone(&file_schema),
        vec![
            Arc::new(Int32Array::from(vec![100, 200, 300])),
            Arc::new(Float32Array::from(vec![10.5, 20.5, 30.5])),
            Arc::new(
                Decimal128Array::from(vec![1050, 2050, 3050])
                    .with_precision_and_scale(5, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    write_parquet_rgs(&data_path, &[rg0, rg1], None);

    let fields_json = r#"
      {"id": 1, "name": "i_col", "required": true, "type": "long"},
      {"id": 2, "name": "f_col", "required": true, "type": "double"},
      {"id": 3, "name": "d_col", "required": true, "type": {"type": "decimal", "precision": 10, "scale": 2}}
    "#;
    write_table_manifests(
        &table_dir,
        fields_json,
        &[data_entry(&uri(&data_path), 6, 1)],
        &[],
    );

    let provider = local_provider(&wh, "ns", "t").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    // 1. int -> long: allowed to prune!
    assert_eq!(
        query_i64_col(&ctx, "SELECT i_col FROM t WHERE i_col = 200").await,
        vec![200]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_total, 2);
    assert_eq!(m.row_groups_pruned, 1);
    assert_eq!(m.row_groups_kept, 1);

    // 2. float -> double: conservatively keep all RGs!
    assert_eq!(
        query_i64_col(&ctx, "SELECT i_col FROM t WHERE f_col = 20.5").await,
        vec![200]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 0);
    assert_eq!(m.row_groups_kept, 2);

    // 3. decimal precision widening: conservatively keep all RGs!
    assert_eq!(
        query_i64_col(
            &ctx,
            "SELECT i_col FROM t WHERE d_col = CAST(20.50 AS DECIMAL(10, 2))"
        )
        .await,
        vec![200]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 0);
    assert_eq!(m.row_groups_kept, 2);

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_nan_and_truncated_string_binary_stats() {
    let wh = tmp_dir("nan-trunc");
    let table_dir = wh.join("ns").join("t");
    let data_path = table_dir.join("data").join("part-0.parquet");

    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("v", DataType::Float64, false, 2),
        fid("s", DataType::Utf8, false, 3),
        fid("b", DataType::Binary, false, 4),
    ]));
    let rg0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Float64Array::from(vec![1.0, 2.0])),
            Arc::new(StringArray::from(vec!["aaaa_001", "aaaa_002"])),
            Arc::new(BinaryArray::from_vec(vec![b"aaaa_001", b"aaaa_002"])),
        ],
    )
    .unwrap();
    let rg1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![3, 4])),
            Arc::new(Float64Array::from(vec![f64::NAN, f64::NAN])),
            Arc::new(StringArray::from(vec!["mmmm_001", "mmmm_002"])),
            Arc::new(BinaryArray::from_vec(vec![b"mmmm_001", b"mmmm_002"])),
        ],
    )
    .unwrap();
    let rg2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![5, 6])),
            Arc::new(Float64Array::from(vec![100.0, 101.0])),
            Arc::new(StringArray::from(vec!["zzzz_001", "zzzz_002"])),
            Arc::new(BinaryArray::from_vec(vec![b"zzzz_001", b"zzzz_002"])),
        ],
    )
    .unwrap();

    // Truncate string/binary statistics to 4 bytes so min_is_exact / max_is_exact are false.
    let props = WriterProperties::builder()
        .set_statistics_truncate_length(Some(4))
        .build();
    write_parquet_rgs(&data_path, &[rg0, rg1, rg2], Some(props));

    // Confirm the Parquet file actually has truncated (non-exact) string stats on RG 0.
    {
        let f = fs::File::open(&data_path).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(f).unwrap();
        let s_stats = builder
            .metadata()
            .row_group(0)
            .column(2)
            .statistics()
            .unwrap();
        assert!(!s_stats.min_is_exact() || !s_stats.max_is_exact());
    }

    let fields_json = r#"
      {"id": 1, "name": "id", "required": true, "type": "long"},
      {"id": 2, "name": "v", "required": true, "type": "double"},
      {"id": 3, "name": "s", "required": true, "type": "string"},
      {"id": 4, "name": "b", "required": true, "type": "binary"}
    "#;
    write_table_manifests(
        &table_dir,
        fields_json,
        &[data_entry(&uri(&data_path), 6, 1)],
        &[],
    );

    let provider = local_provider(&wh, "ns", "t").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    // 1. NaN literal in predicate -> conservatively keeps all 3 RGs.
    let df = ctx
        .table("t")
        .await
        .unwrap()
        .filter(col("v").eq(lit(f64::NAN)))
        .unwrap();
    let _ = df.collect().await.unwrap();
    assert_eq!(
        iceberg_provider(&provider)
            .last_scan_metrics()
            .row_groups_pruned,
        0
    );

    // 2. Normal float predicate: RG 0 and RG 2 pruned, RG 1 (NaN min/max or missing) conservatively kept.
    let res = query_i64_col(&ctx, "SELECT id FROM t WHERE v = 50.0").await;
    assert!(res.is_empty());
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 1);

    // 3. Truncated string stats: disjoint RGs skipped, matching RG kept with zero false skips.
    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE s = 'mmmm_001'").await,
        vec![3]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 1);

    // Boundary on truncated min ('aaaa'): s <= 'aaaa' and s < 'aaaa' conservatively keep RG 0 (never treat truncated bound as exact equality), and return exact empty result.
    assert!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE s < 'aaaa'")
            .await
            .is_empty()
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2); // RG 1 and RG 2 strictly > 'aaaa'; RG 0 conservatively kept at truncated boundary
    assert_eq!(m.row_groups_kept, 1);

    // Boundary on truncated min ('aaaa'): s >= 'aaaa' keeps RG 0 (and RG 1, 2).
    assert_eq!(
        query_i64_col(&ctx, "SELECT id FROM t WHERE s = 'aaaa_001'").await,
        vec![1]
    );
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 1);

    // Truncated binary stats via DataFrame filter: disjoint RGs skipped, matching RG kept.
    let bin_batches = ctx
        .table("t")
        .await
        .unwrap()
        .filter(col("b").eq(lit(b"mmmm_002".to_vec())))
        .unwrap()
        .select(vec![col("id")])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let bin_ids: Vec<i64> = bin_batches
        .iter()
        .flat_map(|b| {
            let a = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..a.len()).map(|i| a.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(bin_ids, vec![4]);
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 1);

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_position_delete_with_row_group_pruning() {
    let wh = tmp_dir("pos-del-rg");
    let fields_json = r#"{"id": 1, "name": "id", "required": true, "type": "long"}"#;
    let schema = Arc::new(Schema::new(vec![fid("id", DataType::Int64, false, 1)]));

    let rgs = vec![
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap(),
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![101, 102, 103, 104]))],
        )
        .unwrap(),
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![201, 202, 203, 204]))],
        )
        .unwrap(),
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![301, 302, 303, 304]))],
        )
        .unwrap(),
    ];

    // Scenario 1: Position deletes in RG 0 (pos 1 -> id 2), RG 2 (pos 9 -> id 202), RG 3 (pos 14 -> id 303).
    let t1_dir = wh.join("ns").join("t1");
    let data1 = t1_dir.join("data").join("part-0.parquet");
    let del1 = t1_dir.join("data").join("pos-del.parquet");
    write_parquet_rgs(&data1, &rgs, None);

    let pos_schema = Arc::new(Schema::new(vec![
        fid("file_path", DataType::Utf8, false, 2147483546),
        fid("pos", DataType::Int64, false, 2147483545),
    ]));
    let d_uri = uri(&data1);
    let pos_batch = RecordBatch::try_new(
        Arc::clone(&pos_schema),
        vec![
            Arc::new(StringArray::from(vec![
                d_uri.as_str(),
                d_uri.as_str(),
                d_uri.as_str(),
            ])),
            Arc::new(Int64Array::from(vec![1, 9, 14])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&del1, &[pos_batch], None);
    write_table_manifests(
        &t1_dir,
        fields_json,
        &[data_entry(&d_uri, 16, 1)],
        &[pos_delete_entry(&uri(&del1), 3, 2)],
    );

    let p1 = local_provider(&wh, "ns", "t1").await;
    let ctx = SessionContext::new();
    ctx.register_table("t1", Arc::clone(&p1)).unwrap();

    // Baseline without WHERE:
    let full = query_i64_col(&ctx, "SELECT id FROM t1 ORDER BY id").await;
    assert_eq!(
        full,
        vec![1, 3, 4, 101, 102, 103, 104, 201, 203, 204, 301, 302, 304]
    );

    // WHERE id >= 200 skips RG 0 and RG 1; offsets for RG 2 (8) and RG 3 (12) must remain exact!
    let pruned_200 = query_i64_col(&ctx, "SELECT id FROM t1 WHERE id >= 200 ORDER BY id").await;
    assert_eq!(pruned_200, vec![201, 203, 204, 301, 302, 304]);
    let m = iceberg_provider(&p1).last_scan_metrics();
    assert_eq!(m.row_groups_total, 4);
    assert_eq!(m.row_groups_pruned, 2);
    assert_eq!(m.row_groups_kept, 2);

    // WHERE id >= 300 skips RG 0, 1, 2; RG 3 starts at offset 12 so pos 14 (id 303) is deleted!
    let pruned_300 = query_i64_col(&ctx, "SELECT id FROM t1 WHERE id >= 300 ORDER BY id").await;
    assert_eq!(pruned_300, vec![301, 302, 304]);
    assert_eq!(
        iceberg_provider(&p1).last_scan_metrics().row_groups_pruned,
        3
    );

    // Scenario 2: Position delete ONLY in earlier RG 0 (pos 1 -> id 2), later RGs kept -> no wrong deletes in RG 2/3!
    let t2_dir = wh.join("ns").join("t2");
    let data2 = t2_dir.join("data").join("part-0.parquet");
    let del2 = t2_dir.join("data").join("pos-del.parquet");
    write_parquet_rgs(&data2, &rgs, None);
    let d2_uri = uri(&data2);
    let pos_batch2 = RecordBatch::try_new(
        pos_schema,
        vec![
            Arc::new(StringArray::from(vec![d2_uri.as_str()])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&del2, &[pos_batch2], None);
    write_table_manifests(
        &t2_dir,
        fields_json,
        &[data_entry(&d2_uri, 16, 1)],
        &[pos_delete_entry(&uri(&del2), 1, 2)],
    );

    let p2 = local_provider(&wh, "ns", "t2").await;
    ctx.register_table("t2", Arc::clone(&p2)).unwrap();
    let kept_later = query_i64_col(&ctx, "SELECT id FROM t2 WHERE id >= 200 ORDER BY id").await;
    assert_eq!(kept_later, vec![201, 202, 203, 204, 301, 302, 303, 304]);
    assert_eq!(
        iceberg_provider(&p2).last_scan_metrics().row_groups_pruned,
        2
    );

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_limit_early_stop_and_position_delete_interaction() {
    let wh = tmp_dir("limit-early");
    let table_dir = wh.join("ns").join("t");
    let fields_json = r#"{"id": 1, "name": "id", "required": true, "type": "long"}"#;
    let schema = Arc::new(Schema::new(vec![fid("id", DataType::Int64, false, 1)]));

    // 3 files, each with 3 row groups of 4 rows = 36 rows total.
    let mut data_entries = Vec::new();
    let mut file_uris = Vec::new();
    for f_idx in 0..3i64 {
        let path = table_dir.join("data").join(format!("part-{f_idx}.parquet"));
        let base = f_idx * 100;
        let rgs = vec![
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![
                    base + 1,
                    base + 2,
                    base + 3,
                    base + 4,
                ]))],
            )
            .unwrap(),
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![
                    base + 11,
                    base + 12,
                    base + 13,
                    base + 14,
                ]))],
            )
            .unwrap(),
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![
                    base + 21,
                    base + 22,
                    base + 23,
                    base + 24,
                ]))],
            )
            .unwrap(),
        ];
        write_parquet_rgs(&path, &rgs, None);
        let u = uri(&path);
        data_entries.push(data_entry(&u, 12, 1));
        file_uris.push(u);
    }

    // Delete pos 0, 2 (RG 0: id 1, 3) and pos 5 (RG 1: id 12) in file 0.
    let del_path = table_dir.join("data").join("pos-del.parquet");
    let pos_schema = Arc::new(Schema::new(vec![
        fid("file_path", DataType::Utf8, false, 2147483546),
        fid("pos", DataType::Int64, false, 2147483545),
    ]));
    let pos_batch = RecordBatch::try_new(
        pos_schema,
        vec![
            Arc::new(StringArray::from(vec![
                file_uris[0].as_str(),
                file_uris[0].as_str(),
                file_uris[0].as_str(),
            ])),
            Arc::new(Int64Array::from(vec![0, 2, 5])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&del_path, &[pos_batch], None);
    write_table_manifests(
        &table_dir,
        fields_json,
        &data_entries,
        &[pos_delete_entry(&uri(&del_path), 3, 2)],
    );

    let provider = local_provider(&wh, "ns", "t").await;
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    // Full query order (deterministic sequential stream):
    let full = query_i64_col(&ctx, "SELECT id FROM t").await;
    assert_eq!(full.len(), 33);

    // 1. LIMIT 5 without WHERE: matches first 5 rows of full query AND stops early in file 0!
    let limited = query_i64_col(&ctx, "SELECT id FROM t LIMIT 5").await;
    assert_eq!(limited, full[..5].to_vec());
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(
        m.data_files_opened, 1,
        "should not open files 1 and 2 on LIMIT 5"
    );
    assert_eq!(
        m.rows_decoded, 8,
        "should only decode RG 0 + RG 1 of file 0 (8 rows)"
    );

    // 2. WHERE + LIMIT 5: must NOT early-stop in scan before FilterExec; returns exact 5 rows.
    let filtered_limit = query_i64_col(&ctx, "SELECT id FROM t WHERE id >= 200 LIMIT 5").await;
    assert_eq!(filtered_limit.len(), 5);
    assert!(filtered_limit.iter().all(|&v| v >= 200));

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_error_timing_explain_succeeds_select_fails() {
    let wh = tmp_dir("err-timing");
    let fields_json = r#"{"id": 1, "name": "id", "required": true, "type": "long"}"#;

    // Corrupt Parquet file.
    let table_dir = wh.join("ns").join("corrupt");
    let data_path = table_dir.join("data").join("bad.parquet");
    fs::create_dir_all(data_path.parent().unwrap()).unwrap();
    fs::write(&data_path, b"not a valid parquet file").unwrap();
    write_table_manifests(
        &table_dir,
        fields_json,
        &[data_entry(&uri(&data_path), 1, 1)],
        &[],
    );

    let provider = local_provider(&wh, "ns", "corrupt").await;
    let ctx = SessionContext::new();
    ctx.register_table("corrupt", Arc::clone(&provider))
        .unwrap();

    // EXPLAIN (planning only) succeeds and never opens data files.
    let explain = ctx
        .sql("EXPLAIN SELECT * FROM corrupt")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(!explain.is_empty());
    assert_eq!(
        iceberg_provider(&provider)
            .last_scan_metrics()
            .data_files_opened,
        0
    );

    // SELECT execution fails with InvalidArgument ("invalid parquet ...").
    let err = ctx
        .sql("SELECT * FROM corrupt")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("invalid parquet"),
        "expected 'invalid parquet' error on SELECT, got: {msg}"
    );
    assert_ferrolap_err_kind(&err, ErrorKind::InvalidArgument);

    // Also verify EXPLAIN succeeds on an M9-4A non-compliant file while SELECT fails with Unsupported.
    let bad_schema_dir = wh.join("ns").join("partial_explain");
    let bad_schema_data = bad_schema_dir.join("data").join("part-0.parquet");
    let partial_schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        Field::new("extra", DataType::Utf8, true),
    ]));
    let partial_batch = RecordBatch::try_new(
        partial_schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["x"])),
        ],
    )
    .unwrap();
    write_parquet_rgs(&bad_schema_data, &[partial_batch], None);
    let fields2 = r#"
      {"id": 1, "name": "id", "required": true, "type": "long"},
      {"id": 2, "name": "extra", "required": false, "type": "string"}
    "#;
    write_table_manifests(
        &bad_schema_dir,
        fields2,
        &[data_entry(&uri(&bad_schema_data), 1, 1)],
        &[],
    );
    let p_bad = local_provider(&wh, "ns", "partial_explain").await;
    ctx.register_table("partial_explain", Arc::clone(&p_bad))
        .unwrap();
    let explain2 = ctx
        .sql("EXPLAIN SELECT * FROM partial_explain")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert!(!explain2.is_empty());
    assert_eq!(
        iceberg_provider(&p_bad)
            .last_scan_metrics()
            .data_files_opened,
        0
    );
    let err2 = ctx
        .sql("SELECT * FROM partial_explain")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    assert_ferrolap_err_kind(&err2, ErrorKind::Unsupported);

    let _ = fs::remove_dir_all(&wh);
}

#[tokio::test]
async fn m9_6a_s3_fakes3_streaming_projection_rg_pruning_and_pos_delete() {
    let fake = FakeS3::start("bkt").await;
    let bucket = "bkt";
    let wh_prefix = "wh";
    let table_prefix = format!("{wh_prefix}/ns/t");

    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("name", DataType::Utf8, true, 2),
        fid("extra", DataType::Int32, false, 3),
    ]));
    let rg0 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(Int32Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    let rg1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![101, 102, 103])),
            Arc::new(StringArray::from(vec!["x", "y", "z"])),
            Arc::new(Int32Array::from(vec![40, 50, 60])),
        ],
    )
    .unwrap();
    let data_bytes = parquet_rgs_bytes(&[rg0, rg1], None);
    let data_key = format!("{table_prefix}/data/part-0.parquet");
    let data_uri = format!("s3://{bucket}/{data_key}");
    fake.put_object(&data_key, data_bytes);

    // Position delete pos 4 (RG 1, id=102).
    let pos_schema = Arc::new(Schema::new(vec![
        fid("file_path", DataType::Utf8, false, 2147483546),
        fid("pos", DataType::Int64, false, 2147483545),
    ]));
    let pos_batch = RecordBatch::try_new(
        pos_schema,
        vec![
            Arc::new(StringArray::from(vec![data_uri.as_str()])),
            Arc::new(Int64Array::from(vec![4])),
        ],
    )
    .unwrap();
    let del_bytes = parquet_rgs_bytes(&[pos_batch], None);
    let del_key = format!("{table_prefix}/data/pos-del.parquet");
    let del_uri = format!("s3://{bucket}/{del_key}");
    fake.put_object(&del_key, del_bytes);

    let data_manifest = write_manifest_avro(&[data_entry(&data_uri, 6, 1)]).unwrap();
    let dm_key = format!("{table_prefix}/metadata/m-data.avro");
    let dm_uri = format!("s3://{bucket}/{dm_key}");
    fake.put_object(&dm_key, data_manifest.clone());

    let del_manifest = write_manifest_avro(&[pos_delete_entry(&del_uri, 1, 2)]).unwrap();
    let delm_key = format!("{table_prefix}/metadata/m-del.avro");
    let delm_uri = format!("s3://{bucket}/{delm_key}");
    fake.put_object(&delm_key, del_manifest.clone());

    let list_bytes = write_manifest_list_avro(&[
        ManifestFileEntry {
            manifest_path: dm_uri,
            manifest_length: data_manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: None,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        },
        ManifestFileEntry {
            manifest_path: delm_uri,
            manifest_length: del_manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Deletes,
            sequence_number: 2,
            min_sequence_number: 2,
            added_snapshot_id: None,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        },
    ])
    .unwrap();
    let list_key = format!("{table_prefix}/metadata/snap-10-list.avro");
    let list_uri = format!("s3://{bucket}/{list_key}");
    fake.put_object(&list_key, list_bytes);

    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "m9-6a-s3",
          "location": "s3://{bucket}/{table_prefix}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}},
            {{"id": 3, "name": "extra", "required": true, "type": "int"}}
          ]}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{list_uri}", "schema-id": 0}}]
        }}"#
    );
    fake.put_object(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        metadata.into_bytes(),
    );

    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut props = BTreeMap::new();
    props.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    props.insert("warehouse".to_owned(), format!("s3://{bucket}/{wh_prefix}"));
    props.insert("storage.backend".to_owned(), "s3".to_owned());
    props.insert("storage.endpoint".to_owned(), fake.endpoint());
    props.insert("storage.bucket".to_owned(), bucket.to_owned());
    props.insert("storage.access_key".to_owned(), "AKIDTEST".to_owned());
    props.insert("storage.secret_key".to_owned(), "SECRETTEST".to_owned());
    catalog
        .create_external_catalog("s3ext", ExternalCatalogKind::IcebergFilesystem, props)
        .await
        .unwrap();

    let provider = load_external_table(catalog.as_ref(), "s3ext", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();

    // Projection (name + id, skips extra) + RG pruning (skips RG 0) + position delete (pos 4 -> id 102 deleted).
    let names = query_str_col(&ctx, "SELECT name FROM t WHERE id >= 100 ORDER BY id").await;
    assert_eq!(names, vec!["x", "z"]);
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.row_groups_total, 2);
    assert_eq!(m.row_groups_pruned, 1);
    assert_eq!(m.row_groups_kept, 1);
    assert_eq!(m.physical_columns_total, 3);
    assert_eq!(m.physical_columns_decoded, 2); // id + name (extra skipped)

    // LIMIT 2 without WHERE stops early on RG 0.
    let top2 = query_i64_col(&ctx, "SELECT id FROM t LIMIT 2").await;
    assert_eq!(top2, vec![1, 2]);
    let m = iceberg_provider(&provider).last_scan_metrics();
    assert_eq!(m.rows_decoded, 3); // only RG 0 decoded
    assert_eq!(m.physical_columns_decoded, 1); // only id decoded
}
