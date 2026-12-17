//! M9-2B: Iceberg v2 deletes, partition pruning, column projection tests.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use parquet::arrow::ArrowWriter;

use super::fake_s3::FakeS3;
use super::stats::{encode_bound_i64, encode_bound_string};
use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent,
    ManifestEntryWrite, ManifestFileEntry, PartitionFieldSummary, load_external_table,
    write_manifest_avro, write_manifest_list_avro,
};

fn write_parquet(schema: Arc<Schema>, columns: Vec<Arc<dyn datafusion::arrow::array::Array>>) -> bytes::Bytes {
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let mut buffer = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    bytes::Bytes::from(buffer)
}

fn data_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn pos_delete_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]))
}

fn eq_delete_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn data_entry(
    path: &str,
    records: i64,
    size: i64,
    seq: i64,
    region: &str,
) -> DataFileEntry {
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: path.to_owned(),
        file_format: IcebergFileFormat::Parquet,
        record_count: records,
        file_size_in_bytes: size,
        sequence_number: seq,
        equality_ids: Vec::new(),
        partition: BTreeMap::from([("region".to_owned(), region.to_owned())]),
        lower_bounds: BTreeMap::from([(2, encode_bound_string(region))]),
        upper_bounds: BTreeMap::from([(2, encode_bound_string(region))]),
        value_counts: BTreeMap::from([(2, records)]),
        null_value_counts: BTreeMap::from([(2, 0)]),
    }
}

async fn catalog_s3(warehouse: &str, endpoint: &str, bucket: &str) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    properties.insert("warehouse".to_owned(), warehouse.to_owned());
    properties.insert("storage.backend".to_owned(), "s3".to_owned());
    properties.insert("storage.endpoint".to_owned(), endpoint.to_owned());
    properties.insert("storage.bucket".to_owned(), bucket.to_owned());
    properties.insert("storage.access_key".to_owned(), "AKIDTEST".to_owned());
    properties.insert(
        "storage.secret_key".to_owned(),
        "test-secret-key-not-real".to_owned(),
    );
    catalog
        .create_external_catalog("ice", ExternalCatalogKind::IcebergFilesystem, properties)
        .await
        .unwrap();
    catalog
}

fn seed_partitioned_with_deletes(fake: &FakeS3, bucket: &str, prefix: &str) {
    let table = format!("{prefix}/ns/t");
    let schema = data_schema();

    // east partition: ids 1,2  seq=1
    let east_key = format!("{table}/data/region=east/part-0.parquet");
    let east_bytes = write_parquet(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["east", "east"])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    );
    let east_uri = format!("s3://{bucket}/{east_key}");
    fake.put_object(&east_key, east_bytes.clone());

    // west partition: ids 3,4  seq=1
    let west_key = format!("{table}/data/region=west/part-0.parquet");
    let west_bytes = write_parquet(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![3, 4])),
            Arc::new(StringArray::from(vec!["west", "west"])),
            Arc::new(StringArray::from(vec!["c", "d"])),
        ],
    );
    let west_uri = format!("s3://{bucket}/{west_key}");
    fake.put_object(&west_key, west_bytes.clone());

    // Position delete for east file pos=0 (id=1), seq=2 (>= data_seq)
    let pos_key = format!("{table}/data/deletes/pos-0.parquet");
    let pos_bytes = write_parquet(
        pos_delete_schema(),
        vec![
            Arc::new(StringArray::from(vec![east_uri.as_str()])),
            Arc::new(Int64Array::from(vec![0i64])),
        ],
    );
    let pos_uri = format!("s3://{bucket}/{pos_key}");
    fake.put_object(&pos_key, pos_bytes.clone());

    // Equality delete id=4, seq=2 (> data_seq)
    let eq_key = format!("{table}/data/deletes/eq-0.parquet");
    let eq_bytes = write_parquet(
        eq_delete_schema(),
        vec![Arc::new(Int64Array::from(vec![4i64]))],
    );
    let eq_uri = format!("s3://{bucket}/{eq_key}");
    fake.put_object(&eq_key, eq_bytes.clone());

    // Stale position delete seq=0 (< data_seq) targeting west pos=0 — must NOT apply
    let stale_key = format!("{table}/data/deletes/pos-stale.parquet");
    let stale_bytes = write_parquet(
        pos_delete_schema(),
        vec![
            Arc::new(StringArray::from(vec![west_uri.as_str()])),
            Arc::new(Int64Array::from(vec![0i64])),
        ],
    );
    let stale_uri = format!("s3://{bucket}/{stale_key}");
    fake.put_object(&stale_key, stale_bytes.clone());

    let east_entry = data_entry(&east_uri, 2, east_bytes.len() as i64, 1, "east");
    let west_entry = data_entry(&west_uri, 2, west_bytes.len() as i64, 1, "west");
    let mut pos_entry = DataFileEntry {
        content: DataFileContent::PositionDeletes,
        file_path: pos_uri,
        file_format: IcebergFileFormat::Parquet,
        record_count: 1,
        file_size_in_bytes: pos_bytes.len() as i64,
        sequence_number: 2,
        equality_ids: Vec::new(),
        partition: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
    };
    let eq_entry = DataFileEntry {
        content: DataFileContent::EqualityDeletes,
        file_path: eq_uri,
        file_format: IcebergFileFormat::Parquet,
        record_count: 1,
        file_size_in_bytes: eq_bytes.len() as i64,
        sequence_number: 2,
        equality_ids: vec![1],
        partition: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
    };
    let mut stale = pos_entry.clone();
    stale.file_path = stale_uri;
    stale.sequence_number = 0;
    stale.file_size_in_bytes = stale_bytes.len() as i64;
    let _ = &mut pos_entry;

    let data_manifest = write_manifest_avro(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: east_entry,
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: west_entry,
        },
    ])
    .unwrap();
    let data_m_key = format!("{table}/metadata/snap-data.avro");
    let data_m_uri = format!("s3://{bucket}/{data_m_key}");
    fake.put_object(&data_m_key, data_manifest.clone());

    let del_manifest = write_manifest_avro(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: pos_entry,
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: eq_entry,
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file: stale,
        },
    ])
    .unwrap();
    let del_m_key = format!("{table}/metadata/snap-del.avro");
    let del_m_uri = format!("s3://{bucket}/{del_m_key}");
    fake.put_object(&del_m_key, del_manifest.clone());

    let list = write_manifest_list_avro(&[
        ManifestFileEntry {
            manifest_path: data_m_uri,
            manifest_length: data_manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_files_count: Some(2),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: vec![
                PartitionFieldSummary {
                    contains_null: false,
                    contains_nan: Some(false),
                    lower_bound: Some(encode_bound_string("east")),
                    upper_bound: Some(encode_bound_string("west")),
                },
            ],
        },
        ManifestFileEntry {
            manifest_path: del_m_uri,
            manifest_length: del_manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Deletes,
            sequence_number: 2,
            min_sequence_number: 0,
            added_files_count: Some(3),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        },
    ])
    .unwrap();
    let list_key = format!("{table}/metadata/snap-list.avro");
    let list_uri = format!("s3://{bucket}/{list_key}");
    fake.put_object(&list_key, list);

    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-m92b",
          "location": "s3://{bucket}/{table}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "region", "required": true, "type": "string"}},
            {{"id": 3, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{
            "spec-id": 0,
            "fields": [{{
              "source-id": 2,
              "field-id": 1000,
              "name": "region",
              "transform": "identity"
            }}]
          }}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{list_uri}", "schema-id": 0}}]
        }}"#
    );
    fake.put_object(
        &format!("{table}/metadata/v1.metadata.json"),
        metadata.into_bytes(),
    );
}

#[tokio::test]
async fn m9_2b_position_and_equality_deletes_with_sequence_rules() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    seed_partitioned_with_deletes(&fake, bucket, "m92b/wh");
    let warehouse = format!("s3://{bucket}/m92b/wh");
    let catalog = catalog_s3(&warehouse, &fake.endpoint(), bucket).await;
    let provider = load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();

    // After deletes: id=1 removed by position (seq ok), id=4 removed by equality (seq ok),
    // west pos=0 NOT removed by stale position delete (seq 0 < data 1).
    let batches = ctx
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    assert_eq!(ids, vec![2, 3]);

    // COUNT(*) after deletes
    let counted = ctx
        .sql("SELECT COUNT(*) AS c FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let c = counted[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(c, 2);

    // Projection without equality column still applies equality deletes.
    let names = ctx
        .sql("SELECT name FROM t ORDER BY name")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut name_vals = Vec::new();
    for batch in names {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        name_vals.extend(array.iter().map(|v| v.unwrap().to_owned()));
    }
    assert_eq!(name_vals, vec!["b".to_owned(), "c".to_owned()]);
}

#[tokio::test]
async fn m9_2b_partition_pruning_skips_unread_parquet_on_fakes3() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    seed_partitioned_with_deletes(&fake, bucket, "m92b/prune");
    let warehouse = format!("s3://{bucket}/m92b/prune");
    let catalog = catalog_s3(&warehouse, &fake.endpoint(), bucket).await;
    let provider = load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    // Reset counters after metadata/manifest load so only scan GETs remain.
    fake.reset_get_counters();

    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();

    let batches = ctx
        .sql("SELECT id FROM t WHERE region = 'east' ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    // east id=1 deleted by position → only id=2
    assert_eq!(ids, vec![2]);

    assert!(fake.get_count() > 0);
    let keys = fake.get_keys();
    let west_reads = keys
        .iter()
        .filter(|k| k.contains("region=west") && k.ends_with(".parquet"))
        .count();
    assert_eq!(
        west_reads, 0,
        "west parquet must not be fetched after partition prune; got keys {keys:?}"
    );
    let east_reads = keys
        .iter()
        .filter(|k| k.contains("region=east") && k.ends_with(".parquet"))
        .count();
    assert!(
        east_reads >= 1,
        "east parquet should be fetched; keys {keys:?}"
    );
}

#[tokio::test]
async fn m9_2b_rejects_delete_file_outside_warehouse_before_read() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    // Plant a secret delete file outside warehouse.
    fake.put_object("other/secret-del.parquet", b"not-parquet".as_slice());
    seed_partitioned_with_deletes(&fake, bucket, "m92b/sandbox");

    // Corrupt: rewrite delete manifest to point outside warehouse.
    let table = "m92b/sandbox/ns/t";
    let outside = format!("s3://{bucket}/other/secret-del.parquet");
    let evil = DataFileEntry {
        content: DataFileContent::PositionDeletes,
        file_path: outside,
        file_format: IcebergFileFormat::Parquet,
        record_count: 1,
        file_size_in_bytes: 10,
        sequence_number: 9,
        equality_ids: Vec::new(),
        partition: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
    };
    let del_manifest = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(9),
        file: evil,
    }])
    .unwrap();
    let del_m_key = format!("{table}/metadata/snap-del.avro");
    fake.put_object(&del_m_key, del_manifest);

    let warehouse = format!("s3://{bucket}/m92b/sandbox");
    let catalog = catalog_s3(&warehouse, &fake.endpoint(), bucket).await;
    let err = load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .err();
    // Either load-time resolve or scan-time resolve must reject; load resolves all file paths.
    assert!(err.is_some(), "expected sandbox rejection");
    let msg = err.unwrap().to_string();
    assert!(
        msg.contains("outside") || msg.contains("warehouse") || msg.contains("sandbox") || msg.contains("not under"),
        "{msg}"
    );
}

#[test]
fn m9_2b_encode_bounds_roundtrip_helpers() {
    assert_eq!(encode_bound_i64(7), 7i64.to_le_bytes().to_vec());
    assert_eq!(encode_bound_string("east"), b"east".to_vec());
}
