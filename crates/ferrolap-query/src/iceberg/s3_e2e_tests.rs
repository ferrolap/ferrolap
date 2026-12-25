//! M9-2A S3 warehouse end-to-end tests against an in-process FakeS3.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use parquet::arrow::ArrowWriter;

use super::fake_s3::FakeS3;
use super::s3_sandbox::S3WarehouseSandbox;
use super::store::{IcebergObjectReader, wants_s3_backend};
use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, load_external_table, write_manifest_avro, write_manifest_list_avro,
};

fn parquet_bytes() -> bytes::Bytes {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("name", DataType::Utf8, true, 2),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let mut buffer = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    bytes::Bytes::from(buffer)
}

/// Upload a minimal Iceberg v2 table under \`s3://bucket/wh/ns/t/\`.
fn seed_iceberg_table(fake: &FakeS3, bucket: &str, warehouse_prefix: &str) -> String {
    let table_prefix = format!("{warehouse_prefix}/ns/t");
    let data_key = format!("{table_prefix}/data/part-0.parquet");
    let parquet = parquet_bytes();
    let data_uri = format!("s3://{bucket}/{data_key}");
    fake.put_object(&data_key, parquet.clone());

    let entry = ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path: data_uri.clone(),
            file_format: IcebergFileFormat::Parquet,
            record_count: 3,
            file_size_in_bytes: parquet.len() as i64,
            sequence_number: 0,
            equality_ids: Vec::new(),
            partition: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
        },
    };
    let manifest_bytes = write_manifest_avro(&[entry]).unwrap();
    let manifest_key = format!("{table_prefix}/metadata/snap-m0.avro");
    let manifest_uri = format!("s3://{bucket}/{manifest_key}");
    fake.put_object(&manifest_key, manifest_bytes.clone());

    let list_bytes = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: manifest_uri,
        manifest_length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: None,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }])
    .unwrap();
    let list_key = format!("{table_prefix}/metadata/snap-m0-list.avro");
    let list_uri = format!("s3://{bucket}/{list_key}");
    fake.put_object(&list_key, list_bytes);

    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-s3",
          "location": "s3://{bucket}/{table_prefix}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{list_uri}", "schema-id": 0}}]
        }}"#
    );
    let meta_key = format!("{table_prefix}/metadata/v1.metadata.json");
    fake.put_object(&meta_key, metadata.into_bytes());
    format!("s3://{bucket}/{warehouse_prefix}")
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

#[tokio::test]
async fn m9_2a_fake_s3_select_filter_aggregate() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    let warehouse = seed_iceberg_table(&fake, bucket, "wh/ice");
    let catalog = catalog_s3(&warehouse, &fake.endpoint(), bucket).await;

    let provider = load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();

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
    assert_eq!(ids, vec![1, 2, 3]);

    let filtered = ctx
        .sql("SELECT id FROM t WHERE id >= 2 ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in filtered {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    assert_eq!(ids, vec![2, 3]);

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
    assert_eq!(c, 3);
}

#[tokio::test]
async fn m9_2a_rejects_cross_bucket_and_sibling_prefix_before_read() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    // Plant a secret object outside the warehouse prefix / in another logical area.
    fake.put_object("wh2/secret.json", br#"{"secret":true}"#.as_slice());
    fake.put_object("other/secret.json", br#"{"secret":true}"#.as_slice());
    let _ = seed_iceberg_table(&fake, bucket, "wh/ice");

    let mut props = BTreeMap::new();
    props.insert("warehouse".into(), format!("s3://{bucket}/wh/ice"));
    props.insert("storage.endpoint".into(), fake.endpoint());
    props.insert("storage.bucket".into(), bucket.to_owned());
    props.insert("storage.access_key".into(), "AKIDTEST".into());
    props.insert(
        "storage.secret_key".into(),
        "test-secret-key-not-real".into(),
    );
    let reader = IcebergObjectReader::s3_from_properties(&props).unwrap();
    let base = reader.table_root("ns", "t").unwrap();

    assert!(
        reader
            .read_bytes(
                &format!("s3://{bucket}/wh2/secret.json"),
                &base,
                "data file"
            )
            .await
            .is_err()
    );
    assert!(
        reader
            .read_bytes("s3://other/wh/ice/ns/t/data/x.parquet", &base, "data file")
            .await
            .is_err()
    );
    // Encoded traversal must fail before any HTTP get.
    assert!(
        reader
            .read_bytes(
                &format!("s3://{bucket}/wh/ice/%2e%2e/secret.json"),
                &base,
                "data file"
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn m9_2a_rest_s3_metadata_location_sandboxed_before_read() {
    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;

    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    let warehouse = seed_iceberg_table(&fake, bucket, "wh/ice");
    // Outside object that must never be read via a malicious metadata-location.
    fake.put_object("evil/passwd.json", br#"{"pwned":1}"#.as_slice());

    let evil_location = format!("s3://{bucket}/evil/passwd.json");
    let body_for =
        Arc::new(move |_path: &str| format!(r#"{{"metadata-location":"{evil_location}"}}"#));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let body_for = Arc::clone(&body_for);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<Incoming>| {
                            let body_for = Arc::clone(&body_for);
                            async move {
                                let path = req.uri().path().to_owned();
                                let body = body_for(&path);
                                Ok::<_, Infallible>(Response::new(Full::new(bytes::Bytes::from(
                                    body,
                                ))))
                            }
                        }),
                    )
                    .await;
            });
        }
    });

    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_rest".to_owned());
    properties.insert("uri".to_owned(), format!("http://{addr}"));
    properties.insert("warehouse".to_owned(), warehouse);
    properties.insert("storage.backend".to_owned(), "s3".to_owned());
    properties.insert("storage.endpoint".to_owned(), fake.endpoint());
    properties.insert("storage.bucket".to_owned(), bucket.to_owned());
    properties.insert("storage.access_key".to_owned(), "AKIDTEST".to_owned());
    properties.insert(
        "storage.secret_key".to_owned(),
        "test-secret-key-not-real".to_owned(),
    );
    catalog
        .create_external_catalog("icer", ExternalCatalogKind::IcebergRest, properties)
        .await
        .unwrap();

    let err = load_external_table(catalog.as_ref(), "icer", "ns", "t")
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("outside") || msg.contains("escapes") || msg.contains("bucket"),
        "unexpected error: {msg}"
    );
    // Ensure the evil object was never fetched via FakeS3 GET semantics by still
    // being present untouched (read path rejected before GET). Presence alone is
    // weak; the important assert is the load failure above.
    assert!(fake.get_object("evil/passwd.json").is_some());
}

#[test]
fn m9_2a_redacted_properties_and_debug_hide_secrets() {
    let mut properties = BTreeMap::new();
    properties.insert("type".into(), "iceberg_filesystem".into());
    properties.insert("warehouse".into(), "s3://bkt/wh".into());
    properties.insert("storage.access_key".into(), "AKIA_PLAIN".into());
    properties.insert("storage.secret_key".into(), "SECRET_PLAIN".into());
    let meta = ferrolap_catalog::ExternalCatalogMeta::new(
        ferrolap_common::ExternalCatalogId(1),
        "ice",
        ExternalCatalogKind::IcebergFilesystem,
        properties,
        1,
    );
    let redacted = meta.redacted_properties();
    assert_eq!(
        redacted.get("storage.access_key").map(String::as_str),
        Some("***")
    );
    assert_eq!(
        redacted.get("storage.secret_key").map(String::as_str),
        Some("***")
    );
    let dbg = format!("{meta:?}");
    assert!(!dbg.contains("AKIA_PLAIN"));
    assert!(!dbg.contains("SECRET_PLAIN"));
    assert!(wants_s3_backend(&meta.properties));
}

#[test]
fn m9_2a_sandbox_unit_matrix_covered_by_s3_sandbox_module() {
    // Smoke: construction used by e2e paths.
    let sb = S3WarehouseSandbox::new("s3://bkt/wh", Some("bkt")).unwrap();
    assert!(sb.resolve("s3://bkt/wh/a", "x").is_ok());
    assert!(sb.resolve("s3://bkt/wh2/a", "x").is_err());
}

/// 测试夹具：构造带 `PARQUET:field_id` 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
fn fid(
    name: &str,
    dt: datafusion::arrow::datatypes::DataType,
    nullable: bool,
    id: i32,
) -> datafusion::arrow::datatypes::Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    datafusion::arrow::datatypes::Field::new(name, dt, nullable).with_metadata(meta)
}
