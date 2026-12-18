//! M9-2C §4.3 cache acceptance: REST hit counts, TTL expiry, DROP, immutable hits.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use ferrolap_catalog::{
    CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore, MetaStore,
};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;

use super::cache::global_cache;
use super::load_external_table;

fn write_parquet(path: &Path) {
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
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn file_uri(path: &Path) -> String {
    format!("file://{}", path.display())
}

fn write_iceberg_table(root: &Path, data_file: &Path) {
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    let manifest = metadata_dir.join("snap.manifest.json");
    let manifest_list = metadata_dir.join("snap.manifest-list.json");
    fs::write(
        &manifest,
        format!(
            r#"{{"files":[{{"content":"data","file_path":"{}","file_format":"parquet","record_count":3,"file_size_in_bytes":1}}]}}"#,
            file_uri(data_file)
        ),
    )
    .unwrap();
    fs::write(
        &manifest_list,
        format!(
            r#"{{"manifests":[{{"manifest_path":"{}","content":"data"}}]}}"#,
            file_uri(&manifest)
        ),
    )
    .unwrap();
    fs::write(
        metadata_dir.join("v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [
                {{"id": 1, "name": "id", "required": true, "type": "long"}},
                {{"id": 2, "name": "name", "required": false, "type": "string"}}
              ]}}],
              "current-snapshot-id": 10,
              "snapshots": [{{"snapshot-id": 10, "manifest-list": "{}", "schema-id": 0}}]
            }}"#,
            file_uri(root),
            file_uri(&manifest_list)
        ),
    )
    .unwrap();
}

async fn serve_counting_rest(
    hits: Arc<AtomicUsize>,
    body_for: Arc<dyn Fn(&str) -> String + Send + Sync>,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let body_for = Arc::clone(&body_for);
            let hits = Arc::clone(&hits);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<Incoming>| {
                            let body_for = Arc::clone(&body_for);
                            let hits = Arc::clone(&hits);
                            async move {
                                let path = req.uri().path().to_owned();
                                if path.contains("/tables/") {
                                    hits.fetch_add(1, Ordering::SeqCst);
                                }
                                let body = body_for(&path);
                                Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                            }
                        }),
                    )
                    .await;
            });
        }
    });
    addr
}

fn tmp_root(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("m9-2c-cache-e2e-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&p);
    p
}

async fn catalog_rest_local(name: &str, uri: &str, warehouse: &Path) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_rest".to_owned());
    properties.insert("uri".to_owned(), uri.to_owned());
    properties.insert("warehouse".to_owned(), warehouse.display().to_string());
    catalog
        .create_external_catalog(name, ExternalCatalogKind::IcebergRest, properties)
        .await
        .unwrap();
    catalog
}

#[tokio::test]
async fn rest_load_without_warehouse_rejected_before_metadata_location() {
    use ferrolap_catalog::{
        ExternalCatalogMeta, MetaOp, encode_external_catalog_meta, encode_external_catalog_name,
        external_catalog_key, external_catalog_name_key,
    };
    use ferrolap_common::ExternalCatalogId;

    let store = Arc::new(MemMetaStore::new());
    let id = ExternalCatalogId(42);
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_rest".to_owned());
    properties.insert("uri".to_owned(), "http://127.0.0.1:9/v1".to_owned());
    let meta =
        ExternalCatalogMeta::new(id, "icer", ExternalCatalogKind::IcebergRest, properties, 1);
    store
        .write_batch(vec![
            MetaOp::Put {
                key: external_catalog_key(id),
                value: Bytes::from(encode_external_catalog_meta(&meta).unwrap()),
            },
            MetaOp::Put {
                key: external_catalog_name_key("icer"),
                value: Bytes::from(encode_external_catalog_name(id).unwrap()),
            },
        ])
        .await
        .unwrap();
    let catalog = MetaCatalogStore::new(store);
    let err = load_external_table(&catalog, "icer", "ns", "t")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("requires an explicit warehouse"),
        "{err}"
    );
}

#[tokio::test]
async fn rest_table_cache_second_load_does_not_repeat_load_table() {
    let catalog_name = "m92c_cache_hit";
    global_cache().invalidate_catalog(catalog_name);
    global_cache().stats.reset();

    let tmp = tmp_root("hit");
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let data = table_root.join("data").join("part.parquet");
    write_parquet(&data);
    write_iceberg_table(&table_root, &data);
    let meta_uri = file_uri(&table_root.join("metadata").join("v1.metadata.json"));

    let hits = Arc::new(AtomicUsize::new(0));
    let body = Arc::new(move |_path: &str| format!(r#"{{"metadata-location":"{meta_uri}"}}"#));
    let addr = serve_counting_rest(Arc::clone(&hits), body).await;
    let catalog = catalog_rest_local(catalog_name, &format!("http://{addr}/v1"), &warehouse).await;

    let p1 = load_external_table(catalog.as_ref(), catalog_name, "ns", "t")
        .await
        .unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let (_th1, tm1, ih1, im1) = global_cache().stats.snapshot();
    assert!(tm1 >= 1, "expected table miss on first load");
    assert!(im1 >= 1, "expected immutable miss on first load");

    let p2 = load_external_table(catalog.as_ref(), catalog_name, "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "second load must hit table-location cache and skip REST loadTable"
    );
    let (_th2, _tm2, ih2, _im2) = global_cache().stats.snapshot();
    assert!(
        ih2 > ih1,
        "second load should hit immutable cache for manifest objects: before={ih1} after={ih2}"
    );
    let _ = (p1, p2);

    global_cache().invalidate_catalog(catalog_name);
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn rest_table_cache_ttl_expiry_reloads_from_rest() {
    let catalog_name = "m92c_cache_ttl";
    global_cache().invalidate_catalog(catalog_name);
    global_cache().stats.reset();

    let tmp = tmp_root("ttl");
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let data = table_root.join("data").join("part.parquet");
    write_parquet(&data);
    write_iceberg_table(&table_root, &data);
    let meta_uri = file_uri(&table_root.join("metadata").join("v1.metadata.json"));

    let hits = Arc::new(AtomicUsize::new(0));
    let body = Arc::new(move |_path: &str| format!(r#"{{"metadata-location":"{meta_uri}"}}"#));
    let addr = serve_counting_rest(Arc::clone(&hits), body).await;
    let catalog = catalog_rest_local(catalog_name, &format!("http://{addr}/v1"), &warehouse).await;

    load_external_table(catalog.as_ref(), catalog_name, "ns", "t")
        .await
        .unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    global_cache().test_expire_table_locations_for_catalog(catalog_name);
    load_external_table(catalog.as_ref(), catalog_name, "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "TTL expiry must re-issue REST loadTable"
    );

    global_cache().invalidate_catalog(catalog_name);
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn drop_external_catalog_forces_rest_reload() {
    let catalog_name = "m92c_cache_drop";
    global_cache().invalidate_catalog(catalog_name);
    global_cache().stats.reset();

    let tmp = tmp_root("drop");
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let data = table_root.join("data").join("part.parquet");
    write_parquet(&data);
    write_iceberg_table(&table_root, &data);
    let meta_uri = file_uri(&table_root.join("metadata").join("v1.metadata.json"));

    let hits = Arc::new(AtomicUsize::new(0));
    let body = Arc::new(move |_path: &str| format!(r#"{{"metadata-location":"{meta_uri}"}}"#));
    let addr = serve_counting_rest(Arc::clone(&hits), body).await;
    let catalog = catalog_rest_local(catalog_name, &format!("http://{addr}/v1"), &warehouse).await;

    load_external_table(catalog.as_ref(), catalog_name, "ns", "t")
        .await
        .unwrap();
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    catalog
        .drop_external_catalog(catalog_name, false)
        .await
        .unwrap();
    // Mirror session DDL: DROP EXTERNAL CATALOG clears the process cache.
    super::invalidate_catalog(catalog_name);

    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_rest".to_owned());
    properties.insert("uri".to_owned(), format!("http://{addr}/v1"));
    properties.insert("warehouse".to_owned(), warehouse.display().to_string());
    catalog
        .create_external_catalog(catalog_name, ExternalCatalogKind::IcebergRest, properties)
        .await
        .unwrap();

    load_external_table(catalog.as_ref(), catalog_name, "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "after DROP + recreate, REST loadTable must run again"
    );

    global_cache().invalidate_catalog(catalog_name);
    let _ = fs::remove_dir_all(&tmp);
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
