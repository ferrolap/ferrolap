//! M9-8A acceptance tests: HTTPS/TLS for Iceberg REST & S3, and OAuth2 client_credentials.
//!
//! All tests run strictly in-process on 127.0.0.1:0 using pre-generated PEM certificates
//! committed under testdata/ and tokio-rustls (ring backend); zero external network access.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{
    CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore,
    validate_external_catalog_properties,
};
use ferrolap_common::ErrorKind;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::TcpListener;

use super::browse::{external_table_schema, list_external_tables};
use super::fake_s3::FakeS3;
use super::metadata_tables::MetadataTableKind;
use super::rest::IcebergRestClient;
use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, load_external_metadata_table, load_external_table, with_test_ca_pem,
    write_manifest_avro, write_manifest_list_avro,
};

fn unique_suffix() -> String {
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{}_{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

const TEST_CA_PEM: &[u8] = include_bytes!("testdata/ca.pem");
const TEST_SERVER_CERT_PEM: &[u8] = include_bytes!("testdata/server.pem");
const TEST_SERVER_KEY_PEM: &[u8] = include_bytes!("testdata/server-key.pem");
const TEST_WRONG_HOST_CERT_PEM: &[u8] = include_bytes!("testdata/wrong-host.pem");
const TEST_WRONG_HOST_KEY_PEM: &[u8] = include_bytes!("testdata/wrong-host-key.pem");

fn field_with_id(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    Field::new(name, dt, nullable).with_metadata(meta)
}

fn make_parquet_bytes() -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        field_with_id("id", DataType::Int64, false, 1),
        field_with_id("name", DataType::Utf8, true, 2),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
        ],
    )
    .unwrap();
    let mut buf = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    Bytes::from(buf)
}

async fn start_https_server<F, Fut>(cert_pem: &[u8], key_pem: &[u8], handler: F) -> SocketAddr
where
    F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
{
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(key_pem).unwrap();
    #[allow(deprecated)] // M9-8A mandates ring backend without aws-lc-rs.
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let Ok(tls_stream) = acceptor.accept(stream).await else {
                    return;
                };
                let service = service_fn(move |req: Request<Incoming>| {
                    let handler = Arc::clone(&handler);
                    async move { Ok::<_, Infallible>(handler(req).await) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(tls_stream), service)
                    .await;
            });
        }
    });
    addr
}

fn seed_local_iceberg_table(wh: &std::path::Path) -> (String, String) {
    let table_dir = wh.join("ns").join("t");
    let data_dir = table_dir.join("data");
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&meta_dir).unwrap();

    let parquet = make_parquet_bytes();
    let data_path = data_dir.join("part-0.parquet");
    std::fs::write(&data_path, &parquet).unwrap();

    let entry = ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path: data_path.to_string_lossy().into_owned(),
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
    let manifest_path = meta_dir.join("snap-m0.avro");
    std::fs::write(&manifest_path, &manifest_bytes).unwrap();

    let list_bytes = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: manifest_path.to_string_lossy().into_owned(),
        manifest_length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: Some(101),
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }])
    .unwrap();
    let list_path = meta_dir.join("snap-m0-list.avro");
    std::fs::write(&list_path, &list_bytes).unwrap();

    let metadata_json = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-https-rest",
          "location": "{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 101,
          "snapshots": [{{
            "snapshot-id": 101,
            "timestamp-ms": 1700000000000,
            "manifest-list": "{}",
            "schema-id": 0
          }}]
        }}"#,
        table_dir.display(),
        list_path.display()
    );
    let meta_path = meta_dir.join("v1.metadata.json");
    std::fs::write(&meta_path, &metadata_json).unwrap();
    (meta_path.to_string_lossy().into_owned(), metadata_json)
}

/// 验收 1：进程内 HTTPS REST 目录端到端（SHOW TABLES / DESC / SELECT / $snapshots）。
#[tokio::test]
async fn https_rest_catalog_e2e_show_desc_select_and_snapshots() {
    let tmp = std::env::temp_dir().join(format!("ferrolap-m9-8a-rest-e2e-{}", unique_suffix()));
    let (meta_loc, metadata_json) = seed_local_iceberg_table(&tmp);
    let load_resp = Arc::new(format!(
        r#"{{"metadata-location":"{meta_loc}","metadata":{metadata_json}}}"#
    ));

    let addr = start_https_server(TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM, move |req| {
        let load_resp = Arc::clone(&load_resp);
        async move {
            let path = req.uri().path();
            let body = if path.ends_with("/namespaces") {
                r#"{"namespaces":[["ns"]]}"#.to_owned()
            } else if path.ends_with("/namespaces/ns/tables") {
                r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
            } else if path.ends_with("/namespaces/ns/tables/t") {
                (*load_resp).clone()
            } else {
                return Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::from("not found")))
                    .unwrap();
            };
            Response::new(Full::new(Bytes::from(body)))
        }
    })
    .await;

    let catalog = MetaCatalogStore::new(Arc::new(MemMetaStore::new()));
    let mut props = BTreeMap::new();
    props.insert("type".to_owned(), "iceberg_rest".to_owned());
    props.insert(
        "uri".to_owned(),
        format!("https://127.0.0.1:{}/v1", addr.port()),
    );
    props.insert("warehouse".to_owned(), tmp.display().to_string());
    let cat_name = format!("https_rest_{}", unique_suffix());
    catalog
        .create_external_catalog(&cat_name, ExternalCatalogKind::IcebergRest, props)
        .await
        .unwrap();

    with_test_ca_pem(TEST_CA_PEM, async {
        let tables = list_external_tables(&catalog, &cat_name, "ns")
            .await
            .unwrap();
        assert_eq!(tables, vec!["t".to_owned()]);

        let schema = external_table_schema(&catalog, &cat_name, "ns", "t")
            .await
            .unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");

        let provider = load_external_table(&catalog, &cat_name, "ns", "t")
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", provider).unwrap();
        let batches = ctx
            .sql("SELECT id, name FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, vec![10, 20, 30]);

        let snap_provider = load_external_metadata_table(
            &catalog,
            &cat_name,
            "ns",
            "t",
            MetadataTableKind::Snapshots,
        )
        .await
        .unwrap();
        ctx.register_table("t_snaps", snap_provider).unwrap();
        let snap_batches = ctx
            .sql("SELECT snapshot_id FROM t_snaps")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let snap_ids: Vec<i64> = snap_batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(snap_ids, vec![101]);
    })
    .await;

    let _ = std::fs::remove_dir_all(&tmp);
}

/// 验收 2：证书校验严格性（未注入测试 CA 被拒；SAN 域名不匹配被拒）。
#[tokio::test]
async fn https_rest_strict_certificate_verification() {
    let valid_addr = start_https_server(TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM, |_req| async {
        Response::new(Full::new(Bytes::from(r#"{"namespaces":[]}"#)))
    })
    .await;

    let untrusted_client =
        IcebergRestClient::new(&format!("https://127.0.0.1:{}/v1", valid_addr.port())).unwrap();
    let err = untrusted_client.list_namespaces().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal, "{err}");
    assert!(
        err.to_string().contains("TLS/transport"),
        "expected TLS failure context: {err}"
    );

    let wrong_host_addr = start_https_server(
        TEST_WRONG_HOST_CERT_PEM,
        TEST_WRONG_HOST_KEY_PEM,
        |_req| async { Response::new(Full::new(Bytes::from(r#"{"namespaces":[]}"#))) },
    )
    .await;
    let mut props = BTreeMap::new();
    props.insert(
        "uri".to_owned(),
        format!("https://127.0.0.1:{}/v1", wrong_host_addr.port()),
    );
    let client =
        IcebergRestClient::from_properties_with_extra_ca_pem(&props, Some(TEST_CA_PEM)).unwrap();
    let err = client.list_namespaces().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Internal, "{err}");
    assert!(
        err.to_string().contains("TLS/transport"),
        "expected hostname mismatch TLS error: {err}"
    );
}

/// 验收 3：进程内 HTTPS S3 外部表端到端（manifest 与 Parquet 均走 https://，allow_http = false 放行）。
#[tokio::test]
async fn https_s3_external_table_e2e_select() {
    let fake = FakeS3::start_https("test-bucket", TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM).await;
    let bucket = "test-bucket";
    let warehouse_prefix = "wh";
    let table_prefix = format!("{warehouse_prefix}/ns/t");

    let parquet = make_parquet_bytes();
    let data_key = format!("{table_prefix}/data/part-0.parquet");
    let data_uri = format!("s3://{bucket}/{data_key}");
    fake.put_object(&data_key, parquet.clone());

    let entry = ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path: data_uri,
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
        added_snapshot_id: Some(77),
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
          "table-uuid": "u-https-s3",
          "location": "s3://{bucket}/{table_prefix}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 77,
          "snapshots": [{{"snapshot-id": 77, "manifest-list": "{list_uri}", "schema-id": 0}}]
        }}"#
    );
    fake.put_object(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        metadata,
    );

    let catalog = MetaCatalogStore::new(Arc::new(MemMetaStore::new()));
    let mut props = BTreeMap::new();
    props.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    props.insert(
        "warehouse".to_owned(),
        format!("s3://{bucket}/{warehouse_prefix}"),
    );
    props.insert("storage.backend".to_owned(), "s3".to_owned());
    props.insert("storage.endpoint".to_owned(), fake.https_endpoint());
    props.insert("storage.bucket".to_owned(), bucket.to_owned());
    props.insert("storage.access_key".to_owned(), "ak".to_owned());
    props.insert("storage.secret_key".to_owned(), "sk".to_owned());

    let cat_name = format!("https_s3_{}", unique_suffix());
    catalog
        .create_external_catalog(&cat_name, ExternalCatalogKind::IcebergFilesystem, props)
        .await
        .unwrap();

    with_test_ca_pem(TEST_CA_PEM, async {
        let provider = load_external_table(&catalog, &cat_name, "ns", "t")
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", provider).unwrap();
        let batches = ctx
            .sql("SELECT id, name FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        let names: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                let arr = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
                (0..arr.len())
                    .map(|i| arr.value(i).to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids, vec![10, 20, 30]);
        assert_eq!(names, vec!["alpha", "beta", "gamma"]);
    })
    .await;
}

/// 验收 4 & 5：OAuth2 client_credentials 全流程。
#[tokio::test]
async fn oauth2_client_credentials_cache_retry_custom_uri_and_redaction() {
    let token_calls = Arc::new(AtomicUsize::new(0));
    let seen_forms: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_auths: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let expire_first_token = Arc::new(AtomicUsize::new(0));
    let always_401 = Arc::new(AtomicUsize::new(0));

    let tc = Arc::clone(&token_calls);
    let sf = Arc::clone(&seen_forms);
    let sa = Arc::clone(&seen_auths);
    let eft = Arc::clone(&expire_first_token);
    let a401 = Arc::clone(&always_401);

    let addr = start_https_server(TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM, move |req| {
        let tc = Arc::clone(&tc);
        let sf = Arc::clone(&sf);
        let sa = Arc::clone(&sa);
        let eft = Arc::clone(&eft);
        let a401 = Arc::clone(&a401);
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_owned();
            if method == Method::POST && (path == "/v1/oauth/tokens" || path == "/custom/oauth") {
                let body = req.into_body().collect().await.unwrap().to_bytes();
                let form = String::from_utf8_lossy(&body).into_owned();
                sf.lock().unwrap().push(form);
                let n = tc.fetch_add(1, Ordering::SeqCst) + 1;
                let resp_json = format!(
                    r#"{{"access_token":"tok-secret-{n}","token_type":"Bearer","expires_in":300}}"#
                );
                return Response::new(Full::new(Bytes::from(resp_json)));
            }
            let auth = req
                .headers()
                .get(hyper::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            sa.lock().unwrap().push(auth.clone());

            if a401.load(Ordering::SeqCst) > 0 {
                return Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(Full::new(Bytes::from("still unauthorized")))
                    .unwrap();
            }
            if eft.load(Ordering::SeqCst) > 0 && auth.as_deref() == Some("Bearer tok-secret-1") {
                return Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(Full::new(Bytes::from("token expired")))
                    .unwrap();
            }
            if auth.is_none() {
                return Response::builder()
                    .status(StatusCode::UNAUTHORIZED)
                    .body(Full::new(Bytes::from("missing bearer")))
                    .unwrap();
            }
            Response::new(Full::new(Bytes::from(r#"{"namespaces":[["ns"]]}"#)))
        }
    })
    .await;

    let mut props = BTreeMap::new();
    props.insert(
        "uri".to_owned(),
        format!("https://127.0.0.1:{}/v1", addr.port()),
    );
    props.insert("credential".to_owned(), "client_a:secret_b".to_owned());

    let client =
        IcebergRestClient::from_properties_with_extra_ca_pem(&props, Some(TEST_CA_PEM)).unwrap();

    // Debug 脱敏检查
    let debug_str = format!("{client:?}");
    assert!(!debug_str.contains("secret_b"), "{debug_str}");
    assert!(!debug_str.contains("client_a"), "{debug_str}");
    assert!(debug_str.contains("***"), "{debug_str}");

    // 1. 首次请求换取 token
    let ns1 = client.list_namespaces().await.unwrap();
    assert_eq!(ns1, vec![vec!["ns".to_owned()]]);
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);
    let forms = seen_forms.lock().unwrap().clone();
    assert_eq!(
        forms[0],
        "grant_type=client_credentials&client_id=client_a&client_secret=secret_b&scope=catalog"
    );

    // 2. 第二次请求命中缓存，不再调用 /v1/oauth/tokens
    let ns2 = client.list_namespaces().await.unwrap();
    assert_eq!(ns2, vec![vec!["ns".to_owned()]]);
    assert_eq!(token_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        seen_auths.lock().unwrap().last().unwrap().as_deref(),
        Some("Bearer tok-secret-1")
    );

    // 3. 服务端模拟 token 过期返回 401 -> 自动刷新并单次重试成功
    expire_first_token.store(1, Ordering::SeqCst);
    let ns3 = client.list_namespaces().await.unwrap();
    assert_eq!(ns3, vec![vec!["ns".to_owned()]]);
    assert_eq!(token_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        seen_auths.lock().unwrap().last().unwrap().as_deref(),
        Some("Bearer tok-secret-2")
    );

    // 4. 持续 401 -> 重试一次后返回 AccessDenied，错误不含 secret 或 token
    always_401.store(1, Ordering::SeqCst);
    let err = client.list_namespaces().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::AccessDenied, "{err}");
    assert_eq!(token_calls.load(Ordering::SeqCst), 3);
    let err_msg = err.to_string();
    assert!(!err_msg.contains("secret_b"), "{err_msg}");
    assert!(!err_msg.contains("tok-secret-"), "{err_msg}");

    // 5. 自定义 oauth2-server-uri 与 scope，且无冒号 credential 仅发送 client_secret
    always_401.store(0, Ordering::SeqCst);
    expire_first_token.store(0, Ordering::SeqCst);
    let mut custom_props = BTreeMap::new();
    custom_props.insert(
        "uri".to_owned(),
        format!("https://127.0.0.1:{}/v1", addr.port()),
    );
    custom_props.insert("warehouse".to_owned(), "/tmp/wh".to_owned());
    custom_props.insert("credential".to_owned(), "only_secret_val".to_owned());
    custom_props.insert(
        "oauth2-server-uri".to_owned(),
        format!("https://127.0.0.1:{}/custom/oauth", addr.port()),
    );
    custom_props.insert("scope".to_owned(), "read:all".to_owned());
    validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &custom_props).unwrap();
    let custom_client =
        IcebergRestClient::from_properties_with_extra_ca_pem(&custom_props, Some(TEST_CA_PEM))
            .unwrap();
    custom_client.list_namespaces().await.unwrap();
    let last_form = seen_forms.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        last_form,
        "grant_type=client_credentials&client_secret=only_secret_val&scope=read%3Aall"
    );

    // 6. 同时配置 token 与 credential 仍返回 InvalidArgument
    let mut conflict = custom_props.clone();
    conflict.insert("token".to_owned(), "static-tok".to_owned());
    let err = IcebergRestClient::from_properties_with_extra_ca_pem(&conflict, Some(TEST_CA_PEM))
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");

    // 7. 非法 credential 格式返回 InvalidArgument，且不回显原文
    for bad_cred in [":only_secret", "only_id:"] {
        let mut bad = custom_props.clone();
        bad.insert("credential".to_owned(), bad_cred.to_owned());
        let err = IcebergRestClient::from_properties_with_extra_ca_pem(&bad, Some(TEST_CA_PEM))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{bad_cred}: {err}");
        assert!(!err.to_string().contains("only_secret"), "{err}");
    }
}

/// 验收 5：OAuth2 端点返回 400/401/403 时映射为 AccessDenied 且脱敏。
#[tokio::test]
async fn oauth2_token_endpoint_rejection_returns_access_denied_and_redacts() {
    let addr = start_https_server(TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM, |_req| async {
        Response::builder()
            .status(StatusCode::UNAUTHORIZED)
            .body(Full::new(Bytes::from(
                r#"{"error":"invalid_client","secret_echo":"super-secret-xyz"}"#,
            )))
            .unwrap()
    })
    .await;

    let mut props = BTreeMap::new();
    props.insert(
        "uri".to_owned(),
        format!("https://127.0.0.1:{}/v1", addr.port()),
    );
    props.insert("credential".to_owned(), "cid:super-secret-xyz".to_owned());

    let client =
        IcebergRestClient::from_properties_with_extra_ca_pem(&props, Some(TEST_CA_PEM)).unwrap();
    let err = client.list_namespaces().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::AccessDenied, "{err}");
    let msg = err.to_string();
    assert!(!msg.contains("super-secret-xyz"), "{msg}");
}
