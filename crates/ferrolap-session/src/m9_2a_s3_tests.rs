//! M9-2A session-level S3 warehouse e2e (in-process FakeS3, no external MinIO).

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use ferrolap_common::ErrorKind;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, write_manifest_avro, write_manifest_list_avro,
};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;

use crate::Engine;

#[derive(Clone, Default)]
struct State {
    bucket: String,
    objects: BTreeMap<String, Bytes>,
}

#[derive(Clone)]
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<State>>,
}

impl FakeS3 {
    async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
        }));
        let fake = Self {
            addr,
            state: Arc::clone(&state),
        };
        let server = fake.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let server = server.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let server = server.clone();
                        async move { Ok::<_, Infallible>(server.handle(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        fake
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn put_object(&self, key: &str, body: impl Into<Bytes>) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(key.to_owned(), body.into());
    }

    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let (parts, body) = req.into_parts();
        let body = body
            .collect()
            .await
            .map(|c| c.to_bytes())
            .unwrap_or_default();
        let method = parts.method.clone();
        let path = parts.uri.path().to_owned();
        let query = parts.uri.query().unwrap_or("").to_owned();
        let bucket = self.state.lock().unwrap().bucket.clone();
        let prefix = format!("/{bucket}/");
        let key = if let Some(rest) = path.strip_prefix(&prefix) {
            percent_decode(rest)
        } else if path == format!("/{bucket}") {
            String::new()
        } else {
            return xml_error(StatusCode::NOT_FOUND, "NoSuchBucket");
        };
        if query.contains("list-type=2") {
            return self.list(&query);
        }
        match method {
            Method::PUT => {
                self.state.lock().unwrap().objects.insert(key, body);
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            Method::HEAD => match self.state.lock().unwrap().objects.get(&key) {
                Some(bytes) => Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", bytes.len().to_string())
                    .header("etag", "\"fake\"")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
                None => xml_error(StatusCode::NOT_FOUND, "NoSuchKey"),
            },
            Method::GET => match self.state.lock().unwrap().objects.get(&key) {
                Some(bytes) => Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", bytes.len().to_string())
                    .header("etag", "\"fake\"")
                    .body(Full::new(bytes.clone()))
                    .unwrap(),
                None => xml_error(StatusCode::NOT_FOUND, "NoSuchKey"),
            },
            Method::DELETE => {
                self.state.lock().unwrap().objects.remove(&key);
                Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            _ => xml_error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed"),
        }
    }

    fn list(&self, query: &str) -> Response<Full<Bytes>> {
        let mut prefix = String::new();
        for part in query.split('&') {
            if let Some(v) = part.strip_prefix("prefix=") {
                prefix = percent_decode(v);
            }
        }
        let objects = self.state.lock().unwrap();
        let mut contents = String::new();
        for (key, body) in objects.objects.iter() {
            if key.starts_with(&prefix) {
                contents.push_str(&format!(
                    "<Contents><Key>{key}</Key><Size>{}</Size><ETag>\"fake\"</ETag></Contents>",
                    body.len()
                ));
            }
        }
        let xml = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>{}</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"#,
            objects.bucket
        );
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/xml")
            .body(Full::new(Bytes::from(xml)))
            .unwrap()
    }
}

fn xml_error(status: StatusCode, code: &str) -> Response<Full<Bytes>> {
    let body = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{code}</Message></Error>"#
    );
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && let Some(hex) = bytes.get(i + 1..i + 3)
            && let Ok(s) = std::str::from_utf8(hex)
            && let Ok(v) = u8::from_str_radix(s, 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parquet_bytes() -> Bytes {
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
    Bytes::from(buffer)
}

fn seed_table(fake: &FakeS3, bucket: &str, warehouse_prefix: &str) {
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
          "table-uuid": "u-s3-session",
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
    fake.put_object(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        metadata.into_bytes(),
    );
}

async fn column_utf8(session: &crate::EmbeddedSession<'_>, sql: &str, column: &str) -> Vec<String> {
    // StringArray already imported at module scope
    use ferrolap_protocol::QueryOutput;
    use futures::StreamExt;

    let output = session.execute_sql(sql).await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let mut values = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let idx = batch.schema().index_of(column).unwrap();
        let array = batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        values.extend(array.iter().map(|v| v.unwrap_or("").to_owned()));
    }
    values
}

async fn column_i64(session: &crate::EmbeddedSession<'_>, sql: &str, column: &str) -> Vec<i64> {
    use ferrolap_protocol::QueryOutput;
    use futures::StreamExt;

    let output = session.execute_sql(sql).await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let mut values = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let idx = batch.schema().index_of(column).unwrap();
        let array = batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend(array.iter().map(|v| v.unwrap()));
    }
    values
}

#[tokio::test]
async fn m9_2a_s3_external_catalog_select_insert_show_and_rejects() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    let warehouse_prefix = "m9-2a-session/wh";
    seed_table(&fake, bucket, warehouse_prefix);
    let warehouse = format!("s3://{bucket}/{warehouse_prefix}");
    let endpoint = fake.endpoint();

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ices3 PROPERTIES (\
                'type'='iceberg_filesystem', \
                'warehouse'='{warehouse}', \
                'storage.backend'='s3', \
                'storage.endpoint'='{endpoint}', \
                'storage.bucket'='{bucket}', \
                'storage.access_key'='AKIDTEST', \
                'storage.secret_key'='test-secret-key-not-real'\
            )"
        ))
        .await
        .unwrap();

    // SHOW EXTERNAL CATALOGS returns catalog names only and must not leak
    // credential plaintext in the returned name cells.
    let catalog_names = column_utf8(&session, "SHOW EXTERNAL CATALOGS", "Catalog").await;
    assert!(
        catalog_names.iter().any(|n| n == "ices3"),
        "{catalog_names:?}"
    );
    let joined = catalog_names.join("|");
    assert!(
        !joined.contains("AKIDTEST")
            && !joined.contains("test-secret-key-not-real")
            && !joined.contains("storage.secret_key")
            && !joined.contains("secret"),
        "SHOW EXTERNAL CATALOGS leaked credentials: {joined}"
    );

    let ids = column_i64(&session, "SELECT id FROM ices3.ns.t ORDER BY id", "id").await;
    assert_eq!(ids, vec![1, 2, 3]);

    let filtered = column_i64(
        &session,
        "SELECT id FROM ices3.ns.t WHERE id >= 2 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(filtered, vec![2, 3]);

    let counted = column_i64(&session, "SELECT COUNT(*) AS c FROM ices3.ns.t", "c").await;
    assert_eq!(counted, vec![3]);

    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.dst (id BIGINT, name VARCHAR(10))")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO app.dst SELECT id, name FROM ices3.ns.t")
        .await
        .unwrap();
    let copied = column_i64(&session, "SELECT id FROM app.dst ORDER BY id", "id").await;
    assert_eq!(copied, vec![1, 2, 3]);

    match session
        .execute_sql("INSERT INTO ices3.ns.t SELECT 1, 'x'")
        .await
    {
        Ok(_) => panic!("expected unsupported insert into external table"),
        Err(err) => assert_eq!(err.kind(), &ErrorKind::Unsupported),
    }

    session
        .execute_sql("DROP EXTERNAL CATALOG ices3")
        .await
        .unwrap();
}

/// 测试夹具：构造带 `PARQUET:field_id` 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
fn fid(
    name: &str,
    dt: arrow::datatypes::DataType,
    nullable: bool,
    id: i32,
) -> arrow::datatypes::Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    arrow::datatypes::Field::new(name, dt, nullable).with_metadata(meta)
}
