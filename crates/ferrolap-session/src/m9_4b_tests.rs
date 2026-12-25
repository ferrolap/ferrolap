//! M9-4B 外部表目录浏览的会话层测试。

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind};
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, write_manifest_avro, write_manifest_list_avro,
};
use futures::StreamExt;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;

use crate::{EmbeddedSession, Engine};

fn scratch(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "m9-4b-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

fn parquet_bytes() -> Vec<u8> {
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
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buffer
}

/// 在本地 `<warehouse>/<ns>/<table>` 写一张 Avro manifest 的 v2 表。
fn write_local_table(warehouse: &Path, ns: &str, table: &str) {
    let root = warehouse.join(ns).join(table);
    let data = root.join("data").join("part.parquet");
    fs::create_dir_all(data.parent().unwrap()).unwrap();
    fs::write(&data, parquet_bytes()).unwrap();
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    let manifest = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path: format!("file://{}", data.display()),
            file_format: IcebergFileFormat::Parquet,
            record_count: 3,
            file_size_in_bytes: 1,
            sequence_number: 0,
            equality_ids: Vec::new(),
            partition: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
        },
    }])
    .unwrap();
    let manifest_path = metadata_dir.join("snap-m0.avro");
    fs::write(&manifest_path, &manifest).unwrap();
    let list = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("file://{}", manifest_path.display()),
        manifest_length: manifest.len() as i64,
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
    let list_path = metadata_dir.join("snap-m0-list.avro");
    fs::write(&list_path, &list).unwrap();
    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-{table}",
          "location": "file://{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "file://{}", "schema-id": 0}}]
        }}"#,
        root.display(),
        list_path.display()
    );
    fs::write(metadata_dir.join("v1.metadata.json"), metadata).unwrap();
}

/// 读取结果的全部单元格（文本形式，NULL 为 None）与列名。
async fn rows_of(
    session: &EmbeddedSession<'_>,
    sql: &str,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let output = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryOutput::Rows { schema, mut stream } = output else {
        panic!("expected rows for {sql}");
    };
    let names = schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for r in 0..batch.num_rows() {
            let mut row = Vec::new();
            for c in 0..batch.num_columns() {
                let col = batch.column(c);
                if col.is_null(r) {
                    row.push(None);
                } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                    row.push(Some(a.value(r).to_owned()));
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    row.push(Some(a.value(r).to_string()));
                } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::Int32Array>() {
                    row.push(Some(a.value(r).to_string()));
                } else {
                    row.push(Some(format!("{:?}", col.data_type())));
                }
            }
            rows.push(row);
        }
    }
    (names, rows)
}

async fn first_col(session: &EmbeddedSession<'_>, sql: &str) -> Vec<String> {
    rows_of(session, sql)
        .await
        .1
        .into_iter()
        .map(|r| r[0].clone().unwrap_or_default())
        .collect()
}

async fn err_of(session: &EmbeddedSession<'_>, sql: &str) -> (ErrorKind, String) {
    match session.execute_sql(sql).await {
        Ok(_) => panic!("expected error for {sql}"),
        Err(e) => (e.kind().clone(), e.to_string()),
    }
}

async fn warnings(session: &EmbeddedSession<'_>) -> Vec<String> {
    rows_of(session, "SHOW WARNINGS")
        .await
        .1
        .into_iter()
        .map(|r| r[2].clone().unwrap_or_default())
        .collect()
}

/// DESC 输出的 (列名, 类型, 可空)。
async fn desc_triples(session: &EmbeddedSession<'_>, sql: &str) -> Vec<(String, String, String)> {
    rows_of(session, sql)
        .await
        .1
        .into_iter()
        .map(|r| {
            (
                r[0].clone().unwrap(),
                r[1].clone().unwrap(),
                r[2].clone().unwrap(),
            )
        })
        .collect()
}

// ---------------------------------------------------------------- REST mock

type RestRequests = Vec<(String, Option<String>)>;

#[derive(Clone, Default)]
struct RestLog {
    requests: Arc<Mutex<RestRequests>>,
    namespaces: Arc<Mutex<String>>,
}

async fn serve_rest(log: RestLog) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let log = log.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let log = log.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let auth = req
                            .headers()
                            .get("authorization")
                            .map(|v| v.to_str().unwrap_or("").to_owned());
                        log.requests.lock().unwrap().push((path.clone(), auth));
                        let body = if path.contains("/tables/") {
                            r#"{"metadata-location":"file:///nonexistent"}"#.to_owned()
                        } else if path.ends_with("/namespaces") {
                            log.namespaces.lock().unwrap().clone()
                        } else if path.ends_with("/tables") {
                            r#"{"identifiers":[{"namespace":["ns"],"name":"t2"},{"namespace":["ns"],"name":"t1"}]}"#
                                .to_owned()
                        } else {
                            "{}".to_owned()
                        };
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

// ---------------------------------------------------------------- S3 fake

#[derive(Clone, Default)]
struct S3State {
    bucket: String,
    objects: BTreeMap<String, Bytes>,
    /// 以此前缀开头的列举请求返回 403，用于模拟子目录列举失败。
    deny_list_prefix: Option<String>,
}

#[derive(Clone)]
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<S3State>>,
}

impl FakeS3 {
    async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(S3State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
            deny_list_prefix: None,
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

    fn put(&self, key: &str, body: impl Into<Bytes>) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(key.to_owned(), body.into());
    }

    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let (parts, body) = req.into_parts();
        let _ = body.collect().await;
        let path = parts.uri.path().to_owned();
        let query = parts.uri.query().unwrap_or("").to_owned();
        let bucket = self.state.lock().unwrap().bucket.clone();
        let key = path
            .strip_prefix(&format!("/{bucket}/"))
            .map(percent_decode)
            .unwrap_or_default();
        if query.contains("list-type=2") {
            let params = query
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .map(|(k, v)| (k.to_owned(), percent_decode(v)))
                .collect::<BTreeMap<_, _>>();
            let prefix = params.get("prefix").cloned().unwrap_or_default();
            let denied = self
                .state
                .lock()
                .unwrap()
                .deny_list_prefix
                .clone()
                .is_some_and(|deny| prefix.starts_with(&deny));
            if denied {
                return Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .body(Full::new(Bytes::from(
                        "<Error><Code>AccessDenied</Code></Error>",
                    )))
                    .unwrap();
            }
            let delimiter = params.get("delimiter").cloned();
            let objects = self.state.lock().unwrap().objects.clone();
            let mut contents = Vec::new();
            let mut commons = std::collections::BTreeSet::new();
            for (k, v) in objects.iter() {
                let Some(rest) = k.strip_prefix(&prefix) else {
                    continue;
                };
                match delimiter.as_deref().and_then(|d| rest.find(d)) {
                    Some(idx) => {
                        commons.insert(format!("{}{}", prefix, &rest[..=idx]));
                    }
                    None => contents.push((k.clone(), v.len())),
                }
            }
            let mut xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><Prefix>{prefix}</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>"
            );
            for (k, len) in contents {
                xml.push_str(&format!(
                    "<Contents><Key>{k}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;e&quot;</ETag><Size>{len}</Size><StorageClass>STANDARD</StorageClass></Contents>"
                ));
            }
            for c in commons {
                xml.push_str(&format!(
                    "<CommonPrefixes><Prefix>{c}</Prefix></CommonPrefixes>"
                ));
            }
            xml.push_str("</ListBucketResult>");
            return Response::new(Full::new(Bytes::from(xml)));
        }
        let object = self.state.lock().unwrap().objects.get(&key).cloned();
        match (parts.method.clone(), object) {
            (_, None) => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::from(
                    "<?xml version=\"1.0\"?><Error><Code>NoSuchKey</Code></Error>",
                )))
                .unwrap(),
            (Method::HEAD, Some(bytes)) => Response::builder()
                .status(StatusCode::OK)
                .header("content-length", bytes.len().to_string())
                .header("etag", "\"fake\"")
                .body(Full::new(Bytes::new()))
                .unwrap(),
            (_, Some(bytes)) => Response::new(Full::new(bytes)),
        }
    }
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(v) = u8::from_str_radix(&text[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8(out).unwrap()
}

/// 在 S3 `<prefix>/ns/<table>` 放一张表；返回 metadata 内容。
fn seed_s3_table(fake: &FakeS3, bucket: &str, prefix: &str, ns: &str, table: &str) {
    let table_prefix = format!("{prefix}/{ns}/{table}");
    let data_key = format!("{table_prefix}/data/part-0.parquet");
    let parquet = parquet_bytes();
    fake.put(&data_key, parquet.clone());
    let manifest = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path: format!("s3://{bucket}/{data_key}"),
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
    }])
    .unwrap();
    let manifest_key = format!("{table_prefix}/metadata/snap-m0.avro");
    fake.put(&manifest_key, manifest.clone());
    let list = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("s3://{bucket}/{manifest_key}"),
        manifest_length: manifest.len() as i64,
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
    fake.put(&list_key, list);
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
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "s3://{bucket}/{list_key}", "schema-id": 0}}]
        }}"#
    );
    fake.put(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        metadata.into_bytes(),
    );
}

// ---------------------------------------------------------------- tests

#[tokio::test]
async fn m9_4b_local_filesystem_show_tables_desc_and_information_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("local");
    let wh = tmp.join("wh");
    write_local_table(&wh, "ns", "t1");
    write_local_table(&wh, "ns", "t2");
    // 非表目录与文件不应列出。
    fs::create_dir_all(wh.join("ns").join("not_a_table")).unwrap();
    fs::write(wh.join("ns").join("stray.txt"), b"x").unwrap();
    fs::create_dir_all(wh.join("empty_ns")).unwrap();

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();

    let (names, _) = rows_of(&session, "SHOW TABLES FROM ice.ns").await;
    assert_eq!(names, vec!["Tables_in_ice.ns"]);
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM ice.ns").await,
        vec!["t1", "t2"]
    );
    assert_eq!(
        first_col(&session, "SHOW TABLES IN ice.ns").await,
        vec!["t1", "t2"]
    );
    assert!(
        first_col(&session, "SHOW TABLES FROM ice.empty_ns")
            .await
            .is_empty()
    );

    session.execute_sql("USE ice.ns").await.unwrap();
    assert_eq!(first_col(&session, "SHOW TABLES").await, vec!["t1", "t2"]);
    let expected = vec![
        ("id".to_owned(), "BIGINT".to_owned(), "NO".to_owned()),
        ("name".to_owned(), "STRING".to_owned(), "YES".to_owned()),
    ];
    assert_eq!(desc_triples(&session, "DESC t1").await, expected);
    assert_eq!(desc_triples(&session, "DESCRIBE ns.t1").await, expected);
    assert_eq!(
        desc_triples(&session, "SHOW COLUMNS FROM t2").await,
        expected
    );
    // USE 之后两段名的库名部分不是当前命名空间：按内部库处理并报不存在。
    assert_eq!(
        err_of(&session, "DESC other.t1").await.0,
        ErrorKind::DatabaseNotFound
    );

    // 三段名
    assert_eq!(desc_triples(&session, "DESC ice.ns.t1").await, expected);
    assert_eq!(desc_triples(&session, "DESCRIBE ice.ns.t1").await, expected);
    assert_eq!(
        desc_triples(&session, "SHOW COLUMNS FROM ice.ns.t1").await,
        expected
    );
    let (names, _) = rows_of(&session, "SHOW FULL COLUMNS FROM ice.ns.t1").await;
    assert!(names.contains(&"Collation".to_owned()), "{names:?}");

    // 与 SELECT * 的结果 schema 一致（未演化表）。
    let output = session
        .execute_sql("SELECT * FROM ice.ns.t1")
        .await
        .unwrap();
    let QueryOutput::Rows { schema, .. } = output else {
        panic!("rows");
    };
    let from_select = schema
        .fields()
        .iter()
        .map(|f| {
            (
                f.name().clone(),
                ferrolap_query::external_column_type(f.data_type()),
                if f.is_nullable() { "YES" } else { "NO" }.to_owned(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(from_select, expected);

    // SHOW CREATE TABLE 指向外部表：Unsupported。
    assert_eq!(
        err_of(&session, "SHOW CREATE TABLE ice.ns.t1").await.0,
        ErrorKind::Unsupported
    );
    assert_eq!(
        err_of(&session, "SHOW CREATE TABLE t1").await.0,
        ErrorKind::Unsupported
    );

    // 不存在的目录 / 命名空间 / 表。
    assert_eq!(
        err_of(&session, "SHOW TABLES FROM nope.ns").await.0,
        ErrorKind::DatabaseNotFound
    );
    assert_eq!(
        err_of(&session, "SHOW TABLES FROM ice.missing").await.0,
        ErrorKind::DatabaseNotFound
    );
    assert_eq!(
        err_of(&session, "DESC ice.ns.missing").await.0,
        // 与 SELECT 读取不存在的外部表时的既有错误类别一致。
        ErrorKind::InvalidArgument
    );
    assert_eq!(
        err_of(&session, "DESC nope.ns.t1").await.0,
        ErrorKind::DatabaseNotFound
    );
    // 路径穿越的命名空间被拒绝。
    assert!(
        session
            .execute_sql("SHOW TABLES FROM ice.`..`")
            .await
            .is_err()
    );

    // information_schema
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.inner_t (id BIGINT)")
        .await
        .unwrap();
    let (_, rows) = rows_of(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'ice.%' ORDER BY TABLE_NAME",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![
                Some("ice.ns".into()),
                Some("t1".into()),
                Some("BASE TABLE".into())
            ],
            vec![
                Some("ice.ns".into()),
                Some("t2".into()),
                Some("BASE TABLE".into())
            ],
        ]
    );
    let (_, rows) = rows_of(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION, IS_NULLABLE, COLUMN_TYPE FROM information_schema.columns WHERE TABLE_SCHEMA = 'ice.ns' AND TABLE_NAME = 't1' ORDER BY ORDINAL_POSITION",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            vec![
                Some("ice.ns".into()),
                Some("t1".into()),
                Some("id".into()),
                Some("1".into()),
                Some("NO".into()),
                Some("BIGINT".into())
            ],
            vec![
                Some("ice.ns".into()),
                Some("t1".into()),
                Some("name".into()),
                Some("2".into()),
                Some("YES".into()),
                Some("STRING".into())
            ],
        ]
    );
    let inner = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'",
    )
    .await;
    assert_eq!(inner, vec!["inner_t"]);

    // 内部库行为零回归。
    session.execute_sql("USE app").await.unwrap();
    assert_eq!(first_col(&session, "SHOW TABLES").await, vec!["inner_t"]);
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM app").await,
        vec!["inner_t"]
    );
    assert_eq!(
        desc_triples(&session, "DESC app.inner_t").await,
        vec![("id".to_owned(), "BIGINT".to_owned(), "YES".to_owned())]
    );
    assert!(
        session
            .execute_sql("SHOW CREATE TABLE app.inner_t")
            .await
            .is_ok()
    );
    let _ = fs::remove_dir_all(&tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn m9_4b_listing_cannot_escape_warehouse_sandbox() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("sandbox");
    let wh = tmp.join("wh");
    let outside = tmp.join("outside");
    write_local_table(&wh, "ns", "t1");
    write_local_table(&outside, "ns", "secret");
    // 命名空间目录是指向 warehouse 外的符号链接。
    std::os::unix::fs::symlink(outside.join("ns"), wh.join("linked_ns")).unwrap();
    // 表目录是指向 warehouse 外的符号链接。
    std::os::unix::fs::symlink(
        outside.join("ns").join("secret"),
        wh.join("ns").join("linked_t"),
    )
    .unwrap();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    assert!(
        session
            .execute_sql("SHOW TABLES FROM ice.linked_ns")
            .await
            .is_err()
    );
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM ice.ns").await,
        vec!["t1"]
    );
    let listed = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'ice.%'",
    )
    .await;
    assert_eq!(listed, vec!["t1"]);
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_4b_s3_filesystem_show_tables_and_desc() {
    let bucket = "ferrolap-m94b";
    let fake = FakeS3::start(bucket).await;
    let prefix = "m9-4b/wh";
    seed_s3_table(&fake, bucket, prefix, "ns", "t1");
    seed_s3_table(&fake, bucket, prefix, "ns", "t2");
    fake.put(&format!("{prefix}/ns/not_a_table/readme.txt"), "x");
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ices3 PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='s3://{bucket}/{prefix}', 'storage.backend'='s3', 'storage.endpoint'='{}', 'storage.bucket'='{bucket}', 'storage.access_key'='AKIDTEST', 'storage.secret_key'='test-secret')",
            fake.endpoint()
        ))
        .await
        .unwrap();
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM ices3.ns").await,
        vec!["t1", "t2"]
    );
    session.execute_sql("USE ices3.ns").await.unwrap();
    assert_eq!(first_col(&session, "SHOW TABLES").await, vec!["t1", "t2"]);
    assert_eq!(
        desc_triples(&session, "DESC ices3.ns.t1").await,
        vec![
            ("id".to_owned(), "BIGINT".to_owned(), "NO".to_owned()),
            ("name".to_owned(), "STRING".to_owned(), "YES".to_owned()),
        ]
    );
    let listed = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'ices3.ns' ORDER BY TABLE_NAME",
    )
    .await;
    assert_eq!(listed, vec!["t1", "t2"]);
}

#[tokio::test]
async fn m9_4b_rest_show_tables_multi_level_and_unreachable() {
    let log = RestLog::default();
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["ns"]]}"#.to_owned();
    let addr = serve_rest(log.clone()).await;
    let tmp = scratch("rest");
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icer PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            tmp.display()
        ))
        .await
        .unwrap();
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM icer.ns").await,
        vec!["t1", "t2"]
    );
    session.execute_sql("USE icer.ns").await.unwrap();
    assert_eq!(first_col(&session, "SHOW TABLES").await, vec!["t1", "t2"]);
    assert_eq!(
        err_of(&session, "SHOW TABLES FROM icer.missing").await.0,
        ErrorKind::DatabaseNotFound
    );

    // 多级命名空间：不展开，明确 Unsupported。
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["ns"],["a","b"]]}"#.to_owned();
    assert_eq!(
        first_col(
            &session,
            "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'icer.%'"
        )
        .await,
        Vec::<String>::new()
    );
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("multi-level")), "{w:?}");

    // 不可达 REST 目录：information_schema 内部表结果不受影响，并产生警告。
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.inner_t (id BIGINT)")
        .await
        .unwrap();
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead.local_addr().unwrap();
    drop(dead);
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icedown PROPERTIES ('type'='iceberg_rest', 'uri'='http://{dead_addr}/v1', 'warehouse'='{}')",
            tmp.display()
        ))
        .await
        .unwrap();
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["ns"]]}"#.to_owned();
    let inner = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'app'",
    )
    .await;
    assert_eq!(inner, vec!["inner_t"]);
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("icedown")), "{w:?}");
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_4b_rest_credential_only_is_rejected_without_anonymous_request() {
    let log = RestLog::default();
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["ns"]]}"#.to_owned();
    let addr = serve_rest(log.clone()).await;
    let tmp = scratch("cred");
    let engine = Engine::open();
    let session = engine.open_embedded_session();

    // M9-8A：只提供 credential 的 REST 目录允许创建（通过 OAuth2 client_credentials 换取令牌）。
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG credonly PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}', 'credential'='id:secret')",
            tmp.display()
        ))
        .await
        .unwrap();
    assert!(
        first_col(&session, "SHOW EXTERNAL CATALOGS")
            .await
            .contains(&"credonly".to_owned())
    );

    // 同时提供 token 与 credential：保持既有 InvalidArgument 拒绝。
    let (kind, _) = err_of(
        &session,
        &format!(
            "CREATE EXTERNAL CATALOG both PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}', 'token'='t', 'credential'='c')",
            tmp.display()
        ),
    )
    .await;
    assert_eq!(kind, ErrorKind::InvalidArgument);

    // 已持久化的只含 credential 的目录（绕过 CREATE 直接写入 catalog）。
    let mut props = BTreeMap::new();
    props.insert("type".to_owned(), "iceberg_rest".to_owned());
    props.insert("uri".to_owned(), format!("http://{addr}/v1"));
    props.insert("warehouse".to_owned(), tmp.display().to_string());
    props.insert("credential".to_owned(), "id:secret".to_owned());
    engine
        .catalog
        .create_external_catalog("persisted", ExternalCatalogKind::IcebergRest, props)
        .await
        .unwrap();

    // M9-8A：只含 credential 的目录会向 /v1/oauth/tokens 换取令牌；mock 未实现 OAuth2 返回非 2xx，
    // 访问失败且绝不发出匿名业务请求、错误信息不泄露凭据。
    session.execute_sql("USE persisted.ns").await.unwrap();
    for sql in [
        "SHOW TABLES FROM persisted.ns",
        "DESC persisted.ns.t",
        "SHOW COLUMNS FROM persisted.ns.t",
        "SELECT * FROM persisted.ns.t",
    ] {
        let (kind, msg) = err_of(&session, sql).await;
        // mock 对 /v1/oauth/tokens 返回 200 与 `{}`（无 access_token），按设计 §2.3 映射为 AccessDenied。
        assert_eq!(kind, ErrorKind::AccessDenied, "{sql}: {msg}");
        assert!(!msg.contains("secret"), "{sql}: {msg}");
    }
    // information_schema：该目录行缺席并警告。
    let listed = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'persisted.%'",
    )
    .await;
    assert!(listed.is_empty());
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("persisted")), "{w:?}");

    // mock 服务端仅收到 /v1/oauth/tokens 换取请求，没有收到任何匿名业务请求。
    let requests = log.requests.lock().unwrap().clone();
    assert!(
        requests.iter().all(|r| r.0.contains("/oauth/tokens")),
        "expected only oauth token requests, got {requests:?}"
    );
    let _ = fs::remove_dir_all(&tmp);
}

/// 评审意见 2：本地命名空间目录无法列举时，不能静默漏掉命名空间或表。
#[tokio::test]
async fn m9_4b_followup_local_unreadable_namespace_is_not_silently_omitted() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = scratch("unreadable");
    let wh = tmp.join("wh");
    write_local_table(&wh, "ns", "t1");
    write_local_table(&wh, "locked", "t9");
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.inner_t (id BIGINT)")
        .await
        .unwrap();
    let locked = wh.join("locked");
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();

    // 直接列举该命名空间：报错，而不是返回空结果。
    let direct = session.execute_sql("SHOW TABLES FROM ice.locked").await;
    // information_schema：该目录按“单个外部目录失败”降级为警告，内部表不受影响。
    let listed = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'ice.%' OR TABLE_SCHEMA = 'app'",
    )
    .await;
    let w = warnings(&session).await;
    let codes = rows_of(&session, "SHOW WARNINGS")
        .await
        .1
        .into_iter()
        .map(|r| r[1].clone().unwrap_or_default())
        .collect::<Vec<_>>();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        direct.is_err(),
        "unreadable namespace must fail SHOW TABLES"
    );
    assert_eq!(listed, vec!["inner_t"]);
    assert!(w.iter().any(|m| m.contains("'ice'")), "{w:?}");
    // 评审意见 3：外部目录警告码为 1105。
    assert!(codes.iter().all(|c| c == "1105"), "{codes:?}");
    let _ = fs::remove_dir_all(&tmp);
}

/// 评审意见 2：S3 子目录列举失败时，SHOW TABLES 报错，information_schema 降级为警告。
#[tokio::test]
async fn m9_4b_followup_s3_child_listing_failure_is_not_silently_omitted() {
    let bucket = "ferrolap-m94b-deny";
    let fake = FakeS3::start(bucket).await;
    let prefix = "m9-4b/wh";
    seed_s3_table(&fake, bucket, prefix, "ns", "t1");
    seed_s3_table(&fake, bucket, prefix, "ns", "t2");
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ices3 PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='s3://{bucket}/{prefix}', 'storage.backend'='s3', 'storage.endpoint'='{}', 'storage.bucket'='{bucket}', 'storage.access_key'='AKIDTEST', 'storage.secret_key'='test-secret')",
            fake.endpoint()
        ))
        .await
        .unwrap();
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.inner_t (id BIGINT)")
        .await
        .unwrap();
    fake.state.lock().unwrap().deny_list_prefix = Some(format!("{prefix}/ns/t2"));

    assert!(
        session
            .execute_sql("SHOW TABLES FROM ices3.ns")
            .await
            .is_err(),
        "child listing failure must fail SHOW TABLES"
    );
    let listed = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'ices3.%' OR TABLE_SCHEMA = 'app'",
    )
    .await;
    assert_eq!(listed, vec!["inner_t"]);
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("ices3")), "{w:?}");
}

/// 评审非阻塞意见 2：表目录无法访问（权限 000）时，不能静默漏掉该表；
/// 不存在的 metadata、悬空符号链接、指向 warehouse 外的符号链接仍按原规则跳过。
#[tokio::test]
async fn m9_4b_followup_unreadable_table_dir_is_not_silently_omitted() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = scratch("unreadable-table");
    let wh = tmp.join("wh");
    let outside = tmp.join("outside");
    write_local_table(&wh, "ns", "t1");
    write_local_table(&wh, "ns", "locked_t");
    write_local_table(&outside, "ns", "secret");
    // 没有 metadata 目录的普通目录：不是表。
    fs::create_dir_all(wh.join("ns").join("not_a_table")).unwrap();
    // 悬空符号链接：不是表。
    std::os::unix::fs::symlink(wh.join("missing"), wh.join("ns").join("dangling")).unwrap();
    // 指向 warehouse 外的表符号链接：按沙箱规则排除。
    std::os::unix::fs::symlink(
        outside.join("ns").join("secret"),
        wh.join("ns").join("linked_t"),
    )
    .unwrap();
    // metadata 是指向 warehouse 外的符号链接：按沙箱规则排除。
    write_local_table(&wh, "ns", "meta_out");
    let meta_out = wh.join("ns").join("meta_out").join("metadata");
    fs::remove_dir_all(&meta_out).unwrap();
    std::os::unix::fs::symlink(
        outside.join("ns").join("secret").join("metadata"),
        &meta_out,
    )
    .unwrap();

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.inner_t (id BIGINT)")
        .await
        .unwrap();

    // 基线：locked_t 与 t1，其余条目按原规则跳过。
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM ice.ns").await,
        vec!["locked_t", "t1"]
    );

    let locked = wh.join("ns").join("locked_t");
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
    let direct = session.execute_sql("SHOW TABLES FROM ice.ns").await;
    let listed = first_col(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA LIKE 'ice.%' OR TABLE_SCHEMA = 'app'",
    )
    .await;
    let w = warnings(&session).await;
    let codes = rows_of(&session, "SHOW WARNINGS")
        .await
        .1
        .into_iter()
        .map(|r| r[1].clone().unwrap_or_default())
        .collect::<Vec<_>>();
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        direct.is_err(),
        "unreadable table directory must fail SHOW TABLES instead of omitting the table"
    );
    assert_eq!(listed, vec!["inner_t"]);
    assert!(w.iter().any(|m| m.contains("'ice'")), "{w:?}");
    assert!(
        !codes.is_empty() && codes.iter().all(|c| c == "1105"),
        "{codes:?}"
    );

    // 恢复权限后，locked_t 与 t1 都列出，其余条目仍被跳过。
    assert_eq!(
        first_col(&session, "SHOW TABLES FROM ice.ns").await,
        vec!["locked_t", "t1"]
    );
    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------- M9-5C

async fn names_and_column(session: &EmbeddedSession<'_>, sql: &str) -> (Vec<String>, Vec<String>) {
    let (cols, rows) = rows_of(session, sql).await;
    (
        cols,
        rows.into_iter()
            .map(|r| r[0].clone().unwrap_or_default())
            .collect(),
    )
}

#[tokio::test]
async fn m9_5c_local_filesystem_show_databases_from_catalog_and_schemata() {
    let tmp = scratch("m95c-local");
    let wh = tmp.join("wh");
    write_local_table(&wh, "zeta", "t1");
    write_local_table(&wh, "alpha", "t1");
    write_local_table(&wh, "alpha", "t2");
    // 没有任何表目录的子目录不是命名空间（沿用 M9-4B 规则）。
    fs::create_dir_all(wh.join("empty_ns")).unwrap();
    let outside = tmp.join("outside");
    write_local_table(&outside, "ns", "secret");
    std::os::unix::fs::symlink(outside.join("ns"), wh.join("linked_ns")).unwrap();

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    let before = first_col(&session, "SHOW DATABASES").await;
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();

    for sql in [
        "SHOW DATABASES FROM ice",
        "SHOW DATABASES IN ice",
        "SHOW SCHEMAS FROM ice",
        "SHOW SCHEMAS IN ice",
    ] {
        let (cols, listed) = names_and_column(&session, sql).await;
        assert_eq!(cols, vec!["Database".to_owned()], "{sql}");
        assert_eq!(listed, vec!["alpha".to_owned(), "zeta".to_owned()], "{sql}");
    }

    // 无 FROM 的 SHOW DATABASES 不追加外部命名空间。
    assert_eq!(first_col(&session, "SHOW DATABASES").await, before);

    // 内部库、LIKE 形式保持 Unsupported。
    for sql in [
        "SHOW DATABASES FROM app",
        "SHOW DATABASES FROM information_schema",
        "SHOW DATABASES LIKE 'a%'",
        "SHOW DATABASES FROM ice LIKE 'a%'",
    ] {
        assert_eq!(
            err_of(&session, sql).await.0,
            ErrorKind::Unsupported,
            "{sql}"
        );
    }
    assert_eq!(
        err_of(&session, "SHOW DATABASES FROM nope").await.0,
        ErrorKind::DatabaseNotFound
    );

    let listed = first_col(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME LIKE 'ice.%' ORDER BY SCHEMA_NAME",
    )
    .await;
    assert_eq!(listed, vec!["ice.alpha".to_owned(), "ice.zeta".to_owned()]);
    let catalogs = first_col(
        &session,
        "SELECT DISTINCT CATALOG_NAME FROM information_schema.schemata WHERE SCHEMA_NAME LIKE 'ice.%'",
    )
    .await;
    let internal = first_col(
        &session,
        "SELECT DISTINCT CATALOG_NAME FROM information_schema.schemata WHERE SCHEMA_NAME = 'app'",
    )
    .await;
    assert_eq!(catalogs, internal);
    // 内部行仍在。
    assert!(
        first_col(
            &session,
            "SELECT SCHEMA_NAME FROM information_schema.schemata"
        )
        .await
        .contains(&"app".to_owned())
    );
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_5c_s3_filesystem_namespaces_skip_empty_and_list_sorted() {
    let bucket = "ferrolap-m95c";
    let fake = FakeS3::start(bucket).await;
    let prefix = "m9-5c/wh";
    seed_s3_table(&fake, bucket, prefix, "nsb", "t1");
    seed_s3_table(&fake, bucket, prefix, "nsa", "t1");
    // 没有表目录的前缀：空命名空间不列出。
    fake.put(&format!("{prefix}/empty_ns/readme.txt"), "x");
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ices3 PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='s3://{bucket}/{prefix}', 'storage.backend'='s3', 'storage.endpoint'='{}', 'storage.bucket'='{bucket}', 'storage.access_key'='AKIDTEST', 'storage.secret_key'='test-secret')",
            fake.endpoint()
        ))
        .await
        .unwrap();
    for sql in ["SHOW DATABASES FROM ices3", "SHOW SCHEMAS IN ices3"] {
        let (cols, listed) = names_and_column(&session, sql).await;
        assert_eq!(cols, vec!["Database".to_owned()]);
        assert_eq!(listed, vec!["nsa".to_owned(), "nsb".to_owned()], "{sql}");
    }
    let listed = first_col(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME LIKE 'ices3.%' ORDER BY SCHEMA_NAME",
    )
    .await;
    assert_eq!(listed, vec!["ices3.nsa".to_owned(), "ices3.nsb".to_owned()]);
}

#[tokio::test]
async fn m9_5c_rest_namespaces_multi_level_unreachable_and_credential_only() {
    let log = RestLog::default();
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["nsb"],["nsa"]]}"#.to_owned();
    let addr = serve_rest(log.clone()).await;
    let tmp = scratch("m95c-rest");
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icer PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            tmp.display()
        ))
        .await
        .unwrap();
    for sql in [
        "SHOW DATABASES FROM icer",
        "SHOW DATABASES IN icer",
        "SHOW SCHEMAS FROM icer",
    ] {
        let (cols, listed) = names_and_column(&session, sql).await;
        assert_eq!(cols, vec!["Database".to_owned()]);
        assert_eq!(listed, vec!["nsa".to_owned(), "nsb".to_owned()], "{sql}");
    }

    // 多级命名空间：SHOW 明确 Unsupported；schemata 中该目录缺席并警告。
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["nsa"],["a","b"]]}"#.to_owned();
    let (kind, msg) = err_of(&session, "SHOW DATABASES FROM icer").await;
    assert_eq!(kind, ErrorKind::Unsupported, "{msg}");
    assert!(msg.contains("multi-level namespaces"), "{msg}");
    let listed = first_col(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME LIKE 'icer.%'",
    )
    .await;
    assert!(listed.is_empty(), "{listed:?}");
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("multi-level")), "{w:?}");

    // 不可达 REST 目录：schemata 其余行照常返回并警告。
    *log.namespaces.lock().unwrap() = r#"{"namespaces":[["nsa"]]}"#.to_owned();
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead.local_addr().unwrap();
    drop(dead);
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icedown PROPERTIES ('type'='iceberg_rest', 'uri'='http://{dead_addr}/v1', 'warehouse'='{}')",
            tmp.display()
        ))
        .await
        .unwrap();
    let listed = first_col(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME IN ('app', 'icer.nsa', 'information_schema') ORDER BY SCHEMA_NAME",
    )
    .await;
    assert_eq!(
        listed,
        vec![
            "app".to_owned(),
            "icer.nsa".to_owned(),
            "information_schema".to_owned()
        ]
    );
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("icedown")), "{w:?}");

    // 已持久化的只含 credential 的目录：请求发出前拒绝，错误不含凭据。
    let mut props = BTreeMap::new();
    props.insert("type".to_owned(), "iceberg_rest".to_owned());
    props.insert("uri".to_owned(), format!("http://{addr}/v1"));
    props.insert("warehouse".to_owned(), tmp.display().to_string());
    props.insert("credential".to_owned(), "cred-id:cred-secret".to_owned());
    engine
        .catalog
        .create_external_catalog("persisted", ExternalCatalogKind::IcebergRest, props)
        .await
        .unwrap();
    // 其他 REST 目录会在 schemata 列举时访问 mock，先移除，便于核对没有请求发出。
    session
        .execute_sql("DROP EXTERNAL CATALOG icer")
        .await
        .unwrap();
    session
        .execute_sql("DROP EXTERNAL CATALOG icedown")
        .await
        .unwrap();
    // 此前 icer 的匿名 /namespaces 请求属于正常列举；此后只允许 credential 目录的令牌请求。
    let before = log.requests.lock().unwrap().len();
    for sql in ["SHOW DATABASES FROM persisted", "SHOW SCHEMAS IN persisted"] {
        let (kind, msg) = err_of(&session, sql).await;
        // mock 对 /v1/oauth/tokens 返回 200 与 `{}`（无 access_token），按设计 §2.3 映射为 AccessDenied。
        assert_eq!(kind, ErrorKind::AccessDenied, "{sql}: {msg}");
        assert!(
            !msg.contains("cred-secret") && !msg.contains("cred-id"),
            "{msg}"
        );
    }
    let listed = first_col(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME LIKE 'persisted.%'",
    )
    .await;
    assert!(listed.is_empty());
    let w = warnings(&session).await;
    assert!(w.iter().any(|m| m.contains("persisted")), "{w:?}");
    assert!(w.iter().all(|m| !m.contains("cred-secret")), "{w:?}");
    let requests = log.requests.lock().unwrap().clone();
    let after = &requests[before..];
    assert!(!after.is_empty(), "expected OAuth2 token requests");
    assert!(
        after.iter().all(|r| r.0.contains("/oauth/tokens")),
        "expected only oauth token requests after credential-only access, got {after:?}"
    );
    let _ = fs::remove_dir_all(&tmp);
}

/// 测试夹具：构造带 PARQUET:field_id 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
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

// ---------------------------------------------------------------- M9-6B

/// M9-6B 演化表：旧文件 id(1,int)、nm(2,string)、score(4,float)；
/// 当前 schema 经历列改名 nm→name、类型提升 int→long / float→double、
/// 新增带 initial-default 的列 extra(3)。
const M9_6B_SCHEMAS: &str = r#"[
  {"schema-id": 0, "fields": [
    {"id": 1, "name": "id", "required": true, "type": "int"},
    {"id": 2, "name": "nm", "required": false, "type": "string"},
    {"id": 4, "name": "score", "required": false, "type": "float"}]},
  {"schema-id": 1, "fields": [
    {"id": 1, "name": "id", "required": true, "type": "long"},
    {"id": 2, "name": "name", "required": false, "type": "string"},
    {"id": 4, "name": "score", "required": false, "type": "double"},
    {"id": 3, "name": "extra", "required": false, "type": "string", "initial-default": "dflt"}]}
]"#;

fn m9_6b_parquet() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int32, false, 1),
        fid("nm", DataType::Utf8, true, 2),
        fid("score", DataType::Float32, true, 4),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(arrow::array::Int32Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec![Some("a"), Some("b"), None])),
            Arc::new(arrow::array::Float32Array::from(vec![
                Some(1.5f32),
                None,
                Some(-2.25),
            ])),
        ],
    )
    .unwrap();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buffer
}

fn m9_6b_entry(file_path: String, size: usize) -> ManifestEntryWrite {
    ManifestEntryWrite {
        status: 1,
        sequence_number: Some(0),
        file: DataFileEntry {
            content: DataFileContent::Data,
            file_path,
            file_format: IcebergFileFormat::Parquet,
            record_count: 3,
            file_size_in_bytes: size as i64,
            sequence_number: 0,
            equality_ids: Vec::new(),
            partition: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
        },
    }
}

fn m9_6b_list_entry(manifest_path: String, len: usize) -> ManifestFileEntry {
    ManifestFileEntry {
        manifest_path,
        manifest_length: len as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: None,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }
}

fn m9_6b_metadata(location: &str, list: &str) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-m9-6b",
          "location": "{location}",
          "current-schema-id": 1,
          "schemas": {M9_6B_SCHEMAS},
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{list}", "schema-id": 0}}]
        }}"#
    )
}

/// 在本地 `<warehouse>/ns/evo` 写演化表，返回表根目录。
fn m9_6b_write_local(warehouse: &Path) -> PathBuf {
    let root = warehouse.join("ns").join("evo");
    let data = root.join("data").join("old.parquet");
    fs::create_dir_all(data.parent().unwrap()).unwrap();
    let parquet = m9_6b_parquet();
    fs::write(&data, &parquet).unwrap();
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    let manifest = write_manifest_avro(&[m9_6b_entry(
        format!("file://{}", data.display()),
        parquet.len(),
    )])
    .unwrap();
    let manifest_path = metadata_dir.join("snap-m0.avro");
    fs::write(&manifest_path, &manifest).unwrap();
    let list = write_manifest_list_avro(&[m9_6b_list_entry(
        format!("file://{}", manifest_path.display()),
        manifest.len(),
    )])
    .unwrap();
    let list_path = metadata_dir.join("snap-m0-list.avro");
    fs::write(&list_path, &list).unwrap();
    fs::write(
        metadata_dir.join("v1.metadata.json"),
        m9_6b_metadata(
            &format!("file://{}", root.display()),
            &format!("file://{}", list_path.display()),
        ),
    )
    .unwrap();
    root
}

/// 在 S3 `<prefix>/ns/evo` 放同一张演化表。
fn m9_6b_seed_s3(fake: &FakeS3, bucket: &str, prefix: &str) {
    let table_prefix = format!("{prefix}/ns/evo");
    let data_key = format!("{table_prefix}/data/old.parquet");
    let parquet = m9_6b_parquet();
    fake.put(&data_key, parquet.clone());
    let manifest = write_manifest_avro(&[m9_6b_entry(
        format!("s3://{bucket}/{data_key}"),
        parquet.len(),
    )])
    .unwrap();
    let manifest_key = format!("{table_prefix}/metadata/snap-m0.avro");
    fake.put(&manifest_key, manifest.clone());
    let list = write_manifest_list_avro(&[m9_6b_list_entry(
        format!("s3://{bucket}/{manifest_key}"),
        manifest.len(),
    )])
    .unwrap();
    let list_key = format!("{table_prefix}/metadata/snap-m0-list.avro");
    fake.put(&list_key, list);
    fake.put(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        m9_6b_metadata(
            &format!("s3://{bucket}/{table_prefix}"),
            &format!("s3://{bucket}/{list_key}"),
        )
        .into_bytes(),
    );
}

type Triple = (String, String, String);

fn m9_6b_expected() -> Vec<Triple> {
    vec![
        ("id".to_owned(), "BIGINT".to_owned(), "NO".to_owned()),
        ("name".to_owned(), "STRING".to_owned(), "YES".to_owned()),
        ("score".to_owned(), "DOUBLE".to_owned(), "YES".to_owned()),
        ("extra".to_owned(), "STRING".to_owned(), "YES".to_owned()),
    ]
}

/// `SELECT *` 结果 schema 的 (列名, 类型, 可空)。
async fn m9_6b_select_star_triples(session: &EmbeddedSession<'_>, table: &str) -> Vec<Triple> {
    let output = session
        .execute_sql(&format!("SELECT * FROM {table} ORDER BY id"))
        .await
        .unwrap();
    let QueryOutput::Rows { schema, mut stream } = output else {
        panic!("rows");
    };
    while let Some(batch) = stream.next().await {
        batch.unwrap();
    }
    schema
        .fields()
        .iter()
        .map(|f| {
            (
                f.name().clone(),
                ferrolap_query::external_column_type(f.data_type()),
                if f.is_nullable() { "YES" } else { "NO" }.to_owned(),
            )
        })
        .collect()
}

async fn m9_6b_info_columns(session: &EmbeddedSession<'_>, schema: &str) -> Vec<Triple> {
    rows_of(
        session,
        &format!(
            "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.columns WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = 'evo' ORDER BY ORDINAL_POSITION"
        ),
    )
    .await
    .1
    .into_iter()
    .map(|r| {
        (
            r[0].clone().unwrap(),
            r[1].clone().unwrap(),
            r[2].clone().unwrap(),
        )
    })
    .collect()
}

/// 全部结果行，单元格用 Arrow 文本格式（NULL 记为 "NULL"）。
async fn m9_6b_text_rows(session: &EmbeddedSession<'_>, sql: &str) -> Vec<String> {
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    let output = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows for {sql}");
    };
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let opts = FormatOptions::default().with_null("NULL");
        let fmts: Vec<ArrayFormatter> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
            .collect();
        for r in 0..batch.num_rows() {
            let cells: Vec<String> = fmts.iter().map(|f| f.value(r).to_string()).collect();
            out.push(cells.join("|"));
        }
    }
    out
}

/// 校验演化表在 `catalog.ns.evo` 上 DESC / DESCRIBE / SHOW COLUMNS /
/// information_schema.columns 与 SELECT * 的列名、类型、可空性一致，并校验数据。
async fn m9_6b_assert_consistent(session: &EmbeddedSession<'_>, catalog: &str) {
    let table = format!("{catalog}.ns.evo");
    let expected = m9_6b_expected();
    for sql in [
        format!("DESC {table}"),
        format!("DESCRIBE {table}"),
        format!("SHOW COLUMNS FROM {table}"),
    ] {
        assert_eq!(desc_triples(session, &sql).await, expected, "{sql}");
    }
    session
        .execute_sql(&format!("USE {catalog}.ns"))
        .await
        .unwrap();
    assert_eq!(desc_triples(session, "DESC evo").await, expected);
    assert_eq!(
        desc_triples(session, "SHOW COLUMNS FROM evo").await,
        expected
    );
    let info = m9_6b_info_columns(session, &format!("{catalog}.ns")).await;
    assert_eq!(info, expected);
    let select = m9_6b_select_star_triples(session, &table).await;
    assert_eq!(select, expected);
    assert_eq!(
        m9_6b_text_rows(session, &format!("SELECT * FROM {table} ORDER BY id")).await,
        vec!["1|a|1.5|dflt", "2|b|NULL|dflt", "3|NULL|-2.25|dflt"]
    );
}

#[tokio::test]
async fn m9_6b_local_evolved_desc_information_schema_and_select_star_agree() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("m9-6b-local");
    let wh = tmp.join("wh");
    m9_6b_write_local(&wh);
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice6b PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    m9_6b_assert_consistent(&session, "ice6b").await;
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_6b_s3_evolved_desc_information_schema_and_select_star_agree() {
    let bucket = "ferrolap-m96b";
    let fake = FakeS3::start(bucket).await;
    let prefix = "m9-6b/wh";
    m9_6b_seed_s3(&fake, bucket, prefix);
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice6bs3 PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='s3://{bucket}/{prefix}', 'storage.backend'='s3', 'storage.endpoint'='{}', 'storage.bucket'='{bucket}', 'storage.access_key'='AKIDTEST', 'storage.secret_key'='test-secret')",
            fake.endpoint()
        ))
        .await
        .unwrap();
    m9_6b_assert_consistent(&session, "ice6bs3").await;
}

#[tokio::test]
async fn m9_6b_rest_evolved_desc_information_schema_and_select_star_agree() {
    let tmp = scratch("m9-6b-rest");
    let wh = tmp.join("wh");
    let root = m9_6b_write_local(&wh);
    let metadata_uri = format!("file://{}/metadata/v1.metadata.json", root.display());
    let addr = serve_rest_m9_6b(metadata_uri).await;
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice6br PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    m9_6b_assert_consistent(&session, "ice6br").await;
    let _ = fs::remove_dir_all(&tmp);
}

/// REST 目录模拟：loadTable 只返回 warehouse 内的 `metadata-location`。
async fn serve_rest_m9_6b(metadata_uri: String) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let metadata_uri = metadata_uri.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let metadata_uri = metadata_uri.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        let body = if path.contains("/tables/") {
                            format!(r#"{{"metadata-location":"{metadata_uri}"}}"#)
                        } else if path.ends_with("/namespaces") {
                            r#"{"namespaces":[["ns"]]}"#.to_owned()
                        } else {
                            r#"{"identifiers":[{"namespace":["ns"],"name":"evo"}]}"#.to_owned()
                        };
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

#[tokio::test]
async fn m9_6b_insert_select_from_evolved_external_table() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("m9-6b-insert");
    let wh = tmp.join("wh");
    m9_6b_write_local(&wh);
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice6bi PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    let expected = vec!["1|a|1.5|dflt", "2|b|NULL|dflt", "3|NULL|-2.25|dflt"];
    session.execute_sql("CREATE DATABASE app6b").await.unwrap();
    // 内部 Duplicate 列存表。
    session
        .execute_sql(
            "CREATE TABLE app6b.dup (id BIGINT, name VARCHAR(20), score DOUBLE, extra VARCHAR(20)) DUPLICATE KEY (id)",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO app6b.dup SELECT * FROM ice6bi.ns.evo")
        .await
        .unwrap();
    assert_eq!(
        m9_6b_text_rows(&session, "SELECT * FROM app6b.dup ORDER BY id").await,
        expected
    );
    // 内部 PRIMARY KEY 行表。
    session
        .execute_sql(
            "CREATE TABLE app6b.pk (id BIGINT NOT NULL, name VARCHAR(20), score DOUBLE, extra VARCHAR(20)) PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO app6b.pk SELECT * FROM ice6bi.ns.evo")
        .await
        .unwrap();
    assert_eq!(
        m9_6b_text_rows(&session, "SELECT * FROM app6b.pk ORDER BY id").await,
        expected
    );
    // 重复主键导入仍按 AlreadyExists(UniqueKey) 拒绝。
    let (kind, msg) = err_of(&session, "INSERT INTO app6b.pk SELECT * FROM ice6bi.ns.evo").await;
    assert_eq!(
        kind,
        ErrorKind::AlreadyExists(ferrolap_common::AlreadyExistsTarget::UniqueKey),
        "{msg}"
    );
    assert_eq!(
        m9_6b_text_rows(&session, "SELECT * FROM app6b.pk ORDER BY id").await,
        expected
    );
    // 写入外部表仍 Unsupported。
    assert_eq!(
        err_of(
            &session,
            "INSERT INTO ice6bi.ns.evo SELECT * FROM ice6bi.ns.evo"
        )
        .await
        .0,
        ErrorKind::Unsupported
    );
    let _ = fs::remove_dir_all(&tmp);
}

fn m9_6b_metric(text: &str, name: &str) -> u64 {
    text.lines()
        .find_map(|l| l.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("missing {name} in:\n{text}"))
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test]
async fn m9_6b_iceberg_metrics_follow_prune_and_cache_behavior() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("m9-6b-metrics");
    let wh = tmp.join("wh");
    m9_6b_write_local(&wh);
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice6bm PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            wh.display()
        ))
        .await
        .unwrap();
    let names = [
        "ferrolap_iceberg_manifests_total",
        "ferrolap_iceberg_manifests_pruned_total",
        "ferrolap_iceberg_files_total",
        "ferrolap_iceberg_files_pruned_total",
        "ferrolap_iceberg_cache_hits_total",
        "ferrolap_iceberg_cache_misses_total",
        "ferrolap_iceberg_cache_evictions_total",
    ];
    let before = engine.ops_metrics().render();
    for n in names {
        assert!(before.contains(&format!("# TYPE {n} counter")), "{n}");
        assert_eq!(m9_6b_metric(&before, n), 0, "{n}");
    }
    // 带过滤条件的外部表查询。
    assert_eq!(
        m9_6b_text_rows(
            &session,
            "SELECT id, name FROM ice6bm.ns.evo WHERE id >= 2 ORDER BY id"
        )
        .await,
        vec!["2|b", "3|NULL"]
    );
    let first = engine.ops_metrics().render();
    let snap1: Vec<u64> = names.iter().map(|n| m9_6b_metric(&first, n)).collect();
    assert_eq!(snap1[0], 1, "manifests_total: {snap1:?}");
    assert_eq!(snap1[1], 0, "manifests_pruned: {snap1:?}");
    assert_eq!(snap1[2], 1, "files_total: {snap1:?}");
    assert_eq!(snap1[3], 0, "files_pruned: {snap1:?}");
    assert!(snap1[5] > 0, "first load must miss cache: {snap1:?}");

    // 二次相同查询：命中数递增，未命中数不变；裁剪计数按每次扫描累加。
    session
        .execute_sql("SELECT id, name FROM ice6bm.ns.evo WHERE id >= 2 ORDER BY id")
        .await
        .unwrap();
    let second = engine.ops_metrics().render();
    let snap2: Vec<u64> = names.iter().map(|n| m9_6b_metric(&second, n)).collect();
    assert!(snap2[4] > snap1[4], "hits: {snap1:?} -> {snap2:?}");
    assert_eq!(snap2[5], snap1[5], "misses: {snap1:?} -> {snap2:?}");
    assert_eq!(snap2[0], 2);
    assert_eq!(snap2[2], 2);
    assert_eq!(snap2[6], snap1[6]);
    assert_eq!(
        engine.ops_metrics().iceberg_snapshot().to_vec(),
        snap2,
        "snapshot must match rendered text"
    );

    // 另一个 Engine 的计数互不串扰。
    let other = Engine::open();
    assert_eq!(other.ops_metrics().iceberg_snapshot(), [0; 7]);
    let _ = fs::remove_dir_all(&tmp);
}
