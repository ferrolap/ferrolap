//! S1-L6 端到端测试：Secret 信封加密 DDL、脱敏、Kafka Secret 校验与 `FILES()` 读 S3。

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use ferrolap_catalog::{MasterKey, MemMetaStore, SecretKind, StaticMasterKeyProvider};
use ferrolap_common::{Config, ErrorKind};
use ferrolap_protocol::QueryOutput;
use ferrolap_storage_api::s3::Credentials;
use futures::TryStreamExt;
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
struct FakeS3State {
    bucket: String,
    objects: BTreeMap<String, Bytes>,
    last_auth_headers: Vec<String>,
}

#[derive(Clone)]
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<FakeS3State>>,
}

impl FakeS3 {
    async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(FakeS3State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
            last_auth_headers: Vec::new(),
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
        if let Some(auth) = parts.headers.get("authorization")
            && let Ok(text) = auth.to_str()
        {
            self.state
                .lock()
                .unwrap()
                .last_auth_headers
                .push(text.to_owned());
        }
        let _ = body.collect().await;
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
            Method::GET => match self.state.lock().unwrap().objects.get(&key) {
                Some(bytes) => Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", bytes.len().to_string())
                    .header("etag", "\"fake\"")
                    .body(Full::new(bytes.clone()))
                    .unwrap(),
                None => xml_error(StatusCode::NOT_FOUND, "NoSuchKey"),
            },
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

fn build_parquet_bytes(rows: &[(i64, &str)]) -> Bytes {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let names: Vec<&str> = rows.iter().map(|(_, n)| *n).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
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

fn expect_err(res: ferrolap_common::Result<QueryOutput>) -> ferrolap_common::Error {
    match res {
        Ok(_) => panic!("expected SQL error, got Ok"),
        Err(err) => err,
    }
}

async fn collect_batches(output: QueryOutput) -> Vec<RecordBatch> {
    match output {
        QueryOutput::Rows { stream, .. } => stream.try_collect().await.unwrap(),
        _ => panic!("expected Rows output"),
    }
}

fn engine_with_test_key() -> Engine {
    let key = MasterKey::new("test-v1", [0x5Au8; 32]);
    Engine::open().with_master_key_provider(Arc::new(StaticMasterKeyProvider::new(key)))
}

#[tokio::test]
async fn secret_ddl_show_redaction_kafka_validation_and_persistence() {
    // 1. 未配置主密钥时引擎正常启动，但 CREATE SECRET 返回明确 InvalidArgument
    let unconfigured_engine =
        Engine::open().with_master_key_provider(Arc::new(StaticMasterKeyProvider::unconfigured()));
    let s0 = unconfigured_engine.open_embedded_session();
    let err = expect_err(
        s0.execute_sql(
            "CREATE SECRET s_no_key ('type'='s3', 'access_key'='AK', 'secret_key'='SK')",
        )
        .await,
    );
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    assert!(err.message().contains("FERROLAP_MASTER_KEY"));

    // 2. 通过 [security] master_key_file 配置主密钥并验证持久化重载
    let key_dir = std::env::temp_dir().join(format!("ferrolap-s1l6-key-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&key_dir).unwrap();
    let key_file = key_dir.join("master.key");
    let hex_master_key = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
    std::fs::write(&key_file, format!("{hex_master_key}\n")).unwrap();

    let mut config = Config::default();
    config.security.master_key_file = Some(key_file.to_string_lossy().into_owned());
    let shared_meta: Arc<dyn ferrolap_catalog::MetaStore> = Arc::new(MemMetaStore::new());
    let engine1 = Engine::open_with_config_and_store(&config, Arc::clone(&shared_meta)).unwrap();
    let sess1 = engine1.open_embedded_session();

    sess1
        .execute_sql(
            "CREATE SECRET s3_sec ('type'='s3', 'access_key'='AKIA_SENSITIVE_1', 'secret_key'='SK_TOP_SECRET_999', 'region'='us-east-1')",
        )
        .await
        .unwrap();
    sess1
        .execute_sql(
            "CREATE SECRET kafka_sec ('type'='kafka', 'sasl_mechanism'='SCRAM-SHA-256', 'sasl_username'='k_user_sec', 'sasl_password'='k_pass_secret_888', 'security_protocol'='sasl_ssl')",
        )
        .await
        .unwrap();

    // 重复创建不带 IF NOT EXISTS -> Conflict；带 IF NOT EXISTS -> 成功
    let dup_err = expect_err(
        sess1
            .execute_sql(
                "CREATE SECRET s3_sec ('type'='s3', 'access_key'='AK2', 'secret_key'='SK2')",
            )
            .await,
    );
    assert_eq!(dup_err.kind(), &ErrorKind::Conflict);
    sess1
        .execute_sql(
            "CREATE SECRET IF NOT EXISTS s3_sec ('type'='s3', 'access_key'='AK2', 'secret_key'='SK2')",
        )
        .await
        .unwrap();

    // 模拟重启：共享同一 MetaStore 与同一 master_key_file 重新打开 Engine
    let engine2 = Engine::open_with_config_and_store(&config, Arc::clone(&shared_meta)).unwrap();
    let sess2 = engine2.open_embedded_session();

    // SHOW SECRETS 只返回 name, kind, created_at, key_id 四列，绝不含明文与主密钥
    let batches = collect_batches(sess2.execute_sql("SHOW SECRETS").await.unwrap()).await;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_columns(), 4);
    assert_eq!(batch.schema().field(0).name(), "name");
    assert_eq!(batch.schema().field(1).name(), "kind");
    assert_eq!(batch.schema().field(2).name(), "created_at");
    assert_eq!(batch.schema().field(3).name(), "key_id");
    assert_eq!(batch.num_rows(), 2);
    let names = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let kinds = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let key_ids = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(names.value(0), "kafka_sec");
    assert_eq!(kinds.value(0), "kafka");
    assert_eq!(key_ids.value(0), "file-v1");
    assert_eq!(names.value(1), "s3_sec");
    assert_eq!(kinds.value(1), "s3");
    assert_eq!(key_ids.value(1), "file-v1");
    let show_dump = format!("{batch:?}");
    for sensitive in [
        "AKIA_SENSITIVE_1",
        "SK_TOP_SECRET_999",
        "k_user_sec",
        "k_pass_secret_888",
        hex_master_key,
    ] {
        assert!(
            !show_dump.contains(sensitive),
            "SHOW SECRETS leaked {sensitive}"
        );
    }

    // S1-L7 Kafka Secret 类型校验与解密往返
    let kafka_meta = engine2
        .secret_store()
        .require_secret_kind("kafka_sec", SecretKind::Kafka)
        .await
        .unwrap();
    assert_eq!(kafka_meta.kind, SecretKind::Kafka);
    let kafka_payload = engine2
        .secret_store()
        .get_kafka_secret("kafka_sec")
        .await
        .unwrap();
    assert_eq!(kafka_payload.sasl_mechanism, "SCRAM-SHA-256");
    assert_eq!(kafka_payload.sasl_username, "k_user_sec");
    assert_eq!(kafka_payload.sasl_password, "k_pass_secret_888");
    assert_eq!(kafka_payload.security_protocol.as_deref(), Some("sasl_ssl"));
    assert_eq!(
        engine2
            .secret_store()
            .require_secret_kind("s3_sec", SecretKind::Kafka)
            .await
            .unwrap_err()
            .kind(),
        &ErrorKind::InvalidArgument
    );

    // DROP SECRET：正常删除、IF EXISTS、不存在报错
    sess2.execute_sql("DROP SECRET s3_sec").await.unwrap();
    sess2
        .execute_sql("DROP SECRET IF EXISTS s3_sec")
        .await
        .unwrap();
    let drop_err = expect_err(sess2.execute_sql("DROP SECRET s3_sec").await);
    assert_eq!(drop_err.kind(), &ErrorKind::InvalidArgument);

    let _ = std::fs::remove_dir_all(&key_dir);
}

#[tokio::test]
async fn files_s3_end_to_end_formats_wildcard_insert_and_credentials() {
    let fake = FakeS3::start("data-bucket").await;
    fake.put_object("csv/data.csv", "1,alice\n2,bob\n");
    fake.put_object(
        "parquet/part-01.parquet",
        build_parquet_bytes(&[(1, "alpha"), (2, "beta")]),
    );
    fake.put_object(
        "parquet/part-02.parquet",
        build_parquet_bytes(&[(3, "gamma")]),
    );
    // 嵌套子目录中的文件不应被单层通配 `parquet/*.parquet` 匹配
    fake.put_object(
        "parquet/nested/ignored.parquet",
        build_parquet_bytes(&[(99, "ignored")]),
    );
    fake.put_object(
        "json/doc.json",
        r#"[{"id":"10","name":"doc_a"},{"id":"20","name":"doc_b"}]"#,
    );
    fake.put_object(
        "json/lines.ndjson",
        "{\"id\":\"30\",\"name\":\"nd_a\"}\n{\"id\":\"40\",\"name\":\"nd_b\"}\n",
    );

    let engine = engine_with_test_key();
    let session = engine.open_embedded_session();

    // 创建 S3 Secret（含 endpoint / region）与 Kafka Secret（用于测试类型错配）
    session
        .execute_sql(&format!(
            "CREATE SECRET s3_cred ('type'='s3', 'access_key'='AKIDTEST', 'secret_key'='test-secret-key', 'region'='us-east-1', 'endpoint'='{}')",
            fake.endpoint()
        ))
        .await
        .unwrap();
    session
        .execute_sql(
            "CREATE SECRET kafka_only ('type'='kafka', 'sasl_mechanism'='PLAIN', 'sasl_username'='u', 'sasl_password'='p')",
        )
        .await
        .unwrap();

    // 1. CSV（带 column_separator）
    let csv_batches = collect_batches(
        session
            .execute_sql(
                "SELECT column_1, column_2 FROM FILES('path'='s3://data-bucket/csv/data.csv', 'format'='csv', 'column_separator'=',', 'credential'='s3_cred') ORDER BY column_1",
            )
            .await
            .unwrap(),
    )
    .await;
    let csv_rows: usize = csv_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(csv_rows, 2);

    // 2. 单对象 Parquet
    let pq_batches = collect_batches(
        session
            .execute_sql(
                "SELECT id, name FROM FILES('path'='s3://data-bucket/parquet/part-01.parquet', 'format'='parquet', 'credential'='s3_cred') ORDER BY id",
            )
            .await
            .unwrap(),
    )
    .await;
    let pq_rows: usize = pq_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(pq_rows, 2);

    // 3. 前缀单层通配 *.parquet（按字典序读取 part-01 + part-02，忽略 nested/ignored.parquet）
    let glob_batches = collect_batches(
        session
            .execute_sql(
                "SELECT id, name FROM FILES('path'='s3://data-bucket/parquet/*.parquet', 'format'='parquet', 'credential'='s3_cred') ORDER BY id",
            )
            .await
            .unwrap(),
    )
    .await;
    let ids: Vec<i64> = glob_batches
        .iter()
        .flat_map(|b| {
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(ids, vec![1, 2, 3]);

    // 4. JSON 与 NDJSON
    let json_batches = collect_batches(
        session
            .execute_sql(
                "SELECT id, name FROM FILES('path'='s3://data-bucket/json/doc.json', 'format'='json', 'credential'='s3_cred') ORDER BY id",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        json_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );

    let ndjson_batches = collect_batches(
        session
            .execute_sql(
                "SELECT id, name FROM FILES('path'='s3://data-bucket/json/lines.ndjson', 'format'='ndjson', 'credential'='s3_cred') ORDER BY id",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        ndjson_batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );

    // 5. INSERT INTO t SELECT ... FROM FILES(s3://...) 端到端写入表
    session
        .execute_sql("CREATE DATABASE s1l6_db")
        .await
        .unwrap();
    session.execute_sql("USE s1l6_db").await.unwrap();
    session
        .execute_sql("CREATE TABLE items (id BIGINT NOT NULL, name VARCHAR(64) NOT NULL)")
        .await
        .unwrap();
    session
        .execute_sql(
            "INSERT INTO items SELECT id, name FROM FILES('path'='s3://data-bucket/parquet/*.parquet', 'format'='parquet', 'credential'='s3_cred')",
        )
        .await
        .unwrap();
    let table_batches = collect_batches(
        session
            .execute_sql("SELECT id, name FROM items ORDER BY id")
            .await
            .unwrap(),
    )
    .await;
    let table_ids: Vec<i64> = table_batches
        .iter()
        .flat_map(|b| {
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(table_ids, vec![1, 2, 3]);

    // 6. 引用非 S3 类型 Secret -> InvalidArgument
    let wrong_secret = expect_err(
        session
            .execute_sql(&format!(
                "SELECT * FROM FILES('path'='s3://data-bucket/csv/data.csv', 'format'='csv', 'credential'='kafka_only', 'endpoint'='{}')",
                fake.endpoint()
            ))
            .await,
    );
    assert_eq!(wrong_secret.kind(), &ErrorKind::InvalidArgument);

    // 7. 未携带 credential 且无默认凭据 -> AccessDenied（仅当进程未设 AWS 环境变量时断言）
    if std::env::var_os("AWS_ACCESS_KEY_ID").is_none() {
        let denied = expect_err(
            session
                .execute_sql(&format!(
                    "SELECT * FROM FILES('path'='s3://data-bucket/csv/data.csv', 'format'='csv', 'endpoint'='{}')",
                    fake.endpoint()
                ))
                .await,
        );
        assert_eq!(denied.kind(), &ErrorKind::AccessDenied);
    }

    // 8. 未携带 credential 但提供默认凭据时读取成功
    let mut engine_default = Engine::open();
    engine_default
        .executor
        .set_default_s3_credentials(Credentials::new("AKID_DEFAULT", "default-secret"));
    let sess_def = engine_default.open_embedded_session();
    let def_batches = collect_batches(
        sess_def
            .execute_sql(&format!(
                "SELECT * FROM FILES('path'='s3://data-bucket/parquet/part-01.parquet', 'format'='parquet', 'endpoint'='{}')",
                fake.endpoint()
            ))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        def_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        2
    );

    // 9. 通配超过 1000 个对象返回 ResourceExhausted
    let fake_many = FakeS3::start("many-bucket").await;
    for i in 0..=1000 {
        fake_many.put_object(&format!("bulk/f-{i:04}.csv"), "1,x\n");
    }
    let too_many = expect_err(
        session
            .execute_sql(&format!(
                "SELECT * FROM FILES('path'='s3://many-bucket/bulk/*.csv', 'format'='csv', 'credential'='s3_cred', 'endpoint'='{}')",
                fake_many.endpoint()
            ))
            .await,
    );
    assert_eq!(too_many.kind(), &ErrorKind::ResourceExhausted);
}

#[tokio::test]
async fn create_secret_unquoted_value_is_not_echoed_by_session() {
    let engine = engine_with_test_key();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE SECRET s1 ('type' = 's3', 'access_key' = 'AKOK', 'secret_key' = LEAKVALUE_UNQUOTED)",
        "DROP SECRET s1 LEAKVALUE_UNQUOTED",
    ] {
        let err = expect_err(session.execute_sql(sql).await);
        assert!(
            !err.message().contains("LEAKVALUE_UNQUOTED"),
            "{sql}: {err}"
        );
        assert!(
            err.message()
                .contains("invalid CREATE SECRET or DROP SECRET syntax"),
            "{sql}: {err}"
        );
    }
}
