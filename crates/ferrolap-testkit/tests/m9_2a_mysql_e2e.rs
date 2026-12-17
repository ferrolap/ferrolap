//! M9-2A：Iceberg S3/MinIO warehouse 经真实 MySQL 线协议的端到端回归。
//!
//! 进程内 FakeS3（`127.0.0.1:0`，不依赖外部 MinIO）+ `mysql_async` TCP。
//! Avro Manifest / metadata 在运行时生成；Parquet 取自 `tests/fixtures/m9_iceberg`。
//! 零新依赖；不触碰受保护端口。

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ferrolap_common::Config;
use ferrolap_server::Server;
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Error as MysqlError, OptsBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

/// 显著特征凭据，用于断言任何 MySQL 返回文本都不含明文。
const ACCESS_KEY: &str = "AKIA_M92A_PLAINTEXT_MARKER_7f3a";
const SECRET_KEY: &str = "SECRET_M92A_PLAINTEXT_MARKER_9c1b";
const SESSION_TOKEN: &str = "TOKEN_M92A_PLAINTEXT_MARKER_4e2d";

const SECRET_MARKERS: &[&str] = &[ACCESS_KEY, SECRET_KEY, SESSION_TOKEN];

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrolap-m9-2a-mysql-e2e-{tag}-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn config_path(&self) -> PathBuf {
        let path = self.0.join("ferrolap.toml");
        fs::write(
            &path,
            format!(
                "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[http]\nenabled = false\n[storage]\ndata_dir = \"{}\"\nbackend = \"local\"\n",
                self.data().display()
            ),
        )
        .unwrap();
        path
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start_server(config: &Path) -> Arc<Server> {
    ferrolap_server::run_with(Some(config)).expect("ferrolapd assembles")
}

fn listen_cfg(path: &Path) -> Config {
    let mut config = Config::load_path(path).unwrap();
    config.mysql.port = 0;
    config.http.enabled = false;
    config
}

fn opts(addr: SocketAddr) -> OptsBuilder {
    OptsBuilder::default()
        .ip_or_hostname(addr.ip().to_string())
        .tcp_port(addr.port())
        .user(Some("root".to_owned()))
        .pass(Some(String::new()))
        .prefer_socket(false)
        .max_allowed_packet(Some(16 * 1024 * 1024))
        .wait_timeout(Some(28_800))
}

async fn connect(addr: SocketAddr) -> Conn {
    Conn::new(opts(addr)).await.expect("mysql connect")
}

fn expect_server_error(err: MysqlError, errno: u16, sqlstate: &str, msg_needles: &[&str]) {
    match err {
        MysqlError::Server(server) => {
            assert_eq!(server.code, errno, "{server:?}");
            assert_eq!(server.state, sqlstate, "{server:?}");
            assert_no_secrets(&server.message);
            for needle in msg_needles {
                assert!(
                    server.message.contains(needle),
                    "expected error message to contain {needle:?}, got: {}",
                    server.message
                );
            }
        }
        other => panic!("expected server error {errno}/{sqlstate}, got {other:?}"),
    }
}

fn assert_no_secrets(text: &str) {
    for marker in SECRET_MARKERS {
        assert!(
            !text.contains(marker),
            "credential plaintext leaked in: {text}"
        );
    }
}

fn assert_rows_no_secrets(rows: &[Vec<String>]) {
    for row in rows {
        for cell in row {
            assert_no_secrets(cell);
        }
    }
}

async fn query_rows(conn: &mut Conn, sql: &str) -> Vec<Vec<String>> {
    let result = conn
        .query_iter(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows: Vec<mysql_async::Row> = result.collect_and_drop().await.unwrap();
    rows.into_iter()
        .map(|row| {
            (0..row.len())
                .map(|i| match row.as_ref(i) {
                    None | Some(mysql_async::Value::NULL) => "NULL".to_owned(),
                    Some(mysql_async::Value::Bytes(b)) => String::from_utf8_lossy(b).into_owned(),
                    Some(mysql_async::Value::Int(v)) => v.to_string(),
                    Some(mysql_async::Value::UInt(v)) => v.to_string(),
                    Some(mysql_async::Value::Float(v)) => v.to_string(),
                    Some(mysql_async::Value::Double(v)) => v.to_string(),
                    Some(other) => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

async fn exec_ok(conn: &mut Conn, sql: &str) -> u64 {
    let result = conn
        .query_iter(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let affected = result.affected_rows();
    result.drop_result().await.unwrap();
    affected
}

async fn exec_err(conn: &mut Conn, sql: &str) -> MysqlError {
    match conn.query_iter(sql).await {
        Ok(result) => {
            let _ = result.drop_result().await;
            panic!("{sql}: expected error");
        }
        Err(err) => err,
    }
}

const AVRO_SYNC: [u8; 16] = *b"ferrolap-m9-e2e!";
const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},{"name":"deleted_rows_count","type":"long","field-id":514},{"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]},"element-id":508}],"default":null,"field-id":507}]}"#;

const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},{"name":"data_file","type":{"type":"record","name":"r2","fields":[{"name":"content","type":"int","field-id":134},{"name":"file_path","type":"string","field-id":100},{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102},{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},{"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]},"element-id":116}],"default":null,"field-id":108},{"name":"value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]},"element-id":119}],"default":null,"field-id":109},{"name":"null_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]},"element-id":121}],"default":null,"field-id":110},{"name":"nan_value_counts","type":["null",{"type":"array","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]},"element-id":138}],"default":null,"field-id":137},{"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]},"element-id":126}],"default":null,"field-id":125},{"name":"upper_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]},"element-id":129}],"default":null,"field-id":128},{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","items":"long","element-id":133}],"default":null,"field-id":132},{"name":"equality_ids","type":["null",{"type":"array","items":"int","element-id":136}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]},"field-id":2}]}"#;

fn avro_long(out: &mut Vec<u8>, value: i64) {
    let mut n = ((value << 1) ^ (value >> 63)) as u64;
    while n >= 0x80 {
        out.push((n as u8 & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn avro_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    avro_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

fn avro_ocf(schema: &str, count: i64, records: &[u8]) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    avro_long(&mut out, 2);
    avro_bytes(&mut out, b"avro.schema");
    avro_bytes(&mut out, schema.as_bytes());
    avro_bytes(&mut out, b"avro.codec");
    avro_bytes(&mut out, b"null");
    avro_long(&mut out, 0);
    out.extend_from_slice(&AVRO_SYNC);
    avro_long(&mut out, count);
    avro_long(&mut out, records.len() as i64);
    out.extend_from_slice(records);
    out.extend_from_slice(&AVRO_SYNC);
    out
}

fn manifest_list_avro_uri(
    manifest_uri: &str,
    manifest_len: usize,
    added: i64,
    deleted: i64,
) -> Vec<u8> {
    let mut rec = Vec::new();
    avro_bytes(&mut rec, manifest_uri.as_bytes());
    avro_long(&mut rec, manifest_len as i64);
    for v in [0, 0, 0, 0, 1, added, 0, deleted, 0, 0, 0] {
        avro_long(&mut rec, v);
    }
    avro_long(&mut rec, 0);
    avro_ocf(MANIFEST_LIST_SCHEMA, 1, &rec)
}

fn manifest_avro_uri(entries: &[(i64, &str, i64, i64)]) -> Vec<u8> {
    let mut rec = Vec::new();
    for (status, uri, size, records) in entries {
        avro_long(&mut rec, *status);
        for v in [1, 1, 1, 0, 1, 0] {
            avro_long(&mut rec, v);
        }
        avro_long(&mut rec, 0);
        avro_bytes(&mut rec, uri.as_bytes());
        avro_bytes(&mut rec, b"PARQUET");
        avro_long(&mut rec, *records);
        avro_long(&mut rec, *size);
        rec.extend_from_slice(&[0; 10]);
    }
    avro_ocf(MANIFEST_SCHEMA, entries.len() as i64, &rec)
}

fn fixture_bytes(name: &str) -> Vec<u8> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/m9_iceberg")
        .join(name);
    fs::read(path).unwrap()
}

fn seed_s3_table(fake: &FakeS3, bucket: &str, table_prefix: &str, with_deleted: bool) {
    let put = |key: &str, body: Vec<u8>| {
        fake.put_object_in_bucket(bucket, key, body.clone());
        let primary = fake.primary_bucket();
        if bucket != primary {
            // ObjectStore always talks to storage.bucket; mirror so sandbox bypass reads succeed.
            fake.put_object_in_bucket(&primary, key, body);
        }
    };
    let live = fixture_bytes("live.parquet");
    let live_key = format!("{table_prefix}/data/live.parquet");
    let live_uri = format!("s3://{bucket}/{live_key}");
    put(&live_key, live.clone());

    let mut entries: Vec<(i64, String, i64, i64)> =
        vec![(1, live_uri.clone(), live.len() as i64, 3)];
    if with_deleted {
        let deleted = fixture_bytes("deleted.parquet");
        let deleted_key = format!("{table_prefix}/data/deleted.parquet");
        let deleted_uri = format!("s3://{bucket}/{deleted_key}");
        put(&deleted_key, deleted.clone());
        entries.push((2, deleted_uri, deleted.len() as i64, 3));
    }
    let view: Vec<(i64, &str, i64, i64)> = entries
        .iter()
        .map(|(s, u, sz, rc)| (*s, u.as_str(), *sz, *rc))
        .collect();
    let manifest = manifest_avro_uri(&view);
    let manifest_key = format!("{table_prefix}/metadata/snap-m0.avro");
    let manifest_uri = format!("s3://{bucket}/{manifest_key}");
    put(&manifest_key, manifest.clone());
    let list = manifest_list_avro_uri(&manifest_uri, manifest.len(), 1, i64::from(with_deleted));
    let list_key = format!("{table_prefix}/metadata/snap-m0-list.avro");
    let list_uri = format!("s3://{bucket}/{list_key}");
    put(&list_key, list);
    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-s3-mysql",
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
    put(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        metadata.into_bytes(),
    );
}

fn parse_s3_uri_key(uri: &str) -> Option<(String, String)> {
    let rest = uri.strip_prefix("s3://")?;
    let (bucket, key) = rest.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some((bucket.to_owned(), key.to_owned()))
}

/// Place a readable object at the evil URI target (and mirror into the FakeS3 primary
/// bucket when the URI names another bucket). ObjectStore is bound to storage.bucket,
/// so the primary-bucket mirror is what a sandbox bypass would actually fetch.
fn plant_readable_evil_target(fake: &FakeS3, evil_uri: &str, body: &[u8]) {
    let Some((bucket, key)) = parse_s3_uri_key(evil_uri) else {
        return;
    };
    fake.put_object_in_bucket(&bucket, &key, body.to_vec());
    let primary = fake.primary_bucket();
    if bucket != primary {
        fake.put_object_in_bucket(&primary, &key, body.to_vec());
    }
}

fn seed_s3_table_evil_file(fake: &FakeS3, bucket: &str, table_prefix: &str, evil_uri: &str) {
    let live = fixture_bytes("live.parquet");
    // Readable object at the escape target: sandbox bypass must return rows, not 404.
    plant_readable_evil_target(fake, evil_uri, &live);
    let decoy_key = format!("{table_prefix}/data/decoy.parquet");
    fake.put_object(&decoy_key, live.clone());
    let entries = [(1_i64, evil_uri, live.len() as i64, 3_i64)];
    let manifest = manifest_avro_uri(&entries);
    let manifest_key = format!("{table_prefix}/metadata/snap-m0.avro");
    let manifest_uri = format!("s3://{bucket}/{manifest_key}");
    fake.put_object(&manifest_key, manifest.clone());
    let list = manifest_list_avro_uri(&manifest_uri, manifest.len(), 1, 0);
    let list_key = format!("{table_prefix}/metadata/snap-m0-list.avro");
    let list_uri = format!("s3://{bucket}/{list_key}");
    fake.put_object(&list_key, list);
    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-evil",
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

#[derive(Clone, Default)]
struct FakeS3State {
    /// Primary bucket announced at startup (catalog storage.bucket).
    bucket: String,
    /// Objects keyed by (bucket, object_key) so cross-bucket evil targets are readable.
    objects: BTreeMap<(String, String), Vec<u8>>,
}

/// 进程内 path-style S3 替身（无签名校验），绑定 `127.0.0.1:0`。
#[derive(Clone)]
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<FakeS3State>>,
}

impl FakeS3 {
    async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert_eq!(addr.ip().to_string(), "127.0.0.1");
        assert_ne!(addr.port(), 0);
        let state = Arc::new(Mutex::new(FakeS3State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
        }));
        let fake = Self {
            addr,
            state: Arc::clone(&state),
        };
        let accept_state = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let state = Arc::clone(&accept_state);
                tokio::spawn(async move {
                    let _ = handle_s3_conn(stream, state).await;
                });
            }
        });
        fake
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn primary_bucket(&self) -> String {
        self.state.lock().unwrap().bucket.clone()
    }

    fn put_object(&self, key: &str, body: impl Into<Vec<u8>>) {
        let bucket = self.primary_bucket();
        self.put_object_in_bucket(&bucket, key, body);
    }

    fn put_object_in_bucket(&self, bucket: &str, key: &str, body: impl Into<Vec<u8>>) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert((bucket.to_owned(), key.to_owned()), body.into());
    }
}

async fn handle_s3_conn(
    mut stream: TcpStream,
    state: Arc<Mutex<FakeS3State>>,
) -> std::io::Result<()> {
    loop {
        let Some(req) = read_http_request(&mut stream).await? else {
            return Ok(());
        };
        let response = build_s3_response(&state, &req);
        stream.write_all(&response).await?;
        stream.flush().await?;
        if req.connection_close {
            return Ok(());
        }
    }
}

struct HttpReq {
    method: String,
    path: String,
    query: String,
    body: Vec<u8>,
    connection_close: bool,
}

async fn read_http_request(stream: &mut TcpStream) -> std::io::Result<Option<HttpReq>> {
    let mut buf = Vec::with_capacity(8 * 1024);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(None);
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
        if buf.len() > 1024 * 1024 {
            return Ok(None);
        }
    };
    let header = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header.lines();
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let target = parts.next().unwrap_or("/");
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_owned(), q.to_owned()),
        None => (target.to_owned(), String::new()),
    };
    let mut content_length = 0usize;
    let mut connection_close = false;
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if let Some(v) = lower.strip_prefix("content-length:") {
            content_length = v.trim().parse().unwrap_or(0);
        }
        if lower.starts_with("connection:") && lower.contains("close") {
            connection_close = true;
        }
    }
    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);
    Ok(Some(HttpReq {
        method,
        path,
        query,
        body,
        connection_close,
    }))
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn build_s3_response(state: &Mutex<FakeS3State>, req: &HttpReq) -> Vec<u8> {
    let guard = state.lock().unwrap();
    // Path-style: /{bucket} or /{bucket}/{key...}. Serve any bucket that has objects.
    let path = req.path.as_str();
    if path == "/" || path.is_empty() {
        return xml_error(404, "NoSuchBucket");
    }
    let rest = path.trim_start_matches('/');
    let (bucket, key) = match rest.split_once('/') {
        Some((bucket, key)) => (bucket.to_owned(), percent_decode(key)),
        None => (rest.to_owned(), String::new()),
    };
    if bucket.is_empty() {
        return xml_error(404, "NoSuchBucket");
    }

    if req.query.contains("list-type=2") {
        return list_objects_v2(&guard, &bucket, &req.query);
    }

    let obj_key = (bucket.clone(), key.clone());
    match req.method.as_str() {
        "PUT" => {
            drop(guard);
            state
                .lock()
                .unwrap()
                .objects
                .insert(obj_key, req.body.clone());
            http_response(200, "application/octet-stream", b"")
        }
        "HEAD" => match guard.objects.get(&obj_key) {
            Some(bytes) => format!(
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\netag: \"fake\"\r\nconnection: keep-alive\r\n\r\n",
                bytes.len()
            )
            .into_bytes(),
            None => xml_error(404, "NoSuchKey"),
        },
        "GET" => match guard.objects.get(&obj_key) {
            Some(bytes) => http_response(200, "application/octet-stream", bytes),
            None => xml_error(404, "NoSuchKey"),
        },
        "DELETE" => {
            drop(guard);
            state.lock().unwrap().objects.remove(&obj_key);
            "HTTP/1.1 204 No Content\r\nconnection: keep-alive\r\n\r\n"
                .to_owned()
                .into_bytes()
        }
        _ => xml_error(405, "MethodNotAllowed"),
    }
}

fn list_objects_v2(state: &FakeS3State, bucket: &str, query: &str) -> Vec<u8> {
    let mut prefix = String::new();
    let mut delimiter = String::new();
    for part in query.split('&') {
        if let Some(v) = part.strip_prefix("prefix=") {
            prefix = percent_decode(v);
        } else if let Some(v) = part.strip_prefix("delimiter=") {
            delimiter = percent_decode(v);
        }
    }
    let mut contents = String::new();
    let mut common = String::new();
    let mut seen_common = BTreeSet::new();
    for ((obj_bucket, key), body) in &state.objects {
        if obj_bucket != bucket {
            continue;
        }
        if !key.starts_with(&prefix) {
            continue;
        }
        let rest = &key[prefix.len()..];
        if !delimiter.is_empty()
            && let Some(idx) = rest.find(&delimiter)
        {
            let cp = format!("{}{}", prefix, &rest[..=idx]);
            if seen_common.insert(cp.clone()) {
                common.push_str(&format!(
                    "<CommonPrefixes><Prefix>{cp}</Prefix></CommonPrefixes>"
                ));
            }
            continue;
        }
        contents.push_str(&format!(
            "<Contents><Key>{key}</Key><Size>{}</Size><ETag>\"fake\"</ETag></Contents>",
            body.len()
        ));
    }
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>{bucket}</Name><Prefix>{prefix}</Prefix><Delimiter>{delimiter}</Delimiter><IsTruncated>false</IsTruncated>{contents}{common}</ListBucketResult>"#
    );
    http_response(200, "application/xml", xml.as_bytes())
}

fn http_response(status: u16, content_type: &str, body: &[u8]) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let mut out = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

fn xml_error(status: u16, code: &str) -> Vec<u8> {
    let body = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{code}</Message></Error>"#
    );
    http_response(status, "application/xml", body.as_bytes())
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

async fn serve_rest_mock(
    body_for: Arc<dyn Fn(&str) -> String + Send + Sync>,
) -> (SocketAddr, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                accepted = listener.accept() => {
                    let Ok((mut stream, _)) = accepted else { break; };
                    let body_for = Arc::clone(&body_for);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 16 * 1024];
                        let n = match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req
                            .lines()
                            .next()
                            .and_then(|line| line.split_whitespace().nth(1))
                            .unwrap_or("/");
                        let body = body_for(path);
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                }
            }
        }
    });
    (addr, stop_tx)
}

fn create_s3_catalog_sql(name: &str, warehouse: &str, endpoint: &str, bucket: &str) -> String {
    format!(
        "CREATE EXTERNAL CATALOG {name} PROPERTIES (\
            'type'='iceberg_filesystem', \
            'warehouse'='{warehouse}', \
            'storage.backend'='s3', \
            'storage.endpoint'='{endpoint}', \
            'storage.bucket'='{bucket}', \
            'storage.access_key'='{ACCESS_KEY}', \
            'storage.secret_key'='{SECRET_KEY}', \
            'token'='{SESSION_TOKEN}'\
        )"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_2a_mysql_wire_s3_lifecycle_select_insert_reject_restart_drop() {
    let dir = ScratchDir::new("life");
    let bucket = "ferrolap-m92a";
    let fake = FakeS3::start(bucket).await;
    let wh_prefix = "m9-2a/wh";
    seed_s3_table(&fake, bucket, &format!("{wh_prefix}/ns/t"), true);
    let warehouse = format!("s3://{bucket}/{wh_prefix}");
    let endpoint = fake.endpoint();

    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    assert_eq!(addr.ip().to_string(), "127.0.0.1");
    assert_ne!(addr.port(), 0);

    let mut conn = connect(addr).await;
    exec_ok(
        &mut conn,
        &create_s3_catalog_sql("ices3", &warehouse, &endpoint, bucket),
    )
    .await;

    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert_rows_no_secrets(&catalogs);
    assert!(
        catalogs
            .iter()
            .any(|row| row.first().map(String::as_str) == Some("ices3")),
        "{catalogs:?}"
    );

    assert_eq!(
        query_rows(&mut conn, "SELECT id FROM ices3.ns.t ORDER BY id").await,
        [["1"], ["2"], ["3"]],
        "DELETED manifest rows must be skipped"
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT name FROM ices3.ns.t WHERE id = 2").await,
        [["b"]]
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT COUNT(*) FROM ices3.ns.t").await,
        [["3"]]
    );

    exec_ok(&mut conn, "CREATE DATABASE app").await;
    exec_ok(
        &mut conn,
        "CREATE TABLE app.dst (id BIGINT, name VARCHAR(16))",
    )
    .await;
    assert_eq!(
        exec_ok(
            &mut conn,
            "INSERT INTO app.dst SELECT id, name FROM ices3.ns.t"
        )
        .await,
        3
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT id, name FROM app.dst ORDER BY id").await,
        [["1", "a"], ["2", "b"], ["3", "c"]]
    );

    expect_server_error(
        exec_err(&mut conn, "INSERT INTO ices3.ns.t SELECT 1, 'x'").await,
        1235,
        "42000",
        &[],
    );
    expect_server_error(
        exec_err(&mut conn, "UPDATE ices3.ns.t SET name = 'z' WHERE id = 1").await,
        1210,
        "HY000",
        &[],
    );
    expect_server_error(
        exec_err(&mut conn, "DELETE FROM ices3.ns.t WHERE id = 1").await,
        1210,
        "HY000",
        &[],
    );
    expect_server_error(
        exec_err(&mut conn, "DROP TABLE ices3.ns.t").await,
        1210,
        "HY000",
        &[],
    );

    conn.disconnect().await.ok();
    server.close();
    drop(server);

    // 重启 ferrolapd，FakeS3 保持存活
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("re-listen");
    let mut conn = connect(addr).await;

    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert_rows_no_secrets(&catalogs);
    assert!(
        catalogs
            .iter()
            .any(|row| row.first().map(String::as_str) == Some("ices3")),
        "{catalogs:?}"
    );
    assert_eq!(
        query_rows(&mut conn, "SELECT id FROM ices3.ns.t ORDER BY id").await,
        [["1"], ["2"], ["3"]]
    );

    exec_ok(&mut conn, "DROP EXTERNAL CATALOG ices3").await;
    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert_rows_no_secrets(&catalogs);
    assert!(
        !catalogs
            .iter()
            .any(|row| row.first().map(String::as_str) == Some("ices3")),
        "{catalogs:?}"
    );
    expect_server_error(
        exec_err(&mut conn, "SELECT id FROM ices3.ns.t").await,
        1049,
        "42000",
        &[],
    );

    conn.disconnect().await.ok();
    server.close();
}

#[tokio::test(flavor = "multi_thread")]
async fn m9_2a_mysql_wire_s3_sandbox_escape_and_rest_cross_prefix() {
    let dir = ScratchDir::new("escape");
    let bucket = "ferrolap-m92a-esc";
    let fake = FakeS3::start(bucket).await;
    let wh_prefix = "wh";
    let warehouse = format!("s3://{bucket}/{wh_prefix}");
    let endpoint = fake.endpoint();

    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/xbucket"),
        &format!("s3://other-bucket/{wh_prefix}/ns/t/data/x.parquet"),
    );
    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/dotdot"),
        &format!("s3://{bucket}/{wh_prefix}/../secret/x.parquet"),
    );
    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/pct"),
        &format!("s3://{bucket}/{wh_prefix}/%2e%2e/secret/x.parquet"),
    );
    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/pct2"),
        &format!("s3://{bucket}/{wh_prefix}/%2E%2E/secret/x.parquet"),
    );
    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/pctslash"),
        &format!("s3://{bucket}/{wh_prefix}/a%2fb.parquet"),
    );
    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/sibling"),
        &format!("s3://{bucket}/wh2/ns/t/data/x.parquet"),
    );
    seed_s3_table_evil_file(
        &fake,
        bucket,
        &format!("{wh_prefix}/ns/sibevil"),
        &format!("s3://{bucket}/wh-evil/ns/t/data/x.parquet"),
    );

    // Complete readable tables at REST escape targets. Sandbox bypass must SELECT rows,
    // not fail on empty snapshots / missing objects.
    seed_s3_table(&fake, bucket, "wh2/ns/t", false);
    let evil_meta_uri = format!("s3://{bucket}/wh2/ns/t/metadata/v1.metadata.json");
    seed_s3_table(&fake, "other-bucket", "wh/ns/t", false);
    let cross_meta_uri = "s3://other-bucket/wh/ns/t/metadata/v1.metadata.json".to_owned();

    let config_path = dir.config_path();
    let server = start_server(&config_path);
    let addr = server.listen(&listen_cfg(&config_path)).expect("listen");
    let mut conn = connect(addr).await;

    exec_ok(
        &mut conn,
        &create_s3_catalog_sql("icescape", &warehouse, &endpoint, bucket),
    )
    .await;

    // Assert sandbox rejection text (not merely errno): a missing-object 404 maps to
    // the same 1210/HY000, so errno alone cannot prove the sandbox fired.
    let escape_cases: &[(&str, &str)] = &[
        ("xbucket", "outside the warehouse bucket"),
        ("dotdot", "contains '..'"),
        ("pct", "percent-encoded"),
        ("pct2", "percent-encoded"),
        ("pctslash", "percent-encoded"),
        ("sibling", "escapes the warehouse prefix"),
        ("sibevil", "escapes the warehouse prefix"),
    ];
    for &(table, needle) in escape_cases {
        let sql = format!("SELECT id FROM icescape.ns.{table}");
        expect_server_error(exec_err(&mut conn, &sql).await, 1210, "HY000", &[needle]);
    }

    let meta_uri = evil_meta_uri.clone();
    let (rest_addr, stop_rest) = serve_rest_mock(Arc::new(move |path: &str| {
        if path.contains("/namespaces/ns/tables/t") {
            format!(r#"{{"metadata-location":"{meta_uri}"}}"#)
        } else if path.contains("/namespaces") && !path.contains("/tables") {
            r#"{"namespaces":[["ns"]]}"#.to_owned()
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    }))
    .await;

    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG icerest PROPERTIES (\
                'type'='iceberg_rest', \
                'uri'='http://{rest_addr}/v1', \
                'warehouse'='{warehouse}', \
                'storage.backend'='s3', \
                'storage.endpoint'='{endpoint}', \
                'storage.bucket'='{bucket}', \
                'storage.access_key'='{ACCESS_KEY}', \
                'storage.secret_key'='{SECRET_KEY}', \
                'token'='{SESSION_TOKEN}'\
            )"
        ),
    )
    .await;

    // REST 包装为 TableNotFound（1146/42S02）；消息必须含 sandbox 拒绝特征（非单纯 404）
    expect_server_error(
        exec_err(&mut conn, "SELECT id FROM icerest.ns.t").await,
        1146,
        "42S02",
        &["escapes the warehouse prefix"],
    );

    let cross_meta = cross_meta_uri.clone();
    let (rest_addr2, stop_rest2) = serve_rest_mock(Arc::new(move |path: &str| {
        if path.contains("/namespaces/ns/tables/t") {
            format!(r#"{{"metadata-location":"{cross_meta}"}}"#)
        } else if path.contains("/namespaces") && !path.contains("/tables") {
            r#"{"namespaces":[["ns"]]}"#.to_owned()
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    }))
    .await;

    exec_ok(
        &mut conn,
        &format!(
            "CREATE EXTERNAL CATALOG icecross PROPERTIES (\
                'type'='iceberg_rest', \
                'uri'='http://{rest_addr2}/v1', \
                'warehouse'='{warehouse}', \
                'storage.backend'='s3', \
                'storage.endpoint'='{endpoint}', \
                'storage.bucket'='{bucket}', \
                'storage.access_key'='{ACCESS_KEY}', \
                'storage.secret_key'='{SECRET_KEY}', \
                'token'='{SESSION_TOKEN}'\
            )"
        ),
    )
    .await;

    expect_server_error(
        exec_err(&mut conn, "SELECT id FROM icecross.ns.t").await,
        1146,
        "42S02",
        &["outside the warehouse bucket"],
    );

    let catalogs = query_rows(&mut conn, "SHOW EXTERNAL CATALOGS").await;
    assert_rows_no_secrets(&catalogs);

    conn.disconnect().await.ok();
    let _ = stop_rest.send(());
    let _ = stop_rest2.send(());
    server.close();
}
