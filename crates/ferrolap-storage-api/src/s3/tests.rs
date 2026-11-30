//! S3 客户端测试。
//!
//! 普通测试用进程内 S3 替身 + 故障代理（hyper http/1.1 服务端），不依赖外部
//! 服务：替身会按收到的请求重算 SigV4 签名并核对请求体哈希，故障队列可注入
//! 错误状态、`SlowDown` / `InternalError`、连接断开（请求未生效）、「已生效但
//! 响应丢失」与超时。
//!
//! 标 `#[ignore]` 的 `s3_minio_*` 用例连本机 MinIO：由 `FERROLAP_TEST_S3_ENDPOINT`、
//! `FERROLAP_TEST_S3_BUCKET` 与 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 启用；
//! 被显式运行但缺环境变量时直接失败。每个用例用随机前缀并清理。

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload,
};
use tokio::net::TcpListener;

use super::client::RetryPolicy;
use super::sigv4::{self, Credentials, SigningInput};
use super::{S3Settings, S3Store};
use ferrolap_common::ErrorKind;

const ACCESS: &str = "AKIDTEST";
const SECRET: &str = "test-secret-key-not-real";
const BUCKET: &str = "ferrolap-test";

fn fast_policy() -> RetryPolicy {
    RetryPolicy {
        max_retries: 4,
        max_elapsed: Duration::from_secs(20),
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(40),
        request_timeout: Duration::from_millis(500),
        connect_timeout: Duration::from_millis(500),
    }
}

// ---------------------------------------------------------------------------
// 进程内 S3 替身与故障代理
// ---------------------------------------------------------------------------

/// 注入的故障。
#[derive(Clone, Debug)]
enum Fault {
    /// 不执行请求，直接返回该状态与错误码。
    Status(u16, &'static str),
    /// 不执行请求，断开连接。
    DropBefore,
    /// 执行请求后断开连接（「已生效但响应丢失」）。
    DropAfter,
    /// 延迟后正常处理（用于请求超时）。
    Delay(Duration),
}

#[derive(Clone, Debug)]
struct Rule {
    method: &'static str,
    key_contains: String,
    fault: Fault,
}

#[derive(Clone, Debug)]
struct Logged {
    method: String,
}

#[derive(Clone)]
struct StoredObject {
    body: Bytes,
    etag: String,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, StoredObject>,
    faults: VecDeque<Rule>,
    log: Vec<Logged>,
    page_size: usize,
    /// 转发目标（`None` 用替身存储）。
    upstream: Option<String>,
}

#[derive(Clone)]
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<State>>,
}

enum Action {
    Respond(Response<Full<Bytes>>),
    Drop,
}

impl FakeS3 {
    async fn start() -> Self {
        Self::start_with(None).await
    }

    async fn start_with(upstream: Option<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            page_size: 2,
            upstream,
            ..State::default()
        }));
        let fake = Self { addr, state };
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
                        async move {
                            match server.handle(req).await {
                                Action::Respond(resp) => Ok::<_, std::io::Error>(resp),
                                Action::Drop => Err(std::io::Error::other("injected drop")),
                            }
                        }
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

    fn store(&self, prefix: &str) -> S3Store {
        self.store_with(prefix, Credentials::new(ACCESS, SECRET))
    }

    fn store_with(&self, prefix: &str, credentials: Credentials) -> S3Store {
        S3Store::with_policy(
            &S3Settings {
                endpoint: self.endpoint(),
                bucket: BUCKET.to_owned(),
                prefix: prefix.to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: false,
            },
            credentials,
            fast_policy(),
        )
        .unwrap()
    }

    fn inject(&self, method: &'static str, key_contains: &str, fault: Fault) {
        self.state.lock().unwrap().faults.push_back(Rule {
            method,
            key_contains: key_contains.to_owned(),
            fault,
        });
    }

    fn log(&self) -> Vec<Logged> {
        self.state.lock().unwrap().log.clone()
    }

    fn clear_log(&self) {
        self.state.lock().unwrap().log.clear();
    }

    fn count(&self, method: &str) -> usize {
        self.log().iter().filter(|l| l.method == method).count()
    }

    fn raw_put(&self, key: &str, body: &'static [u8]) {
        self.state.lock().unwrap().objects.insert(
            key.to_owned(),
            StoredObject {
                body: Bytes::from_static(body),
                etag: format!("\"{}\"", &sigv4::sha256_hex(body)[..32]),
            },
        );
    }

    async fn handle(&self, req: Request<Incoming>) -> Action {
        let (parts, body) = req.into_parts();
        let body = body
            .collect()
            .await
            .map(|c| c.to_bytes())
            .unwrap_or_default();
        let method = parts.method.as_str().to_owned();
        let path = parts.uri.path().to_owned();
        let query = parts.uri.query().unwrap_or("").to_owned();
        let key = path
            .strip_prefix(&format!("/{BUCKET}/"))
            .map(percent_decode);
        let (fault, upstream) = {
            let mut state = self.state.lock().unwrap();
            state.log.push(Logged {
                method: method.clone(),
            });
            let index = state.faults.iter().position(|rule| {
                rule.method == method
                    && key
                        .as_deref()
                        .unwrap_or("")
                        .contains(rule.key_contains.as_str())
            });
            (
                index.and_then(|i| state.faults.remove(i)).map(|r| r.fault),
                state.upstream.clone(),
            )
        };
        match fault {
            Some(Fault::Status(status, code)) => return Action::Respond(error(status, code)),
            Some(Fault::DropBefore) => return Action::Drop,
            Some(Fault::Delay(d)) => tokio::time::sleep(d).await,
            Some(Fault::DropAfter) | None => {}
        }
        let response = match upstream {
            Some(upstream) => match forward(&upstream, &parts, body).await {
                Ok(response) => response,
                Err(_) => return Action::Drop,
            },
            None => {
                if let Err(message) = verify_signature(&parts, &body) {
                    error_message(403, "SignatureDoesNotMatch", &message)
                } else {
                    self.apply(&parts, key.as_deref(), &query, body)
                }
            }
        };
        if matches!(fault, Some(Fault::DropAfter)) {
            return Action::Drop;
        }
        Action::Respond(response)
    }

    fn apply(
        &self,
        parts: &hyper::http::request::Parts,
        key: Option<&str>,
        query: &str,
        body: Bytes,
    ) -> Response<Full<Bytes>> {
        let header = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok());
        let mut state = self.state.lock().unwrap();
        match (parts.method.as_str(), key) {
            ("PUT", Some(key)) => {
                let body = match header("x-amz-copy-source") {
                    Some(source) => {
                        let source = percent_decode(
                            source
                                .strip_prefix(&format!("/{BUCKET}/"))
                                .unwrap_or(source),
                        );
                        match state.objects.get(&source) {
                            Some(object) => object.body.clone(),
                            None => return error(404, "NoSuchKey"),
                        }
                    }
                    None => body,
                };
                if header("if-none-match") == Some("*") && state.objects.contains_key(key) {
                    return error(412, "PreconditionFailed");
                }
                let etag = format!("\"{}\"", &sigv4::sha256_hex(&body)[..32]);
                state.objects.insert(
                    key.to_owned(),
                    StoredObject {
                        body,
                        etag: etag.clone(),
                    },
                );
                Response::builder()
                    .status(200)
                    .header("etag", etag)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            (method @ ("GET" | "HEAD"), Some(key)) => {
                let Some(object) = state.objects.get(key).cloned() else {
                    return if method == "HEAD" {
                        Response::builder()
                            .status(404)
                            .body(Full::default())
                            .unwrap()
                    } else {
                        error(404, "NoSuchKey")
                    };
                };
                if let Some(expected) = header("if-match")
                    && expected != object.etag
                {
                    return error(412, "PreconditionFailed");
                }
                let len = object.body.len() as u64;
                let mut builder = Response::builder()
                    .header("etag", &object.etag)
                    .header("last-modified", "Fri, 24 May 2013 00:00:00 GMT");
                let (status, slice) = match header("range").and_then(|r| parse_range(r, len)) {
                    Some(Ok(range)) => {
                        builder = builder.header(
                            "content-range",
                            format!("bytes {}-{}/{len}", range.start, range.end - 1),
                        );
                        (
                            206,
                            object.body.slice(range.start as usize..range.end as usize),
                        )
                    }
                    Some(Err(())) => return error(416, "InvalidRange"),
                    None => (200, object.body.clone()),
                };
                if method == "HEAD" {
                    return builder
                        .status(200)
                        .header("content-length", len)
                        .body(Full::default())
                        .unwrap();
                }
                builder.status(status).body(Full::new(slice)).unwrap()
            }
            ("DELETE", Some(key)) => {
                state.objects.remove(key);
                Response::builder()
                    .status(204)
                    .body(Full::default())
                    .unwrap()
            }
            ("GET", None) => {
                let params: BTreeMap<String, String> = query
                    .split('&')
                    .filter(|p| !p.is_empty())
                    .map(|p| {
                        let (k, v) = p.split_once('=').unwrap_or((p, ""));
                        (percent_decode(k), percent_decode(v))
                    })
                    .collect();
                let prefix = params.get("prefix").cloned().unwrap_or_default();
                let delimiter = params.get("delimiter").cloned();
                let after = params
                    .get("continuation-token")
                    .or(params.get("start-after"))
                    .cloned()
                    .unwrap_or_default();
                let mut contents = Vec::new();
                let mut prefixes: Vec<String> = Vec::new();
                let mut truncated = None;
                for (key, object) in state.objects.range(after.clone()..) {
                    // 续页令牌是公共前缀时，跳过该前缀下的其余 key（与 S3 一致）。
                    let in_token_prefix =
                        delimiter.is_some() && after.ends_with('/') && key.starts_with(&after);
                    if key == &after || in_token_prefix || !key.starts_with(&prefix) {
                        continue;
                    }
                    if contents.len() + prefixes.len() == state.page_size {
                        truncated = Some(
                            contents
                                .last()
                                .map(|(k, _): &(String, StoredObject)| k.clone())
                                .or(prefixes.last().cloned())
                                .unwrap(),
                        );
                        break;
                    }
                    if let Some(d) = &delimiter
                        && let Some(pos) = key[prefix.len()..].find(d.as_str())
                    {
                        let common = key[..prefix.len() + pos + 1].to_owned();
                        if !prefixes.contains(&common) {
                            prefixes.push(common);
                        }
                        continue;
                    }
                    contents.push((key.clone(), object.clone()));
                }
                let mut xml =
                    String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
                xml.push_str(&format!(
                    "<IsTruncated>{}</IsTruncated>",
                    truncated.is_some()
                ));
                if let Some(token) = truncated {
                    xml.push_str(&format!(
                        "<NextContinuationToken>{}</NextContinuationToken>",
                        super::xml::escape(&token)
                    ));
                }
                for (key, object) in contents {
                    xml.push_str(&format!(
                        "<Contents><Key>{}</Key><LastModified>2013-05-24T00:00:00.000Z</LastModified><ETag>{}</ETag><Size>{}</Size></Contents>",
                        super::xml::escape(&key),
                        super::xml::escape(&object.etag),
                        object.body.len()
                    ));
                }
                for p in prefixes {
                    xml.push_str(&format!(
                        "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                        super::xml::escape(&p)
                    ));
                }
                xml.push_str("</ListBucketResult>");
                Response::builder()
                    .status(200)
                    .body(Full::new(Bytes::from(xml)))
                    .unwrap()
            }
            _ => error(400, "NotImplemented"),
        }
    }
}

async fn forward(
    upstream: &str,
    parts: &hyper::http::request::Parts,
    body: Bytes,
) -> Result<Response<Full<Bytes>>, String> {
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    let client: Client<_, Full<Bytes>> =
        Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let uri = format!(
        "{upstream}{}",
        parts
            .uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or("/")
    );
    let mut builder = Request::builder().method(parts.method.clone()).uri(uri);
    for (name, value) in &parts.headers {
        builder = builder.header(name, value);
    }
    let response = client
        .request(builder.body(Full::new(body)).map_err(|e| e.to_string())?)
        .await
        .map_err(|e| e.to_string())?;
    let (rparts, rbody) = response.into_parts();
    let bytes = rbody.collect().await.map_err(|e| e.to_string())?.to_bytes();
    Ok(Response::from_parts(rparts, Full::new(bytes)))
}

fn error(status: u16, code: &str) -> Response<Full<Bytes>> {
    error_message(status, code, "injected")
}

fn error_message(status: u16, code: &str, message: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{}</Message></Error>",
            super::xml::escape(message)
        ))))
        .unwrap()
}

fn parse_range(header: &str, len: u64) -> Option<Result<std::ops::Range<u64>, ()>> {
    let spec = header.strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    let range = match (a.is_empty(), b.is_empty()) {
        (true, false) => {
            let n: u64 = b.parse().ok()?;
            len.saturating_sub(n)..len
        }
        (false, true) => a.parse().ok()?..len,
        (false, false) => {
            let end: u64 = b.parse().ok()?;
            a.parse().ok()?..(end + 1).min(len)
        }
        (true, true) => return None,
    };
    Some(if range.start >= len {
        Err(())
    } else {
        Ok(range)
    })
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(v) = u8::from_str_radix(&text[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// 按收到的请求重算 SigV4 并核对请求体哈希。
fn verify_signature(parts: &hyper::http::request::Parts, body: &Bytes) -> Result<(), String> {
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let auth = header("authorization").ok_or("missing Authorization")?;
    let signed = auth
        .split("SignedHeaders=")
        .nth(1)
        .and_then(|s| s.split(',').next())
        .ok_or("missing SignedHeaders")?;
    let payload = header("x-amz-content-sha256").ok_or("missing x-amz-content-sha256")?;
    if payload != sigv4::sha256_hex(body) {
        return Err("payload hash mismatch".to_owned());
    }
    let amz_date = header("x-amz-date").ok_or("missing x-amz-date")?;
    let headers: Vec<(String, String)> = signed
        .split(';')
        .map(|name| {
            Ok((
                name.to_owned(),
                header(name).ok_or(format!("missing {name}"))?,
            ))
        })
        .collect::<Result<_, String>>()?;
    // 收到的查询串按 SigV4 规则重新规范化（解码后再编码、排序）。
    let query: Vec<(String, String)> = parts
        .uri
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (percent_decode(k), percent_decode(v))
        })
        .collect();
    let expected = sigv4::authorization(
        &Credentials::new(ACCESS, SECRET),
        &SigningInput {
            method: parts.method.as_str(),
            canonical_uri: parts.uri.path(),
            canonical_query: &sigv4::canonical_query(&query),
            headers: &headers,
            payload_sha256: &payload,
            amz_date: &amz_date,
            region: "us-east-1",
        },
    );
    if expected == auth {
        Ok(())
    } else {
        Err("signature mismatch".to_owned())
    }
}

// ---------------------------------------------------------------------------
// 普通测试（进程内替身，不依赖外部服务）
// ---------------------------------------------------------------------------

async fn read_all(store: &S3Store, path: &Path) -> Bytes {
    store.get(path).await.unwrap().bytes().await.unwrap()
}

fn create() -> PutOptions {
    PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    }
}

#[tokio::test]
async fn put_get_head_range_delete_round_trip() {
    let fake = FakeS3::start().await;
    let store = fake.store("root/p");
    let path = Path::from("t/1/data/a b+c.parquet");
    store
        .put(&path, PutPayload::from_static(b"0123456789"))
        .await
        .unwrap();
    assert!(
        fake.state
            .lock()
            .unwrap()
            .objects
            .contains_key("root/p/t/1/data/a b+c.parquet")
    );
    assert_eq!(
        read_all(&store, &path).await,
        Bytes::from_static(b"0123456789")
    );

    let head = store.head(&path).await.unwrap();
    assert_eq!(head.size, 10);
    assert_eq!(head.location, path);
    assert!(head.e_tag.is_some());

    assert_eq!(
        store.get_range(&path, 2..5).await.unwrap(),
        Bytes::from_static(b"234")
    );
    let suffix = store
        .get_opts(
            &path,
            GetOptions::new().with_range(Some(GetRange::Suffix(3))),
        )
        .await
        .unwrap();
    assert_eq!(suffix.range, 7..10);
    assert_eq!(suffix.meta.size, 10);
    assert_eq!(suffix.bytes().await.unwrap(), Bytes::from_static(b"789"));
    let offset = store
        .get_opts(
            &path,
            GetOptions::new().with_range(Some(GetRange::Offset(8))),
        )
        .await
        .unwrap();
    assert_eq!(offset.bytes().await.unwrap(), Bytes::from_static(b"89"));
    assert!(store.get_range(&path, 20..30).await.is_err());

    store.delete(&path).await.unwrap();
    assert!(matches!(
        store.get(&path).await.unwrap_err(),
        object_store::Error::NotFound { .. }
    ));
    assert!(matches!(
        store.head(&path).await.unwrap_err(),
        object_store::Error::NotFound { .. }
    ));
    // DELETE 不存在的对象视为成功。
    store.delete(&path).await.unwrap();
}

#[tokio::test]
async fn list_paginates_and_groups_common_prefixes() {
    let fake = FakeS3::start().await;
    let store = fake.store("pre");
    for name in ["a/1", "a/2", "a/3", "b/x/1", "b/y", "c"] {
        store
            .put(&Path::from(name), PutPayload::from_static(b"v"))
            .await
            .unwrap();
    }
    fake.raw_put("other/a/9", b"outside the prefix");
    fake.clear_log();

    let mut all: Vec<String> = store
        .list(None)
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    all.sort();
    assert_eq!(all, vec!["a/1", "a/2", "a/3", "b/x/1", "b/y", "c"]);
    assert!(fake.count("GET") >= 3, "page size 2 forces pagination");

    let under_a: Vec<String> = store
        .list(Some(&Path::from("a")))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(under_a, vec!["a/1", "a/2", "a/3"]);

    let after: Vec<String> = store
        .list_with_offset(Some(&Path::from("a")), &Path::from("a/1"))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(after, vec!["a/2", "a/3"]);

    let grouped = store
        .list_with_delimiter(Some(&Path::from("b")))
        .await
        .unwrap();
    assert_eq!(grouped.common_prefixes, vec![Path::from("b/x")]);
    assert_eq!(
        grouped
            .objects
            .iter()
            .map(|m| m.location.to_string())
            .collect::<Vec<_>>(),
        vec!["b/y"]
    );
    let root = store.list_with_delimiter(None).await.unwrap();
    assert_eq!(root.common_prefixes, vec![Path::from("a"), Path::from("b")]);
    assert_eq!(root.objects.len(), 1);
}

#[tokio::test]
async fn copy_and_delete_stream() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    store
        .put(&Path::from("src"), PutPayload::from_static(b"payload"))
        .await
        .unwrap();
    store
        .copy_opts(
            &Path::from("src"),
            &Path::from("dst"),
            CopyOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        read_all(&store, &Path::from("dst")).await,
        Bytes::from_static(b"payload")
    );
    let err = store
        .copy_if_not_exists(&Path::from("src"), &Path::from("dst2"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::NotImplemented { .. }),
        "{err}"
    );

    let deleted: Vec<Path> = store
        .delete_stream(
            futures::stream::iter([Path::from("src"), Path::from("dst"), Path::from("missing")])
                .map(Ok)
                .boxed(),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(deleted.len(), 3);
    assert!(fake.state.lock().unwrap().objects.is_empty());
}

#[tokio::test]
async fn create_first_attempt_412_is_already_exists_without_read_back() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("k", b"same");
    fake.clear_log();
    let err = store
        .put_opts(&Path::from("k"), PutPayload::from_static(b"same"), create())
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
    assert_eq!(fake.count("PUT"), 1);
    assert_eq!(
        fake.count("GET"),
        0,
        "a first-attempt 412 must not read back"
    );
}

#[tokio::test]
async fn create_response_lost_then_412_with_same_bytes_succeeds() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.inject("PUT", "k", Fault::DropAfter);
    store
        .put_opts(
            &Path::from("k"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap();
    assert_eq!(fake.count("PUT"), 2, "the lost response is retried once");
    assert_eq!(
        fake.count("GET"),
        1,
        "the 412 after an unknown outcome reads back"
    );
    assert_eq!(
        read_all(&store, &Path::from("k")).await,
        Bytes::from_static(b"payload")
    );
}

#[tokio::test]
async fn create_unknown_outcome_then_412_with_different_bytes_is_already_exists() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("k", b"someone else");
    fake.inject("PUT", "k", Fault::Status(503, "ServiceUnavailable"));
    let err = store
        .put_opts(
            &Path::from("k"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
    assert_eq!(fake.count("PUT"), 2);
    assert_eq!(fake.count("GET"), 1);
    assert_eq!(
        read_all(&store, &Path::from("k")).await,
        Bytes::from_static(b"someone else")
    );
}

#[tokio::test]
async fn create_retries_409_and_timeouts_but_overwrite_does_not_retry_409() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.inject("PUT", "c", Fault::Status(409, "ConditionalRequestConflict"));
    fake.inject("PUT", "c", Fault::Delay(Duration::from_secs(2)));
    store
        .put_opts(&Path::from("c"), PutPayload::from_static(b"x"), create())
        .await
        .unwrap();
    assert_eq!(fake.count("PUT"), 3);

    fake.clear_log();
    fake.inject("PUT", "o", Fault::Status(409, "OperationAborted"));
    let err = store
        .put(&Path::from("o"), PutPayload::from_static(b"x"))
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert_eq!(fake.count("PUT"), 1);
}

#[tokio::test]
async fn transient_errors_are_retried_then_succeed() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("k", b"v");
    fake.inject("GET", "k", Fault::Status(503, "SlowDown"));
    fake.inject("GET", "k", Fault::Status(500, "InternalError"));
    fake.inject("GET", "k", Fault::Status(400, "SlowDown"));
    fake.inject("GET", "k", Fault::DropBefore);
    assert_eq!(
        read_all(&store, &Path::from("k")).await,
        Bytes::from_static(b"v")
    );
    assert_eq!(fake.count("GET"), 5);

    fake.clear_log();
    for status in [408, 429, 502, 504] {
        fake.inject("PUT", "w", Fault::Status(status, "Transient"));
    }
    store
        .put(&Path::from("w"), PutPayload::from_static(b"w"))
        .await
        .unwrap();
    assert_eq!(fake.count("PUT"), 5);

    fake.clear_log();
    fake.inject("DELETE", "w", Fault::DropAfter);
    store.delete(&Path::from("w")).await.unwrap();
    assert_eq!(
        fake.count("DELETE"),
        2,
        "retried DELETE sees 404/204 and succeeds"
    );
}

#[tokio::test]
async fn retries_stop_at_the_limit() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    for _ in 0..10 {
        fake.inject("GET", "k", Fault::Status(503, "SlowDown"));
    }
    let err = store.get(&Path::from("k")).await.unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert_eq!(fake.count("GET"), fast_policy().max_retries as usize + 1);
}

#[tokio::test]
async fn non_retryable_client_errors_fail_once() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.inject("GET", "k", Fault::Status(403, "AccessDenied"));
    let err = store.get(&Path::from("k")).await.unwrap_err();
    assert!(
        matches!(err, object_store::Error::PermissionDenied { .. }),
        "{err}"
    );
    assert_eq!(fake.count("GET"), 1);

    // 错误凭据：替身重算签名不符，返回 403。
    let bad = fake.store_with("", Credentials::new(ACCESS, "wrong-secret"));
    let err = bad
        .put(&Path::from("k"), PutPayload::from_static(b"v"))
        .await
        .unwrap_err();
    let text = err.to_string();
    assert!(text.contains("SignatureDoesNotMatch"), "{text}");
    assert!(
        !text.contains("wrong-secret") && !text.contains("Signature="),
        "{text}"
    );
}

#[tokio::test]
async fn unsupported_modes_are_rejected() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let err = store
        .put_opts(
            &Path::from("k"),
            PutPayload::from_static(b"v"),
            PutOptions {
                mode: PutMode::Update(object_store::UpdateVersion {
                    e_tag: None,
                    version: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::NotImplemented { .. }),
        "{err}"
    );
    let err = store.put_multipart(&Path::from("k")).await.unwrap_err();
    assert!(
        matches!(err, object_store::Error::NotImplemented { .. }),
        "{err}"
    );
    assert!(fake.log().is_empty());
}

#[test]
fn endpoint_validation() {
    let settings = |endpoint: &str, allow_http: bool| S3Settings {
        endpoint: endpoint.to_owned(),
        bucket: BUCKET.to_owned(),
        prefix: String::new(),
        region: "us-east-1".to_owned(),
        allow_http,
    };
    let creds = || Credentials::new(ACCESS, SECRET);
    let err = S3Store::new(&settings("https://127.0.0.1:9000", true), creds()).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    let err = S3Store::new(&settings("http://10.0.0.5:9000", false), creds()).unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
    S3Store::new(&settings("http://10.0.0.5:9000", true), creds()).unwrap();
    for ok in [
        "http://127.0.0.1:9000",
        "http://localhost:9000",
        "http://[::1]:9000",
    ] {
        S3Store::new(&settings(ok, false), creds()).unwrap();
    }
    for bad in [
        "http://127.0.0.1:9000/bucket",
        "ftp://127.0.0.1",
        "127.0.0.1:9000",
    ] {
        let err = S3Store::new(&settings(bad, true), creds()).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{bad}: {err}");
    }
    let mut bad_bucket = settings("http://127.0.0.1:9000", false);
    bad_bucket.bucket = "Bad_Bucket".into();
    assert!(S3Store::new(&bad_bucket, creds()).is_err());
    let store = S3Store::new(&settings("http://127.0.0.1:9000", false), creds()).unwrap();
    let text = format!("{store:?} {store}");
    assert!(!text.contains(SECRET) && !text.contains(ACCESS), "{text}");
}

// ---------------------------------------------------------------------------
// 本机 MinIO（#[ignore]，显式运行；缺环境变量直接失败）
// ---------------------------------------------------------------------------

struct MinioEnv {
    endpoint: String,
    bucket: String,
    credentials: Credentials,
}

fn minio_env() -> MinioEnv {
    let var = |name: &str| {
        std::env::var(name)
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| panic!("{name} must be set to run the MinIO S3 tests"))
    };
    let endpoint = var("FERROLAP_TEST_S3_ENDPOINT");
    let bucket = var("FERROLAP_TEST_S3_BUCKET");
    var("AWS_ACCESS_KEY_ID");
    var("AWS_SECRET_ACCESS_KEY");
    MinioEnv {
        endpoint,
        bucket,
        credentials: Credentials::from_env().expect("AWS credentials"),
    }
}

fn minio_store(env: &MinioEnv, endpoint: &str, prefix: &str) -> S3Store {
    S3Store::new(
        &S3Settings {
            endpoint: endpoint.to_owned(),
            bucket: env.bucket.clone(),
            prefix: prefix.to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: false,
        },
        env.credentials.clone(),
    )
    .unwrap()
}

fn random_prefix() -> String {
    format!("ferrolap-test/{}", uuid::Uuid::now_v7())
}

async fn cleanup(store: &S3Store) {
    let paths: Vec<Path> = store
        .list(None)
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    for path in paths {
        store.delete(&path).await.unwrap();
    }
    assert!(store.list(None).next().await.is_none());
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_object_semantics() {
    let env = minio_env();
    let store = minio_store(&env, &env.endpoint, &random_prefix());
    let path = Path::from("t/1/data/a b+c.parquet");
    store
        .put(&path, PutPayload::from_static(b"0123456789"))
        .await
        .unwrap();
    assert_eq!(
        read_all(&store, &path).await,
        Bytes::from_static(b"0123456789")
    );
    assert_eq!(store.head(&path).await.unwrap().size, 10);
    assert_eq!(
        store.get_range(&path, 2..5).await.unwrap(),
        Bytes::from_static(b"234")
    );
    let suffix = store
        .get_opts(
            &path,
            GetOptions::new().with_range(Some(GetRange::Suffix(3))),
        )
        .await
        .unwrap();
    assert_eq!(suffix.range, 7..10);
    assert_eq!(suffix.bytes().await.unwrap(), Bytes::from_static(b"789"));

    let err = store
        .put_opts(&path, PutPayload::from_static(b"0123456789"), create())
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
    store
        .put_opts(
            &Path::from("t/1/new"),
            PutPayload::from_static(b"n"),
            create(),
        )
        .await
        .unwrap();

    for i in 0..5 {
        store
            .put(
                &Path::from(format!("t/2/f{i}")),
                PutPayload::from_static(b"x"),
            )
            .await
            .unwrap();
    }
    let listed: Vec<Path> = store
        .list(Some(&Path::from("t/2")))
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(listed.len(), 5);
    let grouped = store
        .list_with_delimiter(Some(&Path::from("t")))
        .await
        .unwrap();
    assert_eq!(
        grouped.common_prefixes,
        vec![Path::from("t/1"), Path::from("t/2")]
    );
    store
        .copy_opts(&path, &Path::from("t/3/copy"), CopyOptions::default())
        .await
        .unwrap();
    assert_eq!(
        read_all(&store, &Path::from("t/3/copy")).await,
        Bytes::from_static(b"0123456789")
    );
    store.delete(&Path::from("t/missing")).await.unwrap();
    assert!(matches!(
        store.get(&Path::from("t/missing")).await.unwrap_err(),
        object_store::Error::NotFound { .. }
    ));
    cleanup(&store).await;
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_create_retry_trap_through_fault_proxy() {
    let env = minio_env();
    let proxy = FakeS3::start_with(Some(env.endpoint.clone())).await;
    let prefix = random_prefix();
    let store = minio_store(&env, &proxy.endpoint(), &prefix);

    // 第一次 PUT 已在 MinIO 生效但响应丢失；重试得到 412，读回字节相同即成功。
    proxy.inject("PUT", "same", Fault::DropAfter);
    store
        .put_opts(
            &Path::from("same"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap();
    assert_eq!(proxy.count("PUT"), 2);
    assert_eq!(proxy.count("GET"), 1);

    // 已有不同字节：先前尝试结果不明（503），重试 412，字节不同 → AlreadyExists。
    store
        .put(&Path::from("diff"), PutPayload::from_static(b"other"))
        .await
        .unwrap();
    proxy.clear_log();
    proxy.inject("PUT", "diff", Fault::Status(503, "SlowDown"));
    let err = store
        .put_opts(
            &Path::from("diff"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );

    // 首次即 412：不读回。
    proxy.clear_log();
    let err = store
        .put_opts(
            &Path::from("same"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
    assert_eq!(proxy.count("GET"), 0);

    cleanup(&store).await;
}
