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
//! 其中 `s3_minio_factory_*` 经产品后端工厂（`build_object_store` /
//! `build_object_store_binding`，含关闭栅栏）跑与直接构造 `S3Store` 的对应用例。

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
    Attribute, Attributes, CopyOptions, GetOptions, GetRange, ObjectStore, ObjectStoreExt, PutMode,
    PutOptions, PutPayload, TagSet,
};
use tokio::net::TcpListener;

use super::client::RetryPolicy;
use super::sigv4::{self, Credentials, SigningInput};
use super::{S3Settings, S3Store};
use ferrolap_common::{ErrorKind, StorageBackend, StorageConfig, StorageS3Config};

use crate::{ObjectStoreBinding, build_object_store, build_object_store_binding};

const ACCESS: &str = "AKIDTEST";
const SECRET: &str = "test-secret-key-not-real";
const BUCKET: &str = "ferrolap-test";

fn fast_policy() -> RetryPolicy {
    RetryPolicy {
        max_retries: 4,
        max_elapsed: Duration::from_secs(20),
        initial_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(40),
        // 普通用例用宽松时限，避免繁忙机器上的意外重试；超时专项另设短时限。
        request_timeout: Duration::from_secs(5),
        connect_timeout: Duration::from_secs(2),
    }
}

fn short_timeout_policy() -> RetryPolicy {
    RetryPolicy {
        request_timeout: Duration::from_millis(300),
        ..fast_policy()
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
    /// 不执行请求，返回给定状态、头与响应体（模拟异常服务端）。
    Custom(u16, Vec<(&'static str, String)>, &'static str),
}

#[derive(Clone, Debug)]
struct Rule {
    method: &'static str,
    key_contains: String,
    query_contains: String,
    fault: Fault,
}

#[derive(Clone, Debug)]
struct Logged {
    method: String,
    /// 解码后的对象 key（不含桶名）；解析失败时为 `None`。
    key: Option<String>,
    /// 请求的 `Range` 头；整份读取时为 `None`。
    range: Option<String>,
}

#[derive(Clone)]
struct StoredObject {
    body: Bytes,
    etag: String,
    /// 随对象保存并在读取时回传的头（Content-Type 等与 `x-amz-meta-*`）。
    headers: Vec<(String, String)>,
}

/// (key, 分片, Initiate 时带的对象头)。
type FakeUpload = (String, BTreeMap<u32, Bytes>, Vec<(String, String)>);

#[derive(Default)]
struct State {
    objects: BTreeMap<String, StoredObject>,
    /// upload id → (key, 分片号 → 字节)。
    /// upload id → (key, 分片, Initiate 时带的对象头)。
    uploads: BTreeMap<String, FakeUpload>,
    next_upload: u64,
    faults: VecDeque<Rule>,
    log: Vec<Logged>,
    page_size: usize,
    /// 转发目标（`None` 用替身存储）。
    upstream: Option<String>,
    /// 请求路径中的桶名。
    bucket: String,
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
        Self::start_with(None, BUCKET).await
    }

    async fn start_with(upstream: Option<String>, bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            page_size: 2,
            upstream,
            bucket: bucket.to_owned(),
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
        self.store_full(prefix, credentials, fast_policy())
    }

    fn store_with_policy(&self, prefix: &str, policy: RetryPolicy) -> S3Store {
        self.store_full(prefix, Credentials::new(ACCESS, SECRET), policy)
    }

    fn store_full(&self, prefix: &str, credentials: Credentials, policy: RetryPolicy) -> S3Store {
        S3Store::with_policy(
            &S3Settings {
                endpoint: self.endpoint(),
                bucket: BUCKET.to_owned(),
                prefix: prefix.to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: false,
            },
            credentials,
            policy,
        )
        .unwrap()
    }

    fn inject(&self, method: &'static str, key_contains: &str, fault: Fault) {
        self.inject_query(method, key_contains, "", fault);
    }

    fn inject_query(
        &self,
        method: &'static str,
        key_contains: &str,
        query_contains: &str,
        fault: Fault,
    ) {
        self.state.lock().unwrap().faults.push_back(Rule {
            method,
            key_contains: key_contains.to_owned(),
            query_contains: query_contains.to_owned(),
            fault,
        });
    }

    fn uploads(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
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
                headers: Vec::new(),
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
        let bucket = self.state.lock().unwrap().bucket.clone();
        let key = path
            .strip_prefix(&format!("/{bucket}/"))
            .map(percent_decode);
        let (fault, upstream) = {
            let mut state = self.state.lock().unwrap();
            state.log.push(Logged {
                method: method.clone(),
                key: key.clone(),
                range: parts
                    .headers
                    .get(hyper::header::RANGE)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
            });
            let index = state.faults.iter().position(|rule| {
                rule.method == method
                    && key
                        .as_deref()
                        .unwrap_or("")
                        .contains(rule.key_contains.as_str())
                    && query.contains(rule.query_contains.as_str())
            });
            (
                index.and_then(|i| state.faults.remove(i)).map(|r| r.fault),
                state.upstream.clone(),
            )
        };
        match fault {
            Some(Fault::Status(status, code)) => return Action::Respond(error(status, code)),
            Some(Fault::Custom(status, headers, body)) => {
                let mut builder = Response::builder().status(status);
                for (name, value) in headers {
                    builder = builder.header(name, value);
                }
                return Action::Respond(
                    builder
                        .body(Full::new(Bytes::from_static(body.as_bytes())))
                        .unwrap(),
                );
            }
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

    fn multipart(
        state: &mut State,
        parts: &hyper::http::request::Parts,
        key: Option<&str>,
        params: &BTreeMap<String, String>,
        body: &Bytes,
    ) -> Option<Response<Full<Bytes>>> {
        let method = parts.method.as_str();
        let upload_id = params.get("uploadId").cloned();
        let no_such_upload = || error(404, "NoSuchUpload");
        let ok = |xml: String| {
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from(xml)))
                .unwrap()
        };
        Some(match (method, key, upload_id) {
            ("POST", Some(key), None) if params.contains_key("uploads") => {
                state.next_upload += 1;
                let id = format!("upload-{}", state.next_upload);
                state.uploads.insert(
                    id.clone(),
                    (key.to_owned(), BTreeMap::new(), stored_headers(parts)),
                );
                ok(format!(
                    "<InitiateMultipartUploadResult><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>",
                    super::xml::escape(key)
                ))
            }
            ("PUT", Some(_), Some(id)) => {
                let number: u32 = params.get("partNumber")?.parse().ok()?;
                let Some((_, upload_parts, _)) = state.uploads.get_mut(&id) else {
                    return Some(no_such_upload());
                };
                upload_parts.insert(number, body.clone());
                Response::builder()
                    .status(200)
                    .header("etag", format!("\"{}\"", &sigv4::sha256_hex(body)[..32]))
                    .body(Full::default())
                    .unwrap()
            }
            ("POST", Some(key), Some(id)) => {
                let Some((_, upload_parts, object_headers)) = state.uploads.get(&id).cloned()
                else {
                    return Some(no_such_upload());
                };
                let header = |name: &str| parts.headers.get(name).and_then(|v| v.to_str().ok());
                if header("if-none-match") == Some("*") && state.objects.contains_key(key) {
                    return Some(error(412, "PreconditionFailed"));
                }
                let text = String::from_utf8_lossy(body).into_owned();
                let doc = roxmltree::Document::parse(&text).unwrap();
                let numbers: Vec<u32> = doc
                    .descendants()
                    .filter(|n| n.has_tag_name("PartNumber"))
                    .map(|n| n.text().unwrap().parse().unwrap())
                    .collect();
                let mut assembled = Vec::new();
                for number in &numbers {
                    match upload_parts.get(number) {
                        Some(part) => assembled.extend_from_slice(part),
                        None => return Some(error(400, "InvalidPart")),
                    }
                }
                let etag = format!(
                    "\"{}-{}\"",
                    &sigv4::sha256_hex(&assembled)[..32],
                    numbers.len()
                );
                state.uploads.remove(&id);
                state.objects.insert(
                    key.to_owned(),
                    StoredObject {
                        body: Bytes::from(assembled),
                        etag: etag.clone(),
                        headers: object_headers,
                    },
                );
                ok(format!(
                    "<CompleteMultipartUploadResult><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
                    super::xml::escape(key),
                    super::xml::escape(&etag)
                ))
            }
            ("DELETE", Some(_), Some(id)) => match state.uploads.remove(&id) {
                Some(_) => Response::builder()
                    .status(204)
                    .body(Full::default())
                    .unwrap(),
                None => no_such_upload(),
            },
            ("GET", None, None) if params.contains_key("uploads") => {
                let prefix = params.get("prefix").cloned().unwrap_or_default();
                let mut xml =
                    String::from("<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>");
                for (id, (key, _, _)) in &state.uploads {
                    if key.starts_with(&prefix) {
                        xml.push_str(&format!(
                            "<Upload><Key>{}</Key><UploadId>{id}</UploadId></Upload>",
                            super::xml::escape(key)
                        ));
                    }
                }
                xml.push_str("</ListMultipartUploadsResult>");
                ok(xml)
            }
            _ => return None,
        })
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
        let bucket_prefix = format!("/{}/", state.bucket);
        let params: BTreeMap<String, String> = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                (percent_decode(k), percent_decode(v))
            })
            .collect();
        if let Some(response) = Self::multipart(&mut state, parts, key, &params, &body) {
            return response;
        }
        match (parts.method.as_str(), key) {
            ("PUT", Some(key)) => {
                let (body, stored_headers) = match header("x-amz-copy-source") {
                    Some(source) => {
                        let source =
                            percent_decode(source.strip_prefix(&bucket_prefix).unwrap_or(source));
                        match state.objects.get(&source) {
                            Some(object) => (object.body.clone(), object.headers.clone()),
                            None => return error(404, "NoSuchKey"),
                        }
                    }
                    None => (body, stored_headers(parts)),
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
                        headers: stored_headers,
                    },
                );
                let body = if header("x-amz-copy-source").is_some() {
                    Bytes::from(format!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><ETag>{}</ETag></CopyObjectResult>",
                        super::xml::escape(&etag)
                    ))
                } else {
                    Bytes::new()
                };
                Response::builder()
                    .status(200)
                    .header("etag", etag)
                    .body(Full::new(body))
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
                for (name, value) in &object.headers {
                    builder = builder.header(name, value);
                }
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
                // 续页令牌取最后实际输出的条目（对象或公共前缀）。
                let mut last: Option<String> = None;
                for (key, object) in state.objects.range(after.clone()..) {
                    // 续页令牌是公共前缀时，跳过该前缀下的其余 key（与 S3 一致）。
                    let in_token_prefix =
                        delimiter.is_some() && after.ends_with('/') && key.starts_with(&after);
                    if key == &after || in_token_prefix || !key.starts_with(&prefix) {
                        continue;
                    }
                    let common = delimiter.as_ref().and_then(|d| {
                        key[prefix.len()..]
                            .find(d.as_str())
                            .map(|pos| key[..prefix.len() + pos + 1].to_owned())
                    });
                    let is_new_entry = common.as_ref().is_none_or(|c| !prefixes.contains(c));
                    if is_new_entry && contents.len() + prefixes.len() == state.page_size {
                        truncated = last.clone();
                        break;
                    }
                    if let Some(common) = common {
                        if is_new_entry {
                            last = Some(common.clone());
                            prefixes.push(common);
                        }
                        continue;
                    }
                    last = Some(key.clone());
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

/// 随对象保存的请求头（Content-Type 等与 `x-amz-meta-*`）。
fn stored_headers(parts: &hyper::http::request::Parts) -> Vec<(String, String)> {
    parts
        .headers
        .iter()
        .filter(|(name, _)| {
            let name = name.as_str();
            name.starts_with("x-amz-meta-")
                || matches!(
                    name,
                    "content-type"
                        | "content-encoding"
                        | "content-disposition"
                        | "content-language"
                        | "cache-control"
                )
        })
        .map(|(n, v)| (n.as_str().to_owned(), v.to_str().unwrap().to_owned()))
        .collect()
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

async fn read_all(store: &dyn ObjectStore, path: &Path) -> Bytes {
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

    // 空对象：流结束后再次轮询不得出错。
    let empty = Path::from("t/1/empty");
    store.put(&empty, PutPayload::new()).await.unwrap();
    assert_eq!(read_all(&store, &empty).await, Bytes::new());
    assert_eq!(store.head(&empty).await.unwrap().size, 0);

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

// ---------------------------------------------------------------------------
// 启动探测（存储设计 §4.4）
// ---------------------------------------------------------------------------

fn methods(fake: &FakeS3) -> Vec<String> {
    fake.log().into_iter().map(|l| l.method).collect()
}

fn no_objects(fake: &FakeS3) -> bool {
    fake.state.lock().unwrap().objects.is_empty()
}

#[tokio::test]
async fn probe_requires_200_then_412_and_removes_the_probe_object() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    store.probe_conditional_create().await.unwrap();
    assert_eq!(methods(&fake), ["PUT", "PUT", "DELETE"]);
    assert!(no_objects(&fake), "the probe object must be deleted");
}

#[tokio::test]
async fn probe_refuses_a_first_create_that_is_not_200() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    fake.inject(
        "PUT",
        "p/_ferrolap/probe/",
        Fault::Custom(201, vec![("etag", "\"x\"".to_owned())], ""),
    );
    let err = store.probe_conditional_create().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert!(err.message().contains("_ferrolap/probe/"), "{err}");
    assert!(
        err.message()
            .contains("first Create returned HTTP 201 (expected 200)"),
        "{err}"
    );
    // 首次不符后不再发第二次 Create，只按字节确认归属（这里对象不存在）。
    assert_eq!(methods(&fake), ["PUT", "GET"]);
    assert!(no_objects(&fake));
}

#[tokio::test]
async fn probe_refuses_412_after_a_lost_first_response_and_cleans_up() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    // 首次 PUT 已落盘但响应丢失；重试得到 412。put_opts 会回读并当成成功，
    // 探测则严格要求 200，拒绝并删除本次写入的对象。
    fake.inject("PUT", "p/_ferrolap/probe/", Fault::DropAfter);
    let err = store.probe_conditional_create().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert!(
        err.message()
            .contains("first Create returned HTTP 412 after an unknown-outcome attempt"),
        "{err}"
    );
    assert!(err.message().contains("probe object removed"), "{err}");
    assert_eq!(methods(&fake), ["PUT", "PUT", "GET", "DELETE"]);
    assert!(no_objects(&fake), "the probe object must be deleted");
}

#[tokio::test]
async fn probe_refuses_412_after_a_lost_second_response() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    // 首次 PUT 正常（零延迟规则只用来占位），第二次 PUT 执行后响应丢失，重试得到
    // 412：无法证明第二次 Create 被拒绝，探测拒绝并删除探测对象。
    fake.inject("PUT", "p/_ferrolap/probe/", Fault::Delay(Duration::ZERO));
    fake.inject("PUT", "p/_ferrolap/probe/", Fault::DropAfter);
    let err = store.probe_conditional_create().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert!(
        err.message()
            .contains("second Create returned HTTP 412 after an unknown-outcome attempt"),
        "{err}"
    );
    assert!(err.message().contains("probe object removed"), "{err}");
    assert_eq!(methods(&fake), ["PUT", "PUT", "PUT", "DELETE"]);
    assert!(no_objects(&fake), "the probe object must be deleted");
}

#[tokio::test]
async fn probe_refuses_an_endpoint_that_ignores_if_none_match() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    for _ in 0..2 {
        fake.inject(
            "PUT",
            "p/_ferrolap/probe/",
            Fault::Custom(200, vec![("etag", "\"x\"".to_owned())], ""),
        );
    }
    let err = store.probe_conditional_create().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert!(
        err.message()
            .contains("second Create on an existing object returned HTTP 200"),
        "{err}"
    );
    assert_eq!(methods(&fake), ["PUT", "PUT", "DELETE"]);
}

#[tokio::test]
async fn probe_errors_do_not_echo_server_text() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    fake.inject(
        "PUT",
        "p/_ferrolap/probe/",
        Fault::Custom(
            403,
            Vec::new(),
            "<Error><Code>AccessDenied</Code><Message>leak-me</Message></Error>",
        ),
    );
    let err = store.probe_conditional_create().await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert!(err.message().contains("HTTP 403"), "{err}");
    assert!(!err.message().contains("leak-me"), "{err}");
    assert!(!err.message().contains(SECRET), "{err}");
}

#[tokio::test]
async fn create_retries_409_and_timeouts_but_overwrite_does_not_retry_409() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_policy("", short_timeout_policy());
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
    // 不支持的属性按 trait 约定报错。
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::StorageClass, "GLACIER".into());
    let err = store
        .put_opts(
            &Path::from("k"),
            PutPayload::from_static(b"v"),
            PutOptions {
                attributes,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::NotImplemented { .. }),
        "{err}"
    );
    assert!(fake.log().is_empty());
}

fn sample_attributes() -> Attributes {
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::ContentType, "text/plain".into());
    attributes.insert(Attribute::CacheControl, "no-cache".into());
    attributes.insert(
        Attribute::ContentDisposition,
        "inline;  filename=\"a  b.txt\"".into(),
    );
    attributes.insert(Attribute::Metadata("origin".into()), "ferrolap".into());
    attributes
}

#[tokio::test]
async fn attributes_round_trip_and_tags_are_ignored() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let attrs = sample_attributes();
    let mut tags = TagSet::default();
    tags.push("k", "v");
    store
        .put_opts(
            &Path::from("a"),
            PutPayload::from_static(b"a"),
            PutOptions {
                attributes: attrs.clone(),
                tags,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let got = store.get(&Path::from("a")).await.unwrap();
    for (attribute, value) in &attrs {
        assert_eq!(got.attributes.get(attribute), Some(value), "{attribute:?}");
    }
}

#[tokio::test]
async fn retry_rules_cannot_be_bypassed_by_error_codes() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    // 非 Create 的 409 带 SlowDown：不重试。
    fake.inject("PUT", "o", Fault::Status(409, "SlowDown"));
    let err = store
        .put(&Path::from("o"), PutPayload::from_static(b"x"))
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert_eq!(fake.count("PUT"), 1);

    // 首次 Create 412 带 InternalError：直接 AlreadyExists，不重试也不读回。
    fake.clear_log();
    fake.inject("PUT", "c", Fault::Status(412, "InternalError"));
    let err = store
        .put_opts(&Path::from("c"), PutPayload::from_static(b"x"), create())
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
    assert_eq!(fake.count("PUT"), 1);
    assert_eq!(fake.count("GET"), 0);

    // 404 的 DELETE 视为成功。
    fake.clear_log();
    fake.inject("DELETE", "gone", Fault::Status(404, "NoSuchKey"));
    store.delete(&Path::from("gone")).await.unwrap();
    assert_eq!(fake.count("DELETE"), 1);
}

#[tokio::test]
async fn server_error_text_is_not_echoed() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.inject(
        "GET",
        "k",
        Fault::Custom(
            403,
            vec![],
            "<Error><Code>AccessDenied</Code><Message>Authorization: AWS4-HMAC-SHA256 \
             Credential=AKIDTEST/x, Signature=deadbeef</Message></Error>",
        ),
    );
    let err = store.get(&Path::from("k")).await.unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(text.contains("AccessDenied"), "{text}");
    assert!(
        !text.contains(ACCESS) && !text.contains("Signature") && !text.contains("deadbeef"),
        "{text}"
    );
    fake.inject(
        "GET",
        "k",
        Fault::Custom(
            400,
            vec![],
            "<Error><Code>Bad Credential=AKIDTEST</Code></Error>",
        ),
    );
    let err = store.get(&Path::from("k")).await.unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(!text.contains(ACCESS), "{text}");
    // 纯字母数字的访问密钥 ID 或十六进制签名单独出现在 <Code> 里也不回显。
    for code in [
        "<Error><Code>AKIDTEST</Code></Error>",
        "<Error><Code>f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41</Code></Error>",
    ] {
        fake.inject("GET", "k", Fault::Custom(400, vec![], code));
        let err = store.get(&Path::from("k")).await.unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(
            !text.contains(ACCESS) && !text.contains("f0e8bdb8"),
            "{text}"
        );
        assert!(text.contains("unrecognized error code"), "{text}");
    }
}

#[tokio::test]
async fn range_responses_are_validated() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("k", b"0123456789");
    fake.raw_put("empty", b"");
    let k = Path::from("k");

    // 返回区间与请求不符。
    fake.inject(
        "GET",
        "k",
        Fault::Custom(206, vec![("content-range", "bytes 0-2/10".into())], "012"),
    );
    assert!(store.get_range(&k, 2..5).await.is_err());
    // 异常 Content-Range 不得溢出 panic。
    fake.inject(
        "GET",
        "k",
        Fault::Custom(
            206,
            vec![(
                "content-range",
                format!("bytes 0-{}/{}", u64::MAX, u64::MAX),
            )],
            "",
        ),
    );
    assert!(store.get_range(&k, 2..5).await.is_err());
    // 响应体比声明的区间短。
    fake.inject(
        "GET",
        "k",
        Fault::Custom(206, vec![("content-range", "bytes 2-4/10".into())], "23"),
    );
    assert!(store.get_range(&k, 2..5).await.is_err());
    // 正常区间。
    assert_eq!(
        store.get_range(&k, 2..5).await.unwrap(),
        Bytes::from_static(b"234")
    );

    // Suffix(0) 与空对象上的 suffix：空区间。
    let r = store
        .get_opts(&k, GetOptions::new().with_range(Some(GetRange::Suffix(0))))
        .await
        .unwrap();
    assert_eq!(r.range, 10..10);
    assert!(r.bytes().await.unwrap().is_empty());
    let r = store
        .get_opts(
            &Path::from("empty"),
            GetOptions::new().with_range(Some(GetRange::Suffix(3))),
        )
        .await
        .unwrap();
    assert_eq!(r.range, 0..0);
    assert!(r.bytes().await.unwrap().is_empty());
    let r = store
        .get_opts(&k, GetOptions::new().with_range(Some(GetRange::Suffix(30))))
        .await
        .unwrap();
    assert_eq!(r.range, 0..10);
}

#[tokio::test]
async fn copy_requires_a_copy_result_body() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("src", b"s");
    for body in [
        "",
        "<Other/>",
        "<Error><Code>AccessDenied</Code><Message>x</Message></Error>",
    ] {
        fake.inject("PUT", "dst", Fault::Custom(200, vec![], body));
        let err = store
            .copy(&Path::from("src"), &Path::from("dst"))
            .await
            .unwrap_err();
        assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    }
    // 200 内嵌的 SlowDown / InternalError 走同一重试：一次之后成功。
    fake.clear_log();
    fake.inject(
        "PUT",
        "dst",
        Fault::Custom(200, vec![], "<Error><Code>InternalError</Code></Error>"),
    );
    store
        .copy(&Path::from("src"), &Path::from("dst"))
        .await
        .unwrap();
    assert_eq!(fake.count("PUT"), 2);
    // 重试用尽仍是内嵌错误：失败。
    fake.clear_log();
    for _ in 0..=fast_policy().max_retries {
        fake.inject(
            "PUT",
            "dst",
            Fault::Custom(200, vec![], "<Error><Code>SlowDown</Code></Error>"),
        );
    }
    let err = store
        .copy(&Path::from("src"), &Path::from("dst"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("SlowDown"), "{err}");
    assert_eq!(fake.count("PUT"), fast_policy().max_retries as usize + 1);
}

#[tokio::test]
async fn create_read_back_rejects_partial_responses() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("c", b"payload-and-more");
    // 先前尝试结果不明，重试得到 412；读回返回与载荷相同的片段（206）不能算成功。
    fake.inject("PUT", "c", Fault::Status(503, "SlowDown"));
    fake.inject(
        "GET",
        "c",
        Fault::Custom(
            206,
            vec![("content-range", "bytes 0-6/16".into())],
            "payload",
        ),
    );
    let err = store
        .put_opts(
            &Path::from("c"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    // 完整读回：长度不同即 AlreadyExists。
    fake.inject("PUT", "c", Fault::Status(503, "SlowDown"));
    let err = store
        .put_opts(
            &Path::from("c"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
}

#[tokio::test]
async fn create_read_back_shares_the_put_time_budget() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_policy(
        "",
        RetryPolicy {
            max_elapsed: Duration::from_millis(700),
            request_timeout: Duration::from_secs(5),
            ..fast_policy()
        },
    );
    fake.raw_put("c", b"payload");
    fake.inject("PUT", "c", Fault::Status(503, "SlowDown"));
    fake.inject("GET", "c", Fault::Delay(Duration::from_secs(3)));
    let start = std::time::Instant::now();
    let err = store
        .put_opts(
            &Path::from("c"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    let elapsed = start.elapsed();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert!(elapsed < Duration::from_millis(1500), "{elapsed:?}");
    assert_eq!(fake.count("GET"), 1);
}

/// 按连接顺序逐个返回预先写好的原始 HTTP 响应，每个连接只答一次后关闭。
/// 用于在响应头之后制造响应体断流（替身无法做到）。不校验签名。
async fn scripted_server(responses: Vec<&'static str>) -> (String, Arc<Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&seen);
    tokio::spawn(async move {
        for response in responses {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            // 读完请求头与声明长度的请求体。
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            let (head_end, body_len) = loop {
                let n = stream.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break (buf.len(), 0);
                }
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..pos]).to_ascii_lowercase();
                    let len = head
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    break (pos + 4, len);
                }
            };
            while buf.len() < head_end + body_len {
                let n = stream.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            let request_line = String::from_utf8_lossy(&buf)
                .lines()
                .next()
                .unwrap_or("")
                .split(' ')
                .next()
                .unwrap_or("")
                .to_owned();
            log.lock().unwrap().push(request_line);
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    (endpoint, seen)
}

fn scripted_store(endpoint: &str) -> S3Store {
    S3Store::with_policy(
        &S3Settings {
            endpoint: endpoint.to_owned(),
            bucket: BUCKET.to_owned(),
            prefix: String::new(),
            region: "us-east-1".to_owned(),
            allow_http: false,
        },
        Credentials::new(ACCESS, SECRET),
        fast_policy(),
    )
    .unwrap()
}

/// 响应头之后、错误体读到一半连接关闭。
const BROKEN_408: &str =
    "HTTP/1.1 408 Request Timeout\r\nContent-Length: 200\r\nConnection: close\r\n\r\n<Error>";
const BROKEN_403: &str =
    "HTTP/1.1 403 Forbidden\r\nContent-Length: 200\r\nConnection: close\r\n\r\n<Error>";
const PLAIN_412: &str =
    "HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const PAYLOAD_200: &str =
    "HTTP/1.1 200 OK\r\nContent-Length: 7\r\nConnection: close\r\n\r\npayload";

#[tokio::test]
async fn broken_error_body_on_a_retryable_status_counts_as_unknown_outcome() {
    // 408 的错误体断流：结果不明，重试得到 412 后必须回读，同字节即成功。
    let (endpoint, seen) = scripted_server(vec![BROKEN_408, PLAIN_412, PAYLOAD_200]).await;
    let store = scripted_store(&endpoint);
    store
        .put_opts(
            &Path::from("c"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec!["PUT", "PUT", "GET"]);
}

#[tokio::test]
async fn broken_error_body_on_a_terminal_status_stays_terminal() {
    // 403 的错误体断流：仍是明确的拒绝，不重试、不回读。
    let (endpoint, seen) = scripted_server(vec![BROKEN_403, PLAIN_412, PAYLOAD_200]).await;
    let store = scripted_store(&endpoint);
    let err = store
        .put_opts(
            &Path::from("c"),
            PutPayload::from_static(b"payload"),
            create(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::PermissionDenied { .. }),
        "{err}"
    );
    assert_eq!(*seen.lock().unwrap(), vec!["PUT"]);
}

#[tokio::test]
async fn listed_keys_are_not_echoed_in_errors() {
    let fake = FakeS3::start().await;
    let store = fake.store("p");
    for page in [
        "<ListBucketResult><IsTruncated>false</IsTruncated>\
         <Contents><Key>q/AKIDTEST</Key><Size>1</Size></Contents></ListBucketResult>",
        "<ListBucketResult><IsTruncated>false</IsTruncated>\
         <Contents><Key>p/a//AKIDTEST</Key><Size>1</Size></Contents></ListBucketResult>",
    ] {
        fake.inject("GET", "", Fault::Custom(200, vec![], page));
        let result: object_store::Result<Vec<_>> = store.list(None).try_collect().await;
        let err = result.unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(!text.contains(ACCESS), "{text}");
    }
    fake.inject(
        "GET",
        "",
        Fault::Custom(
            200,
            vec![],
            "<ListBucketResult><IsTruncated>false</IsTruncated>\
             <CommonPrefixes><Prefix>q/AKIDTEST/</Prefix></CommonPrefixes></ListBucketResult>",
        ),
    );
    let err = store.list_with_delimiter(None).await.unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(!text.contains(ACCESS), "{text}");
}

#[tokio::test]
async fn header_values_are_sent_verbatim_and_metadata_keys_must_not_collide() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut attributes = Attributes::new();
    let disposition = "attachment;  filename=\"a  b.txt\"";
    attributes.insert(Attribute::ContentDisposition, disposition.into());
    store
        .put_opts(
            &Path::from("v"),
            PutPayload::from_static(b"v"),
            PutOptions {
                attributes,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let got = store.get(&Path::from("v")).await.unwrap();
    assert_eq!(
        got.attributes
            .get(&Attribute::ContentDisposition)
            .map(|v| v.as_ref()),
        Some(disposition)
    );

    fake.clear_log();
    let mut colliding = Attributes::new();
    colliding.insert(Attribute::Metadata("Foo".into()), "1".into());
    colliding.insert(Attribute::Metadata("foo".into()), "2".into());
    let err = store
        .put_opts(
            &Path::from("w"),
            PutPayload::from_static(b"w"),
            PutOptions {
                attributes: colliding,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert!(fake.log().is_empty());
}

#[tokio::test]
async fn list_rejects_a_repeated_continuation_token() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    const PAGE: &str = "<ListBucketResult><IsTruncated>true</IsTruncated>\
        <NextContinuationToken>t</NextContinuationToken></ListBucketResult>";
    fake.inject("GET", "", Fault::Custom(200, vec![], PAGE));
    fake.inject("GET", "", Fault::Custom(200, vec![], PAGE));
    let result: object_store::Result<Vec<_>> = store.list(None).try_collect().await;
    assert!(result.is_err());
    fake.inject("GET", "", Fault::Custom(200, vec![], PAGE));
    fake.inject("GET", "", Fault::Custom(200, vec![], PAGE));
    assert!(store.list_with_delimiter(None).await.is_err());
    // 交替重复（t → u → t）同样报错。
    const PAGE_U: &str = "<ListBucketResult><IsTruncated>true</IsTruncated>\
        <NextContinuationToken>u</NextContinuationToken></ListBucketResult>";
    for page in [PAGE, PAGE_U, PAGE] {
        fake.inject("GET", "", Fault::Custom(200, vec![], page));
    }
    let result: object_store::Result<Vec<_>> = store.list(None).try_collect().await;
    assert!(result.is_err());
}

#[tokio::test]
async fn total_deadline_bounds_the_whole_call() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_policy(
        "",
        RetryPolicy {
            max_retries: 10,
            max_elapsed: Duration::from_millis(800),
            request_timeout: Duration::from_secs(5),
            ..fast_policy()
        },
    );
    fake.raw_put("k", b"v");
    fake.inject("GET", "k", Fault::Delay(Duration::from_secs(3)));
    let start = std::time::Instant::now();
    let err = store.get(&Path::from("k")).await.unwrap_err();
    let elapsed = start.elapsed();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    assert_eq!(fake.count("GET"), 1);
}

async fn wait_for_no_uploads(fake: &FakeS3) {
    for _ in 0..100 {
        if fake.uploads() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("multipart upload was not aborted");
}

#[tokio::test]
async fn multipart_round_trip_and_empty_upload() {
    let fake = FakeS3::start().await;
    let store = fake.store("mp");
    let mut upload = store.put_multipart(&Path::from("big")).await.unwrap();
    let first = upload.put_part(PutPayload::from_static(b"hello "));
    let second = upload.put_part(PutPayload::from_static(b"world"));
    futures::future::try_join(first, second).await.unwrap();
    let result = upload.complete().await.unwrap();
    assert!(
        result.e_tag.as_deref().unwrap().ends_with("-2\""),
        "{result:?}"
    );
    assert_eq!(
        read_all(&store, &Path::from("big")).await,
        Bytes::from_static(b"hello world")
    );
    assert_eq!(fake.uploads(), 0);
    drop(upload);

    let mut empty = store.put_multipart(&Path::from("empty")).await.unwrap();
    empty.complete().await.unwrap();
    assert_eq!(read_all(&store, &Path::from("empty")).await, Bytes::new());
    drop(empty);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(fake.uploads(), 0);
    assert_eq!(
        fake.count("DELETE"),
        0,
        "completed uploads are not aborted on drop"
    );
}

#[tokio::test]
async fn multipart_carries_attributes_and_rejects_unsupported_ones() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let attrs = sample_attributes();
    let mut upload = store
        .put_multipart_opts(
            &Path::from("m"),
            object_store::PutMultipartOptions {
                attributes: attrs.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    upload
        .put_part(PutPayload::from_static(b"m"))
        .await
        .unwrap();
    upload.complete().await.unwrap();
    let got = store.get(&Path::from("m")).await.unwrap();
    for (attribute, value) in &attrs {
        assert_eq!(got.attributes.get(attribute), Some(value), "{attribute:?}");
    }

    fake.clear_log();
    let mut unsupported = Attributes::new();
    unsupported.insert(Attribute::StorageClass, "GLACIER".into());
    let err = store
        .put_multipart_opts(
            &Path::from("n"),
            object_store::PutMultipartOptions {
                attributes: unsupported,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, object_store::Error::NotImplemented { .. }),
        "{err}"
    );
    assert!(fake.log().is_empty());
}

#[tokio::test]
async fn multipart_complete_412_aborts_and_keeps_existing_object() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.raw_put("taken", b"original");
    let mut upload = store.put_multipart(&Path::from("taken")).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"new"))
        .await
        .unwrap();
    let err = upload.complete().await.unwrap_err();
    assert!(
        matches!(err, object_store::Error::AlreadyExists { .. }),
        "{err}"
    );
    assert_eq!(fake.uploads(), 0, "a 412 on Complete must abort the upload");
    assert_eq!(
        read_all(&store, &Path::from("taken")).await,
        Bytes::from_static(b"original")
    );
    // 关闭之后不再发布。
    assert!(
        upload
            .put_part(PutPayload::from_static(b"x"))
            .await
            .is_err()
    );
    assert!(upload.complete().await.is_err());
}

#[tokio::test]
async fn multipart_complete_response_lost_then_no_such_upload_checks_target_etag() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"a"))
        .await
        .unwrap();
    upload
        .put_part(PutPayload::from_static(b"b"))
        .await
        .unwrap();
    fake.clear_log();
    fake.inject_query("POST", "k", "uploadId", Fault::DropAfter);
    upload.complete().await.unwrap();
    assert_eq!(fake.count("POST"), 2, "Complete is retried once");
    assert_eq!(
        fake.count("HEAD"),
        1,
        "NoSuchUpload after an unknown outcome checks the target"
    );
    assert_eq!(
        read_all(&store, &Path::from("k")).await,
        Bytes::from_static(b"ab")
    );
}

#[tokio::test]
async fn multipart_recovery_does_not_claim_another_writers_object() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut ours = store.put_multipart(&Path::from("k")).await.unwrap();
    for part in [&b"a"[..], &b"b"[..]] {
        ours.put_part(PutPayload::from(part.to_vec()))
            .await
            .unwrap();
    }
    // 另一个写者以相同分片数先完成同一个 key：ETag 同为 `…-2`。
    let mut other = store.put_multipart(&Path::from("k")).await.unwrap();
    for part in [&b"x"[..], &b"y"[..]] {
        other
            .put_part(PutPayload::from(part.to_vec()))
            .await
            .unwrap();
    }
    other.complete().await.unwrap();
    fake.clear_log();
    // 本次 Complete 在服务端执行前断线，重试时本次 upload 已不存在。
    fake.inject_query("POST", "k", "uploadId", Fault::DropBefore);
    fake.inject_query("POST", "k", "uploadId", Fault::Status(404, "NoSuchUpload"));
    let err = ours.complete().await.unwrap_err();
    assert!(matches!(err, object_store::Error::NotFound { .. }), "{err}");
    assert_eq!(fake.count("HEAD"), 1, "the target is checked once");
    assert_eq!(
        read_all(&store, &Path::from("k")).await,
        Bytes::from_static(b"xy")
    );
    assert_eq!(
        fake.uploads(),
        0,
        "the failed upload is aborted before returning"
    );
    // 上传标记不对调用方可见。
    let got = store.get(&Path::from("k")).await.unwrap();
    assert!(
        got.attributes
            .iter()
            .all(|(attribute, _)| !matches!(attribute, Attribute::Metadata(_))),
        "{:?}",
        got.attributes
    );
}

#[tokio::test]
async fn multipart_recovery_requires_no_such_upload() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"a"))
        .await
        .unwrap();
    fake.clear_log();
    fake.inject_query("POST", "k", "uploadId", Fault::DropBefore);
    fake.inject_query("POST", "k", "uploadId", Fault::Status(404, "NoSuchKey"));
    let err = upload.complete().await.unwrap_err();
    assert!(matches!(err, object_store::Error::NotFound { .. }), "{err}");
    assert_eq!(
        fake.count("HEAD"),
        0,
        "only NoSuchUpload triggers the target check"
    );
    assert_eq!(fake.uploads(), 0, "the upload is aborted before returning");
}

#[tokio::test]
async fn multipart_rejects_the_reserved_metadata_key() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut attributes = Attributes::new();
    attributes.insert(
        Attribute::Metadata("Ferrolap-Upload-Token".into()),
        "x".into(),
    );
    let err = store
        .put_multipart_opts(
            &Path::from("k"),
            object_store::PutMultipartOptions {
                attributes,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    let mut attributes = Attributes::new();
    attributes.insert(
        Attribute::Metadata("FERROLAP-UPLOAD-TOKEN".into()),
        "x".into(),
    );
    let err = store
        .put_opts(
            &Path::from("k"),
            PutPayload::from_static(b"x"),
            PutOptions {
                attributes,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, object_store::Error::Generic { .. }), "{err}");
    assert!(fake.log().is_empty());
}

#[tokio::test]
async fn multipart_abort_settles_only_on_success_or_no_such_upload() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    fake.inject_query("DELETE", "k", "uploadId", Fault::Status(404, "NoSuchKey"));
    assert!(
        upload.abort().await.is_err(),
        "a 404 other than NoSuchUpload is a failure"
    );
    assert_eq!(fake.uploads(), 1);
    // 未结算：Drop 再发一次 Abort。
    drop(upload);
    wait_for_no_uploads(&fake).await;
}

#[tokio::test]
async fn multipart_xml_errors_do_not_echo_server_text() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    fake.inject_query(
        "POST",
        "k",
        "uploads",
        Fault::Custom(
            200,
            vec![],
            "<AKIDTESTRoot><UploadId>u</UploadId></AKIDTESTRoot>",
        ),
    );
    let err = store.put_multipart(&Path::from("k")).await.unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(!text.contains(ACCESS), "{text}");

    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"a"))
        .await
        .unwrap();
    fake.inject_query(
        "POST",
        "k",
        "uploadId",
        Fault::Custom(200, vec![], "<AKIDTESTRoot/>"),
    );
    let err = upload.complete().await.unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(!text.contains(ACCESS), "{text}");
    fake.inject_query(
        "POST",
        "k",
        "uploads",
        Fault::Custom(
            200,
            vec![],
            "<Error><Code>AKIDTESTCode</Code><Message>AKIDTEST</Message></Error>",
        ),
    );
    let err = store.put_multipart(&Path::from("k")).await.unwrap_err();
    let text = format!("{err} {err:?}");
    assert!(!text.contains(ACCESS), "{text}");
}

#[tokio::test]
async fn multipart_drop_after_its_runtime_is_gone_still_aborts() {
    // 句柄在一次性 runtime 里创建，该 runtime 销毁后才被 Drop。
    let fake = FakeS3::start().await;
    let store = Arc::new(fake.store(""));
    let builder = Arc::clone(&store);
    let upload = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let upload = runtime.block_on(async {
            let mut upload = builder.put_multipart(&Path::from("k")).await.unwrap();
            upload
                .put_part(PutPayload::from_static(b"a"))
                .await
                .unwrap();
            upload
        });
        drop(runtime);
        upload
    })
    .await
    .unwrap();
    assert_eq!(fake.uploads(), 1);
    drop(upload);
    wait_for_no_uploads(&fake).await;
}

#[tokio::test]
async fn multipart_no_such_upload_without_unknown_outcome_fails() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    upload
        .put_part(PutPayload::from_static(b"a"))
        .await
        .unwrap();
    fake.state.lock().unwrap().uploads.clear();
    let err = upload.complete().await.unwrap_err();
    assert!(matches!(err, object_store::Error::NotFound { .. }), "{err}");
    assert_eq!(fake.count("HEAD"), 0);
}

#[tokio::test]
async fn multipart_retries_parts_and_complete_internal_error_body() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    fake.inject_query("PUT", "k", "partNumber", Fault::Status(503, "SlowDown"));
    fake.inject_query("PUT", "k", "partNumber", Fault::DropAfter);
    upload
        .put_part(PutPayload::from_static(b"a"))
        .await
        .unwrap();
    // 200 响应体里的 InternalError：结果不明，重试。
    fake.inject_query("POST", "k", "uploadId", Fault::Status(200, "InternalError"));
    upload.complete().await.unwrap();
    assert_eq!(
        read_all(&store, &Path::from("k")).await,
        Bytes::from_static(b"a")
    );
    assert_eq!(fake.uploads(), 0);
}

#[tokio::test]
async fn multipart_failed_part_or_drop_aborts_and_refuses_to_publish() {
    let fake = FakeS3::start().await;
    let store = fake.store("");
    let mut upload = store.put_multipart(&Path::from("k")).await.unwrap();
    fake.inject_query("PUT", "k", "partNumber", Fault::Status(403, "AccessDenied"));
    assert!(
        upload
            .put_part(PutPayload::from_static(b"a"))
            .await
            .is_err()
    );
    assert_eq!(fake.uploads(), 0, "a failed part aborts before returning");
    assert!(
        upload.complete().await.is_err(),
        "a failed upload must not publish"
    );
    assert!(store.head(&Path::from("k")).await.is_err());

    let mut dropped = store.put_multipart(&Path::from("d")).await.unwrap();
    dropped
        .put_part(PutPayload::from_static(b"a"))
        .await
        .unwrap();
    assert_eq!(fake.uploads(), 1);
    drop(dropped);
    wait_for_no_uploads(&fake).await;
    assert!(store.head(&Path::from("d")).await.is_err());

    let mut aborted = store.put_multipart(&Path::from("e")).await.unwrap();
    aborted.abort().await.unwrap();
    assert_eq!(fake.uploads(), 0);
    assert!(
        aborted
            .put_part(PutPayload::from_static(b"a"))
            .await
            .is_err()
    );
    assert!(aborted.complete().await.is_err());
    // 再次 Abort：NoSuchUpload 视为成功。
    aborted.abort().await.unwrap();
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
    // M9-8A: https:// 始终放行（含非回环地址与 allow_http = false）；明文 http 非回环仍需 allow_http = true。
    S3Store::new(&settings("https://127.0.0.1:9000", false), creds()).unwrap();
    S3Store::new(&settings("https://10.0.0.5:9000", false), creds()).unwrap();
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
        "http://user:pass@127.0.0.1:9000",
        "http://127.0.0.1:9000#frag",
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

/// 运行用例体；无论成功还是断言失败都清理前缀，失败时再重新抛出。
async fn with_cleanup<F>(store: &S3Store, body: F)
where
    F: std::future::Future<Output = ()>,
{
    use futures::FutureExt;
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    match outcome {
        Ok(()) => {
            abort_leftover_uploads(store).await;
            cleanup(store).await;
        }
        Err(panic) => {
            // 尽力清理每个已发现的键和未完成 multipart，不让清理错误掩盖原始失败。
            abort_leftover_uploads(store).await;
            let cleanup_errors = best_effort_delete(store).await;
            if !cleanup_errors.is_empty() {
                eprintln!("cleanup errors (original failure preserved): {cleanup_errors:?}");
            }
            std::panic::resume_unwind(panic);
        }
    }
}

/// 尽力中止前缀下未完成的 multipart 上传。
async fn abort_leftover_uploads(store: &S3Store) {
    match list_prefixed_uploads_result(store, &store.inner.prefix).await {
        Ok(uploads) => {
            for (key, id) in uploads {
                let _ = super::multipart::abort_upload(
                    &store.inner,
                    &key,
                    &id,
                    &Path::from(key.as_str()),
                )
                .await;
            }
        }
        Err(err) => eprintln!("list_uploads during cleanup failed: {err}"),
    }
}

/// 删除列举到的每个键，不在第一个错误处中断；返回全部删除错误。
async fn delete_listed(store: &dyn ObjectStore, paths: Vec<Path>) -> Vec<String> {
    let mut errors = Vec::new();
    for path in paths {
        if let Err(err) = store.delete(&path).await {
            errors.push(format!("{path}: {err}"));
        }
    }
    errors
}

async fn best_effort_delete(store: &dyn ObjectStore) -> Vec<String> {
    match store
        .list(None)
        .map_ok(|m| m.location)
        .try_collect::<Vec<Path>>()
        .await
    {
        Ok(paths) => delete_listed(store, paths).await,
        Err(err) => vec![format!("list: {err}")],
    }
}

async fn cleanup(store: &S3Store) {
    cleanup_objects(store).await;
}

async fn cleanup_objects(store: &dyn ObjectStore) {
    let paths: Vec<Path> = store
        .list(None)
        .map_ok(|m| m.location)
        .try_collect()
        .await
        .unwrap();
    let errors = delete_listed(store, paths).await;
    assert!(errors.is_empty(), "cleanup delete failed: {errors:?}");
    assert!(store.list(None).next().await.is_none());
}

/// 断言故障代理上针对同一键的 PUT，以及针对同一键、无 `Range` 的整份 GET。
/// 次数与目标键都从同一份请求记录里逐条核对。
fn assert_proxy_puts_and_full_get(
    proxy: &FakeS3,
    prefix: &str,
    location: &str,
    puts: usize,
    gets: usize,
) {
    let expected_key = format!("{prefix}/{location}");
    let log = proxy.log();
    let put_entries: Vec<&Logged> = log.iter().filter(|l| l.method == "PUT").collect();
    assert_eq!(
        put_entries.len(),
        puts,
        "expected {puts} PUT(s) for {location}: {log:?}"
    );
    for entry in &put_entries {
        assert_eq!(
            entry.key.as_deref(),
            Some(expected_key.as_str()),
            "PUT must target {expected_key}: {log:?}"
        );
    }
    let got: Vec<&Logged> = log.iter().filter(|l| l.method == "GET").collect();
    assert_eq!(
        got.len(),
        gets,
        "expected {gets} GET(s) for {location}: {log:?}"
    );
    for entry in &got {
        assert_eq!(
            entry.key.as_deref(),
            Some(expected_key.as_str()),
            "GET must target {expected_key}: {log:?}"
        );
        assert!(
            entry.range.is_none(),
            "byte compare must GET the whole object, got Range {:?}: {log:?}",
            entry.range
        );
    }
}

/// 列出属于给定对象前缀的未完成 multipart。
///
/// 本机 MinIO 上，带 `prefix` 查询的 ListMultipartUploads 经本客户端会得到空集
/// （空前缀则可列出），因此先列举再按 key 前缀过滤。
async fn list_prefixed_uploads_result(
    inspector: &S3Store,
    prefix: &str,
) -> object_store::Result<Vec<(String, String)>> {
    let needle = prefix.trim_end_matches('/');
    let uploads = inspector.inner.list_uploads("").await?;
    Ok(uploads
        .into_iter()
        .filter(|(key, _)| key == needle || key.starts_with(&format!("{needle}/")))
        .collect())
}

async fn list_prefixed_uploads(inspector: &S3Store, prefix: &str) -> Vec<(String, String)> {
    list_prefixed_uploads_result(inspector, prefix)
        .await
        .unwrap()
}

async fn assert_upload_in_progress(inspector: &S3Store, prefix: &str, location: &str) {
    let expected = format!("{prefix}/{location}");
    let uploads = list_prefixed_uploads(inspector, prefix).await;
    assert!(
        uploads.iter().any(|(key, _)| key == &expected),
        "expected in-progress upload for {expected}, got {uploads:?}"
    );
}

async fn wait_uploads_empty(inspector: &S3Store, prefix: &str) {
    let mut left = Vec::new();
    for _ in 0..100 {
        left = list_prefixed_uploads(inspector, prefix).await;
        if left.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(left.is_empty(), "dropped upload was not aborted: {left:?}");
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_load_error_log_is_one_put_and_readable_from_another_client() {
    let env = minio_env();
    let prefix = random_prefix();
    let writer = minio_store(&env, &env.endpoint, &prefix);
    let reader = minio_store(&env, &env.endpoint, &prefix);
    with_cleanup(&writer, async {
        let path = Path::from("load_error_log/42.log");
        writer
            .put_opts(
                &path,
                PutPayload::from_static(b"line\n"),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let uploads = list_prefixed_uploads(&writer, "").await;
        assert!(
            uploads.is_empty(),
            "error log must be one PUT, not multipart: {uploads:?}"
        );
        assert_eq!(
            read_all(&reader, &path).await,
            Bytes::from_static(b"line\n")
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_object_semantics() {
    let env = minio_env();
    let store = minio_store(&env, &env.endpoint, &random_prefix());
    with_cleanup(&store, async {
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
        store
            .put(&Path::from("t/1/empty"), PutPayload::new())
            .await
            .unwrap();
        assert_eq!(
            read_all(&store, &Path::from("t/1/empty")).await,
            Bytes::new()
        );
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
        assert_eq!(
            listed,
            (0..5)
                .map(|i| Path::from(format!("t/2/f{i}")))
                .collect::<Vec<_>>()
        );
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
        let doomed = Path::from("t/6/doomed");
        store
            .put(&doomed, PutPayload::from_static(b"doomed"))
            .await
            .unwrap();
        assert_eq!(
            read_all(&store, &doomed).await,
            Bytes::from_static(b"doomed")
        );
        store.delete(&doomed).await.unwrap();
        assert!(matches!(
            store.get(&doomed).await.unwrap_err(),
            object_store::Error::NotFound { .. }
        ));
        store.delete(&Path::from("t/missing")).await.unwrap();
        assert!(matches!(
            store.get(&Path::from("t/missing")).await.unwrap_err(),
            object_store::Error::NotFound { .. }
        ));

        // `%`、非 ASCII 与空格的 key 往返。
        let odd = Path::from("t/4/pct%é ü");
        store
            .put(&odd, PutPayload::from_static(b"odd"))
            .await
            .unwrap();
        assert_eq!(read_all(&store, &odd).await, Bytes::from_static(b"odd"));
        let listed: Vec<Path> = store
            .list(Some(&Path::from("t/4")))
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed, vec![odd.clone()]);

        // 空区间与空对象上的 suffix。
        let empty_suffix = store
            .get_opts(
                &path,
                GetOptions::new().with_range(Some(GetRange::Suffix(0))),
            )
            .await
            .unwrap();
        assert_eq!(empty_suffix.range, 10..10);
        assert!(empty_suffix.bytes().await.unwrap().is_empty());
        let on_empty = store
            .get_opts(
                &Path::from("t/1/empty"),
                GetOptions::new().with_range(Some(GetRange::Suffix(3))),
            )
            .await
            .unwrap();
        assert_eq!(on_empty.range, 0..0);

        // 支持的属性往返，标签被忽略。
        let attrs = sample_attributes();
        store
            .put_opts(
                &Path::from("t/5/attrs"),
                PutPayload::from_static(b"a"),
                PutOptions {
                    attributes: attrs.clone(),
                    tags: TagSet::default(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let got = store.get(&Path::from("t/5/attrs")).await.unwrap();
        for (attribute, value) in &attrs {
            assert_eq!(got.attributes.get(attribute), Some(value), "{attribute:?}");
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_create_retry_trap_through_fault_proxy() {
    let env = minio_env();
    let proxy = FakeS3::start_with(Some(env.endpoint.clone()), &env.bucket).await;
    let prefix = random_prefix();
    let store = minio_store(&env, &proxy.endpoint(), &prefix);
    with_cleanup(&store, async {
        // 第一次 PUT 已在 MinIO 生效但响应丢失；重试 412 后读回整份字节，相同即成功。
        proxy.inject("PUT", "same", Fault::DropAfter);
        store
            .put_opts(
                &Path::from("same"),
                PutPayload::from_static(b"payload-A"),
                create(),
            )
            .await
            .unwrap();
        assert_proxy_puts_and_full_get(&proxy, &prefix, "same", 2, 1);

        // 已有等长、仅尾字节不同的内容：结果不明（503）后重试 412，整份比较不同 → AlreadyExists。
        store
            .put(&Path::from("diff"), PutPayload::from_static(b"payload-A"))
            .await
            .unwrap();
        proxy.clear_log();
        proxy.inject("PUT", "diff", Fault::Status(503, "SlowDown"));
        let err = store
            .put_opts(
                &Path::from("diff"),
                PutPayload::from_static(b"payload-B"),
                create(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "{err}"
        );
        assert_proxy_puts_and_full_get(&proxy, &prefix, "diff", 2, 1);

        // 首次即 412：不读回，且恰好一次 PUT。
        proxy.clear_log();
        let err = store
            .put_opts(
                &Path::from("same"),
                PutPayload::from_static(b"payload-A"),
                create(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "{err}"
        );
        assert_proxy_puts_and_full_get(&proxy, &prefix, "same", 1, 0);
    })
    .await;
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_multipart() {
    let env = minio_env();
    let prefix = random_prefix();
    let store = minio_store(&env, &env.endpoint, &prefix);
    with_cleanup(&store, async {
        let part: Bytes = (0..5 * 1024 * 1024)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>()
            .into();
        let mut upload = store.put_multipart(&Path::from("big")).await.unwrap();
        upload.put_part(part.clone().into()).await.unwrap();
        upload
            .put_part(PutPayload::from_static(b"tail"))
            .await
            .unwrap();
        assert_upload_in_progress(&store, &prefix, "big").await;
        let result = upload.complete().await.unwrap();
        assert!(
            result
                .e_tag
                .as_deref()
                .unwrap()
                .trim_matches('"')
                .ends_with("-2"),
            "{result:?}"
        );
        let back = read_all(&store, &Path::from("big")).await;
        assert_eq!(back.len(), part.len() + 4);
        assert_eq!(&back[..part.len()], &part[..]);
        assert_eq!(&back[part.len()..], b"tail");
        drop(upload);
        assert!(list_prefixed_uploads(&store, &prefix).await.is_empty());

        // Complete 返回 412：上传被 Abort，原对象不变，未完成的上传不残留、对列举不可见。
        let mut clash = store.put_multipart(&Path::from("big")).await.unwrap();
        clash
            .put_part(PutPayload::from_static(b"other"))
            .await
            .unwrap();
        assert_upload_in_progress(&store, &prefix, "big").await;
        let err = clash.complete().await.unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "{err}"
        );
        assert_eq!(
            store.head(&Path::from("big")).await.unwrap().size,
            part.len() as u64 + 4
        );
        assert_eq!(read_all(&store, &Path::from("big")).await, back);
        assert!(list_prefixed_uploads(&store, &prefix).await.is_empty());

        // Drop 未完成的上传：尽力 Abort；残留期间对列举不可见。
        let mut dropped = store.put_multipart(&Path::from("dropped")).await.unwrap();
        dropped
            .put_part(PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert_upload_in_progress(&store, &prefix, "dropped").await;
        let listed: Vec<Path> = store
            .list(None)
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed, vec![Path::from("big")]);
        drop(dropped);
        wait_uploads_empty(&store, &prefix).await;
    })
    .await;
}

// ---------------------------------------------------------------------------
// 本机 MinIO × 产品后端工厂（#[ignore]；与上面直接构造 S3Store 的用例对应）
// ---------------------------------------------------------------------------

fn minio_factory_cfg(env: &MinioEnv, endpoint: &str, prefix: &str) -> StorageConfig {
    StorageConfig {
        backend: StorageBackend::S3,
        s3: Some(StorageS3Config {
            endpoint: endpoint.to_owned(),
            bucket: env.bucket.clone(),
            prefix: prefix.to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: false,
        }),
        ..Default::default()
    }
}

fn minio_factory_binding(env: &MinioEnv, endpoint: &str, prefix: &str) -> ObjectStoreBinding {
    let cfg = minio_factory_cfg(env, endpoint, prefix);
    // 同时冒烟 `build_object_store`：与 binding 同源配置，构造不发请求。
    let _ = build_object_store(&cfg).unwrap();
    let binding = build_object_store_binding(&cfg).unwrap();
    assert!(
        binding.staging.is_none(),
        "S3 factory binding must not expose local staging"
    );
    binding
}

/// 经工厂得到的 `Arc<dyn ObjectStore>` 跑用例体；可选附带直接构造的
/// [`S3Store`] 仅用于 Abort 未完成 multipart（栅栏包装后拿不到 `inner`）。
async fn with_factory_cleanup<F>(store: &dyn ObjectStore, abort_via: Option<&S3Store>, body: F)
where
    F: std::future::Future<Output = ()>,
{
    use futures::FutureExt;
    let outcome = std::panic::AssertUnwindSafe(body).catch_unwind().await;
    match outcome {
        Ok(()) => {
            if let Some(direct) = abort_via {
                abort_leftover_uploads(direct).await;
            }
            cleanup_objects(store).await;
        }
        Err(panic) => {
            if let Some(direct) = abort_via {
                abort_leftover_uploads(direct).await;
            }
            let cleanup_errors = best_effort_delete(store).await;
            if !cleanup_errors.is_empty() {
                eprintln!("cleanup errors (original failure preserved): {cleanup_errors:?}");
            }
            std::panic::resume_unwind(panic);
        }
    }
}

fn assert_fence_error(err: &object_store::Error, cleanup: &object_store::Result<()>) {
    match err {
        object_store::Error::Generic { store, .. } => {
            assert_eq!(*store, "FencedObjectStore", "{err}; cleanup: {cleanup:?}");
        }
        other => panic!("expected Generic close-fence error, got {other}; cleanup: {cleanup:?}"),
    }
    assert!(
        err.to_string().contains("object store is closed"),
        "{err}; cleanup: {cleanup:?}"
    );
}

/// 关闭栅栏后探测写入：键名不含 `closed`；无论断言成败，都用直连 MinIO 的
/// 独立客户端清理探测键，避免对象留在桶里。`backend_endpoint` 必须指向真实
/// 后端（故障代理用例不要填代理地址）。栅栏或代理断言失败时，一并报告清理结果。
async fn assert_closed_then_cleanup(
    binding: &ObjectStoreBinding,
    env: &MinioEnv,
    backend_endpoint: &str,
    prefix: &str,
    proxy: Option<&FakeS3>,
) {
    let probe = Path::from("fence-probe");
    binding.close.close();
    binding.close.close();
    if let Some(proxy) = proxy {
        proxy.clear_log();
    }
    let put = binding
        .store
        .put(&probe, PutPayload::from_static(b"x"))
        .await;
    let inspector = minio_store(env, backend_endpoint, prefix);
    let cleanup = inspector.delete(&probe).await;
    if let Some(proxy) = proxy {
        assert_eq!(
            proxy.count("PUT"),
            0,
            "closed put must not reach the fault proxy: {:?}; cleanup: {cleanup:?}",
            proxy.log()
        );
    }
    let err = match put {
        Err(err) => err,
        Ok(_) => panic!("close fence must reject later puts; cleanup: {cleanup:?}"),
    };
    assert_fence_error(&err, &cleanup);
    if let Err(err) = cleanup {
        panic!("probe cleanup failed: {err}");
    }
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_factory_object_semantics() {
    let env = minio_env();
    let prefix = random_prefix();
    let binding = minio_factory_binding(&env, &env.endpoint, &prefix);
    let store = binding.store.as_ref();
    with_factory_cleanup(store, None, async {
        let path = Path::from("t/1/data/a b+c.parquet");
        store
            .put(&path, PutPayload::from_static(b"0123456789"))
            .await
            .unwrap();
        assert_eq!(
            read_all(store, &path).await,
            Bytes::from_static(b"0123456789")
        );
        assert_eq!(store.head(&path).await.unwrap().size, 10);
        store
            .put(&Path::from("t/1/empty"), PutPayload::new())
            .await
            .unwrap();
        assert_eq!(
            read_all(store, &Path::from("t/1/empty")).await,
            Bytes::new()
        );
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
        assert_eq!(
            listed,
            (0..5)
                .map(|i| Path::from(format!("t/2/f{i}")))
                .collect::<Vec<_>>()
        );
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
            read_all(store, &Path::from("t/3/copy")).await,
            Bytes::from_static(b"0123456789")
        );
        let doomed = Path::from("t/6/doomed");
        store
            .put(&doomed, PutPayload::from_static(b"doomed"))
            .await
            .unwrap();
        assert_eq!(
            read_all(store, &doomed).await,
            Bytes::from_static(b"doomed")
        );
        store.delete(&doomed).await.unwrap();
        assert!(matches!(
            store.get(&doomed).await.unwrap_err(),
            object_store::Error::NotFound { .. }
        ));
        store.delete(&Path::from("t/missing")).await.unwrap();
        assert!(matches!(
            store.get(&Path::from("t/missing")).await.unwrap_err(),
            object_store::Error::NotFound { .. }
        ));

        let odd = Path::from("t/4/pct%é ü");
        store
            .put(&odd, PutPayload::from_static(b"odd"))
            .await
            .unwrap();
        assert_eq!(read_all(store, &odd).await, Bytes::from_static(b"odd"));
        let listed: Vec<Path> = store
            .list(Some(&Path::from("t/4")))
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed, vec![odd.clone()]);

        let empty_suffix = store
            .get_opts(
                &path,
                GetOptions::new().with_range(Some(GetRange::Suffix(0))),
            )
            .await
            .unwrap();
        assert_eq!(empty_suffix.range, 10..10);
        assert!(empty_suffix.bytes().await.unwrap().is_empty());
        let on_empty = store
            .get_opts(
                &Path::from("t/1/empty"),
                GetOptions::new().with_range(Some(GetRange::Suffix(3))),
            )
            .await
            .unwrap();
        assert_eq!(on_empty.range, 0..0);

        let attrs = sample_attributes();
        store
            .put_opts(
                &Path::from("t/5/attrs"),
                PutPayload::from_static(b"a"),
                PutOptions {
                    attributes: attrs.clone(),
                    tags: TagSet::default(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let got = store.get(&Path::from("t/5/attrs")).await.unwrap();
        for (attribute, value) in &attrs {
            assert_eq!(got.attributes.get(attribute), Some(value), "{attribute:?}");
        }
    })
    .await;

    // 清理完成后行使关闭栅栏：幂等，并拒绝后续写；探测键由独立客户端清理。
    assert_closed_then_cleanup(&binding, &env, &env.endpoint, &prefix, None).await;
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_factory_create_retry_trap_through_fault_proxy() {
    let env = minio_env();
    let proxy = FakeS3::start_with(Some(env.endpoint.clone()), &env.bucket).await;
    let prefix = random_prefix();
    let binding = minio_factory_binding(&env, &proxy.endpoint(), &prefix);
    let store = binding.store.as_ref();
    with_factory_cleanup(store, None, async {
        // 第一次 PUT 已在 MinIO 生效但响应丢失；重试 412 后读回整份字节，相同即成功。
        proxy.inject("PUT", "same", Fault::DropAfter);
        store
            .put_opts(
                &Path::from("same"),
                PutPayload::from_static(b"payload-A"),
                create(),
            )
            .await
            .unwrap();
        assert_proxy_puts_and_full_get(&proxy, &prefix, "same", 2, 1);

        // 已有等长、仅尾字节不同的内容：结果不明（503）后重试 412，整份比较不同 → AlreadyExists。
        store
            .put(&Path::from("diff"), PutPayload::from_static(b"payload-A"))
            .await
            .unwrap();
        proxy.clear_log();
        proxy.inject("PUT", "diff", Fault::Status(503, "SlowDown"));
        let err = store
            .put_opts(
                &Path::from("diff"),
                PutPayload::from_static(b"payload-B"),
                create(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "{err}"
        );
        assert_proxy_puts_and_full_get(&proxy, &prefix, "diff", 2, 1);

        // 首次即 412：不读回，且恰好一次 PUT。
        proxy.clear_log();
        let err = store
            .put_opts(
                &Path::from("same"),
                PutPayload::from_static(b"payload-A"),
                create(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "{err}"
        );
        assert_proxy_puts_and_full_get(&proxy, &prefix, "same", 1, 0);
    })
    .await;

    assert_closed_then_cleanup(&binding, &env, &env.endpoint, &prefix, Some(&proxy)).await;
}

#[tokio::test]
#[ignore = "needs local MinIO: FERROLAP_TEST_S3_ENDPOINT / FERROLAP_TEST_S3_BUCKET / AWS_*"]
async fn s3_minio_factory_multipart() {
    let env = minio_env();
    let prefix = random_prefix();
    let binding = minio_factory_binding(&env, &env.endpoint, &prefix);
    // 栅栏包装后拿不到 S3Store::inner；用同前缀的直接构造客户端只做 list_uploads。
    let direct = minio_store(&env, &env.endpoint, &prefix);
    let store = binding.store.as_ref();
    with_factory_cleanup(store, Some(&direct), async {
        let part: Bytes = (0..5 * 1024 * 1024)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>()
            .into();
        let mut upload = store.put_multipart(&Path::from("big")).await.unwrap();
        upload.put_part(part.clone().into()).await.unwrap();
        upload
            .put_part(PutPayload::from_static(b"tail"))
            .await
            .unwrap();
        assert_upload_in_progress(&direct, &prefix, "big").await;
        let result = upload.complete().await.unwrap();
        assert!(
            result
                .e_tag
                .as_deref()
                .unwrap()
                .trim_matches('"')
                .ends_with("-2"),
            "{result:?}"
        );
        let back = read_all(store, &Path::from("big")).await;
        assert_eq!(back.len(), part.len() + 4);
        assert_eq!(&back[..part.len()], &part[..]);
        assert_eq!(&back[part.len()..], b"tail");
        drop(upload);
        assert!(list_prefixed_uploads(&direct, &prefix).await.is_empty());

        // Complete 返回 412：上传被 Abort，原对象不变，未完成的上传不残留、对列举不可见。
        let mut clash = store.put_multipart(&Path::from("big")).await.unwrap();
        clash
            .put_part(PutPayload::from_static(b"other"))
            .await
            .unwrap();
        assert_upload_in_progress(&direct, &prefix, "big").await;
        let err = clash.complete().await.unwrap_err();
        assert!(
            matches!(err, object_store::Error::AlreadyExists { .. }),
            "{err}"
        );
        assert_eq!(
            store.head(&Path::from("big")).await.unwrap().size,
            part.len() as u64 + 4
        );
        assert_eq!(read_all(store, &Path::from("big")).await, back);
        assert!(list_prefixed_uploads(&direct, &prefix).await.is_empty());

        // Drop 未完成的上传：尽力 Abort；残留期间对列举不可见。
        let mut dropped = store.put_multipart(&Path::from("dropped")).await.unwrap();
        dropped
            .put_part(PutPayload::from_static(b"x"))
            .await
            .unwrap();
        assert_upload_in_progress(&direct, &prefix, "dropped").await;
        let listed: Vec<Path> = store
            .list(None)
            .map_ok(|m| m.location)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed, vec![Path::from("big")]);
        drop(dropped);
        wait_uploads_empty(&direct, &prefix).await;
    })
    .await;

    assert_closed_then_cleanup(&binding, &env, &env.endpoint, &prefix, None).await;
}

#[tokio::test]
async fn https_s3_store_put_get_and_strict_ca_check() {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};

    const CA_PEM: &[u8] = include_bytes!("testdata/ca.pem");
    const CERT_PEM: &[u8] = include_bytes!("testdata/server.pem");
    const KEY_PEM: &[u8] = include_bytes!("testdata/server-key.pem");

    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(CERT_PEM)
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_slice(KEY_PEM).unwrap();
    #[allow(deprecated)] // M9-8A mandates ring backend without aws-lc-rs.
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let objects: Arc<std::sync::Mutex<std::collections::BTreeMap<String, Bytes>>> =
        Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));
    let objects_srv = Arc::clone(&objects);

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let acceptor = acceptor.clone();
            let objects = Arc::clone(&objects_srv);
            tokio::spawn(async move {
                let Ok(tls_stream) = acceptor.accept(stream).await else {
                    return;
                };
                let service = hyper::service::service_fn(
                    move |req: hyper::Request<hyper::body::Incoming>| {
                        let objects = Arc::clone(&objects);
                        async move {
                            let method = req.method().clone();
                            let path = req.uri().path().to_owned();
                            if method == hyper::Method::PUT {
                                let body = req.into_body().collect().await.unwrap().to_bytes();
                                objects.lock().unwrap().insert(path, body);
                                return Ok::<_, std::convert::Infallible>(
                                    hyper::Response::builder()
                                        .status(hyper::StatusCode::OK)
                                        .header("etag", "\"ok\"")
                                        .body(http_body_util::Full::new(Bytes::new()))
                                        .unwrap(),
                                );
                            }
                            if method == hyper::Method::GET {
                                if let Some(data) = objects.lock().unwrap().get(&path).cloned() {
                                    return Ok::<_, std::convert::Infallible>(
                                        hyper::Response::builder()
                                            .status(hyper::StatusCode::OK)
                                            .header("etag", "\"ok\"")
                                            .header("content-length", data.len().to_string())
                                            .body(http_body_util::Full::new(data))
                                            .unwrap(),
                                    );
                                }
                                return Ok::<_, std::convert::Infallible>(
                                    hyper::Response::builder()
                                        .status(hyper::StatusCode::NOT_FOUND)
                                        .body(http_body_util::Full::new(Bytes::new()))
                                        .unwrap(),
                                );
                            }
                            Ok::<_, std::convert::Infallible>(
                                hyper::Response::builder()
                                    .status(hyper::StatusCode::METHOD_NOT_ALLOWED)
                                    .body(http_body_util::Full::new(Bytes::new()))
                                    .unwrap(),
                            )
                        }
                    },
                );
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(tls_stream), service)
                    .await;
            });
        }
    });

    let cfg = S3Settings {
        endpoint: format!("https://127.0.0.1:{}", addr.port()),
        bucket: BUCKET.to_owned(),
        prefix: String::new(),
        region: "us-east-1".to_owned(),
        allow_http: false,
    };
    let trusted =
        S3Store::with_extra_ca_pem(&cfg, Credentials::new(ACCESS, SECRET), CA_PEM).unwrap();
    let key_path = Path::from("hello.txt");
    trusted
        .put(&key_path, PutPayload::from_static(b"https-s3-ok"))
        .await
        .unwrap();
    let got = trusted.get(&key_path).await.unwrap().bytes().await.unwrap();
    assert_eq!(got.as_ref(), b"https-s3-ok");

    let untrusted = S3Store::with_policy_and_ca(
        &cfg,
        Credentials::new(ACCESS, SECRET),
        RetryPolicy {
            max_retries: 0,
            max_elapsed: std::time::Duration::from_secs(5),
            initial_backoff: std::time::Duration::from_millis(1),
            max_backoff: std::time::Duration::from_millis(1),
            request_timeout: std::time::Duration::from_secs(5),
            connect_timeout: std::time::Duration::from_secs(5),
        },
        None,
    )
    .unwrap();
    assert!(untrusted.get(&key_path).await.is_err());
}
