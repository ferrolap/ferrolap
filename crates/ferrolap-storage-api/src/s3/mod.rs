//! 自研最小 S3 客户端（存储设计 r3.24 §4.1 / §4.2 / §4.5）。
//!
//! 实现 object_store 0.13.x 的 [`ObjectStore`] trait，不启用 object_store 的
//! `aws` 特性。path-style 寻址、SigV4 签名、只做 http（不带 TLS）：endpoint
//! 必须是回环地址，或显式 `allow_http = true`；`https` 返回 Unsupported。
//! 凭据只从 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 读取，不进日志。
//!
//! 支持：GET（含 Range 与条件头）、HEAD、PUT（Overwrite / Create）、DELETE、
//! ListObjectsV2（delimiter 与分页）、CopyObject（仅 Overwrite）。multipart 另见
//! 后续片；本片 `put_multipart_opts` 返回 NotImplemented。
//!
//! `PutMode::Create` 依赖 `If-None-Match: *`。重试陷阱（§4.5）：仅当同一次调用
//! 中此前有结果不明的尝试、重试得到 412 时，读回整份对象逐字节比较，相同即
//! 成功，不同返回 `AlreadyExists`；首次即 412 直接返回 `AlreadyExists`。ETag
//! 不作为相同的依据。

mod client;
mod sigv4;
mod time;
mod xml;

#[cfg(test)]
mod tests;

use std::fmt;
use std::net::IpAddr;
use std::ops::Range;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use http_body_util::BodyExt;
use hyper::{Method, StatusCode, Uri};
use object_store::path::Path;
use object_store::{
    Attribute, CopyMode, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions,
    PutPayload, PutResult,
};

use ferrolap_common::{Error, Result};

use client::{Reply, ReplyBody, RetryPolicy, S3Client, S3Request, TransportError};
pub use sigv4::Credentials;

const STORE: &str = "S3";

/// S3 后端的连接参数（`[storage.s3]`，存储设计 r3.24 §4.2）。凭据不在这里。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Settings {
    /// `http://host[:port]`，不带路径。
    pub endpoint: String,
    /// 桶名（path-style 寻址）。
    pub bucket: String,
    /// 对象 key 前缀（不含首尾 `/`）；空串表示桶根。
    pub prefix: String,
    /// SigV4 签名用的区域，默认 `us-east-1`。
    pub region: String,
    /// 是否允许非回环地址使用明文 http。
    pub allow_http: bool,
}

/// 校验 endpoint：只接受 `http://host[:port]`；`https` 返回 Unsupported；
/// 非回环地址须 `allow_http`。
fn validate_endpoint(settings: &S3Settings) -> Result<Uri> {
    let uri: Uri = settings
        .endpoint
        .parse()
        .map_err(|e| Error::invalid_argument(format!("storage.s3.endpoint is not a URL: {e}")))?;
    match uri.scheme_str() {
        Some("http") => {}
        Some("https") => {
            return Err(Error::unsupported(
                "storage.s3.endpoint: https is not supported in the current phase (http only)",
            ));
        }
        _ => {
            return Err(Error::invalid_argument(
                "storage.s3.endpoint must start with http://",
            ));
        }
    }
    let host = uri
        .host()
        .ok_or_else(|| Error::invalid_argument("storage.s3.endpoint has no host"))?;
    if !matches!(uri.path(), "" | "/") || uri.query().is_some() {
        return Err(Error::invalid_argument(
            "storage.s3.endpoint must not contain a path or query (path-style addressing adds the bucket)",
        ));
    }
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = bare.eq_ignore_ascii_case("localhost")
        || bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    if !loopback && !settings.allow_http {
        return Err(Error::invalid_argument(format!(
            "storage.s3.endpoint host {host} is not a loopback address; plain http requires storage.s3.allow_http = true"
        )));
    }
    Ok(uri)
}

fn validate_names(settings: &S3Settings) -> Result<()> {
    let bucket = &settings.bucket;
    if bucket.len() < 3
        || bucket.len() > 63
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
    {
        return Err(Error::invalid_argument(format!(
            "storage.s3.bucket {bucket:?} is not a valid bucket name"
        )));
    }
    if settings.region.is_empty() {
        return Err(Error::invalid_argument(
            "storage.s3.region must not be empty",
        ));
    }
    if !settings.prefix.is_empty() {
        Path::parse(&settings.prefix).map_err(|e| {
            Error::invalid_argument(format!("storage.s3.prefix {:?}: {e}", settings.prefix))
        })?;
    }
    Ok(())
}

/// S3 对象存储。
#[derive(Clone)]
pub struct S3Store {
    inner: Arc<Inner>,
}

struct Inner {
    client: S3Client,
    prefix: String,
}

impl fmt::Debug for S3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Store")
            .field("bucket", &self.inner.client.bucket())
            .field("prefix", &self.inner.prefix)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for S3Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "S3Store(bucket={}, prefix={})",
            self.inner.client.bucket(),
            self.inner.prefix
        )
    }
}

impl S3Store {
    /// 校验参数并构造；不发请求。
    pub fn new(settings: &S3Settings, credentials: Credentials) -> Result<Self> {
        Self::with_policy(settings, credentials, RetryPolicy::default())
    }

    pub(crate) fn with_policy(
        settings: &S3Settings,
        credentials: Credentials,
        policy: RetryPolicy,
    ) -> Result<Self> {
        let endpoint = validate_endpoint(settings)?;
        validate_names(settings)?;
        let prefix = settings.prefix.trim_matches('/').to_owned();
        Ok(Self {
            inner: Arc::new(Inner {
                client: S3Client::new(
                    &endpoint,
                    settings.bucket.clone(),
                    settings.region.clone(),
                    credentials,
                    policy,
                ),
                prefix,
            }),
        })
    }
}

impl Inner {
    fn key(&self, location: &Path) -> String {
        if self.prefix.is_empty() {
            location.as_ref().to_owned()
        } else if location.as_ref().is_empty() {
            self.prefix.clone()
        } else {
            format!("{}/{}", self.prefix, location.as_ref())
        }
    }

    /// 列举用的 key 前缀（以 `/` 结尾，或空串表示桶根）。
    fn list_prefix(&self, prefix: Option<&Path>) -> String {
        let key = match prefix {
            Some(p) if !p.as_ref().is_empty() => self.key(p),
            _ => self.prefix.clone(),
        };
        if key.is_empty() {
            key
        } else {
            format!("{key}/")
        }
    }

    fn location(&self, key: &str) -> object_store::Result<Path> {
        let rel = if self.prefix.is_empty() {
            key
        } else {
            key.strip_prefix(&self.prefix)
                .and_then(|k| k.strip_prefix('/'))
                .ok_or_else(|| generic(format!("listed key {key:?} is outside the store prefix")))?
        };
        Path::parse(rel).map_err(Into::into)
    }

    async fn send(&self, req: &S3Request) -> object_store::Result<Reply> {
        self.client.send(req).await.map_err(transport)
    }

    fn timeout(&self) -> std::time::Duration {
        self.client.policy.request_timeout
    }
}

fn generic(message: impl Into<String>) -> object_store::Error {
    object_store::Error::Generic {
        store: STORE,
        source: message.into().into(),
    }
}

fn transport(error: TransportError) -> object_store::Error {
    generic(error.message)
}

/// 把错误状态映射为 object_store 错误。消息不含签名或凭据。
async fn status_error(
    reply: Reply,
    path: &str,
    timeout: std::time::Duration,
) -> object_store::Error {
    let status = reply.status;
    let body = reply.error_body(timeout).await;
    let detail = format!("S3 {status} {} {}", body.code, body.message);
    let source = detail.trim().to_owned().into();
    match status {
        StatusCode::NOT_FOUND => object_store::Error::NotFound {
            path: path.to_owned(),
            source,
        },
        StatusCode::PRECONDITION_FAILED => object_store::Error::Precondition {
            path: path.to_owned(),
            source,
        },
        StatusCode::NOT_MODIFIED => object_store::Error::NotModified {
            path: path.to_owned(),
            source,
        },
        StatusCode::FORBIDDEN => object_store::Error::PermissionDenied {
            path: path.to_owned(),
            source,
        },
        StatusCode::UNAUTHORIZED => object_store::Error::Unauthenticated {
            path: path.to_owned(),
            source,
        },
        _ => object_store::Error::Generic {
            store: STORE,
            source,
        },
    }
}

fn meta_from_headers(reply: &Reply, location: &Path, size: u64) -> ObjectMeta {
    let last_modified = reply
        .header("last-modified")
        .and_then(time::parse_http_date)
        .unwrap_or(UNIX_EPOCH);
    ObjectMeta {
        location: location.clone(),
        last_modified: last_modified.into(),
        size,
        e_tag: reply.header("etag").map(str::to_owned),
        version: reply.header("x-amz-version-id").map(str::to_owned),
    }
}

/// 解析 `Content-Range: bytes a-b/total`。
fn parse_content_range(value: &str) -> Option<(Range<u64>, u64)> {
    let rest = value.strip_prefix("bytes ")?;
    let (span, total) = rest.split_once('/')?;
    let (start, end) = span.split_once('-')?;
    let start: u64 = start.parse().ok()?;
    let end: u64 = end.parse().ok()?;
    let total: u64 = total.parse().ok()?;
    (start <= end && end < total).then_some((start..end + 1, total))
}

fn range_header(range: &GetRange) -> object_store::Result<String> {
    match range {
        GetRange::Bounded(r) => {
            if r.start >= r.end {
                return Err(generic(format!("invalid range {}..{}", r.start, r.end)));
            }
            Ok(format!("bytes={}-{}", r.start, r.end - 1))
        }
        GetRange::Offset(o) => Ok(format!("bytes={o}-")),
        GetRange::Suffix(n) => Ok(format!("bytes=-{n}")),
    }
}

fn payload_bytes(payload: PutPayload) -> Bytes {
    Bytes::from(payload)
}

impl Inner {
    async fn get_reply(
        &self,
        location: &Path,
        options: &GetOptions,
    ) -> object_store::Result<Reply> {
        if options.version.is_some() {
            return Err(object_store::Error::NotImplemented {
                operation: "get with version".to_owned(),
                implementer: STORE.to_owned(),
            });
        }
        let method = if options.head {
            Method::HEAD
        } else {
            Method::GET
        };
        let mut req = S3Request::new(method, Some(self.key(location)));
        if let Some(range) = &options.range
            && !options.head
        {
            req = req.header("range", range_header(range)?);
        }
        if let Some(etag) = &options.if_match {
            req = req.header("if-match", etag.clone());
        }
        if let Some(etag) = &options.if_none_match {
            req = req.header("if-none-match", etag.clone());
        }
        if let Some(t) = options.if_modified_since {
            req = req.header("if-modified-since", time::http_date(SystemTime::from(t)));
        }
        if let Some(t) = options.if_unmodified_since {
            req = req.header("if-unmodified-since", time::http_date(SystemTime::from(t)));
        }
        let reply = self.send(&req).await?;
        if reply.status == StatusCode::NOT_MODIFIED || !reply.status.is_success() {
            return Err(status_error(reply, location.as_ref(), self.timeout()).await);
        }
        Ok(reply)
    }

    /// 读取整个对象（Create 陷阱比较用）。
    async fn get_all(&self, location: &Path) -> object_store::Result<Bytes> {
        let reply = self.get_reply(location, &GetOptions::default()).await?;
        match reply.body {
            ReplyBody::Read(bytes) => Ok(bytes),
            ReplyBody::Unread(body) => body
                .collect()
                .await
                .map(|c| c.to_bytes())
                .map_err(|e| generic(format!("reading S3 object: {e}"))),
        }
    }

    async fn put(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let create = match opts.mode {
            PutMode::Overwrite => false,
            PutMode::Create => true,
            PutMode::Update(_) => {
                return Err(object_store::Error::NotImplemented {
                    operation: "put with PutMode::Update".to_owned(),
                    implementer: STORE.to_owned(),
                });
            }
        };
        if !opts.tags.encoded().is_empty() {
            return Err(object_store::Error::NotImplemented {
                operation: "put with tags".to_owned(),
                implementer: STORE.to_owned(),
            });
        }
        let body = payload_bytes(payload);
        let mut req = S3Request::new(Method::PUT, Some(self.key(location))).body(body.clone());
        if let Some(content_type) = opts.attributes.get(&Attribute::ContentType) {
            req = req.header("content-type", content_type.as_ref());
        }
        if create {
            req = req.header("if-none-match", "*");
            req.retry_conflict = true;
        }
        let reply = self.send(&req).await?;
        if reply.status.is_success() {
            return Ok(PutResult {
                e_tag: reply.header("etag").map(str::to_owned),
                version: reply.header("x-amz-version-id").map(str::to_owned),
            });
        }
        if create && reply.status == StatusCode::PRECONDITION_FAILED {
            let path = location.as_ref().to_owned();
            if !reply.prior_unknown {
                return Err(object_store::Error::AlreadyExists {
                    path,
                    source: "S3 412: object already exists".into(),
                });
            }
            // 先前尝试结果不明：读回整份字节比较（ETag 不作为相同的依据）。
            let existing = self.get_all(location).await?;
            if existing == body {
                return Ok(PutResult {
                    e_tag: None,
                    version: None,
                });
            }
            return Err(object_store::Error::AlreadyExists {
                path,
                source: "S3 412 after an unknown-outcome attempt: existing bytes differ".into(),
            });
        }
        Err(status_error(reply, location.as_ref(), self.timeout()).await)
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let reply = self
            .send(&S3Request::new(Method::DELETE, Some(self.key(location))))
            .await?;
        if reply.status.is_success() || reply.status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(status_error(reply, location.as_ref(), self.timeout()).await)
    }

    async fn list_page(
        &self,
        prefix: &str,
        delimiter: bool,
        token: Option<String>,
        start_after: Option<String>,
    ) -> object_store::Result<xml::ListPage> {
        let mut req = S3Request::new(Method::GET, None).query("list-type", "2");
        if !prefix.is_empty() {
            req = req.query("prefix", prefix);
        }
        if delimiter {
            req = req.query("delimiter", "/");
        }
        if let Some(token) = token {
            req = req.query("continuation-token", token);
        }
        if let Some(after) = start_after {
            req = req.query("start-after", after);
        }
        let reply = self.send(&req).await?;
        if !reply.status.is_success() {
            return Err(status_error(reply, prefix, self.timeout()).await);
        }
        let bytes = reply.bytes(self.timeout()).await.map_err(generic)?;
        xml::parse_list(&String::from_utf8_lossy(&bytes)).map_err(generic)
    }

    fn object_meta(&self, object: xml::ListedObject) -> object_store::Result<ObjectMeta> {
        let last_modified = time::parse_iso8601(&object.last_modified).unwrap_or(UNIX_EPOCH);
        Ok(ObjectMeta {
            location: self.location(&object.key)?,
            last_modified: last_modified.into(),
            size: object.size,
            e_tag: object.e_tag,
            version: None,
        })
    }
}

/// 流式读取对象体；每块之间超过 `idle` 未到数据即报错，避免连接停滞时永久挂起。
fn body_stream(
    body: hyper::body::Incoming,
    idle: std::time::Duration,
) -> BoxStream<'static, object_store::Result<Bytes>> {
    let data = body.into_data_stream();
    stream::unfold(Some(data), move |state| async move {
        let mut data = state?;
        match tokio::time::timeout(idle, data.next()).await {
            Ok(Some(Ok(chunk))) => Some((Ok(chunk), Some(data))),
            Ok(Some(Err(e))) => Some((Err(generic(format!("reading S3 object body: {e}"))), None)),
            Ok(None) => None,
            Err(_) => Some((Err(generic("reading S3 object body timed out")), None)),
        }
    })
    .boxed()
}

fn list_stream(
    inner: Arc<Inner>,
    prefix: String,
    start_after: Option<String>,
) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
    enum State {
        Start,
        Next(String),
        Done,
    }
    stream::try_unfold(State::Start, move |state| {
        let inner = Arc::clone(&inner);
        let prefix = prefix.clone();
        let start_after = start_after.clone();
        async move {
            let token = match state {
                State::Done => return Ok::<_, object_store::Error>(None),
                State::Start => None,
                State::Next(token) => Some(token),
            };
            let after = if token.is_none() { start_after } else { None };
            let page: xml::ListPage = inner.list_page(&prefix, false, token, after).await?;
            let next = page.next_token.map_or(State::Done, State::Next);
            let metas: Vec<object_store::Result<ObjectMeta>> = page
                .objects
                .into_iter()
                .map(|o| inner.object_meta(o))
                .collect();
            Ok(Some((stream::iter(metas), next)))
        }
    })
    .try_flatten()
    .boxed()
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(object_store::Error::NotImplemented {
            operation: "put_multipart".to_owned(),
            implementer: STORE.to_owned(),
        })
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let reply = self.inner.get_reply(location, &options).await?;
        let (range, size) = if options.head {
            let size = reply
                .header("content-length")
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| generic("S3 HEAD response without Content-Length"))?;
            (0..size, size)
        } else if reply.status == StatusCode::PARTIAL_CONTENT {
            reply
                .header("content-range")
                .and_then(parse_content_range)
                .ok_or_else(|| generic("S3 206 response without a valid Content-Range"))?
        } else if options.range.is_some() {
            return Err(generic(format!(
                "S3 returned {} instead of 206 for a range request",
                reply.status
            )));
        } else {
            let size = reply
                .header("content-length")
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| generic("S3 GET response without Content-Length"))?;
            (0..size, size)
        };
        let meta = meta_from_headers(&reply, location, size);
        let payload: BoxStream<'static, object_store::Result<Bytes>> = match reply.body {
            _ if options.head => stream::empty().boxed(),
            ReplyBody::Read(bytes) => stream::once(async move { Ok(bytes) }).boxed(),
            ReplyBody::Unread(body) => body_stream(body, self.inner.timeout()),
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(payload),
            meta,
            range,
            attributes: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let inner = Arc::clone(&self.inner);
        locations
            .map(move |location| {
                let inner = Arc::clone(&inner);
                async move {
                    let location = location?;
                    inner.delete(&location).await?;
                    Ok(location)
                }
            })
            .buffered(8)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let key_prefix = self.inner.list_prefix(prefix);
        list_stream(Arc::clone(&self.inner), key_prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let key_prefix = self.inner.list_prefix(prefix);
        let after = self.inner.key(offset);
        list_stream(Arc::clone(&self.inner), key_prefix, Some(after))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let key_prefix = self.inner.list_prefix(prefix);
        let mut token = None;
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
        };
        loop {
            let page = self.inner.list_page(&key_prefix, true, token, None).await?;
            for common in page.common_prefixes {
                let trimmed = common.trim_end_matches('/');
                result.common_prefixes.push(self.inner.location(trimmed)?);
            }
            for object in page.objects {
                result.objects.push(self.inner.object_meta(object)?);
            }
            match page.next_token {
                Some(next) => token = Some(next),
                None => return Ok(result),
            }
        }
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        if !matches!(options.mode, CopyMode::Overwrite) {
            return Err(object_store::Error::NotImplemented {
                operation: "copy with CopyMode::Create".to_owned(),
                implementer: STORE.to_owned(),
            });
        }
        let source = format!(
            "/{}/{}",
            self.inner.client.bucket(),
            sigv4::uri_encode(&self.inner.key(from), true)
        );
        let req = S3Request::new(Method::PUT, Some(self.inner.key(to)))
            .header("x-amz-copy-source", source);
        let reply = self.inner.send(&req).await?;
        if !reply.status.is_success() {
            return Err(status_error(reply, from.as_ref(), self.inner.timeout()).await);
        }
        // CopyObject 的 200 响应体也可能是 <Error>。
        let bytes = reply.bytes(self.inner.timeout()).await.map_err(generic)?;
        if let Some(error) = xml::parse_error(&String::from_utf8_lossy(&bytes)) {
            return Err(generic(format!(
                "S3 copy failed: {} {}",
                error.code, error.message
            )));
        }
        Ok(())
    }
}
