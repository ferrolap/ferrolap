//! 自研最小 S3 客户端（存储设计 r3.24 §4.1 / §4.2 / §4.5）。
//!
//! 实现 object_store 0.13.x 的 [`ObjectStore`] trait，不启用 object_store 的
//! `aws` 特性。path-style 寻址、SigV4 签名、只做 http（不带 TLS）：endpoint
//! 必须是回环地址，或显式 `allow_http = true`；`https` 返回 Unsupported。
//! 凭据只从 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 读取，不进日志。
//!
//! 支持：GET（含 Range 与条件头）、HEAD、PUT（Overwrite / Create）、DELETE、
//! ListObjectsV2（delimiter 与分页）、CopyObject（仅 Overwrite）、multipart
//! （见 `multipart` 模块）。
//!
//! `PutMode::Create` 依赖 `If-None-Match: *`。重试陷阱（§4.5）：仅当同一次调用
//! 中此前有结果不明的尝试、重试得到 412 时，读回整份对象逐字节比较，相同即
//! 成功，不同返回 `AlreadyExists`；首次即 412 直接返回 `AlreadyExists`。ETag
//! 不作为相同的依据。

mod client;
mod multipart;
mod sigv4;
mod time;
pub mod tls;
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
    Attribute, Attributes, CopyMode, CopyOptions, GetOptions, GetRange, GetResult,
    GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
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

/// 校验 endpoint：接受 `http://host[:port]` 与 `https://host[:port]`；
/// 明文 `http://` 的非回环地址须 `allow_http = true`；`https://` 不受 `allow_http` 限制。
fn validate_endpoint(settings: &S3Settings) -> Result<Uri> {
    // 按原始输入拒绝 fragment（解析后会被丢弃）。
    if settings.endpoint.contains('#') {
        return Err(Error::invalid_argument(
            "storage.s3.endpoint must not contain a fragment",
        ));
    }
    let uri: Uri = settings
        .endpoint
        .parse()
        .map_err(|e| Error::invalid_argument(format!("storage.s3.endpoint is not a URL: {e}")))?;
    let is_http = match uri.scheme_str() {
        Some("http") => true,
        Some("https") => false,
        _ => {
            return Err(Error::invalid_argument(
                "storage.s3.endpoint must start with http:// or https://",
            ));
        }
    };
    if uri.authority().is_some_and(|a| a.as_str().contains('@')) {
        return Err(Error::invalid_argument(
            "storage.s3.endpoint must not contain user information",
        ));
    }
    let host = uri
        .host()
        .ok_or_else(|| Error::invalid_argument("storage.s3.endpoint has no host"))?;
    if !matches!(uri.path(), "" | "/") || uri.query().is_some() {
        return Err(Error::invalid_argument(
            "storage.s3.endpoint must not contain a path or query (path-style addressing adds the bucket)",
        ));
    }
    if is_http {
        let bare = host.trim_start_matches('[').trim_end_matches(']');
        let loopback = bare.eq_ignore_ascii_case("localhost")
            || bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
        if !loopback && !settings.allow_http {
            return Err(Error::invalid_argument(format!(
                "storage.s3.endpoint host {host} is not a loopback address; plain http requires storage.s3.allow_http = true"
            )));
        }
    }
    Ok(uri)
}

/// 只校验参数（endpoint 与桶名、区域），不需要凭据、不发请求。
pub fn validate_settings(settings: &S3Settings) -> Result<()> {
    validate_endpoint(settings)?;
    validate_names(settings)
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
    /// 空区间的 suffix 读：HEAD 取元数据，返回 `size..size` 与空流。
    /// 非空对象上的 416 不应出现，按错误返回。
    async fn empty_suffix(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let n = match options.range {
            Some(GetRange::Suffix(n)) => n,
            _ => return Err(generic("internal: empty_suffix without a suffix range")),
        };
        let head = GetOptions {
            head: true,
            range: None,
            ..options
        };
        let result = self.get_opts(location, head).await?;
        let size = result.meta.size;
        if n != 0 && size != 0 {
            return Err(generic(format!(
                "S3 rejected suffix range {n} on an object of {size} bytes"
            )));
        }
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::empty().boxed()),
            range: size..size,
            ..result
        })
    }

    /// 启动探测（存储设计 §4.4）：在 `<prefix>/_ferrolap/probe/<uuidv7>` 上发两次带
    /// `If-None-Match: *` 的 PUT，首次须 HTTP 200、再次须 HTTP 412，随后删除探测
    /// 对象。不走 `put_opts` 的结果不明回读（那会把 412 当成成功），直接核对状态码。
    ///
    /// 任一不符或请求失败返回 Unsupported，调用方据此拒绝启动。首次写入结果不符
    /// 或不明时，按本次探测的字节确认对象归属后尽力删除，错误信息附清理结果。
    /// 错误信息只含状态码与本地说明，不回显服务端文本。
    pub async fn probe_conditional_create(&self) -> Result<()> {
        self.inner.probe_conditional_create().await
    }

    /// 校验参数并构造；不发请求。
    pub fn new(settings: &S3Settings, credentials: Credentials) -> Result<Self> {
        Self::with_policy_and_ca(settings, credentials, RetryPolicy::default(), None)
    }

    /// 校验参数并构造，额外信任指定 PEM 格式 CA 根证书（供进程内自签 HTTPS 测试使用，
    /// 始终执行完整 TLS 证书与主机名校验）。
    pub fn with_extra_ca_pem(
        settings: &S3Settings,
        credentials: Credentials,
        ca_pem: &[u8],
    ) -> Result<Self> {
        Self::with_policy_and_ca(settings, credentials, RetryPolicy::default(), Some(ca_pem))
    }

    #[cfg(test)]
    pub(crate) fn with_policy(
        settings: &S3Settings,
        credentials: Credentials,
        policy: RetryPolicy,
    ) -> Result<Self> {
        Self::with_policy_and_ca(settings, credentials, policy, None)
    }

    pub(crate) fn with_policy_and_ca(
        settings: &S3Settings,
        credentials: Credentials,
        policy: RetryPolicy,
        extra_ca_pem: Option<&[u8]>,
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
                    extra_ca_pem,
                )?,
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
                .ok_or_else(|| generic("S3 listed a key outside the store prefix"))?
        };
        // 远端返回的 key 不写进错误（可能被注入任意文本）。
        Path::parse(rel).map_err(|_| generic("S3 listed a key that is not a valid path"))
    }

    async fn send(&self, req: &S3Request) -> object_store::Result<Reply> {
        self.client.send(req).await.map_err(transport)
    }

    async fn send_until(
        &self,
        req: &S3Request,
        deadline: std::time::Instant,
    ) -> object_store::Result<Reply> {
        self.client
            .send_until(req, deadline)
            .await
            .map_err(transport)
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

/// 把错误状态映射为 object_store 错误。消息只含状态码、白名单形式的错误码和
/// 本地生成的说明；服务端的自由文本不回显（可能回显请求头与签名）。
fn status_error(reply: &Reply, path: &str) -> object_store::Error {
    let status = reply.status;
    let body = reply.error_body();
    let mut detail = format!("S3 {status}");
    if !body.code.is_empty() {
        detail.push(' ');
        detail.push_str(client::known_code(&body.code));
    }
    if reply.body_error.is_some() {
        detail.push_str(" (error body unreadable)");
    }
    let source = detail.into();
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
    // 先校验 end < total，再做加法，避免溢出。
    if start <= end && end < total {
        Some((start..end + 1, total))
    } else {
        None
    }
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

/// 支持的属性与对应的 HTTP 头。
fn attribute_header(attribute: &Attribute) -> Option<String> {
    Some(match attribute {
        Attribute::ContentDisposition => "content-disposition".to_owned(),
        Attribute::ContentEncoding => "content-encoding".to_owned(),
        Attribute::ContentLanguage => "content-language".to_owned(),
        Attribute::ContentType => "content-type".to_owned(),
        Attribute::CacheControl => "cache-control".to_owned(),
        Attribute::Metadata(key) => {
            let valid = !key.is_empty()
                && key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
            if !valid {
                return None;
            }
            format!("x-amz-meta-{}", key.to_ascii_lowercase())
        }
        _ => return None,
    })
}

/// 把属性加到请求头；不支持的属性按 trait 约定报错。
pub(crate) fn apply_attributes(
    mut req: S3Request,
    attributes: &Attributes,
) -> object_store::Result<S3Request> {
    let mut seen = std::collections::HashSet::new();
    for (attribute, value) in attributes {
        let Some(name) = attribute_header(attribute) else {
            return Err(object_store::Error::NotImplemented {
                operation: format!("put with attribute {attribute:?}"),
                implementer: STORE.to_owned(),
            });
        };
        if name == format!("x-amz-meta-{}", multipart::UPLOAD_TOKEN_META) {
            return Err(generic(format!(
                "metadata key {} is reserved",
                multipart::UPLOAD_TOKEN_META
            )));
        }
        // 大小写不同的元数据键会映射到同一个 HTTP 头：拒绝，避免静默覆盖。
        if !seen.insert(name.clone()) {
            return Err(generic(format!(
                "attributes map to the same S3 header {name}"
            )));
        }
        req = req.header(&name, value.as_ref());
    }
    Ok(req)
}

/// 从响应头恢复支持的属性。
fn attributes_from_headers(reply: &Reply) -> Attributes {
    let mut attributes = Attributes::new();
    for (attribute, name) in [
        (Attribute::ContentDisposition, "content-disposition"),
        (Attribute::ContentEncoding, "content-encoding"),
        (Attribute::ContentLanguage, "content-language"),
        (Attribute::ContentType, "content-type"),
        (Attribute::CacheControl, "cache-control"),
    ] {
        if let Some(value) = reply.header(name) {
            attributes.insert(attribute, value.to_owned().into());
        }
    }
    for (name, value) in &reply.headers {
        if let (Some(key), Ok(value)) = (name.as_str().strip_prefix("x-amz-meta-"), value.to_str())
            && key != multipart::UPLOAD_TOKEN_META
        {
            attributes.insert(
                Attribute::Metadata(key.to_owned().into()),
                value.to_owned().into(),
            );
        }
    }
    attributes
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
        // 空对象上的 suffix 范围：S3 返回 416，由调用方按空区间处理。
        if reply.status == StatusCode::RANGE_NOT_SATISFIABLE
            && matches!(options.range, Some(GetRange::Suffix(_)))
            && !options.head
        {
            return Ok(reply);
        }
        if reply.status == StatusCode::NOT_MODIFIED || !reply.status.is_success() {
            return Err(status_error(&reply, location.as_ref()));
        }
        Ok(reply)
    }

    /// 判断已有对象是否与 `expected` 字节完全相同（Create 陷阱比较用）。
    /// 只接受完整 200 响应：声明长度须等于 `expected`，在截止时间前以正常
    /// EOF 读完，读到的字节数与内容都相同才返回 `true`。
    /// 回读与触发它的 PUT 共用同一个总截止时间 `deadline`。
    async fn same_bytes(
        &self,
        location: &Path,
        expected: &Bytes,
        deadline: std::time::Instant,
    ) -> object_store::Result<bool> {
        let reply = self
            .send_until(
                &S3Request::new(Method::GET, Some(self.key(location))),
                deadline,
            )
            .await?;
        if reply.status != StatusCode::OK {
            if reply.status.is_success() {
                return Err(generic(format!(
                    "S3 returned {} for a full read-back GET",
                    reply.status
                )));
            }
            return Err(status_error(&reply, location.as_ref()));
        }
        let declared: Option<u64> = reply.header("content-length").and_then(|v| v.parse().ok());
        match declared {
            None => return Err(generic("S3 read-back GET without Content-Length")),
            Some(len) if len != expected.len() as u64 => return Ok(false),
            Some(_) => {}
        }
        let ReplyBody::Unread(body) = reply.body else {
            return Err(generic("S3 read-back body already consumed"));
        };
        // 响应体与响应头共用产生它的那次尝试的截止时间（已不晚于总截止时间）。
        let body_deadline = reply.deadline.min(deadline);
        if std::time::Instant::now() >= body_deadline {
            return Err(generic("S3 read-back GET exceeded its time limit"));
        }
        // 上限比期望多 1 字节：超出即说明对象更长。
        match client::read_limited(body, expected.len() + 1, body_deadline).await {
            Ok(bytes) => Ok(bytes == *expected),
            Err(client::ReadError::TooLarge(_)) => Ok(false),
            Err(client::ReadError::Transport(message)) => Err(generic(message)),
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
        // 标签不支持：按 trait 约定忽略。
        let body = payload_bytes(payload);
        let mut req = apply_attributes(
            S3Request::new(Method::PUT, Some(self.key(location))).body(body.clone()),
            &opts.attributes,
        )?;
        if create {
            req = req.header("if-none-match", "*");
            req.retry_conflict = true;
        }
        // Create 的 PUT 与可能的回读共用一个总截止时间。
        let deadline = self.client.deadline();
        let reply = self.send_until(&req, deadline).await?;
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
            if self.same_bytes(location, &body, deadline).await? {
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
        Err(status_error(&reply, location.as_ref()))
    }

    async fn probe_conditional_create(&self) -> Result<()> {
        let id = uuid::Uuid::now_v7();
        let location = Path::from(format!("_ferrolap/probe/{id}"));
        let first = Bytes::from(format!("ferrolap-probe-1-{id}"));
        let second = Bytes::from(format!("ferrolap-probe-2-{id}"));
        let refuse = |detail: String| {
            Error::unsupported(format!(
                "object store conditional write probe at {location} failed: {detail}"
            ))
        };
        let create = |body: Bytes| {
            S3Request::new(Method::PUT, Some(self.key(&location)))
                .body(body)
                .header("if-none-match", "*")
        };
        let unknown = |reply: &Reply| {
            if reply.prior_unknown {
                " after an unknown-outcome attempt"
            } else {
                ""
            }
        };

        let outcome = match self.send(&create(first.clone())).await {
            Ok(reply) if reply.status == StatusCode::OK => Ok(()),
            Ok(reply) => Err(format!(
                "first Create returned HTTP {}{} (expected 200)",
                reply.status.as_u16(),
                unknown(&reply)
            )),
            Err(e) => Err(format!("first Create: {e}")),
        };
        if let Err(detail) = outcome {
            let cleanup = match self.remove_if_same(&location, &first).await {
                Ok(true) => "; probe object removed".to_owned(),
                Ok(false) => "; no probe object of this attempt found".to_owned(),
                Err(e) => format!("; probe object cleanup failed: {e}"),
            };
            return Err(refuse(format!("{detail}{cleanup}")));
        }

        let outcome = match self.send(&create(second)).await {
            // 结果不明后的 412 可能是本次重试撞上了前一次已生效的覆盖写，不能
            // 证明第二次 Create 被拒绝。
            Ok(reply)
                if reply.status == StatusCode::PRECONDITION_FAILED && !reply.prior_unknown =>
            {
                Ok(())
            }
            Ok(reply) if reply.status.is_success() => Err(format!(
                "second Create on an existing object returned HTTP {} (If-None-Match ignored, expected 412)",
                reply.status.as_u16()
            )),
            Ok(reply) => Err(format!(
                "second Create returned HTTP {}{} (expected 412)",
                reply.status.as_u16(),
                unknown(&reply)
            )),
            Err(e) => Err(format!("second Create: {e}")),
        };
        // 探测 key 每次唯一，其上的对象只可能来自本次探测：无论结果都删除。
        let cleanup = self.delete(&location).await;
        match (outcome, cleanup) {
            (Ok(()), Ok(())) => Ok(()),
            (Ok(()), Err(e)) => Err(refuse(format!("deleting the probe object: {e}"))),
            (Err(detail), Ok(())) => Err(refuse(format!("{detail}; probe object removed"))),
            (Err(detail), Err(e)) => Err(refuse(format!(
                "{detail}; probe object cleanup failed: {e}"
            ))),
        }
    }

    /// 对象存在且与 `expected` 字节完全相同时删除并返回 `true`；不存在或字节
    /// 不同返回 `false`。
    async fn remove_if_same(
        &self,
        location: &Path,
        expected: &Bytes,
    ) -> object_store::Result<bool> {
        match self
            .same_bytes(location, expected, self.client.deadline())
            .await
        {
            Ok(true) => self.delete(location).await.map(|()| true),
            Ok(false) | Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e),
        }
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let reply = self
            .send(&S3Request::new(Method::DELETE, Some(self.key(location))))
            .await?;
        if reply.status.is_success() || reply.status == StatusCode::NOT_FOUND {
            return Ok(());
        }
        Err(status_error(&reply, location.as_ref()))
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
        let reply = self.send(&req.read_body()).await?;
        if !reply.status.is_success() {
            return Err(status_error(&reply, prefix));
        }
        let bytes = reply.read_bytes().map_err(generic)?;
        xml::parse_list(&String::from_utf8_lossy(bytes)).map_err(generic)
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
/// 总字节数须恰为 `expected`，否则报错（截断或多出都不当作成功）。
fn body_stream(
    body: hyper::body::Incoming,
    idle: std::time::Duration,
    expected: u64,
) -> BoxStream<'static, object_store::Result<Bytes>> {
    let data = body.into_data_stream();
    stream::unfold(Some((data, 0u64)), move |state| async move {
        let (mut data, seen) = state?;
        match tokio::time::timeout(idle, data.next()).await {
            Ok(Some(Ok(chunk))) => {
                let seen = seen + chunk.len() as u64;
                if seen > expected {
                    return Some((
                        Err(generic(format!(
                            "S3 object body longer than the expected {expected} bytes"
                        ))),
                        None,
                    ));
                }
                Some((Ok(chunk), Some((data, seen))))
            }
            Ok(Some(Err(e))) => Some((Err(generic(format!("reading S3 object body: {e}"))), None)),
            Ok(None) if seen == expected => None,
            Ok(None) => Some((
                Err(generic(format!(
                    "S3 object body ended after {seen} of {expected} bytes"
                ))),
                None,
            )),
            Err(_) => Some((Err(generic("reading S3 object body timed out")), None)),
        }
    })
    // 结束后可能被再次轮询（object_store `collect_bytes` 会这样做）。
    .fuse()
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
    // 本次遍历已出现过的续页令牌：任何重复（含交替重复）都报错，避免无限翻页。
    let seen = Arc::new(std::sync::Mutex::new(
        std::collections::HashSet::<String>::new(),
    ));
    stream::try_unfold(State::Start, move |state| {
        let seen = Arc::clone(&seen);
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
            if let Some(next) = &page.next_token
                && !seen
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(next.clone())
            {
                return Err(generic("S3 list returned a repeated continuation token"));
            }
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
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        // 标签不支持：按 trait 约定忽略。
        let upload =
            multipart::S3Multipart::initiate(Arc::clone(&self.inner), location, &opts.attributes)
                .await?;
        Ok(Box::new(upload))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        // Suffix(0) 是空区间；S3 不接受 `bytes=-0`，改用 HEAD 取元数据。
        if matches!(options.range, Some(GetRange::Suffix(0))) && !options.head {
            return self.empty_suffix(location, options).await;
        }
        let reply = self.inner.get_reply(location, &options).await?;
        if reply.status == StatusCode::RANGE_NOT_SATISFIABLE {
            // 只有 suffix 范围会到这里：空对象上的 suffix 按空区间返回。
            return self.empty_suffix(location, options).await;
        }
        let (range, size) = if options.head {
            let size = reply
                .header("content-length")
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| generic("S3 HEAD response without Content-Length"))?;
            (0..size, size)
        } else if reply.status == StatusCode::PARTIAL_CONTENT
            && matches!(options.range, Some(GetRange::Suffix(_)))
            && reply
                .header("content-range")
                .and_then(|v| v.rsplit_once('/'))
                .is_some_and(|(_, total)| total.trim() == "0")
        {
            // 部分实现对空对象上的 suffix 返回 206 与 `/0` 总长：同样按空区间处理。
            return self.empty_suffix(location, options).await;
        } else if reply.status == StatusCode::PARTIAL_CONTENT {
            let requested = options
                .range
                .as_ref()
                .ok_or_else(|| generic("S3 returned 206 for a request without a range"))?;
            let (range, total) = reply
                .header("content-range")
                .and_then(parse_content_range)
                .ok_or_else(|| generic("S3 206 response without a valid Content-Range"))?;
            let expected = requested
                .as_range(total)
                .map_err(|e| generic(format!("invalid range for object of {total} bytes: {e}")))?;
            if range != expected {
                return Err(generic(format!(
                    "S3 returned range {range:?} but {expected:?} was requested"
                )));
            }
            (range, total)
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
        let attributes = attributes_from_headers(&reply);
        let length = range.end - range.start;
        let payload: BoxStream<'static, object_store::Result<Bytes>> = match reply.body {
            _ if options.head => stream::empty().boxed(),
            ReplyBody::Read(bytes) if bytes.len() as u64 == length => {
                stream::once(async move { Ok(bytes) }).boxed()
            }
            ReplyBody::Read(_) => {
                return Err(generic("S3 response body length does not match the range"));
            }
            ReplyBody::Unread(body) => body_stream(body, self.inner.timeout(), length),
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(payload),
            meta,
            range,
            attributes,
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
        let mut seen = std::collections::HashSet::new();
        let mut token = None;
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
        };
        loop {
            let page = self.inner.list_page(&key_prefix, true, token, None).await?;
            if let Some(next) = &page.next_token
                && !seen.insert(next.clone())
            {
                return Err(generic("S3 list returned a repeated continuation token"));
            }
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
            .header("x-amz-copy-source", source)
            .read_body();
        let reply = self.inner.send(&req).await?;
        if !reply.status.is_success() {
            return Err(status_error(&reply, from.as_ref()));
        }
        // CopyObject 的 200 响应体也可能是 <Error>；只有 <CopyObjectResult> 算成功。
        let text = String::from_utf8_lossy(reply.read_bytes().map_err(generic)?).into_owned();
        if let Some(error) = xml::parse_error(&text) {
            return Err(generic(format!(
                "S3 copy failed: {}",
                client::known_code(&error.code)
            )));
        }
        if !xml::is_root(&text, "CopyObjectResult") {
            return Err(generic("S3 copy returned an unexpected response body"));
        }
        Ok(())
    }
}
