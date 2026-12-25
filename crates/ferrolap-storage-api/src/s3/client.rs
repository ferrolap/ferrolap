//! HTTP/1.1 传输、SigV4 签名与重试（存储设计 r3.24 §4.5）。
//!
//! 重试常量是内部常量，不进配置：首次之后最多重试 10 次、总时长 3 分钟、指数
//! 退避加全抖动（初始 100ms，上限 15s）；单请求超时 30s、连接超时 5s。
//! 可重试：连接错误与超时、408/429/500/502/503/504、错误体 `SlowDown` /
//! `InternalError`；409 只在调用方声明时（Create）重试。超时、连接错误、5xx
//! 与 409 记为「结果不明」，供 Create / Complete 的判定使用。412 与非 Create 的
//! 409 一律不重试，不看错误码。
//!
//! 时限：整次调用有一个单调时钟总截止时间（3 分钟）；每次尝试的截止时间取
//! 「本次 30s」与总截止时间的较早者，覆盖响应头、错误体以及调用方声明需要完整
//! 读取的成功响应体（列举、Copy 等的 XML）。退避若会越过总截止时间则不再重试。
//! Hyper 自身对未写出请求的池连接重派已关闭，全部重试都由本层计数。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use ferrolap_common::Result as FerrolapResult;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;

use super::sigv4::{self, Credentials, SigningInput};
use super::xml::{self, S3ErrorBody};

/// XML / 错误响应体的读取上限。
pub(crate) const MAX_XML_BODY: usize = 8 * 1024 * 1024;

/// 重试与超时参数。生产只用 [`RetryPolicy::default`]；测试可缩短退避。
#[derive(Clone, Copy, Debug)]
pub(crate) struct RetryPolicy {
    pub max_retries: u32,
    pub max_elapsed: Duration,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub request_timeout: Duration,
    pub connect_timeout: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 10,
            max_elapsed: Duration::from_secs(180),
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(15),
            request_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(5),
        }
    }
}

impl RetryPolicy {
    pub(crate) fn backoff(&self, retry: u32) -> Duration {
        let exp = self
            .initial_backoff
            .saturating_mul(1u32.checked_shl(retry.min(31)).unwrap_or(u32::MAX));
        let cap = exp.min(self.max_backoff);
        // 全抖动：在 [0, cap] 内均匀取值。
        let nanos = cap.as_nanos().min(u128::from(u64::MAX)) as u64;
        Duration::from_nanos(if nanos == 0 {
            0
        } else {
            jitter() % (nanos + 1)
        })
    }
}

fn jitter() -> u64 {
    static STATE: AtomicU64 = AtomicU64::new(0);
    let seed = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = STATE.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed) ^ seed;
    // splitmix64
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// 一次逻辑请求；每次尝试都重新签名。
#[derive(Clone, Debug)]
pub(crate) struct S3Request {
    pub method: Method,
    /// 对象 key（含存储前缀，不带前导 `/`）；`None` 为桶级请求（列举）。
    pub key: Option<String>,
    pub query: Vec<(String, String)>,
    /// 额外请求头（名称小写）；全部签入。
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    /// 409 是否可重试（只对 Create）。
    pub retry_conflict: bool,
    /// 成功响应体是否在本次尝试的时限内完整读入（上限 [`MAX_XML_BODY`]）。
    /// 读取中断按传输失败处理（可重试、结果不明）；读到的 200 响应体若是
    /// `SlowDown` / `InternalError` 的 `<Error>`，同样按结果不明重试（Copy、
    /// Complete）。
    pub read_body: bool,
}

impl S3Request {
    pub(crate) fn new(method: Method, key: Option<String>) -> Self {
        Self {
            method,
            key,
            query: Vec::new(),
            headers: Vec::new(),
            body: Bytes::new(),
            retry_conflict: false,
            read_body: false,
        }
    }

    pub(crate) fn query(mut self, key: &str, value: impl Into<String>) -> Self {
        self.query.push((key.to_owned(), value.into()));
        self
    }

    /// 头值按原样发送；SigV4 规范化（折叠空白）只作用于签名副本。
    pub(crate) fn header(mut self, name: &str, value: impl AsRef<str>) -> Self {
        self.headers
            .push((name.to_ascii_lowercase(), value.as_ref().to_owned()));
        self
    }

    pub(crate) fn read_body(mut self) -> Self {
        self.read_body = true;
        self
    }

    pub(crate) fn body(mut self, body: Bytes) -> Self {
        self.body = body;
        self
    }
}

/// 响应体：成功时未读（可流式读取），错误时已读入（有上限）。
pub(crate) enum ReplyBody {
    Unread(Incoming),
    Read(Bytes),
}

/// 最终响应。`prior_unknown` 表示本次调用中此前有结果不明的尝试。
pub(crate) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: ReplyBody,
    pub prior_unknown: bool,
    /// 错误响应体读取失败的原因（状态码仍有效）。
    pub body_error: Option<String>,
    /// 产生该响应的那次尝试的截止时间；调用方继续读取未读的响应体时须遵守。
    pub deadline: Instant,
}

impl Reply {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    /// 已读入的响应体（发送时声明了 `read_body`，或错误响应）。
    pub(crate) fn read_bytes(&self) -> Result<&Bytes, String> {
        match &self.body {
            ReplyBody::Read(bytes) => Ok(bytes),
            ReplyBody::Unread(_) => Err("S3 response body was not read".to_owned()),
        }
    }

    /// 解析已读入的错误体（无法解析时 code 为空）。
    pub(crate) fn error_body(&self) -> S3ErrorBody {
        match &self.body {
            ReplyBody::Read(bytes) => {
                xml::parse_error(&String::from_utf8_lossy(bytes)).unwrap_or_default()
            }
            ReplyBody::Unread(_) => S3ErrorBody::default(),
        }
    }
}

/// 读取有上限的响应体失败的原因。
#[derive(Debug)]
pub(crate) enum ReadError {
    /// 超过上限：不可重试。
    TooLarge(String),
    /// 传输中断或超时：可重试、结果不明。
    Transport(String),
}

/// 在 `deadline` 前读完响应体，至多 `limit` 字节。
pub(crate) async fn read_limited(
    body: Incoming,
    limit: usize,
    deadline: Instant,
) -> Result<Bytes, ReadError> {
    let deadline = tokio::time::Instant::from_std(deadline);
    match tokio::time::timeout_at(deadline, Limited::new(body, limit).collect()).await {
        Ok(Ok(collected)) => Ok(collected.to_bytes()),
        Ok(Err(e)) if e.is::<http_body_util::LengthLimitError>() => Err(ReadError::TooLarge(
            format!("S3 response body exceeds {limit} bytes"),
        )),
        Ok(Err(e)) => Err(ReadError::Transport(format!(
            "reading S3 response body: {e}"
        ))),
        Err(_) => Err(ReadError::Transport(
            "reading S3 response body timed out".to_owned(),
        )),
    }
}

/// 一次尝试的结果。
enum Attempt {
    /// 请求构造失败（如非法头值）：不重试，也不是结果不明。
    Build(String),
    /// 连接失败或超时：可重试、结果不明。
    Transport(String),
    /// 签名后发现预算已耗尽：未发送。
    Expired,
    Response(Response<Incoming>),
}

/// 已知错误码映射为本地常量后才写进错误信息；未知码只给固定说明。服务端
/// 的 `<Message>` 等自由文本一律不回显，避免回显的请求头（含签名）进入错误。
pub(crate) fn known_code(code: &str) -> &'static str {
    const KNOWN: &[&str] = &[
        "AccessDenied",
        "AccountProblem",
        "AuthorizationHeaderMalformed",
        "BadDigest",
        "ConditionalRequestConflict",
        "EntityTooLarge",
        "EntityTooSmall",
        "ExpiredToken",
        "InternalError",
        "InvalidAccessKeyId",
        "InvalidArgument",
        "InvalidBucketName",
        "InvalidPart",
        "InvalidPartOrder",
        "InvalidRange",
        "InvalidRequest",
        "InvalidToken",
        "KeyTooLongError",
        "MalformedXML",
        "MethodNotAllowed",
        "MissingContentLength",
        "NoSuchBucket",
        "NoSuchKey",
        "NoSuchUpload",
        "NotImplemented",
        "OperationAborted",
        "PreconditionFailed",
        "RequestTimeTooSkewed",
        "RequestTimeout",
        "ServiceUnavailable",
        "SignatureDoesNotMatch",
        "SlowDown",
        "XAmzContentSHA256Mismatch",
    ];
    KNOWN
        .iter()
        .copied()
        .find(|known| *known == code)
        .unwrap_or("(unrecognized error code)")
}

/// 200 响应体是否为应重试的内嵌错误。
fn embedded_transient_error(body: &Bytes) -> bool {
    xml::parse_error(&String::from_utf8_lossy(body))
        .is_some_and(|e| matches!(e.code.as_str(), "SlowDown" | "InternalError"))
}

/// 传输层最终失败（重试用尽、预算耗尽、构造失败或响应体超限）。
#[derive(Debug)]
pub(crate) struct TransportError {
    pub message: String,
}

/// 已解析的 endpoint 与签名参数。
pub(crate) struct S3Client {
    http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    scheme_authority: String,
    host: String,
    bucket: String,
    region: String,
    credentials: Credentials,
    pub(crate) policy: RetryPolicy,
}

impl S3Client {
    /// `endpoint` 已校验为 `http://host[:port]` 或 `https://host[:port]`（无路径）。
    pub(crate) fn new(
        endpoint: &Uri,
        bucket: String,
        region: String,
        credentials: Credentials,
        policy: RetryPolicy,
        extra_ca_pem: Option<&[u8]>,
    ) -> FerrolapResult<Self> {
        let mut http_connector = HttpConnector::new();
        http_connector.set_connect_timeout(Some(policy.connect_timeout));
        http_connector.set_nodelay(true);
        let connector = super::tls::build_https_connector_with_http(http_connector, extra_ca_pem)?;
        let http = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(15))
            .retry_canceled_requests(false)
            .build(connector);
        let scheme = endpoint.scheme_str().unwrap_or("http");
        let host = endpoint
            .authority()
            .map(|a| a.as_str().to_owned())
            .unwrap_or_default();
        Ok(Self {
            http,
            scheme_authority: format!("{scheme}://{host}"),
            host,
            bucket,
            region,
            credentials,
            policy,
        })
    }

    pub(crate) fn bucket(&self) -> &str {
        &self.bucket
    }

    fn canonical_uri(&self, key: Option<&str>) -> String {
        match key {
            Some(key) => format!(
                "/{}/{}",
                sigv4::uri_encode(&self.bucket, false),
                sigv4::uri_encode(key, true)
            ),
            None => format!("/{}", sigv4::uri_encode(&self.bucket, false)),
        }
    }

    fn build(&self, req: &S3Request) -> Result<Request<Full<Bytes>>, String> {
        let canonical_uri = self.canonical_uri(req.key.as_deref());
        let canonical_query = sigv4::canonical_query(&req.query);
        let payload_sha256 = if req.body.is_empty() {
            sigv4::EMPTY_SHA256.to_owned()
        } else {
            sigv4::sha256_hex(&req.body)
        };
        let amz_date = super::time::amz_date(SystemTime::now());
        let mut signed = req.headers.clone();
        signed.push(("host".to_owned(), self.host.clone()));
        signed.push(("x-amz-content-sha256".to_owned(), payload_sha256.clone()));
        signed.push(("x-amz-date".to_owned(), amz_date.clone()));
        let authorization = sigv4::authorization(
            &self.credentials,
            &SigningInput {
                method: req.method.as_str(),
                canonical_uri: &canonical_uri,
                canonical_query: &canonical_query,
                headers: &signed,
                payload_sha256: &payload_sha256,
                amz_date: &amz_date,
                region: &self.region,
            },
        );
        let uri = if canonical_query.is_empty() {
            format!("{}{canonical_uri}", self.scheme_authority)
        } else {
            format!("{}{canonical_uri}?{canonical_query}", self.scheme_authority)
        };
        let mut builder = Request::builder().method(req.method.clone()).uri(uri);
        let headers = builder.headers_mut().ok_or("invalid S3 request")?;
        for (name, value) in &signed {
            headers.insert(
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| format!("invalid S3 header name {name:?}"))?,
                HeaderValue::from_str(value).map_err(|_| format!("invalid S3 header {name}"))?,
            );
        }
        let mut authorization = HeaderValue::from_str(&authorization)
            .map_err(|_| "invalid S3 authorization header".to_owned())?;
        authorization.set_sensitive(true);
        headers.insert(hyper::header::AUTHORIZATION, authorization);
        builder
            .body(Full::new(req.body.clone()))
            .map_err(|e| format!("building S3 request: {e}"))
    }

    async fn attempt(&self, req: &S3Request, deadline: Instant) -> Attempt {
        let request = match self.build(req) {
            Ok(request) => request,
            Err(message) => return Attempt::Build(message),
        };
        // 构造（签名）之后再检查一次预算：已过期则不发送。
        if Instant::now() >= deadline {
            return Attempt::Expired;
        }
        let deadline = tokio::time::Instant::from_std(deadline);
        match tokio::time::timeout_at(deadline, self.http.request(request)).await {
            Ok(Ok(response)) => Attempt::Response(response),
            Ok(Err(e)) => Attempt::Transport(format!("S3 connection error: {e}")),
            Err(_) => Attempt::Transport("S3 request timed out".to_owned()),
        }
    }

    /// 新的整次调用截止时间（3 分钟）。
    pub(crate) fn deadline(&self) -> Instant {
        Instant::now() + self.policy.max_elapsed
    }

    /// 以新的总截止时间发送，见 [`S3Client::send_until`]。
    pub(crate) async fn send(&self, req: &S3Request) -> Result<Reply, TransportError> {
        self.send_until(req, self.deadline()).await
    }

    /// 发送并按 §4.5 重试。所有尝试、退避与需要完整读取的响应体共用
    /// `deadline`；一次逻辑操作内的多个请求可传同一截止时间。HTTP 响应（含
    /// 重试用尽后的错误状态）以 [`Reply`] 返回，由调用方映射，错误状态的响应体
    /// 已读入。传输层失败用尽、预算耗尽、请求构造失败或响应体超限时返回
    /// [`TransportError`]。
    pub(crate) async fn send_until(
        &self,
        req: &S3Request,
        deadline: Instant,
    ) -> Result<Reply, TransportError> {
        let mut prior_unknown = false;
        let mut retry = 0u32;
        loop {
            // 每次尝试入口检查剩余预算（退避可能晚醒）。
            if Instant::now() >= deadline {
                return Err(budget_exhausted(retry));
            }
            let attempt_deadline = (Instant::now() + self.policy.request_timeout).min(deadline);
            let (retryable, unknown, result) = match self.attempt(req, attempt_deadline).await {
                Attempt::Build(message) => return Err(TransportError { message }),
                Attempt::Expired => return Err(budget_exhausted(retry)),
                Attempt::Transport(message) => (true, true, Err(message)),
                Attempt::Response(response) => {
                    let status = response.status();
                    let (parts, body) = response.into_parts();
                    let reply = |body, body_error| Reply {
                        status,
                        headers: parts.headers.clone(),
                        body,
                        prior_unknown,
                        body_error,
                        deadline: attempt_deadline,
                    };
                    if status.is_success() || status.is_redirection() {
                        if !req.read_body {
                            return Ok(reply(ReplyBody::Unread(body), None));
                        }
                        match read_limited(body, MAX_XML_BODY, attempt_deadline).await {
                            Ok(bytes) if embedded_transient_error(&bytes) => {
                                (true, true, Ok(reply(ReplyBody::Read(bytes), None)))
                            }
                            Ok(bytes) => return Ok(reply(ReplyBody::Read(bytes), None)),
                            Err(ReadError::TooLarge(message)) => {
                                return Err(TransportError { message });
                            }
                            Err(ReadError::Transport(message)) => (true, true, Err(message)),
                        }
                    } else {
                        let (bytes, body_error, body_broken) =
                            match read_limited(body, MAX_XML_BODY, attempt_deadline).await {
                                Ok(bytes) => (bytes, None, false),
                                // 超限：不产生传输重试，由状态码决定。
                                Err(ReadError::TooLarge(m)) => (Bytes::new(), Some(m), false),
                                // 错误体读到一半中断：按结果不明处理。
                                Err(ReadError::Transport(m)) => (Bytes::new(), Some(m), true),
                            };
                        let code = xml::parse_error(&String::from_utf8_lossy(&bytes))
                            .map(|e| e.code)
                            .unwrap_or_default();
                        let conflict = status == StatusCode::CONFLICT;
                        // 412 与 409 先判定，错误码不能绕过；其余 4xx 已有明确结果，
                        // 错误体断流不改变它们的终止语义。
                        let retryable = match status.as_u16() {
                            412 => false,
                            409 => req.retry_conflict,
                            408 | 429 | 500 | 502 | 503 | 504 => true,
                            _ => code == "SlowDown" || code == "InternalError",
                        };
                        // 本来就可重试的响应若错误体断流，按结果不明累计。
                        let unknown =
                            status.is_server_error() || conflict || (body_broken && retryable);
                        (
                            retryable,
                            unknown,
                            Ok(reply(ReplyBody::Read(bytes), body_error)),
                        )
                    }
                }
            };
            let delay = self.policy.backoff(retry);
            let exhausted = retry >= self.policy.max_retries || Instant::now() + delay >= deadline;
            if !retryable || exhausted {
                return result.map_err(|message| TransportError {
                    message: if retryable {
                        format!("{message} (after {retry} retries)")
                    } else {
                        message
                    },
                });
            }
            prior_unknown |= unknown;
            retry += 1;
            tokio::time::sleep(delay).await;
        }
    }
}

fn budget_exhausted(retry: u32) -> TransportError {
    TransportError {
        message: format!("S3 request time budget exhausted (after {retry} retries)"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_is_capped_full_jitter() {
        let policy = RetryPolicy::default();
        for retry in 0..40 {
            let d = policy.backoff(retry);
            let cap = (policy.initial_backoff * 2u32.saturating_pow(retry.min(20)))
                .min(policy.max_backoff);
            assert!(d <= cap, "retry {retry}: {d:?} > {cap:?}");
        }
        assert_eq!(policy.max_retries, 10);
        assert_eq!(policy.max_elapsed, Duration::from_secs(180));
        assert_eq!(policy.request_timeout, Duration::from_secs(30));
        assert_eq!(policy.connect_timeout, Duration::from_secs(5));
    }
}
