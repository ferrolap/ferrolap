//! HTTP/1.1 传输、SigV4 签名与重试（存储设计 r3.24 §4.5）。
//!
//! 重试常量是内部常量，不进配置：首次之后最多重试 10 次、总时长 3 分钟、指数
//! 退避加全抖动（初始 100ms，上限 15s）；单请求超时 30s、连接超时 5s。
//! 可重试：连接错误与超时、408/429/500/502/503/504、错误体 `SlowDown` /
//! `InternalError`；409 只在调用方声明时（Create）重试。超时、连接错误、5xx
//! 与 409 记为「结果不明」，供 Create / Complete 的判定使用。

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::header::{HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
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
    fn backoff(&self, retry: u32) -> Duration {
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
        }
    }

    pub(crate) fn query(mut self, key: &str, value: impl Into<String>) -> Self {
        self.query.push((key.to_owned(), value.into()));
        self
    }

    pub(crate) fn header(mut self, name: &str, value: impl Into<String>) -> Self {
        self.headers.push((name.to_ascii_lowercase(), value.into()));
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
}

impl Reply {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }

    /// 读取整个响应体（上限 [`MAX_XML_BODY`]）。
    pub(crate) async fn bytes(self, timeout: Duration) -> Result<Bytes, String> {
        match self.body {
            ReplyBody::Read(bytes) => Ok(bytes),
            ReplyBody::Unread(body) => read_limited(body, timeout).await,
        }
    }

    /// 读取并解析错误体（无法解析时 code 为空）。
    pub(crate) async fn error_body(self, timeout: Duration) -> S3ErrorBody {
        match self.bytes(timeout).await {
            Ok(bytes) => xml::parse_error(&String::from_utf8_lossy(&bytes)).unwrap_or_default(),
            Err(_) => S3ErrorBody::default(),
        }
    }
}

async fn read_limited(body: Incoming, timeout: Duration) -> Result<Bytes, String> {
    match tokio::time::timeout(timeout, Limited::new(body, MAX_XML_BODY).collect()).await {
        Ok(Ok(collected)) => Ok(collected.to_bytes()),
        Ok(Err(e)) => Err(format!("reading S3 response body: {e}")),
        Err(_) => Err("reading S3 response body timed out".to_owned()),
    }
}

/// 传输层最终失败（重试用尽或不可重试）。
#[derive(Debug)]
pub(crate) struct TransportError {
    pub message: String,
}

/// 已解析的 endpoint 与签名参数。
pub(crate) struct S3Client {
    http: Client<HttpConnector, Full<Bytes>>,
    scheme_authority: String,
    host: String,
    bucket: String,
    region: String,
    credentials: Credentials,
    pub(crate) policy: RetryPolicy,
}

impl S3Client {
    /// `endpoint` 已校验为 `http://host[:port]`（无路径）。
    pub(crate) fn new(
        endpoint: &Uri,
        bucket: String,
        region: String,
        credentials: Credentials,
        policy: RetryPolicy,
    ) -> Self {
        let mut connector = HttpConnector::new();
        connector.set_connect_timeout(Some(policy.connect_timeout));
        connector.set_nodelay(true);
        let http = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(15))
            .build(connector);
        let host = endpoint
            .authority()
            .map(|a| a.as_str().to_owned())
            .unwrap_or_default();
        Self {
            http,
            scheme_authority: format!("http://{host}"),
            host,
            bucket,
            region,
            credentials,
            policy,
        }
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
        for (name, value) in signed
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .chain(std::iter::once(("authorization", authorization.as_str())))
        {
            headers.insert(
                HeaderName::from_bytes(name.as_bytes()).map_err(|e| e.to_string())?,
                HeaderValue::from_str(value).map_err(|e| format!("invalid header {name}: {e}"))?,
            );
        }
        builder
            .body(Full::new(req.body.clone()))
            .map_err(|e| format!("building S3 request: {e}"))
    }

    async fn attempt(&self, req: &S3Request) -> Result<Response<Incoming>, String> {
        let request = self.build(req)?;
        match tokio::time::timeout(self.policy.request_timeout, self.http.request(request)).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(e)) => Err(format!("S3 connection error: {e}")),
            Err(_) => Err("S3 request timed out".to_owned()),
        }
    }

    /// 发送并按 §4.5 重试。HTTP 响应（含重试用尽后的错误状态）以 [`Reply`]
    /// 返回，由调用方映射；只有传输层失败用尽时返回 [`TransportError`]。
    pub(crate) async fn send(&self, req: &S3Request) -> Result<Reply, TransportError> {
        let start = Instant::now();
        let mut prior_unknown = false;
        let mut retry = 0u32;
        loop {
            let outcome = self.attempt(req).await;
            let (retryable, unknown, result) = match outcome {
                Err(message) => (true, true, Err(message)),
                Ok(response) => {
                    let status = response.status();
                    let (parts, body) = response.into_parts();
                    if status.is_success() || status.is_redirection() {
                        return Ok(Reply {
                            status,
                            headers: parts.headers,
                            body: ReplyBody::Unread(body),
                            prior_unknown,
                        });
                    }
                    let bytes = read_limited(body, self.policy.request_timeout)
                        .await
                        .unwrap_or_default();
                    let code = xml::parse_error(&String::from_utf8_lossy(&bytes))
                        .map(|e| e.code)
                        .unwrap_or_default();
                    let conflict = status == StatusCode::CONFLICT;
                    let retryable = matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504)
                        || code == "SlowDown"
                        || code == "InternalError"
                        || (conflict && req.retry_conflict);
                    let unknown = status.is_server_error() || conflict;
                    (
                        retryable,
                        unknown,
                        Ok(Reply {
                            status,
                            headers: parts.headers,
                            body: ReplyBody::Read(bytes),
                            prior_unknown,
                        }),
                    )
                }
            };
            let delay = self.policy.backoff(retry);
            let exhausted = retry >= self.policy.max_retries
                || start.elapsed() + delay > self.policy.max_elapsed;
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
