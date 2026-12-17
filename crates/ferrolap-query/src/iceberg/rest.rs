//! Iceberg REST Catalog HTTP client skeleton (M9-1A, hyper http/1.1 only).

use std::time::Duration;

use bytes::Bytes;
use ferrolap_common::{Error, Result};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{Method, Request, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::Value;

/// Total deadline for one REST Catalog request, including reading the body.
pub const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum REST Catalog response body accepted, in bytes (16 MiB).
pub const REST_MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum number of bytes of a non-2xx error body copied into the error message.
pub const REST_ERROR_BODY_LIMIT: usize = 512;

/// Table metadata obtained from a REST Catalog load-table response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestTableMetadata {
    /// The response carried the metadata inline.
    Inline {
        /// Serialized inline `metadata` object.
        bytes: Vec<u8>,
        /// `metadata-location`, if the response also carried one.
        location: Option<String>,
    },
    /// The response only carried `metadata-location`; the caller must validate it
    /// against the warehouse sandbox before reading the file.
    Location {
        /// Server-provided `metadata-location` (untrusted).
        location: String,
    },
}

/// Read-only Iceberg REST Catalog client (list namespaces / tables / load table).
pub struct IcebergRestClient {
    http: Client<HttpConnector, Full<Bytes>>,
    base: String,
    /// Bearer token; never printed via Debug.
    token: Option<String>,
    timeout: Duration,
    max_body_bytes: usize,
}

impl std::fmt::Debug for IcebergRestClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergRestClient")
            .field("base", &self.base)
            .field("token", &self.token.as_ref().map(|_| "***"))
            .field("timeout", &self.timeout)
            .field("max_body_bytes", &self.max_body_bytes)
            .finish_non_exhaustive()
    }
}

impl IcebergRestClient {
    /// Create a client for an HTTP (non-TLS) REST Catalog base URI.
    pub fn new(base_uri: &str) -> Result<Self> {
        Self::new_with_token(base_uri, None)
    }

    /// Create a client with an optional Bearer token (M9-2C §4.1).
    ///
    /// `token` must not contain CR/LF. The value is never written into error
    /// messages or `Debug` output.
    pub fn new_with_token(base_uri: &str, token: Option<&str>) -> Result<Self> {
        // Reject CR / LF before anything else so a crafted URI cannot inject
        // request lines or headers.
        if base_uri.contains('\r') || base_uri.contains('\n') {
            return Err(Error::invalid_argument(
                "Iceberg REST Catalog URI must not contain CR or LF",
            ));
        }
        ferrolap_catalog::validate_iceberg_rest_uri(base_uri)?;
        let token = match token {
            None => None,
            Some(value) => {
                if value.contains('\r') || value.contains('\n') {
                    return Err(Error::invalid_argument(
                        "Iceberg REST Catalog token must not contain CR or LF",
                    ));
                }
                if value.trim().is_empty() {
                    return Err(Error::invalid_argument(
                        "Iceberg REST Catalog token must not be empty",
                    ));
                }
                Some(value.to_owned())
            }
        };
        let base = base_uri.trim_end_matches('/').to_owned();
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(5)));
        let http = Client::builder(TokioExecutor::new()).build(connector);
        Ok(Self {
            http,
            base,
            token,
            timeout: REST_REQUEST_TIMEOUT,
            max_body_bytes: REST_MAX_BODY_BYTES,
        })
    }

    /// Configured base URI without a trailing slash.
    pub fn base_uri(&self) -> &str {
        &self.base
    }

    /// Override the request deadline and the response body limit (tests).
    #[cfg(test)]
    fn with_limits(mut self, timeout: Duration, max_body_bytes: usize) -> Self {
        self.timeout = timeout;
        self.max_body_bytes = max_body_bytes;
        self
    }

    /// GET .../namespaces
    pub async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let resp = self.get_json("/namespaces").await?;
        let namespaces = resp
            .get("namespaces")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::invalid_argument("REST Catalog response missing namespaces"))?;
        namespaces
            .iter()
            .map(|ns| {
                ns.as_array()
                    .ok_or_else(|| {
                        Error::invalid_argument("REST Catalog namespace must be an array")
                    })?
                    .iter()
                    .map(|part| {
                        part.as_str().map(str::to_owned).ok_or_else(|| {
                            Error::invalid_argument("REST Catalog namespace part must be a string")
                        })
                    })
                    .collect()
            })
            .collect()
    }

    /// GET .../namespaces/{ns}/tables
    pub async fn list_tables(&self, namespace: &[String]) -> Result<Vec<String>> {
        let joined = namespace
            .iter()
            .map(|part| percent_encode(part))
            .collect::<Vec<_>>()
            .join("%1F");
        let path = format!("/namespaces/{joined}/tables");
        let resp = self.get_json(&path).await?;
        let identifiers = resp
            .get("identifiers")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::invalid_argument("REST Catalog response missing identifiers"))?;
        identifiers
            .iter()
            .map(|id| {
                id.get("name")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| Error::invalid_argument("REST Catalog identifier missing name"))
            })
            .collect()
    }

    /// GET .../namespaces/{ns}/tables/{table}
    pub async fn load_table(&self, namespace: &[String], table: &str) -> Result<Value> {
        let joined = namespace
            .iter()
            .map(|part| percent_encode(part))
            .collect::<Vec<_>>()
            .join("%1F");
        let path = format!("/namespaces/{joined}/tables/{}", percent_encode(table));
        self.get_json(&path).await
    }

    /// Load the table metadata from the REST Catalog without touching the local
    /// filesystem.
    ///
    /// Returns the inline `metadata` object when present; otherwise returns the
    /// `metadata-location` so the caller can validate it against the configured
    /// warehouse sandbox before reading it.
    pub async fn load_table_metadata(
        &self,
        namespace: &[String],
        table: &str,
    ) -> Result<RestTableMetadata> {
        let loaded = self.load_table(namespace, table).await?;
        let location = loaded
            .get("metadata-location")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(metadata) = loaded.get("metadata").filter(|value| value.is_object()) {
            let bytes = serde_json::to_vec(metadata).map_err(|error| {
                Error::invalid_argument(format!("invalid REST Catalog metadata: {error}"))
            })?;
            return Ok(RestTableMetadata::Inline { bytes, location });
        }
        let location = location.ok_or_else(|| {
            Error::invalid_argument(
                "Iceberg REST load_table response missing metadata and metadata-location",
            )
        })?;
        Ok(RestTableMetadata::Location { location })
    }

    async fn get_json(&self, path: &str) -> Result<Value> {
        // One deadline covers connect, request, response headers and body read.
        match tokio::time::timeout(self.timeout, self.get_json_inner(path)).await {
            Ok(result) => result,
            Err(_) => Err(Error::internal(format!(
                "REST Catalog request timed out after {} ms",
                self.timeout.as_millis()
            ))),
        }
    }

    async fn get_json_inner(&self, path: &str) -> Result<Value> {
        let uri: Uri = format!("{}{path}", self.base)
            .parse()
            .map_err(|error| Error::invalid_argument(format!("invalid REST URI: {error}")))?;
        let mut builder = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(hyper::header::ACCEPT, "application/json");
        if let Some(token) = self.token.as_deref() {
            // Bearer value was validated to exclude CR/LF at construction.
            builder = builder.header(hyper::header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = builder
            .body(Full::new(Bytes::new()))
            .map_err(|error| Error::internal(format!("build REST request: {error}")))?;
        let response =
            self.http.request(request).await.map_err(|error| {
                Error::internal(format!("REST Catalog request failed: {error}"))
            })?;
        let status = response.status();
        // Cap the response body so a huge or endless response cannot exhaust memory.
        let body = Limited::new(response.into_body(), self.max_body_bytes)
            .collect()
            .await
            .map_err(|error| {
                if error.downcast_ref::<LengthLimitError>().is_some() {
                    Error::invalid_argument(format!(
                        "REST Catalog response body exceeds {} bytes",
                        self.max_body_bytes
                    ))
                } else {
                    Error::internal(format!("REST Catalog body: {error}"))
                }
            })?
            .to_bytes();
        if !status.is_success() {
            return Err(Error::internal(format!(
                "REST Catalog HTTP {status}: {}",
                truncate_error_body(&body)
            )));
        }
        serde_json::from_slice(&body)
            .map_err(|error| Error::invalid_argument(format!("invalid REST Catalog JSON: {error}")))
    }
}

/// Render a non-2xx response body for an error message, truncated to
/// [`REST_ERROR_BODY_LIMIT`] bytes on a UTF-8 boundary.
fn truncate_error_body(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    if text.len() <= REST_ERROR_BODY_LIMIT {
        return text.into_owned();
    }
    let mut end = REST_ERROR_BODY_LIMIT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}... (truncated, {} bytes total)",
        &text[..end],
        body.len()
    )
}

fn percent_encode(value: &str) -> String {
    let mut out = String::new();
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::net::SocketAddr;
    use std::sync::Arc;

    use http_body_util::Full;
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    async fn serve(body_for: Arc<dyn Fn(&str) -> String + Send + Sync>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let body_for = Arc::clone(&body_for);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let _ = http1::Builder::new()
                        .serve_connection(
                            io,
                            service_fn(move |req: Request<Incoming>| {
                                let body_for = Arc::clone(&body_for);
                                async move {
                                    let path = req.uri().path().to_owned();
                                    let body = body_for(&path);
                                    Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                                }
                            }),
                        )
                        .await;
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn lists_namespaces_tables_and_loads_table() {
        let addr = serve(Arc::new(|path: &str| {
            if path.ends_with("/namespaces") {
                r#"{"namespaces":[["ns"]]}"#.to_owned()
            } else if path.contains("/tables/") {
                r#"{"metadata-location":"file:///tmp/t/metadata.json","metadata":{"format-version":2}}"#.to_owned()
            } else {
                r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
            }
        }))
        .await;
        let client = IcebergRestClient::new(&format!("http://{addr}/v1")).unwrap();
        assert_eq!(
            client.list_namespaces().await.unwrap(),
            vec![vec!["ns".to_owned()]]
        );
        assert_eq!(
            client.list_tables(&["ns".to_owned()]).await.unwrap(),
            vec!["t".to_owned()]
        );
        let loaded = client.load_table(&["ns".to_owned()], "t").await.unwrap();
        assert_eq!(loaded["metadata-location"], "file:///tmp/t/metadata.json");
    }

    #[test]
    fn rejects_base_uri_with_cr_or_lf() {
        for bad in [
            "http://127.0.0.1:8181/v1\r",
            "http://127.0.0.1:8181/v1\n",
            "http://127.0.0.1:8181/\r\nv1",
            "http://127.0.0.1:8181/v1\r\nX-Injected: 1",
        ] {
            let error = IcebergRestClient::new(bad).unwrap_err();
            assert!(error.to_string().contains("CR or LF"), "{bad:?}: {error}");
        }
        assert!(IcebergRestClient::new("http://127.0.0.1:8181/v1").is_ok());
    }
    /// Minimal HTTP/1.1 server with status, body and optional delay before replying.
    async fn serve_raw(status: u16, body: Vec<u8>, delay: std::time::Duration) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let body = body.clone();
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let _ = http1::Builder::new()
                        .serve_connection(
                            io,
                            service_fn(move |_req: Request<Incoming>| {
                                let body = body.clone();
                                async move {
                                    tokio::time::sleep(delay).await;
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(status)
                                            .body(Full::new(Bytes::from(body)))
                                            .unwrap(),
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn load_table_metadata_returns_location_without_reading_local_files() {
        // The location does not exist locally: the client must not try to read it.
        let addr = serve(Arc::new(|_path: &str| {
            r#"{"metadata-location":"file:///nonexistent/m9-rest/v1.metadata.json"}"#.to_owned()
        }))
        .await;
        let client = IcebergRestClient::new(&format!("http://{addr}/v1")).unwrap();
        let loaded = client
            .load_table_metadata(&["ns".to_owned()], "t")
            .await
            .unwrap();
        assert_eq!(
            loaded,
            RestTableMetadata::Location {
                location: "file:///nonexistent/m9-rest/v1.metadata.json".to_owned()
            }
        );
    }

    #[tokio::test]
    async fn rejects_response_body_over_limit() {
        let big = format!(r#"{{"namespaces":[],"pad":"{}"}}"#, "x".repeat(4096));
        let addr = serve_raw(200, big.into_bytes(), std::time::Duration::ZERO).await;
        let client = IcebergRestClient::new(&format!("http://{addr}/v1"))
            .unwrap()
            .with_limits(Duration::from_secs(10), 1024);
        let error = client.list_namespaces().await.unwrap_err();
        assert!(error.to_string().contains("exceeds 1024 bytes"), "{error}");

        let small = serve_raw(
            200,
            br#"{"namespaces":[["ns"]]}"#.to_vec(),
            std::time::Duration::ZERO,
        )
        .await;
        let client = IcebergRestClient::new(&format!("http://{small}/v1"))
            .unwrap()
            .with_limits(Duration::from_secs(10), 1024);
        assert_eq!(
            client.list_namespaces().await.unwrap(),
            vec![vec!["ns".to_owned()]]
        );
    }

    #[tokio::test]
    async fn times_out_when_server_does_not_respond_in_time() {
        let addr = serve_raw(
            200,
            br#"{"namespaces":[]}"#.to_vec(),
            std::time::Duration::from_secs(5),
        )
        .await;
        let client = IcebergRestClient::new(&format!("http://{addr}/v1"))
            .unwrap()
            .with_limits(Duration::from_millis(200), REST_MAX_BODY_BYTES);
        let error = client.list_namespaces().await.unwrap_err();
        assert!(error.to_string().contains("timed out"), "{error}");
    }

    #[tokio::test]
    async fn truncates_non_success_error_body() {
        let body = "\u{4e2d}".repeat(2000).into_bytes();
        let total = body.len();
        let addr = serve_raw(500, body, std::time::Duration::ZERO).await;
        let client = IcebergRestClient::new(&format!("http://{addr}/v1")).unwrap();
        let error = client.list_namespaces().await.unwrap_err().to_string();
        assert!(error.contains("REST Catalog HTTP 500"), "{error}");
        assert!(
            error.contains(&format!("(truncated, {total} bytes total)")),
            "{error}"
        );
        assert!(error.len() < REST_ERROR_BODY_LIMIT + 128, "{}", error.len());

        let short = serve_raw(404, b"no such table".to_vec(), std::time::Duration::ZERO).await;
        let client = IcebergRestClient::new(&format!("http://{short}/v1")).unwrap();
        let error = client.list_namespaces().await.unwrap_err().to_string();
        assert!(
            error.contains("REST Catalog HTTP 404 Not Found: no such table"),
            "{error}"
        );
        assert!(!error.contains("truncated"), "{error}");
    }

    #[test]
    fn truncate_error_body_respects_utf8_boundaries() {
        let text = "a".repeat(REST_ERROR_BODY_LIMIT - 1) + "\u{4e2d}\u{4e2d}";
        let out = truncate_error_body(text.as_bytes());
        assert!(out.starts_with(&"a".repeat(REST_ERROR_BODY_LIMIT - 1)));
        assert!(out.contains("truncated"), "{out}");
        assert_eq!(truncate_error_body(b"short"), "short");
    }

    #[tokio::test]
    async fn bearer_token_is_sent_and_redacted_in_debug() {
        use std::sync::{Arc, Mutex};
        let seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_header = Arc::clone(&seen);
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let io = hyper_util::rt::TokioIo::new(stream);
            hyper::server::conn::http1::Builder::new()
                .serve_connection(
                    io,
                    hyper::service::service_fn(
                        move |req: hyper::Request<hyper::body::Incoming>| {
                            let seen_header = Arc::clone(&seen_header);
                            async move {
                                let auth = req
                                    .headers()
                                    .get(hyper::header::AUTHORIZATION)
                                    .and_then(|v| v.to_str().ok())
                                    .map(str::to_owned);
                                *seen_header.lock().unwrap() = auth;
                                let body =
                                    http_body_util::Full::new(Bytes::from(r#"{"namespaces":[]}"#));
                                Ok::<_, std::convert::Infallible>(hyper::Response::new(body))
                            }
                        },
                    ),
                )
                .await
                .ok();
        });
        let secret = "super-secret-token-value";
        let client =
            IcebergRestClient::new_with_token(&format!("http://{addr}/v1"), Some(secret)).unwrap();
        let debug = format!("{client:?}");
        assert!(!debug.contains(secret), "{debug}");
        assert!(debug.contains("***"), "{debug}");
        client.list_namespaces().await.unwrap();
        let auth = seen.lock().unwrap().clone();
        assert_eq!(auth.as_deref(), Some("Bearer super-secret-token-value"));
    }

    #[test]
    fn rejects_token_with_cr_or_lf() {
        let err = IcebergRestClient::new_with_token("http://127.0.0.1:9/v1", Some("bad\rtoken"))
            .unwrap_err();
        assert!(err.to_string().contains("CR or LF"), "{err}");
        assert!(!err.to_string().contains("bad"), "{err}");
    }
}
