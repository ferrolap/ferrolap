//! Iceberg REST Catalog HTTP client skeleton (M9-1A, hyper http/1.1 only).

use std::time::Duration;

use bytes::Bytes;
use ferrolap_common::{Error, ErrorKind, Result};
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::Value;

/// Read-only Iceberg REST Catalog client (list namespaces / tables / load table).
#[derive(Clone, Debug)]
pub struct IcebergRestClient {
    http: Client<HttpConnector, Full<Bytes>>,
    base: String,
}

impl IcebergRestClient {
    /// Create a client for an HTTP (non-TLS) REST Catalog base URI.
    pub fn new(base_uri: &str) -> Result<Self> {
        // Reject CR / LF before anything else so a crafted URI cannot inject
        // request lines or headers.
        if base_uri.contains('\r') || base_uri.contains('\n') {
            return Err(Error::invalid_argument(
                "Iceberg REST Catalog URI must not contain CR or LF",
            ));
        }
        let base = base_uri.trim_end_matches('/').to_owned();
        if !base.starts_with("http://") {
            return Err(Error::invalid_argument(
                "Iceberg REST Catalog URI must use http:// in M9-1A (HTTPS is out of scope)",
            ));
        }
        let mut connector = HttpConnector::new();
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(Duration::from_secs(5)));
        let http = Client::builder(TokioExecutor::new()).build(connector);
        Ok(Self { http, base })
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

    /// Load table metadata JSON bytes and the metadata-location URI.
    ///
    /// Prefers the inline `metadata` object when present; otherwise reads the
    /// `metadata-location` path from the local filesystem (`file://` or absolute).
    pub async fn load_table_metadata(
        &self,
        namespace: &[String],
        table: &str,
    ) -> Result<(Vec<u8>, Option<String>)> {
        let loaded = self.load_table(namespace, table).await?;
        let location = loaded
            .get("metadata-location")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(metadata) = loaded.get("metadata").filter(|value| value.is_object()) {
            let bytes = serde_json::to_vec(metadata).map_err(|error| {
                Error::invalid_argument(format!("invalid REST Catalog metadata: {error}"))
            })?;
            return Ok((bytes, location));
        }
        let location = location.ok_or_else(|| {
            Error::invalid_argument(
                "Iceberg REST load_table response missing metadata and metadata-location",
            )
        })?;
        let path = if let Some(rest) = location.strip_prefix("file://") {
            std::path::PathBuf::from(rest)
        } else {
            std::path::PathBuf::from(&location)
        };
        let bytes = std::fs::read(&path).map_err(|error| {
            Error::new(
                ErrorKind::TableNotFound,
                format!(
                    "Iceberg REST metadata not found at {}: {error}",
                    path.display()
                ),
            )
        })?;
        Ok((bytes, Some(location)))
    }

    async fn get_json(&self, path: &str) -> Result<Value> {
        let uri: Uri = format!("{}{path}", self.base)
            .parse()
            .map_err(|error| Error::invalid_argument(format!("invalid REST URI: {error}")))?;
        let request = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(hyper::header::ACCEPT, "application/json")
            .body(Full::new(Bytes::new()))
            .map_err(|error| Error::internal(format!("build REST request: {error}")))?;
        let response =
            self.http.request(request).await.map_err(|error| {
                Error::internal(format!("REST Catalog request failed: {error}"))
            })?;
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|error| Error::internal(format!("REST Catalog body: {error}")))?
            .to_bytes();
        if !status.is_success() {
            return Err(Error::internal(format!(
                "REST Catalog HTTP {status}: {}",
                String::from_utf8_lossy(&body)
            )));
        }
        serde_json::from_slice(&body)
            .map_err(|error| Error::invalid_argument(format!("invalid REST Catalog JSON: {error}")))
    }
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
}
