//! Iceberg REST Catalog HTTP client skeleton (M9-1A).
//!
//! \`ferrolap-query\` does not declare \`hyper\` / \`tokio\` as normal dependencies and
//! M9-1A must not change dependency pins, so this client is a small read-only
//! HTTP/1.1 GET client on \`std::net\` (http only, no TLS). It supports
//! \`Content-Length\` and \`Transfer-Encoding: chunked\` response bodies.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use ferrolap_common::{Error, ErrorKind, Result};

use super::json::{Json, parse_json};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// Read-only Iceberg REST Catalog client (list namespaces / tables / load table).
#[derive(Clone, Debug)]
pub struct IcebergRestClient {
    host: String,
    port: u16,
    prefix: String,
}

impl IcebergRestClient {
    /// Create a client for an HTTP (non-TLS) REST Catalog base URI.
    pub fn new(base_uri: &str) -> Result<Self> {
        let base = base_uri.trim_end_matches('/');
        let Some(rest) = base.strip_prefix("http://") else {
            return Err(Error::invalid_argument(
                "Iceberg REST Catalog URI must use http:// in M9-1A (HTTPS is out of scope)",
            ));
        };
        let (authority, path) = match rest.find('/') {
            Some(index) => (&rest[..index], &rest[index..]),
            None => (rest, ""),
        };
        if authority.is_empty() || authority.contains('@') {
            return Err(Error::invalid_argument(format!(
                "invalid Iceberg REST Catalog URI '{base_uri}'"
            )));
        }
        let (host, port) = if let Some(end) = authority
            .strip_prefix('[')
            .and_then(|_| authority.find(']'))
        {
            let host = &authority[1..end];
            let port = match &authority[end + 1..] {
                "" => 80,
                tail => tail
                    .strip_prefix(':')
                    .and_then(|p| p.parse::<u16>().ok())
                    .ok_or_else(|| {
                        Error::invalid_argument(format!(
                            "invalid Iceberg REST Catalog URI '{base_uri}'"
                        ))
                    })?,
            };
            (host.to_owned(), port)
        } else if let Some((host, port)) = authority.rsplit_once(':') {
            let port = port.parse::<u16>().map_err(|_| {
                Error::invalid_argument(format!("invalid Iceberg REST Catalog URI '{base_uri}'"))
            })?;
            (host.to_owned(), port)
        } else {
            (authority.to_owned(), 80)
        };
        if host.is_empty() {
            return Err(Error::invalid_argument(format!(
                "invalid Iceberg REST Catalog URI '{base_uri}'"
            )));
        }
        Ok(Self {
            host,
            port,
            prefix: path.trim_end_matches('/').to_owned(),
        })
    }

    /// GET .../namespaces
    pub async fn list_namespaces(&self) -> Result<Vec<Vec<String>>> {
        let resp = self.get_json("/namespaces").await?;
        let namespaces = resp
            .get("namespaces")
            .and_then(Json::as_array)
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
            .and_then(Json::as_array)
            .ok_or_else(|| Error::invalid_argument("REST Catalog response missing identifiers"))?;
        identifiers
            .iter()
            .map(|id| {
                id.get("name")
                    .and_then(Json::as_str)
                    .map(str::to_owned)
                    .ok_or_else(|| Error::invalid_argument("REST Catalog identifier missing name"))
            })
            .collect()
    }

    /// Load table metadata JSON bytes and the metadata-location URI.
    ///
    /// Prefers the inline `metadata` object when present; otherwise reads the
    /// `metadata-location` path from the local filesystem (`file://` or absolute).
    /// The caller confines the returned location and every file it references
    /// to the warehouse sandbox.
    pub async fn load_table_metadata(
        &self,
        namespace: &[String],
        table: &str,
    ) -> Result<(Vec<u8>, Option<String>)> {
        let loaded = self.load_table(namespace, table).await?;
        let location = loaded
            .get("metadata-location")
            .and_then(Json::as_str)
            .map(str::to_owned);
        if let Some(metadata) = loaded.get("metadata").filter(|value| value.is_object()) {
            return Ok((metadata.to_json_bytes(), location));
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

    /// GET .../namespaces/{ns}/tables/{table}
    pub async fn load_table(&self, namespace: &[String], table: &str) -> Result<Json> {
        let joined = namespace
            .iter()
            .map(|part| percent_encode(part))
            .collect::<Vec<_>>()
            .join("%1F");
        let path = format!("/namespaces/{joined}/tables/{}", percent_encode(table));
        self.get_json(&path).await
    }

    async fn get_json(&self, path: &str) -> Result<Json> {
        let client = self.clone();
        let target = format!("{}{path}", self.prefix);
        // Blocking socket I/O runs on a dedicated thread so a current-thread
        // async runtime can still drive the REST server / other tasks. Each
        // call is bounded by connect / read / write timeouts.
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("iceberg-rest-get".to_owned())
            .spawn(move || {
                let _ = sender.send(client.get(&target));
            })
            .map_err(|error| Error::internal(format!("REST Catalog request failed: {error}")))?;
        let body = ThreadResult(receiver).await??;
        parse_json(&body)
            .map_err(|error| Error::invalid_argument(format!("invalid REST Catalog JSON: {error}")))
    }

    fn get(&self, target: &str) -> Result<Vec<u8>> {
        let mut last_error = None;
        let mut stream = None;
        let addrs = (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map_err(|error| Error::internal(format!("REST Catalog resolve failed: {error}")))?;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(error) => last_error = Some(error),
            }
        }
        let mut stream = stream.ok_or_else(|| {
            Error::internal(format!(
                "REST Catalog request failed: {}",
                last_error
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "no address".to_owned())
            ))
        })?;
        let map_io = |error: std::io::Error| {
            Error::internal(format!("REST Catalog request failed: {error}"))
        };
        stream.set_read_timeout(Some(IO_TIMEOUT)).map_err(map_io)?;
        stream.set_write_timeout(Some(IO_TIMEOUT)).map_err(map_io)?;
        let host_header = if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        };
        let request = format!(
            "GET {target} HTTP/1.1\r\nHost: {host_header}\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).map_err(map_io)?;
        let mut raw = Vec::new();
        let mut buf = [0u8; 8192];
        loop {
            match stream.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    raw.extend_from_slice(&buf[..n]);
                    if raw.len() > MAX_BODY_BYTES + MAX_HEADER_BYTES {
                        return Err(Error::internal("REST Catalog response too large"));
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) => return Err(map_io(error)),
            }
        }
        parse_http_response(&raw)
    }
}

/// Future that yields to the async runtime until a helper thread reports.
struct ThreadResult<T>(std::sync::mpsc::Receiver<T>);

impl<T> std::future::Future for ThreadResult<T> {
    type Output = Result<T>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.0.try_recv() {
            Ok(value) => std::task::Poll::Ready(Ok(value)),
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => std::task::Poll::Ready(Err(
                Error::internal("REST Catalog request thread stopped unexpectedly"),
            )),
        }
    }
}

fn find_header_end(raw: &[u8]) -> Option<usize> {
    raw.windows(4).position(|w| w == b"\r\n\r\n")
}

/// Parse an HTTP/1.x response and return the decoded body of a 2xx response.
fn parse_http_response(raw: &[u8]) -> Result<Vec<u8>> {
    let header_end = find_header_end(raw)
        .ok_or_else(|| Error::internal("REST Catalog response has no header terminator"))?;
    let head = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| Error::internal("REST Catalog response headers are not UTF-8"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or_default();
    let status: u16 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .filter(|_| version.starts_with("HTTP/"))
        .ok_or_else(|| Error::internal("REST Catalog response has an invalid status line"))?;
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        if name == "content-length" {
            content_length = Some(value.parse::<usize>().map_err(|_| {
                Error::internal("REST Catalog response has an invalid Content-Length")
            })?);
        } else if name == "transfer-encoding" {
            chunked = value
                .split(',')
                .any(|encoding| encoding.trim().eq_ignore_ascii_case("chunked"));
        }
    }
    let body_bytes = &raw[header_end + 4..];
    let body = if chunked {
        decode_chunked(body_bytes)?
    } else if let Some(length) = content_length {
        if body_bytes.len() < length {
            return Err(Error::internal("REST Catalog response body is truncated"));
        }
        body_bytes[..length].to_vec()
    } else {
        body_bytes.to_vec()
    };
    if !(200..300).contains(&status) {
        return Err(Error::internal(format!(
            "REST Catalog HTTP {status}: {}",
            String::from_utf8_lossy(&body)
        )));
    }
    Ok(body)
}

fn decode_chunked(mut bytes: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = bytes
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| Error::internal("REST Catalog chunked body is truncated"))?;
        let size_text = std::str::from_utf8(&bytes[..line_end])
            .map_err(|_| Error::internal("REST Catalog chunk size is invalid"))?;
        let size_text = size_text.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size_text, 16)
            .map_err(|_| Error::internal("REST Catalog chunk size is invalid"))?;
        bytes = &bytes[line_end + 2..];
        if size == 0 {
            return Ok(out);
        }
        if size > bytes.len() || out.len() + size > MAX_BODY_BYTES {
            return Err(Error::internal("REST Catalog chunked body is truncated"));
        }
        out.extend_from_slice(&bytes[..size]);
        bytes = &bytes[size..];
        if !bytes.starts_with(b"\r\n") {
            return Err(Error::internal("REST Catalog chunk is not terminated"));
        }
        bytes = &bytes[2..];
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
    use std::net::TcpListener;
    use std::sync::Arc;

    #[derive(Clone, Copy)]
    enum Framing {
        ContentLength,
        Chunked,
    }

    type MockHandler = Arc<dyn Fn(&str) -> (u16, String) + Send + Sync>;

    /// Local mock REST Catalog: answers each connection with the body chosen by
    /// \`body_for(path)\`, framed with Content-Length or chunked encoding.
    fn serve(framing: Framing, body_for: MockHandler) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { break };
                let body_for = Arc::clone(&body_for);
                std::thread::spawn(move || {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while find_header_end(&request).is_none() {
                        match stream.read(&mut buf) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let text = String::from_utf8_lossy(&request).into_owned();
                    let path = text
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or_default()
                        .to_owned();
                    let (status, body) = body_for(&path);
                    let mut response = format!("HTTP/1.1 {status} X\r\n").into_bytes();
                    match framing {
                        Framing::ContentLength => {
                            response.extend_from_slice(
                                format!(
                                    "Content-Length: {}\r\nConnection: close\r\n\r\n",
                                    body.len()
                                )
                                .as_bytes(),
                            );
                            response.extend_from_slice(body.as_bytes());
                        }
                        Framing::Chunked => {
                            response.extend_from_slice(
                                b"Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                            );
                            let bytes = body.as_bytes();
                            let split = bytes.len() / 2;
                            for piece in [&bytes[..split], &bytes[split..]] {
                                if piece.is_empty() {
                                    continue;
                                }
                                response
                                    .extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
                                response.extend_from_slice(piece);
                                response.extend_from_slice(b"\r\n");
                            }
                            response.extend_from_slice(b"0\r\n\r\n");
                        }
                    }
                    let _ = stream.write_all(&response);
                });
            }
        });
        addr
    }

    fn routes(path: &str) -> (u16, String) {
        if path.contains("/missing/") {
            (404, r#"{"error":{"message":"no such table"}}"#.to_owned())
        } else if path.ends_with("/namespaces") {
            (200, r#"{"namespaces":[["ns"]]}"#.to_owned())
        } else if path.contains("/tables/") {
            (
                200,
                r#"{"metadata-location":"file:///tmp/t/metadata.json","metadata":{"format-version":2}}"#
                    .to_owned(),
            )
        } else {
            (
                200,
                r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned(),
            )
        }
    }

    async fn check(framing: Framing) {
        let addr = serve(framing, Arc::new(routes));
        let client = IcebergRestClient::new(&format!("http://{addr}/v1/")).unwrap();
        assert_eq!(
            client.list_namespaces().await.unwrap(),
            vec![vec!["ns".to_owned()]]
        );
        assert_eq!(
            client.list_tables(&["ns".to_owned()]).await.unwrap(),
            vec!["t".to_owned()]
        );
        let loaded = client.load_table(&["ns".to_owned()], "t").await.unwrap();
        assert_eq!(
            loaded.get("metadata-location").and_then(Json::as_str),
            Some("file:///tmp/t/metadata.json")
        );
        let error = client
            .load_table(&["missing".to_owned()], "t")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("HTTP 404"), "{error}");
    }

    #[tokio::test]
    async fn lists_namespaces_tables_and_loads_table_with_content_length() {
        check(Framing::ContentLength).await;
    }

    #[tokio::test]
    async fn lists_namespaces_tables_and_loads_table_with_chunked_body() {
        check(Framing::Chunked).await;
    }

    #[test]
    fn rejects_non_http_or_malformed_base_uri() {
        assert!(IcebergRestClient::new("https://example:8181/v1").is_err());
        assert!(IcebergRestClient::new("http:///v1").is_err());
        assert!(IcebergRestClient::new("http://host:notaport").is_err());
        let client = IcebergRestClient::new("http://[::1]:8181/v1").unwrap();
        assert_eq!(client.host, "::1");
        assert_eq!(client.port, 8181);
    }
}
