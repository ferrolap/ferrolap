//! Minimal path-style S3 stand-in for Iceberg M9-2A tests (no signature verification).
//!
//! Serves GET/PUT/HEAD/ListObjectsV2 on \`127.0.0.1:0\` so default \`cargo test\` does
//! not depend on an external MinIO process.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

#[derive(Clone, Default)]
struct State {
    bucket: String,
    objects: BTreeMap<String, Bytes>,
    get_count: Arc<AtomicU64>,
    get_keys: Arc<Mutex<Vec<String>>>,
}

/// In-process S3-compatible HTTP server for tests.
#[derive(Clone)]
pub struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<State>>,
}

impl FakeS3 {
    /// Bind a loopback listener and serve requests in the background.
    pub async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
            get_count: Arc::new(AtomicU64::new(0)),
            get_keys: Arc::new(Mutex::new(Vec::new())),
        }));
        let fake = Self {
            addr,
            state: Arc::clone(&state),
        };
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
                        async move { Ok::<_, Infallible>(server.handle(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        fake
    }

    /// \`http://127.0.0.1:port\` endpoint.
    /// Bind a loopback TLS listener with pre-generated PEM cert/key and serve requests in the background.
    pub async fn start_https(bucket: &str, cert_pem: &[u8], key_pem: &[u8]) -> Self {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};

        let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_slice(key_pem).unwrap();
        #[allow(deprecated)] // M9-8A mandates ring backend without aws-lc-rs.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls_cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
            get_count: Arc::new(AtomicU64::new(0)),
            get_keys: Arc::new(Mutex::new(Vec::new())),
        }));
        let fake = Self {
            addr,
            state: Arc::clone(&state),
        };
        let server = fake.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let server = server.clone();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls_stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let service = service_fn(move |req| {
                        let server = server.clone();
                        async move { Ok::<_, Infallible>(server.handle(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(tls_stream), service)
                        .await;
                });
            }
        });
        fake
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// https://127.0.0.1:port endpoint.
    pub fn https_endpoint(&self) -> String {
        format!("https://{}", self.addr)
    }

    /// Insert an object without going through HTTP.
    pub fn put_object(&self, key: &str, body: impl Into<Bytes>) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(key.to_owned(), body.into());
    }

    /// Return a cloned object body when present.
    pub fn get_object(&self, key: &str) -> Option<Bytes> {
        self.state.lock().unwrap().objects.get(key).cloned()
    }

    /// Number of HTTP GET object reads served so far.
    pub fn get_count(&self) -> u64 {
        self.state.lock().unwrap().get_count.load(Ordering::SeqCst)
    }

    /// Keys fetched via HTTP GET (in order).
    pub fn get_keys(&self) -> Vec<String> {
        self.state.lock().unwrap().get_keys.lock().unwrap().clone()
    }

    /// Reset GET counters.
    pub fn reset_get_counters(&self) {
        let state = self.state.lock().unwrap();
        state.get_count.store(0, Ordering::SeqCst);
        state.get_keys.lock().unwrap().clear();
    }

    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let (parts, body) = req.into_parts();
        let body = body
            .collect()
            .await
            .map(|c| c.to_bytes())
            .unwrap_or_default();
        let method = parts.method.clone();
        let path = parts.uri.path().to_owned();
        let query = parts.uri.query().unwrap_or("").to_owned();
        let bucket = self.state.lock().unwrap().bucket.clone();
        let prefix = format!("/{bucket}/");
        let key = if path == format!("/{bucket}") || path == prefix.trim_end_matches('/') {
            String::new()
        } else if let Some(rest) = path.strip_prefix(&prefix) {
            percent_decode(rest)
        } else {
            return error(StatusCode::NOT_FOUND, "NoSuchBucket");
        };

        if query.contains("list-type=2") || (method == Method::GET && query.contains("prefix=")) {
            return self.list(&query);
        }

        match method {
            Method::PUT => {
                self.state.lock().unwrap().objects.insert(key, body);
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            Method::HEAD => {
                let objects = self.state.lock().unwrap();
                match objects.objects.get(&key) {
                    Some(bytes) => Response::builder()
                        .status(StatusCode::OK)
                        .header("content-length", bytes.len().to_string())
                        .header("etag", "\"fake\"")
                        .body(Full::new(Bytes::new()))
                        .unwrap(),
                    None => error(StatusCode::NOT_FOUND, "NoSuchKey"),
                }
            }
            Method::GET => {
                let objects = self.state.lock().unwrap();
                match objects.objects.get(&key) {
                    Some(bytes) => {
                        objects.get_count.fetch_add(1, Ordering::SeqCst);
                        objects.get_keys.lock().unwrap().push(key.clone());
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-length", bytes.len().to_string())
                            .header("etag", "\"fake\"")
                            .body(Full::new(bytes.clone()))
                            .unwrap()
                    }
                    None => error(StatusCode::NOT_FOUND, "NoSuchKey"),
                }
            }
            Method::DELETE => {
                self.state.lock().unwrap().objects.remove(&key);
                Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
            _ => error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed"),
        }
    }

    fn list(&self, query: &str) -> Response<Full<Bytes>> {
        let mut prefix = String::new();
        let mut delimiter = String::new();
        for part in query.split('&') {
            if let Some(v) = part.strip_prefix("prefix=") {
                prefix = percent_decode(v);
            } else if let Some(v) = part.strip_prefix("delimiter=") {
                delimiter = percent_decode(v);
            }
        }
        let objects = self.state.lock().unwrap();
        let mut contents = String::new();
        let mut common = String::new();
        let mut seen_common = std::collections::BTreeSet::new();
        for (key, body) in objects.objects.iter() {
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
            r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>{}</Name><Prefix>{prefix}</Prefix><Delimiter>{delimiter}</Delimiter><IsTruncated>false</IsTruncated>{contents}{common}</ListBucketResult>"#,
            objects.bucket
        );
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/xml")
            .body(Full::new(Bytes::from(xml)))
            .unwrap()
    }
}

fn error(status: StatusCode, code: &str) -> Response<Full<Bytes>> {
    let body = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{code}</Message></Error>"#
    );
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Full::new(Bytes::from(body)))
        .unwrap()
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
