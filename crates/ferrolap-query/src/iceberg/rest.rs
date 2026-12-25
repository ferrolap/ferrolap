//! Iceberg REST Catalog HTTP/HTTPS client with Bearer token, OAuth2 `client_credentials`, and /v1/config prefix discovery (M9-1A / M9-8A / M9-9A).

use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::error::Error as StdError;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use ferrolap_common::{Error, ErrorKind, Result};
use ferrolap_storage_api::s3::tls::build_https_connector_h1_h2;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{Method, Request, StatusCode, Uri};
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde_json::Value;
use tokio::sync::{Mutex, OnceCell};

/// Total deadline for one REST Catalog request, including reading the body.
pub const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum REST Catalog response body accepted, in bytes (16 MiB).
pub const REST_MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum number of bytes of a non-2xx error body copied into the error message.
pub const REST_ERROR_BODY_LIMIT: usize = 512;
/// Default OAuth2 token lifetime when the token endpoint omits `expires_in` (seconds).
const DEFAULT_OAUTH2_EXPIRES_IN_SECS: u64 = 300;
/// Maximum OAuth2 token refresh margin before expiry (seconds).
const MAX_OAUTH2_REFRESH_MARGIN_SECS: u64 = 60;
/// Default OAuth2 scope per Iceberg REST specification.
const DEFAULT_OAUTH2_SCOPE: &str = "catalog";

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

struct CachedToken {
    access_token: String,
    expires_at: Instant,
    refresh_margin: Duration,
}

impl CachedToken {
    fn is_valid(&self, now: Instant) -> bool {
        now + self.refresh_margin < self.expires_at
    }
}

/// Manages OAuth2 `client_credentials` token acquisition, caching, and single-flight refresh.
pub struct OAuth2TokenManager {
    http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    token_uri: String,
    client_id: Option<String>,
    client_secret: String,
    scope: String,
    timeout: Duration,
    max_body_bytes: usize,
    cache: Mutex<Option<CachedToken>>,
}

impl std::fmt::Debug for OAuth2TokenManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuth2TokenManager")
            .field("token_uri", &self.token_uri)
            .field("client_id", &self.client_id.as_ref().map(|_| "***"))
            .field("client_secret", &"***")
            .field("scope", &self.scope)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl OAuth2TokenManager {
    fn new(
        http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
        base_uri: &str,
        credential: &str,
        oauth2_server_uri: Option<&str>,
        scope: Option<&str>,
        timeout: Duration,
        max_body_bytes: usize,
    ) -> Result<Self> {
        let (client_id, client_secret) = parse_credential(credential)?;
        let token_uri = match oauth2_server_uri {
            Some(uri) => {
                if uri.contains('\r') || uri.contains('\n') {
                    return Err(Error::invalid_argument(
                        "Iceberg REST Catalog oauth2-server-uri must not contain CR or LF",
                    ));
                }
                ferrolap_catalog::validate_iceberg_rest_uri(uri)?;
                uri.trim().to_owned()
            }
            None => default_oauth2_token_uri(base_uri),
        };
        let scope = match scope {
            Some(value) => {
                if value.contains('\r') || value.contains('\n') {
                    return Err(Error::invalid_argument(
                        "Iceberg REST Catalog scope must not contain CR or LF",
                    ));
                }
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    return Err(Error::invalid_argument(
                        "Iceberg REST Catalog scope must not be empty",
                    ));
                }
                trimmed.to_owned()
            }
            None => DEFAULT_OAUTH2_SCOPE.to_owned(),
        };
        Ok(Self {
            http,
            token_uri,
            client_id,
            client_secret,
            scope,
            timeout,
            max_body_bytes,
            cache: Mutex::new(None),
        })
    }

    async fn get_token(&self) -> Result<String> {
        let mut guard = self.cache.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.is_valid(Instant::now())
        {
            return Ok(cached.access_token.clone());
        }
        self.fetch_and_store_locked(&mut guard).await
    }

    /// Invalidate `failed_token` (if still current) and fetch a fresh token once.
    async fn force_refresh(&self, failed_token: &str) -> Result<String> {
        let mut guard = self.cache.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.access_token != failed_token
            && cached.is_valid(Instant::now())
        {
            return Ok(cached.access_token.clone());
        }
        *guard = None;
        self.fetch_and_store_locked(&mut guard).await
    }

    async fn fetch_and_store_locked(&self, guard: &mut Option<CachedToken>) -> Result<String> {
        let form_body =
            build_oauth2_form_body(self.client_id.as_deref(), &self.client_secret, &self.scope);
        let uri: Uri = self.token_uri.parse().map_err(|error| {
            Error::invalid_argument(format!("invalid OAuth2 server URI: {error}"))
        })?;
        let request = Request::builder()
            .method(Method::POST)
            .uri(uri)
            .header(
                hyper::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .header(hyper::header::ACCEPT, "application/json")
            .body(Full::new(Bytes::from(form_body)))
            .map_err(|error| Error::internal(format!("build OAuth2 token request: {error}")))?;

        let response = match tokio::time::timeout(self.timeout, self.http.request(request)).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(error)) => {
                return Err(Error::internal(format!(
                    "REST Catalog OAuth2 token request failed (TLS/transport): {}",
                    format_error_chain(&error)
                )));
            }
            Err(_) => {
                return Err(Error::new(
                    ErrorKind::Timeout,
                    format!(
                        "REST Catalog OAuth2 token request timed out after {} ms",
                        self.timeout.as_millis()
                    ),
                ));
            }
        };

        let status = response.status();
        let body = match tokio::time::timeout(
            self.timeout,
            Limited::new(response.into_body(), self.max_body_bytes).collect(),
        )
        .await
        {
            Ok(Ok(collected)) => collected.to_bytes(),
            Ok(Err(error)) => {
                if error.downcast_ref::<LengthLimitError>().is_some() {
                    return Err(Error::invalid_argument(format!(
                        "REST Catalog OAuth2 response body exceeds {} bytes",
                        self.max_body_bytes
                    )));
                }
                return Err(Error::internal(format!(
                    "REST Catalog OAuth2 response body failed: {error}"
                )));
            }
            Err(_) => {
                return Err(Error::new(
                    ErrorKind::Timeout,
                    format!(
                        "REST Catalog OAuth2 response body timed out after {} ms",
                        self.timeout.as_millis()
                    ),
                ));
            }
        };

        if matches!(
            status,
            StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ) {
            // Never echo response body or secrets into AccessDenied error messages.
            return Err(Error::new(
                ErrorKind::AccessDenied,
                format!("REST Catalog OAuth2 token request rejected with HTTP {status}"),
            ));
        }
        if !status.is_success() {
            return Err(Error::internal(format!(
                "REST Catalog OAuth2 token endpoint returned HTTP {status}"
            )));
        }

        let json: Value = serde_json::from_slice(&body).map_err(|error| {
            Error::internal(format!(
                "invalid REST Catalog OAuth2 token response JSON: {error}"
            ))
        })?;
        let access_token = json
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|t| !t.trim().is_empty())
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::AccessDenied,
                    "REST Catalog OAuth2 token response missing non-empty access_token",
                )
            })?;
        if access_token.contains('\r') || access_token.contains('\n') {
            return Err(Error::new(
                ErrorKind::AccessDenied,
                "REST Catalog OAuth2 access_token contains invalid CR or LF characters",
            ));
        }
        let token_type = json
            .get("token_type")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::AccessDenied,
                    "REST Catalog OAuth2 token response missing token_type",
                )
            })?;
        if !token_type.eq_ignore_ascii_case("bearer") {
            return Err(Error::new(
                ErrorKind::AccessDenied,
                format!("REST Catalog OAuth2 unsupported token_type '{token_type}'"),
            ));
        }
        let expires_in_secs = match json.get("expires_in") {
            None | Some(Value::Null) => DEFAULT_OAUTH2_EXPIRES_IN_SECS,
            Some(v) => v.as_u64().ok_or_else(|| {
                Error::new(
                    ErrorKind::AccessDenied,
                    "REST Catalog OAuth2 token response has invalid expires_in",
                )
            })?,
        };
        let refresh_margin =
            Duration::from_secs((expires_in_secs / 5).min(MAX_OAUTH2_REFRESH_MARGIN_SECS));
        let expires_at = Instant::now() + Duration::from_secs(expires_in_secs);
        let token_owned = access_token.to_owned();
        *guard = Some(CachedToken {
            access_token: token_owned.clone(),
            expires_at,
            refresh_margin,
        });
        Ok(token_owned)
    }
}

enum RestAuth {
    None,
    StaticToken(String),
    OAuth2(Arc<OAuth2TokenManager>),
}

impl std::fmt::Debug for RestAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => write!(f, "None"),
            Self::StaticToken(_) => write!(f, "StaticToken(\"***\")"),
            Self::OAuth2(mgr) => f.debug_tuple("OAuth2").field(mgr).finish(),
        }
    }
}

/// Read-only Iceberg REST Catalog client (list namespaces / tables / load table).
pub struct IcebergRestClient {
    http: Client<HttpsConnector<HttpConnector>, Full<Bytes>>,
    base: String,
    /// REST API root (`base` if it already ends with `/v1`, else `{base}/v1`).
    api_root: String,
    /// Optional warehouse query parameter for `/v1/config`.
    warehouse: Option<String>,
    /// Lazily discovered prefix from `/v1/config` (`None` = no prefix).
    prefix: OnceCell<Option<String>>,
    auth: RestAuth,
    auth_fingerprint: u64,
    timeout: Duration,
    max_body_bytes: usize,
}

impl std::fmt::Debug for IcebergRestClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergRestClient")
            .field("base", &self.base)
            .field("auth", &self.auth)
            .field("timeout", &self.timeout)
            .field("max_body_bytes", &self.max_body_bytes)
            .finish_non_exhaustive()
    }
}

impl IcebergRestClient {
    /// Create a client for an HTTP or HTTPS REST Catalog base URI.
    pub fn new(base_uri: &str) -> Result<Self> {
        Self::new_with_token(base_uri, None)
    }

    /// Create a client with an optional static Bearer token (M9-2C §4.1).
    ///
    /// `token` must not contain CR/LF. The value is never written into error
    /// messages or `Debug` output.
    pub fn new_with_token(base_uri: &str, token: Option<&str>) -> Result<Self> {
        let mut props = BTreeMap::new();
        props.insert("uri".to_owned(), base_uri.to_owned());
        if let Some(t) = token {
            props.insert("token".to_owned(), t.to_owned());
        }
        Self::from_properties_with_extra_ca_pem(&props, None)
    }

    /// Build a REST client from external-catalog properties (`uri`, optional `token`,
    /// `credential`, `oauth2-server-uri`, `scope`).
    pub fn from_properties(properties: &BTreeMap<String, String>) -> Result<Self> {
        #[cfg(test)]
        let extra_ca = super::current_test_ca_pem();
        #[cfg(not(test))]
        let extra_ca: Option<Vec<u8>> = None;
        Self::from_properties_with_extra_ca_pem(properties, extra_ca.as_deref())
    }

    /// Build a REST client from external-catalog properties with an optional extra
    /// PEM CA bundle (used by in-process HTTPS tests; certificate verification is
    /// always enforced).
    pub fn from_properties_with_extra_ca_pem(
        properties: &BTreeMap<String, String>,
        extra_ca_pem: Option<&[u8]>,
    ) -> Result<Self> {
        let base_uri = properties
            .get("uri")
            .map(String::as_str)
            .ok_or_else(|| Error::invalid_argument("Iceberg REST Catalog requires uri property"))?;
        // Reject CR / LF before anything else so a crafted URI cannot inject
        // request lines or headers.
        if base_uri.contains('\r') || base_uri.contains('\n') {
            return Err(Error::invalid_argument(
                "Iceberg REST Catalog URI must not contain CR or LF",
            ));
        }
        ferrolap_catalog::validate_iceberg_rest_uri(base_uri)?;

        let token = properties.get("token").map(String::as_str);
        let credential = properties.get("credential").map(String::as_str);
        if token.is_some() && credential.is_some() {
            return Err(Error::invalid_argument(
                "iceberg_rest external catalog must not set both token and credential",
            ));
        }

        let base = base_uri.trim().trim_end_matches('/').to_owned();
        let api_root = rest_api_root(&base);
        let warehouse = properties
            .get("warehouse")
            .cloned()
            .filter(|v| !v.is_empty());
        let mut http_connector = HttpConnector::new();
        http_connector.set_nodelay(true);
        http_connector.set_connect_timeout(Some(Duration::from_secs(5)));
        let connector = build_https_connector_h1_h2(http_connector, extra_ca_pem)?;
        let http = Client::builder(TokioExecutor::new()).build(connector);

        let auth = if let Some(value) = token {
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
            RestAuth::StaticToken(value.to_owned())
        } else if let Some(cred) = credential {
            let mgr = OAuth2TokenManager::new(
                http.clone(),
                &base,
                cred,
                properties.get("oauth2-server-uri").map(String::as_str),
                properties.get("scope").map(String::as_str),
                REST_REQUEST_TIMEOUT,
                REST_MAX_BODY_BYTES,
            )?;
            RestAuth::OAuth2(Arc::new(mgr))
        } else {
            RestAuth::None
        };

        let auth_fingerprint = compute_auth_fingerprint(properties, extra_ca_pem);

        Ok(Self {
            http,
            base,
            api_root,
            warehouse,
            prefix: OnceCell::new(),
            auth,
            auth_fingerprint,
            timeout: REST_REQUEST_TIMEOUT,
            max_body_bytes: REST_MAX_BODY_BYTES,
        })
    }

    /// Configured base URI without a trailing slash.
    pub fn base_uri(&self) -> &str {
        &self.base
    }

    pub(crate) fn warehouse(&self) -> Option<&str> {
        self.warehouse.as_deref()
    }

    /// Fingerprint of auth + TLS properties for cache reuse checks.
    pub(crate) fn auth_fingerprint(&self) -> u64 {
        self.auth_fingerprint
    }

    /// Override the request deadline and the response body limit (tests).
    #[cfg(test)]
    pub(crate) fn with_limits(mut self, timeout: Duration, max_body_bytes: usize) -> Self {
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

    /// Resolve a catalog-relative path (`/namespaces...`) under `{api_root}` with the
    /// lazily discovered prefix (M9-9A).
    async fn resolve_catalog_url(&self, path: &str) -> Result<String> {
        let prefix = self.ensure_prefix().await?;
        match prefix {
            Some(p) => Ok(format!("{}/{p}{path}", self.api_root)),
            None => Ok(format!("{}{path}", self.api_root)),
        }
    }

    async fn ensure_prefix(&self) -> Result<Option<&str>> {
        let cached = self
            .prefix
            .get_or_try_init(|| async { self.discover_prefix().await })
            .await?;
        Ok(cached.as_deref())
    }

    async fn discover_prefix(&self) -> Result<Option<String>> {
        let mut url = format!("{}/config", self.api_root);
        if let Some(warehouse) = &self.warehouse {
            url.push_str(&format!("?warehouse={}", percent_encode(warehouse)));
        }
        match &self.auth {
            RestAuth::None => self.fetch_config_once(&url, None).await,
            RestAuth::StaticToken(token) => {
                self.fetch_config_once(&url, Some(token.as_str())).await
            }
            RestAuth::OAuth2(mgr) => {
                let token = mgr.get_token().await?;
                match self.fetch_config_once_status(&url, Some(&token)).await? {
                    ConfigOutcome::Ok(prefix) => Ok(prefix),
                    ConfigOutcome::NotFound => Ok(None),
                    ConfigOutcome::Unauthorized => {
                        let refreshed = mgr.force_refresh(&token).await?;
                        match self
                            .fetch_config_once_status(&url, Some(&refreshed))
                            .await?
                        {
                            ConfigOutcome::Ok(prefix) => Ok(prefix),
                            ConfigOutcome::NotFound => Ok(None),
                            ConfigOutcome::Unauthorized => Err(Error::new(
                                ErrorKind::AccessDenied,
                                "REST Catalog /v1/config HTTP 401 Unauthorized after OAuth2 token refresh",
                            )),
                        }
                    }
                }
            }
        }
    }

    async fn fetch_config_once(&self, url: &str, bearer: Option<&str>) -> Result<Option<String>> {
        match self.fetch_config_once_status(url, bearer).await? {
            ConfigOutcome::Ok(prefix) => Ok(prefix),
            ConfigOutcome::NotFound => Ok(None),
            ConfigOutcome::Unauthorized => Err(Error::new(
                ErrorKind::AccessDenied,
                "REST Catalog /v1/config HTTP 401 Unauthorized",
            )),
        }
    }

    async fn fetch_config_once_status(
        &self,
        url: &str,
        bearer: Option<&str>,
    ) -> Result<ConfigOutcome> {
        match tokio::time::timeout(self.timeout, self.fetch_config_inner(url, bearer)).await {
            Ok(result) => result,
            Err(_) => Err(Error::new(
                ErrorKind::Timeout,
                format!(
                    "REST Catalog /v1/config timed out after {} ms",
                    self.timeout.as_millis()
                ),
            )),
        }
    }

    async fn fetch_config_inner(&self, url: &str, bearer: Option<&str>) -> Result<ConfigOutcome> {
        let uri: Uri = url
            .parse()
            .map_err(|error| Error::invalid_argument(format!("invalid REST URI: {error}")))?;
        let mut builder = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(hyper::header::ACCEPT, "application/json");
        if let Some(token) = bearer {
            builder = builder.header(hyper::header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = builder
            .body(Full::new(Bytes::new()))
            .map_err(|error| Error::internal(format!("build REST request: {error}")))?;
        let response = self.http.request(request).await.map_err(|error| {
            Error::internal(format!(
                "REST Catalog /v1/config request failed (TLS/transport): {}",
                format_error_chain(&error)
            ))
        })?;
        let status = response.status();
        let body = Limited::new(response.into_body(), self.max_body_bytes)
            .collect()
            .await
            .map_err(|error| {
                if error.downcast_ref::<LengthLimitError>().is_some() {
                    Error::invalid_argument(format!(
                        "REST Catalog /v1/config response body exceeds {} bytes",
                        self.max_body_bytes
                    ))
                } else {
                    Error::internal(format!("REST Catalog /v1/config body: {error}"))
                }
            })?
            .to_bytes();
        if status == StatusCode::NOT_FOUND {
            return Ok(ConfigOutcome::NotFound);
        }
        if status == StatusCode::UNAUTHORIZED {
            return Ok(ConfigOutcome::Unauthorized);
        }
        if status == StatusCode::FORBIDDEN {
            return Err(Error::new(
                ErrorKind::AccessDenied,
                "REST Catalog /v1/config HTTP 403 Forbidden",
            ));
        }
        if !status.is_success() {
            return Err(Error::internal(format!(
                "REST Catalog HTTP {status} (/v1/config): {}",
                truncate_error_body(&body)
            )));
        }
        let value: Value = serde_json::from_slice(&body).map_err(|error| {
            Error::invalid_argument(format!("invalid REST Catalog /v1/config JSON: {error}"))
        })?;
        Ok(ConfigOutcome::Ok(extract_config_prefix(&value)?))
    }

    async fn get_json(&self, path: &str) -> Result<Value> {
        let _ = self.ensure_prefix().await?;
        match &self.auth {
            RestAuth::None => self.get_json_once(path, None).await,
            RestAuth::StaticToken(token) => self.get_json_once(path, Some(token.as_str())).await,
            RestAuth::OAuth2(mgr) => {
                let token = mgr.get_token().await?;
                match self.get_json_once_status(path, Some(&token)).await? {
                    GetOutcome::Ok(val) => Ok(val),
                    GetOutcome::Unauthorized => {
                        let refreshed = mgr.force_refresh(&token).await?;
                        match self.get_json_once_status(path, Some(&refreshed)).await? {
                            GetOutcome::Ok(val) => Ok(val),
                            GetOutcome::Unauthorized => Err(Error::new(
                                ErrorKind::AccessDenied,
                                "REST Catalog HTTP 401 Unauthorized after OAuth2 token refresh",
                            )),
                        }
                    }
                }
            }
        }
    }

    async fn get_json_once(&self, path: &str, bearer: Option<&str>) -> Result<Value> {
        match self.get_json_once_status(path, bearer).await? {
            GetOutcome::Ok(val) => Ok(val),
            GetOutcome::Unauthorized => Err(Error::new(
                ErrorKind::AccessDenied,
                "REST Catalog HTTP 401 Unauthorized",
            )),
        }
    }

    async fn get_json_once_status(&self, path: &str, bearer: Option<&str>) -> Result<GetOutcome> {
        // One deadline covers connect, request, response headers and body read.
        match tokio::time::timeout(self.timeout, self.get_json_inner(path, bearer)).await {
            Ok(result) => result,
            Err(_) => Err(Error::new(
                ErrorKind::Timeout,
                format!(
                    "REST Catalog request timed out after {} ms",
                    self.timeout.as_millis()
                ),
            )),
        }
    }

    async fn get_json_inner(&self, path: &str, bearer: Option<&str>) -> Result<GetOutcome> {
        let url = self.resolve_catalog_url(path).await?;
        let uri: Uri = url
            .parse()
            .map_err(|error| Error::invalid_argument(format!("invalid REST URI: {error}")))?;
        let mut builder = Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header(hyper::header::ACCEPT, "application/json");
        if let Some(token) = bearer {
            // Bearer value was validated to exclude CR/LF.
            builder = builder.header(hyper::header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let request = builder
            .body(Full::new(Bytes::new()))
            .map_err(|error| Error::internal(format!("build REST request: {error}")))?;
        let response = self.http.request(request).await.map_err(|error| {
            Error::internal(format!(
                "REST Catalog request failed (TLS/transport): {}",
                format_error_chain(&error)
            ))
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
        if status == StatusCode::UNAUTHORIZED {
            return Ok(GetOutcome::Unauthorized);
        }
        if status == StatusCode::FORBIDDEN {
            return Err(Error::new(
                ErrorKind::AccessDenied,
                "REST Catalog HTTP 403 Forbidden",
            ));
        }
        if !status.is_success() {
            return Err(Error::internal(format!(
                "REST Catalog HTTP {status}: {}",
                truncate_error_body(&body)
            )));
        }
        let value = serde_json::from_slice(&body).map_err(|error| {
            Error::invalid_argument(format!("invalid REST Catalog JSON: {error}"))
        })?;
        Ok(GetOutcome::Ok(value))
    }
}

enum ConfigOutcome {
    Ok(Option<String>),
    NotFound,
    Unauthorized,
}

enum GetOutcome {
    Ok(Value),
    Unauthorized,
}

/// Compute a deterministic fingerprint of REST client auth & TLS config so the
/// cache does not reuse a client whose properties changed.
pub(crate) fn compute_auth_fingerprint(
    properties: &BTreeMap<String, String>,
    extra_ca_pem: Option<&[u8]>,
) -> u64 {
    let mut hasher = DefaultHasher::new();
    for key in ["uri", "token", "credential", "oauth2-server-uri", "scope"] {
        key.hash(&mut hasher);
        properties.get(key).hash(&mut hasher);
    }
    extra_ca_pem.hash(&mut hasher);
    hasher.finish()
}

fn default_oauth2_token_uri(base_uri: &str) -> String {
    let trimmed = base_uri.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1") {
        format!("{trimmed}/oauth/tokens")
    } else {
        format!("{trimmed}/v1/oauth/tokens")
    }
}

fn parse_credential(credential: &str) -> Result<(Option<String>, String)> {
    if credential.contains('\r') || credential.contains('\n') {
        return Err(Error::invalid_argument(
            "Iceberg REST Catalog credential must not contain CR or LF",
        ));
    }
    if credential.trim().is_empty() {
        return Err(Error::invalid_argument(
            "Iceberg REST Catalog credential must not be empty",
        ));
    }
    if let Some((client_id, client_secret)) = credential.split_once(':') {
        if client_id.is_empty() || client_secret.is_empty() {
            return Err(Error::invalid_argument(
                "Iceberg REST Catalog credential must have non-empty client_id and client_secret",
            ));
        }
        Ok((Some(client_id.to_owned()), client_secret.to_owned()))
    } else {
        Ok((None, credential.to_owned()))
    }
}

fn build_oauth2_form_body(client_id: Option<&str>, client_secret: &str, scope: &str) -> String {
    let mut body = String::from("grant_type=client_credentials");
    if let Some(id) = client_id {
        body.push_str("&client_id=");
        body.push_str(&percent_encode(id));
    }
    body.push_str("&client_secret=");
    body.push_str(&percent_encode(client_secret));
    body.push_str("&scope=");
    body.push_str(&percent_encode(scope));
    body
}

fn format_error_chain(err: &dyn StdError) -> String {
    let mut out = err.to_string();
    let mut cur = err.source();
    while let Some(next) = cur {
        out.push_str(": ");
        out.push_str(&next.to_string());
        cur = next.source();
    }
    out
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

/// Compute Iceberg REST API root from a trailing-slash-stripped base URI (M9-9A).
///
/// Design rule: if the last path segment is exactly `v1`, `root = base`; otherwise
/// `root = {base}/v1`. This avoids `/v1/v1/...` when `base_uri` already ends with `/v1`.
fn rest_api_root(base: &str) -> String {
    let path = base
        .parse::<Uri>()
        .ok()
        .map(|uri| uri.path().to_owned())
        .unwrap_or_default();
    let trimmed_path = path.trim_end_matches('/');
    if !trimmed_path.is_empty() && trimmed_path.rsplit('/').next() == Some("v1") {
        base.to_owned()
    } else {
        format!("{base}/v1")
    }
}

/// Normalize and percent-encode a REST Catalog prefix from `/v1/config`.
fn normalize_rest_prefix(raw: &str) -> Result<Option<String>> {
    if raw.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(Error::invalid_argument(format!(
            "Iceberg REST Catalog prefix {raw:?} is invalid"
        )));
    }
    let trimmed = raw.trim_matches('/');
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.contains("..") {
        return Err(Error::invalid_argument(format!(
            "Iceberg REST Catalog prefix {raw:?} is invalid"
        )));
    }
    let segments: Vec<&str> = trimmed.split('/').collect();
    if segments
        .iter()
        .any(|s| s.is_empty() || *s == "." || *s == "..")
    {
        return Err(Error::invalid_argument(format!(
            "Iceberg REST Catalog prefix {raw:?} contains an illegal path segment"
        )));
    }
    Ok(Some(
        segments
            .iter()
            .map(|s| percent_encode(s))
            .collect::<Vec<_>>()
            .join("/"),
    ))
}

fn extract_config_prefix(config: &Value) -> Result<Option<String>> {
    let overrides = config
        .get("overrides")
        .and_then(|v| v.get("prefix"))
        .and_then(Value::as_str);
    let defaults = config
        .get("defaults")
        .and_then(|v| v.get("prefix"))
        .and_then(Value::as_str);
    match overrides.or(defaults) {
        Some(raw) => normalize_rest_prefix(raw),
        None => Ok(None),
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
    use ferrolap_common::ErrorKind;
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
    fn m9_9a_rest_api_root_joining_rules() {
        assert_eq!(
            rest_api_root("http://127.0.0.1:8181/v1"),
            "http://127.0.0.1:8181/v1"
        );
        assert_eq!(
            rest_api_root("http://127.0.0.1:8181/api/v1"),
            "http://127.0.0.1:8181/api/v1"
        );
        assert_eq!(
            rest_api_root("http://127.0.0.1:8181"),
            "http://127.0.0.1:8181/v1"
        );
        assert_eq!(rest_api_root("http://v1"), "http://v1/v1");
        assert_eq!(
            rest_api_root("http://127.0.0.1:8181/v10"),
            "http://127.0.0.1:8181/v10/v1"
        );
        assert_eq!(
            normalize_rest_prefix("/tenant_a/catalog_1/").unwrap(),
            Some("tenant_a/catalog_1".to_owned())
        );
        for bad in ["../escape", "a/../b", " tenant_a", "a\nb", "a//b", "a/./b"] {
            assert_eq!(
                normalize_rest_prefix(bad).unwrap_err().kind(),
                &ErrorKind::InvalidArgument,
                "{bad:?}"
            );
        }
        let both: Value =
            serde_json::json!({"overrides":{"prefix":"over"},"defaults":{"prefix":"def"}});
        assert_eq!(
            extract_config_prefix(&both).unwrap(),
            Some("over".to_owned())
        );
        let def_only: Value = serde_json::json!({"defaults":{"prefix":"def"}});
        assert_eq!(
            extract_config_prefix(&def_only).unwrap(),
            Some("def".to_owned())
        );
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
        assert!(IcebergRestClient::new("https://127.0.0.1:8181/v1").is_ok());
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
        assert_eq!(error.kind(), &ErrorKind::Timeout);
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
