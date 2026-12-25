//! External catalog metadata (M9 Iceberg read-only catalogs).

use std::collections::BTreeMap;

use ferrolap_common::{Error, ExternalCatalogId, Result};
use serde::{Deserialize, Serialize};

const FORMAT_VERSION: u32 = 1;

/// Kind of external catalog supported in M9-1A.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExternalCatalogKind {
    /// Filesystem / object-store warehouse that loads `metadata.json` directly.
    IcebergFilesystem,
    /// Iceberg REST Catalog (HTTP, read-only list/load).
    IcebergRest,
}

impl ExternalCatalogKind {
    /// Parse the `type` property value.
    pub fn from_type_property(value: &str) -> Option<Self> {
        match value {
            "iceberg_filesystem" => Some(Self::IcebergFilesystem),
            "iceberg_rest" => Some(Self::IcebergRest),
            _ => None,
        }
    }

    /// Wire value for the `type` property.
    pub fn as_type_property(self) -> &'static str {
        match self {
            Self::IcebergFilesystem => "iceberg_filesystem",
            Self::IcebergRest => "iceberg_rest",
        }
    }
}

/// Persisted external catalog record under `c/ecat/{id}`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalCatalogMeta {
    /// Catalog record encoding version.
    pub format_version: u32,
    /// Allocated external catalog id.
    pub id: ExternalCatalogId,
    /// Original catalog name (MySQL identifier spelling).
    pub name: String,
    /// Catalog implementation kind.
    pub kind: ExternalCatalogKind,
    /// Connection and storage properties.
    pub properties: BTreeMap<String, String>,
    /// Creation time in Unix milliseconds.
    pub created_ms: u64,
}

impl std::fmt::Debug for ExternalCatalogMeta {
    /// Prints [`Self::redacted_properties`] so `{:?}` never exposes credentials.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalCatalogMeta")
            .field("format_version", &self.format_version)
            .field("id", &self.id)
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("properties", &self.redacted_properties())
            .field("created_ms", &self.created_ms)
            .finish()
    }
}

impl ExternalCatalogMeta {
    /// Build a new record for an allocated id.
    pub fn new(
        id: ExternalCatalogId,
        name: impl Into<String>,
        kind: ExternalCatalogKind,
        properties: BTreeMap<String, String>,
        created_ms: u64,
    ) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            id,
            name: name.into(),
            kind,
            properties,
            created_ms,
        }
    }

    /// Properties safe for `SHOW` / logs (credentials redacted).
    pub fn redacted_properties(&self) -> BTreeMap<String, String> {
        self.properties
            .iter()
            .map(|(k, v)| {
                if is_sensitive_property(k) {
                    (k.clone(), "***".to_owned())
                } else {
                    (k.clone(), v.clone())
                }
            })
            .collect()
    }
}

/// Returns true when the property key must not be printed in clear text.
pub fn is_sensitive_property(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.contains("secret")
        || lower.contains("password")
        || lower.contains("token")
        || lower.contains("credential")
        || lower.ends_with(".key")
        || lower.ends_with("_key")
        || lower == "key"
        || lower == "access_key"
        || lower == "secret_key"
        || lower == "storage.access_key"
        || lower == "storage.secret_key"
}

/// Allowed property keys for `CREATE EXTERNAL CATALOG ... PROPERTIES`.
pub const EXTERNAL_CATALOG_PROPERTY_KEYS: &[&str] = &[
    "type",
    "warehouse",
    "uri",
    "storage.backend",
    "storage.endpoint",
    "storage.bucket",
    "storage.access_key",
    "storage.secret_key",
    "credential",
    "token",
    "oauth2-server-uri",
    "scope",
];

/// Reserved catalog names that must not be used for external catalogs.
pub const RESERVED_CATALOG_NAMES: &[&str] = &["ferrolap", "information_schema"];

/// Returns true when `name` collides with a built-in catalog (ASCII case-insensitive).
pub fn is_reserved_catalog_name(name: &str) -> bool {
    RESERVED_CATALOG_NAMES
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

/// Static property checks for `CREATE EXTERNAL CATALOG` (M9-2C §4.1).
///
/// Rejects illegal catalogs before they land in `MetaStore`. Does not require
/// the warehouse directory to exist yet; path existence is checked on read.
pub fn validate_external_catalog_properties(
    kind: ExternalCatalogKind,
    properties: &BTreeMap<String, String>,
) -> Result<()> {
    match kind {
        ExternalCatalogKind::IcebergFilesystem => {
            let warehouse = required_nonempty(properties, "warehouse", "iceberg_filesystem")?;
            validate_warehouse_value(warehouse)?;
            validate_s3_storage_if_needed(warehouse, properties)?;
        }
        ExternalCatalogKind::IcebergRest => {
            let uri = required_nonempty(properties, "uri", "iceberg_rest")?;
            validate_iceberg_rest_uri(uri)?;
            let warehouse = required_nonempty(properties, "warehouse", "iceberg_rest")?;
            validate_warehouse_value(warehouse)?;
            validate_s3_storage_if_needed(warehouse, properties)?;
            validate_token_credential(properties)?;
            validate_oauth2_properties(properties)?;
        }
    }
    // Filesystem catalogs may still carry token/credential; only REST forbids
    // providing both. Empty token/credential values are rejected whenever present.
    if kind == ExternalCatalogKind::IcebergFilesystem {
        reject_empty_sensitive(properties, "token")?;
        reject_empty_sensitive(properties, "credential")?;
        if let Some(token) = properties.get("token") {
            reject_cr_lf(token, "token")?;
        }
    }
    Ok(())
}

fn required_nonempty<'a>(
    properties: &'a BTreeMap<String, String>,
    key: &str,
    kind_label: &str,
) -> Result<&'a str> {
    match properties.get(key) {
        None => Err(Error::invalid_argument(format!(
            "{kind_label} external catalog requires {key} property"
        ))),
        Some(value) if value.trim().is_empty() => Err(Error::invalid_argument(format!(
            "{kind_label} external catalog property '{key}' must not be empty"
        ))),
        Some(value) => Ok(value.trim()),
    }
}

fn reject_empty_sensitive(properties: &BTreeMap<String, String>, key: &str) -> Result<()> {
    if let Some(value) = properties.get(key)
        && value.trim().is_empty()
    {
        return Err(Error::invalid_argument(format!(
            "external catalog property '{key}' must not be empty"
        )));
    }
    Ok(())
}

fn reject_cr_lf(value: &str, what: &str) -> Result<()> {
    if value.contains('\r') || value.contains('\n') {
        return Err(Error::invalid_argument(format!(
            "external catalog {what} must not contain CR or LF"
        )));
    }
    Ok(())
}

/// Validate `iceberg_rest` `uri`: HTTP or HTTPS, no CR/LF, no userinfo, non-empty host.
pub fn validate_iceberg_rest_uri(uri: &str) -> Result<()> {
    validate_http_or_https_uri(uri, "uri")
}

fn validate_http_or_https_uri(uri: &str, field: &str) -> Result<()> {
    reject_cr_lf(uri, field)?;
    let trimmed = uri.trim();
    if trimmed.is_empty() {
        return Err(Error::invalid_argument(format!(
            "iceberg_rest external catalog {field} must not be empty"
        )));
    }
    let Some(after_scheme) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return Err(Error::invalid_argument(format!(
            "iceberg_rest {field} must use http:// or https://"
        )));
    };
    // Authority ends at '/', '?', or '#'.
    let authority = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or(after_scheme);
    if authority.contains('@') {
        return Err(Error::invalid_argument(format!(
            "iceberg_rest {field} must not contain embedded userinfo (user:pass@)"
        )));
    }
    let host_port = authority;
    if host_port.is_empty() {
        return Err(Error::invalid_argument(format!(
            "iceberg_rest {field} has an empty host"
        )));
    }
    // Strip brackets for IPv6 and optional :port.
    let host = if host_port.starts_with('[') {
        let end = host_port.find(']').ok_or_else(|| {
            Error::invalid_argument(format!("iceberg_rest {field} has an invalid IPv6 host"))
        })?;
        &host_port[1..end]
    } else {
        host_port.split(':').next().unwrap_or(host_port)
    };
    if host.is_empty() {
        return Err(Error::invalid_argument(format!(
            "iceberg_rest {field} has an empty host"
        )));
    }
    Ok(())
}

fn validate_warehouse_value(warehouse: &str) -> Result<()> {
    reject_cr_lf(warehouse, "warehouse")?;
    let trimmed = warehouse.trim();
    if let Some(rest) = trimmed.strip_prefix("s3://") {
        // Bucket presence is checked together with storage.* below.
        let bucket = rest.split('/').next().unwrap_or("");
        if bucket.is_empty() {
            return Err(Error::invalid_argument(
                "Iceberg warehouse s3:// URI has an empty bucket",
            ));
        }
        if bucket.contains('@') {
            return Err(Error::invalid_argument(
                "Iceberg warehouse s3:// URI must not contain userinfo",
            ));
        }
        return Ok(());
    }
    if let Some(rest) = trimmed.strip_prefix("file://") {
        if rest.is_empty() {
            return Err(Error::invalid_argument(
                "Iceberg warehouse file:// URI is empty",
            ));
        }
        return Ok(());
    }
    if let Some((scheme, _)) = trimmed.split_once("://") {
        return Err(Error::invalid_argument(format!(
            "Iceberg warehouse uses unsupported scheme '{scheme}'; expected a local absolute path, file://, or s3://"
        )));
    }
    // Local path: require absolute (Unix absolute or Windows drive — keep simple).
    if !trimmed.starts_with('/') {
        return Err(Error::invalid_argument(
            "Iceberg warehouse local path must be absolute, or use file:// / s3://",
        ));
    }
    Ok(())
}

fn wants_s3(warehouse: &str, properties: &BTreeMap<String, String>) -> bool {
    if warehouse.trim().starts_with("s3://") {
        return true;
    }
    properties
        .get("storage.backend")
        .map(|v| v.trim().eq_ignore_ascii_case("s3"))
        .unwrap_or(false)
}

fn validate_s3_storage_if_needed(
    warehouse: &str,
    properties: &BTreeMap<String, String>,
) -> Result<()> {
    if !wants_s3(warehouse, properties) {
        return Ok(());
    }
    let endpoint = required_nonempty(properties, "storage.endpoint", "Iceberg S3")?;
    validate_storage_endpoint(endpoint)?;
    let bucket = required_nonempty(properties, "storage.bucket", "Iceberg S3")?;
    if bucket.len() < 3 || bucket.len() > 63 {
        return Err(Error::invalid_argument(
            "storage.bucket length must be between 3 and 63",
        ));
    }
    Ok(())
}

/// `storage.endpoint` must be `http://host[:port]` or `https://host[:port]` with no userinfo / path / query.
pub fn validate_storage_endpoint(endpoint: &str) -> Result<()> {
    reject_cr_lf(endpoint, "storage.endpoint")?;
    let trimmed = endpoint.trim();
    if trimmed.contains('#') {
        return Err(Error::invalid_argument(
            "storage.endpoint must not contain a fragment",
        ));
    }
    let Some(after) = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
    else {
        return Err(Error::invalid_argument(
            "storage.endpoint must start with http:// or https://",
        ));
    };
    let authority = after.split(['/', '?', '#']).next().unwrap_or(after);
    if authority.contains('@') {
        return Err(Error::invalid_argument(
            "storage.endpoint must not contain user information",
        ));
    }
    if authority.is_empty() {
        return Err(Error::invalid_argument("storage.endpoint has no host"));
    }
    // Path / query after authority are forbidden (path-style addressing adds the bucket).
    let path_and_query = &after[authority.len()..];
    if path_and_query.contains('?') || !(path_and_query.is_empty() || path_and_query == "/") {
        return Err(Error::invalid_argument(
            "storage.endpoint must not contain a path or query",
        ));
    }
    let host = if authority.starts_with('[') {
        let end = authority
            .find(']')
            .ok_or_else(|| Error::invalid_argument("storage.endpoint has an invalid IPv6 host"))?;
        &authority[1..end]
    } else {
        authority.split(':').next().unwrap_or(authority)
    };
    if host.is_empty() {
        return Err(Error::invalid_argument("storage.endpoint has no host"));
    }
    Ok(())
}

fn validate_token_credential(properties: &BTreeMap<String, String>) -> Result<()> {
    let has_token = properties.contains_key("token");
    let has_credential = properties.contains_key("credential");
    if has_token && has_credential {
        let token_empty = properties
            .get("token")
            .map(|v| v.trim().is_empty())
            .unwrap_or(true);
        let credential_empty = properties
            .get("credential")
            .map(|v| v.trim().is_empty())
            .unwrap_or(true);
        if token_empty && credential_empty {
            return Err(Error::invalid_argument(
                "iceberg_rest external catalog token and credential must not both be empty strings",
            ));
        }
        return Err(Error::invalid_argument(
            "iceberg_rest external catalog must not set both token and credential",
        ));
    }
    if let Some(token) = properties.get("token") {
        if token.trim().is_empty() {
            return Err(Error::invalid_argument(
                "iceberg_rest external catalog property 'token' must not be empty",
            ));
        }
        reject_cr_lf(token, "token")?;
    }
    if let Some(credential) = properties.get("credential") {
        if credential.trim().is_empty() {
            return Err(Error::invalid_argument(
                "iceberg_rest external catalog property 'credential' must not be empty",
            ));
        }
        reject_cr_lf(credential, "credential")?;
        if let Some((client_id, client_secret)) = credential.split_once(':')
            && (client_id.is_empty() || client_secret.is_empty())
        {
            return Err(Error::invalid_argument(
                "iceberg_rest external catalog property 'credential' must have non-empty client_id and client_secret around ':'",
            ));
        }
    }
    Ok(())
}

fn validate_oauth2_properties(properties: &BTreeMap<String, String>) -> Result<()> {
    if let Some(oauth_uri) = properties.get("oauth2-server-uri") {
        validate_http_or_https_uri(oauth_uri, "oauth2-server-uri")?;
    }
    if let Some(scope) = properties.get("scope") {
        if scope.trim().is_empty() {
            return Err(Error::invalid_argument(
                "iceberg_rest external catalog property 'scope' must not be empty",
            ));
        }
        reject_cr_lf(scope, "scope")?;
    }
    Ok(())
}

#[cfg(all(test, feature = "mem-store"))]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use crate::{
        CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore, is_sensitive_property,
        validate_external_catalog_properties, validate_iceberg_rest_uri,
    };

    #[test]
    fn debug_output_redacts_secrets() {
        let mut properties = BTreeMap::new();
        properties.insert("type".to_owned(), "iceberg_rest".to_owned());
        properties.insert("uri".to_owned(), "http://127.0.0.1:8181".to_owned());
        properties.insert("token".to_owned(), "plain-token-value".to_owned());
        properties.insert(
            "storage.secret_key".to_owned(),
            "plain-secret-value".to_owned(),
        );
        properties.insert("credential".to_owned(), "plain-credential".to_owned());
        let meta = crate::ExternalCatalogMeta::new(
            ferrolap_common::ExternalCatalogId(7),
            "ice",
            ExternalCatalogKind::IcebergRest,
            properties,
            1,
        );
        let debug = format!("{meta:?}");
        for secret in [
            "plain-token-value",
            "plain-secret-value",
            "plain-credential",
        ] {
            assert!(!debug.contains(secret), "{debug}");
        }
        assert!(debug.contains("***"));
        assert!(debug.contains("http://127.0.0.1:8181"));
        // The stored record itself keeps the real values.
        assert_eq!(
            meta.properties.get("token").map(String::as_str),
            Some("plain-token-value")
        );
    }

    #[test]
    fn redacts_sensitive_properties() {
        assert!(is_sensitive_property("storage.secret_key"));
        assert!(!is_sensitive_property("warehouse"));
    }

    #[test]
    fn rejects_illegal_rest_uri_and_missing_warehouse() {
        assert!(validate_iceberg_rest_uri("http://127.0.0.1:8181/v1").is_ok());
        assert!(validate_iceberg_rest_uri("https://127.0.0.1:8181/v1").is_ok());
        assert!(
            validate_iceberg_rest_uri("ftp://127.0.0.1:8181/v1")
                .unwrap_err()
                .to_string()
                .contains("http:// or https://")
        );
        assert!(
            validate_iceberg_rest_uri("http://user:pass@127.0.0.1/v1")
                .unwrap_err()
                .to_string()
                .contains("userinfo")
        );
        assert!(
            validate_iceberg_rest_uri("http:///v1")
                .unwrap_err()
                .to_string()
                .contains("empty host")
        );
        assert!(
            validate_iceberg_rest_uri("http://127.0.0.1/v1\n")
                .unwrap_err()
                .to_string()
                .contains("CR or LF")
                || validate_iceberg_rest_uri("http://127.0.0.1/v1\n").is_err()
        );
        let mut props = BTreeMap::new();
        props.insert("uri".to_owned(), "http://127.0.0.1:9/v1".to_owned());
        let err = validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &props)
            .unwrap_err();
        assert!(err.to_string().contains("warehouse"), "{err}");
    }

    #[test]
    fn rejects_token_and_credential_both_empty_strings() {
        let mut props = BTreeMap::new();
        props.insert("uri".to_owned(), "http://127.0.0.1:9/v1".to_owned());
        props.insert("warehouse".to_owned(), "/tmp/wh".to_owned());
        props.insert("token".to_owned(), "".to_owned());
        props.insert("credential".to_owned(), "  ".to_owned());
        let err = validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &props)
            .unwrap_err();
        assert!(err.to_string().contains("empty"), "{err}");
    }

    #[test]
    fn rejects_token_credential_conflict_and_s3_gaps() {
        let mut props = BTreeMap::new();
        props.insert("uri".to_owned(), "http://127.0.0.1:9/v1".to_owned());
        props.insert("warehouse".to_owned(), "/tmp/wh".to_owned());
        props.insert("token".to_owned(), "t".to_owned());
        props.insert("credential".to_owned(), "c".to_owned());
        let err = validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &props)
            .unwrap_err();
        assert!(
            err.to_string().contains("token") && err.to_string().contains("credential"),
            "{err}"
        );

        let mut s3 = BTreeMap::new();
        s3.insert("uri".to_owned(), "http://127.0.0.1:9/v1".to_owned());
        s3.insert("warehouse".to_owned(), "s3://bkt/wh".to_owned());
        let err = validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &s3)
            .unwrap_err();
        assert!(err.to_string().contains("storage.endpoint"), "{err}");
        s3.insert(
            "storage.endpoint".to_owned(),
            "http://127.0.0.1:9000".to_owned(),
        );
        let err = validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &s3)
            .unwrap_err();
        assert!(err.to_string().contains("storage.bucket"), "{err}");
        s3.insert("storage.bucket".to_owned(), "bkt".to_owned());
        validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &s3).unwrap();
    }

    #[tokio::test]
    async fn create_list_drop_external_catalog_round_trip() {
        let catalog = MetaCatalogStore::new(Arc::new(MemMetaStore::new()));
        let mut properties = BTreeMap::new();
        properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
        properties.insert("warehouse".to_owned(), "/tmp/wh".to_owned());
        properties.insert("token".to_owned(), "secret-token".to_owned());
        catalog
            .create_external_catalog("ice", ExternalCatalogKind::IcebergFilesystem, properties)
            .await
            .unwrap();
        let listed = catalog.list_external_catalogs().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "ice");
        assert_eq!(
            listed[0]
                .redacted_properties()
                .get("token")
                .map(String::as_str),
            Some("***")
        );
        assert!(
            catalog
                .create_external_catalog(
                    "ferrolap",
                    ExternalCatalogKind::IcebergFilesystem,
                    BTreeMap::new()
                )
                .await
                .is_err()
        );
        catalog.drop_external_catalog("ice", false).await.unwrap();
        assert!(catalog.list_external_catalogs().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn create_rejects_invalid_rest_properties() {
        let catalog = MetaCatalogStore::new(Arc::new(MemMetaStore::new()));
        let mut properties = BTreeMap::new();
        properties.insert("type".to_owned(), "iceberg_rest".to_owned());
        properties.insert("uri".to_owned(), "ftp://example/v1".to_owned());
        properties.insert("warehouse".to_owned(), "/tmp/wh".to_owned());
        let err = catalog
            .create_external_catalog("bad", ExternalCatalogKind::IcebergRest, properties)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("http:// or https://"), "{err}");
    }

    #[test]
    fn validates_https_and_oauth2_properties() {
        let mut props = BTreeMap::new();
        props.insert("uri".to_owned(), "https://127.0.0.1:8181/v1".to_owned());
        props.insert("warehouse".to_owned(), "s3://bkt/wh".to_owned());
        props.insert(
            "storage.endpoint".to_owned(),
            "https://s3.example.test:9000".to_owned(),
        );
        props.insert("storage.bucket".to_owned(), "bkt".to_owned());
        props.insert("credential".to_owned(), "client_a:secret_b".to_owned());
        props.insert(
            "oauth2-server-uri".to_owned(),
            "https://auth.example.test/oauth/tokens".to_owned(),
        );
        props.insert("scope".to_owned(), "catalog".to_owned());
        validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &props).unwrap();

        // Invalid oauth2-server-uri scheme
        let mut bad_oauth = props.clone();
        bad_oauth.insert(
            "oauth2-server-uri".to_owned(),
            "ftp://auth.example.test/oauth".to_owned(),
        );
        assert!(
            validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &bad_oauth)
                .is_err()
        );

        // Blank scope
        let mut bad_scope = props.clone();
        bad_scope.insert("scope".to_owned(), "   ".to_owned());
        assert!(
            validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &bad_scope)
                .is_err()
        );

        // Invalid credential format around ':'
        for bad_cred in [":secret", "client:"] {
            let mut bad = props.clone();
            bad.insert("credential".to_owned(), bad_cred.to_owned());
            assert!(
                validate_external_catalog_properties(ExternalCatalogKind::IcebergRest, &bad)
                    .is_err()
            );
        }

        // oauth2-server-uri and scope are NOT redacted in SHOW
        assert!(!is_sensitive_property("oauth2-server-uri"));
        assert!(!is_sensitive_property("scope"));
    }
}
