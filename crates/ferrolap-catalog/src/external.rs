//! External catalog metadata (M9 Iceberg read-only catalogs).

use std::collections::BTreeMap;

use ferrolap_common::ExternalCatalogId;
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
];

/// Reserved catalog names that must not be used for external catalogs.
pub const RESERVED_CATALOG_NAMES: &[&str] = &["ferrolap", "information_schema"];

/// Returns true when `name` collides with a built-in catalog (ASCII case-insensitive).
pub fn is_reserved_catalog_name(name: &str) -> bool {
    RESERVED_CATALOG_NAMES
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
}

#[cfg(all(test, feature = "mem-store"))]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use crate::{
        CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore, is_sensitive_property,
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
}
