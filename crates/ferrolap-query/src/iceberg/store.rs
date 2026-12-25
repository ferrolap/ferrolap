//! Iceberg object reader: local filesystem or S3/MinIO (M9-2A).
//!
//! Zero new external dependencies: reuses \`ferrolap_storage_api::s3::{S3Store, S3Settings,
//! Credentials}\` and the existing local \`WarehouseSandbox\`.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use ferrolap_catalog::is_sensitive_property;
use ferrolap_common::{Error, Result};
use ferrolap_storage_api::s3::{Credentials, S3Settings, S3Store};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use super::s3_sandbox::{S3Location, S3WarehouseSandbox};
use super::sandbox::WarehouseSandbox;

/// Maximum bytes allowed for metadata.json / Manifest List / Manifest objects (16 MiB).
pub const MAX_METADATA_OBJECT_BYTES: usize = 16 * 1024 * 1024;

/// Resolved location inside a warehouse sandbox (local path or S3 object).
#[derive(Clone, Debug)]
pub enum ResolvedLocation {
    /// Canonical local filesystem path.
    Local(PathBuf),
    /// Validated S3 object location.
    S3(S3Location),
}

impl ResolvedLocation {
    /// Display form used in errors (never includes credentials).
    pub fn display(&self) -> String {
        match self {
            Self::Local(path) => path.display().to_string(),
            Self::S3(loc) => loc.to_uri(),
        }
    }
}

/// Unified read-only object access for Iceberg warehouses.
#[derive(Clone)]
pub enum IcebergObjectReader {
    /// Local filesystem warehouse.
    Local {
        /// Path sandbox.
        sandbox: WarehouseSandbox,
    },
    /// S3/MinIO warehouse.
    S3 {
        /// Object-key sandbox.
        sandbox: S3WarehouseSandbox,
        /// Shared S3 client (credentials redacted in Debug).
        store: Arc<S3Store>,
    },
}

impl fmt::Debug for IcebergObjectReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local { sandbox } => f
                .debug_struct("IcebergObjectReader::Local")
                .field("sandbox", sandbox)
                .finish(),
            Self::S3 { sandbox, store } => f
                .debug_struct("IcebergObjectReader::S3")
                .field("sandbox", sandbox)
                .field("store", store)
                .finish(),
        }
    }
}

impl IcebergObjectReader {
    /// Build a local reader from an absolute / \`file://\` warehouse path.
    pub fn local(warehouse: &str) -> Result<Self> {
        Ok(Self::Local {
            sandbox: WarehouseSandbox::new(warehouse)?,
        })
    }

    /// Build an S3 reader from external-catalog properties.
    ///
    /// Required: \`warehouse\` (s3:// or relative prefix), \`storage.endpoint\`,
    /// \`storage.bucket\`, \`storage.access_key\`, \`storage.secret_key\`.
    /// Optional: \`storage.backend\` must be \`s3\` when set.
    pub fn s3_from_properties(properties: &BTreeMap<String, String>) -> Result<Self> {
        let (sandbox, settings, credentials) = s3_config_from_properties(properties)?;
        // Never put credential values into error messages; S3Store::new validates
        // endpoint/bucket only.
        #[cfg(test)]
        let extra_ca = super::current_test_ca_pem();
        #[cfg(not(test))]
        let extra_ca: Option<Vec<u8>> = None;
        let store = match extra_ca.as_deref() {
            Some(pem) => S3Store::with_extra_ca_pem(&settings, credentials, pem),
            None => S3Store::new(&settings, credentials),
        }
        .map_err(|error| {
            // Re-wrap without echoing any property bag that might contain secrets.
            Error::invalid_argument(format!("invalid Iceberg S3 storage configuration: {error}"))
        })?;
        Ok(Self::S3 {
            sandbox,
            store: Arc::new(store),
        })
    }

    /// Whether this reader targets S3.
    pub fn is_s3(&self) -> bool {
        matches!(self, Self::S3 { .. })
    }

    /// Local sandbox when this is a filesystem reader.
    pub fn local_sandbox(&self) -> Option<&WarehouseSandbox> {
        match self {
            Self::Local { sandbox } => Some(sandbox),
            Self::S3 { .. } => None,
        }
    }

    /// S3 sandbox when this is an object-store reader.
    pub fn s3_sandbox(&self) -> Option<&S3WarehouseSandbox> {
        match self {
            Self::S3 { sandbox, .. } => Some(sandbox),
            Self::Local { .. } => None,
        }
    }

    /// Resolve \`namespace/table\` under the warehouse.
    pub fn table_root(&self, namespace: &str, table: &str) -> Result<ResolvedLocation> {
        match self {
            Self::Local { sandbox } => Ok(ResolvedLocation::Local(
                sandbox.table_root(namespace, table)?,
            )),
            Self::S3 { sandbox, .. } => {
                Ok(ResolvedLocation::S3(sandbox.table_root(namespace, table)?))
            }
        }
    }

    /// Validate \`location\` against the sandbox (relative local paths use \`base\`).
    pub fn resolve_in_sandbox(
        &self,
        location: &str,
        base: &ResolvedLocation,
        what: &str,
    ) -> Result<ResolvedLocation> {
        match self {
            Self::Local { sandbox } => {
                let base_path = match base {
                    ResolvedLocation::Local(path) => path.as_path(),
                    ResolvedLocation::S3(_) => {
                        return Err(Error::invalid_argument(format!(
                            "Iceberg {what} mixes local warehouse with S3 location '{location}'"
                        )));
                    }
                };
                Ok(ResolvedLocation::Local(
                    sandbox.resolve_existing(location, base_path, what)?,
                ))
            }
            Self::S3 { sandbox, .. } => {
                // Relative keys are resolved against the S3 table/base prefix.
                let absolute = match location.split_once("://") {
                    Some(_) => location.to_owned(),
                    None => join_s3_relative(base, location, what)?,
                };
                Ok(ResolvedLocation::S3(sandbox.resolve(&absolute, what)?))
            }
        }
    }

    /// Read the full object / file bytes after sandbox validation.
    pub async fn read_bytes(
        &self,
        location: &str,
        base: &ResolvedLocation,
        what: &str,
    ) -> Result<Bytes> {
        self.read_bytes_limited(location, base, what, None).await
    }

    /// Read bytes with an optional size cap. Metadata / Manifest callers should
    /// pass [`MAX_METADATA_OBJECT_BYTES`].
    pub async fn read_bytes_limited(
        &self,
        location: &str,
        base: &ResolvedLocation,
        what: &str,
        max_bytes: Option<usize>,
    ) -> Result<Bytes> {
        let resolved = self.resolve_in_sandbox(location, base, what)?;
        let bytes = self.read_resolved(&resolved, what).await?;
        if let Some(limit) = max_bytes
            && bytes.len() > limit
        {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} at {} exceeds size limit ({limit} bytes)",
                resolved.display()
            )));
        }
        Ok(bytes)
    }

    /// Read bytes for an already-resolved location.
    pub async fn read_resolved(&self, resolved: &ResolvedLocation, what: &str) -> Result<Bytes> {
        match (self, resolved) {
            (Self::Local { .. }, ResolvedLocation::Local(path)) => {
                let bytes = std::fs::read(path).map_err(|error| {
                    Error::invalid_argument(format!(
                        "cannot read Iceberg {what} {}: {error}",
                        path.display()
                    ))
                })?;
                Ok(Bytes::from(bytes))
            }
            (Self::S3 { store, sandbox, .. }, ResolvedLocation::S3(loc)) => {
                // Re-check containment before the network read.
                let _ = sandbox.resolve(&loc.to_uri(), what)?;
                // S3Store was constructed with the warehouse key as its prefix, so
                // ObjectStore paths are relative to the warehouse root.
                let relative = key_relative_to_prefix(loc, sandbox.prefix_segments(), what)?;
                let path = if relative.is_empty() {
                    ObjectPath::from("")
                } else {
                    ObjectPath::parse(&relative).map_err(|error| {
                        Error::invalid_argument(format!(
                            "Iceberg {what} key '{relative}' is not a valid object path: {error}"
                        ))
                    })?
                };
                let result = store.get(&path).await.map_err(|error| {
                    Error::invalid_argument(format!(
                        "cannot read Iceberg {what} {}: {error}",
                        loc.to_uri()
                    ))
                })?;
                let bytes = result.bytes().await.map_err(|error| {
                    Error::invalid_argument(format!(
                        "cannot read Iceberg {what} {}: {error}",
                        loc.to_uri()
                    ))
                })?;
                Ok(bytes)
            }
            _ => Err(Error::invalid_argument(format!(
                "Iceberg {what} location does not match the configured warehouse backend"
            ))),
        }
    }

    /// List object keys / child names under \`prefix\` (S3 only lists within sandbox).
    pub async fn list_prefix(&self, prefix: &ResolvedLocation) -> Result<Vec<String>> {
        match (self, prefix) {
            (Self::Local { sandbox }, ResolvedLocation::Local(path)) => {
                let resolved = if path.exists() {
                    std::fs::canonicalize(path).map_err(|error| {
                        Error::invalid_argument(format!(
                            "cannot list Iceberg prefix {}: {error}",
                            path.display()
                        ))
                    })?
                } else {
                    return Ok(Vec::new());
                };
                if !resolved.starts_with(sandbox.root()) {
                    return Err(Error::invalid_argument(format!(
                        "Iceberg list prefix '{}' is outside the warehouse",
                        path.display()
                    )));
                }
                let mut names = Vec::new();
                for entry in std::fs::read_dir(&resolved).map_err(|error| {
                    Error::invalid_argument(format!(
                        "cannot list Iceberg prefix {}: {error}",
                        path.display()
                    ))
                })? {
                    let entry = entry.map_err(|error| {
                        Error::invalid_argument(format!("cannot list Iceberg prefix: {error}"))
                    })?;
                    names.push(entry.file_name().to_string_lossy().into_owned());
                }
                names.sort();
                Ok(names)
            }
            (Self::S3 { store, sandbox, .. }, ResolvedLocation::S3(loc)) => {
                let _ = sandbox.resolve(&loc.to_uri(), "list prefix")?;
                let relative =
                    key_relative_to_prefix(loc, sandbox.prefix_segments(), "list prefix")?;
                let path = if relative.is_empty() {
                    None
                } else {
                    Some(ObjectPath::parse(&relative).map_err(|error| {
                        Error::invalid_argument(format!(
                            "Iceberg list prefix '{relative}' is not a valid object path: {error}"
                        ))
                    })?)
                };
                let list = store
                    .list_with_delimiter(path.as_ref())
                    .await
                    .map_err(|error| {
                        Error::invalid_argument(format!(
                            "cannot list Iceberg prefix {}: {error}",
                            loc.to_uri()
                        ))
                    })?;
                let mut names = Vec::new();
                for meta in list.objects {
                    names.push(meta.location.to_string());
                }
                for common in list.common_prefixes {
                    names.push(common.to_string());
                }
                names.sort();
                Ok(names)
            }
            _ => Err(Error::invalid_argument(
                "Iceberg list prefix does not match the configured warehouse backend",
            )),
        }
    }
}

/// Detect whether catalog properties select the S3 warehouse backend.
pub fn wants_s3_backend(properties: &BTreeMap<String, String>) -> bool {
    if properties
        .get("storage.backend")
        .map(|v| v.trim().eq_ignore_ascii_case("s3"))
        .unwrap_or(false)
    {
        return true;
    }
    properties
        .get("warehouse")
        .map(|v| v.trim().starts_with("s3://"))
        .unwrap_or(false)
}

/// Build sandbox + S3 settings + credentials from catalog properties.
///
/// Credential values are never returned inside error strings.
pub fn s3_config_from_properties(
    properties: &BTreeMap<String, String>,
) -> Result<(S3WarehouseSandbox, S3Settings, Credentials)> {
    if let Some(backend) = properties.get("storage.backend") {
        let backend = backend.trim();
        if !backend.is_empty()
            && !backend.eq_ignore_ascii_case("s3")
            && !backend.eq_ignore_ascii_case("local")
        {
            return Err(Error::invalid_argument(format!(
                "unsupported storage.backend '{backend}'; expected local or s3"
            )));
        }
        if backend.eq_ignore_ascii_case("local") {
            return Err(Error::invalid_argument(
                "storage.backend=local cannot be used with an S3 warehouse reader",
            ));
        }
    }

    let warehouse = properties
        .get("warehouse")
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::invalid_argument("Iceberg S3 catalog requires warehouse"))?;

    let endpoint = required_nonsecret(properties, "storage.endpoint")?;
    let bucket = required_nonsecret(properties, "storage.bucket")?;
    let access_key = required_secret(properties, "storage.access_key")?;
    let secret_key = required_secret(properties, "storage.secret_key")?;

    let sandbox = S3WarehouseSandbox::new(warehouse, Some(bucket))?;
    if sandbox.bucket() != bucket {
        return Err(Error::invalid_argument(
            "Iceberg warehouse bucket does not match storage.bucket",
        ));
    }

    let settings = S3Settings {
        endpoint: endpoint.to_owned(),
        bucket: bucket.to_owned(),
        prefix: sandbox.prefix_key(),
        region: "us-east-1".to_owned(),
        allow_http: false,
    };
    let credentials = Credentials::new(access_key, secret_key);
    Ok((sandbox, settings, credentials))
}

fn required_nonsecret<'a>(properties: &'a BTreeMap<String, String>, key: &str) -> Result<&'a str> {
    properties
        .get(key)
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::invalid_argument(format!("Iceberg S3 catalog requires {key}")))
}

fn required_secret(properties: &BTreeMap<String, String>, key: &str) -> Result<String> {
    // Confirm the key is classified sensitive so SHOW/Debug redaction covers it.
    debug_assert!(is_sensitive_property(key));
    properties
        .get(key)
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .map(|v| v.to_owned())
        .ok_or_else(|| Error::invalid_argument(format!("Iceberg S3 catalog requires {key}")))
}

fn join_s3_relative(base: &ResolvedLocation, relative: &str, what: &str) -> Result<String> {
    let ResolvedLocation::S3(base_loc) = base else {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} relative path '{relative}' requires an S3 base location"
        )));
    };
    if relative.is_empty() {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path is empty"
        )));
    }
    if relative.contains('\0') || relative.contains('\\') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{relative}' contains an illegal character"
        )));
    }
    let rel = relative.trim_start_matches('/');
    if rel.is_empty() {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path is empty"
        )));
    }
    if base_loc.key_segments.is_empty() {
        Ok(format!("s3://{}/{rel}", base_loc.bucket))
    } else {
        Ok(format!(
            "s3://{}/{}/{rel}",
            base_loc.bucket,
            base_loc.key_segments.join("/"),
        ))
    }
}

fn key_relative_to_prefix(loc: &S3Location, prefix: &[String], what: &str) -> Result<String> {
    if loc.key_segments.len() < prefix.len()
        || !loc
            .key_segments
            .iter()
            .zip(prefix.iter())
            .all(|(a, b)| a == b)
    {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{}' is outside the warehouse prefix",
            loc.to_uri()
        )));
    }
    Ok(loc.key_segments[prefix.len()..].join("/"))
}

/// Helper for tests / callers that already hold a local path base.
pub fn local_base(path: impl AsRef<Path>) -> ResolvedLocation {
    ResolvedLocation::Local(path.as_ref().to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wants_s3_from_backend_or_warehouse_scheme() {
        let mut props = BTreeMap::new();
        assert!(!wants_s3_backend(&props));
        props.insert("warehouse".into(), "/tmp/wh".into());
        assert!(!wants_s3_backend(&props));
        props.insert("warehouse".into(), "s3://bkt/wh".into());
        assert!(wants_s3_backend(&props));
        props.insert("warehouse".into(), "/tmp/wh".into());
        props.insert("storage.backend".into(), "s3".into());
        assert!(wants_s3_backend(&props));
    }

    #[test]
    fn s3_config_requires_endpoint_bucket_and_keys_without_leaking_secrets() {
        let mut props = BTreeMap::new();
        props.insert("warehouse".into(), "s3://bkt/wh".into());
        props.insert("storage.endpoint".into(), "http://127.0.0.1:9000".into());
        props.insert("storage.bucket".into(), "bkt".into());
        props.insert("storage.access_key".into(), "AKIA_TEST_KEY".into());
        // missing secret
        let err = s3_config_from_properties(&props).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("storage.secret_key"));
        assert!(!msg.contains("AKIA_TEST_KEY"));

        props.insert("storage.secret_key".into(), "super-secret-value".into());
        let (sandbox, settings, creds) = s3_config_from_properties(&props).unwrap();
        assert_eq!(sandbox.warehouse_uri(), "s3://bkt/wh");
        assert_eq!(settings.prefix, "wh");
        assert_eq!(settings.bucket, "bkt");
        let dbg = format!("{creds:?}");
        assert_eq!(dbg, "Credentials(<redacted>)");
        assert!(!format!("{sandbox:?}").contains("super-secret"));
    }

    #[test]
    fn reader_debug_redacts_credentials() {
        let mut props = BTreeMap::new();
        props.insert("warehouse".into(), "s3://bkt/wh".into());
        props.insert("storage.endpoint".into(), "http://127.0.0.1:9000".into());
        props.insert("storage.bucket".into(), "bkt".into());
        props.insert("storage.access_key".into(), "AKIA_TEST_KEY".into());
        props.insert("storage.secret_key".into(), "super-secret-value".into());
        let reader = IcebergObjectReader::s3_from_properties(&props).unwrap();
        let text = format!("{reader:?}");
        assert!(!text.contains("super-secret-value"));
        assert!(!text.contains("AKIA_TEST_KEY"));
        assert!(text.contains("s3://bkt/wh"));
    }

    #[test]
    fn rejects_oversized_local_metadata_bytes() {
        let dir = std::env::temp_dir().join(format!(
            "ferrolap-iceberg-size-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("big.meta");
        std::fs::write(&path, vec![b'x'; MAX_METADATA_OBJECT_BYTES + 8]).unwrap();
        let reader = IcebergObjectReader::local(dir.to_str().unwrap()).unwrap();
        let base = ResolvedLocation::Local(dir.clone());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt
            .block_on(reader.read_bytes_limited(
                &path.to_string_lossy(),
                &base,
                "metadata.json",
                Some(MAX_METADATA_OBJECT_BYTES),
            ))
            .unwrap_err();
        assert!(err.to_string().contains("exceeds size limit"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
