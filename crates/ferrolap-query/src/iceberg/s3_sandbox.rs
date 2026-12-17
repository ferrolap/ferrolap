//! S3/MinIO warehouse sandbox for Iceberg object-store reads (M9-2A).
//!
//! Confines every \`s3://\` metadata / manifest / data location to an explicitly
//! configured warehouse prefix. Matching is path-segment based (so \`wh\` does
//! not admit \`wh2\`); no OS filesystem normalization is applied.

use std::fmt;

use ferrolap_common::{Error, Result};

/// Parsed \`s3://bucket/key...\` location (key may be empty for the bucket root).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Location {
    /// Bucket name (as it appears after \`s3://\`).
    pub bucket: String,
    /// Object key segments (no leading/trailing empty segments).
    pub key_segments: Vec<String>,
}

impl S3Location {
    /// Reconstruct \`s3://bucket/key\` (no trailing slash).
    pub fn to_uri(&self) -> String {
        if self.key_segments.is_empty() {
            format!("s3://{}", self.bucket)
        } else {
            format!("s3://{}/{}", self.bucket, self.key_segments.join("/"))
        }
    }

    /// Object key string (no leading slash); empty for bucket root.
    pub fn key(&self) -> String {
        self.key_segments.join("/")
    }
}

/// Warehouse root expressed as an \`s3://bucket/prefix\` location.
#[derive(Clone, PartialEq, Eq)]
pub struct S3WarehouseSandbox {
    root: S3Location,
}

impl fmt::Debug for S3WarehouseSandbox {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3WarehouseSandbox")
            .field("warehouse", &self.root.to_uri())
            .finish()
    }
}

impl S3WarehouseSandbox {
    /// Build a sandbox from a warehouse URI and optional \`storage.bucket\`.
    ///
    /// \`warehouse\` must be \`s3://<bucket>/<prefix>\` (prefix optional). When it is a
    /// relative prefix (no scheme), it is combined with \`storage_bucket\` into an
    /// \`s3://\` URI. When both provide a bucket, they must match.
    pub fn new(warehouse: &str, storage_bucket: Option<&str>) -> Result<Self> {
        let warehouse = warehouse.trim();
        if warehouse.is_empty() {
            return Err(Error::invalid_argument(
                "Iceberg S3 warehouse path is empty",
            ));
        }
        let uri = normalize_warehouse_uri(warehouse, storage_bucket)?;
        let root = parse_s3_location(&uri, "warehouse")?;
        if let Some(bucket) = storage_bucket.map(str::trim).filter(|b| !b.is_empty())
            && root.bucket != bucket
        {
            return Err(Error::invalid_argument(format!(
                "Iceberg warehouse bucket '{}' does not match storage.bucket '{bucket}'",
                root.bucket
            )));
        }
        Ok(Self { root })
    }

    /// Canonical warehouse URI (\`s3://bucket/prefix\`).
    pub fn warehouse_uri(&self) -> String {
        self.root.to_uri()
    }

    /// Warehouse bucket.
    pub fn bucket(&self) -> &str {
        &self.root.bucket
    }

    /// Warehouse key prefix (may be empty).
    pub fn prefix_key(&self) -> String {
        self.root.key()
    }

    /// Warehouse key segments.
    pub fn prefix_segments(&self) -> &[String] {
        &self.root.key_segments
    }

    /// Parse and validate that \`location\` is an \`s3://\` URI inside this warehouse.
    pub fn resolve(&self, location: &str, what: &str) -> Result<S3Location> {
        let loc = parse_s3_location(location, what)?;
        if loc.bucket != self.root.bucket {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' is outside the warehouse bucket '{}'",
                self.root.bucket
            )));
        }
        if !segments_under_prefix(&loc.key_segments, &self.root.key_segments) {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' escapes the warehouse prefix '{}'",
                self.root.to_uri()
            )));
        }
        Ok(loc)
    }

    /// Resolve \`namespace/table\` under the warehouse (segment-safe names).
    pub fn table_root(&self, namespace: &str, table: &str) -> Result<S3Location> {
        super::sandbox::WarehouseSandbox::check_segment("namespace", namespace)?;
        super::sandbox::WarehouseSandbox::check_segment("table", table)?;
        let mut key_segments = self.root.key_segments.clone();
        key_segments.push(namespace.to_owned());
        key_segments.push(table.to_owned());
        Ok(S3Location {
            bucket: self.root.bucket.clone(),
            key_segments,
        })
    }
}

fn normalize_warehouse_uri(warehouse: &str, storage_bucket: Option<&str>) -> Result<String> {
    if let Some((scheme, _)) = warehouse.split_once("://") {
        let scheme_l = scheme.to_ascii_lowercase();
        if scheme_l != "s3" {
            return Err(Error::invalid_argument(format!(
                "Iceberg S3 warehouse '{warehouse}' uses unsupported scheme '{scheme}'; expected s3://"
            )));
        }
        return Ok(warehouse.to_owned());
    }
    // Relative prefix: require storage.bucket and build s3://bucket/prefix.
    let bucket = storage_bucket
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .ok_or_else(|| {
            Error::invalid_argument(
                "Iceberg S3 warehouse without s3:// scheme requires storage.bucket",
            )
        })?;
    let prefix = warehouse.trim_matches('/');
    if prefix.is_empty() {
        Ok(format!("s3://{bucket}"))
    } else {
        Ok(format!("s3://{bucket}/{prefix}"))
    }
}

/// Parse \`s3://bucket[/key...]\` with static safety checks (no OS normalization).
pub fn parse_s3_location(location: &str, what: &str) -> Result<S3Location> {
    let location = location.trim();
    if location.is_empty() {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path is empty"
        )));
    }
    if location.contains('\0') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path contains NUL"
        )));
    }
    if location.contains('\\') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{location}' contains a backslash"
        )));
    }
    let Some(rest) = location.strip_prefix("s3://") else {
        if let Some((scheme, _)) = location.split_once("://") {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' uses unsupported scheme '{scheme}'; expected s3://"
            )));
        }
        // Also reject s3A:// etc via case variants that aren't "s3://".
        if location.len() >= 4 && location[..4].eq_ignore_ascii_case("s3:/") {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' uses unsupported scheme; expected s3://"
            )));
        }
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{location}' is not an s3:// URI"
        )));
    };

    // Reject percent-encoded traversal / separators before any decoding.
    reject_encoded_traversal(rest, location, what)?;

    // Reject authority userinfo and anything that isn't bucket[/key].
    if rest.contains('@') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{location}' must not contain user information"
        )));
    }

    let (bucket, key) = match rest.split_once('/') {
        Some((bucket, key)) => (bucket, key),
        None => (rest, ""),
    };
    if bucket.is_empty() {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{location}' is missing a bucket"
        )));
    }
    if bucket.contains('.') && bucket.eq_ignore_ascii_case("localhost") {
        // not a real restriction; buckets can have dots. keep simple.
    }
    if bucket.contains('\\') || bucket.contains('\0') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{location}' has an invalid bucket name"
        )));
    }

    let key_segments = split_key_segments(key, location, what)?;
    Ok(S3Location {
        bucket: bucket.to_owned(),
        key_segments,
    })
}

fn reject_encoded_traversal(rest: &str, location: &str, what: &str) -> Result<()> {
    let lower = rest.to_ascii_lowercase();
    // Percent-encoded dots / slashes / backslashes (any case already folded).
    let banned = ["%2e", "%2f", "%5c"];
    for token in banned {
        if lower.contains(token) {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' contains a percent-encoded path traversal or separator"
            )));
        }
    }
    Ok(())
}

fn split_key_segments(key: &str, location: &str, what: &str) -> Result<Vec<String>> {
    if key.is_empty() {
        return Ok(Vec::new());
    }
    // Reject duplicate slashes (empty segments) and trailing/leading empties via split.
    if key.contains("//") || key.starts_with('/') || key.ends_with('/') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path '{location}' contains an empty key segment"
        )));
    }
    let mut segments = Vec::new();
    for seg in key.split('/') {
        if seg.is_empty() {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' contains an empty key segment"
            )));
        }
        if seg == "." || seg == ".." {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' contains '{seg}' and is rejected by the S3 warehouse sandbox"
            )));
        }
        if seg.contains('\\') || seg.contains('\0') {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{location}' contains an invalid key segment"
            )));
        }
        segments.push(seg.to_owned());
    }
    Ok(segments)
}

/// Path-segment prefix check: \`wh\` does not match \`wh2\`.
fn segments_under_prefix(key: &[String], prefix: &[String]) -> bool {
    if key.len() < prefix.len() {
        return false;
    }
    key.iter().zip(prefix.iter()).all(|(a, b)| a == b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_in_warehouse_locations() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh/ice", Some("bkt")).unwrap();
        let loc = sb
            .resolve("s3://bkt/wh/ice/ns/t/metadata/v1.metadata.json", "metadata")
            .unwrap();
        assert_eq!(loc.bucket, "bkt");
        assert_eq!(
            loc.key_segments,
            vec!["wh", "ice", "ns", "t", "metadata", "v1.metadata.json"]
        );
    }

    #[test]
    fn rejects_sibling_prefix_collision() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", None).unwrap();
        assert!(
            sb.resolve("s3://bkt/wh2/ns/t/file.parquet", "data file")
                .is_err()
        );
        assert!(
            sb.resolve("s3://bkt/wh/ns/t/file.parquet", "data file")
                .is_ok()
        );
    }

    #[test]
    fn rejects_cross_bucket() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", Some("bkt")).unwrap();
        assert!(
            sb.resolve("s3://other/wh/ns/t/file.parquet", "data file")
                .is_err()
        );
    }

    #[test]
    fn rejects_dot_dot_and_dot_segments() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", None).unwrap();
        for bad in [
            "s3://bkt/wh/../secret",
            "s3://bkt/wh/./x",
            "s3://bkt/wh/a/../b",
        ] {
            assert!(sb.resolve(bad, "data file").is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_empty_segments_and_double_slash() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", None).unwrap();
        for bad in ["s3://bkt/wh//x", "s3://bkt//wh/x", "s3://bkt/wh/x/"] {
            assert!(sb.resolve(bad, "data file").is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_percent_encoded_traversal_case_insensitive() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", None).unwrap();
        for bad in [
            "s3://bkt/wh/%2e%2e/secret",
            "s3://bkt/wh/%2E%2E/secret",
            "s3://bkt/wh/%2e./secret",
            "s3://bkt/wh/.%2e/secret",
            "s3://bkt/wh/a%2fb",
            "s3://bkt/wh/a%2Fb",
            "s3://bkt/wh/a%5csecret",
            "s3://bkt/wh/a%5Csecret",
        ] {
            assert!(sb.resolve(bad, "data file").is_err(), "{bad}");
        }
    }

    #[test]
    fn rejects_backslash_and_nul() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", None).unwrap();
        assert!(sb.resolve("s3://bkt/wh/a\\b", "data file").is_err());
        assert!(sb.resolve("s3://bkt/wh/a\0b", "data file").is_err());
    }

    #[test]
    fn rejects_non_s3_schemes() {
        for bad in [
            "s3a://bkt/wh/x",
            "s3A://bkt/wh/x",
            "http://bkt/wh/x",
            "https://bkt/wh/x",
            "file:///tmp/x",
            "/tmp/x",
            "wh/x",
        ] {
            assert!(
                parse_s3_location(bad, "data file").is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn relative_warehouse_requires_storage_bucket() {
        assert!(S3WarehouseSandbox::new("wh/ice", None).is_err());
        let sb = S3WarehouseSandbox::new("wh/ice", Some("bkt")).unwrap();
        assert_eq!(sb.warehouse_uri(), "s3://bkt/wh/ice");
    }

    #[test]
    fn storage_bucket_mismatch_is_rejected() {
        assert!(S3WarehouseSandbox::new("s3://bkt/wh", Some("other")).is_err());
    }

    #[test]
    fn debug_does_not_hold_credentials() {
        let sb = S3WarehouseSandbox::new("s3://bkt/wh", None).unwrap();
        let text = format!("{sb:?}");
        assert!(text.contains("s3://bkt/wh"));
        assert!(!text.to_ascii_lowercase().contains("secret"));
        assert!(!text.to_ascii_lowercase().contains("access"));
    }
}
