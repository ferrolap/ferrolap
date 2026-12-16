//! Local filesystem path sandbox for Iceberg warehouse reads (M9-1A review fix B2).
//!
//! Every local path an Iceberg filesystem catalog reads (\`metadata.json\`,
//! manifest list, manifests, Parquet data files) must resolve, after
//! \`canonicalize\` (which follows symlinks), inside the canonical warehouse root.

use std::path::{Component, Path, PathBuf};

use ferrolap_common::{Error, Result};

/// Canonical warehouse root used to confine local reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WarehouseSandbox {
    root: PathBuf,
}

impl WarehouseSandbox {
    /// Canonicalize the warehouse root (accepts a plain path or a \`file://\` URI).
    pub fn new(warehouse: &str) -> Result<Self> {
        let raw = local_path_text(warehouse, "warehouse")?;
        if raw.is_empty() {
            return Err(Error::invalid_argument("Iceberg warehouse path is empty"));
        }
        let root = std::fs::canonicalize(&raw).map_err(|error| {
            Error::invalid_argument(format!(
                "cannot resolve Iceberg warehouse '{warehouse}': {error}"
            ))
        })?;
        if !root.is_dir() {
            return Err(Error::invalid_argument(format!(
                "Iceberg warehouse '{warehouse}' is not a directory"
            )));
        }
        Ok(Self { root })
    }

    /// Canonical warehouse root.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Reject namespace / table names that are not a single safe path segment.
    pub fn check_segment(kind: &str, name: &str) -> Result<()> {
        let bad = name.is_empty()
            || name == "."
            || name.contains("..")
            || name.contains('/')
            || name.contains('\\')
            || name.contains('\0');
        if bad {
            return Err(Error::invalid_argument(format!(
                "invalid Iceberg {kind} name '{name}': must be a single path segment without '..', '/', '\\\\' or NUL"
            )));
        }
        Ok(())
    }

    /// Resolve \`namespace/table\` below the warehouse and verify it stays inside.
    pub fn table_root(&self, namespace: &str, table: &str) -> Result<PathBuf> {
        Self::check_segment("namespace", namespace)?;
        Self::check_segment("table", table)?;
        let candidate = self.root.join(namespace).join(table);
        match std::fs::canonicalize(&candidate) {
            Ok(resolved) => {
                self.ensure_inside(&resolved, "table directory", &candidate)?;
                Ok(resolved)
            }
            // Missing table: report later as table-not-found from the metadata read.
            Err(_) => Ok(candidate),
        }
    }

    /// Resolve a local path (\`file://\` URI, absolute or relative to \`base\`),
    /// canonicalize it and require it to be inside the warehouse.
    pub fn resolve_existing(&self, path: &str, base: &Path, what: &str) -> Result<PathBuf> {
        let text = local_path_text(path, what)?;
        if text.is_empty() {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path is empty"
            )));
        }
        let raw = Path::new(&text);
        if raw
            .components()
            .any(|component| matches!(component, Component::ParentDir))
        {
            return Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{path}' contains '..' and is rejected by the warehouse sandbox"
            )));
        }
        let joined = if raw.is_absolute() {
            raw.to_path_buf()
        } else {
            base.join(raw)
        };
        let resolved = std::fs::canonicalize(&joined).map_err(|error| {
            Error::invalid_argument(format!("cannot read Iceberg {what} {path}: {error}"))
        })?;
        self.ensure_inside(&resolved, what, &joined)?;
        Ok(resolved)
    }

    fn ensure_inside(&self, resolved: &Path, what: &str, original: &Path) -> Result<()> {
        if resolved.starts_with(&self.root) {
            Ok(())
        } else {
            Err(Error::invalid_argument(format!(
                "Iceberg {what} path '{}' resolves to '{}' outside the warehouse '{}'",
                original.display(),
                resolved.display(),
                self.root.display()
            )))
        }
    }
}

/// Convert a local path or \`file://\` URI to a filesystem path string.
fn local_path_text(path: &str, what: &str) -> Result<String> {
    if path.contains('\0') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path contains NUL"
        )));
    }
    if let Some(rest) = path.strip_prefix("file://") {
        // Only local authorities are supported: file:///abs or file://abs.
        if let Some(after) = rest.strip_prefix("localhost/") {
            return Ok(format!("/{after}"));
        }
        if !rest.starts_with('/') && !rest.is_empty() && rest.contains('/') {
            let authority = rest.split('/').next().unwrap_or_default();
            if !authority.is_empty() {
                return Err(Error::invalid_argument(format!(
                    "Iceberg {what} path '{path}' uses a non-local file URI authority"
                )));
            }
        }
        return percent_decode(rest, what);
    }
    if let Some((scheme, _)) = path.split_once("://") {
        return Err(Error::unsupported(format!(
            "Iceberg {what} path '{path}' uses unsupported scheme '{scheme}' for a filesystem catalog"
        )));
    }
    Ok(path.to_owned())
}

fn percent_decode(text: &str, what: &str) -> Result<String> {
    if !text.contains('%') {
        return Ok(text.to_owned());
    }
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok())
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| {
                    Error::invalid_argument(format!("Iceberg {what} path has an invalid escape"))
                })?;
            out.push(hex);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(out)
        .map_err(|_| Error::invalid_argument(format!("Iceberg {what} path is not UTF-8")))?;
    if decoded.contains('\0') {
        return Err(Error::invalid_argument(format!(
            "Iceberg {what} path contains NUL"
        )));
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unsafe_namespace_and_table_segments() {
        for bad in ["", ".", "..", "../x", "a/b", "a\\b", "a\0b", "ns.."] {
            assert!(
                WarehouseSandbox::check_segment("namespace", bad).is_err(),
                "{bad:?}"
            );
            assert!(
                WarehouseSandbox::check_segment("table", bad).is_err(),
                "{bad:?}"
            );
        }
        assert!(WarehouseSandbox::check_segment("namespace", "ns").is_ok());
        assert!(WarehouseSandbox::check_segment("table", "t.v2").is_ok());
    }

    #[test]
    fn rejects_parent_dir_and_outside_paths() {
        let tmp = std::env::temp_dir().join(format!("m9-sandbox-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let wh = tmp.join("wh");
        std::fs::create_dir_all(wh.join("ns/t")).unwrap();
        std::fs::write(tmp.join("outside.json"), b"{}").unwrap();
        std::fs::write(wh.join("ns/t/in.json"), b"{}").unwrap();
        let sandbox = WarehouseSandbox::new(&format!("file://{}", wh.display())).unwrap();
        let base = wh.join("ns/t");
        assert!(
            sandbox
                .resolve_existing("in.json", &base, "manifest")
                .is_ok()
        );
        assert!(
            sandbox
                .resolve_existing("../../outside.json", &base, "manifest")
                .is_err()
        );
        let outside = format!("file://{}", tmp.join("outside.json").display());
        assert!(
            sandbox
                .resolve_existing(&outside, &base, "data file")
                .is_err()
        );
        assert!(
            sandbox
                .resolve_existing(
                    tmp.join("outside.json").to_str().unwrap(),
                    &base,
                    "data file"
                )
                .is_err()
        );
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(tmp.join("outside.json"), wh.join("ns/t/link.json"))
                .unwrap();
            assert!(
                sandbox
                    .resolve_existing("link.json", &base, "manifest")
                    .is_err()
            );
        }
        assert!(sandbox.table_root("..", "t").is_err());
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
