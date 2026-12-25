//! Iceberg metadata version location helpers (M9-2C §4.2).
//!
//! Kept in a dedicated file so M9-2B partition-pruning work can stay out of the
//! shared load path as much as possible.

use ferrolap_common::{Error, Result};

/// Prefer `version-hint.text`, otherwise pick the largest `v<N>.metadata.json`.
///
/// `hint` is the raw contents of `version-hint.text` when present. `names` are
/// file names (not full paths) under the table's `metadata/` directory.
pub fn pick_metadata_filename(hint: Option<&str>, names: &[String]) -> Result<String> {
    if let Some(raw) = hint {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            // Hint may be a bare version number ("2") or a full file name.
            if let Some(name) = normalize_hint(trimmed) {
                return Ok(name);
            }
        }
    }
    let mut best: Option<(u64, String)> = None;
    for name in names {
        if let Some(version) = parse_metadata_version(name)
            && best.as_ref().is_none_or(|(v, _)| version > *v)
        {
            best = Some((version, name.clone()));
        }
    }
    best.map(|(_, name)| name).ok_or_else(|| {
        Error::invalid_argument(
            "Iceberg metadata directory has no v<N>.metadata.json and no usable version-hint.text",
        )
    })
}

fn normalize_hint(hint: &str) -> Option<String> {
    let file_name = hint.rsplit('/').next().unwrap_or(hint).trim();
    if file_name.is_empty() {
        return None;
    }
    if parse_metadata_version(file_name).is_some() {
        return Some(file_name.to_owned());
    }
    // Bare integer version.
    if file_name.chars().all(|c| c.is_ascii_digit()) {
        let version: u64 = file_name.parse().ok()?;
        return Some(format!("v{version}.metadata.json"));
    }
    None
}

/// Parse `v<N>.metadata.json` → `N`.
pub fn parse_metadata_version(file_name: &str) -> Option<u64> {
    let rest = file_name.strip_prefix('v')?;
    let (num, suffix) = rest.split_once('.')?;
    if suffix != "metadata.json" {
        return None;
    }
    if num.is_empty() || !num.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    num.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_version_hint_then_max_version() {
        let names = vec![
            "v1.metadata.json".to_owned(),
            "v2.metadata.json".to_owned(),
            "snap-x.avro".to_owned(),
        ];
        assert_eq!(
            pick_metadata_filename(Some("2"), &names).unwrap(),
            "v2.metadata.json"
        );
        assert_eq!(
            pick_metadata_filename(Some("v1.metadata.json"), &names).unwrap(),
            "v1.metadata.json"
        );
        assert_eq!(
            pick_metadata_filename(None, &names).unwrap(),
            "v2.metadata.json"
        );
        assert_eq!(
            pick_metadata_filename(None, &["v1.metadata.json".to_owned()]).unwrap(),
            "v1.metadata.json"
        );
    }

    #[test]
    fn rejects_empty_metadata_dir() {
        let err = pick_metadata_filename(None, &[]).unwrap_err();
        assert!(err.to_string().contains("v<N>.metadata.json"), "{err}");
    }
}
