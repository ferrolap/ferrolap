//! User-facing text for `FILES()` and `storage.files_allowed_dirs`.
//!
//! New messages for this path live here so they can be reviewed in one place.

use crate::{Error, Result};

/// `FILES()` was called without both `path` and `format`.
pub const REQUIRES_PATH_AND_FORMAT: &str = "FILES() requires path and format";

/// An argument was not `name = 'string'`.
pub const ARGUMENTS_MUST_BE_NAME_EQ_STRING: &str = "FILES() arguments must be name = string";

/// `s3://`, `http://`, and any other URL scheme.
pub const URL_SCHEME: &str = "FILES() does not support URL schemes";

/// `*`, `?`, or `[` in the path. Globbing is not part of this slice.
pub const GLOB: &str = "FILES() does not support glob patterns";

/// `storage.files_allowed_dirs` is empty, so `FILES()` is off.
pub const EMPTY_WHITELIST: &str = "FILES() is disabled because storage.files_allowed_dirs is empty";

/// `path` was present but empty.
pub const PATH_EMPTY: &str = "FILES() path must not be empty";

/// The path contains a NUL byte.
pub const PATH_NUL: &str = "FILES() path must not contain a NUL byte";

/// The canonical path is not valid UTF-8.
pub const PATH_UTF8: &str = "FILES() path must be valid UTF-8";

/// Canonicalize failed because the path does not exist.
pub const NOT_FOUND: &str = "FILES() path not found";

/// The canonical path exists but is not a regular file.
pub const NOT_A_FILE: &str = "FILES() path must be a file";

/// The canonical path is outside every whitelist directory.
pub const OUTSIDE: &str = "FILES() path is outside storage.files_allowed_dirs";

/// DataFusion could not infer or open the file after the path check passed.
pub const CANNOT_READ: &str = "FILES() cannot read the file";

/// `WITH ORDINALITY` is not accepted on `FILES()`.
pub const ORDINALITY: &str = "FILES() does not support WITH ORDINALITY";

/// A `SETTINGS` clause is not accepted on `FILES()`.
pub const SETTINGS: &str = "FILES() does not support SETTINGS";

/// `column_separator` did not decode to one byte.
pub const COLUMN_SEPARATOR_ONE_BYTE: &str = "FILES() column_separator must be exactly one byte";

/// A `storage.files_allowed_dirs` entry is empty, a URL, or a glob.
pub const CONFIG_DIRS: &str = "storage.files_allowed_dirs entries must be local directories";

/// `FILES() argument '{name}' is duplicated`.
pub fn duplicate_argument(name: &str) -> String {
    format!("FILES() argument '{name}' is duplicated")
}

/// `FILES() argument '{name}' is not supported`.
pub fn unsupported_argument(name: &str) -> String {
    format!("FILES() argument '{name}' is not supported")
}

/// `FILES() format '{format}' is not supported`.
pub fn unsupported_format(format: &str) -> String {
    format!("FILES() format '{format}' is not supported")
}

/// Reject a config entry that is not a plain local directory path.
///
/// Existence is not required at startup. The read path canonicalizes entries
/// that exist and ignores the rest.
pub fn validate_entries(entries: &[String]) -> Result<()> {
    if entries.iter().any(|entry| !is_local_directory_entry(entry)) {
        return Err(Error::invalid_argument(CONFIG_DIRS));
    }
    Ok(())
}

/// True when `entry` has no URL scheme, glob metacharacter, or NUL, and is non-empty.
pub fn is_local_directory_entry(entry: &str) -> bool {
    !entry.is_empty() && !entry.contains('\0') && !has_url_scheme(entry) && !has_glob(entry)
}

/// True when `path` starts with a scheme such as `s3://` or `http://`.
pub fn has_url_scheme(path: &str) -> bool {
    let Some((scheme, _)) = path.split_once("://") else {
        return false;
    };
    let mut chars = scheme.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() => {}
        _ => return false,
    }
    chars.all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '.' | '-'))
}

/// True when `path` contains a glob metacharacter (`*`, `?`, or `[`).
pub fn has_glob(path: &str) -> bool {
    path.contains('*') || path.contains('?') || path.contains('[')
}
