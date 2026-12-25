//! `LoadTxnExt` compact JSON stored in `TxnRecord.ext`.
//!
//! The bytes are the raw UTF-8 object. The catalog base64-encodes them when it
//! writes the transaction record. Keys are emitted in the order fixed by
//! `docs/design/data-ingestion.md` §4.6.3.

use bytes::Bytes;

/// Statistics and request metadata carried on a load transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadTxnExt {
    /// Authenticated user. Empty when unknown.
    pub user: String,
    /// Client address. Empty when the connection has none.
    pub client_addr: String,
    /// HTTP path, without the query string.
    pub http_path: String,
    /// Reserved SQL fingerprint. Empty for Stream Load.
    pub statement_fingerprint: String,
    /// Routine Load job id. Zero for Stream Load.
    pub job_id: u64,
    /// Routine Load job epoch. Zero for Stream Load.
    pub job_epoch: u64,
    /// Partition ids. Empty in this version.
    pub partition_ids: Vec<u64>,
    /// Input file count. Zero for a streamed body.
    pub file_count: u64,
    /// Rows read from the body, excluding skipped header rows.
    pub number_total_rows: u64,
    /// Rows written.
    pub number_loaded_rows: u64,
    /// Rows rejected by parsing or conversion.
    pub number_filtered_rows: u64,
    /// Rows rejected by `where`. Always zero in this version.
    pub number_unselected_rows: u64,
    /// Request body bytes consumed.
    pub load_bytes: u64,
    /// Error samples, at most 4 KiB.
    pub error_summary: String,
    /// Error-log object id. Empty when no log file is written.
    pub error_log_ref: String,
    /// Non-fatal warnings, such as a clamped timeout.
    pub warnings: Vec<String>,
}

impl LoadTxnExt {
    /// A begin-time value with counters still at zero.
    pub fn begin(
        user: impl Into<String>,
        client_addr: impl Into<String>,
        http_path: impl Into<String>,
        warnings: Vec<String>,
    ) -> Self {
        Self {
            user: user.into(),
            client_addr: client_addr.into(),
            http_path: http_path.into(),
            statement_fingerprint: String::new(),
            job_id: 0,
            job_epoch: 0,
            partition_ids: Vec::new(),
            file_count: 0,
            number_total_rows: 0,
            number_loaded_rows: 0,
            number_filtered_rows: 0,
            number_unselected_rows: 0,
            load_bytes: 0,
            error_summary: String::new(),
            error_log_ref: String::new(),
            warnings,
        }
    }

    /// UTF-8 compact JSON. `error_summary` is truncated to 4 KiB.
    ///
    /// Keys are written in the fixed order from the ingestion design. This does
    /// not rely on `serde_json`'s map order, which sorts keys unless
    /// `preserve_order` is enabled for the whole build.
    pub fn encode(&self) -> Bytes {
        let summary = truncate_error_summary(&self.error_summary);
        let warnings = bounded_warnings(&self.warnings);
        let mut out = String::from("{\"format_version\":1");
        push_string(&mut out, "user", &self.user);
        push_string(&mut out, "client_addr", &self.client_addr);
        push_string(&mut out, "http_path", &self.http_path);
        push_string(
            &mut out,
            "statement_fingerprint",
            &self.statement_fingerprint,
        );
        push_u64(&mut out, "job_id", self.job_id);
        push_u64(&mut out, "job_epoch", self.job_epoch);
        push_raw(&mut out, "partition_ids", &json_string(&self.partition_ids));
        push_u64(&mut out, "file_count", self.file_count);
        push_u64(&mut out, "number_total_rows", self.number_total_rows);
        push_u64(&mut out, "number_loaded_rows", self.number_loaded_rows);
        push_u64(&mut out, "number_filtered_rows", self.number_filtered_rows);
        push_u64(
            &mut out,
            "number_unselected_rows",
            self.number_unselected_rows,
        );
        push_u64(&mut out, "load_bytes", self.load_bytes);
        push_string(&mut out, "error_summary", &summary);
        push_string(&mut out, "error_log_ref", &self.error_log_ref);
        push_raw(&mut out, "warnings", &json_string(&warnings));
        out.push('}');
        Bytes::from(out)
    }
}

/// Keep the persisted error sample text within 4 KiB (ingestion design §4.6.3 / §4.6.5).
pub(crate) fn truncate_error_summary(summary: &str) -> String {
    truncate_bytes(summary, 4096)
}

fn bounded_warnings(warnings: &[String]) -> Vec<String> {
    warnings
        .iter()
        .take(16)
        .map(|warning| truncate_bytes(warning, 200))
        .collect()
}

fn truncate_bytes(value: &str, max: usize) -> String {
    if value.len() <= max {
        return value.to_owned();
    }
    let mut end = max;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned()
}

fn json_string<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_owned())
}

fn push_raw(out: &mut String, key: &str, raw: &str) {
    out.push_str(",\"");
    out.push_str(key);
    out.push_str("\":");
    out.push_str(raw);
}

fn push_string(out: &mut String, key: &str, value: &str) {
    push_raw(out, key, &json_string(&value));
}

fn push_u64(out: &mut String, key: &str, value: u64) {
    push_raw(out, key, &value.to_string());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_keeps_key_order_and_truncates_summary() {
        let mut ext = LoadTxnExt::begin("root", "127.0.0.1", "/api/db/t/_stream_load", vec![]);
        ext.number_loaded_rows = 2;
        ext.error_summary = "é".repeat(5000);
        let bytes = ext.encode();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.starts_with("{\"format_version\":1,\"user\":\"root\""));
        assert!(text.contains("\"number_loaded_rows\":2"));
        assert!(text.contains("\"number_unselected_rows\":0"));
        assert!(text.len() < 4096 + 800, "{len}", len = text.len());
        let parsed: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed["format_version"], 1);
        assert_eq!(parsed["user"], "root");
        assert_eq!(parsed["number_unselected_rows"], 0);
        assert!(parsed["warnings"].as_array().unwrap().is_empty());
        let mut cursor = 0;
        for key in [
            "format_version",
            "user",
            "client_addr",
            "http_path",
            "statement_fingerprint",
            "job_id",
            "job_epoch",
            "partition_ids",
            "file_count",
            "number_total_rows",
            "number_loaded_rows",
            "number_filtered_rows",
            "number_unselected_rows",
            "load_bytes",
            "error_summary",
            "error_log_ref",
            "warnings",
        ] {
            let at = text[cursor..]
                .find(&format!("\"{key}\""))
                .unwrap_or_else(|| panic!("missing {key} in {text}"));
            cursor += at + 1;
        }
    }
}
