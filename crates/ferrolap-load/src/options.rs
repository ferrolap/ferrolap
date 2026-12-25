//! Stream Load header parsing.
//!
//! Names are matched case-insensitively. The caller strips standard HTTP
//! headers before calling [`parse_load_headers`].

use std::collections::BTreeMap;
use std::time::Duration;

use ferrolap_catalog::TableMeta;
use ferrolap_common::{Error, ErrorKind, Result};

use crate::column_name_matches;
use crate::csv::CsvDialect;
use crate::transform::{ColumnItem, LoadTransform, normalize_plain_ident, parse_columns_items};

/// JSON body shape selected by `strip_outer_array` and `read_json_by_line`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonMode {
    /// One JSON object. Both switches are false.
    Object,
    /// A JSON array of objects. `strip_outer_array` is true.
    Array,
    /// One JSON object per `\n`-delimited line. `read_json_by_line` is true.
    Lines,
}

/// Decoder selected by the `format` header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoadFormat {
    /// CSV with the parsed dialect.
    Csv(CsvDialect),
    /// JSON in [`JsonMode`].
    Json(JsonMode),
}

/// Limits applied while parsing `timeout`.
#[derive(Clone, Copy, Debug)]
pub struct TimeoutLimits {
    /// `http.stream_load_max_timeout`.
    pub max_timeout: Duration,
    /// `storage.txn_timeout`. The effective timeout never exceeds this.
    pub txn_timeout: Duration,
}

/// How CSV fields line up with table columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnBinding {
    /// CSV field index for each table column, or `None` when the column is unmapped.
    pub sources: Vec<Option<usize>>,
    /// Number of CSV fields a data row must have.
    pub expected_fields: usize,
}

/// Options that passed header validation.
#[derive(Clone, Debug)]
pub struct LoadOptions {
    /// Caller label, or `None` when the server should generate one.
    pub label: Option<String>,
    /// CSV dialect or JSON shape.
    pub format: LoadFormat,
    /// Column mapping for the pure-mapping fast path.
    pub binding: ColumnBinding,
    /// Compiled expression and `where` filter plan. `None` on the pure-mapping fast path.
    pub transform: Option<LoadTransform>,
    /// `strict_mode`. Default false.
    pub strict_mode: bool,
    /// `max_filter_ratio` in parts per million.
    pub max_filter_ratio_ppm: u64,
    /// Timeout after clamping.
    pub timeout: Duration,
    /// Warnings that do not change [`crate::LoadStatus::Success`].
    pub warnings: Vec<String>,
}

const SEMANTIC_UNSUPPORTED: &[&str] = &[
    "partitions",
    "merge_type",
    "delete",
    "partial_columns",
    "sequence_col",
    "hidden_columns",
];

/// Parse Stream Load headers into [`LoadOptions`].
///
/// `headers` are `(name, value)` pairs. Names are compared case-insensitively.
/// A recognized header that appears twice with different values is rejected.
/// An unknown header is ignored and listed in [`LoadOptions::warnings`], even
/// when the same name is repeated with a different value. `two_phase_commit: true`
/// and formats other than `csv` and `json` return [`ErrorKind::Unsupported`].
/// `columns` expressions and `where` are validated before a label is reserved.
/// `strip_outer_array` and
/// `read_json_by_line` both true, or a header that belongs to the other format,
/// return [`ErrorKind::InvalidArgument`] before a label is reserved.
pub fn parse_load_headers(
    headers: &[(impl AsRef<str>, impl AsRef<str>)],
    table: &TableMeta,
    limits: TimeoutLimits,
) -> Result<LoadOptions> {
    let mut map: BTreeMap<String, String> = BTreeMap::new();
    let mut strip_seen = Vec::new();
    let mut line_seen = Vec::new();
    for (name, value) in headers {
        let name = name.as_ref().trim().to_ascii_lowercase();
        if name.is_empty() {
            return Err(Error::invalid_argument("empty stream load header name"));
        }
        let value = value.as_ref().to_owned();
        // JSON switches are not known CSV headers. Repeated false values must
        // warn, not fail, and a later `true` must still be visible.
        if name == "strip_outer_array" {
            strip_seen.push(value);
            continue;
        }
        if name == "read_json_by_line" {
            line_seen.push(value);
            continue;
        }
        if let Some(previous) = map.get(&name) {
            if previous != &value && known_header(&name) {
                return Err(Error::invalid_argument(format!(
                    "header '{name}' appears more than once with different values"
                )));
            }
            continue;
        }
        map.insert(name, value);
    }
    for name in SEMANTIC_UNSUPPORTED {
        if map.contains_key(*name) {
            return Err(Error::unsupported(format!(
                "stream load header '{name}' is not supported"
            )));
        }
    }
    if let Some(value) = map.get("two_phase_commit")
        && truth(value)?
    {
        return Err(Error::unsupported(
            "two_phase_commit is not supported in this version",
        ));
    }
    let format_name = map
        .get("format")
        .map(|value| value.trim().to_ascii_lowercase());
    let (binding, transform) = bind_columns_and_transform(
        map.get("columns").map(String::as_str),
        map.get("where").map(String::as_str),
        table,
    )?;
    let strict_mode = match map.get("strict_mode") {
        Some(value) => truth(value)?,
        None => false,
    };
    let max_filter_ratio_ppm = match map.get("max_filter_ratio") {
        Some(value) => parse_ratio_ppm(value)?,
        None => 0,
    };
    let (timeout, timeout_warning) = clamp_timeout(map.get("timeout").map(String::as_str), limits)?;

    let mut warnings = Vec::new();
    if let Some(warning) = timeout_warning {
        warnings.push(warning);
    }
    for name in map.keys() {
        if !known_header(name) {
            warnings.push(format!("unknown header '{name}' ignored"));
        }
    }
    let label = match map.get("label") {
        Some(value) => {
            let label = value.trim();
            if label.is_empty() {
                return Err(Error::invalid_argument(
                    "stream load label must not be empty",
                ));
            }
            Some(label.to_owned())
        }
        None => None,
    };
    let format = match format_name.as_deref() {
        None | Some("csv") => {
            // True is rejected. Any other value stays an unknown header and warns.
            if strip_seen.iter().any(|value| header_is_true(value)) {
                return Err(Error::invalid_argument(
                    "header 'strip_outer_array' is not valid for format=csv",
                ));
            }
            if line_seen.iter().any(|value| header_is_true(value)) {
                return Err(Error::invalid_argument(
                    "header 'read_json_by_line' is not valid for format=csv",
                ));
            }
            if !strip_seen.is_empty() {
                warnings.push("unknown header 'strip_outer_array' ignored".to_owned());
            }
            if !line_seen.is_empty() {
                warnings.push("unknown header 'read_json_by_line' ignored".to_owned());
            }
            let separator = match map.get("column_separator") {
                Some(value) => unescape(value)?,
                None => b"\t".to_vec(),
            };
            let delimiter = resolve_alias(&map, "row_delimiter", "line_delimiter", b"\n")?;
            let enclose = optional_byte(&map, "enclose")?;
            let escape = optional_byte(&map, "escape")?;
            let skip_rows = resolve_skip(&map)?;
            let dialect = CsvDialect {
                separator,
                delimiter,
                enclose,
                escape,
                skip_rows,
            };
            dialect.validate()?;
            // A single-byte column separator equal to `enclose` makes field
            // boundaries ambiguous, so reject it before a label is reserved.
            // Multi-byte separators cannot equal the single `enclose` byte.
            if let Some(enclose) = dialect.enclose
                && dialect.separator.as_slice() == [enclose]
            {
                return Err(Error::invalid_argument(
                    "header 'enclose' must not be the same as 'column_separator'",
                ));
            }
            LoadFormat::Csv(dialect)
        }
        Some("json") => {
            for name in CSV_ONLY_HEADERS {
                if map.contains_key(*name) {
                    return Err(Error::invalid_argument(format!(
                        "header '{name}' is not valid for format=json"
                    )));
                }
            }
            let strip = json_switch(&strip_seen, "strip_outer_array")?;
            let by_line = json_switch(&line_seen, "read_json_by_line")?;
            if strip && by_line {
                return Err(Error::invalid_argument(
                    "strip_outer_array and read_json_by_line cannot both be true",
                ));
            }
            let mode = if strip {
                JsonMode::Array
            } else if by_line {
                JsonMode::Lines
            } else {
                JsonMode::Object
            };
            LoadFormat::Json(mode)
        }
        Some(other) => {
            return Err(Error::unsupported(format!(
                "format={other} is not supported"
            )));
        }
    };
    Ok(LoadOptions {
        label,
        format,
        binding,
        transform,
        strict_mode,
        max_filter_ratio_ppm,
        timeout,
        warnings,
    })
}

fn known_header(name: &str) -> bool {
    matches!(
        name,
        "label"
            | "format"
            | "column_separator"
            | "row_delimiter"
            | "line_delimiter"
            | "columns"
            | "skip_header"
            | "skip_lines"
            | "enclose"
            | "escape"
            | "max_filter_ratio"
            | "strict_mode"
            | "timeout"
            | "two_phase_commit"
            | "where"
            | "partitions"
            | "merge_type"
            | "delete"
            | "partial_columns"
            | "sequence_col"
            | "hidden_columns"
    )
}

const CSV_ONLY_HEADERS: &[&str] = &[
    "column_separator",
    "row_delimiter",
    "line_delimiter",
    "enclose",
    "escape",
    "skip_header",
    "skip_lines",
];

fn header_is_true(value: &str) -> bool {
    matches!(value.trim().to_ascii_lowercase().as_str(), "true" | "1")
}

fn json_switch(values: &[String], name: &str) -> Result<bool> {
    let Some(first) = values.first() else {
        return Ok(false);
    };
    if values.iter().any(|value| value != first) {
        return Err(Error::invalid_argument(format!(
            "header '{name}' appears more than once with different values"
        )));
    }
    truth(first)
}

fn resolve_alias(
    map: &BTreeMap<String, String>,
    left: &str,
    right: &str,
    default_literal: &[u8],
) -> Result<Vec<u8>> {
    match (map.get(left), map.get(right)) {
        (Some(a), Some(b)) if a != b => Err(Error::invalid_argument(format!(
            "headers '{left}' and '{right}' are both set and differ"
        ))),
        (Some(value), _) | (None, Some(value)) => unescape(value),
        (None, None) => Ok(default_literal.to_vec()),
    }
}

fn resolve_skip(map: &BTreeMap<String, String>) -> Result<u64> {
    match (map.get("skip_header"), map.get("skip_lines")) {
        (Some(a), Some(b)) if a != b => Err(Error::invalid_argument(
            "headers 'skip_header' and 'skip_lines' are both set and differ",
        )),
        (Some(value), _) | (None, Some(value)) => parse_u64(value, "skip_header"),
        (None, None) => Ok(0),
    }
}

fn bind_columns_and_transform(
    columns: Option<&str>,
    where_sql: Option<&str>,
    table: &TableMeta,
) -> Result<(ColumnBinding, Option<LoadTransform>)> {
    let parsed_items = match columns {
        Some(raw) => Some(parse_columns_items(raw)?),
        None => None,
    };
    let has_expr = parsed_items.as_ref().is_some_and(|items| {
        items
            .iter()
            .any(|item| matches!(item, ColumnItem::Assign { .. }))
    });

    // Pure column mapping fast path: no '=' assignments and no 'where'.
    if !has_expr && where_sql.is_none() {
        let binding = bind_plain_columns(parsed_items.as_deref(), table)?;
        return Ok((binding, None));
    }

    // Expression or `where` path: normalize plain identifiers and compile plan.
    let normalized_items = match parsed_items {
        Some(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    ColumnItem::Plain(raw) => {
                        out.push(ColumnItem::Plain(normalize_plain_ident(&raw)?));
                    }
                    assign @ ColumnItem::Assign { .. } => out.push(assign),
                }
            }
            Some(out)
        }
        None => None,
    };
    let transform = LoadTransform::prepare(normalized_items.as_deref(), where_sql, table)?;
    let binding = ColumnBinding {
        sources: vec![None; table.columns.len()],
        expected_fields: transform.expected_fields(),
    };
    Ok((binding, Some(transform)))
}

fn bind_plain_columns(items: Option<&[ColumnItem]>, table: &TableMeta) -> Result<ColumnBinding> {
    let Some(items) = items else {
        return Ok(ColumnBinding {
            sources: (0..table.columns.len()).map(Some).collect(),
            expected_fields: table.columns.len(),
        });
    };
    let mut sources = vec![None; table.columns.len()];
    let mut expected = 0usize;
    for (index, item) in items.iter().enumerate() {
        let ColumnItem::Plain(name) = item else {
            return Err(Error::internal(
                "stream load plain column binding received an assignment",
            ));
        };
        let mut found = None;
        for (column_index, column) in table.columns.iter().enumerate() {
            if column_name_matches(name, &column.name) {
                if found.is_some() {
                    return Err(Error::invalid_argument(format!(
                        "stream load column '{name}' is ambiguous"
                    )));
                }
                found = Some(column_index);
            }
        }
        let Some(column_index) = found else {
            return Err(Error::new(
                ErrorKind::ColumnNotFound,
                format!("stream load column '{name}' not found"),
            ));
        };
        if sources[column_index].is_some() {
            return Err(Error::invalid_argument(format!(
                "stream load column '{}' is listed more than once",
                table.columns[column_index].name
            )));
        }
        sources[column_index] = Some(index);
        expected += 1;
    }
    Ok(ColumnBinding {
        sources,
        expected_fields: expected,
    })
}

fn optional_byte(map: &BTreeMap<String, String>, name: &str) -> Result<Option<u8>> {
    let Some(value) = map.get(name) else {
        return Ok(None);
    };
    let bytes = unescape(value)?;
    if bytes.len() != 1 {
        return Err(Error::invalid_argument(format!(
            "header '{name}' must be a single byte"
        )));
    }
    Ok(Some(bytes[0]))
}

fn truth(value: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(Error::invalid_argument(format!(
            "expected a boolean, got {value:?}"
        ))),
    }
}

/// Parse `skip_header` with the Stream Load rule, for `FILES()`.
pub(crate) fn parse_skip_header(value: &str) -> Result<u64> {
    parse_u64(value, "skip_header")
}

fn parse_u64(value: &str, name: &str) -> Result<u64> {
    let value = value.trim();
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::invalid_argument(format!(
            "header '{name}' must be a non-negative integer"
        )));
    }
    value
        .parse()
        .map_err(|_| Error::invalid_argument(format!("header '{name}' is out of range")))
}

/// Parse a ratio in `[0, 1]` into ppm, truncating past 6 decimal places.
pub fn parse_ratio_ppm(raw: &str) -> Result<u64> {
    let raw = raw.trim();
    if raw.is_empty()
        || raw
            .bytes()
            .any(|byte| matches!(byte, b'e' | b'E' | b'+' | b'-'))
    {
        return Err(ratio_error());
    }
    let (int_part, frac) = match raw.split_once('.') {
        Some((int_part, frac)) => (int_part, frac),
        None => (raw, ""),
    };
    if int_part.is_empty()
        || !int_part.bytes().all(|byte| byte.is_ascii_digit())
        || !frac.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(ratio_error());
    }
    let int_val: u64 = int_part.parse().map_err(|_| ratio_error())?;
    if int_val > 1 || (int_val == 1 && frac.bytes().any(|byte| byte != b'0')) {
        return Err(ratio_error());
    }
    if int_val == 1 {
        return Ok(1_000_000);
    }
    let mut ppm = 0u64;
    for (index, byte) in frac.bytes().take(6).enumerate() {
        ppm += u64::from(byte - b'0') * 10u64.pow(5 - index as u32);
    }
    Ok(ppm)
}

fn ratio_error() -> Error {
    Error::invalid_argument("max_filter_ratio must be a decimal from 0 to 1 without an exponent")
}

fn clamp_timeout(raw: Option<&str>, limits: TimeoutLimits) -> Result<(Duration, Option<String>)> {
    let requested = match raw {
        Some(value) => parse_seconds(value)?,
        None => Duration::from_secs(10 * 60),
    };
    if requested.is_zero() {
        return Err(Error::invalid_argument("timeout must be greater than 0"));
    }
    let limit = limits.max_timeout.min(limits.txn_timeout);
    if requested > limit {
        let source = if limits.max_timeout <= limits.txn_timeout {
            "stream_load_max_timeout"
        } else {
            "txn_timeout"
        };
        let warning = format!(
            "timeout {}s exceeds {source} {}s, clamped to {}s",
            requested.as_secs(),
            limit.as_secs(),
            limit.as_secs()
        );
        Ok((limit, Some(warning)))
    } else {
        Ok((requested, None))
    }
}

fn parse_seconds(raw: &str) -> Result<Duration> {
    let raw = raw.trim();
    if raw.is_empty() || raw == "0" || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Error::invalid_argument(
            "timeout must be a positive number of seconds",
        ));
    }
    let secs: u64 = raw
        .parse()
        .map_err(|_| Error::invalid_argument("timeout is out of range"))?;
    if secs == 0 {
        return Err(Error::invalid_argument(
            "timeout must be a positive number of seconds",
        ));
    }
    Ok(Duration::from_secs(secs))
}

/// Decode `\t`, `\n`, `\r`, `\\`, and `\xHH` into bytes.
pub(crate) fn unescape(input: &str) -> Result<Vec<u8>> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'\\' {
            out.push(bytes[index]);
            index += 1;
            continue;
        }
        index += 1;
        if index >= bytes.len() {
            return Err(Error::invalid_argument("trailing escape in header value"));
        }
        match bytes[index] {
            b't' => out.push(b'\t'),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b'\\' => out.push(b'\\'),
            b'x' => {
                if index + 2 >= bytes.len() {
                    return Err(Error::invalid_argument(
                        "\\x escape needs two hexadecimal digits",
                    ));
                }
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).map_err(|_| {
                    Error::invalid_argument("\\x escape needs two hexadecimal digits")
                })?;
                let value = u8::from_str_radix(hex, 16).map_err(|_| {
                    Error::invalid_argument("\\x escape needs two hexadecimal digits")
                })?;
                out.push(value);
                index += 3;
                continue;
            }
            _ => {
                return Err(Error::invalid_argument(
                    "unsupported escape in header value",
                ));
            }
        }
        index += 1;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::ColumnMeta;
    use ferrolap_common::{ColumnId, DbId, TableId};
    use ferrolap_types::LogicalType;

    fn table() -> TableMeta {
        TableMeta::duplicate_column(
            TableId(1),
            DbId(1),
            "t",
            vec![
                ColumnMeta {
                    id: ColumnId(1),
                    name: "id".to_owned(),
                    logical_type: LogicalType::BigInt,
                    nullable: false,
                    comment: None,
                },
                ColumnMeta {
                    id: ColumnId(2),
                    name: "name".to_owned(),
                    logical_type: LogicalType::Varchar { chars: 8 },
                    nullable: true,
                    comment: None,
                },
            ],
        )
    }

    fn limits() -> TimeoutLimits {
        TimeoutLimits {
            max_timeout: Duration::from_secs(1800),
            txn_timeout: Duration::from_secs(1800),
        }
    }

    #[test]
    fn defaults_and_ratio_truncation() {
        let options = parse_load_headers(&[] as &[(&str, &str)], &table(), limits()).unwrap();
        let LoadFormat::Csv(dialect) = options.format else {
            panic!("default format is csv");
        };
        assert_eq!(dialect.separator, b"\t");
        assert_eq!(dialect.delimiter, b"\n");
        assert!(!options.strict_mode);
        assert_eq!(options.max_filter_ratio_ppm, 0);
        assert_eq!(options.timeout, Duration::from_secs(600));
        assert_eq!(options.binding.expected_fields, 2);
        assert_eq!(parse_ratio_ppm("0").unwrap(), 0);
        assert_eq!(parse_ratio_ppm("1").unwrap(), 1_000_000);
        assert_eq!(parse_ratio_ppm("0.5").unwrap(), 500_000);
        assert_eq!(parse_ratio_ppm("0.0000015").unwrap(), 1);
        assert!(parse_ratio_ppm("1e-1").is_err());
        assert!(parse_ratio_ppm("-0.1").is_err());
        assert!(parse_ratio_ppm("1.1").is_err());
    }

    #[test]
    fn column_mapping_is_case_insensitive_and_reports_missing() {
        let options = parse_load_headers(&[("columns", "Name, ID")], &table(), limits()).unwrap();
        assert_eq!(options.binding.sources, vec![Some(1), Some(0)]);
        assert_eq!(options.binding.expected_fields, 2);
        let err = parse_load_headers(&[("columns", "id")], &table(), limits()).unwrap();
        assert_eq!(err.binding.sources, vec![Some(0), None]);
        let missing = parse_load_headers(&[("columns", "nope")], &table(), limits()).unwrap_err();
        assert_eq!(missing.kind(), &ErrorKind::ColumnNotFound);
        assert!(options.transform.is_none());
        let expr = parse_load_headers(
            &[("columns", "id, raw_name, name = upper(raw_name)")],
            &table(),
            limits(),
        )
        .unwrap();
        assert!(expr.transform.is_some());
        let unknown = parse_load_headers(&[("columns", "id,name=upper(name)")], &table(), limits())
            .unwrap_err();
        assert_eq!(unknown.kind(), &ErrorKind::InvalidArgument);
    }

    #[test]
    fn aliases_semantic_headers_and_timeout_warning() {
        let err = parse_load_headers(
            &[("row_delimiter", "\n"), ("line_delimiter", "|")],
            &table(),
            limits(),
        )
        .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        let err = parse_load_headers(&[("delete", "true")], &table(), limits()).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        let with_where = parse_load_headers(&[("where", "id > 0")], &table(), limits()).unwrap();
        assert!(with_where.transform.is_some());
        let err = parse_load_headers(&[("format", "parquet")], &table(), limits()).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        let err =
            parse_load_headers(&[("two_phase_commit", "true")], &table(), limits()).unwrap_err();
        assert!(err.message().contains("two_phase_commit"));
        let options = parse_load_headers(
            &[("timeout", "7200"), ("x_custom", "1")],
            &table(),
            limits(),
        )
        .unwrap();
        assert_eq!(options.timeout, Duration::from_secs(1800));
        assert!(
            options.warnings.iter().any(|warning| {
                warning.contains("timeout 7200s exceeds stream_load_max_timeout 1800s")
            }),
            "{:?}",
            options.warnings
        );
        assert!(
            options
                .warnings
                .iter()
                .any(|warning| warning.contains("x_custom"))
        );
        let conflicted =
            parse_load_headers(&[("x_custom", "1"), ("x_custom", "2")], &table(), limits())
                .unwrap();
        assert!(
            conflicted
                .warnings
                .iter()
                .any(|warning| warning.contains("unknown header 'x_custom' ignored")),
            "{:?}",
            conflicted.warnings
        );
        let duplicate_label =
            parse_load_headers(&[("label", "a"), ("label", "b")], &table(), limits()).unwrap_err();
        assert_eq!(duplicate_label.kind(), &ErrorKind::InvalidArgument);
    }

    #[test]
    fn json_and_csv_headers_are_rejected_for_the_other_format() {
        let both = parse_load_headers(
            &[
                ("format", "json"),
                ("strip_outer_array", "true"),
                ("read_json_by_line", "true"),
            ],
            &table(),
            limits(),
        )
        .unwrap_err();
        assert_eq!(both.kind(), &ErrorKind::InvalidArgument);
        assert!(both.message().contains("cannot both be true"));

        let separator = parse_load_headers(
            &[("format", "json"), ("column_separator", ",")],
            &table(),
            limits(),
        )
        .unwrap_err();
        assert_eq!(separator.kind(), &ErrorKind::InvalidArgument);
        assert!(separator.message().contains("column_separator"));

        let enclose = parse_load_headers(
            &[("format", "json"), ("skip_header", "1")],
            &table(),
            limits(),
        )
        .unwrap_err();
        assert_eq!(enclose.kind(), &ErrorKind::InvalidArgument);

        let csv_true =
            parse_load_headers(&[("strip_outer_array", "true")], &table(), limits()).unwrap_err();
        assert_eq!(csv_true.kind(), &ErrorKind::InvalidArgument);
        // Omitting `format` is csv, so the same switch is rejected.
        let omitted =
            parse_load_headers(&[("read_json_by_line", "true")], &table(), limits()).unwrap_err();
        assert_eq!(omitted.kind(), &ErrorKind::InvalidArgument);
        assert!(omitted.message().contains("format=csv"));
        let csv_line =
            parse_load_headers(&[("read_json_by_line", "1")], &table(), limits()).unwrap_err();
        assert_eq!(csv_line.kind(), &ErrorKind::InvalidArgument);

        let csv_false =
            parse_load_headers(&[("strip_outer_array", "false")], &table(), limits()).unwrap();
        assert!(matches!(csv_false.format, LoadFormat::Csv(_)));
        assert!(
            csv_false
                .warnings
                .iter()
                .any(|warning| warning == "unknown header 'strip_outer_array' ignored"),
            "{:?}",
            csv_false.warnings
        );
        let csv_line_false =
            parse_load_headers(&[("read_json_by_line", "false")], &table(), limits()).unwrap();
        assert!(
            csv_line_false
                .warnings
                .iter()
                .any(|warning| { warning == "unknown header 'read_json_by_line' ignored" }),
            "{:?}",
            csv_line_false.warnings
        );

        let json = parse_load_headers(
            &[("format", "json"), ("strip_outer_array", "false")],
            &table(),
            limits(),
        )
        .unwrap();
        assert!(matches!(json.format, LoadFormat::Json(JsonMode::Object)));
        assert!(
            json.warnings
                .iter()
                .all(|warning| !warning.contains("strip_outer_array")),
            "{:?}",
            json.warnings
        );
        let repeated_false = parse_load_headers(
            &[("strip_outer_array", "false"), ("strip_outer_array", "0")],
            &table(),
            limits(),
        )
        .unwrap();
        assert!(matches!(repeated_false.format, LoadFormat::Csv(_)));
        assert_eq!(
            repeated_false
                .warnings
                .iter()
                .filter(|warning| warning.contains("strip_outer_array"))
                .count(),
            1,
            "{:?}",
            repeated_false.warnings
        );
    }

    #[test]
    fn enclose_equal_to_single_byte_column_separator_is_rejected() {
        for headers in [
            vec![("enclose", ","), ("column_separator", ",")],
            vec![("enclose", "\\t")],
            vec![("enclose", "\\x09"), ("column_separator", "\\t")],
            vec![("enclose", "|"), ("column_separator", "|")],
        ] {
            let error = parse_load_headers(&headers, &table(), limits()).unwrap_err();
            assert_eq!(error.kind(), &ErrorKind::InvalidArgument, "{headers:?}");
            assert!(error.message().contains("enclose"), "{}", error.message());
            assert!(
                error.message().contains("column_separator"),
                "{}",
                error.message()
            );
        }
    }

    #[test]
    fn enclose_different_from_column_separator_is_accepted() {
        for headers in [
            vec![("enclose", "\"")],
            vec![("enclose", "\""), ("column_separator", ",")],
            // Multi-byte separators are never a single enclose byte.
            vec![("enclose", "|"), ("column_separator", "||")],
            vec![("enclose", "\\t"), ("column_separator", "\\t|")],
        ] {
            let options = parse_load_headers(&headers, &table(), limits()).unwrap();
            assert!(matches!(options.format, LoadFormat::Csv(_)), "{headers:?}");
        }
    }
}
