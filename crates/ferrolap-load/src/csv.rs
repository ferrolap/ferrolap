//! Streaming CSV decoder for Stream Load.
//!
//! Quote state is kept across chunks. `\N` is NULL only when the field is
//! unquoted. An empty field is an empty string. A row whose quote is still
//! open at the end of the body is returned as malformed.

use ferrolap_common::{Error, Result};

/// Maximum bytes of one CSV row or one JSON record.
///
/// Exactly this many bytes is accepted. A longer CSV row or NDJSON line is a
/// filtered row. A longer JSON object or array element fails the load.
/// CSV rows count quotes and separators and not the row delimiter. JSON records
/// count from the first non-whitespace byte through the end of the value.
pub const MAX_RECORD_BYTES: usize = 1024 * 1024;

/// Previous name of [`MAX_RECORD_BYTES`].
pub const MAX_CSV_ROW_BYTES: usize = MAX_RECORD_BYTES;

/// One decoded field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CsvField {
    /// Unquoted `\N`.
    Null,
    /// Raw field bytes, including an empty field.
    Bytes(Vec<u8>),
    /// Compacted JSON object or array text.
    ///
    /// A failed cast of this value into a non-JSON column filters the row
    /// even when `strict_mode` is false.
    Structured(Vec<u8>),
}

/// One physical row after optional skipping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvRow {
    /// 1-based row number in the body, counting skipped rows.
    pub line: u64,
    /// Fields. Empty when [`Self::malformed`] is set.
    pub fields: Vec<CsvField>,
    /// Lossy preview of the raw row, capped for error samples.
    pub preview: String,
    /// Set when the row cannot be split cleanly.
    pub malformed: Option<&'static str>,
    /// Original row bytes, without the row delimiter.
    ///
    /// Over-long rows keep only the prefix the error log is allowed to store.
    /// Until the row is classified, the current batch holds both `raw` and
    /// [`Self::fields`] (the preview is a separate copy capped at 200 bytes).
    /// Kept rows drop `raw` at classification; filtered rows move it into the
    /// error log. The batch byte budget counts `raw` together with the parsed
    /// fields and flushes at 8192 rows or that budget, whichever comes first,
    /// so those two copies do not accumulate across a full 8192-row batch.
    pub raw: Vec<u8>,
}

/// CSV dialect used by the decoder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CsvDialect {
    /// Field separator. Must be non-empty.
    pub separator: Vec<u8>,
    /// Row delimiter. Must be non-empty and not a prefix of `separator`.
    pub delimiter: Vec<u8>,
    /// Enclosing byte, if quoting is enabled.
    pub enclose: Option<u8>,
    /// Escape byte. Inside quotes it makes the next byte literal.
    pub escape: Option<u8>,
    /// Physical rows to drop before returning data.
    pub skip_rows: u64,
}

impl CsvDialect {
    /// Reject empty or ambiguous separators.
    pub fn validate(&self) -> Result<()> {
        if self.separator.is_empty() || self.delimiter.is_empty() {
            return Err(Error::invalid_argument(
                "column_separator and row_delimiter must be non-empty",
            ));
        }
        if self.separator == self.delimiter
            || self.separator.starts_with(&self.delimiter)
            || self.delimiter.starts_with(&self.separator)
        {
            return Err(Error::invalid_argument(
                "column_separator and row_delimiter must not be prefixes of each other",
            ));
        }
        Ok(())
    }
}

/// Incremental CSV parser.
pub struct CsvParser {
    dialect: CsvDialect,
    buf: Vec<u8>,
    pos: usize,
    field: Vec<u8>,
    fields: Vec<CsvField>,
    raw: Vec<u8>,
    in_quotes: bool,
    quoted: bool,
    escape_next: bool,
    started: bool,
    after_quote: bool,
    broken: Option<&'static str>,
    skip_left: u64,
    line: u64,
    max_row_bytes: usize,
}

impl CsvParser {
    /// Build a parser. The dialect is validated.
    pub fn new(dialect: CsvDialect) -> Result<Self> {
        dialect.validate()?;
        let skip_left = dialect.skip_rows;
        Ok(Self {
            dialect,
            buf: Vec::new(),
            pos: 0,
            field: Vec::new(),
            fields: Vec::new(),
            raw: Vec::new(),
            in_quotes: false,
            quoted: false,
            escape_next: false,
            started: false,
            after_quote: false,
            broken: None,
            skip_left,
            line: 0,
            max_row_bytes: MAX_RECORD_BYTES,
        })
    }

    /// Lower the per-row byte cap. Production uses [`MAX_RECORD_BYTES`].
    #[cfg(test)]
    pub(crate) fn set_max_row_bytes(&mut self, max: usize) {
        self.max_row_bytes = max;
    }

    /// Consume a chunk and return every row completed inside it.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<CsvRow> {
        self.buf.extend_from_slice(chunk);
        let rows = self.pump(false);
        self.compact();
        rows
    }

    /// End of body. A trailing partial row is emitted.
    pub fn finish(&mut self) -> Vec<CsvRow> {
        let rows = self.pump(true);
        self.compact();
        rows
    }

    fn pump(&mut self, eof: bool) -> Vec<CsvRow> {
        let mut rows = Vec::new();
        loop {
            if self.pos >= self.buf.len() {
                break;
            }
            if self.broken.is_some() {
                let delim = self.pat_match(true, eof);
                match delim {
                    Match::Yes => {
                        let len = self.dialect.delimiter.len();
                        self.consume_pat(len);
                        self.emit(&mut rows);
                    }
                    Match::Need => break,
                    Match::No => {
                        self.pos += 1;
                    }
                }
                continue;
            }
            if self.in_quotes {
                if !self.consume_quoted(eof) {
                    break;
                }
                continue;
            }
            if self.after_quote {
                let delim = self.pat_match(true, eof);
                let sep = self.pat_match(false, eof);
                match (delim, sep) {
                    (Match::Need, _) | (_, Match::Need) => break,
                    // Consume the pattern before finishing the field, as the
                    // unquoted path does. `consume_pat` marks the row as started,
                    // and `finish_field` must clear that afterwards so an enclose
                    // byte right after the separator opens the next field.
                    (Match::Yes, _) => {
                        let len = self.dialect.delimiter.len();
                        self.consume_pat(len);
                        self.finish_field();
                        self.strip_delimiter();
                        self.emit(&mut rows);
                    }
                    (_, Match::Yes) => {
                        let len = self.dialect.separator.len();
                        self.consume_pat(len);
                        self.finish_field();
                    }
                    (Match::No, Match::No) if eof && self.pos + 1 >= self.buf.len() => {
                        // A closed quote at the very end is a complete field.
                        // Bytes before that were already handled. Reaching here
                        // with leftover non-separator bytes is junk.
                        self.break_row("junk after closing quote");
                    }
                    (Match::No, Match::No) => {
                        self.break_row("junk after closing quote");
                    }
                }
                continue;
            }
            let delim = self.pat_match(true, eof);
            let sep = self.pat_match(false, eof);
            match (delim, sep) {
                (Match::Need, _) | (_, Match::Need) => break,
                (Match::Yes, _) => {
                    let len = self.dialect.delimiter.len();
                    self.consume_pat(len);
                    self.finish_field();
                    self.strip_delimiter();
                    self.emit(&mut rows);
                }
                (_, Match::Yes) => {
                    let len = self.dialect.separator.len();
                    self.consume_pat(len);
                    self.finish_field();
                }
                (Match::No, Match::No) => {
                    let byte = self.buf[self.pos];
                    if !self.started && self.dialect.enclose == Some(byte) && self.field.is_empty()
                    {
                        self.in_quotes = true;
                        self.quoted = true;
                        self.started = true;
                        self.remember(byte, false);
                        self.pos += 1;
                    } else {
                        self.remember(byte, true);
                        self.started = true;
                        self.pos += 1;
                    }
                }
            }
        }
        if eof {
            if self.in_quotes || self.escape_next {
                self.broken = Some("unclosed quoted field");
                self.in_quotes = false;
                self.escape_next = false;
            }
            if self.started
                || !self.fields.is_empty()
                || !self.field.is_empty()
                || self.broken.is_some()
            {
                if self.broken.is_none() {
                    self.finish_field();
                }
                self.emit(&mut rows);
            }
        }
        rows
    }

    /// Returns false when more bytes are required.
    fn consume_quoted(&mut self, eof: bool) -> bool {
        let byte = self.buf[self.pos];
        if self.escape_next {
            self.remember(byte, true);
            self.escape_next = false;
            self.pos += 1;
            return true;
        }
        // When escape and enclose are the same byte, `""` is a literal quote
        // and a single quote closes. Treating that byte as escape first would
        // swallow the closing quote.
        let escape_is_enclose =
            self.dialect.escape.is_some() && self.dialect.escape == self.dialect.enclose;
        if self.dialect.escape == Some(byte) && !escape_is_enclose {
            if self.pos + 1 >= self.buf.len() && !eof {
                return false;
            }
            self.remember(byte, false);
            self.pos += 1;
            self.escape_next = true;
            return true;
        }
        if self.dialect.enclose == Some(byte) {
            let doubled = self.dialect.escape.is_none() || escape_is_enclose;
            if doubled {
                if self.pos + 1 >= self.buf.len() && !eof {
                    return false;
                }
                if self.pos + 1 < self.buf.len() && self.buf[self.pos + 1] == byte {
                    self.remember(byte, true);
                    self.remember(byte, false);
                    self.pos += 2;
                    return true;
                }
            }
            self.remember(byte, false);
            self.pos += 1;
            self.in_quotes = false;
            self.after_quote = true;
            self.started = true;
            return true;
        }
        self.remember(byte, true);
        self.pos += 1;
        true
    }

    fn strip_delimiter(&mut self) {
        let len = self.dialect.delimiter.len();
        if self.raw.len() >= len {
            self.raw.truncate(self.raw.len() - len);
        }
    }

    fn remember(&mut self, byte: u8, field: bool) {
        if self.raw.len() >= self.max_row_bytes {
            if self.broken.is_none() {
                self.broken = Some("row exceeds byte limit");
                self.in_quotes = false;
                self.escape_next = false;
                self.after_quote = false;
            }
            return;
        }
        self.raw.push(byte);
        if field {
            self.field.push(byte);
        }
    }

    fn break_row(&mut self, reason: &'static str) {
        self.broken = Some(reason);
        self.after_quote = false;
        self.in_quotes = false;
        self.started = true;
    }

    fn finish_field(&mut self) {
        let value = std::mem::take(&mut self.field);
        let quoted = self.quoted;
        self.quoted = false;
        self.started = false;
        self.after_quote = false;
        if !quoted && value == b"\\N" {
            self.fields.push(CsvField::Null);
        } else {
            self.fields.push(CsvField::Bytes(value));
        }
    }

    fn emit(&mut self, rows: &mut Vec<CsvRow>) {
        let fields = std::mem::take(&mut self.fields);
        let raw = std::mem::take(&mut self.raw);
        let malformed = self.broken.take();
        self.field.clear();
        self.started = false;
        self.quoted = false;
        self.after_quote = false;
        self.in_quotes = false;
        self.escape_next = false;
        self.line += 1;
        let line = self.line;
        if self.skip_left > 0 {
            self.skip_left -= 1;
            return;
        }
        let raw = crate::error_log::retained_raw(raw, malformed);
        rows.push(CsvRow {
            line,
            fields,
            preview: preview_of(&raw),
            malformed,
            raw,
        });
    }

    fn consume_pat(&mut self, len: usize) {
        for _ in 0..len {
            let byte = self.buf[self.pos];
            self.pos += 1;
            self.remember(byte, false);
        }
        self.started = true;
    }

    fn pat_match(&self, delimiter: bool, eof: bool) -> Match {
        let pat = if delimiter {
            self.dialect.delimiter.as_slice()
        } else {
            self.dialect.separator.as_slice()
        };
        let rest = &self.buf[self.pos..];
        if rest.len() >= pat.len() {
            if rest.starts_with(pat) {
                Match::Yes
            } else {
                Match::No
            }
        } else if eof {
            Match::No
        } else if pat.starts_with(rest) {
            Match::Need
        } else {
            Match::No
        }
    }

    fn compact(&mut self) {
        if self.pos > 0 && (self.pos == self.buf.len() || self.pos > 4096) {
            self.buf.drain(..self.pos);
            self.pos = 0;
        }
    }
}

enum Match {
    Yes,
    No,
    Need,
}

/// Lossy preview capped at 200 bytes on a char boundary.
pub(crate) fn preview_of(raw: &[u8]) -> String {
    let mut preview = String::from_utf8_lossy(raw).into_owned();
    if preview.len() > 200 {
        let mut end = 200;
        while end > 0 && !preview.is_char_boundary(end) {
            end -= 1;
        }
        preview.truncate(end);
    }
    preview
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dialect() -> CsvDialect {
        CsvDialect {
            separator: b"\t".to_vec(),
            delimiter: b"\n".to_vec(),
            enclose: None,
            escape: None,
            skip_rows: 0,
        }
    }

    fn parse(dialect: CsvDialect, chunks: &[&[u8]]) -> Vec<CsvRow> {
        let mut parser = CsvParser::new(dialect).unwrap();
        let mut rows = Vec::new();
        for chunk in chunks {
            rows.extend(parser.push(chunk));
        }
        rows.extend(parser.finish());
        rows
    }

    #[test]
    fn null_empty_and_plain_fields() {
        let rows = parse(dialect(), &[b"a\t\\N\t\n"]);
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].fields,
            vec![
                CsvField::Bytes(b"a".to_vec()),
                CsvField::Null,
                CsvField::Bytes(Vec::new()),
            ]
        );
        let quoted_null = parse(
            CsvDialect {
                enclose: Some(b'"'),
                ..dialect()
            },
            &[b"\"\\N\"\n"],
        );
        assert_eq!(
            quoted_null[0].fields,
            vec![CsvField::Bytes(b"\\N".to_vec())]
        );
    }

    #[test]
    fn quoted_field_spans_chunks_and_holds_delimiters() {
        let rows = parse(
            CsvDialect {
                enclose: Some(b'"'),
                escape: Some(b'\\'),
                ..dialect()
            },
            &[b"1\t\"hel", b"lo\nwor\\\"ld\"\n"],
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(
            rows[0].fields,
            vec![
                CsvField::Bytes(b"1".to_vec()),
                CsvField::Bytes(b"hello\nwor\"ld".to_vec()),
            ]
        );
    }

    #[test]
    fn doubled_quote_without_escape_is_literal() {
        let rows = parse(
            CsvDialect {
                enclose: Some(b'"'),
                separator: b",".to_vec(),
                ..dialect()
            },
            &[b"\"a\"\"b\",c\n"],
        );
        assert_eq!(
            rows[0].fields,
            vec![
                CsvField::Bytes(b"a\"b".to_vec()),
                CsvField::Bytes(b"c".to_vec()),
            ]
        );
    }

    fn quoted_tab_dialect() -> CsvDialect {
        CsvDialect {
            enclose: Some(b'"'),
            ..dialect()
        }
    }

    fn bytes(values: &[&[u8]]) -> Vec<CsvField> {
        values.iter().map(|v| CsvField::Bytes(v.to_vec())).collect()
    }

    #[test]
    fn quoted_field_right_after_a_quoted_field_is_unquoted() {
        let rows = parse(quoted_tab_dialect(), &[b"1\t\"u\"\t\"x\ty\"\t2\n"]);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(rows[0].fields, bytes(&[b"1", b"u", b"x\ty", b"2"]));
    }

    #[test]
    fn quoted_field_after_an_unquoted_field_is_unquoted() {
        let rows = parse(quoted_tab_dialect(), &[b"1\tu\t\"x\ty\"\t2\n"]);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(rows[0].fields, bytes(&[b"1", b"u", b"x\ty", b"2"]));
    }

    #[test]
    fn adjacent_quoted_fields_split_at_every_byte_and_with_a_long_separator() {
        let body: &[u8] = b"\"a\"\t\"b\tc\"\t\"\"\t\"\\N\"\n";
        let want = vec![
            CsvField::Bytes(b"a".to_vec()),
            CsvField::Bytes(b"b\tc".to_vec()),
            CsvField::Bytes(Vec::new()),
            CsvField::Bytes(b"\\N".to_vec()),
        ];
        let pieces: Vec<&[u8]> = body.chunks(1).collect();
        let rows = parse(quoted_tab_dialect(), &pieces);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(rows[0].fields, want);

        let rows = parse(
            CsvDialect {
                separator: b"||".to_vec(),
                ..quoted_tab_dialect()
            },
            &[b"\"a\"||\"b||c\"||\"\"||\"\\N\"\n"],
        );
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(rows[0].fields, bytes(&[b"a", b"b||c", b"", b"\\N"]));
    }

    #[test]
    fn adjacent_quoted_fields_with_a_crlf_row_delimiter() {
        let crlf = CsvDialect {
            delimiter: b"\r\n".to_vec(),
            ..quoted_tab_dialect()
        };
        let body: &[u8] = b"1\t\"u\"\t\"x\ty\"\t2\r\n\"a\"\t\"b\r\nc\"\t\"d\"\r\n";
        let want = |rows: &[CsvRow]| {
            assert_eq!(rows.len(), 2, "{rows:?}");
            assert!(rows.iter().all(|r| r.malformed.is_none()), "{rows:?}");
            assert_eq!(rows[0].fields, bytes(&[b"1", b"u", b"x\ty", b"2"]));
            assert_eq!(rows[1].fields, bytes(&[b"a", b"b\r\nc", b"d"]));
        };
        want(&parse(crlf.clone(), &[body]));
        let pieces: Vec<&[u8]> = body.chunks(1).collect();
        want(&parse(crlf, &pieces));
    }

    #[test]
    fn adjacent_quoted_fields_with_a_multi_byte_row_delimiter() {
        let multi = CsvDialect {
            delimiter: b"<EOL>".to_vec(),
            ..quoted_tab_dialect()
        };
        let body: &[u8] = b"1\t\"u\"\t\"x\ty\"\t2<EOL>\"a\"\t\"b<EOL>c\"\t\"d\"<EOL>";
        let want = |rows: &[CsvRow]| {
            assert_eq!(rows.len(), 2, "{rows:?}");
            assert!(rows.iter().all(|r| r.malformed.is_none()), "{rows:?}");
            assert_eq!(rows[0].fields, bytes(&[b"1", b"u", b"x\ty", b"2"]));
            assert_eq!(rows[1].fields, bytes(&[b"a", b"b<EOL>c", b"d"]));
        };
        want(&parse(multi.clone(), &[body]));
        let pieces: Vec<&[u8]> = body.chunks(1).collect();
        want(&parse(multi, &pieces));
    }

    #[test]
    fn quoted_field_after_a_multi_line_quoted_field_is_unquoted() {
        let body: &[u8] = b"\"a\nb\"\t\"c\td\"\t\"e\nf\"\n\"g\"\t\"h\"\n";
        let want = |rows: &[CsvRow]| {
            assert_eq!(rows.len(), 2, "{rows:?}");
            assert!(rows.iter().all(|r| r.malformed.is_none()), "{rows:?}");
            assert_eq!(rows[0].fields, bytes(&[b"a\nb", b"c\td", b"e\nf"]));
            assert_eq!(rows[1].fields, bytes(&[b"g", b"h"]));
        };
        want(&parse(quoted_tab_dialect(), &[body]));
        let pieces: Vec<&[u8]> = body.chunks(1).collect();
        want(&parse(quoted_tab_dialect(), &pieces));
    }

    #[test]
    fn skip_header_drops_physical_rows() {
        let rows = parse(
            CsvDialect {
                skip_rows: 1,
                ..dialect()
            },
            &[b"id\tname\n1\ta\n"],
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].line, 2);
        assert_eq!(rows[0].fields[0], CsvField::Bytes(b"1".to_vec()));
    }

    #[test]
    fn last_row_without_newline_is_kept() {
        let rows = parse(dialect(), &[b"a\tb"]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].fields.len(), 2);
        let empty = parse(dialect(), &[b""]);
        assert!(empty.is_empty());
    }

    #[test]
    fn quote_closes_when_escape_is_the_same_byte() {
        let dialect = CsvDialect {
            enclose: Some(b'"'),
            escape: Some(b'"'),
            ..dialect()
        };
        let rows = parse(dialect.clone(), &[b"\"abc\"\n"]);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(rows[0].fields, vec![CsvField::Bytes(b"abc".to_vec())]);
        let doubled = parse(dialect.clone(), &[b"\"a\"\"b\"\n"]);
        assert_eq!(doubled[0].fields, vec![CsvField::Bytes(b"a\"b".to_vec())]);
        let split = parse(dialect, &[b"\"ab", b"c\"", b"\n"]);
        assert_eq!(split.len(), 1, "{split:?}");
        assert!(split[0].malformed.is_none(), "{split:?}");
        assert_eq!(split[0].fields, vec![CsvField::Bytes(b"abc".to_vec())]);
    }

    #[test]
    fn row_over_the_byte_cap_is_malformed_and_the_next_row_remains() {
        let mut parser = CsvParser::new(dialect()).unwrap();
        parser.set_max_row_bytes(4);
        let mut rows = parser.push(b"abcdef\n1\n");
        rows.extend(parser.finish());
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0].malformed, Some("row exceeds byte limit"));
        assert_eq!(rows[1].fields, vec![CsvField::Bytes(b"1".to_vec())]);
    }

    #[test]
    fn unclosed_quote_is_malformed() {
        let rows = parse(
            CsvDialect {
                enclose: Some(b'"'),
                ..dialect()
            },
            &[b"\"abc"],
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].malformed, Some("unclosed quoted field"));
    }
}
