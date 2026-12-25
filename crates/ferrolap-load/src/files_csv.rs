//! CSV 文本解码入口，供 `FILES()` 读取 CSV 文件（S1-L3）。
//!
//! 复用 Stream Load 的 [`CsvDialect`] 校验与 [`CsvParser`] 行解码，方言语义
//! （`skip_header`、`enclose`、`escape`）与 Stream Load 同名 header 一致。
//! `FILES()` 没有 `strict_mode` 与 `max_filter_ratio`，因此 Stream Load 中会被
//! 过滤的行（无法干净拆分的行、字段数与首行不一致、字段不是合法 UTF-8）在
//! 这里一律返回错误，不丢行。输出列统一为文本。

use ferrolap_common::{Error, Result};

use crate::csv::{CsvDialect, CsvField, CsvParser, CsvRow};
use crate::options::{parse_skip_header, unescape};

/// `FILES()` 读取 CSV 时使用的方言。行分隔符固定为 `\n`，与 Stream Load 默认一致。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilesCsvDialect {
    /// 字段分隔字节，默认 `\t`。
    pub separator: u8,
    /// 引号字节，默认不启用。
    pub enclose: Option<u8>,
    /// 转义字节，默认不启用。
    pub escape: Option<u8>,
    /// 文件开头跳过的物理行数，默认 0。
    pub skip_header: u64,
}

/// 解码结果：列数与按列对齐的文本行，`None` 表示 SQL NULL。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FilesCsvTable {
    /// 列数，取第一条物理行（含被跳过的行）的字段数。
    pub columns: usize,
    /// 跳过 `skip_header` 行之后的数据行，每行与列数等长。
    pub rows: Vec<Vec<Option<String>>>,
}

/// 解析 `FILES()` 的 `skip_header`，规则与 Stream Load 同名 header 一致：
/// 去掉首尾空白后必须是非负整数。
pub fn parse_files_skip_header(raw: &str) -> Result<u64> {
    parse_skip_header(raw)
        .map_err(|_| Error::invalid_argument("FILES() skip_header must be a non-negative integer"))
}

/// 解析 `FILES()` 的 `enclose` / `escape`，规则与 Stream Load 同名 header 一致：
/// 支持 `\t`、`\n`、`\r`、`\\`、`\xNN` 转义，结果必须恰好一个字节。
pub fn parse_files_csv_byte(raw: &str, name: &str) -> Result<u8> {
    let bytes = unescape(raw).map_err(|_| {
        Error::invalid_argument(format!("FILES() {name} has an invalid escape sequence"))
    })?;
    match bytes.as_slice() {
        [byte] => Ok(*byte),
        _ => Err(Error::invalid_argument(format!(
            "FILES() {name} must be exactly one byte"
        ))),
    }
}

fn text(bytes: &[u8], line: u64) -> Result<String> {
    std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| {
        Error::invalid_argument(format!(
            "CSV row {line} contains a field that is not valid UTF-8"
        ))
    })
}

/// 解码 `FILES()` 的 CSV 文件内容。
///
/// 错误为 `InvalidArgument`，消息包含物理行号（从 1 开始，计入跳过的行），
/// 调用方再补上文件路径。
pub fn decode_files_csv(bytes: &[u8], dialect: &FilesCsvDialect) -> Result<FilesCsvTable> {
    let csv = CsvDialect {
        separator: vec![dialect.separator],
        delimiter: b"\n".to_vec(),
        enclose: dialect.enclose,
        escape: dialect.escape,
        skip_rows: 0,
    };
    let mut parser = CsvParser::new(csv)?;
    let mut decoded: Vec<CsvRow> = parser.push(bytes);
    decoded.extend(parser.finish());

    let Some(first) = decoded.first() else {
        return Ok(FilesCsvTable::default());
    };
    if let Some(reason) = first.malformed {
        return Err(Error::invalid_argument(format!(
            "CSV row {} is malformed ({reason})",
            first.line
        )));
    }
    let columns = first.fields.len();
    let skip = usize::try_from(dialect.skip_header).unwrap_or(usize::MAX);
    let mut rows = Vec::with_capacity(decoded.len().saturating_sub(skip));
    for row in decoded.iter().skip(skip) {
        if let Some(reason) = row.malformed {
            return Err(Error::invalid_argument(format!(
                "CSV row {} is malformed ({reason})",
                row.line
            )));
        }
        if row.fields.len() != columns {
            return Err(Error::invalid_argument(format!(
                "CSV row {} has {} fields, expected {columns}",
                row.line,
                row.fields.len()
            )));
        }
        let mut values = Vec::with_capacity(columns);
        for field in &row.fields {
            values.push(match field {
                CsvField::Null => None,
                CsvField::Bytes(bytes) | CsvField::Structured(bytes) => {
                    Some(text(bytes, row.line)?)
                }
            });
        }
        rows.push(values);
    }
    Ok(FilesCsvTable { columns, rows })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_common::ErrorKind;

    fn dialect() -> FilesCsvDialect {
        FilesCsvDialect {
            separator: b'\t',
            enclose: None,
            escape: None,
            skip_header: 0,
        }
    }

    fn cell(value: &str) -> Option<String> {
        Some(value.to_owned())
    }

    #[test]
    fn plain_rows_null_marker_and_trailing_row() {
        let table = decode_files_csv(b"1\talpha\n2\t\\N\n3\t", &dialect()).unwrap();
        assert_eq!(table.columns, 2);
        assert_eq!(
            table.rows,
            vec![
                vec![cell("1"), cell("alpha")],
                vec![cell("2"), None],
                vec![cell("3"), cell("")],
            ]
        );
    }

    #[test]
    fn skip_header_drops_leading_rows_and_may_exhaust_the_file() {
        let body = b"id\tnote\n1\ta\n2\tb\n";
        let table = decode_files_csv(
            body,
            &FilesCsvDialect {
                skip_header: 1,
                ..dialect()
            },
        )
        .unwrap();
        assert_eq!(table.columns, 2);
        assert_eq!(
            table.rows,
            vec![vec![cell("1"), cell("a")], vec![cell("2"), cell("b")]]
        );
        let all = decode_files_csv(
            body,
            &FilesCsvDialect {
                skip_header: 3,
                ..dialect()
            },
        )
        .unwrap();
        assert_eq!(all.columns, 2);
        assert!(all.rows.is_empty());
        let more = decode_files_csv(
            body,
            &FilesCsvDialect {
                skip_header: 100,
                ..dialect()
            },
        )
        .unwrap();
        assert!(more.rows.is_empty());
    }

    #[test]
    fn enclosed_fields_keep_separators_newlines_and_escaped_quotes() {
        let body = b"1\t\"a\tb\"\n2\t\"line1\nline2\"\n3\t\"say \\\"hi\\\"\"\n";
        let table = decode_files_csv(
            body,
            &FilesCsvDialect {
                enclose: Some(b'"'),
                escape: Some(b'\\'),
                ..dialect()
            },
        )
        .unwrap();
        assert_eq!(
            table.rows,
            vec![
                vec![cell("1"), cell("a\tb")],
                vec![cell("2"), cell("line1\nline2")],
                vec![cell("3"), cell("say \"hi\"")],
            ]
        );
        let doubled = decode_files_csv(
            b"1,\"x\"\"y\"\n",
            &FilesCsvDialect {
                separator: b',',
                enclose: Some(b'"'),
                ..dialect()
            },
        )
        .unwrap();
        assert_eq!(doubled.rows, vec![vec![cell("1"), cell("x\"y")]]);
    }

    #[test]
    fn malformed_rows_and_field_count_mismatch_fail() {
        let err = decode_files_csv(
            b"1\t\"abc",
            &FilesCsvDialect {
                enclose: Some(b'"'),
                ..dialect()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(err.message().contains("row 1"), "{}", err.message());

        let err = decode_files_csv(b"1\ta\n2\tb\tc\n", &dialect()).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(
            err.message().contains("row 2 has 3 fields"),
            "{}",
            err.message()
        );

        let err = decode_files_csv(b"1\t\xff\n", &dialect()).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(err.message().contains("UTF-8"), "{}", err.message());

        let empty = decode_files_csv(b"", &dialect()).unwrap();
        assert_eq!(empty, FilesCsvTable::default());
    }

    #[test]
    fn option_parsers_match_stream_load_rules() {
        assert_eq!(parse_files_skip_header("0").unwrap(), 0);
        assert_eq!(parse_files_skip_header(" 2 ").unwrap(), 2);
        for raw in ["-1", "abc", "", "1.5", "99999999999999999999999"] {
            let err = parse_files_skip_header(raw).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{raw:?}");
        }
        assert_eq!(parse_files_csv_byte("\"", "enclose").unwrap(), b'"');
        assert_eq!(parse_files_csv_byte("\\\\", "escape").unwrap(), b'\\');
        assert_eq!(parse_files_csv_byte("\\x22", "enclose").unwrap(), b'"');
        assert_eq!(parse_files_csv_byte("\\t", "enclose").unwrap(), b'\t');
        for raw in ["", "ab", "\"\"", "\\q", "\\", "“"] {
            let err = parse_files_csv_byte(raw, "enclose").unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{raw:?}");
        }
    }
}
