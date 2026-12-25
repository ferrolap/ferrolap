//! JSON / NDJSON 文本解码入口，供 `FILES()` 读取 JSON 文件（S1-L2）。
//!
//! 复用 Stream Load JSON 解码器的值边界扫描、键解析与值转文本规则
//! （`data-ingestion.md` §7.2.2），但不绑定目标表：列取全部对象键的并集，
//! 按首次出现顺序排列，大小写不敏感去重。Stream Load 中会被过滤的记录
//! （非法 JSON、非对象、大小写折叠后重复的键、超过 [`MAX_RECORD_BYTES`]）
//! 在这里一律返回错误，不丢行。NDJSON 的空行或纯空白行跳过。

use std::collections::HashMap;

use ferrolap_common::{Error, Result};

use crate::column_name_key;
use crate::csv::{CsvField, MAX_RECORD_BYTES};
use crate::json::{end_of_value, keys_collide, object_pairs, value_to_field};

/// `FILES()` 读取的 JSON 文本形态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilesJsonFormat {
    /// 整个文件是一个 JSON 对象数组，或单个 JSON 对象（视为一行）。
    Document,
    /// 每行一个 JSON 对象，语义与 Stream Load `read_json_by_line` 一致。
    Lines,
}

/// 解码结果：列名与按列对齐的文本行，`None` 表示 SQL NULL。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FilesJsonTable {
    /// 列名，按键首次出现的顺序，保留首次出现时的写法。
    pub columns: Vec<String>,
    /// 每行与 `columns` 等长。
    pub rows: Vec<Vec<Option<String>>>,
}

/// 一条记录：对象中按出现顺序排列的键和值。
type Record = Vec<(String, Option<String>)>;

fn invalid(message: impl Into<String>) -> Error {
    Error::invalid_argument(message)
}

/// 解码 `FILES()` 的 JSON / NDJSON 文件内容。
///
/// 错误为 `InvalidArgument`，消息包含行号或元素序号，调用方再补上文件路径。
pub fn decode_files_json(bytes: &[u8], format: FilesJsonFormat) -> Result<FilesJsonTable> {
    let records = match format {
        FilesJsonFormat::Lines => split_lines(bytes)?,
        FilesJsonFormat::Document => split_document(bytes)?,
    };
    let mut columns: Vec<String> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    let mut rows = Vec::with_capacity(records.len());
    for record in records {
        let mut row = vec![None; columns.len()];
        for (key, value) in record {
            let folded = column_name_key(&key);
            let slot = match index.get(&folded) {
                Some(&slot) => slot,
                None => {
                    let slot = columns.len();
                    columns.push(key);
                    index.insert(folded, slot);
                    row.push(None);
                    slot
                }
            };
            row[slot] = value;
        }
        rows.push(row);
    }
    for row in &mut rows {
        row.resize(columns.len(), None);
    }
    Ok(FilesJsonTable { columns, rows })
}

fn is_ws(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

fn skip_ws(bytes: &[u8], mut index: usize) -> usize {
    while index < bytes.len() && is_ws(bytes[index]) {
        index += 1;
    }
    index
}

/// NDJSON：按 `\n` 分行，行尾的 `\r` 去掉，与 Stream Load 一致。
fn split_lines(bytes: &[u8]) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    let mut line_no = 0_u64;
    let mut rest = bytes;
    while !rest.is_empty() {
        line_no += 1;
        let (mut line, next) = match rest.iter().position(|&byte| byte == b'\n') {
            Some(end) => (&rest[..end], &rest[end + 1..]),
            None => (rest, &rest[rest.len()..]),
        };
        rest = next;
        if line.last() == Some(&b'\r') {
            line = &line[..line.len() - 1];
        }
        if line.iter().all(|&byte| is_ws(byte)) {
            continue;
        }
        if line.len() > MAX_RECORD_BYTES {
            return Err(invalid(format!(
                "line {line_no}: record exceeds {MAX_RECORD_BYTES} bytes"
            )));
        }
        records.push(parse_record(line, &format!("line {line_no}"))?);
    }
    Ok(records)
}

/// JSON 文档：顶层为对象数组或单个对象。
fn split_document(bytes: &[u8]) -> Result<Vec<Record>> {
    if std::str::from_utf8(bytes).is_err() {
        return Err(invalid("json syntax error: invalid UTF-8"));
    }
    let start = skip_ws(bytes, 0);
    match bytes.get(start) {
        Some(b'[') => split_array(bytes, start + 1),
        Some(b'{') => {
            let end = end_of_value(bytes, start)
                .map_err(|_| invalid("json syntax error: invalid json value"))?;
            if skip_ws(bytes, end) != bytes.len() {
                return Err(invalid("json syntax error: trailing data after json value"));
            }
            let raw = &bytes[start..end];
            if raw.len() > MAX_RECORD_BYTES {
                return Err(invalid(format!(
                    "record 1: record exceeds {MAX_RECORD_BYTES} bytes"
                )));
            }
            Ok(vec![parse_record(raw, "record 1")?])
        }
        Some(_) => Err(invalid(
            "json syntax error: top-level value is neither an array nor an object",
        )),
        None => Err(invalid("json syntax error: empty json document")),
    }
}

fn split_array(bytes: &[u8], mut index: usize) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    let mut element = 0_u64;
    index = skip_ws(bytes, index);
    if bytes.get(index) == Some(&b']') {
        index += 1;
    } else {
        loop {
            element += 1;
            let end = end_of_value(bytes, index).map_err(|_| {
                invalid(format!(
                    "element {element}: json syntax error or unclosed json array"
                ))
            })?;
            let raw = &bytes[index..end];
            if raw.len() > MAX_RECORD_BYTES {
                return Err(invalid(format!(
                    "element {element}: record exceeds {MAX_RECORD_BYTES} bytes"
                )));
            }
            records.push(parse_record(raw, &format!("element {element}"))?);
            index = skip_ws(bytes, end);
            match bytes.get(index) {
                Some(b',') => {
                    index = skip_ws(bytes, index + 1);
                    if bytes.get(index) == Some(&b']') {
                        return Err(invalid(format!(
                            "element {element}: json syntax error: trailing comma in array"
                        )));
                    }
                }
                Some(b']') => {
                    index += 1;
                    break;
                }
                Some(_) => {
                    return Err(invalid(format!(
                        "element {element}: json syntax error: expected ',' or ']'"
                    )));
                }
                None => return Err(invalid("json syntax error: unclosed json array")),
            }
        }
    }
    if skip_ws(bytes, index) != bytes.len() {
        return Err(invalid("json syntax error: trailing data after json value"));
    }
    Ok(records)
}

fn parse_record(raw: &[u8], at: &str) -> Result<Record> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| invalid(format!("{at}: invalid json: not valid UTF-8")))?;
    let body = text.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\r'));
    let bytes = body.as_bytes();
    if bytes.is_empty() || end_of_value(bytes, 0) != Ok(bytes.len()) {
        return Err(invalid(format!("{at}: invalid json")));
    }
    if !body.starts_with('{') {
        return Err(invalid(format!("{at}: json value is not an object")));
    }
    let pairs = object_pairs(bytes).map_err(|_| invalid(format!("{at}: invalid json")))?;
    if keys_collide(pairs.iter().map(|(key, _)| key.as_str())) {
        return Err(invalid(format!(
            "{at}: duplicate key after case folding in json object"
        )));
    }
    let mut record = Vec::with_capacity(pairs.len());
    for (key, range) in pairs {
        let value = match value_to_field(&bytes[range]) {
            Ok(CsvField::Null) => None,
            Ok(CsvField::Bytes(bytes) | CsvField::Structured(bytes)) => Some(
                String::from_utf8(bytes)
                    .map_err(|_| invalid(format!("{at}: invalid json: not valid UTF-8")))?,
            ),
            Err(()) => return Err(invalid(format!("{at}: invalid json"))),
        };
        record.push((key, value));
    }
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_common::ErrorKind;

    fn text(value: &str) -> Option<String> {
        Some(value.to_owned())
    }

    #[test]
    fn ndjson_union_of_keys_keeps_first_seen_order_and_literals() {
        let body = b"{\"b\": 1.10, \"A\": \"x\\n\"}\n\n   \n{\"a\": true, \"big\": 12345678901234567890, \"n\": null, \"o\": { \"k\" : [1, 2] }}\r\n";
        let table = decode_files_json(body, FilesJsonFormat::Lines).unwrap();
        assert_eq!(table.columns, vec!["b", "A", "big", "n", "o"]);
        assert_eq!(
            table.rows,
            vec![
                vec![text("1.10"), text("x\n"), None, None, None],
                vec![
                    None,
                    text("true"),
                    text("12345678901234567890"),
                    None,
                    text("{\"k\":[1,2]}")
                ],
            ]
        );
    }

    #[test]
    fn document_accepts_array_and_single_object() {
        let array = decode_files_json(
            b" [ {\"id\": 1}, {\"id\": 2, \"v\": [1]} ] ",
            FilesJsonFormat::Document,
        )
        .unwrap();
        assert_eq!(array.columns, vec!["id", "v"]);
        assert_eq!(array.rows.len(), 2);
        assert_eq!(array.rows[1][1], text("[1]"));
        let single = decode_files_json(b"{\"id\": 3}\n", FilesJsonFormat::Document).unwrap();
        assert_eq!(single.rows, vec![vec![text("3")]]);
        let empty = decode_files_json(b"[]", FilesJsonFormat::Document).unwrap();
        assert!(empty.rows.is_empty());
    }

    #[test]
    fn filtered_records_and_syntax_errors_fail() {
        let cases: &[(&[u8], FilesJsonFormat, &str)] = &[
            (
                b"{\"a\":1}\n{bad}\n",
                FilesJsonFormat::Lines,
                "line 2: invalid json",
            ),
            (
                b"{\"a\":1}\n[1]\n",
                FilesJsonFormat::Lines,
                "line 2: json value is not an object",
            ),
            (
                b"{\"a\":1,\"A\":2}\n",
                FilesJsonFormat::Lines,
                "line 1: duplicate key",
            ),
            (
                b"[{\"a\":1}, 3]",
                FilesJsonFormat::Document,
                "element 2: json value is not an object",
            ),
            (
                b"5",
                FilesJsonFormat::Document,
                "neither an array nor an object",
            ),
            (
                b"[{\"a\":1}",
                FilesJsonFormat::Document,
                "unclosed json array",
            ),
            (b"{\"a\":1} {}", FilesJsonFormat::Document, "trailing data"),
            (b"[{\"a\":1},]", FilesJsonFormat::Document, "trailing comma"),
        ];
        for (body, format, needle) in cases {
            let err = decode_files_json(body, *format).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{needle}");
            assert!(
                err.message().contains(needle),
                "{needle}: {}",
                err.message()
            );
        }
    }

    #[test]
    fn oversized_ndjson_record_fails() {
        let mut body = b"{\"a\":\"".to_vec();
        body.extend(std::iter::repeat_n(b'x', MAX_RECORD_BYTES));
        body.extend_from_slice(b"\"}\n");
        let err = decode_files_json(&body, FilesJsonFormat::Lines).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
        assert!(err.message().contains("line 1: record exceeds"));
    }
}
