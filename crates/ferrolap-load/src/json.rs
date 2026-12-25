//! Streaming JSON decoder for Stream Load.
//!
//! Three shapes: one object, an array of objects (`strip_outer_array`), and
//! NDJSON (`read_json_by_line`). Boundary scans and JSON compaction walk the
//! bytes with a depth counter. They do not recurse on nesting, so a record
//! under [`MAX_RECORD_BYTES`] can be thousands of levels deep.
//!
//! Scalar values become the same text CSV would cast. Numbers keep the literal
//! from the body. Objects and arrays are compacted without building
//! `serde_json::Value`.

use std::collections::{HashMap, HashSet};

use ferrolap_catalog::TableMeta;

use crate::column_name_key;
use crate::csv::{CsvField, CsvRow, MAX_RECORD_BYTES, preview_of};
use crate::options::{ColumnBinding, JsonMode};

#[derive(Clone, Copy)]
enum JsonTarget<'a> {
    Table {
        table: &'a TableMeta,
        binding: &'a ColumnBinding,
    },
    InputKeys(&'a [String]),
}

/// Incremental JSON parser.
pub(crate) struct JsonParser<'a> {
    mode: JsonMode,
    target: JsonTarget<'a>,
    phase: Phase,
    line: u64,
    element: u64,
    max_record: usize,
    line_buf: LineBuf,
}

impl<'a> JsonParser<'a> {
    /// Parser for `mode`. Record size uses [`MAX_RECORD_BYTES`].
    pub(crate) fn new(mode: JsonMode, table: &'a TableMeta, binding: &'a ColumnBinding) -> Self {
        Self::with_target(mode, JsonTarget::Table { table, binding })
    }

    /// Parser for `mode` extracting explicit folded input keys in slot order.
    pub(crate) fn with_input_columns(mode: JsonMode, keys: &'a [String]) -> Self {
        Self::with_target(mode, JsonTarget::InputKeys(keys))
    }

    fn with_target(mode: JsonMode, target: JsonTarget<'a>) -> Self {
        let phase = match mode {
            JsonMode::Object => Phase::ObjLead,
            JsonMode::Array => Phase::ArrLead,
            JsonMode::Lines => Phase::Lines,
        };
        Self {
            mode,
            target,
            phase,
            line: 0,
            element: 0,
            max_record: MAX_RECORD_BYTES,
            line_buf: LineBuf::default(),
        }
    }

    /// Lower the record cap. Production uses [`MAX_RECORD_BYTES`].
    #[cfg(test)]
    pub(crate) fn set_max_record_bytes(&mut self, max: usize) {
        self.max_record = max;
    }

    /// Bytes kept for the NDJSON line in progress. Tests check that a long
    /// whitespace line is not buffered whole.
    #[cfg(test)]
    pub(crate) fn retained_line_bytes(&self) -> usize {
        self.line_buf.buf.len()
    }

    /// Consume a chunk.
    pub(crate) fn push(&mut self, chunk: &[u8]) -> Result<Vec<CsvRow>, String> {
        let mut rows = Vec::new();
        for &byte in chunk {
            self.push_byte(byte, &mut rows)?;
        }
        Ok(rows)
    }

    /// End of body.
    pub(crate) fn finish(&mut self) -> Result<Vec<CsvRow>, String> {
        let mut rows = Vec::new();
        match std::mem::replace(&mut self.phase, Phase::Done) {
            Phase::Lines => {
                let mut line_buf = std::mem::take(&mut self.line_buf);
                line_buf.finish(self, &mut rows)?;
                self.line_buf = line_buf;
            }
            Phase::ObjLead | Phase::ArrLead | Phase::ObjTail | Phase::ArrTail | Phase::Done => {}
            Phase::ObjValue(acc) => {
                let raw = finish_open_literal(acc)?;
                self.emit(raw, true, &mut rows)?;
            }
            Phase::ArrBefore | Phase::ArrSep | Phase::ArrComma | Phase::ArrValue(_) => {
                return Err("json syntax error: unclosed json value".to_owned());
            }
        }
        Ok(rows)
    }

    fn push_byte(&mut self, byte: u8, rows: &mut Vec<CsvRow>) -> Result<(), String> {
        if self.mode == JsonMode::Lines {
            let mut line_buf = std::mem::take(&mut self.line_buf);
            let result = line_buf.push(byte, self, rows);
            self.line_buf = line_buf;
            return result;
        }
        let mut pending = Some(byte);
        while let Some(current) = pending.take() {
            let phase = std::mem::replace(&mut self.phase, Phase::Done);
            match phase {
                Phase::ObjLead => {
                    if is_ws(current) {
                        self.phase = Phase::ObjLead;
                    } else {
                        let mut acc = Acc::new(self.max_record);
                        match acc.push(current)? {
                            Feed::More => self.phase = Phase::ObjValue(acc),
                            Feed::Done => {
                                let raw = acc.take();
                                self.phase = Phase::ObjTail;
                                self.emit(raw, true, rows)?;
                            }
                            Feed::Unread => {
                                return Err("json syntax error: expected an object".to_owned());
                            }
                        }
                    }
                }
                Phase::ObjValue(mut acc) => match acc.push(current)? {
                    Feed::More => self.phase = Phase::ObjValue(acc),
                    Feed::Done => {
                        let raw = acc.take();
                        self.phase = Phase::ObjTail;
                        self.emit(raw, true, rows)?;
                    }
                    Feed::Unread => {
                        let raw = acc.take();
                        self.phase = Phase::ObjTail;
                        self.emit(raw, true, rows)?;
                        pending = Some(current);
                    }
                },
                Phase::ObjTail => {
                    if is_ws(current) {
                        self.phase = Phase::ObjTail;
                    } else {
                        return Err("json syntax error: trailing data after json value".to_owned());
                    }
                }
                Phase::ArrLead => {
                    if is_ws(current) {
                        self.phase = Phase::ArrLead;
                    } else if current == b'[' {
                        self.phase = Phase::ArrBefore;
                    } else {
                        return Err("json syntax error: expected an array".to_owned());
                    }
                }
                Phase::ArrBefore => {
                    if is_ws(current) {
                        self.phase = Phase::ArrBefore;
                    } else if current == b']' {
                        self.phase = Phase::ArrTail;
                    } else {
                        let mut acc = Acc::new(self.max_record);
                        match acc.push(current)? {
                            Feed::More => self.phase = Phase::ArrValue(acc),
                            Feed::Done => {
                                let raw = acc.take();
                                self.phase = Phase::ArrSep;
                                self.emit(raw, false, rows)?;
                            }
                            Feed::Unread => {
                                return Err("json syntax error".to_owned());
                            }
                        }
                    }
                }
                Phase::ArrValue(mut acc) => match acc.push(current)? {
                    Feed::More => self.phase = Phase::ArrValue(acc),
                    Feed::Done => {
                        let raw = acc.take();
                        self.phase = Phase::ArrSep;
                        self.emit(raw, false, rows)?;
                    }
                    Feed::Unread => {
                        let raw = acc.take();
                        self.phase = Phase::ArrSep;
                        self.emit(raw, false, rows)?;
                        pending = Some(current);
                    }
                },
                Phase::ArrSep => {
                    if is_ws(current) {
                        self.phase = Phase::ArrSep;
                    } else if current == b',' {
                        self.phase = Phase::ArrComma;
                    } else if current == b']' {
                        self.phase = Phase::ArrTail;
                    } else {
                        return Err("json syntax error".to_owned());
                    }
                }
                Phase::ArrComma => {
                    if is_ws(current) {
                        self.phase = Phase::ArrComma;
                    } else if current == b']' {
                        return Err("json syntax error".to_owned());
                    } else {
                        let mut acc = Acc::new(self.max_record);
                        match acc.push(current)? {
                            Feed::More => self.phase = Phase::ArrValue(acc),
                            Feed::Done => {
                                let raw = acc.take();
                                self.phase = Phase::ArrSep;
                                self.emit(raw, false, rows)?;
                            }
                            Feed::Unread => {
                                return Err("json syntax error".to_owned());
                            }
                        }
                    }
                }
                Phase::ArrTail => {
                    if is_ws(current) {
                        self.phase = Phase::ArrTail;
                    } else {
                        return Err("json syntax error: trailing data after json value".to_owned());
                    }
                }
                Phase::Lines | Phase::Done => {
                    return Err("json syntax error".to_owned());
                }
            }
        }
        Ok(())
    }

    fn emit(
        &mut self,
        raw: Vec<u8>,
        object_required: bool,
        rows: &mut Vec<CsvRow>,
    ) -> Result<(), String> {
        let line = if self.mode == JsonMode::Array {
            self.element += 1;
            self.element
        } else {
            self.line = 1;
            1
        };
        let row = interpret(
            raw,
            line,
            Policy {
                invalid_fatal: object_required || self.mode == JsonMode::Array,
                non_object_fatal: object_required,
            },
            self.target,
        )?;
        rows.push(row);
        Ok(())
    }
}

#[derive(Default)]
struct LineBuf {
    buf: Vec<u8>,
    count: usize,
    pending_cr: bool,
    saw_non_ws: bool,
    over: bool,
    active: bool,
}

impl LineBuf {
    fn push(
        &mut self,
        byte: u8,
        parser: &mut JsonParser<'_>,
        rows: &mut Vec<CsvRow>,
    ) -> Result<(), String> {
        if byte == b'\n' {
            self.pending_cr = false;
            self.finish_line(parser, rows)?;
            return Ok(());
        }
        self.active = true;
        if self.pending_cr {
            self.pending_cr = false;
            self.store(b'\r', parser.max_record);
        }
        if byte == b'\r' {
            self.pending_cr = true;
            return Ok(());
        }
        self.store(byte, parser.max_record);
        Ok(())
    }

    fn finish(
        &mut self,
        parser: &mut JsonParser<'_>,
        rows: &mut Vec<CsvRow>,
    ) -> Result<(), String> {
        if self.pending_cr {
            self.pending_cr = false;
            self.store(b'\r', parser.max_record);
        }
        if !self.active {
            return Ok(());
        }
        self.finish_line(parser, rows)
    }

    fn store(&mut self, byte: u8, max: usize) {
        if self.over {
            if !is_ws(byte) {
                self.saw_non_ws = true;
            }
            return;
        }
        self.count += 1;
        if self.count > max {
            self.over = true;
            if !self.saw_non_ws {
                self.buf.clear();
            } else if self.buf.len() > 200 {
                self.buf.truncate(200);
            }
            if !is_ws(byte) {
                self.saw_non_ws = true;
            }
            return;
        }
        // Leading whitespace is counted but not stored. A blank line therefore
        // never buffers its bytes.
        if is_ws(byte) && !self.saw_non_ws {
            return;
        }
        self.saw_non_ws = true;
        self.buf.push(byte);
    }

    fn finish_line(
        &mut self,
        parser: &mut JsonParser<'_>,
        rows: &mut Vec<CsvRow>,
    ) -> Result<(), String> {
        parser.line += 1;
        let line = parser.line;
        let buf = std::mem::take(&mut self.buf);
        let saw = self.saw_non_ws;
        let over = self.over;
        *self = LineBuf::default();
        if !saw {
            return Ok(());
        }
        if over {
            rows.push(malformed(line, "row exceeds byte limit", buf));
            return Ok(());
        }
        let row = interpret(
            buf,
            line,
            Policy {
                invalid_fatal: false,
                non_object_fatal: false,
            },
            parser.target,
        )?;
        rows.push(row);
        Ok(())
    }
}

struct Policy {
    invalid_fatal: bool,
    non_object_fatal: bool,
}

fn interpret(
    raw: Vec<u8>,
    line: u64,
    policy: Policy,
    target: JsonTarget<'_>,
) -> Result<CsvRow, String> {
    let text = match std::str::from_utf8(&raw) {
        Ok(text) => text,
        Err(_) => return bad(policy.invalid_fatal, "invalid json", raw, line),
    };
    let body = text.trim_matches(is_ws_char);
    if body.is_empty() {
        return bad(policy.invalid_fatal, "invalid json", raw, line);
    }
    let bytes = body.as_bytes();
    // Validate the whole value before treating a non-object as a filtered row.
    // An illegal scalar or a broken nest is not "valid JSON that is not an object".
    if end_of_value(bytes, 0) != Ok(bytes.len()) {
        return bad(policy.invalid_fatal, "invalid json", raw, line);
    }
    if !body.starts_with('{') {
        return if policy.non_object_fatal {
            Err("json syntax error: expected an object".to_owned())
        } else {
            Ok(malformed(line, "not an object", raw))
        };
    }
    let pairs = match object_pairs(bytes) {
        Ok(pairs) => pairs,
        Err(_) => return bad(policy.invalid_fatal, "invalid json", raw, line),
    };
    if keys_collide(pairs.iter().map(|(key, _)| key.as_str())) {
        return Ok(malformed(line, "duplicate key", raw));
    }
    let mut by_fold = HashMap::with_capacity(pairs.len());
    for (key, range) in pairs {
        by_fold.insert(column_name_key(&key), range);
    }
    let fields = match target {
        JsonTarget::Table { table, binding } => {
            let mut fields = vec![CsvField::Null; binding.expected_fields];
            for (index, column) in table.columns.iter().enumerate() {
                let Some(slot) = binding.sources[index] else {
                    continue;
                };
                let Some(range) = by_fold.get(&column_name_key(&column.name)) else {
                    continue;
                };
                match value_to_field(&bytes[range.clone()]) {
                    Ok(field) => fields[slot] = field,
                    Err(()) => return bad(policy.invalid_fatal, "invalid json", raw, line),
                }
            }
            fields
        }
        JsonTarget::InputKeys(keys) => {
            let mut fields = vec![CsvField::Null; keys.len()];
            for (slot, folded_key) in keys.iter().enumerate() {
                let Some(range) = by_fold.get(folded_key) else {
                    continue;
                };
                match value_to_field(&bytes[range.clone()]) {
                    Ok(field) => fields[slot] = field,
                    Err(()) => return bad(policy.invalid_fatal, "invalid json", raw, line),
                }
            }
            fields
        }
    };
    Ok(CsvRow {
        line,
        fields,
        preview: preview_of(&raw),
        malformed: None,
        raw: crate::error_log::retained_raw(raw, None),
    })
}

fn bad(fatal: bool, reason: &'static str, raw: Vec<u8>, line: u64) -> Result<CsvRow, String> {
    if fatal {
        Err(if reason == "invalid json" {
            "json syntax error".to_owned()
        } else {
            reason.to_owned()
        })
    } else {
        Ok(malformed(line, reason, raw))
    }
}

fn malformed(line: u64, reason: &'static str, raw: Vec<u8>) -> CsvRow {
    let kept = crate::error_log::retained_raw(raw, Some(reason));
    CsvRow {
        line,
        fields: Vec::new(),
        preview: preview_of(&kept),
        malformed: Some(reason),
        raw: kept,
    }
}

pub(crate) fn keys_collide<'b>(keys: impl Iterator<Item = &'b str>) -> bool {
    let mut seen = HashSet::new();
    for key in keys {
        if !seen.insert(column_name_key(key)) {
            return true;
        }
    }
    false
}

pub(crate) fn value_to_field(raw: &[u8]) -> Result<CsvField, ()> {
    let text = std::str::from_utf8(raw).map_err(|_| ())?;
    match text.as_bytes().first().copied() {
        Some(b'"') => {
            let value: String = serde_json::from_str(text).map_err(|_| ())?;
            Ok(CsvField::Bytes(value.into_bytes()))
        }
        Some(b't' | b'f') if text == "true" || text == "false" => {
            Ok(CsvField::Bytes(text.as_bytes().to_vec()))
        }
        Some(b'n') if text == "null" => Ok(CsvField::Null),
        Some(b'{' | b'[') => Ok(CsvField::Structured(compact_json(text).into_bytes())),
        Some(b'-' | b'0'..=b'9') => {
            // 数字保留扫描器已经接受的字面量。`1e400` 这类超出 f64 的指数仍是
            // 合法 JSON，不能再交给会按 f64 拒绝它的解析器。
            Ok(CsvField::Bytes(text.as_bytes().to_vec()))
        }
        Some(_) => Err(()),
        None => Err(()),
    }
}

pub(crate) fn object_pairs(
    bytes: &[u8],
) -> Result<Vec<(String, std::ops::Range<usize>)>, &'static str> {
    let mut index = skip_ws(bytes, 0)?;
    if bytes.get(index) != Some(&b'{') {
        return Err("not an object");
    }
    index += 1;
    let mut pairs = Vec::new();
    loop {
        index = skip_ws(bytes, index)?;
        if bytes.get(index) == Some(&b'}') && pairs.is_empty() {
            index += 1;
            break;
        }
        if bytes.get(index) != Some(&b'"') {
            return Err("invalid json");
        }
        let key_end = end_of_string(bytes, index)?;
        let key = unescape_string(&bytes[index..key_end])?;
        index = skip_ws(bytes, key_end)?;
        if bytes.get(index) != Some(&b':') {
            return Err("invalid json");
        }
        index = skip_ws(bytes, index + 1)?;
        let start = index;
        let end = end_of_value(bytes, index)?;
        pairs.push((key, start..end));
        index = skip_ws(bytes, end)?;
        match bytes.get(index) {
            Some(b',') => {
                index = skip_ws(bytes, index + 1)?;
                if bytes.get(index) == Some(&b'}') {
                    return Err("invalid json");
                }
            }
            Some(b'}') => {
                index += 1;
                break;
            }
            _ => return Err("invalid json"),
        }
    }
    index = skip_ws(bytes, index)?;
    if index != bytes.len() {
        return Err("invalid json");
    }
    Ok(pairs)
}

/// One JSON value, with commas, colons, and member structure checked.
///
/// Containers sit on a heap stack. The walk itself does not recurse, so a
/// 10,000-level value under the record cap does not overflow the call stack
/// and is not rejected by serde_json's 128-level `Value` limit.
pub(crate) fn end_of_value(bytes: &[u8], start: usize) -> Result<usize, &'static str> {
    let mut index = start;
    let mut stack: Vec<Container> = Vec::new();
    let mut expect = Expect::Value;
    loop {
        if index >= bytes.len() {
            return Err("invalid json");
        }
        if is_ws(bytes[index]) {
            index += 1;
            continue;
        }
        let byte = bytes[index];
        match expect {
            Expect::Value => match byte {
                b'{' => {
                    stack.push(Container::Object);
                    expect = Expect::ObjectFirst;
                    index += 1;
                }
                b'[' => {
                    stack.push(Container::Array);
                    expect = Expect::ArrayFirst;
                    index += 1;
                }
                b'"' => {
                    index = take_string(bytes, index)?;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b't' => {
                    index = take_word(bytes, index, b"true")?;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b'f' => {
                    index = take_word(bytes, index, b"false")?;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b'n' => {
                    index = take_word(bytes, index, b"null")?;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b'-' | b'0'..=b'9' => {
                    index = take_number(bytes, index)?;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                _ => return Err("invalid json"),
            },
            Expect::ObjectFirst => match byte {
                b'}' => {
                    stack.pop();
                    index += 1;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b'"' => {
                    index = take_string(bytes, index)?;
                    expect = Expect::ObjectColon;
                }
                _ => return Err("invalid json"),
            },
            Expect::ObjectKey => {
                if byte != b'"' {
                    return Err("invalid json");
                }
                index = take_string(bytes, index)?;
                expect = Expect::ObjectColon;
            }
            Expect::ObjectColon => {
                if byte != b':' {
                    return Err("invalid json");
                }
                index += 1;
                expect = Expect::Value;
            }
            Expect::ObjectNext => match byte {
                b'}' => {
                    stack.pop();
                    index += 1;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b',' => {
                    index += 1;
                    expect = Expect::ObjectKey;
                }
                _ => return Err("invalid json"),
            },
            Expect::ArrayFirst => {
                if byte == b']' {
                    stack.pop();
                    index += 1;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                } else {
                    expect = Expect::Value;
                }
            }
            Expect::ArrayNext => match byte {
                b']' => {
                    stack.pop();
                    index += 1;
                    if stack.is_empty() {
                        return Ok(index);
                    }
                    expect = after_value(&stack)?;
                }
                b',' => {
                    index += 1;
                    expect = Expect::Value;
                }
                _ => return Err("invalid json"),
            },
        }
    }
}

enum Container {
    Object,
    Array,
}

enum Expect {
    Value,
    ObjectFirst,
    ObjectKey,
    ObjectColon,
    ObjectNext,
    ArrayFirst,
    ArrayNext,
}

fn after_value(stack: &[Container]) -> Result<Expect, &'static str> {
    match stack.last() {
        Some(Container::Object) => Ok(Expect::ObjectNext),
        Some(Container::Array) => Ok(Expect::ArrayNext),
        None => Err("invalid json"),
    }
}

fn take_string(bytes: &[u8], start: usize) -> Result<usize, &'static str> {
    let end = end_of_string(bytes, start)?;
    unescape_string(&bytes[start..end])?;
    Ok(end)
}

fn take_word(bytes: &[u8], start: usize, word: &[u8]) -> Result<usize, &'static str> {
    let end = start + word.len();
    if bytes.get(start..end) != Some(word) {
        return Err("invalid json");
    }
    if bytes.get(end).is_some_and(|byte| !ends_literal(*byte)) {
        return Err("invalid json");
    }
    Ok(end)
}

fn take_number(bytes: &[u8], start: usize) -> Result<usize, &'static str> {
    let mut index = start;
    if bytes.get(index) == Some(&b'-') {
        index += 1;
    }
    let Some(first) = bytes.get(index).copied() else {
        return Err("invalid json");
    };
    if first == b'0' {
        index += 1;
    } else if first.is_ascii_digit() {
        while bytes.get(index).is_some_and(|byte| byte.is_ascii_digit()) {
            index += 1;
        }
    } else {
        return Err("invalid json");
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let frac = index;
        while bytes.get(index).is_some_and(|byte| byte.is_ascii_digit()) {
            index += 1;
        }
        if index == frac {
            return Err("invalid json");
        }
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        let exp = index;
        while bytes.get(index).is_some_and(|byte| byte.is_ascii_digit()) {
            index += 1;
        }
        if index == exp {
            return Err("invalid json");
        }
    }
    if bytes.get(index).is_some_and(|byte| !ends_literal(*byte)) {
        return Err("invalid json");
    }
    Ok(index)
}

fn end_of_string(bytes: &[u8], start: usize) -> Result<usize, &'static str> {
    let mut index = start + 1;
    let mut escape = false;
    while index < bytes.len() {
        let byte = bytes[index];
        index += 1;
        if escape {
            escape = false;
            continue;
        }
        if byte == b'\\' {
            escape = true;
            continue;
        }
        if byte == b'"' {
            return Ok(index);
        }
    }
    Err("invalid json")
}

fn ends_literal(byte: u8) -> bool {
    is_ws(byte) || matches!(byte, b',' | b']' | b'}' | b':')
}

fn unescape_string(bytes: &[u8]) -> Result<String, &'static str> {
    let text = std::str::from_utf8(bytes).map_err(|_| "invalid json")?;
    serde_json::from_str(text).map_err(|_| "invalid json")
}

fn compact_json(raw: &str) -> String {
    let mut out = Vec::with_capacity(raw.len());
    let mut in_string = false;
    let mut escape = false;
    for byte in raw.bytes() {
        if in_string {
            out.push(byte);
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        if byte == b'"' {
            in_string = true;
            out.push(byte);
            continue;
        }
        if is_ws(byte) {
            continue;
        }
        out.push(byte);
    }
    String::from_utf8(out)
        .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
}

fn skip_ws(bytes: &[u8], mut index: usize) -> Result<usize, &'static str> {
    while index < bytes.len() && is_ws(bytes[index]) {
        index += 1;
    }
    if index > bytes.len() {
        return Err("invalid json");
    }
    Ok(index)
}

fn is_literal_start(byte: u8) -> bool {
    byte.is_ascii_digit() || matches!(byte, b'-' | b't' | b'f' | b'n')
}

fn is_ws(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

/// Deepest object or array nesting. The outermost container is 1.
///
/// The walk is a single loop. It does not recurse, and it stops once the depth
/// passes [`JSON_COLUMN_MAX_DEPTH`] so a huge value is not fully scanned.
pub(crate) const JSON_COLUMN_MAX_DEPTH: u32 = 127;

pub(crate) fn json_container_depth(text: &str) -> u32 {
    let mut depth = 0u32;
    let mut max_depth = 0u32;
    let mut in_string = false;
    let mut escape = false;
    for byte in text.bytes() {
        if in_string {
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'{' | b'[' => {
                depth = depth.saturating_add(1);
                if depth > max_depth {
                    max_depth = depth;
                }
                if max_depth > JSON_COLUMN_MAX_DEPTH {
                    return max_depth;
                }
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    max_depth
}

fn is_ws_char(byte: char) -> bool {
    matches!(byte, ' ' | '\t' | '\n' | '\r')
}

enum Phase {
    ObjLead,
    ObjValue(Acc),
    ObjTail,
    ArrLead,
    ArrBefore,
    ArrValue(Acc),
    ArrSep,
    ArrComma,
    ArrTail,
    Lines,
    Done,
}

struct Acc {
    data: Vec<u8>,
    kind: AccKind,
    max: usize,
}

enum AccKind {
    Empty,
    Str {
        escape: bool,
    },
    Lit,
    Nest {
        depth: u32,
        string: bool,
        escape: bool,
    },
}

enum Feed {
    More,
    Done,
    Unread,
}

impl Acc {
    fn new(max: usize) -> Self {
        Self {
            data: Vec::new(),
            kind: AccKind::Empty,
            max,
        }
    }

    fn take(&mut self) -> Vec<u8> {
        self.kind = AccKind::Empty;
        std::mem::take(&mut self.data)
    }

    fn push_owned(&mut self, byte: u8) -> Result<(), String> {
        if self.data.len() >= self.max {
            return Err("json record exceeds byte limit".to_owned());
        }
        self.data.push(byte);
        Ok(())
    }

    fn push(&mut self, byte: u8) -> Result<Feed, String> {
        match self.kind {
            AccKind::Empty => self.start(byte),
            AccKind::Str { escape } => self.push_str(byte, escape),
            AccKind::Lit => self.push_lit(byte),
            AccKind::Nest {
                depth,
                string,
                escape,
            } => self.push_nest(byte, depth, string, escape),
        }
    }

    fn start(&mut self, byte: u8) -> Result<Feed, String> {
        match byte {
            b'"' => {
                self.push_owned(byte)?;
                self.kind = AccKind::Str { escape: false };
                Ok(Feed::More)
            }
            b'{' | b'[' => {
                self.push_owned(byte)?;
                self.kind = AccKind::Nest {
                    depth: 1,
                    string: false,
                    escape: false,
                };
                Ok(Feed::More)
            }
            byte if is_literal_start(byte) => {
                self.kind = AccKind::Lit;
                self.push_lit(byte)
            }
            _ => Err("json syntax error".to_owned()),
        }
    }

    fn push_str(&mut self, byte: u8, escape: bool) -> Result<Feed, String> {
        self.push_owned(byte)?;
        if escape {
            self.kind = AccKind::Str { escape: false };
            return Ok(Feed::More);
        }
        if byte == b'\\' {
            self.kind = AccKind::Str { escape: true };
            return Ok(Feed::More);
        }
        if byte == b'"' {
            return Ok(Feed::Done);
        }
        Ok(Feed::More)
    }

    fn push_lit(&mut self, byte: u8) -> Result<Feed, String> {
        if self.data.is_empty() {
            self.push_owned(byte)?;
            return Ok(Feed::More);
        }
        if ends_literal(byte) {
            return Ok(Feed::Unread);
        }
        self.push_owned(byte)?;
        Ok(Feed::More)
    }

    fn push_nest(
        &mut self,
        byte: u8,
        mut depth: u32,
        mut string: bool,
        mut escape: bool,
    ) -> Result<Feed, String> {
        self.push_owned(byte)?;
        if string {
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                string = false;
            }
            self.kind = AccKind::Nest {
                depth,
                string,
                escape,
            };
            return Ok(Feed::More);
        }
        match byte {
            b'"' => string = true,
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Ok(Feed::Done);
                }
            }
            _ => {}
        }
        self.kind = AccKind::Nest {
            depth,
            string,
            escape,
        };
        Ok(Feed::More)
    }
}

fn finish_open_literal(mut acc: Acc) -> Result<Vec<u8>, String> {
    match acc.kind {
        AccKind::Lit if !acc.data.is_empty() => Ok(acc.take()),
        _ => Err("json syntax error: unclosed json value".to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::ColumnMeta;
    use ferrolap_common::{ColumnId, DbId, TableId};
    use ferrolap_types::LogicalType;

    fn column(id: u64, name: &str, logical: LogicalType, nullable: bool) -> ColumnMeta {
        ColumnMeta {
            id: ColumnId(id),
            name: name.to_owned(),
            logical_type: logical,
            nullable,
            comment: None,
        }
    }

    fn table() -> TableMeta {
        TableMeta::duplicate_column(
            TableId(1),
            DbId(1),
            "t",
            vec![
                column(1, "id", LogicalType::BigInt, true),
                column(2, "name", LogicalType::String, true),
            ],
        )
    }

    fn binding(table: &TableMeta) -> ColumnBinding {
        ColumnBinding {
            sources: (0..table.columns.len()).map(Some).collect(),
            expected_fields: table.columns.len(),
        }
    }

    fn parse(mode: JsonMode, body: &[u8]) -> Result<Vec<CsvRow>, String> {
        let table = table();
        let binding = binding(&table);
        let mut parser = JsonParser::new(mode, &table, &binding);
        let mut rows = Vec::new();
        for byte in body {
            rows.extend(parser.push(&[*byte])?);
        }
        rows.extend(parser.finish()?);
        Ok(rows)
    }

    #[test]
    fn deep_array_value_does_not_recurse() {
        let depth = 10_000;
        let mut body = String::from("{\"name\":");
        body.push_str(&"[".repeat(depth));
        body.push('1');
        body.push_str(&"]".repeat(depth));
        body.push('}');
        assert!(body.len() < MAX_RECORD_BYTES);
        let rows = parse(JsonMode::Object, body.as_bytes()).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        let CsvField::Structured(text) = &rows[0].fields[1] else {
            panic!("{:?}", rows[0].fields);
        };
        let text = std::str::from_utf8(text).unwrap();
        assert!(text.starts_with("[[["));
        assert!(text.ends_with("]]]"));
        assert_eq!(text.matches('[').count(), depth);
    }

    #[test]
    fn ndjson_crlf_size_keeps_other_whitespace() {
        let table = table();
        let binding = binding(&table);
        let mut parser = JsonParser::new(JsonMode::Lines, &table, &binding);
        parser.set_max_record_bytes(4);
        let mut rows = parser.push(b"abcd\r\n").unwrap();
        rows.extend(parser.push(b"abcde\r\n").unwrap());
        rows.extend(parser.finish().unwrap());
        assert_ne!(
            rows[0].malformed,
            Some("row exceeds byte limit"),
            "{rows:?}"
        );
        assert_eq!(rows[0].line, 1);
        assert_eq!(
            rows[1].malformed,
            Some("row exceeds byte limit"),
            "{rows:?}"
        );
        assert_eq!(rows[1].line, 2);
    }

    #[test]
    fn oversized_ndjson_line_keeps_exactly_200_bytes() {
        let table = table();
        let binding = binding(&table);
        let mut parser = JsonParser::new(JsonMode::Lines, &table, &binding);
        parser.set_max_record_bytes(201);
        let mut body = vec![b'a'; 400];
        body.push(b'\n');
        let rows = parser.push(&body).unwrap();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0].malformed, Some("row exceeds byte limit"));
        assert_eq!(rows[0].raw.len(), 200);
        assert!(rows[0].raw.iter().all(|byte| *byte == b'a'));
    }

    fn object_of_len(len: usize) -> Vec<u8> {
        let prefix = b"{\"name\":\"";
        let suffix = b"\"}";
        let pad = len - prefix.len() - suffix.len();
        let mut out = Vec::with_capacity(len);
        out.extend_from_slice(prefix);
        out.extend(std::iter::repeat_n(b'a', pad));
        out.extend_from_slice(suffix);
        assert_eq!(out.len(), len);
        out
    }

    #[test]
    fn ndjson_crlf_accepts_exactly_one_mibibyte_and_filters_one_extra_byte() {
        let exact = object_of_len(MAX_RECORD_BYTES);
        let mut with_crlf = exact.clone();
        with_crlf.extend_from_slice(b"\r\n");
        let rows = parse(JsonMode::Lines, &with_crlf).unwrap();
        assert_eq!(rows.len(), 1, "{:?}", rows[0].malformed);
        assert!(rows[0].malformed.is_none(), "{:?}", rows[0].malformed);
        let CsvField::Bytes(name) = &rows[0].fields[1] else {
            panic!("{:?}", rows[0].fields);
        };
        assert_eq!(name.len(), MAX_RECORD_BYTES - b"{\"name\":\"\"}".len());

        let mut over = object_of_len(MAX_RECORD_BYTES + 1);
        over.extend_from_slice(b"\r\n");
        let rows = parse(JsonMode::Lines, &over).unwrap();
        assert_eq!(rows[0].malformed, Some("row exceeds byte limit"));

        // A space before CRLF counts. The record is then one byte over.
        let mut spaced = object_of_len(MAX_RECORD_BYTES);
        spaced.extend_from_slice(b" \r\n");
        let rows = parse(JsonMode::Lines, &spaced).unwrap();
        assert_eq!(rows[0].malformed, Some("row exceeds byte limit"));
    }

    #[test]
    fn oversized_blank_line_is_skipped_without_keeping_the_line() {
        let table = table();
        let binding = binding(&table);
        let mut parser = JsonParser::new(JsonMode::Lines, &table, &binding);
        parser.set_max_record_bytes(8);
        let spaces = parser.push(&[b' '; 100]).unwrap();
        assert!(spaces.is_empty());
        assert_eq!(parser.retained_line_bytes(), 0);
        parser.set_max_record_bytes(MAX_RECORD_BYTES);
        let mut rows = parser.push(b"\n{\"id\":1,\"name\":\"a\"}\n").unwrap();
        rows.extend(parser.finish().unwrap());
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        assert_eq!(rows[0].line, 2);

        let mut body = vec![b' '; MAX_RECORD_BYTES + 1];
        body.extend_from_slice(b"\r\n{\"id\":1,\"name\":\"a\"}\r\n");
        let rows = parse(JsonMode::Lines, &body).unwrap();
        assert_eq!(
            rows.len(),
            1,
            "{:?}",
            rows.iter().map(|row| row.line).collect::<Vec<_>>()
        );
        assert!(rows[0].malformed.is_none(), "{:?}", rows[0].malformed);
        assert_eq!(rows[0].line, 2);
    }

    #[test]
    fn json_column_depth_boundary_is_127() {
        assert_eq!(json_container_depth("1"), 0);
        assert_eq!(json_container_depth("[1]"), 1);
        assert_eq!(json_container_depth(&nested_array(127)), 127);
        assert!(json_container_depth(&nested_array(128)) > 127);
        assert!(json_container_depth(&nested_array(10_000)) > 127);
    }

    #[test]
    fn illegal_nests_are_not_rewritten_into_records() {
        for body in [
            r#"{"name":[1 2]}"#,
            r#"{"name":[1,,2]}"#,
            r#"{"name":{"a"}}"#,
            r#"{"name":{1:2}}"#,
        ] {
            let rows = parse(JsonMode::Lines, body.as_bytes()).unwrap();
            assert_eq!(rows.len(), 1, "{body}");
            assert_eq!(rows[0].malformed, Some("invalid json"), "{body}");
            let err = parse(JsonMode::Object, body.as_bytes()).unwrap_err();
            assert!(err.contains("json syntax error"), "{body}: {err}");
            let wrapped = format!("[{body}]");
            let err = parse(JsonMode::Array, wrapped.as_bytes()).unwrap_err();
            assert!(err.contains("json syntax error"), "{body}: {err}");
        }
    }

    #[test]
    fn illegal_array_elements_fail_the_load() {
        for body in ["[tru]", "[[1,]]", "[01]", "[1.]", "[\"\\q\"]", "[1,]"] {
            let err = parse(JsonMode::Array, body.as_bytes()).unwrap_err();
            assert!(err.contains("json syntax error"), "{body}: {err}");
        }
        let rows = parse(JsonMode::Array, b"[1]").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].malformed, Some("not an object"));
        let lines = parse(JsonMode::Lines, b"tru\n").unwrap();
        assert_eq!(lines[0].malformed, Some("invalid json"));
    }

    fn distinct_key_object(count: usize) -> String {
        let mut body = String::from("{");
        for index in 0..count {
            if index > 0 {
                body.push(',');
            }
            body.push_str("\"k");
            body.push_str(&index.to_string());
            body.push_str("\":0");
        }
        body.push('}');
        body
    }

    fn fastest_parse(count: usize) -> std::time::Duration {
        let body = distinct_key_object(count);
        let bytes = body.as_bytes();
        let _ = parse(JsonMode::Object, bytes).unwrap();
        let mut best = std::time::Duration::from_secs(60);
        for _ in 0..3 {
            let started = std::time::Instant::now();
            let rows = parse(JsonMode::Object, bytes).unwrap();
            assert!(rows[0].malformed.is_none(), "{:?}", rows[0].malformed);
            best = best.min(started.elapsed());
        }
        best
    }

    #[test]
    fn distinct_keys_are_compared_in_linear_time() {
        // 10 倍的键。嵌套扫描大约是 100 倍。取三次里最快的一次，并用下限
        // 吸收计时噪声，避免慢机器上的绝对时限偶发失败。
        let small = fastest_parse(400);
        let large = fastest_parse(4_000);
        let base = small.max(std::time::Duration::from_millis(5));
        assert!(
            large < base.saturating_mul(25),
            "400 keys {small:?}, 4000 keys {large:?}"
        );
        let collide = parse(JsonMode::Lines, br#"{"id":1,"x":2,"X":3}"#).unwrap();
        assert_eq!(collide[0].malformed, Some("duplicate key"));
    }

    #[test]
    fn json_syntax_table_and_oversized_exponent() {
        let rows = parse(JsonMode::Object, br#"{"id":1e400,"name":"a"}"#).unwrap();
        assert!(rows[0].malformed.is_none(), "{rows:?}");
        let CsvField::Bytes(id) = &rows[0].fields[0] else {
            panic!("{:?}", rows[0].fields);
        };
        assert_eq!(id, b"1e400");

        let cases: &[(&str, JsonMode, Option<&str>)] = &[
            (r#"{"id":1e+400}"#, JsonMode::Object, None),
            (r#"{"id":-0.5}"#, JsonMode::Object, None),
            (r#"{"id":0}"#, JsonMode::Lines, None),
            (r#"{"id":01}"#, JsonMode::Lines, Some("invalid json")),
            (r#"{"id":1.}"#, JsonMode::Lines, Some("invalid json")),
            (r#"{"id":1e}"#, JsonMode::Lines, Some("invalid json")),
            (r#"{"id":1e+}"#, JsonMode::Lines, Some("invalid json")),
            (r#"{"id":-}"#, JsonMode::Lines, Some("invalid json")),
            (r#"{"a":1,}"#, JsonMode::Lines, Some("invalid json")),
            (r#"{"a":1,}"#, JsonMode::Object, Some("invalid json")),
            ("[", JsonMode::Object, Some("invalid json")),
            (r#"{"a":"\q"}"#, JsonMode::Lines, Some("invalid json")),
            ("true", JsonMode::Lines, Some("not an object")),
            ("null", JsonMode::Lines, Some("not an object")),
            ("[]", JsonMode::Lines, Some("not an object")),
        ];
        for (body, mode, malformed) in cases {
            match malformed {
                None => {
                    let rows = parse(*mode, body.as_bytes()).unwrap_or_else(|err| {
                        panic!("{mode:?} {body}: {err}");
                    });
                    assert!(
                        rows[0].malformed.is_none(),
                        "{mode:?} {body}: {:?}",
                        rows[0].malformed
                    );
                    if body.contains("1e+400") {
                        let CsvField::Bytes(literal) = &rows[0].fields[0] else {
                            panic!("{:?}", rows[0].fields);
                        };
                        assert_eq!(literal, b"1e+400");
                    }
                }
                Some(expect) => {
                    if *mode == JsonMode::Object {
                        let err = parse(*mode, body.as_bytes()).unwrap_err();
                        assert!(err.contains("json syntax error"), "{body}: {err}");
                    } else {
                        let rows = parse(*mode, body.as_bytes()).unwrap();
                        assert_eq!(rows[0].malformed, Some(*expect), "{body}");
                    }
                }
            }
        }
    }

    #[test]
    fn raw_value_accepts_ten_thousand_levels_without_the_value_limit() {
        let mut text = String::new();
        text.push_str(&"[".repeat(10_000));
        text.push('1');
        text.push_str(&"]".repeat(10_000));
        let parsed: Result<&serde_json::value::RawValue, _> = serde_json::from_str(&text);
        assert!(parsed.is_ok(), "{:?}", parsed.err());
    }

    fn nested_array(depth: usize) -> String {
        let mut text = String::new();
        text.push_str(&"[".repeat(depth));
        text.push('1');
        text.push_str(&"]".repeat(depth));
        text
    }
}
