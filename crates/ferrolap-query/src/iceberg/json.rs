//! Minimal JSON reader for Iceberg metadata and manifest stubs (M9-1A).
//!
//! \`ferrolap-query\` does not declare \`serde_json\` directly, and M9-1A must not
//! change dependency pins, so this module implements the small JSON subset the
//! Iceberg readers need.

use std::collections::BTreeMap;

use ferrolap_common::{Error, Result};

const MAX_DEPTH: usize = 128;

/// Parsed JSON value.
#[derive(Clone, Debug, PartialEq)]
pub enum Json {
    /// \`null\`.
    Null,
    /// \`true\` / \`false\`.
    Bool(bool),
    /// Number, kept as its literal text.
    Number(String),
    /// String.
    String(String),
    /// Array.
    Array(Vec<Json>),
    /// Object (duplicate keys: last one wins).
    Object(BTreeMap<String, Json>),
}

impl Json {
    /// Field of an object, if this is an object and the key exists.
    pub fn get(&self, key: &str) -> Option<&Json> {
        match self {
            Self::Object(map) => map.get(key),
            _ => None,
        }
    }

    /// String value.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    /// Array items.
    pub fn as_array(&self) -> Option<&[Json]> {
        match self {
            Self::Array(items) => Some(items),
            _ => None,
        }
    }

    /// \`true\` when this is an object.
    pub fn is_object(&self) -> bool {
        matches!(self, Self::Object(_))
    }

    /// Signed 64-bit integer value (integral numbers only).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Number(text) => text.parse::<i64>().ok(),
            _ => None,
        }
    }

    /// Serialize this value back to compact JSON bytes.
    pub fn to_json_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_json(&mut out);
        out
    }

    fn write_json(&self, out: &mut Vec<u8>) {
        match self {
            Self::Null => out.extend_from_slice(b"null"),
            Self::Bool(true) => out.extend_from_slice(b"true"),
            Self::Bool(false) => out.extend_from_slice(b"false"),
            Self::Number(text) => out.extend_from_slice(text.as_bytes()),
            Self::String(text) => write_json_string(text, out),
            Self::Array(items) => {
                out.push(b'[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    item.write_json(out);
                }
                out.push(b']');
            }
            Self::Object(map) => {
                out.push(b'{');
                for (index, (key, value)) in map.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    write_json_string(key, out);
                    out.push(b':');
                    value.write_json(out);
                }
                out.push(b'}');
            }
        }
    }

    /// Unsigned 64-bit integer value (integral numbers only).
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(text) => text.parse::<u64>().ok(),
            _ => None,
        }
    }
}

/// Parse a complete JSON document.
pub fn parse_json(bytes: &[u8]) -> Result<Json> {
    let text =
        std::str::from_utf8(bytes).map_err(|error| invalid(format!("not UTF-8: {error}")))?;
    let mut parser = Parser {
        bytes: text.as_bytes(),
        pos: 0,
    };
    parser.skip_ws();
    let value = parser.value(0)?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(invalid(format!("trailing data at byte {}", parser.pos)));
    }
    Ok(value)
}

fn invalid(message: impl std::fmt::Display) -> Error {
    Error::invalid_argument(format!("invalid JSON: {message}"))
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, literal: &[u8]) -> Result<()> {
        if self.bytes[self.pos..].starts_with(literal) {
            self.pos += literal.len();
            Ok(())
        } else {
            Err(invalid(format!("unexpected token at byte {}", self.pos)))
        }
    }

    fn value(&mut self, depth: usize) -> Result<Json> {
        if depth > MAX_DEPTH {
            return Err(invalid("nesting too deep"));
        }
        match self.peek() {
            Some(b'{') => self.object(depth),
            Some(b'[') => self.array(depth),
            Some(b'"') => self.string().map(Json::String),
            Some(b't') => {
                self.expect(b"true")?;
                Ok(Json::Bool(true))
            }
            Some(b'f') => {
                self.expect(b"false")?;
                Ok(Json::Bool(false))
            }
            Some(b'n') => {
                self.expect(b"null")?;
                Ok(Json::Null)
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(other) => Err(invalid(format!(
                "unexpected byte {:?} at byte {}",
                other as char, self.pos
            ))),
            None => Err(invalid("unexpected end of input")),
        }
    }

    fn object(&mut self, depth: usize) -> Result<Json> {
        self.pos += 1;
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(Json::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(invalid(format!("expected object key at byte {}", self.pos)));
            }
            let key = self.string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(invalid(format!("expected ':' at byte {}", self.pos)));
            }
            self.pos += 1;
            self.skip_ws();
            let value = self.value(depth + 1)?;
            map.insert(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(Json::Object(map));
                }
                _ => {
                    return Err(invalid(format!(
                        "expected ',' or '}}' at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn array(&mut self, depth: usize) -> Result<Json> {
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Json::Array(items));
        }
        loop {
            self.skip_ws();
            items.push(self.value(depth + 1)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(Json::Array(items));
                }
                _ => return Err(invalid(format!("expected ',' or ']' at byte {}", self.pos))),
            }
        }
    }

    fn number(&mut self) -> Result<Json> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(invalid(format!("invalid number at byte {start}"))),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(invalid(format!("invalid number at byte {start}")));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(invalid(format!("invalid number at byte {start}")));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|error| invalid(error.to_string()))?;
        Ok(Json::Number(text.to_owned()))
    }

    fn hex4(&mut self) -> Result<u32> {
        let slice = self
            .bytes
            .get(self.pos..self.pos + 4)
            .ok_or_else(|| invalid("truncated \\u escape"))?;
        let text = std::str::from_utf8(slice).map_err(|_| invalid("invalid \\u escape"))?;
        let value = u32::from_str_radix(text, 16).map_err(|_| invalid("invalid \\u escape"))?;
        self.pos += 4;
        Ok(value)
    }

    fn string(&mut self) -> Result<String> {
        self.pos += 1;
        let mut out: Vec<u8> = Vec::new();
        loop {
            let Some(b) = self.peek() else {
                return Err(invalid("unterminated string"));
            };
            self.pos += 1;
            match b {
                b'"' => {
                    return String::from_utf8(out).map_err(|_| invalid("string is not UTF-8"));
                }
                b'\\' => {
                    let Some(esc) = self.peek() else {
                        return Err(invalid("unterminated escape"));
                    };
                    self.pos += 1;
                    match esc {
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        b'/' => out.push(b'/'),
                        b'b' => out.push(0x08),
                        b'f' => out.push(0x0c),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let mut code = self.hex4()?;
                            if (0xD800..0xDC00).contains(&code) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err(invalid("lone surrogate"));
                                }
                                self.pos += 2;
                                let low = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&low) {
                                    return Err(invalid("invalid surrogate pair"));
                                }
                                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                            }
                            let ch = char::from_u32(code)
                                .ok_or_else(|| invalid("invalid unicode escape"))?;
                            let mut buf = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return Err(invalid("invalid escape")),
                    }
                }
                0x00..=0x1f => return Err(invalid("control character in string")),
                other => out.push(other),
            }
        }
    }
}

fn write_json_string(text: &str, out: &mut Vec<u8>) {
    const QUOTE: u8 = 0x22;
    const BACKSLASH: u8 = 0x5c;
    out.push(QUOTE);
    for ch in text.chars() {
        match ch {
            '"' => out.extend_from_slice(&[BACKSLASH, QUOTE]),
            '\\' => out.extend_from_slice(&[BACKSLASH, BACKSLASH]),
            '\n' => out.extend_from_slice(&[BACKSLASH, b'n']),
            '\r' => out.extend_from_slice(&[BACKSLASH, b'r']),
            '\t' => out.extend_from_slice(&[BACKSLASH, b't']),
            c if (c as u32) < 0x20 => {
                out.push(BACKSLASH);
                out.extend_from_slice(format!("{}u{:04x}", '\\', c as u32).as_bytes());
            }
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(QUOTE);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_documents_and_escapes() {
        let value = parse_json(
            br#" {"a": [1, -2.5e3, true, false, null, "x\n\u4e2d\ud83d\ude00\/"], "b": {"c": {}}} "#,
        )
        .unwrap();
        assert_eq!(value.get("a").unwrap().as_array().unwrap().len(), 6);
        assert_eq!(
            value.get("a").unwrap().as_array().unwrap()[0].as_i64(),
            Some(1)
        );
        assert_eq!(
            value.get("a").unwrap().as_array().unwrap()[5].as_str(),
            Some("x\n\u{4e2d}\u{1f600}/")
        );
        assert!(value.get("b").unwrap().get("c").unwrap().is_object());
    }

    #[test]
    fn rejects_malformed_documents() {
        for bad in [
            &b"{"[..],
            b"[1,]",
            b"{\"a\":1} x",
            b"01",
            b"\"\\q\"",
            b"",
            b"{\"a\" 1}",
        ] {
            assert!(
                parse_json(bad).is_err(),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }
}
