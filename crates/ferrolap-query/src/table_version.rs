//! M9-3B: fold SQL table-version clauses into SnapshotSelector.

use ferrolap_common::{Error, Result};
use sqlparser::ast::{DataType as SqlDataType, Expr, TableVersion, Value, ValueWithSpan};

use crate::iceberg::SnapshotSelector;

/// Convert a parsed `TableVersion` into a concrete snapshot selector.
///
/// - `FOR SYSTEM_TIME AS OF` / `TIMESTAMP AS OF` → AsOfTimestampMs
/// - `VERSION AS OF` → ById
/// - `AT(...)` / `BEFORE(...)` (`Function`) and `CHANGES` → Unsupported
pub fn table_version_to_selector(version: &TableVersion) -> Result<SnapshotSelector> {
    match version {
        TableVersion::ForSystemTimeAsOf(expr) | TableVersion::TimestampAsOf(expr) => {
            let ts = fold_timestamp_ms(expr)?;
            Ok(SnapshotSelector::AsOfTimestampMs(ts))
        }
        TableVersion::VersionAsOf(expr) => {
            let id = fold_i64_literal(expr).map_err(|error| {
                Error::invalid_argument(format!(
                    "VERSION AS OF requires a literal snapshot-id: {error}"
                ))
            })?;
            Ok(SnapshotSelector::ById(id))
        }
        TableVersion::Function(_) => Err(Error::unsupported(
            "table version function form AT(...) / BEFORE(...) is unsupported; use FOR SYSTEM_TIME AS OF, TIMESTAMP AS OF, or VERSION AS OF",
        )),
        TableVersion::Changes { .. } => Err(Error::unsupported(
            "CHANGES table version clause is unsupported",
        )),
    }
}

fn fold_timestamp_ms(expr: &Expr) -> Result<i64> {
    match expr {
        Expr::Value(ValueWithSpan { value, .. }) => match value {
            Value::Number(raw, _) => parse_i64(raw),
            Value::SingleQuotedString(s)
            | Value::DoubleQuotedString(s)
            | Value::NationalStringLiteral(s)
            | Value::HexStringLiteral(s) => parse_timestamp_literal_to_ms(s),
            other => Err(Error::invalid_argument(format!(
                "timestamp version expression must be a literal, got {other}"
            ))),
        },
        Expr::TypedString(typed) => {
            ensure_timestamp_type(&typed.data_type)?;
            let s = value_as_string(&typed.value.value)?;
            parse_timestamp_literal_to_ms(&s)
        }
        Expr::Cast {
            expr, data_type, ..
        } => {
            ensure_timestamp_type(data_type)?;
            fold_timestamp_ms(expr)
        }
        Expr::Nested(inner) => fold_timestamp_ms(inner),
        Expr::BinaryOp { left, op, right } => {
            // 字面量常量表达式：仅支持整数毫秒的加减。
            use sqlparser::ast::BinaryOperator;
            let l = fold_timestamp_ms(left)?;
            let r = fold_timestamp_ms(right)?;
            match op {
                BinaryOperator::Plus => l.checked_add(r),
                BinaryOperator::Minus => l.checked_sub(r),
                _ => {
                    return Err(Error::invalid_argument(
                        "unsupported operator in timestamp version constant expression",
                    ));
                }
            }
            .ok_or_else(|| {
                Error::invalid_argument("timestamp version constant expression overflows")
            })
        }
        Expr::UnaryOp { op, expr } => {
            // Allow unary +/- on numeric millisecond literals only.
            use sqlparser::ast::UnaryOperator;
            let n = fold_i64_literal(expr)?;
            match op {
                UnaryOperator::Plus => Ok(n),
                UnaryOperator::Minus => Ok(-n),
                _ => Err(Error::invalid_argument(
                    "unsupported unary operator in timestamp version expression",
                )),
            }
        }
        _ => Err(Error::invalid_argument(
            "non-literal timestamp version expression cannot be constant-folded; use a timestamp or integer millisecond literal",
        )),
    }
}

fn fold_i64_literal(expr: &Expr) -> Result<i64> {
    match expr {
        Expr::Value(ValueWithSpan { value, .. }) => match value {
            Value::Number(raw, _) => parse_i64(raw),
            _ => Err(Error::invalid_argument("expected an integer literal")),
        },
        Expr::UnaryOp { op, expr } => {
            use sqlparser::ast::UnaryOperator;
            let n = fold_i64_literal(expr)?;
            match op {
                UnaryOperator::Plus => Ok(n),
                UnaryOperator::Minus => Ok(-n),
                _ => Err(Error::invalid_argument(
                    "unsupported unary operator in integer literal",
                )),
            }
        }
        Expr::Cast {
            expr, data_type, ..
        } => {
            // Allow CAST(n AS BIGINT) style folds.
            match data_type {
                SqlDataType::Int(_)
                | SqlDataType::Integer(_)
                | SqlDataType::BigInt(_)
                | SqlDataType::SmallInt(_)
                | SqlDataType::TinyInt(_) => fold_i64_literal(expr),
                _ => Err(Error::invalid_argument(
                    "integer version expression cast target must be an integer type",
                )),
            }
        }
        _ => Err(Error::invalid_argument(
            "expected a constant integer literal",
        )),
    }
}

fn ensure_timestamp_type(data_type: &SqlDataType) -> Result<()> {
    match data_type {
        SqlDataType::Timestamp(_, _)
        | SqlDataType::TimestampNtz(_)
        | SqlDataType::Datetime(_)
        | SqlDataType::Date => Ok(()),
        other => Err(Error::invalid_argument(format!(
            "timestamp version cast target must be TIMESTAMP/DATE, got {other}"
        ))),
    }
}

fn value_as_string(value: &Value) -> Result<String> {
    match value {
        Value::SingleQuotedString(s)
        | Value::DoubleQuotedString(s)
        | Value::NationalStringLiteral(s)
        | Value::HexStringLiteral(s) => Ok(s.clone()),
        other => Err(Error::invalid_argument(format!(
            "typed timestamp value must be a string literal, got {other}"
        ))),
    }
}

fn parse_i64(raw: &str) -> Result<i64> {
    raw.parse::<i64>()
        .map_err(|_| Error::invalid_argument(format!("invalid integer literal '{raw}'")))
}

/// Parse a timestamp / date literal into Unix epoch milliseconds (UTC).
///
/// Accepted forms (fractional seconds optional):
/// - `YYYY-MM-DD`
/// - `YYYY-MM-DD[ T]HH:MM[:SS][.fff...]`
///
/// 时间部分末尾可带可选时区后缀：`Z`/`z`，或数值偏移 `±HH`、`±HHMM`、`±HH:MM`、
/// `±HHMMSS`、`±HH:MM:SS`。没有时区后缀的字面量按 UTC 解释；带数值偏移的字面量
/// 按偏移换算成 UTC 毫秒（UTC = 墙钟 - 偏移），不会静默丢掉偏移。
/// 非法或超出范围的偏移返回明确错误。命名时区与非 ASCII 的正负号不受支持，
/// 无论是否带小数秒，都返回明确错误。
fn parse_timestamp_literal_to_ms(raw: &str) -> Result<i64> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(Error::invalid_argument("empty timestamp literal"));
    }
    // 纯整数（可带前导负号）按 Unix 纪元毫秒处理。
    let digits = s.strip_prefix('-').unwrap_or(s);
    if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
        return parse_i64(s);
    }

    let (date, time) = if let Some(idx) = s.find('T') {
        (&s[..idx], Some(&s[idx + 1..]))
    } else if let Some(idx) = s.find(' ') {
        (&s[..idx], Some(&s[idx + 1..]))
    } else {
        (s, None)
    };

    let date_parts: Vec<&str> = date.split('-').collect();
    if date_parts.len() != 3 {
        return Err(Error::invalid_argument(format!(
            "invalid timestamp literal '{raw}'"
        )));
    }
    let year: i32 = date_parts[0].parse().map_err(|_| {
        Error::invalid_argument(format!("invalid year in timestamp literal '{raw}'"))
    })?;
    let month: u32 = date_parts[1].parse().map_err(|_| {
        Error::invalid_argument(format!("invalid month in timestamp literal '{raw}'"))
    })?;
    let day: u32 = date_parts[2].parse().map_err(|_| {
        Error::invalid_argument(format!("invalid day in timestamp literal '{raw}'"))
    })?;

    let mut hour = 0u32;
    let mut minute = 0u32;
    let mut second = 0u32;
    let mut millis = 0u32;
    let mut offset_ms = 0i64;
    if let Some(time) = time {
        let time = time.trim();
        let (time, offset) = split_timezone_suffix(time, raw)?;
        offset_ms = offset;
        let (hms, frac) = match time.split_once('.') {
            Some((hms, frac)) => (hms, Some(frac)),
            None => (time, None),
        };
        let hms_parts: Vec<&str> = hms.split(':').collect();
        if hms_parts.len() < 2 || hms_parts.len() > 3 {
            return Err(Error::invalid_argument(format!(
                "invalid time in timestamp literal '{raw}'"
            )));
        }
        hour = hms_parts[0].parse().map_err(|_| {
            Error::invalid_argument(format!("invalid hour in timestamp literal '{raw}'"))
        })?;
        minute = hms_parts[1].parse().map_err(|_| {
            Error::invalid_argument(format!("invalid minute in timestamp literal '{raw}'"))
        })?;
        if hms_parts.len() == 3 {
            second = hms_parts[2].parse().map_err(|_| {
                Error::invalid_argument(format!("invalid second in timestamp literal '{raw}'"))
            })?;
        }
        if let Some(frac) = frac {
            // 小数秒必须是非空的纯 ASCII 数字；数字之后的任何内容（命名时区、
            // 非 ASCII 正负号、其他尾随字符）都返回明确错误，不能截掉。
            if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::invalid_argument(format!(
                    "invalid fractional seconds in timestamp literal '{raw}'"
                )));
            }
            // 超过 3 位的纯数字小数秒按毫秒截断。
            let digits: String = frac.chars().take(3).collect();
            let padded = format!("{:0<3}", digits);
            millis = padded.parse().map_err(|_| {
                Error::invalid_argument(format!(
                    "invalid fractional seconds in timestamp literal '{raw}'"
                ))
            })?;
        }
    }

    let days = days_from_civil(year, month, day).ok_or_else(|| {
        Error::invalid_argument(format!(
            "invalid calendar date in timestamp literal '{raw}'"
        ))
    })?;
    let secs = i64::from(days) * 86_400
        + i64::from(hour) * 3_600
        + i64::from(minute) * 60
        + i64::from(second);
    // 墙钟按字面量自身时区解释，换算为 UTC：UTC = 墙钟 - 偏移。
    secs.checked_mul(1_000)
        .and_then(|ms| ms.checked_add(i64::from(millis)))
        .and_then(|ms| ms.checked_sub(offset_ms))
        .ok_or_else(|| {
            Error::invalid_argument(format!("timestamp literal '{raw}' is out of range"))
        })
}

fn invalid_offset(raw: &str, suffix: &str) -> Error {
    Error::invalid_argument(format!(
        "invalid timezone offset '{suffix}' in timestamp literal '{raw}'"
    ))
}

fn two_digits(part: &str) -> Option<i64> {
    if part.len() == 2 && part.bytes().all(|b| b.is_ascii_digit()) {
        part.parse().ok()
    } else {
        None
    }
}

/// 拆出时间部分末尾的时区后缀。
///
/// 返回（不含后缀的时间部分，相对 UTC 的偏移毫秒，东为正）。
/// 没有后缀时偏移为 0；后缀存在但格式非法时返回错误，绝不截掉后缀。
fn split_timezone_suffix<'a>(time: &'a str, raw: &str) -> Result<(&'a str, i64)> {
    if let Some(body) = time.strip_suffix('Z').or_else(|| time.strip_suffix('z')) {
        if body.contains(['+', '-']) {
            return Err(invalid_offset(raw, time));
        }
        return Ok((body.trim_end(), 0));
    }
    let Some(idx) = time.rfind(['+', '-']) else {
        return Ok((time, 0));
    };
    let sign: i64 = if time.as_bytes()[idx] == b'-' { -1 } else { 1 };
    let body = time[..idx].trim_end();
    let suffix = &time[idx..];
    let offset = &time[idx + 1..];
    let (hours, minutes, seconds) = if offset.contains(':') {
        let parts: Vec<&str> = offset.split(':').collect();
        match parts.as_slice() {
            [h, m] => (two_digits(h), two_digits(m), Some(0)),
            [h, m, sec] => (two_digits(h), two_digits(m), two_digits(sec)),
            _ => (None, None, None),
        }
    } else {
        match offset.len() {
            2 => (two_digits(offset), Some(0), Some(0)),
            4 => (
                offset.get(..2).and_then(two_digits),
                offset.get(2..).and_then(two_digits),
                Some(0),
            ),
            6 => (
                offset.get(..2).and_then(two_digits),
                offset.get(2..4).and_then(two_digits),
                offset.get(4..).and_then(two_digits),
            ),
            _ => (None, None, None),
        }
    };
    let (Some(hours), Some(minutes), Some(seconds)) = (hours, minutes, seconds) else {
        return Err(invalid_offset(raw, suffix));
    };
    // 偏移不超过 ±23:59:59；分钟与秒必须小于 60。
    if body.is_empty() || hours > 23 || minutes > 59 || seconds > 59 {
        return Err(invalid_offset(raw, suffix));
    }
    Ok((
        body,
        sign * (hours * 3_600 + minutes * 60 + seconds) * 1_000,
    ))
}

/// Civil date to days since Unix epoch (1970-01-01), Howard Hinnant algorithm.
fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i32> {
    if !(1..=12).contains(&month) || day == 0 || day > 31 {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    if doy > 365 {
        return None;
    }
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146097 + doe as i32 - 719468)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::ast::Ident;

    #[test]
    fn parses_date_and_timestamp_literals() {
        assert_eq!(parse_timestamp_literal_to_ms("1970-01-01").unwrap(), 0);
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01").unwrap(),
            1_000
        );
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01T00:00:01.5Z").unwrap(),
            1_500
        );
        assert_eq!(parse_timestamp_literal_to_ms("2000").unwrap(), 2000);
    }

    #[test]
    fn version_as_of_number() {
        let expr = Expr::Value(Value::Number("42".into(), false).into());
        let sel = table_version_to_selector(&TableVersion::VersionAsOf(expr)).unwrap();
        assert_eq!(sel, SnapshotSelector::ById(42));
    }

    #[test]
    fn system_time_string() {
        let expr = Expr::Value(Value::SingleQuotedString("1970-01-01 00:00:02".into()).into());
        let sel = table_version_to_selector(&TableVersion::ForSystemTimeAsOf(expr)).unwrap();
        assert_eq!(sel, SnapshotSelector::AsOfTimestampMs(2_000));
    }

    #[test]
    fn function_and_changes_unsupported() {
        let func = TableVersion::Function(Expr::Identifier(Ident::new("AT")));
        assert_eq!(
            table_version_to_selector(&func).unwrap_err().kind(),
            &ferrolap_common::ErrorKind::Unsupported
        );
        let changes = TableVersion::Changes {
            changes: Expr::Identifier(Ident::new("CHANGES")),
            at: Expr::Identifier(Ident::new("AT")),
            end: None,
        };
        assert_eq!(
            table_version_to_selector(&changes).unwrap_err().kind(),
            &ferrolap_common::ErrorKind::Unsupported
        );
    }

    #[test]
    fn non_literal_timestamp_errors() {
        let expr = Expr::CompoundIdentifier(vec![Ident::new("t"), Ident::new("ts")]);
        let err = table_version_to_selector(&TableVersion::TimestampAsOf(expr)).unwrap_err();
        assert!(err.to_string().contains("constant-folded") || err.to_string().contains("literal"));
    }

    #[test]
    fn timezone_offsets_are_converted_to_utc() {
        // 无偏移、Z、+00:00 都按 UTC。
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500").unwrap(),
            1_500
        );
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500Z").unwrap(),
            1_500
        );
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500+00:00").unwrap(),
            1_500
        );
        // 评审复现：+08:00 的墙钟 00:00:01.500 对应 UTC 前一天 16:00:01.500。
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500+08:00").unwrap(),
            1_500 - 8 * 3_600_000
        );
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 08:00:01.500+08:00").unwrap(),
            1_500
        );
        // 评审复现：-08:00 的墙钟 00:00:01.500 对应 UTC 08:00:01.500。
        assert_eq!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500-08:00").unwrap(),
            1_500 + 8 * 3_600_000
        );
        // 其他偏移写法：+0800、+08、-08、+05:30、带空格、T 分隔、带偏移秒。
        for (literal, expected) in [
            ("1970-01-01 08:00:01.500+0800", 1_500),
            ("1970-01-01 08:00:01.500+08", 1_500),
            ("1970-01-01T08:00:01.5+08:00", 1_500),
            ("1970-01-01 08:00:01.500 +08:00", 1_500),
            ("1970-01-01 00:00:01.500-0800", 1_500 + 8 * 3_600_000),
            ("1970-01-01 00:00:01.500-08", 1_500 + 8 * 3_600_000),
            ("1970-01-01 05:30:01.500+05:30", 1_500),
            ("1970-01-01 08:00:01.500+080000", 1_500),
            ("1970-01-01 08:00:01.500+08:00:00", 1_500),
        ] {
            assert_eq!(
                parse_timestamp_literal_to_ms(literal).unwrap(),
                expected,
                "{literal}"
            );
        }
        // 带偏移的结果不得与同墙钟的无偏移字面量相同。
        assert_ne!(
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500+08:00").unwrap(),
            parse_timestamp_literal_to_ms("1970-01-01 00:00:01.500").unwrap()
        );
    }

    #[test]
    fn invalid_timezone_offsets_error() {
        for literal in [
            "1970-01-01 00:00:01.500+8",
            "1970-01-01 00:00:01.500+080",
            "1970-01-01 00:00:01.500+08:0",
            "1970-01-01 00:00:01.500+24:00",
            "1970-01-01 00:00:01.500+08:60",
            "1970-01-01 00:00:01.500+",
            "1970-01-01 00:00:01.500+08:00Z",
            "1970-01-01 00:00:01.500+08:aa",
            "1970-01-01 00:00:01.500 UTC",
        ] {
            let err = parse_timestamp_literal_to_ms(literal).unwrap_err();
            assert_eq!(
                err.kind(),
                &ferrolap_common::ErrorKind::InvalidArgument,
                "{literal}: {err}"
            );
        }
    }

    #[test]
    fn fractional_seconds_trailing_content_errors() {
        // 小数秒有 3 位及以上数字时，后面的命名时区、Unicode 减号、全角加号
        // 以及其他非数字内容都必须报错，不能被截掉。
        for literal in [
            "1970-01-01 08:00:01.500 Asia/Shanghai",
            "1970-01-01T08:00:01.500 Asia/Shanghai",
            "1970-01-01 08:00:01.500123 Asia/Shanghai",
            "1970-01-01 00:00:01.500\u{2212}08:00",
            "1970-01-01 00:00:01.500\u{ff0b}08:00",
            "1970-01-01 00:00:01.500 \u{2212}08:00",
            "1970-01-01 08:00:01.500abc",
            "1970-01-01 08:00:01.500 [Asia/Shanghai]",
            "1970-01-01 08:00:01.500.",
            "1970-01-01 08:00:01.500123abc",
            "1970-01-01 08:00:01.500Zx",
            "1970-01-01 08:00:01.",
            // 对照：没有小数秒、小数不足 3 位时，命名时区同样报错。
            "1970-01-01 08:00:01 Asia/Shanghai",
            "1970-01-01 08:00:01.5 Asia/Shanghai",
            "1970-01-01 00:00:01\u{2212}08:00",
            "1970-01-01 00:00:01.5\u{ff0b}08:00",
        ] {
            let err = parse_timestamp_literal_to_ms(literal).unwrap_err();
            assert_eq!(
                err.kind(),
                &ferrolap_common::ErrorKind::InvalidArgument,
                "{literal}: {err}"
            );
        }

        // 超过 3 位的纯数字小数秒仍按毫秒截断，成功解析。
        for (literal, expected) in [
            ("1970-01-01 00:00:01.500999", 1_500),
            ("1970-01-01 00:00:01.5009999Z", 1_500),
            ("1970-01-01 08:00:01.500999+08:00", 1_500),
            ("1970-01-01 00:00:01.5", 1_500),
        ] {
            assert_eq!(
                parse_timestamp_literal_to_ms(literal).unwrap(),
                expected,
                "{literal}"
            );
        }
    }
}
