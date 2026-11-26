use std::fmt::Write;
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::arrow::array::temporal_conversions::{
    date32_to_datetime, timestamp_us_to_datetime,
};
use datafusion::arrow::compute::kernels::numeric;
use datafusion::arrow::datatypes::DataType::{
    self, Date32, Date64, Decimal128, Int64, Null, Time64, Timestamp, Utf8,
};
use datafusion::arrow::datatypes::{Field, IntervalMonthDayNano, TimeUnit};
use datafusion::common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion::functions::datetime;
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
    lit,
};
use datafusion::prelude::SessionContext;
use ferrolap_common::Error;
use sqlparser::ast::{
    DateTimeField, Expr as SqlExpr, FunctionArg, FunctionArgExpr, FunctionArguments, Query, Value,
    VisitMut, VisitorMut,
};

use super::map_rows;

const DATETIME: DataType = Timestamp(TimeUnit::Microsecond, None);
const TIME: DataType = Time64(TimeUnit::Microsecond);
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Function {
    DateFormat,
    StrToDate,
    UnixTimestamp,
    FromUnixtime,
    DateDiff,
    DateAdd,
    DateSub,
}

pub(super) fn register(session: &SessionContext) {
    for function in [
        Function::DateFormat,
        Function::StrToDate,
        Function::UnixTimestamp,
        Function::FromUnixtime,
        Function::DateDiff,
        Function::DateAdd,
        Function::DateSub,
    ] {
        let volatility = if function == Function::UnixTimestamp {
            Volatility::Stable
        } else {
            Volatility::Immutable
        };
        session.register_udf(
            Temporal {
                function,
                signature: Signature::user_defined(volatility),
            }
            .into(),
        );
    }
}

// Keep the interval unit visible to type inference, including for zero
// intervals, and let DataFusion bind the amount as an ordinary expression.
pub(super) fn rewrite_intervals(query: &mut Query) -> ferrolap_common::Result<()> {
    struct Intervals;

    impl VisitorMut for Intervals {
        type Break = Error;

        fn post_visit_expr(&mut self, expr: &mut SqlExpr) -> ControlFlow<Error> {
            let SqlExpr::Function(function) = expr else {
                return ControlFlow::Continue(());
            };
            let [name] = function.name.0.as_slice() else {
                return ControlFlow::Continue(());
            };
            let Some(name) = name.as_ident() else {
                return ControlFlow::Continue(());
            };
            if !["date_add", "date_sub"]
                .iter()
                .any(|f| name.value.eq_ignore_ascii_case(f))
            {
                return ControlFlow::Continue(());
            }
            let invalid = || {
                Error::invalid_argument(format!(
                    "{} expects a date and INTERVAL amount with a MySQL unit",
                    name.value
                ))
            };
            let FunctionArguments::List(args) = &mut function.args else {
                return ControlFlow::Break(invalid());
            };
            let [
                FunctionArg::Unnamed(FunctionArgExpr::Expr(_)),
                FunctionArg::Unnamed(FunctionArgExpr::Expr(second)),
            ] = args.args.as_mut_slice()
            else {
                return ControlFlow::Break(invalid());
            };
            let SqlExpr::Interval(interval) = second else {
                return ControlFlow::Break(invalid());
            };
            let unit = match interval.leading_field {
                Some(DateTimeField::Microsecond) => "MICROSECOND",
                Some(DateTimeField::Quarter) => "QUARTER",
                Some(DateTimeField::Day) => "DAY",
                Some(DateTimeField::Hour) => "HOUR",
                Some(DateTimeField::Minute) => "MINUTE",
                Some(DateTimeField::Second) => "SECOND",
                Some(DateTimeField::Month) => "MONTH",
                Some(DateTimeField::Year) => "YEAR",
                Some(DateTimeField::Week(None)) => "WEEK",
                Some(DateTimeField::Custom(ref unit)) if compound_fields(&unit.value).is_some() => {
                    unit.value.as_str()
                }
                _ => return ControlFlow::Break(invalid()),
            }
            .to_owned();
            if interval.last_field.is_some()
                || interval.leading_precision.is_some()
                || interval.fractional_seconds_precision.is_some()
            {
                return ControlFlow::Break(invalid());
            }
            *second = *std::mem::replace(
                &mut interval.value,
                Box::new(SqlExpr::Value(Value::Null.into())),
            );
            args.args
                .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr::Value(
                    Value::SingleQuotedString(unit).into(),
                ))));
            ControlFlow::Continue(())
        }
    }

    match query.visit(&mut Intervals) {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(error) => Err(error),
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Temporal {
    function: Function,
    signature: Signature,
}

impl ScalarUDFImpl for Temporal {
    fn name(&self) -> &str {
        match self.function {
            Function::DateFormat => "date_format",
            Function::StrToDate => "str_to_date",
            Function::UnixTimestamp => "unix_timestamp",
            Function::FromUnixtime => "from_unixtime",
            Function::DateDiff => "datediff",
            Function::DateAdd => "date_add",
            Function::DateSub => "date_sub",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        use Function::*;
        let coerced = match (self.function, types) {
            (DateFormat, [date, format]) if is_date(date) && is_string(format) => {
                vec![DATETIME, Utf8]
            }
            (StrToDate, [text, format]) if is_string(text) && is_string(format) => vec![Utf8, Utf8],
            (UnixTimestamp, []) => vec![],
            (UnixTimestamp, [date]) if is_date(date) => vec![DATETIME],
            (FromUnixtime, [seconds]) if seconds.is_numeric() || is_string(seconds) => {
                vec![Decimal128(25, 6)]
            }
            (FromUnixtime, [seconds, format])
                if (seconds.is_numeric() || is_string(seconds)) && is_string(format) =>
            {
                vec![Decimal128(25, 6), Utf8]
            }
            (DateDiff, [left, right]) if is_date(left) && is_date(right) => vec![Date32, Date32],
            (DateAdd | DateSub, [date, amount, Utf8])
                if is_date(date) && (amount.is_numeric() || is_string(amount)) =>
            {
                vec![if *date == Date32 { Date32 } else { DATETIME }, Utf8, Utf8]
            }
            _ => {
                return plan_err!(
                    "{} received invalid argument types or count: {types:?}",
                    self.name()
                );
            }
        };
        Ok(coerced)
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        self.coerce_types(types)?;
        Ok(match self.function {
            Function::UnixTimestamp | Function::DateDiff => Int64,
            Function::DateFormat => Utf8,
            Function::FromUnixtime if types.len() == 2 => Utf8,
            _ => DATETIME,
        })
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let types = args
            .arg_fields
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        let mut output = self.return_type(&types)?;
        match self.function {
            Function::DateAdd | Function::DateSub if types[0] == Date32 => {
                if let Some(ScalarValue::Utf8(Some(unit))) = args.scalar_arguments[2]
                    && matches!(
                        unit.as_str(),
                        "DAY" | "MONTH" | "YEAR" | "WEEK" | "QUARTER" | "YEAR_MONTH"
                    )
                {
                    output = Date32;
                }
            }
            Function::StrToDate => {
                if let Some(ScalarValue::Utf8(Some(format))) = args.scalar_arguments[1]
                    && let Some(format) = translate_format(format)
                {
                    output = match (format.date, format.time) {
                        (true, false) => Date32,
                        (false, true) => TIME,
                        _ => DATETIME,
                    };
                }
            }
            _ => {}
        }
        Ok(Arc::new(Field::new(self.name(), output, true)))
    }

    fn simplify(&self, args: Vec<Expr>, info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        if self.function == Function::UnixTimestamp
            && args.is_empty()
            && let Some(start) = info.query_execution_start_time()
        {
            return Ok(ExprSimplifyResult::Simplified(lit(start.timestamp())));
        }
        Ok(ExprSimplifyResult::Original(args))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use ScalarValue::{
            Date32 as Date, Decimal128 as Decimal, Int64 as Integer,
            TimestampMicrosecond as Micros, Utf8 as Text,
        };
        if args.args.is_empty() {
            return internal_err!("unix_timestamp() should be simplified before execution");
        }
        map_rows(&args, |values| match (self.function, values) {
            (Function::DateFormat, [Micros(Some(date), _), Text(Some(format))]) => {
                format_date(self.name(), *date, format)
            }
            (Function::StrToDate, [Text(Some(input)), Text(Some(format))]) => {
                parse_date(input, format, &args)
            }
            (Function::UnixTimestamp, [Micros(Some(date), _)]) => {
                Ok(Integer(Some(date.div_euclid(MICROS_PER_SECOND).max(0))))
            }
            (Function::FromUnixtime, [Decimal(Some(seconds), _, _), rest @ ..]) => {
                let date = i64::try_from(*seconds).ok().filter(|date| *date >= 0);
                match (date, rest) {
                    (Some(date), [Text(Some(format))]) => format_date(self.name(), date, format),
                    (Some(date), []) => Ok(Micros(Some(date), None)),
                    _ => ScalarValue::try_from(args.return_type()),
                }
            }
            (Function::DateDiff, [Date(Some(left)), Date(Some(right))]) => {
                Ok(Integer(Some(i64::from(*left) - i64::from(*right))))
            }
            (
                Function::DateAdd | Function::DateSub,
                [date, Text(Some(amount)), Text(Some(unit))],
            ) => shift_date(
                date,
                amount,
                unit,
                args.return_type(),
                self.function == Function::DateSub,
            ),
            _ => internal_err!("unexpected arguments to {}", self.name()),
        })
    }
}

fn is_string(ty: &DataType) -> bool {
    ty.is_string() || *ty == Null
}

fn is_date(ty: &DataType) -> bool {
    is_string(ty) || matches!(ty, Date32 | Date64 | Timestamp(..))
}

// Compound amounts fill the selected fields from right to left.
fn compound_fields(unit: &str) -> Option<&'static [i128]> {
    const DAY: i128 = MICROS_PER_DAY as i128;
    const HOUR: i128 = DAY / 24;
    const MINUTE: i128 = HOUR / 60;
    const SECOND: i128 = MICROS_PER_SECOND as i128;
    Some(match unit {
        "YEAR_MONTH" => &[12, 1],
        "DAY_HOUR" => &[DAY, HOUR],
        "DAY_MINUTE" => &[DAY, HOUR, MINUTE],
        "DAY_SECOND" => &[DAY, HOUR, MINUTE, SECOND],
        "DAY_MICROSECOND" => &[DAY, HOUR, MINUTE, SECOND, 1],
        "HOUR_MINUTE" => &[HOUR, MINUTE],
        "HOUR_SECOND" => &[HOUR, MINUTE, SECOND],
        "HOUR_MICROSECOND" => &[HOUR, MINUTE, SECOND, 1],
        "MINUTE_SECOND" => &[MINUTE, SECOND],
        "MINUTE_MICROSECOND" => &[MINUTE, SECOND, 1],
        "SECOND_MICROSECOND" => &[SECOND, 1],
        _ => return None,
    })
}

fn fractional_micros(digits: &str) -> Option<i128> {
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let width = digits.len().min(6);
    let value = if width == 0 {
        0
    } else {
        digits[..width].parse::<i64>().ok()?
    };
    Some(i128::from(value) * 10_i128.pow(6 - width as u32))
}

fn interval_amount(input: &str, unit: &str) -> Option<i128> {
    let input = input.trim();
    let (sign, input) = match input.as_bytes().first()? {
        b'-' => (-1, &input[1..]),
        b'+' => (1, &input[1..]),
        _ => (1, input),
    };
    let integer = |text: &str| {
        text.bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| text.parse::<i64>().ok().map(i128::from))
            .flatten()
    };
    let amount = if let Some(fields) = compound_fields(unit) {
        let mut parts = input
            .rsplit(|ch: char| !ch.is_ascii_digit())
            .filter(|s| !s.is_empty());
        let mut value = 0;
        let mut found = false;
        for (index, &factor) in fields.iter().rev().enumerate() {
            let Some(part) = parts.next() else { break };
            found = true;
            let part = if index == 0 && unit.ends_with("_MICROSECOND") {
                fractional_micros(part)?
            } else {
                integer(part)?
            };
            value += part * factor;
        }
        if !found || parts.next().is_some() {
            return None;
        }
        value
    } else if unit == "SECOND" {
        let (whole, fraction) = input.split_once('.').unwrap_or((input, ""));
        let whole = if whole.is_empty() && !fraction.is_empty() {
            0
        } else {
            integer(whole)?
        };
        whole * i128::from(MICROS_PER_SECOND) + fractional_micros(fraction)?
    } else {
        let factor = match unit {
            "YEAR" => 12,
            "QUARTER" => 3,
            "MONTH" | "MICROSECOND" => 1,
            "WEEK" => 7 * MICROS_PER_DAY,
            "DAY" => MICROS_PER_DAY,
            "HOUR" => MICROS_PER_DAY / 24,
            "MINUTE" => MICROS_PER_DAY / 1_440,
            _ => return None,
        };
        integer(input)? * i128::from(factor)
    };
    Some(sign * amount)
}

fn shift_date(
    date: &ScalarValue,
    amount: &str,
    unit: &str,
    output: &DataType,
    subtract: bool,
) -> Result<ScalarValue> {
    let Some(amount) = interval_amount(amount, unit) else {
        return exec_err!("invalid {unit} interval amount: {amount}");
    };
    let out_of_range = || datafusion::common::exec_datafusion_err!("date interval is out of range");
    let interval = if matches!(unit, "YEAR" | "QUARTER" | "MONTH" | "YEAR_MONTH") {
        let months = i32::try_from(amount).map_err(|_| out_of_range())?;
        IntervalMonthDayNano::new(months, 0, 0)
    } else {
        let day = i128::from(MICROS_PER_DAY);
        let days = i32::try_from(amount / day).map_err(|_| out_of_range())?;
        let nanos = ((amount % day) * 1_000) as i64;
        IntervalMonthDayNano::new(0, days, nanos)
    };
    let date = date.cast_to(output)?.to_array()?;
    let interval = ScalarValue::IntervalMonthDayNano(Some(interval)).to_array()?;
    let operation = if subtract { numeric::sub } else { numeric::add };
    ScalarValue::try_from_array(&operation(&date, &interval)?, 0)
}

struct Format {
    pattern: String,
    date: bool,
    time: bool,
    week: Option<char>,
    valid_week_fields: bool,
}

fn format_parts(input: &str) -> impl Iterator<Item = (bool, char)> {
    let mut chars = input.chars();
    std::iter::from_fn(move || match chars.next()? {
        '%' => Some(chars.next().map_or((false, '%'), |ch| (true, ch))),
        ch => Some((false, ch)),
    })
}

fn chrono_specifier(specifier: char) -> Option<&'static str> {
    Some(match specifier {
        'Y' => "%Y",
        'y' => "%y",
        'm' => "%m",
        'c' => "%-m",
        'd' => "%d",
        'e' => "%-d",
        'H' => "%H",
        'k' => "%-H",
        'h' | 'I' => "%I",
        'l' => "%-I",
        'i' => "%M",
        's' | 'S' => "%S",
        'f' => "%6f",
        'p' => "%p",
        'W' => "%A",
        'a' => "%a",
        'M' => "%B",
        'b' => "%b",
        'j' => "%j",
        'r' => "%I:%M:%S %p",
        'T' => "%H:%M:%S",
        'w' => "%w",
        'U' => "%U",
        'v' => "%V",
        'x' => "%G",
        '%' => "%%",
        _ => return None,
    })
}

fn translate_format(input: &str) -> Option<Format> {
    let mut format = Format {
        pattern: String::with_capacity(input.len()),
        date: false,
        time: false,
        week: None,
        valid_week_fields: true,
    };
    let mut week_year = None;
    for (specifier, ch) in format_parts(input) {
        if specifier {
            format.date |= "YymcdeWaMbjwUuVvXxD".contains(ch);
            format.time |= "HkhIlisSfpTr".contains(ch);
            if ch == 'f' && format.pattern.ends_with('.') {
                format.pattern.pop();
                format.pattern.push_str("%.f");
                continue;
            }
            match ch {
                'U' | 'u' | 'V' | 'v' => {
                    format.valid_week_fields &= format.week.is_none_or(|mode| mode == ch);
                    format.week = Some(ch);
                }
                'X' | 'x' => {
                    format.valid_week_fields &= week_year.is_none_or(|year| year == ch);
                    week_year = Some(ch);
                }
                _ => {
                    format.pattern.push_str(chrono_specifier(ch)?);
                    continue;
                }
            }
            if let Some(pattern) = chrono_specifier(ch) {
                format.pattern.push_str(pattern);
            } else {
                format.pattern.push('%');
                format.pattern.push(ch);
            }
            continue;
        }
        if ch == '%' {
            format.pattern.push('%');
        }
        format.pattern.push(ch);
    }
    let required_week_year = match format.week {
        Some('V') => Some('X'),
        Some('v') => Some('x'),
        _ => None,
    };
    format.valid_week_fields &= week_year == required_week_year;
    Some(format)
}

fn format_date(name: &str, micros: i64, format: &str) -> Result<ScalarValue> {
    let Some(date) = timestamp_us_to_datetime(micros) else {
        return exec_err!("{name}: timestamp is out of range");
    };
    let mut output = String::new();
    for (specifier, ch) in format_parts(format) {
        if !specifier {
            output.push(ch);
            continue;
        }
        let result = match ch {
            'D' => {
                let day = date
                    .format("%-d")
                    .to_string()
                    .parse::<u8>()
                    .expect("numeric day");
                let suffix = match (day % 100, day % 10) {
                    (11..=13, _) => "th",
                    (_, 1) => "st",
                    (_, 2) => "nd",
                    (_, 3) => "rd",
                    _ => "th",
                };
                write!(output, "{day}{suffix}")
            }
            'u' => {
                // Monday-first, with the four-day rule and week zero. Week
                // numbering stays in the calendar year for this format.
                let iso_year = date.format("%G").to_string();
                let year = date.format("%Y").to_string();
                if iso_year == year {
                    write!(output, "{}", date.format("%V"))
                } else if date.format("%m").to_string() == "01" {
                    output.write_str("00")
                } else {
                    output.write_str("53")
                }
            }
            'V' | 'X' => {
                // Sunday-first week year starts on the first Sunday. The
                // first days in January can belong to the previous week year.
                let week_date = if date.format("%U").to_string() == "00" {
                    let day = date
                        .format("%-d")
                        .to_string()
                        .parse::<i64>()
                        .expect("numeric day");
                    micros
                        .checked_sub(day * MICROS_PER_DAY)
                        .and_then(timestamp_us_to_datetime)
                        .unwrap_or(date)
                } else {
                    date
                };
                let pattern = if ch == 'V' { "%U" } else { "%Y" };
                write!(output, "{}", week_date.format(pattern))
            }
            _ => {
                if let Some(pattern) = chrono_specifier(ch) {
                    write!(output, "{}", date.format(pattern))
                } else {
                    output.write_char(ch)
                }
            }
        };
        result.map_err(|_| {
            datafusion::common::exec_datafusion_err!("{name}: could not format timestamp")
        })?;
    }
    Ok(ScalarValue::Utf8(Some(output)))
}

// Locate the consumed prefix before passing it to DataFusion's strict parser.
// Consume the whole field even if its value will fail calendar validation.
fn parse_prefix<'a>(
    input: &'a str,
    pattern: &str,
    mut field_value: impl FnMut(char, usize, usize, &str) -> Option<()>,
) -> Option<&'a str> {
    const MONTHS: &[&str] = &[
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    const DAYS: &[&str] = &[
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ];
    let mut rest = input;
    let mut chars = pattern.chars();
    while !chars.as_str().is_empty() {
        let start = pattern.len() - chars.as_str().len();
        let ch = chars.next()?;
        if ch.is_whitespace() {
            rest = rest.trim_start();
        } else if ch != '%' {
            rest = rest.strip_prefix(ch)?;
        } else {
            let field = match chars.next()? {
                '-' => chars.next()?,
                '.' => {
                    rest = rest.strip_prefix('.')?;
                    chars.next()?
                }
                '6' => chars.next()?,
                field => field,
            };
            let digits = |text: &str, width: usize| {
                text.bytes()
                    .take(width)
                    .take_while(u8::is_ascii_digit)
                    .count()
            };
            let width = match field {
                'Y' | 'X' | 'G' => digits(rest, 4),
                'j' => digits(rest, 3),
                'f' => digits(rest, 6),
                'w' => digits(rest, 1),
                'B' | 'b' | 'A' | 'a' | 'p' => {
                    let names = match field {
                        'B' | 'b' => MONTHS,
                        'A' | 'a' => DAYS,
                        _ => &["AM", "PM"],
                    };
                    names.iter().find_map(|name| {
                        let name = if matches!(field, 'a' | 'b') {
                            &name[..3]
                        } else {
                            name
                        };
                        rest.get(..name.len())
                            .filter(|value| value.eq_ignore_ascii_case(name))
                            .map(str::len)
                    })?
                }
                '%' => {
                    rest = rest.strip_prefix('%')?;
                    continue;
                }
                _ => digits(rest, 2),
            };
            if width == 0 {
                return None;
            }
            let end = pattern.len() - chars.as_str().len();
            field_value(field, start, end, &rest[..width])?;
            rest = &rest[width..];
        }
    }
    Some(&input[..input.len() - rest.len()])
}

// Resolve week fields before DataFusion validates the remaining calendar and time fields.
fn resolve_week(input: &str, pattern: &str, mode: char) -> Option<(String, String)> {
    let (year_field, week_field) = match mode {
        'V' => ('X', 'V'),
        'v' => ('G', 'V'),
        _ => ('Y', mode),
    };
    let mut year = None;
    let mut week = None;
    let mut weekday = None;
    let mut literals = Vec::new();
    let input = parse_prefix(input, pattern, |field, start, end, value| {
        let (slot, number) = match field {
            'A' | 'a' => {
                let names = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
                let day = names
                    .iter()
                    .position(|name| value[..3].eq_ignore_ascii_case(name))?;
                (&mut weekday, i32::try_from(day).ok()?)
            }
            'w' => (&mut weekday, value.parse().ok()?),
            'y' if year_field == 'Y' => {
                literals.push((start..end, value.to_owned()));
                let short_year = value.parse::<i32>().ok()?;
                // Match Chrono's existing two-digit calendar-year interpretation.
                let century = if short_year < 70 { 2000 } else { 1900 };
                (&mut year, century + short_year)
            }
            specifier if specifier == year_field => {
                literals.push((start..end, value.to_owned()));
                (&mut year, value.parse().ok()?)
            }
            specifier if specifier == week_field => {
                literals.push((start..end, value.to_owned()));
                (&mut week, value.parse().ok()?)
            }
            _ => return Some(()),
        };
        if slot.is_some_and(|current| current != number) {
            return None;
        }
        *slot = Some(number);
        Some(())
    })?;
    // The existing parser can validate a redundant week number against a
    // complete calendar date without an explicit weekday in these two modes.
    if weekday.is_none() && matches!(mode, 'U' | 'v') {
        return Some((input.to_owned(), pattern.to_owned()));
    }
    let (year, week, weekday) = (year?, week?, weekday?);
    let week_year = matches!(mode, 'V' | 'v');
    if !(i32::from(week_year)..=53).contains(&week) || !(0..=6).contains(&weekday) {
        return None;
    }

    let ScalarValue::Date32(Some(jan1)) = ScalarValue::from(format!("{year:04}-01-01"))
        .cast_to(&Date32)
        .ok()?
    else {
        return None;
    };
    // 1970-01-01 (Date32 zero) was Thursday.
    let jan1_weekday = (jan1 + 4).rem_euclid(7);
    let (week_one, weekday_offset) = if matches!(mode, 'U' | 'V') {
        // Sunday-first week 1 begins on the first Sunday of the year.
        ((7 - jan1_weekday) % 7, weekday)
    } else {
        // Monday-first week 1 contains January 4.
        let jan4_weekday = (jan1_weekday + 2) % 7;
        (3 - jan4_weekday, (weekday + 6) % 7)
    };
    let date = date32_to_datetime(jan1 + week_one + (week - 1) * 7 + weekday_offset)?.date();
    // Keep the consumed week fields as literals while the resolved date
    // supplies the calendar fields for the strict parser.
    let mut pattern = pattern.to_owned();
    for (range, value) in literals.into_iter().rev() {
        pattern.replace_range(range, &value);
    }
    Some((format!("{date} {input}"), format!("%Y-%m-%d {pattern}")))
}

fn parse_date(input: &str, format: &str, args: &ScalarFunctionArgs) -> Result<ScalarValue> {
    let Some(mut format) = translate_format(format) else {
        return ScalarValue::try_from(args.return_type());
    };
    if !format.valid_week_fields {
        return ScalarValue::try_from(args.return_type());
    }
    let input = input.trim_start();
    let input = if format.time && !format.date {
        format.pattern.insert_str(0, "%Y-%m-%d ");
        format!("1970-01-01 {input}")
    } else {
        input.to_owned()
    };
    let parsed = if let Some(mode) = format.week {
        resolve_week(&input, &format.pattern, mode)
    } else {
        parse_prefix(&input, &format.pattern, |_, _, _, _| Some(()))
            .map(|prefix| (prefix.to_owned(), format.pattern))
    };
    let Some((input, pattern)) = parsed else {
        return ScalarValue::try_from(args.return_type());
    };
    let date_only = args.return_type() == &Date32;
    let parse_args = ScalarFunctionArgs {
        args: vec![
            ColumnarValue::Scalar(ScalarValue::from(input)),
            ColumnarValue::Scalar(ScalarValue::from(pattern)),
        ],
        arg_fields: args.arg_fields.clone(),
        number_rows: 1,
        return_field: Arc::new(Field::new(
            "str_to_date",
            if date_only { Date32 } else { DATETIME },
            true,
        )),
        config_options: args.config_options.clone(),
    };
    if date_only {
        return match datetime::to_date().invoke_with_args(parse_args) {
            Ok(ColumnarValue::Scalar(date)) => Ok(date),
            Ok(_) => internal_err!("str_to_date expected a parsed date"),
            Err(_) => ScalarValue::try_from(args.return_type()),
        };
    }
    let Ok(parsed) =
        datetime::to_timestamp_micros(&args.config_options).invoke_with_args(parse_args)
    else {
        return ScalarValue::try_from(args.return_type());
    };
    let ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(Some(micros), _)) = parsed else {
        return internal_err!("str_to_date expected a parsed timestamp");
    };
    if args.return_type() == &TIME {
        return Ok(ScalarValue::Time64Microsecond(Some(
            micros.rem_euclid(MICROS_PER_DAY),
        )));
    }
    ScalarValue::TimestampMicrosecond(Some(micros), None).cast_to(args.return_type())
}
