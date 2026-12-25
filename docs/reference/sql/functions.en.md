---
title: MySQL-Compatible Functions
lang: en
source: functions.md
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# MySQL-Compatible Functions

> The capabilities described in this document have the status "Merged to main, not yet released". The body below is the English translation of the controlled Chinese list in `functions.md` (an M2 first-batch inventory). Historical wording such as "at the time of M2" is preserved as historical, not rewritten as a claim about today's behavior.

This page maintains the first-batch function list from test plan §2.10.4 (MVP §7.1 and the query-engine design both point here; it replaces the earlier `docs/compat/functions.md`). MySQL functions outside this list have no compatibility commitment. When a query uses an unknown function, the error includes the function name.

Related references: [DDL Reference](./ddl.en.md), [DML Reference](./dml.en.md), [Data Types Reference](./types.en.md), [Tables and Table Models](../../user-guide/tables.en.md), [Compatibility and Known Limitations](../compatibility.en.md), [Quick Start](../../user-guide/quick-start.en.md), [HTTP API Reference](../api/http.en.md). Connection differences: [Connecting to Ferrolap](../../user-guide/connect.en.md).

| Signature | Return value and known differences |
| --- | --- |
| `ifnull(value, fallback)` | Returns the first non-NULL value. Date and similar types may take part in type coercion; when a string branch is present, the result is unified to string. Other common types are coerced by DataFusion. |
| `if(condition, yes, no)` | Returns `yes` when the condition is true; returns `no` when the condition is zero or NULL. Supports boolean and numeric conditions, and the numeric prefix of a string. Branches short-circuit. Return-type rules match `ifnull`. |
| `date_format(date, format)` | String. Interprets the format argument with the MySQL format codes below. |
| `str_to_date(text, format)` | With a constant format that contains only date fields, returns DATE; only time fields, returns TIME; both, returns DATETIME. A dynamic format from a column always returns DATETIME; a pure time value is anchored at 1970-01-01. Matching follows DataFusion parsing rules and supports English month and weekday names. A format mismatch returns NULL. Trailing characters after a successful format match are ignored. MySQL would raise warnings on mismatch or truncation; a format mismatch or truncation here is not recorded in `SHOW WARNINGS`. `SHOW WARNINGS`: Merged to main, not yet released (#161); it records warnings from `SET` of an unknown system variable, and warnings produced during query execution, such as `information_schema` skipping an unreachable external catalog; see [Known differences](../../user-guide/connect.en.md#known-differences) in Connecting to Ferrolap. Over the MySQL text protocol, when a constant format contains only time fields and the value is a result column, for example `SELECT str_to_date('23:59:59','%T')`, the query returns 1235 / 42000 with the message `result column type Time64(µs) has no MySQL text encoding in phase 0`. `CAST(str_to_date('23:59:59','%T') AS CHAR)` returns `23:59:59`. Direct queries with a date-only format or a date-and-time format succeed. |
| `unix_timestamp([date])` | Signed 64-bit integer, in seconds. With no argument, uses the statement start time; accepts dates, timestamps, and date strings that DataFusion can convert. The return type for fractional seconds is pending Q-T13. |
| `from_unixtime(seconds [, format])` | With a second count, returns DATETIME; a negative value returns NULL. With a format argument, returns a string. The second argument is interpreted as a MySQL format string. |
| `curdate()` | DATE; reuses DataFusion's `current_date()`. |
| `now()` | A timestamp that is consistent within a statement; reuses the DataFusion built-in. The M2 call form is zero-argument; precision arguments are pending Q-T13. Over the MySQL text protocol, `SELECT now()` and `SELECT now() + INTERVAL 1 DAY` fail when used as a result column, returning 1235 / 42000 with the message `result column type Timestamp(ns) has no MySQL text encoding in phase 0`. `now() = now()`, `unix_timestamp(now())`, `date_format(now(), '%Y-%m-%d')`, and `CAST(now() AS CHAR)` succeed. |
| `datediff(left, right)` | Signed 64-bit day count. Takes the date part of both sides and computes left minus right. |
| `date_add(date, INTERVAL n unit)` | Adds an interval to a date. DATE plus a date unit returns DATE; plus a time unit returns DATETIME. A date string is converted by DataFusion and returns DATETIME; MySQL may return a string for string input. |
| `date_sub(date, INTERVAL n unit)` | Subtracts an interval from a date; return-type rules match `date_add`. |
| `concat_ws(separator, value, ...)` | Reuses DataFusion. Skips NULL values and keeps empty strings; a NULL separator returns NULL. |
| `substring_index(text, delimiter, count)` | String. A positive count takes the left side; a negative count takes the right side; zero or an empty delimiter returns an empty string. The delimiter is case-sensitive. Overlapping delimiters use non-overlapping matches counted from the left. |
| `locate(substr, str)` | 32-bit integer. Returns the position of the first occurrence of `substr` in `str`, 1-based and counted in characters (not bytes); returns 0 when not found. Returns 1 when `substr` is an empty string. Returns NULL when either argument is NULL. Only the two-argument form is supported. |
| `upper(text)` | String. Converts the argument to a string first, then to uppercase. NULL returns NULL. |
| `lcase(text)` | String. Converts the argument to a string first, then to lowercase. NULL returns NULL. |
| `extract(field FROM value)` | Reuses DataFusion's `date_part`. Fields such as `YEAR` / `MONTH` / `DAY` / `SECOND` return a 32-bit integer; `EPOCH` returns a 64-bit float. A NULL column value returns NULL; untyped `EXTRACT(YEAR FROM NULL)` errors under DataFusion 55.3.0. Provided in M2 so TPC-H derived queries can run; not part of the first-batch set of 15 compatibility commitments. |
| `substring(text FROM start FOR length)` | Reuses DataFusion's `substr`. `FROM` / `FOR` count by character (not byte), 1-based. Zero or negative start and negative length follow DataFusion 55.3.0 behavior (for example `FROM 0 FOR 3` takes the first 2 characters, `FROM -2` returns the whole string, and a negative length errors). Whether that matches MySQL is undecided. Provided in M2 so TPC-H derived queries can run; not part of the first-batch set of 15 compatibility commitments. |
| `length(text)` | 32-bit integer. Counts UTF-8 bytes; a multi-byte character counts as the number of bytes it occupies, for example `length('é')` is 2 and `length('日本語')` is 9. A binary argument returns its byte count. Arguments of other types are converted to a string before counting. NULL returns NULL; an empty string returns 0. For strings the result equals `octet_length`. Added in M8 under the [counting-unit decision](../../design/decisions/2026-12-15-m8-length-counting-unit.md) (Chinese only). |
| `char_length(text)`, `character_length(text)` | 32-bit integer. Reuses DataFusion's `character_length` and counts Unicode scalar values (characters), for example `char_length('é')` is 1 and `char_length('日本語')` is 3. NULL returns NULL; an empty string returns 0. |
| `octet_length(text)` | 32-bit integer. Reuses DataFusion's `octet_length` and counts UTF-8 bytes. NULL returns NULL; an empty string returns 0. |
| `database()` | Current database name; returns NULL when no database is selected. |
| `version()` | String `8.0.0-Ferrolap-<crate version>`. |
| `connection_id()` | Unsigned 64-bit ID of the current MySQL protocol connection. Repeated queries on the same connection return the same ID; different connections return different IDs. |
| `last_insert_id()` | Unsigned 64-bit integer 0. M2 has no auto-increment columns; only the zero-argument form is supported. |

Simple interval units include `MICROSECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`, `MONTH`, `QUARTER`, `YEAR`. Composite units include `SECOND_MICROSECOND`, `MINUTE_MICROSECOND`, `MINUTE_SECOND`, `HOUR_MICROSECOND`, `HOUR_SECOND`, `HOUR_MINUTE`, `DAY_MICROSECOND`, `DAY_SECOND`, `DAY_MINUTE`, `DAY_HOUR`, `YEAR_MONTH`. Composite quantities use strings, for example `INTERVAL '-1 02:03:04.5' DAY_MICROSECOND` and `INTERVAL '1-2' YEAR_MONTH`. Omitted leading fields are filled with zero; a leading minus applies to the whole interval. When the target month is shorter, the last day of that month is used.

`DATE_FORMAT` and formatted `FROM_UNIXTIME` support `%a %b %c %D %d %e %f %H %h %I %i %j %k %l %M %m %p %r %S %s %T %U %u %V %v %W %w %X %x %Y %y %%`. An unknown format code emits its literal character, for example `%Q` emits `Q`. Among week formats, `%U` and `%u` allow week 00; `%V` with `%X` uses Sunday-based week-year; `%v` with `%x` uses ISO week-year. Formatted `%f` is six-digit microseconds. When parsing, `.%f` with a leading dot may read a variable number of digits; a bare `%f` reads six digits.

## Functions that share names with DataFusion

In a MySQL session, the first-batch list uses MySQL semantics. The following names override DataFusion's same-named entry points. `now()` and `concat_ws(...)`, which already behave the same, reuse DataFusion directly.

| Overridden name | Original DataFusion signature | Alternative entry |
| --- | --- | --- |
| `date_format` | `date_format(value, format)`, an alias of `to_char`, Chrono format syntax | `to_char(value, format)` |
| `from_unixtime` | `from_unixtime(seconds: Int64 [, timezone: Utf8])`, returns a second-resolution timestamp | `to_timestamp_seconds(seconds)`. To attach a time zone to the result, use `arrow_cast(to_timestamp_seconds(seconds), 'Timestamp(Second, Some("UTC"))')`. |
| `ifnull` | `ifnull(value, fallback)`, an alias of `nvl` | `nvl(value, fallback)` |
| `length` | `length(text)`, an alias of `character_length` that counts characters | To count characters, use `character_length(text)` or `char_length(text)`. After the override, `length` counts UTF-8 bytes, the same as `octet_length`. |
| `substring_index` | `substring_index(text, delimiter, count: Int64)`, an alias of `substr_index` | `substr_index(text, delimiter, count)` |
| `version` | `version()`, returns the DataFusion version and platform | `datafusion_version()` |

For `from_unixtime(x, 'UTC')`, the second argument is a format string. For a valid `x`, the format string `UTC` emits the literal string `UTC`.

## Pending on Q-T13

- Session time zone depends on Q-T13; no expectation is written. M2 `now`, `unix_timestamp`, and `from_unixtime` follow UTC / DataFusion defaults.
- DATETIME precision and range boundaries depend on Q-T13; no expectation is written. This includes precision rules for `now(fsp)`, and the fractional-second return type and range boundaries of timestamp conversion.
- Illegal calendar dates depend on Q-T13; no expectation is written. This includes 30 February under MySQL non-strict and strict modes; M2 follows DataFusion / Arrow behavior.
