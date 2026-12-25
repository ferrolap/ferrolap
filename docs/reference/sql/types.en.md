---
title: Data Types Reference
lang: en
source: types.md
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Data Types Reference

> The capabilities described in this document have the status "Merged to main, not yet released". It describes only behavior that exists in the code on main.

This document lists the column types that are supported and unsupported on main, their ranges and aliases, sort-key restrictions, conversion behavior on write, and the error codes returned over the MySQL protocol when they fail. Error codes are written as "error code / SQLSTATE".

For `CREATE TABLE` syntax, see the [DDL Reference](./ddl.en.md). For writes and type conversion, see the [DML Reference](./dml.en.md). For sort keys and the Duplicate model, see [Tables and Table Models](../../user-guide/tables.en.md).

## 1. Error codes

| Error code / SQLSTATE | Meaning | Common cases |
| --- | --- | --- |
| 1064 / 42000 | Syntax error | The type syntax cannot be parsed, for example `MAP<...>`, `STRUCT<...>`, `INT ARRAY` |
| 1210 / HY000 | Invalid argument | An unsupported or invalid column type, a sort-key type that is not allowed, an illegal `DECIMAL` precision/scale, a `VARCHAR` without a length |
| 1105 / HY000 | Internal error | A value cannot be converted to the target type on write or `CAST` (the message often contains `Cast error`) |
| 1235 / 42000 | Unsupported | A `DATE` year outside `1000`–`9999` when encoding a result set; unimplemented casts such as `CAST(... AS DATETIME)` |

## 2. Supported types

| Type | Aliases | Notes | MySQL protocol metadata (text result set) |
| --- | --- | --- | --- |
| `BOOLEAN` | `BOOL` | Text results are `1` / `0` | `TINY` (len=1) |
| `TINYINT` | — | Signed 8-bit integer | `TINY` |
| `SMALLINT` | — | Signed 16-bit integer | `SHORT` |
| `INT` | `INTEGER` | Signed 32-bit integer | `LONG` |
| `BIGINT` | — | Signed 64-bit integer | `LONGLONG` |
| `FLOAT` | `REAL` | Single-precision floating point | `FLOAT` |
| `DOUBLE` | `DOUBLE PRECISION` | Double-precision floating point | `DOUBLE` |
| `DECIMAL(p, s)` | `NUMERIC` | `p` is 1 to 38; see section 5 | `NEWDECIMAL` |
| `DATE` | — | Encoded years `1000`–`9999`; see section 8 | `DATE` |
| `DATETIME` | — | Microsecond precision; `DATETIME(0)`…`DATETIME(6)` can all be used in `CREATE TABLE`, and metadata always shows `DATETIME` | `DATETIME` |
| `CHAR(n)` | `CHARACTER` | `n` ≥ 1; omitting `n` yields `CHAR(1)` | `VAR_STRING` (charset 45) |
| `VARCHAR(n)` | `CHARACTER VARYING`, `CHAR VARYING` | `n` is required and must be ≥ 1 | `VAR_STRING` (charset 45) |
| `STRING` | `TEXT` | Variable-length text with no length parameter | `VAR_STRING` (charset 45) |
| `VARBINARY` | — | `VARBINARY` or `VARBINARY(n)` may be written; the length argument is ignored, and `DESC` always shows `VARBINARY` | `BLOB` (charset 63) |
| `JSON` | — | Stored as a string; JSON syntax is not validated | `JSON` |

`DESC` / `SHOW CREATE TABLE` restore the canonical type names in the table above (for example `BOOL` is shown as `BOOLEAN`, `TEXT` as `STRING`, and `NUMERIC(12,4)` as `DECIMAL(12,4)`).

Display widths such as `TINYINT(1)` and `INT(11)` may appear in `CREATE TABLE`, but they do not change the stored type: `DESC` still shows `TINYINT` or `INT`.

## 3. Integers

| Type | Range (measured writable values) |
| --- | --- |
| `TINYINT` | `-128` … `127` |
| `SMALLINT` | `-32768` … `32767` |
| `INT` | `-2147483648` … `2147483647` |
| `BIGINT` | `-9223372036854775808` … `9223372036854775807` |

Values outside the range fail `INSERT` with 1105 / HY000. The message contains `Cast error`, for example when writing `128` to `TINYINT`:

```text
ERROR 1105 (HY000): ... Cast error: Can't cast value 128 to type Int8
```

Unsigned integer columns are not supported; see section 10.

## 4. Floating point

`FLOAT` / `DOUBLE` (and the aliases `REAL` / `DOUBLE PRECISION`) can be created and read or written.

- Text results use the shortest decimal representation.
- The strings `'NaN'` and `'Infinity'` can be written; they are read back as `NaN` and `inf`.
- They cannot be used as sort keys; see section 11.

## 5. DECIMAL

```text
DECIMAL
DECIMAL(p)
DECIMAL(p, s)
NUMERIC ...   -- same as DECIMAL
```

- With no parameters, the type is `DECIMAL(10, 0)`.
- With only `p`, the scale is 0.
- `p` must be from 1 to 38, and `s` must be from 0 to `p`. Otherwise `CREATE TABLE` returns 1210 / HY000 with a message such as `column 'x' has unsupported or invalid type DECIMAL(39,0)`.

On write, values are rounded to the column scale. Writing `1.239` to `DECIMAL(18, 2)` stores `1.24`; writing `1.005` stores `1.00`. On read, values are padded to the scale, for example `0` is read as `0.00`.

Values that exceed the precision fail `INSERT` with 1105 / HY000. For example, writing `9999999999999999.999` to `DECIMAL(18, 2)` exceeds the limit after rounding.

Only `DECIMAL(38, s)` may be used as a sort key on a Duplicate table; `p < 38` is not allowed. `DECIMAL` is not allowed in a `PRIMARY KEY` even when `p = 38`; see section 11.

## 6. BOOLEAN

`BOOLEAN` / `BOOL` can be created and read or written.

- Text-protocol results are `1` or `0` (not the strings `true` / `false`).
- Writing `true` / `false`, `1` / `0`, and other convertible values such as non-zero integers, `'true'`, or `'yes'` yields `1` or `0` on read.
- It may be used as a sort key.

```sql
CREATE TABLE flags (ok BOOLEAN, note VARCHAR(32)) DUPLICATE KEY (ok);
INSERT INTO flags VALUES (true, 'a'), (0, 'b'), ('yes', 'c');
SELECT ok FROM flags;   -- 0 / 1 / 1
```

## 7. Strings

| Type | Length rules | Overlong writes | Other |
| --- | --- | --- | --- |
| `CHAR(n)` | `n` ≥ 1; omitting `n` yields 1; `CHAR(0)` returns 1210 | Not truncated; stored and read as written | Not padded with trailing spaces |
| `VARCHAR(n)` | `n` is required and ≥ 1; `VARCHAR` or `VARCHAR(0)` returns 1210 | Not truncated; stored and read as written | — |
| `STRING` / `TEXT` | No length parameter | — | `SHOW CREATE TABLE` shows `STRING`; when `TEXT` is rejected as a sort key, the error still names the type `TEXT` |

`CHAR` / `VARCHAR` / `STRING` are all reported over the protocol as `VAR_STRING` (charset 45). `STRING` can store UTF-8 text, including Chinese.

`STRING` (including `TEXT`) cannot be a sort key; `CHAR` / `VARCHAR` can.

## 8. DATE and DATETIME

### DATE

- The legal years for result encoding are `1000-01-01` through `9999-12-31` inclusive.
- Illegal calendar dates such as `2023-02-29` or `2024-13-01` fail on `INSERT` with 1105 / HY000.
- Dates with a year below 1000, such as `'0999-12-31'`, **can be written**, but result-set encoding fails with 1235 / 42000 and the message `DATE year 999 is outside the MySQL DATE range 1000-01-01 through 9999-12-31`. If any row in the result set is out of range, the whole query fails.
- It may be used as a sort key.

```sql
CREATE TABLE days (id BIGINT, d DATE) DUPLICATE KEY (id);
INSERT INTO days VALUES (1, '1000-01-01'), (2, '9999-12-31');
SELECT d FROM days ORDER BY id;   -- succeeds
INSERT INTO days VALUES (3, '0999-01-01');
SELECT d FROM days WHERE id = 3;  -- 1235
```

### DATETIME

- `CREATE TABLE` accepts `DATETIME` and `DATETIME(0)` … `DATETIME(6)`; `DATETIME(7)` returns 1210 / HY000. Metadata always shows `DATETIME`.
- Values are stored with microsecond precision. In the text protocol, the fractional part is omitted when the microseconds are zero, and six digits are appended when they are non-zero, for example `2024-01-02 03:04:05.123456`.
- `CAST(... AS DATETIME)` returns 1235 / 42000 with the message `This feature is not implemented: Unsupported SQL type DATETIME`. Writing to a `DATETIME` column normally uses a string literal.
- It may be used as a sort key.

## 9. JSON and VARBINARY

### JSON

Stored as a UTF-8 string. JSON syntax is **not** validated. Any string can be written and is read back as stored. It cannot be a sort key.

### VARBINARY

Variable-length binary data. Both `VARBINARY` and `VARBINARY(n)` (including `n = 0`) can be used in `CREATE TABLE`, and `DESC` always shows `VARBINARY`. Values may be written as hex literals such as `X'68656c6c6f'` or as strings. It cannot be a sort key.

## 10. Unsupported types

The following types fail in `CREATE TABLE`. Most return 1210 / HY000 with a message such as `column 'a' has unsupported or invalid type ...`. Some forms fail during parsing and return 1064 / 42000.

| Type or form | Measured error code | Message highlights |
| --- | --- | --- |
| `LARGEINT` | 1210 / HY000 | `unsupported or invalid type LARGEINT` |
| `TINYINT UNSIGNED`, `SMALLINT UNSIGNED`, `INT UNSIGNED`, `INTEGER UNSIGNED`, `BIGINT UNSIGNED` | 1210 / HY000 | `unsupported or invalid type ... UNSIGNED` |
| `DECIMAL256` | 1210 / HY000 | `unsupported or invalid type DECIMAL256` |
| `ARRAY<INT>` | 1210 / HY000 | `unsupported or invalid type ARRAY<INT>` |
| `INT ARRAY`, `ARRAY`, `MAP<...>`, `STRUCT<...>` | 1064 / 42000 | Parse error |
| `MEDIUMINT`, `TIMESTAMP`, `TIME`, `YEAR`, `BIT`, `BINARY(n)`, `BLOB`, `UUID`, `HLL`, `BITMAP` | 1210 / HY000 | `unsupported or invalid type ...` |

Alternative for large integers: **suggested** `BIGINT` or `DECIMAL(38, s)`, **pending confirmation**.

```sql
CREATE TABLE t (a LARGEINT);                 -- 1210
CREATE TABLE t (a INT UNSIGNED);            -- 1210
CREATE TABLE t (a ARRAY<INT>);              -- 1210
CREATE TABLE t (a MAP<INT, INT>);           -- 1064
```

## 11. Sort keys and types

The sort key of a Duplicate table is set by `DUPLICATE KEY`, or by the default rule that takes the first `min(3, column count)` columns. The default rule does **not** skip illegal types. See [Tables and Table Models](../../user-guide/tables.en.md) and the [DDL Reference](./ddl.en.md).

| Type | Allowed in `DUPLICATE KEY` |
| --- | --- |
| `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `DATE`, `DATETIME`, `CHAR`, `VARCHAR` | Yes |
| `DECIMAL(p, s)` | Only when `p = 38` |
| `FLOAT`, `DOUBLE`, `JSON`, `STRING` (including `TEXT`), `VARBINARY` | No |

When a type is not allowed, the statement returns 1210 / HY000 with a message such as `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`.

`DECIMAL` is not allowed in a `PRIMARY KEY` even when `p = 38`; primary key columns must also be `NOT NULL`. Primary Key / Unique Key row-store tables can be written and queried; the status is "Merged to main, not yet released" (#198, #200); see section 3.3 of the [DDL Reference](./ddl.en.md).

```sql
-- The default sort key includes amount; DECIMAL(18,2) is not allowed → 1210
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2));

-- An explicit sort key allows the table to be created
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);

-- When the illegal type is the 4th column or later, the default rule only looks at the first 3 columns
CREATE TABLE t (a INT, b INT, c INT, d FLOAT);
```

## 12. NULL, conversion, and CAST

- Columns are nullable by default. A `NOT NULL` column must have a value on `INSERT`, or the statement returns 1210 / HY000.
- When an `INSERT` value does not match the column type, conversion is attempted; failure returns 1105 / HY000 (see the [DML Reference](./dml.en.md)).
- Common `CAST` examples from local measurement:

| Expression | Result |
| --- | --- |
| `CAST(1 AS BOOLEAN)` | `1` |
| `CAST(0 AS BOOLEAN)` | `0` |
| `CAST(1.9 AS INT)` | `1` |
| `CAST(1.239 AS DECIMAL(18,2))` | `1.24` |
| `CAST('2024-01-02' AS DATE)` | `2024-01-02` |
| `CAST(1 AS VARCHAR)` / `CAST(1 AS STRING)` | `1` |
| `CAST('1.5' AS DOUBLE)` | `1.5` |
| `CAST('abc' AS INT)` | 1105 / HY000 |
| `CAST('...' AS DATETIME)` | 1235 / 42000 |

## Related references

- [DDL Reference](./ddl.en.md)
- [DML Reference](./dml.en.md)
- [Tables and Table Models](../../user-guide/tables.en.md)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [Compatibility Differences](../compatibility-differences.en.md)
- [术语表](../../glossary.md) (Chinese only)
