---
title: Session Variables and SET Reference
lang: en
source: variables.md
status: draft
owner: 技术文档工程师
module: query
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Session Variables and SET Reference

中文：[会话变量与 SET 参考](variables.md)

This page describes the system variables registered by Ferrolap and the behavior of `SET`, `SELECT @@...`, and `SHOW VARIABLES`. It follows `crates/ferrolap-query/src/variables.rs` and `crates/ferrolap-session/src/variables.rs`. The status of system variables and `SET` is "Merged to main, not yet released".

## 1. Overview

- System variables are kept per session. `SET` changes only the value of the current session; it does not affect other sessions and does not change the defaults.
- There is no modifiable global value: `SET GLOBAL` is not supported, and `@@global.variable_name` and `SHOW GLOBAL VARIABLES` always return the defaults.
- Variable names are case-insensitive.
- Most variables are only stored and returned; they do not change how statements execute. For example, `SET transaction_read_only = ON` does not enable read-only transactions, and `SET sql_mode = ''` does not change SQL semantics.

## 2. System variables

The table lists 26 variables. "Settable" means `SET` can change the value of the current session; "Read-only" means `SET` fails.

| Variable | Type | Default | Settable | Notes |
| --- | --- | --- | --- | --- |
| `auto_increment_increment` | Integer | `1` | Yes | Stored and returned only |
| `autocommit` | Switch | `ON` (`SELECT @@autocommit` returns 1) | Yes | Stored and returned only; each statement still commits independently, see section 9 of the [DML Reference](dml.en.md) |
| `character_set_client` | String | `utf8mb4` | Yes | Does not accept NULL; `SET NAMES utf8mb4` sets it to `utf8mb4` |
| `character_set_connection` | String | `utf8mb4` | Yes | Does not accept NULL; `SET NAMES utf8mb4` sets it to `utf8mb4` |
| `character_set_database` | String | `utf8mb4` | Yes | Stored and returned only |
| `character_set_filesystem` | String | `binary` | Yes | Stored and returned only |
| `character_set_results` | String | `utf8mb4` | Yes | The only string variable that accepts `NULL`; after `SET character_set_results = NULL` it reads as NULL; `SET NAMES utf8mb4` sets it to `utf8mb4` |
| `character_set_server` | String | `utf8mb4` | Yes | Stored and returned only |
| `character_set_system` | String | `utf8mb3` | Read-only | |
| `collation_connection` | String | `utf8mb4_general_ci` | Yes | `SET NAMES utf8mb4` sets it to `utf8mb4_general_ci` |
| `collation_database` | String | `utf8mb4_general_ci` | Yes | Stored and returned only |
| `collation_server` | String | `utf8mb4_general_ci` | Yes | Stored and returned only |
| `init_connect` | String | Empty string | Yes | Stored and returned only; not executed when a connection is opened |
| `interactive_timeout` | Integer | `28800` | Yes | Stored and returned only |
| `license` | String | `Apache-2.0` | Read-only | |
| `lower_case_table_names` | Integer | `0` | Read-only | |
| `max_allowed_packet` | Integer | `67108864` | Yes | Stored and returned only. Over the MySQL protocol, an exactly matching `SELECT @@max_allowed_packet` is answered by the protocol layer with 67108864 regardless of `SET` in the session; `SELECT @@session.max_allowed_packet` and `SHOW VARIABLES` return the session value. See [Connecting to Ferrolap](../../user-guide/connect.en.md#known-differences) |
| `net_write_timeout` | Integer | `60` | Yes | Stored and returned only |
| `performance_schema` | Switch | `ON` | Read-only | |
| `sql_mode` | String | `ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION` | Yes | Stored and returned only; the value is not validated |
| `system_time_zone` | String | `UTC` | Read-only | |
| `time_zone` | String | `SYSTEM` | Yes | Stored and returned only; the value is not validated |
| `transaction_isolation` | String | `REPEATABLE-READ` | Yes | Stored and returned only; the value is not validated |
| `transaction_read_only` | Switch | `OFF` (`SELECT` returns 0) | Yes | Stored and returned only; does not enable read-only transactions |
| `version_comment` | String | `Ferrolap` | Read-only | |
| `wait_timeout` | Integer | `28800` | Yes | Stored and returned only |

`SHOW VARIABLES` displays switch variables as `ON` or `OFF`; `SELECT @@variable_name` returns switch and integer variables as integers such as 0 or 1.

## 3. Reading variables

### 3.1 SELECT @@

```sql
SELECT @@autocommit;
SELECT @@session.autocommit;
SELECT @@global.autocommit;
SELECT @@SESSION.wait_timeout, @@GLOBAL.wait_timeout;
```

- `@@variable_name` and `@@session.variable_name` return the value of the current session; `@@global.variable_name` returns the default. The scope prefix is case-insensitive.
- If the variable does not exist, `SELECT @@missing` returns 1210 / HY000 with the message `Error during planning: variable ["@@missing"] has no type information`.
- If the scope prefix is not recognized, `SELECT @@invalid.autocommit` returns 1105 / HY000 with the message `Execution error: variable ["@@invalid", "autocommit"] has no type information`.
- User variables (such as `SELECT @a`) are not supported; the statement returns 1210 / HY000 with the message `Error during planning: variable ["@a"] has no type information`.

### 3.2 SHOW VARIABLES

```sql
SHOW VARIABLES;
SHOW SESSION VARIABLES;
SHOW GLOBAL VARIABLES;
SHOW VARIABLES LIKE 'character_set_s%';
```

- Returns the columns `Variable_name` and `Value`, ordered by variable name, 26 rows in total.
- `SHOW VARIABLES` and `SHOW SESSION VARIABLES` return the values of the current session; `SHOW GLOBAL VARIABLES` returns the defaults.
- Only a `LIKE` filter is supported, and `LIKE` matches case-insensitively. `SHOW VARIABLES WHERE ...` returns 1235 / 42000 with the message `SHOW VARIABLES supports only a LIKE filter in M2`.

## 4. SET

### 4.1 Syntax

```text
SET [SESSION] [@@session.]variable_name = value;
SET NAMES utf8mb4;
```

- With no scope, with `SESSION`, with `@@variable_name`, or with `@@session.variable_name`, the statement changes the current session. `TO` can be used instead of `=`.
- One `SET` can assign only one variable. `SET autocommit = 1, sql_mode = ''` returns 1210 / HY000 with the message `expected one system variable value`.
- `SET NAMES utf8mb4` sets `character_set_client`, `character_set_connection`, and `character_set_results` to `utf8mb4`, and `collation_connection` to `utf8mb4_general_ci`. The character set name is case-insensitive.

### 4.2 Values

| Variable type | Accepted values | Otherwise |
| --- | --- | --- |
| String | Quoted strings, numbers, identifiers (such as `DEFAULT`) | `NULL` returns 1210 / HY000 with the message `invalid value for system variable 'variable_name'`; `character_set_results` is the exception and accepts `NULL` |
| Integer | A number or string that parses as a 64-bit integer | Returns 1210 / HY000 with the message `invalid value for system variable 'variable_name'`; `NULL` raises the same error |
| Switch | `1`, `ON`, `TRUE`, `0`, `OFF`, `FALSE` (case-insensitive) | Any other value (such as `2` or `'yes'`) returns 1210 / HY000 with the message `invalid value for system variable 'variable_name'` |

The value must be a literal. An expression such as `SET autocommit = 1 + 1` returns 1210 / HY000 with the message `expected a system variable literal`. String variables do not validate the value; for example, `SET sql_mode = ''` and `SET time_zone = '+08:00'` both succeed.

### 4.3 Errors and warnings

| Statement | Result | Error code / SQLSTATE | Message |
| --- | --- | --- | --- |
| `SET unknown_variable = value`, `SET @@unknown_variable = value`, `SET @@session.unknown_variable = value` | Succeeds; the warning count of the OK packet is 1 | Warning 1193 | `SHOW WARNINGS` returns one row: `Warning`, `1193`, `Unknown system variable 'unknown_variable'` |
| `SET @a = 1` (user variable) | Succeeds; warning count 1 | Warning 1193 | `Unknown system variable '@a'` |
| `SET read_only_variable = value` | Fails | 1210 / HY000 | `system variable 'lower_case_table_names' is read-only` |
| Value of the wrong type or otherwise invalid | Fails | 1210 / HY000 | `invalid value for system variable 'variable_name'` |
| Value is an expression | Fails | 1210 / HY000 | `expected a system variable literal` |
| One `SET` assigns several values | Fails | 1210 / HY000 | `expected one system variable value` |
| `SET @@global.variable_name = value` | Fails | 1235 / 42000 | `SET GLOBAL is unsupported in M2` |
| `SET GLOBAL variable_name = value`, `SET LOCAL variable_name = value` | Fails | 1235 / 42000 | `SET supports session variable assignments and SET NAMES utf8mb4 in M2` |
| `SET NAMES` with another character set, `SET NAMES DEFAULT`, `SET NAMES utf8mb4 COLLATE ...` | Fails | 1235 / 42000 | `SET supports session variable assignments and SET NAMES utf8mb4 in M2` |
| `SET TRANSACTION ...` | Fails | 1235 / 42000 | `SET supports session variable assignments and SET NAMES utf8mb4 in M2` |
| `SET datafusion.* = value` | Fails | 1235 / 42000 | `SET of DataFusion configuration variables (datafusion.*) is unsupported` |
| `SET CHARACTER SET ...` | Fails | 1064 / 42000 | `sql parser error: Expected: equals sign or TO, found: SET ...` |

`SET` of an unknown variable does not check the right-hand side; for example, `SET SESSION unknown_setting = 1 + 2` also succeeds with a warning. `SET datafusion = 1` is treated as an unknown variable and succeeds with a warning.

### 4.4 SHOW WARNINGS

- The warning from `SET` of an unknown variable is written to the session diagnostics area and can be read with `SHOW WARNINGS`, which returns the columns `Level`, `Code`, and `Message`.
- `SHOW WARNINGS` itself does not clear the diagnostics area. Afterwards, another statement other than `SHOW WARNINGS` that is successfully parsed and handed to the session (whether it succeeds or fails) clears the diagnostics area first and then records that statement's own warnings. When parsing fails (1064), or when one request contains multiple statements and is rejected (1235), the diagnostics area is not cleared.
- A failed `SET` (such as `SET datafusion.execution.batch_size = 1`) does not write to `SHOW WARNINGS`.
- For details, see [Connecting to Ferrolap](../../user-guide/connect.en.md#known-differences).

## Related references

- [DDL Reference](ddl.en.md)
- [DML Reference](dml.en.md)
- [Error Code Summary](../error-codes.en.md)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [Connecting to Ferrolap](../../user-guide/connect.en.md)
