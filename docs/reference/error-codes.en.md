---
title: Error Code Summary
lang: en
source: error-codes.md
status: draft
owner: 技术文档工程师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Error Code Summary

中文：[错误码汇总](error-codes.md)

This page collects the MySQL protocol error codes, SQLSTATEs, and typical messages that appear in the [reference](README.en.md) and [user guide](../user-guide/README.en.md) pages, grouped by error code, with the source of each entry. The mapping between error codes and SQLSTATEs follows `map_error_kind` in `crates/ferrolap-protocol-mysql/src/errors.rs`. HTTP status codes are out of scope here; see the [HTTP API Reference](api/http.en.md).

`...` in a message stands for a part that varies with the statement. The full message shown by the client is authoritative.

## 1. Error codes and SQLSTATEs

| Error code | SQLSTATE | Internal error kind | Meaning |
| --- | --- | --- | --- |
| 1007 | HY000 | `AlreadyExists(Database)` | Database already exists |
| 1040 | 08004 | Protocol layer | Connections exceed `[mysql] max_connections` |
| 1045 | 28000 | `AccessDenied` | Authentication failed |
| 1046 | 3D000 | `NoDatabaseSelected` | No database selected (`COM_FIELD_LIST`) |
| 1047 | 08S01 | Protocol layer | Unsupported command |
| 1049 | 42000 | `DatabaseNotFound` | Database does not exist, or no database selected |
| 1050 | 42S01 | `AlreadyExists(Table)` | Table already exists |
| 1052 | 23000 | `AmbiguousColumn` | Ambiguous column name |
| 1054 | 42S22 | `ColumnNotFound` | Column does not exist |
| 1062 | 23000 | `AlreadyExists(UniqueKey)` | Duplicate primary or unique key |
| 1064 | 42000 | `Parse` | Syntax error |
| 1094 | HY000 | `UnknownThread` | Connection does not exist |
| 1105 | HY000 | `Internal`, `Conflict`, `ResourceExhausted`, `AlreadyExists(Label)` | Internal error, conflict, resource exhausted, label already used |
| 1146 | 42S02 | `TableNotFound` | Table or view does not exist |
| 1193 | — | Warning | Unknown system variable (appears only in `SHOW WARNINGS`) |
| 1210 | HY000 | `InvalidArgument` | Invalid argument |
| 1235 | 42000 | `Unsupported` | Unsupported |
| 1317 | 70100 | `Cancelled` | Query interrupted |
| 3024 | HY000 | `Timeout` | Statement execution timed out |

1040 and 1047 are returned directly by the protocol layer and do not go through `map_error_kind`.

## 2. Grouped by error code

### 1007 / HY000: database already exists

| Case | Typical message | Source |
| --- | --- | --- |
| The database exists in `CREATE DATABASE` without `IF NOT EXISTS` | — | [DDL Reference](sql/ddl.en.md), sections 1 and 2 |
| An external Catalog with the same name exists in `CREATE EXTERNAL CATALOG` without `IF NOT EXISTS` | `external catalog '...' already exists` | [DDL Reference](sql/ddl.en.md), sections 1 and 9.1 |

### 1040 / 08004: too many connections

| Case | Typical message | Source |
| --- | --- | --- |
| The number of connections reaches `[mysql] max_connections` (default 1024); new connections are rejected before the handshake | `Too many connections` | [Compatibility Differences](compatibility-differences.en.md) |

### 1045 / 28000: authentication failed

| Case | Typical message | Source |
| --- | --- | --- |
| Wrong password or unknown user; the message does not reveal whether the user exists | `Access denied for user '<user>' (using password: YES/NO)` | [Compatibility Differences](compatibility-differences.en.md), [Connecting to Ferrolap](../user-guide/connect.en.md) |

### 1046 / 3D000: no database selected

| Case | Typical message | Source |
| --- | --- | --- |
| `COM_FIELD_LIST` when no database is selected | `no database selected` | [Compatibility Differences](compatibility-differences.en.md) |

SQL statements that need a current database return 1049 / 42000 when no database is selected; see the next section.

### 1047 / 08S01: unsupported command

| Case | Typical message | Source |
| --- | --- | --- |
| `COM_STMT_RESET`, `COM_STMT_SEND_LONG_DATA`, `COM_CHANGE_USER`, `COM_RESET_CONNECTION`; `COM_STMT_EXECUTE` with an unknown or closed statement ID. The connection remains usable afterwards | `Unknown command` | [Compatibility and Known Limitations](compatibility.en.md), section 4; [Connecting to Ferrolap](../user-guide/connect.en.md#server-side-prepared-statements); [Compatibility Differences](compatibility-differences.en.md) |

### 1049 / 42000: database does not exist, or no database selected

| Case | Typical message | Source |
| --- | --- | --- |
| Writing to an unqualified table when no database is selected | `no database selected` | [DML Reference](sql/dml.en.md), section 1 |
| Creating a table with an unqualified name when no database is selected | `no database selected` | [DDL Reference](sql/ddl.en.md), sections 1 and 3 |
| The database of `USE` or `DROP DATABASE` does not exist | `database 'missing' not found` | [DDL Reference](sql/ddl.en.md), section 2; [DML Reference](sql/dml.en.md), section 2.1 |
| The target of `DROP EXTERNAL CATALOG` does not exist and `IF EXISTS` is not used | `external catalog '...' not found` | [DDL Reference](sql/ddl.en.md), section 9.1 |

### 1050 / 42S01: table already exists

| Case | Typical message | Source |
| --- | --- | --- |
| A table or view with the same name exists in `CREATE TABLE` without `IF NOT EXISTS` | — | [DDL Reference](sql/ddl.en.md), sections 1 and 3 |

### 1052 / 23000: ambiguous column name

`map_error_kind` maps an ambiguous column name to 1052 / 23000. The reference and user guide pages do not currently list a specific case for this code.

### 1054 / 42S22: column does not exist

| Case | Typical message | Source |
| --- | --- | --- |
| A column in the `INSERT` column list does not exist | `INSERT column 'nope' not found` | [DML Reference](sql/dml.en.md), section 2.1 |
| A column in the `REPLACE INTO` column list does not exist | `REPLACE INTO column 'nope' not found` | [DML Reference](sql/dml.en.md), section 6 |
| `INSERT INTO orders (id) VALUES (DEFAULT)` | `Schema error: No field named "DEFAULT".` | [DML Reference](sql/dml.en.md), section 8.3 |
| The column of `DROP COLUMN` does not exist and `IF EXISTS` is not used; the column named by `AFTER` does not exist | — | [DDL Reference](sql/ddl.en.md), sections 1 and 4 |

### 1062 / 23000: duplicate primary or unique key

| Case | Typical message | Source |
| --- | --- | --- |
| `INSERT` of an existing key into a Primary Key / Unique Key row-store table | `Duplicate entry for key`; `Duplicate entry for key within the same statement` for a duplicate within one statement | [DML Reference](sql/dml.en.md), section 5; [Compatibility and Known Limitations](compatibility.en.md), section 5 |

A label that is already used does not return 1062; it returns 1105 / HY000, see the 1105 section.

### 1064 / 42000: syntax error

| Case | Typical message | Source |
| --- | --- | --- |
| The statement cannot be parsed, for example a table-level `COMMENT`, one `DROP TABLE` listing several tables, or `PROPERTIES ()` | `sql parser error: ...` | [DDL Reference](sql/ddl.en.md), sections 1, 3, 3.5, and 5 |
| `ALTER TABLE t DROP PARTITION p1` | `sql parser error: Expected: end of statement, found: p1 at Line: 1, Column: 30` | [DDL Reference](sql/ddl.en.md), section 4.3 |
| `SHOW COMPUTE NODES` followed by `LIKE` / `WHERE` or other trailing text | `sql parser error: Expected: end of statement, found: LIKE at Line: 1, Column: 20` | [DDL Reference](sql/ddl.en.md), section 7 |
| `INSERT IGNORE`, `INSERT INTO t SET ...`, `LOAD DATA LOCAL INFILE`, `INSERT INTO orders VALUES ()`, `REPLACE` without `INTO` | Syntax error | [DML Reference](sql/dml.en.md), sections 1, 6, and 8.3 |
| A type spelling that cannot be parsed, for example `MAP<...>`, `STRUCT<...>`, `INT ARRAY` | Parse error | [Data Types Reference](sql/types.en.md), sections 1 and 10 |
| `SET CHARACTER SET utf8mb4` | `sql parser error: Expected: equals sign or TO, found: SET ...` | [Session Variables and SET Reference](sql/variables.en.md), section 4.3 |

### 1094 / HY000: connection does not exist

| Case | Typical message | Source |
| --- | --- | --- |
| The connection named by `KILL` does not exist | `Unknown thread id: 99999` | [DML Reference](sql/dml.en.md), sections 1 and 10; [Compatibility Differences](compatibility-differences.en.md) |

### 1105 / HY000: internal error, conflict, and resource exhausted

| Case | Typical message | Source |
| --- | --- | --- |
| A value cannot be converted to the target type on write or in `CAST` | The message often contains `Cast error`, for example `Cast error: Can't cast value 128 to type Int8` or `Cannot cast string 'abc' to value of Int64 type` | [Data Types Reference](sql/types.en.md), sections 1, 3, and 12; [DML Reference](sql/dml.en.md), sections 1, 2.2, and 3 |
| Integer out of range, `DECIMAL` out of precision, invalid calendar date | As above | [Data Types Reference](sql/types.en.md), sections 3, 5, and 8 |
| Dropping a non-empty database without `FORCE` | `database '<database_name>' is not empty; drop the tables first or use FORCE` | [DDL Reference](sql/ddl.en.md), sections 1 and 2; [Compatibility Differences](compatibility-differences.en.md) |
| Query memory limit exceeded | `resource exhausted: query memory limit exceeded` | [Compatibility Differences](compatibility-differences.en.md) |
| A label that is already used, when exposed through the query protocol (Stream Load, or an `INSERT INTO ... WITH LABEL` label held by a transaction in `PREPARE`, `PREPARED`, or `VISIBLE`) | `label '<label>' already used by txn <id> (<state>)` | [Loading Data with Stream Load](../user-guide/stream-load.en.md); [DML Reference](sql/dml.en.md), section 8.4 |
| `SELECT @@invalid.autocommit` | `Execution error: variable ["@@invalid", "autocommit"] has no type information` | [Session Variables and SET Reference](sql/variables.en.md), section 3.1 |

### 1146 / 42S02: table or view does not exist

| Case | Typical message | Source |
| --- | --- | --- |
| The target table of `INSERT` does not exist | `table 'demo.nope' not found` | [DML Reference](sql/dml.en.md), sections 1 and 2.1 |
| The target of `INSERT` is a view | `table 'demo.v1' not found` | [DML Reference](sql/dml.en.md), section 2.1 |
| The target of `DROP TABLE`, `TRUNCATE TABLE`, or `ALTER TABLE` does not exist and `IF EXISTS` is not used; `DROP TABLE` on a view | — | [DDL Reference](sql/ddl.en.md), sections 1 and 5 |
| The target of `DROP VIEW` does not exist and `IF EXISTS` is not used; `DESC` and `SHOW CREATE TABLE` on a view | — | [DDL Reference](sql/ddl.en.md), section 6 |
| `COM_FIELD_LIST` on a view | — | [Compatibility Differences](compatibility-differences.en.md) |
| Other `information_schema` views (for example `ROUTINES`, `PARAMETERS`) | — | [Connecting to Ferrolap](../user-guide/connect.en.md#information_schema) |

### 1193: unknown system variable (warning)

| Case | Typical message | Source |
| --- | --- | --- |
| `SET` of an unknown system variable succeeds, and the warning count of the OK packet is 1; `SHOW WARNINGS` then returns one row | `Warning`, `1193`, `Unknown system variable 'unknown_setting'` | [Connecting to Ferrolap](../user-guide/connect.en.md#known-differences); [Compatibility and Known Limitations](compatibility.en.md), section 7; [Session Variables and SET Reference](sql/variables.en.md), section 4.3 |

### 1210 / HY000: invalid argument

| Case | Typical message | Source |
| --- | --- | --- |
| The number of `INSERT` values does not match the number of columns | `Error during planning: Inconsistent data length across values list: got 2 values in row 0 but expected 3` | [DML Reference](sql/dml.en.md), section 2.1 |
| The same column appears more than once in the `INSERT` column list; the column list uses qualified column names | `duplicate INSERT column 'id'`; `expected an unqualified INSERT column name` | [DML Reference](sql/dml.en.md), section 2.1 |
| A `NOT NULL` column has no value | `INSERT requires a value for NOT NULL column 'id'` | [DML Reference](sql/dml.en.md), section 2.1; [Data Types Reference](sql/types.en.md), section 12 |
| `INSERT ... ON DUPLICATE KEY UPDATE`, `ON CONFLICT`, `RETURNING`, `INSERT ... PARTITION (...)` | `Error during planning: Insert-on clause not supported` and similar | [DML Reference](sql/dml.en.md), section 8.3 |
| `FILES()` path outside the allowlist, file not found, file unreadable, missing `path` or `format`, invalid argument value | `FILES() path is outside storage.files_allowed_dirs`, `FILES() path not found`, `FILES() cannot read the file`, `FILES() requires path and format`, `FILES() column_separator must be exactly one byte`, and similar | [DML Reference](sql/dml.en.md), section 4 |
| A value in `REPLACE INTO` is not a literal | `REPLACE INTO VALUES supports literals only` | [DML Reference](sql/dml.en.md), section 6 |
| `REPLACE INTO` value count mismatch, duplicate column, missing primary-key column, `NOT NULL` column without a value | `REPLACE INTO expected 3 value(s) per row, got 2`, `duplicate REPLACE INTO column 'id'`, `REPLACE INTO requires primary-key column 'id'`, `REPLACE INTO requires a value for NOT NULL column '...'` | [DML Reference](sql/dml.en.md), section 6 |
| `REPLACE INTO` / `UPDATE` / `DELETE` literal out of range, incompatible with column type, or unary minus before a non-numeric literal (such as `-'1'`, `-TRUE`); `UPDATE SET` validation runs before key lookup and returns 1210 even if the key does not exist | `cannot convert literal to column type ...`, `integer literal ... does not fit INT`, `Unary operator '-' only supports signed numeric, interval and timestamp types` | [DML Reference](sql/dml.en.md), sections 6 and 7 |
| `CREATE SECRET` when no master key is configured | Message mentioning `FERROLAP_MASTER_KEY` | [DDL Reference](sql/ddl.en.md), section 11 |
| Unsupported or invalid column type, invalid `DECIMAL` precision / scale, `VARCHAR` without a length, `CHAR(0)` | `column 'a' has unsupported or invalid type LARGEINT`, `column 'x' has unsupported or invalid type DECIMAL(39,0)` | [Data Types Reference](sql/types.en.md), sections 1, 5, 7, and 10; [DDL Reference](sql/ddl.en.md), section 3.1; [Compatibility and Known Limitations](compatibility.en.md), section 6 |
| A sort key type is not allowed; `DUPLICATE KEY` is not the first K columns in definition order | `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`; `DUPLICATE KEY must match the first K columns in definition order` | [Data Types Reference](sql/types.en.md), section 11; [DDL Reference](sql/ddl.en.md), section 3.2; [Creating Tables and Table Models](../user-guide/tables.en.md), section 3; [Compatibility Differences](compatibility-differences.en.md) |
| Duplicate column names in one table; the column of `ADD COLUMN` already exists and `IF NOT EXISTS` is not used; the table would have no columns after the drop | `duplicate column 'c1'` | [DDL Reference](sql/ddl.en.md), sections 3, 4.1, and 4.2 |
| A `PRIMARY KEY` column is not declared `NOT NULL` | `PRIMARY KEY column 'id' of type INT must be NOT NULL` | [DDL Reference](sql/ddl.en.md), section 3.3 |
| Invalid `BUCKETS`; a column named by `HASH` does not exist or is repeated; unknown property name or invalid value | — | [DDL Reference](sql/ddl.en.md), sections 1, 3.4, and 3.5 |
| `ALTER TABLE t ADD PARTITION ...` and `ALTER TABLE t ADD INDEX ...` are treated as `ADD COLUMN` | `column 'PARTITION' has unsupported or invalid type p1`, `column 'INDEX' has unsupported or invalid type idx(a)` | [DDL Reference](sql/ddl.en.md), section 4.3 |
| The target of `DROP VIEW` is a table; `OR REPLACE` and `IF NOT EXISTS` are used together | — | [DDL Reference](sql/ddl.en.md), section 6 |
| An external Catalog is missing `type` or has an unsupported value; `token` and `credential` are both set; a built-in catalog name is used | `external catalog name '...' conflicts with a built-in catalog` | [DDL Reference](sql/ddl.en.md), section 9.1 |
| `SET` of a read-only variable, invalid value, expression value, or several assignments in one `SET` | `system variable 'lower_case_table_names' is read-only`, `invalid value for system variable 'variable_name'`, `expected a system variable literal`, `expected one system variable value` | [Session Variables and SET Reference](sql/variables.en.md), section 4.3 |
| `SELECT @@missing`, `SELECT @a` | `Error during planning: variable ["@@missing"] has no type information` | [Session Variables and SET Reference](sql/variables.en.md), section 3.1 |

### 1235 / 42000: unsupported

| Case | Typical message | Source |
| --- | --- | --- |
| DDL that is not implemented, for example `AGGREGATE KEY`, `PARTITION BY`, `CREATE INDEX`, materialized views, user and privilege statements, and `ALTER TABLE` operations other than `ADD` / `DROP COLUMN` | — | [DDL Reference](sql/ddl.en.md), sections 1, 3.6, 4.3, and 8; [Compatibility and Known Limitations](compatibility.en.md), section 6; [Creating Tables and Table Models](../user-guide/tables.en.md), section 1 |
| Writing to a Duplicate table with `orientation=row` | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` | [DML Reference](sql/dml.en.md), section 5; [Loading Data](../user-guide/data-loading.en.md) |
| A Primary Key / Unique Key table with `orientation=column` | `column orientation with primary key / unique key table writes is not implemented` | [DML Reference](sql/dml.en.md), section 5; [DDL Reference](sql/ddl.en.md), section 3.3 |
| `orientation=hybrid` | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` | [DML Reference](sql/dml.en.md), section 5; [Loading Data with FILES()](../user-guide/files-table-function.en.md) |
| `INSERT OVERWRITE` | `INSERT OVERWRITE is unsupported in M2 (late phase 1)` | [DML Reference](sql/dml.en.md), section 8.1 |
| `FILES()` disabled, URL path, glob pattern, unsupported format or argument | `FILES() is disabled because storage.files_allowed_dirs is empty`, `FILES() does not support URL schemes`, `FILES() does not support glob patterns`, `FILES() format 'jsonl' is not supported` | [DML Reference](sql/dml.en.md), section 4 |
| The target of `REPLACE INTO`, `UPDATE`, or `DELETE` is not a Primary Key / Unique Key row-store table | `UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table`, `UPDATE/DELETE/REPLACE by primary key requires orientation=row` | [DML Reference](sql/dml.en.md), sections 6 and 7 |
| `REPLACE INTO ... SELECT` | `REPLACE INTO ... SELECT is unsupported in this slice` | [DML Reference](sql/dml.en.md), section 6 |
| The `WHERE` of `UPDATE` / `DELETE` is not a complete primary-key predicate, or `WHERE` is missing | `UPDATE/DELETE requires a complete primary-key equality or IN predicate`, `UPDATE requires a WHERE primary-key predicate` | [DML Reference](sql/dml.en.md), section 7 |
| A `SET` value of `UPDATE` is a non-literal expression (decimal literals are supported since #280) | `UPDATE SET currently supports literals only` | [DML Reference](sql/dml.en.md), sections 7 and 7.1 |
| `UPDATE` changes a primary-key column; partial-column `UPDATE` (status "Pending decision", W-5); `UPDATE ... IN` with more than one key | `UPDATE SET on primary-key column 'id' is unsupported`, `UPDATE must assign column 'amount'; ...`, `UPDATE by primary key currently supports a single equality key` | [DML Reference](sql/dml.en.md), section 7.1 |
| `EXPLAIN INSERT`, and `EXPLAIN` / `DESC` / `DESCRIBE` followed by DDL (rejected without executing, #291) | `EXPLAIN supports SELECT in M2`, `nested Ferrolap DDL is unsupported in M2` | [DML Reference](sql/dml.en.md), section 8.3; [EXPLAIN Reference](sql/explain.en.md), section 4 |
| `CREATE ROUTINE LOAD` with a non-plaintext `property.security.protocol`, or any `property.sasl.*` / `property.ssl.*` (checked first in both default and `kafka` builds, #288) | `Kafka TLS / SASL is not enabled in this build: property.security.protocol = '...' is unsupported (only 'plaintext' is supported)`, `Kafka TLS / SASL is not enabled in this build: property '...' is unsupported` | [DDL Reference](sql/ddl.en.md), section 12 |
| `CREATE ROUTINE LOAD` with the `secret` property (Routine Load Kafka credentials are not yet wired to Secret) | `Routine Load 'secret' property is not available yet: Secret management (S1-L6) is not enabled in this build` | [DDL Reference](sql/ddl.en.md), section 12 |
| `CREATE ROUTINE LOAD` that passes the checks above, in a default build (without `ferrolap-load/kafka`) | ``Kafka Routine Load consumer is not enabled in the default build; rebuild with `--features ferrolap-load/kafka` `` | [DDL Reference](sql/ddl.en.md), section 12 |
| `SET TRANSACTION READ ONLY` | — | [DML Reference](sql/dml.en.md), section 9 |
| `INSERT` into an external table; `SHOW CREATE TABLE` on an external table; time travel on a metadata table | `INSERT INTO an external catalog table is unsupported in M9`, `SHOW CREATE TABLE for an external table is unsupported` | [DDL Reference](sql/ddl.en.md), section 9 |
| A `DATE` year outside `1000`–`9999` in a result set; `CAST(... AS DATETIME)` | `DATE year 999 is outside the MySQL DATE range 1000-01-01 through 9999-12-31`, `This feature is not implemented: Unsupported SQL type DATETIME` | [Data Types Reference](sql/types.en.md), sections 1 and 8 |
| Over the MySQL text protocol, `now()` or a time-only `str_to_date` as a result column | `result column type Time64(µs) has no MySQL text encoding in phase 0` | [MySQL-Compatible Functions](sql/functions.en.md) |
| `COM_STMT_PREPARE` for a statement other than `SELECT` | — | [Compatibility and Known Limitations](compatibility.en.md), section 4; [Connecting to Ferrolap](../user-guide/connect.en.md#server-side-prepared-statements) |
| `KILL MUTATION` | — | [Compatibility Differences](compatibility-differences.en.md) |
| `SET GLOBAL`, `SET LOCAL`, unsupported `SET NAMES` forms, `SET datafusion.*` | `SET GLOBAL is unsupported in M2`, `SET supports session variable assignments and SET NAMES utf8mb4 in M2`, `SET of DataFusion configuration variables (datafusion.*) is unsupported` | [Session Variables and SET Reference](sql/variables.en.md), section 4.3 |
| `SHOW VARIABLES WHERE ...` | `SHOW VARIABLES supports only a LIKE filter in M2` | [Session Variables and SET Reference](sql/variables.en.md), section 3.2 |

### 1317 / 70100: query interrupted

| Case | Typical message | Source |
| --- | --- | --- |
| A running statement is interrupted by `KILL QUERY` or `KILL`; the connection can continue afterwards | `Query execution was interrupted` | [DML Reference](sql/dml.en.md), sections 1 and 10; [Compatibility Differences](compatibility-differences.en.md) |

### 3024 / HY000: statement execution timed out

`map_error_kind` maps a statement execution timeout to 3024 / HY000. The reference and user guide pages do not currently list this code; for troubleshooting, see [故障排查](../ops/troubleshooting.md) (Chinese only).

## Related references

- [Reference index](README.en.md)
- [DDL Reference](sql/ddl.en.md)
- [DML Reference](sql/dml.en.md)
- [Data Types Reference](sql/types.en.md)
- [Session Variables and SET Reference](sql/variables.en.md)
- [HTTP API Reference](api/http.en.md)
