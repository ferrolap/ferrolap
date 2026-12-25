---
title: DML Reference
lang: en
source: dml.md
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# DML Reference

> This document is for phase 0. The software has not been released. It applies to milestone M8 and describes only behavior that exists in the current code.

This document lists the data manipulation statements (DML) that phase 0 supports and does not support, together with transaction statements and `KILL`, and gives the error codes returned over the MySQL protocol when they fail. Error codes are written as "error code / SQLSTATE".

Phase 0 can only append data to **Duplicate, column-oriented (`orientation=column`)** tables. `UPDATE`, `DELETE`, and overwrite writes are not supported. To correct data, recreate the table and load the data again. To replace all data in a table, run `TRUNCATE TABLE` first, then `INSERT` or load the data.

The examples in this document use the following database and table:

```sql
CREATE DATABASE demo;
USE demo;
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

For table creation and the rules of `DUPLICATE KEY`, see the [DDL Reference](./ddl.en.md) and [Tables and Table Models](../../user-guide/tables.en.md).

## 1. Error codes

| Error code / SQLSTATE | Meaning | Common cases |
| --- | --- | --- |
| 1064 / 42000 | Syntax error | The statement cannot be parsed, for example `REPLACE INTO`, `INSERT IGNORE`, `INSERT INTO t SET ...`, `LOAD DATA LOCAL INFILE` |
| 1210 / HY000 | Invalid argument | The number of values does not match the number of columns, the same column is listed twice, a `NOT NULL` column has no value, some unsupported `INSERT` clauses, `FILES()` path or argument problems |
| 1049 / 42000 | Database does not exist, or no database selected | Writing to a table without a database name when no database is selected; the database named in the write does not exist |
| 1146 / 42S02 | Table does not exist | The target table does not exist; the target is a view |
| 1054 / 42S22 | Column does not exist | A column in the column list does not exist |
| 1105 / HY000 | Internal error | A value cannot be converted to the column type |
| 1235 / 42000 | Unsupported | `UPDATE`, `DELETE`, `INSERT OVERWRITE`, writing to a primary key table, and so on |
| 1094 / HY000 | Connection does not exist | The connection named by `KILL` does not exist |
| 1317 / 70100 | Query interrupted | A running statement was interrupted by `KILL QUERY` or `KILL` |

When no database is selected, an `INSERT` into a table without a database name returns 1049 / 42000 with the message `no database selected`.

## 2. INSERT ... VALUES

```text
INSERT [INTO] [database.]table [(column [, ...])] VALUES (value [, ...]) [, (value [, ...]) ...]
```

- One `INSERT` statement is committed as a whole. After the statement succeeds, the written rows are visible to later queries. If the statement fails, no rows are written.
- On success, the number of written rows is returned.
- If the column list is omitted, each row must give values for all columns in column definition order.
- If a column list is given, column names are case-insensitive and may be in a different order from the column definitions. Nullable columns that are not listed are written as NULL.
- The `DUPLICATE KEY` of a Duplicate table is a sort key, not a unique constraint, so duplicate key values can be written.
- Table names are case-sensitive.

```sql
INSERT INTO orders VALUES (1001, 'widget', 12.50), (1002, 'gadget', 3.00), (1003, 'widget', 7.25);
INSERT INTO orders (name, id) VALUES ('gizmo', 1004);
INSERT INTO demo.orders VALUES (2001, 'q', 1);
INSERT INTO orders (ID, NAME) VALUES (4006, 'case');
```

The second statement does not list `amount`, so `amount` of that row is NULL.

### 2.1 Columns and values

| Case | Error code | Message |
| --- | --- | --- |
| The number of values does not match the number of columns (or the number of columns in the column list) | 1210 / HY000 | `Error during planning: Inconsistent data length across values list: got 2 values in row 0 but expected 3` |
| A column in the column list does not exist | 1054 / 42S22 | `INSERT column 'nope' not found` |
| The same column appears more than once in the column list (case-insensitive) | 1210 / HY000 | `duplicate INSERT column 'id'` |
| The column list uses a qualified column name, such as `(t3.id)` | 1210 / HY000 | `expected an unqualified INSERT column name` |
| A `NOT NULL` column is not listed, or is written as NULL | 1210 / HY000 | `INSERT requires a value for NOT NULL column 'id'` |
| The target table does not exist | 1146 / 42S02 | `table 'demo.nope' not found` |
| The target is a view | 1146 / 42S02 | `table 'demo.v1' not found` |
| The named database does not exist | 1049 / 42000 | `database 'missing' not found` |

```sql
INSERT INTO orders VALUES (1005, 'x');                  -- 1210
INSERT INTO orders (id, nope) VALUES (1, 2);            -- 1054
INSERT INTO orders (id, id) VALUES (1, 2);              -- 1210
INSERT INTO nope VALUES (1);                           -- 1146
```

If any row in a multi-row `VALUES` fails (for example, a `NOT NULL` column is NULL in one row, or a value in one row cannot be converted), the whole statement fails and the earlier rows are not written either.

### 2.2 Type conversion

When the type of a value does not match the column type, a conversion is attempted. If the value can be converted, the converted value is written. If it cannot, the statement fails with 1105 / HY000.

```sql
INSERT INTO orders VALUES ('abc', 'x', 1.0);   -- 1105
INSERT INTO orders VALUES (1006, 'y', 'zzz');  -- 1105
```

The message contains `Cast error`, for example `Cannot cast string 'abc' to value of Int64 type`. An integer out of range or an invalid date also returns 1105 / HY000.

Conversion behavior observed in local runs:

- A value with more decimal places than the `DECIMAL` definition of the column is rounded when written. For example, writing `1.239` to `DECIMAL(18, 2)` gives `1.24`, and writing `1.005` gives `1.00`.
- A string longer than `n` for a `VARCHAR(n)` column does not raise an error. It is written and read back unchanged.

## 3. INSERT ... SELECT

```text
INSERT [INTO] [database.]table [(column [, ...])] query
```

The query can be a `SELECT`, a `UNION`, or a query with `WITH`. The columns of the query result correspond, in order, to the target columns or the column list. If the query result is empty, the statement succeeds and writes 0 rows. The source table can be the target table itself.

```sql
INSERT INTO orders SELECT * FROM orders WHERE name = 'widget';
INSERT INTO orders (id, name, amount) SELECT 7002, name, amount FROM orders WHERE id = 1001;
INSERT INTO orders (id) SELECT id + 100 FROM orders;
INSERT INTO orders WITH cte AS (SELECT 4007 AS id) SELECT id, 'cte', 1 FROM cte;
INSERT INTO orders SELECT * FROM orders;
```

- If the number of columns in the query result does not match the number of target columns, the statement returns 1210 / HY000 with the message `Error during planning: Column count doesn't match insert query!`.
- If the query result cannot be converted to the target column type, the statement returns 1105 / HY000.
- If a `NOT NULL` column is NULL in the query result, the statement returns 1210 / HY000 and writes nothing.

## 4. Loading from a file: INSERT ... SELECT ... FROM FILES()

```sql
INSERT INTO orders SELECT * FROM FILES('path'='/tmp/ferrolap-dml/orders.csv', 'format'='csv');
```

- `FILES()` reads only local files, in `csv` or `parquet` format. The directory that contains the file must be listed in the configuration option `storage.files_allowed_dirs`. This list is empty by default, and `FILES()` is rejected while it is empty.
- With `format='csv'`, the default separator is a tab, and the first line is data.
- The result columns of `FILES()` are named `column_1`, `column_2`, and so on.

The statement above succeeded and wrote 2 rows after `/tmp/ferrolap-dml` was added to `storage.files_allowed_dirs`.

| Case | Error code | Message |
| --- | --- | --- |
| `storage.files_allowed_dirs` is empty | 1235 / 42000 | `FILES() is disabled because storage.files_allowed_dirs is empty` |
| The path is outside the allowlist | 1210 / HY000 | `FILES() path is outside storage.files_allowed_dirs` |
| The file does not exist | 1210 / HY000 | `FILES() path not found` |
| The file cannot be read | 1210 / HY000 | `FILES() cannot read the file` |
| `path` or `format` is missing | 1210 / HY000 | `FILES() requires path and format` |
| `column_separator` is not exactly one byte | 1210 / HY000 | `FILES() column_separator must be exactly one byte` |
| URL or object storage path | 1235 / 42000 | `FILES() does not support URL schemes` |
| Glob pattern | 1235 / 42000 | `FILES() does not support glob patterns` |
| `format='json'` | 1235 / 42000 | `FILES() format 'json' is not supported` |
| Arguments such as `skip_header` | 1235 / 42000 | `FILES() argument 'skip_header' is not supported` |

For other loading methods, see [导入数据](../../user-guide/data-loading.md) (Chinese only).

## 5. Tables that cannot be written

| Target table | Error code | Message |
| --- | --- | --- |
| `PRIMARY KEY` table | 1235 / 42000 | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` |
| `UNIQUE KEY` table | 1235 / 42000 | Same as above |
| Table with `PROPERTIES ("orientation"="row")` | 1235 / 42000 | Same as above |
| Table with `PROPERTIES ("orientation"="hybrid")` | 1235 / 42000 | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` |

`INSERT ... VALUES`, `INSERT ... SELECT`, and writes through `FILES()` are all subject to this restriction. Such tables can be created, but they cannot be written.

## 6. Unsupported write statements

### 6.1 UPDATE, DELETE, and INSERT OVERWRITE

| Statement | Error code | Message | Alternative |
| --- | --- | --- | --- |
| `UPDATE orders SET amount = 0` | 1235 / 42000 | `UPDATE is unsupported in M2 (phase 1–2)` | Recreate the table and load the data again |
| `DELETE FROM orders` | 1235 / 42000 | `DELETE is unsupported in M2 (phase 1 for primary-key DELETE)` | Recreate the table and load the data again; to clear the whole table, use `TRUNCATE TABLE` |
| `INSERT OVERWRITE orders SELECT ...` | 1235 / 42000 | `INSERT OVERWRITE is unsupported in M2 (late phase 1)` | Run `TRUNCATE TABLE` first, then `INSERT` or load the data |

`DELETE t2 FROM t2` and `INSERT OVERWRITE TABLE t3 SELECT ...` also return 1235 / 42000.

### 6.2 Other INSERT forms

| Statement | Error code | Message |
| --- | --- | --- |
| `INSERT INTO orders VALUES (...) ON DUPLICATE KEY UPDATE amount = 1` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) ON CONFLICT DO NOTHING` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) RETURNING id` | 1210 / HY000 | `Error during planning: Insert-returning clause not supported` |
| `INSERT INTO orders PARTITION (p1) VALUES (...)` | 1210 / HY000 | `Error during planning: Partitioned inserts not yet supported` |
| `REPLACE INTO orders VALUES (...)` | 1064 / 42000 | `sql parser error: Unsupported statement REPLACE ...` |
| `INSERT IGNORE INTO orders VALUES (...)` | 1064 / 42000 | Syntax error |
| `INSERT INTO orders SET id = 1, name = 's'` | 1064 / 42000 | Syntax error |
| `INSERT INTO orders WITH LABEL l1 VALUES (...)` | 1064 / 42000 | `sql parser error: Expected: AS, found: l1 ...` |
| `INSERT LOW_PRIORITY INTO`, `INSERT DELAYED INTO` | 1064 / 42000 | Syntax error |
| `INSERT INTO orders (id) VALUES (DEFAULT)` | 1054 / 42S22 | `Schema error: No field named "DEFAULT".` |
| `INSERT INTO orders VALUES ()` | 1064 / 42000 | Syntax error |
| `LOAD DATA LOCAL INFILE '/tmp/x.csv' INTO TABLE orders` | 1064 / 42000 | Syntax error |
| `EXPLAIN INSERT INTO ...` | 1235 / 42000 | `EXPLAIN supports SELECT in M2` |

If you need label-based idempotency, use the `label` request header of Stream Load. To load from a file, use Stream Load or `INSERT ... SELECT ... FROM FILES()`.

`INSERT INTO TABLE orders VALUES (...)` is the same as `INSERT INTO orders VALUES (...)` and succeeded in local runs.

## 7. Transaction statements

`BEGIN`, `START TRANSACTION`, `COMMIT`, and `ROLLBACK` are accepted and return success, but **each statement commits independently**. `ROLLBACK` does not undo writes that were already executed.

```sql
BEGIN;
INSERT INTO orders VALUES (3001, 'txn', 1);
ROLLBACK;
SELECT COUNT(*) FROM orders WHERE id = 3001;   -- returns 1
```

The following forms have the same meaning as the statements above and are also accepted: `BEGIN WORK`, `START TRANSACTION`, `COMMIT WORK`, `ROLLBACK WORK`, `BEGIN TRANSACTION`, `COMMIT TRANSACTION`, `COMMIT AND NO CHAIN`, `ROLLBACK AND NO CHAIN`.

The following forms return 1235 / 42000 with the message `only plain BEGIN / START TRANSACTION / COMMIT / ROLLBACK are accepted in phase 0, and each statement commits independently`:

- `START TRANSACTION READ ONLY`, `START TRANSACTION READ WRITE`
- `COMMIT AND CHAIN`, `ROLLBACK AND CHAIN`
- `SAVEPOINT s1`, `ROLLBACK TO SAVEPOINT s1`, `RELEASE SAVEPOINT s1`

`SET TRANSACTION READ ONLY` returns 1235 / 42000.

## 8. KILL

```text
KILL [CONNECTION | QUERY] connection_id
```

Use `SELECT CONNECTION_ID()` to see the connection ID of the current connection, or `SHOW PROCESSLIST` to see all connections.

- `KILL QUERY connection_id` interrupts the statement that the connection is running and does not close the connection. The interrupted statement returns 1317 / 70100 with the message `Query execution was interrupted`, and the connection can run statements afterwards.
- `KILL connection_id` and `KILL CONNECTION connection_id` interrupt the running statement and close that connection.
- If the connection ID does not exist, the statement returns 1094 / HY000 with a message such as `Unknown thread id: 99999`.
- `KILL MUTATION connection_id` returns 1235 / 42000 with the message `KILL MUTATION is not supported`.
- If the connection ID is not a number, the statement returns 1064 / 42000 with the message `expected a decimal connection id`.

## Related references

- [DDL Reference](./ddl.en.md)
- [Tables and Table Models](../../user-guide/tables.en.md)
- [导入数据](../../user-guide/data-loading.md) (Chinese only)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [兼容性差异清单](../compatibility-differences.md) (Chinese only)
- [术语表](../../glossary.md) (Chinese only)
