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
last_updated: 2026-12-26
---

# DML Reference

> The capabilities described in this document have the status "Merged to main, not yet released", unless stated otherwise. It describes only behavior that exists in the code on main.

This document lists the data manipulation statements (DML) that are supported and unsupported on main, together with transaction statements and `KILL`, and gives the error codes returned over the MySQL protocol when they fail. Error codes are written as "error code / SQLSTATE".

Data can be written to **Duplicate, column-oriented (`orientation=column`)** tables and to **Primary Key / Unique Key row-store tables** (`PRIMARY KEY` or `UNIQUE KEY`, `orientation=row`). Primary Key / Unique Key row-store tables also support primary-key `UPDATE`, `DELETE`, and `REPLACE INTO`; see sections 6 and 7. `INSERT OVERWRITE` is not supported.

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
| 1064 / 42000 | Syntax error | The statement cannot be parsed, for example `INSERT IGNORE`, `INSERT INTO t SET ...`, `LOAD DATA LOCAL INFILE` |
| 1210 / HY000 | Invalid argument | The number of values does not match the number of columns, the same column is listed twice, a `NOT NULL` column has no value, some unsupported `INSERT` clauses, `FILES()` path or argument problems |
| 1049 / 42000 | Database does not exist, or no database selected | Writing to a table without a database name when no database is selected; the database named in the write does not exist |
| 1146 / 42S02 | Table does not exist | The target table does not exist; the target is a view |
| 1054 / 42S22 | Column does not exist | A column in the column list does not exist |
| 1105 / HY000 | Internal error | A value cannot be converted to the column type |
| 1235 / 42000 | Unsupported | `INSERT OVERWRITE`, `UPDATE` / `DELETE` / `REPLACE INTO` that do not meet the requirements, writing to an unsupported table model, and so on |
| 1062 / 23000 | Duplicate primary or unique key | `INSERT` of an existing key into a Primary Key / Unique Key row-store table |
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

- `FILES()` reads only local files, in `csv`, `parquet`, `json`, or `ndjson` format (case-insensitive). `jsonl` is not supported. The directory that contains the file must be listed in the configuration option `storage.files_allowed_dirs`. This list is empty by default, and `FILES()` is rejected while it is empty.
- With `format='csv'`, the default separator is a tab, and the first line is data.
- The result columns of CSV are named `column_1`, `column_2`, and so on.
- `format='json'` reads one JSON object or an array of JSON objects; `format='ndjson'` reads one JSON object per line. The result column names are the keys of the JSON objects, in order of first appearance; a key missing from a row is read as NULL. JSON / NDJSON have the status "Merged to main, not yet released" (#233).
- CSV can additionally specify `skip_header`, `enclose`, and `escape` (status: "Merged to main, not yet released", #246):
  - `skip_header` skips that many lines at the start of the file. It must be a non-negative integer and defaults to 0.
  - `enclose` sets the field enclosing character, and `escape` sets the escape character. Each must be exactly one byte; the escapes `\t`, `\n`, `\r`, `\\`, and `\xNN` are supported.
  - When none of these three arguments is given, the original default CSV reading is used, which treats the double quote as the quote character by default. When any one of them is given (including `skip_header='0'`), the file is parsed with the CSV dialect instead; in that case, if `enclose` is not specified, a double quote is an ordinary character.
  - If `enclose` is the same as the field separator, the statement returns 1210 / HY000 with the message `FILES() enclose must differ from column_separator`.
  - `skip_header`, `enclose`, `escape`, and `column_separator` can be used only with `format='csv'`; with any other format they return 1235 / 42000.

```sql
INSERT INTO orders SELECT * FROM FILES('path'='/tmp/ferrolap-dml/orders.csv', 'format'='csv', 'skip_header'='1', 'enclose'='"');
SELECT * FROM FILES('path'='/tmp/ferrolap-dml/orders.ndjson', 'format'='ndjson');
```

After `/tmp/ferrolap-dml` was added to `storage.files_allowed_dirs`, the `INSERT` above succeeded and wrote 2 rows; the second statement, the `SELECT`, only reads the file and writes nothing.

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
| An unsupported format, such as `format='jsonl'` | 1235 / 42000 | `FILES() format 'jsonl' is not supported` |
| An unsupported argument, such as `skip_lines` | 1235 / 42000 | `FILES() argument 'skip_lines' is not supported` |
| `skip_header` is not a non-negative integer | 1210 / HY000 | `FILES() skip_header must be a non-negative integer` |
| `enclose` or `escape` is not exactly one byte | 1210 / HY000 | `FILES() enclose must be exactly one byte` |

For other loading methods, see [Loading Data](../../user-guide/data-loading.en.md).

## 5. Primary key tables, unique key tables, and tables that cannot be written

`PRIMARY KEY` and `UNIQUE KEY` row-store tables (`orientation` omitted or set to `orientation=row`) can be written; the status is "Merged to main, not yet released" (#198, #200). An `INSERT` of an existing primary or unique key into such a table fails and returns 1062 / 23000 with the message `Duplicate entry for key`; when the same statement contains a duplicate key, the message is `Duplicate entry for key within the same statement`. To overwrite an existing key, use `REPLACE INTO`; see section 6.

The following tables can be created but cannot be written:

| Target table | Error code | Message |
| --- | --- | --- |
| `PRIMARY KEY` or `UNIQUE KEY` table with an explicit `PROPERTIES ("orientation"="column")` | 1235 / 42000 | `column orientation with primary key / unique key table writes is not implemented` |
| Duplicate table with `PROPERTIES ("orientation"="row")` | 1235 / 42000 | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` |
| Table with `PROPERTIES ("orientation"="hybrid")` | 1235 / 42000 | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` |

`INSERT ... VALUES`, `INSERT ... SELECT`, and writes through `FILES()` are all subject to this restriction. Tables in an external Catalog are read-only; `INSERT` into an external table returns 1235 / 42000; see section 9 of the [DDL Reference](./ddl.en.md).

## 6. REPLACE INTO

Status: "Merged to main, not yet released" (#248).

```sql
REPLACE INTO [database_name.]table_name [(column_name [, ...])] VALUES (value [, ...]) [, (value [, ...]) ...];
```

`REPLACE INTO` is a true primary-key UPSERT: if the primary key already exists, the whole row is overwritten; if it does not exist, the row is inserted.

- Only Primary Key / Unique Key row-store tables (`PRIMARY KEY` or `UNIQUE KEY`, `orientation=row`) are supported. On any other table, the statement returns 1235 / 42000 with the message `UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table` or `UPDATE/DELETE/REPLACE by primary key requires orientation=row`.
- `INTO` is required, and only `VALUES` is supported. `REPLACE INTO ... SELECT` returns 1235 / 42000 with the message `REPLACE INTO ... SELECT is unsupported in this slice`. `REPLACE table_name ...` without `INTO` cannot be parsed and returns 1064 / 42000.
- `VALUES` accepts literals only (integers, decimals, strings, hex `X'...'`, booleans, and NULL) across all table column types (#280, fixing #268), following the same cast and range rules as `INSERT`. Out-of-range or incompatible literals return 1210 / HY000. The error code differs from `INSERT`: the same invalid literal returns 1105 / HY000 in `INSERT`, with a message that often contains `Cast error` (for example `Cannot cast string 'abc' to value of Int64 type`); in `REPLACE INTO`, `UPDATE`, and `DELETE` it returns 1210 / HY000 with a message like `cannot convert literal to column type Int32: Cast error: Cannot cast string 'abc' to value of Int32 type`, or `integer literal 2147483648 does not fit INT` when an integer is out of the `INT` range.
- A unary minus before a non-numeric literal (such as `-'1'` or `-TRUE`) returns 1210 / HY000 with the message `Unary operator '-' only supports signed numeric, interval and timestamp types` (#292, fixing #286).
- When the column list is omitted, each row gives every column in column definition order. When a column list is given, it must list every primary-key column; other nullable columns that are not listed are written as NULL.
- When the same primary key appears more than once in one statement, the last row is kept.
- On success, the statement returns the number of rows written. A primary key repeated within the same statement is counted once.

```sql
CREATE TABLE pk_orders (id INT NOT NULL, label VARCHAR(20), amount BIGINT) PRIMARY KEY (id) PROPERTIES ('orientation'='row');
REPLACE INTO pk_orders VALUES (1, 'a', 10), (2, 'b', 20);
REPLACE INTO pk_orders VALUES (1, 'a2', 11);   -- overwrites the whole row with id = 1
```

| Case | Error code | Message |
| --- | --- | --- |
| The number of values in a row does not match the number of columns | 1210 / HY000 | `REPLACE INTO expected 3 value(s) per row, got 2` |
| A column in the column list does not exist | 1054 / 42S22 | `REPLACE INTO column 'nope' not found` |
| The same column appears more than once in the column list | 1210 / HY000 | `duplicate REPLACE INTO column 'id'` |
| The column list does not list a primary-key column | 1210 / HY000 | `REPLACE INTO requires primary-key column 'id'` |
| A `NOT NULL` column has no value | 1210 / HY000 | `REPLACE INTO requires a value for NOT NULL column '...'` |
| A value is not a literal | 1210 / HY000 | `REPLACE INTO VALUES supports literals only` |
| A unary minus appears before a non-numeric literal (such as `-'1'` or `-TRUE`) | 1210 / HY000 | `Unary operator '-' only supports signed numeric, interval and timestamp types` |
| A literal is out of range or cannot be converted to the column type | 1210 / HY000 | `cannot convert literal to column type ...` or `integer literal ... does not fit INT` |

## 7. UPDATE and DELETE

Status: "Merged to main, not yet released" (#198).

```sql
UPDATE [database_name.]table_name SET column_name = literal [, ...] WHERE primary_key_predicate;
DELETE FROM [database_name.]table_name WHERE primary_key_predicate;
```

`UPDATE` and `DELETE` support only Primary Key / Unique Key row-store tables, and can locate rows only by primary key.

- If the target table is not a `PRIMARY KEY` or `UNIQUE KEY` table with `orientation=row`, the statement returns 1235 / 42000 with the message `UPDATE/DELETE/REPLACE requires a PRIMARY KEY or UNIQUE KEY table` or `UPDATE/DELETE/REPLACE by primary key requires orientation=row`. `UPDATE` and `DELETE` on a Duplicate table therefore return 1235 / 42000.
- `WHERE` must be a complete primary-key predicate: every primary-key column has an equality comparison with a literal, and the conditions are joined with `AND`; a single-column primary key can also be written as `primary_key_column IN (literal [, ...])`, but `IN` applies only to `DELETE`; `UPDATE` supports only a single complete primary-key equality condition, see section 7.1. Any other predicate returns 1235 / 42000 with the message `UPDATE/DELETE requires a complete primary-key equality or IN predicate`.
- Without `WHERE`, the statement returns 1235 / 42000 with the message `UPDATE requires a WHERE primary-key predicate` or `DELETE requires a WHERE primary-key predicate`.
- Forms with `JOIN`, a subquery, `LIMIT`, `ORDER BY`, or `RETURNING` return 1235 / 42000.
- When the primary-key predicate contains NULL (such as `id = NULL` or `id IN (NULL)`), no row matches; the statement succeeds and affects 0 rows.
- `UPDATE` and `DELETE` support literals for all column types (integers, decimals, strings, hex `X'...'`, booleans, and NULL; #280, fixing #268), following the same cast and range rules as `INSERT`. Out-of-range or incompatible literals return 1210 / HY000, unlike the 1105 / HY000 of `INSERT` (see section 6); a unary minus before a non-numeric literal (such as `-'1'` or `-TRUE`) also returns 1210 / HY000 with the message `Unary operator '-' only supports signed numeric, interval and timestamp types` (#292, fixing #286).
- When the primary key does not exist or has been deleted, the statement succeeds and affects 0 rows. Because `SET` literal validation runs before primary-key lookup, an invalid or out-of-range literal in `SET` still returns 1210 / HY000 even when the primary key does not exist. When the primary-key predicate matches no key (such as `id = NULL`), the statement returns immediately with 0 rows affected.
- On success, the statement returns the number of affected rows.

### 7.1 UPDATE

- `SET` must list every non-primary-key column, and every value must be a literal.
- When a `SET` value is not a literal (such as a column reference or arithmetic expression), the statement returns 1235 / 42000 with the message `UPDATE SET currently supports literals only`. Decimal literals (such as `1.5`) are supported (#280).
- `SET` cannot change a primary-key column; otherwise the statement returns 1235 / 42000 with a message like `UPDATE SET on primary-key column 'id' is unsupported`.
- `UPDATE` changes only rows that are currently visible; it does not insert new rows.
- `UPDATE` currently supports a single equality key; when a single-column primary key is written as `WHERE primary_key_column IN (...)` and the `IN` list, after removing duplicates and NULLs, contains more than one key, the statement returns 1235 / 42000 with the message `UPDATE by primary key currently supports a single equality key`. If exactly one key remains after removing duplicates and NULLs (such as `IN (1, 1)` or `IN (1, NULL)`), the statement uses that one key; if no key remains (such as `IN (NULL)`), the statement succeeds and affects 0 rows.
- **Partial-column `UPDATE`: status "Pending decision" (W-5, whether partial-column `UPDATE` is included in phase 1).** A `SET` that lists every non-primary-key column is merged; a `SET` that does not list every non-primary-key column returns 1235 / 42000 with a message like `UPDATE must assign column 'amount'; phase 1 literal SET only covers assigned columns and primary key`.

```sql
UPDATE pk_orders SET label = 'ax', amount = 325 WHERE id = 1;
DELETE FROM pk_orders WHERE id = 2;
DELETE FROM pk_orders WHERE id IN (3, 4);
```

## 8. Unsupported write statements

### 8.1 INSERT OVERWRITE

| Statement | Error code | Message | Alternative |
| --- | --- | --- | --- |
| `INSERT OVERWRITE orders SELECT ...` | 1235 / 42000 | `INSERT OVERWRITE is unsupported in M2 (late phase 1)` | Run `TRUNCATE TABLE` first, then `INSERT` or load the data |

`INSERT OVERWRITE TABLE t3 SELECT ...` also returns 1235 / 42000.

### 8.2 Unsupported UPDATE and DELETE forms

See section 7. `DELETE t2 FROM t2` returns 1235 / 42000.

### 8.3 Other INSERT forms

| Statement | Error code | Message |
| --- | --- | --- |
| `INSERT INTO orders VALUES (...) ON DUPLICATE KEY UPDATE amount = 1` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) ON CONFLICT DO NOTHING` | 1210 / HY000 | `Error during planning: Insert-on clause not supported` |
| `INSERT INTO orders VALUES (...) RETURNING id` | 1210 / HY000 | `Error during planning: Insert-returning clause not supported` |
| `INSERT INTO orders PARTITION (p1) VALUES (...)` | 1210 / HY000 | `Error during planning: Partitioned inserts not yet supported` |
| `REPLACE orders VALUES (...)` (without `INTO`) | 1064 / 42000 | Syntax error |
| `INSERT IGNORE INTO orders VALUES (...)` | 1064 / 42000 | Syntax error |
| `INSERT INTO orders SET id = 1, name = 's'` | 1064 / 42000 | Syntax error |
| `INSERT LOW_PRIORITY INTO`, `INSERT DELAYED INTO` | 1064 / 42000 | Syntax error |
| `INSERT INTO orders (id) VALUES (DEFAULT)` | 1054 / 42S22 | `Schema error: No field named "DEFAULT".` |
| `INSERT INTO orders VALUES ()` | 1064 / 42000 | Syntax error |
| `LOAD DATA LOCAL INFILE '/tmp/x.csv' INTO TABLE orders` | 1064 / 42000 | Syntax error |
| `EXPLAIN INSERT INTO ...` | 1235 / 42000 | `EXPLAIN supports SELECT in M2` |

If you need label-based idempotency, use `INSERT INTO ... WITH LABEL` (see section 8.4) or the `label` request header of Stream Load. To load from a file, use Stream Load or `INSERT ... SELECT ... FROM FILES()`.

### 8.4 INSERT INTO ... WITH LABEL and SHOW LOAD

Status: "Merged to main, not yet released" (#290).

```sql
INSERT INTO [database_name.]table_name WITH LABEL label_name [(column_name [, ...])] VALUES (...);
INSERT INTO [database_name.]table_name WITH LABEL label_name [(column_name [, ...])] SELECT ...;
SHOW LOAD [FROM database_name] [WHERE LABEL = 'label_name'];
```

- `WITH LABEL` provides idempotent writes scoped per database: the same label can be used independently in different databases. Within the same database, if an existing transaction holds the label and its state is `PREPARE`, `PREPARED`, or `VISIBLE`, reusing it returns 1105 / HY000 with a message like `label 'batch_001' already used by txn 12 (VISIBLE)`, without writing duplicate data; if the transaction holding the label was aborted (`ABORTED`), the label can be used again. The label may be an identifier or a single-quoted string (for example, `'batch-002.v1'`).
- Label rules: a label must not be empty, is at most 128 bytes long, and may contain only ASCII letters, digits, `_`, `-`, and `.`. Otherwise the statement returns 1210 / HY000 with the message `INSERT label must not be empty`, `INSERT label exceeds maximum length of 128 bytes`, or `INSERT label may contain only ASCII letters, digits, '_', '-', and '.'`, respectively.
- `SHOW LOAD` returns recent load transactions for the current or specified database (up to 200 rows across `INSERT`, `StreamLoad`, and `FILES()`) with 7 fixed columns: `TxnId`, `Label`, `State`, `Kind`, `TableId`, `Message`, and `CreatedAtMs`.

`INSERT INTO TABLE orders VALUES (...)` is the same as `INSERT INTO orders VALUES (...)` and succeeded in local runs.

## 9. Transaction statements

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

## 10. KILL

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
- [Loading Data](../../user-guide/data-loading.en.md)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [Compatibility Differences](../compatibility-differences.en.md)
- [术语表](../../glossary.md) (Chinese only)
