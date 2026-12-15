---
title: DDL Reference
lang: en
source: ddl.md
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# DDL Reference

> This document is for phase 0. The software has not been released. It applies to milestone M8 and describes only behavior that exists in the current code.

This document lists the data definition (DDL) statements that are supported and unsupported in phase 0, and the error codes returned over the MySQL protocol when they fail. Error codes are written as "error code / SQLSTATE".

## 1. Error codes

| Error code / SQLSTATE | Meaning | Common cases |
| --- | --- | --- |
| 1064 / 42000 | Syntax error | The statement cannot be parsed, for example a table-level `COMMENT`, or one `DROP TABLE` listing several tables |
| 1210 / HY000 | Invalid argument | A sort key type that is not allowed, a `DUPLICATE KEY` that is not a prefix, duplicate columns, an invalid `BUCKETS`, an unknown property |
| 1007 / HY000 | Database exists | `CREATE DATABASE` when the database exists and `IF NOT EXISTS` is not used |
| 1050 / 42S01 | Table exists | `CREATE TABLE` when a table or view with the same name exists and `IF NOT EXISTS` is not used |
| 1049 / 42000 | Unknown database, or no database selected | `USE` with a database that does not exist; creating a table when no database is selected |
| 1146 / 42S02 | Table or view does not exist | The target of `DROP TABLE`, `TRUNCATE TABLE`, or `ALTER TABLE` does not exist and `IF EXISTS` is not used |
| 1054 / 42S22 | Column does not exist | The column of `DROP COLUMN` does not exist and `IF EXISTS` is not used; the column named in `AFTER` does not exist |
| 1105 / HY000 | Internal error | Dropping a non-empty database without `FORCE` |
| 1235 / 42000 | Unsupported | Statements or options that are not implemented |

When no database is selected, creating a table returns 1049 / 42000 with the message `no database selected`.

## 2. Databases

### CREATE DATABASE

```sql
CREATE DATABASE [IF NOT EXISTS] database_name;
```

- If the database exists and `IF NOT EXISTS` is not used, the statement returns 1007 / HY000.
- Options such as `CHARACTER SET` return 1235 / 42000.

### DROP DATABASE

```sql
DROP DATABASE [IF EXISTS] database_name [FORCE];
```

- If the database does not exist and `IF EXISTS` is not used, the statement returns 1049 / 42000.
- If the database still contains tables and `FORCE` is not used, the drop is refused with 1105 / HY000 and the message `database '<database_name>' is not empty; drop the tables first or use FORCE`. With `FORCE`, the tables in the database are dropped first, then the database.

### USE

```sql
USE database_name;
```

If the database does not exist, the statement returns 1049 / 42000.

## 3. Creating tables

```text
CREATE TABLE [IF NOT EXISTS] [database_name.]table_name (
  column_name type [NULL | NOT NULL] [COMMENT 'comment'] [, ...]
)
[DUPLICATE KEY (column_name [, ...]) | PRIMARY KEY (column_name [, ...]) | UNIQUE KEY (column_name [, ...])]
[DISTRIBUTED BY HASH (column_name [, ...]) | DISTRIBUTED BY RANDOM]
[BUCKETS count]
[PROPERTIES ("orientation" = "column" | "row" | "hybrid")]
```

- If the table exists and `IF NOT EXISTS` is not used, the statement returns 1050 / 42S01. It also returns 1050 / 42S01 if a view with the same name exists.
- If no database is selected and the table name has no database qualifier, the statement returns 1049 / 42000.
- The only supported column options are `NULL`, `NOT NULL`, and `COMMENT`. Columns are nullable by default. Other column options such as `DEFAULT` return 1235 / 42000.
- If a column name is repeated within a table (case-insensitive), the statement returns 1210 / HY000.
- A table-level `COMMENT` cannot be parsed and returns 1064 / 42000.

### 3.1 Column types

Supported: `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p, s)` (`p` from 1 to 38), `DATE`, `DATETIME`, `CHAR(n)`, `VARCHAR(n)`, `STRING`, `VARBINARY`, `JSON`.

Other types, such as `LARGEINT`, unsigned integers, and `ARRAY`, return 1210 / HY000 with a message like `column 'a' has unsupported or invalid type LARGEINT`.

### 3.2 The Duplicate model and DUPLICATE KEY

In phase 0, only Duplicate tables with column storage can be read and written.

When `DUPLICATE KEY` is omitted (and neither `PRIMARY KEY` nor `UNIQUE KEY` is written):

- The **first `min(3, number of columns)` columns** in definition order become the sort key.
- Columns whose type cannot be used as a sort key are **not skipped**, and `NOT NULL` is not added. If any of them has a type that is not allowed, `CREATE TABLE` fails with 1210 / HY000.

Types that cannot be used as a sort key: `FLOAT`, `DOUBLE`, `JSON`, `STRING`, `VARBINARY`, and `DECIMAL` with precision less than 38. `DECIMAL(38, s)` can be used.

When `DUPLICATE KEY` is written explicitly, the listed columns must be the first K columns in definition order (K ≥ 1). K can be greater than 3. Otherwise the statement returns 1210 / HY000 with the message `DUPLICATE KEY must match the first K columns in definition order`.

```sql
-- The default sort key includes amount, and DECIMAL(18,2) cannot be a sort key, so creation fails (1210)
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2));

-- With an explicit sort key, the table can be created
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

For details, see [建表与表模型](../../user-guide/tables.md).

### 3.3 PRIMARY KEY and UNIQUE KEY

`PRIMARY KEY` and `UNIQUE KEY` tables can be created, and `SHOW CREATE TABLE` reproduces the key clause that was written, but in phase 0 such tables cannot be written or queried; this returns 1235 / 42000.

Secondary `UNIQUE` constraints, and multiple key clauses on one table, return 1235 / 42000.

### 3.4 DISTRIBUTED BY and BUCKETS

- When `DISTRIBUTED BY` is omitted or `DISTRIBUTED BY RANDOM` is written, random distribution is used; `DISTRIBUTED BY HASH (column_name [, ...])` distributes rows by the specified columns.
- When `BUCKETS` is omitted, the bucket count defaults to the number of CPU cores available to the server, or 1 if that number cannot be determined.
- `BUCKETS` must be an integer from 1 to 4294967295; otherwise the statement returns 1210 / HY000.
- If a column named in `HASH` does not exist or is repeated, the statement returns 1210 / HY000.

### 3.5 PROPERTIES

- Only `orientation` is recognized, with the value `column`, `row`, or `hybrid`, case-insensitive.
- When omitted, a Duplicate table defaults to `column`, and `PRIMARY KEY` and `UNIQUE KEY` tables default to `row`.
- An unknown property name or an invalid value returns 1210 / HY000. `PROPERTIES ()` cannot be parsed and returns 1064 / 42000.
- Tables with `orientation=row` or `orientation=hybrid` can be created but cannot be read or written.

### 3.6 Unsupported CREATE TABLE clauses

| Clause | Error code |
| --- | --- |
| `AGGREGATE KEY` | 1235 / 42000 |
| `PARTITION BY` | 1235 / 42000 |
| `CREATE TABLE ... ORDER BY` | 1235 / 42000 |

## 4. Altering tables

Each supported statement changes only one column, and the target must be a base table:

```sql
ALTER TABLE [database_name.]table_name ADD [COLUMN] column_definition [FIRST | AFTER column_name];
ALTER TABLE [database_name.]table_name ADD [COLUMN] IF NOT EXISTS column_definition [FIRST | AFTER column_name];
ALTER TABLE [database_name.]table_name DROP [COLUMN] column_name;
ALTER TABLE [database_name.]table_name DROP [COLUMN] IF EXISTS column_name;
```

`ADD` / `DROP COLUMN` changes only metadata and does not rewrite existing Segments (data files). After `ADD COLUMN`, the new column reads as NULL for old rows. After `DROP COLUMN`, the dropped column is no longer visible. If a column is dropped and a column with the same name is added again, that column reads as NULL for old rows and does not return the values from before the drop.

### 4.1 ADD COLUMN

- The new column must be nullable. Omitting `NULL` is the same as writing `NULL` explicitly.
- If the new column has `NOT NULL` or any `DEFAULT`, the statement returns 1235 / 42000. `COMMENT` is allowed.
- Without a position, the new column is added at the end; `FIRST` puts it first; `AFTER column_name` puts it after the named column. If the column named in `AFTER` does not exist, the statement returns 1054 / 42S22.
- If the column already exists (case-insensitive) and `IF NOT EXISTS` is not used, the statement returns 1210 / HY000 with a message like `duplicate column 'c1'`. With `IF NOT EXISTS`, the statement succeeds and the table is unchanged.
- The type of the new column must be a type supported by CREATE TABLE.

```sql
ALTER TABLE orders ADD COLUMN note STRING COMMENT 'note';
ALTER TABLE orders ADD seq INT FIRST;
ALTER TABLE orders ADD COLUMN IF NOT EXISTS paid DATE AFTER amount;
```

### 4.2 DROP COLUMN

- A sort key column, a `HASH` distribution column, or a primary key column cannot be dropped; the statement returns 1235 / 42000 with the message `DROP COLUMN cannot remove a clustering key, HASH distribution, or primary key column`.
- If the table would have no columns left, the statement returns 1210 / HY000. In a table with only one column, that column is also the sort key, so the 1235 / 42000 error above is returned first in practice.
- If the column does not exist and `IF EXISTS` is not used, the statement returns 1054 / 42S22; with `IF EXISTS`, the statement succeeds and the table is unchanged.
- `CASCADE` or `RESTRICT` returns 1235 / 42000.

### 4.3 Other ALTER TABLE forms

The following forms return 1235 / 42000:

- Multiple operations in one statement, or one `DROP` listing several column names.
- `ALTER TABLE IF EXISTS`.
- Other forms such as rename, column type change, sort key change, and distribution change.
- `ADD` / `DROP COLUMN` on a view.

Partition and index forms of `ALTER TABLE` are currently not recognized as unsupported statements. They do not return 1235 / 42000 and fail under other rules instead:

- `ALTER TABLE t ADD PARTITION p1 VALUES LESS THAN (10)` is treated as `ADD COLUMN` and returns 1210 / HY000 with the message `column 'PARTITION' has unsupported or invalid type p1`.
- `ALTER TABLE t ADD INDEX idx (a)` is likewise treated as `ADD COLUMN` and returns 1210 / HY000 with the message `column 'INDEX' has unsupported or invalid type idx(a)`.
- `ALTER TABLE t DROP PARTITION p1` returns 1064 / 42000 (syntax error) with the message `sql parser error: Expected: end of statement, found: p1 at Line: 1, Column: 30`.

If the table does not exist, the statement returns 1146 / 42S02.

## 5. Truncating and dropping tables

```sql
TRUNCATE TABLE [IF EXISTS] [database_name.]table_name;
DROP TABLE [IF EXISTS] [database_name.]table_name;
```

- `TRUNCATE TABLE` removes the data and keeps the table definition.
- If the table does not exist and `IF EXISTS` is not used, the statement returns 1146 / 42S02.
- One `DROP TABLE` listing several tables cannot be parsed and returns 1064 / 42000. Multi-table `TRUNCATE` returns 1235 / 42000. `TRUNCATE ... PARTITION` returns 1235 / 42000.
- `DROP TABLE` on a view returns 1146 / 42S02.

## 6. Views

```sql
CREATE [OR REPLACE] VIEW [database_name.]view_name [(column_name [, ...])] AS query;
CREATE VIEW IF NOT EXISTS [database_name.]view_name [(column_name [, ...])] AS query;
DROP VIEW [IF EXISTS] [database_name.]view_name;
```

- **Views are kept only in process memory and no longer exist after `ferrolapd` restarts.**
- A view and a table cannot have the same name.
- If the target of `DROP VIEW` does not exist and `IF EXISTS` is not used, the statement returns 1146 / 42S02; if the target is a table, it returns 1210 / HY000.
- `SHOW TABLES` does not list views. `DESC` and `SHOW CREATE TABLE` on a view return 1146 / 42S02. `SHOW CREATE VIEW` returns 1235 / 42000.
- `OR REPLACE` and `IF NOT EXISTS` cannot be used together; otherwise the statement returns 1210 / HY000. Other view options are not accepted and return 1235 / 42000 or a parse error 1064 / 42000.

## 7. SHOW and DESC

`SHOW DATABASES`, `SHOW TABLES [FROM database_name]`, `SHOW CREATE TABLE`, `SHOW [FULL] COLUMNS`, `DESC` / `DESCRIBE`, `SHOW VARIABLES`, `SHOW PROCESSLIST`, `SHOW TABLE STATUS`, and `SHOW WARNINGS` are supported. `SHOW FULL TABLES` also lists the object type.

## 8. Other unsupported DDL

| Statement | Error code |
| --- | --- |
| `CREATE INDEX` | 1235 / 42000 |
| `CREATE UNIQUE INDEX` | 1235 / 42000 |
| `CREATE MATERIALIZED VIEW` | 1235 / 42000 |
| `CREATE DYNAMIC TABLE` | 1235 / 42000 |
| `CREATE EXTERNAL CATALOG` | 1235 / 42000 |
| User and privilege statements such as `CREATE USER` and `GRANT` | 1235 / 42000 |

## Related references

- [建表与表模型](../../user-guide/tables.md)
- [兼容性与已知限制](../compatibility.md)
- [兼容性差异清单](../compatibility-differences.md) (Chinese only)
- [术语表](../../glossary.md)
