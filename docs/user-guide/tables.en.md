---
title: Creating Tables and Table Models
lang: en
source: tables.md
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Creating Tables and Table Models

> This document describes behavior that is merged on `main` and not yet released. The software has not been released.

This document describes the Duplicate model, primary-key / unique-key row tables, and the syntax and default rules of `DUPLICATE KEY`, `DISTRIBUTED BY`, and `PROPERTIES` in `CREATE TABLE`. To start `ferrolapd` and connect, see [Quick Start](./quick-start.en.md).

## What you will learn

- Which kinds of tables can be written and queried on the current `main`.
- How to write `DUPLICATE KEY` correctly, so that table creation does not fail because the default sort key includes an unsupported type.
- The default distribution and bucket count of `DISTRIBUTED BY`, and the values of `orientation` in `PROPERTIES`.

## 1. The Duplicate model

The current `main` can write and query **Duplicate** tables that use column storage (`orientation=column`), and **PRIMARY KEY / UNIQUE KEY** tables that use row storage (`orientation=row`). Reads and writes of primary-key / unique-key row tables are merged on `main` and not yet released (#198, #200). A Duplicate table keeps every row that is written; identical rows are not merged or deduplicated.

The sort key of a Duplicate table is specified by `DUPLICATE KEY`, or determined by the default rules when it is omitted. See section 3.

Other combinations can be created, but cannot be written or queried today:

| CREATE TABLE form | Create | Write | Query |
| --- | --- | --- | --- |
| Duplicate table, `orientation=column` (default) | Yes | Yes | Yes |
| `PRIMARY KEY (...)` | Yes, `orientation=row` by default | Yes | Yes |
| `UNIQUE KEY (...)` | Yes, `orientation=row` by default | Yes | Yes |
| Duplicate table, `PROPERTIES ("orientation"="row")` | Yes | Returns 1235 / 42000 | Returns 1235 / 42000 |
| Primary-key / unique-key table, `PROPERTIES ("orientation"="column")` | Yes | Returns 1235 / 42000 | Returns 1235 / 42000 |
| `PROPERTIES ("orientation"="hybrid")` | Yes | Returns 1235 / 42000 | Returns 1235 / 42000 |

When a write is rejected, a Duplicate table with `orientation=row` returns `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`; a primary-key / unique-key table with `orientation=column` returns `column orientation with primary key / unique key table writes is not implemented`. When a query is rejected, a Duplicate table with `orientation=row` returns `this table model is not implemented for queries`; a primary-key / unique-key table with `orientation=column` returns `column orientation with primary key / unique key tables is not implemented`. For `orientation=hybrid`, the message is `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly`.

`AGGREGATE KEY` and `PARTITION BY` return 1235 / 42000 when the table is created.

## 2. CREATE TABLE syntax

```text
CREATE TABLE [IF NOT EXISTS] table_name (
  column_name type [NULL | NOT NULL] [COMMENT 'comment'] [, ...]
)
[DUPLICATE KEY (column_name [, ...])]
[DISTRIBUTED BY HASH (column_name [, ...]) | DISTRIBUTED BY RANDOM]
[BUCKETS count]
[PROPERTIES ("orientation" = "column" | "row" | "hybrid")]
```

- The table name can be written as `database.table`; without a database name, the current database is used. If no database is selected, the statement returns `no database selected`.
- The only supported column options are `NULL`, `NOT NULL`, and `COMMENT`. Columns are nullable by default. Other column options such as `DEFAULT` return an unsupported error.
- A table-level `COMMENT` is not supported.

### Column types

Column types supported now: `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p, s)` (`p` from 1 to 38), `DATE`, `DATETIME`, `CHAR(n)`, `VARCHAR(n)`, `STRING`, `VARBINARY`, `JSON`.

## 3. DUPLICATE KEY and the default sort key

### 3.1 Default rules when DUPLICATE KEY is omitted

When `DUPLICATE KEY` is omitted (and neither `PRIMARY KEY` nor `UNIQUE KEY` is written):

- The **first `min(3, number of columns)` columns** in definition order become the sort key. If the table has only 1 or 2 columns, all columns are used.
- Columns whose type cannot be used as a sort key are **not skipped**, and `NOT NULL` is not added automatically. If any of the first `min(3, number of columns)` columns has a type that is not allowed, `CREATE TABLE` fails with 1210 / HY000.

Types that cannot be used as a sort key:

| Type | Usable as a sort key |
| --- | --- |
| `FLOAT`, `DOUBLE`, `JSON`, `STRING` (including `TEXT`), `VARBINARY` | No |
| `DECIMAL(p, s)` | Only when `p = 38`; not when `p` is less than 38 |
| `BOOLEAN`, `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `DATE`, `DATETIME`, `CHAR`, `VARCHAR` | Yes |

For example, the following table has 3 columns, so the default sort key is `id`, `name`, `amount`. `amount` is `DECIMAL(18, 2)`, whose precision is not 38, so table creation fails:

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
);
```

```text
ERROR 1210 (HY000): column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY
```

To fix this, write `DUPLICATE KEY` explicitly and list only the leading columns whose types are allowed; see 3.2. You can also move columns that cannot be used as a sort key to the fourth position or later, because the default rules look only at the first 3 columns:

```sql
CREATE TABLE k_default4 (a INT, b INT, c INT, d DECIMAL(10, 2));
SHOW CREATE TABLE k_default4;
```

```text
CREATE TABLE `k_default4` (
  `a` INT,
  `b` INT,
  `c` INT,
  `d` DECIMAL(10,2)
)
DUPLICATE KEY (`a`, `b`, `c`)
DISTRIBUTED BY RANDOM BUCKETS 8
PROPERTIES ("orientation"="column")
```

`BUCKETS 8` is the default on this machine and depends on the number of CPU cores; see section 4.

### 3.2 Writing DUPLICATE KEY explicitly

- The listed columns must be the **first K columns** in definition order (K is at least 1). K can be greater than 3.
- A wrong order, a list that starts at a later column, or an empty list fails. For example, `CREATE TABLE t (a INT, b INT) DUPLICATE KEY (b)` returns `DUPLICATE KEY must match the first K columns in definition order`.
- Every listed column must have a type that is allowed as a sort key.

The `orders` table that failed above can be created by specifying `DUPLICATE KEY (id)` explicitly:

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id);
```

You can also list the first two columns:

```sql
CREATE TABLE orders2 (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id, name);
```

To use more than 3 columns as the sort key, list them explicitly:

```sql
CREATE TABLE k_explicit4 (a INT, b VARCHAR(8), c DATE, d INT, e STRING)
DUPLICATE KEY (a, b, c, d);
```

## 4. DISTRIBUTED BY and buckets

The data of a table is distributed across buckets.

- When `DISTRIBUTED BY` is omitted, or `DISTRIBUTED BY RANDOM` is written, random distribution is used.
- `DISTRIBUTED BY HASH (column_name [, ...])` distributes rows by the hash of the specified columns. The columns must exist and must not be repeated.
- When `BUCKETS` is omitted, the bucket count defaults to the **number of CPU cores available to the server**, or 1 if that number cannot be determined. The same CREATE TABLE statement can therefore get different default bucket counts on different machines.
- `BUCKETS` can be written on its own or after `DISTRIBUTED BY`. The count must be an integer from 1 to 4294967295; otherwise the statement returns `BUCKETS must be a positive 32-bit integer`.

```sql
CREATE TABLE d_hash (a INT, b INT) DISTRIBUTED BY HASH (b, a) BUCKETS 4;
SHOW CREATE TABLE d_hash;
```

```text
CREATE TABLE `d_hash` (
  `a` INT,
  `b` INT
)
DUPLICATE KEY (`a`, `b`)
DISTRIBUTED BY HASH (`b`, `a`) BUCKETS 4
PROPERTIES ("orientation"="column")
```

When only `BUCKETS` is written, the distribution is still random:

```sql
CREATE TABLE d_buckets (a INT) BUCKETS 3;
```

## 5. PROPERTIES

`PROPERTIES` recognizes only one property, `orientation`. Its value is case-insensitive:

| Value | Meaning | Reads and writes now |
| --- | --- | --- |
| `"column"` | Column storage | A Duplicate table can be written and queried; a primary-key / unique-key table cannot |
| `"row"` | Row storage | A primary-key / unique-key table can be written and queried; a Duplicate table cannot |
| `"hybrid"` | Hybrid row and column storage | Cannot be written or queried |

- When `PROPERTIES` is omitted, a Duplicate table defaults to `column`; `PRIMARY KEY` and `UNIQUE KEY` tables default to `row`.
- Any other property name returns `unknown table property '<name>'`.
- Property names and values must be quoted, with either single or double quotes.

```sql
CREATE TABLE p_col (a INT) PROPERTIES ("orientation" = "column");
```

`SHOW CREATE TABLE` always prints `PROPERTIES ("orientation"=...)` with the value the table actually uses.

## 6. Viewing tables

```sql
SHOW TABLES;
DESC orders;
SHOW CREATE TABLE orders;
```

`DESC` (as well as `DESCRIBE` and `SHOW [FULL] COLUMNS`) lists column names, types, nullability, and other details. Sort key columns show `MUL` in the `Key` column.

## 7. Changing and dropping tables

- `ALTER TABLE` supports `ADD [COLUMN]` and `DROP [COLUMN]` (optionally with `IF NOT EXISTS` / `IF EXISTS`, and `FIRST` / `AFTER`), and changes only metadata. Other `ALTER TABLE` operations return an unsupported error.
- `TRUNCATE TABLE table_name` removes all data from the table and keeps the table definition.
- `DROP TABLE [IF EXISTS] table_name` drops the table.

## FAQ

- **Creating a table fails with `... cannot be used in DUPLICATE KEY`:** One of the leading columns of the default sort key has a type that cannot be used as a sort key. Write `DUPLICATE KEY` explicitly and list only the leading columns whose types are allowed, or reorder the columns so that such columns come after the third column.
- **Creating a table fails with `DUPLICATE KEY must match the first K columns in definition order`:** The explicitly listed sort key is not the first K columns in definition order.
- **Creating a table fails with `no database selected`:** Run `USE database_name` first, or write `database.table`.
- **A write or query returns 1235:** The table is neither a Duplicate column-storage table nor a primary-key / unique-key row-storage table. See the table in section 1.

## Related references

- [Quick Start](./quick-start.en.md)
- [Loading Data](./data-loading.en.md)
- [Glossary](../glossary.md) (Chinese only)
