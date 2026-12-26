---
title: Loading Data with FILES()
lang: en
source: files-table-function.md
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# Loading Data with FILES()

> This document describes behavior that is merged on `main` and not yet released. The software has not been released. Capabilities that are not implemented and are planned are marked as **planned**. This is a draft and does not mean that any milestone has been signed off.

## What you will learn

How to write one local CSV, Parquet, JSON, or NDJSON file into a table with a single `INSERT ... SELECT`, and how to `SELECT` from that file without writing to a table.

## Current syntax

```sql
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='json');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='ndjson');
```

`format` is case-insensitive. Both `path` and `format` are required; their order does not matter. You can also select rows from the file first:

```sql
SELECT column_1, column_2
FROM FILES('path'='/var/lib/ferrolap/inbox/orders.csv', 'format'='csv');
```

One `INSERT ... SELECT ... FROM FILES(...)` is one load and one commit. It uses the existing `INSERT ... SELECT` path. `INSERT ... VALUES` and `INSERT ... SELECT` that do not go through `FILES()` remain available; see [Loading Data](./data-loading.en.md).

`INSERT INTO ... WITH LABEL` and `SHOW LOAD` have the status "Merged to main, not yet released" (#290; see section 8.4 of the [DML Reference](../reference/sql/dml.en.md)).

## Current parameters

`path` and `format` are required.

| Parameter | Current behavior |
| --- | --- |
| `path` | One local file or one `s3://bucket/key` object path (#289). Local paths are checked and normalized against the `storage.files_allowed_dirs` allowlist. |
| `format` | `csv`, `parquet`, `json`, or `ndjson`. Other values fail with `FILES() format '<format>' is not supported`. JSON / NDJSON are merged on `main` and not yet released (#233). |
| `skip_header` | CSV only. Number of leading rows to skip, with the same rule as the Stream Load header of the same name: after trimming, it must be a non-negative integer. Merged on `main` and not yet released (#246). |
| `enclose` | CSV only. Enclosing character, one byte. If it equals `column_separator`, the call fails with `FILES() enclose must differ from column_separator`. Merged on `main` and not yet released (#246). |
| `escape` | CSV only. Escape character, one byte. Merged on `main` and not yet released (#246). |
| `column_separator` | Only for `format='csv'`. When omitted, the separator is a tab `\t`. When set explicitly, a single literal byte, `\t`, or `\xNN` (two hex digits) each denote one byte. If the result is not exactly one byte, the call fails with the message `FILES() column_separator must be exactly one byte`. |
| `credential` | `s3://` paths only. References an S3 secret created with `CREATE SECRET` (status: "Merged to main, not yet released", #289). See section 11 of the [DDL Reference](../reference/sql/ddl.en.md). |
| `endpoint`, `region`, `allow_http` | `s3://` paths only. Optional overrides for the S3 endpoint, region, and plaintext HTTP allowance (#289). |

For `format='csv'` without `skip_header`, the first line is data and is not skipped as a header. When there is no header, column names are `column_1`, `column_2`, and so on. When any of `skip_header`, `enclose`, or `escape` is given, CSV is decoded with the Stream Load dialect, and every column is nullable text.

JSON / NDJSON column names are the union of object keys, in first-seen order, and every column is nullable text.

The capabilities below are **planned**. Putting them in the statement does not ignore them: an unknown parameter returns `FILES() argument '<name>' is not supported`.

- Globs: `*`, `?`, or `[` in the SQL path return `FILES() does not support glob patterns`. A directory is not expanded by glob today.
- URL schemes other than `s3://` (for example `http://`) return `FILES() does not support URL schemes` (`s3://` is "Merged to main, not yet released", #289).
- `read_json_by_line` (`INSERT INTO ... WITH LABEL` is "Merged to main, not yet released", #290).

## Paths and allowlist

Before reading, configure `storage.files_allowed_dirs` with the local directories that are allowed. The default is an empty list. When the list is empty, `FILES()` is rejected with:

```text
FILES() is disabled because storage.files_allowed_dirs is empty
```

Each entry in the setting must be a local directory path. An empty string, a URL, or an entry that contains `*`, `?`, or `[` fails process startup validation with:

```text
storage.files_allowed_dirs entries must be local directories
```

A path in the statement is handled in this order:

1. Reject URL schemes other than `s3://` and glob metacharacters in the SQL path text.
2. Normalize the path, resolving `..` and symbolic links.
3. The normalized file must fall inside one of the normalized allowlist directories, compared by directory boundary. `/allowed-evil` is not considered inside `/allowed`. A symbolic link that points outside the allowlist is rejected.

When the file does not exist, the message is `FILES() path not found`. When the path is a directory, the message is `FILES() path must be a file`. When it falls outside the allowlist, the message is `FILES() path is outside storage.files_allowed_dirs`.

After normalization, that single file is opened. If the file name itself contains `*`, `?`, or `[`, only that file is read; other files in the parent directory are not listed. A symbolic link with a safe name that points to such a file likewise reads only that target file.

Reading `s3://` object-storage paths with S3 Secret credentials (`CREATE SECRET` + `credential` argument) has the status "Merged to main, not yet released" (#289); `s3://` paths are not restricted by the local `storage.files_allowed_dirs` allowlist.

When writing the result of `FILES()` into a table, permissions are the same as for other `INSERT` statements.

## Current limitations

- Writes can target Duplicate columnar tables and primary-key / unique-key row tables. Writes to primary-key / unique-key row tables are merged on `main` and not yet released (#198, #200, #222).
- Writes to a Duplicate table with `orientation=row`, a primary-key / unique-key table with `orientation=column`, or a table with `orientation=hybrid` are rejected (protocol error **1235 / 42000**). They do not append silently as a Duplicate table.
- `INSERT ... FROM FILES()` has no separate strict session variable.
- The statement occupies both one query slot and one load slot (`max_concurrent_queries` and `max_concurrent_loads`).
- Parquet is loaded only through `FILES()`, not through Stream Load.

## Examples

Write the directory into the configuration, then start the process:

```toml
[storage]
files_allowed_dirs = ["/var/lib/ferrolap/inbox"]
```

A CSV file with no header and tab-separated columns:

```text
1001	widget	12.50
1002	gadget	3.00
```

Write `DUPLICATE KEY` explicitly so the default sort key does not include `amount DECIMAL(18, 2)`. Omitting `DUPLICATE KEY` on this column list fails with **1210 / HY000** (`column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`). See [Tables and Table Models](./tables.en.md).

```sql
CREATE TABLE orders (
  id BIGINT,
  name VARCHAR(64),
  amount DECIMAL(18, 2)
) DUPLICATE KEY (id);

INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv'
);
```

Writing the default separator explicitly has the same effect:

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv',
  'column_separator'='\t'
);
```

For a comma-separated file, set `column_separator`. `'\x2c'` is also a comma:

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders-comma.csv',
  'format'='csv',
  'column_separator'=','
);
```

Parquet:

```sql
INSERT INTO orders
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.parquet',
  'format'='parquet'
);
```

Do not write the following. This statement currently fails:

```sql
-- Globs are planned; the statement below fails
SELECT * FROM FILES('path'='/var/lib/ferrolap/inbox/*.csv', 'format'='csv');
```

## Related references

- [Loading Data](./data-loading.en.md)
- [Loading Data with Stream Load](./stream-load.en.md)
- [HTTP Endpoints for Loading and Compaction](./http-interfaces.en.md)
- [HTTP API Reference](../reference/api/http.en.md)
- [Tables and Table Models](./tables.en.md)
