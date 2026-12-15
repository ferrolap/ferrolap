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
last_updated: 2026-12-15
---

# Loading Data with FILES()

> This document is for phase 0. The software has not been released. It applies to milestone M8 and describes only behavior that exists in the current code. This is a draft and does not mean that any milestone has been signed off.

## What you will learn

How to write one local CSV or Parquet file into a table with a single `INSERT ... SELECT`, and how to `SELECT` from that file without writing to a table.

## Current syntax

```sql
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv');
INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet');
```

`format` is case-insensitive. Both `path` and `format` are required; their order does not matter. You can also select rows from the file first:

```sql
SELECT column_1, column_2
FROM FILES('path'='/var/lib/ferrolap/inbox/orders.csv', 'format'='csv');
```

One `INSERT ... SELECT ... FROM FILES(...)` is one load and one commit. It uses the existing `INSERT ... SELECT` path. `INSERT ... VALUES` and `INSERT ... SELECT` that do not go through `FILES()` remain available; see [Loading Data](./data-loading.en.md).

`INSERT ... WITH LABEL` is **not provided**.

## Current parameters

`path` and `format` are required.

| Parameter | Current behavior |
| --- | --- |
| `path` | One local file. The path is checked first, then normalized (resolving `..` and symbolic links), then compared against the allowlist. |
| `format` | `csv` or `parquet`. Other values (including `json` and `ndjson`) fail. |
| `column_separator` | Only for `format='csv'`. When omitted, the separator is a tab `\t`. When set explicitly, a single literal byte, `\t`, or `\xNN` (two hex digits) each denote one byte. If the result is not exactly one byte, the call fails with the message `FILES() column_separator must be exactly one byte`. |

For `format='csv'`, the first line is data and is not skipped as a header. When there is no header, column names are `column_1`, `column_2`, and so on.

The capabilities below are **not provided**. Putting them in the statement does not ignore them: an unknown parameter returns `FILES() argument '<name>' is not supported`.

- Globs: `*`, `?`, or `[` in the SQL path return `FILES() does not support glob patterns`. This slice does not expand a directory by glob.
- URL and object-storage paths (for example `s3://` or `http://`) return `FILES() does not support URL schemes`.
- `skip_header`, `enclose`, and `escape`.
- JSON / NDJSON. `format='json'` and `format='ndjson'` return `FILES() format '<format>' is not supported`. Data-ingestion P-5 still lists JSON / NDJSON as an M6 acceptance item; this slice has not implemented them, so do not treat them as loadable yet.
- `read_json_by_line` and `INSERT ... WITH LABEL`.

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

1. Reject URLs and glob metacharacters in the SQL path text.
2. Normalize the path, resolving `..` and symbolic links.
3. The normalized file must fall inside one of the normalized allowlist directories, compared by directory boundary. `/allowed-evil` is not considered inside `/allowed`. A symbolic link that points outside the allowlist is rejected.

When the file does not exist, the message is `FILES() path not found`. When the path is a directory, the message is `FILES() path must be a file`. When it falls outside the allowlist, the message is `FILES() path is outside storage.files_allowed_dirs`.

After normalization, that single file is opened. If the file name itself contains `*`, `?`, or `[`, only that file is read; other files in the parent directory are not listed. A symbolic link with a safe name that points to such a file likewise reads only that target file.

**Reading object-storage paths, and external credentials / secrets, are not provided.**

When writing the result of `FILES()` into a table, permissions are the same as for other `INSERT` statements.

## Current limitations

- Writes target Duplicate (detail) columnar tables only. An `INSERT ... FILES()` against an unimplemented unique-key or primary-key table returns `Unsupported` (protocol error **1235 / 42000**), with the message `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`. It does not append silently as a Duplicate table.
- Keyed writes on primary-key / unique-key tables belong to a later phase.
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

Do not write the following. These statements currently fail:

```sql
-- Globs, skip_header, and JSON are not provided
SELECT * FROM FILES('path'='/var/lib/ferrolap/inbox/*.csv', 'format'='csv');
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.csv',
  'format'='csv',
  'skip_header'='1'
);
SELECT * FROM FILES(
  'path'='/var/lib/ferrolap/inbox/orders.ndjson',
  'format'='ndjson'
);
```

## Related references

- [Loading Data](./data-loading.en.md)
- [Loading Data with Stream Load](./stream-load.en.md)
- [与导入相关的 HTTP 入口](./http-interfaces.md) (Chinese only)
- [HTTP API Reference](../reference/api/http.en.md)
- [Tables and Table Models](./tables.en.md)
