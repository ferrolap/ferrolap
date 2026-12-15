---
title: Loading Data
lang: en
source: data-loading.md
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# Loading Data

> This document is for phase 0. The software has not been released. It applies to milestone M8 and describes only behavior that exists in the current code. This is a draft and does not mean that any milestone has been signed off.

Capabilities that are planned in design but are not yet available in the process are marked as “not provided” or “not provided in this milestone.” Do not treat them as released features.

## What you will learn

Which ways you can write data into Ferrolap today, and the phase-0 scope of Stream Load, `FILES()`, the related HTTP endpoints, and data compaction.

## Available now

You can write data into **Duplicate** tables that use column storage (`orientation=column`) with SQL:

- `INSERT INTO t [(columns)] VALUES ...`
- `INSERT INTO t [(columns)] SELECT ...` (from an existing table or a query result)
- `INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv'|'parquet')`: read one local file. You can also run `SELECT ... FROM FILES(...)` without writing to a table. The directory must first be listed in `storage.files_allowed_dirs`; that list defaults to empty, and an empty list rejects `FILES()`. Paths are normalized, then checked against the allowlist by directory boundary. For `format='csv'`, the default separator is a tab, and the first line is data; use `column_separator` for another single-byte separator. See [用 FILES() 从表函数导入](./files-table-function.md) (Chinese only).

Writes to primary key tables, unique key tables, or tables with a non-empty `primary_key` or `orientation=row` return `Unsupported`. Over the MySQL protocol the error code is **1235 / 42000**, with the message:

```text
phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1
```

`UPDATE`, `DELETE`, and `INSERT OVERWRITE` are not provided. `INSERT ... WITH LABEL` is **not provided**. `BEGIN` / `COMMIT` / `ROLLBACK` are accepted, but each statement still commits independently.

How to connect to the process is in [Connecting to Ferrolap](./connect.en.md).

`[storage.compaction] enabled` defaults to `false`: background automatic data compaction does not run; set it to `true` to start the background task. Manifest merge remains on by default. SQL `ADMIN COMPACT TABLE` and HTTP `POST /api/{db}/{table}/_compact` are both available, ignore `enabled`, return immediately, and do not wait for the merge to finish. When there are no files to merge, the HTTP `Status` is `OK`, `TxnId` is `null`, and `Message` is `no compaction needed`.

## Planned for this milestone; not all landed yet

The following capabilities are in the M6 P0 scope and are described in the overall design §§7 / 9 and the settled data-ingestion terms. In the table below, local single-file `FILES()`, the HTTP Stream Load CSV path, and SQL / HTTP manual compaction are already available:

| Method | Intended use | Current status |
| --- | --- | --- |
| [用 Stream Load 导入数据](./stream-load.md) (Chinese only) | `PUT /api/{db}/{table}/_stream_load`, load CSV or JSON | `ferrolapd` listens on HTTP (default 8030). After Basic authentication it runs the load and returns a JSON `LoadResponse`. When `timeout` is omitted, `http.stream_load_default_timeout` is used. Concurrency is limited by `max_concurrent_loads`. Omitting `format` is treated as CSV. When there are filtered rows and the error detail file is written successfully, the response includes a relative `ErrorURL` |
| [用 FILES() 从表函数导入](./files-table-function.md) (Chinese only) | Local single-file CSV / Parquet via `INSERT ... SELECT` or a plain `SELECT` | **Available**, but `storage.files_allowed_dirs` must be configured. That list defaults to empty, and an empty list rejects `FILES()`. `column_separator` is available and defaults to a tab. Globs, URL / object-storage paths, `skip_header` / `enclose` / `escape`, and JSON / NDJSON are not provided. JSON / NDJSON remain an M6 P-5 acceptance item and are not implemented here |
| [与导入相关的 HTTP 入口](./http-interfaces.md) (Chinese only); see also [HTTP API Reference](../reference/api/http.en.md) | `GET /api/health`, `GET /metrics` (default port 8030) | Exposed by the process. Health is a three-state JSON response; metrics include connection, query, and `stream_load` counters |
| [数据 Compaction](./compaction.md) (Chinese only) | Off by default; can be triggered manually with SQL or HTTP | The config switch is wired and defaults to off; `enabled = true` starts background automatic compaction. SQL `ADMIN COMPACT TABLE` and HTTP `POST /api/{db}/{table}/_compact` are available, return immediately, and do not wait for the merge to finish |

## Not provided in this milestone

Even if later designs mention the following, they are **not** delivered in this milestone and must not be described as released features today:

- Stream Load two-phase commit (the interface is reserved only; a request with `two_phase_commit: true` returns HTTP 200 with JSON `Status` `Fail` and `Message` `two_phase_commit is not supported in this version`, and `TwoPhaseCommit` in the response is always `"false"`)
- `FILES()` globs and object-storage paths, and external credentials / secrets
- `FILES()` JSON / NDJSON (P-5 remains an M6 acceptance item; such calls fail today)
- `FILES()` `skip_header`, `enclose`, and `escape`
- Continuous streaming ingest, `COPY INTO` / Stage, and multi-table atomic loads
- Automatic data compaction enabled by default
- Row-store compaction and primary key table compaction
- Load-history `SHOW` statements / system tables

## Related references

- [用 Stream Load 导入数据](./stream-load.md) (Chinese only)
- [用 FILES() 从表函数导入](./files-table-function.md) (Chinese only)
- [与导入相关的 HTTP 入口](./http-interfaces.md) (Chinese only)
- [数据 Compaction](./compaction.md) (Chinese only)
- [Connecting to Ferrolap](./connect.en.md)
- [Quick Start](./quick-start.en.md)
- [Creating Tables and Table Models](./tables.en.md)
- [DML Reference](../reference/sql/dml.en.md)
- [HTTP API Reference](../reference/api/http.en.md)
