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
last_updated: 2026-12-26
---

# Loading Data

> This document describes behavior that is merged on `main` and not yet released. The software has not been released. This is a draft and does not mean that any milestone has been signed off.

Capabilities that are planned in design but are not yet implemented on the current `main` are marked as **planned**. Do not treat them as released features.

## What you will learn

Which ways you can write data into Ferrolap today, and the scope of Stream Load, `FILES()`, the related HTTP endpoints, and data compaction.

## Available now

You can write data into **Duplicate** tables that use column storage (`orientation=column`), and into **PRIMARY KEY / UNIQUE KEY** tables that use row storage (`orientation=row`, the default for both). Writes to primary-key / unique-key row tables are merged on `main` and not yet released (#198, #200). Use SQL:

- `INSERT INTO t [(columns)] VALUES ...`
- `INSERT INTO t [(columns)] SELECT ...` (from an existing table or a query result)
- `INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv'|'parquet'|'json'|'ndjson')`: read one local file. You can also run `SELECT ... FROM FILES(...)` without writing to a table. The directory must first be listed in `storage.files_allowed_dirs`; that list defaults to empty, and an empty list rejects `FILES()`. Paths are normalized, then checked against the allowlist by directory boundary. For `format='csv'`, the default separator is a tab, and the first line is data unless `skip_header` is set; use `column_separator` for another single-byte separator. JSON / NDJSON (#233) and the CSV options `skip_header` / `enclose` / `escape` (#246) are merged on `main` and not yet released. See [Loading Data with FILES()](./files-table-function.en.md).

The following writes are still rejected. Over the MySQL protocol the error code is **1235 / 42000**:

- A Duplicate table with `orientation=row`: `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`.
- A primary-key / unique-key table with `orientation=column`: `column orientation with primary key / unique key table writes is not implemented`.
- `orientation=hybrid`: `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly`.

On primary-key / unique-key row tables, `UPDATE` and `DELETE` with a full primary-key equality predicate are merged on `main` and not yet released (#198). `UPDATE` supports a single equality key only; `DELETE` also supports `IN` on a single-column primary key. `UPDATE` must assign every non-primary-key column in `SET`, and cannot change a primary-key column; `UPDATE` rewrites only keys that are currently visible and does not insert a new row. `REPLACE INTO ... VALUES` inserts or replaces the whole row by primary key, and is merged on `main` and not yet released (#248); `REPLACE INTO ... SELECT` is not supported. Partial-column `UPDATE` is **pending decision** (W-5); when `SET` does not list every non-primary-key column, the statement still returns unsupported.

`INSERT INTO ... WITH LABEL` and `SHOW LOAD` have the status "Merged to main, not yet released" (#290; see section 8.4 of the [DML Reference](../reference/sql/dml.en.md)). `INSERT OVERWRITE` is **planned**. `BEGIN` / `COMMIT` / `ROLLBACK` are accepted, but each statement still commits independently.

How to connect to the process is in [Connecting to Ferrolap](./connect.en.md).

`[storage.compaction] enabled` defaults to `false`: background automatic data compaction does not run; set it to `true` to start the background task. Manifest merge remains on by default. SQL `ADMIN COMPACT TABLE` and HTTP `POST /api/{db}/{table}/_compact` are both available, ignore `enabled`, return immediately, and do not wait for the merge to finish. When there are no files to merge, the HTTP `Status` is `OK`, `TxnId` is `null`, and `Message` is `no compaction needed`.

## Load methods and current status

The table below lists the load-related entry points and their status on the current `main`:

| Method | Intended use | Current status |
| --- | --- | --- |
| [Loading Data with Stream Load](./stream-load.en.md) | `PUT /api/{db}/{table}/_stream_load`, load CSV or JSON | `ferrolapd` listens on HTTP (default 8030). After Basic authentication it runs the load and returns a JSON `LoadResponse`. When `timeout` is omitted, `http.stream_load_default_timeout` is used. Concurrency is limited by `max_concurrent_loads`. Omitting `format` is treated as CSV. When there are filtered rows and the error detail file is written successfully, the response includes a relative `ErrorURL` |
| [Loading Data with FILES()](./files-table-function.en.md) | Local single file or single `s3://` object (CSV / Parquet / JSON / NDJSON) via `INSERT ... SELECT` or a plain `SELECT` | Local files require `storage.files_allowed_dirs` (defaults to empty). `column_separator` defaults to a tab. JSON / NDJSON (#233), CSV `skip_header` / `enclose` / `escape` (#246), and `s3://` object reads with Secret credentials (#289) are "Merged to main, not yet released". Globs and other URL schemes are **planned** |
| Kafka Routine Load | `CREATE / PAUSE / RESUME / STOP / SHOW ROUTINE LOAD`, continuous CSV / JSON ingest from Kafka | "Merged to main, not yet released" (#288; see section 12 of the [DDL Reference](../reference/sql/ddl.en.md)). Default builds omit the Kafka backend (`CREATE ROUTINE LOAD` returns 1235 / 42000); enabling `ferrolap-load/kafka` links `rdkafka 0.39.0` and bundled `librdkafka` (plaintext only; Kafka credentials are not yet wired to Secret) |
| [HTTP Endpoints for Loading and Compaction](./http-interfaces.en.md); see also [HTTP API Reference](../reference/api/http.en.md) | `GET /api/health`, `GET /metrics` (default port 8030) | Exposed by the process. Health is a three-state JSON response; metrics include connection, query, and `stream_load` counters |
| [Data Compaction (Off by Default; Manual Trigger)](./compaction.en.md) | Off by default; can be triggered manually with SQL or HTTP | The config switch is wired and defaults to off; `enabled = true` starts background automatic compaction. SQL `ADMIN COMPACT TABLE` and HTTP `POST /api/{db}/{table}/_compact` are available, return immediately, and do not wait for the merge to finish |

## Planned and deferred

The following capabilities are not implemented on the current `main` and must not be described as released features:

- Stream Load two-phase commit: **deferred** (#110; the boundary between Stream Load 2PC and #110 is pending decision W-1). The interface is reserved only; a request with `two_phase_commit: true` returns HTTP 200 with JSON `Status` `Fail` and `Message` `two_phase_commit is not supported in this version`, and `TwoPhaseCommit` in the response is always `"false"`.
- `FILES()` globs and non-`s3://` URL schemes: **planned** (`s3://` and `CREATE/DROP/SHOW SECRETS` are "Merged to main, not yet released", #289; Routine Load Kafka credentials are not yet wired to Secret).
- `COPY INTO` / Stage and multi-table atomic loads: **planned** (Kafka Routine Load is "Merged to main, not yet released", #288; `SHOW LOAD` is "Merged to main, not yet released", #290).

Automatic data compaction is implemented, but it is **off by default**. Set `enabled = true`, or use the SQL / HTTP manual trigger. Compaction of row-store primary-key / unique-key tables is merged on `main` and not yet released (#204).

## Related references

- [Loading Data with Stream Load](./stream-load.en.md)
- [Loading Data with FILES()](./files-table-function.en.md)
- [HTTP Endpoints for Loading and Compaction](./http-interfaces.en.md)
- [Data Compaction (Off by Default; Manual Trigger)](./compaction.en.md)
- [Connecting to Ferrolap](./connect.en.md)
- [Quick Start](./quick-start.en.md)
- [Creating Tables and Table Models](./tables.en.md)
- [DML Reference](../reference/sql/dml.en.md)
- [HTTP API Reference](../reference/api/http.en.md)
