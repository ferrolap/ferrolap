---
title: HTTP Endpoints for Loading and Compaction
lang: en
source: http-interfaces.md
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# HTTP Endpoints for Loading and Compaction

> This document describes behavior that is merged on `main` and not yet released. The software has not been released. This is a draft and does not mean that any milestone has been signed off.

This page lists only the HTTP paths users need for loading and Compaction after `ferrolapd --config` starts, and the behavior those paths show today. It does not enumerate internal implementation details.

`ferrolapd --config` listens on HTTP. `http.enabled` defaults to true and `http.port` defaults to **8030**; both are part of `HttpConfig` and take effect at startup. When `http.enabled = false`, HTTP is not bound. MySQL still listens according to `mysql.enabled` (default true) on `mysql.port` (default **9030**). The process keeps running and shuts down on SIGTERM / SIGINT.

## Liveness: `GET /api/health`

There is only this one health path; liveness and readiness are not split. No authentication. The response is `application/json`. `live` is always `true` when the endpoint can answer. `ready` is `true` only when `status` is `ok`. The HTTP status code follows the three states below:

| `status` | HTTP | When it appears |
| --- | --- | --- |
| `starting` | 503 | MetaStore is not open yet, or MySQL is enabled but its port is not listening yet |
| `shutting_down` | 503 | The process is shutting down |
| `ok` | 200 | MetaStore is open and not closed, and MySQL is disabled or already listening |

Other fields: `checks.metastore` (`starting` / `open` / `closed`), `checks.listeners.http` (`listening` when the endpoint can answer), `checks.listeners.mysql` (`listening` / `not_listening` / `disabled`), and `checks.shutting_down`. HTTP can answer before MetaStore opens, so a start-up probe may see 503 `starting` first.

`POST` / `PUT` on this path return **405** with `Allow: GET,HEAD`.

```bash
curl -i "http://127.0.0.1:8030/api/health"
```

Ready body shape:

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

## Metrics: `GET /metrics`

Prometheus text. Scraping does not load Snapshots just to fill metrics. There are no `process_*` series and no `ferrolap_build_info`.

Storage series names and meanings are unchanged:

| Series | Meaning (brief) |
| --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` / `_entries` / `_capacity` | Snapshot cache |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` / `_entries` / `_used_bytes` / `_capacity_bytes` | Parquet metadata cache |
| `ferrolap_staging_gc_scanned_total` / `_deleted_total` / `_retained_total` / `_failed_total` / `_rounds_skipped_total` / `_last_run_timestamp_seconds` | Staging GC |
| `ferrolap_table_files` / `ferrolap_table_manifests` | Per-table current file and Manifest counts (table-header ops gauges) |
| `ferrolap_gc_retained_snapshots` / `_live_manifests` / `_live_files` / `_orphan_files` / `_orphan_bytes` / `_last_success_timestamp_seconds` / `_delete_failures_total` | Per-table Snapshot retention and orphan GC |

Labels today are only `table_id` (for per-table series).

Series that are wired and change with connections and statements:

| Series | Meaning |
| --- | --- |
| `ferrolap_connections{protocol}` | Current connections. `protocol` is `mysql` or `http`, counted by TCP connection, not by request |
| `ferrolap_connections_accepted_total{protocol}` | Accepted connections |
| `ferrolap_connections_rejected_total{protocol,reason}` | Rejected connections. `reason` is `access_denied`, `limit`, `closing`, or `invalid` |
| `ferrolap_queries_total{protocol,stmt_kind,status}` | Recorded statements. `stmt_kind` is `select`, `insert`, `ddl`, or `other`; `status` is `ok`, `error`, `cancelled`, or `timeout` |
| `ferrolap_query_duration_seconds` | Statement duration histogram, labeled by `stmt_kind`. Bucket upper bounds are 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600 seconds, and `+Inf` |

Compute QPS with `rate(ferrolap_queries_total[...])`; there is no separate QPS gauge. Over the MySQL protocol, each statement is counted once when it reaches a terminal state—success, failure, timeout, or cancel—and duration includes finishing the result stream. Embedded calls are not counted. Query counters with `protocol="http"` stay at 0.

Load series are emitted. SQL `INSERT` increments `ferrolap_load_requests_total{job_kind="insert",status}`. HTTP Stream Load increments `job_kind="stream_load"`. A successful Stream Load adds to `ferrolap_load_rows_total`, `ferrolap_load_filtered_rows_total`, and `ferrolap_load_bytes_total`, and an attempt that began a transaction records the `read` / `write` / `commit` phases of `ferrolap_load_duration_seconds{job_kind,phase}`. These load metrics are merged on `main` and not yet released (#242). Row, byte, and stage-duration series for SQL `INSERT` and `job_kind="files"` can still be 0. `ferrolap_load_timeout_clamped_total` increases when a Stream Load `timeout` is clamped.

Row-store cache metrics `ferrolap_row_pk_index_cache_*` and `ferrolap_row_page_cache_*` are merged on `main` and not yet released (#244). Iceberg metrics `ferrolap_iceberg_*` are merged on `main` and not yet released (#234).

Compaction series `ferrolap_compaction_requests_total{kind,status}` and `ferrolap_compaction_in_flight{kind}` are emitted. `kind` is `data` or `manifest_merge`. Manually triggered data Compaction uses `kind="data"`. Immediate `status` values are `started`, `already_running`, `success` (nothing to merge), or `fail` (start failed). A started job increments `ferrolap_compaction_in_flight{kind="data"}`, decrements it when the job ends, and records another `success` or `fail`.

There is no separate HTTP API for querying load jobs. Load-history `SHOW` statements and system tables are **planned**.

`POST` / `PUT` on `/metrics` return **405** with `Allow: GET,HEAD`.

```bash
curl -i "http://127.0.0.1:8030/metrics"
```

## Stream Load: `PUT /api/{db}/{table}/_stream_load`

`ferrolapd` exposes this path. After Basic authentication succeeds, the load runs and the body is a JSON `LoadResponse`. Authentication failures return **401** before the request body is read. When `timeout` is omitted, `http.stream_load_default_timeout` is used. When concurrency reaches `server.max_concurrent_loads`, the request fails and no new load starts. If the client disconnects or the body is idle longer than this request’s `timeout`, a reserved transaction is aborted. `format` may be CSV or JSON; omitting `format` is treated as CSV. When there are filtered rows and the error detail file is written successfully, the response includes a relative `ErrorURL`.

Only **PUT** is registered. `POST` and `GET` return **405** with `Allow: PUT`. A curl call that uses `--data-binary` without `-X PUT` sends POST and therefore gets 405.

Interface details are in [Loading Data with Stream Load](./stream-load.en.md). The path and response field reference is in the [HTTP API Reference](../reference/api/http.en.md).

## Error log: `GET /api/_load_error_log`

Download the filtered-row details for one Stream Load. The only query parameter is `file`, whose value is that load’s `txn_id` (decimal, no leading zeros). `ErrorURL` looks like `/api/_load_error_log?file=<txn_id>` and has no host or port.

Authentication matches Stream Load: HTTP Basic. Do not put a token in the URL. Downloads do not consume `server.max_concurrent_loads`.

| Case | HTTP status |
| --- | --- |
| Missing or wrong Basic credentials | 401 |
| Missing `file`, not a decimal integer without a leading zero, or extra query parameters | 400 |
| Transaction missing or not a Stream Load; detail missing; or the file is older than 3 days | 404 |
| Object-store read failure | 500 |
| Success | 200 |

A successful response has `Content-Type: text/plain; charset=utf-8`, `Content-Disposition: attachment; filename="load_error_log_<txn_id>.log"`, and `X-Content-Type-Options: nosniff`. The body is the object-store byte stream. If the client disconnects mid-download or the download is cancelled, the server stops reading and does not delete the detail file; the same URL can still return the full text later.

Details are retained for 3 days from write time. The cap is the first 1000 filtered rows and 64 MiB. Both the cap and the retention period are constants, not config-file settings. After expiry, download returns 404, and the per-table GC cycle deletes expired files.

Whether a body is returned depends only on whether the file exists and has not expired, not on whether the transaction finally succeeded or was aborted. With the `memory` backend, details disappear when the process exits; with `local` and `s3`, they remain downloadable after a restart.

```bash
curl -sS -u root: -D - -o /tmp/err.log \
  "http://127.0.0.1:8030/api/_load_error_log?file=<txn_id>"
```

## Manual Compaction: `POST /api/{db}/{table}/_compact`

This path calls the same start entry as SQL `ADMIN COMPACT TABLE`. Authentication matches Stream Load. It does not read `storage.compaction.enabled`. The response is immediate JSON and does not wait for the merge to finish. The HTTP status is **200**:

- Started: `Status` is `Success`, `TxnId` is the new maintenance transaction id, `Message` is `compaction started`.
- Another job is already running on the same table: `Status` is `Success`, `TxnId` is the in-flight maintenance transaction id, `Message` is `compaction already running`.
- Nothing to merge: `Status` is `OK`, `TxnId` is `null`, `Message` is `no compaction needed`, and no transaction is registered.
- The start entry returns an error (for example a table with `orientation=hybrid`): `Status` is `Fail`, `TxnId` is `null`, `Message` is the error reason. Manual compaction of row-store primary-key / unique-key tables is merged on `main` and not yet released (#204).

A missing database or table also returns `Fail`, before the start entry is called. Authentication failure returns **401**. See [Data Compaction (Off by Default; Manual Trigger)](./compaction.en.md).

```bash
curl -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -X POST \
  "http://127.0.0.1:8030/api/demo/orders/_compact"
```

## Deferred HTTP paths

Two-phase-commit paths under `/api/transaction/*` are **deferred** (#110). A Stream Load request with `two_phase_commit: true` returns HTTP **200** with JSON `Status` `Fail` and `Message` `two_phase_commit is not supported in this version`. `TwoPhaseCommit` in the response is always `"false"`. Do not treat those transaction paths as released interfaces.

## Related references

- [Loading Data](./data-loading.en.md)
- [Loading Data with Stream Load](./stream-load.en.md)
- [Loading Data with FILES()](./files-table-function.en.md)
- [Data Compaction (Off by Default; Manual Trigger)](./compaction.en.md)
- [HTTP API Reference](../reference/api/http.en.md)
- [Connecting to Ferrolap](./connect.en.md)
- [Quick Start](./quick-start.en.md)
- [Creating Tables and Table Models](./tables.en.md)
