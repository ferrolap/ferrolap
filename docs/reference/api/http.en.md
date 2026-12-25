---
title: HTTP API Reference
lang: en
source: http.md
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "2"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# HTTP API Reference

> The software has not been released. This document checks paths, methods, headers, response fields, status codes, and authentication against the code currently on `main`, and describes only behavior that exists in that code.

This document lists the HTTP paths the process exposes: `GET /api/health`, `GET /metrics`, Stream Load (including the filtered-row error log download), and manual Compaction.

When `http.enabled = true` (the default), `ferrolapd --config` listens on `http.port` (default **8030**). Examples below use `127.0.0.1:8030`. The MySQL protocol port (default **9030**) is separate; see [Compatibility and Known Limitations](../compatibility.en.md) and [Connecting to Ferrolap](../../user-guide/connect.en.md).

For operational Stream Load guidance, see [Loading Data with Stream Load](../../user-guide/stream-load.en.md). For table DDL examples, see the [DDL Reference](../sql/ddl.en.md).

Feature state labels: **Merged to main, not yet released**, **Planned**; a deferred capability is marked **Deferred**.

## 1. Paths

| Method | Path | Auth | State | Notes |
| --- | --- | --- | --- | --- |
| `GET` | `/api/health` | None | Merged to main, not yet released | Liveness and readiness; JSON |
| `GET` | `/metrics` | None | Merged to main, not yet released | Prometheus text |
| `PUT` | `/api/{db}/{table}/_stream_load` | HTTP Basic | Merged to main, not yet released | Stream Load; HTTP is usually 200 on success or failure, with the outcome in JSON `Status` |
| `GET` | `/api/_load_error_log?file={txn_id}` | HTTP Basic | Merged to main, not yet released | Download filtered-row details for one Stream Load (`ErrorURL` points here) |
| `POST` | `/api/{db}/{table}/_compact` | HTTP Basic | Merged to main, not yet released | Manually start data Compaction; returns JSON immediately and does not wait for the merge to finish |
| `GET` | `/api/cluster/status` | None | Merged to main, not yet released | Read-only cluster node status; JSON, without credentials or Secrets (#269) |

Wrong methods return **405 Method Not Allowed** with an `Allow` header:

| Path | `Allow` |
| --- | --- |
| `/api/health`, `/metrics`, `/api/_load_error_log`, `/api/cluster/status` | `GET,HEAD` |
| `/api/{db}/{table}/_stream_load` | `PUT` |
| `/api/{db}/{table}/_compact` | `POST` |

Two-phase-commit paths under `/api/transaction/*`: **Deferred**; these routes are not registered on `main`.

## 2. Authentication

`/api/health`, `/metrics`, and `/api/cluster/status` require **no** authentication.

Stream Load, the error-log download, and manual Compaction use **HTTP Basic**. Accounts are the same `[[auth.users]]` list used by the MySQL protocol. The `Authorization` scheme accepts only `Basic ` and `basic ` (followed by one space); any other spelling, such as `BASIC`, is treated as an authentication failure and returns 401.

Behavior:

| Case | HTTP | Body (`text/plain; charset=utf-8`) |
| --- | --- | --- |
| No `Authorization` header | 401 | `Access denied for user '' (using password: NO)` |
| Wrong user or password | 401 | `Access denied for user '<user>' (using password: YES)` |
| Empty user with a password | 401 | `Access denied for user '' (using password: YES)` |

Stream Load authentication failure happens before the request body is read. Failed authentication responses have **no** `WWW-Authenticate` header.

When the engine is not attached yet (early startup), Stream Load and manual Compaction skip authentication and return HTTP 200 with JSON `Status` `Fail` and `Message` `server is not ready`. The error-log download returns HTTP 500 with the plain-text body `server is not ready`.

With `root` and `password_sha1 = ""`, Basic auth with user `root` and an empty password works, for example:

```bash
curl -sS -u root: "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

## 3. `GET /api/health`

There is a single health path; liveness and readiness are not split. The response `Content-Type` is `application/json`.

| `status` | HTTP | `live` | `ready` | When |
| --- | --- | --- | --- | --- |
| `ok` | 200 | `true` | `true` | MetaStore is open and not closed, and MySQL is disabled or listening |
| `starting` | 503 | `true` | `false` | MetaStore is not open yet, or MySQL is enabled but not listening |
| `shutting_down` | 503 | `true` | `false` | The process is shutting down |

Fields:

| Field | Meaning |
| --- | --- |
| `status` | `ok` / `starting` / `shutting_down` |
| `live` | `true` whenever the process can answer |
| `ready` | `true` only when `status` is `ok` |
| `checks.metastore` | `starting` / `open` / `closed` |
| `checks.listeners.http` | `listening` when the request is answered |
| `checks.listeners.mysql` | `listening` / `not_listening` / `disabled` |
| `checks.shutting_down` | Boolean |

HTTP can answer before MetaStore opens, so startup may first return 503 `starting`.

```bash
curl -i "http://127.0.0.1:8030/api/health"
```

Ready body:

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

`POST` / `PUT` on this path returns 405.

## 4. `GET /metrics`

Prometheus text. `Content-Type` is `text/plain; version=0.0.4; charset=utf-8`. Scrapes do not load Snapshots to fill series. There are no `process_*` series and no `ferrolap_build_info`.

### 4.1 Storage and table-head series

| Series | Meaning (brief) |
| --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` / `_entries` / `_capacity` | Snapshot cache |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` / `_entries` / `_used_bytes` / `_capacity_bytes` | Parquet metadata cache |
| `ferrolap_staging_gc_scanned_total` / `_deleted_total` / `_retained_total` / `_failed_total` / `_rounds_skipped_total` / `_last_run_timestamp_seconds` | Staging GC |
| `ferrolap_table_files` / `ferrolap_table_manifests` | Current file and Manifest counts per table (table-head gauges) |
| `ferrolap_gc_retained_snapshots` / `_live_manifests` / `_live_files` / `_orphan_files` / `_orphan_bytes` / `_last_success_timestamp_seconds` / `_delete_failures_total` | Per-table Snapshot retention and orphan GC |

Per-table series currently use only the `table_id` label.

### 4.2 Connection and query series

| Series | Meaning |
| --- | --- |
| `ferrolap_connections{protocol}` | Current connections; `protocol` is `mysql` or `http`, counted per TCP connection |
| `ferrolap_connections_accepted_total{protocol}` | Accepted connections |
| `ferrolap_connections_rejected_total{protocol,reason}` | Rejected connections; `reason` is `access_denied`, `limit`, `closing`, or `invalid` |
| `ferrolap_queries_total{protocol,stmt_kind,status}` | Recorded statements; `stmt_kind` is `select`, `insert`, `ddl`, or `other`; `status` is `ok`, `error`, `cancelled`, or `timeout` |
| `ferrolap_query_duration_seconds` | Statement duration histogram labeled by `stmt_kind` |

QPS is computed with `rate(ferrolap_queries_total[...])`; there is no separate QPS gauge. Query counts with `protocol="http"` stay at 0.

### 4.3 Load and Compaction series

| Series | Meaning |
| --- | --- |
| `ferrolap_load_requests_total{job_kind,status}` | Load requests; `job_kind` is `stream_load`, `insert`, or `files`; `status` is `success`, `fail`, `label_exists`, or `resource_exhausted` |
| `ferrolap_load_timeout_clamped_total` | Times a Stream Load `timeout` was clamped |
| `ferrolap_load_rows_total{job_kind}` / `ferrolap_load_filtered_rows_total{job_kind}` / `ferrolap_load_bytes_total{job_kind}` | A successful HTTP Stream Load adds its loaded rows, filtered rows, and bytes read |
| `ferrolap_load_null_converted_rows_total{job_kind}` | Emitted; no path currently writes a non-zero value |
| `ferrolap_load_in_flight{job_kind}` | Emitted; no path currently calls the start/finish counters, so it stays 0 |
| `ferrolap_load_duration_seconds{job_kind,phase}` | Load phase duration histogram; `phase` is `read`, `write`, or `commit`. Only an HTTP Stream Load that began a transaction records phase timings |
| `ferrolap_compaction_requests_total{kind,status}` / `ferrolap_compaction_in_flight{kind}` | Compaction; `kind` is `data` or `manifest_merge`; `status` is `started`, `already_running`, `success`, or `fail` |

HTTP Stream Load increments `job_kind="stream_load"`. Successful loads increase `ferrolap_load_requests_total{job_kind="stream_load",status="success"}`; a clamped `timeout` increases `ferrolap_load_timeout_clamped_total`.

### 4.4 Iceberg and row-store cache series

| Series | Type | Meaning |
| --- | --- | --- |
| `ferrolap_iceberg_manifests_total` / `ferrolap_iceberg_manifests_pruned_total` | counter | Iceberg Manifests considered and pruned |
| `ferrolap_iceberg_files_total` / `ferrolap_iceberg_files_pruned_total` | counter | Iceberg data files considered and pruned |
| `ferrolap_iceberg_cache_hits_total` / `ferrolap_iceberg_cache_misses_total` / `ferrolap_iceberg_cache_evictions_total` | counter | Iceberg metadata cache hits, misses, and evictions |
| `ferrolap_row_pk_index_cache_hits_total` / `_misses_total` | counter | Row-store primary-key index cache hits and misses |
| `ferrolap_row_pk_index_cache_entries` / `_capacity` | gauge | Row-store primary-key index cache entries and capacity |
| `ferrolap_row_page_cache_hits_total` / `_misses_total` | counter | Row-store page cache hits and misses |
| `ferrolap_row_page_cache_entries` / `_capacity` | gauge | Row-store page cache entries and capacity |

```bash
curl -i "http://127.0.0.1:8030/metrics"
```

`POST` / `PUT` on this path returns 405.

## 5. Stream Load: `PUT /api/{db}/{table}/_stream_load`

```text
PUT /api/{db}/{table}/_stream_load
```

Only **PUT** is registered. `POST` / `GET` return 405 with `Allow: PUT`.

One Stream Load is one Snapshot commit. The target table may be a **Duplicate columnar table**, or a **`PRIMARY KEY` / `UNIQUE KEY` row table** (#222, Merged to main, not yet released). Primary-key and unique-key row tables are written as insert-only: a duplicate key fails the whole load and does not overwrite. Other combinations, such as `orientation=hybrid` or a columnar primary-key / unique-key table, fail and are not silently appended as Duplicate tables.

### 5.1 Authentication and Expect

Use HTTP Basic (see section 2). Auth failure returns **401** before the body is read; with `Expect: 100-continue`, the failure path does not send 100 first. On the success path with `Expect: 100-continue`, the client receives `100 Continue` and then `200` with a JSON body.

Missing database/table, rejected headers, or an oversized body return **200** with JSON `Status` `Fail` (a label may not have been reserved yet).

### 5.2 Request body

`Content-Length` or `Transfer-Encoding: chunked` may be used. The body is streamed and not written to disk. The size limit is `http.stream_load_max_bytes` (default **10GB**).

When the declared `Content-Length` exceeds the limit, the server returns 200 before reading the body:

```json
{"TxnId":0,"Label":"oversize1","Status":"Fail","Message":"request body exceeds the stream load byte limit (10737418240)",...,"TwoPhaseCommit":"false"}
```

An empty CSV body is a successful 0-row commit with `Status` `Success`.

CSV and JSON are supported. Omitting `format` is the same as `format=csv`. Other `format` values fail.

The body is not decompressed. A missing or empty `Content-Encoding`, or a value whose comma-separated codings are all `identity` (case-insensitive), is accepted. Any other coding, such as `gzip`, returns 200 before a label, a transaction, or a concurrency slot is reserved, with `Status` `Fail` and a `Message` such as `Content-Encoding 'gzip' is not supported`.

### 5.3 Supported headers

Names are case-insensitive.

| Header | Behavior |
| --- | --- |
| `label` | Idempotency key unique within a database, kept for 3 days; generated when omitted; an empty value fails |
| `format` | Omit or `csv`; `json`; other values fail (`format=parquet` → `Message`: `format=parquet is not supported`) |
| `column_separator` | CSV column separator; default tab `\t` |
| `row_delimiter` / `line_delimiter` | CSV row delimiter; default `\n`; both set to different values fails |
| `columns` | Column-name mapping, shared by CSV and JSON. It may include assignments of the form `target_column = expression`; expressions are validated before a label is reserved. `columns` expressions: Merged to main, not yet released (#254) |
| `where` | Row filter predicate. Rows that do not match are not written and are counted in `NumberUnselectedRows`. Unsupported forms such as subqueries, aggregates, and window functions fail before a label is reserved. `where`: Merged to main, not yet released (#254) |
| `skip_header` / `skip_lines` | CSV header rows to skip |
| `enclose` / `escape` | CSV enclose and escape (single byte). A single-byte `column_separator` equal to `enclose` fails |
| `strip_outer_array` | JSON array switch |
| `read_json_by_line` | NDJSON switch |
| `max_filter_ratio` | Filtered-row ratio cap; default 0 |
| `strict_mode` | Default `false` |
| `timeout` | Seconds; when omitted, `http.stream_load_default_timeout` (default 10 minutes); values above the smaller of `http.stream_load_max_timeout` and `storage.txn_timeout` are clamped into `Warnings` |
| `two_phase_commit` | `true` fails (`Message`: `two_phase_commit is not supported in this version`) |

With `format=json`, CSV-only headers (`column_separator`, `row_delimiter` / `line_delimiter`, `enclose`, `escape`, `skip_header` / `skip_lines`) fail. Under CSV, `strip_outer_array` or `read_json_by_line` set to true fails; a false value is ignored as an unknown header and listed in `Warnings`.

Unsupported semantic headers (`merge_type`, `partial_columns`, `partitions`, `delete`, `sequence_col`, `hidden_columns`) fail and are not ignored. `merge_type: APPEND` → `Message`: `stream load header 'merge_type' is not supported`.

Other unknown headers are ignored and listed in `Warnings` / `Message` (`foo_bar: 1` → `Warnings`: `["unknown header 'foo_bar' ignored"]`, and `Status` may still be `Success`). `jsonpaths` and `json_root` are currently treated as unknown headers.

### 5.4 Response

Authentication failure: **401**, plain text (see section 2).

Once the request enters the load path, the HTTP status is **200** for success, failure, and a label conflict. `Content-Type` is `application/json`, and the outcome is in the JSON fields:

| Field | Meaning |
| --- | --- |
| `TxnId` | Transaction id; `0` when no transaction was started |
| `Label` | Label for this load; some failure paths may use an empty string |
| `Status` | `Success`, `Fail`, or `Label Already Exists` |
| `Message` | Description; may include warnings and error samples |
| `NumberTotalRows` / `NumberLoadedRows` / `NumberFilteredRows` | Data rows read, rows written, and rows rejected |
| `NumberUnselectedRows` | Rows excluded by `where`; 0 when `where` is not used |
| `LoadBytes` / `LoadTimeMs` | Bytes read and elapsed time |
| `TwoPhaseCommit` | Always `"false"` |
| `ExistingJobStatus` | Present only for a begin-time label conflict (`RUNNING`, `FINISHED`, `PREPARED`, `ABORTED`) |
| `Warnings` | Array of non-fatal warnings; present when non-empty |
| `ErrorURL` | Present when there are filtered rows and the detail file was written; relative path `/api/_load_error_log?file=<txn_id>`. Omitted for a begin-time label conflict |

### 5.5 Examples

Create the table:

```sql
CREATE DATABASE demo;
USE demo;
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

CSV (tab-separated by default):

```bash
printf '1\talice\t10.50\n2\tbob\t20.00\n' > /tmp/orders.tsv
curl -sS -u root: -H "Expect: 100-continue" -H "label: orders_csv_ok" -H "format: csv" \
  -T /tmp/orders.tsv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

A successful response looks like:

```json
{"TxnId":1,"Label":"orders_csv_ok","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":26,"LoadTimeMs":5,"TwoPhaseCommit":"false"}
```

Comma-separated CSV needs `column_separator: ,`. JSON object:

```bash
curl -sS -u root: -X PUT -H "label: orders_json_obj" -H "format: json" \
  --data-binary '{"id":5,"name":"erin","amount":50.00}' \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

A JSON array needs `strip_outer_array: true`. NDJSON needs `read_json_by_line: true`.

### 5.6 Label conflict

Loading the same `label` again:

```json
{"TxnId":1,"Label":"orders_csv_ok","Status":"Label Already Exists","Message":"label 'orders_csv_ok' already used by txn 1 (VISIBLE)","NumberTotalRows":0,"NumberLoadedRows":0,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":0,"LoadTimeMs":0,"TwoPhaseCommit":"false","ExistingJobStatus":"FINISHED"}
```

### 5.7 Common failures

| Case | HTTP | `Status` | `Message` (summary) |
| --- | --- | --- | --- |
| Missing auth / wrong password | 401 | (not JSON) | `Access denied for user ...` |
| Engine not ready | 200 | `Fail` | `server is not ready` |
| Database does not exist | 200 | `Fail` | `database 'nodb' not found` |
| Table does not exist | 200 | `Fail` | `table 'demo.missing' not found` |
| Unsupported `format` | 200 | `Fail` | `format=parquet is not supported` |
| Unsupported `Content-Encoding` | 200 | `Fail` | `Content-Encoding 'gzip' is not supported` |
| Unsupported semantic header | 200 | `Fail` | `stream load header 'merge_type' is not supported` |
| `two_phase_commit: true` | 200 | `Fail` | `two_phase_commit is not supported in this version` |
| `Content-Length` over the limit | 200 | `Fail` | `request body exceeds the stream load byte limit (10737418240)` |
| Concurrency reaches `server.max_concurrent_loads` | 200 | `Fail` | `server.max_concurrent_loads is full` |
| Duplicate key on a primary-key / unique-key row table | 200 | `Fail` | Contains `Duplicate entry` |

`timeout: 7200` above the limit can still be `Success`, with `Warnings` such as `timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s`.

With filtered rows and an allowed `max_filter_ratio`, `Status` may be `Success` with an `ErrorURL` (for example `"/api/_load_error_log?file=8"`).

## 6. Error log: `GET /api/_load_error_log`

```text
GET /api/_load_error_log?file=<txn_id>
```

`file` must be the only query parameter, a decimal u64 without a leading zero (except `0`). `ErrorURL` has no host or port.

Auth matches Stream Load. Downloads do not consume `server.max_concurrent_loads`.

| Case | HTTP | Body |
| --- | --- | --- |
| Engine not ready | 500 | `server is not ready` |
| Missing or wrong Basic | 401 | Access denied ... |
| Missing `file`, `file=01`, extra parameters, etc. | 400 | `invalid file query parameter` |
| Missing txn, not Stream Load, missing file, or older than 3 days | 404 | `error log not found` |
| Transaction lookup or detail read fails | 500 | `failed to read error log` |
| Success | 200 | Error-log text |

Success headers: `Content-Type: text/plain; charset=utf-8`, `Content-Disposition: attachment; filename="load_error_log_<txn_id>.log"`, `X-Content-Type-Options: nosniff`, and `Content-Length`. Error responses are plain text.

```bash
curl -sS -u root: -D - -o /tmp/err.log \
  "http://127.0.0.1:8030/api/_load_error_log?file=8"
```

## 7. Manual Compaction: `POST /api/{db}/{table}/_compact`

```text
POST /api/{db}/{table}/_compact
```

Only **POST** is registered. This path shares the same start entry as SQL `ADMIN COMPACT TABLE` and does not read `storage.compaction.enabled`. The request body is unused. Auth matches Stream Load (see section 2); authentication failure returns 401.

The handler returns JSON immediately and does not wait for the merge to finish. Except for authentication failure, the HTTP status is **200** and `Content-Type` is `application/json`. Response fields:

| Field | Meaning |
| --- | --- |
| `Status` | `Success`, `OK`, or `Fail` |
| `TxnId` | Maintenance transaction id; `null` when there is no transaction |
| `Message` | Description |

| Case | `Status` | `TxnId` | `Message` |
| --- | --- | --- | --- |
| Started | `Success` | New maintenance transaction id | `compaction started` |
| The same table already has a task | `Success` | Maintenance transaction currently running for that table | `compaction already running` |
| No files need merging | `OK` | `null` | `no compaction needed` |
| Database or table missing, or start failed | `Fail` | `null` | Error reason |
| Engine not ready | `Fail` | `null` | `server is not ready` |

```bash
curl -sS -u root: -X POST "http://127.0.0.1:8030/api/demo/orders/_compact"
```

## 8. Cluster status: `GET /api/cluster/status`

Status: Merged to main, not yet released (#269).

Returns the status of the nodes registered in the cluster, read-only, without credentials or Secrets, and requires no authentication. Only `GET` (and `HEAD`) is supported; other methods return 405 with `Allow: GET,HEAD`.

| Case | HTTP status | Response body |
| --- | --- | --- |
| Success | 200 | `status` is `ok`, with `active_compute_nodes`, `total_nodes`, `distributed_sql_enabled`, and `nodes` |
| Engine not attached yet | 503 | `{"status":"error","message":"server is not ready"}` |
| Reading metadata failed, retryable | 503 | `status` is `error`; `message` is the reason |
| Reading metadata failed, not retryable | 500 | `status` is `error`; `message` is the reason |

- `active_compute_nodes`: the number of nodes in state `Active` that have the compute role.
- `total_nodes`: the total number of registered nodes. On a single node with no registered nodes it is 0 and `nodes` is an empty array.
- Each entry in `nodes` has `node_id`, `state` (`Joining`, `Active`, `Draining`, or `Decommissioned`), `roles` (booleans `metadata` and `compute`), `addrs` (`rpc`, `flight`, `mysql`, `http`), and `resources` (`cpu_cores`, `memory_bytes`, `cache_bytes`).

```bash
curl -sS "http://127.0.0.1:8030/api/cluster/status"
```

For the SQL equivalent, see `SHOW COMPUTE NODES` in section 7 of the [DDL Reference](../sql/ddl.en.md).

## 9. Deferred paths

- `/api/transaction/*`: **Deferred**; not registered on `main`.

## Related references

- [Loading Data with Stream Load](../../user-guide/stream-load.en.md)
- [HTTP Endpoints for Loading and Compaction](../../user-guide/http-interfaces.en.md)
- [Loading Data](../../user-guide/data-loading.en.md)
- [Quick Start](../../user-guide/quick-start.en.md)
- [Connecting to Ferrolap](../../user-guide/connect.en.md)
- [DDL Reference](../sql/ddl.en.md)
- [DML Reference](../sql/dml.en.md)
- [Data Types Reference](../sql/types.en.md)
- [Creating Tables and Table Models](../../user-guide/tables.en.md)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [术语表](../../glossary.md) (Chinese and English glossary)
