---
title: HTTP API Reference
lang: en
source: http.md
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-15
---

# HTTP API Reference

> This document is for phase 0. The software has not been released. It applies to milestone M8 and describes only behavior that exists in the current code.

This document lists the HTTP paths that the phase 0 process exposes: `GET /api/health`, `GET /metrics`, and Stream Load (including the filtered-row error log download). Paths, methods, status codes, response fields, and authentication behavior were checked against a local `ferrolapd`.

When `http.enabled = true` (the default), `ferrolapd --config` listens on `http.port` (default **8030**). Examples below use `127.0.0.1:8030`. The MySQL protocol port (default **9030**) is separate; see [Compatibility and Known Limitations](../compatibility.en.md) and [连接与客户端](../../user-guide/connect.md) (Chinese only).

For operational Stream Load guidance, see [用 Stream Load 导入数据](../../user-guide/stream-load.md) (Chinese only). For table DDL examples, see the [DDL Reference](../sql/ddl.en.md).

## 1. Paths

| Method | Path | Auth | Notes |
| --- | --- | --- | --- |
| `GET` | `/api/health` | None | Liveness and readiness; JSON |
| `GET` | `/metrics` | None | Prometheus text |
| `PUT` | `/api/{db}/{table}/_stream_load` | HTTP Basic | Stream Load; HTTP is usually 200 on success or failure, with the outcome in JSON `Status` |
| `GET` | `/api/_load_error_log?file={txn_id}` | HTTP Basic | Download filtered-row details for one Stream Load (`ErrorURL` points here) |

Wrong methods return **405 Method Not Allowed** with an `Allow` header:

| Path | Measured `Allow` |
| --- | --- |
| `/api/health`, `/metrics` | `GET,HEAD` |
| `/api/{db}/{table}/_stream_load` | `PUT` |

This document does not expand `POST /api/{db}/{table}/_compact`. Two-phase-commit paths under `/api/transaction/*` are **not provided** in phase 0.

## 2. Authentication

`/api/health` and `/metrics` require **no** authentication.

Stream Load and the error-log download use **HTTP Basic**. Accounts are the same `[[auth.users]]` list used by the MySQL protocol.

Measured behavior:

| Case | HTTP | Body (`text/plain; charset=utf-8`) |
| --- | --- | --- |
| No `Authorization` header | 401 | `Access denied for user '' (using password: NO)` |
| Wrong user or password | 401 | `Access denied for user '<user>' (using password: YES)` |
| Empty user with a password | 401 | `Access denied for user '' (using password: YES)` |

Authentication failure happens before the Stream Load body is read. Measured responses have **no** `WWW-Authenticate` header.

With `root` and `password_sha1 = ""`, Basic auth with user `root` and an empty password works, for example:

```bash
curl -sS -u root: "http://127.0.0.1:8030/api/health"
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

Measured ready body:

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
| `ferrolap_load_requests_total{job_kind,status}` | Load requests; `job_kind` includes `stream_load`, `insert`, `files`; `status` includes `success`, `fail`, `label_exists`, `resource_exhausted` |
| `ferrolap_load_timeout_clamped_total` | Times a Stream Load `timeout` was clamped |
| `ferrolap_load_rows_total` / `_filtered_rows_total` / `_null_converted_rows_total` / `_bytes_total` / `_in_flight` / `_duration_seconds` | Emitted; row, byte, and phase timings are still mostly 0 in the current implementation |
| `ferrolap_compaction_requests_total{kind,status}` / `ferrolap_compaction_in_flight{kind}` | Compaction; `kind` is `data` or `manifest_merge` |

HTTP Stream Load increments `job_kind="stream_load"`. Local measurement: successful loads increase `ferrolap_load_requests_total{job_kind="stream_load",status="success"}`; a clamped `timeout` increases `ferrolap_load_timeout_clamped_total`.

```bash
curl -i "http://127.0.0.1:8030/metrics"
```

`POST` / `PUT` on this path returns 405.

## 5. Stream Load: `PUT /api/{db}/{table}/_stream_load`

```text
PUT /api/{db}/{table}/_stream_load
```

Only **PUT** is registered. `POST` / `GET` return 405 with `Allow: PUT`.

One Stream Load is one Snapshot commit. The target table must be **Duplicate and columnar**. Unique-key / primary-key tables fail; they must not silently append as Duplicate tables.

### 5.1 Authentication and Expect

Use HTTP Basic (see section 2). Auth failure returns **401** before the body is read; with `Expect: 100-continue`, the failure path does not send 100 first. On the success path with `Expect: 100-continue`, measurement saw `100 Continue` then `200` with a JSON body.

Missing database/table, rejected headers, or an oversized body return **200** with JSON `Status` `Fail` (a label may not have been reserved yet).

### 5.2 Request body

`Content-Length` or `Transfer-Encoding: chunked` may be used. The body is streamed and not written to disk. The size limit is `http.stream_load_max_bytes` (default **10GB**).

Measured: when the declared `Content-Length` exceeds the limit, the server returns 200 before reading the body:

```json
{"TxnId":0,"Label":"oversize1","Status":"Fail","Message":"request body exceeds the stream load byte limit (10737418240)",...,"TwoPhaseCommit":"false"}
```

An empty CSV body was measured as a successful 0-row commit with `Status` `Success`.

CSV and JSON are supported. Omitting `format` is the same as `format=csv`. Other `format` values fail.

### 5.3 Supported headers

Names are case-insensitive. Common phase 0 headers:

| Header | Behavior |
| --- | --- |
| `label` | Idempotency key unique within a database, kept for 3 days; generated when omitted |
| `format` | Omit or `csv`; `json`; other values fail (measured `format=parquet` → `Message`: `format=parquet is not supported`) |
| `column_separator` | CSV column separator; default tab `\t` |
| `row_delimiter` / `line_delimiter` | CSV row delimiter; default `\n`; both set to different values fails |
| `columns` | Column-name mapping; expressions containing `=` are unsupported |
| `skip_header` / `skip_lines` | CSV header rows to skip |
| `enclose` / `escape` | CSV enclose and escape (single byte) |
| `strip_outer_array` | JSON array switch |
| `read_json_by_line` | NDJSON switch |
| `max_filter_ratio` | Filtered-row ratio cap; default 0 |
| `strict_mode` | Default `false` |
| `timeout` | Seconds; when omitted, `http.stream_load_default_timeout` (default 10 minutes); values above the smaller of `http.stream_load_max_timeout` and `storage.txn_timeout` are clamped into `Warnings` |
| `two_phase_commit` | `true` fails (measured `Message`: `two_phase_commit is not supported in this version`) |

Unsupported semantic headers (such as `merge_type`, `partial_columns`, `partitions`, `delete`, `sequence_col`, `hidden_columns`) fail and are not ignored. Measured `merge_type: APPEND` → `Message`: `stream load header 'merge_type' is not supported`.

Other unknown headers are ignored and listed in `Warnings` / `Message` (measured `foo_bar: 1` → `Warnings`: `["unknown header 'foo_bar' ignored"]`, and `Status` may still be `Success`).

`where`, `columns` expressions, and `jsonpaths` / `json_root` follow the user guide; this reference only guarantees the table above and measured cases.

### 5.4 Response

Auth failure: **401**, plain text (see section 2).

After the load path is entered, success, failure, and label conflicts all use HTTP **200**, `Content-Type` `application/json`, with the outcome in JSON fields:

| Field | Meaning |
| --- | --- |
| `TxnId` | Transaction id; `0` when not started |
| `Label` | Label for this attempt; some failure paths may leave it empty |
| `Status` | `Success`, `Fail`, or `Label Already Exists` |
| `Message` | Human-readable text; may include warnings and error samples |
| `NumberTotalRows` / `NumberLoadedRows` / `NumberFilteredRows` / `NumberUnselectedRows` | Row counts; `NumberUnselectedRows` is 0 in this version |
| `LoadBytes` / `LoadTimeMs` | Bytes read and wall time |
| `TwoPhaseCommit` | Always `"false"` |
| `ExistingJobStatus` | Present only for begin-path label conflicts (for example `FINISHED`, `RUNNING`) |
| `Warnings` | Non-fatal warnings array; omitted when empty |
| `ErrorURL` | Present when filtered rows were written successfully; relative path `/api/_load_error_log?file=<txn_id>` |

### 5.5 Examples (local measurement)

Table setup:

```sql
CREATE DATABASE demo;
USE demo;
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

CSV (default tab separator):

```bash
printf '1\talice\t10.50\n2\tbob\t20.00\n' > /tmp/orders.tsv
curl -sS -u root: -H "Expect: 100-continue" -H "label: orders_csv_ok" -H "format: csv" \
  -T /tmp/orders.tsv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

Measured success body:

```json
{"TxnId":1,"Label":"orders_csv_ok","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":26,"LoadTimeMs":5,"TwoPhaseCommit":"false"}
```

Comma-separated CSV needs `column_separator: ,`. JSON object:

```bash
curl -sS -u root: -X PUT -H "label: orders_json_obj" -H "format: json" \
  --data-binary '{"id":5,"name":"erin","amount":50.00}' \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

JSON arrays need `strip_outer_array: true`. NDJSON needs `read_json_by_line: true`.

### 5.6 Label conflict (measured)

Reusing the same `label`:

```json
{"TxnId":1,"Label":"orders_csv_ok","Status":"Label Already Exists","Message":"label 'orders_csv_ok' already used by txn 1 (VISIBLE)","NumberTotalRows":0,"NumberLoadedRows":0,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":0,"LoadTimeMs":0,"TwoPhaseCommit":"false","ExistingJobStatus":"FINISHED"}
```

### 5.7 Common failures (measured)

| Case | HTTP | `Status` | `Message` (summary) |
| --- | --- | --- | --- |
| Missing auth / wrong password | 401 | (not JSON) | `Access denied for user ...` |
| Missing database | 200 | `Fail` | `database 'nodb' not found` |
| Missing table | 200 | `Fail` | `table 'demo.missing' not found` |
| Unsupported `format` | 200 | `Fail` | `format=parquet is not supported` |
| Unsupported semantic header | 200 | `Fail` | `stream load header 'merge_type' is not supported` |
| `two_phase_commit: true` | 200 | `Fail` | `two_phase_commit is not supported in this version` |
| `Content-Length` over limit | 200 | `Fail` | `request body exceeds the stream load byte limit (10737418240)` |
| `server.max_concurrent_loads` full | 200 | `Fail` | `server.max_concurrent_loads is full` (code path; not load-tested here) |

`timeout: 7200` above the cap can still be `Success` with `Warnings`, for example: `timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s`.

With filtered rows and an allowed `max_filter_ratio`, `Status` may be `Success` with an `ErrorURL` (measured `"/api/_load_error_log?file=8"`).

## 6. Error log: `GET /api/_load_error_log`

```text
GET /api/_load_error_log?file=<txn_id>
```

`file` must be the only query parameter, a decimal u64 without a leading zero (except `0`). `ErrorURL` has no host or port.

Auth matches Stream Load. Downloads do not consume `server.max_concurrent_loads`.

| Case | HTTP | Body |
| --- | --- | --- |
| Missing or wrong Basic | 401 | Access denied ... |
| Missing `file`, `file=01`, extra parameters, etc. | 400 | `invalid file query parameter` |
| Missing txn, not Stream Load, missing file, or older than 3 days | 404 | `error log not found` |
| Success | 200 | Error-log text |

Measured success headers: `Content-Type: text/plain; charset=utf-8`, `Content-Disposition: attachment; filename="load_error_log_<txn_id>.log"`, `X-Content-Type-Options: nosniff`.

```bash
curl -sS -u root: -D - -o /tmp/err.log \
  "http://127.0.0.1:8030/api/_load_error_log?file=8"
```

## 7. Paths not covered here

- `POST /api/{db}/{table}/_compact`: implemented; see the Compaction and HTTP user-guide pages. It is outside the required scope of this PRD file.
- `/api/transaction/*`: **not provided** in phase 0.

## Related references

- [用 Stream Load 导入数据](../../user-guide/stream-load.md) (Chinese only)
- [与导入相关的 HTTP 入口](../../user-guide/http-interfaces.md) (Chinese only)
- [导入数据](../../user-guide/data-loading.md) (Chinese only)
- [Quick Start](../../user-guide/quick-start.en.md)
- [连接与客户端](../../user-guide/connect.md) (Chinese only)
- [DDL Reference](../sql/ddl.en.md)
- [DML Reference](../sql/dml.en.md)
- [Data Types Reference](../sql/types.en.md)
- [Tables and Table Models](../../user-guide/tables.en.md)
- [Compatibility and Known Limitations](../compatibility.en.md)
- [术语表](../../glossary.md) (Chinese only)
