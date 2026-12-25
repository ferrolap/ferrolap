---
title: Loading Data with Stream Load
lang: en
source: stream-load.md
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# Loading Data with Stream Load

> This document describes behavior that is merged on `main` and not yet released. The software has not been released. This is a draft and does not mean that any milestone has been signed off.

`ferrolapd --config` listens on HTTP and exposes `PUT /api/{db}/{table}/_stream_load`. After Basic authentication succeeds, CSV and JSON loads run and return a JSON response body. When there are filtered rows and the error detail file is written successfully, the response includes a relative `ErrorURL`.

## What you will learn

How to load CSV or JSON into a Duplicate columnar table, or a primary-key / unique-key row table, with curl, and how authentication, labels, timeouts, and concurrency limits work.

## Endpoint

### URL and method

```text
PUT /api/{db}/{table}/_stream_load
```

`ferrolapd` listens on `http.port` (default **8030**). `http.enabled` defaults to true.

Only **PUT** is registered. `POST` and `GET` return **405** with `Allow: PUT`. A curl call that uses `--data-binary` without `-X PUT` sends POST and therefore gets 405.

One Stream Load is one Snapshot commit.

### Authentication and Expect

Use **HTTP Basic**. Users come from `[[auth.users]]` in the config and are shared with the MySQL protocol.

Authentication failure returns **401** before the request body is read, so a request with `Expect: 100-continue` does not receive 100 first on the failure path. When the database or table is missing, or a header is rejected, the server returns HTTP **200** with JSON `Status` `Fail`; a label may not have been reserved yet.

### Request body

The request may send `Content-Length` or `Transfer-Encoding: chunked`. The body is streamed and is not written to disk. The size limit is `http.stream_load_max_bytes` (default **10GB**). That setting is enforced as the body cap: when the declared `Content-Length` exceeds the limit, the server returns HTTP 200 with `Status` `Fail` before reading the body. When length is not declared, reading past the same limit also fails.

CSV and JSON are supported. Omitting `format` is the same as `format=csv`. Other `format` values fail with JSON `Status` `Fail` (measured `format=parquet` → `Message`: `format=parquet is not supported`).

### Headers supported now

The following headers are recognized. Names are case-insensitive. `jsonpaths` and `json_root` are planned; see the note after the table.

| Header | Behavior |
| --- | --- |
| `label` | Idempotency key, unique within a database, kept for 3 days. See “Label idempotency” below. |
| `format` | Omit or `csv` for CSV; `json` for JSON. Other values return `Status` `Fail` (measured `format: parquet` → `Message`: `format=parquet is not supported`). |
| `column_separator` | CSV column separator. Default is tab `\t`. |
| `row_delimiter` | CSV row delimiter. Default is `\n`. `line_delimiter` is an implemented alias. Setting both to different values fails the request. |
| `columns` | Supports **column-name mapping**, and expression mapping of the form `target = expression`. CSV and JSON share the same name resolution. With column-name mapping only, listed names are the subset of columns to load; unlisted columns become NULL even if the JSON object has matching keys. A missing name fails as column not found; a duplicate name fails (measured `Message`: `stream load column 'id' is listed more than once`). Expression mapping and `where` are merged on `main` and not yet released (#254). Subqueries, aggregate functions, and window functions in an expression fail before a label is reserved. |
| `where` | Filters rows by an expression. Rows that do not match are counted in `NumberUnselectedRows`, not as filtered rows. Merged on `main` and not yet released (#254). |
| `skip_header` | Number of CSV header rows to skip. `skip_lines` is an implemented alias. Setting both to different values fails the request. |
| `enclose` / `escape` | CSV enclose and escape characters; each must be a single byte. If `enclose` equals the column separator (including the default `\t`), the request fails with `Message` `header 'enclose' must not be the same as 'column_separator'`, before a label is reserved. This check is merged on `main` and not yet released (#242). |
| `strip_outer_array` | JSON array switch; default false. When true, the body is one array. When both this and `read_json_by_line=true` are set, header parsing fails before a label is reserved (measured `Message`: `strip_outer_array and read_json_by_line cannot both be true`). When `format` is omitted or `csv`, a true (or `1`) value is likewise rejected (measured `Message`: `header 'strip_outer_array' is not valid for format=csv`); a false value is still ignored as an unknown header and listed in `Warnings`. |
| `read_json_by_line` | NDJSON switch; default false. When true, one object is read per `\n`-delimited line; a `\r` immediately before `\n` is not counted in that line’s byte length. The mutual-exclusion rules with `strip_outer_array` match the row above. |
| `max_filter_ratio` | Filtered-row ratio cap; default **0**. Computed as `Filtered / (Filtered + Loaded)`. Exceeding the cap fails the whole load; the load can fail early when the ratio is exceeded mid-stream. The value must be a decimal in `0`–`1`; scientific notation is rejected. Digits beyond 6 decimal places are truncated toward zero to 1e-6. |
| `strict_mode` | Default `false`. When `false`, a non-NULL value that fails type conversion into a nullable column becomes NULL and is not counted as a filtered row. When `true`, that row is counted as filtered. Column-count mismatch and oversized `VARCHAR` are always filtered, regardless of this switch. Writing NULL into a `NOT NULL` column is always filtered. |
| `timeout` | Seconds. When omitted, `http.stream_load_default_timeout` is used (default 10 minutes), not a hard-coded 600 seconds. The cap is the smaller of `http.stream_load_max_timeout` (default 30 minutes) and `storage.txn_timeout`. Values above the cap are clamped; the load continues and the response includes `Warnings`. |
| `two_phase_commit` | See “Table models and two-phase commit” below. |

**Unknown headers:**

- Unsupported semantic headers (`merge_type`, `partial_columns`, `partitions`, `delete`, `sequence_col`, `hidden_columns`) **fail** and are not silently ignored (measured `merge_type: APPEND` → `Message`: `stream load header 'merge_type' is not supported`).
- Other ordinary unknown headers are **ignored** and listed in response `Warnings` and `Message`.
- `columns` expressions and `where` are available (#254). Subqueries, aggregate functions, and window functions in them fail with `Status` `Fail`.

When `format=json` and a CSV-only header is present (`column_separator`, `row_delimiter` / `line_delimiter`, `enclose`, `escape`, `skip_header` / `skip_lines`), header parsing fails before a label is reserved (measured `column_separator` → `Message`: `header 'column_separator' is not valid for format=json`).

`jsonpaths` and `json_root` are **planned**; today they are ignored as unknown headers and listed in `Warnings`. `compress_type` is **planned**. The `Content-Encoding` header accepts only a missing value, an empty value, or `identity`; any other value (for example `gzip` or `zstd`) returns HTTP 200 with `Status` `Fail` and `Message` `Content-Encoding '<value>' is not supported`, before a label is reserved or a transaction starts. This check is merged on `main` and not yet released (#242). Alignment of `timezone` with the session time zone is not settled; this document does not describe that behavior.

### Response

Authentication failure returns **401** before the body is read. After the load path is entered, success, failure, and label conflicts all use HTTP **200**, with the outcome in JSON `Status`.

Settled JSON fields:

| Field | Meaning |
| --- | --- |
| `TxnId` | Load transaction id |
| `Label` | Label used for this attempt |
| `Status` | `Success`, `Fail`, or `Label Already Exists`. A single-node process does not return `Publish Timeout`. |
| `Message` | Explanation; on failure it should include the reason and up to 10 error samples (settled). Warnings are appended when present. |
| `NumberTotalRows` | Total rows |
| `NumberLoadedRows` | Rows written successfully |
| `NumberFilteredRows` | Filtered rows |
| `NumberUnselectedRows` | Rows excluded by `where`. The value is 0 when `where` is not used |
| `LoadBytes` | Bytes read |
| `LoadTimeMs` | Elapsed time in milliseconds |
| `ErrorURL` | Present when filtered-row details were written successfully; relative path `/api/_load_error_log?file=<txn_id>`. Omitted when there are no filtered rows, when begin rejects because the label is already taken, when detail write fails, or when the transaction has already timed out at the end of row processing |
| `ExistingJobStatus` | Filled only when the **begin path** rejects because the label is already taken; see below. Commit-time `LabelTaken` **omits** this field (issue [#111](https://github.com/ferrolap/ferrolap/issues/111)). |
| `Warnings` | String array; present for hints such as timeout clamping. Warnings do not change `Status` (it may still be `Success`). |
| `TwoPhaseCommit` | Always `"false"` in this milestone. |

The response JSON does not include per-stage timing fields; those fields are **planned**. Per-stage timings are written to `ferrolap_load_duration_seconds{job_kind,phase}` on `/metrics`, which is merged on `main` and not yet released (#242).

The following example matches the current JSON shape. The request loaded 1,000,000 rows and set `max_filter_ratio: 0.001` and `timeout: 7200` explicitly. `max_filter_ratio` defaults to 0; without raising it, any filtered row fails the whole load. In the example one row was filtered (ratio 1e-6), which stays under 0.001, so `Status` is still `Success`. `timeout: 7200` exceeds the 30-minute cap, is clamped, and produces `Warnings`. The filtered-row detail file was written, so the response includes `ErrorURL`. `Message` does not add a separate pointer to that URL. By U3 (data-ingestion design §8.3, settled), the load fails early when the filter ratio is exceeded mid-stream; this example assumes the filtered row is the last row, so the ratio never exceeded the cap mid-stream or at the end, and the final `Status` is `Success`.

```json
{
  "TxnId": 1003,
  "Label": "orders_20261113_001",
  "Status": "Success",
  "Message": "OK; warning: timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s",
  "Warnings": ["timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s"],
  "NumberTotalRows": 1000000,
  "NumberLoadedRows": 999999,
  "NumberFilteredRows": 1,
  "NumberUnselectedRows": 0,
  "LoadBytes": 40888898,
  "LoadTimeMs": 2144,
  "ErrorURL": "/api/_load_error_log?file=1003",
  "TwoPhaseCommit": "false"
}
```

## Label idempotency and commit-time conflicts

At begin, the label is reserved and the transaction is recorded as `PREPARE`. Concurrent requests with the same label succeed only once at begin; they do not wait until commit. A label that points at an `ABORTED` transaction can be reused.

**Begin path** (reject starting the load because the label is already taken):

| State of the transaction the existing label points to | Behavior | HTTP |
| --- | --- | --- |
| Missing, or points at an `ABORTED` transaction | Reservation succeeds; load starts | Normal |
| `PREPARE` | Begin rejects | `Status` `Label Already Exists`, `ExistingJobStatus` `"RUNNING"` |
| `VISIBLE` | Begin rejects | `Status` `Label Already Exists`, `ExistingJobStatus` `"FINISHED"` |
| `PREPARED` | Not a success path; if it appears, begin rejects | `Status` `Label Already Exists`, `ExistingJobStatus` `"PREPARED"` (two-phase commit is deferred; this state is not an official success path) |

**Commit-time conflict** (issue [#111](https://github.com/ferrolap/ferrolap/issues/111), settled, required for this milestone):

- When commit sees `LabelTaken`, the HTTP `Status` is still `Label Already Exists`, but `ExistingJobStatus` is **omitted**: it is not filled with `"UNKNOWN"`, and the transaction state is not re-read to populate the field.
- The begin path continues to fill `ExistingJobStatus` from the existing transaction state, as in the table above.

Error shape: HTTP `Status` is `Label Already Exists`. The begin path includes `ExistingJobStatus`; commit-time `LabelTaken` omits it. When the same conflict is exposed over the query protocol, the error code is **1105 / HY000** (**not** 1062). The message looks like `label '<label>' already used by txn <id> (<state>)`.

## Timeout clamping

When `timeout` exceeds the cap, it is clamped to the cap, the load continues, the response includes `Warnings` (for example that the value was clamped), and `Status` may still be `Success`. When `timeout` is omitted, `http.stream_load_default_timeout` is used. Values above the smaller of `http.stream_load_max_timeout` and `storage.txn_timeout` are clamped the same way.

## `TRUNCATE` during an in-flight load

An in-flight Stream Load and a `TRUNCATE` on the same table do not have a separately implemented conflict type or JSON field. Do not document this combination as an available `Conflict` response.

## Table models and two-phase commit

- Writes can target Duplicate columnar tables and primary-key / unique-key row tables. Primary-key / unique-key row tables are written as InsertOnly: a conflict with an existing key, or a duplicate key inside the same load, fails the whole load and does not overwrite. This write path is merged on `main` and not yet released (#222).
- `orientation=hybrid`, columnar primary-key / unique-key tables, and Duplicate row tables still fail, and are not written as Duplicate columnar tables. A Duplicate row table returns `Message` `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`; a columnar primary-key / unique-key table returns `Message` `column orientation with primary key / unique key table writes is not implemented`.
- **Two-phase commit is deferred** (#110); only the interface is reserved. A request with `two_phase_commit: true` returns HTTP 200 with JSON `Status` `Fail` and `Message` `two_phase_commit is not supported in this version`. `TwoPhaseCommit` in the response is always `"false"`, whether or not that header is present.

## Formats, resources, and error rows

**CSV**: `column_separator` defaults to `\t`; `row_delimiter` defaults to `\n`. Enclosed fields may contain the column and row delimiters. When the column count does not match the table definition, that row is filtered. An unenclosed `\N` is NULL; an empty field is the empty string. An enclosed `\N` is ordinary text.

**JSON** has three shapes, selected by the two switches above. When both are false (default), the whole body is one JSON object. With `strip_outer_array=true`, the body is an array and each element is imported as an object. With `read_json_by_line=true`, each line is one object. An empty body, a whitespace-only body, and `[]` in array mode are successful 0-row loads and still commit a new version with no data files.

Keys match column names case-insensitively. A missing key becomes NULL; if the target column is `NOT NULL`, the row is filtered. Extra keys are ignored. Two keys that fold to the same name after case folding (including exact duplicates, and including extra keys that are not in the table) filter the row. Keys for columns not listed in `columns` are not read from the JSON object.

Numbers keep their original literal text from the body, then use the same text conversion rules as CSV. Strings use the unescaped content; content that is exactly `\N` is not NULL. JSON `null` is SQL NULL. Objects and arrays are first compacted to JSON text. Writing that text into `VARCHAR` stores it; writing into `INT` and similar columns that cannot accept an object filters the row and does not write NULL, regardless of `strict_mode`. When writing into a `JSON` column, the outermost object or array counts as level 1; more than 127 levels filters the row (does not write NULL, and is independent of `strict_mode`); exactly 127 levels can be stored. Level 128 is filtered. Ignored extra keys are not depth-checked. A string whose content is not valid JSON, when written into a `JSON` column, still follows the scalar rules: nullable column and `strict_mode` false → NULL; otherwise the row is filtered.

NDJSON empty lines and whitespace-only lines (including whitespace-only lines longer than 1 MiB) are skipped and count neither toward total rows nor toward filtered rows. When a single record exceeds 1 MiB (1,048,576 bytes): a non-whitespace NDJSON oversize line is a filtered row; an oversize single object or array element fails the whole load. NDJSON byte length excludes the trailing `\n` and a `\r` immediately before it; other whitespace inside the line counts.

**Type conversion**: Planned to share the same conversion rules as queries. `VARCHAR(n)` length is counted in characters (utf8mb4). Integer overflow is a conversion failure. How `DECIMAL` values outside precision or scale are handled, and how `VARBINARY` is encoded in CSV, are not fully settled; this document does not expand on them.

**Concurrency and memory**: HTTP Stream Load and SQL `INSERT` share `[server] max_concurrent_loads` (default 16). A slot is taken before the load starts and released when the load ends, fails, hits a label conflict, is cancelled, times out, or the task exits. When the limit is full, HTTP returns `Status` `Fail` with `Message` `server.max_concurrent_loads is full` and does not start the load. Behavior when a single load exceeds its effective memory limit still follows the storage implementation; most related memory config keys currently appear only in the sample config and are not all wired into the config struct.

**Error rows and error log**:

- Failure responses attach up to 10 error samples in `Message`. Success responses do not attach error samples.
- When there are filtered rows, the server writes details under the table storage path `load_error_log/<txn_id>.log` before entering a terminal state. On successful write, the response includes `ErrorURL` and the transaction record stores `error_log_ref`. On write failure or when writing exceeds `min(remaining transaction time, 30 seconds)`, `ErrorURL` is omitted and `Warnings` / `Message` append `error log not saved: ...` (timeout reason `timeout`); the original success or failure of the load is unchanged. If the transaction deadline has already passed when row processing ends, details are not written and that warning is not added.
- Details keep at most the first 1000 rows and at most 64 MiB. When truncated, the file ends with a truncation note and `Warnings` is `error log truncated: saved <saved> of <filtered> filtered rows`. The cap and the 3-day retention are constants, not config-file settings.
- Download is described in [HTTP Endpoints for Loading and Compaction](./http-interfaces.en.md) and the [HTTP API Reference](../reference/api/http.en.md) under `GET /api/_load_error_log`.

## curl examples

The CSV and JSON examples below can be used against a listening `ferrolapd`. They use `-X PUT`; without it, `--data-binary` would send POST and return 405.

CSV:

```bash
curl --location-trusted -X PUT \
  -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -H "Expect: 100-continue" \
  -H "label: orders_20261113_001" \
  -H "format: csv" \
  -H "column_separator: ," \
  -H "columns: id,name,amount" \
  --data-binary @orders.csv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

Line-delimited JSON:

```bash
curl --location-trusted -X PUT \
  -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -H "Expect: 100-continue" \
  -H "label: orders_json_001" \
  -H "format: json" \
  -H "read_json_by_line: true" \
  --data-binary @orders.ndjson \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

## Current limits

- If the client disconnects mid-request, or the body is idle longer than this request’s `timeout`, a reserved label is aborted and does not remain stuck.
- Primary-key / unique-key row tables can be written; `orientation=hybrid` and columnar primary-key / unique-key tables still fail and are not written as Duplicate tables.
- When there are filtered rows, a failure `Message` may still attach up to 10 samples; when detail write succeeds, `ErrorURL` is present as well.
- `jsonpaths` and `json_root` are **planned**.

SQL `INSERT` remains available; see [Loading Data](./data-loading.en.md).

## Related references

- [Loading Data](./data-loading.en.md)
- [Loading Data with FILES()](./files-table-function.en.md)
- [HTTP Endpoints for Loading and Compaction](./http-interfaces.en.md)
- [Data Compaction (Off by Default; Manual Trigger)](./compaction.en.md)
- [HTTP API Reference](../reference/api/http.en.md)
- [Connecting to Ferrolap](./connect.en.md)
- [Quick Start](./quick-start.en.md)
- [Creating Tables and Table Models](./tables.en.md)
- [DML Reference](../reference/sql/dml.en.md)
