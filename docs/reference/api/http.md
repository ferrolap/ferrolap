---
title: HTTP API 参考
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "2"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# HTTP API 参考

> 软件尚未发布。本文按 `main` 上当前代码核对路径、方法、请求头、响应字段、状态码与鉴权行为，只描述代码中确实存在的行为。

本文列出进程对外提供的 HTTP 路径：`GET /api/health`、`GET /metrics`、Stream Load（含错误明细下载）和手动 Compaction。

`ferrolapd --config` 在 `http.enabled = true`（默认）时监听 `http.port`（默认 **8030**）。本文示例使用 `127.0.0.1:8030`。MySQL 协议端口（默认 **9030**）与 HTTP 分开；客户端兼容说明见[兼容性与已知限制](../compatibility.md)和[连接与客户端](../../user-guide/connect.md)。

导入操作说明见[用 Stream Load 导入数据](../../user-guide/stream-load.md)。建表示例见 [DDL 参考](../sql/ddl.md)。

功能状态标注：**main 上已合入，尚未发布**、**规划中**；暂缓的能力标为 **暂缓**。

## 1. 路径一览

| 方法 | 路径 | 鉴权 | 状态 | 说明 |
| --- | --- | --- | --- | --- |
| `GET` | `/api/health` | 无 | main 上已合入，尚未发布 | 存活与就绪；JSON |
| `GET` | `/metrics` | 无 | main 上已合入，尚未发布 | Prometheus 文本 |
| `PUT` | `/api/{db}/{table}/_stream_load` | HTTP Basic | main 上已合入，尚未发布 | Stream Load；成功或失败时 HTTP 多为 200，结果在 JSON `Status` |
| `GET` | `/api/_load_error_log?file={txn_id}` | HTTP Basic | main 上已合入，尚未发布 | 下载某次 Stream Load 的过滤行明细（`ErrorURL` 指向此处） |
| `POST` | `/api/{db}/{table}/_compact` | HTTP Basic | main 上已合入，尚未发布 | 手动触发数据 Compaction；立即返回 JSON，不等待合并结束 |
| `GET` | `/api/cluster/status` | 无 | main 上已合入，尚未发布 | 只读集群节点状态；JSON，不含凭据或 Secret（#269） |

错误方法返回 **405 Method Not Allowed**，并带 `Allow` 头：

| 路径 | `Allow` |
| --- | --- |
| `/api/health`、`/metrics`、`/api/_load_error_log`、`/api/cluster/status` | `GET,HEAD` |
| `/api/{db}/{table}/_stream_load` | `PUT` |
| `/api/{db}/{table}/_compact` | `POST` |

两阶段提交相关的 `/api/transaction/*`：**暂缓**，`main` 上尚未注册该路由。

## 2. 鉴权

`/api/health`、`/metrics` 与 `/api/cluster/status` **不要求**鉴权。

Stream Load、错误明细下载与手动 Compaction 使用 **HTTP Basic**，账户与 MySQL 协议共用 `[[auth.users]]`。`Authorization` 的方案名只接受 `Basic ` 与 `basic `（后面带一个空格）；其他写法（例如 `BASIC`）按认证失败处理，返回 401。

行为：

| 情形 | HTTP | 正文（`text/plain; charset=utf-8`） |
| --- | --- | --- |
| 未带 `Authorization` | 401 | `Access denied for user '' (using password: NO)` |
| 用户名或口令错误 | 401 | `Access denied for user '<user>' (using password: YES)` |
| 用户名为空但带了口令 | 401 | `Access denied for user '' (using password: YES)` |

Stream Load 的认证失败发生在读取请求体之前。认证失败响应**没有** `WWW-Authenticate` 头。

引擎尚未挂接（启动早期）时，Stream Load 与手动 Compaction 不校验鉴权，直接返回 HTTP 200 与 JSON `Status` 为 `Fail`、`Message` 为 `server is not ready`；错误明细下载返回 HTTP 500 与纯文本 `server is not ready`。

`root` 且 `password_sha1 = ""` 时，Basic 用户名为 `root`、口令为空即可，例如：

```bash
curl -sS -u root: "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

## 3. `GET /api/health`

只有这一条健康检查路径，不另拆存活和就绪。响应 `Content-Type` 为 `application/json`。

| `status` | HTTP | `live` | `ready` | 何时出现 |
| --- | --- | --- | --- | --- |
| `ok` | 200 | `true` | `true` | MetaStore 已打开且未关闭，且 MySQL 已禁用或已在监听 |
| `starting` | 503 | `true` | `false` | MetaStore 尚未打开，或 MySQL 已启用但端口尚未监听 |
| `shutting_down` | 503 | `true` | `false` | 进程正在关闭 |

字段：

| 字段 | 含义 |
| --- | --- |
| `status` | `ok` / `starting` / `shutting_down` |
| `live` | 能回答请求即为 `true` |
| `ready` | 仅在 `status` 为 `ok` 时为 `true` |
| `checks.metastore` | `starting` / `open` / `closed` |
| `checks.listeners.http` | 能回答时为 `listening` |
| `checks.listeners.mysql` | `listening` / `not_listening` / `disabled` |
| `checks.shutting_down` | 布尔值 |

HTTP 在 MetaStore 打开之前即可回答，因此启动过程中可能先看到 503 `starting`。

```bash
curl -i "http://127.0.0.1:8030/api/health"
```

就绪时正文：

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

`POST` / `PUT` 该路径返回 405。

## 4. `GET /metrics`

Prometheus 文本。`Content-Type` 为 `text/plain; version=0.0.4; charset=utf-8`。刮取不为填指标去加载 Snapshot。没有 `process_*`，也没有 `ferrolap_build_info`。

### 4.1 存储与表头系列

| 系列 | 含义（简述） |
| --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` / `_entries` / `_capacity` | 快照缓存 |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` / `_entries` / `_used_bytes` / `_capacity_bytes` | Parquet 元数据缓存 |
| `ferrolap_staging_gc_scanned_total` / `_deleted_total` / `_retained_total` / `_failed_total` / `_rounds_skipped_total` / `_last_run_timestamp_seconds` | 暂存回收 |
| `ferrolap_table_files` / `ferrolap_table_manifests` | 各表当前文件数与 Manifest 数（表头运维 gauge） |
| `ferrolap_gc_retained_snapshots` / `_live_manifests` / `_live_files` / `_orphan_files` / `_orphan_bytes` / `_last_success_timestamp_seconds` / `_delete_failures_total` | 按表的 Snapshot 保留与孤儿回收 |

按表系列的标签目前仅为 `table_id`。

### 4.2 连接与查询系列

| 系列 | 含义 |
| --- | --- |
| `ferrolap_connections{protocol}` | 当前连接数；`protocol` 为 `mysql` 或 `http`，按 TCP 连接计 |
| `ferrolap_connections_accepted_total{protocol}` | 已接受的连接 |
| `ferrolap_connections_rejected_total{protocol,reason}` | 拒绝的连接；`reason` 为 `access_denied`、`limit`、`closing`、`invalid` |
| `ferrolap_queries_total{protocol,stmt_kind,status}` | 已记录的语句；`stmt_kind` 为 `select`、`insert`、`ddl`、`other`；`status` 为 `ok`、`error`、`cancelled`、`timeout` |
| `ferrolap_query_duration_seconds` | 语句耗时直方图，标签 `stmt_kind` |

QPS 用 `rate(ferrolap_queries_total[...])` 计算，没有单独的 QPS gauge。`protocol="http"` 的查询计数保持 0。

### 4.3 导入与 Compaction 系列

| 系列 | 含义 |
| --- | --- |
| `ferrolap_load_requests_total{job_kind,status}` | 导入请求；`job_kind` 为 `stream_load`、`insert`、`files`；`status` 为 `success`、`fail`、`label_exists`、`resource_exhausted` |
| `ferrolap_load_timeout_clamped_total` | Stream Load 的 `timeout` 被截断的次数 |
| `ferrolap_load_rows_total{job_kind}` / `ferrolap_load_filtered_rows_total{job_kind}` / `ferrolap_load_bytes_total{job_kind}` | 成功的 HTTP Stream Load 累加已写入行数、过滤行数与读取字节数 |
| `ferrolap_load_null_converted_rows_total{job_kind}` | 已输出；当前没有路径写入非 0 值 |
| `ferrolap_load_in_flight{job_kind}` | 已输出；当前没有路径调用开始/结束计数，保持 0 |
| `ferrolap_load_duration_seconds{job_kind,phase}` | 导入阶段耗时直方图；`phase` 为 `read`、`write`、`commit`。只有已开始事务的 HTTP Stream Load 记录阶段耗时 |
| `ferrolap_compaction_requests_total{kind,status}` / `ferrolap_compaction_in_flight{kind}` | Compaction；`kind` 为 `data` 或 `manifest_merge`；`status` 为 `started`、`already_running`、`success`、`fail` |

HTTP Stream Load 计入 `job_kind="stream_load"`。成功导入后 `ferrolap_load_requests_total{job_kind="stream_load",status="success"}` 增加；`timeout` 截断后 `ferrolap_load_timeout_clamped_total` 增加。

### 4.4 Iceberg 与行存缓存系列

| 系列 | 类型 | 含义 |
| --- | --- | --- |
| `ferrolap_iceberg_manifests_total` / `ferrolap_iceberg_manifests_pruned_total` | counter | Iceberg Manifest 总数与被裁剪数 |
| `ferrolap_iceberg_files_total` / `ferrolap_iceberg_files_pruned_total` | counter | Iceberg 数据文件总数与被裁剪数 |
| `ferrolap_iceberg_cache_hits_total` / `ferrolap_iceberg_cache_misses_total` / `ferrolap_iceberg_cache_evictions_total` | counter | Iceberg 元数据缓存命中、未命中与淘汰 |
| `ferrolap_row_pk_index_cache_hits_total` / `_misses_total` | counter | 行存主键索引缓存命中与未命中 |
| `ferrolap_row_pk_index_cache_entries` / `_capacity` | gauge | 行存主键索引缓存条目数与容量 |
| `ferrolap_row_page_cache_hits_total` / `_misses_total` | counter | 行存页缓存命中与未命中 |
| `ferrolap_row_page_cache_entries` / `_capacity` | gauge | 行存页缓存条目数与容量 |

```bash
curl -i "http://127.0.0.1:8030/metrics"
```

`POST` / `PUT` 该路径返回 405。

## 5. Stream Load：`PUT /api/{db}/{table}/_stream_load`

```text
PUT /api/{db}/{table}/_stream_load
```

只注册 **PUT**。`POST` / `GET` 返回 405，`Allow: PUT`。

一次 Stream Load 对应一次快照提交。目标表可以是**明细（Duplicate）列存表**，也可以是 **`PRIMARY KEY` / `UNIQUE KEY` 行存表**（#222，main 上已合入，尚未发布）。主键 / 唯一键行存表按只插入写入：出现重复键时整次导入失败，不做覆盖写。`orientation=hybrid`、列存主键 / 唯一键表等其余组合返回失败，不会按明细表静默追加。

### 5.1 认证与 Expect

使用 HTTP Basic（见第 2 节）。认证失败返回 **401**，且发生在读取请求体之前；带 `Expect: 100-continue` 时，失败路径不会先发 100。成功路径在 `Expect: 100-continue` 下先收到 `100 Continue`，再收到 `200` 与 JSON 正文。

库或表不存在、请求头无法接受、请求体超限等，返回 **200** 且 JSON `Status` 为 `Fail`（此时可能尚未预占 label）。

### 5.2 请求体

可带 `Content-Length`，也可用 `Transfer-Encoding: chunked`。请求体按流读取，不落盘。大小上限为 `http.stream_load_max_bytes`（默认 **10GB**）。

声明的 `Content-Length` 超过上限时，在读取请求体之前返回 200 与：

```json
{"TxnId":0,"Label":"oversize1","Status":"Fail","Message":"request body exceeds the stream load byte limit (10737418240)",...,"TwoPhaseCommit":"false"}
```

空请求体（CSV）为 0 行成功提交，`Status` 为 `Success`。

支持 CSV 与 JSON。省略 `format` 与 `format=csv` 相同。其他 `format` 值失败。

请求体不解码压缩。`Content-Encoding` 缺失、为空，或逗号分隔的编码全部为 `identity`（不区分大小写）时接受；其他编码（如 `gzip`）在预占 label、事务或并发名额之前返回 200，`Status` 为 `Fail`，`Message` 形如 `Content-Encoding 'gzip' is not supported`。

### 5.3 支持的请求头

名称不区分大小写。

| 请求头 | 行为 |
| --- | --- |
| `label` | 库内唯一的幂等键，保留 3 天；省略时服务端生成；空值失败 |
| `format` | 省略或 `csv`；`json`；其他值失败（`format=parquet` → `Message`：`format=parquet is not supported`） |
| `column_separator` | CSV 列分隔符，默认制表符 `\t` |
| `row_delimiter` / `line_delimiter` | CSV 行分隔符，默认 `\n`；两者都写且值不同则失败 |
| `columns` | 列名映射，CSV 与 JSON 共用。可以包含 `目标列 = 表达式` 形式的赋值；表达式在预占 label 之前校验。`columns` 表达式：main 上已合入，尚未发布（#254） |
| `where` | 行过滤谓词。不满足条件的行不写入，计入 `NumberUnselectedRows`。子查询、聚合、窗口函数等不支持的写法在预占 label 之前失败。`where`：main 上已合入，尚未发布（#254） |
| `skip_header` / `skip_lines` | 跳过 CSV 表头行数 |
| `enclose` / `escape` | CSV 包围符与转义符（单字节）。单字节 `column_separator` 与 `enclose` 相同时失败 |
| `strip_outer_array` | JSON 数组开关 |
| `read_json_by_line` | NDJSON 开关 |
| `max_filter_ratio` | 过滤行比例上限，默认 0 |
| `strict_mode` | 默认 `false` |
| `timeout` | 秒；省略时用 `http.stream_load_default_timeout`（默认 10 分钟）；超过 `http.stream_load_max_timeout` 与 `storage.txn_timeout` 中较小者时截断并写入 `Warnings` |
| `two_phase_commit` | `true` 时失败（`Message`：`two_phase_commit is not supported in this version`） |

`format=json` 时带 CSV 专用头（`column_separator`、`row_delimiter` / `line_delimiter`、`enclose`、`escape`、`skip_header` / `skip_lines`）会失败。CSV 下 `strip_outer_array` 或 `read_json_by_line` 为 true 会失败；为 false 时按未知头忽略并写入 `Warnings`。

语义性不支持头（`merge_type`、`partial_columns`、`partitions`、`delete`、`sequence_col`、`hidden_columns`）返回失败，不静默忽略。`merge_type: APPEND` → `Message`：`stream load header 'merge_type' is not supported`。

其余未知头被忽略，并出现在 `Warnings` / `Message` 中（`foo_bar: 1` → `Warnings`：`["unknown header 'foo_bar' ignored"]`，`Status` 仍可为 `Success`）。`jsonpaths` 与 `json_root` 目前按未知头处理。

### 5.4 响应

认证失败：**401**，纯文本（见第 2 节）。

进入导入路径后，无论成功、失败还是 label 冲突，HTTP 状态码均为 **200**，`Content-Type` 为 `application/json`，结果在 JSON 字段中：

| 字段 | 含义 |
| --- | --- |
| `TxnId` | 事务编号；未开始时为 `0` |
| `Label` | 本次 label；部分失败路径可能为空串 |
| `Status` | `Success`、`Fail` 或 `Label Already Exists` |
| `Message` | 说明；可含警告与错误样本 |
| `NumberTotalRows` / `NumberLoadedRows` / `NumberFilteredRows` | 读到的数据行数、写入行数与被拒绝行数 |
| `NumberUnselectedRows` | 被 `where` 排除的行数；未使用 `where` 时为 0 |
| `LoadBytes` / `LoadTimeMs` | 读取字节与耗时 |
| `TwoPhaseCommit` | 恒为 `"false"` |
| `ExistingJobStatus` | 仅 begin 路径 label 冲突时出现（`RUNNING`、`FINISHED`、`PREPARED`、`ABORTED`） |
| `Warnings` | 非致命警告数组；有则出现 |
| `ErrorURL` | 有过滤行且明细写入成功时出现，相对路径 `/api/_load_error_log?file=<txn_id>`；begin 时 label 冲突不出现 |

### 5.5 示例

建表示例：

```sql
CREATE DATABASE demo;
USE demo;
CREATE TABLE orders (id BIGINT, name VARCHAR(64), amount DECIMAL(18, 2)) DUPLICATE KEY (id);
```

CSV（默认制表符分隔）：

```bash
printf '1\talice\t10.50\n2\tbob\t20.00\n' > /tmp/orders.tsv
curl -sS -u root: -H "Expect: 100-continue" -H "label: orders_csv_ok" -H "format: csv" \
  -T /tmp/orders.tsv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

成功响应形如：

```json
{"TxnId":1,"Label":"orders_csv_ok","Status":"Success","Message":"OK","NumberTotalRows":2,"NumberLoadedRows":2,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":26,"LoadTimeMs":5,"TwoPhaseCommit":"false"}
```

逗号分隔 CSV 需加 `column_separator: ,`。JSON 对象：

```bash
curl -sS -u root: -X PUT -H "label: orders_json_obj" -H "format: json" \
  --data-binary '{"id":5,"name":"erin","amount":50.00}' \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

JSON 数组需 `strip_outer_array: true`。NDJSON 需 `read_json_by_line: true`。

### 5.6 label 冲突

同一 `label` 再次导入：

```json
{"TxnId":1,"Label":"orders_csv_ok","Status":"Label Already Exists","Message":"label 'orders_csv_ok' already used by txn 1 (VISIBLE)","NumberTotalRows":0,"NumberLoadedRows":0,"NumberFilteredRows":0,"NumberUnselectedRows":0,"LoadBytes":0,"LoadTimeMs":0,"TwoPhaseCommit":"false","ExistingJobStatus":"FINISHED"}
```

### 5.7 常见失败

| 情形 | HTTP | `Status` | `Message`（摘要） |
| --- | --- | --- | --- |
| 未鉴权 / 口令错误 | 401 | （非 JSON） | `Access denied for user ...` |
| 引擎尚未就绪 | 200 | `Fail` | `server is not ready` |
| 库不存在 | 200 | `Fail` | `database 'nodb' not found` |
| 表不存在 | 200 | `Fail` | `table 'demo.missing' not found` |
| 不支持的 `format` | 200 | `Fail` | `format=parquet is not supported` |
| 不支持的 `Content-Encoding` | 200 | `Fail` | `Content-Encoding 'gzip' is not supported` |
| 不支持的语义头 | 200 | `Fail` | `stream load header 'merge_type' is not supported` |
| `two_phase_commit: true` | 200 | `Fail` | `two_phase_commit is not supported in this version` |
| `Content-Length` 超限 | 200 | `Fail` | `request body exceeds the stream load byte limit (10737418240)` |
| 并发达到 `server.max_concurrent_loads` | 200 | `Fail` | `server.max_concurrent_loads is full` |
| 主键 / 唯一键行存表出现重复键 | 200 | `Fail` | 含 `Duplicate entry` |

`timeout: 7200` 超过上限时仍可 `Success`，并带 `Warnings`，例如：`timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s`。

有过滤行且 `max_filter_ratio` 允许时，`Status` 可为 `Success`，并带 `ErrorURL`（例如 `"/api/_load_error_log?file=8"`）。

## 6. 错误明细：`GET /api/_load_error_log`

```text
GET /api/_load_error_log?file=<txn_id>
```

`file` 必须是唯一查询参数，值为不带前导零的十进制 u64（`0` 除外）。`ErrorURL` 不含主机与端口。

鉴权同 Stream Load。下载不占用 `server.max_concurrent_loads`。

| 情形 | HTTP | 正文 |
| --- | --- | --- |
| 引擎尚未就绪 | 500 | `server is not ready` |
| 缺少或错误的 Basic | 401 | Access denied ... |
| `file` 缺失、`file=01`、多余参数等 | 400 | `invalid file query parameter` |
| 事务不存在、不是 Stream Load、明细不存在或已满 3 天 | 404 | `error log not found` |
| 查询事务或读取明细失败 | 500 | `failed to read error log` |
| 成功 | 200 | 明细文本 |

成功时响应头：`Content-Type: text/plain; charset=utf-8`，`Content-Disposition: attachment; filename="load_error_log_<txn_id>.log"`，`X-Content-Type-Options: nosniff`，并带 `Content-Length`。错误响应为纯文本。

```bash
curl -sS -u root: -D - -o /tmp/err.log \
  "http://127.0.0.1:8030/api/_load_error_log?file=8"
```

## 7. 手动 Compaction：`POST /api/{db}/{table}/_compact`

```text
POST /api/{db}/{table}/_compact
```

只注册 **POST**。该路径与 SQL `ADMIN COMPACT TABLE` 共用同一启动入口，不读取 `storage.compaction.enabled`。请求体不使用。鉴权同 Stream Load（见第 2 节），认证失败返回 401。

接口立即返回 JSON，不等待合并结束。除认证失败外，HTTP 状态码为 **200**，`Content-Type` 为 `application/json`。响应字段：

| 字段 | 含义 |
| --- | --- |
| `Status` | `Success`、`OK` 或 `Fail` |
| `TxnId` | 维护事务编号；没有事务时为 `null` |
| `Message` | 说明 |

| 情形 | `Status` | `TxnId` | `Message` |
| --- | --- | --- | --- |
| 已启动 | `Success` | 新的维护事务编号 | `compaction started` |
| 同一表已有任务 | `Success` | 该表当前进行中的维护事务编号 | `compaction already running` |
| 没有需要合并的文件 | `OK` | `null` | `no compaction needed` |
| 库或表不存在，或启动失败 | `Fail` | `null` | 错误原因 |
| 引擎尚未就绪 | `Fail` | `null` | `server is not ready` |

```bash
curl -sS -u root: -X POST "http://127.0.0.1:8030/api/demo/orders/_compact"
```

## 8. 集群状态：`GET /api/cluster/status`

状态：main 上已合入，尚未发布（#269）。

只读返回集群中已注册节点的状态，不含凭据或 Secret，不要求鉴权。只支持 `GET`（以及 `HEAD`），其它方法返回 405，`Allow` 为 `GET,HEAD`。

| 情形 | HTTP 状态 | 响应体 |
| --- | --- | --- |
| 成功 | 200 | `status` 为 `ok`，并含 `active_compute_nodes`、`total_nodes`、`distributed_sql_enabled`、`nodes` |
| 引擎尚未挂上 | 503 | `{"status":"error","message":"server is not ready"}` |
| 读取元数据失败且可重试 | 503 | `status` 为 `error`，`message` 为错误原因 |
| 读取元数据失败且不可重试 | 500 | `status` 为 `error`，`message` 为错误原因 |

- `active_compute_nodes`：状态为 `Active` 且带 compute 角色的节点数。
- `total_nodes`：已注册节点总数。单机未注册节点时为 0，`nodes` 为空数组。
- `nodes` 中每个节点含 `node_id`、`state`（`Joining`、`Active`、`Draining` 或 `Decommissioned`）、`roles`（`metadata`、`compute` 两个布尔值）、`addrs`（`rpc`、`flight`、`mysql`、`http`）和 `resources`（`cpu_cores`、`memory_bytes`、`cache_bytes`）。

```bash
curl -sS "http://127.0.0.1:8030/api/cluster/status"
```

SQL 侧的等价查询见 [DDL 参考](../sql/ddl.md)第 7 节的 `SHOW COMPUTE NODES`。

## 9. 暂缓的路径

- `/api/transaction/*`：**暂缓**，`main` 上尚未注册。

## 相关参考

- [用 Stream Load 导入数据](../../user-guide/stream-load.md)
- [与导入相关的 HTTP 入口](../../user-guide/http-interfaces.md)
- [导入数据](../../user-guide/data-loading.md)
- [快速开始](../../user-guide/quick-start.md)
- [连接与客户端](../../user-guide/connect.md)
- [DDL 参考](../sql/ddl.md)
- [DML 参考](../sql/dml.md)
- [类型参考](../sql/types.md)
- [建表与表模型](../../user-guide/tables.md)
- [兼容性与已知限制](../compatibility.md)
- [术语表](../../glossary.md)
