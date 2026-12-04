---
title: 与导入相关的 HTTP 入口
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M6
last_updated: 2026-12-04
---

# 与导入相关的 HTTP 入口

本文面向阶段 0，软件尚未发布。只列出用户在导入与 Compaction 场景中会用到的 HTTP 路径，以及带配置启动 `ferrolapd` 之后的真实行为。不枚举内部实现细节。

`ferrolapd --config` 会按配置监听 HTTP。`http.enabled` 默认为 true，`http.port` 默认为 8030，两项都已进入 `HttpConfig`，启动时生效。`http.enabled = false` 时不绑定 HTTP；MySQL 仍按 `mysql.enabled`（默认 true）在 `mysql.port`（默认 9030）监听，进程保持运行，并在 SIGTERM / SIGINT 之后关闭。

## 存活检查：`GET /api/health`

只有这一条路径，不另拆存活和就绪。没有鉴权。响应是 `application/json`。`live` 在能够回答时恒为 true。`ready` 仅在 `status` 为 `ok` 时为 true。HTTP 状态码跟随下面三种状态：

| `status` | HTTP | 何时出现 |
| --- | --- | --- |
| `starting` | 503 | MetaStore 尚未打开，或 MySQL 已启用但端口尚未在监听 |
| `shutting_down` | 503 | 进程正在关闭 |
| `ok` | 200 | MetaStore 已打开、尚未关闭，且 MySQL 已禁用或已在监听 |

字段还有 `checks.metastore`（`starting` / `open` / `closed`）、`checks.listeners.http`（能回答时为 `listening`）、`checks.listeners.mysql`（`listening` / `not_listening` / `disabled`）和 `checks.shutting_down`。HTTP 在 MetaStore 打开之前就能回答，因此启动过程中可以先看到 503 `starting`。

```bash
curl -i "http://127.0.0.1:8030/api/health"
```

就绪时正文形如：

```json
{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}
```

## 指标：`GET /metrics`

Prometheus 文本。刮取不为了填指标去加载 Snapshot。没有 `process_*`，也没有 `ferrolap_build_info`。

存储系列的名称和口径保持不变：

| 系列 | 含义（简述） |
| --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` / `_entries` / `_capacity` | 快照缓存 |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` / `_entries` / `_used_bytes` / `_capacity_bytes` | Parquet 元数据缓存 |
| `ferrolap_staging_gc_scanned_total` / `_deleted_total` / `_retained_total` / `_failed_total` / `_rounds_skipped_total` / `_last_run_timestamp_seconds` | 暂存回收 |
| `ferrolap_table_files` / `ferrolap_table_manifests` | 各表当前文件数与 Manifest 数 |
| `ferrolap_gc_retained_snapshots` / `_live_manifests` / `_live_files` / `_orphan_files` / `_orphan_bytes` / `_last_success_timestamp_seconds` / `_delete_failures_total` | 按表的 Snapshot 保留与孤儿回收 |

按表系列的标签目前是 `table_id`。

已经接线、会随连接和语句变化的系列：

| 系列 | 含义 |
| --- | --- |
| `ferrolap_connections{protocol}` | 当前连接数。`protocol` 为 `mysql` 或 `http`，按 TCP 连接计，不是按请求计 |
| `ferrolap_connections_accepted_total{protocol}` | 已接受的连接 |
| `ferrolap_connections_rejected_total{protocol,reason}` | 拒绝的连接。`reason` 为 `access_denied`、`limit`、`closing`、`invalid` |
| `ferrolap_queries_total{protocol,stmt_kind,status}` | 已结束的语句。`stmt_kind` 为 `select`、`insert`、`ddl`、`other`；`status` 为 `ok`、`error`、`cancelled`、`timeout` |
| `ferrolap_query_duration_seconds` | 语句耗时直方图，标签 `stmt_kind`。桶上界为 0.005、0.01、0.025、0.05、0.1、0.25、0.5、1、2.5、5、10、30、60、120、300、600 秒，以及 `+Inf` |

QPS 用 `rate(ferrolap_queries_total[...])` 计算，没有单独的 QPS gauge。当前语句计数来自 MySQL 会话，`protocol="http"` 的查询计数保持 0。

导入系列会输出。SQL `INSERT` 计入 `ferrolap_load_requests_total{job_kind="insert",status}`。`job_kind` 还有 `stream_load` 和 `files`，以及行数、字节、阶段耗时、`ferrolap_load_in_flight`、`ferrolap_load_timeout_clamped_total`。除 `INSERT` 的请求计数外，这些导入计数当前保持 0：HTTP Stream Load 与 `FILES()` 还没有接到这条路径上。

Compaction 系列 `ferrolap_compaction_requests_total{kind,status}` 和 `ferrolap_compaction_in_flight{kind}` 会输出。`kind` 为 `data` 或 `manifest_merge`。当前没有任务去增加它们，数值保持 0。

没有单独的导入作业查询 HTTP 接口。导入历史类 `SHOW` / 系统表 **不在本里程碑提供**。

## Stream Load：`PUT /api/{db}/{table}/_stream_load`

**尚未提供。** 适配层没有注册该路由。`ferrolap_http::stream_load` 只是调用 `execute_stream_load` 脚手架。接口说明见 [Stream Load](./stream-load.md)。

## 错误日志：`GET /api/_load_error_log`

**尚未提供。** 本里程碑计划：每次导入只保存前 N 条错误行，超出部分只计数、不保存（已定）；N 可配置，设计建议默认 1000、配置名 `http.load_error_log_max_rows`（**仅为建议，尚未确定**，当前配置中没有这一项）。错误行写入 `<data_dir>/load_error_log/<txn_id>.log`（本地文件，不进入对象存储、不受快照回收管理）。只有存在错误行时，响应才带 `ErrorURL`，没有则不返回；仅失败响应的 `Message` 另附前 10 条错误样本（已定，见 M6 P0 清单）。成功响应不在 `Message` 中附带错误样本。`ErrorURL` 指向：

```text
GET /api/_load_error_log?file=<txn_id>
```

计划要求该路径需要认证。示例配置中的 `http.load_error_log_max_size`、`http.load_error_log_retention` 目前未被解析。全量日志、分页与把日志放到对象存储，不在本里程碑范围。

## 手动 Compaction：`POST /api/{db}/{table}/_compact`

**尚未提供。** 计划与 SQL `ADMIN COMPACT TABLE` 等价，鉴权同 Stream Load，不受 `[storage.compaction] enabled` 开关限制。同一表已有 Compaction 在运行时不重复启动；立即返回 JSON（`Status`、`TxnId`、`Message`），不等待完成。说明见 [数据 Compaction](./compaction.md)。指标里的 Compaction 系列目前只是占位，见上文。

## 本里程碑不提供的 HTTP 路径

两阶段提交相关的 `/api/transaction/*` **不在本里程碑提供**。即使请求头带上 `two_phase_commit`，本里程碑也只计划返回不支持，且响应里 `TwoPhaseCommit` 恒为 `"false"`。不要把这些路径当作已发布接口。

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [FILES() 表函数](./files-table-function.md)
- [数据 Compaction](./compaction.md)
