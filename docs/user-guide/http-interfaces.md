---
title: 与导入相关的 HTTP 入口
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# 与导入相关的 HTTP 入口

本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。只列出用户在导入与 Compaction 场景中会用到的 HTTP 路径，以及 `ferrolapd --config` 启动之后的真实行为。不枚举内部实现细节。

`ferrolapd --config` 会监听 HTTP。`http.enabled` 默认为 true，`http.port` 默认为 8030，两项都已进入 `HttpConfig`，启动时生效。`http.enabled = false` 时不绑定 HTTP；MySQL 仍按 `mysql.enabled`（默认 true）在 `mysql.port`（默认 9030）监听，进程保持运行，并在 SIGTERM / SIGINT 之后关闭。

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
| `ferrolap_table_files` / `ferrolap_table_manifests` | 各表当前文件数与 Manifest 数（表头运维 gauge） |
| `ferrolap_gc_retained_snapshots` / `_live_manifests` / `_live_files` / `_orphan_files` / `_orphan_bytes` / `_last_success_timestamp_seconds` / `_delete_failures_total` | 按表的 Snapshot 保留与孤儿回收 |

标签目前仅为 `table_id`（适用于按表系列）。

已经接线、会随连接和语句变化的系列：

| 系列 | 含义 |
| --- | --- |
| `ferrolap_connections{protocol}` | 当前连接数。`protocol` 为 `mysql` 或 `http`，按 TCP 连接计，不是按请求计 |
| `ferrolap_connections_accepted_total{protocol}` | 已接受的连接 |
| `ferrolap_connections_rejected_total{protocol,reason}` | 拒绝的连接。`reason` 为 `access_denied`、`limit`、`closing`、`invalid` |
| `ferrolap_queries_total{protocol,stmt_kind,status}` | 已记录的语句。`stmt_kind` 为 `select`、`insert`、`ddl`、`other`；`status` 为 `ok`、`error`、`cancelled`、`timeout` |
| `ferrolap_query_duration_seconds` | 语句耗时直方图，标签 `stmt_kind`。桶上界为 0.005、0.01、0.025、0.05、0.1、0.25、0.5、1、2.5、5、10、30、60、120、300、600 秒，以及 `+Inf` |

QPS 用 `rate(ferrolap_queries_total[...])` 计算，没有单独的 QPS gauge。MySQL 协议在每条语句到达终态时计入一次，终态为成功、失败、超时或取消，耗时包含结果流执行完的时间。嵌入式调用不计入。`protocol="http"` 的查询计数保持 0。

导入系列会输出。SQL `INSERT` 计入 `ferrolap_load_requests_total{job_kind="insert",status}`。HTTP Stream Load 计入 `job_kind="stream_load"`。成功的 Stream Load 会累加 `ferrolap_load_rows_total`、`ferrolap_load_filtered_rows_total` 与 `ferrolap_load_bytes_total`，已开启事务的尝试会记录 `ferrolap_load_duration_seconds{job_kind,phase}` 的 `read` / `write` / `commit` 阶段耗时。这些导入指标在 main 上已合入，尚未发布（#242）。SQL `INSERT` 与 `job_kind="files"` 的行数、字节和阶段耗时目前仍可为 0。`ferrolap_load_timeout_clamped_total` 会在 Stream Load 的 `timeout` 被截断时增加。

行存缓存指标 `ferrolap_row_pk_index_cache_*` 与 `ferrolap_row_page_cache_*` 在 main 上已合入，尚未发布（#244）。Iceberg 指标 `ferrolap_iceberg_*` 在 main 上已合入，尚未发布（#234）。

Compaction 系列 `ferrolap_compaction_requests_total{kind,status}` 和 `ferrolap_compaction_in_flight{kind}` 会输出。`kind` 为 `data` 或 `manifest_merge`。手动触发的数据 Compaction 使用 `kind="data"`。立即结果的 `status` 为 `started`、`already_running`、`success`（没有可合并文件）或 `fail`（启动失败）。已启动的任务使 `ferrolap_compaction_in_flight{kind="data"}` 加 1，结束时减 1，并再记一次 `success` 或 `fail`。

没有单独的导入作业查询 HTTP 接口。导入历史类 `SHOW` / 系统表为**规划中**。

## Stream Load：`PUT /api/{db}/{table}/_stream_load`

`ferrolapd` 提供该路径。Basic 认证成功后执行导入，正文是 JSON `LoadResponse`。认证失败在读取请求体之前返回 401。未带 `timeout` 时使用 `http.stream_load_default_timeout`。并发达到 `server.max_concurrent_loads` 时返回失败，不开始新的导入。客户端断开或请求体空闲超过本次 `timeout` 时，已保留的事务会被中止。`format` 可以是 CSV 或 JSON；省略 `format` 视同 CSV。有过滤行且错误明细写入成功时，响应带相对路径 `ErrorURL`。接口说明见 [Stream Load](./stream-load.md)。

## 错误日志：`GET /api/_load_error_log`

下载某次 Stream Load 的错误行明细。查询参数只有 `file`，值是该次导入的 txn_id（十进制，不带前导零）。`ErrorURL` 的形式是 `/api/_load_error_log?file=<txn_id>`，不含主机和端口。

认证与 Stream Load 相同，HTTP Basic。URL 里不放令牌。下载不占 `server.max_concurrent_loads`。

| 情况 | HTTP 状态 |
| --- | --- |
| 缺少或错误的 Basic 凭证 | 401 |
| `file` 缺失、不是不带前导零的十进制整数，或有多余查询参数 | 400 |
| 事务不存在或不是 Stream Load；明细不存在；或写入已满 3 天 | 404 |
| 对象存储读取失败 | 500 |
| 成功 | 200 |

成功响应的 `Content-Type` 是 `text/plain; charset=utf-8`，`Content-Disposition` 是 `attachment; filename="load_error_log_<txn_id>.log"`，并带 `X-Content-Type-Options: nosniff`。正文按对象存储的字节流返回。客户端中途断开或这次下载被取消时，服务端停止读取，不删除明细；之后再用同一个 URL 仍可取回全文。

明细保留 3 天，从写入时刻算起。上限是前 1000 条过滤行，且文件不超过 64 MiB。这两项和保留期都是常量，不在配置文件里。到期后下载返回 404，按表 GC 循环删除已到期的文件。

是否返回正文只看文件是否存在且未到期，不看事务最终是成功还是已中止。`memory` 后端的明细随进程退出消失；`local` 与 `s3` 后端在进程重启后仍可下载。

## 手动 Compaction：`POST /api/{db}/{table}/_compact`

该路径与 SQL `ADMIN COMPACT TABLE` 共用同一启动入口。鉴权同 Stream Load，不读取 `storage.compaction.enabled`。立即返回 JSON，不等待合并结束。HTTP 状态码是 200：

- 已启动：`Status` 为 `Success`，`TxnId` 为新的维护事务编号，`Message` 为 `compaction started`。
- 同一表已有任务：`Status` 为 `Success`，`TxnId` 为进行中的维护事务编号，`Message` 为 `compaction already running`。
- 没有可合并文件：`Status` 为 `OK`，`TxnId` 为 `null`，`Message` 为 `no compaction needed`，不登记事务。
- 启动接口返回错误（例如 `orientation=hybrid` 的表）：`Status` 为 `Fail`，`TxnId` 为 `null`，`Message` 为错误原因。行存主键 / 唯一键表的手动 Compaction 在 main 上已合入，尚未发布（#204）。

库或表不存在时同样返回 `Fail`，此时还没有调用启动接口。认证失败返回 401。说明见 [数据 Compaction](./compaction.md)。

## 暂缓的 HTTP 路径

两阶段提交相关的 `/api/transaction/*` 为**暂缓**（#110）。请求头 `two_phase_commit: true` 会返回 HTTP 200，JSON `Status` 为 `Fail`，`Message` 为 `two_phase_commit is not supported in this version`；响应里 `TwoPhaseCommit` 恒为 `"false"`。不要把这些路径当作已发布接口。

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [FILES() 表函数](./files-table-function.md)
- [数据 Compaction](./compaction.md)
