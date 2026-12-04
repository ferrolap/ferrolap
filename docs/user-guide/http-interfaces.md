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

本文面向阶段 0，软件尚未发布。只列出用户在导入与 Compaction 场景中会用到的 HTTP 路径，以及当前 `main`（`6b9d84e97d609d96e9d7d9e2448f114644ea4dc6`）上的真实状态。不枚举内部实现细节。

> 适配层可构造 `/api/health` 和 `/metrics` 路由，`ferrolapd` 当前未装配也未监听 HTTP 端口。`ferrolap-server` 不依赖 `ferrolap-http`；`run_with` 只装配 MySQL 前端，`Server::listen` 只绑定 MySQL 端口。因此「适配层已实现」并不等于可以向正在运行的进程发送 HTTP 请求。本里程碑计划把这两条路径挂到默认 HTTP 端口（示例与总体方案中为 **8030**）并对外提供；那是实现目标，不是当前行为。

`http.port` 与 `http.enabled` 目前出现在 `conf/ferrolap.toml`，但尚未写入 `HttpConfig`，启动时会被忽略。

## 存活检查：`GET /api/health`

- **本里程碑计划**：进程存活 / 就绪可探测。
- **适配层已实现、进程尚未对外提供**：常量 `HEALTH_PATH` 为 `/api/health`，处理函数返回纯文本 `ok`。没有额外的 JSON 字段，也没有鉴权。
- 在 HTTP 监听接通之前，不能用该路径判断 `ferrolapd` 是否就绪。当前请继续通过 MySQL 协议探测，见 [连接 Ferrolap](./connect.md)。

计划示例（当前不可用）：

```bash
curl "http://127.0.0.1:8030/api/health"
```

期望正文（仅适配层现有行为）：`ok`。进程对外提供后，若响应形态有调整，以当时实现为准。

## 指标：`GET /metrics`

- **本里程碑计划**：输出 Prometheus 文本格式指标；刮取时不得为填指标去加载 Snapshot。
- **适配层已实现、进程尚未对外提供**：`METRICS_PATH` 为 `/metrics`。`render_metrics` 当前输出的系列如下，名称与口径应保持不变：

| 系列 | 含义（简述） |
| --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` / `_entries` / `_capacity` | 快照缓存 |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` / `_entries` / `_used_bytes` / `_capacity_bytes` | Parquet 元数据缓存 |
| `ferrolap_staging_gc_scanned_total` / `_deleted_total` / `_retained_total` / `_failed_total` / `_rounds_skipped_total` / `_last_run_timestamp_seconds` | 暂存回收 |
| `ferrolap_table_files` / `ferrolap_table_manifests` | 各表当前文件数与 Manifest 数（表头运维 gauge） |
| `ferrolap_gc_retained_snapshots` / `_live_manifests` / `_live_files` / `_orphan_files` / `_orphan_bytes` / `_last_success_timestamp_seconds` / `_delete_failures_total` | 按表的 Snapshot 保留与孤儿回收 |

标签目前仅为 `table_id`（适用于按表系列）。

- **本里程碑计划补齐、当前尚未提供**：连接数、QPS、查询耗时、导入量、数据 Compaction 统计。导入侧具体系列名尚未冻结，本文不预先列出。
- 没有单独的导入作业查询 HTTP 接口。导入历史类 `SHOW` / 系统表 **不在本里程碑提供**。

## Stream Load：`PUT /api/{db}/{table}/_stream_load`

**尚未提供。** 适配层没有注册该路由。`ferrolap_http::stream_load` 只是调用 `execute_stream_load` 脚手架。接口说明见 [Stream Load](./stream-load.md)。

## 错误日志：`GET /api/_load_error_log`

**尚未提供。** 本里程碑计划：每次导入只保存前 N 条错误行，超出部分只计数、不保存（已定）；N 可配置，设计建议默认 1000、配置名 `http.load_error_log_max_rows`（**仅为建议，尚未确定**，当前配置中没有这一项）。错误行写入 `<data_dir>/load_error_log/<txn_id>.log`（本地文件，不进入对象存储、不受快照回收管理）。只有存在错误行时，响应才带 `ErrorURL`，没有则不返回；仅失败响应的 `Message` 另附前 10 条错误样本（已定，见 M6 P0 清单）。成功响应不在 `Message` 中附带错误样本。`ErrorURL` 指向：

```text
GET /api/_load_error_log?file=<txn_id>
```

计划要求该路径需要认证。示例配置中的 `http.load_error_log_max_size`、`http.load_error_log_retention` 目前未被解析。全量日志、分页与把日志放到对象存储，不在本里程碑范围。

## 手动 Compaction：`POST /api/{db}/{table}/_compact`

**尚未提供。** 计划与 SQL `ADMIN COMPACT TABLE` 等价，鉴权同 Stream Load，不受 `[storage.compaction] enabled` 开关限制。同一表已有 Compaction 在运行时不重复启动；立即返回 JSON（`Status`、`TxnId`、`Message`），不等待完成。说明见 [数据 Compaction](./compaction.md)。

## 本里程碑不提供的 HTTP 路径

两阶段提交相关的 `/api/transaction/*` **不在本里程碑提供**。即使请求头带上 `two_phase_commit`，本里程碑也只计划返回不支持，且响应里 `TwoPhaseCommit` 恒为 `"false"`。不要把这些路径当作已发布接口。

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [FILES() 表函数](./files-table-function.md)
- [数据 Compaction](./compaction.md)
