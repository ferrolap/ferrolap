---
title: 监控
lang: zh
status: draft
owner: 运维与发布工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 监控

> 本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。适用于里程碑 M8 及之后已合入 `main` 的指标，只描述当前代码与本地 `ferrolapd` 实测中确实存在的行为。本文不表示 M8 通过，也不表示软件已发布。

本文说明单机进程对外暴露的 Prometheus 指标：如何刮取、有哪些关键系列，以及如何用指标观察 GC 与单表文件数上限。路径、状态码、`Content-Type`、系列名与标签均以当前实现和本地实测为准。更细的 HTTP 字段说明见 [HTTP API 参考](../reference/api/http.md) 与[与导入相关的 HTTP 入口](../user-guide/http-interfaces.md)；部署与监听地址见[单机部署](./deployment.md)。

## 1. 刮取入口

| 项 | 实测 / 代码行为 |
| --- | --- |
| 路径 | `GET /metrics`（也接受 `HEAD`） |
| 端口 | 与 HTTP 共用 `http.port`，默认 **8030** |
| 鉴权 | **无**。能访问该 HTTP 地址即可读取指标 |
| 成功状态码 | `200` |
| `Content-Type` | `text/plain; version=0.0.4; charset=utf-8` |
| 正文 | Prometheus **文本**格式 |

`POST` / `PUT` `/metrics` 返回 **405**，`Allow: GET,HEAD`。

示例（默认回环监听）：

```bash
curl -i "http://127.0.0.1:8030/metrics"
```

说明：

- 刮取**不会**为了填指标去加载 Snapshot。
- 当前实现**没有** `# HELP` 行。部分系列带 `# TYPE`（暂存 GC、表头 gauge、按表 GC、连接 / 查询 / 导入 / Compaction，以及行存缓存与 Iceberg 系列）；快照缓存与 Parquet 元数据缓存系列目前**只有样本行、没有** `# TYPE`。
- **没有** `process_*` 系列，也**没有** `ferrolap_build_info`。
- `GET /api/health` 与 `GET /metrics` 都不鉴权；把 `listen_host` 改到非回环时，指标也会对能访问该地址的客户端开放。安全约束见[单机部署](./deployment.md)。

就绪探活仍用 `GET /api/health`（JSON，`200` 且 `status=ok`、`ready=true` 表示可接流量）。本文不展开 health 字段。

## 2. 关键指标

下列名称与标签来自当前进程在 `/metrics` 上的输出。标签取值是封闭枚举；未出现的标签组合不会凭空造出来，但多数运维计数会为枚举组合输出 0 样本。

### 2.1 连接与查询

| 系列 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `ferrolap_connections` | gauge | `protocol`=`mysql` / `http` | 当前 TCP 连接数（不是按请求计） |
| `ferrolap_connections_accepted_total` | counter | `protocol` | 已接受连接累计 |
| `ferrolap_connections_rejected_total` | counter | `protocol`，`reason`=`access_denied` / `limit` / `closing` / `invalid` | 拒绝连接累计 |
| `ferrolap_queries_total` | counter | `protocol`，`stmt_kind`=`select` / `insert` / `ddl` / `other`，`status`=`ok` / `error` / `cancelled` / `timeout` | 已结束语句累计 |
| `ferrolap_query_duration_seconds` | histogram | `stmt_kind` | 语句耗时（秒） |

QPS 用 `rate(ferrolap_queries_total[...])` 计算，**没有**单独的 QPS gauge。本地实测：MySQL 协议上的 DDL / `INSERT` / `SELECT` 会使对应 `ferrolap_queries_total{protocol="mysql",...}` 增加；`protocol="http"` 的查询计数保持 0。直方图桶上界为 `0.005`、`0.01`、`0.025`、`0.05`、`0.1`、`0.25`、`0.5`、`1`、`2.5`、`5`、`10`、`30`、`60`、`120`、`300`、`600` 秒，以及 `+Inf`。

### 2.2 导入与 Compaction

| 系列 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `ferrolap_load_requests_total` | counter | `job_kind`=`stream_load` / `insert` / `files`，`status`=`success` / `fail` / `label_exists` / `resource_exhausted` | 导入请求终态 |
| `ferrolap_load_rows_total` / `_filtered_rows_total` / `_null_converted_rows_total` / `_bytes_total` | counter | `job_kind` | 行数与字节累计（会输出）。Stream Load 成功时按本次 `NumberLoadedRows`、`NumberFilteredRows` 与 `LoadBytes` 累加 `job_kind="stream_load"` 的行数、过滤行数与字节数；SQL `INSERT` 后 `job_kind="insert"` 的行数 / 字节仍为 0。Stream Load 成功时写入 `ferrolap_load_null_converted_rows_total` 的值固定为 0 |
| `ferrolap_load_in_flight` | gauge | `job_kind` | 进行中的导入 |
| `ferrolap_load_duration_seconds` | histogram | `job_kind`，`phase`=`read` / `write` / `commit` | 导入分阶段耗时 |
| `ferrolap_load_timeout_clamped_total` | counter | 无 | Stream Load 的 `timeout` 被截断的次数 |
| `ferrolap_compaction_requests_total` | counter | `kind`=`data` / `manifest_merge`，`status`=`started` / `already_running` / `success` / `fail` | Compaction / Manifest 合并请求 |
| `ferrolap_compaction_in_flight` | gauge | `kind` | 进行中的 Compaction |

SQL `INSERT` 计入 `job_kind="insert"`；HTTP Stream Load 计入 `job_kind="stream_load"`。本地实测：两次成功 `INSERT` 后 `ferrolap_load_requests_total{job_kind="insert",status="success"}` 为 2，同时 `ferrolap_load_rows_total{job_kind="insert"}` 与 `ferrolap_load_bytes_total{job_kind="insert"}` 仍为 0。

Stream Load 的行数、过滤行数、字节数与分阶段耗时接入 `/metrics`，在 main 上已合入，尚未发布（#242）。本机实测：一次成功导入 2 行、`LoadBytes` 为 8 之后，`ferrolap_load_rows_total{job_kind="stream_load"}` 为 2，`ferrolap_load_bytes_total{job_kind="stream_load"}` 为 8，`ferrolap_load_duration_seconds_count{job_kind="stream_load",phase=...}` 的 `read` / `write` / `commit` 各为 1；再一次成功导入 1 行、过滤 1 行、`LoadBytes` 为 18 之后，行数为 3，过滤行数为 1，字节数为 26。同一次 `INSERT` 之后 `job_kind="insert"` 的行数与字节数仍为 0。label 已存在的请求不累加行数与字节数。

手动数据 Compaction（SQL `ADMIN COMPACT TABLE` 或 HTTP `POST /api/{db}/{table}/_compact`）记入 `kind="data"`。没有可合并文件时立即结果为 `success`（本地实测两次手动触发后 `ferrolap_compaction_requests_total{kind="data",status="success"}` 为 2），`ferrolap_compaction_in_flight` 不增加。已启动的任务会使 `ferrolap_compaction_in_flight{kind="data"}` 加 1，结束时减 1，并再记一次 `success` 或 `fail`。说明见[数据 Compaction](../user-guide/compaction.md)。

### 2.3 缓存与表头

| 系列 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` / `_entries` / `_capacity` | 计数 / gauge | 无 | 快照缓存 |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` / `_entries` / `_used_bytes` / `_capacity_bytes` | 计数 / gauge | 无 | Parquet 元数据缓存 |
| `ferrolap_table_files` | gauge | `table_id` | 当前表头所指 Snapshot 的可见文件数 |
| `ferrolap_table_manifests` | gauge | `table_id` | 同上的 Manifest 数 |

`table_id` 是表内部数字 ID 的十进制字符串。无表时仍输出 `# TYPE ferrolap_table_files` / `ferrolap_table_manifests`，但没有带标签的样本。本地实测：建表并写入后出现 `ferrolap_table_files{table_id="1"}` 与 `ferrolap_table_manifests{table_id="1"}`。

缓存容量默认来自配置：`storage.cache.snapshot_cache_entries`（默认 1024）、`storage.cache.metadata_cache_size`（默认 `512MB`，对应 `ferrolap_parquet_metadata_cache_capacity_bytes`）。

### 2.4 行存缓存

行存缓存指标在 main 上已合入，尚未发布（#244）。这些系列都带 `# TYPE`，没有标签。

| 系列 | 类型 | 含义 |
| --- | --- | --- |
| `ferrolap_row_pk_index_cache_hits_total` / `ferrolap_row_pk_index_cache_misses_total` | counter | 行存主键索引缓存命中 / 未命中累计 |
| `ferrolap_row_pk_index_cache_entries` | gauge | 行存主键索引缓存当前条目数 |
| `ferrolap_row_pk_index_cache_capacity` | gauge | 行存主键索引缓存容量（条目数），代码固定为 1024，不是配置项 |
| `ferrolap_row_page_cache_hits_total` / `ferrolap_row_page_cache_misses_total` | counter | 行存页缓存命中 / 未命中累计 |
| `ferrolap_row_page_cache_entries` | gauge | 行存页缓存当前条目数 |
| `ferrolap_row_page_cache_capacity` | gauge | 行存页缓存容量（条目数），代码固定为 4096，不是配置项 |

本机实测：刚启动、尚未访问行存表时，八个系列都输出，容量分别为 1024 与 4096，其余为 0；对主键行存表写入并查询后，命中、未命中与条目数大于 0。

### 2.5 Iceberg 外部目录

Iceberg 外部目录的裁剪与元数据缓存指标在 main 上已合入，尚未发布（#234）。这些系列都是 counter，带 `# TYPE`，没有标签。没有使用 Iceberg 外部目录时也输出，值为 0。

| 系列 | 含义 |
| --- | --- |
| `ferrolap_iceberg_manifests_total` | Iceberg 扫描涉及的 Manifest 累计 |
| `ferrolap_iceberg_manifests_pruned_total` | 其中被裁剪掉的 Manifest 累计 |
| `ferrolap_iceberg_files_total` | Iceberg 扫描涉及的数据文件累计 |
| `ferrolap_iceberg_files_pruned_total` | 其中被裁剪掉的数据文件累计 |
| `ferrolap_iceberg_cache_hits_total` | Iceberg 元数据缓存命中累计 |
| `ferrolap_iceberg_cache_misses_total` | Iceberg 元数据缓存未命中累计（含表位置缓存过期） |
| `ferrolap_iceberg_cache_evictions_total` | Iceberg 元数据缓存因容量上限被淘汰的条目累计 |

本机实测只确认这七个系列在没有 Iceberg 外部目录时输出且为 0，没有实际查询 Iceberg 外部表。

## 3. GC

当前有两类与回收相关、且已出现在 `/metrics` 中的系列：**暂存 GC**（清理泄漏的 `#`+数字暂存对象）与**按表 GC**（Snapshot 保留集与已发布孤儿）。二者名称不同，不要混用或加减合成一套。

### 3.1 暂存 GC

| 系列 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `ferrolap_staging_gc_scanned_total` | counter | 无 | 已完成轮次中扫描到的暂存对象累计 |
| `ferrolap_staging_gc_deleted_total` | counter | 无 | 已删除累计 |
| `ferrolap_staging_gc_retained_total` | counter | 无 | 保留累计 |
| `ferrolap_staging_gc_failed_total` | counter | 无 | 删除失败累计 |
| `ferrolap_staging_gc_rounds_skipped_total` | counter | 无 | 因读不到事务状态或整轮列举失败而跳过的轮次 |
| `ferrolap_staging_gc_last_run_timestamp_seconds` | gauge | 无 | 最近一次**完成收集**的 Unix 秒；跳过的轮次不更新；从未完成过为 0 |

这些系列在 memory 后端或尚未有可清理对象时也会输出，计数可为 0。进程启动恢复路径会先跑一轮暂存孤儿收集；此后后台循环的间隔为 **24 小时**（代码常量，不是配置项）。本地实测：启动后即可看到上述六个样本，且 `ferrolap_staging_gc_last_run_timestamp_seconds` 为非 0。

### 3.2 按表 GC

| 系列 | 类型 | 标签 | 含义 |
| --- | --- | --- | --- |
| `ferrolap_gc_retained_snapshots` | gauge | `table_id` | 保留集合中的 Snapshot 数 |
| `ferrolap_gc_live_manifests` | gauge | `table_id` | 存活 Manifest 数 |
| `ferrolap_gc_live_files` | gauge | `table_id` | 存活文件数 |
| `ferrolap_gc_orphan_files` | gauge | `table_id` | 已发布且不在存活集、超过宽限期的对象数（不含 `#`+数字暂存） |
| `ferrolap_gc_orphan_bytes` | gauge | `table_id` | 同上，字节 |
| `ferrolap_gc_last_success_timestamp_seconds` | gauge | `table_id` | 该表最近一次 GC 成功的 Unix 秒 |
| `ferrolap_gc_delete_failures_total` | counter | `table_id` | 删除失败累计 |

行为要点：

- **始终**输出上述系列的 `# TYPE`；某表尚无成功样本时，没有带 `table_id` 的行。
- 后台按表 GC 在启动后**立即**跑一轮，然后每隔 **24 小时**再跑（代码常量，不是配置项）。若表是在首轮之后才创建的，需要等到下一轮才会出现该表的 `ferrolap_gc_*` 样本。
- 与表头 gauge 不同：`ferrolap_table_files` / `ferrolap_table_manifests` 在提交发布与 `DROP` 时维护；`ferrolap_gc_*` 只在按表 GC 成功路径更新。

与 GC 相关、且已进入配置文件的键（示例见 `conf/ferrolap.toml`）：

| 配置键 | 示例默认值 | 作用 |
| --- | --- | --- |
| `storage.snapshot_retention` | `24h` | Snapshot 保留期 |
| `storage.orphan_grace_period` | `1h` | 孤儿宽限期 |
| `storage.gc_clock_skew_margin` | `5m` | 时钟偏差裕量 |

## 4. 文件数上限

单表当前 Snapshot 的可见 Segment（数据文件）数有上限保护：默认 **10_000**。超过后写入返回资源耗尽类错误，并提示开启 Compaction 或改用更大批量导入。

| 项 | 当前行为 |
| --- | --- |
| 默认上限 | `10_000`（列存写入选项内部默认值） |
| 配置文件 | 示例配置里 `max_files_per_table` **被注释为尚未对用户开放**；改 `conf/ferrolap.toml` **不能**覆盖该上限 |
| 观测 | 看 `ferrolap_table_files{table_id="..."}`；接近 10_000 时应触发 Compaction 或减少小批量写入 |
| 触发后果 | 打开 writer / 写入中 / 提交前都会检查；失败信息含 `max_files_per_table` 与「enable Compaction or load in larger batches」 |

Manifest 个数由 `storage.compaction.max_manifests`（默认 64）单独限制，**不占用**文件数上限，也不应把 `ferrolap_table_manifests` 当成 `ferrolap_table_files` 的替代。

与文件数压力相关的运维动作：

1. 观察 `ferrolap_table_files` 是否持续升高。
2. 需要归并时，用 SQL `ADMIN COMPACT TABLE` 或 HTTP `POST /api/{db}/{table}/_compact` 手动触发；或将 `storage.compaction.enabled` 设为 `true` 开启后台自动数据 Compaction（默认 `false`）。
3. 用 `ferrolap_compaction_requests_total` / `ferrolap_compaction_in_flight` 确认触发与在途任务。

## 5. 本地实测摘要

在本机用当前提交构建的 `ferrolapd --config`（`storage.backend = "local"`，HTTP / MySQL 监听回环）刮取 `GET /metrics`：

| 检查项 | 结果 |
| --- | --- |
| HTTP 状态码 | `200` |
| `Content-Type` | `text/plain; version=0.0.4; charset=utf-8` |
| `# HELP` | 无 |
| `process_*` | **不存在** |
| `ferrolap_build_info` | **不存在** |
| 暂存 GC 六个系列 | 有样本（启动后 `last_run` 非 0） |
| `ferrolap_table_files` / `_manifests` | 建表写入后出现 `table_id` 样本 |
| `ferrolap_gc_*` | 有 `# TYPE`；表创建于首轮 GC 之后时，短期内可无 `table_id` 样本 |
| Compaction | 无文件可合并的手动触发记 `kind="data",status="success"` |
| 行存缓存八个系列 | 有 `# TYPE` 与样本；启动后容量为 1024 / 4096 |
| Iceberg 七个系列 | 有 `# TYPE` 与样本；未使用 Iceberg 外部目录时为 0 |
| Stream Load 行数与字节 | 成功导入后 `job_kind="stream_load"` 的行数与字节数累加 |

实际出现过的指标名（含直方图的 `_bucket` / `_sum` / `_count`）包括：

`ferrolap_snapshot_cache_hits`、`ferrolap_snapshot_cache_misses`、`ferrolap_snapshot_cache_entries`、`ferrolap_snapshot_cache_capacity`、`ferrolap_parquet_metadata_cache_key_lookup_hits`、`ferrolap_parquet_metadata_cache_key_lookup_misses`、`ferrolap_parquet_metadata_cache_entries`、`ferrolap_parquet_metadata_cache_used_bytes`、`ferrolap_parquet_metadata_cache_capacity_bytes`、`ferrolap_staging_gc_scanned_total`、`ferrolap_staging_gc_deleted_total`、`ferrolap_staging_gc_retained_total`、`ferrolap_staging_gc_failed_total`、`ferrolap_staging_gc_rounds_skipped_total`、`ferrolap_staging_gc_last_run_timestamp_seconds`、`ferrolap_table_files`、`ferrolap_table_manifests`、`ferrolap_gc_retained_snapshots`、`ferrolap_gc_live_manifests`、`ferrolap_gc_live_files`、`ferrolap_gc_orphan_files`、`ferrolap_gc_orphan_bytes`、`ferrolap_gc_last_success_timestamp_seconds`、`ferrolap_gc_delete_failures_total`、`ferrolap_connections`、`ferrolap_connections_accepted_total`、`ferrolap_connections_rejected_total`、`ferrolap_queries_total`、`ferrolap_query_duration_seconds`（及其 `_bucket` / `_sum` / `_count`）、`ferrolap_load_requests_total`、`ferrolap_load_rows_total`、`ferrolap_load_filtered_rows_total`、`ferrolap_load_null_converted_rows_total`、`ferrolap_load_bytes_total`、`ferrolap_load_in_flight`、`ferrolap_load_duration_seconds`（及其 `_bucket` / `_sum` / `_count`）、`ferrolap_load_timeout_clamped_total`、`ferrolap_compaction_requests_total`、`ferrolap_compaction_in_flight`、`ferrolap_row_pk_index_cache_hits_total`、`ferrolap_row_pk_index_cache_misses_total`、`ferrolap_row_pk_index_cache_entries`、`ferrolap_row_pk_index_cache_capacity`、`ferrolap_row_page_cache_hits_total`、`ferrolap_row_page_cache_misses_total`、`ferrolap_row_page_cache_entries`、`ferrolap_row_page_cache_capacity`、`ferrolap_iceberg_manifests_total`、`ferrolap_iceberg_manifests_pruned_total`、`ferrolap_iceberg_files_total`、`ferrolap_iceberg_files_pruned_total`、`ferrolap_iceberg_cache_hits_total`、`ferrolap_iceberg_cache_misses_total`、`ferrolap_iceberg_cache_evictions_total`。

## 6. 相关文档

- [单机部署](./deployment.md)
- [HTTP API 参考](../reference/api/http.md)
- [与导入相关的 HTTP 入口](../user-guide/http-interfaces.md)
- [数据 Compaction](../user-guide/compaction.md)
- [导入数据](../user-guide/data-loading.md)
