---
title: 导入数据
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M6
last_updated: 2026-12-04
---

# 导入数据

本文面向阶段 0，软件尚未发布。说明以 [ferrolap/ferrolap](https://github.com/ferrolap/ferrolap) 当前 `main`（`6b9d84e97d609d96e9d7d9e2448f114644ea4dc6`）为准。设计中已规划、但尚未在进程中提供的能力，会明确标为「尚未提供」或「本里程碑不提供」，不要当作已发布功能使用。

## 你将完成什么

了解当前可以用什么方式把数据写入 Ferrolap，以及 Stream Load、`FILES()`、相关 HTTP 入口，以及数据 Compaction 在本里程碑中的范围。

## 当前可用

当前可以把数据写入 **明细（Duplicate）且列存（`orientation=column`）** 的表，途径是 MySQL 协议上的 SQL：

- `INSERT INTO t [(列名)] VALUES ...`
- `INSERT INTO t [(列名)] SELECT ...`（从已有表或查询结果读取）

主键表、唯一键表，或带非空 `primary_key`、`orientation=row` 的表，写入会返回 `Unsupported`。经 MySQL 协议时对应错误码 **1235 / 42000**，消息为：

```text
phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1
```

`UPDATE`、`DELETE`、`INSERT OVERWRITE` 均尚未提供。`INSERT ... WITH LABEL` **不在本里程碑**。`BEGIN` / `COMMIT` / `ROLLBACK` 会被接受，但每条语句仍独立提交。

如何连接进程，见 [连接 Ferrolap](./connect.md)。

配置 `[storage.compaction] enabled` 默认已是 `false`：后台自动数据 Compaction 不会运行。Manifest 合并默认仍开启。HTTP `POST /api/{db}/{table}/_compact` 已注册，但阶段 0 没有可启动的数据 Compaction，调用会立即返回 `Fail`，不留下进行中的任务。SQL `ADMIN COMPACT TABLE` 尚未提供。

## 本里程碑计划提供、当前尚未落地

下列能力属于 M6 P0 范围，写在总体方案 §7 / §9 与数据接入已定条款中，**当前 `main` 上还不能使用**：

| 方式 | 计划用途 | 当前状态 |
| --- | --- | --- |
| [HTTP Stream Load](./stream-load.md) | `PUT /api/{db}/{table}/_stream_load`，导入 CSV | `ferrolapd` 监听 HTTP（默认 8030）。Basic 认证后执行导入，响应是 JSON `LoadResponse`。未带 `timeout` 时使用 `http.stream_load_default_timeout`。并发受 `max_concurrent_loads` 限制。`format=json` 尚未提供 |
| [`FILES()` 表函数](./files-table-function.md) | `INSERT INTO t SELECT * FROM FILES(...)`，只读本地白名单路径 | 未注册表函数；`storage.files_allowed_dirs` 未接入配置结构 |
| [健康检查与指标](./http-interfaces.md) | `GET /api/health`、`GET /metrics`（默认端口 8030） | 进程对外提供。健康检查是三态 JSON；指标包含连接、查询和 `stream_load` 导入计数 |
| [数据 Compaction](./compaction.md) | 默认关闭；可用 SQL 或 HTTP 手动触发 | 配置开关已接入且默认关闭。HTTP 手动触发会立即返回 `Fail`，不启动数据 Compaction。SQL `ADMIN COMPACT TABLE` 尚未提供 |

## 本里程碑不提供

以下项目即使在后续设计中出现，也**不是**本里程碑的交付，当前更不应写成已发布能力：

- Stream Load 两阶段提交（只预留接口；请求带 `two_phase_commit: true` 时计划返回 `Unsupported`，响应里 `TwoPhaseCommit` 恒为 `"false"`）
- `FILES()` 读取对象存储，以及外部凭证 / Secret
- 持续流式导入、`COPY INTO` / Stage、多表原子导入
- 默认开启的自动数据 Compaction
- 行存归并与主键表 Compaction
- 导入历史类 `SHOW` / 系统表

## 相关参考

- [Stream Load](./stream-load.md)
- [FILES() 表函数](./files-table-function.md)
- [HTTP 入口](./http-interfaces.md)
- [数据 Compaction](./compaction.md)
