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

本文面向阶段 0，软件尚未发布。设计中已规划、但尚未在进程中提供的能力，会明确标为「尚未提供」或「本里程碑不提供」，不要当作已发布功能使用。

## 你将完成什么

了解当前可以用什么方式把数据写入 Ferrolap，以及 Stream Load、`FILES()`、相关 HTTP 入口，以及数据 Compaction 在本里程碑中的范围。

## 当前可用

当前可以把数据写入 **明细（Duplicate）且列存（`orientation=column`）** 的表，途径是 SQL：

- `INSERT INTO t [(列名)] VALUES ...`
- `INSERT INTO t [(列名)] SELECT ...`（从已有表或查询结果读取）
- `INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv'|'parquet')`：读一个本地文件。也可以 `SELECT ... FROM FILES(...)` 而不写入表。目录必须先写入 `storage.files_allowed_dirs`；该列表默认为空，空列表会拒绝 `FILES()`。路径先规范化，再按目录边界对照白名单。`format='csv'` 时默认分隔符是制表符，第一行是数据；需要别的单字节分隔符时写 `column_separator`。详见 [FILES() 表函数](./files-table-function.md)。

主键表、唯一键表，或带非空 `primary_key`、`orientation=row` 的表，写入会返回 `Unsupported`。经协议时对应错误码 **1235 / 42000**，消息为：

```text
phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1
```

`UPDATE`、`DELETE`、`INSERT OVERWRITE` 均尚未提供。`INSERT ... WITH LABEL` **尚未提供**。`BEGIN` / `COMMIT` / `ROLLBACK` 会被接受，但每条语句仍独立提交。

如何连接进程，见 [连接 Ferrolap](./connect.md)。

配置 `[storage.compaction] enabled` 默认已是 `false`：后台自动数据 Compaction 不会运行。Manifest 合并默认仍开启。手动触发接口见下文，**当前尚未提供**。

## 本里程碑计划提供、当前尚未落地

下列能力属于 M6 P0 范围，写在总体方案 §7 / §9 与数据接入已定条款中。除下表单独注明已可用的本地单文件 `FILES()` 外，**当前还不能使用**：

| 方式 | 计划用途 | 当前状态 |
| --- | --- | --- |
| [HTTP Stream Load](./stream-load.md) | `PUT /api/{db}/{table}/_stream_load`，导入 CSV / JSON | 仅有不提交行的脚手架；`ferrolapd` 不监听 HTTP |
| [`FILES()` 表函数](./files-table-function.md) | 本地单文件 CSV / Parquet，经 `INSERT ... SELECT` 或直接 `SELECT` | **已可用**，但必须配置 `storage.files_allowed_dirs`。`column_separator` 已可用，默认是制表符。通配、URL / 对象存储、`skip_header` / `enclose` / `escape`、JSON / NDJSON 尚未提供。JSON / NDJSON 仍是 M6 的 P-5 验收项，这一片没有实现 |
| [健康检查与指标](./http-interfaces.md) | `GET /api/health`、`GET /metrics`（默认计划端口 8030） | 适配层可装配路由并渲染已有指标文本，进程不对外提供 HTTP |
| [数据 Compaction](./compaction.md) | 默认关闭；可用 SQL 或 HTTP 手动触发 | 配置开关已接入且默认关闭，但不会启动数据 Compaction；手动触发接口尚未提供 |

## 本里程碑不提供

以下项目即使在后续设计中出现，也**不是**本里程碑已经交付的能力，当前更不应写成已发布能力：

- Stream Load 两阶段提交（只预留接口；请求带 `two_phase_commit: true` 时计划返回 `Unsupported`，响应里 `TwoPhaseCommit` 恒为 `"false"`）
- `FILES()` 的通配、对象存储路径，以及外部凭证 / Secret
- `FILES()` 的 JSON / NDJSON（P-5 仍是 M6 验收项，当前调用会失败）
- `FILES()` 的 `skip_header`、`enclose`、`escape`
- 持续流式导入、`COPY INTO` / Stage、多表原子导入
- 默认开启的自动数据 Compaction
- 行存归并与主键表 Compaction
- 导入历史类 `SHOW` / 系统表

## 相关参考

- [Stream Load](./stream-load.md)
- [FILES() 表函数](./files-table-function.md)
- [HTTP 入口](./http-interfaces.md)
- [数据 Compaction](./compaction.md)
