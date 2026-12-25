---
title: 导入数据
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 导入数据

本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。设计中已规划、但当前 `main` 尚未实现的能力，统一标为「规划中」，不要当作已发布功能使用。

## 你将完成什么

了解当前可以用什么方式把数据写入 Ferrolap，以及 Stream Load、`FILES()`、相关 HTTP 入口，以及数据 Compaction 的范围。

## 当前可用

当前可以把数据写入 **明细（Duplicate）且列存（`orientation=column`）** 的表，以及 **主键（PRIMARY KEY）/ 唯一键（UNIQUE KEY）且行存（`orientation=row`，二者的默认方向）** 的表。主键 / 唯一键行表的写入在 main 上已合入，尚未发布（#198、#200）。途径是 SQL：

- `INSERT INTO t [(列名)] VALUES ...`
- `INSERT INTO t [(列名)] SELECT ...`（从已有表或查询结果读取）
- `INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='csv'|'parquet'|'json'|'ndjson')`：读一个本地文件。也可以 `SELECT ... FROM FILES(...)` 而不写入表。目录必须先写入 `storage.files_allowed_dirs`；该列表默认为空，空列表会拒绝 `FILES()`。路径先规范化，再按目录边界对照白名单。`format='csv'` 时默认分隔符是制表符；不传 `skip_header` 时第一行是数据。需要别的单字节分隔符时写 `column_separator`。JSON / NDJSON（#233）以及 CSV 的 `skip_header` / `enclose` / `escape`（#246）在 main 上已合入，尚未发布。详见 [FILES() 表函数](./files-table-function.md)。

下列写入仍会被拒绝，经 MySQL 协议时错误码为 **1235 / 42000**：

- 明细表且 `orientation=row`，消息为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`。
- 主键 / 唯一键表且 `orientation=column`，消息为 `column orientation with primary key / unique key table writes is not implemented`。
- `orientation=hybrid`，消息为 `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly`。

主键 / 唯一键行表上，按完整主键等值条件的 `UPDATE` 与 `DELETE` 在 main 上已合入，尚未发布（#198）。`UPDATE` 只支持单个等值键；`DELETE` 在单列主键上还支持 `IN`。`UPDATE` 的 `SET` 必须列出全部非主键列，且不能改主键列；`UPDATE` 只改写当前可见的键，不会插入新行。`REPLACE INTO ... VALUES` 按主键插入或整行覆盖，在 main 上已合入，尚未发布（#248）；`REPLACE INTO ... SELECT` 不支持。部分列 `UPDATE` 为**待决定**（W-5），当前 `SET` 未列全非主键列时仍返回不支持。

`INSERT INTO ... WITH LABEL` 与 `SHOW LOAD` 状态为「main 上已合入，尚未发布」（#290，见 [DML 参考](../reference/sql/dml.md)第 8.4 节）。`INSERT OVERWRITE` 为**规划中**。`BEGIN` / `COMMIT` / `ROLLBACK` 会被接受，但每条语句仍独立提交。

如何连接进程，见 [连接 Ferrolap](./connect.md)。

配置 `[storage.compaction] enabled` 默认已是 `false`：后台自动数据 Compaction 不会运行；写成 `true` 后会启动后台任务。Manifest 合并默认仍开启。SQL `ADMIN COMPACT TABLE` 与 HTTP `POST /api/{db}/{table}/_compact` 都已可用，不受 `enabled` 限制，立即返回，不等待合并结束。没有可合并文件时 HTTP 的 `Status` 为 `OK`，`TxnId` 为 `null`，`Message` 为 `no compaction needed`。

## 导入方式与当前状态

下表列出导入相关入口及其在当前 `main` 上的状态：

| 方式 | 计划用途 | 当前状态 |
| --- | --- | --- |
| [HTTP Stream Load](./stream-load.md) | `PUT /api/{db}/{table}/_stream_load`，导入 CSV 或 JSON | `ferrolapd` 监听 HTTP（默认 8030）。Basic 认证后执行导入，响应是 JSON `LoadResponse`。未带 `timeout` 时使用 `http.stream_load_default_timeout`。并发受 `max_concurrent_loads` 限制。省略 `format` 视同 CSV。有过滤行且错误明细写入成功时，响应带相对路径 `ErrorURL` |
| [`FILES()` 表函数](./files-table-function.md) | 本地单文件或单个 `s3://` 对象（CSV / Parquet / JSON / NDJSON），经 `INSERT ... SELECT` 或直接 `SELECT` | 读取本地文件必须配置 `storage.files_allowed_dirs`（默认为空）。`column_separator` 默认是制表符。JSON / NDJSON（#233）、CSV 的 `skip_header` / `enclose` / `escape`（#246）以及 `s3://` 对象读取与 Secret 凭据（#289）状态为「main 上已合入，尚未发布」。通配与其它 URL 协议为**规划中** |
| Kafka Routine Load | `CREATE / PAUSE / RESUME / STOP / SHOW ROUTINE LOAD`，持续从 Kafka 导入 CSV / JSON | 状态为「main 上已合入，尚未发布」（#288，见 [DDL 参考](../reference/sql/ddl.md)第 12 节）。默认构建不含 Kafka 消费后端（`CREATE ROUTINE LOAD` 返回 1235 / 42000）；启用 `ferrolap-load/kafka` 特性时链接 `rdkafka 0.39.0` 与内置 `librdkafka`（仅支持明文连接；Kafka 凭据尚未接入 Secret） |
| [健康检查与指标](./http-interfaces.md) | `GET /api/health`、`GET /metrics`（默认端口 8030） | 进程对外提供。健康检查是三态 JSON；指标包含连接、查询和 `stream_load` 导入计数 |
| [数据 Compaction](./compaction.md) | 默认关闭；可用 SQL 或 HTTP 手动触发 | 配置开关已接入且默认关闭；`enabled = true` 会启动后台自动归并。SQL `ADMIN COMPACT TABLE` 与 HTTP `POST /api/{db}/{table}/_compact` 已可用，立即返回，不等待合并结束 |

## 规划中与暂缓

以下能力当前 `main` 尚未实现，不应写成已发布能力：

- Stream Load 两阶段提交：**暂缓**（#110；Stream Load 2PC 与 #110 的边界为待决定 W-1）。只预留接口；请求带 `two_phase_commit: true` 时返回 HTTP 200，JSON `Status` 为 `Fail`，`Message` 为 `two_phase_commit is not supported in this version`；响应里 `TwoPhaseCommit` 恒为 `"false"`
- `FILES()` 的通配与非 `s3://` URL 路径：**规划中**（`s3://` 与 `CREATE/DROP/SHOW SECRETS` 状态为「main 上已合入，尚未发布」，#289；Routine Load 的 Kafka 凭据尚未接入 Secret）
- `COPY INTO` / Stage、多表原子导入：**规划中**（Kafka Routine Load 状态为「main 上已合入，尚未发布」，#288；`SHOW LOAD` 状态为「main 上已合入，尚未发布」，#290）

自动数据 Compaction 已实现，但**默认关闭**，需显式配置 `enabled = true`，或使用 SQL / HTTP 手动触发。行存主键 / 唯一键表的 Compaction 在 main 上已合入，尚未发布（#204）。

## 相关参考

- [Stream Load](./stream-load.md)
- [FILES() 表函数](./files-table-function.md)
- [HTTP 入口](./http-interfaces.md)
- [数据 Compaction](./compaction.md)
