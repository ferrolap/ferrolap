---
title: 数据 Compaction（默认关闭与手动触发）
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# 数据 Compaction（默认关闭与手动触发）

本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。

## 你将完成什么

了解数据 Compaction 的默认开关、它与 Manifest 合并的区别，以及当前可用的 SQL 与 HTTP 手动触发。

## 当前已接入的配置

`[storage.compaction]` 已被解析。省略该段时，以及示例配置 `conf/ferrolap.toml` 中，默认值为：

| 键 | 默认值 | 当前行为 |
| --- | --- | --- |
| `enabled` | `false` | 后台自动 size-tiered **数据** Compaction 的开关。默认关闭。写成 `true` 后，恢复结束即启动后台任务，并在写入提交后按分层规则归并数据文件。 |
| `manifest_merge` | `true` | **Manifest 合并**（只改写元数据）默认开启，与 `enabled` 分开。关闭数据 Compaction 时，Manifest 合并的行为与 M4 相同。 |
| `max_manifests` | `64` | 当前 Snapshot 的 Manifest 数超过该值时触发合并。该键已用于 Manifest 合并。 |
| `target_file_size` | `"256MB"` | 数据 Compaction 单文件目标大小。已达该大小的数据文件不参与选择。 |
| `tier_base_size` | `"16MB"` | 分层起始大小。已用于数据文件分档。 |
| `tier_fanout` | `4` | 分层倍率。已用于数据文件分档。 |
| `min_merge_count` | `4` | 同一分组最少合并文件数。已用于选择。 |
| `max_merge_count` | `16` | 单次最多合并文件数。已用于选择。 |

单次合并最多 `max_merge_count`（默认 16）个文件；已达 `target_file_size` 的文件跳过。这些规则已作用于数据文件。

## 手动触发

SQL `ADMIN COMPACT TABLE t` 已经可用，与 HTTP 手动 Compaction 共用同一启动入口，**不受** `enabled` 开关限制（即使自动 Compaction 关闭，也可以手动触发）。语句立即返回，不等待合并完成，结果列为 `Status`、`TxnId`、`Message`：

- 已启动：`Status` 为 `STARTED`，`TxnId` 为本次登记的维护事务编号，`Message` 为 `compaction started`。
- 同一表已有 Compaction 在运行：不再启动第二次，`Status` 为 `RUNNING`，`TxnId` 为该表进行中的维护事务编号，`Message` 为 `compaction already running on this table`。
- 没有可合并文件：`Status` 为 `OK`，`TxnId` 为空，`Message` 为 `no compaction needed`，不登记事务。

HTTP `POST /api/{db}/{table}/_compact` 与 SQL 手动 Compaction 共用同一启动入口。鉴权同 Stream Load，也不读取 `enabled`。请求立即返回 JSON，不等待合并结束。HTTP 状态码是 200，结果在 JSON 里：

| 启动结果 | `Status` | `TxnId` | `Message` |
| --- | --- | --- | --- |
| 已启动 | `Success` | 本次登记的维护事务编号 | `compaction started` |
| 同一表已有 Compaction 在运行 | `Success` | 该表进行中的维护事务编号 | `compaction already running` |
| 没有可合并文件 | `OK` | `null` | `no compaction needed` |
| 表类型不受支持等错误 | `Fail` | `null` | 错误原因 |

没有可合并文件时不登记事务。库或表不存在时也返回 `Fail`，这发生在调用启动接口之前。认证失败仍是 401，发生在执行 Compaction 之前。

进度与结果可在 `GET /metrics` 以及日志中观察。`ferrolap_compaction_*` 的 `kind` 为 `data` 或 `manifest_merge`。手动触发（SQL 与 HTTP 共用启动接口）记入 `ferrolap_compaction_requests_total{kind="data",status}`：

| 立即结果 | `status` |
| --- | --- |
| 已启动 | `started` |
| 该表已有任务 | `already_running` |
| 没有可合并文件 | `success` |
| 启动失败 | `fail` |

已启动的任务使 `ferrolap_compaction_in_flight{kind="data"}` 加 1。任务结束时 gauge 减 1，并按任务结果再记一次 `success` 或 `fail`。没有可合并文件或启动失败时，gauge 不增加。

手动触发与导入、查询并发时，结果应保持正确；这是本里程碑验收项。

当前 HTTP 形态（默认端口 8030）：

```bash
curl -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -X POST \
  "http://127.0.0.1:8030/api/demo/orders/_compact"
```

## 覆盖范围

列存明细表使用 size-tiered 数据 Compaction。关闭自动 Compaction 时，不会因为写入而在后台归并数据文件；Manifest 合并仍按上面的默认配置工作。

开启 `enabled = true` 之后，后台会按 size-tiered 归并数据文件。Stream Load 请求本身不会唤醒自动数据 Compaction。

行存主键 / 唯一键表的 Compaction 在 main 上已合入，尚未发布（#204）。SQL `ADMIN COMPACT TABLE` 与 HTTP `POST /api/{db}/{table}/_compact` 可以手动触发，合并行存段并物理回收墓碑。自动任务默认仍关闭。

## 默认行为

- 自动数据 Compaction **默认关闭**。自动任务默认仍为关闭，需显式配置 `enabled = true`，或使用 SQL / HTTP 手动触发。这是默认配置，不是未实现的能力。

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [HTTP 入口](./http-interfaces.md)
