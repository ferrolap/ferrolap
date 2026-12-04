---
title: 数据 Compaction（默认关闭与手动触发）
lang: zh
status: draft
owner: 技术文档工程师
module: storage
doc_version: "1"
product_version: unreleased
milestone: M6
last_updated: 2026-12-04
---

# 数据 Compaction（默认关闭与手动触发）

本文面向阶段 0，软件尚未发布。说明以 [ferrolap/ferrolap](https://github.com/ferrolap/ferrolap) 当前 `main`（`6b9d84e97d609d96e9d7d9e2448f114644ea4dc6`）为准，并对照本里程碑（M6 P0）计划。

## 你将完成什么

了解数据 Compaction 的默认开关、它与 Manifest 合并的区别，以及计划中的手动触发方式。

## 当前已接入的配置

`[storage.compaction]` 已被解析。省略该段时，以及示例配置 `conf/ferrolap.toml` 中，默认值为：

| 键 | 默认值 | 当前行为 |
| --- | --- | --- |
| `enabled` | `false` | 为计划中的后台自动归并预留（size-tiered **数据** Compaction）。默认关闭。即使把该键写成 `true`，当前实现也**不会**启动数据 Compaction 任务。 |
| `manifest_merge` | `true` | **Manifest 合并**（只改写元数据）默认开启，与 `enabled` 分开。关闭数据 Compaction 时，Manifest 合并的行为与 M4 相同。 |
| `max_manifests` | `64` | 当前 Snapshot 的 Manifest 数超过该值时触发合并。该键已用于 Manifest 合并。 |
| `target_file_size` | `"256MB"` | 数据 Compaction 单文件目标大小。配置可解析，当前不使用。 |
| `tier_base_size` | `"16MB"` | 分层起始大小。配置可解析，当前不使用。 |
| `tier_fanout` | `4` | 分层倍率。配置可解析，当前不使用。 |
| `min_merge_count` | `4` | 一层最少合并文件数。配置可解析，当前不使用。 |
| `max_merge_count` | `16` | 单次最多合并文件数。配置可解析，当前不使用。 |

本里程碑计划：开启自动数据 Compaction，或使用手动触发之后，单次合并最多 `max_merge_count`（默认 16）个文件；已达 `target_file_size` 的文件跳过。这些规则在当前 `main` 上尚未作用于数据文件。

## 本里程碑计划中的手动触发（尚未提供）

计划提供两种等价入口，鉴权与 Stream Load 相同，并且**不受** `enabled` 开关限制（即使自动 Compaction 关闭，也可以手动触发）：

- SQL：`ADMIN COMPACT TABLE t`
- HTTP：`POST /api/{db}/{table}/_compact`

SQL 层没有 `ADMIN COMPACT`。HTTP 已注册 `POST /api/{db}/{table}/_compact`，但还没有能启动一次数据 Compaction 并返回事务号的接口，所以该请求记为失败并立即返回，不开始存储任务。

计划行为：

- 同一表已有 Compaction 在运行时，不重复启动。
- HTTP 立即返回 JSON，不等待完成，字段为 `Status`、`TxnId`、`Message`。完整请求/响应示例以实现落地为准，本文不编造其它字段。
- 进度与结果计划在 `GET /metrics` 以及日志中可见。`ferrolap_compaction_*` 系列会输出；在存储任务能够启动之前，手动 HTTP 触发只增加 `kind="data"`、`status="fail"`，不留下进行中的任务。
- 手动触发与导入、查询并发时，结果应保持正确。这是本里程碑验收项，不是当前可验证的已发布行为。

计划中的 HTTP 形态（当前不可用；默认计划端口 8030）：

```bash
curl -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -X POST \
  "http://127.0.0.1:8030/api/demo/orders/_compact"
```

## 本里程碑覆盖范围

本里程碑只覆盖**列存明细表**的 size-tiered 数据 Compaction。关闭自动 Compaction 时，行为与 M4 相同：不会因为写入而在后台归并数据文件；Manifest 合并仍按上面的默认配置工作。

开启自动 Compaction 之后，本里程碑的验收目标包括：连续多轮单行 Stream Load（每轮不超过文件数上限）不触发表的文件数上限保护。该目标依赖于 Stream Load 与数据 Compaction 均已落地，当前不能当作已有能力。

## 本里程碑不提供

- **默认开启**的自动数据 Compaction（本里程碑即使实现自动任务，默认仍为关闭，需显式配置开启或使用手动触发）
- 行存归并
- 主键表 Compaction

## 相关参考

- [导入数据](./data-loading.md)
- [Stream Load](./stream-load.md)
- [HTTP 入口](./http-interfaces.md)
