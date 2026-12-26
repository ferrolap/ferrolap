---
title: Ferrolap 未发布变更
lang: zh
status: draft
owner: 运维与发布工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# Ferrolap 未发布变更

> 本文列出 v0.1.0 发布说明（草稿）所定阶段 0 范围之后、已合入 `main` 的功能。这些功能在 **main 上已合入，尚未发布**。软件尚未发布。本文不表示 M8 通过，也不表示软件已发布。
>
> 阶段 0 的范围见 [Ferrolap v0.1.0 发布说明（草稿）](./v0.1.0.md)，本文不改变该范围。下列 PR 均已确认合入 `main`（截至 `origin/main` 的 `c059368`）。只列功能实现；设计、文档、测试记录类 PR 不列。

## 1. 主键 / 唯一键行存表

| 功能 | 状态 | PR |
| --- | --- | --- |
| 行存存储实现 | main 上已合入，尚未发布 | #196 |
| 主键 / 唯一键行存表的写入、查询、按主键的 `UPDATE` / `DELETE` 与点查 | main 上已合入，尚未发布 | #198、#200 |
| 行存 serving 缓存 | main 上已合入，尚未发布 | #220 |
| 行存写入与 Compaction 按分桶方案切分 | main 上已合入，尚未发布 | #223 |
| 行存 Compaction、删除标记的物理回收与 GC 联调 | main 上已合入，尚未发布 | #204 |
| 行存扫描的主键谓词裁剪、Hash 分桶裁剪与无谓词 `LIMIT` 早停 | main 上已合入，尚未发布 | #237 |
| 行存冷段整段页填充，行存缓存指标接入 `/metrics` | main 上已合入，尚未发布 | #244 |
| `REPLACE INTO ... VALUES` 按主键插入或整行覆盖，点查补齐 | main 上已合入，尚未发布 | #248 |
| `REPLACE INTO`、`UPDATE`、`DELETE` 支持全部列类型的字面量（修复 #268） | main 上已合入，尚未发布 | #280 |
| `REPLACE INTO`、`UPDATE`、`DELETE` 不再忽略非数字字面量前的一元负号，改为返回 1210（修复 #286） | main 上已合入，尚未发布 | #292 |
| HSAP v1 热缓存点查基准与回归套件 | main 上已合入，尚未发布 | #253 |

部分列 `UPDATE` 仍不支持，是否纳入阶段 1 待决定。

## 2. 导入

| 功能 | 状态 | PR |
| --- | --- | --- |
| Stream Load 写入主键 / 唯一键行存表（只插入，键冲突时整个导入失败） | main 上已合入，尚未发布 | #222 |
| `FILES()` 支持 JSON 与 NDJSON | main 上已合入，尚未发布 | #233 |
| Stream Load `Content-Encoding` 校验、导入行数 / 字节数 / 分阶段耗时接入 `/metrics`、`enclose` 与列分隔符冲突校验 | main 上已合入，尚未发布 | #242 |
| `FILES()` CSV 支持 `skip_header` / `enclose` / `escape` 选项 | main 上已合入，尚未发布 | #246 |
| Stream Load `columns` 表达式映射与 `where` 行过滤 | main 上已合入，尚未发布 | #254 |
| Secret 信封加密：`CREATE SECRET` / `DROP SECRET` / `SHOW SECRETS`，`FILES()` 通过 `s3://` 与 `credential` 读取 S3 对象（S1-L6） | main 上已合入，尚未发布 | #289 |
| Kafka Routine Load：`CREATE` / `PAUSE` / `RESUME` / `STOP` / `SHOW ROUTINE LOAD`（S1-L7）。默认构建不含 Kafka 后端，`CREATE ROUTINE LOAD` 返回 1235；启用 `ferrolap-load/kafka` 特性时链接 `rdkafka 0.39.0` 与内置 librdkafka | main 上已合入，尚未发布 | #288 |
| `INSERT INTO ... WITH LABEL` 幂等导入与 `SHOW LOAD`（S1-L8） | main 上已合入，尚未发布 | #290 |

Stream Load 两阶段提交暂缓（#110）。

## 3. 查询与系统表

| 功能 | 状态 | PR |
| --- | --- | --- |
| `information_schema.views` | main 上已合入，尚未发布 | #241 |
| `EXPLAIN` / `DESC` / `DESCRIBE` 后接 DDL 返回 1235，不再执行后面的 DDL（修复 #274） | main 上已合入，尚未发布 | #291 |

## 4. 外部 Catalog（Iceberg 只读）

| 功能 | 状态 | PR |
| --- | --- | --- |
| Iceberg 外部目录与只读扫描 | main 上已合入，尚未发布 | #197、#199 |
| Iceberg S3 warehouse | main 上已合入，尚未发布 | #202 |
| Iceberg 分区裁剪与统计谓词下推 | main 上已合入，尚未发布 | #207、#212、#230 |
| Iceberg REST 远程目录加固与元数据缓存 | main 上已合入，尚未发布 | #208 |
| Iceberg v2 删除文件读时合并 | main 上已合入，尚未发布 | #213 |
| Iceberg 外部表时间旅行（只读） | main 上已合入，尚未发布 | #214 |
| Iceberg 外部表目录浏览，以及 MySQL 协议警告数回填等后续修复 | main 上已合入，尚未发布 | #218、#228 |
| Iceberg 读路径按 field id 处理 schema 演化 | main 上已合入，尚未发布 | #224 |
| 外部目录命名空间列举与 `information_schema.schemata` 外部行 | main 上已合入，尚未发布 | #227 |
| 外部表 `$snapshots` 与 `$refs` 元数据浏览 | main 上已合入，尚未发布 | #232 |
| Iceberg 指标接入 `/metrics` | main 上已合入，尚未发布 | #234 |
| Iceberg 惰性流式读取与 Parquet 投影、行组统计下推 | main 上已合入，尚未发布 | #235 |
| Iceberg 只读元数据表 `$history`、`$manifests` 与 `$files` | main 上已合入，尚未发布 | #240 |
| 外部目录 HTTPS/TLS，REST 目录 OAuth2 client_credentials；S3 后端接受 `https` 端点 | main 上已合入，尚未发布 | #249 |
| Iceberg REST `/v1/config` 前缀发现、`decimal` / `fixed` 类型映射、`$partitions` 元数据表与元数据表 `DESC`（M9-9A） | main 上已合入，尚未发布 | #279 |
| Iceberg v2 与 pyiceberg 互通测试（TC-M9-CAT-001） | main 上已合入，尚未发布 | #283 |
| Iceberg `decimal` identity 分区值解码与裁剪修复（修复 #284） | main 上已合入，尚未发布 | #293 |

## 5. 分布式执行与元数据

下列能力已合入 `main`，但多数属于内部实现，单机 `ferrolapd --config` 的默认启动方式不变。

| 功能 | 状态 | PR |
| --- | --- | --- |
| 节点注册与元数据集群脚手架 | main 上已合入，尚未发布 | #193 |
| 一致性哈希扫描分配与进程内分布式规划调度 | main 上已合入，尚未发布 | #205 |
| 分布式执行片段的版本化编解码 | main 上已合入，尚未发布 | #210 |
| 会话 SQL 接入进程内分布式规划 | main 上已合入，尚未发布 | #216 |
| 元数据集群 | main 上已合入，尚未发布 | #225 |
| 分布式单表扫描支持显式列投影与别名 | main 上已合入，尚未发布 | #229 |
| 元数据集群动态成员变更与集群状态导出 | main 上已合入，尚未发布 | #238 |
| 主键与唯一键行存表接入分布式查询路径 | main 上已合入，尚未发布 | #239 |
| 跨进程多计算节点注册、租约摘除与控制面分发 | main 上已合入，尚未发布 | #247 |
| 跨节点数据面交换（阶段 A） | main 上已合入，尚未发布 | #250 |
| `SHOW COMPUTE NODES` 与 `GET /api/cluster/status` | main 上已合入，尚未发布 | #269 |
| Raft 元数据指标与 `MetaClient::watch` 切主自动续订（S1-C4） | main 上已合入，尚未发布 | #275 |
| 跨节点数据面交换阶段 B：Flight `do_put` / `do_get` 接线与多节点验收（S1-E4 阶段 B） | main 上已合入，尚未发布 | #294 |

`SHOW COMPUTE NODES` 列出已注册节点，按 `node_id` 升序，列为 `NodeId`、`State`、`Roles`、`RpcAddr`、`FlightAddr`、`MysqlAddr`、`HttpAddr`、`CpuCores`、`MemoryBytes`；单机未注册节点时返回 0 行，列结构不变。`GET /api/cluster/status` 返回 JSON，包含 `status`、`active_compute_nodes`、`total_nodes`、`distributed_sql_enabled` 和 `nodes` 列表；单机未注册节点时各项计数为 0，引擎尚未就绪时返回 503。

## 6. 存储后台与诊断

| 功能 | 状态 | PR |
| --- | --- | --- |
| GC 与 Manifest 合并后台任务接入 `ferrolapd` 的启动与关闭 | main 上已合入，尚未发布 | #195 |
| 查询内存超限时保留原始诊断信息到日志 | main 上已合入，尚未发布 | #194 |

## 7. 相关文档

- [Ferrolap v0.1.0 发布说明（草稿）](./v0.1.0.md)
- [单机部署](../ops/deployment.md)
- [监控](../ops/monitoring.md)
- [排障](../ops/troubleshooting.md)
- [术语表](../glossary.md)
