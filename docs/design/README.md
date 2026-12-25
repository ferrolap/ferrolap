---
title: 设计索引
lang: zh
status: draft
owner: 架构师
product_version: unreleased
last_updated: 2026-12-25
---

# 设计索引

返回[文档索引](../README.md)。

## 架构与 ADR

- [Ferrolap 架构概览](../architecture/overview.md)
- [Ferrolap 架构决策与路线图](../architecture/architecture-decisions.md)
- [Ferrolap 用户文档站点方案](../adr/0002-docs-site-docusaurus.md)（ADR 0002）

## 总体方案与详细设计

- [Ferrolap 第一阶段技术方案：单机 MVP](phase1-standalone-mvp.md)
- [Ferrolap 存储层详细设计](storage-layer.md)
- [Ferrolap 查询引擎详细设计](query-engine.md)
- [Ferrolap 分布式与元数据详细设计](metadata.md)
- [Ferrolap 数据导入模块详细设计](data-ingestion.md)
- [阶段 3 PostgreSQL 协议设计](phase3-postgresql-protocol.md)

## 阶段 1 切片设计

- [阶段 1 第一批并行开发切片设计](phase1-batch1-slices.md)
- [阶段 1 第二批并行开发切片设计](phase1-batch2-slices.md)
- [阶段 1 第三批并行开发切片设计](phase1-batch3-slices.md)
- [阶段 1 第四批并行开发切片设计](phase1-batch4-slices.md)
- [阶段 1 第五批并行开发切片设计](phase1-batch5-slices.md)
- [阶段 1 第六批并行开发切片设计](phase1-batch6-slices.md)
- [阶段 1 第七批并行开发切片设计](phase1-batch7-slices.md)
- [Ferrolap 阶段 1 第八批并行切片设计：5 项已批准依赖接入](phase1-batch8-slices.md)
- [Ferrolap 阶段 1 第九批并行切片设计](phase1-batch9-slices.md)

## M9 切片设计

- [M9（Iceberg）只读查询第一刀设计](m9-iceberg-slice-1.md)
- [M9（Iceberg）只读查询第二切片设计](m9-iceberg-slice-2.md)
- [M9（Iceberg）只读查询第三切片设计](m9-iceberg-slice-3.md)
- [M9（Iceberg）只读查询第四切片设计](m9-iceberg-slice-4.md)
- [M9（Iceberg）只读查询第五切片设计](m9-iceberg-slice-5.md)
- [M9（Iceberg）只读查询第六切片设计](m9-iceberg-slice-6.md)
- [M9 Iceberg 外部表第七切片设计（`$history` / `$manifests` / `$files` 元数据表）](m9-iceberg-slice-7.md)
- [M9 Iceberg 第八切片设计：外部目录 HTTPS/TLS 与 REST `credential` OAuth2](m9-iceberg-slice-8.md)
- [M9 Iceberg 第九切片设计：REST `/v1/config` 前缀发现、规范字面量类型与 `$partitions` / `DESC`](m9-iceberg-slice-9.md)

## 决策记录

- [决策 A：MetaStore 值的线格式（紧凑 JSON + `format_version`）](decisions/2026-11-20-decision-a-metastore-value-encoding.md)
- [决策：M3 必须实现进程内租约与 watch](decisions/2026-11-27-m3-leases-and-watch.md)
- [决策：PR #65 C1–C5（`BUCKET_SCHEME_V1` 与写入期统计）](decisions/2026-11-27-m4-q5-bucket-stats.md)
- [M5 P5 定案（架构师，2026-11-27 03:44 EST / 16:44 北京时间）](decisions/2026-11-27-m5-p5.md)
- [决策：M5 协议定案（激活 opensrv、认证、fork 差额与编码）](decisions/2026-11-27-m5-protocol.md)
- [决策：FLOAT/DOUBLE 谓词比较采用 IEEE-754 数值序（门禁 A）](decisions/2026-11-28-m4-float-cmp-executor.md)
- [决策：打开文件级浮点 min/max 裁剪（门禁 B+C）](decisions/2026-11-28-m4-float-prune.md)
- [决策：Q10 浮点 min/max（`StatValue::F64`）](decisions/2026-11-28-q10-float-minmax.md)
- [决策：issue #100 M4-01 redb 故障注入替代覆盖与生成模型口径](decisions/2026-12-02-m4-01-redb-injection-ruling.md)
- [决策：Stream Load `format=json` 的七项用户可见行为](decisions/2026-12-07-stream-load-json.md)
- [决策：Stream Load ErrorURL（错误行明细下载）](decisions/2026-12-11-stream-load-errorurl.md)
- [决策：M7 `information_schema` 库名和视图名的大小写匹配](decisions/2026-12-13-m7-information-schema-case.md)
- [决策：M7 Connector/J `DatabaseMetaData` 覆盖探测中的新失败](decisions/2026-12-13-m7-jdbc-metadata-coverage.md)
- [决策：M7 Connector/J `DatabaseMetaData` 大小写匹配之后的规划失败](decisions/2026-12-13-m7-jdbc-metadata-planning.md)
- [决策：M7 规划实现后 `information_schema` 的 `getTables` 返回 0 行](decisions/2026-12-13-m7-jdbc-metadata-system-view.md)
- [决策：M7 可选的 `ALTER TABLE ADD/DROP COLUMN`](decisions/2026-12-14-m7-alter-add-drop-column.md)
- [决策：M7 服务端预处理的参数类型缺口](decisions/2026-12-14-m7-prepared-parameter-types.md)
- [决策：Ferrolap `length()` 的计数单位](decisions/2026-12-15-m8-length-counting-unit.md)

## 设计评审

- [分布式与元数据详细设计评审](reviews/distributed-metadata-design-review.md)
- [分布式与元数据详细设计评审（对照草案 r2.3）](reviews/distributed-metadata-design-review-r2.3.md)
- [分布式与元数据详细设计评审（对照草案 r2.4）](reviews/distributed-metadata-design-review-r2.4.md)
- [分布式与元数据详细设计评审（对照草案 r2.5）](reviews/distributed-metadata-design-review-r2.5.md)
- [查询引擎详细设计评审（对照草案 v1.2）](reviews/query-engine-design-review.md)
- [查询引擎详细设计评审（对照草案 v1.4）](reviews/query-engine-design-review-v1.4.md)
