# 文档索引

Ferrolap 是 Apache-2.0 许可的 Rust OLAP 数据库。

## 架构

- [架构决策与路线图](architecture/architecture-decisions.md)：各模块取舍、已定决策、分阶段路线图与关键风险。

## 设计

- [第一阶段技术方案：单机 MVP](design/phase1-standalone-mvp.md)：单机 MVP（草案 v5）。
- [存储层详细设计](design/storage-layer.md)：草案 r3.15。
- [查询引擎详细设计](design/query-engine.md)：草案 v1.4.4。
- [分布式与元数据详细设计](design/metadata.md)：草案 r2.8。
- [数据接入详细设计](design/data-ingestion.md)：草案 r6.4。
- [阶段 3 PostgreSQL 协议设计](design/phase3-postgresql-protocol.md)：草案。
- 设计评审（`design/reviews/`）：
  - [分布式元数据评审（r2 / r2.1）](design/reviews/distributed-metadata-design-review.md)
  - [分布式元数据评审（r2.3）](design/reviews/distributed-metadata-design-review-r2.3.md)
  - [分布式元数据评审（r2.4）](design/reviews/distributed-metadata-design-review-r2.4.md)
  - [分布式元数据评审（r2.5）](design/reviews/distributed-metadata-design-review-r2.5.md)
  - [查询引擎评审（v1.2）](design/reviews/query-engine-design-review.md)
  - [查询引擎评审（v1.4）](design/reviews/query-engine-design-review-v1.4.md)

## 产品与测试

- [产品需求文档](prd/prd.md)：PRD doc_version 6。
- [阶段 0 测试计划](test/test-plan.md)：doc_version 4。
- [基准测试方案](test/benchmarks.md)：v4.1。
- [M5 验收记录](test/m5-acceptance.md)

## 用户指南

- [快速开始](user-guide/quick-start.md)（英文：[Quick Start](user-guide/quick-start.en.md)）

阶段 0 说明。除连接页外，下列五篇为 M6 中文初稿：写明当前 `main` 已有行为与计划中尚未落地的能力，不要把未实现的接口当作已可用。

- [连接 Ferrolap](user-guide/connect.md)
- [导入数据](user-guide/data-loading.md)
- [用 Stream Load 导入数据](user-guide/stream-load.md)
- [用 FILES() 从表函数导入](user-guide/files-table-function.md)
- [与导入相关的 HTTP 入口](user-guide/http-interfaces.md)
- [数据 Compaction（默认关闭；SQL 与 HTTP 手动触发已可用）](user-guide/compaction.md)

## 术语、约定与决策

- [术语表](glossary.md)
- [文档目录与写作约定](contributing/doc-conventions.md)
- [Ferrolap 项目约定](process/project-conventions.md)：与 Wei 约定的提交、评审、合入检查、依赖、支出与 CI、文档规则，以及暂缓与待决定事项。
- [决策：issue #100 M4-01 redb 故障注入替代覆盖与生成模型口径](design/decisions/2026-12-02-m4-01-redb-injection-ruling.md)
- [ADR 0002：文档站点用 Docusaurus](adr/0002-docs-site-docusaurus.md)

## 品牌

- [品牌与 Logo](brand/README.md)：定稿 Logo（v4 B「负形 F」）、色值与使用说明。
