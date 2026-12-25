# 文档索引

Ferrolap 是 Apache-2.0 许可的 Rust OLAP 数据库。

本页按用户指南、参考、运维、设计、测试、流程分组。篇目较多的目录另有子目录索引，从对应分组进入。

## 用户指南

- [用户指南索引](user-guide/README.md)（英文：[User Guide Index](user-guide/README.en.md)）：快速开始、连接、建表、导入、HTTP 入口、Compaction 与 Iceberg 外部 Catalog，含英文配对页。
- [快速开始](user-guide/quick-start.md)（英文：[Quick Start](user-guide/quick-start.en.md)）

用户指南：各篇写明当前 `main` 上已合入、尚未发布的行为，并单独注明计划中尚未落地的能力，不要把未实现的接口当作已可用。

- [连接 Ferrolap](user-guide/connect.md)
- [导入数据](user-guide/data-loading.md)
- [用 Stream Load 导入数据](user-guide/stream-load.md)
- [用 FILES() 从表函数导入](user-guide/files-table-function.md)
- [与导入相关的 HTTP 入口](user-guide/http-interfaces.md)
- [数据 Compaction（默认关闭；SQL 与 HTTP 手动触发已可用）](user-guide/compaction.md)
- [只读访问 Iceberg 外部 Catalog](user-guide/iceberg-catalog.md)（英文：[Read-only Access to Iceberg External Catalogs](user-guide/iceberg-catalog.en.md)）

## 参考

- [参考索引](reference/README.md)（英文：[Reference Index](reference/README.en.md)）：SQL、类型、HTTP API、错误码、兼容性与已知限制，含英文配对页。
- [兼容性差异清单](reference/compatibility-differences.md)（英文：[Compatibility Differences](reference/compatibility-differences.en.md)）
- [会话变量与 SET 参考](reference/sql/variables.md)（英文：[Session Variables and SET Reference](reference/sql/variables.en.md)）
- [EXPLAIN 参考](reference/sql/explain.md)（英文：[EXPLAIN Reference](reference/sql/explain.en.md)）
- [错误码汇总](reference/error-codes.md)（英文：[Error Code Summary](reference/error-codes.en.md)）
- [M2 MySQL 兼容函数](reference/sql/functions.md)
- [Ferrolap v0.1.0 发布说明（草稿）](release-notes/v0.1.0.md)（英文：[Ferrolap v0.1.0 Release Notes (Draft)](release-notes/v0.1.0.en.md)）
- [Ferrolap 术语表（中英对照）](glossary.md)

## 运维

- [运维索引](ops/README.md)：部署、监控与排障。
- [单机部署](ops/deployment.md)

## 设计

- [设计索引](design/README.md)：详细设计、切片设计、决策记录与设计评审。
- [Ferrolap 架构概览](architecture/overview.md)：模块与 crate 划分、请求路径、单机与集群形态、存储与元数据（另有[英文版](architecture/overview.en.md)）。
- [Ferrolap 架构决策与路线图](architecture/architecture-decisions.md)：各模块取舍、已定决策、分阶段路线图与关键风险。
- [Ferrolap 用户文档站点方案](adr/0002-docs-site-docusaurus.md)（ADR 0002）
- [Ferrolap 第一阶段技术方案：单机 MVP](design/phase1-standalone-mvp.md)：单机 MVP（草案 v5）。
- [Ferrolap 存储层详细设计](design/storage-layer.md)：草案 r3.30。
- [Ferrolap 查询引擎详细设计](design/query-engine.md)：草案 v1.4.7。
- [Ferrolap 分布式与元数据详细设计](design/metadata.md)：草案 r2.13。
- [Ferrolap 数据导入模块详细设计](design/data-ingestion.md)：草案 r6.9。
- [阶段 3 PostgreSQL 协议设计](design/phase3-postgresql-protocol.md)：草案。
- 设计评审（`design/reviews/`）：
  - [分布式与元数据详细设计评审](design/reviews/distributed-metadata-design-review.md)
  - [分布式与元数据详细设计评审（对照草案 r2.3）](design/reviews/distributed-metadata-design-review-r2.3.md)
  - [分布式与元数据详细设计评审（对照草案 r2.4）](design/reviews/distributed-metadata-design-review-r2.4.md)
  - [分布式与元数据详细设计评审（对照草案 r2.5）](design/reviews/distributed-metadata-design-review-r2.5.md)
  - [查询引擎详细设计评审（对照草案 v1.2）](design/reviews/query-engine-design-review.md)
  - [查询引擎详细设计评审（对照草案 v1.4）](design/reviews/query-engine-design-review-v1.4.md)

## 测试

- [测试索引](test/README.md)：测试计划、基准测试方案、各里程碑验收记录与 M8 核对记录。
- [阶段 0 测试策略与测试计划](test/test-plan.md)：doc_version 5.10。
- [Ferrolap 基准测试方案](test/benchmarks.md)：v4.3。
- [M5 协议 v1 验收](test/m5-acceptance.md)

## 流程

- [Ferrolap 产品需求文档（PRD）](prd/prd.md)：PRD doc_version 8.2。
- [Ferrolap 文档目录与写作约定](contributing/doc-conventions.md)
- [Ferrolap 开发者上手说明](contributing/developer-guide.md)：仓库结构、构建要求、测试与检查、提交与评审流程（另有[英文版](contributing/developer-guide.en.md)）。
- [Ferrolap 项目约定](process/project-conventions.md)：与 Wei 约定的提交、评审、合入检查、依赖、支出与 CI、文档规则，以及暂缓与待决定事项。
- [Ferrolap Logo（定稿：v4 B「负形 F」）](brand/README.md)：定稿 Logo、色值与使用说明。
- [Ferrolap 品牌规范（简版，配合 Logo 定稿 v4 B）](brand/BRAND.md)
- [决策：issue #100 M4-01 redb 故障注入替代覆盖与生成模型口径](design/decisions/2026-12-02-m4-01-redb-injection-ruling.md)
