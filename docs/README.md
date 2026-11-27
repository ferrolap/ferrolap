# 文档索引

Ferrolap 是 Apache-2.0 许可的 Rust OLAP 数据库，设计上借鉴 Apache Doris、StarRocks 等系统。

## 架构

- [架构选型：主流 OLAP 系统逐模块对比](architecture/olap-architecture-comparison.md)：主架构对比（Doris、StarRocks、Hologres、ClickHouse、Databend、DuckDB、DataFusion、Snowflake）。

## 设计

- [第一阶段技术方案：单机 MVP](design/phase1-standalone-mvp.md)：单机 MVP（草案 v5）。
- [存储层详细设计](design/storage-layer.md)：草案 r3.15。
- [查询引擎详细设计](design/query-engine.md)：草案 v1.4.4。
- [分布式与元数据详细设计](design/metadata.md)：草案 r2.8。
- [数据接入详细设计](design/data-ingestion.md)：草案 r6.4。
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

## 术语、约定与决策

- [术语表](glossary.md)
- [文档目录与写作约定](contributing/doc-conventions.md)
- [ADR 0002：文档站点用 Docusaurus](adr/0002-docs-site-docusaurus.md)

## 品牌

- [品牌与 Logo](brand/README.md)：定稿 Logo（v4 B「负形 F」）、色值与使用说明。

## 归档

- [架构选型：Doris vs StarRocks 逐模块对比](archive/doris-vs-starrocks.md)：已被主架构对比取代，仅作历史保留。
