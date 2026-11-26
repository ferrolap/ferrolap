# Ferrolap 架构选型：主流 OLAP 系统逐模块对比

> **文档性质**：本文是 Ferrolap 项目的架构选型建议文档（recommendation doc），供团队讨论参考。文中的决策记录截至 2026-11-13。本轮修订：阶段 1 路线改为共享数据（shared-data，存算分离）；HSAP（含行存点查）改为正式交付（阶段 0 锁接口、阶段 1 交付 v1、阶段 2 交付行列混存）；Routine Load、FILES() 读 S3、Stream Load 2PC 在阶段 1，COPY INTO / Stage 与多表原子导入（可选）在阶段 2。
> **许可证**：Apache-2.0
> **整理日期**：2026-11-13
> **前一版**：[doris-vs-starrocks.md](../archive/doris-vs-starrocks.md)（Doris 与 StarRocks 两方对比，已被本文取代，仅作历史保留）
>
> 按“谁的设计好就用谁的”原则，本文逐个模块对比 **Apache Doris、StarRocks、阿里云 Hologres、ClickHouse、Databend、DuckDB、Apache DataFusion、Snowflake** 八个系统，重新决定 Ferrolap 每个模块的采纳方案，并更新 Rust 实现路线、分阶段路线图和主要风险。文中标“建议”的是判断；其余事实都来自文末列出的官方文档、论文和源码。Hologres 和 Snowflake 闭源，相关事实只能来自官方文档和论文，无法用源码核实，不确定处已标“待确认”。

## 目录

- [结论速览](#结论速览)
- [已定决策](#已定决策)
- [八个系统概览](#八个系统概览)
- [Databend：Rust 参考实现与可复用 crate](#databendrust-参考实现与可复用-crate)
- [逐模块对比](#逐模块对比)
  1. [整体架构与元数据服务](#1-整体架构与元数据服务)
  2. [SQL 解析与语义分析](#2-sql-解析与语义分析)
  3. [查询优化器](#3-查询优化器)
  4. [执行引擎与调度](#4-执行引擎与调度)
  5. [存储格式与索引](#5-存储格式与索引)
  6. [数据模型](#6-数据模型)
  7. [数据导入](#7-数据导入)
  8. [实时更新与主键](#8-实时更新与主键)
  9. [物化视图与增量计算](#9-物化视图与增量计算)
  10. [数据湖与外部 Catalog](#10-数据湖与外部-catalog)
  11. [存算分离](#11-存算分离)
  12. [缓存](#12-缓存)
  13. [高可用与副本](#13-高可用与副本)
  14. [协议兼容（MySQL / PostgreSQL）](#14-协议兼容mysql--postgresql)
  15. [资源隔离与计算组](#15-资源隔离与计算组)
- [分阶段路线图](#分阶段路线图)
- [关键风险](#关键风险)
- [其他参考](#其他参考)
- [待确认事项](#待确认事项)
- [参考来源](#参考来源)

## 结论速览

| 模块 | 建议借鉴 | 相对两方版本的变化 | Rust 起步 |
| --- | --- | --- | --- |
| 1. 整体架构与元数据服务 | StarRocks + Databend | 新增：元数据服务参考 databend-meta（基于 openraft） | openraft、tokio、arrow-rs |
| 2. SQL 解析与语义分析 | DataFusion 生态 + Doris/StarRocks DDL | 先 MySQL 方言；协议层可插拔，PostgreSQL 后加 | datafusion-sqlparser-rs |
| 3. 查询优化器 | StarRocks + Databend + Snowflake | 新增：DPhyp 定 Join 顺序、写入时维护统计、分布方式推迟到运行时 | datafusion（MVP）→ 自研 |
| 4. 执行引擎与调度 | Databend + Doris + Hologres | 改：由“Doris 为主”改为 Databend 式 Processor 图 + Doris 时间片 + Hologres 调度组 | arrow-rs、datafusion、tokio |
| 5. 存储格式与索引 | 融合（StarRocks + ClickHouse + Databend） | 新增：稀疏主键索引 + 跳数索引；Fuse 式快照元数据 | arrow-rs（parquet）、tantivy |
| 6. 数据模型 | StarRocks 为主 | 新增：ClickHouse 合并期变换作 Aggregate 模型参考 | 自研 |
| 7. 数据导入 | 融合 | 新增：ClickHouse 异步插入、COPY INTO / Stage | arrow-rs、object_store、axum |
| 8. 实时更新与主键 | StarRocks + Hologres | 新增：WAL+MemTable 即写即见、`INSERT ON CONFLICT`、Fixed Plan | roaring（位图） |
| 9. 物化视图与增量计算 | Doris 改写 + Dynamic Table 刷新 | 新增：Hologres/Snowflake Dynamic Table 增量刷新 | 自研 |
| 10. 数据湖与外部 Catalog | 融合 | 新增：Databend 已在生产中用 iceberg-rust | iceberg-rust、paimon-rust、delta-rs、object_store |
| 11. 存算分离 | Snowflake + Databend | 改：由“StarRocks 为主”改为对象存储优先、不可变文件 + 元数据快照 | object_store（阶段 0）、opendal（后续）、openraft |
| 12. 缓存 | 融合 | 新增：一致性哈希分配文件、行缓存、结果缓存 | foyer |
| 13. 高可用与副本 | 融合 | 新增：内存级分片副本（Hologres）、失败查询透明重试（Snowflake） | openraft |
| 14. 协议兼容 | 先 MySQL，后加 PostgreSQL | 已决定（Wei，2026-11-13）：协议层可插拔 | opensrv-mysql / pgwire |
| 15. 资源隔离与计算组 | StarRocks + Snowflake + Hologres | 新增：共享数据的多计算组 + 自动扩缩 | 自研 |

> **建议（总览）**：
> - 两方版本的主体结论保留：存储分层、主键表、Resource Group 仍以 StarRocks 为主，MV 改写仍以 Doris 为基线。
> - 存算分离与整体形态转向 Snowflake / Databend 的“对象存储 + 不可变文件 + 元数据快照 + 无状态计算”，并从第一天起按这一接口设计存储层。
> - 执行调度改为 Databend 式 Processor 图（Rust 原生，同步/异步任务分开），再叠加 Doris 的时间片和 Hologres 的调度组公平性。
> - Databend 是最重要的 Rust 参考：openraft、opendal、opensrv 都出自或被它在生产中使用，roaring、tantivy、iceberg-rust 的用法也可直接参考。
> - 协议已于 2026-11-13 由 Wei 决定：先 MySQL、后加 PostgreSQL，协议层可插拔。同日决定：HSAP（含行存点查）改为正式交付，不再是可选能力；不缩小“对象存储优先”和“先做 MySQL 协议”。排期已由项目经理拍板，见决策 2 与路线图：阶段 1 的 HSAP v1 含按 PK 的 UPSERT / DELETE；`UNIQUE KEY` 映射到同一套主键实现。

## 已定决策

以下四项已于 **2026-11-13** 由 Wei 决定。

| # | 决策 | 选项 | 结论（Wei，2026-11-13） |
| --- | --- | --- | --- |
| 1 | 协议兼容路线 | A. 只做 MySQL；B. 只做 PostgreSQL；C. 先 MySQL，后加 PostgreSQL | **已决定：先做 MySQL，之后再加 PostgreSQL；协议层从一开始做成可插拔。** 详见第 14 节 |
| 2 | 是否做 HSAP（行存 / 行列混存 + 高 QPS 点查服务） | A. 不做，纯分析；B. 可选行存；C. 正式交付 | **已决定（2026-11-13）：正式交付，不再是可选能力；排期已拍板。** 阶段 0 把 `point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 升为正式接口并用替身锁住契约，catalog 持久化 PRIMARY KEY 等属性，不交付生产行存；阶段 1（存算分离，多节点必须配对象存储）交付 HSAP v1——主键表、主键索引、行存点查同一阶段，**按 PK 的 UPSERT / DELETE 同时必达**，行存共用 Committer + TxnManager，事实来源仍是对象存储 + 快照，本地只有 serving 缓存；查询走 PointLookup 计划算子，禁止协议层绕过规划器。默认 `orientation=column`，阶段 1 的 PK / UNIQUE KEY 表默认 `row`，`hybrid` 为阶段 2 且须显式声明。`UNIQUE KEY` 映射到同一套主键实现，不另做 Merge-on-Read Unique。列存 DelVector 仍在阶段 2；阶段 1 的 PK DELETE / UPSERT 用行存墓碑或同一 Snapshot 内主键最新一行。不为 HSAP 提前做 PostgreSQL。 |
| 3 | 存储接口以存算分离为先还是存算一体为先 | A. 本地盘为主，后加对象存储；B. 接口按对象存储设计，本地盘只是一种后端 | **已决定：存储接口以对象存储为先**（本地盘只是一种后端）。MVP 用本地文件系统后端跑通 |
| 4 | 是否直接依赖 Databend 的组件 | A. 只参考设计；B. 直接依赖 databend-meta、Databend 的 iceberg-rust 分支等 | **已决定（Wei，2026-11-13）：opensrv 与 openraft 可以直接依赖，阶段 0 允许 opensrv 的 git 依赖。只有 databend-meta 与 Databend 自维护的 iceberg-rust 分支只作参考，不直接依赖。** opendal 是 ASF 项目（2024-01 毕业，起源于 Databend），不计入 Databend 组件，因此可以依赖，但是后续选项，放在存储 trait 之后（阶段 0 用 object_store，见下方项目经理决定） |

### 项目经理补充决定（2026-11-13）

1. **阶段 0 存储访问库用 object_store 0.13.x**，即 DataFusion 55.2 的 Parquet 读取所用版本。当前 OpenDAL 桥接要求 object_store 0.14，与之不相容。opendal 仍可作为后续选项，放在存储 trait 之后。
2. **Arrow Flight SQL 在阶段 4 交付**，不与阶段 0 的 MySQL 协议同时提供。
3. **术语**：Ferrolap 的 **Segment（数据文件）** 只表示数据文件。层次是 Snapshot → Manifest → Segment。每篇文档首次出现写「Segment（数据文件）」，后文只写 Segment（以术语表为准）。
4. 删除向量用 **roaring 0.12.x**。HTTP 框架用 **axum**；poem / hyper 仍作参考。
5. **TPC-H 与 ClickBench 的查询文本不入库**；基准在运行时获取。

## 八个系统概览

| 系统 | 形态 | 主要语言 / 开源 | 定位要点 |
| --- | --- | --- | --- |
| Apache Doris | FE + BE MPP，3.0 起可选存算分离 | Java + C++，Apache-2.0 | 实时分析、MySQL 协议、湖仓一体 |
| StarRocks | FE + BE/CN MPP，3.0 起存算分离 | Java + C++，Apache-2.0 | 零外部依赖、主键表、CBO |
| Hologres | FE + HoloWorker，存算分离于盘古 | 闭源（阿里云） | HSAP：分析 + 在线服务，兼容 PostgreSQL 11 |
| ClickHouse | 单一服务进程，MergeTree 存储 | C++，Apache-2.0，50,922 stars（2026-11） | 极致单表扫描与聚合；Cloud 版用 SharedMergeTree |
| Databend | Meta 服务 + 无状态 Query 节点 + 对象存储 | **Rust**，Apache-2.0（少量企业特性为 Elastic 2.0），9,494 stars（2026-11） | 云原生数仓，“rebuilt from scratch”，运行在 S3 上 |
| DuckDB | 嵌入式进程内数据库 | C++，MIT，43,056 stars（2026-11） | 单机分析、零依赖、扩展机制 |
| Apache DataFusion | 可嵌入的查询引擎库 | **Rust**，Apache-2.0，9,603 stars（2026-11） | 构建数据库的“积木”，Ferrolap MVP 直接复用 |
| Snowflake | 存储 / 虚拟仓库 / 云服务三层 | 闭源 | 多集群共享数据架构的代表 |

GitHub star 数为 2026-11-13 通过 GitHub API 读取；Doris 16,214、StarRocks 12,253、Apache Pinot 6,175。

## Databend：Rust 参考实现与可复用 crate

Databend 是八个系统中唯一用 Rust 从零写成的完整分布式数仓，对 Ferrolap 的参考价值最高。以下依据其仓库根 `Cargo.toml`（2026-11-13 读取）和官方文档。

### 仓库结构

- `src/meta/`：元数据服务相关（admin、api、app、client、protos、schema-api、store 等）；独立的 meta 服务已拆到 [databendlabs/databend-meta](https://github.com/databendlabs/databend-meta)，描述为“Standalone meta-service for Databend, built on OpenRaft”，依赖 `openraft 0.10.0-alpha.29`、`raft-log`、`rotbl`、`sled`、`tonic`。
- `src/query/`：ast、catalog、expression、formats、functions、pipeline、service、settings、sql、storages 等；`src/query/storages/` 下有 fuse、iceberg、paimon、parquet、orc、stage、stream、system 等存储实现。
- `src/query/service/src/servers/`：mysql、http、flight、flight_sql 等协议服务端。
- `ee` 目录：企业特性。README 说明“Databend is licensed under Apache 2.0. A small set of enterprise features is under Elastic 2.0”。

### 可直接复用或参考的 crate

| crate | Databend 中的用途 | Ferrolap 建议用法 |
| --- | --- | --- |
| openraft | databend-meta 的 Raft 共识（databendlabs 维护） | 直接用于**元数据节点**（Metadata Node）的元数据复制 |
| opendal 0.55 | 访问 S3/GCS/Azure 等存储 | 后续可选后端，放在存储 trait 之后。阶段 0 用 object_store 0.13.x（DataFusion 55.2 的 Parquet 读取所用）。当前 OpenDAL 桥接要求 object_store 0.14，与之不相容 |
| opensrv-mysql（git，databendlabs/opensrv） | MySQL 协议服务端 | 阶段 0 直接用（决策 1：先 MySQL） |
| arrow / arrow-flight 59.x（feature `flight-sql`） | 内存格式、Flight SQL 服务 | 内存格式跟随 DataFusion，Flight SQL 用 arrow-flight 59.x 的 `flight-sql` feature。跨节点 Exchange 在阶段 1。Arrow Flight SQL 在阶段 4 交付，不与阶段 0 同时提供 |
| parquet | Databend 用 58.x（`async`）写 Fuse 的 Block | Ferrolap 用 parquet 59.x，与 DataFusion 55.2 的 arrow/parquet `^59.2` 一致（MVP 钉 59.3.3），对应 Fuse 的 Block |
| iceberg（Databend 维护的 iceberg-rust `dev` 分支）及 glue/hms/rest/s3tables catalog | Iceberg 表读写 | 该分支只作参考，不直接依赖（决策 4）。上游只读能力推迟，见路线图 |
| tantivy 0.26、tantivy-jieba | 全文 / 倒排索引，含中文分词 | 作为倒排索引底座的首选候选 |
| roaring ^0.10 | 位图 | Ferrolap 用 roaring 0.12.x 做 DelVector（2026-11-13）。表中 ^0.10 只是 Databend 当前版本 |
| jsonb 0.5 | 半结构化（Variant）类型的二进制编码 | 参考或直接用于 JSON 类型 |
| nom、logos、pratt（`databend-common-ast`） | 自研 SQL 解析器 | 参考；MVP 仍用 sqlparser-rs |
| arrow-udf-runtime（JavaScript、WASM）、arrow-udf-python-worker | 沙箱化 UDF | 阶段 4 UDF 方案参考 |
| poem、tonic、hyper | HTTP 服务、gRPC | HTTP 用 axum；poem / hyper 仍作参考。gRPC 参考 tonic |
| sled、raft-log、rotbl | meta 的本地存储与日志 | 元数据本地存储选型参考 |

表中的 **opendal 0.55、tantivy 0.26、roaring ^0.10、parquet 58.x** 是 Databend 当前使用的版本（2026-11-13 读其仓库根 `Cargo.toml`），不是这些 crate 在 crates.io 上的最新版本。Ferrolap 的删除向量用 roaring 0.12.x，不沿用 ^0.10。Ferrolap 的 parquet 用 **59.x**，与 arrow-flight 59.x 以及 DataFusion 55.2 要求的 arrow/parquet `^59.2` 一致（MVP 文档钉在 59.3.3），不沿用 Databend 的 58.x。

### 值得照搬的设计模式

1. **Fuse 表格式（类 Git）**：Snapshot（类似 commit，不可变，指向一组 Segment）→ Segment（类似 tree，Block 集合 + 汇总统计，可被多个 Snapshot 共享）→ Block（类似 blob，不可变 Parquet 文件 + 列级统计）。天然支持 Time Travel 与快照回滚。

> **术语（2026-11-13）**：在 Ferrolap 文档中，Databend Fuse 的 “Segment” 称为 **Manifest**。层次是 Snapshot → Manifest → Segment。上文保留 Databend 自己的叫法（Fuse 的 Segment ≠ Ferrolap 的 Segment）；下文写 Ferrolap 时按这个对应关系换算，后文只写 Segment。
2. **Processor 图执行**：物理计划由 `PipelineBuilder` 转成 Processor 管道（Source / Transform / Sink）；每个 Processor 通过 `event()` 返回 `Sync`（放入同步队列，调用 `process`）或 `Async`（放入异步队列，调用 `async_process`）；执行线程从全局任务队列 steal 任务。官方称为 push-pull 结合的 pipeline 引擎。
3. **优化器**：先做去相关、谓词/Limit 下推、聚合拆分，再用 DPhyp 定 Join 顺序，Cascades memo 选物理算子；写入时自动维护行数、取值范围、NDV；规划阶段决定本地或分布式，把广播改写为按 key shuffle。
4. **结果缓存**：结果元数据存 meta 服务，结果数据存对象存储；键为租户 + 格式化 AST 的 SHA-256，默认 TTL 300 秒，单个结果默认上限 1 MiB；写缓存时复制一条 pipeline 分支接 `WriteResultCache` sink。
5. **云版弹性**：Databend Cloud 的计算集群可按负载动态增减节点。

> **建议**：不复制 `ee` 目录下 Elastic 2.0 许可的代码；Apache-2.0 部分可参考，移植时保留版权与 NOTICE。

## 逐模块对比

每个模块列出各系统的做法（事实，未涉及的系统省略）、Ferrolap 的取舍（建议）和 Rust 实现思路。

### 1. 整体架构与元数据服务

| 系统 | 做法 |
| --- | --- |
| Doris | FE + BE 两类进程；FE 分 Master / Follower / Observer，元数据经 BDB JE 同步；存算分离下 MetaService 把元数据存 FoundationDB |
| StarRocks | FE + BE（存算一体）或 CN（无状态，存算分离）；FE 用 BDB JE，Raft 选主；强调零外部依赖 |
| Hologres | FE（鉴权、解析、优化，多 FE，兼容 PG 11）+ HoloWorker（QE、存储引擎、缓存、HOS 调度器）+ Meta Service（表结构、Shard 分布）+ Holo Master（部署在 K8s 上，负责组件恢复）；存储在盘古 |
| ClickHouse | 单一服务进程，分查询处理、存储、集成三层；复制协调依赖 Raft 实现的 Keeper（C++，可替代 ZooKeeper） |
| Databend | 独立 meta 服务（基于 OpenRaft）+ 无状态 Query 节点 + 对象存储 |
| Snowflake | 三层：数据存储（S3）、虚拟仓库（计算）、云服务（元数据、优化、事务、安全）；元数据在可扩展的事务型 KV 中；各服务间通过 REST 通信 |
| DuckDB | 嵌入式进程内库，无服务端、零外部依赖 |

- **建议借鉴**：StarRocks + Databend
- **取舍理由**：建议：保持 StarRocks 的“两类角色、零外部依赖”（不引入 FoundationDB、ZooKeeper），但把元数据做成 Databend / Snowflake 式的独立逻辑服务层：**元数据节点**（Metadata Node）负责元数据（openraft）与解析优化，**计算节点**（Compute Node）尽量无状态。部署上仍可做成同一个二进制按角色启动。
- **Rust 方案**：元数据服务用 openraft，结构参考 databend-meta（Raft 日志 + 本地 KV 快照 + gRPC API）；节点 RPC 用 tonic / tokio，数据面用 Arrow。
- **相关 crate**：openraft、tokio、tonic、arrow-rs
- **来源**：
  - https://docs.starrocks.io/docs/introduction/Architecture/
  - https://doris.apache.org/docs/dev/features-architecture/system-architecture/
  - https://help.aliyun.com/zh/hologres/product-overview/architecture
  - https://clickhouse.com/docs/academic_overview
  - https://github.com/databendlabs/databend-meta
  - https://docs.snowflake.com/en/user-guide/intro-key-concepts
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf

### 2. SQL 解析与语义分析

| 系统 | 做法 |
| --- | --- |
| Doris | ANTLR 文法 `DorisParser.g4`（Nereids），高度兼容 MySQL，覆盖大部分 MySQL 与 Hive 函数 |
| StarRocks | ANTLR 文法 `StarRocks.g4` / `StarRocksLex.g4`，兼容 MySQL |
| Hologres | 兼容 PostgreSQL 11 语法；PQE 用于 PostGIS、PL/JAVA/SQL/Python 等 PG 扩展 |
| Databend | 自研解析器：nom + logos + pratt，位于 `databend-common-ast` |
| DuckDB | 文档有“PostgreSQL Compatibility”与“PEG Parser”章节；类型在 Binder 而非 Parser 中解析 |
| DataFusion | 使用 datafusion-sqlparser-rs，内置 MySQL、PostgreSQL、Hive 等方言 |

- **建议借鉴**：DataFusion 生态（sqlparser-rs）+ Doris/StarRocks 的 OLAP DDL
- **取舍理由**：建议：MVP 用 sqlparser-rs，与 DataFusion 计划层衔接最省力；方言随第 14 节的协议决策选择 `MySqlDialect` 或 `PostgreSqlDialect`。OLAP DDL（`PARTITION BY`、`DISTRIBUTED BY`、`PROPERTIES`）参考 Doris/StarRocks 取交集。若后期需要更好的报错与性能，再评估 Databend 的自研解析器路线。
- **Rust 方案**：在 sqlparser-rs 上定义 Ferrolap 方言；语义分析（绑定 catalog、类型推导）自研，输出自己的逻辑计划。
- **相关 crate**：datafusion-sqlparser-rs；参考 nom / logos / pratt
- **来源**：
  - https://github.com/apache/datafusion-sqlparser-rs
  - https://github.com/StarRocks/starrocks/tree/main/fe/fe-grammar
  - https://doris.apache.org/docs/dev/query-acceleration/optimization-technology-principle/query-optimizer/
  - https://raw.githubusercontent.com/databendlabs/databend/main/Cargo.toml
  - https://duckdb.org/docs/2.0/internals/overview

### 3. 查询优化器

| 系统 | 做法 |
| --- | --- |
| Doris | Nereids：Cascades 框架，RBO/CBO 都用“规则 + 模式匹配”；另有 HBO 与 MV 改写阶段 |
| StarRocks | 从零设计的类 Cascades CBO：CTE 复用、子查询改写、Join Reorder、分布式 Join 策略、低基数优化，覆盖全部 99 条 TPC-DS |
| Hologres | QO 根据统计信息（行数、NDV、MCV、直方图，ANALYZE / AutoAnalyze）做代价估算并选择执行引擎（HQE/PQE/SQE）；点查点写走 Fixed Plan 绕过优化器。框架是否为 Cascades **待确认** |
| ClickHouse | AST → 逻辑计划，做过滤下推和重排；物理计划利用表的排序（去掉排序、用有序聚合） |
| Databend | 先去相关、下推、拆分聚合，再 DPhyp 定 Join 顺序 + Cascades memo 选物理算子；写入时自动维护统计；规划时决定本地/分布式 |
| DuckDB | 表达式重写、过滤下推、DPhyp Join 排序、公共子表达式提取、IN 子句改写 |
| DataFusion | 规则型：`AnalyzerRule`、`OptimizerRule`、`PhysicalOptimizerRule`，均可扩展 |
| Snowflake | Cascades 风格自顶向下 CBO；统计在导入和更新时自动维护；不用索引，搜索空间较小；Join 数据分布方式等决定推迟到执行时 |

- **建议借鉴**：StarRocks + Databend + Snowflake
- **取舍理由**：建议：骨架仍是 Cascades CBO（StarRocks 的分布式 Join 策略和低基数优化最实用）；Join 顺序采用 DuckDB / Databend 已验证的 DPhyp；统计信息学 Databend / Snowflake 在写入时维护，免去手工 ANALYZE；Snowflake 把 Join 分布方式推迟到运行时，用一点峰值性能换稳健性，适合早期代价模型不准的阶段。HBO 仍放在后期。
- **Rust 方案**：MVP 复用 DataFusion 规则优化器；阶段 2 自研 Cascades memo + DPhyp + 写入期统计（在 Manifest / Snapshot 元数据里存 min/max/NDV 草图）。
- **相关 crate**：datafusion（MVP）；自研
- **来源**：
  - https://docs.starrocks.io/docs/introduction/Features/
  - https://docs.databend.com/guides/how-databend-works/how-databend-optimizer-works.md
  - https://duckdb.org/docs/2.0/internals/overview
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf
  - https://help.aliyun.com/zh/hologres/developer-reference/analyze-and-auto-analyze
  - https://help.aliyun.com/zh/hologres/product-overview/qe
  - https://clickhouse.com/docs/academic_overview
  - https://github.com/apache/datafusion/blob/main/docs/source/library-user-guide/query-optimizer.md

### 4. 执行引擎与调度

| 系统 | 做法 |
| --- | --- |
| Doris | Pipeline 引擎（3.0 起取代火山模型）：Fragment 拆成 Pipeline DAG，固定线程池、时间片默认 100ms、Dependency 唤醒、Local Shuffle |
| StarRocks | 全向量化 + SIMD，PipelineDriver 调度；编码数据上直接计算 |
| Hologres | HQE：自研 MPP 向量化引擎，算子 DAG 全异步、延迟物化；HOS 调度：执行上下文（EC）是用户态协作线程，切换开销可忽略；EC 池分数据绑定（WAL、Tablet）、查询、后台三类，后台 flush/compaction 用低优先级线程池；异步 pull + 背压 + 预取；Scheduling Group 按 share 和 vruntime 做类 CFS 的公平调度 |
| ClickHouse | 向量化引擎，可选代码编译；计划展开为与核数相同的并行“lane”，尽量晚地合并 |
| Databend | Processor 图，push-pull 结合；`event()` 返回 Sync / Async 分别进入同步、异步队列；线程从全局队列 steal 任务；可按运行时信息调整 pipeline |
| DuckDB | push-based 向量化，DataChunk 被推过算子树；以 pipeline breaker 切分 pipeline；morsel 驱动并行（每线程本地 sink 状态，最后合并）——morsel 细节来自第三方源码解读 |
| DataFusion | `ExecutionPlan::execute` 返回多个分区的 `SendableRecordBatchStream`，pull 式；`RepartitionExec` 实现 Volcano 式 Exchange；在 tokio Runtime 上运行，靠协作式调度让出；官方称实践中可扩展性与 DuckDB 等 push 式调度相当 |
| Snowflake | 列式、向量化、push-based；可执行 DAG 形计划；无 buffer pool；join/group by/sort 均可溢写 |

- **建议借鉴**：Databend + Doris + Hologres（上一版为 Doris 为主）
- **取舍理由**：建议：调度器采用 Databend 的 Processor 图，因为它是 Rust 原生且把 CPU 计算（Sync）和 IO（Async）显式分开，正好解决“重计算不能占住 tokio IO 线程”的问题；公平性叠加 Doris 的时间片让出与 Hologres 的 Scheduling Group（share + vruntime）；后台任务（compaction、MV 刷新）用 Hologres 式低优先级池。算子层继续吸收 StarRocks 的编码数据直接计算。MVP 期间直接用 DataFusion 的流式执行。
- **Rust 方案**：内存格式 Arrow RecordBatch；阶段 1 自研 Processor 调度器：CPU 线程池（work stealing + 时间片）+ tokio IO runtime；Processor trait 参考 Databend 的 `event` / `process` / `async_process`。
- **相关 crate**：arrow-rs、datafusion、tokio
- **来源**：
  - https://doris.apache.org/docs/4.x/key-features/pipeline-execution-engine/
  - https://www.vldb.org/pvldb/vol13/p3272-jiang.pdf
  - https://help.aliyun.com/zh/hologres/product-overview/qe
  - https://databend-internals.psiace.me/docs/source-reading/pipeline-execution/
  - https://docs.databend.com/guides/cloud/overview/architecture
  - https://duckdb.org/docs/2.0/internals/overview
  - https://blog.qsliu.dev/post/duckdb-morsel-driven/
  - https://docs.rs/datafusion/latest/datafusion/
  - https://clickhouse.com/docs/academic_overview
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf

### 5. 存储格式与索引

| 系统 | 做法 |
| --- | --- |
| Doris | 列式；排序复合键索引、Min/Max、BloomFilter、倒排索引 |
| StarRocks | Tablet → Rowset → 不可变列式 Segment；Prefix、Ordinal、ZoneMap、Bitmap、Bloom Filter、倒排、向量索引 |
| Hologres | `orientation`：column（默认，ORC，RLE/字典，位图索引）、row（SST，块索引，Bloom filter，主键即分布键和聚簇键）、row,column（V1.1 起，存两份，要求主键）；建表后不可改；属性含 distribution_key、clustering_key、event_time_column、bitmap_columns、dictionary_encoding_columns |
| ClickHouse | MergeTree：不可变 part，按主键排序；每 8192 行一个 granule，稀疏主键索引每 granule 一条、常驻内存、二分查找；跳数索引（min-max、set、Bloom）；Projection 作为另一种排序副本 |
| Databend | Fuse：Snapshot → Segment → Block（Parquet），Segment / Block 带统计用于裁剪，Bloom filter；支持 `CLUSTER BY`。Ferrolap 称其 Segment 为 Manifest，称数据文件为 Segment |
| DuckDB | 单文件存储，按 row group 水平切分（等同 Parquet row group），并行与压缩都基于 row group |
| Snowflake | micro-partition：压缩前 50–500 MB，列式，自动按写入顺序切分；元数据记录每列取值范围、NDV 等用于裁剪；可选聚簇键 |

- **建议借鉴**：融合（StarRocks + ClickHouse + Databend）
- **取舍理由**：建议：**Segment** 沿用 StarRocks 的不可变列式文件，文件内部采用 ClickHouse 的 granule + 稀疏主键索引 + 跳数索引（内存小、无需随机写，适合对象存储）；表级元数据采用 Databend Fuse / Snowflake 式快照（每次写入生成新 Snapshot；Fuse 的 Segment 在这里称为 Manifest，承载文件清单和汇总统计，用于裁剪），同时得到 Time Travel。层次是 Snapshot → Manifest → Segment。Hologres 的行存 / 行列混存是 HSAP 正式交付的参考（见决策 2）：阶段 1 行存点查，阶段 2 行列混存。
- **Rust 方案**：Segment v0 直接用 Parquet（对应 Databend Fuse 的 Block）；Segment v1 自研，加入 granule 稀疏索引、ZoneMap、Bloom、删除向量；倒排索引评估 tantivy（Databend 已用，含 jieba 中文分词）。
- **相关 crate**：arrow-rs（含 parquet）、tantivy
- **来源**：
  - https://docs.starrocks.io/docs/table_design/indexes/
  - https://clickhouse.com/docs/academic_overview
  - https://docs.databend.com/guides/how-databend-works/how-databend-fuse-engine-works.md
  - https://docs.databend.com/sql/sql-reference/table-engines/fuse
  - https://help.aliyun.com/zh/hologres/user-guide/storage-models-of-tables
  - https://help.aliyun.com/zh/hologres/developer-reference/create-tables
  - https://duckdb.org/docs/2.0/internals/storage
  - https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions

### 6. 数据模型

| 系统 | 做法 |
| --- | --- |
| Doris | Duplicate、Aggregate、Unique（MOW / MOR） |
| StarRocks | Duplicate、Aggregate、Unique、Primary Key；3.0 起排序键与主键解耦 |
| Hologres | 普通表 + 主键表；行、列、行列混存三种存储；Table Group 与 Shard 决定数据分布 |
| ClickHouse | 合并期变换：Replacing（按 part 时间戳保留最新版本）、Aggregating、TTL 合并（迁移、重压缩、删除、上卷）；`FINAL` 在查询时应用 |

- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：维持 Duplicate、Aggregate、Primary Key 三种模型。Aggregate 模型的合并逻辑参考 ClickHouse 的 Aggregating 合并；TTL 合并（降冷、上卷）作为表属性后期加入。不提供 Merge-on-Read 的 Unique 模型。
- **Rust 方案**：用 trait 抽象“写入 / Compaction 合并策略”，读路径统一。
- **相关 crate**：自研
- **来源**：
  - https://docs.starrocks.io/docs/table_design/table_types/
  - https://doris.apache.org/docs/table-design/data-model/unique
  - https://clickhouse.com/docs/academic_overview
  - https://help.aliyun.com/zh/hologres/user-guide/basic-concepts

### 7. 数据导入

| 系统 | 做法 |
| --- | --- |
| Doris | Stream Load、Broker Load、INSERT、Routine Load（Kafka）、MySQL Load、Group Commit |
| StarRocks | INSERT（含 `FILES()`）、Stream Load、Broker Load、Pipe、Routine Load、Spark Load |
| Hologres | 写入先进 WAL，再进 MemTable（立即可见），异步 flush 到盘古并 compaction；Holo Client 自动攒批 |
| ClickHouse | 同步插入每次生成一个 part（建议每批约 2 万行）；异步插入在服务端缓冲 |
| Databend | `COPY INTO` / Stage：文件先进入用户 Stage、内部 Stage 或外部对象存储 Stage，再用 `COPY INTO` 装入表；实现位于 `src/query/storages/stage`。另有 HTTP 与 MySQL 接入 |
| Snowflake | `COPY INTO` / Stage：文件先进入内部或外部 Stage，再用 `COPY INTO` 批量装载；也支持涓流插入。论文另提到 Web UI、ODBC/JDBC 等入口 |

- **建议借鉴**：融合
- **取舍理由**：建议：阶段 0 做 INSERT、HTTP Stream Load，以及 `FILES()` 表函数读取本地文件；`FILES()` 读 S3、Stream Load 两阶段提交与 **Routine Load** 在阶段 1（MVP 只预留 2PC 接口；Routine Load 的内存与调度规则在阶段 0 先留下）。`COPY INTO` / Stage 与多表原子导入（可选）放在阶段 2。高频小写入用服务端攒批（Doris Group Commit 与 ClickHouse 异步插入是同一思路），避免产生大量小文件——在对象存储上尤其重要。
- **Rust 方案**：HTTP 用 axum；poem / hyper 仍作参考。解析复用 arrow-rs CSV/JSON/Parquet；阶段 0 的外部文件经 object_store。Kafka 客户端待评估。
- **相关 crate**：arrow-rs、object_store、axum、tokio
- **来源**：
  - https://doris.apache.org/docs/data-operate/import/load-manual
  - https://docs.starrocks.io/docs/loading/loading_introduction/
  - https://clickhouse.com/docs/academic_overview
  - https://help.aliyun.com/zh/hologres/developer-reference/insert
  - https://help.aliyun.com/zh/hologres/user-guide/read-and-write-data-over-holo-client

### 8. 实时更新与主键

| 系统 | 做法 |
| --- | --- |
| Doris | Merge-on-Write：写入时按 Key 合并，部分列更新基于 MOW |
| StarRocks | Delete + Insert：主键索引定位旧行，在 DelVector 标记删除；主键索引可持久化；支持部分列与条件更新 |
| Hologres | 每个 Shard 单写多读、无锁；LSN 版本化，读己之写；列存 Tablet = 列式 LSM + delete map（位图），更新 = 删除 + 插入；PG `INSERT ON CONFLICT` 提供 InsertOrIgnore / InsertOrUpdate（部分列）/ InsertOrReplace；Fixed Plan 让点查点写绕过优化器 |
| ClickHouse | mutation 重写 part，非原子；另有轻量删除；Replacing 合并 |
| DuckDB | 乐观 MVCC + 快照隔离；旧版本存 undo buffer；每 2048 行一条列级版本信息；同行写冲突在提交时中止 |
| Snowflake | 文件不可变，DML 通过增删整个文件生成新表版本；元数据 KV 记录版本，用于 SI 和 Time Travel |

- **建议借鉴**：StarRocks + Hologres
- **取舍理由**：建议：主体仍是 StarRocks 的 Delete + Insert + DelVector（Hologres 列存的 delete map 是同一思路，两个独立系统都选它说明方向正确）；加入 Hologres 的三点：每 bucket 单写者 + WAL + MemTable 即写即见；`INSERT ON CONFLICT` 式 upsert 语义；点查点写的 Fixed Plan 快速路径（跳过优化器）。不采用 ClickHouse 的 mutation 模型（非原子）。
- **Rust 方案**：主键索引为内存哈希 + 持久化版本；DelVector 用 roaring 0.12.x（Databend 当前用 ^0.10，Ferrolap 不沿用该版本）；每 bucket 一个写入任务串行提交，读路径无锁快照。
- **相关 crate**：roaring 0.12.x
- **来源**：
  - https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
  - https://www.vldb.org/pvldb/vol13/p3272-jiang.pdf
  - https://help.aliyun.com/zh/hologres/developer-reference/insert-on-conflict
  - https://help.aliyun.com/zh/hologres/product-overview/qe
  - https://clickhouse.com/docs/academic_overview
  - https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf

### 9. 物化视图与增量计算

| 系统 | 做法 |
| --- | --- |
| Doris | 同步 MV + 异步 MV（MTMV）；全量与分区增量刷新；SPJG 透明改写，能力清单详细 |
| StarRocks | 异步 MV：多表 Join、自动触发刷新、分区刷新、透明改写，刷新进独立资源组 |
| Hologres | 实时 MV：单表、基表只追加、同步，聚合限 SUM/COUNT/AVG/MIN/MAX/RB；Dynamic Table：声明式，全量或增量刷新（增量用列存状态表保存中间聚合），`freshness` 最小 1 分钟，可级联，刷新资源可选 serverless / 计算组 / 本地；不做查询改写 |
| ClickHouse | 增量 MV 本质是插入触发器：对新插入的数据块执行查询，结果写入目标表，再在合并中归并；Projection 由优化器按 I/O 代价自动选用 |
| Snowflake | Dynamic Tables（含 refresh mode、target lag 等概念） |

- **建议借鉴**：Doris 改写 + Dynamic Table 增量刷新
- **取舍理由**：建议：查询改写仍以 Doris 的 SPJG 能力清单为功能规格；刷新侧改用 Hologres / Snowflake 的 Dynamic Table 模型（声明 freshness / target lag，系统选择增量或全量刷新，中间状态落状态表），比定时 INSERT OVERWRITE 更省资源；ClickHouse 式插入触发 MV 作为“单表实时聚合”的轻量形态，可与 Aggregate 模型共用合并逻辑。
- **Rust 方案**：改写规则挂在自研 Cascades 优化器；增量刷新依赖第 5 节的 Snapshot 差异（两个快照之间新增 / 删除的数据文件，即 Segment）作为变更源，类似 Hologres 的 `stream` 文件级变更读取。
- **相关 crate**：自研
- **来源**：
  - https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/functions-and-demands/
  - https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/
  - https://help.aliyun.com/zh/hologres/user-guide/real-time-materialized-view
  - https://help.aliyun.com/zh/hologres/user-guide/introduction-to-dynamic-table
  - https://help.aliyun.com/zh/hologres/user-guide/create-dynamic-table
  - https://clickhouse.com/docs/materialized-view/incremental-materialized-view
  - https://docs.snowflake.com/en/user-guide/dynamic-tables-about

### 10. 数据湖与外部 Catalog

| 系统 | 做法 |
| --- | --- |
| Doris | 三级 Connector 框架；Hive、Iceberg、Hudi、Paimon、JDBC；支持回写；Arrow Flight SQL |
| StarRocks | Hive、Iceberg、Hudi、Delta、JDBC、ES、Paimon、Unified Catalog |
| Hologres | External Database 对接 MaxCompute 与 DLF；Paimon（DLF REST）；Iceberg 自 V4.2.10 起只读；可直接读 OSS 上 CSV/ORC/Parquet/Hudi/Delta 并回写 OSS |
| ClickHouse | 集成 Iceberg、Delta、Hudi、S3、Kafka |
| Databend | 存储实现含 iceberg、paimon、parquet、orc；依赖自维护的 iceberg-rust 分支及 Glue/HMS/REST/S3 Tables catalog |
| DuckDB | Parquet、JSON、HTTP(S)/S3 等通过扩展实现 |
| Snowflake | 支持 Apache Iceberg 表 |

- **建议借鉴**：融合
- **取舍理由**：建议：Catalog 抽象沿用 Doris 三级 Connector + StarRocks Unified Catalog。Databend 已在生产中使用 iceberg-rust（含多种 catalog），说明这条 Rust 路线可行，但它依赖自维护分支，提示上游功能可能不够，需要预留打补丁的成本。
- **Rust 方案**：iceberg-rust、paimon-rust、hudi-rs、delta-rs + parquet，文件访问走存储 trait（阶段 0 为 object_store；opendal 为后续可选后端）。Iceberg 只读不进入阶段 0，作为可选项推迟（对齐 MVP 里程碑 M9）：`iceberg` 0.11.0 将 arrow/parquet 钉在 `^58.4`，与 DataFusion 55.2 的 arrow `^59.2` 冲突，且 MSRV 为 1.95。不直接依赖 Databend 自维护的 iceberg-rust 分支（决策 4）。
- **相关 crate**：iceberg-rust、paimon-rust、hudi-rs、delta-rs、object_store
- **来源**：
  - https://doris.apache.org/docs/lakehouse/lakehouse-overview
  - https://docs.starrocks.io/docs/data_source/catalog/catalog_overview/
  - https://help.aliyun.com/zh/hologres/developer-reference/create-external-database
  - https://help.aliyun.com/zh/hologres/user-guide/access-iceberg-data-based-on-dlf-rest-catalog
  - https://raw.githubusercontent.com/databendlabs/databend/main/Cargo.toml
  - https://duckdb.org/why_duckdb

### 11. 存算分离

| 系统 | 做法 |
| --- | --- |
| Doris | 3.0 起：元数据层（MetaService + FoundationDB）、计算组、共享存储 |
| StarRocks | 3.0 起：CN 无状态，秒级增删、无需重平衡，文件格式与存算一体一致，无外部依赖 |
| Hologres | 存储在盘古，计算节点故障时 Shard 可在任意节点重新加载（相当于清空缓存）；WAL 回放重建 MemTable |
| ClickHouse | SharedMergeTree（Cloud）：数据在 S3/GCS 等共享存储，元数据在 Keeper 而非各服务器；异步无主复制，副本间不通信，单表可数百副本，无需分片即可扩展 |
| Databend | 运行在 S3 上的“统一架构”；Fuse 不可变文件 + 快照；meta 服务独立 |
| Snowflake | 存储与计算是两个松耦合、可独立扩展的服务；表文件不可变（S3 不能追加），采用 PAX 列式布局，文件头记录各列偏移以便按范围读取；临时数据和大结果也写 S3；元数据在事务型 KV |

- **建议借鉴**：Snowflake + Databend（上一版为 StarRocks 为主）
- **取舍理由**：建议：存储接口从第一天按对象存储语义设计：不可变文件、整文件写、按范围读、所有可变状态放元数据服务。这是 Snowflake 论文、Databend 和 ClickHouse SharedMergeTree 三者共同的结论。元数据仍由自带的 openraft 服务管理（保留 StarRocks 的零外部依赖）；本地盘只是一种存储后端。
- **Rust 方案**：阶段 0 的存储访问库用 object_store 0.13.x（DataFusion 55.2 的 Parquet 读取所用），本地与对象存储走同一存储 trait。opendal 留作后续可选后端，放在该 trait 之后；当前 OpenDAL 桥接要求 object_store 0.14，与 0.13.x 不相容。元数据快照（Snapshot → Manifest → 数据文件）提交走 openraft 事务。**阶段 1 起多节点必须配置对象存储**，计算节点无持久数据，不做数据多副本。
- **相关 crate**：object_store（阶段 0）、opendal（后续）、openraft
- **来源**：
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf
  - https://clickhouse.com/docs/cloud/reference/shared-merge-tree
  - https://docs.databend.com/guides/how-databend-works/how-databend-fuse-engine-works.md
  - https://docs.starrocks.io/docs/introduction/Architecture/
  - https://doris.apache.org/docs/dev/features-architecture/system-architecture/
  - https://developer.aliyun.com/article/784506

### 12. 缓存

| 系统 | 做法 |
| --- | --- |
| Doris | File Cache：多队列 LRU、1 MB 切片、预热、Peer Cache Read |
| StarRocks | Data Cache = Page Cache（内存）+ Block Cache（磁盘）；跨节点缓存共享；Query Cache |
| Hologres | 分层缓存：本地 SSD 盘缓存、内存块缓存（行列物理隔离）、点查行缓存；Cache 组件主要为结果缓存 |
| Databend | 查询结果缓存：元数据在 meta，数据在对象存储，默认 TTL 300 秒 |
| Snowflake | 每个 worker 本地盘缓存文件头与所需列，LRU；优化器用文件名一致性哈希把文件分配给节点，节点变化时惰性迁移；扫描端 file stealing 应对慢节点 |

- **建议借鉴**：融合
- **取舍理由**：建议：结构用 StarRocks 的内存页缓存 + 磁盘块缓存；分配用 Snowflake 的一致性哈希（同一文件总落在同一节点，扩缩容时不预热、惰性替换）+ file stealing；淘汰策略吸收 Doris 多队列；加 Hologres 的行缓存（随阶段 1 行存引擎交付的 serving 缓存，不把阶段 3 通用块缓存整体提前）和 Databend 的结果缓存。
- **Rust 方案**：Block Cache 用 foyer（混合内存 / 磁盘）；一致性哈希分配在调度器里做；结果缓存按 Databend 的方式存对象存储。
- **相关 crate**：foyer
- **来源**：
  - https://docs.starrocks.io/docs/data_source/data_cache/
  - https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/
  - https://www.vldb.org/pvldb/vol13/p3272-jiang.pdf
  - https://www.databend.com/blog/category-engineering/cache
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf

### 13. 高可用与副本

| 系统 | 做法 |
| --- | --- |
| Doris / StarRocks | FE 多数派 + Observer 扩读；数据多副本多数派写 |
| Hologres | Holo Master 恢复组件、K8s 重启故障 Worker；V1.1 起 Table Group 级 `replica_count`：内存级副本，不额外占存储，Leader 写、Follower 读（延迟 10–20ms），反亲和部署 |
| ClickHouse | ReplicatedMergeTree：多主，经 Keeper 协调操作日志；SharedMergeTree 下副本互不通信 |
| Snowflake | S3 跨可用区；元数据存储跨可用区复制；云服务无状态 + 负载均衡；worker 故障时查询透明重试；备用节点池；在线升级时新旧版本并行 |

- **建议借鉴**：融合
- **取舍理由**：建议：元数据走 openraft 多数派（Learner 对应 Observer）；**阶段 1 即走共享数据路线**，数据可靠性交给对象存储，不做数据多副本；读扩展用 Hologres 式内存副本（不复制数据，只多加载一份）；执行层学 Snowflake 的“失败即整查询重试”，避免复杂的中间状态恢复。
- **Rust 方案**：openraft；计算节点无状态 + 查询级重试；副本加载复用缓存层。
- **相关 crate**：openraft
- **来源**：
  - https://docs.starrocks.io/docs/introduction/Architecture/
  - https://help.aliyun.com/zh/hologres/user-guide/shard-level-replication-for-high-throughout
  - https://help.aliyun.com/zh/hologres/product-overview/architecture
  - https://clickhouse.com/docs/academic_overview
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf

### 14. 协议兼容（MySQL / PostgreSQL）

| 系统 | 做法 |
| --- | --- |
| Doris / StarRocks | MySQL 协议；Doris 另有 Arrow Flight SQL |
| Hologres | 兼容 PostgreSQL 11（协议与语法），PQE 承接 PG 扩展 |
| ClickHouse | 原生协议、MySQL 协议、PostgreSQL 协议、HTTP 同时提供 |
| Databend | 服务端含 mysql、http、flight、flight_sql；MySQL 用 opensrv-mysql |
| DuckDB | 进程内调用，SQL 方言接近 PostgreSQL（文档有 PostgreSQL Compatibility 章节） |
| Snowflake | 自有驱动：JDBC、ODBC、Python（PEP-249）、Web UI |

| 选项 | 优点 | 代价 |
| --- | --- | --- |
| A. 只做 MySQL | Doris/StarRocks 用户零成本迁移；opensrv-mysql 已被 Databend 生产使用 | 放弃 PG 生态（PostGIS 等扩展、PG 驱动、部分 BI 工具的 PG 连接器） |
| B. 只做 PostgreSQL | 语义更规范；Hologres、DuckDB 方言接近；pgwire crate 可用 | 与 Doris/StarRocks 的迁移路线背离 |
| C. 先 MySQL，后加 PostgreSQL | 兼顾迁移与生态；ClickHouse 证明多协议可行 | 两套兼容面，测试与函数语义成本翻倍 |

- **建议借鉴**：先 MySQL，后加 PostgreSQL（Wei 已于 2026-11-13 决定，即选项 C）
- **取舍理由**：协议层从第一天做成可插拔（协议 → 统一会话 / 计划接口），阶段 0 只实现 MySQL；PostgreSQL 放到阶段 3 前后。Arrow Flight SQL 在阶段 4 交付，不与阶段 0 的 MySQL 同时提供。
- **Rust 方案**：MySQL 用 opensrv-mysql；PostgreSQL 用 pgwire；阶段 4 的 Flight SQL 用 arrow-flight；sqlparser-rs 切换 `MySqlDialect` / `PostgreSqlDialect`。
- **相关 crate**：opensrv-mysql、pgwire、arrow-flight
- **来源**：
  - https://doris.apache.org/docs/gettingStarted/what-is-apache-doris
  - https://help.aliyun.com/zh/hologres/product-overview/architecture
  - https://clickhouse.com/docs/academic_overview
  - https://github.com/databendlabs/opensrv
  - https://github.com/sunng87/pgwire
  - https://duckdb.org/docs/2.0/internals/overview
  - https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf

### 15. 资源隔离与计算组

| 系统 | 做法 |
| --- | --- |
| Doris | Workload Group（进程内 CPU/内存/IO 限制）；强隔离靠计算组 |
| StarRocks | Resource Group：CPU 权重、独占核、内存池、大查询限制、Classifier |
| Hologres | V2.0 起计算组：共享数据与元数据，独立扩缩，一个 endpoint 由网关路由；V4.0 起写写分离（任意计算组可批量导入）；`hg_create_warehouse` 等函数；计算组实例不支持资源组；HOS Scheduling Group 做进程内公平调度 |
| Snowflake | 每个查询只跑在一个虚拟仓库，worker 不跨仓库共享，强隔离；多集群仓库：最大化模式或自动扩缩模式，排队时自动启动集群、负载下降时关闭 |
| Databend | Databend Cloud 计算集群按负载动态增减节点 |

- **建议借鉴**：StarRocks + Snowflake + Hologres
- **取舍理由**：建议：隔离分**三层**。进程内公平调度用 **Scheduling Group（调度组，阶段 1）**；进程内配额用 **Resource Group（资源组，阶段 3）**，吸收 StarRocks Resource Group（独占核 + 加权，不依赖 CGroup）以及 Doris 的 IO 限速与排队；进程间用 **Compute Group（计算组，阶段 3）**，即共享数据的多计算组，并加自动扩缩。存算分离是计算组的前提。
- **Rust 方案**：调度组按 share / vruntime 选任务；资源组为独占组配备绑核线程池；计算组 = 元数据中的一组无状态计算节点 + 网关路由。
- **相关 crate**：自研
- **来源**：
  - https://docs.starrocks.io/docs/administration/management/resource_management/resource_group/
  - https://doris.apache.org/docs/admin-manual/workload-management/workload-group
  - https://help.aliyun.com/zh/hologres/user-guide/architecture-of-virtual-warehouses
  - https://help.aliyun.com/zh/hologres/user-guide/manage-virtual-warehouses
  - https://docs.snowflake.com/en/user-guide/warehouses-multicluster
  - https://docs.databend.com/guides/cloud/overview/architecture

## 分阶段路线图

> 建议，阶段划分和顺序可随团队规模调整。加粗处为相对两方版本的变化。

1. **阶段 0：单机 MVP**：协议层可插拔，先实现 MySQL（opensrv-mysql；决策 1，2026-11-13）；sqlparser-rs + DataFusion 规划与执行；**存储接口按对象存储语义设计**（决策 3），访问库用 **object_store 0.13.x**（DataFusion 55.2 的 Parquet 读取所用；当前 OpenDAL 桥接要求 object_store 0.14，不相容，opendal 留到之后并放在存储 trait 后面）；Parquet **Segment** + Snapshot → Manifest；INSERT、HTTP Stream Load（axum）、**`FILES()` 表函数（MVP 只读本地文件；读 S3 在阶段 1）**。HSAP 接口与主键元数据在本阶段定死并可测试（`point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 升为正式接口，catalog 持久化 PRIMARY KEY 等属性；对未实现的 PK 表写入明确报错），**不交付生产行存引擎**。目标：单机跑通 TPC-H、SSB 与 ClickBench。这三套查询文本不入库，基准在运行时获取；自写的 TPC-H/SSB 建表语句与 SSB 转换脚本可以入库。Arrow Flight SQL 不在本阶段。
2. **阶段 1：分布式 MPP（共享数据 / 存算分离）**：**多节点部署必须配置对象存储**（本地盘只用于单机）。节点角色为**元数据节点**（openraft 元数据服务，**参考 databend-meta，不直接依赖**；元数据可多副本）和**计算节点**（尽量无状态的执行与缓存）。数据按 **bucket**（分桶）分布，数据可靠性交给对象存储，**不做数据多副本**。Arrow Flight 跨节点 Exchange；**自研 Processor 图调度器（Databend 式 Sync/Async 分离 + Doris 时间片 + Hologres 调度组）**；Aggregate 模型；**服务端攒批写入**；`FILES()` 读 S3；Stream Load 两阶段提交；**Routine Load**；**HSAP v1 必达**（`ferrolap-storage-row`：主键表、主键索引、行存点查同一阶段；PointLookup 计划算子；行存 serving 缓存；事实来源仍是对象存储 + 快照，共用 Committer + TxnManager）。**按 PK 的 UPSERT / DELETE 同时必达**（行存墓碑或同一 Snapshot 内最新一行，不复用列存 DelVector）；`UNIQUE KEY` 映射到同一套主键实现。
3. **阶段 2：实时更新与自研存储**：Segment v1（**granule 稀疏主键索引**、ZoneMap、Bloom，**tantivy 倒排**）；**列存删除向量（DelVector，roaring 0.12.x）**；**HSAP v2 必达**（显式 `orientation = hybrid`：同一 Snapshot 下，行存服务点查、列存服务分析）；自研 Cascades 切默认 + **DPhyp**、ANALYZE；**`COPY INTO` / Stage**；**多表原子导入（可选）**。
4. **阶段 3：弹性与隔离**（不是「引入存算分离」——存算分离在阶段 1 已经成立：多节点必须配对象存储、计算节点无状态、可多计算节点）：本阶段只补齐 **一致性哈希文件分配 + file stealing**、foyer 通用块缓存、**结果缓存**、资源组（Resource Group）、**共享数据的多计算组 + 自动扩缩**、**PostgreSQL 协议（pgwire）**。这些弹性能力不前移到阶段 1。opendal 在存储 trait 之后作为可选后端，需先与 object_store 版本对齐。HSAP 行存已在阶段 1 / 2 正式交付，本阶段不再作为可选项挂靠。
5. **阶段 4：物化视图与湖仓增强**：SPJG 透明改写；**Dynamic Table 式增量刷新（freshness、状态表、级联）**；Paimon/Hudi/Delta 与 Unified Catalog；Iceberg 回写；**Arrow Flight SQL（本阶段交付，不与阶段 0 同时提供）**；**Time Travel / Clone**；HBO；**沙箱 UDF（参考 arrow-udf-runtime）**。
6. **可选 / 推迟（对齐单机 MVP 里程碑 M9）**：Iceberg 只读。`iceberg` 0.11.0 将 arrow/parquet 钉在 `^58.4`，与 DataFusion 55.2 的 arrow `^59.2` 冲突，且 MSRV 为 1.95。依赖对齐之前不进入阶段 0；不直接依赖 Databend 自维护的 iceberg-rust 分支。

## 关键风险

1. **优化器难度**：StarRocks、Doris、Snowflake 都花多年打磨 Cascades。建议先用 DataFusion 规则优化器顶上，尽早建立 TPC-H / TPC-DS 回归基线。
2. **对 DataFusion 的耦合**：其 API 演进带来升级成本。建议在 Ferrolap 自己的逻辑计划和物理算子接口后封装一层；阶段 1 换成自研调度器时这层尤为关键。
3. **协议选择**：已决定先 MySQL、后加 PostgreSQL，协议层可插拔（Wei，2026-11-13）。后加 PostgreSQL 时仍有两套函数语义、类型映射和测试矩阵的成本，需要单独的兼容清单。
4. **兼容面巨大**：建议明确“首批兼容的函数与语法清单”。
5. **主键索引内存**：按 StarRocks 公式，12 字节主键、1000 万行、3 副本约 945 MB（`(12 + 9) x 10,000,000 x 3 x 1.5 = 945 (MB)`）。Ferrolap 阶段 1 起不做数据多副本，内存估算不再乘副本系数。主键索引随 HSAP v1 在阶段 1 与主键表、行存点查一起交付；计算节点上主要是 serving 缓存，持久化仍在对象存储。
6. **存储格式与元数据增长（扩展）**：Segment 格式一旦发布要长期兼容；Fuse / Snowflake 式快照会持续累积旧文件（Snowflake 论文中保留期最长 90 天），必须设计快照过期与垃圾回收。
7. **HSAP 范围与分析性能**：Hologres 的行存、行列混存、点查服务、Binlog 是一整套能力，Hologres 论文自己的单机 TPC-H 也落后于 Vectorwise（84 秒 vs 27 秒）。已决定（决策 2）：HSAP 改为正式交付，但不把生产行存推进阶段 0，以免拖慢对象存储 + 列存 MVP。阶段 1 交付点查、主键表以及按 PK 的 UPSERT / DELETE，阶段 2 再做行列混存；Binlog 等增强不挡 v1 / v2。分析查询仍走列存路径，点查不得把分析扫描拖成全表 filter。
8. **tokio 与 CPU 密集计算（扩展）**：DataFusion 在 tokio 上跑 CPU 任务、靠协作式让出；Databend 把同步与异步任务分开；Doris 用时间片。Ferrolap 自研调度器需要明确的让出与公平策略，否则大查询会饿死点查和 IO。
9. **闭源系统事实无法核实（新增）**：Hologres 与 Snowflake 只能依据文档和论文；Snowflake 论文是 2016 年的，部分细节可能已变化；Hologres 优化器框架未公开。
10. **许可证（扩展）**：Doris、StarRocks、ClickHouse、DataFusion、databend-meta 为 Apache-2.0；DuckDB 为 MIT；opendal 自 2024-01 起为 ASF 顶级项目。Databend 主体 Apache-2.0，但少量企业特性为 Elastic 2.0，不能复制其 `ee` 目录代码；移植任何代码需保留 NOTICE 与版权声明。

## 其他参考

| 系统 | 要点 | 对 Ferrolap 的意义 |
| --- | --- | --- |
| SelectDB | Apache Doris 的商业化公司（官网自述），产品主打实时分析与湖仓分析 | 可视为 Doris 商业版的演进方向参考，技术细节以 Doris 文档为准 |
| ByConity | 火山引擎基于 ClickHouse 21.8 开发的云原生数仓；存算分离，计算组（Virtual Warehouse）做租户隔离，元数据存 FoundationDB 并在 Catalog API 上实现 ACID；仓库说明已停止积极维护开源项目 | 证明“ClickHouse 引擎 + Snowflake 式架构”可行，但依赖 FoundationDB 且已停更，只作设计参考 |
| Apache Pinot | 面向用户侧的实时分析数据库（Apache-2.0，Java，6,175 stars（2026-11））；四类节点 Controller、Broker、Server、Minion，集群管理依赖 Apache Helix 与 ZooKeeper | 高并发低延迟点查 / 实时摄入场景的参考；外部依赖较多，不符合零依赖目标 |

## 待确认事项

| 事项 | 现状 | 下一步 |
| --- | --- | --- |
| Kafka 客户端选型（Routine Load） | 已选 `rdkafka` 0.39.0（MIT），放在 `ferrolap-load` 的可选 feature `kafka` 后；Routine Load 阶段 1 落地，阶段 0 预留规则与接口 | 启用 SASL/SSL 等 feature 前按许可证清单复核系统库 |
| DelVector 位图库 | 已决定用 roaring 0.12.x（2026-11-13）。Databend 当前是 roaring ^0.10 | 已关闭 |
| Doris 仓库许可证 | 已确认 Apache-2.0 | 已关闭 |
| databend-meta 许可证 | 已确认 Apache-2.0。仍只作参考，不直接依赖（决策 4） | 已关闭 |
| Hologres 优化器框架 | 文档只说明基于统计的 CBO，未说明是否 Cascades | 继续查官方技术文章或论文 |
| OpenDAL 项目归属 | ASF 顶级项目，2024-01 起；起源于 Databend。不计入 Databend 组件，可以依赖 | 已关闭 |
| Snowflake 当前实现细节 | 主要依据 2016 年论文和现行文档 | 如需细节，补读后续论文 |
| DuckDB morsel 并行实现细节 | 官方文档只写 push-based 向量化；morsel 细节来自第三方源码解读 | 阅读 DuckDB 源码 `src/parallel/` 核实 |

## 参考来源

### Apache Doris

- [Introduction to Apache Doris](https://doris.apache.org/docs/gettingStarted/what-is-apache-doris)
- [Doris 查询优化器（Nereids）](https://doris.apache.org/docs/dev/query-acceleration/optimization-technology-principle/query-optimizer/)
- [Doris Pipeline 执行引擎](https://doris.apache.org/docs/4.x/key-features/pipeline-execution-engine/)
- [Doris Unique Key 表（MOW/MOR）](https://doris.apache.org/docs/table-design/data-model/unique)
- [Doris 导入总览](https://doris.apache.org/docs/data-operate/import/load-manual)
- [Doris 异步物化视图](https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/overview/)
- [Doris 异步物化视图：透明改写能力](https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/functions-and-demands/)
- [Doris 湖仓一体概述](https://doris.apache.org/docs/lakehouse/lakehouse-overview)
- [Doris File Cache](https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/)
- [Doris Peer Cache Read](https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/file-cache-peer-read/)
- [Doris Workload Group](https://doris.apache.org/docs/admin-manual/workload-management/workload-group)
- [Doris 系统架构（MetaService）](https://doris.apache.org/docs/dev/features-architecture/system-architecture/)

### StarRocks

- [StarRocks Architecture](https://docs.starrocks.io/docs/introduction/Architecture/)
- [StarRocks Features](https://docs.starrocks.io/docs/introduction/Features/)
- [StarRocks Primary Key table](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/)
- [StarRocks 表类型](https://docs.starrocks.io/docs/table_design/table_types/)
- [StarRocks 索引](https://docs.starrocks.io/docs/table_design/indexes/)
- [StarRocks Loading options](https://docs.starrocks.io/docs/loading/loading_introduction/)
- [StarRocks 异步物化视图](https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/)
- [StarRocks Catalog](https://docs.starrocks.io/docs/data_source/catalog/catalog_overview/)
- [StarRocks Data Cache](https://docs.starrocks.io/docs/data_source/data_cache/)
- [StarRocks Resource group](https://docs.starrocks.io/docs/administration/management/resource_management/resource_group/)
- [StarRocks 文法目录](https://github.com/StarRocks/starrocks/tree/main/fe/fe-grammar)
- [StarRocks pipeline_driver_executor.cpp](https://github.com/StarRocks/starrocks/blob/main/be/src/exec/pipeline/pipeline_driver_executor.cpp)

### Hologres

- [Hologres 产品架构](https://help.aliyun.com/zh/hologres/product-overview/architecture)
- [Hologres 执行引擎 QE](https://help.aliyun.com/zh/hologres/product-overview/qe)
- [Alibaba Hologres: A Cloud-Native Service for Hybrid Serving/Analytical Processing（VLDB 2020）](https://www.vldb.org/pvldb/vol13/p3272-jiang.pdf)
- [表存储格式：列存、行存、行列共存](https://help.aliyun.com/zh/hologres/user-guide/storage-models-of-tables)
- [CREATE TABLE（表属性）](https://help.aliyun.com/zh/hologres/developer-reference/create-tables)
- [INSERT（写入流程）](https://help.aliyun.com/zh/hologres/developer-reference/insert)
- [Table Group 与 Shard 基本概念](https://help.aliyun.com/zh/hologres/user-guide/basic-concepts)
- [INSERT ON CONFLICT](https://help.aliyun.com/zh/hologres/developer-reference/insert-on-conflict)
- [写入与更新性能调优](https://help.aliyun.com/zh/hologres/user-guide/optimize-data-write-or-update-performance)
- [Holo Client](https://help.aliyun.com/zh/hologres/user-guide/read-and-write-data-over-holo-client)
- [订阅 Hologres Binlog](https://help.aliyun.com/zh/hologres/user-guide/subscribe-to-hologres-binary-logs)
- [计算组架构](https://help.aliyun.com/zh/hologres/user-guide/architecture-of-virtual-warehouses)
- [管理计算组](https://help.aliyun.com/zh/hologres/user-guide/manage-virtual-warehouses)
- [计算组入门](https://help.aliyun.com/zh/hologres/user-guide/getting-started-with-virtual-warehouses)
- [实例类型](https://help.aliyun.com/zh/hologres/product-overview/product-type)
- [Shard 多副本](https://help.aliyun.com/zh/hologres/user-guide/shard-level-replication-for-high-throughout)
- [实时物化视图](https://help.aliyun.com/zh/hologres/user-guide/real-time-materialized-view)
- [Dynamic Table 简介](https://help.aliyun.com/zh/hologres/user-guide/introduction-to-dynamic-table)
- [创建 Dynamic Table](https://help.aliyun.com/zh/hologres/user-guide/create-dynamic-table)
- [增量 Dynamic Table 最佳实践](https://help.aliyun.com/zh/hologres/user-guide/best-practice-incremental-dynamic-table)
- [External Database](https://help.aliyun.com/zh/hologres/developer-reference/create-external-database)
- [基于 DLF REST Catalog 访问 Iceberg](https://help.aliyun.com/zh/hologres/user-guide/access-iceberg-data-based-on-dlf-rest-catalog)
- [基于 DLF 2.0 访问 Paimon Catalog](https://www.alibabacloud.com/help/zh/hologres/user-guide/access-paimon-catalog-based-on-dlf-2-0)
- [外部库加速查询 MaxCompute](https://help.aliyun.com/zh/hologres/user-guide/accelerate-queries-on-maxcompute-data-by-using-external-databases)
- [ANALYZE 与 AutoAnalyze](https://help.aliyun.com/zh/hologres/developer-reference/analyze-and-auto-analyze)
- [Hologres 执行引擎技术文章](https://developer.aliyun.com/article/784506)

### ClickHouse

- [ClickHouse 学术概览（VLDB 2024 论文网页版）](https://clickhouse.com/docs/academic_overview)
- [SharedMergeTree](https://clickhouse.com/docs/cloud/reference/shared-merge-tree)
- [增量物化视图](https://clickhouse.com/docs/materialized-view/incremental-materialized-view)
- [ClickHouse/ClickHouse 源码](https://github.com/ClickHouse/ClickHouse)

### Databend

- [databendlabs/databend 源码](https://github.com/databendlabs/databend)
- [Databend 根 Cargo.toml](https://raw.githubusercontent.com/databendlabs/databend/main/Cargo.toml)
- [databendlabs/databend-meta](https://github.com/databendlabs/databend-meta)
- [Fuse Engine 工作原理](https://docs.databend.com/guides/how-databend-works/how-databend-fuse-engine-works.md)
- [Fuse Engine 表](https://docs.databend.com/sql/sql-reference/table-engines/fuse)
- [Databend 优化器工作原理](https://docs.databend.com/guides/how-databend-works/how-databend-optimizer-works.md)
- [Databend Cloud 架构](https://docs.databend.com/guides/cloud/overview/architecture)
- [Databend 源码阅读：pipeline 的执行](https://databend-internals.psiace.me/docs/source-reading/pipeline-execution/)
- [查询结果缓存的设计与实现](https://www.databend.com/blog/category-engineering/cache)

### DuckDB

- [DuckDB 内部概览](https://duckdb.org/docs/2.0/internals/overview)
- [DuckDB 存储](https://duckdb.org/docs/2.0/internals/storage)
- [Why DuckDB](https://duckdb.org/why_duckdb)
- [Analytics-Optimized Concurrent Transactions](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)
- [Morsel-Driven Execution Framework in DuckDB（第三方解读）](https://blog.qsliu.dev/post/duckdb-morsel-driven/)
- [duckdb/duckdb 源码](https://github.com/duckdb/duckdb)

### Apache DataFusion

- [DataFusion 简介](https://datafusion.apache.org/user-guide/introduction.html)
- [datafusion crate 文档（架构、流式执行、线程调度）](https://docs.rs/datafusion/latest/datafusion/)
- [DataFusion 查询优化器文档](https://github.com/apache/datafusion/blob/main/docs/source/library-user-guide/query-optimizer.md)
- [apache/datafusion](https://github.com/apache/datafusion)

### Snowflake

- [Snowflake 关键概念与架构](https://docs.snowflake.com/en/user-guide/intro-key-concepts)
- [Micro-partitions 与数据聚簇](https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions)
- [多集群仓库](https://docs.snowflake.com/en/user-guide/warehouses-multicluster)
- [Dynamic Tables](https://docs.snowflake.com/en/user-guide/dynamic-tables-about)
- [The Snowflake Elastic Data Warehouse（SIGMOD 2016）](https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf)

### 其他参考

- [SelectDB 官网](https://www.selectdb.com/)
- [ByConity 源码](https://github.com/byconity/byconity)
- [ByConity 技术架构](https://byconity.github.io/docs/introduction/main-principle-concepts)
- [Apache Pinot 官网](https://pinot.apache.org/)
- [Apache Pinot 架构](https://docs.pinot.apache.org/basics/concepts/architecture)
- [apache/pinot 源码](https://github.com/apache/pinot)

### Rust 生态

- [apache/arrow-rs](https://github.com/apache/arrow-rs)
- [datafusion-sqlparser-rs](https://github.com/apache/datafusion-sqlparser-rs)
- [openraft](https://github.com/databendlabs/openraft)
- [Apache OpenDAL](https://github.com/apache/opendal)
- [opensrv](https://github.com/databendlabs/opensrv)
- [pgwire](https://github.com/sunng87/pgwire)
- [iceberg-rust](https://github.com/apache/iceberg-rust)
- [paimon-rust](https://github.com/apache/paimon-rust)
- [hudi-rs](https://github.com/apache/hudi-rs)
- [delta-rs](https://github.com/delta-io/delta-rs)
- [foyer](https://github.com/foyer-rs/foyer)
- [tokio](https://github.com/tokio-rs/tokio)
