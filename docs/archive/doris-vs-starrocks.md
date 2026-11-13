# Ferrolap 架构选型：Doris vs StarRocks 逐模块对比

> **本文已被 [olap-architecture-comparison.md](../architecture/olap-architecture-comparison.md) 取代，仅作历史保留。**

> **文档性质**：本文是 Ferrolap 项目的架构选型建议文档（recommendation doc），供团队讨论参考，不是最终决定。
> **许可证**：Apache-2.0
> **整理日期**：2026-11-13
>
> 按“谁的设计更好用谁”的原则，本文逐个模块对比 Apache Doris 与 StarRocks，给出 Ferrolap 的采纳建议、Rust 实现路线、分阶段路线图和主要风险。标“建议”的内容是判断，其余事实均来自文末列出的官方文档与源码。

## 目录

- [结论速览](#结论速览)
- [两个项目的代码规模](#两个项目的代码规模)
- [逐模块对比](#逐模块对比)
  1. [整体架构（FE/BE、元数据、语言）](#1-整体架构febe元数据语言)
  2. [SQL 解析与语义分析](#2-sql-解析与语义分析)
  3. [查询优化器](#3-查询优化器)
  4. [执行引擎（Pipeline、向量化、SIMD）](#4-执行引擎pipeline向量化simd)
  5. [存储格式（Segment/Tablet、编码、索引）](#5-存储格式segmenttablet编码索引)
  6. [数据模型](#6-数据模型)
  7. [数据导入](#7-数据导入)
  8. [实时更新](#8-实时更新)
  9. [物化视图](#9-物化视图)
  10. [数据湖与外部 Catalog](#10-数据湖与外部-catalog)
  11. [存算分离（Shared-data）](#11-存算分离shared-data)
  12. [缓存](#12-缓存)
  13. [高可用与副本](#13-高可用与副本)
  14. [MySQL 协议兼容](#14-mysql-协议兼容)
  15. [资源隔离（Workload Group / Resource Group）](#15-资源隔离workload-group--resource-group)
- [分阶段路线图](#分阶段路线图)
- [关键风险](#关键风险)
- [待确认事项](#待确认事项)
- [参考来源](#参考来源)

## 结论速览

| 模块 | 建议借鉴 | Rust 起步 |
| --- | --- | --- |
| 整体架构（FE/BE、元数据、语言） | StarRocks 为主 | openraft、tokio、arrow-rs |
| SQL 解析与语义分析 | 融合 | datafusion-sqlparser-rs |
| 查询优化器 | StarRocks 为主 | datafusion（optimizer 模块） |
| 执行引擎（Pipeline、向量化、SIMD） | Doris 为主 | arrow-rs、datafusion、tokio |
| 存储格式（Segment/Tablet、编码、索引） | StarRocks 为主 | arrow-rs（含 parquet） |
| 数据模型 | StarRocks 为主 | 自研 |
| 数据导入 | 融合 | arrow-rs、opendal、tokio |
| 实时更新 | StarRocks 为主 | 自研（位图库待选型） |
| 物化视图 | Doris 为主 | 自研 |
| 数据湖与外部 Catalog | 融合 | iceberg-rust、paimon-rust、hudi-rs、delta-rs、opendal |
| 存算分离（Shared-data） | StarRocks 为主 | opendal、openraft |
| 缓存 | 融合 | foyer |
| 高可用与副本 | 融合 | openraft |
| MySQL 协议兼容 | 融合 | opensrv、arrow-rs（arrow-flight） |
| 资源隔离（Workload Group / Resource Group） | StarRocks 为主 | 自研 |

统计：StarRocks 为主 7 个，Doris 为主 2 个，融合 6 个，共 15 个模块。

> **建议**：存储、实时更新、优化器骨架、存算分离和资源隔离以 StarRocks 为主；执行调度和物化视图改写以 Doris 为主；其余模块两家思路接近，取长补短。MVP 阶段尽量复用 DataFusion、arrow-rs、sqlparser-rs、opendal，把自研精力留给存储引擎和分布式层。

## 两个项目的代码规模

GitHub 语言统计，单位 MB（源码字节数），2026-11-13 读取：

| 语言 | Apache Doris | StarRocks |
| --- | ---: | ---: |
| Java（FE） | 84.4 | 84.5 |
| C++（BE） | 76.5 | 62.6 |

两者都是 Java FE + C++ BE 的双语言结构，各自超过 140 MB 源码；GitHub star 数分别为 16,214 和 12,253。Ferrolap 统一为 Rust，可以去掉 Java/C++ 之间的 Thrift 边界，但要重写的量级不小，这也是下文强调复用现有 crate 的原因。

## 逐模块对比

每个模块列出两边的现状（事实）、Ferrolap 的取舍（建议）和 Rust 实现思路。

### 1. 整体架构（FE/BE、元数据、语言）

- **Apache Doris**：只有 FE 和 BE 两类进程。FE 负责请求处理、解析规划、元数据和节点管理，分 Master / Follower / Observer，元数据通过 BDB JE 同步；BE 负责存储和执行。仓库代码以 Java（FE）和 C++（BE）为主。3.0 起可选存算分离。
- **StarRocks**：同样只有 FE 和后端两类：存算一体用 BE，存算分离用 CN（无状态计算节点）。FE 用 BDB JE 保存全量元数据副本，Leader 故障时 Follower 基于 Raft 协议选主；官方强调不依赖任何外部组件。仓库同样是 Java + C++。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：沿用两者共同的“FE + BE/CN”两层角色，并采用 StarRocks 的“一套数据格式、两种部署（本地 BE / 无状态 CN）且零外部依赖”的思路。Ferrolap 全部用 Rust，可把 FE 与 BE 做成同一个二进制、按配置切换角色，降低部署复杂度。
- **Rust 方案**：元数据层用 openraft 替代 BDB JE（Raft 日志 + 本地 KV 快照）；节点间 RPC 与数据交换基于 tokio 异步运行时，数据面用 Arrow 格式传输。
- **相关 crate**：openraft、tokio、arrow-rs
- **来源**：
  - https://doris.apache.org/docs/gettingStarted/what-is-apache-doris
  - https://docs.starrocks.io/docs/introduction/Architecture/

### 2. SQL 解析与语义分析

- **Apache Doris**：Nereids 用 ANTLR 文法，文法文件位于 `fe/fe-sql-parser/src/main/antlr4/org/apache/doris/nereids/DorisParser.g4`；流程为语法分析生成 AST，再做语义分析（检查表、列、函数是否存在及用法是否合法）。语法高度兼容 MySQL，覆盖大部分 MySQL 与 Hive 函数。
- **StarRocks**：同样基于 ANTLR，文法为 `fe/fe-grammar/src/main/antlr/com/starrocks/grammar/StarRocks.g4` 与 `StarRocksLex.g4`；兼容 MySQL 协议并支持标准 SQL。
- **建议借鉴**：融合
- **取舍理由**：建议：两边做法几乎一致，不必二选一。以 MySQL 方言为基线，DDL 扩展（`PARTITION BY`、`DISTRIBUTED BY`、`PROPERTIES` 等）参考两家文法取交集，方便用户从任一系统迁移。
- **Rust 方案**：复用 datafusion-sqlparser-rs（已内置 `MySqlDialect`、`HiveDialect`），在其上实现 Ferrolap 自定义方言承载 OLAP DDL；语义分析（绑定 catalog、类型推导）自研，输出自己的逻辑计划。
- **相关 crate**：datafusion-sqlparser-rs
- **来源**：
  - https://doris.apache.org/docs/dev/query-acceleration/optimization-technology-principle/query-optimizer/
  - https://github.com/StarRocks/starrocks/tree/main/fe/fe-grammar

### 3. 查询优化器

- **Apache Doris**：Nereids 基于 Cascades 框架，RBO 与 CBO 都以“规则 + 模式匹配”表达；Memo 由 Group 和 GroupExpression 组成。官方介绍还结合了 HBO（基于历史查询推荐计划），并在 CBO 前有物化视图改写阶段。
- **StarRocks**：从零设计的 CBO，采用类 Cascades 框架并针对向量化引擎深度定制：CTE 复用、子查询改写、Lateral Join、Join Reorder、分布式 Join 策略选择、低基数优化，支持全部 99 条 TPC-DS。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：骨架采用 StarRocks 式 Cascades CBO（尤其是分布式 Join 策略和低基数字典优化，直接决定 MPP 性能），规则组织方式借鉴 Nereids 的“每个优化点一条规则 + pattern”，后期再引入 Doris 的 HBO。
- **Rust 方案**：MVP 先复用 DataFusion 的逻辑计划和规则型优化器（`OptimizerRule` / `PhysicalOptimizerRule`）快速跑通；第二阶段自研 Cascades Memo、统计信息与代价模型，承担 Join Reorder 和分布属性推导。
- **相关 crate**：datafusion（optimizer 模块）
- **来源**：
  - https://docs.starrocks.io/docs/introduction/Features/
  - https://doris.apache.org/docs/dev/query-acceleration/optimization-technology-principle/query-optimizer/
  - https://github.com/apache/datafusion/blob/main/docs/source/library-user-guide/query-optimizer.md

### 4. 执行引擎（Pipeline、向量化、SIMD）

- **Apache Doris**：3.0 起 Pipeline 引擎完全取代火山模型，参考 Hyper 论文：每个 Fragment 拆成 Pipeline DAG，PipelineTask 在固定大小线程池上运行，时间片默认 100ms，阻塞时让出；Dependency 事件驱动唤醒，Local Shuffle 缓解数据倾斜。全向量化、利用 SIMD，Runtime Filter 支持 In/MinMax/Bloom。
- **StarRocks**：MPP 框架，查询拆成 Fragment 与 Fragment Instance；全向量化引擎利用 SIMD，官方称算子整体性能提升 3 到 10 倍；支持直接在编码后的字符串上计算（Operation on Encoded Data），查询提速 2 倍以上。源码中 Pipeline 由 PipelineDriver 调度执行。
- **建议借鉴**：Doris 为主
- **取舍理由**：建议：调度模型采用 Doris 文档化最完整的 PipelineX 设计（有界线程池 + 时间片 + Dependency 唤醒 + Local Shuffle），算子层吸收 StarRocks 的编码数据直接计算与低基数优化。
- **Rust 方案**：内存列格式直接用 Arrow RecordBatch；MVP 复用 DataFusion 的流式、多线程、向量化物理算子；自研 Pipeline 调度器跑在专用 CPU 线程池上（建议不要把重计算直接放在 tokio IO 线程上），IO 走 tokio。
- **相关 crate**：arrow-rs、datafusion、tokio
- **来源**：
  - https://doris.apache.org/docs/4.x/key-features/pipeline-execution-engine/
  - https://docs.starrocks.io/docs/introduction/Features/
  - https://github.com/StarRocks/starrocks/blob/main/be/src/exec/pipeline/pipeline_driver_executor.cpp

### 5. 存储格式（Segment/Tablet、编码、索引）

- **Apache Doris**：按列编码、压缩、读取。索引：排序复合键索引（最多三列）、Min/Max、BloomFilter、倒排索引（任意字段快速检索）。
- **StarRocks**：表按分区与分桶切成 Tablet；Tablet 含多个 Rowset，数据实际存在不可变的列式 Segment 文件（类似 Parquet）。内置 Prefix、Ordinal、ZoneMap 索引，可建 Bitmap、Bloom Filter；倒排索引存算一体 3.3+，向量索引 3.4+。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：采用 StarRocks 文档中清晰的 Tablet → Rowset → Segment 分层和不可变 Segment，存算一体与存算分离共用一种文件格式；索引集合取并集，倒排索引优先参考 Doris（其存算分离缓存也专门缓存倒排索引文件）。
- **Rust 方案**：MVP 可先用 Parquet 作为 Segment v0（arrow-rs 自带 parquet），尽快跑通；第二阶段自研 Segment v1，加入 ZoneMap、前缀索引、删除向量等 OLAP 专用结构。
- **相关 crate**：arrow-rs（含 parquet）
- **来源**：
  - https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
  - https://docs.starrocks.io/docs/table_design/indexes/
  - https://doris.apache.org/docs/gettingStarted/what-is-apache-doris

### 6. 数据模型

- **Apache Doris**：明细（Duplicate）、聚合（Aggregate）、主键（Unique）三类。Unique 有 Merge-on-Write（1.2 起可用，2.1 起默认）和 Merge-on-Read 两种实现，建表后不可更改。
- **StarRocks**：Duplicate、Aggregate、Unique、Primary Key 四类。Primary Key 表是专门设计的新存储引擎；3.0 起排序键与主键解耦。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：只做三种模型：Duplicate、Aggregate、Primary Key（按 StarRocks 方式实现）。不再提供 Merge-on-Read 的 Unique 模型，减少一套读时合并路径。
- **Rust 方案**：模型差异集中在写入和 Compaction 路径，用 trait 抽象“写入合并策略”，读路径尽量统一。
- **相关 crate**：自研
- **来源**：
  - https://doris.apache.org/docs/table-design/data-model/unique
  - https://docs.starrocks.io/docs/table_design/table_types/

### 7. 数据导入

- **Apache Doris**：Stream Load（HTTP，csv/json/parquet/orc，同步）、Broker Load（对象存储/HDFS，异步）、INSERT INTO VALUES / SELECT、Routine Load（Kafka，csv/json）、MySQL Load、Group Commit（高频写入）。每种导入默认是隐式事务。
- **StarRocks**：INSERT（含 `INSERT INTO SELECT FROM FILES()`）、Stream Load（10 GB 以内）、Broker Load、Pipe（3.2 起，持续导入 HDFS/S3 上的 Parquet/ORC）、Routine Load（Kafka，支持 Avro）、Spark Load，另有 Stream Load 事务接口。
- **建议借鉴**：融合
- **取舍理由**：建议：MVP 只做 INSERT、HTTP Stream Load、`INSERT FROM FILES`；随后加 Routine Load（Kafka）。高频小写入采用 Doris 的 Group Commit 思路，持续文件导入采用 StarRocks 的 Pipe 思路。
- **Rust 方案**：HTTP 接入基于 tokio 生态；解析复用 arrow-rs 的 CSV/JSON/Parquet 读取；对象存储/HDFS 文件统一经 opendal 读取。Kafka 客户端选型待评估。
- **相关 crate**：arrow-rs、opendal、tokio
- **来源**：
  - https://doris.apache.org/docs/data-operate/import/load-manual
  - https://docs.starrocks.io/docs/loading/loading_introduction/

### 8. 实时更新

- **Apache Doris**：Merge-on-Write：写入时即按 Key 合并，存储状态始终是最新结果，查询无需多版本合并，谓词可下推；部分列更新需基于 MOW 开启。
- **StarRocks**：Primary Key 表用 Delete + Insert：主键索引（HashMap，值为 rowset_id/segment_id/rowid）定位旧行，在 DelVector 中标记删除，新行写入新文件；读取时只读最新行，谓词与索引可下推。官方称比 Merge-on-Read 的 Unique 表查询快 3 到 10 倍。主键索引可持久化到本地盘（3.1.4+）或对象存储（3.3.2+），支持行/列模式部分更新和条件更新。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：采用 StarRocks 的 Delete + Insert + DelVector 设计，它公开的数据结构和流程最完整，且已覆盖存算分离。内存规划直接沿用其主键索引估算公式。
- **Rust 方案**：主键索引先做内存哈希表 + 可持久化版本；DelVector 用压缩位图；提交阶段由 FE 协调版本号，与 openraft 元数据事务对齐。
- **相关 crate**：自研（位图库待选型）
- **来源**：
  - https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/
  - https://doris.apache.org/docs/table-design/data-model/unique

### 9. 物化视图

- **Apache Doris**：单表强一致同步物化视图 + 多表异步物化视图（内部表类型 MTMV，刷新任务用 INSERT OVERWRITE 写入）。支持全量和分区增量刷新；基于 SPJG 模式的透明改写，能力清单详细：谓词补偿、Join 改写/推导、聚合上卷、多维聚合、分区补偿（UNION ALL 基表）、嵌套 MV 等；基表可为 Hive/Iceberg/Paimon/Hudi/JDBC/ES。
- **StarRocks**：2.4 起支持异步物化视图：多表 Join、手动/定时/基表变更自动触发刷新、分区刷新、自动透明改写；官方定位为可替代传统 ETL 建模；MV 刷新默认进入 `default_mv_wg` 资源组。
- **建议借鉴**：Doris 为主
- **取舍理由**：建议：以 Doris 公开的 SPJG 改写能力清单作为 Ferrolap MV 改写的功能规格和测试基线，刷新侧借鉴 StarRocks 的“基表变更自动触发”和独立资源组。放在 MVP 之后的阶段。
- **Rust 方案**：改写规则挂在自研 Cascades 优化器中；刷新调度复用内部 Job 框架。
- **相关 crate**：自研
- **来源**：
  - https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/overview/
  - https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/functions-and-demands/
  - https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/

### 10. 数据湖与外部 Catalog

- **Apache Doris**：可扩展 Connector 框架（Catalog/Database/Table 三级），支持 Hive、Iceberg、Hudi、Paimon、JDBC，元数据来自 HMS、Glue、Unity Catalog；兼容 Trino Connector 插件；支持向 JDBC/Hive/Iceberg 回写；提供基于 Arrow Flight SQL 的高速读取链路。
- **StarRocks**：2.3 起支持 Catalog：Hive、Iceberg、Hudi、Delta Lake、JDBC、Elasticsearch（3.1+）、Paimon（3.1+），以及统一访问 Hive/Iceberg/Hudi/Delta 的 Unified Catalog（3.2+）；`catalog.db.table` 跨源联邦查询。
- **建议借鉴**：融合
- **取舍理由**：建议：Catalog 抽象采用 Doris 的三级 Connector 接口，产品形态加入 StarRocks 的 Unified Catalog；后期补齐 Doris 的回写与 Arrow Flight SQL。这一模块是 Rust 生态复用度最高的部分。
- **Rust 方案**：Iceberg 用 iceberg-rust，Paimon 用 paimon-rust，Hudi 用 hudi-rs，Delta Lake 用 delta-rs，文件读取用 parquet + opendal。
- **相关 crate**：iceberg-rust、paimon-rust、hudi-rs、delta-rs、opendal
- **来源**：
  - https://doris.apache.org/docs/lakehouse/lakehouse-overview
  - https://docs.starrocks.io/docs/data_source/catalog/catalog_overview/

### 11. 存算分离（Shared-data）

- **Apache Doris**：3.0 起支持，分元数据层、计算层（多个计算组，组内 BE 无状态可弹性伸缩，可作独立租户）、存储层（S3/HDFS/OSS/COS/OBS/MinIO/Ceph 等）。存算分离下的 MetaService 把持久元数据存于 FoundationDB。
- **StarRocks**：3.0 起支持：CN 无状态、只做计算和热数据缓存，数据在 S3/GCS/Azure Blob/MinIO/HDFS；CN 可在秒级增删且无需数据重平衡；数据文件格式与存算一体一致；仍然只有 FE 与 CN 两类节点。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：采用 StarRocks 方案，不引入 FoundationDB 这类外部依赖，元数据仍由 FE（openraft）管理；同时借鉴 Doris 的“计算组即租户”概念。Ferrolap 可考虑一开始就按存算分离设计存储接口，本地盘只是其中一种后端。
- **Rust 方案**：所有远端存储统一走 opendal（官方定位“One Layer, All Storage”），本地与对象存储共用同一套 Segment 读写代码。
- **相关 crate**：opendal、openraft
- **来源**：
  - https://docs.starrocks.io/docs/introduction/Architecture/
  - https://doris.apache.org/docs/dev/features-architecture/system-architecture/
  - https://github.com/apache/opendal

### 12. 缓存

- **Apache Doris**：存算分离下用 BE 本地盘做 File Cache：多队列 LRU（TTL / Normal / Disposable 等队列）、1 MB 对齐切片、缓存 Segment 与倒排索引文件、新计算组预热；4.2 起支持 Peer Cache Read（本地未命中先读其他 BE 的缓存）。
- **StarRocks**：Data Cache（3.3 起默认开启，4.0 起内存与磁盘缓存统一管理）由 Page Cache（内存，解压后的页，LRU）和 Block Cache（磁盘，固定大小块，2.5 起）组成；存算分离下 3.5.1 起支持跨节点缓存共享，另有 Query Cache。
- **建议借鉴**：融合
- **取舍理由**：建议：结构上采用 StarRocks 的“内存页缓存 + 磁盘块缓存”统一体系，策略上吸收 Doris 的多队列淘汰、预热和 Peer Read。
- **Rust 方案**：评估 foyer（Rust 混合内存/磁盘缓存库）作为 Block Cache 底座，Page Cache 自研并接入内存追踪。
- **相关 crate**：foyer
- **来源**：
  - https://docs.starrocks.io/docs/data_source/data_cache/
  - https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/
  - https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/file-cache-peer-read/

### 13. 高可用与副本

- **Apache Doris**：元数据与数据均多副本，按 quorum 同步日志，多数副本写成功即成功；支持同城与跨地域容灾、双集群主从；故障节点自动隔离。
- **StarRocks**：FE Leader 写元数据，变更同步到多数 Follower 才算成功，选主需多数 Follower 存活；Observer 只扩读不参与选举。BE 多副本；存算分离集群提供 Cluster Snapshot（3.4.2+）。
- **建议借鉴**：融合
- **取舍理由**：建议：两者模型一致，直接照搬“FE 多数派 + Observer 扩读 + 数据多数派写”。存算分离模式下数据可靠性交给对象存储，副本只用于缓存与可用性。
- **Rust 方案**：FE 元数据用 openraft（Learner 角色对应 Observer）；数据副本写入走多数派确认。
- **相关 crate**：openraft
- **来源**：
  - https://doris.apache.org/docs/gettingStarted/what-is-apache-doris
  - https://docs.starrocks.io/docs/introduction/Architecture/

### 14. MySQL 协议兼容

- **Apache Doris**：采用 MySQL 协议，高度兼容 MySQL 语法，可接 Tableau、Power BI、Superset 等 BI；另有 Arrow Flight SQL 高速通道。
- **StarRocks**：兼容 MySQL 协议、支持标准 SQL，MySQL 客户端可直接连接。
- **建议借鉴**：融合
- **取舍理由**：建议：MySQL 协议是必选项（生态入口），并同时提供 Arrow Flight SQL，给 Python/Spark 等大结果集场景用。
- **Rust 方案**：MySQL 服务端协议评估 databendlabs/opensrv；Flight SQL 用 arrow-rs 的 arrow-flight。
- **相关 crate**：opensrv、arrow-rs（arrow-flight）
- **来源**：
  - https://doris.apache.org/docs/gettingStarted/what-is-apache-doris
  - https://github.com/databendlabs/opensrv

### 15. 资源隔离（Workload Group / Resource Group）

- **Apache Doris**：Workload Group 是进程内隔离：CPU 软/硬限（2.1 起依赖 CGroup）、内存软/硬限（超限杀查询）、本地与远程 IO 带宽限制、并发与排队；官方承认进程内无法完全隔离，强隔离需用计算组放到不同 BE。
- **StarRocks**：Resource Group：`cpu_weight` 权重、`exclusive_cpu_cores` 独占核（独立线程池绑定到核上）、`mem_limit` 与共享 `mem_pool`、溢写阈值、并发上限、大查询 CPU/扫描行数/内存上限；Classifier 按用户、角色、来源 IP、库、预估代价打分匹配。
- **建议借鉴**：StarRocks 为主
- **取舍理由**：建议：采用 StarRocks 方案，独占核靠线程池绑核实现，不依赖 CGroup，容器部署更友好；补充 Doris 的 IO 带宽限制和排队超时。
- **Rust 方案**：每个独占组一套绑核的执行线程池，共享组用加权调度；全链路内存追踪器；IO 用令牌桶限速。
- **相关 crate**：自研
- **来源**：
  - https://docs.starrocks.io/docs/administration/management/resource_management/resource_group/
  - https://doris.apache.org/docs/admin-manual/workload-management/workload-group

## 分阶段路线图

> 建议，阶段划分和顺序可随团队规模调整。

1. **阶段 0：单机 MVP**：MySQL 协议（opensrv）+ sqlparser-rs + DataFusion 规划与执行；本地列存 Duplicate 表（Segment v0 用 Parquet）；INSERT、HTTP Stream Load；通过 iceberg-rust 只读查询 Iceberg。目标：单机跑通 TPC-H 与 ClickBench。
2. **阶段 1：分布式 MPP**：FE 元数据上 openraft（Leader/Follower/Learner）；Tablet 分区分桶与多副本；基于 Arrow 的跨节点 Exchange；自研 Pipeline 调度器（有界线程池 + 时间片 + Local Shuffle）；Aggregate 模型；Routine Load。
3. **阶段 2：实时更新与自研存储**：Segment v1（ZoneMap、前缀索引）；Primary Key 表（主键索引 + DelVector）、部分列更新、Compaction；倒排索引；自研 Cascades CBO 与统计信息。
4. **阶段 3：存算分离与缓存**：opendal 对接 S3/HDFS 等；无状态 CN；内存页缓存 + 磁盘块缓存（评估 foyer）、预热；Resource Group（独占核、内存池、大查询限制）。
5. **阶段 4：物化视图与湖仓增强**：异步 MV 与 SPJG 透明改写；Paimon/Hudi/Delta Catalog 与 Unified Catalog；Iceberg 回写；Arrow Flight SQL；HBO。

## 关键风险

1. **优化器是最难的部分**：两家都花多年打磨 Cascades 优化器（StarRocks 宣称覆盖全部 99 条 TPC-DS）。建议先用 DataFusion 规则优化器顶上，并尽早建立 TPC-H/TPC-DS 回归基线。
2. **对 DataFusion 的耦合**：复用能大幅缩短 MVP，但其 API 演进会带来升级成本。建议在 Ferrolap 自己的逻辑计划和物理算子接口后面封装一层。
3. **兼容面巨大**：两家都声称高度兼容 MySQL 协议与语法，Doris 还覆盖大部分 MySQL 与 Hive 函数。建议明确“首批兼容的函数与语法清单”，避免无底洞。
4. **主键索引内存**：按 StarRocks 公式，12 字节主键、1000 万行热数据、3 副本约需 945 MB（`(12 + 9) x 10,000,000 x 3 x 1.5 = 945 (MB)`）。持久化索引必须在阶段 2 一并实现。
5. **存储格式一旦发布就要长期兼容**：Segment v0 用 Parquet 只适合 MVP，v1 格式需要版本号和升级路径。
6. **资源隔离**：Doris 文档指出进程内隔离无法完全隔离共享缓存和 RPC 线程池；Rust 异步运行时同样有此问题，需要从一开始就把 CPU 计算与 IO 线程池分开。
7. **许可证**：StarRocks 仓库为 Apache-2.0，Doris 为 Apache 软件基金会项目。借鉴设计没有问题，若直接移植代码，需保留 NOTICE 与版权声明。

## 待确认事项

| 事项 | 现状 | 下一步 |
| --- | --- | --- |
| Kafka 客户端选型（Routine Load） | 未找到可靠资料，标为“待评估” | 评估 Rust Kafka 客户端的成熟度与维护情况 |
| DelVector 位图库选型（实时更新） | 未找到可靠资料，标为“待选型” | 评估压缩位图库的性能与序列化格式 |
| Doris 仓库许可证 SPDX 字段 | GitHub API 未读到 SPDX 值，仅确认为 Apache 软件基金会项目；StarRocks 已确认 Apache-2.0 | 查看 apache/doris 仓库根目录 LICENSE 文件确认 |

## 参考来源

### Apache Doris

- [Introduction to Apache Doris](https://doris.apache.org/docs/gettingStarted/what-is-apache-doris)
- [Doris 查询优化器（Nereids）](https://doris.apache.org/docs/dev/query-acceleration/optimization-technology-principle/query-optimizer/)
- [Doris Pipeline 执行引擎](https://doris.apache.org/docs/4.x/key-features/pipeline-execution-engine/)
- [Doris Unique Key 表（MOW/MOR）](https://doris.apache.org/docs/table-design/data-model/unique)
- [Doris 导入总览](https://doris.apache.org/docs/data-operate/import/load-manual)
- [Doris 异步物化视图](https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/overview/)
- [Doris 异步物化视图：管理与查询（透明改写能力）](https://doris.apache.org/docs/4.x/query-acceleration/materialized-view/async-materialized-view/functions-and-demands/)
- [Doris 湖仓一体概述](https://doris.apache.org/docs/lakehouse/lakehouse-overview)
- [Doris File Cache（存算分离）](https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/)
- [Doris Peer Cache Read](https://doris.apache.org/docs/4.x/compute-storage-decoupled/file-cache/file-cache-peer-read/)
- [Doris Workload Group](https://doris.apache.org/docs/admin-manual/workload-management/workload-group)
- [Doris 系统架构（MetaService）](https://doris.apache.org/docs/dev/features-architecture/system-architecture/)
- [Doris 中文官网](https://doris.apache.org/zh-CN/)

### StarRocks

- [StarRocks Architecture](https://docs.starrocks.io/docs/introduction/Architecture/)
- [StarRocks Database Features](https://docs.starrocks.io/docs/introduction/Features/)
- [StarRocks Primary Key table](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/)
- [StarRocks 表类型概述](https://docs.starrocks.io/docs/table_design/table_types/)
- [StarRocks 索引](https://docs.starrocks.io/docs/table_design/indexes/)
- [StarRocks Loading options](https://docs.starrocks.io/docs/loading/loading_introduction/)
- [StarRocks 异步物化视图](https://docs.starrocks.io/docs/using_starrocks/async_mv/Materialized_view/)
- [StarRocks Catalog 概述](https://docs.starrocks.io/docs/data_source/catalog/catalog_overview/)
- [StarRocks Data Cache](https://docs.starrocks.io/docs/data_source/data_cache/)
- [StarRocks Resource group](https://docs.starrocks.io/docs/administration/management/resource_management/resource_group/)
- [StarRocks 官网](https://www.starrocks.io/)

### 源码

- [apache/doris 源码](https://github.com/apache/doris)
- [StarRocks/starrocks 源码](https://github.com/StarRocks/starrocks)
- [StarRocks 文法目录 fe/fe-grammar](https://github.com/StarRocks/starrocks/tree/main/fe/fe-grammar)
- [StarRocks pipeline_driver_executor.cpp](https://github.com/StarRocks/starrocks/blob/main/be/src/exec/pipeline/pipeline_driver_executor.cpp)

### Rust 生态

- [DataFusion 查询优化器文档](https://github.com/apache/datafusion/blob/main/docs/source/library-user-guide/query-optimizer.md)
- [apache/datafusion](https://github.com/apache/datafusion)
- [apache/arrow-rs](https://github.com/apache/arrow-rs)
- [datafusion-sqlparser-rs](https://github.com/apache/datafusion-sqlparser-rs)
- [openraft](https://github.com/databendlabs/openraft)
- [Apache OpenDAL](https://github.com/apache/opendal)
- [iceberg-rust](https://github.com/apache/iceberg-rust)
- [paimon-rust](https://github.com/apache/paimon-rust)
- [hudi-rs](https://github.com/apache/hudi-rs)
- [delta-rs](https://github.com/delta-io/delta-rs)
- [foyer](https://github.com/foyer-rs/foyer)
- [opensrv](https://github.com/databendlabs/opensrv)
- [tokio](https://github.com/tokio-rs/tokio)
