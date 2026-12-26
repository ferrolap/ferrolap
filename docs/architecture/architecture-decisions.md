# Ferrolap 架构决策与路线图

> **文档性质**：本文记录 Ferrolap 各模块的架构取舍、已定决策、分阶段路线图和主要风险，供团队讨论参考。文中的决策记录截至 2026-11-13。本轮修订：阶段 1 路线改为共享数据（shared-data，存算分离）；HSAP（含行存点查）改为正式交付（阶段 0 锁接口、阶段 1 交付 v1、阶段 2 交付行列混存）；Routine Load、FILES() 读 S3、Stream Load 2PC 在阶段 1，COPY INTO / Stage 与多表原子导入（可选）在阶段 2。
> **许可证**：Apache-2.0
> **整理日期**：2026-11-13
>
> 文中标“建议”的是判断，阶段划分和顺序可随团队规模调整。

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**：阶段 0 单机 MVP 的 M0–M8 已完成。阶段 1 已落地：HSAP v1 行存与主键表（S1-A #196、S1-B #198、S1-AB #200 及后续行存切片）、按 PK 的 `UPDATE` / `DELETE`（#198）与 `REPLACE INTO` 真 UPSERT（S1-E9 #248）、openraft 元数据服务（S1-C1 #193、S1-C2 #225、S1-C3 #238）、多计算节点控制面（S1-E3 #247）。跨节点 Arrow Flight Exchange 阶段 A 已合入 #250，阶段 B 接线与多节点验收已合入 #294（`c059368`），main 上已合入，尚未发布。`FILES()` 读 S3 与 Secret 信封加密（S1-L6 #289）、Routine Load（S1-L7 #288）、`INSERT ... WITH LABEL` 与 `SHOW LOAD`（S1-L8 #290）均 main 上已合入，尚未发布。Raft 元数据指标与 `watch` 切主自动续订（S1-C4 #275）、`SHOW COMPUTE NODES` 与集群状态接口（S1-P2 #269）也 main 上已合入，尚未发布。Stream Load 两阶段提交待 Wei 决定（第九批 §10 W-1），所依赖的 #110 暂缓。Aggregate 模型、服务端攒批与自研 Processor 图调度器（`ferrolap-exec`）尚未交付。Iceberg 只读已以自研读取路径落地（M9-1A #197 至 M9-9A #279，另有 #283、#293），未直接依赖 `iceberg` crate。本文的决策与路线图保持原文，不因本核对改变。

## 目录

- [结论速览](#结论速览)
- [已定决策](#已定决策)
- [各模块取舍](#各模块取舍)
- [分阶段路线图](#分阶段路线图)
- [关键风险](#关键风险)
- [待确认事项](#待确认事项)

## 结论速览

| 模块 | Ferrolap 取舍 | Rust 起步 |
| --- | --- | --- |
| 1. 整体架构与元数据服务 | 两类角色、零外部依赖；独立的 openraft 元数据服务 | openraft、tokio、arrow-rs |
| 2. SQL 解析与语义分析 | sqlparser-rs；先 MySQL 方言；协议层可插拔，PostgreSQL 后加 | datafusion-sqlparser-rs |
| 3. 查询优化器 | DataFusion 规则优化器起步 → 自研 Cascades + DPhyp；写入时维护统计；分布方式推迟到运行时 | datafusion（MVP）→ 自研 |
| 4. 执行引擎与调度 | Processor 图（Sync / Async 分离）+ 时间片 + 调度组公平性 | arrow-rs、datafusion、tokio |
| 5. 存储格式与索引 | 不可变列式 Segment；granule 稀疏主键索引 + 跳数索引；快照式表元数据 | arrow-rs（parquet）、tantivy |
| 6. 数据模型 | Duplicate、Aggregate、Primary Key 三种模型 | 自研 |
| 7. 数据导入 | INSERT、Stream Load、`FILES()`；服务端攒批；后续 COPY INTO / Stage | arrow-rs、object_store、axum |
| 8. 实时更新与主键 | Delete + Insert + DelVector；WAL + MemTable 即写即见；`INSERT ON CONFLICT`；点查快速路径 | roaring（位图） |
| 9. 物化视图与增量计算 | SPJG 改写 + 声明 freshness 的增量刷新 | 自研 |
| 10. 数据湖与外部 Catalog | 三级 Connector + 统一 Catalog | Iceberg 只读已以自研只读路径落地（原因见 `docs/design/m9-iceberg-slice-1.md`），未采用 iceberg-rust；paimon-rust、delta-rs、object_store |
| 11. 存算分离 | 对象存储优先、不可变文件 + 元数据快照 | object_store（阶段 0）、opendal（后续）、openraft |
| 12. 缓存 | 一致性哈希分配文件、行缓存、结果缓存 | foyer |
| 13. 高可用与副本 | 元数据多数派；数据可靠性交给对象存储；内存级副本；失败查询透明重试 | openraft |
| 14. 协议兼容 | 先 MySQL，后加 PostgreSQL；协议层可插拔（Wei，2026-11-13） | opensrv-mysql / pgwire |
| 15. 资源隔离与计算组 | 调度组 / 资源组 / 共享数据的多计算组 + 自动扩缩 | 自研 |

> **建议（总览）**：
> - 存算分离与整体形态采用“对象存储 + 不可变文件 + 元数据快照 + 无状态计算”，并从第一天起按这一接口设计存储层。
> - 执行调度采用 Processor 图（Rust 原生，同步/异步任务分开），再叠加时间片和调度组公平性。
> - 协议已于 2026-11-13 由 Wei 决定：先 MySQL、后加 PostgreSQL，协议层可插拔。同日决定：HSAP（含行存点查）改为正式交付，不再是可选能力；不缩小“对象存储优先”和“先做 MySQL 协议”。排期已由项目经理拍板，见决策 2 与路线图：阶段 1 的 HSAP v1 含按 PK 的 UPSERT / DELETE；`UNIQUE KEY` 映射到同一套主键实现。

## 已定决策

以下四项已于 **2026-11-13** 由 Wei 决定。

| # | 决策 | 选项 | 结论（Wei，2026-11-13） |
| --- | --- | --- | --- |
| 1 | 协议兼容路线 | A. 只做 MySQL；B. 只做 PostgreSQL；C. 先 MySQL，后加 PostgreSQL | **已决定：先做 MySQL，之后再加 PostgreSQL；协议层从一开始做成可插拔。** 详见第 14 节 |
| 2 | 是否做 HSAP（行存 / 行列混存 + 高 QPS 点查服务） | A. 不做，纯分析；B. 可选行存；C. 正式交付 | **已决定（2026-11-13）：正式交付，不再是可选能力；排期已拍板。** 阶段 0 把 `point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 升为正式接口并用替身锁住契约，catalog 持久化 PRIMARY KEY 等属性，不交付生产行存；阶段 1（存算分离，多节点必须配对象存储）交付 HSAP v1——主键表、主键索引、行存点查同一阶段，**按 PK 的 UPSERT / DELETE 同时必达**，行存共用 Committer + TxnManager，事实来源仍是对象存储 + 快照，本地只有 serving 缓存；查询走 PointLookup 计划算子，禁止协议层绕过规划器。默认 `orientation=column`，阶段 1 的 PK / UNIQUE KEY 表默认 `row`，`hybrid` 为阶段 2 且须显式声明。`UNIQUE KEY` 映射到同一套主键实现，不另做 Merge-on-Read Unique。列存 DelVector 仍在阶段 2；阶段 1 的 PK DELETE / UPSERT 用行存墓碑或同一 Snapshot 内主键最新一行。不为 HSAP 提前做 PostgreSQL。 |
| 3 | 存储接口以存算分离为先还是存算一体为先 | A. 本地盘为主，后加对象存储；B. 接口按对象存储设计，本地盘只是一种后端 | **已决定：存储接口以对象存储为先**（本地盘只是一种后端）。MVP 用本地文件系统后端跑通 |
| 4 | 外部组件的直接依赖范围 | A. 只参考设计；B. 直接依赖 | **已决定（Wei，2026-11-13）：opensrv 与 openraft 可以直接依赖，阶段 0 允许 opensrv 的 git 依赖。其他数据库项目自带的元数据服务和自维护的 iceberg-rust 分支只作参考，不直接依赖。** opendal 是 ASF 项目（2024-01 毕业），可以依赖，但是后续选项，放在存储 trait 之后（阶段 0 用 object_store，见下方项目经理决定） |

### 项目经理补充决定（2026-11-13）

1. **阶段 0 存储访问库用 object_store 0.13.x**，即 DataFusion 55.2 的 Parquet 读取所用版本。当前 OpenDAL 桥接要求 object_store 0.14，与之不相容。opendal 仍可作为后续选项，放在存储 trait 之后。
2. **Arrow Flight SQL 在阶段 4 交付**，不与阶段 0 的 MySQL 协议同时提供。
3. **术语**：Ferrolap 的 **Segment（数据文件）** 只表示数据文件。层次是 Snapshot → Manifest → Segment。每篇文档首次出现写「Segment（数据文件）」，后文只写 Segment（以术语表为准）。
4. 删除向量用 **roaring 0.12.x**。HTTP 框架用 **axum**；poem / hyper 仍作参考。
5. **TPC-H 与 ClickBench 的查询文本不入库**；基准在运行时获取。

## 各模块取舍

### 1. 整体架构与元数据服务

- **取舍**：建议：两类角色、零外部依赖（不引入 FoundationDB、ZooKeeper），元数据做成独立的逻辑服务层：**元数据节点**（Metadata Node）负责元数据（openraft）与解析优化，**计算节点**（Compute Node）尽量无状态。部署上仍可做成同一个二进制按角色启动。
- **Rust 方案**：元数据服务用 openraft（Raft 日志 + 本地 KV 快照 + gRPC API）；节点 RPC 用 tonic / tokio，数据面用 Arrow。
- **相关 crate**：openraft、tokio、tonic、arrow-rs

### 2. SQL 解析与语义分析

- **取舍**：建议：MVP 用 sqlparser-rs，与 DataFusion 计划层衔接最省力；方言随第 14 节的协议决策选择 `MySqlDialect` 或 `PostgreSqlDialect`。OLAP DDL 支持 `PARTITION BY`、`DISTRIBUTED BY`、`PROPERTIES`。若后期需要更好的报错与性能，再评估自研解析器。
- **Rust 方案**：在 sqlparser-rs 上定义 Ferrolap 方言；语义分析（绑定 catalog、类型推导）自研，输出自己的逻辑计划。
- **相关 crate**：datafusion-sqlparser-rs；参考 nom / logos / pratt

### 3. 查询优化器

- **取舍**：建议：骨架是 Cascades CBO（含分布式 Join 策略和低基数优化）；Join 顺序采用 DPhyp；统计信息在写入时维护，免去手工 ANALYZE；Join 分布方式推迟到运行时决定，用一点峰值性能换稳健性，适合早期代价模型不准的阶段。HBO 放在后期。
- **Rust 方案**：MVP 复用 DataFusion 规则优化器；阶段 2 自研 Cascades memo + DPhyp + 写入期统计（在 Manifest / Snapshot 元数据里存 min/max/NDV 草图）。
- **相关 crate**：datafusion（MVP）；自研

### 4. 执行引擎与调度

- **取舍**：建议：调度器采用 Processor 图（push-pull 结合），把 CPU 计算（Sync）和 IO（Async）显式分开，解决“重计算不能占住 tokio IO 线程”的问题；公平性叠加时间片让出与调度组（share + vruntime）；后台任务（compaction、MV 刷新）用低优先级池。算子层支持在编码数据上直接计算。MVP 期间直接用 DataFusion 的流式执行。
- **Rust 方案**：内存格式 Arrow RecordBatch；阶段 1 自研 Processor 调度器：CPU 线程池（work stealing + 时间片）+ tokio IO runtime；Processor trait 提供 `event` / `process` / `async_process`。
- **相关 crate**：arrow-rs、datafusion、tokio

### 5. 存储格式与索引

- **取舍**：建议：**Segment** 是不可变列式文件，文件内部采用 granule + 稀疏主键索引 + 跳数索引（内存小、无需随机写，适合对象存储）；表级元数据采用快照（每次写入生成新 Snapshot；Manifest 承载文件清单和汇总统计，用于裁剪），同时得到 Time Travel。层次是 Snapshot → Manifest → Segment。行存 / 行列混存按 HSAP 正式交付（见决策 2）：阶段 1 行存点查，阶段 2 行列混存。
- **Rust 方案**：Segment v0 直接用 Parquet；Segment v1 自研，加入 granule 稀疏索引、ZoneMap、Bloom、删除向量；倒排索引评估 tantivy（含 jieba 中文分词）。
- **相关 crate**：arrow-rs（含 parquet）、tantivy

### 6. 数据模型

- **取舍**：建议：维持 Duplicate、Aggregate、Primary Key 三种模型。Aggregate 模型在合并期做聚合变换；TTL 合并（降冷、上卷）作为表属性后期加入。不提供 Merge-on-Read 的 Unique 模型。
- **Rust 方案**：用 trait 抽象“写入 / Compaction 合并策略”，读路径统一。
- **相关 crate**：自研

### 7. 数据导入

- **取舍**：建议：阶段 0 做 INSERT、HTTP Stream Load，以及 `FILES()` 表函数读取本地文件；`FILES()` 读 S3、Stream Load 两阶段提交与 **Routine Load** 在阶段 1（MVP 只预留 2PC 接口；Routine Load 的内存与调度规则在阶段 0 先留下）。`COPY INTO` / Stage 与多表原子导入（可选）放在阶段 2。高频小写入用服务端攒批，避免产生大量小文件——在对象存储上尤其重要。
- **Rust 方案**：HTTP 用 axum；poem / hyper 仍作参考。解析复用 arrow-rs CSV/JSON/Parquet；阶段 0 的外部文件经 object_store。
- **相关 crate**：arrow-rs、object_store、axum、tokio

### 8. 实时更新与主键

- **取舍**：建议：主体是 Delete + Insert + DelVector；另加三点：每 bucket 单写者 + WAL + MemTable 即写即见；`INSERT ON CONFLICT` 式 upsert 语义；点查点写的 Fixed Plan 快速路径（跳过优化器）。不采用非原子的 mutation 模型。
- **Rust 方案**：主键索引为内存哈希 + 持久化版本；DelVector 用 roaring 0.12.x；每 bucket 一个写入任务串行提交，读路径无锁快照。
- **相关 crate**：roaring 0.12.x

### 9. 物化视图与增量计算

- **取舍**：建议：查询改写以 SPJG 能力清单为功能规格；刷新侧采用 Dynamic Table 模型（声明 freshness / target lag，系统选择增量或全量刷新，中间状态落状态表），比定时 INSERT OVERWRITE 更省资源；插入触发的 MV 作为“单表实时聚合”的轻量形态，可与 Aggregate 模型共用合并逻辑。
- **Rust 方案**：改写规则挂在自研 Cascades 优化器；增量刷新依赖第 5 节的 Snapshot 差异（两个快照之间新增 / 删除的数据文件，即 Segment）作为变更源。
- **相关 crate**：自研

### 10. 数据湖与外部 Catalog

- **取舍**：建议：Catalog 抽象采用三级 Connector + 统一 Catalog。iceberg-rust 路线可行，但上游功能可能不够，需要预留打补丁的成本。实际落地时，Iceberg 只读已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`。
- **Rust 方案**：原方案为 iceberg-rust、paimon-rust、hudi-rs、delta-rs + parquet，文件访问走存储 trait（阶段 0 为 object_store；opendal 为后续可选后端）。Iceberg 只读原计划不进入阶段 0，作为可选项推迟（对齐 MVP 里程碑 M9），因为 `iceberg` 0.11.0 将 arrow/parquet 钉在 `^58.4`，与 DataFusion 55.2 的 arrow `^59.2` 冲突，且 MSRV 为 1.95；实际已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`。后续是否换用官方库见 `docs/design/m9-iceberg-slice-1.md`。不直接依赖自维护的 iceberg-rust 分支（决策 4）。
- **相关 crate**：Iceberg 只读为自研只读路径（Iceberg 读取新增 `apache-avro`；M9-8A 为 HTTPS 新增 `hyper-rustls`、`rustls`、`webpki-roots` 与测试用 `tokio-rustls`；未采用 iceberg-rust）；paimon-rust、hudi-rs、delta-rs、object_store

### 11. 存算分离

- **取舍**：建议：存储接口从第一天按对象存储语义设计：不可变文件、整文件写、按范围读、所有可变状态放元数据服务。元数据由自带的 openraft 服务管理（零外部依赖）；本地盘只是一种存储后端。
- **Rust 方案**：阶段 0 的存储访问库用 object_store 0.13.x（DataFusion 55.2 的 Parquet 读取所用），本地与对象存储走同一存储 trait。opendal 留作后续可选后端，放在该 trait 之后；当前 OpenDAL 桥接要求 object_store 0.14，与 0.13.x 不相容。元数据快照（Snapshot → Manifest → 数据文件）提交走 openraft 事务。**阶段 1 起多节点必须配置对象存储**，计算节点无持久数据，不做数据多副本。
- **相关 crate**：object_store（阶段 0）、opendal（后续）、openraft

### 12. 缓存

- **取舍**：建议：结构为内存页缓存 + 磁盘块缓存；分配用一致性哈希（同一文件总落在同一节点，扩缩容时不预热、惰性替换）+ file stealing；淘汰策略用多队列；加行缓存（随阶段 1 行存引擎交付的 serving 缓存，不把阶段 3 通用块缓存整体提前）和结果缓存。
- **Rust 方案**：Block Cache 用 foyer（混合内存 / 磁盘）；一致性哈希分配在调度器里做；结果缓存存对象存储。
- **相关 crate**：foyer

### 13. 高可用与副本

- **取舍**：建议：元数据走 openraft 多数派（Learner 作只读副本）；**阶段 1 即走共享数据路线**，数据可靠性交给对象存储，不做数据多副本；读扩展用内存副本（不复制数据，只多加载一份）；执行层“失败即整查询重试”，避免复杂的中间状态恢复。
- **Rust 方案**：openraft；计算节点无状态 + 查询级重试；副本加载复用缓存层。
- **相关 crate**：openraft

### 14. 协议兼容（MySQL / PostgreSQL）

| 选项 | 优点 | 代价 |
| --- | --- | --- |
| A. 只做 MySQL | MySQL 客户端与工具零成本接入；opensrv-mysql 可用 | 放弃 PG 生态（PostGIS 等扩展、PG 驱动、部分 BI 工具的 PG 连接器） |
| B. 只做 PostgreSQL | 语义更规范；pgwire crate 可用 | 放弃 MySQL 客户端生态 |
| C. 先 MySQL，后加 PostgreSQL | 兼顾两侧生态 | 两套兼容面，测试与函数语义成本翻倍 |

- **结论**：先 MySQL，后加 PostgreSQL（Wei 已于 2026-11-13 决定，即选项 C）
- **取舍**：协议层从第一天做成可插拔（协议 → 统一会话 / 计划接口），阶段 0 只实现 MySQL；PostgreSQL 放到阶段 3 前后。Arrow Flight SQL 在阶段 4 交付，不与阶段 0 的 MySQL 同时提供。
- **Rust 方案**：MySQL 用 opensrv-mysql；PostgreSQL 用 pgwire；阶段 4 的 Flight SQL 用 arrow-flight；sqlparser-rs 切换 `MySqlDialect` / `PostgreSqlDialect`。
- **相关 crate**：opensrv-mysql、pgwire、arrow-flight

### 15. 资源隔离与计算组

- **取舍**：建议：隔离分**三层**。进程内公平调度用 **Scheduling Group（调度组，阶段 1）**；进程内配额用 **Resource Group（资源组，阶段 3）**（独占核 + 加权，不依赖 CGroup，另有 IO 限速与排队）；进程间用 **Compute Group（计算组，阶段 3）**，即共享数据的多计算组，并加自动扩缩。存算分离是计算组的前提。
- **Rust 方案**：调度组按 share / vruntime 选任务；资源组为独占组配备绑核线程池；计算组 = 元数据中的一组无状态计算节点 + 网关路由。
- **相关 crate**：自研

## 分阶段路线图

> 建议，阶段划分和顺序可随团队规模调整。

1. **阶段 0：单机 MVP**：协议层可插拔，先实现 MySQL（opensrv-mysql；决策 1，2026-11-13）；sqlparser-rs + DataFusion 规划与执行；**存储接口按对象存储语义设计**（决策 3），访问库用 **object_store 0.13.x**（DataFusion 55.2 的 Parquet 读取所用；当前 OpenDAL 桥接要求 object_store 0.14，不相容，opendal 留到之后并放在存储 trait 后面）；Parquet **Segment** + Snapshot → Manifest；INSERT、HTTP Stream Load（axum）、**`FILES()` 表函数（MVP 只读本地文件；读 S3 在阶段 1）**。HSAP 接口与主键元数据在本阶段定死并可测试（`point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 升为正式接口，catalog 持久化 PRIMARY KEY 等属性；对未实现的 PK 表写入明确报错），**不交付生产行存引擎**。目标：单机跑通 TPC-H、SSB 与 ClickBench。这三套查询文本不入库，基准在运行时获取；自写的 TPC-H/SSB 建表语句与 SSB 转换脚本可以入库。Arrow Flight SQL 不在本阶段。
2. **阶段 1：分布式 MPP（共享数据 / 存算分离）**：**多节点部署必须配置对象存储**（本地盘只用于单机）。节点角色为**元数据节点**（openraft 元数据服务；元数据可多副本）和**计算节点**（尽量无状态的执行与缓存）。数据按 **bucket**（分桶）分布，数据可靠性交给对象存储，**不做数据多副本**。Arrow Flight 跨节点 Exchange；**自研 Processor 图调度器（Sync/Async 分离 + 时间片 + 调度组）**；Aggregate 模型；**服务端攒批写入**；`FILES()` 读 S3；Stream Load 两阶段提交；**Routine Load**；**HSAP v1 必达**（`ferrolap-storage-row`：主键表、主键索引、行存点查同一阶段；PointLookup 计划算子；行存 serving 缓存；事实来源仍是对象存储 + 快照，共用 Committer + TxnManager）。**按 PK 的 UPSERT / DELETE 同时必达**（行存墓碑或同一 Snapshot 内最新一行，不复用列存 DelVector）；`UNIQUE KEY` 映射到同一套主键实现。
3. **阶段 2：实时更新与自研存储**：Segment v1（**granule 稀疏主键索引**、ZoneMap、Bloom，**tantivy 倒排**）；**列存删除向量（DelVector，roaring 0.12.x）**；**HSAP v2 必达**（显式 `orientation = hybrid`：同一 Snapshot 下，行存服务点查、列存服务分析）；自研 Cascades 切默认 + **DPhyp**、ANALYZE；**`COPY INTO` / Stage**；**多表原子导入（可选）**。
4. **阶段 3：弹性与隔离**（不是「引入存算分离」——存算分离在阶段 1 已经成立：多节点必须配对象存储、计算节点无状态、可多计算节点）：本阶段只补齐 **一致性哈希文件分配 + file stealing**、foyer 通用块缓存、**结果缓存**、资源组（Resource Group）、**共享数据的多计算组 + 自动扩缩**、**PostgreSQL 协议（pgwire）**。这些弹性能力不前移到阶段 1。opendal 在存储 trait 之后作为可选后端，需先与 object_store 版本对齐。HSAP 行存已在阶段 1 / 2 正式交付，本阶段不再作为可选项挂靠。
5. **阶段 4：物化视图与湖仓增强**：SPJG 透明改写；**Dynamic Table 式增量刷新（freshness、状态表、级联）**；Paimon/Hudi/Delta 与 Unified Catalog；Iceberg 回写；**Arrow Flight SQL（本阶段交付，不与阶段 0 同时提供）**；**Time Travel / Clone**；HBO；**沙箱 UDF（参考 arrow-udf-runtime）**。
6. **可选（对齐单机 MVP 里程碑 M9）**：Iceberg 只读，已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`。原计划因 `iceberg` 0.11.0 将 arrow/parquet 钉在 `^58.4`、与 DataFusion 55.2 的 arrow `^59.2` 冲突且 MSRV 为 1.95，在依赖对齐之前不进入阶段 0。后续是否换用官方库见 `docs/design/m9-iceberg-slice-1.md`。不直接依赖自维护的 iceberg-rust 分支。

## 关键风险

1. **优化器难度**：Cascades 优化器需要长期打磨。建议先用 DataFusion 规则优化器顶上，尽早建立 TPC-H / TPC-DS 回归基线。
2. **对 DataFusion 的耦合**：其 API 演进带来升级成本。建议在 Ferrolap 自己的逻辑计划和物理算子接口后封装一层；阶段 1 换成自研调度器时这层尤为关键。
3. **协议选择**：已决定先 MySQL、后加 PostgreSQL，协议层可插拔（Wei，2026-11-13）。后加 PostgreSQL 时仍有两套函数语义、类型映射和测试矩阵的成本，需要单独的兼容清单。
4. **兼容面巨大**：建议明确“首批兼容的函数与语法清单”。
5. **主键索引内存**：按每行（主键字节 + 9）× 1.5 估算，12 字节主键、1000 万行约 315 MB（`(12 + 9) x 10,000,000 x 1.5 = 315 (MB)`）。Ferrolap 阶段 1 起不做数据多副本，内存估算不乘副本系数。主键索引随 HSAP v1 在阶段 1 与主键表、行存点查一起交付；计算节点上主要是 serving 缓存，持久化仍在对象存储。
6. **存储格式与元数据增长**：Segment 格式一旦发布要长期兼容；快照式元数据会持续累积旧文件，必须设计快照过期与垃圾回收。
7. **HSAP 范围与分析性能**：行存、行列混存、点查服务、Binlog 是一整套能力。已决定（决策 2）：HSAP 改为正式交付，但不把生产行存推进阶段 0，以免拖慢对象存储 + 列存 MVP。阶段 1 交付点查、主键表以及按 PK 的 UPSERT / DELETE，阶段 2 再做行列混存；Binlog 等增强不挡 v1 / v2。分析查询仍走列存路径，点查不得把分析扫描拖成全表 filter。
8. **tokio 与 CPU 密集计算**：DataFusion 在 tokio 上跑 CPU 任务、靠协作式让出。Ferrolap 自研调度器需要明确的让出与公平策略（同步与异步任务分开、时间片），否则大查询会饿死点查和 IO。
9. **许可证**：Ferrolap 为 Apache-2.0；opendal 自 2024-01 起为 ASF 顶级项目。不得引入非 Apache-2.0 兼容许可（如 Elastic 2.0）的代码；移植任何代码需保留 NOTICE 与版权声明。

## 待确认事项

| 事项 | 现状 | 下一步 |
| --- | --- | --- |
| Kafka 客户端选型（Routine Load） | 已选 `rdkafka` 0.39.0（MIT），放在 `ferrolap-load` 的可选 feature `kafka` 后；Routine Load 阶段 1 落地，阶段 0 预留规则与接口 | 启用 SASL/SSL 等 feature 前按许可证清单复核系统库 |
| DelVector 位图库 | 已决定用 roaring 0.12.x（2026-11-13） | 已关闭 |
| OpenDAL 项目归属 | ASF 顶级项目，2024-01 起；可以依赖 | 已关闭 |
