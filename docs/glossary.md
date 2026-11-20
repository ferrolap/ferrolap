# Ferrolap 术语表（中英对照）

> **日期**：2026-11-13，Asia/Shanghai（UTC+8）
> **状态**：**已确认（术语冻结）**。规范名已由项目经理拍板，并由架构师冻结。
> **来源**：
> - 对比文档：`docs/architecture/olap-architecture-comparison.md`（下称「对比」；PR #1 合入 main 后由本批更新）。
> - 单机 MVP：`docs/design/phase1-standalone-mvp.md`（草案 v5，下称「MVP v5」）。术语以本表冻结表述为准。
> - 存储层：`docs/design/storage-layer.md`（r3.14）。PRD：`docs/prd/prd.md`。接入：`docs/design/data-ingestion.md`（r6.3）。测试计划：`docs/test/test-plan.md`。
> - 已取代的两方对比仅作历史用法对照，见 `docs/archive/doris-vs-starrocks.md`。
> **用法**：新文档与用户文档一律使用「推荐规范名」。引用外部系统时，先写对方原词，再在括号里给出 Ferrolap 对应词。

---

## 0. 文档显示名与代码标识符

文档里的规范中文名 / 英文名，与代码里的标识符**允许不同**，不必为了文档去改字段名或类型名。

- 本表用 **identifier** 列记录代码中的标识符（字段、类型、trait、配置键）。没有独立标识符的概念该列留「—」。
- 示例：文档写 **删除向量（DelVector）**，Manifest 文件条目上的字段仍是 `deletion_vector`，不要改名为 `del_vector` 或 `DelVector`。
- 用户文档使用规范显示名；设计文档在第一次出现时可写「删除向量（DelVector，字段 `deletion_vector`）」。

---

## 1. 必须先记住的映射：Fuse Segment ≠ Ferrolap Segment

**已冻结**（项目经理 2026-11-13；对比「项目经理补充决定」第 3 条；MVP v3 §5.2 / §10.1）：

> 层次是 **Snapshot → Manifest → 数据文件**。**Segment 只表示数据文件**。Databend Fuse 的 “Segment” 在 Ferrolap 称为 **Manifest**，与这里的 Segment 不是同一概念。

| 层级 | Ferrolap | identifier | Databend Fuse | StarRocks | Apache Iceberg | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| 表版本根 | **Snapshot**（快照） | `Snapshot` | Snapshot（类似 Git commit） | 表版本（version） | Snapshot | 不可变；读请求钉在某一 Snapshot 上，得到快照隔离 |
| 文件清单 + 汇总统计 | **Manifest** | `Manifest` | **Segment**（类似 Git tree，Block 集合 + 统计） | Rowset（逻辑上相当；不再作为 Ferrolap 物理目录） | Manifest | 可被多个 Snapshot 共享；一次提交通常新增一个 Manifest |
| 不可变列式数据文件 | **Segment** | `Segment`（v0 = Parquet） | **Block** | Segment | Data file | Segment **只**指数据文件。**写法已冻结**：每篇文档中 Segment 第一次出现时写「Segment（数据文件）」，后文只写 Segment，不加「数据文件」前缀。本表为权威来源 |
| 分布单位 | **bucket**（分桶） | `bucket_id` | — | Tablet | bucket 变换 / 分区 | 记在数据文件属性上，不对应目录。**不是** Tablet 的对外名字 |

阅读 Databend 资料时必须换算：**Fuse Segment → Ferrolap Manifest；Fuse Block → Ferrolap Segment**。两套「Segment」同名不同物，是本项目最容易写错的术语。

---

## 2. 核心术语表

「—」表示文档未给出对等物，不是该系统没有这一概念。

### 2.1 存储与元数据

| 推荐规范名（中 / 英） | identifier | 含义 | Doris | StarRocks | Databend | 其他 | 说明 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 快照 / **Snapshot** | `Snapshot` | 某一表版本的不可变清单根 | 无直接同名 | 表版本 | Snapshot | Iceberg Snapshot；Snowflake 表版本 | 已冻结 |
| **Manifest** | `Manifest` | 一次提交（或后续 Compaction）产生的文件清单 + 文件级统计 | — | Rowset（逻辑相当） | Fuse **Segment** | Iceberg Manifest | 已冻结。Fuse 的 Segment ≠ 本列 |
| **Segment** | `Segment` | 不可变列式数据文件。v0 = Parquet，v1 为阶段 2 自研 | Segment 文件 | Segment | Fuse **Block** | ClickHouse part；Snowflake micro-partition | 已冻结：只表示数据文件 |
| 表头指针 / **table head** | `table_head` | `MetaStore` 中 `table_head[table_id] = { version, snapshot_path }`，唯一可变状态 | 表元数据 | 表版本指针 | 表当前 Snapshot 指针 | Iceberg catalog 指针 | 提交在带 `Expect` 的同一批写入里完成比较与更新 |
| 分桶 / **bucket** | `bucket_id` | `DISTRIBUTED BY HASH(cols) BUCKETS n` 的一个桶；写入按 bucket 切文件 | 分桶 / Tablet | Tablet | — | Hologres Shard（仅转述时使用）；Iceberg bucket 变换 | **已冻结**为分布单位。Shard **不是**产品术语 |
| **Tablet** | —（内部逻辑视图，无独立目录或 ID） | **某个 bucket 在当前 Snapshot 中的全部 Segment**。这是逻辑视图，**不对用户暴露** | Tablet | Tablet | — | — | 用词以 MVP v3 §5.2 为准；只在对照 StarRocks 或描述阶段 1 调度时使用。用户文档只写 bucket（分桶） |
| **Rowset** | — | **不作为 Ferrolap 产品术语** | — | Rowset | — | — | 只在对照 StarRocks 时出现；语义由「一次提交的 Manifest」承担 |
| 删除向量 / **DelVector** | `deletion_vector` | 标记某 Segment 中已删行号的压缩位图（roaring 0.12.x，阶段 2） | MOW 删除/合并（未用此名） | DelVector | — | Hologres delete map | **文档显示名**为「删除向量（DelVector）」；**代码字段**保持 `deletion_vector`，不要改名 |
| 元数据存储 / **MetaStore** | `MetaStore`、`write_batch`、`Expect` | 元数据 trait：`get` / `list` / `next_id`，以及**一次带 `Expect` 前置条件的批量写**。CAS 比较发生在这次写入内部，不是「先 batch、再单独 CAS」 | FE 元数据（BDB JE）；存算分离 MetaService + FoundationDB | FE 元数据（BDB JE + Raft） | databend-meta（openraft） | Snowflake 事务型 KV | 产品名用 MetaStore。原来单独的 `compare_and_swap` 在 v3 中变成 `write_batch` 里的一个 `Expect` 项；提交时同一批次内同时比较并更新表头、写 txn 与 label |
| 内部目录 / **internal catalog** | catalog 对象 | `catalog → Database → Table`，单调数字 ID | 内部 catalog | 内部 catalog | catalog | — | 与外部 Catalog 区分 |
| 外部 Catalog / **external Catalog** | — | 湖仓外表与多源联邦 | Connector 三级 | Catalog / Unified Catalog | iceberg 等 | — | 阶段 0 不做（Iceberg 只读为可选 M9） |

### 2.2 架构与节点（已冻结）

| 推荐规范名（中 / 英） | identifier | 含义 | Doris | StarRocks | Databend | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| 元数据节点 / **Metadata Node** | 按配置启动的角色（与计算可同二进制） | 解析、优化、元数据（阶段 1 起为 openraft 服务） | FE | FE | Meta 服务 | **已冻结**。用户与新设计文不要默认写 FE，对照列除外 |
| 计算节点 / **Compute Node** | 同上 | 尽量无状态的执行与缓存 | BE；计算组内 BE | 存算一体 BE / 存算分离 CN | 无状态 Query 节点 | **已冻结**。不用 CN 作 Ferrolap 产品名 |
| 存算分离 / **shared-data** | — | 对象存储上的不可变文件 + 元数据快照 + 无状态计算 | 3.0 起可选 | 3.0 起 | 跑在 S3 上 | 接口从第一天按对象存储语义设计 |

### 2.3 执行、优化与查询

| 推荐规范名（中 / 英） | identifier | 含义 | 说明 |
| --- | --- | --- | --- |
| Processor 图 / **Processor graph** | 阶段 1：`ferrolap-exec` | `event()` 返回 NeedData / NeedConsume / Sync / Async / Finished | 不要写成 Pipeline 引擎（那是 Doris/SR） |
| 时间片 / **time slice** | 默认 100ms | Processor 用满后让出 | 叠加在 Processor 图上 |
| 查询执行器 / **QueryExecutor** | `QueryExecutor`、`DataFusionExecutor` | MVP 用 DataFusion；阶段 1 增加 `ProcessorExecutor` | |
| Cascades CBO / **DPhyp** | — | 阶段 2 自研优化器与 Join 顺序 | 保留英文算法名 |
| 写入期统计 / **write-time statistics** | Manifest / Snapshot 中的统计字段 | 写入时维护 min/max/NDV 等 | MVP 已记 min/max/null_count，预留 NDV 草图 |

### 2.4 资源隔离三层（已冻结，含阶段）

| 推荐规范名 | identifier | 层级 | 阶段 | 借鉴 | 不要写成 |
| --- | --- | --- | --- | --- | --- |
| **Scheduling Group**（调度组） | `SchedulingGroupId`；MVP 仅 `default` / `background` | 进程内公平调度 | **阶段 1**（MVP 只预留 ID 与后台组） | Hologres HOS | Resource Group / Workload Group |
| **Resource Group**（资源组） | 阶段 3 再定具体类型名 | 进程内配额：独占核、权重、内存池、大查询限制、Classifier | **阶段 3** | StarRocks Resource Group；可补 Doris 的 IO 限速与排队 | Workload Group（这是 Doris 的名字） |
| **Compute Group**（计算组） | 阶段 3 再定 | 进程间 / 集群级，共享数据、独立扩缩 | **阶段 3**（存算分离之后） | Snowflake 虚拟仓库 + Hologres 计算组 | Resource Group |

Doris **Workload Group** 只在对照时使用，不是 Ferrolap 产品名。

### 2.5 数据模型、导入与协议

| 推荐规范名（中 / 英） | identifier | 含义 | 说明 |
| --- | --- | --- | --- |
| 明细模型 / **Duplicate** | `DUP_KEYS`、`DUPLICATE KEY` | 阶段 0 唯一表模型 | |
| 聚合模型 / **Aggregate** | `AGGREGATE KEY` | 阶段 1 | MVP 中为 Unsupported |
| 主键模型 / **Primary Key** | `PRIMARY KEY` | 阶段 1 作为 HSAP v1 交付主键表、点查与按 PK 的 UPSERT / DELETE。阶段 0 必须明确报错，不能静默当 Duplicate。列存 DelVector 在阶段 2 | 不提供 Merge-on-Read Unique。阶段 1 用行存墓碑，或同一 Snapshot 内主键最新一行（存储 r3.14） |
| Stream Load | `PUT /api/{db}/{table}/_stream_load` | HTTP 导入，默认端口 8030 | 一次 Load = 一次快照提交 |
| `FILES()` 表函数 | `FILES()` | 阶段 0 只读本地白名单路径 | |
| `COPY INTO` / **Stage** | — | 先入 Stage 再装载 | **阶段 2**，不要写进阶段 0 快速开始 |
| 服务端攒批 / **server-side batching** | — | 高频小写入在服务端合并 | 阶段 1；对照时再提 Group Commit |
| MySQL 协议 | 端口 `mysql.port`，默认 9030 | 阶段 0 接入 | `server_version` 默认 `8.0.33-ferrolap` |
| PostgreSQL 协议 | 阶段 3 前后，视需求 | 协议层从第一天可插拔 | |
| Arrow Flight SQL | 阶段 4 | 大结果集通道 | **已关闭的 P8**：不与阶段 0 同时提供 |
| Dynamic Table / SPJG | 阶段 4 | 刷新用 Dynamic Table，改写以 Doris SPJG 为规格 | 二者不要互相替代 |
| `ferrolapd` | 二进制名 | 单机及之后按角色启动的服务进程 | |
| 对象存储优先 | `object_store` 0.13.x（阶段 0） | 整对象写、按范围读；本地盘只是一种后端 | **P1 已关闭**。opendal 为后续选项 |
| HSAP | `EngineKind::Row` / `Hybrid`、`point_lookup` | **必做。** 阶段 0 把 `point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 定为可测试的正式接口；未实现的 PK/UNIQUE 写入必须报错，不交付生产行存。阶段 1 交付 HSAP v1（行存 + Unique/PK + 点查 + 按 PK 的 UPSERT/DELETE）。阶段 2 交付行列混存 | 已冻结。对照对比决策 2、MVP v5 Q2、PRD D2 / §4.8、存储 r3.14 D2、接入 D5、测试计划 §1.5。此前草案的 `FormatKind` 已更名为 `EngineKind`（存储 r3.14 §3.7），不保留两套枚举 |

---

## 3. 文档中的不一致用法（含出处与建议）

介绍第三方系统时使用对方原词（例如「Fuse 的 Segment」）不算错误，但须同时给出换算。

| # | 概念 | 不同写法 | 出处 | 建议 |
| --- | --- | --- | --- | --- |
| 1 | 中间层清单 | 现行文称 Manifest；Fuse 原称 Segment；两方对比只有 Tablet→Rowset→Segment | 对比、MVP v3 §5.2、两方 §5 | 写 Ferrolap 一律 Manifest。两方对比已迁入 `docs/archive/`，不再当现行规格 |
| 2 | 数据文件 | 「数据文件（Segment）」「Segment v0/v1」「Parquet 数据文件」「Fuse Block」 | 对比 §5、路线图；MVP v3 §5.2 | 规范名是 Segment，且只表示数据文件。每篇文档首次出现写「Segment（数据文件）」，后文只写 Segment（已确认，见 §5） |
| 3 | 分布单位 | 历史文稿中的 Tablet、Shard、分桶混用 | 对比阶段 2 路线图在 `9fd129c` 仍写「每 Shard 单写者」；较早的 MVP 把 Tablet 与 bucket 并列 | **已冻结**：产品术语只用 bucket（分桶）。Shard 不是产品术语（转述 Hologres 除外）。对比文档的 Ferrolap 用语已改为 bucket（转述 Hologres 的 Shard 保留） |
| 4 | 节点角色 | 历史文稿中的 FE / BE / CN | 对比对照表；两方全文 | **已冻结**：元数据节点、计算节点。对照列可保留 FE/BE |
| 5 | 资源隔离 | Workload Group、虚拟仓库与三层混称 | 两方 §15；对比 §15 | **已冻结**为 §2.4 三层 |
| 6 | 执行引擎 | Pipeline / PipelineX / PipelineDriver | 两方 §4 已过时 | 新文用 Processor 图 |
| 7 | 元数据组件 | MetaService、单独 `compare_and_swap` | Doris MetaService 是另一回事；MVP 较早草案写过独立 CAS | Ferrolap 接口名 MetaStore。提交是**一次带 `Expect` 前置条件的批量写**，CAS 比较发生在该次写入内部。禁止用 MetaService 指自己 |
| 8 | P1 / P4 / P8 | 本表上一版曾把 MVP §10.2 仍标「待确认」当作不一致 | PR #1 head `9fd129c` 的 MVP v2 与 MVP v3 均已将三项移入 **§10.1 已决策** | **已解决，不再待确认。** P1 = 阶段 0 用 object_store 0.13；P4 = TPC-H / SSB / ClickBench 查询文本不入库；P8 = Flight SQL 在阶段 4 |
| 9 | 物化视图 | 异步 MV、MTMV、Dynamic Table、SPJG | 对比 §9；MVP §5.6 | 刷新写 Dynamic Table，改写写 SPJG |
| 10 | 高频写入 | Group Commit、异步插入、服务端攒批 | 对比 §7 | 产品名「服务端攒批」 |

两方对比（已取代，见 `docs/archive/doris-vs-starrocks.md`）中还有过时结论（执行以 Doris 为主、阶段 0 用 opendal、Iceberg 进阶段 0、Flight SQL 与 MySQL 同时提供等）。引用时只当作历史。

---

## 4. 推荐写法（短例）

**正确：**

> Ferrolap 的表元数据是 Snapshot → Manifest → Segment（数据文件）。这相当于 Databend Fuse 的 Snapshot → Segment → Block。后文只称 Segment。分布单位是 bucket（分桶）。Tablet 是内部逻辑视图，指某个 bucket 在当前 Snapshot 中的全部 Segment，不对用户暴露。删除向量（DelVector）在代码里对应字段 `deletion_vector`。提交经 MetaStore 一次带 `Expect` 前置条件的批量写完成，CAS 比较发生在这次写入内部。

**错误：**

> 我们采用 Fuse 的 Snapshot → Segment → Block 分层，再按 StarRocks 做成 Tablet → Rowset → Segment，由 FE 调用 BE 上的 Pipeline 执行，并用单独的 CAS 接口提交。

---

## 5. 已确认与仍开放的项

### 已确认（2026-11-13，项目经理 + 架构师）

1. 节点角色规范名为 **元数据节点 / Metadata Node**、**计算节点 / Compute Node**。
2. 分布单位统一为 **bucket（分桶）**。**Shard 不是产品术语**（转述 Hologres 时除外）。
3. 资源隔离三层命名及其阶段已冻结：调度组 Scheduling Group（阶段 1）、资源组 Resource Group（阶段 3）、计算组 Compute Group（阶段 3）。
4. 存储层次已冻结：Snapshot → Manifest → Segment；Segment 只表示数据文件，不同于 Fuse 的 Segment。**写法**：每篇文档中 Segment 第一次出现时写「Segment（数据文件）」，后文只写 Segment，不加「数据文件」前缀。以本术语表为准。
5. Tablet 采用 MVP v3 的表述：指「某个 bucket 在当前 Snapshot 中的全部 Segment」，是逻辑视图，不对用户暴露。
6. P1 / P4 / P8 已关闭（MVP §10.1）。
7. 文档显示名与代码标识符可以不同；代码标识符记在 identifier 列，不要求为文档而改字段名。

### 仍开放

当前没有未决的术语问题。对比文档的 Ferrolap 用语以本表与 `docs/architecture/olap-architecture-comparison.md` 为准。
