# Ferrolap 术语表（中英对照）

> **日期**：2026-11-13，Asia/Shanghai（UTC+8）；2026-12-26 修订状态与补充术语
> **状态**：**已确认（术语冻结）**。规范名已由项目经理拍板，并由架构师冻结。
> **来源**：
> - 架构决策：`docs/architecture/architecture-decisions.md`（下称「架构决策」）。
> - 单机 MVP：`docs/design/phase1-standalone-mvp.md`（草案 v5，下称「MVP v5」）。术语以本表冻结表述为准。
> - 存储层：`docs/design/storage-layer.md`（r3.30）。PRD：`docs/prd/prd.md`。接入：`docs/design/data-ingestion.md`（r6.9）。测试计划：`docs/test/test-plan.md`。
> **用法**：新文档与用户文档一律使用「推荐规范名」。

---

## 0. 文档显示名与代码标识符

文档里的规范中文名 / 英文名，与代码里的标识符**允许不同**，不必为了文档去改字段名或类型名。

- 本表用 **identifier** 列记录代码中的标识符（字段、类型、trait、配置键）。没有独立标识符的概念该列留「—」。
- 示例：文档写 **删除向量（DelVector）**，Manifest 文件条目上的字段仍是 `deletion_vector`，不要改名为 `del_vector` 或 `DelVector`。
- 用户文档使用规范显示名；设计文档在第一次出现时可写「删除向量（DelVector，字段 `deletion_vector`）」。

---

## 1. 存储层次：Snapshot → Manifest → Segment

**已冻结**（项目经理 2026-11-13；架构决策「项目经理补充决定」第 3 条；MVP v3 §5.2 / §10.1）：

> 层次是 **Snapshot → Manifest → 数据文件**。**Segment 只表示数据文件**，文件清单这一层称为 **Manifest**。

| 层级 | Ferrolap | identifier | 说明 |
| --- | --- | --- | --- |
| 表版本根 | **Snapshot**（快照） | `Snapshot` | 不可变；读请求钉在某一 Snapshot 上，得到快照隔离 |
| 文件清单 + 汇总统计 | **Manifest** | `Manifest` | 可被多个 Snapshot 共享；一次提交通常新增一个 Manifest |
| 不可变列式数据文件 | **Segment** | `Segment`（v0 = Parquet） | Segment **只**指数据文件。**写法已冻结**：每篇文档中 Segment 第一次出现时写「Segment（数据文件）」，后文只写 Segment，不加「数据文件」前缀。本表为权威来源 |
| 分布单位 | **bucket**（分桶） | `bucket_id` | 记在数据文件属性上，不对应目录。**不是** Tablet 的对外名字 |

---

## 2. 核心术语表

### 2.1 存储与元数据

| 推荐规范名（中 / 英） | identifier | 含义 | 说明 |
| --- | --- | --- | --- |
| 快照 / **Snapshot** | `Snapshot` | 某一表版本的不可变清单根 | 已冻结 |
| **Manifest** | `Manifest` | 一次提交（或后续 Compaction）产生的文件清单 + 文件级统计 | 已冻结。不要称为 Segment |
| **Segment** | `Segment` | 不可变列式数据文件。v0 = Parquet，v1 为阶段 2 自研 | 已冻结：只表示数据文件 |
| 表头指针 / **table head** | `table_head` | `MetaStore` 中 `table_head[table_id] = { version, snapshot_path }`，唯一可变状态 | 提交在带 `Expect` 的同一批写入里完成比较与更新 |
| 分桶 / **bucket** | `bucket_id` | `DISTRIBUTED BY HASH(cols) BUCKETS n` 的一个桶；写入按 bucket 切文件 | **已冻结**为分布单位。Shard **不是**产品术语 |
| **Tablet** | —（内部逻辑视图，无独立目录或 ID） | **某个 bucket 在当前 Snapshot 中的全部 Segment**。这是逻辑视图，**不对用户暴露** | 用词以 MVP v3 §5.2 为准；只在描述阶段 1 调度时使用。用户文档只写 bucket（分桶） |
| **Rowset** | — | **不作为 Ferrolap 产品术语** | 语义由「一次提交的 Manifest」承担 |
| 删除向量 / **DelVector** | `deletion_vector` | 标记某 Segment 中已删行号的压缩位图（roaring 0.12.x，阶段 2） | **文档显示名**为「删除向量（DelVector）」；**代码字段**保持 `deletion_vector`，不要改名 |
| 元数据存储 / **MetaStore** | `MetaStore`、`write_batch`、`Expect` | 元数据 trait：`get` / `list` / `next_id`，以及**一次带 `Expect` 前置条件的批量写**。CAS 比较发生在这次写入内部，不是「先 batch、再单独 CAS」 | 产品名用 MetaStore。原来单独的 `compare_and_swap` 在 v3 中变成 `write_batch` 里的一个 `Expect` 项；提交时同一批次内同时比较并更新表头、写 txn 与 label |
| 内部目录 / **internal catalog** | catalog 对象 | `catalog → Database → Table`，单调数字 ID | 与外部 Catalog 区分 |
| 外部 Catalog / **external Catalog** | — | 湖仓外表与多源联邦 | Iceberg 只读外部目录在 main 上已合入，尚未发布（M9） |

### 2.2 架构与节点（已冻结）

| 推荐规范名（中 / 英） | identifier | 含义 | 说明 |
| --- | --- | --- | --- |
| 元数据节点 / **Metadata Node** | 按配置启动的角色（与计算可同二进制） | 解析、优化、元数据（阶段 1 起为 openraft 服务） | **已冻结**。用户与新设计文不要写 FE |
| 计算节点 / **Compute Node** | 同上 | 尽量无状态的执行与缓存 | **已冻结**。不用 BE / CN 作 Ferrolap 产品名 |
| 存算分离 / **shared-data** | — | 对象存储上的不可变文件 + 元数据快照 + 无状态计算 | 接口从第一天按对象存储语义设计 |

### 2.3 执行、优化与查询

| 推荐规范名（中 / 英） | identifier | 含义 | 说明 |
| --- | --- | --- | --- |
| Processor 图 / **Processor graph** | 阶段 1：`ferrolap-exec` | `event()` 返回 NeedData / NeedConsume / Sync / Async / Finished | 不要写成 Pipeline 引擎 |
| 时间片 / **time slice** | 默认 100ms | Processor 用满后让出 | 叠加在 Processor 图上 |
| 查询执行器 / **QueryExecutor** | `QueryExecutor`、`DataFusionExecutor` | MVP 用 DataFusion；阶段 1 增加 `ProcessorExecutor` | |
| Cascades CBO / **DPhyp** | — | 阶段 2 自研优化器与 Join 顺序 | 保留英文算法名 |
| 写入期统计 / **write-time statistics** | Manifest / Snapshot 中的统计字段 | 写入时维护 min/max/NDV 等 | MVP 已记 min/max/null_count，预留 NDV 草图 |

### 2.4 资源隔离三层（已冻结，含阶段）

| 推荐规范名 | identifier | 层级 | 阶段 | 不要写成 |
| --- | --- | --- | --- | --- |
| **Scheduling Group**（调度组） | `SchedulingGroupId`；MVP 仅 `default` / `background` | 进程内公平调度 | **阶段 1**（MVP 只预留 ID 与后台组） | Resource Group / Workload Group |
| **Resource Group**（资源组） | 阶段 3 再定具体类型名 | 进程内配额：独占核、权重、内存池、大查询限制、Classifier | **阶段 3** | Workload Group |
| **Compute Group**（计算组） | 阶段 3 再定 | 进程间 / 集群级，共享数据、独立扩缩 | **阶段 3**（存算分离之后） | Resource Group |

**Workload Group** 不是 Ferrolap 产品名。

### 2.5 数据模型、导入与协议

| 推荐规范名（中 / 英） | identifier | 含义 | 说明 |
| --- | --- | --- | --- |
| 明细模型 / **Duplicate** | `DUP_KEYS`、`DUPLICATE KEY` | 保留写入的每一行，相同的行不合并、不去重。明细列存表可以读写 | |
| 聚合模型 / **Aggregate** | `AGGREGATE KEY` | 阶段 1 | MVP 中为 Unsupported |
| 主键模型 / **Primary Key** | `PRIMARY KEY` | 按主键标识一行。行存主键表（`orientation=row`，默认方向）的写入、查询、按主键的 `UPDATE` / `DELETE` 在 main 上已合入，尚未发布（#198、#200）。列存主键表的读写仍拒绝。列存 DelVector 在阶段 2 | 不提供 Merge-on-Read Unique。行存用墓碑标记删除（存储 r3.30） |
| 唯一键模型 / **Unique Key** | `UNIQUE KEY` | 与主键模型映射到同一套主键实现。行存唯一键表默认 `orientation=row`，读写在 main 上已合入，尚未发布（#198、#200） | 用户文档写「唯一键」 |
| 行存 / **row store** | `orientation=row`、`ferrolap-storage-row` | 按行组织的存储方向。主键 / 唯一键表默认使用行存 | 用户文档写「行存」 |
| `REPLACE INTO` | `REPLACE INTO` | 在主键 / 唯一键行表上按主键插入或整行覆盖。`REPLACE INTO ... VALUES` 在 main 上已合入，尚未发布（#248）；`REPLACE INTO ... SELECT` 不支持 | |
| Stream Load | `PUT /api/{db}/{table}/_stream_load` | HTTP 导入，默认端口 8030 | 一次 Load = 一次快照提交 |
| `columns` 请求头 | `columns` | Stream Load 的列名映射，以及 `目标列 = 表达式` 的表达式映射。表达式映射在 main 上已合入，尚未发布（#254） | |
| `where` 请求头 | `where` | Stream Load 按表达式过滤行。不满足条件的行计入 `NumberUnselectedRows`。在 main 上已合入，尚未发布（#254） | |
| `FILES()` 表函数 | `FILES()` | 读取 `storage.files_allowed_dirs` 白名单内的一个本地文件。支持 CSV、Parquet、JSON、NDJSON；JSON / NDJSON 在 main 上已合入，尚未发布（#233） | |
| `COPY INTO` / **Stage** | — | 先入 Stage 再装载 | **阶段 2**，不要写进阶段 0 快速开始 |
| 服务端攒批 / **server-side batching** | — | 高频小写入在服务端合并 | 阶段 1；不用 Group Commit 作产品名 |
| MySQL 协议 | 端口 `mysql.port`，默认 9030 | 阶段 0 接入 | `server_version` 默认 `8.0.33-ferrolap` |
| PostgreSQL 协议 | 阶段 3 前后，视需求 | 协议层从第一天可插拔 | |
| Arrow Flight SQL | 阶段 4 | 大结果集通道 | **已关闭的 P8**：不与阶段 0 同时提供 |
| Dynamic Table / SPJG | 阶段 4 | 刷新用 Dynamic Table，改写以 SPJG 能力清单为规格 | 二者不要互相替代 |
| `ferrolapd` | 二进制名 | 单机及之后按角色启动的服务进程 | |
| 对象存储优先 | `object_store` 0.13.x（阶段 0） | 整对象写、按范围读；本地盘只是一种后端 | **P1 已关闭**。opendal 为后续选项 |
| HSAP | `EngineKind::Row` / `Hybrid`、`point_lookup` | **必做。** 阶段 0 把 `point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 定为可测试的正式接口；阶段 0 不交付生产行存。阶段 1 的 HSAP v1 中，行存主键 / 唯一键表的写入、点查与按主键的 `UPDATE` / `DELETE` 在 main 上已合入，尚未发布。阶段 2 交付行列混存 | 已冻结。对照架构决策 2、MVP v5 Q2、PRD D2 / §4.8、存储 r3.15 D2、接入 D5、测试计划 §1.5。此前草案的 `FormatKind` 已更名为 `EngineKind`（存储 r3.15 §3.7），不保留两套枚举 |

---

## 3. 文档中的不一致用法（含出处与建议）

| # | 概念 | 不同写法 | 出处 | 建议 |
| --- | --- | --- | --- | --- |
| 1 | 中间层清单 | 现行文称 Manifest；早期文稿写作 Tablet→Rowset→Segment | 架构决策、MVP v3 §5.2 | 写 Ferrolap 一律 Manifest |
| 2 | 数据文件 | 「数据文件（Segment）」「Segment v0/v1」「Parquet 数据文件」 | 架构决策 §5、路线图；MVP v3 §5.2 | 规范名是 Segment，且只表示数据文件。每篇文档首次出现写「Segment（数据文件）」，后文只写 Segment（已确认，见 §5） |
| 3 | 分布单位 | 历史文稿中的 Tablet、Shard、分桶混用 | 架构决策阶段 2 路线图在 `9fd129c` 仍写「每 Shard 单写者」；较早的 MVP 把 Tablet 与 bucket 并列 | **已冻结**：产品术语只用 bucket（分桶）。Shard 不是产品术语。架构决策中的用语已改为 bucket |
| 4 | 节点角色 | 历史文稿中的 FE / BE / CN | 早期文稿 | **已冻结**：元数据节点、计算节点 |
| 5 | 资源隔离 | Workload Group、虚拟仓库与三层混称 | 架构决策 §15 | **已冻结**为 §2.4 三层 |
| 6 | 执行引擎 | Pipeline 引擎等旧称 | 早期文稿，已过时 | 新文用 Processor 图 |
| 7 | 元数据组件 | MetaService、单独 `compare_and_swap` | MVP 较早草案写过独立 CAS | Ferrolap 接口名 MetaStore。提交是**一次带 `Expect` 前置条件的批量写**，CAS 比较发生在该次写入内部。禁止用 MetaService 指自己 |
| 8 | P1 / P4 / P8 | 本表上一版曾把 MVP §10.2 仍标「待确认」当作不一致 | PR #1 head `9fd129c` 的 MVP v2 与 MVP v3 均已将三项移入 **§10.1 已决策** | **已解决，不再待确认。** P1 = 阶段 0 用 object_store 0.13；P4 = TPC-H / SSB / ClickBench 查询文本不入库；P8 = Flight SQL 在阶段 4 |
| 9 | 物化视图 | 异步 MV、MTMV、Dynamic Table、SPJG | 架构决策 §9；MVP §5.6 | 刷新写 Dynamic Table，改写写 SPJG |
| 10 | 高频写入 | Group Commit、异步插入、服务端攒批 | 架构决策 §7 | 产品名「服务端攒批」 |

---

## 4. 推荐写法（短例）

**正确：**

> Ferrolap 的表元数据是 Snapshot → Manifest → Segment（数据文件）。后文只称 Segment。分布单位是 bucket（分桶）。Tablet 是内部逻辑视图，指某个 bucket 在当前 Snapshot 中的全部 Segment，不对用户暴露。删除向量（DelVector）在代码里对应字段 `deletion_vector`。提交经 MetaStore 一次带 `Expect` 前置条件的批量写完成，CAS 比较发生在这次写入内部。

**错误：**

> 我们采用 Snapshot → Segment → Block 分层，再做成 Tablet → Rowset → Segment，由 FE 调用 BE 上的 Pipeline 执行，并用单独的 CAS 接口提交。

---

## 5. 已确认与仍开放的项

### 已确认（2026-11-13，项目经理 + 架构师）

1. 节点角色规范名为 **元数据节点 / Metadata Node**、**计算节点 / Compute Node**。
2. 分布单位统一为 **bucket（分桶）**。**Shard 不是产品术语**。
3. 资源隔离三层命名及其阶段已冻结：调度组 Scheduling Group（阶段 1）、资源组 Resource Group（阶段 3）、计算组 Compute Group（阶段 3）。
4. 存储层次已冻结：Snapshot → Manifest → Segment；Segment 只表示数据文件，文件清单称 Manifest。**写法**：每篇文档中 Segment 第一次出现时写「Segment（数据文件）」，后文只写 Segment，不加「数据文件」前缀。以本术语表为准。
5. Tablet 采用 MVP v3 的表述：指「某个 bucket 在当前 Snapshot 中的全部 Segment」，是逻辑视图，不对用户暴露。
6. P1 / P4 / P8 已关闭（MVP §10.1）。
7. 文档显示名与代码标识符可以不同；代码标识符记在 identifier 列，不要求为文档而改字段名。

### 仍开放

当前没有未决的术语问题。Ferrolap 用语以本表与 `docs/architecture/architecture-decisions.md` 为准。
