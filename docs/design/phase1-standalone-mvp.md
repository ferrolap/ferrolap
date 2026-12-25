# Ferrolap 第一阶段技术方案：单机 MVP

> **状态**：草案 v5（Draft）。以已合入的 main（`4a2d2bb`）为基准，合入 v3 及此后已确认的全部改动（存储设计 r3.15、数据接入 r6.4、查询引擎决策 D1–D15、性能基准 4 处修订、阶段 1 共享数据路线）。HSAP 已改为正式交付（项目经理 2026-11-13 拍板排期，含阶段 1 按 PK 的 UPSERT / DELETE）；Routine Load 保持阶段 1。保留 `txn_timeout` / `stream_load_max_timeout`（均 30m）和启动检查。
> **日期**：2026-11-13（2026-11-20 修订：决策 A，见下；2026-11-27 修订：§6.7 DataFusion 配置 SET，见下；2026-11-27 再修订：M5 协议定案，见下）
> **修订（2026-11-20）**：按架构师决策 A（MetaStore 值用 `format_version = 1` 首字段的紧凑 JSON，决策记录 `docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`），§5.3 的 `TableHead` 加 `format_version`（表状态仍是 `{version, snapshot_path, data_epoch}`），`TableReader::point_lookup` 改为 `Option<&dyn PointLookup>`，`CommitResult` 加 `table`；配套文档引用统一为存储 r3.13、元数据 r2.6、数据接入 r6.2。随后配套文档同步到存储 r3.14、元数据 r2.7、数据接入 r6.3（M1 待决项结论：建表顺序、`bucket_scheme_version`、`ScanRequest`；§6.6 错误映射表新增 `InvalidArgument`），本文接口代码无其他变化。
> **修订（2026-11-20）**：按架构师决定，§5.6 同步表前缀规则，§6.6 补充 label 重复的 MySQL 错误映射。
> **修订（2026-11-27）**：按架构师裁定（不放行 DataFusion 配置 `SET`），§6.7 写清公开 `SET` 只覆盖 MySQL 系统变量与客户端探测；变量名以 `datafusion.` 开头的语句返回 `Unsupported`（1235 / 42000），不得走「未知 `SET` 接受并 warning」。
> **修订（2026-11-27）**：按架构师 M5 协议定案回写 §6、§7.3、§10：`server_version` 默认 `8.0.33-ferrolap`；空密码策略收紧为任一账户；授权激活 opensrv-mysql；总是 `CLIENT_DEPRECATE_EOF`；P4/P5/P6/P7 切割与已知差异见 [M5 协议定案](decisions/2026-11-27-m5-protocol.md)。不重开 DataFusion 配置 `SET` 裁定。Q-T13 保持开放。
> **修订（2026-12-11）**：按架构师 #143 ErrorURL 裁定（决策记录 `docs/design/decisions/2026-12-11-stream-load-errorurl.md`，数据接入设计 r6.7），§7.2 的错误日志说明改为指向数据接入设计 §8.5；§7.3 示例配置删去未被读取的 `http.load_error_log_max_size`、`http.load_error_log_retention`，错误明细的上限与保留期均为常量（见数据接入设计 §8.5）。
> **许可证**：Apache-2.0
> **上游文档**：[Ferrolap 架构决策与路线图](../architecture/architecture-decisions.md)（主参考）。本文的“单机 MVP”即架构决策文档路线图中的“阶段 0”。
> **仓库现状**（2026-11-13）：仓库里已有 `README.md`、`LICENSE`（Apache-2.0）、`NOTICE`，以及 `docs/` 下的文档，没有代码。第 3 节的 workspace 布局按“在这些已有文件旁新增 `crates/` 等目录”设计。
>
> **配套文档**：《存储层详细设计》r3.15（`docs/design/storage-layer.md`；O1–O10 已冻结，见其 §9.6）；《数据接入详细设计》（`docs/design/data-ingestion.md`；CommitExtras、导入内存三层配置与 crate 依赖方向以本文已决策为准）；《查询引擎详细设计》（`docs/design/query-engine.md`）；《基准测试方案》（`docs/test/benchmarks.md`）；《分布式元数据设计》（`docs/design/metadata.md`，阶段 1）；《Ferrolap 术语表》（`docs/glossary.md`）。本文 §5 的接口代码以存储设计 r3.15 §3.4 为准；与查询的扫描接口以 r3.15 §9.6 为准。两文不一致时，存储细节以存储设计为准，范围、里程碑和已决策项以本文为准。
>
> 文中依赖版本均于 2026-11-13 在 crates.io 核实。标“建议”的内容为判断，已决策事项见 [§10.1](#101-已决策)。

## 实现状态核对（截至 `origin/main` `c059368`，2026-12-26）

本节按 `origin/main` `c059368` 的代码与合入记录核对本文所述能力的当前状态。下文正文保留各版草案的原有表述与决策，不因本节改变。暂缓项以 `docs/process/project-conventions.md` §10.1 为准。

### 阶段 0 里程碑

| 里程碑 | 当前状态 |
| --- | --- |
| M0–M8 | 已完成并有验收记录（`docs/test/` 下的各里程碑验收记录）。M4-01 已按 #100 裁定改为通过（#126，`a20424a`）。#101、#121 所需的正式机型复测暂缓 |
| M9（可选）Iceberg 只读 | 已以自研读取路径落地，未直接依赖 `iceberg` / `iceberg-datafusion` crate：M9-1A #197、M9-1B #199（引入 `apache-avro =0.23.0`），其后 M9-2A 至 M9-8A 陆续合入，再往后 M9-9A #279（`6ad7fac`：REST `/v1/config` 前缀发现、`decimal` / `fixed` 映射、`$partitions` 与元数据表 `DESC`） main 上已合入，尚未发布；pyiceberg 互通测试 #283、`decimal` 分区值修复 #293 也已合入。详见 `docs/design/m9-iceberg-slice-1.md` 至 `m9-iceberg-slice-9.md` |

**M9 依赖方式**：M9 采用自研读取路径（`crates/ferrolap-query/src/iceberg/`），Iceberg 读取本身只新增了 `apache-avro =0.23.0`（M9-1B #199），M9-8A（#249）另为外部目录 REST 与 S3 的 HTTPS 新增 `hyper-rustls =0.27.11`、`rustls =0.23.49`、`webpki-roots =1.0.12` 三个 TLS 依赖，以及仅用于测试的 `tokio-rustls =0.26.6`；正文 §4.2 依赖表与 §9 里程碑表已按此改写，自研原因与后续是否换用官方库见 `docs/design/m9-iceberg-slice-1.md`。

### 阶段 1 能力

| 能力 | 当前状态 |
| --- | --- |
| HSAP v1 行存：`ferrolap-storage-row`、主键 / 唯一键表、点查 | 已完成：S1-A #196、S1-B #198、S1-AB #200 |
| 按 PK 的 `UPDATE` / `DELETE` | 已完成：#198。`UPDATE` 要求 `SET` 列出全部非主键列 |
| 按 PK 的真 UPSERT（`REPLACE INTO`） | 已完成：S1-E9 #248（`0f03680`），同时补齐残余谓词、复合主键 `=` + `IN` 点查与分布式点查短路 |
| 部分列 `UPDATE` | 待 Wei 决定（第九批 §10 W-5） |
| 行存 Compaction 与 GC | 已完成：S1-D1 / S1-D2 #204 |
| 行存 serving 缓存与缓存指标 | 已完成：S1-F1 #220、S1-F4 #244 |
| 行存按 `BUCKET_SCHEME_V1` 分桶与扫描裁剪 | 已完成：S1-F2 #223、S1-F3 #237 |
| 热缓存点查本地回归套件 | 已完成：S1-F5 #253（`4d1d2c6`） |
| 正式机型上的热缓存点查 SLO 验收 | 待 Wei 决定（第九批 §10 W-2）；#101、#121 暂缓 |
| openraft 元数据服务与节点目录 | 已完成：S1-C1 #193、S1-C2 #225、S1-C3 #238 |
| Raft 元数据指标与 `watch` 切主自动续订 | main 上已合入，尚未发布：S1-C4 #275（`a030d86`）；后续跟进见 #277 |
| 分布式规划与调度 | 已完成：S1-E1 / S1-E2 #205、S1-E5 #210、S1-E6 #216、S1-E7 #229、S1-E8 #239、S1-E3 #247 |
| 跨节点 Arrow Flight 数据面 Exchange | main 上已合入，尚未发布：阶段 A #250（`3e3cdaa`）、阶段 B `do_put` / `do_get` 接线与多节点验收 #294（`c059368`） |
| `ferrolapd` 多节点装配 | 部分落地：#247 新增 `ferrolap-server` 内部 `cluster` 模块；用户可见的 `cluster` 配置段尚未新增 |
| Stream Load 写入主键 / 唯一键行表 | 已完成：S1-L1 #222 |
| Stream Load 编码校验与导入指标 | 已完成：S1-L4 #242 |
| Stream Load `columns` 表达式与 `where` 过滤 | 已完成：S1-L5 #254（`ab8bca7`） |
| Stream Load 两阶段提交 | 待 Wei 决定（第九批 §10 W-1）；所依赖的 #110（2PC）暂缓 |
| Stream Load gzip / zstd 解压 | 待 Wei 决定（第九批 §10 W-3） |
| `FILES()` JSON / NDJSON 与 CSV 方言选项 | 已完成：S1-L2 #233、S1-L3 #246 |
| `FILES()` 读 S3 与 Secret 信封加密 | main 上已合入，尚未发布：S1-L6 #289（`e3d9901`）；Routine Load 的 Kafka 凭据尚未接入 Secret |
| Routine Load（Kafka） | main 上已合入，尚未发布：S1-L7 #288（`050c0c1`）；默认构建不含 Kafka 后端，启用 `ferrolap-load/kafka` 特性时链接 `rdkafka 0.39.0` 与内置 librdkafka |
| `INSERT ... WITH LABEL` 与 `SHOW LOAD` | main 上已合入，尚未发布：S1-L8 #290（`75e98c0`） |
| `information_schema.views` | 已完成：S1-P1 #241 |
| `SHOW COMPUTE NODES` 与集群状态接口 | main 上已合入，尚未发布：S1-P2 #269（`4ec76ee`） |
| 自研 Processor 图调度器（`ferrolap-exec`） | 未开始：`main` 上尚无 `ferrolap-exec` crate |
| Aggregate 模型、服务端攒批、`INSERT OVERWRITE` | 未交付：`AGGREGATE KEY` 解析后仍报错；后两项在第九批 §9 列为暂缓（后续批次） |
| `COM_STMT_RESET`、`DphypJoinReorder` | 暂缓（`docs/process/project-conventions.md` §10.1） |
| `serde_json` 升级 | 待 Wei 决定（第九批 §10 W-4）；当前维持 `=1.0.154` |

---

## 目录

1. [背景与设计原则](#1-背景与设计原则)
2. [目标范围与非目标](#2-目标范围与非目标)
3. [Crate 与模块划分](#3-crate-与模块划分)（含 §3.5 执行与调度）
4. [关键依赖选型](#4-关键依赖选型)
5. [存储层：接口与原则](#5-存储层接口与原则)
6. [MySQL 协议接入](#6-mysql-协议接入)
7. [对外接口](#7-对外接口)
8. [测试策略](#8-测试策略)
9. [里程碑拆分](#9-里程碑拆分)
10. [决策记录与待决策问题](#10-决策记录与待决策问题)
11. [参考资料](#11-参考资料)

---

## 1. 背景与设计原则

Ferrolap 用 Rust 写一个 MPP OLAP 数据库，每个模块采用参考系统中更好的设计（结论见上游架构决策文档）。第一阶段遵循以下原则：

1. **协议可插拔**：查询引擎、catalog、存储都不依赖具体线协议。协议层是独立 crate（`ferrolap-protocol`）。MySQL 是第一个实现；阶段 3 前后加入 PostgreSQL 协议，具体时间视需求（已决策，见 §10.1）。
2. **存储对象存储优先**：存储接口从第一天按“对象存储 + 不可变文件 + 元数据快照”设计。本地磁盘只是其中一种后端实现，不得把节点本地 LSM 当作系统的唯一持久层或事实来源。表格式通过 trait 接入：列存是第一个实现。**HSAP（含行存点查）是正式交付能力**，不再是可选项（§10.1 Q2）。阶段 0（M0–M9）不定生产级行存引擎，只把接口和元数据定死并用替身锁住契约；阶段 1 交付 HSAP v1（主键表、主键索引、行存点查同一阶段，按 PK 的 UPSERT / DELETE 同时必达；`UNIQUE KEY` 映射到同一套主键实现，见 Q13）；阶段 2 交付行列混存（HSAP v2）。对象存储优先与先做 MySQL 协议的原则不变。
3. **复用优先**：解析、优化、执行尽量复用 DataFusion / arrow-rs / sqlparser-rs。自研精力留给表格式、元数据和后续的调度与分布式层。
4. **为阶段 1 预留接口**：仍是单二进制部署，但元数据走 `MetaStore` trait，执行走 `QueryExecutor` trait。阶段 1 起节点角色分为**元数据节点**（解析、优化、元数据）和**计算节点**（执行、缓存），可用同一个二进制按配置启动；下文 crate 表中的 FE/BE 只出现在“对照”列。阶段 1 的多节点部署走共享数据（shared-data，存算分离）路线：必须配置对象存储，数据按 bucket 分布，计算节点无持久状态，不做数据多副本。阶段 1 换成 openraft 元数据服务和自研 Processor 调度器时，上层代码不用改。
5. **具体实现可替换、尽量后置**：里程碑先交付抽象和内存实现，跑通 SQL 语义。列存表格式和 MySQL 协议这两个具体实现排在后面，二者可以并行开发。

## 2. 目标范围与非目标

### 2.1 目标

| 类别 | 内容 |
| --- | --- |
| 部署 | 单机单进程 `ferrolapd`，一个 TOML 配置文件，零外部依赖 |
| 接入 | MySQL 协议：`mysql` 命令行、MySQL Connector/J（JDBC）、PyMySQL、Go `go-sql-driver/mysql` 可连接并执行查询 |
| SQL | `CREATE/DROP DATABASE`、`CREATE/DROP TABLE`（OLAP DDL 子集）、`INSERT INTO ... VALUES / SELECT`、完整 `SELECT`（JOIN、聚合、窗口、子查询、CTE，能力来自 DataFusion）、`EXPLAIN`、`SHOW`/`DESC`/`USE` |
| 表模型 | 阶段 0 只实现 Duplicate（明细）写入语义。`PRIMARY KEY` / `orientation` / `clustering_key` 等表属性在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回；Unique / PK 约束和点查在阶段 1 生效。解析了但尚未实现的 PK 表写入必须明确报错，不得静默当成 Duplicate |
| 存储 | 对象存储语义的存储接口；不可变 Parquet 数据文件 + 元数据快照；按版本做快照读。MVP 后端为本地文件系统，另有内存后端供测试。维护任务：快照过期与 GC；Manifest 合并（默认开启）；最简 size-tiered 数据 Compaction（默认关闭，可手动触发）。缓存只做元数据缓存（快照缓存 + DataFusion 自带的 Parquet 元数据缓存） |
| 导入 | `INSERT`；HTTP Stream Load（CSV/JSON，支持常用 header 子集，含 `read_json_by_line`、`enclose` / `escape`，`strict_mode` 默认 `false`，最小错误日志）；`INSERT INTO ... SELECT * FROM FILES(...)`（MVP 只读本地文件，读 S3 在阶段 1）。导入逻辑在独立的 `ferrolap-load` crate（§3.2） |
| 元数据 | 本地持久化 catalog 和表头指针，重启后不丢 |
| 质量 | sqllogictest 回归；MySQL 客户端集成测试；TPC-H 派生测试（SF1/SF10）、SSB、ClickBench 跑通并建立性能基线 |

### 2.2 非目标

- 分布式（阶段 1，共享数据路线）：多节点部署（必须配置对象存储）、元数据节点 + 计算节点两种角色、数据按 bucket 分布、openraft 元数据服务（元数据有多副本）、跨节点 Exchange。数据可靠性交给对象存储，不做数据多副本。见架构决策文档路线图。
- 自研 Processor 图调度器（阶段 1，见 §3.5）。MVP 直接用 DataFusion 的执行。
- Aggregate 模型、通用 `UPDATE`、服务端攒批写入（阶段 1~2）。Unique / PRIMARY KEY 表以及按 PK 的 UPSERT / DELETE 是阶段 1 的 HSAP v1 必达项（§5.6），不在阶段 0。默认开启的自动数据 Compaction、按版本区间的主键表 Compaction 也不在阶段 0（阶段 0 只有默认关闭的最简 size-tiered 版本，见 Q12）。
- 自研 Segment v1 的 granule 稀疏索引、ZoneMap、Bloom（阶段 2），以及倒排 / Bitmap 索引、删除向量（阶段 2）。MVP 已用 Parquet 内置的列统计、页索引、可选 Bloom filter，以及 Manifest 中的文件级统计做裁剪。
- 生产级行存与点查服务（HSAP v1）在阶段 1 交付，行列混存（HSAP v2）在阶段 2 交付。阶段 0 只提供正式、可测试的接口和主键元数据，不交付生产行存引擎（§5.6）。
- 阶段 3 前后加入 PostgreSQL 协议，具体时间视需求（已决策，见 §10.1）；Arrow Flight SQL 在阶段 4，MVP 不做（已决策，见 §10.1）。
- 自研 Cascades CBO（阶段 2 切默认；框架可在阶段 1 后半以影子模式起步，D4）。MVP 用 DataFusion 规则优化器，后期增加 DPhyp join 重排规则（D3）。写入期统计（含 NDV 草图）在 M4 写入，ANALYZE / 直方图在阶段 2。
- 远端对象存储后端（S3 等）的生产化随阶段 1 的共享数据路线落地（多节点部署的前提）；数据块缓存（内存 / 磁盘）、资源组（Resource Group）、计算组（Compute Group）在阶段 3。MVP 的接口已按对象存储设计，S3 后端只在每日 CI 中做兼容性验证。
- 物化视图：Dynamic Table 增量刷新和 SPJG 改写都在阶段 4。MVP 只提供快照差异接口（§5.3）。
- 外部 Catalog：Iceberg 只读是可选的 M9，已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`，落地情况见 §9。
- 导入：`FILES()` 读 S3（含外部凭证 Secret，§10.1 A3）、Stream Load 两阶段提交（MVP 只预留接口）、**Routine Load**（Kafka，rdkafka 放在可选 feature 后面）在阶段 1；COPY INTO 与 Stage、多表原子导入（可选，§10.1 A4）以及 Broker Load 在阶段 2。阶段 0 先留下 Routine Load 的内存与调度规则和接口。
- RBAC、TLS、审计日志；`ALTER TABLE ADD PARTITION`、动态分区；Time Travel SQL 语法。

### 2.3 后续阶段的正式交付（已拍板排期）

**HSAP（含行存点查）改为正式交付**，不再是可选能力。不把生产级行存推进单机 MVP（阶段 0 的 M0–M9）：MVP 要先稳住对象存储、不可变文件、快照、MySQL 协议和列存。若在阶段 0 用本地 LSM 做行存系统，会与“对象存储是事实来源、本地盘只是后端或缓存、阶段 1 存算分离下计算节点无状态”冲突，并拖延 MVP。

- **阶段 0（单机 MVP）**：把接口和元数据定死，可测试，但不交付生产行存引擎。`point_lookup`、`EngineKind::Row | Hybrid`、`orientation` 从“预留”升为正式接口，用内存或测试替身锁住契约（接口测试挂 M1，见 DEP-06）。`PRIMARY KEY` / `orientation` / `clustering_key` 等表属性在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回；阶段 0 仍只实现 Duplicate 写入语义，Unique / PK 约束和点查在阶段 1 生效。解析了但未实现的 PK 表写入必须明确报错，不得静默当成 Duplicate。新增 crate `ferrolap-storage-row` 在阶段 1 创建，阶段 0 目录里只预留、不实现。
- **阶段 1（存算分离，多节点必须配置对象存储）：HSAP v1 必达**，这是第一批生产交付。实现 `ferrolap-storage-row`：行存系统的正确性来源仍是对象存储上的不可变文件 + 元数据快照（同一套 `TableHead` / `data_epoch` / `TxnManager` / `CommitExtras` / `Committer`），计算节点本地只有缓存。**主键表、主键索引、行存点查同一阶段交付。** `TableReader::point_lookup` 支持单点等值和批量 IN。查询侧优化器 / 执行器识别 PK 等值和 IN，走 **PointLookup 计划节点**，执行时短路调用存储 `point_lookup`，不得走全表 scan，也**禁止协议层绕过规划器**；语句级快照与分析查询一致。默认 `orientation = column`（Duplicate 列存）；阶段 1 的 `PRIMARY KEY` / `UNIQUE KEY` 表默认 `orientation = row`。列存删除向量（DelVector）仍在阶段 2；阶段 1 的按 PK 的 DELETE / UPSERT **用行存墓碑，或“同一 Snapshot 内主键最新一行”**，不复用列存 DelVector。按 PK 的 UPSERT / DELETE 同时作为阶段 1 必达，不降级、不推到阶段 2；只读点查不算完整 HSAP v1。`UNIQUE KEY` 映射到同一套主键实现（Q13）。行存需要本地 serving 缓存（不要等阶段 3 的通用数据块缓存）；这是行存引擎的一部分，不是把通用块缓存整体提前。格式已定为自研不可变 `RowSegment` + `PkIndexV0`，上传对象存储；禁止把节点本地 LSM 当事实来源。热缓存点查的初始 SLO 见 §5.6（阶段 0 不套用）。
- **阶段 2：HSAP v2 必达（行列混存）**。`orientation = hybrid` 必须显式声明，不是默认：同一张表行存服务点查、列存服务分析，可见性仍归同一 Snapshot。二级索引等增强可放在这之后，不挡 v2。
- **导入**：Routine Load 在**阶段 1**落地（与 `FILES()` 读 S3、Stream Load 2PC 一起；阶段 0 先留内存与调度规则和接口）。COPY INTO / Stage、多表原子导入（可选，A4）在阶段 2。内存规则见 §7.3，不因落地阶段变化。

## 3. Crate 与模块划分

### 3.1 Workspace 目录布局

在仓库现有文件（`README.md`、`LICENSE`、`docs/`）旁新增：

```text
ferrolap/
├── README.md                     # 已有
├── LICENSE                       # 已有
├── NOTICE                        # 已有
├── Cargo.toml                    # [workspace]，统一 [workspace.dependencies]
├── Cargo.lock
├── rust-toolchain.toml
├── deny.toml                     # cargo-deny 许可证/安全/重复依赖策略（§4.4）
├── conf/ferrolap.toml
├── crates/
│   ├── ferrolap-common/          # 错误分类、ID、配置结构、tracing/metrics
│   ├── ferrolap-types/           # SQL 逻辑类型 ↔ Arrow 类型；VARCHAR 按字符计长；分桶 hash（写入与查询共用）
│   ├── ferrolap-catalog/         # 元数据模型、MetaStore trait、TxnManager、内存实现
│   ├── ferrolap-meta-local/      # MetaStore 单机实现（redb）
│   ├── ferrolap-storage-api/     # 表格式 trait、快照模型、存储后端工厂、MemEngine
│   ├── ferrolap-storage-columnar/# 首个表格式：列存，数据文件 v0 = Parquet
│   ├── ferrolap-sql/             # 方言、OLAP DDL 扩展、标识符规范化策略、语义校验（不依赖 DataFusion）
│   ├── ferrolap-stats/           # 统计信息模型；NDV = datasketches 0.6.0 可合并 HLL（lg_k=12）；ANALYZE（阶段 2）；不依赖 DataFusion
│   ├── ferrolap-optimizer/       # MVP：DPhyp join 重排（DataFusion OptimizerRule）；阶段 2：Cascades
│   ├── ferrolap-query/           # DataFusion 集成；QueryExecutor trait 与 DataFusion 实现
│   ├── ferrolap-session/         # 会话、QueryEngine 门面、后台任务框架
│   ├── ferrolap-protocol/        # 协议抽象：QueryBackend、QueryOutput、前端 trait
│   ├── ferrolap-protocol-mysql/  # 首个协议实现：MySQL（opensrv-mysql）
│   ├── ferrolap-load/            # 导入：TxnManager、label、解码（CSV/JSON）、列映射、错误行；feature `kafka`（rdkafka，可选）
│   ├── ferrolap-http/            # health、metrics、Stream Load（axum），调用 ferrolap-load
│   ├── ferrolap-server/          # 二进制 ferrolapd：装配、两个运行时、优雅退出
│   └── ferrolap-testkit/         # 内嵌实例、sqllogictest 驱动、数据生成
│   # 预留，阶段 0 不创建：
│   #   ferrolap-exec/            # 阶段 1：Processor 图调度器（DataFusion 孤岛 + 逐算子迁移，§3.5）
│   #   ferrolap-protocol-pg/     # 阶段 3：PostgreSQL wire（pgwire）
│   #   ferrolap-storage-row/     # 阶段 1：HSAP v1 行存表格式（阶段 2 扩展到 hybrid）
│   #   ferrolap-storage-opendal/ # 后续选项：经 object_store_opendal 接入 OpenDAL 后端
├── tests/
│   ├── sqllogictest/
│   └── clients/                  # JDBC / Python / Go 冒烟、探测语句清单
├── benchmarks/                   # 脚本、自写 TPC-H/SSB 建表语句；第三方查询文本、ClickBench 建表语句与数据集运行时获取（§8.2）
└── docs/                         # 已有
    ├── README.md
    ├── architecture/
    └── design/
```

当前 `main` 上，`ferrolap-storage-row`（S1-A，#196）与 `ferrolap-meta-raft`（S1-C1，#193；S1-C2，#225）均已创建并加入 workspace；`ferrolap-exec`、`ferrolap-protocol-pg` 与 `ferrolap-storage-opendal` 尚未创建。

### 3.2 各 crate 职责与依赖

| Crate | 职责 | 主要依赖 |
| --- | --- | --- |
| `ferrolap-common` | `Error { kind: ErrorKind, .. }`（供各协议映射错误码）、各类 ID、配置结构、tracing 初始化 | serde、thiserror、tracing |
| `ferrolap-types` | 列类型与 Arrow 类型双向映射；`VARCHAR(n)` 按字符计长（utf8mb4 下最多占用 4n 字节）的检查函数；版本化分桶 hash（写入与查询共用，NULL 进同一 bucket，字符串按 UTF-8 字节计算）。不含任何线协议类型码，不依赖 DataFusion | common、**arrow 59.x（workspace 直依赖）** |
| `ferrolap-catalog` | Database / Table / Column / Distribution / Properties 等元数据对象（含表级 `primary_key`、`orientation`、`clustering_key`，M1 内存可读写，M3 使用 redb 验收重启后可读回）；`MetaStore` trait（带 `Expect` 前置条件的原子批量写、ID 分配）；**`TxnManager`**（begin / commit_extras / abort / 超时回收 / 启动清理，已决策，行存与列存共用）。内存实现。不依赖 DataFusion | common、types |
| `ferrolap-meta-local` | `MetaStore` 的 redb 实现 | catalog、redb |
| `ferrolap-storage-api` | `TableFormat` / `TableHandle` / `TableReader` / `TableWriter` trait（含正式的 `point_lookup`、`EngineKind::Row \| Hybrid`、`orientation`）、快照/Manifest 模型、提交器（条件批量写提交，行存与列存共用）、快照差异、存储后端工厂（`Arc<dyn ObjectStore>`，含 `DurableLocalFileSystem`）、`MemEngine`（含行存 / 点查契约的测试替身） | common、types、catalog、**arrow 59.x**、object_store 0.13 |
| `ferrolap-storage-columnar` | 写入缓冲、排序、写 Parquet 数据文件、生成 Manifest 与文件级统计、快照缓存、多级裁剪后交给 DataFusion `ParquetSource` 扫描（装上带缓存的读取工厂）、Compaction 与 Manifest 合并。阶段 0 列存实现的 `point_lookup` 能力为 false | storage-api、parquet 59.x、datafusion |
| `ferrolap-storage-row` | **阶段 1 创建**（阶段 0 只在目录中预留）：HSAP v1 行存表格式。正确性来源是对象存储上的不可变文件 + 元数据快照；本地仅 serving 缓存。与列存共用 `Committer` / `TxnManager`。PK 索引与行存数据文件进入同一 Snapshot 可达集合 | storage-api、types、common、object_store 0.13。许可证白名单内的实现依赖在阶段 1 详细设计中选定 |
| `ferrolap-sql` | `FerrolapDialect`（OLAP DDL）、`IdentifierPolicy`（§6.8）、DDL 校验；列映射与 `where` 的 AST 解析。不依赖 DataFusion | types、catalog、sqlparser 0.62 |
| `ferrolap-stats` | 统计信息模型（表 / 列 / 直方图 / MCV / NDV 草图）、编解码与合并、估计函数；阶段 2 的 ANALYZE。**阶段 0 即创建，明确不依赖 DataFusion**。NDV 采用官方 `datasketches` 0.6.0（Apache-2.0）的可合并 HLL（`lg_k` = 12）；`storage-api` / 文件元数据只存不透明字节，编解码只在本 crate | common、types、datasketches 0.6.0（feature `hll`） |
| `ferrolap-optimizer` | MVP 后期：`DphypJoinReorder`（DataFusion `OptimizerRule`，D3）；阶段 1 后半影子模式 Cascades，阶段 2 切默认（D4）。可以依赖 DataFusion | stats、sql、datafusion 55.3 |
| `ferrolap-query` | `CatalogProvider`/`TableProvider` 适配、INSERT `DataSink`（不自己 begin/commit，见 §5.4 O10）、MySQL 兼容函数、`VarProvider`、`FILES()`、`QueryExecutor` trait + `DataFusionExecutor`、`Expr` → `ScanPredicate` 转换。阶段 1 增加 PointLookup 计划与执行路径（PK 等值 / IN 短路到 `point_lookup`，禁止走全表扫描） | catalog、storage-api、stats、load、sql、datafusion 55.3 |
| `ferrolap-session` | 会话状态（当前库、变量、方言、标识符策略、调度组）、`QueryEngine`、实现 `QueryBackend`；后台任务框架（快照过期与 GC、Manifest 合并、数据 Compaction） | sql、query、catalog、protocol |
| `ferrolap-protocol` | `QueryBackend`、`ProtocolFrontend`、`QueryOutput`、`SessionOptions`（§3.4） | common、types、arrow |
| `ferrolap-protocol-mysql` | 握手、认证、命令、结果集编码、类型/错误码映射、MySQL 专有兼容 | protocol、opensrv-mysql（git 固定提交）、tokio |
| `ferrolap-load` | Stream Load / INSERT 共用的解码、列映射与 `where` 求值、类型转换、错误行、导入统计与准入。调用 `ferrolap-catalog` 的 `TxnManager`（自身不实现事务生命周期）。2PC 的 `prepare` 只预留接口。列映射与 `where`：`ferrolap-sql` 解析 AST，调用方注入与查询同一份 DataFusion `FunctionRegistry` / `SessionState`，由 load 编成 `PhysicalExpr`，**不经过 `ferrolap-query`**。阶段 1 落地 Routine Load（feature `kafka`，rdkafka 可选；阶段 0 预留规则与接口）、阶段 2 起 COPY INTO 执行器 | catalog、storage-api、sql、types、common、arrow、datafusion。**可以依赖 datafusion，不得依赖 `ferrolap-query`** |
| `ferrolap-http` | `/api/health`、`/metrics`、Stream Load 的 HTTP 适配（认证、header 解析、请求体流、响应 JSON） | session、load、axum |
| `ferrolap-server` | 读配置、建 IO / CPU 两个运行时、装配 MetaStore、存储后端、表格式、各协议前端 | 全部 |
| `ferrolap-testkit` | 进程内实例、临时目录、sqllogictest `AsyncDB` 实现、数据生成 | session、server、sqllogictest、tpchgen |

### 3.3 依赖方向（硬性约束，CI 强制检查）

```text
                           ferrolap-server（装配）
        ┌────────────┬───────────┼──────────────┬──────────────────────┐
 protocol-mysql  (protocol-pg)  http      meta-local      storage-columnar (storage-row)
        └─────┬──────┘           │            │                 │
       ferrolap-protocol ◄─impl─ ferrolap-session ──────────────┘
                                  │
              ferrolap-sql   ferrolap-query ──► ferrolap-load ──► datafusion
                                  │                    │
                                  │            ferrolap-optimizer ──► datafusion
                                  │
                   ferrolap-catalog（含 TxnManager）   ferrolap-storage-api ──► arrow 59.x、object_store
                                  │                            │
                       ferrolap-types   ferrolap-common   ferrolap-stats（不依赖 datafusion）
```

- 核心 crate（session / query / sql / catalog / storage-api）**不得**依赖任何 `protocol-*` 或任何具体表格式/MetaStore 实现。
- `ferrolap-types`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-protocol` **直接依赖 workspace 中的 `arrow = "59.3"`**，不经 `datafusion::arrow` 再导出，保证它们不依赖 DataFusion。workspace 把 arrow/parquet 版本钉在 DataFusion 55.3 要求的 59.x，CI 用 `cargo tree -d` 确认依赖图中只有一套 arrow。
- `storage-api` 的谓词用自有的最小 IR（§5.3），裁剪求值器也在 `storage-api` 内实现，不用 DataFusion `Expr` 或 `PruningPredicate`。
- **允许依赖 DataFusion**：`ferrolap-query`、`ferrolap-storage-columnar`、`ferrolap-load`、`ferrolap-optimizer`，以及阶段 1 的 `ferrolap-exec`。
- **不得依赖 DataFusion**：`ferrolap-types`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-protocol`、`ferrolap-stats`、`ferrolap-sql`。
- **导入与查询的依赖方向**：`ferrolap-load` 可以依赖 datafusion，**不得依赖 `ferrolap-query`**；`ferrolap-query` 可以依赖 `ferrolap-load`（INSERT / `FILES()` 走 load）。表达式编译由调用方注入与查询同一份 `FunctionRegistry` / `SessionState`，由 load 编成 `PhysicalExpr`，不经过 `ferrolap-query`。
- `ferrolap-load` 由 `ferrolap-http`（Stream Load）和 `ferrolap-query` 调用；事务生命周期走 `ferrolap-catalog` 的 `TxnManager`。load 不依赖任何 `protocol-*`、`meta-local` 或 `storage-columnar`。rdkafka 只在 feature `kafka` 打开时编译，默认构建和 `cargo deny` 默认检查不含它。

### 3.4 协议抽象（`ferrolap-protocol`）

```rust
#[async_trait]
pub trait QueryBackend: Send + Sync + 'static {
    async fn authenticate(&self, cred: &Credential) -> Result<Principal>;
    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle>;
    async fn execute(&self, s: &SessionHandle, sql: &str) -> Result<QueryOutput>;
    async fn prepare(&self, s: &SessionHandle, sql: &str) -> Result<PreparedInfo>;            // M7
    async fn execute_prepared(&self, s: &SessionHandle, id: StmtId, params: Vec<ScalarParam>)
        -> Result<QueryOutput>;                                                                  // M7
    async fn close_session(&self, s: SessionHandle);
}

pub enum QueryOutput {
    Rows { schema: SchemaRef, stream: BoxStream<'static, Result<RecordBatch>> },
    Affected { rows: u64, last_insert_id: Option<u64>, warnings: u16 },
}

pub struct SessionOptions {
    pub dialect: SqlDialectKind,            // MySql | Postgres
    pub ident_policy: IdentifierPolicyKind, // 由协议前端决定，见 §6.8
    pub client: ClientInfo,
    pub initial_db: Option<String>,
}

#[async_trait]
pub trait ProtocolFrontend: Send + Sync {
    fn name(&self) -> &'static str;
    async fn serve(self: Box<Self>, listener: TcpListener,
                   backend: Arc<dyn QueryBackend>, shutdown: ShutdownSignal) -> Result<()>;
}
```

- **当前接口（截至 `ab8bca7`）**：`QueryBackend` 在上文代码块之外还包含带默认实现的 `on_connection_event`、`on_statement_finished`、`open_protocol_session`、`table_schema`、`close_prepared`、`session_warning_count`，以及必须实现的 `select_database`；`QueryOutput::Rows.stream` 的类型为 `QueryBatchStream`。定义见 `crates/ferrolap-protocol/src/lib.rs`。
- 结果集统一以 Arrow `RecordBatch` 流交付，由各协议自行编码。`Credential` / `Principal` 与认证职责见 §6.2（2026-11-27 裁定）：协议路径走 `plugin` / `scramble` / `auth_data`；`Principal` 只保留用户名；`open_session` 须保存用户名，不得丢弃 `Principal`。
- 错误按 `ErrorKind` 分类：`Parse`、**`InvalidArgument`**、`DatabaseNotFound`、`TableNotFound`、`ColumnNotFound`、`AlreadyExists`、`AccessDenied`、`Unsupported`、**`Conflict`**（并发提交冲突且重试用尽，或 TRUNCATE 与进行中导入冲突）、**`ResourceExhausted`**（如数据文件数超过 `max_files_per_table`、导入并发或内存合计超限）、**`Timeout`**（查询 / 导入 / 事务超过截止时间）、**`Cancelled`**（`KILL QUERY` 等）、`Internal`。由各协议映射成 MySQL errno/SQLSTATE（§6.6）或 PG SQLSTATE。
- 会话变量在核心中是通用键值表。MySQL 握手期变量和客户端探测语句放在 `protocol-mysql` 的 compat 模块里，不进核心。

### 3.5 执行与调度

**目标形态（架构决策文档第 4 节结论，阶段 1 实现）**：Processor 图 + 时间片 + 调度组。

- Processor trait：`event()` 返回 `NeedData / NeedConsume / Sync / Async / Finished`；`Sync` 进 CPU 工作线程调用 `process()`，`Async` 进 tokio IO 运行时调用 `async_process()`。CPU 计算和 IO 显式分开。
- CPU 工作线程从全局队列 work-stealing 取任务；Processor 用满一个时间片（默认 100ms）后让出。
- 调度组（Scheduling Group）：进程内公平调度。每个查询属于一个调度组，组间按 share + vruntime 做类 CFS 的公平选择，阶段 1 落地；MVP 只有 `default` 和 `background` 两个组。后台任务（快照 GC、Manifest 合并、数据 Compaction、阶段 4 的 MV 刷新）进低优先级组。

**MVP 的做法（与 DataFusion 执行引擎的关系）**：

| 方面 | MVP（阶段 0） | 预留 / 阶段 1 |
| --- | --- | --- |
| 执行引擎 | DataFusion `ExecutionPlan`，pull 式分区流，向量化算子 | 自研 `ferrolap-exec` Processor 图。迁移路径已确认（D5）：**DataFusion 孤岛 + 逐个算子替换**——尚未迁移的子树由 `IslandSource`（Async Processor）调用 `execute(partition)`；每迁一个算子，用同一套 `.slt` 与 TPC-H 派生在 `DataFusionExecutor` 和 `ProcessorExecutor` 上 A/B |
| 执行入口 | `ferrolap-query` 定义 `QueryExecutor` trait，MVP 只有 `DataFusionExecutor` 一个实现 | 新增 `ProcessorExecutor`，按配置切换以便 A/B 对比 |
| 线程模型 | 两个 tokio 运行时：IO（协议、HTTP、存储 IO）和 CPU（查询执行，`cpu_threads`）；结果经有界通道交给 IO 侧，自然形成背压 | CPU 侧换成自研工作线程池（work stealing + 时间片） |
| 公平性 | 准入信号量（`max_concurrent_queries`、排队超时）；DataFusion `FairSpillPool` 限制总内存；查询超时；`KILL QUERY` 取消（M2 会话层，M5 协议层，Q-T11）；hash join 内存不足时改用 SMJ 自动重试一次并给 warning（D9） | 阶段 1：调度组（share + vruntime）；阶段 3：资源组（Resource Group） |
| 调度组 | 每个查询上下文已带 `SchedulingGroupId`。MVP 只有 `default` 和 `background` 两个组，不做组间公平调度；`background` 是 1~2 线程的独立运行时，跑 GC、Manifest 合并和（开启时的）数据 Compaction | 调度组配置与 share + vruntime 调度（阶段 1）；Classifier 随资源组在阶段 3 |
| 优化器 | DataFusion 规则优化器（`OptimizerRule` / `PhysicalOptimizerRule`）+ 少量 Ferrolap 规则；MVP 后期增加 `DphypJoinReorder`（D3，放在 `ferrolap-optimizer`） | 阶段 1 后半：Cascades 影子模式（只出 `EXPLAIN`，不执行，D4）；阶段 2：Cascades 切默认 + DPhyp 定 Join 顺序 + ANALYZE。写入期统计（含 NDV 草图）在 M4 写入 Manifest（§5.3） |

**导入的调度与准入（已决策，§10.1 A1）**：Stream Load、`INSERT` 运行在 `default` 调度组；Compaction、Manifest 合并、GC 在 `background`。导入和查询共用一个准入控制器；同步用户导入另受 `[server] max_concurrent_loads`（默认 16）限制，超出时返回 `ResourceExhausted`，不排队。该上限只计入 Stream Load、`INSERT`（含 `INSERT ... SELECT` / `FILES()`）以及以后同步的 COPY；Routine Load 与阶段 1 的异步批量导入不计入，另受 `[server] max_concurrent_background_loads`（默认 4）限制。`INSERT ... SELECT` / `INSERT ... FILES()` 同时占用一个查询名额和一个导入名额；`INSERT ... VALUES` 只占用导入名额（见 A-11）。导入与维护内存从共享的 DataFusion `MemoryPool` 申请，规则见 §7.3。用户导入（Stream Load、INSERT，以及以后同步的 COPY）合计不超过 `load_memory_global_limit`（默认 30%）；单次有效上限 = min(请求头 `load_mem_limit` 或 `load_memory_quota`（默认 512MB），进程内存 × `load_memory_limit`（默认 10%）)。超过单次上限则提前 flush Segment（不做 spill）。维护任务（Compaction、Manifest 合并）使用单独的 `maintenance_memory_limit`（默认 15%），不计入这 30%。导入 + 维护合计硬顶为 `non_query_memory_limit`（默认 40%）。阶段 1 落地的 Routine Load 计入 30%，不计入维护的 15%，不另开一档；阶段 0 先把规则和接口留好。30% 内部：同步导入优先，Routine Load 只能使用同步导入腾出的余量。内存紧张时让路顺序为：维护任务 → Routine Load → 同步导入。不得因为 Routine Load 或维护占用内存，就把正在等待的同步导入变成 `ResourceExhausted`；只有这次同步导入自身就会使**同步导入合计**超过 30% 时，才对它返回 `ResourceExhausted`。接近或触及 40% 硬顶时，维护任务先让路。准入请求和任务上下文都带 `job_kind`（`Query` / `Insert` / `StreamLoad` / `Compaction` / `ManifestMerge` / `Gc` 等），阶段 3 的资源组分类器（Classifier）按它分类，MVP 只用于指标和日志。

**资源隔离分三层，术语不混用**（与《术语表》§2.4 一致）：调度组（Scheduling Group）是进程内公平调度，阶段 1；资源组（Resource Group）是进程内配额（独占核、权重、内存池、大查询限制、Classifier），阶段 3，不用 Workload Group 叫法；计算组（Compute Group）是集群级的计算节点组，共享数据和元数据、独立扩缩，阶段 3。

## 4. 关键依赖选型

### 4.1 工具链

- `rust-toolchain.toml` 固定为 **1.100.0**（2026-11-12 发布，已核实官方公告和 rustup 发布清单）。
- `rust-version`（MSRV）设为 **1.94**，即 DataFusion 55.2.0 / 55.3.0 声明的 MSRV。Edition 2024。

### 4.2 版本总表（2026-11-13 crates.io 核实）

| 依赖 | 建议版本 | 用途 | 备注 |
| --- | --- | --- | --- |
| `datafusion` | **55.3.0**（2026-11-30 由 55.2.0 升补丁版，修复整数区间传播、反向 CAST 约束传播导致的 ORDER BY / LIMIT 错误，以及 spill 读回时内存占用放大） | 计划、规则优化、执行、Parquet 数据源 | 依赖 arrow/parquet `^59.2`、sqlparser `^0.62`、object_store `^0.13.2`（55.3.0 与 55.2.0 相同） |
| `arrow` / `parquet` | **59.3.3**（workspace 直依赖；2026-11-26 由 59.3.2 升补丁版，修复 RUSTSEC-2026-0595） | 内存列格式、Parquet 读写 | crates.io 已有 60.x，但必须与 DataFusion 一致，用 59.x |
| `sqlparser` | **0.62.0** | SQL 解析 | 最新为 0.64.0，同上原因用 0.62 |
| `object_store` | **0.13.2** | 存储后端抽象（§4.3） | 最新 0.14.2，但 DataFusion 55.3 要求 `^0.13.2` |
| `opensrv-mysql` | git `databendlabs/opensrv` 固定提交 `de6178b2`（2026-10-19，mysql_common 升至 0.37）；M5 P5 起改 pin 到项目 fork `ferrolap/opensrv` 提交 `beb6c0045b3eed0874cf0d5b5850da72f042b616`（基于 `de6178b2` / `a09f66c0`，问候默认 collation 45，`Column` 带 charset / decimals 并写入 ColumnDefinition41，提供 `AsyncMysqlShim::on_list_fields` 和 `ListFieldsWriter` 处理 `COM_FIELD_LIST`，并支持满长逻辑消息的空续包收尾、预处理命令的 1047 响应和进程命令回调，改动见 fork 内 `FERROLAP_FORK.md`）；#125 起当前 `main` 固定为 `ferrolap/opensrv` 提交 `bcff92008b098d06714ae6331ced64fc9ce16fa5` | MySQL 服务端协议 | crates.io 上的 0.7.0 发布于 2024-02-21，较旧 |
| `tokio` | 1.54.1 | 异步运行时 | |
| `axum` | 0.8.9 | HTTP | MIT |
| `redb` | 4.6.0（2026-11-30 由 4.5.0 升级，修复损坏库可能被误开为空库的问题） | 单机 MetaStore | 纯 Rust，MIT/Apache-2.0 |
| `serde` / `toml` / `clap` / `tracing` / `thiserror` | 1.0.229 / 1.2.1 / 4.6.7 / 0.1.44 / 2.0.21 | 基础设施 | |
| `uuid` | 1.29.2（`v7`） | 文件名（按时间有序、全局唯一） | |
| `sqllogictest` | 0.29.1 | SQL 回归 | |
| `mysql_async` | 0.37.1 | 集成测试客户端 | |
| `tpchgen` / `tpchgen-arrow` | 4.0.0 | TPC-H 派生数据生成（SSB 数据也由它的输出转换） | crate 许可证 Apache-2.0（已核实，tpchgen-rs，现由 datafusion-contrib/tpcgen-rs 维护）；发布包含 TPC 派生的 `dists.dss` 与 SF1 答案集，处理方式见 §8.2 |
| `datasketches` | **0.6.0**（2026-10-29，MSRV 1.86） | `ferrolap-stats` 中的可合并 HLL（`lg_k` = 12），feature `hll` | 官方 Apache DataSketches Rust 实现，仓库 `apache/datasketches-rust`，许可证 **Apache-2.0**（2026-11-13 在 crates.io 核实）。禁止使用 cxx 绑定 `apache-datasketches` / `apache-datasketches-sys`，也禁止未进入 §4.4 白名单的 HLL crate（例如许可证为 ISC 的 `hyperloglog`） |
| 预留 `object_store_opendal` + `opendal` | **0.58.0 + 0.58.x** | 后续选项：在单独的 `ferrolap-storage-opendal` crate 中接 HDFS/OSS/COS 等 object_store 不支持的后端，挂在 `ObjectStore` trait 后面 | 0.58.0 是最后一个支持 object_store 0.13 的版本；最新 0.60.5 要求 object_store `^0.14.1`，要等 DataFusion 升级到 object_store 0.14 后才能用 |
| 预留 `roaring` | **0.12.0**（2026-10-28，MSRV 1.90） | 阶段 2 删除向量（DelVector） | Ferrolap 直接用最新版 |
| 预留 `pgwire` | 0.42.2 | 阶段 3 PG 协议（视需求） | MIT/Apache-2.0 |
| `openraft`（原列为预留） | 0.10.0（2026-11-10）；S1-C2（#225）起当前 `main` 为 `=0.10.2`，并接入 `openraft-rt-tokio =0.10.2` | 阶段 1 元数据服务 | MIT OR Apache-2.0（已核实）；1.0 之前 API 可能不兼容，版本策略见分布式元数据设计 MD3 |
| 预留 `aes-gcm` | 0.11.1（RustCrypto，MSRV 1.85） | 阶段 1 外部凭证（Secret）的 AES-256-GCM 信封加密（§10.1 A3） | Apache-2.0 OR MIT（已核实） |
| 可选 `rdkafka` | 0.39.0 | 阶段 1 Routine Load（Kafka），只在 `ferrolap-load` 的 feature `kafka` 下编译；阶段 0 预留 | MIT；默认链接内置的 librdkafka（BSD-2-Clause），开启 SASL/SSL 等 feature 时会引入系统库，启用前需按 §4.4 复核 |
| 可选 `iceberg` / `iceberg-datafusion` | 0.11.0 | M9 Iceberg 只读 | **未采用，M9 改为自研只读路径**，原因见 `docs/design/m9-iceberg-slice-1.md`。未采用是因为与当前选型冲突：`iceberg` 0.11.0 要求 arrow/parquet `^58.4`，DataFusion 55.2 要求 `^59.2`；`iceberg-datafusion` 0.11.0 要求 datafusion `^54`；`iceberg` 0.11.0 的 MSRV 为 1.95，高于本项目的 1.94。根 `Cargo.toml` 的 `[workspace.dependencies]` 仍保留这两项 `=0.11.0` 声明，为后续评估换库预留，目前没有任何成员 crate 引用 |

**直接依赖范围**（已决策，架构决策 决策 4，Wei，2026-11-13）：其他数据库项目自带的元数据服务和自维护的 iceberg-rust 分支不直接依赖。`opensrv` 与 `openraft` 可以直接依赖；阶段 0 允许 `opensrv-mysql` 的 git 依赖。Elastic-2.0 许可的代码一律不参考、不复制。

### 4.3 主要选型理由

**DataFusion**：Apache-2.0；SQL → 计划 → 规则优化 → 流式向量化执行的完整链路，原生 Parquet 读取（谓词下推、row group / 页索引裁剪）；`TableProvider`、`DataSink`、`OptimizerRule`、UDF、`VarProvider` 等扩展点齐全，不需要 fork。它在阶段 0 承担优化器加执行层的角色；阶段 1 由 Processor 调度器、阶段 2 由 Cascades + DPhyp 逐步接管（§3.5）。其他执行引擎库与完全自研（周期太长）都不选。

**arrow-rs / sqlparser-rs**：版本钉在 DataFusion 要求的版本上。核心 crate 直接依赖 arrow，原因见 §3.3。OLAP DDL 扩展通过 `Dialect::parse_statement` 钩子实现，其余语法委托给 `MySqlDialect`；将来 PG 会话用 `PostgreSqlDialect`。

**存储后端抽象：MVP 用 `object_store`，OpenDAL 作为阶段 3 的补充后端**

| 方面 | object_store 0.13 | OpenDAL 0.58.x |
| --- | --- | --- |
| 与 DataFusion 的关系 | DataFusion 的 Parquet 读取、`FILES()`、ListingTable 本身就基于 `ObjectStore` trait，零适配 | 需要 `object_store_opendal` 桥接，且版本要和 object_store 对齐（见 §4.2） |
| 后端覆盖 | 本地、内存、S3、GCS、Azure、HTTP | 更广（另含 HDFS、OSS、COS、OBS 等） |
| 对象存储语义 | `put` 整对象写、按范围读、`PutMode::Create` 条件写 | 类似 |
| 结论 | **MVP 选用（已决策）**：存储 IO 只认 `Arc<dyn ObjectStore>`，读写同一套接口 | 后续选项：需要 object_store 不支持的后端时，在单独的 `ferrolap-storage-opendal` crate 中经桥接接入，对上层透明 |

这和架构决策文档中“opendal 本地文件系统后端”的建议有出入，原因是 DataFusion 55.2 与 OpenDAL 最新桥接版本不兼容，而且 MVP 不需要额外后端。项目经理已确认采用本方案（§10.1 P1）。

**opensrv-mysql**：Apache-2.0，提供握手、`mysql_native_password`、`COM_QUERY`/`COM_STMT_*` 回调和行编码。决策 4 允许阶段 0 直接依赖：用 git 依赖固定提交（已决策，`de6178b204b3b74ea471426a6fa811835d61b4cd`），确实需要改动时再 fork 到项目组织（§10.1 Q5）。2026-11-27 授权 P4 只在 `ferrolap-protocol-mysql` 激活该已 pin 依赖，且必须 `default-features = false`（关掉默认 `tls`）。不改 rev，不换 crates.io 0.7.0，不自写一套握手 / 命令栈来代替这次激活。激活时把 `scripts/check-deps.sh` 从「整个 resolve 禁入 opensrv-mysql」改为「只允许出现在 `ferrolap-protocol-mysql`，核心 crate 仍禁止」。P4 不必 fork 即可接线，按上游行为上线、差额登记为已知差异；M5 签收前的必须项通过一次面向项目组织的 fork（建议 `ferrolap/opensrv`，fork `databendlabs/opensrv`）或等价的、仍挂在 opensrv 中间层上的最小补丁补齐，按 P5 / P6 / P7 分批合入。fork 视为改 pin，落地时把 fork 仓库与提交单独报一次授权。它被封装在 `protocol-mysql` 内部，对核心只暴露 `QueryBackend`。详见 [2026-11-27 M5 协议定案](decisions/2026-11-27-m5-protocol.md)。

**redb**：纯 Rust、ACID、单文件，不需要 C++ 工具链。在对象存储优先的设计里，它只保存少量可变状态（catalog、表头指针、ID、导入 label、事务记录），见 §5.5。阶段 1 由 openraft 元数据服务取代。

**HSAP 接口要点**：`orientation`（column / row / row,column）；行列共存采用“双写、必须有主键、点查走行存”（§5.6）。

### 4.4 许可证策略（`deny.toml`）

- **允许**：Apache-2.0、MIT、MIT-0、BSD-2-Clause、BSD-3-Clause、ISC、Zlib、Unicode-3.0、**CDLA-Permissive-2.0**（`webpki-roots` / `webpki-root-certs` 1.x 当前使用的许可证，经 rustls 引入）、**MPL-2.0**（`webpki-roots` 较早版本使用；只允许作为未修改的依赖，不允许把 MPL 代码复制进仓库）。允许 OpenSSL 许可证的历史版本依赖需逐个列例外。
- **明确禁止**：BUSL-1.1、Elastic-2.0、SSPL-1.0、AGPL-3.0、GPL-2.0/3.0、LGPL-2.0/2.1/3.0（均含 `-only` / `-or-later`；LGPL 已决策禁用，ASF 也将其列为 Category X）。
- 另开启 `advisories`（RustSec）和 `bans`（重复的 arrow/parquet/object_store 主版本视为错误）。
- `cargo deny check` 同时以默认 feature 和 `--all-features` 各跑一次，覆盖 `ferrolap-load` 的可选 feature `kafka`（rdkafka 及其 C 依赖），以及 `datasketches` 的 `hll` feature。
- **NDV 草图依赖（已决策）**：只允许官方 `datasketches` 0.6.0（Apache-2.0）。禁止以 cxx 绑定 `apache-datasketches`（及其 `-sys`）的方式引入 Apache DataSketches C++ 实现；禁止引入未进入上述允许清单的 HLL / 基数估计 crate。`deny.toml` 应对这些 crate 做 bans。
- **基准材料不在 cargo-deny 范围内**：ClickBench（CC BY-NC-SA 4.0）、TPC 派生材料（TPC EULA）和第三方 SSB 查询只在运行时获取，不入库、不随发行包分发，由 §8.2 的规则和 CI 许可证守卫（按上游文件 sha256 和特征字符串扫描仓库）把关。`tpchgen` crate 的许可证是 Apache-2.0，可以作为依赖，但它的发布包含 TPC 派生的 `dists.dss` 和 SF1 答案集，这些文件不复制进仓库。ssb-dbgen 没有 LICENSE 文件，不使用。

## 5. 存储层：接口与原则

> 本节只给总体接口和原则。文件格式、Manifest 编码、GC 细节、并发冲突处理、缓存与 Compaction 规则等**详见《存储层详细设计》r3.15**（`docs/design/storage-layer.md`）。

### 5.1 原则（架构决策文档第 5、11 节结论）

1. **对象存储语义**：数据和表元数据都是**不可变对象**，只整对象写、按范围读，不追加、不原地修改、不依赖目录或 rename。所有可变状态只有每张表的“当前快照指针”，放在 `MetaStore` 中。
2. **元数据快照**：每次提交生成一个新的不可变 Snapshot。读请求固定在某个 Snapshot 上，天然得到快照隔离；Time Travel 和增量计算的变更源也来自这里。
3. **本地盘只是一个后端**：MVP 后端为本地文件系统（另有内存后端供测试），远端后端（S3 等）随阶段 1 的共享数据路线生产化（多节点部署必须配置对象存储）。表格式代码不区分后端。
4. **先写不可变文件，后提交元数据**：提交点是 `MetaStore` 中表头指针的 CAS。正确性不依赖 rename 的原子性。

### 5.2 快照模型与术语映射

```text
MetaStore: table_head[table_id] = { format_version, version, snapshot_path, data_epoch }   ← 唯一可变状态，CAS 更新（三个状态字段加编码版本）
                       │
                       ▼
Snapshot（不可变）: version、parent_version、schema_version、manifest 列表、表级汇总统计
                       │ 引用（可被多个 Snapshot 共享）
                       ▼
Manifest（不可变）: 一次提交新增的数据文件清单 + 文件级统计（行数、大小、各列 min/max/null_count、bucket_id、格式版本）
                       │
                       ▼
数据文件（不可变）: 列存 Segment v0 = Parquet
```

| Ferrolap | 含义 |
| --- | --- |
| Snapshot | 表某一版本的清单根 |
| Manifest | 一次提交新增的文件清单及统计 |
| Segment（数据文件） | 不可变列式数据文件；v0 = Parquet，v1 = 阶段 2 自研 |
| bucket（分桶） | 分布单位：`DISTRIBUTED BY HASH(...) BUCKETS n` 中的一个桶，记为数据文件的 `bucket_id` 属性，不对应目录 |

各层的处理：分布单位统一叫 **bucket**（分桶），Shard 不作为 Ferrolap 术语；**Tablet** 只在描述阶段 1 调度时使用，指“某个 bucket 在当前 Snapshot 中的全部 Segment”这一逻辑视图；**Rowset** 不再作为物理目录，语义上由“一次提交的 Manifest”承担；**Segment** 保留，指数据文件，与架构决策文档中“Segment v0 / v1”的说法一致。

### 5.3 表格式接口（`ferrolap-storage-api`）

以下代码与《存储层详细设计》r3.15 §3.4 一致（FormatCaps、`PointLookup` / `RowStore` / `MergePolicy` 等细节以存储设计为准）。`point_lookup` 在阶段 0 已是正式接口，列存实现返回 `None`（`FormatCaps.point_lookup = false`）；内存或测试替身必须实现，以锁定契约。

```rust
pub trait TableFormat: Send + Sync {
    fn kind(&self) -> EngineKind;                    // Column | Row | Hybrid（Row 阶段 1，Hybrid 阶段 2；取代原 FormatKind）
    fn capabilities(&self) -> FormatCaps;
    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>>;
}

pub struct FormatCaps {
    pub key_models: &'static [KeysType],             // 阶段 0 生产路径：[DupKeys]；Row / Unique / Pk 在替身与阶段 1 声明
    pub predicate_ops: PredicateOps,                 // 支持下推的谓词种类
    pub point_lookup: bool,                          // 正式能力位：列存阶段 0 为 false；MemEngine / 行存替身与阶段 1 为 true
    pub deletion_vector: bool,                       // 列存 DelVector 仍为阶段 2；阶段 1 行存删除不用此标志
}

#[async_trait]
pub trait TableHandle: Send + Sync {
    /// 读取并解析某版本的 Snapshot 及其引用的全部 Manifest（经快照缓存）
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>>;
    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>>;
    /// 打开时读表头做 max_files_per_table 预检；同一 txn 可打开多个 writer
    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>>;
    /// 正式接口。阶段 0 列存返回 None；MemEngine / 测试替身与阶段 1 行存提供实现
    fn point_lookup(&self) -> Option<&dyn PointLookup> { None }
}

pub trait TableReader: Send {
    /// 文件级裁剪后的扫描计划：供 DataFusion 适配层构造 FileScanConfig
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan>;
    /// 通用扫描（MemEngine 与兜底路径）；列存的主路径是 DataFusion 原生计划
    fn scan(&self, req: ScanRequest) -> Result<SendableBatchStream>;
    /// 正式方法：点查能力。返回 None 等于 `FormatCaps.point_lookup = false`（阶段 0 列存）。
    /// 调用方用 `reader()` 已绑定的 snapshot 调 `PointLookup::lookup`，不得改绑；
    /// 实现发现 snapshot 与绑定的不一致（按 `snapshot_path` 比较）时返回 Internal。
    /// 查询侧必须经由 PointLookup 计划算子在执行期调用，禁止协议层绕过规划器。（与存储 r3.15 §3.4 一致）
    fn point_lookup(&self) -> Option<&dyn PointLookup> { None }
}

/// 与存储 r3.15 §3.7 对齐的点查契约。阶段 0 由替身实现并纳入接口测试。
#[async_trait]
pub trait PointLookup: Send + Sync {
    async fn lookup(&self, keys: &RecordBatch, snapshot: &ResolvedSnapshot, projection: &[usize])
        -> Result<(RecordBatch, BooleanArray)>; // found[i] 表示第 i 个键是否命中
}

#[async_trait]
pub trait TableWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// 写完所有数据文件和 Manifest，返回待提交结果（尚不可见）
    async fn finish(self: Box<Self>) -> Result<PendingCommit>;
    /// 尽力删除已写文件；失败也没关系，GC 兜底
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// label 由 TxnManager 经 CommitExtras 写入，不放在 PendingCommit 里。
/// 实现 Serialize/Deserialize，为阶段 1 的 2PC（PREPARED）预留；阶段 0 不持久化。
/// 多表预留（数据接入 A4，阶段 2 可选）：一个事务可对应多张表的 PendingCommit，
/// 用 MultiTableCommit { txn, parts: Vec<PendingCommit> } 在同一个 Expect 批次中提交；MVP 只做单表。
pub struct TableHead {
    pub format_version: u32,          // 编码版本，阶段 0 = 1；只表示编码格式，不承载表状态
    pub version: Version,
    pub snapshot_path: String,
    pub data_epoch: u64,              // 建表为 0；每次 TRUNCATE +1（P-c）
}

pub struct PendingCommit {
    pub txn: TxnId,
    pub base_version: Version,                       // 写入开始时看到的版本
    pub expected_schema_version: u32,
    pub expected_data_epoch: u64,                    // writer 打开时记下的 TableHead.data_epoch
    pub op: CommitOp,
    pub stats: WriteStats,                           // rows / bytes / files
}

pub struct WriteStats { pub rows: u64, pub bytes: u64, pub files: u32 }

pub enum CommitOp {
    /// INSERT / Stream Load：追加一个或多个新 Manifest（同一 txn 的多个 writer 各产出一个）
    Append { manifests: Vec<ManifestRef> },
    /// Compaction / Manifest 合并：用新 Manifest 替换若干旧 Manifest
    Replace { remove: Vec<String>, add: Vec<ManifestRef> },
    /// TRUNCATE：空 Snapshot
    Truncate,
}

/// 调用方随提交一起原子写入的附加元数据。Committer 把它们与表头的 Expect/Put
/// 合成一个 MetaStore::write_batch（同一个 redb 写事务），不另开接口（已决策）。
#[derive(Default)]
pub struct CommitExtras {
    pub expects: Vec<MetaExpect>,    // 例：txn 仍为 PREPARE、label 属于本 txn、来源进度
    pub writes: Vec<MetaWrite>,      // 例：txn = VISIBLE、来源进度前移
}
pub struct MetaExpect { pub key: MetaKey, pub expected: Option<Bytes> }
pub enum MetaWrite { Put { key: MetaKey, value: Bytes }, Delete { key: MetaKey } }

pub enum CommitOutcome {
    Committed(CommitResult),
    /// extras 中某个 Expect 不满足；不进表头冲突重试
    PreconditionFailed { key: MetaKey, actual: Option<Bytes> },
}

pub struct CommitResult {
    pub table: TableId,               // r3.13：提交的表；调用方经 storage-api 的 `From<&CommitResult>` 转换为 catalog 的 CommittedVersion
    pub version: Version,
    pub snapshot_path: String,
    pub base_version: Version,
    pub retries: u32,
    pub lock_wait: Duration,
    pub commit_time: Duration,
    pub stats: WriteStats,
}

pub struct WriteOptions {
    pub expected_schema_version: u32,
    pub source: WriteSource,
    pub memory_quota: Option<u64>,
    pub deadline: Option<Instant>,
}
pub enum WriteSource { Insert, StreamLoad, Files, Copy, RoutineLoad, Compaction, ManifestMerge, Upsert, Delete, RowCompaction }

/// 与表格式无关的提交器，流程见 §5.4
#[async_trait]
pub trait Committer: Send + Sync {
    async fn commit(&self, table: TableId, pending: PendingCommit, extras: CommitExtras)
        -> Result<CommitOutcome>;
    // 阶段 2 预留（数据接入 A4）：
    // async fn commit_multi(&self, parts: Vec<(TableId, PendingCommit)>, extras: CommitExtras)
    //     -> Result<CommitOutcome>;
    // 在一个 Expect 批次中对每张表的表头分别 CAS；MVP 不实现
}

/// 快照差异：阶段 4 Dynamic Table 的增量变更源；M4 实现并测试
#[async_trait]
pub trait SnapshotDiff: Send + Sync {
    async fn changes_between(&self, table: TableId, from: Version, to: Version) -> Result<FileChanges>;
}

pub struct FileChanges {
    pub added: Vec<DataFileEntry>,
    pub removed: Vec<DataFileEntry>,                 // Compaction 产生的移除，增量消费方需能区分
    pub truncated: bool,
}
```

- **当前接口（截至 `ab8bca7`）**：`TableFormat` 另有 `async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead>`，用于写入初始 Snapshot；`TableHandle` 另有 `fn row_store(&self) -> Option<&dyn RowStore>`（非行存返回 `None`），主键写入经 `RowStore::apply`；另有带发布前检查的 `CheckedCommitter`（`commit_with_check`）。`WriteSource` 在阶段 1 增加 `Upsert`、`Delete`、`RowCompaction`（与存储设计一致）。

要点：加载 Manifest 需要 IO，所以拆成 `load_snapshot`（async）和 `reader`（同步，接收已解析的 `ResolvedSnapshot`）。一条语句中同一张表的所有扫描固定使用同一个 `ResolvedSnapshot`，这就是快照隔离读。`TableReader::plan` 负责 bucket / Manifest / 文件三级裁剪，row group、页和 Bloom 的裁剪交给 DataFusion。与查询引擎的分工及开放问题见存储设计 r3.15 §9。


**与查询引擎的扫描接口（O1–O10 已冻结，存储设计 r3.15 §9.6）**：

- **快照共享（O1）**：在 `ferrolap-session` 的语句上下文中按 `TableId` 缓存 `Arc<ResolvedSnapshot>`。绑定阶段每张表只 `load_snapshot` 一次，自连接和子查询复用；`StorageTableProvider` 从该上下文取快照，查询结束时释放，GC 据此解除保护。
- **谓词 IR（O2）**：MVP 支持列与常量的比较、`IN`、`IS NULL`、`BETWEEN`，以及 `AND` / `OR`；列用 `ColumnId`。裁剪求值器放在 `ferrolap-storage-api`（三值逻辑，只排除“一定不匹配”的文件），**不依赖 DataFusion 的 `PruningPredicate`**，这强化了“`storage-api` 不得依赖 datafusion”。`ferrolap-query` 把 `Expr` 转成该 IR；完整 `Expr` 另走 `ParquetSource::with_predicate`，由 DataFusion 做 row group / 页 / Bloom 裁剪。
- **声明与下推精度（O3 / O9 / S2 / S10）**：MVP 不声明 hash 分区，也不声明 `output_order`。文件级裁剪一律 `Inexact`，扫描之上保留 `FilterExec`。`limit` 下推以及 `COUNT(*)` / `MIN` / `MAX` 走 Snapshot/Manifest 汇总，都要求**没有残余谓词**；有 `WHERE` 时必须回退真实扫描。字符串 min/max 因截断而不精确时，该列的 min/max 下推也不可用。
- **写入期统计（S4 / S5）**：每个 Segment（数据文件）记录 `row_count`、`size_bytes`；每列记录 `min`、`max`、`null_count`、`uncompressed_bytes`，外加可合并的 NDV 草图（**M4 写入**）。覆盖列按存储设计 r3.15 §9.6 与双方约定的**存储 Q10**（排序键 + 定长数值/日期列 + 前 32 个字符串列，表属性 `stats_columns` 可覆盖）；不要与本文已关闭的标识符 **Q10**（大小写规则）混淆。字符串 min/max 截断 64 字节，截断后 max 上取整。Snapshot 汇总在提交时增量维护；`statistics()` 从已缓存的 `ResolvedSnapshot.summary` 以 O(1) 取出。编解码与合并只放在 `ferrolap-stats`（不依赖 DataFusion）；`storage-api` 与文件元数据只存不透明字节。NDV **已决策**：采用官方 `datasketches` 0.6.0（Apache-2.0）的可合并 HLL，`lg_k` = 12（约合原方案 p = 12）。禁止 cxx 绑定与非白名单 HLL crate（§4.2、§4.4）。若 M4 基准显示 Manifest 体积不可接受，则降级为只在 Manifest / Snapshot 级保存草图。
- **分桶 hash（S8）**：函数放在 `ferrolap-types`，写入与查询（含 shuffle）共用，版本化（`bucket_scheme_version`）。NULL 进入同一 bucket；字符串按 UTF-8 原始字节计算 hash，不用 locale collation。
- **Parquet field id（O8，已定）**：从 MVP 第一批 Parquet 写入起，每个 Arrow / Parquet 字段必须带 `PARQUET_FIELD_ID_META_KEY`，值等于 `ColumnId`。DataFusion 55.2 默认按列名匹配，不打 id 的文件在 `RENAME COLUMN` 后无法按 ID 对齐。查询侧在 M7 为 `FileScanConfig` / `ParquetSource` 安装按 field id 匹配的 `PhysicalExprAdapterFactory`，缺列补 NULL。写入侧从 M4 起验收必须检查该元数据。
- **后续阶段**：阶段 1 增加按 `FileStats` 应用 runtime filter 以跳过整个文件、`open_split` / `IoContext`，以及在按 bucket 分组且方案版本一致时声明 `Hash(分桶列)`。阶段 2 用删除向量（DelVector）做行选择。`Utf8View` 与 Parquet `pushdown_filters` 是否开启由查询侧在 QE-1 对比后决定（D14，待实测）。

### 5.4 提交顺序与崩溃语义

```text
TxnManager.begin(...) → TxnHandle     # ferrolap-catalog；导入层或维护任务调用
 0. MetaStore.write_batch([
        Expect(labels[db,label] 不存在，或其事务已 ABORTED),   # 有 label 时；在 begin 预占，不是提交时
        Put(labels[db,label] = txn),
        Put(txns[txn] = PREPARE{created_at, deadline, kind, tables})
    ])
    INSERT / 维护任务没有 label，只写 txn 记录
TableHandle.writer(txn, opts).await                         # 预检 max_files_per_table；记下 data_epoch；可开多个
TableWriter.finish()
 1. 写数据文件 data/<uuidv7>.parquet（流式 put / multipart，put 返回即已持久）
 2. 写 Manifest manifest/<uuidv7>.json（PutMode::Create）
 → 返回 PendingCommit{ txn, base_version, expected_schema_version, expected_data_epoch, op, stats }

Committer.commit(table, pending, extras = TxnManager.commit_extras(h) ⊕ 调用方 extras)
                                                  # 单机：按表持有提交锁，锁内只做 3~5
 0. 校验 extras：不得写存储保留键，项数 ≤ meta_batch_max_ops，否则 Internal
 3. get(table_head[t]) → 原始字节 B 与解码值 (v, path, data_epoch)；不存在 → TableNotFound（表已 DROP），不重试
    重新绑定并取 ResolvedSnapshot（快照缓存，未命中则从对象存储读）
    检查：schema 版本已变 → Conflict（SchemaChanged），不重试
          data_epoch ≠ pending.expected_data_epoch → Conflict（表已被 TRUNCATE，P-c），
              不重试，不得把本批行写回清空后的表
          op = Append：仅当 data_epoch 未变，才把本次 Manifest 追加到重新绑定的最新 Snapshot
          op = Replace：remove 中的 Manifest 必须全部仍在 v 的列表中，否则放弃（产物交给 GC）
          op = Truncate：生成空 Snapshot，data_epoch' = data_epoch + 1
          文件数 + 新增 ≤ max_files_per_table，否则 ResourceExhausted
          提交前核对：本次 Snapshot 引用的数据文件和 Manifest 都还在，缺了就放弃并报错
    生成 Snapshot v+1，put snapshot/<v+1 补零 20 位>_<uuidv7>.json（PutMode::Create）
 4. MetaStore.write_batch([
        Expect(table_head[t] == B),                          # 第一项：用第 3 步读到的原始字节
        Put(table_head[t] = (v+1, path', data_epoch')),      # Truncate 时 epoch +1，其余不变
        extras.expects...,                                   # Expect(labels[db,label] == txn)（有 label 时）
                                                             # Expect(txns[txn] == PREPARE 的原始字节)
        extras.writes...                                     # Put(txns[txn] = VISIBLE)
    ])，redb Durability::Immediate                          ← 提交点
 5. Conflict{key}：
      key == table_head[t] 且 data_epoch 未变 → 回到第 3 步：重新绑定最新 Snapshot 后再生成新快照
                              （不重写数据文件和 Manifest；上一轮 Snapshot 交给 GC），
                              超过 commit_max_retries（默认 10）返回 Conflict
      key == table_head[t] 且 data_epoch 已变 → 返回 Conflict，不重试（P-c）
      其他 key            → 返回 Ok(PreconditionFailed{key, actual})，不重试；本轮 Snapshot 交给 GC
 6. 把新 ResolvedSnapshot 放入快照缓存，发布新版本；返回 Ok(Committed(CommitResult))
```

- **label 占用与提交（已决策）**：label 在 `TxnManager::begin` 时预占。同 label 并发请求在 begin 即返回 `Label Already Exists` + `RUNNING`；已 `ABORTED` 的 label 可复用。**提交时不得再要求“label 不存在”**，而是 `Expect(labels[db,label] == txn)`，确认该 label 仍属于本事务，并把 `txns[txn]` 改为 `VISIBLE`。因此“label 对应的事务为 VISIBLE ⇔ 数据可见”由同一个原子批次保证。这三项由 `TxnManager` 生成经 `CommitExtras` 传入，`Committer` 只认识表头，不解析 label 语义。
- **CommitExtras（已决策）**：接口为 `commit(table, pending, extras: CommitExtras { expects, writes })`，与表头的 Expect/Put 在同一个 `write_batch`（同一个 redb 写事务）中完成，不另开接口。附加条件失败返回 `PreconditionFailed`，不进表头重试。调用方（导入层）可在 extras 中追加来源进度等键。
- **事务状态**：`PREPARE` / `PREPARED` / `VISIBLE` / `ABORTED`。`PREPARED` 只为阶段 1 的 Stream Load 2PC 预留；阶段 0 的 Stream Load 只预留接口（`TxnManager::prepare` 等返回 `Unsupported`，请求带 `two_phase_commit: true` 时同样返回 `Unsupported`）。
- **多表预留**：MVP 只做单表提交。`PendingCommit` 与 `Committer` 接口保留多表扩展余地，阶段 2 的多表原子导入（数据接入 A4）在同一个 `Expect` 批次中对多张表的表头分别 CAS。
- **TRUNCATE 与进行中导入（P-c，已决策）**：机制是 `TableHead.data_epoch`（建表为 0）。`TRUNCATE` 提交空 Snapshot 时把 epoch +1。writer 打开时把当时的 epoch 记入 `PendingCommit.expected_data_epoch`；提交时若 epoch 已变，返回 `Conflict`，不重试，不允许把本批行追加到清空后的表。需要数据时，在 TRUNCATE 之后重新发起导入。`DROP TABLE` 时第 3 步读不到表头，返回 `TableNotFound`，导入 abort，文件随表前缀由 GC 回收。表头 CAS 冲突且 epoch 未变（例如中间有其他 INSERT）时，必须重新绑定最新 Snapshot 后再生成新快照并重试。
- **INSERT 事务边界（O10，已冻结）**：由会话 / `TxnManager` 在语句开始时 `begin`；`DataSink` 不自己开事务或提交，内部只持有 `TableWriter`。成功时 `finish()` 把 `PendingCommit` 交回 coordinator，失败时 `abort()`，由 coordinator 调 `TxnManager::abort`。提交权在语句结束处（单机即本进程 coordinator）：`Committer::commit(..., TxnManager::commit_extras(h) ⊕ 其他 extras)`。
- **第 4 步之前崩溃**：已写的文件没有被任何 Snapshot 引用，对读者不可见，由 GC 回收。启动时只把残留的 `PREPARE` 事务置为 `ABORTED`；若存在 `PREPARED`（阶段 1 的 2PC）则保留，不需要扫描文件。
- **第 4 步之后崩溃**：数据、元数据、txn 状态和 extras 中的附加写入都已持久化。
- **事务超时（P10）**：按事务种类取超时，且不超过阶段 0 的超时上限 `storage.txn_timeout`（默认 30m）：
  - INSERT / `INSERT ... SELECT` / `FILES()`：`query.query_timeout`（默认 300s），上限 `txn_timeout`；
  - Stream Load：header `timeout`，缺省 `http.stream_load_default_timeout`（10m），上限 `http.stream_load_max_timeout`（30m），且不超过 `txn_timeout`；
  - Compaction / Manifest 合并：`txn_timeout`。
  后台任务把超过截止时间仍为 `PREPARE` 的事务置为 `ABORTED`。提交批次带 `Expect(txns[txn] == PREPARE)`，已被中止的事务只会得到 `PreconditionFailed`，不会提交。
- **GC / 快照过期**：后台任务按保留策略（默认保留 24 小时内的 Snapshot，且至少保留最新一个，正在运行的查询所固定的 Snapshot 也保留）删除过期 Snapshot，再按“Snapshot → Manifest → 数据文件”的顺序删除不再被任何保留快照引用的对象。保护规则：
  1. **进行中事务登记（P11）**：导入、INSERT，以及 Compaction 和 Manifest 合并任务，都经 `TxnManager::begin` 登记为进行中事务。GC 调用 `TxnManager::oldest_active_start()`（`PREPARE` 事务的最早 `created_at`），**创建时间晚于该时刻的文件一律不删**。`PREPARED` 事务不计入该时间点，改为把它引用的 Manifest 与数据文件显式加入可达集合（阶段 0 该集合为空）。
  2. **文件年龄**：以文件名中的 **UUIDv7 时间戳**（写入方本地时钟）为主依据，再留 `gc_clock_skew_margin`（默认 5min）余量；解析不出 UUIDv7 的对象（如 `#<n>` 残留）才回退到 `last_modified`（本地后端即本机 mtime），同样减去余量。不用 S3 `last_modified` 作为主依据。
  3. **宽限期**：年龄超过 `orphan_grace_period`（默认 1h）的未引用对象才删除。
  4. **启动检查**：`orphan_grace_period` 必须大于 `max(txn_timeout, stream_load_max_timeout)` + `gc_clock_skew_margin`（默认 30m + 5min），否则拒绝启动。

  因为有启动清理和事务超时（P10），崩溃残留或卡住的 `PREPARE` 事务不会让“最早开始时间”一直停在过去。架构决策文档风险 6（旧文件累积）由此覆盖。
- **TRUNCATE**：提交一个空 Snapshot，同时 `TableHead.data_epoch + 1`（与进行中导入的冲突见上）。**DROP TABLE**：DDL 层从当前表头的 `snapshot_path` 提取实际对象前缀并传给 catalog；catalog 同批记录到 `g/drop/{table_id}` 并删除 catalog 项和表头。GC 按记录的前缀延迟清理（元数据 §3.8、存储 §5.7）。
- **Compaction 与 Manifest 合并**：都以 `CommitOp::Replace` 提交，走同一套第 3~6 步，并登记为进行中事务（P11）。要替换的 Manifest 如果已不在最新 Snapshot 中（例如被 TRUNCATE），本次结果放弃，产物交给 GC。**Manifest 合并默认开启**：当前 Snapshot 的 Manifest 数超过 `max_manifests` 时，把较小的若干个合并成一个，只改写元数据，不读写数据文件。**数据 Compaction（size-tiered）默认关闭**：可配置开启，也可用 `ADMIN COMPACT TABLE` 或 HTTP 接口手动触发。单次合并最多 `max_merge_count`（默认 16）个文件，已达 `target_file_size` 的文件跳过，因此单次输入不超过约 4GB。规则和参数见存储设计 §6.5（分层公式、选择优先顺序、按 `schema_version` 分组与参数合法范围以该节为准）。
- **小文件保护**：单表可见数据文件数超过 `max_files_per_table`（默认 10,000）时拒绝写入，返回 `ResourceExhausted`，并提示开启 Compaction 或改用批量导入。`writer()` 打开时预检，写入中与提交前再检查。服务端攒批写入在阶段 1 做。

**本地文件系统后端的持久性要求**（已按 object_store 0.13.2 源码核实）：`LocalFileSystem` 的 `put` 先在目标目录写临时文件 `<目标名>#<n>`，再 rename 到目标名，**全程不做 fsync**。`PutMode::Create` 用 `hard_link`，是原子的 put-if-absent；`PutMode::Update` 直接返回 `NotImplemented`，所以提交点不能放在对象存储上。Ferrolap 的本地后端因此包一层 `DurableLocalFileSystem`：读、列举、删除都委托给 `LocalFileSystem`，只重写写入：

1. 临时文件沿用 object_store 的 `<目标名>#<n>` 后缀（已决策），`LocalFileSystem::list` 会自动隐藏这类文件。
2. 写完后先 fsync 文件。
3. `Overwrite` 用 rename，`Create` 用 hard_link。
4. 最后 **fsync 父目录**（新建的中间目录也要逐级 fsync），全部完成后 put 才返回。

rename 只是为了让读者和 GC 看不到写了一半的文件；文件在被 Snapshot 引用之前不影响正确性。`PutMode::Create` 用 `hard_link` 或 `renameat2(RENAME_NOREPLACE)` 换成最终名，已有文件绝不覆盖；普通 `rename` 只用于覆盖模式。崩溃残留的 `#<n>` 文件由 GC 用本地目录遍历清理。**掉电持久性只承诺 Linux 和 macOS**（已决策）：Windows 没有直接等价的目录 fsync，可以运行，但不保证掉电后的持久性。

### 5.5 Catalog 与 MetaStore

- 对象层级：`internal catalog → Database → Table`，全部用单调递增的数字 ID 标识。
- `TableMeta`：列定义、`keys_type`（阶段 0 写入路径只实现 `DUP_KEYS`，`UNIQUE_KEYS` / `PRIMARY_KEYS` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回）、排序键、分区（MVP 只有默认分区；`PARTITION BY` 解析后报 `Unsupported`）、分布（`HASH(cols) BUCKETS n`，写入时按 bucket 切分文件，缺省为 CPU 核数）、表级 `primary_key`、`orientation`、`clustering_key`（M1 内存可读写，M3 使用 redb 验收重启后可读回；默认 `orientation = column`；阶段 1 的 `PRIMARY KEY` / `UNIQUE KEY` 表默认 `orientation = row`；`hybrid` 为阶段 2 且必须显式声明；生产写入在阶段 0 只接受 `orientation=column` 且无 PRIMARY KEY 的 Duplicate 表，其余写入明确报错）、`schema_version`。
- `MetaStore` trait：`get/list`、`next_id`，以及**带前置条件的原子批量写**（形式以存储设计 §3.6 为准）：

```rust
pub enum MetaOp {
    Put { key: MetaKey, value: Bytes },
    Delete { key: MetaKey },
    /// 前置条件：key 当前值等于 expected（None 表示不存在），否则整个批次不生效
    Expect { key: MetaKey, expected: Option<Bytes> },
}
async fn write_batch(&self, ops: Vec<MetaOp>) -> Result<BatchOutcome>; // Applied | Conflict { key, actual }
```

  原来单独的 `compare_and_swap` 变成 `write_batch` 中的一个 `Expect` 项。提交时表头的 Expect/Put 与 `CommitExtras`（txn / label 及调用方附加项）在同一个批次、同一个 redb 写事务中完成（§5.4 第 4 步）。`BatchOutcome::Conflict` 返回**第一个**不满足的 key，因此必须**按批次顺序**检查 `Expect`；表头的 Expect 放在第一项，并用第 3 步 `get` 读到的**原始字节**比较，不把解码后再编码的值拿来比。
- **`TxnManager`（已决策，放在 `ferrolap-catalog`，由分布式元数据工程师负责）**：分配 `TxnId`、在 begin 时预占 label、生成提交用的 `CommitExtras`、超时回收、启动清理。存储不实现事务生命周期，只调用 `begin`（维护任务）、`commit_extras`、`abort`、`oldest_active_start`、`prepared_manifests`。`Committer` 本身不依赖 `TxnManager`，只接收 `CommitExtras`。
- redb 实现：每次调用在 `tokio::task::spawn_blocking` 中执行；一个 `WriteTransaction` 内先按批次顺序逐项读取并比较 `Expect`，任一不满足就 `abort` 并返回 `Conflict`，全部满足再写入并以 `Durability::Immediate` 提交（redb 4.5 提供该 API）。单写事务导致所有表的提交在 redb 内串行，阶段 0 可接受。`Expect` 按字节比较；会被 Expect 的值用确定性编码（固定字段顺序、带 `format_version`）。`CommitExtras` 项数上限 `meta_batch_max_ops`（默认 1,024）。阶段 1 的 openraft 状态机把整个批次作为一条带前置条件的日志项，确定性地应用。
- MVP 实现为 redb，**只保存**：catalog 对象、`table_head`、ID 分配器、Stream Load label（去重）、事务记录（含开始时间，供 GC 保护使用）。Snapshot、Manifest 和数据文件都放在对象存储中。
- 对 redb 角色的评估：它只是一个小型事务 KV，不承载数据层级元数据，“单机、零依赖、纯 Rust”就够了。阶段 1 换成 openraft 元数据服务时只换 `MetaStore` 实现。把表头放进对象存储、用条件写做 CAS 的“完全无状态”模式列为阶段 3 可选项（§10.1 P2）。
- `information_schema`（`schemata`、`tables`、`columns`）由 catalog 动态生成。

### 5.6 存储布局与后续能力

```text
<storage root>/                    # 本地后端：<data_dir>/storage；S3 后端：s3://bucket/prefix
└── db_<db_id>/tbl_<table_id>/
    ├── data/<uuidv7>.parquet
    ├── manifest/<uuidv7>.json
    └── snapshot/<version 补零到 20 位>_<uuidv7>.json
<data_dir>/
├── meta/ferrolap.redb             # MetaStore（不在对象存储中）
├── LOCK                           # 进程互斥文件锁
└── log/
```

- 表前缀只在建表时用 `TableMeta.db_id` 和 `id` 计算。后续沿用表头的 `snapshot_path` 和墓碑的 `storage_prefix`（存储 §3.4、§5.7）。
- **数据文件 v0 = Parquet**（已决策）：按排序键排序后写出；开启列统计和页索引，可按表属性 `bloom_filter_columns` 开启 Bloom filter；格式版本同时写入 Parquet footer 的 key-value 和 Manifest，供 v1 推出后按版本分派读取。具体参数见存储层详细设计。
- **删除向量（DelVector）**：Manifest 中的每个文件预留 `deletion_vector: Option<path>` 字段，阶段 2 用 roaring 0.12 实现。
- **缓存**：阶段 0 只做元数据缓存。快照缓存是 `ResolvedSnapshot` 的 LRU，新提交直接放入；Parquet footer 和页索引用 DataFusion 自带的 `FileMetadataCache`。注意：由于 Ferrolap 自己构造 `ParquetSource`，必须显式装上 `CachedParquetFileReaderFactory`，DataFusion 默认的读取工厂不带缓存（存储设计 r3.15 §7）。文件不可变、路径唯一，缓存不需要失效机制。通用数据块缓存（foyer）在阶段 3。行存的本地 serving 缓存是阶段 1 行存引擎的一部分，不要等阶段 3 的通用块缓存。
- **HSAP（正式交付，排期已拍板，见 §2.3 / §10.1 Q2）**：
  - **阶段 0（单机 MVP）**：不交付生产行存引擎。`point_lookup`、`EngineKind::Row | Hybrid`、`orientation` 是正式可测试接口，由内存或测试替身锁定契约（M1 验收接口；用户可见报错见 M2）。`PRIMARY KEY` / `orientation` / `clustering_key` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回。阶段 0 写入仍是 Duplicate；对尚未实现的 PRIMARY KEY / UNIQUE KEY 表或 `orientation=row|hybrid` 的写入必须明确报错，不能静默当 Duplicate。`ferrolap-storage-row` 在阶段 1 创建，阶段 0 只预留目录。
  - **阶段 1（存算分离，多节点必须配对象存储）：HSAP v1 必达**。实现 `ferrolap-storage-row`。行存事实来源仍是对象存储上的不可变文件 + 元数据快照（同一套 `TableHead` / `data_epoch` / `TxnManager` / `CommitExtras` / `Committer`，不另起事务栈）；计算节点本地只做 serving 缓存，禁止把节点本地 LSM 当作系统事实来源。**主键表、主键索引、行存点查同一阶段交付。** `TableReader::point_lookup` 支持单点等值和批量 IN。查询侧走 PointLookup 计划算子（见下）。列存 DelVector 仍在阶段 2；阶段 1 的按 PK 的 DELETE / UPSERT 用行存墓碑或“同一 Snapshot 内主键最新一行”，不复用列存 DelVector。**按 PK 的 UPSERT / DELETE 同时作为阶段 1 必达**，不降级、不推到阶段 2；只读点查不算完整 HSAP v1。`UNIQUE KEY` 映射到同一套主键实现（Q13），冲突检测在提交批次里做。热缓存下单点 PK get 应达到在线服务可用的毫秒级，具体 SLO 由性能基准工程师确定。行存自带 serving 缓存，不把阶段 3 的通用数据块缓存整体提前。格式已定为自研不可变 `RowSegment` + `PkIndexV0`（索引根挂在 Snapshot 的 `ManifestKind::PkIndex` 列表，表头不加 `unique_index_root`）；禁止本地 LSM 当事实来源。
  - **阶段 2：HSAP v2 必达（行列混存）**。`orientation = hybrid` 必须显式声明，不是默认：同一张表行存服务点查、列存服务分析，可见性仍归同一 Snapshot。二级索引等增强可放在这之后，不挡 v2。
  - **默认形态**：系统默认仍是 `orientation = column` 的 Duplicate 列存表。阶段 1 带 `PRIMARY KEY` 或 `UNIQUE KEY` 的表默认 `orientation = row`。`hybrid` 不是默认。
  - **UNIQUE KEY 映射（产品经理 Q6，本文 Q13）**：阶段 1 不实现独立的 Unique 存储模型，也不提供 Merge-on-Read Unique（与架构决策文档 §6 建议一致）。`UNIQUE KEY` 与 `PRIMARY KEY` 共用 `ferrolap-storage-row`、同一套主键索引、`point_lookup` 以及按键的 UPSERT / DELETE。catalog 保留用户写下的 `keys_type`（`UNIQUE_KEYS` 或 `PRIMARY_KEYS`），以便 `SHOW CREATE TABLE` 还原原语法。`UNIQUE KEY (cols)` 的列就是表的键，等价于 `PRIMARY KEY (cols)`。MySQL 式二级 UNIQUE 约束、一张表多个 UNIQUE 索引，阶段 1 不支持，解析后明确报错。`REPLACE` / `REPLACE_IF_NOT_NULL` 等 Unique 聚合列语义阶段 1 不做，只做全行 UPSERT。
  - **索引根与格式（存储 r3.9 / r3.12）**：唯一索引根挂在 Snapshot 的 `ManifestKind::PkIndex` 列表（一份 base，外加若干 delta），不挂表头；`TableHead` 不加 `unique_index_root`。格式为自研 `PkIndexV0`（`data/<uuidv7>.pkidx`），对象存储上由存储层维护，不进 MetaStore，必须进入该 Snapshot 可达集合。
  - **可见性**：每条语句绑定开始时最新的已提交 Snapshot；本会话已提交的行，在后续点查中必须可见，不读未提交行。
  - **`TableSummary` / 文件数上限 / `ADMIN COMPACT`**：见 §10.1。`num_rows` 只计可见行；`max_files_per_table` 计入 RowSegment 与 PkIndex 文件；`ADMIN COMPACT TABLE` 阶段 1 覆盖行存。

  - **点查路径**：必须进入执行计划，做成 PointLookup 算子（EXPLAIN、权限、语句快照、投影/残余谓词、以及以后的 DataFusion 孤岛 / Processor 迁移都需要它）。该算子执行时短路调用存储的 `TableReader::point_lookup`（或等价的 `PointLookup::lookup`），不得再走 scan + filter，也不得从协议层绕过规划器直接调存储。带 join 或其他算子时，PointLookup 只是计划里的一个源算子。语句级快照与分析查询一致。`FunctionRegistry` 不变。点查走现有 MySQL `COM_QUERY` 即可，不必为 HSAP 提前做 PostgreSQL。
  - **GC 与可达性**：行存数据文件和 PK 索引必须进入**同一 Snapshot 可达集合**（按 kind 分 Manifest，或同一 TableHead 下的兄弟 Manifest；TableHead 只有一个当前 Snapshot 指针），以免被 GC 误删。GC / 快照 / TRUNCATE 的 `data_epoch` 规则同样适用；冲突重试仍要重新绑定快照，epoch 变化不重试。
  - **删除表示**：阶段 1 的 PK DELETE / UPSERT 用行存自己的墓碑或“同一 Snapshot 内主键最新一行”，不复用列存删除向量（DelVector）。列存 DelVector 仍在阶段 2；混存表在阶段 2 再对齐两边删除的可见性。
  - **GC**：行存数据文件和主键索引文件必须进入同一 Snapshot 的可达集合（按 kind 分 Manifest，或 Snapshot 引用的兄弟 Manifest；TableHead 只有一个当前 Snapshot 指针）。GC 只能删除所有保留快照都不可达的文件，并继续遵守进行中事务和 UUIDv7 宽限期。行存 compaction 的新文件必须先进入新 Snapshot，旧文件才能回收。TRUNCATE 仍是 `data_epoch + 1`，进行中的行存提交同样返回 `Conflict`，不得 rebase。格式为自研不可变 `RowSegment` + `PkIndexV0`，许可证 Apache-2.0。行列共存双写、必须有主键、点查走行存。
- **物化视图**：采用 Dynamic Table 增量刷新模型（架构决策文档第 9 节），**MVP 不纳入**。预留的部分包括：`SnapshotDiff::changes_between`（M4 实现并测试，作为增量变更源）、后台任务框架（MVP 用于 GC，将来用于刷新调度）、低优先级调度组（§3.5）。`CREATE DYNAMIC TABLE` 在 MVP 中报 `Unsupported`。

## 6. MySQL 协议接入

全部实现在 `ferrolap-protocol-mysql` 中，对核心只调用 `QueryBackend`。

### 6.1 连接与握手

- 监听 `mysql.port`，默认 **9030**（已决策）。
- Server Greeting（Protocol 10）：`server_version` 可配置，默认 `8.0.33-ferrolap`（已决策，§10.1 Q6）。不要在默认值上拼接产品版本号；产品版本放在 `@@version_comment`（或等同 Ferrolap 变量）。握手**总是**声明 `CLIENT_DEPRECATE_EOF`（接受上游行为，以此关闭原 §10.2 P6 对是否开启该位的产品悬念）。M5 签收时 capability 至少包含 `CLIENT_PROTOCOL_41`、`CLIENT_SECURE_CONNECTION`、`CLIENT_PLUGIN_AUTH`、`CLIENT_CONNECT_WITH_DB`、`CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`、`CLIENT_MULTI_STATEMENTS`；默认 collation 为 `utf8mb4_general_ci`（id 45）。P4 曾按上游握手上线：collation 写死 33，暂缺 `CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`、`CLIENT_MULTI_STATEMENTS`，并登记为已知差异。后三位已在 P6 补上；问候默认 collation 已改为 45（`utf8mb4_general_ci`，fork `a09f66c0`）。
- 阶段 0 不支持 TLS，不声明 `CLIENT_SSL`。JDBC 需设置 `sslMode=DISABLED`。P4 激活已 pin 的 opensrv-mysql 时必须 `default-features = false`，不得为此打开 `tls`。
- 连接属性记入 `ClientInfo`。宿主与连接属性放在已有的 `ClientInfo` / `SessionOptions`，不要再塞进 `Principal`。
- 客户端断连后，取消该连接上已接纳、仍在执行的语句（走已有 `CancellationToken`），不要故意跑完。协议前端必须在连接任务退出时调用 `close_session`（含 QUIT、错误、取消、对端掉线）。这改口 #52 目前「拿到 `Arc<SessionState>` 的语句会跑完」的临时读法，并与测试计划 M5「查询执行中断开连接 → 查询被取消」对齐。漏调 `close_session` 导致进程行泄漏，视为实现缺陷。执行期间的断连检测按 2026-11-27 Q12 定案落地：fork 命令循环在 `on_query` 执行期间预读（不 peek，缓冲有上限），仅 FIN、连接重置类错误或完整 `COM_QUIT` 触发连接的 `CancellationToken`；管线式数据不取消；写失败同样取消；细节见 `docs/reference/compatibility-differences.md`。

### 6.2 认证

- 阶段 0 使用 `mysql_native_password`；问候包默认插件固定为此插件。所有用户（含未知用户）只接受该插件：客户端首包声明的插件名不是 `mysql_native_password` 就发 AuthSwitchRequest（带本连接随机 salt），不管首个应答是否为空；丢弃首包内容，只用切换后的应答校验。客户端没有 `CLIENT_PLUGIN_AUTH` 时按 `mysql_native_password` 处理；插件名相同就直接校验。切换与否只看客户端插件名，与用户无关；失败一律 1045，避免按用户枚举插件（2026-11-27 P5 定案，改口 Q3.1「严格按上游规则」；仍不实现 `caching_sha2_password`，不引入 rsa、不开 tls）。不要按用户配置变化默认插件（阶段 0 只有这一种）。用户来自配置 `[[auth.users]]`。
- `password_sha1` 编码采用 MySQL `mysql.user` 的 `*HEX` 形式：值为 `SHA1(SHA1(password))` 的 40 位十六进制，可选前导 `*`，输入大小写不敏感，入库后规范成不带 `*` 的大写 40 位。空字符串仍表示空密码。不要存单次 `SHA1(password)`（泄漏后可直接完成 `mysql_native_password` 应答）。
- 校验放在 `Engine::authenticate`。扩展 `Credential`：增加 `plugin`、`scramble`、`auth_data`；协议路径必须走这三项，不得把线上口令还原成明文填进现有的 `password` 字段。`password` 只留给非线协议调用方（若暂不需要可空）。前端只做握手、AuthSwitch、把线上字节交给 backend，不在 `protocol-mysql` 里读 `[[auth.users]]` 做比对。scramble 比对的纯函数可放在 `ferrolap-protocol-mysql`，由 `Engine::authenticate` 调用；用户查找、空密码策略和错误码由 Engine 统一出口。
- 未知用户与错误密码一律 `AccessDenied`（1045 / 28000），错误文案不得泄露用户是否存在。未知用户也走同一条校验路径：用固定的假 `*HEX` 值做完整的 `mysql_native_password` 计算再比对，结果一律失败；比对为手写的定长逐字节异或。阶段 0 只承诺「错误文本、错误码和计算路径一致」，不承诺严格恒定时间（2026-11-27 P5 定案）。
- 底层 `MysqlFrontend::start` / `ProtocolFrontend::serve` 不检查空密码监听策略，由调用方负责；ferrolapd 及其他发布的二进制只能经 `start_mysql` / `assemble_frontends` 开监听。不给 `QueryBackend` 暴露账号信息（2026-11-27 P5 定案）。
- 空密码策略（对 §7.3 / Q-T12「只写了 root」的收紧）：任一账户（含缺省的隐式 root）`password_sha1` 为空且监听非回环时拒绝启动；启动后仍按配置校验，空密码账户只有客户端按空密码证明通过才成功。
- `Principal` 只保留用户名。`open_session` 应保存用户名（供 `CURRENT_USER` / PROCESSLIST），不得再丢弃 `Principal`。
- 问候包和 AuthSwitchRequest 共用本连接随机生成的 20 字节 scramble。每个字节均为 1–127 范围内的 7 位 ASCII 值，排除美元符号（`$`）。
- P4 / P5 切割：P4 只覆盖 `authenticate()` 恒为 false，带上默认插件并走上游 AuthSwitch；哈希校验留到 P5。P4 必须覆盖 `salt()` 为每连接随机（上游默认是固定字节），并覆盖 `version()` / `connect_id()`。在 Q2 落地之前，以及生产 `Engine` 在 P5 前，`authenticate` 不得返回 Ok（#52 继续拒绝）。P4 认证恒失败时 errno 可以暂时是上游写死的 1698，必须登记；P5 起错误密码 / 未知用户必须是 1045 / 28000，且必须在 `authenticate` 可以返回 Ok 之前合入 fork。
- MySQL 8 客户端默认插件为 `caching_sha2_password`，服务端按上面的统一规则返回 `AuthSwitchRequest` 切换到 `mysql_native_password`。
- **P5 实测**：本机 CLI 9.7.4.1 与链接同版本客户端库的 mysqlclient 默认组 6/6 在收到 AuthSwitch 后报客户端 2059，服务端无认证终包（缺插件目录）。配置插件目录的两种客户端，以及同时指定插件目录和 `--default-auth=mysql_native_password` 的 CLI 对照，正确口令均连通（3/3），客户端首个登录包即使用 `mysql_native_password`。`authswitch` 组在提供插件目录或内置插件的前提下强制客户端首个登录包为 `caching_sha2_password`，同一连接内按序完成 `AuthSwitchRequest(mysql_native_password)` 与认证 OK，4 个客户端正确口令均连通：CLI 9.7.4.1、mysqlclient 2.3.2（链 9.7.4.1）、Connector/J 9.7.0、PyMySQL 1.2.4。默认组 2059 不否定「仅靠 AuthSwitch 可连通」。详见[验收记录](../test/m5-acceptance.md#3-s8-p5-认证分组)和[连接指南](../user-guide/connect.md)。若后续需要提前做 `caching_sha2_password`（不依赖 TLS 的 RSA 交换）：先回来单独授权新 crate（例如 `rsa`）或打开 opensrv `tls`；未授权前不得实现该路径，也不得为此打开 `tls`。
- `caching_sha2_password` 的完整支持原计划与 TLS 一起在阶段 1 做。

### 6.3 命令支持

| 命令 | 阶段 0 | 说明 |
| --- | --- | --- |
| `COM_QUERY` | M5 | 支持多语句（`CLIENT_MULTI_STATEMENTS`） |
| `COM_INIT_DB` / `COM_PING` / `COM_QUIT` / `COM_FIELD_LIST` | M5 | |
| `SHOW [FULL] PROCESSLIST`、`KILL [QUERY\|CONNECTION] id`（MySQL 协议 SQL） | M5 S4 已实现 | 按 Q13 返回 8 列并以握手连接编号寻址。裸 `KILL` 关闭连接，`KILL QUERY` 取消当前语句并保留连接 |
| `COM_PROCESS_INFO` / `COM_PROCESS_KILL` | 已接入会话层 | 分别等同普通 `SHOW PROCESSLIST` 和 `KILL CONNECTION`。未知连接返回 1094 / HY000，终止自身先回 OK 再关闭 |
| `COM_STMT_PREPARE/EXECUTE/CLOSE/RESET` | M7 | JDBC 默认在客户端拼接参数；Go 驱动默认使用服务端预处理，所以 M7 必须实现；结果用二进制行协议 |
| `COM_STMT_SEND_LONG_DATA`、`COM_CHANGE_USER`、`COM_RESET_CONNECTION` | 不支持 | 返回 1047 |
| `LOAD DATA LOCAL INFILE` | 不支持 | 用 Stream Load 代替 |

`COM_QUERY` 多语句在 **P6** 落地，P4 不提前做：在协议层拆开，对 `QueryBackend` 多次 `execute`，按顺序写出多个结果集；不要扩展 `execute` 一次返回多个 `QueryOutput`。核心继续「一次一条」（现有会话层对多语句返回 Unsupported，可保持，由协议层拆分）。中途失败：已成功的结果仍发给客户端，随后跟 ERR，停止后续语句。P6 实现多语句时，握手必须声明 `CLIENT_MULTI_STATEMENTS` 与 `CLIENT_MULTI_RESULTS`。客户端未声明 `MULTI_STATEMENTS` 却发来带分号的多语句：拒绝并报错，不得静默只跑第一条，也不得全部执行。P6 已按上述规则落地；会话层对未经拆分的整段多语句仍返回 Unsupported。与事务语句组合时仍是「每条语句独立提交」（#53 / §6.7）。

`COM_FIELD_LIST`：已实现。ferrolap 只在当前会话数据库查表，协议传入的完整名称作为表名，不支持限定名。按 LIKE 规则过滤列名。空通配符返回全部列。未选择数据库返回 1046，未知表返回 1146。响应按客户端能力以 EOF 或 `0xfe` OK 结束。

未支持命令返回 1047 / 08S01（`Unknown command`）。`COM_STMT_SEND_LONG_DATA` 及未知语句 ID 的 `COM_STMT_EXECUTE` 返回该错误后，连接仍可继续使用。

### 6.4 结果集编码

- ColumnCount → ColumnDefinition41 ×N → 文本行 → OK/EOF；按 `RecordBatch` 逐批编码写出，不在内存中物化整个结果集。
- 值格式：`DECIMAL` 按 scale 补零；`DATE` = `YYYY-MM-DD`。编码到非法年份时该语句失败，返回 `Unsupported`（1235 / 42000）。合法范围对齐 MySQL DATE：`1000-01-01` 至 `9999-12-31`（含四位但小于 1000 的年份，如 `0001-01-01`，以及超出四位或负的年份，同样拒绝）。不要饱和，不要按 ISO 写出。不涉及 Q-T13 时区。#50 单测里对 `0001-01-01` 的期望需随本裁定修改。
- `DATETIME` 仅当微秒部分非零时追加 6 位（`YYYY-MM-DD HH:MM:SS` 或 `YYYY-MM-DD HH:MM:SS.ffffff`），不要始终输出 6 位。阶段 0 的 DATETIME 是 `Timestamp(µs)`，没有列级 FSP；不按会话变量截断。以后若增加 `DATETIME(n)` 再另定。
- `FLOAT` / `DOUBLE` 文本维持 #50 的 Rust 最短十进制（`2.0` → `2`）。本节未规定与 MySQL / DataFusion 对齐的显示；与 mysql CLI 的显示差异登记为已知差异。
- `BOOLEAN` = `1/0`；NULL 编码为 `0xFB`。编码前先把 `Dictionary`、`Utf8View`、`LargeUtf8` cast 成基础类型。
- `Affected` → OK 包。

### 6.5 类型映射

| Ferrolap SQL | Arrow | MySQL 列类型 | charset | decimals |
| --- | --- | --- | --- | --- |
| BOOLEAN | Boolean | `TINY`（len=1） | 63 | 0 |
| TINYINT / SMALLINT / INT / BIGINT | Int8/16/32/64 | `TINY` / `SHORT` / `LONG` / `LONGLONG` | 63 | 0 |
| FLOAT / DOUBLE | Float32/64 | `FLOAT` / `DOUBLE` | 63 | 31 |
| DECIMAL(p,s)，p≤38 | Decimal128 | `NEWDECIMAL` | 63 | s |
| DATE | Date32 | `DATE` | 63 | 0 |
| DATETIME | Timestamp(µs) | `DATETIME` | 63 | 6 |
| CHAR / VARCHAR / STRING | Utf8 | `VAR_STRING`；STRING 按 `BLOB` 长度报告 | 45 | 0 |
| VARBINARY | Binary | `BLOB` | 63 | 0 |
| JSON | Utf8 | `JSON` | 45 | 0 |

不支持 LARGEINT、无符号整数列、Decimal256（已决策）；不支持 ARRAY/MAP/STRUCT。类型码映射放在 `protocol-mysql` 中；PostgreSQL 前端的 OID 映射见[阶段 3 PostgreSQL 协议设计](phase3-postgresql-protocol.md)第 7 节。

结果列须传 `LogicalType`。放在 `QueryOutput::Rows` 的 Arrow schema 字段元数据里（约定稳定键，例如 `ferrolap.logical_type`），不要另搞一套结果 API。查询 / 会话在生成结果 schema 时写入。前端调用已有的 `column_for_field_as`。不传时 Utf8 仍报 STRING（#50 现状），这不能作为 M5 类型映射的最终行为；JSON / `CHAR(n)` / `VARCHAR(n)` 必须在 M5 类型表验收前传到编码器。

列定义已由 fork `66c6cd05` 为 `Column` 增加 charset / decimals 字段，`opensrv_columns` 把 P1 已按上表算好的值写入 ColumnDefinition41：字符列 45、VARBINARY 等 63；FLOAT/DOUBLE 的 decimals 为 31，DECIMAL 为 scale，DATETIME 为 6，其余为 0。P4 走上游 `QueryResultWriter` 时字符列曾写成 33、decimals 恒为 0。

`COM_FIELD_LIST` 与 SELECT 共用这套列定义转换。字段列表写出目录表名，并在每个列定义末尾附上 `0xfb` 默认值标记。

### 6.6 错误码映射

| ErrorKind | errno | SQLSTATE |
| --- | --- | --- |
| Parse（SQL 语法错误） | 1064 | 42000 |
| InvalidArgument（参数 / 配置非法：配置 TOML 解析失败、`auth.users` 重名、`listen_ip`、时长格式、宽限期检查、空 label） | 1210 | HY000 |
| NoDatabaseSelected（会话尚未选择数据库） | 1046 | 3D000 |
| DatabaseNotFound | 1049 | 42000 |
| TableNotFound | 1146 | 42S02 |
| ColumnNotFound | 1054 | 42S22 |
| AlreadyExists（表 / 库） | 1050 / 1007 | 42S01 / HY000 |
| AlreadyExists（Label） | 1105 | HY000 |
| AlreadyExists（主键 / Unique 键冲突） | 1062 | 23000 |
| AccessDenied | 1045 | 28000 |
| Unsupported | 1235 | 42000 |
| Conflict（并发提交冲突且重试用尽） | 1105 | HY000 |
| ResourceExhausted（如数据文件数超限、导入并发或内存合计超限） | 1105 | HY000 |
| Timeout（查询 / 导入 / 事务超过截止时间） | 3024 | HY000 |
| Cancelled（`KILL QUERY` 等） | 1317 | 70100 |
| 其他（Internal） | 1105 | HY000 |

`InvalidArgument` 对应 MySQL 的 `ER_WRONG_ARGUMENTS`（1210），只用于参数 / 配置值非法；`Parse` 只用于 SQL 语法错误，不借来表示配置错误。不属于它的情形保持原类别：`[postgres] enabled=true` 为 `Unsupported`，任一账户（含缺省的隐式 root）空密码且监听非回环为 `AccessDenied`，读配置文件的 I/O 错误、数值溢出（合法时长单位下的数值或乘法溢出、超时上限求和溢出；非法单位优先归 `InvalidArgument`）以及 Snapshot / Manifest / TableHead 的格式解码错误为 `Internal`（M1 P1，架构师 2026-11-20 结论第 4、5 项）。

begin 阶段遇到重复 label 时，错误消息为 `label '<label>' already used by txn <id> (<state>)`（元数据 §3.6.3，`retryable=false`）；Stream Load HTTP 按数据接入 §3.3 返回 `Label Already Exists` 及 `ExistingJobStatus`。

`Conflict` 和 `ResourceExhausted` 虽然都映射到 1105，但错误信息中写明原因；Stream Load 响应的 `Status` 为 `Fail`，`Message` 给出具体原因。`Timeout` → 3024 / HY000、`Cancelled` → 1317 / 70100 已决策（存储架构 A4）。阶段 1 主键 / Unique 冲突使用独立的 `AlreadyExists`（与表/库已存在区分），映射为 1062 / 23000（`ER_DUP_ENTRY`），不得当成表头 `Conflict` 的成功重试。

### 6.7 客户端兼容的最低要求

| 客户端 | 典型探测语句 | 处理 |
| --- | --- | --- |
| `mysql` CLI | `select @@version_comment limit 1`、`SELECT DATABASE()`、`show databases/tables` | 系统变量 + SHOW |
| Connector/J 8.x/9.x | `SELECT @@session.auto_increment_increment, @@character_set_*, @@collation_*, @@init_connect, @@interactive_timeout, @@license, @@lower_case_table_names, @@max_allowed_packet, @@net_write_timeout, @@performance_schema, @@sql_mode, @@system_time_zone, @@time_zone, @@transaction_isolation, @@wait_timeout`；`SET NAMES utf8mb4`；`SET character_set_results = NULL`；`SET autocommit=1` | `VarProvider` 系统变量表；MySQL 形态的未知系统变量接受并给 warning（不含 `datafusion.*`，见表下） |
| PyMySQL / Go 驱动 | `SET NAMES`、`SET AUTOCOMMIT`；Go 驱动用 `COM_STMT_*` | M5 / M7 |
| DBeaver / BI | `SHOW VARIABLES LIKE`、`SHOW FULL COLUMNS`、`SHOW WARNINGS`、`SELECT CONNECTION_ID()`、`information_schema.*` | M7 |
| 事务语句 | `BEGIN` / `COMMIT` / `ROLLBACK` | 接受，但每条语句独立提交 |

探测语句清单维护在 `tests/clients/probe_queries.md`（由测试经理在 M5 前起草，本回写不创建该文件）。

opensrv 对精确匹配 `SELECT @@max_allowed_packet` 会拦截并写死 67108864，不走 `on_query`。登记为已知差异或 compat 项，避免与系统变量表冲突。

公开 `SET` 语义仍是 MySQL 系统变量与客户端探测（`SET NAMES`、`SET @@...`、`SET autocommit` 等），走 `VarProvider`。「未知 `SET` 接受并给 warning」只覆盖 MySQL 形态的未知系统变量，不覆盖 DataFusion 配置项。变量名以 `datafusion.` 开头的语句（包括 `datafusion.execution.*`、`optimizer.*`、`sql_parser.*`、`catalog.*`、`runtime.*`、`explain.*` 等全部前缀，无论写成一段还是多段标识符）返回 `Unsupported`（1235 / 42000）：不得走「未知 `SET` 接受并 warning」（配置会被忽略，上游用例会假绿）；不要用 1064，除非该语句按 MySQL 方言已经解析失败；不要把已识别的 `datafusion.*` 当成 `InvalidArgument` 1210。全量或子集都不转发，以免把引擎内部配置泄漏为产品 API。理由包括：用户 SQL 表面是 MySQL 兼容加 OLAP DDL，不是 DataFusion SQL；会话必须保持 `datafusion.sql_parser.enable_ident_normalization = false`（G-15）；`target_partitions` 等与自有调度 / 后续 Cascades 不一致。测试工具若在进程内、SQL 之外注入 DataFusion 配置，只是试验装置，不构成会话 SQL 配置模型。（架构师 2026-11-27 裁定：不放行 DataFusion 配置 `SET`。）

### 6.8 标识符规则（已决策：先按 MySQL 兼容，为 PG 预留）

- `ferrolap-sql` 定义 `IdentifierPolicy` trait，由协议前端通过 `SessionOptions.ident_policy` 为每个会话选择：
  - **`MySqlPolicy`（MVP 唯一实现）**：库名、表名大小写敏感（与 MySQL `lower_case_table_names=0` 一致）；列名、别名匹配时大小写不敏感，输出保留定义时的写法；反引号用于引用标识符。
  - **`PgPolicy`（阶段 3 预留）**：未加引号的标识符转小写，双引号内保留原样（即 DataFusion 默认的规范化行为）。
- 实现上，MySQL 会话关闭 DataFusion 的标识符规范化（`enable_ident_normalization = false`），在绑定前把列引用改写成 catalog 中的规范名。列名查找与 DDL 列名查重必须共用 `column_matches`。
- 列名折叠使用 `fold = to_uppercase().to_lowercase()`，不做土耳其语定制或 Unicode 规范化。ß 与 SS 等价，词尾 sigma ς 与 σ、Σ 等价，I、i、ı 等价。İ 与 i 不等价，İ 与 `i + U+0307` 等价，ẞ 与 ß 不等价。预组的 é 与分解的 `e + U+0301` 不等价，é 与 e 也不等价。
- 折叠映射来自 Rust 标准库的 Unicode 表。`mysql_unicode_folding_approximation_boundaries` 与 §6.8 的折叠用例共同锁定这些边界。工具链升级若改变断言结果，回归检查须失败，等价关系的变更须先单独裁定。完整折叠表是后续的显式升级，须先评估依赖与许可证。

## 7. 对外接口

### 7.1 SQL 子集

**DDL**

```sql
CREATE DATABASE [IF NOT EXISTS] db;
DROP DATABASE [IF EXISTS] db [FORCE];
USE db;

CREATE TABLE [IF NOT EXISTS] db.lineorder (
    lo_orderkey   BIGINT NOT NULL,
    lo_orderdate  DATE   NOT NULL,
    lo_revenue    DECIMAL(15,2),
    lo_comment    VARCHAR(128) COMMENT '...'
)
DUPLICATE KEY(lo_orderkey, lo_orderdate)       -- 本例须显式指定：默认键会包含不满足 p≥38 的 lo_revenue
DISTRIBUTED BY HASH(lo_orderkey) BUCKETS 8     -- 可省略：RANDOM，BUCKETS = CPU 核数
PROPERTIES ("orientation" = "column");         -- Duplicate 默认 column；hybrid 阶段 2 且须显式声明

DROP TABLE [IF EXISTS] t;
TRUNCATE TABLE t;
SHOW DATABASES; SHOW TABLES; SHOW CREATE TABLE t; DESC t; SHOW FULL COLUMNS FROM t;
SHOW VARIABLES [LIKE ...]; SHOW PROCESSLIST;   -- M2 会话层即可列出；M5 对齐 MySQL 协议与客户端
KILL QUERY id;                                -- M2 会话层可取消本进程内查询；M5 对齐协议
ADMIN COMPACT TABLE t;                         -- 手动触发数据 Compaction（不受 enabled 开关限制）
```

**排序键与键列（Q-T14）**：仅在未写任何 KEY 子句时，按列定义顺序取前 `min(3, 列数)` 列作为默认排序键，不跳过非法类型，也不补 `NOT NULL`。其中任一列类型非法，`CREATE TABLE` 失败。显式 `DUPLICATE KEY` 必须按定义顺序列出前 K 列（K≥1），允许 K>3。指定 `PRIMARY KEY` 或 `UNIQUE KEY` 的表不采用此默认。M2 不增加 `ORDER BY` 排序键语法。

- 允许的排序键 / 键列类型：BOOLEAN、TINYINT、SMALLINT、INT、BIGINT、DECIMAL(p,s)（p≥38）、DATE、DATETIME、CHAR、VARCHAR。阶段 0 类型本身拒绝 p>38，因此现有类型约束下可作为键的 DECIMAL 实际为 p=38。
- 禁止 FLOAT、DOUBLE、JSON、STRING、VARBINARY。STRING 不能做键列，差异见[兼容性差异清单](../reference/compatibility-differences.md)。
- 键列类型非法返回 `ErrorKind::InvalidArgument`（1210 / HY000），消息含列名和类型。`PRIMARY KEY` 键列必须为 `NOT NULL`，且禁止 DECIMAL。`UNIQUE KEY` 可用符合上述精度规则的 DECIMAL。

**DROP DATABASE（Q-T14）**：空库（没有仍可见的表）可直接删除；非空库未指定 `FORCE` 时拒绝，不写批次、不进入 `Dropping`，返回 `ErrorKind::Internal`（1105 / HY000，`retryable=false`），文案为 `database '<name>' is not empty; drop the tables first or use FORCE`。1064 仅用于语法错误。带 `FORCE` 时按[元数据 §3.8](metadata.md#38-drop-的级联清理回答接入-m7)逐表执行 DROP TABLE，再删库。库不存在且指定 `IF EXISTS` 时成功。若阶段 1 增加 `RECOVER`，再评估非空库无 `FORCE` 时是否可进入回收期。

以下语法返回 `Unsupported`，并在错误信息中注明计划阶段：`AGGREGATE KEY`、`PARTITION BY`、`ALTER TABLE`、`CREATE INDEX`、`CREATE MATERIALIZED VIEW`、`CREATE DYNAMIC TABLE`、`CREATE EXTERNAL CATALOG`。阶段 0 的全部 `ALTER TABLE` 均返回 1235 / 42000。以后实现 ALTER（含 M7 可选的 `ADD/DROP COLUMN`）时，删除排序键或分布列须有单独规则，默认不得允许。

`UNIQUE KEY` / `PRIMARY KEY` 以及 `orientation` / `clustering_key` 在阶段 0 **解析并写入 catalog**。Unique / PK 约束与点查在阶段 1 生效，且 `UNIQUE KEY` 映射到与 `PRIMARY KEY` 同一套行存实现（Q13）；`orientation=hybrid` 在阶段 2 生效且须显式声明。

**写入门禁（Q-T18）**：M2 的 `INSERT ... VALUES` 与 `INSERT ... SELECT` 在写入开始处用目标表的 `TableMeta` 调用现有 `ensure_phase0_write`。仅 `keys_type=DupKeys`、`primary_key` 为空且 `orientation=column` 的表可写。门禁拒绝时返回 `ErrorKind::Unsupported`（1235 / 42000）；1062 / 23000 用于阶段 1 的键冲突。PK / UNIQUE / 非空 `primary_key` / `orientation=row` 使用现有阶段 1 措辞，`orientation=hybrid` 使用现有阶段 2 措辞。`CREATE` / `SELECT` / `SHOW` / `DROP` / `TRUNCATE` 不走这道门禁；阶段 0 对所有表均不支持 `UPDATE` / `DELETE` / `INSERT OVERWRITE`。

Stream Load / `FILES()` 仍在 M6，同样使用 `ensure_phase0_write`。`FILES()` 若仅为 `INSERT ... SELECT` 的数据源，M2 的 SQL 写入门禁已覆盖目标表；M6 重点验收不走 SQL INSERT 的 Stream Load HTTP 路径。阶段 1 点查不得全表扫描的验收不在 M2。

**DML**：`INSERT INTO t [(cols)] VALUES ... / SELECT ...`；`INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet|csv')`（MVP 只读本地路径，受 `storage.files_allowed_dirs` 白名单限制；阶段 1 支持读 S3，凭证用 Secret 对象或 AWS 默认凭证链，§10.1 A3）。COPY INTO 与 Stage 在阶段 2。阶段 0 不支持 `UPDATE`、`DELETE`、`INSERT OVERWRITE`。阶段 1 随 HSAP v1 **必达**按 PK 的 UPSERT / DELETE（用行存墓碑或同一 Snapshot 内主键最新一行，不复用列存 DelVector；`UNIQUE KEY` 表走同一路径，见 Q13）。`TRUNCATE TABLE` 提交空 Snapshot 且 `data_epoch + 1`；进行中导入提交必须返回 `Conflict`，不得把行写回清空后的表（§5.4，P-c）。`VARCHAR(n)` 按字符计长，utf8mb4 下最多占用 4n 字节，检查函数在 `ferrolap-types`（存储架构 A3）。

**查询**：DataFusion 支持的 `SELECT` 全集；`EXPLAIN [ANALYZE]`。

**函数**：DataFusion 内置函数，加第一批 MySQL 兼容函数（`ifnull`、`if`、`date_format`、`str_to_date`、`unix_timestamp`、`from_unixtime`、`curdate`/`now`、`datediff`、`date_add`/`date_sub`、`concat_ws`、`substring_index`、`database()`、`version()`、`connection_id()`、`last_insert_id()`）。清单维护在 [`docs/reference/sql/functions.md`](../reference/sql/functions.md)（取代早先写的 `docs/compat/functions.md`），避免兼容面无限扩大（架构决策文档风险 4）。

### 7.2 HTTP 接口

监听 `http.port`，默认 **8030**。

| 接口 | 说明 |
| --- | --- |
| `GET /api/health` | 存活 / 就绪检查 |
| `GET /metrics` | Prometheus 指标：连接数、QPS、查询耗时、导入量、各表文件数和 Manifest 数、GC 与 Compaction 统计、快照缓存和 Parquet 元数据缓存命中率。已落地部分与本片边界见存储设计 r3.19 §7.4。 |
| `PUT /api/{db}/{table}/_stream_load` | Stream Load |
| `GET /api/_load_error_log?file=<txn_id>` | 下载 Stream Load 错误明细（#143，ErrorURL）；存放位置、格式、保留与返回条件以数据接入设计 §8.5 为准 |
| `POST /api/{db}/{table}/_compact` | 手动触发数据 Compaction，与 `ADMIN COMPACT TABLE` 等价；鉴权同 Stream Load；同一表已有 Compaction 在运行时不重复启动；立即返回 JSON（`Status`、`TxnId`、`Message`），不等待完成（存储 r3.15 §6.5） |

Stream Load 兼容范围（导入逻辑在 `ferrolap-load`，`ferrolap-http` 只做 HTTP 适配）：

- **认证与流**：HTTP Basic 认证；正确处理 `Expect: 100-continue`；请求体按流解码，默认上限 10GB。
- **header**：`label`（幂等，库内唯一，保存 3 天）、`format`（csv/json）、`column_separator`、`row_delimiter`、`columns`（列名映射；列映射表达式由 `ferrolap-sql` 解析，§10.1 A2）、`skip_header`、`enclose` / `escape`（CSV 引号与转义）、`strip_outer_array`、`read_json_by_line`（按行 JSON）、`max_filter_ratio`（默认 0）、`strict_mode`（默认 `false`：类型转换失败的非 NULL 值写为 NULL；`true` 时该行计为过滤行）、`timeout`。`where` 等其余 header 的范围以数据接入设计为准；语义性的不支持 header（如 `merge_type`、`partial_columns`）必须报错，不能静默忽略。
- **超时**：`timeout` 默认 10m（`http.stream_load_default_timeout`），上限为 `http.stream_load_max_timeout`（默认 30m）。客户端传入的 `timeout` 超过上限时**按上限截断**，导入照常进行，并在响应中加 `Warnings` 字段说明（例如 `["timeout 7200s exceeds stream_load_max_timeout, clamped to 1800s"]`）。导入事务的截止时间不超过 `storage.txn_timeout`。
- **准入与内存**：与查询共用准入控制器，并发受 `max_concurrent_loads` 限制，超出返回 `ResourceExhausted`（不排队）。内存采用 §7.3 的三层上限；超过单次有效上限提前 flush Segment，再接一次会超过合计 30% 则返回 `ResourceExhausted`。
- **两阶段提交**：阶段 1 实现（兼容方式以数据接入设计为准）。MVP 只预留接口：`TxnManager::prepare` 与事务状态 `Prepared`；请求带 `two_phase_commit: true` 时返回 `Unsupported`，响应中 `TwoPhaseCommit` 恒为 `"false"`。
- **错误日志（最小版本）**：Stream Load 错误明细与 `ErrorURL` 的存放位置、文件格式、保留与清理、下载接口、上限及返回条件，以[数据接入设计](data-ingestion.md) §8.5 为准。`Message` 中另给前 10 条错误样本。
- **响应字段**：`TxnId`、`Label`、`Status`、`Message`、`NumberTotalRows`、`NumberLoadedRows`、`NumberFilteredRows`、`LoadBytes`、`LoadTimeMs`、`ErrorURL`、`ExistingJobStatus`，另加 `Warnings`（有截断等提示时才出现）。
- **提交**：一次 Stream Load 对应一次快照提交（§5.4）。begin 时预占 label 并在 MetaStore 记为 `PREPARE` 事务，孤儿 GC 不删它的文件；提交前再核对文件仍在。启动时检查 `storage.orphan_grace_period` 大于 `max(stream_load_max_timeout, txn_timeout)` + `gc_clock_skew_margin`。

### 7.3 配置（`conf/ferrolap.toml`）

```toml
[server]
listen_host = "127.0.0.1"
io_threads = 0                 # 0 = 自动
cpu_threads = 0                # 0 = CPU 核数（查询执行运行时）
max_concurrent_queries = 64
queue_timeout = "30s"
max_concurrent_loads = 16      # 仅同步用户导入（Stream Load、INSERT、以后同步 COPY）；超出返回 ResourceExhausted，不排队；初始值待压测（A-11）
max_concurrent_background_loads = 4  # Routine Load 任务与阶段 1 异步批量导入合计；不计入 max_concurrent_loads；初始值待压测（A-11）

[mysql]
enabled = true
port = 9030
server_version = "8.0.33-ferrolap"
max_connections = 1024

[postgres]                     # 预留，阶段 3；MVP 中 enabled=true 时报错退出
enabled = false

[http]
enabled = true
port = 8030
stream_load_max_bytes = "10GB"
stream_load_default_timeout = "10m"  # 未带 timeout header 时的导入超时（已决策）
stream_load_max_timeout = "30m"  # 导入超时上限，须小于 storage.orphan_grace_period；超出的 timeout 截断到此值并返回 Warnings

[storage]
data_dir = "./data"
backend = "local"              # 生产配置显式选择 local 或 s3。s3 另需 [storage.s3] 段与 AWS_* 凭据环境变量（存储设计 §4.2）
# root = "s3://bucket/prefix"  # 阶段 1（共享数据，多节点部署必需）
format = "columnar"            # 默认列存；row 在阶段 1，hybrid 在阶段 2 且须显式声明
# 本阶段不开放下面两项用户配置，默认值在内部 ColumnarWriteOptions 中：
# write_buffer_size = "256MB"
# max_files_per_table = 10000
commit_max_retries = 10
snapshot_retention = "24h"
orphan_grace_period = "1h"     # 必须大于 max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin，否则拒绝启动
txn_timeout = "30m"             # 阶段 0 超时上限；超时与启动残留的 PREPARE 事务置为 ABORTED（P10）；未超时的 PREPARED 保留，超时的 PREPARED 由 reap_expired 回滚（A-10）
gc_clock_skew_margin = "5m"    # GC 年龄与保护判断的时钟余量（UUIDv7 时间戳）
load_memory_quota = "512MB"    # 单次导入默认上限；请求头 load_mem_limit 可覆盖
load_memory_limit = "10%"      # 单次导入不得超过进程内存的该比例
load_memory_global_limit = "30%"  # 用户导入合计：Stream Load、INSERT、以后同步的 COPY，以及阶段 1 的 Routine Load（不计入维护）
maintenance_memory_limit = "15%"  # Compaction / Manifest 合并写缓冲；达到上限提前 flush，不做 spill
non_query_memory_limit = "40%"    # 导入 + 维护合计硬顶，给查询留余量（不变式：导入≤30%，维护≤15%，之和≤40%）
meta_batch_max_ops = 1024      # 一次 write_batch / CommitExtras 项数上限
files_allowed_dirs = []

[storage.compaction]
enabled = false                # 后台自动数据 Compaction（size-tiered），默认关闭；可手动触发
manifest_merge = true          # Manifest 合并（只改写元数据），默认开启
max_manifests = 64             # 当前 Snapshot 的 Manifest 数超过该值时触发合并
target_file_size = "256MB"     # 以下为初始值，待基准验证；合法范围见存储设计 §6.5「参数」
tier_base_size = "16MB"
tier_fanout = 4
min_merge_count = 4
max_merge_count = 16           # 单次最多合并的文件数；已达 target_file_size 的文件跳过，单次最多约 4GB

[storage.cache]
snapshot_cache_entries = 1024  # 快照缓存条目数（一个表的一个版本算一条）
metadata_cache_size = "512MB"  # 写入 datafusion.runtime.metadata_cache_limit（DataFusion 默认 50MB）

[query]
target_partitions = 0
memory_limit = "70%"
query_timeout = "300s"

[security]                     # 阶段 1 实现（外部凭证 Secret，§10.1 A3）；MVP 只解析
# master_key_file = "./conf/master.key"   # 信封加密主密钥；也可用环境变量 FERROLAP_MASTER_KEY，后续可接 KMS

[[auth.users]]
name = "root"
password_sha1 = ""

[log]
level = "info"
dir = "./log"
```

`[mysql] max_connections` 已实现，默认 1024。超限时在握手前返回 1040 / 08004（`Too many connections`）。

`password_sha1` 的编码与空密码策略见 §6.2。`server_version` 默认 `8.0.33-ferrolap`，不要拼产品版本号。

所有配置项都可以用环境变量覆盖（`FERROLAP__MYSQL__PORT=9030` 形式）。`[storage.cache]` 两项占用的内存不计入 `query.memory_limit`，部署时需要一并预留。导入单次有效上限 = min(请求头 `load_mem_limit` 或 `load_memory_quota`, 进程内存 × `load_memory_limit`)。用户导入合计（含阶段 1 的 Routine Load）不超过 `load_memory_global_limit`（30%）；维护任务不超过 `maintenance_memory_limit`（15%）；两者之和不超过 `non_query_memory_limit`（40%）。30% 内部同步导入优先，Routine Load 只用余量。内存紧张时让路顺序：维护任务 → Routine Load → 同步导入。不得因 Routine Load 或维护占用内存而对正在等待的同步导入返回 `ResourceExhausted`；只有这次同步导入自身就会使**同步导入合计**超过 30% 时，才对它返回 `ResourceExhausted`。Routine Load 在阶段 1 落地，阶段 0 先把上述规则和接口留好。

**启动时拒绝启动（否则进程退出，Q-T12）**：
1. `[postgres] enabled=true`（阶段 0 尚未实现 PG 协议）；
2. 任一账户（含缺省的隐式 root）`password_sha1` 为空且监听地址不是回环（`127.0.0.1` / `::1`）；
3. `orphan_grace_period` 不大于 `max(txn_timeout, stream_load_max_timeout)` + `gc_clock_skew_margin`。

### 7.4 内嵌 API

`ferrolap-session` 提供 `Engine::open(config).execute(sql)`，供 sqllogictest、基准测试和工具直接调用，不经过任何协议。

## 8. 测试策略

### 8.1 测试层次

| 层次 | 工具 | 覆盖内容 | 运行时机 |
| --- | --- | --- | --- |
| 单元测试 | cargo nextest | 类型映射、DDL 解析、标识符策略、谓词 IR、快照与 Manifest 构造、CAS 冲突重试、MySQL 包编解码 | 每个 PR |
| 存储一致性套件 | 自研 + proptest | 同一套用例分别在 `MemEngine`、列存 + 内存后端、列存 + 本地后端上运行：写入后读出一致、快照隔离、`changes_between` 正确；在提交序列各步插入故障（kill）后重启，可见数据等于最后一次成功提交，label 状态与数据一致，孤儿文件能被 GC 清掉；运行超过宽限期的导入不被 GC 误删；Compaction / Manifest 合并与 INSERT、TRUNCATE、查询、GC 并发时结果正确 | 每个 PR（小规模），每日（大规模） |
| 本地后端持久性 | 故障注入 + `strace` 或等价手段 | `DurableLocalFileSystem` 在 rename/hard_link 之前 fsync 文件、之后 fsync 父目录；写到一半 kill 后目标 key 不存在，`list` 看不到 `#<n>` 临时文件。只在 Linux、macOS 上运行 | 每个 PR（Linux），每日（macOS） |
| 对象存储兼容 | MinIO 容器 + object_store S3 后端 | 存储一致性套件跑在 S3 语义上，验证“对象存储优先”没有被本地后端的特性破坏 | 每日 |
| SQL 回归 | sqllogictest 0.29.1 | 仓库内同一份 `.slt` 通过进程内直连和 MySQL 协议（`mysql_async =0.37.1`）执行 | 每个 PR |
| 复用上游用例 | DataFusion `.slt`（Apache-2.0） | 挑选与 SQL 语义相关的子集（排除 TPC-H/ClickBench 相关用例），保留来源和许可证声明 | 每个 PR |
| 客户端集成 | Docker 客户端矩阵 | mysql CLI 8.x / **9.x**、Connector/J 8.x / 9.x、PyMySQL、mysqlclient-python、Go 驱动、DBeaver 探测语句回放 | 真实客户端探测 100% 是 M5 / P9 总验收门禁，不作为单个协议 PR 合入门禁；协议 PR 以单元测试和 `mysql_async` 为准出。每日（全矩阵，规划） |
| Stream Load | curl + 集成测试 | CSV/JSON（含 `read_json_by_line`、`enclose` / `escape`）、label 在 begin 预占与 Aborted label 复用、过滤率与 `strict_mode`、`timeout` 截断与 `Warnings`、`max_concurrent_loads` 超限、导入内存三层上限、错误日志、大文件流式；进行中导入遇到 `TRUNCATE` 时提交返回 `Conflict`、TRUNCATE 后表仍为空 | 每个 PR |
| 基准 | 见 §8.2 | 结果正确性 + 耗时 | 每日 SF1；每周和发版前 SF10、ClickBench |
| 性能回归 | 固定机型的自托管 runner | 单条查询变慢超过 10% 告警、超过 15% 判失败；热运行几何平均变慢超过 5% 判失败；以上判定同时要求显著性检验通过、绝对变化大于 5 ms；PR 冒烟从 M4 起阻塞合入 | 每日 |

### 8.2 基准数据与许可证

- **ClickBench**：仓库许可证为 **CC BY-NC-SA 4.0**（已核实），与 Apache-2.0 不兼容。它的 DDL、查询和数据**都不拷进本仓库**。`benchmarks/clickbench/fetch.sh` 在运行时从 ClickBench 仓库的固定提交下载 DDL/查询、从官方地址下载数据集，放到 `.gitignore` 中的目录；本仓库只保存适配脚本（例如把 DDL 转成 Ferrolap 方言的转换逻辑）。
- **TPC-H**：数据由 `tpchgen`（tpchgen-rs，Apache-2.0）生成，不使用 TPC 官方工具包。对外一律称为“基于 TPC-H 的派生测试”（derived from TPC-H），结果注明“非官方、未经审计、不可与 TPC 公布的结果比较”，不使用 QphH 等 TPC 指标名称，遵守 TPC EULA 对使用 TPC 名称和发布结果的限制。查询文本不入库：主来源是 apache/datafusion `benchmarks/queries/` 的固定 commit，`tpchgen` 的 `q_and_a` 模板为备选，基准在运行时获取或生成 `.slt`，放到 `.gitignore` 中的目录（与 ClickBench 相同）；仓库内的 `.slt` 只放自写用例（已决策，见 §10.1）。正确性以独立参考引擎 / DataFusion 计算的参考结果为准，不使用 TPC 答案集。自写的 TPC-H 建表语句可以入库。
- **SSB**：数据由自写脚本把 tpchgen 生成的 TPC-H 数据转换为 SSB，不用 ssb-dbgen（各仓库都没有 LICENSE 文件，且派生自 TPC dbgen）。转换脚本和自写建表语句可以入库。查询在运行时从上游 Apache-2.0 仓库 tools/ssb-tools/ssb-queries/ 的固定 commit 获取，不入库。正确性参考以独立参考引擎为主、DataFusion 为次，两者不一致时人工裁决。报告里注明结果不可与外部 SSB 数字直接对比。
- **tpchgen 发布包内的 TPC 派生材料**：`tpchgen` 4.0.0 crate 本身是 Apache-2.0，但发布包里的 `dists.dss`（来自 TPC dbgen 的分布文件）和 `q_and_a/answers_sf1.rs`（注明派生自 TPC-H Tools）属于 TPC 派生内容。它们只作为依赖在构建时获取，不复制进本仓库；答案集不作为正确性参考。

### 8.3 CI（GitHub Actions）

1. `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`
2. `cargo deny check`（§4.4）
3. 依赖方向检查：核心 crate 的依赖图中不得出现 `ferrolap-protocol-*`、`ferrolap-storage-columnar`、`ferrolap-meta-local`、`opensrv-mysql`（`opensrv-mysql` 只允许出现在 `ferrolap-protocol-mysql`，激活时按此修正 `scripts/check-deps.sh`，不是重新选依赖）；`types`、`catalog`、`storage-api`、`protocol`、`stats`、`sql` 的依赖图中不得出现 `datafusion`；`ferrolap-load` 不得依赖 `ferrolap-query`；`cargo tree -d` 中 arrow/parquet/object_store 只能各有一个主版本
4. `cargo nextest run --workspace`
5. sqllogictest（进程内 + MySQL 协议两种）
6. 客户端冒烟（服务容器）
7. 每日任务：MinIO 兼容测试、TPC-H 派生 SF1、全客户端矩阵、大规模故障注入

**平台矩阵**：Linux（x86_64）跑全部步骤；macOS（arm64）跑第 4 步和本地后端持久性、存储一致性测试；Windows 只保证编译和单元测试通过，不跑持久性测试，因为阶段 0 不承诺 Windows 上的掉电持久性（§5.4）。

## 9. 里程碑拆分

原则：先交付**抽象和内存实现**；**具体表格式（M4）和具体协议（M5）排在后面，二者只依赖 M1/M2 的 trait，可以并行开发，也可以整体替换**。每个里程碑对应一个 PR（过大时可在里程碑内再拆，但每个都要能独立合入、CI 全绿）。仓库目前只有文档，因此从 M0 开始。

| 里程碑 | 交付物 | 验收标准 |
| --- | --- | --- |
| **M0 工程骨架** | workspace、`rust-toolchain.toml`（1.100.0）、`deny.toml`（§4.4）、各 crate 空壳和依赖方向（含 `ferrolap-stats`、`ferrolap-optimizer`、`ferrolap-load`）；`ferrolap-common`；CI 第 1~4 步。`LICENSE` 与 `NOTICE` 已在仓库中 | build / test / clippy / deny 全绿；依赖方向检查脚本可用；`ferrolapd --config` 能启动并正常退出；`[postgres] enabled=true` 或任一账户空密码且非回环监听时拒绝启动（Q-T12，2026-11-27 收紧为任一账户） |
| **M1 核心抽象** | `ferrolap-types`（含 VARCHAR 按字符计长、分桶 hash）；`ferrolap-catalog`（含 `MetaStore` trait、`TxnManager` 和内存实现；表级 `primary_key` / `orientation` / `clustering_key` 在内存 catalog 可读写）；`ferrolap-storage-api`（`TableFormat` 等 trait、Snapshot/Manifest 模型、`Committer` / `CommitExtras`、`SnapshotDiff`、谓词 IR 与裁剪求值器、正式的 `point_lookup` / `EngineKind::Row \| Hybrid`、存储后端工厂、`MemEngine` 及行存点查契约替身）；`ferrolap-stats`（模型与编解码，不依赖 DataFusion）；`ferrolap-protocol`；`IdentifierPolicy` trait | trait 都有 rustdoc；`MemEngine` 通过存储一致性套件；点查 / `EngineKind::Row` / `Hybrid` 契约由替身锁定（DEP-06：接口可测挂 M1）；`storage-api` / `stats` / `types` / `catalog` / `protocol` 不依赖 DataFusion；启动检查（宽限期、postgres、任一账户空密码）在配置校验中落地（Q-T12，2026-11-27 收紧为任一账户） |
| **M2 SQL 与查询（内存）** | `ferrolap-sql`（方言、DDL、`MySqlPolicy`）；`ferrolap-query`（DataFusion 适配、`QueryExecutor` + `DataFusionExecutor`、INSERT Sink、系统变量、函数）；`ferrolap-session`（会话、`Engine`、调度组字段、准入控制、`KILL QUERY` / `SHOW PROCESSLIST` 的会话层）；`ferrolap-testkit` 和进程内 sqllogictest | 基于 `MemEngine` 的 `.slt` 覆盖 DDL、INSERT。`point_lookup` 接口由 `MemEngine` / 测试替身实现并通过契约测试；`INSERT ... VALUES` 与 `INSERT ... SELECT` 的写入门禁拒绝时返回 `Unsupported`（1235 / 42000）。PK / UNIQUE / 非空 `primary_key` / `orientation=row` 使用阶段 1 措辞，`orientation=hybrid` 使用阶段 2 措辞；不得静默按 Duplicate 写入（DEP-06：用户可见报错挂 M2）。TPC-H 22 条查询由测试工具在运行时获取或生成 `.slt`，放在 `.gitignore` 目录、不入库；仓库内的 `.slt` 只放自写用例。大小写规则用例通过；不支持的 DDL 返回清晰的 `Unsupported`。会话层可列出本进程内会话并用 `KILL QUERY` 取消本进程内查询（Q-T11） |
| **M3 MetaStore 持久化** | `ferrolap-meta-local`（redb，`spawn_blocking`）：catalog、带 `Expect` 的条件批量写（按批次顺序、表头 Expect 用原始字节）；`TxnManager`（begin 预占 label、超时回收、启动清理）；ID 分配；`LOCK` 文件 | 重启后元数据完整；启动时只把 `PREPARE` 置为 `ABORTED`，`PREPARED` 保留；`Expect` 不满足时整批不生效；附加条件失败返回 `PreconditionFailed`、不进表头重试；`MetaStore` 一致性套件在内存和 redb 两种实现上都通过；并发 CAS 测试通过；宽限期检查失败拒绝启动；表级 `primary_key` / `orientation` / `clustering_key` 经 redb 持久化，重启后仍在（DEP-06：catalog 字段耐久持久化挂 M3） |
| **M4 列存表格式 v0 + 存储后端** | `ferrolap-storage-columnar`（Parquet 数据文件、Manifest、Snapshot、提交与冲突重试、提交前文件核对、文件级统计裁剪、原生 Parquet 扫描计划）；本地持久后端（fsync 文件和父目录）与内存后端；`changes_between`；快照过期与孤儿 GC 后台任务（进行中事务登记保护 + 宽限期 + 启动检查）；事务超时（`txn_timeout`）与启动清理（P10）；`CommitOp::Replace` 与 **Manifest 合并（默认开启，以进行中事务登记，P11）**；快照缓存与 DataFusion Parquet 元数据缓存接入（阶段 0 只做元数据缓存）；写入期统计与 NDV 草图（`ferrolap-stats` + `datasketches` 0.6.0 可合并 HLL，`lg_k`=12，M4 写入）；每个 Parquet 字段写入 `PARQUET_FIELD_ID_META_KEY`（值 = `ColumnId`，M4 验收检查）；`TRUNCATE` / `DROP`（`data_epoch`：进行中导入遇 TRUNCATE 提交返回 Conflict）；catalog 在列存路径上继续持久化 `PRIMARY KEY` / `orientation` / `clustering_key`，对未实现的 PRIMARY KEY / UNIQUE KEY 表写入返回明确错误（不静默当 Duplicate）；点查契约测试继续通过（DEP-06：M4 回归 M2 报错与 M3 字段持久化）。**不交付生产行存引擎** | 存储一致性套件（含故障注入）通过；M2 的全部 `.slt` 在列存格式上通过；TPC-H 派生 SF1 结果正确；MinIO 兼容测试通过；`EXPLAIN` 能看到文件级裁剪；连续多轮单行 INSERT（每轮不超过 `max_files_per_table`，例如 9999 次，或先 compact 再测）后当前 Snapshot 的 Manifest 数不超过 `max_manifests`；连续 1,000 次提交后查询不再读取快照文件（缓存命中），元数据缓存命中率有指标；kill -9 后重启，残留的 `PREPARE` 全部为 `ABORTED`，`PREPARED` 保留；Manifest 合并运行超过宽限期时其产物不被 GC 删除 |
| **M5 MySQL 协议 v1** | `ferrolap-protocol-mysql`（握手、`mysql_native_password` + AuthSwitch、`COM_QUERY` 等、文本结果集流式编码、类型和错误码映射、compat 模块、`COM_PROCESS_INFO` / `COM_PROCESS_KILL` 与 `KILL QUERY` / `SHOW PROCESSLIST` 的协议层）；`ferrolapd` 装配完成 | CLI 8.x、Connector/J 8.x/9.x、PyMySQL、mysqlclient-python 的探测语句全部成功（这是 M5 / P9 总验收门禁；单个协议 PR 以单元测试和 `mysql_async` 集成为准出）；仓库内 `.slt` 经 MySQL 协议全部通过，逐条验收与进程内直连一致的预期（`SHOW PROCESSLIST` 按各自接口的列形状验收）；MySQL 9.x CLI 实测结论记入 P5（必须实测，不得预写结论）；1000 个空闲连接时 RSS < 200MB（不扣基线；正式机型签收，细节见测试计划）；客户端可通过 MySQL 协议执行 `KILL QUERY` / `SHOW PROCESSLIST`（Q-T11） |
| **M6 导入与数据 Compaction** | `ferrolap-load`（解码、列映射与 `where`、`strict_mode`、最小错误日志、导入准入与三层内存上限；调用 catalog 的 `TxnManager`；2PC 只预留接口）；`ferrolap-optimizer` 的 `DphypJoinReorder`（D3）；hash join 内存不足改 SMJ 重试（D9）；`ferrolap-http`（health、metrics、Stream Load、`_compact`）；`FILES()` 表函数（本地文件）；**size-tiered 数据 Compaction（默认关闭）**、`ADMIN COMPACT TABLE` 手动触发、`[storage.compaction]` 配置 | curl 示例可用；label 重复时返回 `Label Already Exists`；`timeout` 超过上限时被截断并返回 `Warnings`；导入 10GB CSV 时 RSS 不随文件大小线性增长；可导入 TPC-H 派生 SF10；进行中导入遇 `TRUNCATE` 时提交返回 `Conflict` 且表仍为空；开启 Compaction 后，连续多轮单行 Stream Load（每轮不超过文件数上限）不触发 `max_files_per_table`；关闭时行为与 M4 相同；手动触发与导入、查询并发时结果正确 |
| **M7 兼容性补齐** | `COM_STMT_*` 和二进制协议；`information_schema`、BI 探测语句；可选 `ALTER TABLE ADD/DROP COLUMN`（只改元数据，读旧文件时补 NULL） | Go 驱动（默认配置）和 DBeaver 可用；JDBC 在 `useServerPrepStmts=true` 下测试通过 |
| **M8 基准与发布** | benchmarks/ 脚本、自写的 TPC-H/SSB 建表语句与 SSB 转换脚本；TPC-H、SSB、ClickBench 的查询文本，以及 ClickBench hits 建表语句和数据集，都在运行时获取或生成，不入库；每日性能回归、部署文档、v0.1.0 发布说明 | TPC-H 派生 SF10、SSB SF10、ClickBench 43 条查询结果正确并产出基线；性能回归任务连续 7 天稳定 |
| **M9（可选）Iceberg 只读** | 自研只读路径的外部 Catalog | 已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`。原定**前提**是 iceberg-rust 发布支持 arrow/parquet 59.x 且 `iceberg-datafusion` 支持 DataFusion 55.x 的版本（0.11.0 仍为 arrow `^58.4`、datafusion `^54`），同时 MSRV 从 1.94 提高到至少 1.95（0.11.0 要求 1.95）；实际未采用 `iceberg` / `iceberg-datafusion`，Iceberg 读取本身只新增 `apache-avro =0.23.0`，M9-8A（#249）另为外部目录 REST 与 S3 的 HTTPS 新增 `hyper-rustls =0.27.11`、`rustls =0.23.49`、`webpki-roots =1.0.12` 三个 TLS 依赖，以及仅用于测试的 `tokio-rustls =0.26.6`。M9 仍为可选项，不自动纳入阶段 1（阶段 1 已含 HSAP v1）。不依赖自维护的 iceberg-rust 分支。后续是否换用官方库见 `docs/design/m9-iceberg-slice-1.md` |

依赖关系：M0 → M1 → M2 → {M3 → M4} 与 {M5} 并行 → M6（依赖 M4）→ M7（依赖 M5）→ M8。按 2~3 名全职 Rust 工程师估算，约需 12~16 周。

#### M4 关闭顺序、写入参数与默认后端（2026-11-27 定案；关闭路径于 2026-11-28 按方案 C 补定）

- 协议监听由 Server 持有，跑在独立于调用方的专用运行时上（与引擎后台任务相同，不是阶段 3 弹性）。同步 `Server::close()` 必须作为显式步骤加入关闭流程，不能留给 Drop。第一步发出停止接受的信号，并 join 该运行时（取消在途连接、等待连接任务与协议侧 `close_session` 退出），然后再取消剩余会话并对每个会话调用 `close_session`（幂等，同 M5 Q12）、关闭引擎（取消并 join 全部后台任务：begin、publish、cleanup、GC、Manifest 合并、快照过期）、调用对象存储的 `close()` 完成 flush 或 fsync、关闭 MetaStore 栅栏、最后释放 LOCK。`close()` 必须幂等。#51 的 Drop 路径只是兜底：只发停止信号，不 join，不释放 LOCK，不做阻塞 I/O，也不产生新写入。同步汇合落地后，`ferrolapd` 入口目前仍只做组装；此后若把长期监听接到其关闭路径，必须经 `Server::listen` 登记并由同步 `Server::close()` 汇合。须有回归：附接监听且存在在途语句时，同步 `close` 在调用方 current-thread runtime 上也能结束，且 LOCK 释放后对象存储不再出现新文件。禁止在监听专用线程上调用同步 `close`。
- 列存写入参数本阶段不开放用户配置。放进内部的 `ColumnarWriteOptions` 结构体，带默认值，测试通过 builder 注入，不新增 `[storage]` 配置项。实际使用的值记录在段 footer 里；读取端只依赖文件里记录的值。
- `backend=s3` 启动失败，进程以非零码退出，报错信息为「s3 backend unsupported in current phase」（DEP-06 Unsupported）。未知的 backend 值返回 `InvalidArgument`。以前会静默回退到 memory，见[已知差异](../reference/compatibility-differences.md)。M4-04 起本条由存储设计 r3.24 §4.2 / §4.4 取代：`backend=s3` 按 `[storage.s3]` 接入，缺配置段或凭据、`https` endpoint、条件写探测不符时仍以非零码退出。
- 注入对象存储的测试一律使用生产列存格式。旧的「注入对象存储但仍走 memory 表格式」入口已删除，`Engine::open()` 与不带配置文件的启动仍是 memory 路径。
- 省略 `storage.backend`、`Config::default()` 与 `Engine::open()` 均使用 memory。`ferrolapd` 仅在带配置文件启动且省略 `storage.backend` 时发出 WARN，提示数据只存于内存，进程退出即丢失。不带配置文件时只打印版本，不发出这条 WARN。生产配置须显式选择 local 或 s3。将来若将省略值改为 local，须另开同时修改文档和代码的 PR。


阶段 1 / 阶段 2 的 HSAP 与导入交付不纳入上述 M0–M9，已拍板排期如下：

| 阶段 | 交付 | 说明 |
| --- | --- | --- |
| 阶段 1 | HSAP v1（`ferrolap-storage-row`、主键表 + 主键索引 + 行存点查、PointLookup 计划算子、按 PK 的 UPSERT / DELETE、行存 serving 缓存）；Routine Load；`FILES()` 读 S3；Stream Load 2PC；服务端攒批 | 主键表 / 主键索引 / 行存点查 / 按 PK 的 UPSERT / DELETE 同一阶段必达。`UNIQUE KEY` 映射到同一套主键实现（Q13），不另做 Merge-on-Read Unique |
| 阶段 2 | HSAP v2（显式 `orientation = hybrid`）；列存 DelVector；COPY INTO / Stage；自研 Cascades 切默认 | hybrid 不是默认；二级索引不挡 v2 |

## 10. 决策记录与待决策问题

### 10.1 已决策

| # | 事项 | 结论 |
| --- | --- | --- |
| Q-T14 | M2 DDL 细节 | 2026-11-21 架构师定稿：默认与显式排序键规则、DROP DATABASE 的非空保护与 FORCE 级联、阶段 0 ALTER TABLE 拒绝规则见 §7.1。 |
| Q-T18 | M2 写入门禁 | 2026-11-21 架构师定稿：`INSERT ... VALUES` 与 `INSERT ... SELECT` 复用 `ensure_phase0_write`，拒绝时返回 1235 / 42000（§7.1）。 |
| Q1 | 协议路线 | 先做 MySQL 协议。阶段 3 前后加入 PostgreSQL 协议（pgwire），具体时间视需求。协议层从第一天可插拔（`ferrolap-protocol`），与架构决策文档路线图一致 |
| Q2 | HSAP（含行存点查） | **正式交付（已拍板）。** 对象存储优先与先做 MySQL 协议不变。阶段 0（M0–M9）不定生产级行存，只把 `point_lookup` / `EngineKind::Row \| Hybrid` / `orientation` 升为正式接口，用替身锁住契约；`PRIMARY KEY` / `orientation` / `clustering_key` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回。未实现的 PK 写入必须明确报错。阶段 1（存算分离）交付 HSAP v1：`ferrolap-storage-row`；主键表、主键索引、行存点查同一阶段；`TableReader::point_lookup` 支持等值与批量 IN；查询走 PointLookup 计划算子，执行期短路调用存储，禁止协议层绕过规划器；行存共用 `Committer` + `TxnManager`；行存数据文件与 PK 索引进入同一 Snapshot 可达集合；本地 serving 缓存随行存引擎交付；**按 PK 的 UPSERT / DELETE 同时必达**，不降级。默认 `orientation = column`；阶段 1 的 PK / UNIQUE KEY 表默认 `row`；`hybrid` 阶段 2 且须显式声明。列存 DelVector 仍在阶段 2；阶段 1 的 PK DELETE / UPSERT 用行存墓碑或同一 Snapshot 内主键最新一行，不复用列存 DelVector。`UNIQUE KEY` 映射到同一套主键实现（Q13）。格式为自研不可变 `RowSegment` + `PkIndexV0`；索引根挂在 Snapshot，表头不加 `unique_index_root`。禁止以本地 LSM 为事实来源。点查走现有 MySQL `COM_QUERY`，不为 HSAP 提前做 PostgreSQL。见 §2.3、§5.3、§5.6 |
| — | 存储接口取向 | 对象存储优先：不可变文件 + 元数据快照，本地盘只是一种后端（§5）。阶段 0 的访问库见 P1 |
| P1 | 存储后端抽象 | MVP 用 object_store 0.13。OpenDAL 留到阶段 3，作为 `ObjectStore` trait 后面的后续选项，做成单独的 crate（`ferrolap-storage-opendal`，经 `object_store_opendal` 桥接）。见架构决策文档「项目经理补充决定」第 1 条 |
| P2 | 表头指针位置 | 放在 MetaStore（redb），提交时用带前置条件的批量写做 CAS。对象存储条件写的“完全无状态”模式为阶段 3 可选项（理由见存储设计 r3.15 §5.2：本地后端不支持 `PutMode::Update`；label、txn 与表头需要原子提交） |
| P3 | Manifest / Snapshot 编码 | JSON（`serde_json`），每个文件带 `format_version`，按扩展名和版本分派读取，新字段 `#[serde(default)]` |
| — | 术语 | Snapshot → Manifest → 数据文件；“Segment”只指数据文件（v0 = Parquet），文件清单称 Manifest |
| — | 术语（资源隔离、节点、分布） | 调度组（Scheduling Group）是进程内公平调度，阶段 1，MVP 只有 `default` / `background`；资源组（Resource Group）是进程内配额，阶段 3，不用 Workload Group 叫法；计算组（Compute Group）是集群级计算节点组，阶段 3。节点角色为元数据节点和计算节点。分布单位统一叫 bucket（分桶），Shard 不作为产品术语，Tablet 只表示某个 bucket 的逻辑视图。依据《术语表》§2.4 |
| — | 外部组件 | 其他数据库项目的元数据服务与自维护的 iceberg-rust 分支不直接依赖。opensrv 与 openraft 可以直接依赖；阶段 0 允许 opensrv 的 git 依赖（架构决策 决策 4） |
| Q3 | 数据文件格式 | v0 用 Parquet，阶段 2 推出自研 v1；格式版本写入文件和 Manifest |
| Q4 | 单机元数据存储 | 用 redb 实现 `MetaStore`，只保存 catalog、表头指针、ID、label、事务记录等少量可变状态；阶段 1 换成 openraft 元数据服务（多节点部署的元数据节点，§2.2） |
| Q5 | opensrv-mysql 引入方式 | 阶段 0 允许直接 git 依赖，固定到提交 `de6178b2`（决策 4）；确实需要改动时再 fork 到项目组织。2026-11-27 授权在 `ferrolap-protocol-mysql` 激活该 pin，且必须 `default-features = false`；必要 fork 建议 `ferrolap/opensrv`，落地时把仓库与提交单独报一次授权。见 [M5 协议定案](decisions/2026-11-27-m5-protocol.md) |
| Q6 | 握手版本号 | 可配置，默认 `8.0.33-ferrolap`，不要拼产品版本号。产品版本放在 `@@version_comment`（或等同 Ferrolap 变量） |
| Q7 | DataFusion 版本策略 | 跟随最新大版本，新版发布后 4 周内升级。允许直接依赖 DataFusion 的 crate：`ferrolap-query`、`ferrolap-storage-columnar`、`ferrolap-load`、`ferrolap-optimizer`，以及阶段 1 的 `ferrolap-exec`。`ferrolap-stats`、`types`、`catalog`、`storage-api`、`protocol`、`sql` 不得依赖 DataFusion（D13） |
| Q8 | Iceberg | 作为可选里程碑 M9，已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`，落地情况见 §9 |
| Q9 | 默认端口 | 沿用 9030 / 8030，可配置 |
| Q10 | 标识符大小写 | 先按 MySQL 兼容（库表名敏感、列名不敏感），通过按会话/协议选择的 `IdentifierPolicy` 为 PG 预留（§6.8） |
| Q11 | 扩展数值类型 | 阶段 0 不支持 LARGEINT、无符号整数列、Decimal256 |
| Q12 | Compaction | 阶段 0 做最简版本：Manifest 合并**默认开启**（M4）；size-tiered 数据 Compaction **默认关闭**，可配置开启或手动触发（M6）。另有文件数上限保护。默认开启的自动 Compaction 和主键表 Compaction 在阶段 1~2 |
| Q13（产品经理 Q6） | 阶段 1 的 `UNIQUE KEY` 实现方式 | **映射到 Primary Key，不另做独立 Unique 模型。** 接受 `UNIQUE KEY` / `PRIMARY KEY` 两种建表语法；catalog 保留用户写下的 `keys_type`，以便 `SHOW CREATE TABLE` 还原。两者共用 `ferrolap-storage-row`、同一套主键索引、点查与按键 UPSERT / DELETE，阶段 1 均默认 `orientation = row`。不提供 Merge-on-Read Unique（架构决策文档 §6）。`UNIQUE KEY (cols)` 的列即表的键。MySQL 式二级 UNIQUE 约束、一张表多个 UNIQUE 索引，阶段 1 不支持，明确报错。`REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义阶段 1 不做，只做全行 UPSERT。见 §5.6 |

| — | 行存格式与索引根（存储 r3.9 / r3.12） | 已对齐存储 r3.15：自研不可变 `RowSegment` + `PkIndexV0`（`data/<uuidv7>.pkidx`，Apache-2.0）。索引根挂在 Snapshot 的 `ManifestKind::PkIndex` 列表（base + delta），`TableHead` 的表状态保持 `{version, snapshot_path, data_epoch}`，外加编码版本 `format_version`（阶段 0 = 1，存储 §3.6.2），不加 `unique_index_root` 或其他状态字段。索引文件在对象存储由存储层维护，不进 MetaStore，必须进入该 Snapshot 可达集合 |
| — | `TableSummary` 与 `max_files_per_table` | `num_rows` 计该 Snapshot 下的可见行（同一主键最新一行，不含墓碑）；PkIndex 条目不加进行数。`bytes` 与 `num_files` 计入当前 Snapshot 可达的全部数据与索引文件（`ColumnSegment` + `RowSegment` + `PkIndex`）。`max_files_per_table`（默认 10,000）按这个 `num_files` 计算，S7 三次预检同样适用。Manifest 个数仍由 `max_manifests` 单独限制，且不得跨 kind 合并 |
| — | `ADMIN COMPACT` 覆盖行存 | 阶段 1 起，`ADMIN COMPACT TABLE` 与 `POST /api/{db}/{table}/_compact` 覆盖行存：归并 RowSegment 并重写 PkIndex（通常写出新的 base）。列存 Duplicate 表仍走原有 size-tiered。阶段 2 的 hybrid 表分别维护两边。同一表已有 Compaction 在运行时不重复启动；不受 `storage.compaction.enabled` 限制 |
| — | 点查读到本会话已提交行 | 每条语句在开始时绑定当时最新的已提交 Snapshot（与分析查询相同）。本会话已经提交的写入，在后续语句的点查与扫描中必须可见。不读未提交行 |
| — | 按键 `UPDATE`（阶段 1） | 阶段 1 除 UPSERT / DELETE 外，也接受按完整主键或 Unique 键的 `UPDATE`（全行或按键定位后更新），语义与按键 UPSERT 同一套可见性。缺少完整键谓词的 `UPDATE` / `DELETE` 阶段 1 仍返回 `Unsupported`，不做通用全表更新 |
| — | 阶段 1 点查初始 SLO | 已采纳（阶段 0 不套用；真实数据到手后复评）。热缓存单点 get：p50 ≤ 2 ms、p99 ≤ 10 ms、p999 ≤ 30 ms，错误率 ≤ 0.01%；IN 100：p50 ≤ 8 ms、p99 ≤ 40 ms；IN 1000：p50 ≤ 30 ms、p99 ≤ 150 ms。硬门槛先按单计算节点 + 对象存储测，不强制三节点 |
| — | 缓存 | 阶段 0 只做元数据缓存（快照缓存 + DataFusion 自带的 Parquet 元数据缓存）；通用数据块缓存（foyer）在阶段 3。行存本地 serving 缓存随阶段 1 的 `ferrolap-storage-row` 交付，不把通用块缓存整体提前 |
| — | 错误分类 | `ErrorKind` 新增 `Conflict`、`ResourceExhausted`（均映射 1105 / HY000），以及 `Timeout`（3024 / HY000）、`Cancelled`（1317 / 70100）（存储架构 A4） |
| — | 本地后端临时文件 | 沿用 object_store 的 `<名>#<n>` 后缀，`LocalFileSystem::list` 自动隐藏（原存储设计 N2） |
| — | 掉电持久性平台 | 只承诺 Linux 和 macOS，Windows 不保证（原存储设计 N3） |
| — | 执行调度 | Processor 图 + 时间片 + 调度组，阶段 1 实现；MVP 用 DataFusion 执行，预留 `QueryExecutor` 和调度组接口（§3.5） |
| — | 物化视图 | 刷新采用 Dynamic Table 增量模型，改写以 SPJG 能力清单为规格，阶段 4 实现；MVP 不纳入，只预留快照差异接口和后台任务框架 |
| P8 | Arrow Flight SQL | 阶段 4 交付，MVP 不做。见架构决策文档「项目经理补充决定」第 2 条 |
| P4 | 基准查询文本 | TPC-H、SSB 与 ClickBench 的查询文本不入库，基准在运行时获取。见架构决策文档「项目经理补充决定」第 5 条 |
| — | 依赖 | 位图库用 roaring 0.12.0（阶段 2 删除向量）；HTTP 框架用 axum |
| — | 许可证 | 禁用 LGPL（以及 BUSL、Elastic-2.0、SSPL、AGPL、GPL），见 §4.4 |
| — | 基准入库范围 | 自写的 TPC-H / SSB 建表语句与 SSB 转换脚本可以入库；第三方查询文本一律运行时获取；ClickBench `hits` 建表语句运行时转换生成、不入库（§8.2，基准测试方案决策 D6、D13、D15） |
| — | 性能回归阈值 | 单条查询变慢 10% 告警、15% 失败；热运行几何平均变慢 5% 失败；同时要求显著性检验通过且绝对变化大于 5 ms；PR 冒烟从 M4 起阻塞合入（§8.1，基准测试方案决策 D8） |
| — | 分布式路线 | 阶段 1 即是存算分离：多节点必须配置对象存储，计算节点无状态（可多计算节点），角色为元数据节点和计算节点，数据按 bucket 分布，不做数据多副本。阶段 3 只补弹性与隔离（自动扩缩、多计算组、资源组、通用块缓存等），不把这些能力前移到阶段 1，也不再把「引入存算分离」放在阶段 3。见架构决策文档路线图 |
| P10 | 事务生命周期 | 启动时只把 `PREPARE` 标为 `ABORTED`；未超时的 `PREPARED`（阶段 1 的 2PC）保留，超时的 `PREPARED` 由 `reap_expired` 回滚（A-10）。超时按事务种类：INSERT / FILES 默认 300s，Stream Load 默认 10m（header 可覆盖），维护任务用 `txn_timeout`；均不超过 30m 上限。宽限期必须大于超时上限 + 5min 时钟余量，否则拒绝启动（§5.4、§7.3） |
| P11 | 合并任务的事务登记 | Compaction 和 Manifest 合并都登记为进行中事务，与导入使用同一套 `TxnManager` 记录，受 GC 保护（§5.4） |
| — | 导入模块 | `ferrolap-load` 为独立 crate（§3.2）；Kafka（rdkafka）放在可选 feature 后面，默认不编译 |
| — | 导入范围 | MVP：Stream Load 支持 `read_json_by_line`、`enclose` / `escape` 和最小错误日志；`strict_mode` 默认 `false`；导入超时默认 10m，上限为 `stream_load_max_timeout`（30m）。阶段 1：`FILES()` 读 S3、Stream Load 两阶段提交（MVP 只预留接口）、Routine Load（阶段 0 先留内存与调度规则和接口）。阶段 2：COPY INTO 与 Stage（§7.2） |
| A1（数据接入） | 导入的调度与准入 | Stream Load、INSERT 在 `default` 调度组；Compaction、Manifest 合并、GC 在 `background`。导入和查询共用一个准入控制器；同步导入并发另受 `[server] max_concurrent_loads`（默认 16）限制，超出返回 `ResourceExhausted`，不排队。名额规则见 A-11。内存规则见 §7.3：用户导入合计 `load_memory_global_limit=30%`，单次 `min(请求或 512MB, 进程内存×10%)`，维护单独 `maintenance_memory_limit=15%`，导入+维护硬顶 `non_query_memory_limit=40%`。Routine Load（阶段 1 落地，阶段 0 留规则）计入 30%，不计入 15%，不另开一档；同步导入优先，让路顺序为维护 → Routine Load → 同步导入。不得因 Routine Load 或维护占用内存而拒绝等待中的同步导入；只有这次同步导入自身会使**同步导入合计**超过 30% 时才对它返回 `ResourceExhausted`。接口保留 `job_kind` |
| A2（数据接入） | 导入的表达式 | `ferrolap-sql` 解析 AST；调用方注入与查询同一份 `FunctionRegistry` / `SessionState`，由 `ferrolap-load` 编成 `PhysicalExpr`，不经过 `ferrolap-query`。`ferrolap-load` 可以依赖 datafusion，不得依赖 `ferrolap-query`；`ferrolap-query` 可以依赖 `ferrolap-load` |
| A3（数据接入） | 外部凭证 | 以 Secret 对象存放在 MetaStore，用 AES-256-GCM 信封加密；主密钥来自 `[security] master_key_file` 或环境变量，以后可接 KMS。`SHOW` 和日志中脱敏；优先使用 AWS 默认凭证链。MVP 只做设计，阶段 1 实现（随 `FILES()` 读 S3）。加密库用 RustCrypto `aes-gcm`（0.11.1，Apache-2.0 OR MIT，已核实） |
| A4（数据接入） | 多表原子导入 | 阶段 2 的可选能力：一个 `Expect` 批次同时 CAS 多张表的表头。MVP 只做单表，但 `PendingCommit` 要给多表留余地（§5.3、§5.4）。已写入架构决策文档路线图 |
| A5（数据接入 / S1） | `CommitExtras` | 已定：接口为 `commit(table, pending, extras: CommitExtras { expects, writes })`，与表头在同一个 redb 写事务里完成，不另开接口（§5.3、§5.4） |
| A-10（数据接入） | 2PC 的 `prepared_deadline` | 默认为 `prepare` 时刻加上该事务剩余的 `txn_timeout`，且不超过从 `begin` 起算的 `stream_load_max_timeout`（30m）。超时的 `PREPARED` 由 `reap_expired` 回滚。启动宽限期仍须大于该上限 + 5min（已有启动检查不变）。阶段 1 以 `/api/transaction/*` 接口为主，`two_phase_commit` header 形式能做成薄封装则同期做 |
| A-11（数据接入） | `max_concurrent_loads` 名额 | 配置在 `[server]`，默认 `max_concurrent_loads = 16`（初始值，待压测）。只计入同步用户导入：Stream Load、`INSERT`、以后同步的 COPY。`INSERT ... SELECT` 与 `INSERT ... FILES()` 同时占用一个查询名额（`max_concurrent_queries`）和一个导入名额；`INSERT ... VALUES` 只占用导入名额。Routine Load 与阶段 1 异步批量导入不计入该上限，走 `background` 调度组，另受 `[server] max_concurrent_background_loads`（默认 4，初始值待压测）限制。超出仍返回 `ResourceExhausted`，不排队 |
| A1（存储 / 架构） | `TxnManager` 归属 | 放在 `ferrolap-catalog`，由分布式元数据工程师负责。存储不实现事务生命周期（§5.5） |
| A2（存储 / 架构） | label 预占 | label 在 begin 时预占，提交时 `Expect(labels[db,label] == txn)`。禁止再写“提交时要求 label 不存在” |
| A3（存储 / 架构） | `VARCHAR(n)` 计长 | 按字符计长，utf8mb4 下最多占用 4n 字节。检查函数放在 `ferrolap-types`（阶段 0，不依赖 DataFusion） |
| A4（存储 / 架构） | `Timeout` / `Cancelled` | `ErrorKind` 新增这两类。MySQL 映射：Timeout → 3024 / HY000，Cancelled → 1317 / 70100（§3.4、§6.6） |
| A5（文档合并） | 合并基准 | 以已合入的 main（`4a2d2bb`）为基准合入 v3；保留 30m 的 `txn_timeout` / `stream_load_max_timeout` 和启动检查 |
| — | TRUNCATE 与进行中导入（P-c） | 进行中导入提交必须返回 `Conflict`。机制是 `TableHead.data_epoch`，TRUNCATE 时 +1；提交时 epoch 变了则失败、不重试、不允许追加到空表。表头 CAS 冲突且 epoch 未变时，重新绑定快照后再写（§5.4） |
| — | 2PC / `PREPARED` | 放在阶段 1；阶段 0 的 Stream Load 只预留接口。启动清理只把 `PREPARE` 标为 `ABORTED`，未超时的 `PREPARED` 保留。阶段 1 以 `/api/transaction/*` 接口为主；`two_phase_commit` header 形式能做成薄封装则同期做。`prepared_deadline` 见 A-10 |
| — | 阶段 0 超时上限 | 维持 30m（`txn_timeout` / `stream_load_max_timeout`） |
| — | 查询–存储接口（O1–O10） | 已冻结，见 §5.3 与存储设计 r3.15 §9.6：快照按 TableId 共享；谓词 IR 与裁剪求值器在 `storage-api`；MVP 不声明 hash 分区和 `output_order`；文件级裁剪一律 Inexact；limit 与 count/min/max 汇总下推要求没有残余谓词；写入期统计与 NDV 草图在 M4 写入；分桶 hash 在 `ferrolap-types`；INSERT 由会话 / TxnManager begin，DataSink 不自己提交 |
| D7 / P12 | NDV 草图算法与编码 | 已决策：`ferrolap-stats` 采用官方 `datasketches` 0.6.0（Apache-2.0，2026-11-13 在 crates.io 核实，仓库 `apache/datasketches-rust`，MSRV 1.86），使用可合并 HLL，`lg_k` = 12（启用 feature `hll`）。`storage-api` / 文件元数据只存不透明字节，编解码只在 `ferrolap-stats`。禁止用 cxx 绑定 `apache-datasketches`，也禁止未进入许可证白名单的 HLL crate。若 M4 体积不可接受，降级为只在 Manifest / Snapshot 级存草图 |
| D1 | 逻辑 IR | 以 DataFusion `LogicalPlan` / `Expr` 作为唯一逻辑 IR；Cascades memo 内部用自有算子枚举包住 `Expr` |
| D2 | MySQL 列名大小写不敏感 | MVP 在绑定前做作用域感知的 AST 改写，同时向上游贡献选项，合入后去掉改写。不自研 Binder |
| D3 | MVP 提前 DPhyp join 重排 | 是，作为 DataFusion `OptimizerRule`（`DphypJoinReorder`），QE-3 / M6 交付；阶段 2 由 Cascades 原样复用 |
| D4 | Cascades 启动时间 | 阶段 1 后半以影子模式起步，阶段 2 切默认 |
| D5 | Processor 迁移路径 | DataFusion 孤岛 + 逐个算子替换（§3.5） |
| D6 | ANALYZE 统计存放 | 不可变对象（与数据同一对象存储）+ MetaStore 只存指针 |
| D8 | 时间片默认值 | 100ms；`point_query` 组（阶段 2 起）用更短时间片，QE-6 实测后再调 |
| D9 | hash join 内存不足 | 改用 SMJ 自动重试一次，并在结果 warning 中说明；自研 grace hash join 放阶段 1 |
| D10 | runtime filter | MVP 用 DataFusion 动态过滤器；阶段 1 自研（含按 FileStats 跳过文件与跨节点） |
| D11 | MV 改写位置 | 放在 Cascades 内与原方案按代价竞争；阶段 4 实现，MVP 只预留 `SnapshotDiff` |
| D12 | 代价模型 | 多维（CPU / 内存 / 网络 / IO）加权 |
| D13 | 新增 crate 与 Q7 | 新增 `ferrolap-stats`（阶段 0，不依赖 DataFusion）与 `ferrolap-optimizer`（可依赖 DataFusion）。见 Q7 |
| D15 | 基数估计评测集 | 先用 TPC-H / TPC-DS 派生；JOB 需法务确认，运行时获取、不入库 |
| — | M5 协议定案（2026-11-27） | 授权激活已 pin 的 opensrv-mysql（`default-features = false`）；认证、AuthSwitch、P4/P5 切割、多语句、fork 差额、探测与内存口径、DATETIME / FLOAT / LogicalType / Date32 年份 / 断连，见 [M5 协议定案](decisions/2026-11-27-m5-protocol.md)。总是 `CLIENT_DEPRECATE_EOF`，关闭原 §10.2 P6 对该位的产品悬念。Q-T13 保持开放。DataFusion 配置 `SET` 已单独裁定，不写入该条 |
| P5 | 9.x 客户端仅靠 AuthSwitch 连通 | **已关闭（E0 实测）**：`authswitch` 组 4/4 成功；配置组正确口令 3/3 以客户端首个登录包 `mysql_native_password` 连通；默认组因缺插件目录报 2059，不否定仅靠 AuthSwitch 可连通。见 §6.2、[验收记录 §3](../test/m5-acceptance.md#3-s8-p5-认证分组)和[连接指南](../user-guide/connect.md) |

### 10.2 待决策 / 待实测

| # | 问题 | 选项 | 倾向建议 | 负责人 |
| --- | --- | --- | --- | --- |
| ~~P5~~ | 9.x 客户端能否仅靠 AuthSwitch 连上 | — | **已关闭（E0 实测）**：默认组 0/6 完成认证（缺插件目录时报 2059）；配置组正确口令 3/3 连通，客户端首个登录包即为 `mysql_native_password`；`authswitch` 组 4/4 在提供插件目录或内置插件并强制客户端首个登录包为 `caching_sha2_password` 后，同一连接内按序完成 AuthSwitch 与认证 OK（CLI 9.7.4.1、mysqlclient 2.3.2 链 9.7.4.1、Connector/J 9.7.0、PyMySQL 1.2.4）。默认组 2059 不否定「仅靠 AuthSwitch 可连通」。详见[分组证据](../test/m5-acceptance.md#3-s8-p5-认证分组)、[连接指南](../user-guide/connect.md)及 [#140](https://github.com/ferrolap/ferrolap/pull/140) / [#122](https://github.com/ferrolap/ferrolap/issues/122) | — |
| ~~P6~~ | opensrv 对 `CLIENT_DEPRECATE_EOF`、AuthSwitch 细节的支持 | — | **已关闭（2026-11-27）**：接受上游「总是 `CLIENT_DEPRECATE_EOF`」，关闭对该位的产品悬念；「默认插件 + 对所有用户统一 AuthSwitch」为产品选择。AuthSwitch / 9.x 连通性实测并入 P5，不再另开产品选型。握手缺位、列元数据、错误码等工程补丁见 [M5 协议定案](decisions/2026-11-27-m5-protocol.md) Q5，不重选协议栈 | — |
| P7 | MSRV | 保持 1.94 / 提高到 1.95 | 保持 1.94；M9 落地时提高到 1.95 | 项目经理 |
| P9 | 高频小写入：文件数上限 + 默认关闭的数据 Compaction 是否够 | 维持现状 / 提前做服务端攒批 / 默认开启数据 Compaction | MVP 维持现状，阶段 1 做服务端攒批 | 项目经理 |
| D14 | MVP 是否开启 `Utf8View` 与 Parquet `pushdown_filters` | 开 / 保持 DataFusion 默认 | QE-1 用 TPC-H 派生 / ClickBench 对比后再定，查询侧倾向开启（存储无依赖） | 查询负责人 |

## 11. 参考资料

- 上游架构决策：[architecture-decisions.md](../architecture/architecture-decisions.md)
- 《存储层详细设计》r3.15：`docs/design/storage-layer.md`；O1–O10 见其 §9.6
- 《数据接入详细设计》：`docs/design/data-ingestion.md`
- 《查询引擎详细设计》：`docs/design/query-engine.md`
- 《Ferrolap 术语表》：`docs/glossary.md`
- DataFusion：https://github.com/apache/datafusion ；object_store：https://github.com/apache/arrow-rs-object-store ；OpenDAL：https://github.com/apache/opendal
- opensrv：https://github.com/databendlabs/opensrv ；pgwire：https://github.com/sunng87/pgwire ；redb：https://github.com/cberner/redb ；roaring：https://github.com/RoaringBitmap/roaring-rs
- sqllogictest-rs：https://github.com/risinglightdb/sqllogictest-rs ；tpchgen-rs：https://github.com/datafusion-contrib/tpcgen-rs ；ClickBench（CC BY-NC-SA 4.0）：官方仓库，固定 commit 见基准测试方案
- MySQL 协议：https://dev.mysql.com/doc/dev/mysql-server/latest/PAGE_PROTOCOL.html ；MySQL 9.0 移除 mysql_native_password：https://dev.mysql.com/doc/relnotes/mysql/9.0/en/news-9-0-0.html
- Rust 1.100.0 发布公告（2026-11-12）：https://blog.rust-lang.org/2026/11/12/Rust-1.100.0/
- datasketches 0.6.0（Apache-2.0）：https://crates.io/crates/datasketches/0.6.0 ；源码：https://github.com/apache/datasketches-rust
- crates.io 版本信息（2026-11-13 查询）：https://crates.io
