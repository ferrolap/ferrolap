# Ferrolap 第一阶段技术方案：单机 MVP

> **状态**：草案 v2（Draft），已吸收项目决策和第一轮评审意见
> **日期**：2026-11-13
> **许可证**：Apache-2.0
> **上游文档**：[Ferrolap 架构选型：主流 OLAP 系统逐模块对比](../architecture/olap-architecture-comparison.md)（主参考，对比 Doris、StarRocks、Hologres、ClickHouse、Databend、DuckDB、DataFusion、Snowflake）；较早的两方版本见 [doris-vs-starrocks.md](../architecture/doris-vs-starrocks.md)。本文的“单机 MVP”即对比文档路线图中的“阶段 0”。
> **仓库现状**（2026-11-13）：仓库里已有 `README.md`、`LICENSE`（Apache-2.0）、`NOTICE`，以及 `docs/` 下的文档，没有代码。第 3 节的 workspace 布局按“在这些已有文件旁新增 `crates/` 等目录”设计。
>
> 文中依赖版本均于 2026-11-13 在 crates.io 核实。标“建议”的内容为判断，已决策事项见 [§10.1](#101-已决策)。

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

Ferrolap 用 Rust 写一个 MPP OLAP 数据库，每个模块采用参考系统中更好的设计（结论见上游对比文档）。第一阶段遵循以下原则：

1. **协议可插拔**：查询引擎、catalog、存储都不依赖具体线协议。协议层是独立 crate（`ferrolap-protocol`）。MySQL 是第一个实现；阶段 3 前后加入 PostgreSQL 协议，具体时间视需求（已决策，见 §10.1）。
2. **存储对象存储优先**：存储接口从第一天按“对象存储 + 不可变文件 + 元数据快照”设计（Snowflake / Databend 思路）。本地磁盘只是其中一种后端实现。表格式通过 trait 接入：列存是第一个实现；HSAP 行存点查是可选能力，MVP 不做，只预留接口（已决策）。
3. **复用优先**：解析、优化、执行尽量复用 DataFusion / arrow-rs / sqlparser-rs。自研精力留给表格式、元数据和后续的调度与分布式层。
4. **为阶段 1 预留接口**：仍是单二进制部署，但元数据走 `MetaStore` trait，执行走 `QueryExecutor` trait。阶段 1 换成 openraft 元数据服务和自研 Processor 调度器时，上层代码不用改。
5. **具体实现可替换、尽量后置**：里程碑先交付抽象和内存实现，跑通 SQL 语义。列存表格式和 MySQL 协议这两个具体实现排在后面，二者可以并行开发。

## 2. 目标范围与非目标

### 2.1 目标

| 类别 | 内容 |
| --- | --- |
| 部署 | 单机单进程 `ferrolapd`，一个 TOML 配置文件，零外部依赖 |
| 接入 | MySQL 协议：`mysql` 命令行、MySQL Connector/J（JDBC）、PyMySQL、Go `go-sql-driver/mysql` 可连接并执行查询 |
| SQL | `CREATE/DROP DATABASE`、`CREATE/DROP TABLE`（Doris/StarRocks 风格 DDL 子集）、`INSERT INTO ... VALUES / SELECT`、完整 `SELECT`（JOIN、聚合、窗口、子查询、CTE，能力来自 DataFusion）、`EXPLAIN`、`SHOW`/`DESC`/`USE` |
| 表模型 | Duplicate（明细）模型 |
| 存储 | 对象存储语义的存储接口；不可变 Parquet 数据文件 + Fuse 式元数据快照；按版本做快照读。MVP 后端为本地文件系统，另有内存后端供测试 |
| 导入 | `INSERT`；HTTP Stream Load（CSV/JSON，兼容 Doris/StarRocks 常用 header 子集）；`INSERT INTO ... SELECT * FROM FILES(...)`（只读本地文件） |
| 元数据 | 本地持久化 catalog 和表头指针，重启后不丢 |
| 质量 | sqllogictest 回归；MySQL 客户端集成测试；TPC-H 派生测试（SF1/SF10）、SSB、ClickBench 跑通并建立性能基线 |

### 2.2 非目标

- 分布式：多节点、副本、openraft 元数据服务、跨节点 Exchange（阶段 1）。
- 自研 Processor 图调度器（阶段 1，见 §3.5）。MVP 直接用 DataFusion 的执行。
- Aggregate / Primary Key 模型、`UPDATE` / `DELETE`、Compaction、服务端攒批写入（阶段 1~2）。
- 自研 Segment v1 格式、granule 稀疏索引、ZoneMap、Bloom、倒排索引、删除向量（阶段 2）。
- HSAP 行存 / 行列混存与点查服务：可选能力，MVP 不做，只预留接口。
- 阶段 3 前后加入 PostgreSQL 协议，具体时间视需求（已决策，见 §10.1）；Arrow Flight SQL 在阶段 4，MVP 不做（已决策，见 §10.1）。
- 自研 Cascades CBO + DPhyp、写入期统计驱动的代价模型（阶段 2）。MVP 用 DataFusion 规则优化器。
- 远端对象存储后端（S3 等）的生产化、缓存、计算组、资源隔离（阶段 3）。MVP 的接口已按对象存储设计，S3 后端只在每日 CI 中做兼容性验证。
- 物化视图：Dynamic Table 增量刷新和 SPJG 改写都在阶段 4。MVP 只提供快照差异接口（§5.5）。
- 外部 Catalog：Iceberg 只读是可选的 M9，前提见 §9。
- RBAC、TLS、审计日志；`ALTER TABLE ADD PARTITION`、动态分区；Routine Load、Broker Load；Time Travel SQL 语法。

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
│   ├── ferrolap-types/           # SQL 逻辑类型 ↔ Arrow 类型（与协议无关）
│   ├── ferrolap-catalog/         # 元数据模型、MetaStore trait、内存实现
│   ├── ferrolap-meta-local/      # MetaStore 单机实现（redb）
│   ├── ferrolap-storage-api/     # 表格式 trait、快照模型、存储后端工厂、MemEngine
│   ├── ferrolap-storage-columnar/# 首个表格式：列存，数据文件 v0 = Parquet
│   ├── ferrolap-sql/             # 方言、OLAP DDL 扩展、标识符规范化策略、语义校验
│   ├── ferrolap-query/           # DataFusion 集成；QueryExecutor trait 与 DataFusion 实现
│   ├── ferrolap-session/         # 会话、QueryEngine 门面、后台任务框架
│   ├── ferrolap-protocol/        # 协议抽象：QueryBackend、QueryOutput、前端 trait
│   ├── ferrolap-protocol-mysql/  # 首个协议实现：MySQL（opensrv-mysql）
│   ├── ferrolap-http/            # health、metrics、Stream Load（axum）
│   ├── ferrolap-server/          # 二进制 ferrolapd：装配、两个运行时、优雅退出
│   └── ferrolap-testkit/         # 内嵌实例、sqllogictest 驱动、数据生成
│   # 预留，阶段 0 不创建：
│   #   ferrolap-exec/            # 阶段 1：Processor 图调度器（§3.5）
│   #   ferrolap-protocol-pg/     # 阶段 3：PostgreSQL wire（pgwire）
│   #   ferrolap-storage-row/     # HSAP 可选：行存/行列混存表格式
├── tests/
│   ├── sqllogictest/
│   └── clients/                  # JDBC / Python / Go 冒烟、探测语句清单
├── benchmarks/                   # 只放脚本；第三方数据集/查询运行时下载（§8.2）
└── docs/                         # 已有
    ├── README.md
    ├── architecture/
    └── design/
```

### 3.2 各 crate 职责与依赖

| Crate | 职责 | 主要依赖 | 对照 |
| --- | --- | --- | --- |
| `ferrolap-common` | `Error { kind: ErrorKind, .. }`（供各协议映射错误码）、各类 ID、配置结构、tracing 初始化 | serde、thiserror、tracing | Doris `fe-common` |
| `ferrolap-types` | 列类型与 Arrow 类型双向映射；不含任何线协议类型码 | common、**arrow 59.x（workspace 直依赖）** | `PrimitiveType` |
| `ferrolap-catalog` | Database / Table / Column / Distribution / Properties 等元数据对象；`MetaStore` trait（原子批量写、CAS、ID 分配）；内存实现 | common、types | FE catalog |
| `ferrolap-meta-local` | `MetaStore` 的 redb 实现 | catalog、redb | 单机版 BDB JE / databend-meta（只参考） |
| `ferrolap-storage-api` | `TableFormat` / `TableReader` / `TableWriter` trait、快照/Manifest 模型、提交器（CAS 提交）、快照差异、存储后端工厂（`Arc<dyn ObjectStore>`）、`MemEngine` | common、types、catalog、**arrow 59.x**、object_store 0.13 | BE storage 接口；Databend Fuse |
| `ferrolap-storage-columnar` | 写入缓冲、排序、写 Parquet 数据文件、生成 Manifest 与文件级统计、裁剪后交给 DataFusion `ParquetSource` 扫描 | storage-api、parquet 59.x、datafusion | Segment 读写 / Fuse Block |
| `ferrolap-sql` | `FerrolapDialect`（OLAP DDL）、`IdentifierPolicy`（§6.8）、DDL 校验 | types、catalog、sqlparser 0.62 | Nereids / StarRocks 文法 |
| `ferrolap-query` | `CatalogProvider`/`TableProvider` 适配、INSERT `DataSink`、MySQL 兼容函数、`VarProvider`、`FILES()`、`QueryExecutor` trait + `DataFusionExecutor` | catalog、storage-api、datafusion 55.2 | Planner / Coordinator |
| `ferrolap-session` | 会话状态（当前库、变量、方言、标识符策略、调度组）、`QueryEngine`、实现 `QueryBackend`；后台任务（快照过期与垃圾回收） | sql、query、catalog、protocol | `ConnectContext` / `StmtExecutor` |
| `ferrolap-protocol` | `QueryBackend`、`ProtocolFrontend`、`QueryOutput`、`SessionOptions`（§3.4） | common、types、arrow | — |
| `ferrolap-protocol-mysql` | 握手、认证、命令、结果集编码、类型/错误码映射、MySQL 专有兼容 | protocol、opensrv-mysql（git 固定提交）、tokio | FE `qe/mysql` |
| `ferrolap-http` | `/api/health`、`/metrics`、Stream Load | session、axum | Stream Load |
| `ferrolap-server` | 读配置、建 IO / CPU 两个运行时、装配 MetaStore、存储后端、表格式、各协议前端 | 全部 | FE/BE 入口 |
| `ferrolap-testkit` | 进程内实例、临时目录、sqllogictest `AsyncDB` 实现、数据生成 | session、server、sqllogictest、tpchgen | regression-test |

### 3.3 依赖方向（硬性约束，CI 强制检查）

```text
                           ferrolap-server（装配）
        ┌────────────┬───────────┼──────────────┬──────────────────────┐
 protocol-mysql  (protocol-pg)  http      meta-local      storage-columnar (storage-row)
        └─────┬──────┘           │            │                 │
       ferrolap-protocol ◄─impl─ ferrolap-session ──────────────┘
                                  │
                       ferrolap-sql   ferrolap-query ──► datafusion
                                  │
                   ferrolap-catalog   ferrolap-storage-api ──► arrow 59.x、object_store
                                  │
                       ferrolap-types   ferrolap-common
```

- 核心 crate（session / query / sql / catalog / storage-api）**不得**依赖任何 `protocol-*` 或任何具体表格式/MetaStore 实现。
- `ferrolap-types`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-protocol` **直接依赖 workspace 中的 `arrow = "59.3"`**，不经 `datafusion::arrow` 再导出，保证它们不依赖 DataFusion。workspace 把 arrow/parquet 版本钉在 DataFusion 55.2 要求的 59.x，CI 用 `cargo tree -d` 确认依赖图中只有一套 arrow。
- `storage-api` 的谓词用自有的最小 IR，不用 DataFusion `Expr`。只有 `ferrolap-query` 和 `ferrolap-storage-columnar` 直接接触 DataFusion。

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

- 结果集统一以 Arrow `RecordBatch` 流交付，由各协议自行编码。
- 错误按 `ErrorKind` 分类（`Parse`、`TableNotFound`、`Unsupported`…），由各协议映射成 MySQL errno/SQLSTATE 或 PG SQLSTATE。
- 会话变量在核心中是通用键值表。MySQL 握手期变量和客户端探测语句放在 `protocol-mysql` 的 compat 模块里，不进核心。

### 3.5 执行与调度

**目标形态（对比文档第 4 节结论，阶段 1 实现）**：Databend 式 Processor 图 + Doris 时间片 + Hologres 调度组。

- Processor trait 参考 Databend：`event()` 返回 `NeedData / NeedConsume / Sync / Async / Finished`；`Sync` 进 CPU 工作线程调用 `process()`，`Async` 进 tokio IO 运行时调用 `async_process()`。CPU 计算和 IO 显式分开。
- CPU 工作线程从全局队列 work-stealing 取任务；Processor 用满一个时间片（默认 100ms，与 Doris 一致）后让出。
- 调度组：每个查询属于一个 Scheduling Group，组间按 share + vruntime 做类 CFS 的公平选择（Hologres HOS）。后台任务（快照 GC、阶段 1 起的 Compaction、阶段 4 的 MV 刷新）进低优先级组。

**MVP 的做法（与 DataFusion 执行引擎的关系）**：

| 方面 | MVP（阶段 0） | 预留 / 阶段 1 |
| --- | --- | --- |
| 执行引擎 | DataFusion `ExecutionPlan`，pull 式分区流，向量化算子 | 自研 `ferrolap-exec` Processor 图；过渡期把 DataFusion 计划的分区流包成 Async Source Processor（“DataFusion 孤岛”），算子逐个迁移 |
| 执行入口 | `ferrolap-query` 定义 `QueryExecutor` trait，MVP 只有 `DataFusionExecutor` 一个实现 | 新增 `ProcessorExecutor`，按配置切换以便 A/B 对比 |
| 线程模型 | 两个 tokio 运行时：IO（协议、HTTP、存储 IO）和 CPU（查询执行，`cpu_threads`）；结果经有界通道交给 IO 侧，自然形成背压 | CPU 侧换成自研工作线程池（work stealing + 时间片） |
| 公平性 | 准入信号量（`max_concurrent_queries`、排队超时）；DataFusion `FairSpillPool` 限制总内存；查询超时；`KILL QUERY` 取消 | 调度组（share + vruntime）、Resource Group（阶段 3） |
| 调度组 | 每个查询上下文已带 `SchedulingGroupId`。MVP 只有 `default` 和 `background` 两个组；`background` 是 1~2 线程的独立运行时，跑 GC | 组配置、Classifier |
| 优化器 | DataFusion 规则优化器（`OptimizerRule` / `PhysicalOptimizerRule`） | 阶段 2：自研 Cascades memo + **DPhyp 定 Join 顺序** + 写入期统计（MVP 的 Manifest 已记录 min/max/null_count，并预留 NDV 草图字段） |

## 4. 关键依赖选型

### 4.1 工具链

- `rust-toolchain.toml` 固定为 **1.100.0**（2026-11-12 发布，已核实官方公告和 rustup 发布清单）。
- `rust-version`（MSRV）设为 **1.94**，即 DataFusion 55.2.0 声明的 MSRV。Edition 2024。

### 4.2 版本总表（2026-11-13 crates.io 核实）

| 依赖 | 建议版本 | 用途 | 备注 |
| --- | --- | --- | --- |
| `datafusion` | **55.2.0** | 计划、规则优化、执行、Parquet 数据源 | 依赖 arrow/parquet `^59.2`、sqlparser `^0.62`、object_store `^0.13.2` |
| `arrow` / `parquet` | **59.3.2**（workspace 直依赖） | 内存列格式、Parquet 读写 | crates.io 最新为 60.1.0，但必须与 DataFusion 一致，用 59.x |
| `sqlparser` | **0.62.0** | SQL 解析 | 最新为 0.64.0，同上原因用 0.62 |
| `object_store` | **0.13.2** | 存储后端抽象（§4.3） | 最新 0.14.2，但 DataFusion 55.2 要求 `^0.13.2` |
| `opensrv-mysql` | git `databendlabs/opensrv` 固定提交 `de6178b2`（2026-10-19，mysql_common 升至 0.37） | MySQL 服务端协议 | crates.io 上的 0.7.0 发布于 2024-02-21，较旧 |
| `tokio` | 1.54.1 | 异步运行时 | |
| `axum` | 0.8.9 | HTTP | MIT |
| `redb` | 4.5.0 | 单机 MetaStore | 纯 Rust，MIT/Apache-2.0 |
| `serde` / `toml` / `clap` / `tracing` / `thiserror` | 1.0.229 / 1.2.1 / 4.6.7 / 0.1.44 / 2.0.21 | 基础设施 | |
| `uuid` | 1.29.2（`v7`） | 文件名（按时间有序、全局唯一） | |
| `sqllogictest` | 0.29.1 | SQL 回归 | |
| `mysql_async` | 0.37.1 | 集成测试客户端 | |
| `tpchgen` / `tpchgen-arrow` | 4.0.0 | TPC-H 派生数据生成 | Apache-2.0 独立实现 |
| 预留 `object_store_opendal` + `opendal` | **0.58.0 + 0.58.x** | 阶段 3 接 HDFS/OSS/COS 等 object_store 不支持的后端 | 0.58.0 是最后一个支持 object_store 0.13 的版本；最新 0.60.5 要求 object_store `^0.14.1`，要等 DataFusion 升级到 object_store 0.14 后才能用 |
| 预留 `roaring` | **0.12.0**（2026-10-28，MSRV 1.90） | 阶段 2 删除向量（DelVector） | 对比文档中 Databend 用的是 `^0.10`；Ferrolap 直接用最新版 |
| 预留 `pgwire` | 0.42.2 | 阶段 3 PG 协议（视需求） | MIT/Apache-2.0 |
| 预留 `openraft` | 0.10.0 | 阶段 1 元数据服务 | |
| 可选 `iceberg` / `iceberg-datafusion` | 0.11.0 | M9 Iceberg 只读 | **与当前选型冲突**：`iceberg` 0.11.0 要求 arrow/parquet `^58.4`，DataFusion 55.2 要求 `^59.2`；`iceberg-datafusion` 0.11.0 要求 datafusion `^54`；`iceberg` 0.11.0 的 MSRV 为 1.95，高于本项目的 1.94 |

**只参考、不依赖**（已决策，对比文档决策 4，Wei，2026-11-13）：只有 `databend-meta`（GitHub 显示许可证为 Apache-2.0）和 Databend 维护的 iceberg-rust 分支只借鉴设计、不直接依赖。`opensrv` 与 `openraft` 可以直接依赖；阶段 0 允许 `opensrv-mysql` 的 git 依赖。Databend `ee` 目录下 Elastic-2.0 许可的代码一律不参考、不复制。

### 4.3 主要选型理由

**DataFusion**：Apache-2.0；SQL → 计划 → 规则优化 → 流式向量化执行的完整链路，原生 Parquet 读取（谓词下推、row group / 页索引裁剪）；`TableProvider`、`DataSink`、`OptimizerRule`、UDF、`VarProvider` 等扩展点齐全，不需要 fork。它在阶段 0 承担 Doris/StarRocks 中优化器加 BE 执行的角色；阶段 1 由 Processor 调度器、阶段 2 由 Cascades + DPhyp 逐步接管（§3.5）。备选方案 Polars（偏 DataFrame）、Velox（C++）、完全自研（周期太长）都不选。

**arrow-rs / sqlparser-rs**：版本钉在 DataFusion 要求的版本上。核心 crate 直接依赖 arrow，原因见 §3.3。OLAP DDL 扩展通过 `Dialect::parse_statement` 钩子实现，其余语法委托给 `MySqlDialect`；将来 PG 会话用 `PostgreSqlDialect`。

**存储后端抽象：MVP 用 `object_store`，OpenDAL 作为阶段 3 的补充后端**

| 方面 | object_store 0.13 | OpenDAL 0.58.x |
| --- | --- | --- |
| 与 DataFusion 的关系 | DataFusion 的 Parquet 读取、`FILES()`、ListingTable 本身就基于 `ObjectStore` trait，零适配 | 需要 `object_store_opendal` 桥接，且版本要和 object_store 对齐（见 §4.2） |
| 后端覆盖 | 本地、内存、S3、GCS、Azure、HTTP | 更广（另含 HDFS、OSS、COS、OBS 等） |
| 对象存储语义 | `put` 整对象写、按范围读、`PutMode::Create` 条件写 | 类似 |
| 结论 | **MVP 选用**：存储 IO 只认 `Arc<dyn ObjectStore>`，读写同一套接口 | 阶段 3 需要 object_store 不支持的后端时，经桥接接入，对上层透明 |

**opensrv-mysql**：databendlabs 维护，Apache-2.0，Databend 生产环境在用，提供握手、`mysql_native_password`、`COM_QUERY`/`COM_STMT_*` 回调和行编码。决策 4 允许阶段 0 直接依赖：用 git 依赖固定提交（已决策），确实需要改动时再 fork。它被封装在 `protocol-mysql` 内部，将来换成基于 `mysql_common` 自写也不影响核心。

**redb**：纯 Rust、ACID、单文件，不需要 C++ 工具链。在对象存储优先的设计里，它只保存少量可变状态（catalog、表头指针、ID、导入 label），见 §5.4。阶段 1 由 openraft 元数据服务取代（结构参考 databend-meta，但不依赖）。

**Hologres 参考点**：Hologres 兼容 PostgreSQL 协议，是阶段 3 PG 前端的主要参考；它的 `orientation`（column / row / row,column）和行列共存“双写、必须有主键、点查走行存”是 HSAP 可选能力的接口参考（§5.6）；列存属性 `clustering_key`、`event_time_column`、`bitmap_columns` 分别对应 Ferrolap 的排序键、文件级 min/max 裁剪和阶段 2 的 Bitmap 索引。

### 4.4 许可证策略（`deny.toml`）

- **允许**：Apache-2.0、MIT、MIT-0、BSD-2-Clause、BSD-3-Clause、ISC、Zlib、Unicode-3.0、**CDLA-Permissive-2.0**（`webpki-roots` / `webpki-root-certs` 1.x 当前使用的许可证，经 rustls 引入）、**MPL-2.0**（`webpki-roots` 较早版本使用；只允许作为未修改的依赖，不允许把 MPL 代码复制进仓库）。允许 OpenSSL 许可证的历史版本依赖需逐个列例外。
- **明确禁止**：BUSL-1.1、Elastic-2.0、SSPL-1.0、AGPL-3.0、GPL-2.0/3.0（含 `-or-later`）。LGPL 建议同样禁止（ASF 将其列为 Category X）。
- 另开启 `advisories`（RustSec）和 `bans`（重复的 arrow/parquet/object_store 主版本视为错误）。

## 5. 存储层：接口与原则

> 本节只给总体接口和原则。文件格式、Manifest 编码、GC 细节、并发冲突处理等**详见《存储层详细设计》（待写，由存储负责人撰写）**。

### 5.1 原则（对比文档第 5、11 节结论）

1. **对象存储语义**：数据和表元数据都是**不可变对象**，只整对象写、按范围读，不追加、不原地修改、不依赖目录或 rename。所有可变状态只有每张表的“当前快照指针”，放在 `MetaStore` 中。
2. **元数据快照**（Databend Fuse / Snowflake 式）：每次提交生成一个新的不可变 Snapshot。读请求固定在某个 Snapshot 上，天然得到快照隔离；Time Travel 和增量计算的变更源也来自这里。
3. **本地盘只是一个后端**：MVP 后端为本地文件系统（另有内存后端供测试），远端后端在阶段 3 生产化。表格式代码不区分后端。
4. **先写不可变文件，后提交元数据**：提交点是 `MetaStore` 中表头指针的 CAS。正确性不依赖 rename 的原子性。

### 5.2 快照模型与术语映射

```text
MetaStore: table_head[table_id] = { version, snapshot_path }      ← 唯一可变状态，CAS 更新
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

| Ferrolap | 含义 | Databend Fuse | StarRocks | Iceberg |
| --- | --- | --- | --- | --- |
| Snapshot | 表某一版本的清单根 | Snapshot | 表版本 | Snapshot |
| Manifest | 一次提交新增的文件清单及统计 | Segment | Rowset（逻辑上相当） | Manifest |
| Segment（数据文件） | 不可变列式数据文件；v0 = Parquet，v1 = 阶段 2 自研 | Block | Segment | Data file |
| Tablet / bucket | 逻辑分布单元，记为数据文件的 `bucket_id` 属性，不再对应目录 | — | Tablet | bucket 分区变换 |

各层的处理：**Tablet** 保留为逻辑概念（阶段 1 的调度和分布单位）；**Rowset** 不再作为物理目录，语义上由“一次提交的 Manifest”承担；**Segment** 保留，指数据文件，与对比文档中“Segment v0 / v1”的说法一致。注意：Fuse 中的 “Segment” 对应这里的 Manifest，阅读 Databend 资料时要换算。

### 5.3 表格式接口（`ferrolap-storage-api`）

```rust
/// 表格式：列存为首个实现；行存 / 行列混存（HSAP 可选能力）预留
pub trait TableFormat: Send + Sync {
    fn kind(&self) -> FormatKind;                         // Columnar | Row | Hybrid（后两者预留）
    fn capabilities(&self) -> FormatCaps;                 // 谓词下推种类、是否支持点查/更新
    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>>;
}

pub trait TableHandle: Send + Sync {
    fn reader(&self, snapshot: &Snapshot) -> Result<Box<dyn TableReader>>;
    fn writer(&self, txn: TxnId) -> Result<Box<dyn TableWriter>>;
    /// 预留：主键点查（HSAP 可选能力），MVP 恒为 Unsupported
    fn point_lookup(&self, _keys: &RecordBatch, _snapshot: &Snapshot)
        -> Result<Option<RecordBatch>> { Err(Error::unsupported("point lookup")) }
}

pub trait TableReader: Send {
    /// 通用扫描：投影 + 谓词 IR + limit → Arrow 流（列存另提供 DataFusion 原生扫描计划）
    fn scan(&self, req: ScanRequest) -> Result<BoxStream<'static, Result<RecordBatch>>>;
}

#[async_trait]
pub trait TableWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// 写完所有不可变数据文件和 Manifest，返回待提交结果（尚不可见）
    async fn finish(self: Box<Self>) -> Result<PendingCommit>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// 与表格式无关的提交器：生成新 Snapshot 并 CAS 表头指针
pub trait Committer: Send + Sync {
    async fn commit(&self, table: TableId, pending: PendingCommit) -> Result<CommittedVersion>;
}

/// 快照差异：两个版本之间新增 / 移除的数据文件。供阶段 4 Dynamic Table 增量刷新使用
pub trait SnapshotDiff {
    async fn changes_between(&self, table: TableId, from: Version, to: Version) -> Result<FileChanges>;
}
```

### 5.4 提交顺序与崩溃语义

```text
1. TableWriter 写数据文件：每个文件用 UUIDv7 命名、整对象 put，完成后才进入下一步
2. 写 Manifest（同样是唯一命名的不可变对象）
3. 读取当前表头 → 生成新 Snapshot（parent = 当前 version，manifest = 旧列表 + 新 Manifest）→ put
4. 先确认本次 Snapshot 引用的数据文件和 Manifest 都还在，再 MetaStore CAS(table_head: 旧 → 新)，redb 以 Durability::Immediate 落盘   ← 提交点
5. CAS 失败（并发提交）：Duplicate 只追加、无冲突，基于新表头重新生成 Snapshot 后重试（不重写数据和 Manifest），超过重试上限则报错
```

- **第 4 步之前崩溃**：已写的文件没有被任何 Snapshot 引用，对读者不可见，由 GC 回收。启动时不需要恢复扫描。
- **第 4 步之后崩溃**：数据和元数据都已持久化。
- **提交前核对**：CAS 之前，提交器确认 Snapshot 引用的数据文件和 Manifest 都还在。缺了就放弃本次提交并报错，不把已经不在的文件写成已提交。
- **GC / 快照过期**：后台任务按保留策略（默认保留 24 小时内的 Snapshot，且至少保留最新一个）删除过期 Snapshot，再删除不再被任何保留快照引用的 Manifest 和数据文件。进行中事务的文件登记在 MetaStore 里，GC 跳过这些文件，不删除。宽限期（默认 1 小时）是第二道保护。启动时检查宽限期大于导入超时和事务超时的上限，否则拒绝启动。对比文档风险 6（旧文件累积）由此覆盖。
- **TRUNCATE**：提交一个空 Snapshot。**DROP TABLE**：删除 catalog 项和表头指针，文件交给 GC 延迟清理。
- **小文件保护**（MVP 没有 Compaction）：单表可见数据文件数超过 `max_files_per_table`（默认 10,000）时拒绝写入并给出提示。服务端攒批写入在阶段 1 做。

**本地文件系统后端的持久性要求**：object_store 自带的 `LocalFileSystem` 在 put 时先写临时文件再改名，但不做 fsync。Ferrolap 的本地后端自己包装：写到同目录下的临时文件 → fsync 文件 → 换成最终名 → **fsync 父目录**，全部完成后 put 才返回。`PutMode::Create` 用 `hard_link` 或 `renameat2(RENAME_NOREPLACE)` 换成最终名，已有文件绝不覆盖；普通 `rename` 只用于覆盖模式。临时文件统一用 `.tmp-` 前缀，读者忽略，由 GC 清理。

### 5.5 Catalog 与 MetaStore

- 对象层级：`internal catalog → Database → Table`，全部用单调递增的数字 ID 标识。
- `TableMeta`：列定义、`keys_type`（MVP 仅 `DUP_KEYS`）、排序键、分区（MVP 只有默认分区；`PARTITION BY` 解析后报 `Unsupported`）、分布（`HASH(cols) BUCKETS n`，写入时按 bucket 切分文件，缺省为 CPU 核数）、`properties`（含预留的 `orientation`，MVP 只接受 `column`）、`schema_version`。
- `MetaStore` trait：`get/list`、`write_batch`（原子）、`compare_and_swap`、`next_id`。MVP 实现为 redb，**只保存**：catalog 对象、`table_head`、ID 分配器、Stream Load label（去重）、事务记录。Snapshot、Manifest 和数据文件都放在对象存储中。
- 对 redb 角色的重新评估：在这种设计下 redb 只是一个小型的事务性 KV，不承载数据层级元数据，所以“单机、零依赖、纯 Rust”就够了，采纳为 MVP 实现。阶段 1 换成 openraft 元数据服务时只换 `MetaStore` 实现。把 catalog 也放进对象存储、用条件写做 CAS（Iceberg/Delta 方式）可以让节点完全无状态，列为远期选项（P2）。
- `information_schema`（`schemata`、`tables`、`columns`）由 catalog 动态生成。

### 5.6 存储布局与可选能力

```text
<storage root>/                    # 本地后端：<data_dir>/storage；S3 后端：s3://bucket/prefix
└── db_<db_id>/tbl_<table_id>/
    ├── data/<uuidv7>.parquet
    ├── manifest/<uuidv7>.<ext>
    └── snapshot/<version 补零到 20 位>_<uuidv7>.<ext>
<data_dir>/
├── meta/ferrolap.redb             # MetaStore（不在对象存储中）
├── LOCK                           # 进程互斥文件锁
└── log/
```

- **数据文件 v0 = Parquet**（已决策）：按排序键排序后写出；开启列统计和页索引；格式版本同时写入 Parquet footer 的 key-value 和 Manifest，供 v1 推出后按版本分派读取。具体参数见存储层详细设计。
- **删除向量**：Manifest 中的每个文件预留 `deletion_vector: Option<path>` 字段，阶段 2 用 roaring 0.12 实现。
- **HSAP（可选能力，MVP 不做，只留接口）**：`FormatKind::Row / Hybrid`、`point_lookup`、`orientation` 属性。参考 Hologres：行列共存双写、必须有主键、点查走行存，排在 Primary Key 表之后。具体选型（包括是否引入 LSM 类存储库）留到决定做该能力时再评估。
- **物化视图**：采用 Dynamic Table 增量刷新模型（对比文档第 9 节），**MVP 不纳入**。预留的部分包括：`SnapshotDiff::changes_between`（M4 实现并测试，作为增量变更源）、后台任务框架（MVP 用于 GC，将来用于刷新调度）、低优先级调度组（§3.5）。`CREATE DYNAMIC TABLE` 在 MVP 中报 `Unsupported`。

## 6. MySQL 协议接入

全部实现在 `ferrolap-protocol-mysql` 中，对核心只调用 `QueryBackend`。

### 6.1 连接与握手

- 监听 `mysql.port`，默认 **9030**（已决策，与 Doris/StarRocks 一致）。
- Server Greeting（Protocol 10）：`server_version` 可配置，默认 `8.0.33-ferrolap-<版本号>`（已决策）。capability 至少包含 `CLIENT_PROTOCOL_41`、`CLIENT_SECURE_CONNECTION`、`CLIENT_PLUGIN_AUTH`、`CLIENT_CONNECT_WITH_DB`、`CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`；`CLIENT_DEPRECATE_EOF` 视 opensrv 支持情况而定（待实测，P6）。默认 collation 为 `utf8mb4_general_ci`（id 45）。
- 阶段 0 不支持 TLS，不声明 `CLIENT_SSL`。JDBC 需设置 `sslMode=DISABLED`。
- 连接属性记入 `ClientInfo`。

### 6.2 认证

- 阶段 0 使用 `mysql_native_password`；用户来自配置 `[[auth.users]]`，默认 `root` 空密码，只在监听 127.0.0.1 时允许。
- MySQL 8 客户端默认插件为 `caching_sha2_password`，服务端返回 `AuthSwitchRequest` 切换到 `mysql_native_password`。
- **待实测（P5）**：MySQL 9.0 起服务端移除了 `mysql_native_password`；客户端插件按官方说明保留，但改为动态加载，部分发行版构建曾缺少该插件（例如 Homebrew 的 mysql-client 9.0，后来已修复）。需要实测 MySQL 9.x 的 CLI 和 libmysqlclient 系驱动能否连接。如果不行，就提前实现 `caching_sha2_password`：快速认证加 RSA 公钥交换的完整认证，不依赖 TLS。
- `caching_sha2_password` 的完整支持原计划与 TLS 一起在阶段 1 做。

### 6.3 命令支持

| 命令 | 阶段 0 | 说明 |
| --- | --- | --- |
| `COM_QUERY` | M5 | 支持多语句（`CLIENT_MULTI_STATEMENTS`） |
| `COM_INIT_DB` / `COM_PING` / `COM_QUIT` / `COM_FIELD_LIST` | M5 | |
| `COM_STMT_PREPARE/EXECUTE/CLOSE/RESET` | M7 | JDBC 默认在客户端拼接参数；Go 驱动默认使用服务端预处理，所以 M7 必须实现；结果用二进制行协议 |
| `COM_STMT_SEND_LONG_DATA`、`COM_CHANGE_USER`、`COM_RESET_CONNECTION` | 不支持 | 返回 1047 |
| `LOAD DATA LOCAL INFILE` | 不支持 | 用 Stream Load 代替 |

### 6.4 结果集编码

- ColumnCount → ColumnDefinition41 ×N → 文本行 → OK/EOF；按 `RecordBatch` 逐批编码写出，不在内存中物化整个结果集。
- 值格式：`DECIMAL` 按 scale 补零；`DATE` = `YYYY-MM-DD`；`DATETIME` = `YYYY-MM-DD HH:MM:SS[.ffffff]`；`BOOLEAN` = `1/0`；NULL 编码为 `0xFB`。编码前先把 `Dictionary`、`Utf8View`、`LargeUtf8` cast 成基础类型。
- `Affected` → OK 包。

### 6.5 类型映射

| Ferrolap SQL | Arrow | MySQL 列类型 |
| --- | --- | --- |
| BOOLEAN | Boolean | `TINY`（len=1） |
| TINYINT / SMALLINT / INT / BIGINT | Int8/16/32/64 | `TINY` / `SHORT` / `LONG` / `LONGLONG` |
| FLOAT / DOUBLE | Float32/64 | `FLOAT` / `DOUBLE` |
| DECIMAL(p,s)，p≤38 | Decimal128 | `NEWDECIMAL` |
| DATE / DATETIME | Date32 / Timestamp(µs) | `DATE` / `DATETIME` |
| CHAR / VARCHAR / STRING | Utf8 | `VAR_STRING`（charset 45）；STRING 按 `BLOB` 长度报告 |
| VARBINARY | Binary | `BLOB`（charset 63） |
| JSON | Utf8 | `JSON` |

不支持 LARGEINT、无符号整数列、Decimal256（已决策）；不支持 ARRAY/MAP/STRUCT。类型码映射放在 `protocol-mysql` 中；PG 实现将来另写一份 OID 映射。

### 6.6 错误码映射

| ErrorKind | errno | SQLSTATE |
| --- | --- | --- |
| Parse | 1064 | 42000 |
| DatabaseNotFound | 1049 | 42000 |
| TableNotFound | 1146 | 42S02 |
| ColumnNotFound | 1054 | 42S22 |
| AlreadyExists（表 / 库） | 1050 / 1007 | 42S01 / HY000 |
| AccessDenied | 1045 | 28000 |
| Unsupported | 1235 | 42000 |
| 其他 | 1105 | HY000 |

### 6.7 客户端兼容的最低要求

| 客户端 | 典型探测语句 | 处理 |
| --- | --- | --- |
| `mysql` CLI | `select @@version_comment limit 1`、`SELECT DATABASE()`、`show databases/tables` | 系统变量 + SHOW |
| Connector/J 8.x/9.x | `SELECT @@session.auto_increment_increment, @@character_set_*, @@collation_*, @@init_connect, @@interactive_timeout, @@license, @@lower_case_table_names, @@max_allowed_packet, @@net_write_timeout, @@performance_schema, @@sql_mode, @@system_time_zone, @@time_zone, @@transaction_isolation, @@wait_timeout`；`SET NAMES utf8mb4`；`SET character_set_results = NULL`；`SET autocommit=1` | `VarProvider` 系统变量表；未知 `SET` 接受并给 warning |
| PyMySQL / Go 驱动 | `SET NAMES`、`SET AUTOCOMMIT`；Go 驱动用 `COM_STMT_*` | M5 / M7 |
| DBeaver / BI | `SHOW VARIABLES LIKE`、`SHOW FULL COLUMNS`、`SHOW WARNINGS`、`SELECT CONNECTION_ID()`、`information_schema.*` | M7 |
| 事务语句 | `BEGIN` / `COMMIT` / `ROLLBACK` | 接受，但每条语句独立提交 |

探测语句清单维护在 `tests/clients/probe_queries.md`。

### 6.8 标识符规则（已决策：先按 MySQL 兼容，为 PG 预留）

- `ferrolap-sql` 定义 `IdentifierPolicy` trait，由协议前端通过 `SessionOptions.ident_policy` 为每个会话选择：
  - **`MySqlPolicy`（MVP 唯一实现）**：库名、表名大小写敏感（与 MySQL `lower_case_table_names=0` 一致）；列名、别名匹配时大小写不敏感，输出保留定义时的写法；反引号用于引用标识符。
  - **`PgPolicy`（阶段 3 预留）**：未加引号的标识符转小写，双引号内保留原样（即 DataFusion 默认的规范化行为）。
- 实现上，MySQL 会话关闭 DataFusion 的标识符规范化（`enable_ident_normalization = false`），在绑定前把列引用改写成 catalog 中的规范名。catalog 同时保存原始名和规范化键，建表时按大小写不敏感检查列名是否重复。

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
DUPLICATE KEY(lo_orderkey, lo_orderdate)       -- 可省略：默认取前 1~3 列
DISTRIBUTED BY HASH(lo_orderkey) BUCKETS 8     -- 可省略：RANDOM，BUCKETS = CPU 核数
PROPERTIES ("orientation" = "column");         -- 预留；MVP 只接受 column

DROP TABLE [IF EXISTS] t;
TRUNCATE TABLE t;
SHOW DATABASES; SHOW TABLES; SHOW CREATE TABLE t; DESC t; SHOW FULL COLUMNS FROM t;
SHOW VARIABLES [LIKE ...]; SHOW PROCESSLIST;
```

以下语法返回 `Unsupported`，并在错误信息中注明计划阶段：`AGGREGATE KEY`、`UNIQUE KEY`、`PRIMARY KEY`、`PARTITION BY`、`ALTER TABLE`（M7 可选做 `ADD/DROP COLUMN`）、`CREATE INDEX`、`CREATE MATERIALIZED VIEW`、`CREATE DYNAMIC TABLE`、`CREATE EXTERNAL CATALOG`。

**DML**：`INSERT INTO t [(cols)] VALUES ... / SELECT ...`；`INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet|csv')`（只读本地路径，受 `storage.files_allowed_dirs` 白名单限制）。不支持 `UPDATE`、`DELETE`、`INSERT OVERWRITE`。

**查询**：DataFusion 支持的 `SELECT` 全集；`EXPLAIN [ANALYZE]`。

**函数**：DataFusion 内置函数，加第一批 MySQL 兼容函数（`ifnull`、`if`、`date_format`、`str_to_date`、`unix_timestamp`、`from_unixtime`、`curdate`/`now`、`datediff`、`date_add`/`date_sub`、`concat_ws`、`substring_index`、`database()`、`version()`、`connection_id()`、`last_insert_id()`）。清单维护在 `docs/compat/functions.md`，避免兼容面无限扩大（对比文档风险 4）。

### 7.2 HTTP 接口

监听 `http.port`，默认 **8030**。

| 接口 | 说明 |
| --- | --- |
| `GET /api/health` | 存活 / 就绪检查 |
| `GET /metrics` | Prometheus 指标：连接数、QPS、查询耗时、导入量、文件数、GC 统计 |
| `PUT /api/{db}/{table}/_stream_load` | Stream Load |

Stream Load 兼容范围：HTTP Basic 认证；header 支持 `label`（幂等，保存 3 天）、`format`（csv/json）、`column_separator`、`row_delimiter`、`columns`（只做列名映射）、`skip_header`、`strip_outer_array`、`max_filter_ratio`、`timeout`；正确处理 `Expect: 100-continue`；响应字段沿用 Doris/StarRocks（`TxnId`、`Label`、`Status`、`Message`、`NumberTotalRows`、`NumberLoadedRows`、`NumberFilteredRows`、`LoadBytes`、`LoadTimeMs`）；请求体按流解码，默认上限 10GB。一次 Stream Load 对应一次快照提交（§5.4）：进行中的导入在 MetaStore 里记为活动事务，孤儿 GC 不删它的文件，CAS 前再核对文件仍在。导入超时必须小于 `storage.orphan_grace_period`，启动时检查这一点。

### 7.3 配置（`conf/ferrolap.toml`）

```toml
[server]
listen_host = "127.0.0.1"
io_threads = 0                 # 0 = 自动
cpu_threads = 0                # 0 = CPU 核数（查询执行运行时）
max_concurrent_queries = 64
queue_timeout = "30s"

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
stream_load_max_timeout = "30m"  # 导入超时上限，须小于 storage.orphan_grace_period

[storage]
data_dir = "./data"
backend = "local"              # local | memory；s3 仅在 CI 兼容性测试中使用
# root = "s3://bucket/prefix"  # 阶段 3
format = "columnar"            # 预留 row / hybrid（HSAP 可选能力）
write_buffer_size = "256MB"
max_files_per_table = 10000
snapshot_retention = "24h"
orphan_grace_period = "1h"     # 须大于 stream_load_max_timeout 与 txn_timeout，启动时检查
txn_timeout = "30m"             # 事务超时上限，须小于 orphan_grace_period
files_allowed_dirs = []

[query]
target_partitions = 0
memory_limit = "70%"
query_timeout = "300s"

[[auth.users]]
name = "root"
password_sha1 = ""

[log]
level = "info"
dir = "./log"
```

所有配置项都可以用环境变量覆盖（`FERROLAP__MYSQL__PORT=9030` 形式）。

### 7.4 内嵌 API

`ferrolap-session` 提供 `Engine::open(config).execute(sql)`，供 sqllogictest、基准测试和工具直接调用，不经过任何协议。

## 8. 测试策略

### 8.1 测试层次

| 层次 | 工具 | 覆盖内容 | 运行时机 |
| --- | --- | --- | --- |
| 单元测试 | cargo nextest | 类型映射、DDL 解析、标识符策略、谓词 IR、快照与 Manifest 构造、CAS 冲突重试、MySQL 包编解码 | 每个 PR |
| 存储一致性套件 | 自研 + proptest | 同一套用例分别在 `MemEngine`、列存 + 内存后端、列存 + 本地后端上运行：写入后读出一致、快照隔离、`changes_between` 正确；在提交序列各步插入故障（kill）后重启，可见数据等于最后一次成功提交，孤儿文件能被 GC 清掉 | 每个 PR（小规模），每日（大规模） |
| 对象存储兼容 | MinIO 容器 + object_store S3 后端 | 存储一致性套件跑在 S3 语义上，验证“对象存储优先”没有被本地后端的特性破坏 | 每日 |
| SQL 回归 | sqllogictest 0.29.1 | 同一份 `.slt` 两种跑法：进程内直连，以及经 MySQL 协议（`mysql_async`） | 每个 PR |
| 复用上游用例 | DataFusion `.slt`（Apache-2.0） | 挑选与 SQL 语义相关的子集（排除 TPC-H/ClickBench 相关用例），保留来源和许可证声明 | 每个 PR |
| 客户端集成 | Docker 客户端矩阵 | mysql CLI 8.x / **9.x**、Connector/J 8.x / 9.x、PyMySQL、Go 驱动、DBeaver 探测语句回放 | 每个 PR（CLI + JDBC），每日（全矩阵） |
| Stream Load | curl + 集成测试 | CSV/JSON、label 去重、过滤率、大文件流式 | 每个 PR |
| 基准 | 见 §8.2 | 结果正确性 + 耗时 | 每日 SF1；每周和发版前 SF10、ClickBench |
| 性能回归 | 固定机型的自托管 runner | 单条查询变慢超过 15% 或总耗时变慢超过 5% 时报警 | 每日 |

### 8.2 基准数据与许可证

- **ClickBench**：仓库许可证为 **CC BY-NC-SA 4.0**（已核实），与 Apache-2.0 不兼容。它的 DDL、查询和数据**都不拷进本仓库**。`benchmarks/clickbench/fetch.sh` 在运行时从 ClickBench 仓库的固定提交下载 DDL/查询、从官方地址下载数据集，放到 `.gitignore` 中的目录；本仓库只保存适配脚本（例如把 DDL 转成 Ferrolap 方言的转换逻辑）。
- **TPC-H**：数据由 `tpchgen`（Apache-2.0 独立实现）生成。对外一律称为“基于 TPC-H 的派生测试”，结果注明“非官方、未经审计、不可与 TPC 公布的结果比较”，遵守 TPC EULA 对使用 TPC 名称和发布结果的限制。查询文本不入库，基准在运行时获取或生成 `.slt`，放到 `.gitignore` 中的目录（与 ClickBench 相同）；仓库内的 `.slt` 只放自写用例（已决策，见 §10.1）。
- **SSB**：数据用 `ssb-dbgen` 生成，或由 TPC-H 数据转换而来，不用 `tpchgen`。许可证待基准工程师确认。查询文本同样不入库，运行时获取。

### 8.3 CI（GitHub Actions）

1. `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`
2. `cargo deny check`（§4.4）
3. 依赖方向检查：核心 crate 的依赖图中不得出现 `ferrolap-protocol-*`、`ferrolap-storage-columnar`、`ferrolap-meta-local`、`opensrv-mysql`；`storage-api`、`types`、`catalog`、`protocol` 的依赖图中不得出现 `datafusion`；`cargo tree -d` 中 arrow/parquet/object_store 只能各有一个主版本
4. `cargo nextest run --workspace`
5. sqllogictest（进程内 + MySQL 协议两种）
6. 客户端冒烟（服务容器）
7. 每日任务：MinIO 兼容测试、TPC-H 派生 SF1、全客户端矩阵、大规模故障注入

## 9. 里程碑拆分

原则：先交付**抽象和内存实现**；**具体表格式（M4）和具体协议（M5）排在后面，二者只依赖 M1/M2 的 trait，可以并行开发，也可以整体替换**。每个里程碑对应一个 PR（过大时可在里程碑内再拆，但每个都要能独立合入、CI 全绿）。仓库目前只有文档，因此从 M0 开始。

| 里程碑 | 交付物 | 验收标准 |
| --- | --- | --- |
| **M0 工程骨架** | workspace、`rust-toolchain.toml`（1.100.0）、`deny.toml`（§4.4）、各 crate 空壳和依赖方向；`ferrolap-common`；CI 第 1~4 步。`LICENSE` 与 `NOTICE` 已在仓库中 | build / test / clippy / deny 全绿；依赖方向检查脚本可用；`ferrolapd --config` 能启动并正常退出 |
| **M1 核心抽象** | `ferrolap-types`；`ferrolap-catalog`（含 `MetaStore` trait 和内存实现）；`ferrolap-storage-api`（`TableFormat` 等 trait、Snapshot/Manifest 模型、`Committer`、`SnapshotDiff`、存储后端工厂、`MemEngine`）；`ferrolap-protocol`；`IdentifierPolicy` trait | trait 都有 rustdoc；`MemEngine` 通过存储一致性套件；不依赖任何具体格式、协议或 DataFusion |
| **M2 SQL 与查询（内存）** | `ferrolap-sql`（方言、DDL、`MySqlPolicy`）；`ferrolap-query`（DataFusion 适配、`QueryExecutor` + `DataFusionExecutor`、INSERT Sink、系统变量、函数）；`ferrolap-session`（会话、`Engine`、调度组字段、准入控制）；`ferrolap-testkit` 和进程内 sqllogictest | 基于 `MemEngine` 的 `.slt` 覆盖 DDL、INSERT。TPC-H 22 条查询由测试工具在运行时获取或生成 `.slt`，放在 `.gitignore` 目录、不入库；仓库内的 `.slt` 只放自写用例。大小写规则用例通过；不支持的 DDL 返回清晰的 `Unsupported` |
| **M3 MetaStore 持久化** | `ferrolap-meta-local`（redb）：catalog、`table_head` CAS、ID 分配、label、事务记录；`LOCK` 文件 | 重启后元数据完整；`MetaStore` 一致性套件在内存和 redb 两种实现上都通过；并发 CAS 测试通过 |
| **M4 列存表格式 v0 + 存储后端** | `ferrolap-storage-columnar`（Parquet 数据文件、Manifest、Snapshot、提交与冲突重试、文件级统计裁剪、原生 Parquet 扫描计划）；本地持久后端（fsync 文件和父目录）与内存后端；`changes_between`；快照过期与孤儿 GC 后台任务；`TRUNCATE` / `DROP` | 存储一致性套件（含故障注入）通过；M2 的全部 `.slt` 在列存格式上通过；TPC-H 派生 SF1 结果正确；MinIO 兼容测试通过；`EXPLAIN` 能看到文件级裁剪 |
| **M5 MySQL 协议 v1** | `ferrolap-protocol-mysql`（握手、`mysql_native_password` + AuthSwitch、`COM_QUERY` 等、文本结果集流式编码、类型和错误码映射、compat 模块）；`ferrolapd` 装配完成 | CLI 8.x、Connector/J 8.x/9.x、PyMySQL 的探测语句全部成功；经协议跑的 `.slt` 全部通过；MySQL 9.x CLI 实测结论记入 P5；1000 个空闲连接时内存低于 200MB |
| **M6 导入** | `ferrolap-http`（health、metrics、Stream Load）；`FILES()` 表函数 | curl 示例可用；label 重复时返回 `Label Already Exists`；导入 10GB CSV 时 RSS 不随文件大小线性增长；可导入 TPC-H 派生 SF10 |
| **M7 兼容性补齐** | `COM_STMT_*` 和二进制协议；`information_schema`、BI 探测语句；可选 `ALTER TABLE ADD/DROP COLUMN`（只改元数据，读旧文件时补 NULL） | Go 驱动（默认配置）和 DBeaver 可用；JDBC 在 `useServerPrepStmts=true` 下测试通过 |
| **M8 基准与发布** | `benchmarks/` 脚本（ClickBench 运行时下载）、每日性能回归、部署文档、v0.1.0 发布说明 | TPC-H 派生 SF10、SSB SF10、ClickBench 43 条查询结果正确并产出基线；性能回归任务连续 7 天稳定 |
| **M9（可选）Iceberg 只读** | 基于 iceberg-rust 的只读外部 Catalog | **前提**：iceberg-rust 发布支持 arrow/parquet 59.x 且 `iceberg-datafusion` 支持 DataFusion 55.x 的版本（0.11.0 仍为 arrow `^58.4`、datafusion `^54`），同时 MSRV 从 1.94 提高到至少 1.95（0.11.0 要求 1.95）；否则顺延到阶段 1。只依赖上游 apache/iceberg-rust，Databend 分支只作参考 |

依赖关系：M0 → M1 → M2 → {M3 → M4} 与 {M5} 并行 → M6（依赖 M4）→ M7（依赖 M5）→ M8。按 2~3 名全职 Rust 工程师估算，约需 12~16 周。

## 10. 决策记录与待决策问题

### 10.1 已决策

| # | 事项 | 结论 |
| --- | --- | --- |
| Q1 | 协议路线 | 先做 MySQL 协议。阶段 3 前后加入 PostgreSQL 协议，具体时间视需求。协议层从第一天可插拔（`ferrolap-protocol`） |
| Q2 | HSAP 行存点查 | 只作为可选能力，排在 Primary Key 表之后。MVP 不做，只预留 `FormatKind::Row/Hybrid`、`point_lookup` 和 `orientation` 属性 |
| — | 存储接口取向 | 对象存储优先：不可变文件 + 元数据快照，本地盘只是一种后端（§5）。阶段 0 的访问库见 P1 |
| — | Databend 组件 | 只有 databend-meta 和 Databend 维护的 iceberg-rust 分支只参考、不直接依赖。opensrv 与 openraft 可以直接依赖；阶段 0 允许 opensrv 的 git 依赖（对比文档决策 4） |
| Q3 | 数据文件格式 | v0 用 Parquet，阶段 2 推出自研 v1；格式版本写入文件和 Manifest |
| Q4 | 单机元数据存储 | 用 redb 实现 `MetaStore`，只保存 catalog、表头指针、ID、label 等少量可变状态；阶段 1 换成 openraft 元数据服务 |
| Q5 | opensrv-mysql 引入方式 | 阶段 0 允许直接 git 依赖，固定到提交 `de6178b2`（决策 4）；确实需要改动时再 fork 到项目组织 |
| Q6 | 握手版本号 | 可配置，默认 `8.0.33-ferrolap` |
| Q7 | DataFusion 版本策略 | 跟随最新大版本，新版发布后 4 周内升级；只有 `ferrolap-query` 和 `storage-columnar` 直接接触 DataFusion |
| Q8 | Iceberg | 作为可选里程碑 M9，前提见 §9 |
| Q9 | 默认端口 | 沿用 9030 / 8030，可配置 |
| Q10 | 标识符大小写 | 先按 MySQL 兼容（库表名敏感、列名不敏感），通过按会话/协议选择的 `IdentifierPolicy` 为 PG 预留（§6.8） |
| Q11 | 扩展数值类型 | 阶段 0 不支持 LARGEINT、无符号整数列、Decimal256 |
| Q12 | Compaction | 阶段 0 不做，靠文件数上限保护；阶段 1 与服务端攒批、Aggregate 模型一起做 |
| — | 执行调度 | Databend 式 Processor 图 + Doris 时间片 + Hologres 调度组，阶段 1 实现；MVP 用 DataFusion 执行，预留 `QueryExecutor` 和调度组接口（§3.5） |
| — | 物化视图 | 刷新采用 Dynamic Table 增量模型，改写以 Doris SPJG 为规格，阶段 4 实现；MVP 不纳入，只预留快照差异接口和后台任务框架 |
| — | 位图库 | roaring 0.12.0，阶段 2 用于删除向量 |
| P1 | 阶段 0 存储访问库 | object_store 0.13；opendal 留到阶段 3，经 `object_store_opendal` 放在存储 trait 之后。见对比文档「项目经理补充决定」第 1 条 |
| P4 | 基准查询文本 | TPC-H 与 ClickBench 的查询文本不入库，基准在运行时获取。见对比文档「项目经理补充决定」第 5 条 |
| P8 | Arrow Flight SQL | 阶段 4 交付，MVP 不做。见对比文档「项目经理补充决定」第 2 条 |

### 10.2 待决策 / 待实测

| # | 问题 | 选项 | 倾向建议 | 负责人 |
| --- | --- | --- | --- | --- |
| P2 | 表头指针和 catalog 放在哪里 | MetaStore CAS / 对象存储条件写（Iceberg/Delta 方式） | MVP 用 MetaStore CAS；条件写作为远期“完全无状态”选项 | 存储层详细设计 |
| P3 | Manifest / Snapshot 编码与文件参数 | JSON / 二进制（prost 等） | MVP 用 JSON（带 `format_version`），视规模再改 | 存储层详细设计 |
| P5 | MySQL 9.x 客户端对 `mysql_native_password` 的支持 | — | M5 实测；不通过则提前实现 `caching_sha2_password`（RSA 交换，不依赖 TLS） | 协议负责人 |
| P6 | opensrv 对 `CLIENT_DEPRECATE_EOF`、AuthSwitch 细节的支持 | 用上游 / fork 补丁 | M5 实测后决定是否 fork | 协议负责人 |
| P7 | MSRV | 保持 1.94 / 提高到 1.95 | 保持 1.94；M9 落地时提高到 1.95 | 项目经理 |
| P9 | 高频小写入：MVP 只靠文件数上限是否够 | 文件数上限 / 提前做服务端攒批 | MVP 用上限，阶段 1 做攒批 | 项目经理 |

## 11. 参考资料

- 上游对比文档：[olap-architecture-comparison.md](../architecture/olap-architecture-comparison.md)；早期版本 [doris-vs-starrocks.md](../architecture/doris-vs-starrocks.md)
- Databend Fuse 引擎：https://docs.databend.com/guides/how-databend-works/how-databend-fuse-engine-works.md ；Pipeline 执行源码解读：https://databend-internals.psiace.me/docs/source-reading/pipeline-execution/
- Snowflake 论文（SIGMOD 2016）：https://www.cs.cmu.edu/~15721-f24/papers/Snowflake.pdf
- Doris Pipeline 执行引擎：https://doris.apache.org/docs/4.x/key-features/pipeline-execution-engine/ ；Stream Load：https://doris.apache.org/docs/data-operate/import/load-manual
- StarRocks 表类型：https://docs.starrocks.io/docs/table_design/table_types/ ；导入：https://docs.starrocks.io/docs/loading/loading_introduction/
- Hologres 执行引擎与调度：https://help.aliyun.com/zh/hologres/product-overview/qe ；表存储格式：https://help.aliyun.com/zh/hologres/user-guide/storage-models-of-tables ；Dynamic Table：https://help.aliyun.com/zh/hologres/user-guide/introduction-to-dynamic-table
- DataFusion：https://github.com/apache/datafusion ；object_store：https://github.com/apache/arrow-rs-object-store ；OpenDAL：https://github.com/apache/opendal
- opensrv：https://github.com/databendlabs/opensrv ；pgwire：https://github.com/sunng87/pgwire ；redb：https://github.com/cberner/redb ；roaring：https://github.com/RoaringBitmap/roaring-rs
- sqllogictest-rs：https://github.com/risinglightdb/sqllogictest-rs ；tpchgen-rs：https://github.com/datafusion-contrib/tpcgen-rs ；ClickBench（CC BY-NC-SA 4.0）：https://github.com/ClickHouse/ClickBench
- MySQL 协议：https://dev.mysql.com/doc/dev/mysql-server/latest/PAGE_PROTOCOL.html ；MySQL 9.0 移除 mysql_native_password：https://dev.mysql.com/doc/relnotes/mysql/9.0/en/news-9-0-0.html
- Rust 1.100.0 发布公告（2026-11-12）：https://blog.rust-lang.org/2026/11/12/Rust-1.100.0/
- crates.io 版本信息（2026-11-13 查询）：https://crates.io
