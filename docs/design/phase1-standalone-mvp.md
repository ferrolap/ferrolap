# Ferrolap 第一阶段技术方案：单机 MVP

> **状态**：草案（Draft），供评审
> **日期**：2026-11-13
> **许可证**：Apache-2.0
> **参考对象**：Apache Doris、StarRocks、阿里云 Hologres（三方）
> **上游文档**：[Ferrolap 架构选型：Doris vs StarRocks 逐模块对比](https://cursor.com/canvas/store-14318990-e14e-44ca-84ec-60d268388805/ecd75388-7941-42a3-9c3e-3294909645fe)（仓库内对应 `docs/architecture/doris-vs-starrocks.md`）。本文的“阶段 0：单机 MVP”即该路线图中的第一阶段。
>
> **关于仓库现状的说明**：撰写本文时，`zhangweiwhim/ferrolap` 仓库对撰写方不可见（匿名访问返回 404，GitHub App 未授权该仓库），因此无法核对 README 和已有代码。本文以上述架构选型文档为基线，crate 名称、目录结构按“从空仓库起步”设计；如仓库已有代码，合入前请按实际情况调整第 3 节和第 9 节。
>
> 文中依赖版本均于 2026-11-13 在 crates.io 核实；标“建议”的内容为判断。

---

## 目录

1. [背景与设计原则](#1-背景与设计原则)
2. [目标范围与非目标](#2-目标范围与非目标)
3. [Crate 与模块划分](#3-crate-与模块划分)
4. [关键依赖选型](#4-关键依赖选型)
5. [存储层最小设计](#5-存储层最小设计)
6. [MySQL 协议接入](#6-mysql-协议接入)
7. [对外接口](#7-对外接口)
8. [测试策略](#8-测试策略)
9. [里程碑拆分](#9-里程碑拆分)
10. [待决策问题](#10-待决策问题)
11. [参考资料](#11-参考资料)

---

## 1. 背景与设计原则

Ferrolap 用 Rust 重写一个 Doris/StarRocks 类的 MPP OLAP 数据库，每个模块采用参考对象中更好的设计。参考对象新增阿里云 Hologres 后，有两个模块的结论可能变化：**接入协议**（Hologres 兼容 PostgreSQL 协议，Doris/StarRocks 兼容 MySQL 协议），以及**存储格式**（Hologres 支持列存、行存、行列共存三种格式）。三方对比结论出来之前，第一阶段遵循以下原则：

1. **核心与协议解耦**：查询引擎、catalog、存储都不依赖任何具体的线协议。协议层抽象成独立 crate（`ferrolap-protocol`），MySQL 是第一个实现，PostgreSQL wire 作为预留实现。
2. **核心与存储格式解耦**：定义存储引擎/表格式 trait（`ferrolap-storage-api`），列存（Parquet Segment v0）是第一个实现，行存和行列混存作为预留实现。
3. **复用优先**：解析、优化、执行尽量复用 DataFusion / arrow-rs / sqlparser-rs，把自研精力留给存储引擎、元数据和后续分布式层（与上游文档一致）。
4. **为阶段 1（分布式）留接口**：单二进制部署，但 crate 边界按 FE（catalog、SQL、协议）与 BE（存储、执行）划分；元数据访问走 `MetaStore` trait，阶段 1 换成 openraft 实现时上层不改。
5. **具体实现可替换、尽量后置**：里程碑先交付抽象和内存实现，跑通 SQL 语义；具体存储格式和具体协议的实现放在后面，并且互相独立，可以并行开发。

## 2. 目标范围与非目标

### 2.1 目标（阶段 0 必须交付）

| 类别 | 内容 |
| --- | --- |
| 部署 | 单机单进程 `ferrolapd`，一个 TOML 配置文件，零外部依赖 |
| 接入 | MySQL 协议：`mysql` 命令行、MySQL Connector/J（JDBC）、PyMySQL、Go `go-sql-driver/mysql` 可连接并执行查询 |
| SQL | `CREATE/DROP DATABASE`、`CREATE/DROP TABLE`（Doris/StarRocks 风格 DDL 子集）、`INSERT INTO ... VALUES / SELECT`、完整的 `SELECT`（JOIN、聚合、窗口、子查询、CTE，能力来自 DataFusion）、`EXPLAIN`、`SHOW`/`DESC`/`USE` |
| 表模型 | Duplicate（明细）模型 |
| 存储 | 本地磁盘列存，Segment v0 = Parquet；Tablet → Rowset → Segment 分层；按版本的快照读；崩溃后可恢复到最近一次提交 |
| 导入 | `INSERT`；HTTP Stream Load（CSV/JSON，兼容 Doris/StarRocks 常用 header 子集）；`INSERT INTO ... SELECT * FROM FILES(...)`（仅本地文件） |
| 元数据 | 本地持久化 catalog（Database / Table / Partition / Tablet / Rowset），重启不丢 |
| 质量 | sqllogictest 回归、MySQL 客户端集成测试、TPC-H SF1/SF10、SSB、ClickBench 可完整跑通并有性能基线 |

### 2.2 非目标（明确不在阶段 0 做）

- 分布式：多节点、副本、Raft 元数据、跨节点 Exchange（阶段 1）。
- Aggregate / Primary Key 模型、`UPDATE` / `DELETE`、Compaction、部分列更新（阶段 1~2）。
- 自研 Segment v1 格式、ZoneMap/前缀索引/倒排索引/Bitmap 索引（阶段 2）。
- 行存、行列混存的**实现**（只保留接口和 DDL 属性位，见 §5.2、§10）。
- PostgreSQL 协议的**实现**（只保留 trait 和 crate 位置，见 §3、§10）。
- 自研 Cascades CBO、统计信息（阶段 2），阶段 0 使用 DataFusion 规则优化器。
- 自研 Pipeline 调度器（阶段 1），阶段 0 使用 DataFusion 自带执行。
- 存算分离、对象存储、缓存、资源隔离（阶段 3）。
- 物化视图、外部 Catalog（Iceberg 只读视依赖兼容情况作为可选项，见 §9 M9、§10）。
- 权限体系（RBAC）、TLS、审计日志；阶段 0 只有配置文件中的静态用户。
- 分区裁剪以外的完整分区管理（动态分区、`ALTER TABLE ADD PARTITION` 等）。
- Routine Load（Kafka）、Broker Load、Arrow Flight SQL。

## 3. Crate 与模块划分

### 3.1 Workspace 目录布局

```text
ferrolap/
├── Cargo.toml                    # [workspace]，统一 [workspace.dependencies] 版本
├── Cargo.lock
├── rust-toolchain.toml           # 固定工具链版本
├── deny.toml                     # cargo-deny：许可证白名单、重复依赖、安全公告
├── LICENSE / NOTICE
├── conf/
│   └── ferrolap.toml             # 默认配置样例
├── crates/
│   ├── ferrolap-common/          # 错误类型、ID、配置结构、tracing/metrics 工具
│   ├── ferrolap-types/           # SQL 逻辑类型 ↔ Arrow DataType 映射（与协议无关）
│   ├── ferrolap-catalog/         # 元数据模型 + MetaStore trait + 内存实现
│   ├── ferrolap-meta-local/      # MetaStore 的本地持久化实现（redb）
│   ├── ferrolap-storage-api/     # StorageEngine / TableStore / TableWriter trait，内存实现
│   ├── ferrolap-storage-columnar/# 首个存储实现：列存，Segment v0 = Parquet
│   ├── ferrolap-sql/             # 方言、OLAP DDL 扩展解析、语义校验
│   ├── ferrolap-query/           # DataFusion 集成：TableProvider 适配、Sink、函数、系统变量
│   ├── ferrolap-session/         # 会话状态、QueryEngine 门面（实现 protocol 的 QueryBackend）
│   ├── ferrolap-protocol/        # 协议抽象：QueryBackend、QueryOutput、错误分类、前端 trait
│   ├── ferrolap-protocol-mysql/  # 首个协议实现：MySQL wire（基于 opensrv-mysql）
│   ├── ferrolap-protocol-pg/     # 预留：PostgreSQL wire（基于 pgwire），阶段 0 不创建或仅占位
│   ├── ferrolap-http/            # axum：健康检查、metrics、Stream Load
│   ├── ferrolap-server/          # 二进制 ferrolapd：装配各组件、配置加载、优雅退出
│   └── ferrolap-testkit/         # 测试工具：内嵌实例、sqllogictest 驱动、数据生成
├── tests/
│   ├── sqllogictest/             # *.slt 回归用例（按功能分目录）
│   └── clients/                  # JDBC / Python / Go 客户端冒烟测试
├── benchmarks/
│   ├── tpch/  ssb/  clickbench/  # 建表 DDL、查询、导入脚本
│   └── run.sh
└── docs/
    ├── architecture/
    └── design/
```

### 3.2 各 crate 职责与依赖

| Crate | 职责 | 主要依赖（内部 / 外部） | 对照 Doris / StarRocks |
| --- | --- | --- | --- |
| `ferrolap-common` | 统一错误（`ErrorKind` 分类，便于各协议映射错误码）、`DbId/TableId/TabletId/RowsetId/TxnId`、配置结构体、tracing 初始化 | serde、thiserror、tracing | `fe-common` / `be/src/common` |
| `ferrolap-types` | 列类型定义（`TINYINT…DECIMAL/DATE/DATETIME/VARCHAR/STRING`）与 Arrow 类型双向映射；**不含**任何线协议类型码 | common；arrow（经 datafusion 再导出） | `PrimitiveType` / `LogicalType` |
| `ferrolap-catalog` | 元数据对象（Database、Table、Column、KeysType、Distribution、Properties、Partition、Tablet、Rowset、版本号）；`MetaStore` trait（原子批量写、按版本读）；内存实现 | common、types | FE `catalog` + `persist`（EditLog） |
| `ferrolap-meta-local` | `MetaStore` 的 redb 实现：单机事务、启动加载 | catalog、redb | BDB JE 的单机替代 |
| `ferrolap-storage-api` | 存储引擎与表格式 trait、`ScanRequest`（投影/谓词 IR/limit/快照版本）、能力声明（`EngineCaps`）；内存引擎 `MemEngine` 用于测试 | common、types、catalog、arrow | BE `storage` 层对外接口 |
| `ferrolap-storage-columnar` | 列存引擎：写入缓冲、排序、按 bucket 切分、Parquet Segment 写出、Rowset 提交、扫描（Parquet 统计/页索引裁剪） | storage-api、parquet、object_store（本地） | Tablet / Rowset / Segment 读写 |
| `ferrolap-sql` | `FerrolapDialect`（基于 sqlparser 的方言扩展，承载 `DUPLICATE KEY`、`DISTRIBUTED BY HASH(...) BUCKETS n`、`PROPERTIES(...)`）；DDL 语义校验 | types、catalog、sqlparser（经 datafusion 再导出） | Nereids/StarRocks ANTLR 文法 + Analyzer |
| `ferrolap-query` | DataFusion `SessionContext` 工厂；`CatalogProvider/SchemaProvider/TableProvider` 适配 catalog 与存储；`INSERT` 的 `DataSink`；MySQL 兼容函数；系统变量 `VarProvider`；`FILES()` 表函数 | catalog、storage-api、datafusion | Planner / Optimizer / Coordinator + BE 执行 |
| `ferrolap-session` | 会话（当前库、会话变量、方言）、`QueryEngine`：解析 → DDL 直执行 / DML 与查询交给 DataFusion；实现 `ferrolap-protocol::QueryBackend` | sql、query、catalog、protocol | `ConnectContext` / `StmtExecutor` |
| `ferrolap-protocol` | 协议无关的接口：`QueryBackend`、`ProtocolFrontend`、`QueryOutput`、`Credential/Principal`、`SessionOptions`（含方言） | common、types、arrow | `mysql` 包中的通用部分 |
| `ferrolap-protocol-mysql` | MySQL 握手、认证、命令分派、结果集编码、类型/错误码映射、MySQL 专有兼容（`@@version_comment`、`SET NAMES` 等） | protocol、opensrv-mysql、tokio | FE `qe/mysql` 包 |
| `ferrolap-protocol-pg`（预留） | PostgreSQL 启动/认证、简单查询与扩展查询、`RowDescription` 编码 | protocol、pgwire | Hologres 的 PG 接入（参考） |
| `ferrolap-http` | `/api/health`、`/metrics`、`/api/{db}/{table}/_stream_load` | session、storage-api、axum | FE/BE HTTP 服务、Stream Load |
| `ferrolap-server` | `ferrolapd` 主程序：配置、两个 tokio runtime（IO / CPU）、启动各前端、信号处理 | 全部 | `DorisFE`/`StarRocksFE` 入口 |
| `ferrolap-testkit` | 进程内启动实例、临时数据目录、sqllogictest `AsyncDB` 实现、TPC-H 数据生成 | session、server、sqllogictest、tpchgen | regression-test 框架 |

### 3.3 依赖方向（硬性约束）

```text
                         ferrolap-server
           ┌──────────────┼────────────────┬───────────────┐
 protocol-mysql   (protocol-pg 预留)    ferrolap-http    meta-local / storage-columnar
           └──────┬───────┘                │                    │（实现方，被装配注入）
          ferrolap-protocol  ◄──impl── ferrolap-session ────────┘
                                          │
                              ferrolap-sql  ferrolap-query
                                          │
                         ferrolap-catalog  ferrolap-storage-api
                                          │
                             ferrolap-types  ferrolap-common
```

- **核心 crate（session / query / sql / catalog / storage-api）不得依赖任何 `protocol-*` 或任何具体存储实现**，用 CI 中的 `cargo tree` 检查脚本强制。
- 具体实现（`protocol-mysql`、`storage-columnar`、`meta-local`）只依赖抽象 crate，由 `ferrolap-server` 在启动时装配注入。
- `storage-api` 不依赖 DataFusion（谓词用自己的最小 IR），以便阶段 1 的 BE 执行层和非 DataFusion 路径复用；`storage-columnar` 作为实现可以直接使用 DataFusion 的 Parquet 数据源以获得裁剪和并行扫描能力。

### 3.4 协议抽象（`ferrolap-protocol`）

```rust
/// 协议层调用的后端接口，由 ferrolap-session 实现；协议实现只依赖它。
#[async_trait]
pub trait QueryBackend: Send + Sync + 'static {
    async fn authenticate(&self, cred: &Credential) -> Result<Principal>;
    async fn open_session(&self, who: Principal, opts: SessionOptions) -> Result<SessionHandle>;
    async fn execute(&self, s: &SessionHandle, sql: &str) -> Result<QueryOutput>;
    async fn prepare(&self, s: &SessionHandle, sql: &str) -> Result<PreparedInfo>;   // M7
    async fn execute_prepared(&self, s: &SessionHandle, id: StmtId, params: Vec<ScalarParam>)
        -> Result<QueryOutput>;                                                          // M7
    async fn close_session(&self, s: SessionHandle);
}

pub enum QueryOutput {
    /// 结果集：Arrow schema + 异步 RecordBatch 流，由各协议自行编码
    Rows { schema: SchemaRef, stream: BoxStream<'static, Result<RecordBatch>> },
    /// DML/DDL：影响行数等
    Affected { rows: u64, last_insert_id: Option<u64>, warnings: u16 },
}

pub struct SessionOptions {
    pub dialect: SqlDialectKind,   // MySql | Postgres，决定解析方言和标识符规则
    pub client: ClientInfo,        // 客户端名称、版本、连接属性
    pub initial_db: Option<String>,
}

/// 各协议前端：MySQL、PG 各一个实现，server 按配置启动若干个
#[async_trait]
pub trait ProtocolFrontend: Send + Sync {
    fn name(&self) -> &'static str;
    async fn serve(self: Box<Self>, listener: TcpListener,
                   backend: Arc<dyn QueryBackend>, shutdown: ShutdownSignal) -> Result<()>;
}
```

要点：

- 结果统一用 Arrow `RecordBatch` 流交付，各协议自己负责编码（MySQL 文本/二进制行、PG `DataRow`）。
- 错误统一为 `ferrolap_common::Error { kind: ErrorKind, message }`，`ErrorKind`（`Parse`、`TableNotFound`、`DatabaseNotFound`、`ColumnNotFound`、`AlreadyExists`、`AccessDenied`、`Unsupported`、`Internal`…）由各协议映射成 MySQL errno/SQLSTATE 或 PG SQLSTATE。
- 会话变量在核心中是通用键值表；MySQL 的 `USE db` 和 PG 的 `SET search_path` 都映射成“当前库”。MySQL 专有的握手期变量和客户端探测语句放在 `protocol-mysql` 的 compat 模块里，不进入核心。

## 4. 关键依赖选型

### 4.1 工具链

- `rust-toolchain.toml` 固定为当前稳定版 **1.100.0**（2026-11-09 发布）；`rust-version`（MSRV）设为 **1.94**（DataFusion 55.2.0 声明的 MSRV 为 1.94.0）。
- Edition 2024。

### 4.2 版本总表（2026-11-13 crates.io 核实）

| 依赖 | 建议版本 | 用途 | 备注 |
| --- | --- | --- | --- |
| `datafusion` | **55.2.0**（2026-10-07） | 逻辑计划、规则优化器、向量化执行、Parquet 数据源 | 依赖 arrow/parquet `^59.2`、sqlparser `^0.62`、object_store `^0.13.2` |
| `arrow` / `parquet` | **跟随 DataFusion：59.x** | 内存列格式、Parquet 读写 | crates.io 最新为 60.1.0，但**不要直接引 60.x**，否则与 DataFusion 产生两套 arrow 类型；统一经 `datafusion::arrow` / `datafusion::parquet` 再导出或在 workspace 中钉到 59.x |
| `sqlparser`（datafusion-sqlparser-rs） | **跟随 DataFusion：0.62.x** | SQL 解析 | 最新为 0.64.0（2026-11-09）；同理经 `datafusion::sql::sqlparser` 使用 |
| `object_store` | 跟随 DataFusion：0.13.x | 本地文件访问（`LocalFileSystem`），阶段 3 换远端 | 最新 0.14.2 |
| `opensrv-mysql` | **0.7.0** 或 git 固定提交 | MySQL 服务端协议 | crates.io 0.7.0 发布于 2024-02-21（依赖 mysql_common `^0.32`）；GitHub 主干 2026-10-19 已把 mysql_common 升到 0.37 但未发版，见 §10 Q5 |
| `tokio` | **1.54.1** | 异步运行时 | IO runtime 与 CPU runtime 分开 |
| `axum` | **0.8.9** | HTTP（Stream Load、health、metrics） | MIT 许可 |
| `redb` | **4.5.0** | 本地元数据存储 | 纯 Rust、ACID、MIT/Apache-2.0 |
| `serde` / `toml` | 1.0.229 / 1.2.1 | 配置 | |
| `clap` | 4.6.7 | 命令行 | |
| `tracing` | 0.1.44 | 日志与 span | |
| `thiserror` | 2.0.21 | 错误类型 | |
| `sqllogictest` | **0.29.1** | SQL 回归测试 | DataFusion 自己的 `datafusion-sqllogictest` 55.2.0 也基于它 |
| `mysql_async` | 0.37.1 | Rust 侧 MySQL 客户端集成测试 | |
| `tpchgen` / `tpchgen-arrow` | 4.0.0 | 生成 TPC-H 数据 | Apache-2.0 |
| **预留** `pgwire` | 0.42.2（2026-11-10） | PostgreSQL wire 服务端 | MIT/Apache-2.0；`datafusion-postgres` 0.19.0 可作为“DataFusion + pgwire”集成参考 |
| 预留 `openraft` | 0.10.0 | 阶段 1 元数据 Raft | |
| 预留 `opendal` | 0.59.5 | 阶段 3 远端存储 | |
| 预留 `roaring` | 0.12.0 | 阶段 2 DelVector | |
| 预留 `fjall` / `rocksdb` | 3.1.13 / 0.25.0 | 行存（若决定支持）候选 | 见 §5.2 |
| 可选 `iceberg` / `iceberg-datafusion` | 0.11.0 | Iceberg 只读 | **`iceberg-datafusion` 0.11.0 依赖 datafusion `^54`，与 55.x 冲突**，见 §9 M9 |

所有选中依赖的许可证均为 Apache-2.0、MIT 或双许可，与 Apache-2.0 兼容；`deny.toml` 中只允许 Apache-2.0 / MIT / BSD-2/3 / ISC / Unicode-3.0 / Zlib。

### 4.3 主要选型理由与取舍

**DataFusion（查询引擎）**

- 理由：Apache-2.0；提供 SQL → 逻辑计划 → 规则优化 → 多线程流式向量化执行的完整链路，原生读取 Parquet（谓词下推、row group/页索引裁剪）；扩展点齐全（`TableProvider`、`DataSink`、`OptimizerRule`、UDF/UDAF、`VarProvider`），足以在不 fork 的情况下接入自研 catalog 和存储。
- 对照：替代 Doris Nereids / StarRocks CBO + BE 向量化执行在阶段 0 的角色。阶段 1 用自研 Pipeline 调度（Doris PipelineX 思路），阶段 2 用自研 Cascades（StarRocks 思路）逐步替换。
- 备选：Polars（偏 DataFrame，不适合做数据库内核）、Velox（C++，与“全 Rust”冲突）、完全自研（MVP 周期不可接受）。
- 风险控制：DataFusion 大约每 1~2 个月一个大版本，API 会变。上层只经 `ferrolap-query` 接触 DataFusion，并约定“新大版本发布后 4 周内跟进”。

**arrow-rs（内存格式）**：Arrow 是 DataFusion、Parquet、Flight、Iceberg 生态的公共格式；内部数据面全部用 `RecordBatch`，与阶段 1 基于 Arrow 的 Exchange、阶段 4 Arrow Flight SQL 直接衔接。版本跟随 DataFusion。

**sqlparser-rs（解析）**：内置 `MySqlDialect`、`PostgreSqlDialect`、`HiveDialect`，DataFusion 本身就用它，AST 直接复用。OLAP DDL 扩展（`DUPLICATE KEY`、`DISTRIBUTED BY`、`PROPERTIES`、Hologres 风格的 `WITH (orientation=...)`）通过自定义 `Dialect::parse_statement` 钩子在 `FerrolapDialect` 中实现，其余委托给 MySQL 方言。方言按会话选择（MySQL 前端用 MySQL 方言；将来 PG 前端用 PG 方言），这也是协议抽象中 `SessionOptions.dialect` 的作用。备选是像 Doris/StarRocks 一样写 ANTLR 文法（Rust 有 antlr4rust），但维护成本高，不选。

**opensrv-mysql（MySQL 协议）**：databendlabs 维护，Apache-2.0，来自 msql-srv 的 fork 并改成 tokio 异步，Databend 生产环境在用。提供握手、`mysql_native_password` 认证、`COM_QUERY`/`COM_STMT_*`/`COM_INIT_DB` 回调和行编码。备选：`msql-srv` 0.11.0（2023-12 后未发版、同步 IO）；直接基于 `mysql_common`（0.37.0）自写协议层（控制力最强，工作量约 2~3 周）。建议先用 opensrv，并把它封装在 `protocol-mysql` 内部，必要时可换成自写实现而不影响核心。

**redb（单机元数据）**：纯 Rust（无需 C++ 工具链，CI 和交叉编译简单），单文件、ACID、MVCC 读。元数据量很小，KV + 事务足够。备选：RocksDB（C++ 构建负担重，元数据场景性能过剩）、JSON manifest + 原子 rename（实现简单，但多对象原子更新要自己处理）。阶段 1 换成 openraft 状态机时，redb 可以继续用作 Raft 状态机的本地快照存储。

**Hologres 参考点（依赖选型相关）**

- Hologres 兼容 PostgreSQL 协议，可用 PostgreSQL JDBC/ODBC 连接，大部分数据类型与 PostgreSQL 兼容。如果三方对比的结论是要兼容 PG 协议，`pgwire`（0.42.2，活跃维护）是首选依赖，`datafusion-postgres` 证明了 DataFusion + pgwire 的组合可行。
- Hologres 的行存使用 SST 格式（按 Key 有序分块压缩，带 Block Index、Bloom Filter 和后台 Compaction），也就是 LSM 形态。如果将来做行存/行列混存，可评估 `fjall`（纯 Rust LSM）或 `rocksdb`；阶段 0 不引入。

## 5. 存储层最小设计

### 5.1 设计要点

- **分层沿用 StarRocks 模型**：Table → Partition → Tablet（bucket）→ Rowset（一次导入事务的产物）→ Segment（不可变数据文件）。单机 MVP 也保留这几层，阶段 1 分布式时 Tablet 直接成为副本和调度单位。
- **格式接口化**：上层只认 `StorageEngine` / `TableStore` / `TableWriter` trait，不认识 Parquet。列存是第一个实现。
- **版本化快照读**：每次提交生成新的表版本，读请求带快照版本号，只看到该版本可见的 Rowset 集合。

### 5.2 存储引擎 / 表格式 trait（`ferrolap-storage-api`）

```rust
pub trait StorageEngine: Send + Sync {
    fn kind(&self) -> EngineKind;                 // Columnar | Row | Hybrid（后两者预留）
    fn capabilities(&self) -> EngineCaps;         // 是否支持点查、更新、谓词下推种类等
    fn create_table(&self, meta: &TableMeta) -> Result<()>;
    fn drop_table(&self, table: TableId) -> Result<()>;
    fn open_table(&self, meta: &TableMeta) -> Result<Arc<dyn TableStore>>;
    fn recover(&self, visible: &[RowsetMeta]) -> Result<RecoveryReport>;  // 启动时清理孤儿文件
}

pub trait TableStore: Send + Sync {
    /// 通用扫描：投影 + 谓词 IR + limit + 快照版本 → Arrow 流
    fn scan(&self, req: ScanRequest) -> Result<BoxStream<'static, Result<RecordBatch>>>;
    fn begin_write(&self, txn: TxnId) -> Result<Box<dyn TableWriter>>;
    fn statistics(&self, snapshot: Version) -> Result<TableStats>;      // 行数、大小
    /// 预留：主键点查（行存 / 行列混存实现时启用）
    fn point_lookup(&self, _keys: &RecordBatch, _snapshot: Version) -> Result<Option<RecordBatch>> {
        Ok(None)
    }
}

#[async_trait]
pub trait TableWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// 刷盘并返回待提交的 Rowset 描述（尚不可见）
    async fn finish(self: Box<Self>) -> Result<Vec<PendingRowset>>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

pub struct ScanRequest {
    pub projection: Option<Vec<usize>>,
    pub predicates: Vec<ScanPredicate>,   // 自有最小 IR：col op literal、IN、IS [NOT] NULL、AND
    pub limit: Option<usize>,
    pub snapshot: Version,
    pub tablets: Option<Vec<TabletId>>,   // 为分桶裁剪/并行扫描预留
}
```

- 提交（让 Rowset 可见）不在 `TableWriter` 中完成，而由上层事务管理器把 `PendingRowset` 写入 `MetaStore` 并推进版本，引擎只负责数据文件。阶段 1 由 FE 协调版本号时，接口不需要改。
- `ferrolap-query` 中的 `StorageTableProvider` 把 `TableStore` 适配成 DataFusion `TableProvider`。列存引擎另外提供一个“原生扫描计划”扩展：直接返回基于 DataFusion `ParquetSource` 的执行计划，以获得 row group / 页级裁剪和文件内并行，通用 `scan()` 只作兜底。
- **预留的行存 / 行列混存**：表的 `orientation` 属性决定 `EngineKind`；`Hybrid` 实现可以组合一个列存 `TableStore` 和一个行存 `TableStore`，写入时双写、同一事务提交（参考 Hologres），点查走行存，分析走列存。阶段 0 只接受 `column`。

### 5.3 表模型取舍

| 模型 | Doris | StarRocks | Hologres | Ferrolap 阶段 0 |
| --- | --- | --- | --- | --- |
| Duplicate（明细） | 有 | 有 | 列存无主键表 | **实现**。`DUPLICATE KEY(k1,k2)` 作为排序键 |
| Aggregate | 有 | 有 | 无 | 不实现，DDL 报 `Unsupported`（阶段 1） |
| Unique（MOR/MOW） | 有，2.1 起默认 MOW | 有 | — | **永不实现 MOR**（上游文档结论），由 Primary Key 覆盖 |
| Primary Key | — | 有（Delete+Insert+DelVector） | 有主键表（行存、行列共存必须有主键） | 不实现（阶段 2），DDL 报 `Unsupported` |

理由：Duplicate 的写入只追加、读取不合并，最适合先打通 Tablet/Rowset/Segment 主干。模型差异集中在写入合并与 Compaction，后续以“写入合并策略”trait 接入，读路径不变。

### 5.4 Segment v0：Parquet 与自研格式的取舍

| 方案 | 优点 | 缺点 |
| --- | --- | --- |
| **Parquet（选用）** | arrow-rs 自带成熟读写；DataFusion 原生支持下推、统计裁剪、页索引；生态工具（DuckDB、pyarrow）可直接检查数据文件 | 缺少前缀/短键索引、删除向量、字典共享等 OLAP 专用结构；行级随机访问不友好 |
| 自研 Segment（StarRocks/Doris 式） | 可按需加入 ZoneMap、前缀索引、Bitmap、DelVector，编码直接计算 | 工作量大，MVP 周期内难以做到稳定 |

**结论**：阶段 0 用 Parquet 作为 Segment v0；阶段 2 推出 Segment v1。为了平滑升级：

- 每个 Segment 的 Parquet footer key-value 元数据写入 `ferrolap.segment.format=parquet-v0`、`ferrolap.schema.version`、`ferrolap.rowset.id`；Rowset 元数据也记录 `segment_format`，读路径按格式分派。
- Parquet 写入参数：ZSTD(3) 压缩；row group 约 1M 行；按 `DUPLICATE KEY` 排序后写出；启用列统计和页索引（Page Index）；排序键首列可选开启 Bloom Filter；字符串列开启字典编码。
- **Hologres 参考点**：Hologres 列存的 `clustering_key`（聚簇索引）、`event_time_column`/`segment_key`（分段键，用于快速定位文件）、`bitmap_columns`、`dictionary_encoding_columns` 与 StarRocks 的排序键/ZoneMap/Bitmap 索引对应。阶段 0 的“排序后写 Parquet + 统计/页索引”大致等价于 clustering key + 文件级 min/max；阶段 2 的 Segment v1 再补 Bitmap 和低基数字典。DDL 的 `PROPERTIES` 预留这些键名，但阶段 0 只解析不生效（给出 warning）。

### 5.5 元数据 / Catalog

- 对象层级：`Catalog(internal) → Database → Table → Partition → Tablet → Rowset`，全部用单调递增的数字 ID 标识（重命名不影响数据路径，与 Doris/StarRocks 一致）。
- `TableMeta`：列定义（名称、类型、可空、默认值、注释）、`keys_type`（阶段 0 仅 `DUP_KEYS`）、排序键、分区信息（阶段 0 只有一个默认分区 `p0`；`PARTITION BY RANGE` 语法解析但报 `Unsupported`）、分布（`HASH(cols) BUCKETS n`，单机下 bucket 用于并行扫描和写入切分；缺省 `RANDOM`/`BUCKETS AUTO`=CPU 核数）、`properties`（含 `orientation`，阶段 0 仅 `column`）、`schema_version`、`visible_version`。
- `RowsetMeta`：`rowset_id`、`tablet_id`、`txn_id`、`version`、segment 列表（文件名、行数、字节数）、`segment_format`、创建时间。
- `MetaStore` trait：`get/list`、`write_batch(ops)`（原子）、`next_id(kind)`。阶段 0 用 redb，表布局为 `databases`、`tables`、`partitions`、`tablets`、`rowsets`、`id_alloc`、`txns`、`labels`（Stream Load 标签去重）几张表。
- 内置 `information_schema`（`schemata`、`tables`、`columns`）由 catalog 动态生成，供 BI 工具探测元数据使用。

### 5.6 写入路径

```text
INSERT / Stream Load / FILES()
   │  DataFusion 计划产出 RecordBatch 流（Stream Load 由 arrow-csv/arrow-json 解码）
   ▼
TxnManager.begin(label?)            # 分配 TxnId；Stream Load 检查 label 去重
   ▼
TableWriter.write(batch)*           # 类型校验/转换 → 按 bucket 哈希切分 → 每个 tablet 内存缓冲
   │  缓冲达到阈值（默认 256MB 或 1M 行）：按排序键排序 → 写 tmp/txn_<id>/…parquet
   ▼
TableWriter.finish()                # flush 剩余数据；fsync 文件；返回 PendingRowset
   ▼
TxnManager.commit()                 # ① rename tmp → data 目录（同一文件系统内原子）
                                    # ② MetaStore.write_batch：插入 RowsetMeta、表 visible_version+1、txn=VISIBLE
                                    # ③ 发布新版本，之后的查询可见
```

- **原子性**：以第 ② 步 redb 事务落盘为提交点。② 之前崩溃：启动时 `recover()` 扫描 `tmp/` 和 `data/` 中未登记的 Rowset 目录，移入 `trash/`；② 之后崩溃：数据和元数据都已持久化。
- **并发**：同一张表的多个写事务可以并行写文件，提交阶段按表串行化（表级提交锁），版本号单调递增。读不加锁，按快照版本读。
- **小文件**：阶段 0 没有 Compaction。大批量导入不受影响；对高频小 INSERT，文档中明确不推荐，`SHOW TABLET` 可看到 Rowset 数，超过阈值（默认 1000）时拒绝写入并提示。Compaction 放在阶段 1~2。
- **DROP TABLE**：元数据删除后把数据目录移入 `trash/`，后台延迟清理（默认 1 天，与 Doris/StarRocks 的回收站思路一致，但阶段 0 不提供 `RECOVER`）。

### 5.7 数据目录布局

```text
<data_dir>/                      # 配置项 storage.data_dir
├── meta/
│   └── ferrolap.redb            # 元数据
├── data/
│   └── <db_id>/<table_id>/<partition_id>/<tablet_id>/
│       └── <rowset_id>/
│           ├── 0.parquet        # Segment，序号从 0 开始
│           └── 1.parquet
├── tmp/
│   └── txn_<txn_id>/…           # 未提交事务的写入
├── trash/                       # 待清理的已删除数据
└── log/                         # 服务日志（可配置到别处）
```

启动时持有 `<data_dir>/LOCK`（文件锁），防止两个进程同时打开同一数据目录。

## 6. MySQL 协议接入

全部实现在 `ferrolap-protocol-mysql` 中，对核心只调用 `QueryBackend`。

### 6.1 连接与握手

- 监听 `mysql.port`（默认 **9030**，与 Doris/StarRocks FE 查询端口一致，便于迁移）。
- Server Greeting（Protocol 10）：`server_version` 可配置（见 §10 Q6），默认 `8.0.33-ferrolap-<版本号>`；capability 至少包含 `CLIENT_PROTOCOL_41`、`CLIENT_SECURE_CONNECTION`、`CLIENT_PLUGIN_AUTH`、`CLIENT_CONNECT_WITH_DB`、`CLIENT_TRANSACTIONS`、`CLIENT_MULTI_RESULTS`、`CLIENT_DEPRECATE_EOF`（需确认 opensrv 的支持情况）；默认字符集 `utf8mb4_general_ci`（collation id 45）。
- 阶段 0 不支持 TLS：不声明 `CLIENT_SSL`。JDBC 需 `useSSL=false` 或 `sslMode=DISABLED`，文档写明。
- 连接属性（`CLIENT_CONNECT_ATTRS`）记入 `ClientInfo`，便于排查和后续兼容分支。

### 6.2 认证

- 阶段 0：`mysql_native_password`（SHA1 挑战-应答），用户与密码哈希来自配置文件 `[[auth.users]]`，默认 `root` 空密码（仅监听 127.0.0.1 时允许；监听 0.0.0.0 且 root 无密码时启动告警）。
- 客户端默认插件为 `caching_sha2_password`（MySQL 8 客户端）时，返回 `AuthSwitchRequest` 切到 `mysql_native_password`。
- `caching_sha2_password` 完整认证需要 TLS 或 RSA 公钥交换，放到加 TLS 时一起做（阶段 1）。

### 6.3 命令支持

| 命令 | 阶段 0 | 说明 |
| --- | --- | --- |
| `COM_QUERY` | ✅ M5 | 主路径；支持一个包中用 `;` 分隔的多语句（需 `CLIENT_MULTI_STATEMENTS`），逐条返回结果 |
| `COM_INIT_DB` | ✅ M5 | 等价 `USE db` |
| `COM_PING` / `COM_QUIT` | ✅ M5 | |
| `COM_FIELD_LIST` | ✅ M5 | 已废弃，部分老客户端仍会发；返回列定义 |
| `COM_STMT_PREPARE/EXECUTE/CLOSE/RESET` | ✅ M7 | JDBC 默认客户端拼参数（`useServerPrepStmts=false`），M5 不需要；Go 驱动默认使用服务端预处理，所以 M7 必须做；结果用二进制行协议 |
| `COM_STMT_SEND_LONG_DATA`、`COM_CHANGE_USER`、`COM_RESET_CONNECTION` | ❌ | 返回 `ER_UNKNOWN_COM_ERROR`（1047） |
| `LOAD DATA LOCAL INFILE` | ❌ | 用 Stream Load 代替 |

### 6.4 结果集编码

- `QueryOutput::Rows` → ColumnCount → ColumnDefinition41 ×N → 行（文本协议）→ OK/EOF。
- **流式**：按 `RecordBatch` 逐批编码写出，不在内存中物化整个结果集；对客户端写阻塞时自然产生背压。
- 文本值格式：整数/浮点用标准十进制；`DECIMAL` 按 scale 补零；`DATE`=`YYYY-MM-DD`；`DATETIME`=`YYYY-MM-DD HH:MM:SS[.ffffff]`（有小数时才输出）；`BOOLEAN`=`1/0`；NULL 用 `0xFB`。实现上用 arrow-cast 的格式化器，并加一层 MySQL 格式适配。
- 进入编码前统一做类型归一：`Dictionary`、`Utf8View`、`LargeUtf8` 等 cast 到基础类型。
- `QueryOutput::Affected` → OK 包（affected_rows、last_insert_id、warnings）。

### 6.5 类型映射

| Ferrolap SQL 类型 | Arrow 类型 | MySQL 列类型 | 备注 |
| --- | --- | --- | --- |
| BOOLEAN | Boolean | `MYSQL_TYPE_TINY`(len=1) | 与 MySQL 的 `TINYINT(1)` 一致 |
| TINYINT / SMALLINT / INT / BIGINT | Int8/16/32/64 | `TINY`/`SHORT`/`LONG`/`LONGLONG` | 无符号类型阶段 0 不支持（UInt* 结果输出时带 `UNSIGNED_FLAG`） |
| LARGEINT | — | — | Doris/StarRocks 的 128 位整数，阶段 0 不支持，见 §10 |
| FLOAT / DOUBLE | Float32/64 | `FLOAT`/`DOUBLE` | |
| DECIMAL(p,s)，p≤38 | Decimal128(p,s) | `NEWDECIMAL` | p>38（Decimal256）阶段 0 不支持 |
| DATE | Date32 | `DATE` | |
| DATETIME | Timestamp(µs, None) | `DATETIME` | decimals=0 或 6 |
| CHAR(n) / VARCHAR(n) / STRING | Utf8 | `VAR_STRING`，charset 45 | 长度按 n×4 字节报告；STRING 报 `BLOB` 长度 |
| VARBINARY | Binary | `BLOB`，charset 63（binary） | |
| JSON | Utf8（阶段 0 按字符串存） | `JSON` | JSON 函数阶段 0 有限支持 |
| ARRAY / MAP / STRUCT | — | — | 阶段 0 不支持 |

类型码映射放在 `protocol-mysql` 中；`ferrolap-types` 只定义 SQL 类型与 Arrow 的关系。将来 PG 实现另写一份 OID 映射。

### 6.6 错误码映射

| ErrorKind | MySQL errno | SQLSTATE |
| --- | --- | --- |
| Parse | 1064 `ER_PARSE_ERROR` | 42000 |
| DatabaseNotFound | 1049 `ER_BAD_DB_ERROR` | 42000 |
| TableNotFound | 1146 `ER_NO_SUCH_TABLE` | 42S02 |
| ColumnNotFound | 1054 `ER_BAD_FIELD_ERROR` | 42S22 |
| AlreadyExists（表） | 1050 `ER_TABLE_EXISTS_ERROR` | 42S01 |
| AlreadyExists（库） | 1007 `ER_DB_CREATE_EXISTS` | HY000 |
| AccessDenied | 1045 `ER_ACCESS_DENIED_ERROR` | 28000 |
| Unsupported | 1235 `ER_NOT_SUPPORTED_YET` | 42000 |
| 其他 | 1105 `ER_UNKNOWN_ERROR` | HY000 |

### 6.7 客户端兼容的最低要求

客户端在连接后会自动发出一批探测语句，这些语句必须能成功返回（compat 模块负责）：

| 客户端 | 典型探测语句 | 处理方式 |
| --- | --- | --- |
| `mysql` CLI | `select @@version_comment limit 1`；`USE` 后发 `SELECT DATABASE()`、`show databases`、`show tables` | 系统变量 + SHOW 实现 |
| Connector/J 8.x/9.x | `SELECT @@session.auto_increment_increment AS …, @@character_set_client, @@character_set_connection, @@character_set_results, @@character_set_server, @@collation_server, @@collation_connection, @@init_connect, @@interactive_timeout, @@license, @@lower_case_table_names, @@max_allowed_packet, @@net_write_timeout, @@performance_schema, @@sql_mode, @@system_time_zone, @@time_zone, @@transaction_isolation, @@wait_timeout`；`SET NAMES utf8mb4`；`SET character_set_results = NULL`；`SET autocommit=1` | 内置系统变量表（DataFusion `VarProvider` 处理 `@@` 变量）；`SET` 写会话变量，未知变量接受并忽略（warning） |
| PyMySQL / mysqlclient | `SET NAMES`、`SET AUTOCOMMIT = 0/1` | 同上 |
| Go mysql 驱动 | `COM_STMT_PREPARE` 带参数查询 | M7 |
| DBeaver / BI 工具 | `SHOW VARIABLES LIKE …`、`SHOW FULL COLUMNS FROM t`、`SHOW WARNINGS`、`SELECT CONNECTION_ID()`、`information_schema.*` 查询 | M7 补齐 |
| 事务语句 | `BEGIN`/`START TRANSACTION`/`COMMIT`/`ROLLBACK` | 阶段 0 接受但不提供多语句事务（每条语句独立提交），与 Doris/StarRocks 的默认行为一致 |

验收以“探测语句清单”为准，清单放在 `tests/clients/probe_queries.md`，每加一个客户端就补充一次。

## 7. 对外接口

### 7.1 SQL 子集（阶段 0）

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
DUPLICATE KEY(lo_orderkey, lo_orderdate)         -- 可省略：默认取前 1~3 列（参考 Doris 默认规则）
DISTRIBUTED BY HASH(lo_orderkey) BUCKETS 8       -- 可省略：RANDOM，BUCKETS = CPU 核数
PROPERTIES ("orientation" = "column");           -- 预留；阶段 0 仅接受 column

DROP TABLE [IF EXISTS] t;
TRUNCATE TABLE t;                                -- 元数据删除全部 Rowset + 版本+1
SHOW DATABASES; SHOW TABLES; SHOW CREATE TABLE t; DESC t; SHOW FULL COLUMNS FROM t;
SHOW VARIABLES [LIKE ...]; SHOW PROCESSLIST; SHOW TABLET FROM t;   -- 后两者为简化版
```

不支持（返回 `Unsupported`，错误信息说明计划阶段）：`AGGREGATE KEY`、`UNIQUE KEY`、`PRIMARY KEY`、`PARTITION BY ...`、`ALTER TABLE`（M7 可选加 `ADD/DROP COLUMN` 的元数据变更）、`CREATE INDEX`、`CREATE MATERIALIZED VIEW`、`CREATE EXTERNAL CATALOG`。

**DML**

```sql
INSERT INTO t [(cols)] VALUES (...), (...);
INSERT INTO t [(cols)] SELECT ...;
INSERT INTO t SELECT * FROM FILES('path' = '/data/tpch/lineitem/*.parquet', 'format' = 'parquet');
-- FILES() 参数风格参考 StarRocks；阶段 0 仅允许本地路径（受 storage.files_allowed_dirs 白名单约束）
```

`INSERT` 返回 OK 包，`affected_rows` 为写入行数。不支持 `UPDATE`、`DELETE`、`INSERT OVERWRITE`。

**查询**：DataFusion 支持的 `SELECT` 全集（JOIN 各类型、GROUP BY / ROLLUP / CUBE、窗口函数、子查询、CTE、UNION/INTERSECT/EXCEPT、ORDER BY / LIMIT）；`EXPLAIN [ANALYZE]` 输出 DataFusion 计划文本。

**函数**：DataFusion 内置函数，加上第一批 MySQL 兼容函数（`ifnull`、`if`、`date_format`、`str_to_date`、`unix_timestamp`、`from_unixtime`、`curdate/now`、`datediff`、`date_add/date_sub`（含 `INTERVAL` 语法）、`concat_ws`、`substring_index`、`database()`、`version()`、`connection_id()`、`last_insert_id()`）。清单在 `docs/compat/functions.md` 维护，避免兼容面无限扩大（上游文档风险 3）。

### 7.2 HTTP 接口（纳入阶段 0）

监听 `http.port`（默认 **8030**，与 Doris/StarRocks FE HTTP 端口一致）。

| 接口 | 说明 |
| --- | --- |
| `GET /api/health` | 存活/就绪检查 |
| `GET /metrics` | Prometheus 文本格式：连接数、QPS、查询耗时直方图、导入行数/字节、Rowset 数 |
| `PUT /api/{db}/{table}/_stream_load` | Stream Load |

**Stream Load 兼容范围**（让现有 `curl --location-trusted -u user:pwd -H "label:xxx" -T data.csv http://host:8030/api/db/tbl/_stream_load` 脚本可直接使用）：

- 认证：HTTP Basic，复用 `[[auth.users]]`。
- Header：`label`（幂等去重，保存 3 天）、`format`（`csv` | `json`）、`column_separator`、`row_delimiter`（默认 `\n`）、`columns`（列名映射，阶段 0 不支持表达式）、`skip_header`、`strip_outer_array`/`jsonpaths`（JSON，仅前者）、`max_filter_ratio`、`timeout`。
- 处理 `Expect: 100-continue`（curl `-T` 会发送；hyper 在读取 body 时自动回 100）。
- 响应 JSON 字段沿用 Doris/StarRocks 命名：`TxnId`、`Label`、`Status`（`Success`/`Fail`/`Label Already Exists`）、`Message`、`NumberTotalRows`、`NumberLoadedRows`、`NumberFilteredRows`、`LoadBytes`、`LoadTimeMs`。
- 单机下不需要 FE→BE 的 307 重定向，直接在本进程处理。
- 单次大小上限可配置，默认 10GB（与 StarRocks 文档建议一致）；body 按流解码，不整体读入内存。

### 7.3 配置（`conf/ferrolap.toml`）

```toml
[server]
listen_host = "127.0.0.1"
io_threads = 0               # 0 = 自动（CPU 核数的一半，最少 2）
cpu_threads = 0              # 0 = CPU 核数；查询执行专用 runtime

[mysql]
enabled = true
port = 9030
server_version = "8.0.33-ferrolap"   # 见 §10 Q6
max_connections = 1024

[postgres]                   # 预留，阶段 0 enabled=true 时报错退出
enabled = false
port = 5432

[http]
enabled = true
port = 8030
stream_load_max_bytes = "10GB"

[storage]
data_dir = "./data"
engine = "columnar"          # 预留 "row" / "hybrid"
write_buffer_size = "256MB"
max_rowsets_per_tablet = 1000
trash_retention = "1d"
files_allowed_dirs = []      # FILES() 允许读取的本地目录白名单

[query]
target_partitions = 0        # DataFusion 并行度，0 = cpu_threads
memory_limit = "70%"         # DataFusion MemoryPool 上限
query_timeout = "300s"

[[auth.users]]
name = "root"
password_sha1 = ""           # mysql_native_password 双重 SHA1；空表示无密码

[log]
level = "info"
dir = "./log"
```

所有配置项也可用环境变量覆盖（`FERROLAP__MYSQL__PORT=9030` 形式），方便容器部署。

### 7.4 内嵌 API（测试与工具用）

`ferrolap-session` 提供进程内 `Engine::open(config).execute(sql) -> QueryOutput`，用于 sqllogictest、基准测试和将来的嵌入式用法，不经过任何协议。

## 8. 测试策略

| 层次 | 工具 | 覆盖内容 | 何时运行 |
| --- | --- | --- | --- |
| 单元测试 | `cargo test` / `cargo nextest` | 类型映射、DDL 解析、谓词 IR、Rowset 提交/恢复、MySQL 包编解码、错误码映射 | 每个 PR |
| 存储属性测试 | proptest（或 quickcheck） | 任意 RecordBatch 写入 → 读取等价；写入中途 kill（故障注入点）后恢复一致 | 每个 PR（小规模），每日（大规模） |
| SQL 回归 | `sqllogictest` 0.29.1 | `tests/sqllogictest/**.slt`：DDL、INSERT、查询语义、类型、函数、错误信息。同一份 `.slt` 两种跑法：**进程内**（`AsyncDB` 直连 `Engine`）和**经 MySQL 协议**（基于 `mysql_async` 的 `AsyncDB`），后者同时验证协议编码 | 每个 PR |
| 复用上游用例 | DataFusion 仓库的 `.slt`（Apache-2.0） | 挑选与 SQL 语义相关、与 DataFusion 特有语法无关的子集导入，保留来源与许可证声明 | 每个 PR |
| 客户端集成 | Docker 化的客户端矩阵 | `mysql` CLI 8.x、Connector/J（8.x 与 9.x 各一版）、PyMySQL、Go mysql 驱动、DBeaver 的探测语句回放；断言 §6.7 的探测清单全部成功 | 每个 PR（CLI + JDBC），每日（全矩阵） |
| Stream Load | curl 脚本 + Rust 集成测试 | CSV/JSON、label 去重、过滤率、超时、大文件流式 | 每个 PR |
| 基准 | TPC-H（`tpchgen` 生成 SF1/SF10）、SSB（SF10）、ClickBench（`hits` 数据集） | 结果正确性（与参考答案比对）+ 耗时；记录到 `benchmarks/results/*.json` | 每日（SF1），每周 / 发版前（SF10、ClickBench） |
| 性能回归 | 自托管 runner（固定机型） | 与上一基线比较，单查询变慢 >15% 或总耗时变慢 >5% 标红并通知 | 每日 |

**CI（GitHub Actions）**

1. `cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`。
2. `cargo deny check`（许可证、安全公告、重复依赖）。
3. 依赖方向检查：脚本断言核心 crate 的 `cargo tree` 中不出现 `ferrolap-protocol-*`、`ferrolap-storage-columnar`、`opensrv-mysql`、`parquet`（`storage-api` 层）。
4. `cargo nextest run --workspace`。
5. sqllogictest（进程内 + MySQL 协议两种）。
6. 客户端冒烟（服务容器跑 `ferrolapd`，JDBC/CLI 连接）。
7. 每日任务：TPC-H SF1 + 全客户端矩阵 + 大规模属性测试；结果作为构件上传。

## 9. 里程碑拆分

原则：先交付**抽象和内存实现**，让 SQL 语义在没有磁盘格式、没有网络协议的情况下就能端到端测试；**具体存储格式（M4）和具体协议（M5）放在后面，二者只依赖 M1/M2 的 trait，可以并行开发，也可以整体替换**（例如三方对比后先做 PG 协议，只需把 M5 换成 PG 实现）。每个里程碑对应一个 PR（过大时可在里程碑内拆分为若干 PR，但每个都可独立合入、CI 绿）。

| 里程碑 | 交付物 | 验收标准 |
| --- | --- | --- |
| **M0 工程骨架** | workspace、`rust-toolchain.toml`、`deny.toml`、各 crate 空壳与依赖方向；`ferrolap-common`（错误、ID、配置加载、tracing）；CI 流程 1~4 | `cargo build/test/clippy/deny` 全绿；依赖方向检查脚本可用；`ferrolapd --config conf/ferrolap.toml` 能启动并退出 |
| **M1 核心抽象** | `ferrolap-types`；`ferrolap-catalog`（元数据模型 + `MetaStore` trait + 内存实现）；`ferrolap-storage-api`（全部 trait + `MemEngine`）；`ferrolap-protocol`（`QueryBackend`、`ProtocolFrontend`、`QueryOutput`、`ErrorKind`） | trait 有 rustdoc；`MemEngine` 通过存储一致性测试套件（这套测试之后也会用于列存实现）；没有任何具体格式/协议依赖 |
| **M2 SQL 与查询引擎（内存）** | `ferrolap-sql`（`FerrolapDialect`、OLAP DDL 解析与校验）；`ferrolap-query`（DataFusion 适配、`INSERT` Sink、系统变量、第一批函数）；`ferrolap-session`（会话、`Engine` 内嵌 API、实现 `QueryBackend`）；`ferrolap-testkit` + 进程内 sqllogictest | 基于 `MemEngine` + 内存 catalog，`.slt` 覆盖 DDL / INSERT / TPC-H 22 条查询（SF0.01 数据）并通过；不支持的 DDL 返回 `Unsupported` 且信息清晰 |
| **M3 元数据持久化** | `ferrolap-meta-local`（redb）；ID 分配、事务管理器（begin/commit/abort、表级提交锁、版本推进）；数据目录布局与 `LOCK` | 重启后库表元数据完整；commit 前后的故障注入测试通过；`MetaStore` 一致性测试套件在内存与 redb 两种实现上都通过 |
| **M4 列存引擎 v0（Parquet）** | `ferrolap-storage-columnar`：写缓冲、排序、按 bucket 切分、Segment 写出、`PendingRowset`、启动恢复与孤儿清理、原生 Parquet 扫描计划（投影/谓词/页索引裁剪）、`TRUNCATE`/`DROP` 进回收站 | 存储一致性测试套件通过；M2 的全部 `.slt` 在列存引擎上通过；TPC-H SF1 22 条查询结果正确；写入中途 kill 后重启数据一致；`EXPLAIN` 可见谓词下推和裁剪 |
| **M5 MySQL 协议 v1** | `ferrolap-protocol-mysql`：握手、`mysql_native_password` 与 AuthSwitch、`COM_QUERY`/`INIT_DB`/`PING`/`QUIT`/`FIELD_LIST`、文本结果集流式编码、类型与错误码映射、compat 模块（系统变量、`SET`、`SHOW` 基础集）；`ferrolapd` 装配完成 | `mysql` CLI 和 Connector/J 8.x/9.x 可连接，§6.7 中 CLI、JDBC、PyMySQL 的探测语句全部成功；经 MySQL 协议跑的 sqllogictest 全部通过；1000 个并发空闲连接下内存 < 200MB |
| **M6 导入：Stream Load 与 FILES()** | `ferrolap-http`（health、metrics、Stream Load）；`FILES()` 表函数（本地 Parquet/CSV） | §7.2 中的 curl 示例可用；label 重复返回 `Label Already Exists`；10GB CSV 导入期间进程 RSS 不随文件大小线性增长；TPC-H SF10 可通过 Stream Load 或 FILES() 导入 |
| **M7 兼容性补齐** | `COM_STMT_*` 与二进制行协议；`information_schema`、`SHOW FULL COLUMNS`、`SHOW WARNINGS` 等 BI 探测语句；可选 `ALTER TABLE ADD/DROP COLUMN`（只改元数据，读旧 Segment 时补 NULL/忽略列） | Go 驱动（默认配置）和 DBeaver 可正常浏览库表和执行查询；JDBC `useServerPrepStmts=true` 下 PreparedStatement 测试通过 |
| **M8 基准与发布** | `benchmarks/`：TPC-H、SSB、ClickBench 的 DDL、导入、查询与跑分脚本；每日性能回归任务；部署文档与 v0.1.0 发布说明 | TPC-H SF10、SSB SF10、ClickBench 43 条查询全部结果正确并产出基线报告；性能回归任务连续 7 天稳定运行 |
| **M9（可选）Iceberg 只读** | 基于 iceberg-rust 的外部 Catalog（只读） | **前提**：`iceberg-datafusion` 发布支持 DataFusion 55.x 的版本（0.11.0 仍依赖 `^54`），或团队决定把 DataFusion 降到 54.x；否则顺延到阶段 1 |

依赖关系：M0 → M1 → M2 → {M3 → M4}、{M5} 并行 → M6（依赖 M4）→ M7（依赖 M5）→ M8。按 2~3 名全职 Rust 工程师估算，M0~M8 约 12~16 周。

## 10. 待决策问题

| # | 问题 | 选项 | 倾向建议 | 状态 |
| --- | --- | --- | --- | --- |
| **Q1** | **是否兼容 PostgreSQL 协议** | A. 只做 MySQL 协议（Doris/StarRocks 路线）<br>B. MySQL 先行，PG 作为第二个前端（`pgwire` 0.42.2），阶段 1~2 实现<br>C. 阶段 0 同时交付 MySQL 和 PG | **倾向 B**：架构已通过 `ferrolap-protocol` 解耦，B 不增加阶段 0 风险；PG 生态（Hologres 用户、psql、各语言 PG 驱动）可在阶段 1 以后低成本加入。难点在 SQL 方言（标识符大小写、类型名、`::` 转换、系统表 `pg_catalog`），而不是线协议本身 | ⏳ **等待项目经理的 Doris / StarRocks / Hologres 三方对比结论** |
| **Q2** | **是否支持行列混存（及行存）** | A. 只做列存<br>B. 列存为主，阶段 2 随 Primary Key 表加入行列混存（参考 Hologres `orientation='row,column'`：双写、必须有主键、点查走行存）<br>C. 另做独立的行存引擎，用于高并发点查 | **倾向 B**：Hologres 的行列共存要求主键，与 Ferrolap 阶段 2 的 Primary Key 表天然对齐；行存部分可选 LSM（`fjall` / `rocksdb`）。阶段 0 只保留 `EngineKind::Hybrid`、`point_lookup` 和 `orientation` 属性位 | ⏳ **等待项目经理的三方对比结论** |
| Q3 | Segment v0 用 Parquet 还是一开始就自研 | A. Parquet（v0）→ 阶段 2 自研 v1<br>B. 一开始自研 | **A**，见 §5.4；关键是在元数据和文件中写入格式版本号 | 建议采纳 |
| Q4 | 单机元数据存储 | A. redb<br>B. RocksDB<br>C. JSON manifest + 原子 rename | **A**：纯 Rust、ACID、无 C++ 构建依赖 | 建议采纳 |
| Q5 | opensrv-mysql 的引入方式 | A. 用 crates.io 0.7.0（2024-02，mysql_common 0.32）<br>B. git 依赖固定到主干某提交（2026-10 已升 mysql_common 0.37）<br>C. fork 到项目组织下维护<br>D. 基于 `mysql_common` 自写 | **倾向 C**（短期可以先用 B）：上游发版慢，fork 后可以按需补 `CLIENT_DEPRECATE_EOF`、AuthSwitch 等细节，并可同时向上游提 PR；封装在 `protocol-mysql` 内部，后续换 D 不影响核心 | 需确认 |
| Q6 | 握手时报告的 MySQL 版本 | A. `5.7.99`（Doris 风格）<br>B. `8.0.x`<br>C. 可配置，默认其中之一 | **C，默认 8.0.33-ferrolap**：MySQL 5.7 已停止维护，新版 Connector/J 以 8.0+ 为主要支持对象；默认值需在客户端矩阵测试中验证（版本会影响驱动行为，如 `tx_isolation` 与 `transaction_isolation` 的选择） | 需确认 |
| Q7 | DataFusion 版本策略 | A. 跟随最新大版本（4 周内升级）<br>B. 只在里程碑之间升级<br>C. fork 并长期固定 | **A + 封装**：只有 `ferrolap-query`、`storage-columnar` 直接接触 DataFusion；fork 只作为最后手段 | 建议采纳 |
| Q8 | Iceberg 只读是否保留在阶段 0（路线图原文包含） | A. 保留，必要时降级 DataFusion 到 54.x<br>B. 作为可选 M9，等 `iceberg-datafusion` 跟进 55.x<br>C. 移到阶段 1 | **B**，以免为一个可选功能锁住 DataFusion 版本 | 需项目经理确认 |
| Q9 | 默认端口沿用 9030/8030 | A. 沿用（迁移友好）<br>B. 用新端口避免与 Doris/StarRocks 共存时冲突 | **A**，可配置 | 建议采纳 |
| Q10 | 标识符大小写规则 | A. 库/表名大小写敏感（类似 Doris 默认 `lower_case_table_names=0`），列名不敏感<br>B. 全部不敏感、统一小写（DataFusion 默认会把未加引号的标识符转小写） | **倾向 A**，但需要在 DataFusion 适配层关闭/调整标识符规范化，并考虑将来 PG 方言（PG 未加引号的标识符转小写）；与 Q1 一起定 | 需确认 |
| Q11 | 阶段 0 是否支持 LARGEINT / 无符号整数 / Decimal256 | A. 不支持<br>B. 映射到 Decimal128(38,0) / Decimal256 | **A**，阶段 1 视迁移需求再定 | 建议采纳 |
| Q12 | 阶段 0 是否要求 Compaction | A. 不做，靠 Rowset 数量上限保护<br>B. 做最简单的 size-tiered 合并 | **A**，Duplicate 模型下合并只影响性能不影响正确性；放到阶段 1 与 Aggregate 模型一起做 | 建议采纳 |

## 11. 参考资料

- Ferrolap 架构选型（Canvas）：https://cursor.com/canvas/store-14318990-e14e-44ca-84ec-60d268388805/ecd75388-7941-42a3-9c3e-3294909645fe
- Apache Doris 文档：https://doris.apache.org/docs/gettingStarted/what-is-apache-doris ；Stream Load / 导入：https://doris.apache.org/docs/data-operate/import/load-manual
- StarRocks 文档：https://docs.starrocks.io/docs/introduction/Architecture/ ；表类型：https://docs.starrocks.io/docs/table_design/table_types/ ；导入：https://docs.starrocks.io/docs/loading/loading_introduction/
- Hologres 表存储格式（列存/行存/行列共存）：https://help.aliyun.com/zh/hologres/user-guide/storage-models-of-tables
- Hologres 建表与表属性：https://help.aliyun.com/zh/hologres/developer-reference/create-tables
- Hologres 数据类型（PostgreSQL 兼容）：https://help.aliyun.com/zh/hologres/developer-reference/data-types
- DataFusion：https://github.com/apache/datafusion ；查询优化器：https://github.com/apache/datafusion/blob/main/docs/source/library-user-guide/query-optimizer.md
- arrow-rs：https://github.com/apache/arrow-rs ；datafusion-sqlparser-rs：https://github.com/apache/datafusion-sqlparser-rs
- opensrv：https://github.com/databendlabs/opensrv ；pgwire：https://github.com/sunng87/pgwire ；datafusion-postgres：https://github.com/datafusion-contrib/datafusion-postgres
- redb：https://github.com/cberner/redb ；sqllogictest-rs：https://github.com/risinglightdb/sqllogictest-rs ；tpchgen-rs：https://github.com/datafusion-contrib/tpcgen-rs
- MySQL Client/Server Protocol：https://dev.mysql.com/doc/dev/mysql-server/latest/PAGE_PROTOCOL.html
- crates.io 版本信息（2026-11-13 查询）：https://crates.io
