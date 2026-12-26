---
title: Ferrolap 架构概览
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# Ferrolap 架构概览

> **基准**：本文按 `origin/main` `c059368`（阶段 1 第九批全部合入，含 #279、#288、#289、#290、#294 等）的代码核对。只描述 `main` 上已有的实现（状态为「main 上已合入，尚未发布」）；尚未交付的能力标为**规划中**，暂缓的能力另行注明。
> **读者**：需要了解 Ferrolap 整体结构的开发者与评审者。各模块的接口细节见链接的详细设计。
> **相关文档**：[架构决策与路线图](architecture-decisions.md)、[第一阶段技术方案：单机 MVP](../design/phase1-standalone-mvp.md)、[术语表](../glossary.md)。

## 1. 概览

Ferrolap 是用 Rust 编写的分析型数据库。`main` 上可以运行的形态是单进程 `ferrolapd`：对外提供 MySQL 协议端口（默认 9030）和 HTTP 端口（默认 8030），元数据保存在本地 redb 文件中，表数据以不可变文件的形式写入对象存储抽象之下的后端（内存、本地文件系统或 S3）。

集群形态所需的部件已合入：基于 openraft 的元数据服务、计算节点注册与租约、分布式规划与调度、跨进程控制面分发，以及跨节点 Arrow Flight 数据面（阶段 A #250 与阶段 B `do_put` / `do_get` 接线 #294）。但 `ferrolapd` 的命令行入口仍只装配单机路径，用户可见的集群配置尚未新增（见 §4）。

```text
                 MySQL 客户端                         HTTP 客户端
                      │                                    │
          ferrolap-protocol-mysql                 ferrolap-http
                      │ QueryBackend                       │ Stream Load / 健康检查 / 指标
                      ▼                                    ▼
              ferrolap-session ───────────────► ferrolap-load（解码、列映射、事务）
                      │                                    │
                      ▼                                    │
   ferrolap-sql（解析）→ ferrolap-query（规划、执行，DataFusion）
                      │                                    │
                      ▼                                    ▼
        ferrolap-storage-api（表格式接口、提交）
           ├── ferrolap-storage-columnar（列存）
           └── ferrolap-storage-row（行存，HSAP v1）
                      │
                      ▼
        对象存储后端（memory / local / s3）        ferrolap-catalog（MetaStore、TxnManager）
                                                        │
                                          ferrolap-meta-local（redb）/ ferrolap-meta-raft
```

## 2. 模块与 crate 划分

工作区成员以根目录 `Cargo.toml` 的 `[workspace] members` 为准，共 19 个 crate。依赖方向由 `scripts/check-deps.sh` 检查（默认特性与全特性各一次）。设计依据见[单机 MVP §3](../design/phase1-standalone-mvp.md)。

| Crate | 职责（按 `main` 上的代码） | 工作区内依赖 |
| --- | --- | --- |
| `ferrolap-common` | 错误类型与分类、各类 ID、启动配置 | 无 |
| `ferrolap-types` | SQL 逻辑类型、`VARCHAR` 按字符计长、写入与查询共用的分桶 hash | common |
| `ferrolap-catalog` | 目录模型、`MetaStore` trait、`TxnManager`、节点注册表 `NodeRegistry`、外部目录记录；特性 `mem-store` 提供内存实现，`conformance` 提供一致性用例 | common、types |
| `ferrolap-meta-local` | 单机 `MetaStore`，基于 redb | catalog |
| `ferrolap-meta-raft` | 基于 openraft 的 `MetaStore`：日志与状态机、tonic `RaftService` / `KvApi`、`MetaClient` | catalog、common、meta-local |
| `ferrolap-storage-api` | 表格式 trait、Snapshot / Manifest 模型、提交、存储后端工厂（含自研 S3 客户端）、快照缓存、按 `orientation` 分派的 `MultiFormat` | catalog、common |
| `ferrolap-storage-columnar` | 列存表格式：Parquet Segment（数据文件）、Manifest / Snapshot 提交、Compaction | catalog、common、stats、storage-api、types |
| `ferrolap-storage-row` | 行存主键表格式（HSAP v1）：RowSegment、PkIndex、点查、墓碑、serving 缓存 | catalog、common、storage-api、types |
| `ferrolap-sql` | `FerrolapDialect`、标识符规则、DDL 解析与校验；不依赖 DataFusion | catalog、common、types |
| `ferrolap-stats` | NDV 草图的编码、解码与合并；不依赖 DataFusion | common、types |
| `ferrolap-optimizer` | 目前只有 `DphypJoinReorder` 的占位定义，没有依赖；`DphypJoinReorder` 暂缓 | 无 |
| `ferrolap-query` | DataFusion 集成、`QueryExecutor`、点查执行、分布式规划与调度、Iceberg 只读读取 | catalog、common、load、sql、storage-api、types |
| `ferrolap-session` | 会话门面，实现 `QueryBackend`，持有执行器；后台任务（GC、Manifest 合并、Compaction） | catalog、common、protocol、query、sql、storage-api、types |
| `ferrolap-protocol` | 与协议无关的 `QueryBackend` 与前端 trait | common、types |
| `ferrolap-protocol-mysql` | MySQL 协议前端（opensrv-mysql） | common、protocol、sql、types |
| `ferrolap-load` | Stream Load 与 INSERT 共用的解码路径；不依赖 `ferrolap-query` | catalog、common、sql、storage-api、types |
| `ferrolap-http` | HTTP 适配：健康检查、指标、集群状态、Stream Load、错误日志、Compaction 触发 | catalog、common、load、protocol、session、storage-api |
| `ferrolap-server` | `ferrolapd` 进程：读配置、装配、监听与关闭；内部 `cluster` 模块 | catalog、common、http、meta-local、meta-raft、protocol、protocol-mysql、session、storage-api、storage-columnar、storage-row |
| `ferrolap-testkit` | 进程内测试辅助与 sqllogictest 驱动 | session |

依赖方向的主要约束：

- `ferrolap-types`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-protocol`、`ferrolap-stats`、`ferrolap-sql` 的依赖图中不得出现 DataFusion；只有 `ferrolap-query`、`ferrolap-storage-columnar`、`ferrolap-load`、`ferrolap-optimizer` 可以直接依赖 DataFusion。
- `ferrolap-session`、`ferrolap-query`、`ferrolap-sql`、`ferrolap-catalog`、`ferrolap-storage-api` 不得依赖具体实现（协议实现、`ferrolap-storage-columnar`、`ferrolap-storage-row`、`ferrolap-meta-local`、`ferrolap-meta-raft`、opensrv-mysql、redb）。具体实现只由 `ferrolap-server` 装配。
- `ferrolap-load` 不得依赖 `ferrolap-query`。
- arrow、parquet、object_store 各自只能解析出一个版本。

`main` 上尚不存在的 crate：`ferrolap-exec`（自研 Processor 图调度器）、`ferrolap-protocol-pg`（PostgreSQL 协议）、`ferrolap-storage-opendal`，均为**规划中**。

## 3. 请求路径

### 3.1 MySQL 协议查询

1. `ferrolap-protocol-mysql` 处理握手、认证和命令循环。`COM_QUERY` 在这一层拆分多语句，逐条交给 `ferrolap_protocol::QueryBackend`。
2. `ferrolap-session` 实现 `QueryBackend`，维护会话状态（当前库、会话变量、标识符规则），并区分 DDL、SHOW、SET 与查询、写入语句。
3. `ferrolap-sql` 用 sqlparser 与 `FerrolapDialect` 解析语句。
4. `ferrolap-query` 把语句绑定为 DataFusion 逻辑计划，经 DataFusion 优化后由 `DataFusionExecutor` 执行，扫描时把读请求钉在语句绑定的 Snapshot 上。主键等值或 `IN` 条件可以短路到行存的 `point_lookup`。
5. 结果以 Arrow `RecordBatch` 流返回，由协议层编码为 MySQL 结果集。

详见[查询引擎详细设计 §1.1](../design/query-engine.md)与[单机 MVP §6](../design/phase1-standalone-mvp.md)。

### 3.2 HTTP 路径

`ferrolap-http` 在 `http.port`（默认 8030）上注册以下端点：

| 端点 | 用途 |
| --- | --- |
| `GET /api/health` | 健康检查 |
| `GET /metrics` | 指标 |
| `GET /api/cluster/status` | 只读集群节点状态（#269） |
| `PUT /api/{db}/{table}/_stream_load` | Stream Load |
| `GET /api/_load_error_log` | 导入错误行明细 |
| `POST /api/{db}/{table}/_compact` | 手动触发 Compaction |

Stream Load 的请求经认证和请求头解析后交给 `ferrolap-load` 解码（CSV、JSON 等），经 `TxnManager` 开启事务、写入 Segment，再提交为一个新的 Snapshot。`INSERT` 与 `FILES()` 表函数也复用 `ferrolap-load` 的解码与转换。详见[数据导入模块详细设计 §2、§5](../design/data-ingestion.md)。

Stream Load 两阶段提交**待 Wei 决定**，其所依赖的 #110 暂缓；Stream Load gzip / zstd 解压**待 Wei 决定**（见[项目约定 §10](../process/project-conventions.md)）。

## 4. 单机与集群形态

### 4.1 单机

`ferrolapd --config <path>` 是唯一的命令行启动方式。带配置文件启动时：

- 元数据使用 `ferrolap-meta-local` 的 `RedbMetaStore`，文件为 `<data_dir>/meta/ferrolap.redb`；
- 引擎经 `MultiFormat` 同时挂载列存（`ColumnarFormat`）与行存（`RowFormat`）；
- 对象存储按 `[storage] backend` 构造，省略时使用内存后端；
- 启动恢复阶段拉起 GC、Manifest 合并等后台任务。

不带 `--config` 时只打印版本并退出。

### 4.2 集群相关部件在 `main` 上的进度

| 部件 | `main` 上的状态 |
| --- | --- |
| `ferrolap-meta-raft` | 已合入：openraft 日志与状态机、tonic 服务、`MetaClient`（S1-C1 #193、S1-C2 #225），动态成员变更与集群状态导出（S1-C3 #238）。Raft 元数据指标与 `MetaClient::watch` 切主自动续订已合入（S1-C4 #275） |
| 节点注册 | 已合入：`ferrolap-catalog` 的 `NodeRegistry` 维护节点信息与租约，节点状态为 `Joining`、`Active`、`Draining`、`Decommissioned`（S1-C1、S1-E3 #247） |
| 分布式规划与调度 | 已合入：`ferrolap-query` 的 `distributed` 模块负责扫描分配、绑定 Snapshot 的计划、进程内 Exchange 与 Hash 分区 / Gather（S1-E1 / S1-E2 #205 及后续切片）；会话 SQL 经内部开关接入分布式路径（S1-E6 #216），支持的子集之外静默回退单机 |
| 跨进程控制面 | 已合入：gRPC `FragmentControl` 服务（`SubmitFragment`、`CancelFragment`、`ReportStatus`），跨进程小结果经控制面响应携带 Arrow IPC 批次（S1-E3 #247） |
| Arrow Flight 数据面 | main 上已合入，尚未发布：`distributed/flight_exchange.rs` 提供内部 Flight 服务端、客户端与票据编解码（阶段 A，#250），阶段 B 已完成 `do_put` / `do_get` 接线与多节点验收（#294） |
| `ferrolapd` 多节点装配 | 部分落地：`ferrolap-server` 新增内部 `cluster` 模块，提供元数据节点、3 节点回环元数据集群、计算节点与集群查询协调器的编排入口，目前只被 `ferrolap-server` 的测试使用。`ferrolapd` 命令行仍只接受 `--config`，配置中没有 `[cluster]` 段，默认启动路径仍使用 redb 单机元数据 |
| 集群状态观测 | 已合入：`SHOW COMPUTE NODES` 与 `GET /api/cluster/status`（S1-P2 #269），读取 `NodeRegistry` 中的节点 |

因此，`main` 上还不能通过 `ferrolapd` 的配置启动一个对外服务的多节点集群。详见[分布式与元数据详细设计 §2、§4](../design/metadata.md)与[阶段 1 各批切片设计](../design/README.md)。

## 5. 存储

- **对象存储优先**：存储后端经 `object_store` 抽象访问，`[storage] backend` 可选 `memory`、`local`、`s3`。S3 后端是 `ferrolap-storage-api` 内的自研客户端，支持 `http` 与 `https` 端点。
- **层次**：表的每个版本由一个不可变 Snapshot 表示，Snapshot 引用若干 Manifest，Manifest 列出 Segment。读请求钉在某个 Snapshot 上，得到快照隔离。提交通过 `MetaStore` 一次带 `Expect` 前置条件的批量写更新表头指针。
- **列存**：`ferrolap-storage-columnar`，Segment 为 Parquet 文件，支持明细模型。
- **行存（HSAP v1）**：`ferrolap-storage-row`，用于主键 / 唯一键表（默认 `orientation=row`），包含 RowSegment、PkIndex、点查与墓碑删除，支持按主键的 `UPDATE` / `DELETE` 与 `REPLACE INTO`。
- **行列混存**（`orientation=hybrid`）：建表可以成功并记录元数据，查询和写入时返回 `Unsupported`（读路径见 `ferrolap-query/src/catalog.rs` 的 `check_read_model`，写路径见 `ferrolap-storage-api/src/phase0.rs`）。**规划中**（阶段 2）。
- **分布单位**：bucket（分桶）。
- **缓存**：快照缓存（`SnapshotCache`）、Parquet 元数据缓存（`[storage.cache] metadata_cache_size`）、行存 serving 缓存（PkIndex 解码缓存与 RowSegment 页缓存）、Iceberg 元数据缓存。列存数据块缓存**规划中**（阶段 3）。

详见[存储层详细设计](../design/storage-layer.md)。

## 6. 元数据

- `MetaStore`（`ferrolap-catalog`）是统一的元数据 KV 抽象，提供 `get`、`get_many`、`list`、带 `Expect` 前置条件的 `write_batch`、`next_id`、租约（`lease_grant` / `lease_keep_alive` / `lease_revoke`）与 `watch`。
- 实现：内存实现（测试用）、`ferrolap-meta-local`（redb，单机）、`ferrolap-meta-raft`（openraft）。
- 目录：内部目录按 catalog → Database → Table 组织，使用单调数字 ID；外部目录记录也保存在元数据中。
- 事务：`TxnManager` 负责事务的开始、提交附加信息、中止、超时回收与启动清理，行存与列存共用；导入 label 用于幂等。

详见[分布式与元数据详细设计](../design/metadata.md)与[单机 MVP §5.5](../design/phase1-standalone-mvp.md)。

## 7. 外部目录：Iceberg 只读

Iceberg 外部目录只读，采用自研读取路径（`crates/ferrolap-query/src/iceberg/`），没有依赖 `iceberg` crate。`CREATE EXTERNAL CATALOG` 支持 `iceberg_filesystem` 与 `iceberg_rest` 两种类型；warehouse 可以在本地文件系统或 S3 上，REST 与 S3 支持 HTTPS。可读取外部表数据，支持时间旅行，并提供 `<table>$snapshots`、`<table>$refs`、`<table>$history`、`<table>$manifests`、`<table>$files` 只读元数据表。向外部目录中的表写入会报不支持。

Iceberg 写入为**规划中**。自研原因、已知风险与后续是否换用官方库见 [M9 第一刀设计](../design/m9-iceberg-slice-1.md)，各切片见 `docs/design/m9-iceberg-slice-2.md` 至 `m9-iceberg-slice-9.md`。

## 8. 规划中与未交付的能力

| 能力 | 状态 |
| --- | --- |
| 自研 Processor 图调度器（`ferrolap-exec`） | 规划中，`main` 上没有该 crate |
| PostgreSQL 协议（`ferrolap-protocol-pg`） | 规划中（阶段 3）；`[postgres] enabled = true` 会拒绝启动 |
| 行列混存（`orientation=hybrid`） | 规划中（阶段 2） |
| Iceberg 写入 | 规划中 |
| 列存数据块缓存 | 规划中（阶段 3） |
| Arrow Flight SQL | 规划中（阶段 4） |
| `ferrolapd` 多节点装配与 `[cluster]` 配置 | 部分落地，见 §4.2 |
| `DphypJoinReorder`、`COM_STMT_RESET` | 暂缓 |
| Routine Load（Kafka） | main 上已合入，尚未发布（#288）：默认构建不含 Kafka 消费后端（`CREATE ROUTINE LOAD` 返回 1235 / 42000）；启用 `ferrolap-load/kafka` 特性时链接 `rdkafka 0.39.0` 与内置 `librdkafka`（仅明文连接，Kafka 凭据尚未接入 Secret） |

暂缓与待决定事项以[项目约定 §10](../process/project-conventions.md)为准。

## 9. 相关文档

- [架构决策与路线图](architecture-decisions.md)
- [第一阶段技术方案：单机 MVP](../design/phase1-standalone-mvp.md)
- [存储层详细设计](../design/storage-layer.md)
- [查询引擎详细设计](../design/query-engine.md)
- [分布式与元数据详细设计](../design/metadata.md)
- [数据导入模块详细设计](../design/data-ingestion.md)
- [阶段 3 PostgreSQL 协议设计](../design/phase3-postgresql-protocol.md)
- [设计索引](../design/README.md)
