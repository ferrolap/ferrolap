---
title: 阶段 1 第一批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-26
---

# 阶段 1 第一批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-17
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `5e96246f94a51bb4847b9e020015c8c673b77801`
> **范围**：基于 `docs/design/storage-layer.md`、`docs/design/query-engine.md`、`docs/design/metadata.md` 与 `docs/design/phase1-standalone-mvp.md` 既有阶段 1 规划，拆分出 3 个互不冲突、可直接分派给存储 / 查询 / 分布式元数据工程师并行开工的第一批 MVP 切片。
> **明确排除**：**Issue #110（多表 / 目录 2PC）暂不启动，不排入本批。**

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-A 主键表行存引擎第一刀 | 已完成：#196（`374b95f`） |
> | S1-B 主键表 DML 与点查执行路由 | 已完成：#198（`6e11d40`）；S1-A 与 S1-B 的持久化联调见 #200（S1-AB，`24e8dfa`） |
> | S1-C1 `NodeRegistry` 与 `ferrolap-meta-raft` 脚手架 | 已完成：#193（`b2447df`） |
> | S1-C2 openraft 与 tonic gRPC 元数据集群 | 已完成：#225（`f11b417`）。§5 所列依赖当时待 Wei 批准，现已在 `main` 上以 `openraft =0.10.2`、`tonic =0.14.11`、`prost =0.14.6` 接入 |
> | Issue #110（2PC） | 暂缓（`docs/process/project-conventions.md` §10.1） |

---

## 1. 并行拆分总览与边界隔离

为了保证三位工程师在第一批互不阻塞、无文件热点冲突，按现有冻结 trait 边界拆分为三个独立切片：

| 切片 | 主责角色 | 主要改动范围 | 与其他切片的契约边界 | 依赖 pin 要求 |
| --- | --- | --- | --- | --- |
| **S1-A**：主键表行存引擎第一刀 | 存储引擎工程师 | 新建 `crates/ferrolap-storage-row`（workspace 预留名） | 实现 `ferrolap-storage-api` 既有 `TableFormat` / `TableHandle` / `TableWriter` / `TableReader` / `PointLookup` | **零新依赖**，可立即开工 |
| **S1-B**：主键表 DML 与点查执行路由 | 查询引擎工程师 | `crates/ferrolap-sql`、`crates/ferrolap-query`、`crates/ferrolap-session` | 仅依赖 `ferrolap-storage-api` trait，联调前先用 `MemEngine` 测试替身闭环 | **零新依赖**，可立即开工 |
| **S1-C**：Raft 元数据与节点管理第一刀 | 分布式元数据工程师 | `crates/ferrolap-catalog`（节点模块）+ 新建 `crates/ferrolap-meta-raft`（workspace 预留名） | 对外仅暴露既有 `ferrolap-catalog::MetaStore` trait；不改动现有 `c/*`、`t/*`、`g/*` 键空间语义 | **S1-C1 零新依赖可先开工**；S1-C2 需批准 `openraft` + `tonic`/`prost` |

**冲突隔离原则**：
- S1-A 不改 `ferrolap-storage-columnar`、不改 `ferrolap-sql`、不改 `ferrolap-query`。
- S1-B 不碰 `ferrolap-storage-row` 内部文件格式、不改 `ferrolap-catalog` 键空间。
- S1-C 不改 `ferrolap-meta-local` 既有单机行为、不改存储引擎和查询引擎；节点管理只新增 `n/node/` 键空间。
- 三个切片均**不启用** `TxnManager::prepare` / 2PC（Issue #110）。

---

## 2. 切片 S1-A：主键表行存引擎第一刀（存储引擎工程师）

### 2.1 目标与范围

落地 `storage-layer.md §6.7` 定义的阶段 1 行存主键引擎最小闭环：

- 新建 `crates/ferrolap-storage-row`，注册到 workspace（对齐 `Cargo.toml` 预留注释）。
- 实现 `TableFormat`：
  - `kind() == EngineKind::Row`
  - `FormatCaps { key_models: &[KeysType::PrimaryKeys, KeysType::UniqueKeys], point_lookup: true, deletion_vector: false, .. }`
  - `UNIQUE KEY` 与 `PRIMARY KEY` 共用同一套行存主键实现，不改 `TableMeta.keys_type` 的区分。
- 实现不可变 `RowSegmentV0` 数据文件与 `PkIndexV0` 主键索引文件（UUIDv7 命名，复用 `StorageBackend` 的 `Memory` / `Local` / `S3`）。
- 支持两种写语义与墓碑可见性：
  - **UPSERT**（覆盖已存在主键）与 **INSERT-ONLY 冲突检测**（主键已存在返回 `AlreadyExists`，供协议层映射为 `1062 / 23000`，须与库/表已存在错误区分）。
  - **按主键 DELETE**（写墓碑记录）。
  - **快照可见性**：在同一 Snapshot 内，对同一主键只暴露最新提交的一行；最新记录为墓碑则该主键不可见。
- 实现 `PointLookup`（单键与批量键点查）与 `TableReader`（全表快照扫描，去重并过滤墓碑）。
- 与列存共用现有 `t/head/{table_id}` Snapshot 提交点，不新增独立的提交协议。

### 2.2 本切片明确不做

- 列存 `DelVector`（阶段 2）与 `Hybrid` 引擎。
- 行存后台 Compaction 策略调优（本切片只要求写入、点查、全表扫、重启恢复正确；基础行存合并可作为 S1-A 后续小迭代）。
- 多表 2PC（Issue #110）。

### 2.3 验收口径

- `ferrolap-storage-row` 独立通过：`PrimaryKeys` 与 `UniqueKeys` 表的写入、重复键冲突报错、UPSERT 覆盖、按主键 DELETE 墓碑隐藏、删除后再插入、单点/批量 `PointLookup`、全表扫描去重、重启后按最新 Snapshot 恢复。
- 并发写入同一主键表时通过既有表头 CAS 保证快照隔离，不出现半提交可见或脏读。
- `ferrolap-storage-columnar` 行为零变化，`ensure_phase0_write` 对列存 `DupKeys` 语义不受影响。
- `Cargo.lock` 零新增外部依赖。

---

## 3. 切片 S1-B：主键表 DML 与点查执行路由（查询引擎工程师）

### 3.1 目标与范围

打通主键表的 SQL 解析、规划与执行路径，使上层不必等待 S1-A 全部完成即可并行开发：

- **`ferrolap-sql`**：
  - 放开按完整主键等值条件的 `DELETE FROM [db.]table WHERE <pk_predicates>` 与 `UPDATE [db.]table SET col = expr [, ...] WHERE <pk_predicates>`。
  - 非 `PrimaryKeys`/`UniqueKeys` 表、缺少完整主键等值条件、或含子查询/`JOIN`/`LIMIT` 的 `UPDATE`/`DELETE` 仍明确返回 `Unsupported`（1235 / 42000）。
  - 保持现有 `CREATE TABLE ... PRIMARY KEY (...) PROPERTIES ("orientation" = "row")` 与 `UNIQUE KEY` 解析兼容。
- **`ferrolap-query`**：
  - 新增主键点查识别规则与物理算子：当查询满足 `WHERE pk = <literal>` 或 `WHERE pk IN (<literals>)` 且目标表 `FormatCaps.point_lookup == true` 时，直接调用 `TableHandle` / `PointLookup` 接口，返回裁剪列后的 `RecordBatch`。
  - 其余扫描查询走通用 `TableReader`，复用行存快照扫描结果。
  - 完整映射主键冲突错误 `AlreadyExists` 到协议层 `1062 / 23000`（不与建表/建库重名错误混淆）。
- **`ferrolap-session`**：
  - 按 `TableMeta.orientation` 与 `keys_type` 分发到对应的已注册 `TableFormat`（`Column` → 列存，`Row` → 行存），解除对 `Row` + `PrimaryKeys`/`UniqueKeys` 的阶段 0 写拦截；对未支持组合（如 `Column` + `PrimaryKeys`、`Hybrid`）继续返回明确错误。
  - 为 `INSERT`、`UPDATE`、`DELETE` 串接事务提交与受影响行数回报。

### 3.2 本切片明确不做

- 基于二级索引或非主键范围条件的 `UPDATE`/`DELETE`。
- 分布式跨节点 Shuffle 调度（排在阶段 1 第二批）。
- 改变现有 `DupKeys` 列存表的任何查询计划或优化器规则。

### 3.3 验收口径

- 使用 `ferrolap-storage-api` 中的 `MemEngine` 测试替身（开启 `point_lookup = true` 与主键语义）即可独立验收：
  - `CREATE TABLE`（`PRIMARY KEY` / `UNIQUE KEY` + `orientation = row`）→ `INSERT` → 重复键报 `1062 / 23000` → `SELECT WHERE pk = ...` / `IN (...)` 命中点查算子 → `UPDATE WHERE pk = ...` → `DELETE WHERE pk = ...` → 全表 `SELECT` 校验可见性。
  - 非主键表或非完整主键条件的 `UPDATE`/`DELETE` 返回 `1235 / 42000`。
- S1-A 合入后，将 `ferrolap-storage-row` 注册到 `ferrolap-session` 即可端到端跑通持久化主键表集成测试。
- `Cargo.lock` 零新增外部依赖；现有阶段 0 全部测试零回归。

---

## 4. 切片 S1-C：Raft 元数据与节点管理第一刀（分布式元数据工程师）

### 4.1 目标与范围

落地 `metadata.md §2` 与 `§4` 的第一刀，为后续计算节点调度与集群分桶提供稳定的集群 `MetaStore` 与节点目录。按依赖审批状态拆为 **S1-C1（零新依赖，可立即开工）** 与 **S1-C2（依赖批准后接续）**：

#### S1-C1（零新依赖，立即开工）
- **`ferrolap-catalog` 节点管理模块**：
  - 定义 `NodeId`、`RoleSet`（`Metadata` / `Compute`）、`NodeAddrs`、`NodeResources`、`NodeState`（`Joining` | `Active` | `Draining` | `Decommissioned`）、`NodeInfo`（含 `started_ms` incarnation，对齐 `metadata.md §4.2`）。
  - 新增 `n/node/{node_id}` 键编码与 `NodeRegistry`：基于现有 `MetaStore` 的 `lease_grant`、`lease_keep_alive`、`write_batch`（`PutLeased` + `Expect` CAS）实现节点注册、自检通过后 `Joining -> Active` 状态流转、心跳续约、租约过期摘除与活跃节点列表。
- **`ferrolap-meta-raft` 脚手架与命令层**：
  - 新建 `crates/ferrolap-meta-raft`，定义 Raft 命令编解码（封装 `WriteBatch`、单条日志 ≤ 1 MiB / ≤ 1024 操作前置校验、超限返回 `TooLarge`）、基于 `redb 4.6.0` 的状态机应用接口与单机内存通道桩，使其先通过既有 `MetaStore` 语义单测。

#### S1-C2（待 Wei 批准依赖后落地）
- 基于 `openraft` + `redb 4.6.0` 实现 `RaftLogStorage` 与 `RaftStateMachine`，跑通 `openraft::testing::log::Suite` 及现有 `ferrolap-catalog` 的 `MetaStore` 一致性测试套件。
- 基于 `tonic` + `prost` 实现 `RaftService`（节点间复制、投票、快照）与 `KvApi`（对外 `MetaStore` 代理），以及 `MetaClient`（leader 缓存、重定向、`Linearizable` / `LeaseRead` 读、`LogEntryDiscarded` → `OutcomeUnknown` 映射）。
- 在 `RaftNetworkV2::append_entries` 中实现按字节切分发送（初始上限 4 MiB，`PartialSuccess` 续发；接收端 `max_decoding_message_size = 8 MiB`），对齐 `metadata.md §2.9`。

### 4.2 本切片明确不做

- **Issue #110（多表 / 目录 2PC）**：不实现 `TxnManager::prepare`，不修改现有表头提交协议。
- 跨计算节点查询片段分发与 Shuffle（排在阶段 1 第二批，消费本切片的 `NodeRegistry`）。
- 成员在线动态扩缩容的高级运维命令（第一刀先支持静态 3 节点集群启动与 leader 切换容错）。

### 4.3 验收口径

- **S1-C1**：在 `ferrolap-meta-local`（redb）与内存 `MetaStore` 上跑通节点注册、`Joining -> Active` CAS 流转、租约续期、心跳中断后租约过期摘除；单条日志超 1 MiB / 1024 操作返回 `TooLarge`；`Cargo.lock` 零新增依赖。
- **S1-C2**：
  - `RaftLogStorage` 通过 `openraft::testing::log::Suite`。
  - 3 节点进程内/回环集群通过既有 `MetaStore` 一致性套件（含 CAS、租约、Watch、重启恢复）。
  - 主动关闭当前 leader 后，新 leader 选出且 `MetaClient` 自动重定向继续成功读写；`cargo deny check` 通过。

---

## 5. 阶段 1 第一批待 Wei 批准的依赖 pin 清单

S1-A、S1-B 与 S1-C1 均**不改任何依赖 pin**，可立即开工。仅 **S1-C2** 需要启用/新增以下 Apache-2.0 / MIT 兼容依赖：

| 候选 crate | 建议 pin 版本 | 许可证 | MSRV | 用途 | 冲突评估 |
| --- | --- | --- | --- | --- | --- |
| `openraft` | `=0.10.2`（workspace 预留 `=0.10.0`，建议按 MD3 钉最新补丁 `0.10.2`） | MIT OR Apache-2.0 | 1.88 | `ferrolap-meta-raft` Raft 共识内核 | 无 `arrow`/`parquet`/`datafusion` 冲突，仅限 `ferrolap-meta-raft` 内部依赖 |
| `openraft-rt-tokio` | `=0.10.2` | MIT OR Apache-2.0 | 1.88 | `openraft` tokio 运行时适配（`tokio ^1.39`） | 与当前 `tokio = "=1.54.1"` 兼容 |
| `tonic` | `=0.14.11` | MIT | 1.88 | `RaftService` 与 `KvApi` gRPC 服务/客户端 | 符合 `deny.toml` 许可清单 |
| `tonic-prost` | `=0.14.11` | MIT | 1.88 | `tonic 0.14` 拆分出的 protobuf 编解码器 | 与 `tonic = "=0.14.11"` 配套 |
| `prost` | `=0.14.6` | Apache-2.0 | 1.85 | gRPC 消息序列化 | 符合 `deny.toml` 许可清单 |

注：`tonic` 若需在构建期编译 `.proto`，还需决定采用 `tonic-prost-build`（构建期依赖）还是手写/预生成消息定义；建议在 S1-C2 开工前由分布式元数据工程师确认并在审批单中一并写明。

---

## 6. 先后依赖与合入顺序

```text
立即并行开工（零新依赖）：
  ├─ S1-A（存储）：ferrolap-storage-row（RowSegmentV0 + PkIndexV0 + PointLookup + 墓碑）
  ├─ S1-B（查询）：PK DELETE/UPDATE/UPSERT + 点查算子（先对 MemEngine 闭环）
  └─ S1-C1（元数据）：NodeInfo / NodeRegistry（n/node/ + 租约）+ ferrolap-meta-raft 脚手架

合入汇合点 1（零新依赖即可达成）：
  S1-A + S1-B 联调 → 单机持久化主键表（INSERT/UPSERT/UPDATE/DELETE/PointLookup）端到端闭环

依赖审批通过后：
  S1-C2（元数据）：openraft + tonic/prost 落地 3 节点 MetaStore 与 MetaClient 路由
        │
        ▼
阶段 1 第二批（本批之后启动）：
  - 基于 NodeRegistry + 集群 MetaStore 的分桶路由与分布式查询片段调度 / Shuffle
  - 对象存储共享数据下的多计算节点联合读写验证
```
