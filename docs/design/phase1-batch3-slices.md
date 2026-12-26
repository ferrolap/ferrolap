---
title: 阶段 1 第三批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-17
---

# 阶段 1 第三批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-17
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `bfc6684ad6198dc5f28e0b25fc3d4b79943e6cd0`（已合入 #204 S1-D1/D2、#205 S1-E1/E2；**S1-C2 仍未合入**）
> **范围**：定义阶段 1 中**不依赖 S1-C2 合入**、且**零新依赖**的后续可并行切片——紧接 S1-E1/E2 评审遗留边界（`FragmentSpec` 尚未序列化、尚未接入会话 SQL 执行路径），并核对 S1-D 合入后是否另有可立即开工的存储缺口。依赖 S1-C2 或新依赖的项单独列出，**不排成现在开工**。
> **硬约束**：
> - **严格排除 Issue #110（多表 / 目录 2PC）**，不排入本批，不实现 `TxnManager::prepare`。
> - 不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`。
> - 未来如需新增依赖 pin，仅在文末待审批表单独列出，不写死为已批准。

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-E5 `FragmentSpec` 版本化二进制编解码 | 已完成：#210（`3fe7be8`） |
> | S1-E6 会话 SQL 接入进程内分布式规划与调度 | 已完成：#216（`7e62cf1`） |
> | S1-E3（§4.1 当时列为延后） | 已完成：#247（`09d28a8`） |
> | S1-E4（§4.2 当时列为延后） | main 上已合入，尚未发布：阶段 A #250（`3e3cdaa`）、阶段 B #294（`c059368`） |
> | Issue #110（2PC） | 暂缓（`docs/process/project-conventions.md` §10.1） |

---

## 1. 基线现状与并行总览

在基线 `bfc6684` 上已核实：

- **S1-D1/D2 已合入（#204）**：`ferrolap-storage-row` 已有 `compact_row_files`；`RowHandle` 实现 `TableHandle::compact_files`；session 经 `ADMIN COMPACT TABLE` / HTTP `_compact` 接入并复用 `compaction_inflight`；旧 `.row` / `.pkidx` 由既有表级 GC（保留快照 / pin / 宽限期）回收。合入说明未留下「须在 S1-C2 前再开刀」的存储阻塞项；本批**不**再拆行存 Compaction 新切片（若后续回归暴露缺口，另立热修，不在本文臆造）。
- **S1-E1/E2 已合入（#205）**：`crates/ferrolap-query/src/distributed/` 已有 `ConsistentHashScanAssigner`、`BoundScanPlan`、`FragmentSpec` / `FragmentSpecDag`、`InProcessDispatcher`、`LocalChannelExchange`、`ComputeExecutor`（无 `MetaStore` 句柄）及 session/server 集成测试（`s1e_distributed_tests.rs` 等）。
  - **明确遗留（#205 合入说明原文要点）**：
    1. **仍是进程内验证，尚未接入 session 的 SQL 执行链路**——`ferrolap-session` 仅 `pub use ferrolap_query::distributed` 并挂测试模块；`execute_sql_inner` 未走 `BoundScanPlan` / `InProcessDispatcher`。
    2. **`FragmentSpec` 尚无序列化实现**——`fragment.rs` / `plan.rs` 类型均为内存结构，无 `encode` / `decode`；跨进程控制面（S1-E3）尚不能复用同一载荷格式。
  - **`ScanPushDown` 仍很窄**：仅 `projection` + `filter_i64_eq`（`compute.rs`）；本批不强制扩成通用表达式（避免暗含新 IR 依赖），但会话接入切片须文档化该限制。
  - **节点注册现状**：`NodeRegistry` 仅在 `ferrolap-catalog`（`node.rs`、`lib.rs`、测试）、`ferrolap-meta-local/tests`、`ferrolap-meta-raft/tests` 与 `ferrolap-query/src/distributed/assigner.rs` 中被引用；`ferrolap-session`、`ferrolap-server` 与守护进程均不注册节点、不续租。空节点列表时 `ConsistentHashScanAssigner::assign` 返回 `ResourceExhausted`（`"no active compute nodes available for scan assignment"`）。因此 S1-E6 **不得**以注册表中是否存在活跃计算节点作为切换分布式路径的条件：默认单机行为必须逐字节保持在既有单机 `DataFusionExecutor` 路径上，分布式路径只由会话 / 引擎持有的**内部、用户不可见开关**启用（见 §3.1）。按 `NodeRegistry` 成员关系在生产环境自动启用，延后到 S1-E3（S1-C2 之后，届时才有节点注册与租约）。
  - **`ObjectStoreSegmentReader`** 默认只解 `ParquetV0` / `MemIpc`；行存须注入 `SegmentBatchReader`（#205 已预留）。会话接入时对行存表必须注入，否则行表分布式路径会 `Unsupported`。
- **S1-C2 未合入**：`openraft` / `tonic` / `prost` 仍停留在待批 / 未进锁状态；**S1-E3**（跨进程 gRPC `FragmentDispatcher`）与 **S1-E4**（`arrow-flight` 数据面）**不得**排入本批开工。
- **QE 对齐备忘**：`docs/design/query-engine.md` QE-1 曾设想阶段 1 用 DataFusion 物理计划 + `datafusion-proto` 扩展节点序列化。`datafusion-proto` **未**在本批引入（属新依赖）。本批改用**仅 `std` 的版本化二进制编解码**承载现有 `FragmentSpec`，作为 S1-E3 之前的控制面载荷演练；是否在未来用 `prost` 消息替换，留待 S1-E3 设计，本文不提前批准新依赖。

| 切片 | 主责角色 | 是否依赖 S1-C2 | 依赖 pin 要求 | 可否立即并行开工 |
| --- | --- | --- | --- | --- |
| **S1-E5**：`FragmentSpec` 版本化二进制编解码（仅 `std`） | 查询引擎工程师 | 否 | **零新依赖** | **可立即开工** |
| **S1-E6**：会话 SQL 执行路径接入进程内分布式规划 / 调度 | 查询引擎 / 会话 | 否 | **零新依赖** | **可立即开工**（建议与 E5 并行或紧随；E5 合入后 E6 测试可顺带覆盖编解码往返） |
| **S1-E3**：跨进程控制面 gRPC `FragmentDispatcher` | 分布式元数据 + 查询 | **是** | 复用 S1-C2 的 `tonic` / `prost` 等 | **现在不开工** |
| **S1-E4**：跨节点 Arrow Flight Exchange | 查询引擎 | **是（依赖 E3 + 新依赖）** | 另批 `arrow-flight` | **现在不开工** |

---

## 2. 子切片 S1-E5：`FragmentSpec` 版本化二进制编解码（零新依赖）

### 2.1 动机与模块边界

- **动机**：#205 留下「`FragmentSpec` 尚无序列化」；S1-E3 跨进程下发需要稳定载荷。在 S1-C2 / `prost` 就绪前，先用**进程可测、字节可比对**的编解码冻结字段布局，避免 E3 时再改内存结构。
- **模块**：`crates/ferrolap-query/src/distributed/` 新增例如 `codec.rs`（名称实现时可调整），对 `FragmentSpec`、`FragmentSpecDag`、`ExchangeEdge`、`ScanFileRef`、`TableSnapshotRef`、`ScanPushDown` / 相关枚举提供 `encode_*` / `decode_*`。
- **格式约定**（Ferrolap 自有规则）：
  - 小端、长度前缀；首字段 `format_version: u32 = 1`；未知版本拒绝解码。
  - 只使用 `std::io::{Read, Write}` 与内存字节缓冲（及现有类型上的 `as_u32`）做长度前缀编解码；**不**新增 crate；**不**把 `serde` / `serde_json` 定为该控制面载荷的硬依赖（表头 JSON codec 是另一条路径，见 `ferrolap-storage-api::codec`，本切片不混用）。
  - 字符串与字节数组：`u32` 长度 + UTF-8 / 原始字节；`Option` 用 `u8` 标签；`Vec` 用 `u32` 长度。
  - 编解码必须往返相等（`PartialEq`）；损坏输入返回明确错误，不 panic。
  - **定位（架构裁定）**：该格式是 S1-C2 之前使用的**内部、带版本**（`format_version`）载荷。S1-E3 沿用该格式还是迁移到 `prost`，在 S1-E3 设计中决定，不阻塞 E5。E5 必须在代码注释与测试中写明字节布局（字段顺序、宽度、标签值、长度前缀），使两种选择都可落地。
- **非目标**：
  - 不实现 gRPC / Flight；不改 `Cargo.toml`。
  - 不序列化任意 DataFusion `Expr` 树（当前 `filter_i64_eq` 已足够表达现有 `ScanPushDown`）。
  - 不引入 `datafusion-proto`。

### 2.2 验收标准（S1-E5）

- 对 `split_scan_gather_dag` / `split_scan_hash_gather_dag` 产出的典型 DAG：`decode(encode(dag)) == dag`。
- 覆盖空 files、多 leaf、`HashPartition` 边、`pinned_node`、`projection` / `filter_i64_eq` 有无。
- 截断 / 错误 `format_version` / 非法 UTF-8 → 返回 `Err`，不 panic。
- 代码注释与测试中写明每个字段的字节布局（含 `format_version`、枚举标签与 `Option` 标签值），并有针对固定样例的逐字节断言，便于后续与 E3 选定的载荷格式对照。
- 零新依赖；既有 `tests_s1e.rs` 零回归。

### 2.3 与其他切片关系

- **不依赖** S1-E6、S1-C2。
- S1-E6 可选在集成测试中增加「规划 → encode → decode → dispatch」路径，但 E5 本身用单元测试即可合入。

---

## 3. 子切片 S1-E6：会话 SQL 执行路径接入进程内分布式规划与调度

### 3.1 动机与模块边界

- **动机**：#205 留下「尚未接入 session 的 SQL 执行链路」；目前分布式能力只在专用测试中手搓 `BoundScanPlan` + `InProcessDispatcher`，`execute_sql` 用户路径仍单机 DataFusion 扫描。
- **模块**：
  - `crates/ferrolap-session`：在 `execute_sql_inner`（或等价查询规划分支）对**只读** `SELECT`（含投影 / 过滤 / 聚合 / `GROUP BY` / 等值 `JOIN` 中与现有 `distributed/ops.rs` 能力对齐的子集）在满足条件时走分布式规划。
  - 继续复用 `ferrolap-query::distributed::{ConsistentHashScanAssigner, bind_scan_plan, split_scan_*_dag, InProcessDispatcher, LocalChannelExchange, ComputeExecutor}`。
  - **不**把 `ScanAssigner` 放进 `ferrolap-catalog`（保持 batch2 裁定：`catalog` 不依赖 `storage-api`）。
- **启用条件**（架构裁定，内部开关，**不新增配置键、不新增 SQL 语法、不新增会话变量**）：
  - **默认单机路径不变**：普通会话无论 `NodeRegistry` 为空还是已有条目，一律走既有单机 `DataFusionExecutor` 路径，行为与结果逐字节不变；S1-E6 **不得**仅因注册表中存在条目就让普通会话切换到分布式路径。
  - **内部开关**：S1-E6 通过会话 / 引擎持有的内部、用户不可见开关，把 `execute_sql` 接到进程内分布式路径。例如引擎内部字段，或仅测试用的构造器 / 注入点，由注册 2–3 个进程内计算节点的多节点集成测试夹具设置。
  - **活跃计算节点集合为空时回退**：内部分布式路径已启用、但活跃计算节点集合为空时，回退到既有单机路径，而不是向上抛出分配器的 `ResourceExhausted`（`"no active compute nodes available for scan assignment"`）。
  - **不支持算子静默回退（架构裁定）**：分布式子集之外的算子（超出 `distributed/ops.rs` 能力的查询）静默回退到单机路径，回退前后结果必须逐行一致；多节点测试夹具通过内部路径标记 / 计数器断言实际执行的是哪条路径，避免回退掩盖分配错误。
  - **生产自动启用延后**：按 `NodeRegistry` 成员关系在生产环境自动启用分布式路径，延后到 S1-E3（S1-C2 之后），届时节点注册与租约才存在。
  - 本切片**仅进程内**多 `ComputeExecutor` 实例模拟多节点；不启独立进程、不依赖 Raft。
- **行存**：为行表注入实现 `SegmentBatchReader` 的 RowSegment 解码器（可放在 `ferrolap-session` 或薄适配模块），满足 #205「inject」约定。
- **写路径**：计算侧写共享对象存储 + 元数据节点 `t/head/{table_id}` CAS 的模式已在 #205 测试验证；本切片会话接入以**只读 SQL** 为主。若一并接通写入，**严禁**引入 2PC / `TxnManager::prepare`（排除 #110）；多表原子提交不在范围。
- **非目标**：
  - 不实现 S1-E3 gRPC，不实现 S1-E4 Flight。
  - 不扩展 `ScanPushDown` 到任意 `Expr`（超出 `filter_i64_eq` 的谓词留在 Gather 侧，或整条查询按上述裁定静默回退单机；实现时须在测试中写清何种 SQL 属于分布式子集、何种回退单机，并用内部路径标记 / 计数器断言）。
  - 不依据 `NodeRegistry` 成员关系自动启用分布式路径（延后到 S1-E3）。
  - 不新增用户可见配置键。

### 3.2 验收标准（S1-E6）

- 通过 `execute_sql`（非手搓 dispatcher）在 2–3 个进程内计算节点 + 共享 `ObjectStore` 上跑通：过滤、聚合、`GROUP BY`、等值 `JOIN`；结果与单机基线逐行一致。多节点集成测试夹具通过内部开关启用分布式路径，并用内部路径标记 / 计数器断言分布式子集查询确实走了分布式路径。
- **默认路径不变**：未设置内部开关的默认会话，在 `NodeRegistry` 为空或已有条目两种情况下都走单机 `DataFusionExecutor` 路径，既有查询结果不变（现有会话测试零回归）。
- 内部开关已启用但活跃计算节点集合为空时，回退到单机路径并返回与单机一致的结果，不向用户暴露分配器的 `ResourceExhausted`。
- 分布式子集之外的算子静默回退单机，结果与单机基线逐行一致；内部路径标记 / 计数器能区分「分布式执行」与「回退单机」。
- 不新增配置键、SQL 语法或会话变量。
- 断言计算执行器类型仍无 `MetaStore` 句柄；规划期在会话 / 元数据侧完成快照绑定（QE-12）。
- 仅 1 个计算节点时结果与多节点一致（退化路径）。
- 行存表经注入的 `SegmentBatchReader` 可读；未注入时错误明确。
- 取消 / 失败时 Fragment 清理行为不弱于 #205。
- 零新依赖；不依赖 S1-C2；不触及 #110。

### 3.3 与其他切片关系

- **不依赖** S1-C2。
- **建议**与 S1-E5 并行；若 E5 已合入，E6 增加 encode/decode 往返后再 `dispatch` 的集成断言（非阻塞 E6 合入）。

---

## 4. 明确延后（现在不开工）

### 4.1 S1-E3：跨进程多计算节点与 gRPC 控制面

- **前置**：S1-C2（`openraft` + `tonic` / `prost`）合入 `main`。
- **内容摘要**（沿用 `docs/design/phase1-batch2-slices.md` §3.2，不重复设计）：独立 `metadata` / `compute` 进程、`NodeInfo` 注册与租约、`FragmentDispatcher` 的 gRPC `SubmitFragment` / `CancelFragment` / `ReportStatus`；载荷沿用 S1-E5 字节格式还是迁移到 `prost`，由 S1-E3 设计决定（`prost` 须另批审批，不得在本批写入 `Cargo.toml`）。
- **生产自动启用**：按 `NodeRegistry` 成员关系在生产环境自动启用分布式路径归属 S1-E3，S1-E6 不做。

### 4.2 S1-E4：跨节点数据面 Exchange（Arrow Flight）

- **前置**：S1-E3 合入，且 `arrow-flight = "=59.3.3"`（与 `arrow` 同版本）**经 Wei 审批**并过 `deny.toml`。
- **现在不开工**。

### 4.3 Issue #110（2PC）

- **严格排除**。`TxnManager::prepare` 继续保持 `Unsupported`。本批任何子切片不得实现多表 / 目录 2PC，不得以「会话接入」为名引入 prepare / commit 协调协议。

---

## 5. 待审批依赖表（均未批准，本批不使用）

| 所属子切片 | 候选 crate | 建议 pin 方向 | 许可证 | 备注与约束 |
| --- | --- | --- | --- | --- |
| **S1-E3**（继承 S1-C2） | `openraft`、`openraft-rt-tokio` | `=0.10.0`（workspace 已预留） | MIT OR Apache-2.0 | **未批准**；workspace `Cargo.toml` 当前预留 `openraft = "=0.10.0"`，未进 `Cargo.lock`；仅限 `ferrolap-meta-raft` 内部使用 |
| **S1-E3**（继承 S1-C2） | `tonic`、`tonic-prost`、`prost` | `=0.14.11` / `=0.14.11` / `=0.14.6` | MIT / MIT / Apache-2.0 | Raft / KvApi / FragmentDispatcher gRPC |
| **S1-E4** | `arrow-flight` | `=59.3.3`（与 `arrow` 精确同版本） | Apache-2.0 | `deny.toml` 禁止 `arrow*` 多版本 |
| （对照 QE-1，**非本批**） | `datafusion-proto` | 未定 | Apache-2.0 | 本批用 `std` 二进制编解码替代；若未来采用须另批审批 |

S1-E5 / S1-E6 **零新依赖**，上表任一 crate 均不得在本批合入。

---

## 6. 推进顺序与并行排布

```text
立即并行开工（完全零新依赖，不依赖 S1-C2）：
  ├─ S1-E5（查询）：FragmentSpec / FragmentSpecDag 版本化二进制编解码（仅 std）
  └─ S1-E6（会话 + 查询）：经内部、用户不可见开关把 execute_sql 接入
      BoundScanPlan + ScanAssigner + InProcessDispatcher
      （只读 SQL 子集；默认会话始终走单机路径，与 NodeRegistry 条目无关；
        活跃节点为空或不支持的算子回退单机；行存 SegmentBatchReader 注入）

S1-C2 合入之后：
  └─ S1-E3（元数据 + 查询）：多进程计算节点 + gRPC FragmentDispatcher
      （含节点注册与租约；生产环境按 NodeRegistry 成员关系自动启用分布式路径）

S1-E3 合入且 arrow-flight 审批通过之后：
  └─ S1-E4（查询）：Arrow Flight 推送式跨节点 Exchange
```

**建议立刻开工**：`S1-E5` 与 `S1-E6` 并行；若人力有限，优先 `S1-E6`（用户路径价值更高），`S1-E5` 紧随以降低 S1-E3 返工。

重申：**Issue #110（多表 / 目录 2PC）不在本批任何子切片中启动**；`TxnManager::prepare` 继续保持 `Unsupported`。

---

## 7. 架构裁定与延后说明

1. **分布式 SQL 子集边界（已裁定）**：分布式子集之外的算子静默回退到单机路径，结果必须与单机一致；多节点测试夹具通过内部路径标记 / 计数器断言实际执行路径，避免回退掩盖分配错误。不新增配置键。已写入 §3.1 与 §3.2。
2. **E5 与未来 `prost` 的关系（已裁定）**：S1-E5 的 `std` 二进制格式是 S1-C2 之前使用的内部、带 `format_version` 的载荷；S1-E3 沿用它还是迁移到 `prost`，在 S1-E3 设计中决定，不阻塞 E5。E5 必须在代码注释与测试中写明字节布局。已写入 §2.1、§2.2 与 §4.1。
3. **内部表时间旅行（延后）**：不在本批范围内，作为延后说明保留；与 M9-3B 外部表时间旅行的语法一致性，留待跨里程碑时再对齐。
