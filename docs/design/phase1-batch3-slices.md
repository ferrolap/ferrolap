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

---

## 1. 基线现状与并行总览

在基线 `bfc6684` 上已核实：

- **S1-D1/D2 已合入（#204）**：`ferrolap-storage-row` 已有 `compact_row_files`；`RowHandle` 实现 `TableHandle::compact_files`；session 经 `ADMIN COMPACT TABLE` / HTTP `_compact` 接入并复用 `compaction_inflight`；旧 `.row` / `.pkidx` 由既有表级 GC（保留快照 / pin / 宽限期）回收。合入说明未留下「须在 S1-C2 前再开刀」的存储阻塞项；本批**不**再拆行存 Compaction 新切片（若后续回归暴露缺口，另立热修，不在本文臆造）。
- **S1-E1/E2 已合入（#205）**：`crates/ferrolap-query/src/distributed/` 已有 `ConsistentHashScanAssigner`、`BoundScanPlan`、`FragmentSpec` / `FragmentSpecDag`、`InProcessDispatcher`、`LocalChannelExchange`、`ComputeExecutor`（无 `MetaStore` 句柄）及 session/server 集成测试（`s1e_distributed_tests.rs` 等）。
  - **明确遗留（#205 合入说明原文要点）**：
    1. **仍是进程内验证，尚未接入 session 的 SQL 执行链路**——`ferrolap-session` 仅 `pub use ferrolap_query::distributed` 并挂测试模块；`execute_sql_inner` 未走 `BoundScanPlan` / `InProcessDispatcher`。
    2. **`FragmentSpec` 尚无序列化实现**——`fragment.rs` / `plan.rs` 类型均为内存结构，无 `encode` / `decode`；跨进程控制面（S1-E3）尚不能复用同一载荷格式。
  - **`ScanPushDown` 仍很窄**：仅 `projection` + `filter_i64_eq`（`compute.rs`）；本批不强制扩成通用表达式（避免暗含新 IR 依赖），但会话接入切片须文档化该限制。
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
- **非目标**：
  - 不实现 gRPC / Flight；不改 `Cargo.toml`。
  - 不序列化任意 DataFusion `Expr` 树（当前 `filter_i64_eq` 已足够表达现有 `ScanPushDown`）。
  - 不引入 `datafusion-proto`。

### 2.2 验收标准（S1-E5）

- 对 `split_scan_gather_dag` / `split_scan_hash_gather_dag` 产出的典型 DAG：`decode(encode(dag)) == dag`。
- 覆盖空 files、多 leaf、`HashPartition` 边、`pinned_node`、`projection` / `filter_i64_eq` 有无。
- 截断 / 错误 `format_version` / 非法 UTF-8 → 返回 `Err`，不 panic。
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
- **启用条件**（内部常量 / 代码路径，**不新增配置键**）：
  - `NodeRegistry::list_active_compute_nodes` 返回 ≥1 个 `Active` 且 `roles.compute` 的节点时，只读查询统一经 `ScanAssigner` 产出分配（单节点亦走同一路径，与 S1-E1 单机退化一致）。
  - 若注册表为空或不可用，保持既有单机 `DataFusionExecutor` 路径（明确回退，避免打断未部署节点注册的默认单机）。
  - 本切片**仅进程内**多 `ComputeExecutor` 实例模拟多节点；不启独立进程、不依赖 Raft。
- **行存**：为行表注入实现 `SegmentBatchReader` 的 RowSegment 解码器（可放在 `ferrolap-session` 或薄适配模块），满足 #205「inject」约定。
- **写路径**：计算侧写共享对象存储 + 元数据节点 `t/head/{table_id}` CAS 的模式已在 #205 测试验证；本切片会话接入以**只读 SQL** 为主。若一并接通写入，**严禁**引入 2PC / `TxnManager::prepare`（排除 #110）；多表原子提交不在范围。
- **非目标**：
  - 不实现 S1-E3 gRPC，不实现 S1-E4 Flight。
  - 不扩展 `ScanPushDown` 到任意 `Expr`（超出 `filter_i64_eq` 的谓词留在 Gather 侧或单机 DF 路径——实现时须在测试中写清：何种 SQL 走分布式子集，何种回退单机）。
  - 不新增用户可见配置键。

### 3.2 验收标准（S1-E6）

- 通过 `execute_sql`（非手搓 dispatcher）在 2–3 个进程内计算节点 + 共享 `ObjectStore` 上跑通：过滤、聚合、`GROUP BY`、等值 `JOIN`；结果与单机基线逐行一致。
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
- **内容摘要**（沿用 `docs/design/phase1-batch2-slices.md` §3.2，不重复设计）：独立 `metadata` / `compute` 进程、`NodeInfo` 注册与租约、`FragmentDispatcher` 的 gRPC `SubmitFragment` / `CancelFragment` / `ReportStatus`；载荷优先复用 S1-E5 字节格式或在 E3 设计中迁移到 `prost`（须另批审批，不得在本批写入 `Cargo.toml`）。

### 4.2 S1-E4：跨节点数据面 Exchange（Arrow Flight）

- **前置**：S1-E3 合入，且 `arrow-flight = "=59.3.3"`（与 `arrow` 同版本）**经 Wei 审批**并过 `deny.toml`。
- **现在不开工**。

### 4.3 Issue #110（2PC）

- **严格排除**。`TxnManager::prepare` 继续保持 `Unsupported`。本批任何子切片不得实现多表 / 目录 2PC，不得以「会话接入」为名引入 prepare / commit 协调协议。

---

## 5. 待审批依赖表（均未批准，本批不使用）

| 所属子切片 | 候选 crate | 建议 pin 方向 | 许可证 | 备注与约束 |
| --- | --- | --- | --- | --- |
| **S1-E3**（继承 S1-C2） | `openraft`、`openraft-rt-tokio` | `=0.10.0` 或 `=0.10.2`（须对齐审批） | MIT OR Apache-2.0 | 仅限 `ferrolap-meta-raft` 内部使用 |
| **S1-E3**（继承 S1-C2） | `tonic`、`tonic-prost`、`prost` | `=0.14.11` / `=0.14.11` / `=0.14.6` | MIT / MIT / Apache-2.0 | Raft / KvApi / FragmentDispatcher gRPC |
| **S1-E4** | `arrow-flight` | `=59.3.3`（与 `arrow` 精确同版本） | Apache-2.0 | `deny.toml` 禁止 `arrow*` 多版本 |
| （对照 QE-1，**非本批**） | `datafusion-proto` | 未定 | Apache-2.0 | 本批用 `std` 二进制编解码替代；若未来采用须另批审批 |

S1-E5 / S1-E6 **零新依赖**，上表任一 crate 均不得在本批合入。

---

## 6. 推进顺序与并行排布

```text
立即并行开工（完全零新依赖，不依赖 S1-C2）：
  ├─ S1-E5（查询）：FragmentSpec / FragmentSpecDag 版本化二进制编解码（仅 std）
  └─ S1-E6（会话 + 查询）：execute_sql 接入 BoundScanPlan + ScanAssigner + InProcessDispatcher
      （只读 SQL 子集；单机退化；行存 SegmentBatchReader 注入）

S1-C2 合入之后：
  └─ S1-E3（元数据 + 查询）：多进程计算节点 + gRPC FragmentDispatcher

S1-E3 合入且 arrow-flight 审批通过之后：
  └─ S1-E4（查询）：Arrow Flight 推送式跨节点 Exchange
```

**建议立刻开工**：`S1-E5` 与 `S1-E6` 并行；若人力有限，优先 `S1-E6`（用户路径价值更高），`S1-E5` 紧随以降低 S1-E3 返工。

重申：**Issue #110（多表 / 目录 2PC）不在本批任何子切片中启动**；`TxnManager::prepare` 继续保持 `Unsupported`。

---

## 7. 开放问题

1. **分布式 SQL 子集边界**：E6 是「能映射到现有 `distributed/ops` 的查询走分布式，其余静默回退单机」，还是「不支持的算子显式报错」？建议：**默认可回退单机**，但对测试用的多节点引擎提供「强制分布式」调试断言，避免回退掩盖分配 bug。请架构师确认。
2. **E5 与未来 `prost` 的关系**：E5 字节格式是「E3 长期载荷」还是「过渡」？本文按过渡演练编写；若希望 E3 直接 `prost`，E5 仍有价值（字段冻结 + 无 Raft 环境下的互操作测试）。
3. **内部表时间旅行**不在本批；与 M9-3B 外部表时间旅行的语法一致性，跨里程碑时再对齐。
