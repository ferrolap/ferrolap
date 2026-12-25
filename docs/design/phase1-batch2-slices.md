---
title: 阶段 1 第二批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-17
---

# 阶段 1 第二批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-17
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `24e8dfa8bbef882724f0020ef4fa9695b1957f4d`（已合入 #193 S1-C1、#196 S1-A、#198 S1-B、#200 S1-AB）
> **范围**：定义阶段 1 第二批两个核心方向的可并行落地切片——**S1-D（行存 Compaction 与 GC）** 与 **S1-E（存算分离多计算节点与分布式调度）**，明确区分「零新依赖、不依赖 S1-C2 合入即可立即开工的子切片」与「依赖 S1-C2（`openraft`）合入后接续的子切片」。
> **硬约束**：
> - **严格排除 Issue #110（多表 / 目录 2PC）**，不排入本批，不实现 `TxnManager::prepare`。
> - 不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`。
> - 未来如需新增依赖 pin，仅在文末待审批表单独列出，不写死为已批准。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-D1 / S1-D2 行存 Compaction 与 GC | 已完成：#204（`e785c15`） |
> | S1-E1 / S1-E2 一致性哈希 `ScanAssigner` 与进程内分布式规划调度 | 已完成：#205（`753c37b`） |
> | S1-E3 跨进程多计算节点与控制面 `FragmentDispatcher` | 已完成：#247（`09d28a8`） |
> | S1-E4 跨节点 Arrow Flight 数据面 Exchange | 部分完成：阶段 A 已合入 #250（`3e3cdaa`）；阶段 B（接线到 `grpc_dispatcher.rs` 与 `ferrolap-server/src/cluster.rs`）尚未开始，`main` 上 `cluster.rs` 仍写入 `flight: String::new()` |
> | S1-C2（本批前置） | 已完成：#225（`f11b417`） |

---

## 1. 基线现状与并行总览

在基线 `24e8dfa8` 上已核实：

- **行存全链路已合入（#196 / #198 / #200）**：`ferrolap-storage-row` 已实现 `RowSegment`（`.row`）、`PkIndex`（`.pkidx`）、`PkIndexEntry`（`FLAG_LIVE = 1` / `FLAG_TOMBSTONE = 2`）、`merge_indexes`、`RowInsertUniqueCommitter`，并通过 `MultiFormat` 接入 `ferrolapd`。`ManifestKind::{RowSegment, PkIndex}`、`TxnKind::RowCompaction`、`ManifestOrigin::RowCompaction` 均已预留。
  - **缺口**：`ferrolap-storage-row` 尚无 compaction 入口；`ferrolap-session/src/compaction.rs` 的 `start_data_compaction_inner` 被 `ensure_phase0_write` 拦截且 `columnar_data_files` 只选 `ManifestKind::ColumnSegment`；`gc.rs` 按路径分类已将 `.row`/`.pkidx` 归入 `ObjectKind::Data` 且 `collect_live_set` 不区分 `ManifestKind`，但缺少行存专项 GC 与重启恢复验证。
- **节点注册与元数据脚手架已合入（#193）**：`ferrolap-catalog` 已有 `NodeRegistry<S>`（`n/node/{node_id}`、`NodeInfo`、`RoleSet`、`NodeState`、`list_active_compute_nodes`、`DEFAULT_NODE_LEASE_TTL = 10s`），`ferrolap-meta-raft` 已有命令/状态机脚手架与内存桩；`ferrolap-types` 已有 `BUCKET_SCHEME_V1`。
  - **缺口**：尚无 `ScanAssigner`、快照绑定 `BoundScanPlan`、`FragmentSpec` DAG 切分、分布式调度与跨节点 Exchange。

| 切片 | 主责角色 | 是否依赖 S1-C2 | 依赖 pin 要求 | 可否立即并行开工 |
| --- | --- | --- | --- | --- |
| **S1-D1**：行存多段合并、墓碑回收与 PkIndex 重建 | 存储引擎工程师 | 否 | **零新依赖** | **可立即开工** |
| **S1-D2**：行存 GC 端到端验证与重启恢复加固 | 存储引擎工程师 / 测试开发 | 否 | **零新依赖** | 可与 S1-D1 紧邻推进 |
| **S1-E1**：分桶路由与 `ScanAssigner` 一致性哈希 | 分布式元数据工程师 | 否 | **零新依赖** | **可立即开工** |
| **S1-E2**：快照绑定 `BoundScanPlan`、`FragmentSpec` DAG 与进程内多节点共享存储验证 | 查询引擎工程师 | 否 | **零新依赖** | **可立即开工** |
| **S1-E3**：跨进程多计算节点接入与控制面 `FragmentDispatcher`（gRPC） | 分布式元数据 + 查询引擎 | **是（依赖 S1-C2）** | 复用 S1-C2 待批 `openraft` + `tonic`/`prost` | 待 S1-C2 合入后接续 |
| **S1-E4**：跨节点数据面 Exchange（Arrow Flight 推送流控） | 查询引擎工程师 | **是（依赖 S1-E3）** | 需另批 `arrow-flight` | 待 S1-E3 与依赖审批后接续 |

---

## 2. S1-D：行存 Compaction 与 GC（完全零新依赖，立即开工）

S1-D 严格对齐 `docs/design/storage-layer.md` 的 HSAP-5 与 HSAP-9，不改动 `ferrolap-storage-columnar`，不新增外部依赖。

### 2.1 子切片 S1-D1：多段合并、墓碑回收与 PkIndex 重建

- **模块边界**：
  - `crates/ferrolap-storage-row/src/compaction.rs`（新增）：实现行存 Compaction 计划选择、多段归并、墓碑回收与 `PkIndex` base 重建。
  - **经 `TableHandle::compact_files` 接缝接入**：`ferrolap-session` 现有数据 Compaction 通过 `ferrolap-storage-api` 中 `TableHandle` trait 的 `compact_files` 方法（签名 `async fn compact_files(&self, txn: TxnId, head: &TableHead, selected: &[DataFileEntry], target_file_size: u64) -> Result<PendingCommit>`）调用具体格式实现。行存 Compaction 同样由 `ferrolap-storage-row` 的 `RowHandle` 实现 `TableHandle::compact_files`（该 trait 默认实现返回 `Unsupported`；`RowHandle` 当前未覆写），`ferrolap-session` 只经此 trait 接缝分发，**不直接依赖 `ferrolap-storage-row` crate**。
  - `crates/ferrolap-session/src/compaction.rs`：按 `TableMeta.orientation` 分发 Compaction——`Column` + `DupKeys` 继续走现有 size-tiered 列存路径；`Row` + `PrimaryKeys`/`UniqueKeys` 走新行存 Compaction 路径，解除此处对行存表的 `ensure_phase0_write` 拦截；`Hybrid` 或未支持组合继续返回 `Unsupported`。
  - **防重入**：复用现有 `compaction_inflight`（`ferrolap-session/src/lib.rs` 中类型为 `Arc<Mutex<HashMap<TableId, TxnId>>>`）及 `compaction.rs` 的 `peek_inflight` / `try_occupy` 守卫；同一表已有 Compaction 运行时（`peek_inflight` 返回 `Some`）不重复启动，手工 `_compact` / `ADMIN COMPACT TABLE` 与后台维护循环共用该防重入标记。
  - `crates/ferrolap-http/src/compact.rs`：无须改路由签名，`POST /api/{db}/{table}/_compact` 自动覆盖行存表，并与后台维护循环共用上述 `compaction_inflight` 防重入守卫。
- **合并与墓碑回收规则**：
  1. **分组约束**：严格按同一 `schema_version` 且不跨 `ManifestKind` 收集待合并范围（`RowSegment` 与 `PkIndex` 成对参与一次原子 `Replace`，绝不跨 kind 拼接单个 Manifest）。
  2. **触发条件**：当活跃 `RowSegment` 数量或 `PkIndex` 增量段数量达到阈值（使用模块内常量，不新增配置键），或手工调用 `_compact` / `ADMIN COMPACT TABLE` 且存在 ≥ 2 个行存段或含墓碑段时触发。
  3. **按主键归并与墓碑物理回收**：复用并扩展 `pk_index::merge_indexes`，按主键仅保留最新提交的一条记录。当本次合并为**全量归并**（覆盖当前 Snapshot 全部活跃行存段与全部 `PkIndex` base + delta）时，物理丢弃 `FLAG_TOMBSTONE` 墓碑条目及其对应死行，只把存活行按页（`DEFAULT_PAGE_ROWS = 8192`）写出新的不可变 `RowSegment`（`.row`）与单一新 `PkIndex` base（`.pkidx`）；若为部分归并，必须保留墓碑以遮蔽更旧段中的历史值。
  4. **墓碑物理回收的可见性边界与保护**：墓碑能否从新写出的文件中物理丢弃，只取决于**当前 Snapshot 的清单（manifest 级）**：全量归并把当前 Snapshot 引用的全部行存段合并为一个新 base 后，当前 Snapshot 内不再存在需要被墓碑遮蔽的更旧段，因此新文件可不含墓碑。旧 Snapshot 的可见性由其自身 Manifest 引用的旧 `.row` / `.pkidx` 决定，不读取新文件，因此新文件丢弃墓碑不会改变任何保留快照或活跃查询所见的数据。被替换的旧文件（含其中的墓碑）受 GC 保护：仍处于 `snapshot_retention` 保留期内的快照、`SnapshotPinRegistry` 固定（pin）的快照所引用的旧 `.row` / `.pkidx` 纳入活跃集合，新产生的孤儿文件在 `orphan_grace_period` 宽限期（含 `gc_clock_skew_margin`）内不删除；在任一保留快照、活跃 pin 或宽限期仍需要这些旧文件之前，不得物理删除它们，从而保证保留快照仍能看到删除前的历史值。
  5. **原子提交与冲突处理**：登记 `TxnKind::RowCompaction`，先将新 `.row`、新 `.pkidx` 与新 Manifest（`ManifestOrigin::RowCompaction`）写完落盘，再通过 `CommitOp::Replace` 原子推进 `t/head/{table_id}`（同步更新 `TableSummary`：`num_rows` 为可见存活行数、不含墓碑；`bytes` 与 `num_files` 计入可达 `.row` + `.pkidx`）。若期间并发 `INSERT`/`UPSERT`/`DELETE` 导致表头 CAS 冲突，放弃本次提交并中止事务，未发布的新文件留给 GC 回收，绝不阻断在线写入。

### 2.2 子切片 S1-D2：行存 GC 端到端验证与重启恢复

- **模块边界**：`crates/ferrolap-storage-api/src/gc.rs`（验证并修补边界细节，不改变通用 GC 算法）、`crates/ferrolap-storage-row` 与 `crates/ferrolap-server/tests/`。
- **验证与加固内容**：
  1. 确认 `gc.rs` 的 `collect_live_set` 将当前及保留快照中 `ManifestKind::RowSegment` 与 `ManifestKind::PkIndex` 引用的全部 `.row` / `.pkidx` 纳入活跃集合；已被 Compaction 替换且超出保留快照、无活跃 pin 且超过 UUIDv7 宽限期的旧 `.row` / `.pkidx` 正确删除。
  2. 验证 Compaction 中途写盘失败、表头 CAS 冲突放弃后产生的孤儿 `.row` / `.pkidx` 在宽限期后被 GC 回收。
  3. 覆盖 `ferrolapd` 重启恢复：多轮 `INSERT` → `UPDATE` → `DELETE` → `_compact` → 进程重启 → GC → `SELECT`（全表扫 + 主键点查）结果完全一致，且旧墓碑已回收不残留。

### 2.3 验收标准（S1-D）

- 多轮混合 `INSERT` / `UPSERT` / `UPDATE` / `DELETE` 后触发行存 Compaction：合并后 `RowSegment` 与 `PkIndex` 均收敛为单个最新文件，删除键在点查与全表扫中均不可见，`TableSummary.num_rows` 等于实际存活行数。
- 并发在线写入与行存 Compaction 交错执行：无脏读、无丢失更新；CAS 冲突时在线写入不受影响，废弃产物由 GC 回收。
- 经重启与 GC 后，当前快照全部 `.row` / `.pkidx` 完好可读，不可达旧段与孤儿文件按宽限期清理干净。
- 零新依赖，列存 Compaction 与现有测试零回归。

---

## 3. S1-E：存算分离多计算节点与分布式调度

严格遵循 `docs/design/metadata.md` §5–§6 与 `docs/design/query-engine.md` §7 的冻结边界：**规划期在元数据节点一次性完成快照绑定（QE-12），计算节点执行期不访问 `MetaStore`**。本方向按对 S1-C2 的依赖拆为前后两组共 4 个子切片。

### 3.1 不依赖 S1-C2 合入即可立即开工的子切片（零新依赖）

#### 子切片 S1-E1：分桶路由与 `ScanAssigner` 一致性哈希

- **模块边界**：`ScanAssigner` 固定落在 `crates/ferrolap-query/src/distributed/`（新增模块），**不放入 `crates/ferrolap-catalog`**，以保持 `ferrolap-catalog` 不依赖 `ferrolap-storage-api` 的架构约束（`ferrolap-query` 已依赖 `ferrolap-catalog`，可直接读取 `NodeRegistry`）；待 S1-E3 时再视需要独立为预留的 `ferrolap-exec`。消费 `#193` 已合入的 `NodeRegistry::list_active_compute_nodes()` 与 `ferrolap-types` 的 `BUCKET_SCHEME_V1`。
- **核心设计**：
  - 定义 `BucketKey { table_id, partition_id, bucket_id }` 与 `ScanAssigner` trait：
    - 输入：活跃计算节点列表（仅 `NodeState::Active` 且 `roles.compute == true`）与待扫描的 `BucketKey` / 文件列表。
    - 分配策略（对齐 `metadata.md §5.2 MD11`）：按 `(table_id, partition_id, bucket_id)` 做确定性一致性哈希映射到主计算节点，同时为每个分片生成有序备选节点列表用于 file stealing（当主节点负载高或临时不可达时切换）。
    - 单机退化：仅存在 1 个本机计算节点时恒分配到本节点，但逻辑上仍统一经 `ScanAssigner` 产出分配结果，保证单机与集群走同一套规划代码。
  - **验收标准（S1-E1）**：
    - 相同活跃节点集合与 `BucketKey` 多次分配结果 100% 确定；节点增删时仅迁移受影响分片，未受影响分片保持原主节点（最小迁移率单测）。
    - `Draining` / `Decommissioned` / 租约过期节点不会获得新分片；零活跃计算节点时返回明确不可用错误。
    - 仅依赖 `MemMetaStore` / `ferrolap-meta-local` 即可完成全套单测，零新依赖。

#### 子切片 S1-E2：快照绑定 `BoundScanPlan`、`FragmentSpec` DAG 与进程内多计算节点验证

- **模块边界**：`crates/ferrolap-query/src/distributed/` 与 `crates/ferrolap-session`，复用 `ferrolap-storage-api::StorageBackend`（`Local` 共享目录 / `S3` MinIO）。
- **核心设计**：
  - **快照绑定（QE-12）**：定义分布式规划期类型 `BoundScanPlan`（位于 `ferrolap-query/src/distributed/`），记录绑定的 `Snapshot`、`schema_version` 与按 `bucket_id` 分组的文件清单；它**包装/引用**既有 `ferrolap-storage-api::ScanPlan` 的裁剪结果（`file_groups`、`pruning` 等），不与之重名，也不修改 `ScanPlan` 定义。元数据节点在规划阶段读取目标表最新 `Snapshot`、`schema_version` 与裁剪后的文件清单（按 `bucket_id` 分组）生成 `BoundScanPlan`，再序列化为自包含的 `ScanAssignment` 与 `FragmentSpec`（含 `query_id`、`fragment_id`、`instance_id`、输入文件列表、输出目标、投影与过滤条件）。计算节点执行 `FragmentSpec` 时**只读对象存储与本地只读句柄，零 `MetaStore` 调用**。
  - **Fragment DAG 切分与进程内调度**：
    - 在 `Exchange` 边界（第一批先覆盖两类必需形态：按 `BUCKET_SCHEME_V1` 分发扫描的并发 leaf fragment + 汇聚到 coordinator 的 `Gather` root fragment，以及同构哈希分桶 `HashPartition` 内存 Shuffle）将计划切分为 `FragmentSpec` DAG。
    - 定义 `FragmentDispatcher` trait 与 `ExchangeTransport` trait，本切片提供零新依赖的 `InProcessDispatcher` 与 `LocalChannelExchange`（基于已有 `tokio::sync::mpsc` 通道与有界缓冲反压）。
  - **对象存储共享数据下的多计算节点读写验证**：
    - 在集成测试中，在同一进程内启动 1 个元数据节点实例 + 2–3 个独立 `ComputeNode` 执行实例，共享同一 `StorageBackend`（本地共享目录或 MinIO S3）与同一 `MetaStore`：
      - 读路径：验证不同计算节点按 `ScanAssigner` 分别扫描各自分桶的 Parquet / RowSegment，通过 `Gather` / `HashPartition` 产出与单机执行完全一致的查询结果。
      - 写路径：验证计算节点将新 Segment 与 Manifest 写入共享对象存储后，交由元数据节点统一完成 `t/head/{table_id}` 表头 CAS 提交（不走 2PC，严格排除 #110），提交后其他计算节点按新快照立即可见。
- **验收标准（S1-E2）**：
  - 2–3 个进程内独立计算节点共享同一 `StorageBackend`（含列存与行存表）执行聚合、过滤、`GROUP BY`、`JOIN` 查询，结果与单机模式逐行一致。
  - 测试断言计算节点执行路径零 `MetaStore` 调用（通过无 `MetaStore` 句柄的独立计算执行器类型保证）。
  - 任一 Fragment 执行失败或上层取消时，其余并发 Fragment 及时取消并释放内存，不泄漏任务。
  - 零新依赖，不依赖 S1-C2 合入。

---

### 3.2 依赖 S1-C2（`openraft`）合入后接续的子切片

#### 子切片 S1-E3：跨进程多计算节点接入与控制面 `FragmentDispatcher`（gRPC）

- **前置依赖**：必须等待 **S1-C2**（`ferrolap-meta-raft` 落地 `openraft` + `tonic`/`prost` 集群 `MetaStore`）合入 `main`。
- **范围与边界**：
  - 启用 `roles = ["metadata"]` / `roles = ["compute"]` 独立进程启动模式：计算节点启动后通过 `MetaClient` 向 Raft 元数据集群注册 `NodeInfo`（`n/node/{id}`）并维护心跳租约，本地自检（对象存储可读写）通过后转为 `Active`。
  - 复用 S1-C2 引入的 `tonic` / `prost`，实现 `FragmentDispatcher` 的 gRPC 远程实现（`SubmitFragment`、`CancelFragment`、`ReportStatus`），替换进程内桩用于跨节点控制面下发。
  - 第一阶段跨节点小结果汇聚可先经控制面流或对象存储/预留接口，待 S1-E4 切换为 Arrow Flight 数据面。
- **验收标准（S1-E3）**：
  - 本地回环启动 3 元数据节点（openraft）+ 2 独立计算节点进程，共享同一 MinIO/本地共享对象存储；关闭 1 个计算节点后，租约到期自动摘除，后续查询由 `ScanAssigner` 重分配到存活计算节点并成功返回。

#### 子切片 S1-E4：跨节点数据面 Exchange（Arrow Flight 推送流控）

- **前置依赖**：依赖 **S1-E3** 合入，且 `arrow-flight` 依赖审批通过。
- **范围与边界**：
  - 实现 `ExchangeTransport` 的 Arrow Flight 推送式传输（信用流控 + 背压），对齐 `metadata.md §6.4` 与 `query-engine.md §7`（`ExchangeExec`），支撑跨节点大表 `JOIN` / `GROUP BY` Shuffle。
- **验收标准（S1-E4）**：
  - 多计算节点跨网络执行 `HashPartition` Shuffle（含反压与取消传播），结果与单机一致，无 OOM 或背压死锁。

---

## 4. 待审批依赖清单（均未批准，本批零改动）

**S1-D1、S1-D2、S1-E1、S1-E2 全部零新依赖**，可立即并行开发并合入，不改动 `Cargo.toml`、`Cargo.lock`、`deny.toml`。

仅后续 **S1-E3** 与 **S1-E4** 涉及外部依赖，以下列出待 Wei 审批清单（均未批准，不得在审批前写入 `Cargo.toml` / `Cargo.lock`）：

| 所属子切片 | 候选 crate | 建议 pin 方向 | 许可证 | 备注与约束 |
| --- | --- | --- | --- | --- |
| **S1-E3**（继承 S1-C2） | `openraft`、`openraft-rt-tokio` | `=0.10.0` 或 `=0.10.2`（须对齐审批） | MIT OR Apache-2.0 | `Cargo.toml` 当前预留 `openraft = "=0.10.0"`，未进 `Cargo.lock`；仅限 `ferrolap-meta-raft` 内部使用 |
| **S1-E3**（继承 S1-C2） | `tonic`、`tonic-prost`、`prost` | `=0.14.11` / `=0.14.11` / `=0.14.6` | MIT / MIT / Apache-2.0 | 用于 `RaftService`、`KvApi` 及控制面 `FragmentDispatcher` gRPC |
| **S1-E4**（后续数据面） | `arrow-flight` | `=59.3.3`（须与 `arrow` 精确同版本） | Apache-2.0 | 严禁与 `arrow = "=59.3.3"` 产生多版本冲突（`deny.toml` 禁止 `arrow*` 多版本） |

---

## 5. 推进顺序与并行排布

```text
立即并行开工（完全零新依赖，互不阻塞）：
  ├─ S1-D1 + S1-D2（存储）：ferrolap-storage-row Compaction（多段合并/墓碑回收/PkIndex 重建）+ 行存 GC 与重启恢复
  ├─ S1-E1（查询）：分桶路由与 ScanAssigner 一致性哈希（消费 #193 NodeRegistry）
  └─ S1-E2（查询）：快照绑定 BoundScanPlan + FragmentSpec DAG + 进程内多计算节点共享对象存储读写验证

S1-C2（openraft + tonic/prost 审批通过并合入）之后：
  └─ S1-E3（元数据 + 查询）：多进程计算节点接入 + gRPC FragmentDispatcher 控制面

S1-E3 合入且 arrow-flight 审批通过之后：
  └─ S1-E4（查询）：Arrow Flight 推送式跨节点 Exchange Shuffle
```

重申：**Issue #110（多表 / 目录 2PC）不在本批任何子切片中启动**；`TxnManager::prepare` 继续保持 `Unsupported`。
