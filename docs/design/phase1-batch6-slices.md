---
title: 阶段 1 第六批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase1
last_updated: 2026-12-19
---

# 阶段 1 第六批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-19
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：设计分支基于 `origin/main` 提交 `35b8d6b4a0270481d65750cbadad9035f5ff9570`（第四批已全部合入：#218 M9-4B、#220 S1-F1、#222 S1-L1、#223 S1-F2、#224 M9-4A、#225 S1-C2 含 `openraft`/`tonic`/`prost` 与 `hyper = "=1.13.1"`、#228 M9-4B 后续修复；第五批中 #227 M9-5C 已合入）；评审修订时状态已核对到 `origin/main` `12a5ff71c08e292c0829cf832e94b38112fe9896`，其中已合入 #229 S1-E7（`bed0bbe`）与 #230 M9-5A（`12a5ff7`）。第五批中 M9-5A、M9-5C、S1-E7 已合入 `main`；M9-5B 与 S1-L2 尚未合入 `main`。
> **范围**：对照 `docs/design/phase1-batch5-slices.md` §5 暂缓项与真实代码（设计基线 `35b8d6b`，评审修订时复核到 `12a5ff7`），为当前空闲的**存储引擎工程师、分布式元数据工程师、数据接入工程师**以及收尾后的**查询引擎工程师**，切出前置条件已满足、零新增第三方 crate 的第六批并行切片。
> **硬约束**：严格排除 Issue #110（多表 / 目录 2PC，`TxnManager::prepare` 保持 `Unsupported`）；不涉及 DphypJoinReorder；不新增配置键（优先内部常量）；严禁引入未批准的外部 crate；严格遵守 `scripts/check-deps.sh` 的 crate 依赖方向约束（`ferrolap-query`、`ferrolap-session`、`ferrolap-storage-api` 不得依赖具体存储或元数据实现 crate）。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-F3 行存扫描主键谓词裁剪、分桶裁剪与 `LIMIT` 早停 | 已完成：#237（`b1f7fa6`） |
> | S1-E3 跨进程多计算节点与 gRPC 控制面 | 已完成：#247（`09d28a8`） |
> | S1-L3 `FILES()` CSV 方言选项 | 已完成：#246（`f65706c`） |
> | S1-E8 主键 / 唯一键行表接入分布式查询路径 | 已完成：#239（`ca408bb`） |
> | 部分列 `UPDATE`（§6 写明另行裁定是否纳入阶段 1） | 待 Wei 决定（第九批 §10 W-5） |

---

## 1. 基线现状与前置条件核对

在设计基线 `35b8d6b` 上逐项核对 `phase1-batch5-slices.md` §5 暂缓项的代码现状，并在 `12a5ff7` 上复核（行号均以 `12a5ff7` 为准）：

| 项（出处） | `35b8d6b` / `12a5ff7` 代码现状 | 本批是否纳入 | 依据 |
| --- | --- | --- | --- |
| **行存扫描按谓词裁剪段 / 页**（batch5 §5） | `RowReader::plan`（`crates/ferrolap-storage-row/src/handle.rs:204`）对全部 `req.predicates` 返回 `PushdownKind::Unsupported` 且不做裁剪；`RowReader::scan`（`:247`）忽略 `req.predicates` 与 `req.limit`，全量遍历 `PkIndex` 并加载每一行所在页 | **纳入（S1-F3）** | 前置 S1-F1（#220）与 S1-F2（#223）均已合入；存储引擎工程师当前空闲；零新依赖 |
| **S1-E3 跨进程多计算节点与 gRPC 控制面**（batch5 §5） | S1-C2（#225）已合入：`ferrolap-meta-raft` 已提供 `MetaNode`、`MetaClient`（实现 `MetaStore`，`client.rs:157`）与手写 `tonic`/`prost` RPC（`grpc/messages.rs`）；`openraft` / `tonic` / `prost` 已在 `Cargo.lock` 中；`ferrolap-server` 尚未接入 `ferrolap-meta-raft`，`FragmentDispatcher` 仅有进程内实现（`dispatcher.rs`） | **纳入（S1-E3）** | 前置 S1-C2（#225）已合入；分布式元数据工程师当前空闲；零新增第三方 crate |
| **`FILES()` CSV 方言选项对齐与流式解码复用**（新核查缺口） | `crates/ferrolap-query/src/files.rs:19-20` 明确注明 CSV 仍单独用 `arrow-csv` 未复用 `ferrolap-load`，且 `path_and_format`（`:425-443`）仅支持 `column_separator`，不支持 `skip_header` / `enclose` / `escape`；而 `ferrolap-load/src/csv.rs` 与 `options.rs` 已有完整 `CsvDialect` | **纳入（S1-L3）** | 零新依赖；复用既有 `ferrolap-load` 依赖边；严格遵守 `data-ingestion.md` D5/D13 不另发明 HTTP header |
| **主键行表进入分布式执行路径**（batch5 §5） | `distributed_sql.rs:246` 调用 `plan_needs_pk_visibility`（`:1034`，其内部 `:1042-1043` 判断主键 / 唯一键且快照含 `PkIndex`），将这类主键 / 唯一键行表整体回退单机；S1-E7（#229）已合入，显式列投影可用；`s1e6_session_rowsegment.rs:79` 的测试读取器直接 `read_all_pages()` 未过滤墓碑；S1-F2（#223）已为 RowSegment 按 `BUCKET_SCHEME_V1` 分桶 | **纳入（S1-E8）** | 前置 S1-F2（#223）与 S1-E7（#229）均已合入；直接基于含 #229 的 `main` 开发；通过 trait 抽象 + `ferrolap-server` 注入实现可见性扫描，不违反 `scripts/check-deps.sh` 依赖方向；零新依赖 |
| **S1-E4 跨节点 Arrow Flight Exchange** | 依赖 S1-E3 与 `arrow-flight` | 不纳入，暂缓 | 等 S1-E3 合入且 `arrow-flight = "=59.3.3"` 获批 |
| **Stream Load `columns` 表达式与 `where`** | `ferrolap-load/Cargo.toml` 未依赖 `datafusion` | 不纳入，暂缓 | 需清单变更审批 |
| **`FILES()` 读 S3、Routine Load** | `aes-gcm`、`rdkafka` 均未批准 | 不纳入，暂缓 | 分别等待 `aes-gcm` + Secret 方案、`rdkafka` 审批 |
| **Stream Load 2PC、`UPDATE` 部分列更新 / 表达式赋值、行存部分 Compaction / 统计 / 二级索引** | 依赖 `TxnManager::prepare` 或需另行裁定阶段范围 | 不纳入，暂缓 | 见 §6 |
| **Issue #110（多表 / 目录 2PC）、DphypJoinReorder** | 严格排除 | 永久排除 | — |

---

## 2. 子切片 S1-F3：行存扫描主键谓词裁剪、分桶裁剪与 `LIMIT` 早停

- **负责角色**：存储引擎工程师（主责，当前空闲，可立即开工）。

### 2.1 模块边界与范围

- **主责模块**：
  - `crates/ferrolap-storage-row/src/handle.rs`（`RowReader::plan`、`RowReader::scan`、`scan_snapshot`）；
  - `crates/ferrolap-storage-row/src/prune.rs`（新增：从 `ScanPredicate` 提取主键 memcomparable 边界与 `Hash` 分桶目标集合）；
  - `crates/ferrolap-storage-row/src/` 单元测试与集成测试（补充页读取计数断言）。
- **范围**：
  1. **主键谓词裁剪（`PkIndex` 层）**：
     - 对单列主键或复合主键的**连续前缀列**，支持 `ScanPredicate` 中的 `Eq`、`In`、`Lt`、`Le`、`Gt`、`Ge`（复合主键只在前面所有前缀列均给出 `Eq` 常量时，才对紧随其后的一列提取范围边界）。
     - 复用 `keys.rs:14` 的 `pk_converter`（Arrow `RowConverter`）将谓词常量编码为 memcomparable 字节边界，在 `scan_snapshot` 调用 `cache.load_page` **之前**对按主键有序的 `live` 键列表做二分裁剪，仅加载命中键所在的 RowSegment 页。
     - 遇到非前缀列、不支持的操作符、NULL 比较或类型不匹配时保守保留，不漏行。
  2. **分桶裁剪（落点为实际执行读取的 `scan_snapshot`，`plan` 与之共享同一裁剪函数）**：
     - 当表分布为 `Hash { columns, buckets }` 且 `req.predicates` 对全部分桶列给出 `Eq`（或有限 `In` 集合）常量时，复用 `ferrolap_types::bucket_hash`（`BUCKET_SCHEME_V1`）计算目标 `bucket_id` 集合。
     - **存量 `bucket_id = 0` 兼容保护**：S1-F2 之前写入的存量 RowSegment 统一记录 `bucket_id = 0`（`crates/ferrolap-storage-row/src/lib.rs:13`），而 `bucket_id > 0` 的段必然是按 `BUCKET_SCHEME_V1` 写入的。因此分桶裁剪仅跳过 `bucket_id > 0` 且不在目标集合中的段，**永远保留 `bucket_id == 0` 的段**（其内部行交由 `PkIndex` 裁剪与上层过滤），确保存量数据零漏读。
     - **调用关系**：单机行存扫描经 `SnapshotPartition::execute`（`crates/ferrolap-query/src/catalog.rs:720-724`）直接调用 `reader.scan(req)`，`scan`（`handle.rs:247`）再调用 `scan_snapshot`（`handle.rs:297`）；`reader.plan(&request)`（`catalog.rs:650-654`）的结果只用于 `EXPLAIN` 的裁剪计数与 `pushdown` 展示，`ScanPlan.file_groups` 不参与行存读取。`ScanRequest.buckets`（`ferrolap-storage-api/src/predicate.rs:151-152`）在 `catalog.rs:647` 固定为 `None`，本切片不依赖该字段，仍从 `req.predicates` 推导目标 bucket 集合。
     - **执行落点**：`scan` 把 `req.predicates` 传入 `scan_snapshot`；`scan_snapshot` 用共享裁剪函数计算目标 bucket 集合，由 live 键指向的 `file_id` 经 manifest 中 RowSegment 条目找到所属段的 `bucket_id`，跳过 `bucket_id > 0` 且不在目标集合中的段所对应的 live 行，不加载这些段的页（这些行的分布列值必不等于谓词常量，上层 `FilterExec` 仍兜底）。分桶裁剪与主键谓词裁剪在加载页之前叠加。
     - **`plan` 一致性**：`RowReader::plan` 用同一共享裁剪函数过滤 `file_groups`，并在 `PruningMetrics` 中如实记录 `files_before` / `files_after` 与 `bytes_before` / `bytes_after`，保证 `EXPLAIN` 显示的裁剪结果与实际读取的段集合一致。
  3. **`PushdownKind` 准确回报**：
     - 仅当某条谓词被单列主键的精确范围 / 等值条件完全吸收时，`plan()` 返回 `PushdownKind::Inexact`（保守起见继续保留上层 `FilterExec` 兜底，避免复合谓词或边界精度产生语义分叉；扫描层自身已完成页跳过）。
  4. **`LIMIT` 早停**：
     - 仅当 `req.predicates.is_empty()` 且 `req.limit = Some(n)` 时，`scan_snapshot` 最多物化前 `n` 条 live 行即停止调用 `cache.load_page`；当 `req.predicates` 非空时不在扫描层按 `limit` 提前截断，防止上层残余过滤后行数不足。
     - 该条件依赖既有传参规则：`catalog.rs:636-641` 由可转换的 `filters` 生成 `predicates`，不能转换的过滤条件会被丢弃，但 `limit` 只在 `filters.is_empty()` 时传入（`scan_limit = limit.filter(|_| filters.is_empty())`），因此 `req.limit = Some(n)` 已隐含没有残余过滤。本切片不改变这一传参规则。
- **非目标**：
  - 不改动 RowSegment / PkIndex 文件格式，不改动写入与 Compaction 路径（`writer.rs` / `compaction.rs`）。
  - 不在本切片为 RowSegment 新增非主键列级 min/max 统计。
  - 不新增配置键。

### 2.2 依赖与并行关系

- 前置 S1-F1（#220）与 S1-F2（#223）均已合入 `main`。
- 与第五批已合入的 M9-5A（#230）、S1-E7（#229）、尚未合入的 M9-5B、S1-L2 及本批其他切片（S1-E3、S1-L3、M9-6A、M9-6B）**零文件交集**；与本批 S1-E8 在 `ferrolap-storage-row/src/handle.rs` 有轻度触点（见 §5.2）。

### 2.3 零新依赖

是。不改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`。

### 2.4 验收标准（S1-F3）

- **主键范围裁剪与页跳过**：构造跨多个页与多个段的主键行表（如 2 万行以上），执行 `WHERE pk = X`、`WHERE pk >= A AND pk <= B`、`WHERE pk IN (a, b)`，通过 `RowServingCache` 统计或读取计数验证未命中页不被加载，结果与全扫描逐行一致（含存在墓碑与覆盖更新的场景）。
- **复合主键前缀裁剪**：复合主键 `(k1, k2)`，验证 `WHERE k1 = 1 AND k2 >= 10` 跳过不命中页；仅 `WHERE k2 = 10` 时保守回退全量 `PkIndex` 扫描，结果正确。
- **分桶裁剪实际生效**：`Hash` 分桶表（多个 bucket，每个 bucket 至少一个段）执行分桶列等值查询，通过页读取计数或段读取计数验证非目标 bucket 的段（`bucket_id > 0`）确实未被加载，跳过段数与 `RowReader::plan` 的 `files_before - files_after` 一致；同一查询的 `EXPLAIN` 裁剪计数与实际读取一致；查询结果与全扫描逐行一致（含墓碑与覆盖更新）。
- **分桶裁剪与存量兼容**：混有 `bucket_id = 0` 存量段、S1-F2 之后写入的新第 0 桶段与其他 bucket 段时，`bucket_id = 0` 段不被误剪，查询结果完整无漏行。
- **`LIMIT` 早停**：无 `WHERE` 条件的 `SELECT * FROM pk_t LIMIT 3` 只加载覆盖前 3 条 live 行所需的页；带非主键 `WHERE` 条件的 `SELECT * FROM pk_t WHERE val = 99 LIMIT 3` 不提前截断，返回完整匹配行（最多 3 行）。
- 既有 `ferrolap-storage-row` 与 `s1l1` / `s1f1` / `s1f2` 测试零回归。

---

## 3. 子切片 S1-E3：跨进程多计算节点接入与 gRPC 控制面 `FragmentDispatcher`

- **负责角色**：分布式元数据工程师（主责，当前空闲，可立即开工）；查询引擎工程师评审 `FragmentDispatcher` 控制面接口与错误映射。

### 3.1 模块边界与范围

- **主责模块**：
  - `crates/ferrolap-meta-raft/`（补齐 Raft 集群下租约过期后的 `NodeRegistry` 可见性验证，确保计算节点进程退出后在租约 TTL 内自动从活跃节点列表消失）；
  - `crates/ferrolap-query/src/distributed/grpc_dispatcher.rs`（新增：手写 `tonic`/`prost` 的 `FragmentControlService` 服务端与 `GrpcFragmentDispatcher` 客户端，实现 `FragmentDispatcher` trait 的 `SubmitFragment` / `CancelFragment` / `ReportStatus`）；
  - `crates/ferrolap-query/src/distributed/mod.rs`（导出新控制面类型）；
  - `crates/ferrolap-server/src/`（新增内部多进程编排启动入口：支持以 `RoleSet::metadata_only()` 与 `RoleSet::compute_only()` 启动独立进程；计算节点通过 `MetaClient` 向 Raft 元数据集群注册 `NodeInfo` 并维护心跳租约，本地自检共享对象存储可读写后置为 `Active`；查询入口在启用多节点编排时按 `NodeRegistry` 活跃计算节点集合分发）。
- **范围**：
  1. **控制面 gRPC 协议与载荷格式（落实 batch3 §4.1 裁定）**：
     - 沿用 `ferrolap-meta-raft/src/grpc/messages.rs` 的无 `build.rs` / 无 `protoc` 风格，手写最小 `prost::Message` 信封（`BytesMsg { payload: Vec<u8> }`）与 `tonic` 服务定义，支持三个 RPC：`SubmitFragment`、`CancelFragment`、`ReportStatus`。
     - Fragment 载荷**直接沿用 S1-E5 的版本化二进制编码**（`crates/ferrolap-query/src/distributed/codec.rs`，`format_version = 1`），不重写为 `prost` 结构，避免双份编解码分叉与构建期依赖。
     - 在 S1-E4（Arrow Flight 数据面）合入前，跨进程小结果汇聚通过控制面响应携带 Arrow IPC 序列化批次；单次响应字节上限由内部常量 `MAX_CONTROL_RESULT_BYTES = 16 * 1024 * 1024`（16 MiB）约束，超限时明确返回 `ErrorKind::ResourceExhausted`（不静默截断，不引入 `arrow-flight`）。
     - **传输层消息上限（显式设置）**：`tonic 0.14.11` 默认解码上限为 4 MiB。`ferrolap-meta-raft` 现有手写服务在服务端与客户端显式调用 `.max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE)`（`grpc/kv_svc.rs:577`、`:583`、`:839`，`grpc/raft_svc.rs:66`、`:181`、`:189`），该常量为 8 MiB（`chunk.rs:16`）。控制面沿用这一显式设置做法，但 8 MiB 容不下 16 MiB 结果，因此**不与元数据 RPC 的 8 MiB 对齐**，而是为控制面单独定义内部常量 `MAX_CONTROL_MESSAGE_BYTES = 20 * 1024 * 1024`（20 MiB，覆盖 16 MiB 载荷加 `BytesMsg` 信封与长度前缀开销）。
     - `FragmentControlService` 服务端与 `GrpcFragmentDispatcher` 客户端都显式设置 `max_decoding_message_size(MAX_CONTROL_MESSAGE_BYTES)` 与 `max_encoding_message_size(MAX_CONTROL_MESSAGE_BYTES)`，请求与响应两个方向均生效，不依赖 `tonic` 默认值。
     - 结果大小是否超过 `MAX_CONTROL_RESULT_BYTES` 由应用层在编码响应前判定：不超过时（含 4–16 MiB 之间）正常返回；超过时返回 `ResourceExhausted`，不交给传输层拒绝。`SubmitFragment` 请求编码后超过 `MAX_CONTROL_MESSAGE_BYTES` 时，由客户端在发送前判定并返回 `ResourceExhausted`。
     - `CancelFragment` 触发目标计算节点对应 `CancellationToken`，传播取消并在 `ReportStatus` 中体现 `Cancelled`。
     - **RPC 与 trait 的对应关系**：现有 `FragmentDispatcher` trait 只有 `exec` 与 `cancel`（`dispatcher.rs:131-142`）。`GrpcFragmentDispatcher::exec` 对每个分配的实例调用 `SubmitFragment`，由计算节点同步执行并在响应中返回状态与 Arrow IPC 结果批次（小结果汇聚）；`ReportStatus` 供调度端在需要时轮询在途实例状态（例如长任务的进度与取消确认），不要求计算节点主动上报；`cancel` 对相关计算节点调用 `CancelFragment`。
  2. **跨进程节点注册、自检与租约摘除**：
     - 计算节点进程启动时先检查共享 `ObjectStore` 可读写（写入并清理探测对象或列举根目录），通过后经 `MetaClient` + `NodeRegistry` 注册 `NodeInfo`（`Joining -> Active`，填写控制面 `addrs.rpc`），并启动后台租约续期循环（续期间隔 = `TTL / 3`）。
     - 节点正常退出时主动 `lease_revoke`；异常终止（kill）时等待租约到期，`n/node/{id}` 在读取时自动失效（不可见；现有实现按租约到期判断可见性，见 `ferrolap-meta-local/src/leases.rs:49-58`，物理清理由后续清理完成），后续查询经 `ScanAssigner` 自动重分配到存活计算节点。
  3. **按 `NodeRegistry` 启用分布式路径与单机默认保护**：
     - 单机默认 `ferrolapd --config` 路径保持不变（继续使用 `RedbMetaStore` + 单机 `DataFusionExecutor`），**不新增用户可见配置键**。
     - 在多进程编排模式（`ferrolap-server` 内部入口 / 集成测试）中，调度层读取 `NodeRegistry` 活跃计算节点集合，通过 `GrpcFragmentDispatcher` 下发 Fragment；当活跃计算节点集合为空时沿用既有规则静默回退单机并记录路径计数器。
- **非目标**：
  - 不实现跨节点 Arrow Flight Shuffle（归属 S1-E4，待 `arrow-flight` 获批）。
  - 不引入 `protoc` / `tonic-build` 或任何新第三方 crate。
  - 不实现多表 / 目录 2PC（严格排除 #110）。

### 3.2 依赖与清单边界说明

- **零新增第三方 crate**：`openraft = "=0.10.2"`、`openraft-rt-tokio = "=0.10.2"`、`tonic = "=0.14.11"`、`tonic-prost = "=0.14.11"`、`prost = "=0.14.6"` 与 `hyper = "=1.13.1"` 已全部随 #225 合入 `Cargo.toml` 与 `Cargo.lock`。本切片**不改动根 `Cargo.toml` 的 `[workspace.dependencies]`，不改动 `deny.toml`，不向 `Cargo.lock` 引入任何新外部包**。
- **工作区内部清单边**：实现跨进程接线需要在 crate 级清单增加两处工作区内部引用——`crates/ferrolap-query/Cargo.toml` 引用已在 `Cargo.lock` 中的 `tonic` / `tonic-prost` / `prost`，以及 `crates/ferrolap-server/Cargo.toml` 引用工作区内部 crate `ferrolap-meta-raft`。两处均通过 `scripts/check-deps.sh` 检查（`ferrolap-query` 仍不依赖 `ferrolap-meta-raft`、`ferrolap-meta-local`、`redb` 或任何具体存储格式 crate）。
- **与第五批的触点**：不改动 `crates/ferrolap-session/src/distributed_sql.rs`。S1-E7（#229）已合入 `main`，改动了 `distributed_sql.rs` 与 `s1e6_session_distributed_tests.rs`；S1-E3 直接基于含 #229 的 `main` 开发。与尚未合入的 M9-5B、S1-L2 零文件交集。

### 3.3 验收标准（S1-E3）

- **3 元数据节点 + 2 独立计算节点回环端到端**：本地回环启动 3 节点 `ferrolap-meta-raft` 集群与 2 个独立计算节点，共享同一本地目录对象存储；验证两个计算节点完成注册并转为 `Active`，执行分布式 SQL 查询（`SELECT` / `WHERE` / `GROUP BY`）结果与单机逐行一致。
- **节点故障自动摘除与重分配**：终止其中 1 个计算节点后，在租约 TTL 到期窗口内验证其 `NodeInfo` 从 `NodeRegistry` 自动移除；后续查询由 `ScanAssigner` 重分配至存活计算节点并成功返回，不报 `ResourceExhausted`。
- **取消与超限错误处理**：`CancelFragment` 能中止在途慢任务并返回 `ErrorKind::Cancelled`；单次结果在 4 MiB 到 16 MiB 之间（超过 `tonic` 默认 4 MiB 解码上限、不超过 `MAX_CONTROL_RESULT_BYTES`）可正常返回且结果与单机一致；单次结果超过 `MAX_CONTROL_RESULT_BYTES` 返回明确 `ErrorKind::ResourceExhausted`（由应用层判定，不是传输层解码错误）；单元测试断言服务端与客户端的解码 / 编码消息上限均为 `MAX_CONTROL_MESSAGE_BYTES`；非法 `format_version` 载荷返回明确协议错误不 panic。
- **单机回归与依赖检查**：`scripts/check-deps.sh` 全通过；既有 S1-C2 与 S1-E6 测试零回归；根 `Cargo.toml` 与 `deny.toml` 零改动，`Cargo.lock` 无新增第三方 crate。

---

## 4. 子切片 S1-L3：`FILES()` CSV 方言选项对齐与流式解码复用

- **负责角色**：数据接入工程师（主责；建议先开工零冲突的 M9-6B，随后衔接本切片）。

### 4.1 模块边界与范围

- **主责模块**：
  - `crates/ferrolap-load/src/csv.rs`（公开面向 `FILES()` 的 CSV 流式解码入口，复用既有 `CsvDialect` 校验与解析）；
  - `crates/ferrolap-load/src/lib.rs`（导出该入口）；
  - `crates/ferrolap-query/src/files.rs`（在 `path_and_format` 与 `parse_format` 中新增可选命名参数 `skip_header`、`enclose`、`escape`，并将 CSV 读取路径切到 `ferrolap-load` 公开入口）；
  - `crates/ferrolap-common/src/files_messages.rs`（如需补充参数错误文案）。
- **范围**：
  1. `FILES()` 支持三个可选 CSV 命名参数（与 Stream Load 既有 header 语义完全一致）：
     - `skip_header`：非负整数字符串（默认 `0`），跳过文件前 N 行；非数字或负值返回 `InvalidArgument`。
     - `enclose`：单字节引号字符（默认关闭）；多字节或非法转义返回 `InvalidArgument`。
     - `escape`：单字节转义字符（默认关闭）；多字节或非法转义返回 `InvalidArgument`。
  2. 上述三个参数仅允许与 `format = 'csv'` 同用；与 `parquet` / `json` / `ndjson` 同用时返回 `Unsupported`。
  3. 复用 `ferrolap-load/src/csv.rs` 的 `CsvDialect::validate`（`csv.rs:74-89`，检查 `column_separator` / `row_delimiter` 非空且互不为前缀）与行解码逻辑，消除 `files.rs` 中独立 `arrow-csv` 解码与 Stream Load 的行为分叉。
  4. **`FILES()` 新增校验**：`CsvDialect::validate` 与 Stream Load 头部解析都不检查 `enclose` 与 `column_separator` 是否相同。`FILES()` 在 CSV 参数解析后新增校验：`enclose` 与 `column_separator` 为同一字节时返回 `InvalidArgument`。该校验只作用于 `FILES()`，不改变 Stream Load 现有 header 行为；Stream Load 是否补同样校验另行裁定，不在本切片范围。
  5. 输出列类型继续保持可空 `Utf8` 文本（与既有 `FILES()` CSV 及 S1-L2 JSON 一致），类型转换交给既有 `INSERT` 路径；不传新参数时与现有 `FILES()` CSV 行为完全一致。
  6. 继续严守 `data-ingestion.md` D5 / D13 裁定：不新增 Stream Load 的 `merge_type` / `delete` 等 HTTP header。
  7. 顺带更新 `files.rs:17-20` 中「`ferrolap-load` 尚未解码 CSV」的过时注释（S1-L1 之后 `ferrolap-load/src/csv.rs` 已有 `CsvParser`）。
- **非目标**：
  - 不支持 S3 URL 或通配符路径（继续按既有错误拒绝）。
  - 不改动 Stream Load HTTP 路由与事务逻辑。
  - 不引入 `datafusion` 到 `ferrolap-load`。

### 4.2 依赖与并行关系

- 前置 S1-L1（#222）与 M9-5C（#227）已合入 `main`。
- **与未合入第五批 S1-L2 的触点**：评审中的 S1-L2 同样改动 `crates/ferrolap-load/src/lib.rs` 与 `crates/ferrolap-query/src/files.rs`。因此建议数据接入工程师**先做 M9-6B**（与 S1-L2 零交集），待 S1-L2 合入后再做 S1-L3；若提前并行开发，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 4.3 零新依赖

是。`ferrolap-query` 已依赖 `ferrolap-load`，不改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`。

### 4.4 验收标准（S1-L3）

- `FILES('path' = ..., 'format' = 'csv', 'skip_header' = '1')` 正确跳过首行表头；`skip_header` 大于等于总行数时返回空结果集且不报错；`skip_header = '-1'` 或 `'abc'` 返回 `InvalidArgument`。
- `enclose = '"'` 与 `escape = '\\'` 正确解析包含分隔符、换行符与转义引号的字段，经 `INSERT INTO <列存表 / 主键行表> SELECT ... FROM FILES(...)` 写入结果与 Stream Load 相同方言导入逐行一致。
- `skip_header` / `enclose` / `escape` 与 `format = 'parquet'`（及 S1-L2 合入后的 `json` / `ndjson`）同用返回 `Unsupported`。
- `FILES()` 中 `enclose` 与 `column_separator` 相同（显式指定相同字节，或 `enclose` 等于默认的制表符）返回 `InvalidArgument`；Stream Load 的 `enclose` header 行为不变；白名单之外路径、URL scheme、通配符继续按既有错误拒绝。
- 既有 `FILES()` CSV / Parquet 测试与 `ferrolap-load` 测试零回归。

---

## 5. 子切片 S1-E8：主键 / 唯一键行表可见性扫描抽象与分布式执行接入

- **负责角色**：查询引擎工程师（主责；建议第五批收尾后按 **M9-6A → S1-E8** 顺序推进）；存储引擎工程师评审 `ferrolap-storage-row` 侧的按分片可见性读取实现。

### 5.1 模块边界与范围

- **依赖方向核查（硬约束）**：
  - `scripts/check-deps.sh` 的 `is_forbidden_impl`（`:25-32`，含 `ferrolap-storage-row`）与核心 crate 检查（`:124-134`）禁止 `ferrolap-query`、`ferrolap-session`、`ferrolap-storage-api` 等依赖 `ferrolap-storage-row`。
  - 当前 `crates/ferrolap-session/src/distributed_sql.rs:246` 经 `plan_needs_pk_visibility`（`:1034`）将所有含 `PkIndex` 的主键 / 唯一键行表回退单机，原因在于进程内默认读取器与测试桩 `RowSegmentReader`（`s1e6_session_rowsegment.rs:79`）只做裸 `read_all_pages()`，无法过滤墓碑与旧版本。
- **主责模块**：
  - `crates/ferrolap-query/src/distributed/compute.rs` 与 `plan.rs`（定义不依赖具体表格式的可见性扫描输入上下文 `RowVisibilityContext` 与 `SegmentBatchReader::read_visible_files` 默认方法，允许传递快照级 `PkIndex` 文件引用清单与本节点分配的 `RowSegment` 文件列表）；
  - `crates/ferrolap-storage-row/src/handle.rs`（暴露面向组装层的只读可见性扫描辅助函数：给定共享 `ObjectStore`、表 schema、`PkIndex` 文件列表与目标 `RowSegment` `file_id` 集合，合并索引后**只输出指向目标 `file_id` 集合的 live 行**，跳过墓碑、旧版本及其他节点负责的段）；
  - `crates/ferrolap-session/src/distributed_sql.rs`（在快照绑定阶段携带 `ManifestKind::PkIndex` 文件引用；当运行时已注入支持可见性扫描的 `SegmentBatchReader` 且表满足分布式子集时，放行主键 / 唯一键行表走分布式路径；未注入时继续静默回退单机并计入 `fallback_unsupported`）；能力判定：在 `SegmentBatchReader` 上新增能力查询方法（例如 `supports_row_visibility(&self) -> bool`，默认实现返回 `false`），会话层只在该方法返回 `true` 时放行主键 / 唯一键行表，只实现 `read_file` 的既有 reader 默认视为不支持；
  - `crates/ferrolap-server/tests/`（由唯一允许同时依赖 `ferrolap-session` 与 `ferrolap-storage-row` 的组装层注入实现并做端到端验收）。
- **范围**：
  1. 严格通过 trait 抽象解耦：`ferrolap-query` 与 `ferrolap-session` 零新增对 `ferrolap-storage-row` 的依赖，通过 `scripts/check-deps.sh` 验证。
  2. 多计算节点按 S1-F2 的 `bucket_id` / `ScanAssigner` 分配 `RowSegment` 文件，每个计算节点只读取并输出属于自己分配段的 live 行，全局合并后无重复行、无墓碑、无过期版本。
  3. 仅覆盖既有分布式子集（`SELECT *` / 显式 Int64 列投影 / `WHERE col = N` / `GROUP BY` / `JOIN`）；未注入可见性读取器时绝不退化为裸 `read_all_pages`，一律静默回退单机。
- **非目标**：
  - 不改变默认单机会话行为；不改变 `FragmentSpec` 的 `format_version = 1` 兼容解包（若需在跨进程载荷携带 `PkIndex` 列表，单列扩展字段或留在进程内上下文，不破坏 S1-E5 既有字节测试）。
  - 不新增配置键。

### 5.2 依赖与并行关系

- 前置 S1-F2（#223）已合入 `main`。
- **与第五批 S1-E7 的关系**：S1-E7（#229）已合入 `main`（`bed0bbe`），改动了 `crates/ferrolap-session/src/distributed_sql.rs` 与 `s1e6_session_distributed_tests.rs`。S1-E8 直接基于含 #229 的 `main` 开发，在 S1-E7 的显式列投影基础上放行主键 / 唯一键行表。与尚未合入的 M9-5B、S1-L2 零文件交集。
- 与本批 **S1-F3**（`ferrolap-storage-row/src/handle.rs`）有轻度触点（S1-E8 仅导出一个按 `file_id` 集合过滤的辅助函数）；后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 5.3 零新依赖

是。不改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`。

### 5.4 验收标准（S1-E8）

- **可见性正确性**：对含 `PRIMARY KEY` / `UNIQUE KEY` 的行表执行多批 `INSERT`、按主键 `UPDATE`（产生旧版本）与 `DELETE`（产生墓碑），在 2–3 个计算节点上开启内部分布式开关执行查询，路径计数器确认走分布式路径，结果与单机逐行一致（无墓碑、无旧版本、无重复行）。
- **分桶分布一致性**：按 S1-F2 分桶写入多段后，各计算节点只读取分给自己的 `RowSegment`，跨节点 `GROUP BY` 与 `JOIN` 结果与单机一致。
- **未注入保护**：运行时未注入可见性读取器时，主键行表查询静默回退单机并记录 `fallback_unsupported`，绝不调用裸 `read_all_pages` 暴露墓碑，也不报错。
- **依赖方向门禁**：`scripts/check-deps.sh` 全通过；既有 S1-E6 与 S1-E7 测试零回归；只实现 `read_file` 的 reader（能力查询默认返回 `false`）注入时，主键行表仍回退单机。

---

## 6. 暂缓项

| 项 | 暂缓原因 | 前置条件 |
| --- | --- | --- |
| **S1-E4** 跨节点 Arrow Flight Exchange | 依赖 S1-E3 合入且 `arrow-flight` 未批准 | S1-E3 合入且 `arrow-flight = "=59.3.3"` 获批 |
| **Stream Load `columns` 表达式与 `where`** | `ferrolap-load` 需新增 `datafusion` 依赖项 | 清单变更审批 |
| **`FILES()` 读 S3** | 需要 Secret 方案与信封加密依赖 | `aes-gcm` 审批与 Secret 方案 |
| **Routine Load（Kafka）** | `rdkafka` 未批准 | `rdkafka` 审批 |
| **Stream Load 两阶段提交 / `/api/transaction/*`** | 依赖 `TxnManager::prepare` | 另行裁定 |
| **服务端攒批（高频小请求合并）** | 涉及写入缓冲队列与事务生命周期，需单独立项细化崩溃恢复语义 | 后续专项设计 |
| **`UPDATE` 表达式赋值与部分列更新** | 阶段 1 设计只做全行写入；部分列更新需读旧行合并 | 另行裁定是否纳入阶段 1 |
| **行存部分 Compaction、行表非主键列统计、二级索引、行列混存** | 设计未要求或属后续阶段 | 后续里程碑 |
| **Issue #110（多表 / 目录 2PC）、DphypJoinReorder** | 严格排除 | — |

---

## 7. 后续依赖状态表

### 7.1 已合入 `main` 的依赖（不再待审批）

| 所属项 | crate | 已合入 pin | 状态 |
| --- | --- | --- | --- |
| S1-C2 / S1-E3 | `openraft`、`openraft-rt-tokio` | `=0.10.2` | **已随 #225 合入 `main`**（已在 `Cargo.toml` 与 `Cargo.lock`） |
| S1-C2 / S1-E3 | `tonic`、`tonic-prost`、`prost` | `=0.14.11` / `=0.14.11` / `=0.14.6` | **已随 #225 合入 `main`**（已在 `Cargo.toml` 与 `Cargo.lock`） |
| S1-C2 / S3 客户端 | `hyper` | `=1.13.1` | **已随 #225 合入 `main`**（已在 `Cargo.toml` 与 `Cargo.lock`） |

### 7.2 后续待审批依赖表（本批不使用）

| 所属项 | 候选 crate | 建议 pin | 许可证 | 用途 | 当前状态 |
| --- | --- | --- | --- | --- | --- |
| S1-E4 | `arrow-flight` | `=59.3.3`（与 `arrow` 精确同版本） | Apache-2.0 | 跨节点数据面 Exchange | **未批准** |
| `FILES()` 读 S3 | `aes-gcm` | `=0.11.1`（workspace 已预留，未进 `Cargo.lock`） | Apache-2.0 OR MIT | Secret 信封加密 | **未批准** |
| Routine Load | `rdkafka` | `=0.39.0`（workspace 已预留，未进 `Cargo.lock`） | MIT | Kafka 客户端（可选 feature） | **未批准** |
| Stream Load 表达式 / `where` | `datafusion`（`ferrolap-load` 新增依赖项，非新 crate） | `=55.3.0`（workspace 现有 pin） | Apache-2.0 | 表达式求值（AR-2） | **未批准**（需清单变更审批） |
| HTTPS/TLS（M9 外部目录） | `hyper-rustls` + `rustls`（及根证书 crate） | 审批时按与 `hyper = "=1.13.1"` 兼容的版本确定 | Apache-2.0 / MIT / ISC | HTTPS 访问 | **未批准** |

---

## 8. 角色分配与推进顺序

| 角色 | 当前状态 | 本批切片 | 建议开工顺序 |
| --- | --- | --- | --- |
| **存储引擎工程师** | 空闲 | **S1-F3**（行存主键谓词 / 分桶裁剪与 `LIMIT` 早停） | **立即开工**（零冲突） |
| **分布式元数据工程师** | 空闲 | **S1-E3**（跨进程多计算节点与 gRPC 控制面 `FragmentDispatcher`） | **立即开工**（零新增第三方 crate） |
| **数据接入工程师** | 空闲 | **M9-6B**（见 `m9-iceberg-slice-6.md` §3）+ **S1-L3**（`FILES()` CSV 方言对齐） | **先做 M9-6B**（零冲突），待 S1-L2 合入后衔接 **S1-L3** |
| **查询引擎工程师** | 收尾第五批 | **M9-6A**（见 `m9-iceberg-slice-6.md` §2）+ **S1-E8**（主键行表分布式接入） | 第五批收尾后按 **M9-6A → S1-E8** 推进（M9-6A 与 M9-5B 零冲突；S1-E7 已作为 #229 合入，S1-E8 直接基于含 #229 的 `main`） |

```text
立即并行开工（面向当前空闲的三个角色）：
  ├─ S1-F3（存储引擎工程师）：行存主键谓词裁剪、分桶裁剪与 LIMIT 早停
  ├─ S1-E3（分布式元数据工程师）：跨进程计算节点接入与 gRPC 控制面 FragmentDispatcher
  └─ M9-6B（数据接入工程师）：Iceberg 演化一致性验收与裁剪 / 缓存指标接入 OpsMetrics

随后衔接：
  ├─ S1-L3（数据接入工程师，待 S1-L2 合入或 merge main）：FILES() CSV 方言选项对齐与解码复用
  ├─ M9-6A（查询引擎工程师，第五批收尾后）：Iceberg 流式读取与 Parquet 投影 / 行组下推
  └─ S1-E8（查询引擎工程师，基于含 #229 S1-E7 的 main）：主键行表可见性扫描抽象与分布式接入

后续阶段（本批不开工）：
  └─ S1-E4（待 S1-E3 合入且 arrow-flight 获批）
```

---

## 9. 架构裁定

1. **S1-E3 控制面载荷格式（已裁定，落实 batch3 §4.1）**：直接沿用 S1-E5 的版本化二进制编码（`format_version = 1`）装入手写 `prost::Message`（`BytesMsg`）信封，不重写为 `prost` 业务结构，不引入 `protoc` / `tonic-build`。
2. **S1-E3 小结果汇聚上限与传输层消息上限（已裁定）**：S1-E4 合入前，跨进程控制面以 Arrow IPC 携带小结果批次，单次上限以内部常量 `MAX_CONTROL_RESULT_BYTES = 16 MiB` 约束，超限由应用层在编码前判定并返回 `ResourceExhausted`。`FragmentControlService` 服务端与 `GrpcFragmentDispatcher` 客户端都显式设置 `max_decoding_message_size` 与 `max_encoding_message_size` 为内部常量 `MAX_CONTROL_MESSAGE_BYTES = 20 MiB`；不沿用 `tonic` 默认 4 MiB，也不与 `ferrolap-meta-raft` 的 8 MiB 对齐（8 MiB 容不下 16 MiB 结果）。
3. **S1-E3 工作区内部依赖边（已裁定）**：`openraft` / `tonic` / `prost` 已随 #225 合入 `Cargo.lock`，S1-E3 不新增任何第三方 crate，不改根 `Cargo.toml` 与 `deny.toml`；仅在 `ferrolap-query/Cargo.toml`（引入已在 `Cargo.lock` 中的 `tonic`/`tonic-prost`/`prost`）与 `ferrolap-server/Cargo.toml`（引入 `ferrolap-meta-raft`）连线，且必须通过 `scripts/check-deps.sh`。
4. **S1-F3 分桶裁剪落点与存量 `bucket_id = 0` 保护（已裁定）**：行存读取不经过 `ScanPlan.file_groups`，分桶裁剪必须在实际执行读取的 `scan_snapshot` 中生效，`RowReader::plan` 用同一共享裁剪函数计算 `file_groups` 与 `PruningMetrics`，保证 `EXPLAIN` 与实际读取一致。分桶裁剪只排除 `bucket_id > 0` 且不在目标集合的段，永远保留 `bucket_id == 0` 段，防止误剪 S1-F2 之前的存量行存段。
5. **S1-F3 `LIMIT` 早停边界（已裁定）**：仅在 `req.predicates.is_empty()` 时启用扫描层 `LIMIT` 早停；存在谓词时由上层 `FilterExec` 过滤后再截断。
6. **S1-L3 坚守 D5 / D13 与 `enclose` 校验（已裁定）**：`FILES()` 新增 `enclose` 与 `column_separator` 相同返回 `InvalidArgument` 的校验，只作用于 `FILES()`，Stream Load 行为不变；不另发明 Stream Load 的 `merge_type` / `delete` 等 HTTP header，继续沿用 `data-ingestion.md` D5 / D13 既定口径；数据接入侧本批聚焦 `FILES()` CSV 方言对齐与解码复用。
7. **S1-E8 依赖方向解耦（已裁定）**：`ferrolap-query` 与 `ferrolap-session` 严禁依赖 `ferrolap-storage-row`；主键行表可见性扫描通过 `SegmentBatchReader` trait 抽象暴露，由 `ferrolap-storage-row` 提供只读辅助实现并由 `ferrolap-server` 组装注入；未注入时静默回退单机，绝不退化为裸 `read_all_pages`。注入的 reader 是否支持可见性扫描由 trait 能力查询方法判定，默认返回不支持。
8. **Issue #110 与 DphypJoinReorder（已裁定）**：继续严格排除，`TxnManager::prepare` 保持 `Unsupported`；本批不新增任何用户可见配置键。
9. 本文没有需要 Wei 决定的本批未决项（后续待审批依赖列于 §7.2，本批均不使用）。
