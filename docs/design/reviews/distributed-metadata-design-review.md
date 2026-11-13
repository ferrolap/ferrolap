# 分布式与元数据详细设计评审

> **评审对象**：`docs/design/metadata.md`（草案 r2 + r2.1，2026-11-13 21:20 UTC+8 修订说明）。本文只评审、不修改原文。
> **对照基线**：单机 MVP 总体方案草案 v5（`docs/design/phase1-standalone-mvp.md`）、存储层详细设计（总体方案引用 **r3.8**；磁盘正文仍为 r3.7，r3.8 将写入已拍板的 HSAP 排期）、术语表、数据接入已决策项、已拍板的 HSAP 正式交付方案。
> **日期**：2026-11-13（Asia/Shanghai）
> **结论**：**不通过**。必须修改 **3** 项；建议若干。r2.1 已大幅修好 r1 的接口与术语问题，但基线与冲突矩阵、以及 HSAP 元数据缺口仍会在实现时分叉。

## 总体判断

r2 / r2.1 已经按项目经理对 MD1–MD17 的答复改完，并把下列事项与现行总体方案对齐，不再作为必须修改：

- MetaStore 形态为 `get` / `list` / `next_id` + 带 `Expect` 的 `write_batch`（不再是无条件 `write_batch` + 独立 CAS）。
- 节点角色为元数据节点 / 计算节点；分布单元为 bucket；自有 gRPC 不叫 MetaService；不用 warehouse / Workload Group 作产品术语。
- `TxnManager` 放在 `ferrolap-catalog`，`commit_extras` 返回 `CommitExtras { expects, writes }`；label 在 begin 预占，提交时 `Expect(labels[db,label] == txn)`。
- 事务状态名为 PREPARE / PREPARED / VISIBLE / ABORTED；`recover_on_startup` 只把 PREPARE 置 ABORTED，PREPARED 保留；`oldest_active_start` 只统计 PREPARE，PREPARED 经 `prepared_manifests` 按引用保护。
- 共享数据（MD1）已决：多节点必须配置对象存储，不做数据多副本。
- openraft 许可证为 MIT OR Apache-2.0，可以直接依赖（决策 4）。

以下是仍须修改或需要确认的点。

## 必须修改

### 1. 基线仍停在 MVP v3 / 存储 r3.3，未跟上 HSAP 正式交付

- **位置**：文首「本版依据」、修订记录 r2.1、§0 / §7 开篇（写「指定基线 r3.1，路径上当前为 r3.3」；正文引用「存储 r3.3」「MVP v3」）。
- **问题**：对照文档已是 MVP v5（引用存储 r3.8）；磁盘上的存储正文仍为 r3.7。更关键的是，HSAP（含行存点查）已改为正式交付，排期已拍板：catalog 阶段 0 就要持久化 `primary_key` / `orientation` / `clustering_key`；Unique 约束冲突检测要进同一个提交批次；行存与列存共用 `Committer` + `TxnManager`；行存数据文件与 PK 索引必须进入同一 Snapshot 可达集合（按 kind 分 Manifest 或兄弟 Manifest，TableHead 仍只有一个当前 Snapshot 指针）。现稿尚未写入这些键与冲突规则，若按现稿实现阶段 1，GC 或提交批次会漏保护行存对象，或把 Unique 冲突排除在原子批次之外。
- **建议**：把依据改为 MVP v5 与存储 r3.8（r3.8 落地前可先对照磁盘 r3.7 + 已拍板的 HSAP 排期）。在键空间 / `TableMeta` / 提交批次中补上上述 HSAP 元数据与 Unique 冲突 `Expect`；GC 安全点说明行存文件与 PK 索引随同一 Snapshot 可达集合保护。落地阶段按总体方案：阶段 0 只定接口与元数据，阶段 1 交付 HSAP v1，阶段 2 交付显式 `hybrid`。

### 2. 冲突矩阵注 1 与已决的 `data_epoch` / TRUNCATE 规则并写时会误导

- **位置**：§3.3 冲突矩阵，APPEND × OVERWRITE 为「✅ rebase」，注 1：「APPEND 晚于 OVERWRITE 提交，等价于先覆盖、后追加」。
- **问题**：已决 P-c：进行中导入在 TRUNCATE 之后提交必须返回 `Conflict`（`TableHead.data_epoch` 变化则失败、不重试、不得把行 rebase 到空表）。矩阵注 1 若被实现成「进行中的 APPEND 可跟在 TRUNCATE 后面 rebase」，会直接违反该决定。r2.1 声称 S2（含 `data_epoch`）已对齐，但矩阵正文没有把「已提交的后续追加」和「开始于 TRUNCATE 之前的进行中事务」分开。
- **建议**：在注 1 和算法中写明：仅当提交方的 `expected_data_epoch` 与当前表头一致时才允许重新绑定最新 Snapshot 再写；epoch 已变则 `Conflict`，不重试。

### 3. 孤儿宽限期公式与已决的启动检查不一致

- **位置**：§3.9 / MD12：「有效宽限期 = max(`orphan_grace_period`, 2 × 最长事务超时）」；后文又承认存储 r3.3/r3.7 的启动检查是 `orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin`，并称两式可以同时成立。
- **问题**：两套公式的操作含义不同。前者可能在配置值偏小时由实现「悄悄」把有效宽限期抬到 2 倍超时；后者是不满足就拒绝启动。总体方案已按后者拍板。双公式并存会导致配置与启动检查各写各的。
- **建议**：以启动检查公式为准写入正文和 MD12：宽限期必须大于超时上限 + 5 分钟时钟余量，否则拒绝启动。默认 1h > 30m + 5m 仍然成立。「2 × 超时」如需保留，只能作为建议默认值的推导，不能再定义另一套「有效宽限期」。

## 建议

1. **L2 多表原子提交的阶段**（§3.5 / MD8 / D5）：本文把内部 API 的 L2 放在阶段 1；总体方案数据接入 A4 把面向用户的多表原子导入放在阶段 2（可选）。建议在正文区分「内部多表提交 API」与「用户可见的多表原子导入」，避免实现时把 A4 提前或把 L2 推迟。请项目经理确认。
2. **S13 `bucket_scheme_version`**：仍标部分对齐。阶段 1 重分桶需要该字段，建议在存储 / 元数据下一轮一并预留。
3. **引用与命名**：`commit_max_retries` 与存储 / MVP 用语保持一致；接入草案若仍写「提交时 label 不存在」或把 TxnManager 放在 `ferrolap-load`，以本文与总体方案已决为准，不必再回退。
4. **Routine Load 作业键**（`l/rl/job/` 等）：键空间已预留，与「阶段 1 落地、阶段 0 留规则」一致，建议在里程碑 D 节写明阶段，避免再写成阶段 2。

## 需要确认

- 内部 L2（阶段 1）与用户可见 A4（阶段 2）是否按上面的区分执行。
- MD12 是否同意废弃「2 × 超时」作为有效宽限期定义。
