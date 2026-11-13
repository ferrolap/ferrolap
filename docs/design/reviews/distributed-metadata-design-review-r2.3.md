# 分布式与元数据详细设计评审（对照草案 r2.3）

> **评审对象**：`docs/design/metadata.md`（草案 **r2.3**）。本文只评审、不修改原文。
> **对照**：对 r2.1 评审中的 3 项必须修改，以及总体方案草案 v5、存储 r3.10。
> **日期**：2026-11-13（Asia/Shanghai）
> **结论**：**仍不通过**。原第 1 项已改正；第 2、第 3 项尚未清，请改完后再送复审。

## 必须修改的落实情况

1. **基线与 HSAP 元数据（已清）**：依据已改为总体方案草案 v5 与存储 r3.10。`TableMeta` 持久化 `keys_type` / `primary_key` / `orientation` / `clustering_key`；Unique 冲突进入同一 `write_batch`；行存与列存共用 `TableHead` / `data_epoch` / `Committer` / `TxnManager`；PkIndex 进入同一 Snapshot 可达集合，表头不加 `unique_index_root`。Q13、1062/23000、read-your-writes、Hybrid 非默认、阶段 1 按键 UPSERT/UPDATE/DELETE 已写入。此项不再阻塞。

2. **冲突矩阵 APPEND × OVERWRITE（未清）**：§3.3 仍写「✅ rebase¹」，注 1 仍是「APPEND 晚于 OVERWRITE 提交，等价于先覆盖、后追加」，只把 DROP PARTITION 列为冲突。已决 P-c：进行中导入在 TRUNCATE（`data_epoch + 1`，整表覆盖）之后提交必须返回 `Conflict`，不重试，不得把行 rebase 到空表。请改注 1 与算法：仅当提交方的 `expected_data_epoch` 与当前表头一致时才允许重新绑定最新 Snapshot；epoch 已变则 `Conflict`，不重试。TRUNCATE / 整表 OVERWRITE 不得走「先覆盖、后追加」。

3. **MD12 宽限期公式（未清）**：§3.9 / MD12 已提到启动检查，但仍把「有效宽限期 = max(配置值, 2 × 最长事务超时)」当作定义，S16 还请存储改用该公式。总体方案已拍板的是启动检查：`orphan_grace_period > 超时上限 + 5 分钟`，否则拒绝启动；GC 使用该配置值（再加 `oldest_active_start` / `prepared_manifests`）。请废弃「2 × 超时」作为有效宽限期定义，也不再要求存储改公式。「2 × 超时」如需保留，只能作为建议默认值的推导。

## 建议（不作为本次未通过理由）

r2.1 评审中关于 L2 与用户可见多表导入（A4）的阶段区分、S13 `bucket_scheme_version` 预留，仍建议在下一版补清。
