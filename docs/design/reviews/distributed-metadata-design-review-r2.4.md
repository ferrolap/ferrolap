# 分布式与元数据详细设计评审（对照草案 r2.4）

> **评审对象**：`docs/design/metadata.md`（草案 **r2.4**）。本文只评审、不修改原文。
> **对照**：对 r2.1 评审中的 3 项必须修改，以及总体方案草案 v5、存储 r3.11。
> **日期**：2026-11-13（Asia/Shanghai）
> **结论**：**通过**。原 3 项必须修改均已改正，没有阻塞。评审建议项本版未改，仍不作为必须修改。

## 必须修改的落实情况

1. **基线与 HSAP 元数据（已清）**：依据为总体方案草案 v5。`TableMeta` 持久化 `keys_type` / `primary_key` / `orientation` / `clustering_key`；`UNIQUE KEY` 映射同一套主键（MD19 / Q13）；Unique 冲突进入同一 `write_batch`（1062/23000）；行存与 PkIndex 进入同一 Snapshot 可达集合，表头不加 `unique_index_root`；点查 read-your-writes；Hybrid 非默认；阶段 1 按键 UPSERT/UPDATE/DELETE。此项不再阻塞。
2. **冲突矩阵 APPEND × OVERWRITE（已清）**：§3.3 该格改为 ❌ Conflict；注 1 已按 P-c 写明：TRUNCATE / OVERWRITE 推进 `data_epoch + 1` 后，进行中导入若 `expected_data_epoch` 不一致，返回 `Conflict`（`1105` / `HY000`），不得 rebase、不得重试。仅当 epoch 一致时才允许重新绑定最新 Snapshot。提交流程与 PK DML 格子口径一致。
3. **MD12 宽限期公式（已清）**：§3.9 / MD12 / S16 已废弃「有效宽限期 = max(配置, 2×最长超时)」。唯一公式是启动检查：`orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + 5 分钟`，否则拒绝启动。GC 使用配置值本身，另加 `oldest_active_start` 与 `prepared_manifests`。单机默认 1h 大于 30 分钟超时的两倍，只作为默认值选取，不是第二套公式。

另外，TxnManager 已按存储 r3.11 A-10 写入 `prepared_deadline`（prepare 时刻 + 剩余 `txn_timeout`，且不超过从 begin 起算的 30 分钟）与 `reap_expired` 回滚过期 PREPARED。此项正确，不另列必须修改。

## 建议（不阻断）

正文仍大量写作「存储 r3.10 §x」，并称 HSAP / Unique「以 r3.10 为准」。现行存储设计是 **r3.11**（章节号自 r3.10 起沿用，但主引用应改为 r3.11）。进批次前请把文首与交叉引用的现行版本统一为 r3.11，历史沿革可注明「章节号自 r3.10 起沿用」。

r2.1 评审中关于 L2 与用户可见多表导入（A4）的阶段区分、S13 `bucket_scheme_version` 预留，仍建议择期补清，不阻断本版。
