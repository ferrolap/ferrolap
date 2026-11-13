# 分布式与元数据详细设计评审（对照草案 r2.5）

> **评审对象**：`docs/design/metadata.md`（草案 **r2.5**）。本文只评审、不修改原文。
> **对照**：对 r2.3 评审中的第 2、第 3 项必须修改，以及总体方案草案 v5、存储 r3.11。r2.4 已通过；本版是用语写清与改引。
> **日期**：2026-11-13（Asia/Shanghai）
> **结论**：**通过**。没有阻塞。Batch 2 请用 r2.5，不要再用 r2.4。

## 落实情况

1. **§3.3 APPEND × OVERWRITE**：该格为 ❌ Conflict¹。注 1 已按评审用语区分两类：TRUNCATE / 整表 OVERWRITE 之前就开始的进行中事务，`expected_data_epoch` 与当前表头不一致则返回 `Conflict`（`1105` / `HY000`），不重试、不得 rebase，不走「先覆盖、后追加」；上述操作已提交之后新开始的追加带新 epoch，按普通 APPEND 绑定当时 Snapshot。仅当 `expected_data_epoch` 与表头一致才允许重新绑定最新 Snapshot。
2. **MD12 / §3.9**：已废弃「有效宽限期 = max(配置, 2×最长超时)」。唯一公式是启动检查 `orphan_grace_period > 超时上限 + 5 分钟`，否则拒绝启动。GC 使用配置值本身（再加 `oldest_active_start` / `prepared_manifests`），不再另定第二套公式。
3. **现行引用**：正文存储引用已统一为 r3.11；残留的 r3.10 仅出现在修订记录的历史条目中，可保留。正文「MVP v3」章节引用已改为 MVP v5。

评审建议项（L2 / A4 阶段区分、S13）本版未改，仍不作为必须修改。
