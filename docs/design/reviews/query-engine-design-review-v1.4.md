# 查询引擎详细设计评审（对照草案 v1.4）

> **后续版本**：本评审对照的是当时的存储 **r3.10**。存储设计现为 **r3.12**。版本号前进不推翻本评审结论。
> **评审对象**：`docs/design/query-engine.md`（草案 **v1.4**）。本文只评审、不修改原文。
> **对照基线**：单机 MVP 总体方案草案 v5（存储引用 **r3.10**）、存储层详细设计 r3.10、术语表、已拍板的 HSAP 排期与 G-15。
> **日期**：2026-11-13（Asia/Shanghai）
> **结论**：**通过**。对 v1.2 的 3 项必须修改均已改正，可以随修复后的设计进入后续文档批次。下列建议不阻断。

## 必须修改的落实情况

1. **QE-0 / QE-1 / QE-4 与 G-15**：已改。仓库内 `.slt` 只放自写用例；TPC-H / ClickBench / SSB 查询文本运行时获取或生成到 gitignore 目录、不入库；复用 DataFusion `.slt` 时排除 TPC-H / ClickBench。
2. **D13 / §2.4**：已改。允许直接依赖 DataFusion 的集合已含 `ferrolap-load`。依赖方向写明：`ferrolap-load` 可以依赖 DataFusion，不得依赖 `ferrolap-query`；`ferrolap-query` 可以依赖 `ferrolap-load`。禁止集为 types / catalog / storage-api / protocol / stats / sql。CI 依赖方向检查覆盖允许集、禁止集及 load 不得依赖 query。
3. **基线与 HSAP 查询路径**：已改。依据为总体方案草案 v5、存储 r3.10。阶段 1 必达 PointLookup 计划算子（主键等值 / IN，执行期短路调用存储 `point_lookup`，禁止全表扫描，禁止协议层绕过规划器）；按主键的 UPSERT / DELETE 纳入 QE-6b；`point_query` 调度组只做隔离，不能替代该算子；`UNIQUE KEY` 映射到同一套主键，无独立 Unique 路径（D17）。阶段 0 只锁接口，列存 `point_lookup()` 返回 `None` 时点查 SQL 报 `Unsupported`。

先前建议中已落实的：O10 已去掉「TxnManager 归属待确认」，现为放在 `ferrolap-catalog`、由元数据工程师负责、已拍板。Classifier / 资源组明确为阶段 3，阶段 1 只有调度组。

## 建议（不阻断）

1. **导入与维护内存**：§8 仍主要谈查询 / 调度组的 `HierarchicalMemoryPool`，尚未对接已决的导入三层上限（512MB / 10% / 30%）、维护 15%、合计硬顶 40%，以及 Routine Load 计入 30%、必须给同步导入让路（让路顺序：维护 → Routine Load → 同步导入）。导入与查询共用 DataFusion `MemoryPool`，建议在 §8 引用总体方案 §7.3 / A-11，避免两套记账互相挤占。可在进批次前补一句，不挡本次通过。
2. **按完整键的 `UPDATE`**：总体方案已写明，阶段 1 除 UPSERT / DELETE 外，也接受按完整主键或 Unique 键的 `UPDATE`（与按键 UPSERT 同一套可见性）；缺少完整键谓词的 `UPDATE` / `DELETE` 仍报 `Unsupported`。建议在 §9.8 / QE-6b 补一句，不必另开路径。
3. **本会话已提交行可见**：§9.8 已写语句级快照与分析查询一致。建议再写明：本会话已经提交的写入，在后续语句的点查与扫描中必须可见，不读未提交行。
4. **许可证表述**：D7 仍写「`hyperloglog` 为 ISC，不在许可白名单」。排除该 crate 的结论（非官方、不与 DataSketches 互通）成立，但总体方案 §4.4 目前仍把 ISC 列在允许清单中。请改为「不因许可证排除 ISC，因非官方且不互通而不采用」，避免误禁其他 ISC 依赖。
5. 存储接口历史引用（「写入 r3.2 §9.6，沿用至 r3.10」）可保留作溯源，不必改回主引用。

