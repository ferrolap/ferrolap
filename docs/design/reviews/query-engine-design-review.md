# 查询引擎详细设计评审（对照草案 v1.2）

> **评审对象**：`docs/design/query-engine.md`（草案 **v1.2**）。本文在 v1.2 全文上重审，不是只评更早草稿。本文只评审、不修改原文。
> **对照基线**：单机 MVP 总体方案草案 v5、存储层详细设计（总体方案引用 **r3.8**；磁盘正文仍为 r3.7，r3.8 将写入已拍板的 HSAP 排期）、术语表、数据接入已决策、NDV 已决策（官方 `datasketches` 0.6.0，可合并 HLL，`lg_k` = 12）、已拍板的 HSAP 正式交付方案。
> **日期**：2026-11-13（Asia/Shanghai）
> **结论**：**不通过**。必须修改 **3** 项。D1–D15 中已拍板且 v1.2 已写对的部分（含 D5 孤岛迁移、D7 NDV、O10 DataSink 事务边界、field id、TRUNCATE 遇 `data_epoch` 须 abort）不作为必须修改。

## 已对齐（不必再改结论）

- D7：官方 `datasketches` 0.6.0、可合并 HLL、`lg_k` = 12；`storage-api` 只存不透明字节；禁止 cxx 绑定 `apache-datasketches`。与总体方案 §4.2 / §4.4 / §10.1 一致。HllType、跨语言 hash、Puffin 包装仍标「M4 前与存储最终确认」，可作为建议保留。
- O1–O10 / S2–S12 在 v1.2 中已按当时的存储 r3.2 冻结，方向与现行存储设计大体一致（快照按 TableId 共享、谓词 IR 在 storage-api、DataSink 不自行提交、field id、`data_epoch` Conflict 不 rebase）。
- D5：阶段 1 以 DataFusion 孤岛 + 逐算子替换迁移，与总体方案 §3.5 / §10.1 一致。
- D13 已要求新增 `ferrolap-stats`（阶段 0，不依赖 DataFusion）和 `ferrolap-optimizer`（可依赖 DataFusion）。缺的是 `ferrolap-load`，见必须修改第 2 条。

## 必须修改

### 1. QE-0 验收把 TPC-H 派生 22 条写进仓库 `.slt`，与 G-15 冲突

- **位置**：§10.2 里程碑 QE-0：「基于 `MemEngine` 的 `.slt`：DDL、INSERT、TPC-H 派生 22 条（SF0.01）」。
- **问题**：测试负责人 G-15 为阻塞项。总体方案 M2 / §8.1 已写明：TPC-H 22 条查询在运行时生成到 gitignore 目录；仓库内 `.slt` 只放自写用例；复用 DataFusion `.slt` 时排除 TPC-H / ClickBench。按 v1.2 现文验收会把派生查询重新入库。
- **建议**：QE-0 改为：仓库 `.slt` 覆盖自写的 DDL / INSERT / 大小写等用例；TPC-H 派生 22 条（SF0.01）由测试工具在运行时获取或生成，放入 gitignore 目录。QE-1 的 SF1 同样按运行时获取表述。

### 2. Q7 / D13 允许依赖 DataFusion 的 crate 集合漏了 `ferrolap-load`，也未写明依赖方向

- **位置**：§2.4、§11.1 D13。D13 把 Q7 扩展为「`ferrolap-query`、`storage-columnar`、`ferrolap-optimizer`、`ferrolap-exec`」，没有 `ferrolap-load`。
- **问题**：已决（数据接入 A2）：`ferrolap-load` **可以**依赖 DataFusion，**不得**依赖 `ferrolap-query`；`ferrolap-query` 可以依赖 `ferrolap-load`。列映射与 `where` 由调用方注入与查询同一份 `FunctionRegistry` / `SessionState`，在 load 内编成 `PhysicalExpr`，不经过 `ferrolap-query`。若按 v1.2 做 CI 依赖方向检查，会误禁 `ferrolap-load` 对 DataFusion 的依赖，或漏查 load → query 的反向依赖。
- **建议**：把 `ferrolap-load` 写入允许直接依赖 DataFusion 的集合，并写明「load 不得依赖 query，query 可以依赖 load」。禁止依赖 DataFusion 的集合保持：`types`、`catalog`、`storage-api`、`protocol`、`stats`、`sql`。

### 3. 基线停在 MVP v3 / 存储 r3.2，且未纳入已改为正式交付的 HSAP 查询路径

- **位置**：文首依据、§9 / §10 / §11 多处「phase1 草案 v3」「存储 r3.2」；全文没有把 PointLookup 计划算子列为阶段 1 必达，也未禁止协议层绕过规划器。
- **问题**：总体方案已是 v5（引用存储 r3.8）。HSAP 已改为正式交付，不再是可选能力：阶段 1 必须让优化器 / 执行器识别 PK 等值与 IN，生成 **PointLookup 计划节点**，执行期短路调用存储 `TableReader::point_lookup`（或 `PointLookup::lookup`），不得走全表 scan，也不得从协议层绕过规划器。语句级快照与分析查询一致，并与 DataFusion 孤岛迁移兼容。v1.2 若仍按「只留存储接口、查询侧以后再说」实现，阶段 1 会缺计划节点，或出现协议直调存储的旁路。QE-6 把 `point_query` 调度组放在阶段 1，与「点查在阶段 1」方向相近，但调度组不是 PointLookup 算子，二者不能互相替代。
- **建议**：依据改为 MVP v5 与存储 r3.8。在执行计划、里程碑（建议 QE-6 或单独 QE 项）中增加 PointLookup 算子：阶段 0 可用替身跑契约；阶段 1 与 HSAP v1 一起验收。明确禁止协议层绕过规划器。`point_query` 调度组可保留为阶段 1 的调度隔离，但要与 PointLookup 算子分开写。

## 建议

1. **`TxnManager` 归属**：O10 已写放在 `ferrolap-catalog`，但又写「归属待架构师确认」。项目经理已拍板放 catalog，由元数据工程师负责。删掉「待确认」即可。
2. **导入与维护内存**：v1.2 §8 只谈查询 / 调度组的 `HierarchicalMemoryPool`，未对接已决的导入三层上限（512MB / 10% / 30%）、维护 15%、合计硬顶 40%，以及 Routine Load 计入 30%、必须给同步导入让路（让路顺序：维护 → Routine Load → 同步导入）。导入与查询共用 DataFusion `MemoryPool`，建议在 §8 引用总体方案 §7.3，避免两套记账互相挤占。Routine Load 在阶段 1 落地，阶段 0 先留规则。
3. **Classifier / 资源组**：资源组与 Classifier 仍是阶段 3；MVP / 阶段 1 只有调度组。正文多数地方已按 1/3 划分，请避免把 Classifier 写成阶段 1 必达。
4. **「coordinator」用语**：O10 / QE-9 用 coordinator 指语句结束处的提交权，单机可以指本进程。产品角色请用元数据节点 / 计算节点，避免再引入 FE/CN 或自有组件名叫 MetaService。
5. **D14**（`Utf8View` / `pushdown_filters`）仍待 QE-1 实测，保持待决即可。
6. **许可证表述**：D7 以「`hyperloglog` 为 ISC，不在许可白名单」排除该 crate。总体方案 §4.4 目前仍把 ISC 列在允许清单中。排除 `hyperloglog` 的结论（非官方、非 DataSketches 互通）成立，但「ISC 不在白名单」与 MVP §4.4 不一致，请项目经理或双方统一表述，避免误禁其他 ISC 依赖。

## 需要确认

- 按 PK 的 UPSERT / DELETE 已拍板为阶段 1 必达，查询侧需一并纳入阶段 1 验收；PointLookup 只读路径仍须做成计划算子，不得因写入路径而省略。
- ISC 是否仍在许可证白名单（见上）。
