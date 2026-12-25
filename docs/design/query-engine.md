# Ferrolap 查询引擎详细设计

> **状态**：草案 v1.4.7。v1.4 已获架构师复审通过，v1.4.1 已补入复审中不阻断的建议。v1.4.2 将存储主引用改为 r3.12，并在 §9.8 写明：点查执行时绑定该语句的已提交 Snapshot（含本语句开始前本会话已成功提交的行），`TableReader::point_lookup` 使用已绑定快照、不得改绑，也不得使用早于本会话最近一次成功提交的过期快照。D1–D18 已定；基线为总体方案 **草案 v5** 与存储层详细设计 **r3.21**；与已冻结的 O1–O10 / S2–S12、元数据 QE-1～QE-12 对齐。接口形状不另造，查询引擎无独立 Unique 路径。
> **版本记录**：v1.4.3（2026-11-20）把正文和上游引用中的存储版本更新为 **r3.14**（先随决策 A 回写到 r3.13，再随架构师 M1 待决项结论同步到 r3.14，见 `docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`），点查 / 行存接口无变化。扫描契约见 §9.3。
> **版本记录**：v1.4.4（2026-11-20，架构师决定）在 §3.4 补充 label 重复的 MySQL 错误映射。
> **版本记录**：v1.4.5（2026-11-27，架构师对 PR #65 的 C1 定案）将分桶哈希冻结为 `BUCKET_SCHEME_V1`，并在 §9.4、S8、QE-2 写入跨类型强制转换与 colocate 的类型族规则（colocate 以 15:40 北京时间更正为准）。存储主引用改为 **r3.16**。决策记录：`docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`。Q-T13 仍开放。
> **版本记录**：v1.4.6（2026-11-28，架构师对 M4 文件级浮点裁剪定案「问 1」）把 FLOAT/DOUBLE 谓词比较冻结为与存储 r3.20 §8.6 相同的 IEEE-754 数值序，写入 §3.6 与 §11.1 D18。落地之前不得把 DataFusion / Arrow 的库行为说成已冻结的产品语义。本片不打开文件级浮点裁剪，不定 MIN/MAX 聚合语义。决策记录：`docs/design/decisions/2026-11-28-m4-float-cmp-executor.md`。Q-T13 仍开放。
> **版本记录**：v1.4.7（2026-11-28，架构师对 M4 文件级浮点裁剪定案门禁 B+C）在执行器已按数值序对齐、且结果等价矩阵通过之后，打开文件级浮点 min/max 裁剪（保守规则见存储 r3.21 §8.6）。存储主引用改为 **r3.21**。不定 MIN/MAX 聚合语义，不打开 S10。决策记录：`docs/design/decisions/2026-11-28-m4-float-prune.md`。Q-T13 仍开放。
> **版本记录**：2026-12-13，架构师对 M7 `information_schema` 库名和视图名大小写的裁定。写入 §3.3。基线设计仍为草案 v1.4.7；不占用其他未合入本地裁定已使用的 v1.4.8 及之后的版本号。决策记录：`docs/design/decisions/2026-12-13-m7-information-schema-case.md`。
> **版本记录**：2026-12-13，架构师对 M7 Connector/J `DatabaseMetaData` 在大小写匹配落地后暴露的两个规划失败的裁定。写入 §3.4。基线设计仍为草案 v1.4.7；不占用其他未合入本地裁定已使用的 v1.4.8 及之后的版本号。决策记录：`docs/design/decisions/2026-12-13-m7-jdbc-metadata-planning.md`。
> **版本记录**：2026-12-13，架构师对 M7 规划实现后 `information_schema` 的 `getTables` 返回 0 行的裁定。写入 §3.4。基线设计仍为草案 v1.4.7；不占用其他未合入本地裁定已使用的 v1.4.8 及之后的版本号。决策记录：`docs/design/decisions/2026-12-13-m7-jdbc-metadata-system-view.md`。
> **版本记录**：2026-12-13，架构师对 M7 Connector/J `DatabaseMetaData` 覆盖探测中新出现的失败的裁定。写入 §3.4。基线设计仍为草案 v1.4.7；不占用其他未合入本地裁定已使用的 v1.4.8 及之后的版本号。决策记录：`docs/design/decisions/2026-12-13-m7-jdbc-metadata-coverage.md`。
> **范围**：SQL 前端、优化器（含统计信息与 MV 改写）、执行调度（含资源组、内存与 spill）、与 `ferrolap-storage-api` 的扫描 / 点查接口
> **作者**：查询引擎负责人（2026-11-13）
> **上游文档**：
> - [architecture-decisions.md](../architecture/architecture-decisions.md)（主参考，第 2、3、4、9、15 节）
> - [phase1-standalone-mvp.md](./phase1-standalone-mvp.md)（以 2026-11-13 的总体方案 **草案 v5** 为准：§3.5 执行与调度、§5.3 表格式接口、§6.8 标识符规则、§9 里程碑、§10 决策记录）
> - 《存储层详细设计》**r3.21**：`docs/design/storage-layer.md`（点查 / 行存接口已锁定；点查会话可见性见 r3.12 / HSAP-3；`UNIQUE KEY` 映射见 r3.10 / Q13，沿用至 r3.12；统计见 r3.6+ §8.6，文件级浮点裁剪见 r3.21；§6.2 field id、§9 扫描接口及已冻结的 O1–O10 / S2–S12）
> - 《术语表》（已冻结）：`docs/glossary.md`
> - 《分布式与元数据详细设计》：`docs/design/metadata.md`（§6、§11.1 的 QE-1～QE-12；与本文 §10.2 里程碑编号不是同一套）
>
> **核实说明**：文中 DataFusion 的 trait / 类型名均于 2026-11-13 对照 crates.io 上 **`datafusion` 55.2.0 及其子 crate 的源码**核实（下载 `.crate` 包后检索）。D7 于 2026-11-13 对照 crates.io API、官方 README / 源码与许可证核实（见 §11.1）。标“**待核实**”的是没有找到一手来源的内容；标“建议”的是本文的判断。
>
> **不在本文范围**：存储格式与 Manifest 编码的实现细节（见存储层详细设计 r3.21）、协议编解码（phase1 §6）、分布式元数据实现（见其设计文档；与查询引擎的接口对齐见 §11.3）。

## 目录

0. [结论速览](#0-结论速览)
1. [总体架构与阶段划分](#1-总体架构与阶段划分)
2. [DataFusion 复用边界](#2-datafusion-复用边界)
3. [SQL 前端](#3-sql-前端)
4. [Cascades 优化器](#4-cascades-优化器)
5. [统计信息与基数估计](#5-统计信息与基数估计)
6. [物化视图改写（SPJG）在优化器中的位置](#6-物化视图改写spjg在优化器中的位置)
7. [执行调度：Processor 图](#7-执行调度processor-图)
8. [资源组、内存管理与 spill](#8-资源组内存管理与-spill)
9. [与 ferrolap-storage-api 的接口](#9-与-ferrolap-storage-api-的接口)
10. [MVP 范围与里程碑](#10-mvp-范围与里程碑)
11. [决策记录与对齐清单](#11-决策记录与对齐清单)
12. [参考资料](#12-参考资料)

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**： 阶段 0 的 DataFusion 规划与执行已落地（M2）。阶段 1 点查算子 `PointLookupExec` 已落地（S1-B #198），并由 S1-E9 #248 补齐残余谓词与复合主键 `=` + `IN` 点查。分布式规划与调度已落地：S1-E1 / S1-E2 #205、S1-E5 #210、S1-E6 #216、S1-E7 #229、S1-E8 #239、S1-E3 #247；跨节点 Arrow Flight 数据面阶段 A 已合入 #250，阶段 B `do_put` / `do_get` 接线与多节点验收已合入 #294（`c059368`），main 上已合入，尚未发布。自研 Processor 图调度器 `ferrolap-exec` 尚未创建。`DphypJoinReorder` 暂缓（`docs/process/project-conventions.md` §10.1）。下文正文保留本文各版的原有表述。

---

## 0. 结论速览

| 方面 | MVP（阶段 0） | 目标形态 | 落地阶段 |
| --- | --- | --- | --- |
| 解析 | sqlparser 0.62 + `FerrolapDialect`（OLAP DDL 走 `Dialect::parse_statement` 钩子，其余沿用 MySQL 方言规则） | 同左；PG 会话换 `PostgreSqlDialect` | 0 / 3 |
| 语义分析 | DataFusion `SqlToRel`（经 `SessionState`），前置 Ferrolap 的标识符规范化 | 同左，必要时自研 Binder（已定见 D2） | 0 |
| 逻辑计划 | DataFusion `LogicalPlan` / `Expr`，**作为唯一的逻辑 IR** | 同左；Cascades memo 内部用自有算子枚举包住 `Expr` | 0 |
| 优化器 | DataFusion `AnalyzerRule` / `OptimizerRule` / `PhysicalOptimizerRule` + 少量 Ferrolap 规则 | Cascades（Memo / Group / GroupExpression，属性 enforcer）+ DPhyp join 枚举 + 写入期统计 + ANALYZE | 2（框架可在阶段 1 后半以影子模式起步，已定见 D4） |
| 物理算子 | DataFusion `ExecutionPlan` 全套 | 继续把 DataFusion 算子当“算子库”复用；热点算子按需自研 | 0 起 |
| 执行调度 | DataFusion pull 式分区流，跑在独立的 CPU tokio 运行时 | Processor 图（Sync / Async 分离）+ 时间片 + 调度组 | 1 |
| 资源治理 | 准入信号量、`FairSpillPool`、超时、`KILL` | 调度组（share + vruntime）→ Resource Group（CPU 权重 / 独占核 / 内存上限 / 并发排队） | 1 / 3 |
| 存储接口 | `TableProvider` 适配 `ferrolap-storage-api`；列存走 DataFusion `DataSourceExec` + `ParquetSource`；文件级 min/max 裁剪 | 增加 runtime filter、聚合下推、granule 索引、预取预算 | 0 起 |
| HSAP / 点查 | 将与存储的 `PointLookup` / `RowStore` / `TableHandle::point_lookup` **升为正式接口**并用替身锁住契约，**不交付生产点查路径**；协议仍走现有 MySQL `COM_QUERY`，不另开点查协议 | 阶段 1 必达 PointLookup 计划与执行（主键等值 / IN，禁止走全表扫描）及按主键的 UPSERT / DELETE；阶段 2 再做行列混存下的计划选择 | 0（正式接口，无生产路径）/ 1 / 2 |
| MV | 不做；只依赖存储的 `SnapshotDiff` | SPJG 改写挂在 Cascades；刷新用 Dynamic Table 增量模型 | 4 |

三条主线的关键判断：

1. **只替换 DataFusion 的“大脑”和“心脏”，保留“手脚”**：解析、逻辑计划、表达式、函数库、物理算子、arrow kernel 都复用；替换优化器（规则式 → Cascades）、执行运行时（tokio 分区流 → Processor 图调度）、catalog 与 MySQL 语义层。
2. **两条迁移都走“孤岛”式渐进**：Cascades 以 DataFusion `LogicalPlan` 为输入、`ExecutionPlan` 为输出，可与 DataFusion 规则优化器 A/B 切换；Processor 调度器先把 DataFusion 子计划整体包成 Async Source，再逐个把算子迁成原生 Processor。
3. **存储接口不依赖 DataFusion**（phase1 §3.3 硬约束）：`ferrolap-storage-api` 用自有的谓词 IR、统计结构和 runtime filter 句柄；`Expr` ↔ IR 的转换只在 `ferrolap-query` 中做。

## 1. 总体架构与阶段划分

### 1.1 一条查询的路径

```text
 MySQL / (PG) 前端                       ferrolap-protocol-*
        │ QueryBackend::execute(sql)
        ▼
 ferrolap-session ── 会话变量 / 当前库 / IdentifierPolicy / SchedulingGroupId / 准入
        │
        ▼
 ┌──────────────── SQL 前端（ferrolap-sql + ferrolap-query） ────────────────┐
 │ 1. Parse      sqlparser::Parser + FerrolapDialect → Statement             │
 │ 2. Classify   DDL / SHOW / SET → 直接执行（不进优化器）                     │
 │ 3. Normalize  IdentifierPolicy：表名敏感、列名不敏感 → 改写成规范名         │
 │ 4. Bind       SessionState::statement_to_plan → DataFusion LogicalPlan     │
 └───────────────────────────────────────────────────────────────────────────┘
        │ LogicalPlan
        ▼
 ┌────────── 优化器（ferrolap-query；阶段 2 起 ferrolap-optimizer） ──────────┐
 │ MVP：Analyzer → OptimizerRule 链 + Ferrolap 规则 → DefaultPhysicalPlanner   │
 │      → PhysicalOptimizerRule 链                                             │
 │ 目标：RBO（复用 DataFusion 规则）→ Cascades（DPhyp 定 join 顺序 → memo 搜索、│
 │      属性 enforcer、MV 改写）→ 直接产出 ExecutionPlan                        │
 └───────────────────────────────────────────────────────────────────────────┘
        │ Arc<dyn ExecutionPlan>
        ▼
 ┌──────────────── 执行（QueryExecutor trait，phase1 §3.5） ──────────────────┐
 │ MVP：DataFusionExecutor —— execute(partition) → RecordBatch 流，CPU 运行时  │
 │ 阶段 1：ProcessorExecutor —— PipelineBuilder 翻译成 Processor 图；           │
 │        CPU 工作线程池（work stealing + 时间片）+ IO 运行时 + 调度组          │
 └───────────────────────────────────────────────────────────────────────────┘
        │ RecordBatch 流（有界通道）
        ▼
 协议层逐批编码（MySQL 文本 / 二进制行）
```

### 1.2 crate 归属（在 phase1 §3.1 的基础上）

| crate | 本文涉及的职责 | 阶段 |
| --- | --- | --- |
| `ferrolap-sql` | `FerrolapDialect`、OLAP DDL AST、`IdentifierPolicy`、AST 级标识符规范化 | 0 |
| `ferrolap-query` | DataFusion 装配（`SessionStateBuilder`）、`CatalogProviderList` / `TableProvider` 适配、`Expr` ↔ 存储谓词 IR 转换、MySQL 兼容函数、`VarProvider`、`QueryExecutor` + `DataFusionExecutor`、MVP 期的 Ferrolap 优化规则 | 0 |
| `ferrolap-stats`（**已定新增**） | 统计信息模型（表 / 列 / 直方图 / MCV / HLL 草图）、合并与估计函数、ANALYZE 作业；不依赖 DataFusion，存储层可直接用它写写入期统计 | 0（模型）/ 2（ANALYZE） |
| `ferrolap-optimizer`（**已定新增**） | Cascades memo、规则、属性、代价模型、DPhyp、MV 改写 | 2（可提前，已定见 D4） |
| `ferrolap-exec`（phase1 已预留） | Processor trait、端口、`PipelineBuilder`、调度器、调度组、内存记账 | 1 |

新增两个 crate 的理由：`ferrolap-stats` 同时被存储层（写入期统计、草图合并）和优化器使用，放进 `ferrolap-query` 会让存储层被迫依赖 DataFusion；`ferrolap-optimizer` 体量大、需要大量计划快照测试，单独成 crate 便于编译隔离。`ferrolap-load` 归数据接入：可以依赖 DataFusion，不得依赖 `ferrolap-query`；`ferrolap-query` 可以依赖 `ferrolap-load`。已定见 D13。

### 1.3 与 phase1 文档的阶段对齐

phase1 草案 v5 已定：MVP 用 DataFusion 规则优化器和 DataFusion 执行；Processor 图调度器在**阶段 1**；Cascades + DPhyp + 写入期统计在**阶段 2**；Resource Group 在**阶段 3**；MV（SPJG 改写 + Dynamic Table）在**阶段 4**。本文遵循这一顺序，只在三处提前（均已定）：

- MVP 后期先上一个 **DPhyp join 重排规则**，以 DataFusion `OptimizerRule` 形式运行（已定见 D3）。DataFusion 55.2 默认规则链里没有基于代价的多表 join 重排：逻辑层只有 `EliminateCrossJoin` 把交叉连接改成内连接，物理层 `JoinSelection` 按统计交换左右输入并选择 `PartitionMode`。这对 TPC-H / SSB 和 BI 生成 SQL 的稳健性影响较大。
- Cascades 框架在阶段 1 后半以**影子模式**起步（已定见 D4）。
- 统计信息的数据模型（`ferrolap-stats`）在 MVP 就定下来，因为存储层 M4 要把它写进 Manifest（phase1 §3.5 已预留 NDV 草图字段）。

另按项目经理 2026-11-13 决定（已定见 D16）：阶段 0 将与存储的点查接口升为正式接口并用替身锁住契约，不交付生产点查路径；阶段 1 必达 PointLookup（主键等值 / IN，禁止全表扫描）及按主键的 UPSERT / DELETE；阶段 2 再做行列混存下的计划选择。协议仍走 MySQL `COM_QUERY`。细节见 §9.8。

## 2. DataFusion 复用边界

### 2.1 总表

**DataFusion 55.2.0 的模块划分（已核实）**：`TableProvider`、`CatalogProvider`、`SchemaProvider`、`CatalogProviderList`、`TableFunctionImpl`、`QueryPlanner`、`PhysicalPlanner`、`ExtensionPlanner`、`PhysicalOptimizerRule`、`Session` 等 trait 定义在 **`datafusion-session`** crate，经 `datafusion-catalog` / `datafusion::catalog` 再导出。Ferrolap 统一从 `datafusion` 门面 crate 引用，不直接依赖子 crate，降低升级成本（phase1 Q7：新版发布后 4 周内升级）。

| 层 | DataFusion 组件（55.2.0 实际名称） | 处理方式 | 说明 |
| --- | --- | --- | --- |
| 解析 | `sqlparser` 0.62（datafusion-sqlparser-rs）的 `Parser`、`Dialect` trait、`MySqlDialect` | **直接复用** | OLAP DDL 通过自定义 `FerrolapDialect` 的 `parse_statement` 钩子扩展，不 fork |
| 解析包装 | `datafusion::sql::parser::DFParser` | 不用 | 它面向 DataFusion 自己的 `CREATE EXTERNAL TABLE` 等扩展；Ferrolap DDL 自己解析 |
| 语义分析 | `SqlToRel`、`ContextProvider`、`ParserOptions`、`ExprPlanner`、`TypePlanner`、`RelationPlanner` | **复用 + 扩展** | 经 `SessionState::statement_to_plan` 调用；`ExprPlanner` / `TypePlanner` 处理 MySQL 特有表达式与类型名（§3.4） |
| 逻辑计划 | `LogicalPlan`、`Expr`、`LogicalPlanBuilder`、`DFSchema`、`TableScan`（55 起含 `statistics_requests` 字段）、`UserDefinedLogicalNode` / `Extension` | **直接复用**，作为唯一逻辑 IR | 不另造逻辑 IR，避免两套 binder；Cascades memo 内部用自有算子枚举包住 `Expr`（§4.2） |
| 分析器 | `AnalyzerRule`（如类型强转） | **直接复用** | 追加 Ferrolap 分析规则处理 MySQL 隐式转换差异（§3.4） |
| 逻辑优化 | `OptimizerRule`；55.2 默认链含 `SimplifyExpressions`、`DecorrelatePredicateSubquery`、`ScalarSubqueryToJoin`、`DecorrelateLateralJoin`、`ExtractEquijoinPredicate`、`EliminateCrossJoin`、`EliminateOuterJoin`、`PushDownFilter`、`PushDownLimit`、`CommonSubexprEliminate`、`OptimizeProjections` 等 | MVP **复用**；阶段 2 **部分替换** | 阶段 2 起这些规则作为 Cascades 之前的 RBO 阶段继续用（去相关、谓词下推、列裁剪），join 重排和物理选择交给 Cascades |
| 物理规划 | `QueryPlanner`、`DefaultPhysicalPlanner`、`ExtensionPlanner` | MVP **复用 + 扩展**；阶段 2 **替换** | 阶段 2 由 Cascades 直接产出 `ExecutionPlan`；`DefaultPhysicalPlanner` 只用于 Cascades 不认识的节点（兜底） |
| 物理优化 | `PhysicalOptimizerRule`；55.2 默认链含 `OutputRequirements`、`AggregateStatistics`、`JoinSelection`、`LimitedDistinctAggregation`、`FilterPushdown`、`WindowTopN`、`EnsureRequirements`（内含 enforce_distribution / enforce_sorting）、`CombinePartialFinalAggregate`、`ProjectionPushdown`、`TopKAggregation`、`HashJoinBuffering`、`LimitPushdown`、`TopKRepartition`、`PushdownSort`、`EnsureCooperative`、`FilterPushdown`（post-optimization）、`SanityCheckPlan` 等 | MVP **复用**；阶段 2 **大部分替换** | 阶段 2 分布 / 排序由 Cascades enforcer 决定；只保留 `FilterPushdown`（动态过滤器）、`ProjectionPushdown`、`LimitPushdown`、`SanityCheckPlan` 等局部整理规则 |
| 物理算子 | `ExecutionPlan` 及实现：`DataSourceExec`、`FilterExec`、`ProjectionExec`、`AggregateExec`、`HashJoinExec`、`SortMergeJoinExec`、`NestedLoopJoinExec`、`CrossJoinExec`、`SymmetricHashJoinExec`、`SortExec`、`SortPreservingMergeExec`、`RepartitionExec`、`CoalescePartitionsExec`、`WindowAggExec` / `BoundedWindowAggExec`、`UnionExec`、`DataSinkExec` 等 | **直接复用**（当作算子库） | 阶段 1 起由 `PipelineBuilder` 翻译成 Processor（§7.6） |
| 物理表达式 | `PhysicalExpr`、`DynamicFilterPhysicalExpr`（动态过滤器） | **直接复用** | MVP 的 runtime filter 依赖它（§9.6） |
| 函数库 | `ScalarUDFImpl`、`AggregateUDFImpl`、`WindowUDFImpl`、`datafusion-functions*`；可选 `datafusion-spark`（Spark 兼容函数，**默认不引入**） | **复用 + 扩展** | MySQL 兼容函数以 UDF 实现，清单受 [`docs/reference/sql/functions.md`](../reference/sql/functions.md) 约束 |
| 计算内核 | arrow 59 compute kernels、`arrow-row` 等 | **直接复用** | |
| 执行运行时 | `TaskContext`、`SendableRecordBatchStream`、tokio 上的分区流、`CooperativeExec` / `EnsureCooperative`（tokio 协作预算） | MVP **复用**；阶段 1 **替换** | 阶段 1 由 Processor 调度器取代 tokio 驱动的分区流（§7） |
| 内存与 spill | `MemoryPool`（`FairSpillPool`、`GreedyMemoryPool`、`TrackConsumersPool`）、`MemoryConsumer`、`MemoryReservation`、`DiskManager`、`SpillManager`、`RuntimeEnv` / `RuntimeEnvBuilder` | **复用 + 扩展** | 阶段 1 实现自定义 `MemoryPool`，按查询 / 调度组分层记账（§8.3） |
| Catalog | `CatalogProviderList`、`CatalogProvider`、`SchemaProvider`、内置 `information_schema` | **自己实现这些 trait**，数据来自 `ferrolap-catalog` | 内置 `information_schema` 不用，由 catalog 动态生成 MySQL 兼容版本 |
| 表 | `TableProvider`（`scan` / `scan_with_args` + `ScanArgs` / `ScanResult`、`supports_filters_pushdown`、`statistics`、`insert_into`、`delete_from`、`update`、`truncate`）、`TableProviderFactory`、`TableFunctionImpl` | **扩展** | `FerrolapTable`（§9.3）；`FILES()` 用 `TableFunctionImpl` |
| 写入 | `DataSink`、`DataSinkExec`、`InsertOp` | **扩展** | INSERT 走 `DataSink`，内部只持有 `TableWriter`；`finish()` 交回 `PendingCommit`，提交权在语句结束处的 coordinator（已定见 O10） |
| 统计 | `Statistics`、`ColumnStatistics`、`Precision`；55 新增 `StatisticsRequest`、`StatisticsRegistry` / `StatisticsProvider`、`PhysicalOptimizerContext::statistics_registry` | MVP **扩展**；阶段 2 由 `ferrolap-stats` 主导 | MVP 通过 `StatisticsProvider` 向 `JoinSelection` 等注入 NDV（§5.6） |
| 会话变量 | `VarProvider` | **扩展** | `@@xxx` 系统变量 |
| 计划序列化 | `datafusion-proto` | 阶段 1 使用 | 阶段 1 序列化 DataFusion 物理计划，并用 datafusion-proto 扩展节点承载 Exchange 与 Ferrolap 扫描（已定见 §11.3 QE-1）；自有 IR 后续替换 |

### 2.2 替换的部分与原因

| 被替换 | 替换为 | 原因 |
| --- | --- | --- |
| join 重排 / 物理选择（DataFusion 规则） | Cascades + DPhyp | DataFusion 没有基于代价的多表 join 枚举；`JoinSelection` 只做局部交换和 `PartitionMode` 选择。分布式阶段需要对 shuffle / broadcast / colocate / bucket 做全局权衡，这需要 Cascades 式代价搜索 |
| `EnsureRequirements` 的分布 / 排序补全 | Cascades 属性 enforcer | 规则式补全只看局部需求，无法比较“一次 shuffle 供多个算子共用”和“broadcast”的全局代价 |
| tokio 分区流执行 | Processor 图调度器 | tokio 是协作式调度，CPU 重任务会占住线程；DataFusion 用 `EnsureCooperative` / tokio 预算缓解，但没有查询间公平、时间片、优先级和调度组（架构决策文档风险 8） |
| `DefaultPhysicalPlanner` | Cascades 实现规则直接产出 `ExecutionPlan` | 物理算子选择要纳入代价比较 |
| DataFusion 标识符规范化 | `IdentifierPolicy` | DataFusion 只有“未加引号的全转小写（`enable_ident_normalization = true`）”和“全部大小写敏感（`false`）”两档，没有“表名敏感、列名不敏感”的 MySQL 语义（已核实：55.2 的 `Column` / `DFSchema` 没有大小写不敏感解析选项） |
| DataFusion 内存 catalog、`information_schema` | `ferrolap-catalog` 适配 | 元数据以 MetaStore 为准 |

### 2.3 扩展点清单

| 扩展点 | Ferrolap 实现 | 阶段 |
| --- | --- | --- |
| `CatalogProviderList` / `CatalogProvider` / `SchemaProvider` | `FerrolapCatalogList`：`internal` catalog → database → table | 0 |
| `TableProvider` | `FerrolapTable`：持有 `TableMeta` 和本查询固定的 `Snapshot`；实现 `scan_with_args`、`supports_filters_pushdown`、`statistics`、`insert_into`、`truncate` | 0 |
| `TableFunctionImpl` | `FILES()`；阶段 2 的 `table_stats()` 诊断函数 | 0 / 2 |
| `DataSink` | `FerrolapSink`：持有 `TableWriter` 写文件；成功则 `finish()` 交回 `PendingCommit`，失败则 `abort()`；不自行 begin/commit（已定见 O10） | 0 |
| `ScalarUDFImpl` / `AggregateUDFImpl` | MySQL 兼容函数（`ifnull`、`date_format`…）；阶段 1 的 `bitmap_*`、`hll_*` 聚合 | 0 / 1 |
| `ExprPlanner` / `TypePlanner` | MySQL 运算符与类型名（`DIV`、`<=>` 等若 sqlparser 已产出对应 AST 则无需处理，**待逐项核实**）；`DATETIME` → `Timestamp(µs)` | 0 |
| `VarProvider` | `@@session.*` / `@@global.*` | 0 |
| `AnalyzerRule` | `MySqlCoercionRule`：MySQL 与 DataFusion 隐式转换差异，按兼容清单逐条加 | 0 |
| `OptimizerRule` | `DphypJoinReorder`（已定见 D3）、`BucketPruningHint`、`AggPushdownToScan`（count/min/max 走 Manifest 统计） | 0（后期） |
| `PhysicalOptimizerRule` | `ScanPrefetchHint`；阶段 1 分布式前的 `ExchangePlacement` 过渡规则 | 0 / 1 |
| `StatisticsProvider` / `StatisticsRegistry` | `FerrolapStatsProvider`：从 `ferrolap-stats` 注入 NDV、直方图选择率 | 0（后期） |
| `UserDefinedLogicalNode` + `ExtensionPlanner` | 阶段 1：`PointLookup`、`Exchange`、跨节点 `RuntimeFilterBuild` / `Probe`；阶段 4：`MvScan` | 1 / 4 |
| `QueryPlanner` | 阶段 2：`CascadesQueryPlanner` 替换 `DefaultPhysicalPlanner` 入口 | 2 |
| `MemoryPool` | 阶段 1：`HierarchicalMemoryPool`（进程 → 调度组 → 查询 → 算子） | 1 |

### 2.4 升级与隔离策略

- **只在少数 crate 接触 DataFusion**：允许直接依赖 DataFusion 的集合为 `ferrolap-query`、`ferrolap-optimizer`（阶段 2 起）、`ferrolap-exec`（阶段 1 起）、`ferrolap-storage-columnar`（只用 `DataSourceExec` / `ParquetSource` / `FileScanConfig`）、以及 `ferrolap-load`（数据接入，已定见 A2 / D13）。**依赖方向**：`ferrolap-load` **可以**依赖 DataFusion，**不得**依赖 `ferrolap-query`；`ferrolap-query` 可以依赖 `ferrolap-load`。列映射与 `where` 由调用方注入与查询同一份 `FunctionRegistry` / `SessionState`，在 load 内编成 `PhysicalExpr`，不经过 `ferrolap-query`。禁止依赖 DataFusion 的集合：`ferrolap-types`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-protocol`、`ferrolap-stats`、`ferrolap-sql`。phase1 §3.3 的 CI 依赖方向检查须覆盖上述允许集与禁止集，并检查 `ferrolap-load` 不得依赖 `ferrolap-query`。
- **适配代码集中**：对 DataFusion 物理节点的 downcast（如识别 `HashJoinExec` 以翻译成 Processor）集中在 `ferrolap-exec::df_adapter`，升级时只改这一处。
- **55.x 已观察到的 API 变动**（升级检查表）：`TableProvider` 系列 trait 移到 `datafusion-session`；`ExecutionPlan::properties` 返回 `&Arc<PlanProperties>`；新增 `replace_children`、`input_distribution_requirements`、`with_new_children_and_same_properties` 等方法；`Distribution::HashPartitioned` 自 55.0 起 deprecated，改用 `Distribution::KeyPartitioned`；`EnforceDistribution` / `EnforceSorting` 收进 `EnsureRequirements`。DataFusion 物理层仍在快速演进，Ferrolap 自研部分不应深度继承其物理优化规则。
- **上游贡献优先**：列名大小写不敏感解析、hash join spill 等能进上游的优先提 PR，而不是 fork。

## 3. SQL 前端

### 3.1 解析

- `FerrolapDialect` 实现 sqlparser 的 `Dialect` trait：`parse_statement` 钩子拦截 `CREATE TABLE ... DUPLICATE KEY / PRIMARY KEY / UNIQUE KEY / DISTRIBUTED BY / PROPERTIES`、DataFusion 不支持的 `SHOW` 变体、`ANALYZE TABLE`（阶段 2）、`CREATE DYNAMIC TABLE`（阶段 4，MVP 报 `Unsupported`）；其余返回 `None`，按与 `MySqlDialect` 相同的标识符 / 引号规则继续解析。
- 多语句：`Parser::parse_sql` 返回 `Vec<Statement>`，逐条执行（`CLIENT_MULTI_STATEMENTS`）。
- Hint：`/*+ SET_VAR(k=v) */` 在阶段 0 只识别 `SET_VAR`，覆盖本语句的会话变量；join hint 放到阶段 2。sqlparser 0.62 是否保留优化器 hint 注释**待核实**，不保留则在解析前预扫描。

### 3.2 语句分类

| 类别 | 处理 |
| --- | --- |
| DDL（库表）、`TRUNCATE` | `ferrolap-session` 直接调用 catalog / 存储，不进优化器 |
| `SHOW` / `DESC` / `USE` / `SET` | 直接执行；`SHOW` 结果以 `RecordBatch` 返回 |
| `SELECT` / `INSERT` / `EXPLAIN` | 进入绑定和优化。全部仍走现有 MySQL `COM_QUERY`，不另开点查协议 |
| 按主键的 UPSERT / DELETE（阶段 1） | 同样经 `COM_QUERY` 进入绑定和优化，执行走 `RowStore::apply`（或等价写入路径，§9.8）；语法为 MySQL 兼容语法，具体句型以产品 / 兼容清单为准 |
| 进程内 `KILL [QUERY] id` | 通过查询注册表按 QueryId 取消（§7.8） |
| 经 MySQL 协议的 `SHOW [FULL] PROCESSLIST`、`KILL [QUERY\|CONNECTION] id` | 以握手连接编号列出或终止连接，`KILL QUERY` 仅取消当前语句（Q13、§7.8） |

### 3.3 标识符规则（phase1 §6.8 的实现细化）

已决策：MySQL 会话下库名、表名大小写敏感，列名、别名不敏感，输出保留定义时的写法。DataFusion 55.2 没有对应模式，实现如下：

1. 会话关闭 DataFusion 规范化：`ParserOptions.enable_ident_normalization = false`（配置项 `datafusion.sql_parser.enable_ident_normalization`）。此时 DataFusion 对所有标识符大小写敏感。
2. **表名**：大小写敏感，无需改写，`SchemaProvider::table` 精确匹配。
3. **列名 / 别名**：在 `SqlToRel` 之前做一次**作用域感知的 AST 改写**（`sqlparser::ast::VisitorMut`）：
   - 按 FROM 子句建立作用域（表别名 → 列集合，含派生表、CTE、`USING` 合并列）；
   - 对每个列引用（未加引号或反引号引用）做大小写不敏感查找，唯一命中时改写成 catalog 中的规范名（定义时写法）；多个命中报 MySQL 1052 “ambiguous”；
   - SELECT 别名：记录定义写法，`ORDER BY` / `HAVING` 中对别名的引用同样不敏感匹配并改写；
   - 输出列名保持用户写法（MySQL 中 `SELECT A FROM t` 输出列名为 `A`），改写时补 `AS <原写法>`。
4. 风险：AST 级作用域分析与 DataFusion 绑定逻辑重复，边界情况（相关子查询、`NATURAL JOIN`、`GROUP BY` 序号、`SELECT *` 展开）需要大量 `.slt` 覆盖。已定方案见 **D2**。

PG 会话（阶段 3）用 `PgPolicy`：直接打开 `enable_ident_normalization`，不做 AST 改写。

**虚拟库 `information_schema` 的名称匹配（架构师 2026-12-13 裁定，M7）**：上列库名、表名大小写敏感的规则继续适用于用户库和用户表。虚拟库名 `information_schema`，以及该库中的三张虚拟视图名 `schemata`、`tables`、`columns`，按 ASCII 大小写不敏感匹配，反引号引用与未加引号相同。`INFORMATION_SCHEMA`、`Information_Schema`、`TABLES`、`COLUMNS`、`SCHEMATA` 都解析到对应的虚拟对象。匹配成功后改写成规范小写名，再按现有精确匹配绑定和注册；会话当前库若因此选定虚拟库，也保存为规范小写 `information_schema`。视图名的大小写不敏感只在库名已经解析为虚拟库时生效。`USE`、连接时选择默认库、限定名查询、当前库为虚拟库时的未限定查询，以及 `SHOW [FULL] COLUMNS`、`DESC`、`DESCRIBE`，使用同一规则。`SHOW DATABASES` 和结果中的库名、视图名仍输出规范小写。谓词里的字符串（例如 `TABLE_SCHEMA = 'information_schema'`）不是标识符，不因本条折叠。用户库名、用户表名，以及用户库中的 `TABLES` 这类表名，仍精确匹配。未实现的虚拟视图（例如 `views`、`VIEWS`）仍返回表不存在。`CREATE DATABASE` 不得创建与 `information_schema` 仅大小写不同的用户库。本次只裁定名称匹配，不改生产代码，也不裁定 `ALTER TABLE ADD/DROP COLUMN`。决策记录：`docs/design/decisions/2026-12-13-m7-information-schema-case.md`。

### 3.4 类型与表达式的 MySQL 语义

- 类型名映射在 `TypePlanner`：`DATETIME` → `Timestamp(Microsecond, None)`，`STRING` → `Utf8`；`TINYINT(1)` 仍为 `Int8`，不当作布尔（**建议**）。
- 字符串：`ParserOptions.map_string_types_to_utf8view` 打开后得到 `Utf8View`（性能更好），协议层编码前需要 cast（phase1 §6.4 已规定）。已定：QE-1 用 TPC-H / ClickBench 对比后再定，倾向开启（D14）。
- 运算语义差异逐条进兼容清单，例如：整数 `/` 在 MySQL 返回 DECIMAL，DataFusion 返回整数；字符串与数字比较的隐式转换；NULL 默认排序（MySQL 升序时 NULL 在前，可通过 `ParserOptions.default_null_ordering` 设置，能否完全表达**待核实**）。MVP 只处理 TPC-H / SSB / ClickBench 和常见 BI 探测会触发的差异，通过 `MySqlCoercionRule` 和 UDF 实现。

**`DatabaseMetaData` 规划失败（架构师 2026-12-13 裁定，M7）**：大小写匹配落地后，`getTables` 和 `getColumns` 不再因大写 `INFORMATION_SCHEMA` 返回 1049，而是在规划阶段返回 1210 / HY000。

`getTables` 的 `HAVING` 没有 `GROUP BY`。未限定的 `TABLE_TYPE` 若与 SELECT 列表中的别名同名，按该别名解释，也就是把源列 `BASE TABLE` 映射成 `TABLE` 或 `SYSTEM TABLE` 的 `CASE`，不按源列 `information_schema.tables.TABLE_TYPE` 解释。限定名仍指源列。没有 `GROUP BY`、也没有聚合时，这种 `HAVING` 作为投影之后的行过滤生效，不因缺少 `GROUP BY` 而报错。同一语句 `ORDER BY` 中未限定且与该别名同名的 `TABLE_TYPE` 也按别名解释。`WHERE` 和 `GROUP BY` 不因本条改成别名优先。`IN` 列表中的 `NULL` 不使语句失败。

`getColumns` 抓包中的 `LOCATE` 都是两参数 `LOCATE(substr, str)`。本次兼容范围是这一形式：第一个参数是子串，第二个参数是被搜索的字符串；返回第一次出现的 1 起始字符位置，未找到返回 0；任一参数为 NULL 时返回 NULL；空子串在被搜索字符串非 NULL 时返回 1。函数名大小写不敏感。三参数形式不在抓包中，本次不要求实现，也不把它定为不支持。不能直接套用参数顺序相反的已有子串位置函数。

同一条 `getColumns` 语句里尚未执行到的语法纳入本次裁定，范围限于抓包已经出现的写法。`IF` 已注册，保持现有三参数语义。`CONCAT` 和 `UPPER` 在当前构建中可用，这些语句要求它们能够规划并执行，不借这次扩展其他字符串函数。9.7.0 在 `IS_NULLABLE` 的等值比较和 `EXTRA` 的 `LIKE` 上写了 `COLLATE utf8mb4_general_ci`。表达式上的这一 `COLLATE` 必须被接受，不能报不支持的语法节点；该校对规则下的比较对 ASCII 字母大小写不敏感。其他校对规则名称本次不纳入。没有 `COLLATE` 的谓词字符串比较不因本条改变。

虚拟视图在 `information_schema.tables` 中的 `TABLE_TYPE` 仍为 `SYSTEM VIEW`。按别名过滤后，`getTables` 对 `information_schema` 且类型列表为 `'VIEW','SYSTEM TABLE','TABLE'` 的调用，仍可能得到 0 行。本条不改这个 `TABLE_TYPE` 取值。规划成功不等于 `getTables`、`getColumns` 的结果已经符合预期。本次只写设计，不改生产代码，不裁定 `ALTER TABLE ADD/DROP COLUMN`，也不是图形客户端验收。决策记录：`docs/design/decisions/2026-12-13-m7-jdbc-metadata-planning.md`。

**`information_schema` 的 `getTables` 返回 0 行（架构师 2026-12-13 裁定，M7）**：规划实现后的重测中，Connector/J 8.4.0 和 9.7.0 的六个 `DatabaseMetaData` 调用都没有抛 `SQLException`。用户库 `m7_jdbc_metadata` 的 `getTables` 返回 1 行，`TABLE_NAME=orders`，`TABLE_TYPE=TABLE`。`information_schema` 的 `getTables` 返回 0 行。两版抓包原文都是 `WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null)`。探测后的直连查询显示，`columns`、`schemata`、`tables` 的源列 `TABLE_TYPE` 都是 `SYSTEM VIEW`，套上驱动的 `CASE` 别名后仍是 `SYSTEM VIEW`，不在上述列表里。上一段保留 `SYSTEM VIEW`，是当时没有裁定这个结果；本段取代那一保留。

这次 `information_schema` 的 `getTables` 必须返回 `columns`。该调用按表名 `columns` 查找，类型列表包含 `VIEW`。`columns` 是已经提供的虚拟视图，同一轮里对 `information_schema.columns` 的 `getColumns` 返回了 22 行。对象存在、列元数据可读，而按包含 `VIEW` 的类型列表列举时得到 0 行，客户端会把它当成不存在。0 行不能保留。`schemata` 和 `tables` 与 `columns` 使用同一源列取值，适用同一规则。

改的是源列 `TABLE_TYPE`。三张虚拟视图在 `information_schema.tables` 中的 `TABLE_TYPE` 从 `SYSTEM VIEW` 改为 `VIEW`。不采用只改驱动别名能看到的取值：抓包中的别名是驱动发出的 `CASE`，`ELSE` 分支返回源列，服务端不能在不改源列、也不改写客户端语句的情况下单独改变别名结果。也不在 `HAVING` 里把 `SYSTEM VIEW` 当作 `VIEW` 匹配：那样即使留下这一行，返回给客户端的 `TABLE_TYPE` 仍是 `SYSTEM VIEW`，不是该调用请求的类型。用户表的源列仍为 `BASE TABLE`，用户库 `getTables` 的别名结果仍为 `TABLE`。

直接查询 `information_schema.tables` 时，这三张虚拟视图的 `TABLE_TYPE` 也改为 `VIEW`，不再是 `SYSTEM VIEW`。源列和别名使用同一个生成值，不保留两套取值。用户指南 `docs/user-guide/connect.md` 中「这三张虚拟表自身的 `TABLE_TYPE` 为 `SYSTEM VIEW`」要在实现落地时改成 `VIEW`。本裁定只写设计，不改该用户指南，也不改生产代码。

`getSchemas` 的 0 行来自驱动自身：8.4.0 在前后标记之间没有向服务端发 SQL；9.7.0 发出的是 `INFORMATION_SCHEMA.SCHEMATA WHERE FALSE`。这不是服务端漏返回，不纳入本条。`getColumns` 的行数只记录，尚未逐列比对。本条不把 Connector/J、Go 驱动或图形客户端写成已经验收通过，也不裁定 `ALTER TABLE ADD/DROP COLUMN`。决策记录：`docs/design/decisions/2026-12-13-m7-jdbc-metadata-system-view.md`。

**`DatabaseMetaData` 覆盖探测中的新失败（架构师 2026-12-13 裁定，M7）**：更多方法探测的基线是 `258253983e7fdc5f90070cac3ef7886e6b1e0cde`，其父提交是 `448e3c8838b324fe09dd9b6b67fc690172f93c5a`。构建来源是父提交 `448e3c8`。Connector/J 8.4.0 和 9.7.0 的探测不是图形客户端验收。

M7 必须补上 `information_schema.statistics`、`key_column_usage`、`table_constraints`、`referential_constraints`，使 `getPrimaryKeys`、`getIndexInfo`、`getImportedKeys`、`getExportedKeys`、`getCrossReference` 不再因 1146 失败。这四张虚拟视图名与已有三张一样，在虚拟库内按 ASCII 大小写不敏感匹配，驱动发出的大写名可以解析。`information_schema.tables` 和虚拟库的 `SHOW TABLES` 列出它们，`TABLE_TYPE` 为 `VIEW`。列、行来源和空结果见决策记录。没有主键时，`getPrimaryKeys` 返回 0 行。`DUPLICATE KEY` 的排序列不是主键，也不作为索引行列出。当前没有外键，外键类调用在视图存在后返回 0 行，不再返回 1146。阶段 0 仍不支持创建 `PRIMARY KEY`、`UNIQUE KEY` 和外键；本条只补元数据视图，不开放这些建表能力。

`ROUTINES` 和 `PARAMETERS` 不纳入 M7。`getProcedures`、`getFunctions`、`getProcedureColumns`、`getFunctionColumns` 保持 1146 / 42S02。产品没有存储过程和存储函数，M7 不为此增加这两张虚拟视图。

8.4.0 的 `getVersionColumns` 必须支持抓包中的单参数 `LCASE`。它是 `LOWER` 的别名：一个字符串参数，返回小写字符串，参数为 NULL 时返回 NULL，函数名大小写不敏感。抓包写法是 `LCASE(DATA_TYPE)`，并与小写字面量比较。不借这次扩展其他字符串函数。该语句的条件是 `EXTRA LIKE '%on update CURRENT_TIMESTAMP%'`，当前 `EXTRA` 为空串，规划成功后该调用应为 0 行。9.7.0 的同一调用不含 `LCASE`，已经未抛错并返回 0 行。`PARAMETERS` 语句里的 `LCASE` 在表缺失时没有执行到；本条支持 `LCASE`，但不因此把 `PARAMETERS` 纳入 M7。

`getBestRowIdentifier(orders)` 的 0 行不改服务端。8.4.0 的 `SHOW COLUMNS` 已返回 3 行，0 行是驱动过滤后的结果。9.7.0 查询 `COLUMN_KEY = 'PRI'`，而 `orders` 是 `DUPLICATE KEY (id)`，排序列的 `COLUMN_KEY` 为 `MUL`，服务端 0 行符合该条件。不要把 `DUPLICATE KEY` 改成 `PRI`。

整数列 JDBC `DECIMAL_DIGITS` 为 null、直连 `NUMERIC_SCALE` 为 0，不改服务端。整数的 `NUMERIC_SCALE` 保持 0。这个差别来自驱动对整数小数位数的呈现，不是服务端把小数位数写错。

用户库 `getTables` 且 `tableNamePattern=col%` 返回 0 行，因为库里只有 `orders`，不改。`getTableTypes` 和 `getTypeInfo` 没有服务端 SQL。`getSchemas` 的 0 行仍是驱动自身行为。本条不把 Connector/J、Go 驱动或图形客户端写成已经验收通过，也不实现或裁定 `ALTER TABLE ADD/DROP COLUMN`。决策记录：`docs/design/decisions/2026-12-13-m7-jdbc-metadata-coverage.md`。

label 预占失败时沿用元数据 §3.6.3 的 `AlreadyExists(Label { db, label, existing_txn, existing_state })`（`retryable=false`），协议层按 MVP §6.6 映射：

| 逻辑错误 | MySQL errno | SQLSTATE | 消息 |
| --- | --- | --- | --- |
| AlreadyExists（Label） | 1105 | HY000 | `label '<label>' already used by txn <id> (<state>)` |

### 3.5 预处理语句（phase1 M7）

`COM_STMT_PREPARE` 时解析、绑定为带 `Placeholder` 的 `LogicalPlan` 并缓存；`EXECUTE` 时用 `LogicalPlan::with_param_values` 代入参数后再优化。“优化后计划缓存 + 参数敏感性标记”**建议**放到阶段 3 以后。

### 3.6 FLOAT/DOUBLE 比较（WHERE / 谓词求值）

架构师于 2026-11-28 定案（门禁 A）：FLOAT/DOUBLE 比较（WHERE / 谓词求值，含残余 `FilterExec`）采用与存储 r3.20 §8.6 相同的 IEEE-754 **数值序**，不是 Arrow totalOrder，也不是位型序。决策记录：`docs/design/decisions/2026-11-28-m4-float-cmp-executor.md`。本条是产品语义；在落地之前，不得把 DataFusion / Arrow 的库行为说成已冻结的产品语义。

1. 符号零：`-0.0` 与 `+0.0` 比较相等。`col = 0`、`col = -0`、`col > -0`、`col < +0` 与把两个零看成同一个 0 一致。不必改 DataFusion 已有的 normalize。
2. ±Inf：作为可比较端点。`-Inf < 有限（含次正规）< +Inf`。`col > +Inf` 与 `col < -Inf` 不为 TRUE。
3. 次正规：按普通有限值比较。
4. NaN（任意载荷，含 `-NaN`）：`=`、`<`、`<=`、`>`、`>=` 的结果都不是 TRUE。本片定成 IEEE 关系运算的 **FALSE**，不定成 SQL UNKNOWN。特别地，`NaN = NaN` 不为 TRUE（即使位型相同，即使是 `CAST('NaN' AS DOUBLE)`）。若将来改 UNKNOWN，必须显式改文档并重做 `<>` / `NOT` 的裁剪表。
5. `<>` / `!=` / `NOT (col = x)`：在 FALSE 口径下，`NaN <> x` 为 TRUE（含 `NaN <> NaN`）。NULL 比较仍是 UNKNOWN，WHERE 只保留 TRUE。`<>` 与 `NOT (=)` 对非 NULL 行应同真假。
6. 跨类型常量：提升必须与执行器实际 CAST 一致。FLOAT 列对 FLOAT 常量在 f32 域比较，或先 `f64::from(f32)` 再按 DOUBLE 比（对 f32 值域等价）。DOUBLE 列：整数 / FLOAT 常量提升为 f64 后再比（与 DataFusion `numerical_coercion` 一致的路径可接受）。列被 CAST 成 DECIMAL / 字符串再比的谓词，不得做文件级 min/max 裁剪，除非另证与 `StatValue::F64` 数值序相同。
7. 以上只是谓词比较，不是 MIN/MAX 聚合。聚合语义本片不定。附带事实（不影响本片）：DataFusion 的 MIN/MAX 走 totalOrder，可能返回 NaN，与存储 Q10「NaN 不进边界」不同；这只是依赖库现状，不是本片冻结的产品语义。将来开 S10 必须先对齐。

实现：在比较进入 Arrow totalOrder 之前拦截或包装。查询会话在 TypeCoercion 之后、以及在 `SimplifyExpressions` 之前的优化轮次中，把 FLOAT/DOUBLE 的比较、`IN`（含 `IN (SELECT …)`）、`BETWEEN` 改写成内部 IEEE 关系运算（不注册为 SQL 函数，不是产品语法）。残余 `FilterExec`、常量折叠、`IN` 走同一条路。浮点 `IN (SELECT …)` 把外侧行下推到子查询叶子，按常量键做左外连接，并用「右侧键是否存在」生成行存在标志；相关过滤合入该标志并留在聚合等算子之下，不得删掉无匹配的外侧行。无分组聚合在输入为空时仍产出一行（例如 `MAX` 为 NULL），这视为子查询结果而不是空集。窗口函数先在原右侧行集与分区上计算；若窗口之下仍有相关引用，则按外侧行号隔离分区，并在同一条流水线上仅当该行仍有效时求值窗口参数、分区键与 LIMIT 排序键，既避免对淘汰行执行这些表达式，也保留右侧为空的外侧行。`DISTINCT` / `DISTINCT ON` 在绑定相关过滤后按外侧行保留去重，并保留选择列表中的计算列与别名；去重键、组内排序键以及子查询选择列表（含普通投影、聚合参数、聚合内部排序键与分组键）也仅在行仍有效时求值。子查询输出用独立列名保留列身份，避免与外侧列或右侧原列同名时绑错；右侧多表同名列在接入外侧行时也用内部唯一名保留原限定身份。生成的右侧别名、内部列名与连接辅助键须避开外侧 schema 中已有的关系名和列名。字面量 LIMIT/OFFSET 按层保留各自的排序与截断，在同一条流水线上按一次算出的行号分区应用，不把多层边界压成最外层排序。匹配、NULL 与行存在标志沿这条流水线聚合，不再把外侧行送到第二条执行分支按独立编号接回，也不用浮点相等去接回；成员比较不做成等值连接键。简单 `CASE` 的隐式相等同样走这条 IEEE 路径。

专项验收：必须有执行器单元测试与 SQL/SLT 表格式用例，至少锁住 ±0、±Inf、规范 qNaN、不同载荷 NaN、`-NaN`、次正规、NULL、整数常量、FLOAT vs DOUBLE 常量；断言 `=` / `<>` / `<` / `>`，以及 `isnan`（若函数可见）。对齐之前用这张表暴露与默认 DataFusion 的差异（尤其 `+NaN > +Inf`、`-NaN < -Inf`、`NaN = NaN`）。合入门禁：这三种默认库行为不得再出现在 WHERE 真值里。

Parquet 页 / row group 级统计裁剪：若仍按 totalOrder 跳过，会与执行器不一致。对此保持保守：浮点比较不交给 `ParquetSource` 做统计跳过，由残余 Filter 按本条数值序求值。文件级浮点裁剪在执行器已按本条对齐、且结果等价矩阵通过之后打开（规则见存储 r3.21 §8.6）；下推种类仍为 `Inexact`，有残余过滤时不把 `LIMIT` 传给扫描。不打开 S10。

树内没有 `IS NAN` 语法，也没有 `ScanPredicate::IsNan`。DataFusion 的 `isnan()` 因默认 Session 特性很可能可调用，但不在 `docs/reference/sql/functions.md` 兼容清单里。本片不引入 `IS NAN`，也不把它写成产品承诺。

## 4. Cascades 优化器

### 4.1 设计目标与参考

- 骨架：Memo / Group / GroupExpression；用 task 栈驱动的自顶向下搜索（`OptimizeGroupTask`、`OptimizeExpressionTask`、`ExploreGroupTask`、`ApplyRuleTask`、`EnforceAndCostTask`、`DeriveStatsTask` 等）；物理属性 = 分布 + 排序。
- join 枚举用 DPhyp（Moerkotte & Neumann, SIGMOD 2008）：表数超过阈值时用 DPhyp 定 join 顺序，否则 join 重排在 Cascades 内用变换规则完成；csg-cmp 对数超过上限时简化超图；随后由 Cascades memo 选物理算子。
- 统计采用“写入期维护统计”，辅以 ANALYZE（§5）。

### 4.2 IR：Memo 中的算子

Cascades 输入是 RBO 之后的 DataFusion `LogicalPlan`，输出是 `Arc<dyn ExecutionPlan>`。memo 内部用自有枚举，原因：(1) memo 需要“子节点是 GroupId”的表示，而 `LogicalPlan` 的子节点是 `Arc<LogicalPlan>`；(2) 搜索期要大量生成物理候选，直接构造 DataFusion `ExecutionPlan` 成本高、属性计算重。

```rust
// ferrolap-optimizer（伪代码）
pub struct GroupId(u32);
pub struct ExprId(u32);

/// 逻辑算子：只保存本节点自身参数，子节点用 GroupId 表示
pub enum LogicalOp {
    Scan { table: TableRef, projection: Vec<usize>, filters: Vec<Expr>, fetch: Option<usize> },
    Filter { predicate: Expr },
    Project { exprs: Vec<Expr> },
    Join { join_type: JoinType, on: Vec<(Expr, Expr)>, filter: Option<Expr> },
    Aggregate { group_by: Vec<Expr>, aggs: Vec<Expr>, phase: AggPhase },  // Single / Local / Global
    Sort { exprs: Vec<SortExpr>, fetch: Option<usize> },
    Limit { skip: usize, fetch: Option<usize> },
    Window { exprs: Vec<Expr> },
    Union { all: bool },
    CteProducer { id: CteId }, CteConsumer { id: CteId },   // CTE 复用
    MultiJoin { /* DPhyp 的超图输入 */ },
    Opaque { plan: Arc<LogicalPlan> },                       // Cascades 不认识的节点：整体当叶子
}

/// 物理算子：同样只存参数；最后由 PlanExtractor 转成 DataFusion ExecutionPlan
pub enum PhysicalOp {
    TableScan { .. }, Filter { .. }, Project { .. },
    HashJoin { mode: JoinDistMode /* Broadcast | Shuffle | Colocate | Bucket */, build_side: Side, .. },
    SortMergeJoin { .. }, NestedLoopJoin { .. },
    HashAgg { phase: AggPhase, .. }, StreamAgg { .. },
    Sort { .. }, TopN { .. }, Limit { .. }, Window { .. }, Union { .. },
    Exchange { dist: DistributionSpec },     // enforcer 产生：Gather / Hash / Broadcast / RoundRobin
    LocalSort { .. },                         // enforcer 产生
    Opaque { plan: Arc<dyn ExecutionPlan> },
}

pub struct GroupExpression {
    op: Operator,                      // Logical(LogicalOp) | Physical(PhysicalOp)
    children: SmallVec<[GroupId; 2]>,
    applied_rules: RuleBitSet,         // 防止同一规则重复作用
    /// 每个“请求属性”下的最优子属性组合与代价
    best_by_required: HashMap<PhysicalProps, (Cost, Vec<PhysicalProps>)>,
}

pub struct Group {
    id: GroupId,
    logical_exprs: Vec<ExprId>,
    physical_exprs: Vec<ExprId>,
    logical_props: LogicalProps,       // 输出列、约束（唯一键 / 外键 / 非空）、等价类
    stats: Option<Arc<GroupStats>>,    // 行数、列统计（§5.5）
    winners: HashMap<PhysicalProps, Winner>,   // 请求属性 → 最优 GroupExpression 与代价
    explored: bool,
}

pub struct Memo {
    groups: Vec<Group>,
    exprs: Vec<GroupExpression>,
    dedup: HashMap<GroupExprKey, ExprId>,   // (算子指纹, children) → 去重
}
```

- **复用 `Expr`**：谓词、投影、聚合表达式继续用 DataFusion `Expr`，规则里直接用 DataFusion 的表达式工具（`split_conjunction`、`ExprSimplifier` 等）。
- **去重与合并**：GroupExpression 按（算子指纹，子 GroupId 列表）去重；两个 Group 被证明等价时合并。
- **`Opaque`**：Cascades 尚未建模的节点（递归 CTE、`Unnest`、扩展节点等）整体作为叶子 Group，内部仍由 DataFusion 规划。这样 Cascades 可以逐步覆盖，不会因为一个不认识的节点让整条查询退回旧路径。

### 4.3 规则体系

| 类别 | 作用 | 首批规则 |
| --- | --- | --- |
| RBO 改写（Cascades 之前，在树上一次性执行） | 去相关、谓词下推、列裁剪、常量折叠、外连接消除、子查询改写 | 复用 DataFusion `OptimizerRule` 默认链（去掉 join 重排相关部分）；补充：谓词推导（等值传递 `a=b AND b=5 ⇒ a=5`）、聚合下推过 join（eager aggregation，阶段 2 后期） |
| 转换规则（逻辑 → 逻辑，进 memo） | 扩展搜索空间 | `JoinCommutativity`、`JoinAssociativity`（仅 join 数 ≤ 穷举阈值时启用）、`JoinLeftAsscom`、`AggSplit`（单阶段 → Local/Global 两阶段）、`AggPushDownJoin`（阶段 2 后期）、`PushLimitThroughUnion`、`MvRewrite*`（§6） |
| 实现规则（逻辑 → 物理） | 选择物理算子 | `Scan→TableScan`、`Join→HashJoin / SMJ / NLJ`、`Agg→HashAgg / StreamAgg`（输入有序时）、`Sort→Sort / TopN`、`Window→Window` 等 |
| 属性 enforcer | 满足父算子的属性要求 | 分布：插入 `Exchange(Gather / Hash(keys) / Broadcast)`；排序：插入 `LocalSort`，多分区有序合并用 `SortPreservingMerge` |

规则接口：

```rust
pub trait Rule: Send + Sync {
    fn name(&self) -> &'static str;
    fn kind(&self) -> RuleKind;                    // Transformation | Implementation
    fn pattern(&self) -> &Pattern;                 // 例如 Join(Any, Any)
    fn promise(&self, expr: &GroupExpression) -> i32 { 0 }   // 越大越先应用
    fn check(&self, binding: &Binding, ctx: &OptContext) -> bool { true }
    fn apply(&self, binding: &Binding, ctx: &mut OptContext) -> Vec<NewExpr>;
}
```

### 4.4 物理属性

```rust
pub struct PhysicalProps {
    pub dist: DistributionSpec,  // Any | Single | Hash { keys, buckets, kind } | Broadcast | RoundRobin
    pub order: Vec<SortKey>,     // 空 = 不要求
}
pub enum HashKind { Shuffle, Bucket /* 与表分桶一致，可做 colocate / bucket join */ }
```

- **单机 MVP 下**分布属性退化为“分区数 + 分区方式”：`Single` 对应 1 个分区，`Hash` 对应 `RepartitionExec(Hash)`。Cascades 在单机仍有价值（join 顺序、build 侧、单 / 两阶段聚合、排序消除），分布属性的收益在阶段 1 分布式之后才完全体现。
- **与 DataFusion 的映射**：`Hash` ↔ `Distribution::KeyPartitioned`（55 起）/ `Partitioning::Hash`；`Single` ↔ `Distribution::SinglePartition`；排序 ↔ `LexOrdering` / `OrderingRequirements`。
- **属性推导**：每个物理算子实现 `required_child_props(&required) -> Vec<Vec<PhysicalProps>>`（可以有多种子属性组合，例如 hash join 的 broadcast / shuffle / bucket）和 `derive_output_props(&child_props) -> PhysicalProps`。
- **运行时决策（建议，阶段 1 之后）**：broadcast 与 shuffle 代价接近或统计不可信时，生成 `AdaptiveJoin`，build 侧物化后按实际大小决定分布方式。架构决策文档第 3 节建议在代价模型不准的早期采用。

### 4.5 搜索过程

```text
optimize(root_group, required = {dist: Single, order: <ORDER BY>}):
  push OptimizeGroupTask(root, required, upper_bound = +∞)
  循环弹出 task：
    OptimizeGroupTask(g, req, ub):
        若 g.winners[req] 已存在 → 返回
        若 g 未探索 → push ExploreGroupTask(g)
        对 g 的每个逻辑表达式 e → push OptimizeExpressionTask(e, req, ub)
    ExploreGroupTask(g):
        对每个逻辑表达式按 promise 顺序应用转换规则（ApplyRuleTask），新表达式入 memo
    OptimizeExpressionTask(e, req, ub):
        先 DeriveStatsTask(e.group)（惰性，每个 Group 只算一次）
        应用实现规则 → 物理表达式 p → push EnforceAndCostTask(p, req, ub)
    EnforceAndCostTask(p, req, ub):
        for child_reqs in p.required_child_props(req):
            cost = p.local_cost
            for (child, creq) in zip:
                OptimizeGroupTask(child, creq, ub - cost)   // 子问题带上界
                cost += child.winners[creq].cost
                if cost >= ub → 剪枝，break
            out = p.derive_output_props(子节点实际属性)
            if !out.satisfies(req) → 加 enforcer（Exchange / Sort），cost += enforcer_cost
            更新 g.winners[req]；ub = min(ub, cost)
```

剪枝与预算：

- **上界剪枝**（branch-and-bound）：子问题携带“父预算 − 已花费”，超出即停止。这是 Cascades 相对 System-R 式自底向上枚举的主要优势。
- **promise 排序**：实现规则先于转换规则，尽早得到一个可行方案作为上界。
- **搜索预算**：`optimizer.max_memo_exprs`（默认 10000）、`optimizer.timeout_ms`（默认 3000，**建议**）。超预算时停止探索，用已有 winner 出计划；根 Group 仍无 winner 时退回“RBO 计划 + DataFusion 物理规划”。
- **交换律 / 结合律的爆炸控制**：只在 join 数 ≤ `join_exhaustive_threshold`（默认 4）时把 `JoinCommutativity` + `JoinAssociativity` 放进 memo；更多时由 DPhyp 产出 join 树（§4.7）。

### 4.6 代价模型

- **多维代价**：`Cost { cpu, mem, net, io }`，比较时用加权和 `w_cpu·cpu + w_mem·mem + w_net·net + w_io·io`，权重是会话变量，便于实验。已定见 D12。
- **公式要点**：
  - Scan：`io = 裁剪后文件字节数 × 投影列占比`；`cpu = 行数 × 每行解码代价`。
  - HashJoin：`cpu = build_rows·c_build + probe_rows·c_probe + out_rows·c_out`；`mem = build_bytes`；broadcast 的 `net = build_bytes × (DOP − 1)`，shuffle 的 `net = build_bytes + probe_bytes`；`mem` 超过查询内存配额 50% 时加惩罚（可能 spill 或失败，§8.4）。
  - HashAgg：`cpu = in_rows·c_hash + groups·c_out`；两阶段聚合按“预聚合压缩比 = groups / in_rows”估计 Local 阶段收益，压缩比差（NDV 接近行数）时倾向单阶段 + shuffle。
  - Sort：`n log n`；TopN：`n log k`。
  - Exchange：`net = bytes`；Gather 额外加单点 CPU 惩罚。
- **校准**：常数在 M8 基准机上用 TPC-H 微基准拟合；阶段 2 的验收包括“估计代价与实际耗时的等级相关性”（Spearman ρ）。
- **统计缺失**：退回启发式（等值谓词选择率 0.1、范围 1/3），并在 `EXPLAIN` 中标注 “stats missing”。

### 4.7 DPhyp join 枚举及与 Cascades 的结合

1. **超图构建**：RBO 后把连续的 inner join（含 cross join；阶段 2 先只做 inner/cross）展平成 `MultiJoin`：节点 = join 的叶子输入（每个叶子是一个 Group），超边 = join 谓词引用的节点集合（非等值或多表谓词形成复杂超边）。外连接 / semi / anti join 作为顺序约束，冲突检测按 Moerkotte、Fender、Eich “On the Correct and Complete Enumeration of the Core Search Space”（SIGMOD 2013）的规则，**阶段 2 后期**做。
2. **枚举**：DPhyp 按连通子图–补集对（csg-cmp pair）自底向上枚举，代价用“中间结果基数之和”（C_out）这一轻量模型，只决定**逻辑 join 顺序**，不决定物理算子和分布。
3. **与 Cascades 的结合**（“先 DPhyp、后 Cascades”，并保留多个候选）：
   - join 数 ≤ 4：不用 DPhyp，`JoinCommutativity` + `JoinAssociativity` 在 memo 中穷举。
   - 5 ≤ join 数 ≤ `dphyp_max_nodes`（默认 16，**建议**）：DPhyp 产出 **top-k（默认 k = 3）** 棵 join 树，全部插入 memo（同一个 Group 下的多个逻辑表达式，子 join 也各自进 memo）；Cascades 只在其上做 `JoinCommutativity`（交换 build / probe）和物理 / 分布选择。保留多个候选供分布式阶段选择，缓解 C_out 模型与分布代价脱节。
   - csg-cmp 对数超过 `dphyp_limit`（默认 1000）：先做超图简化（按收益贪心固定部分边的顺序）再枚举。
   - join 数 > `dphyp_max_nodes` 或简化后仍超预算：退回 **贪心**（GOO, Greedy Operator Ordering）；join 数 > 50 时保持用户书写顺序。
4. **统计不可信时**：列统计未知时，10~20 表 join 用 Cascades 比 DPhyp 效果更好。Ferrolap 的处理：统计缺失的叶子在 C_out 中用保守估计，并把 k 提高到 5，给 Cascades 更多选择。
5. **MVP 提前落地（已定见 D3）**：DPhyp 实现为独立模块 `ferrolap-optimizer::join_order`，输入是抽象超图 + 基数估计回调，不依赖 memo。MVP 里把它包成 DataFusion `OptimizerRule`（`DphypJoinReorder`），对 RBO 后 `LogicalPlan` 中的 inner join 簇重排；阶段 2 原样由 Cascades 调用。

### 4.8 与 DataFusion 计划的转换

```text
LogicalPlan（RBO 后）
   │ MemoBuilder：自顶向下拷贝；遇到不认识的节点 → LogicalOp::Opaque
   ▼
Memo ── Cascades 搜索 ──► 各 Group 在请求属性下的 winner
   │ PlanExtractor：自顶向下取 winner，PhysicalOp → ExecutionPlan
   ▼
Arc<dyn ExecutionPlan>
   │ 局部整理：保留的 PhysicalOptimizerRule（FilterPushdown 动态过滤器、ProjectionPushdown、
   │           LimitPushdown、EnsureCooperative（仅 DataFusionExecutor 需要）、SanityCheckPlan）
   ▼
QueryExecutor
```

- 映射示例：`HashJoin{Broadcast}` → `HashJoinExec`（`PartitionMode::CollectLeft`）；`HashJoin{Shuffle}` → 两侧 `RepartitionExec(Hash)` + `HashJoinExec`（`PartitionMode::Partitioned`）；`HashAgg{Local/Global}` → `AggregateExec`（`Partial` / `FinalPartitioned` 模式）；`Exchange{Gather}` → `CoalescePartitionsExec`，需要保序时用 `SortPreservingMergeExec`；`TableScan` → `FerrolapTable::scan_with_args` 返回的计划。
- 阶段 1 分布式之后，跨节点 `Exchange` 映射为 Ferrolap 自己的 `ExchangeExec`（Arrow Flight），不再是 `RepartitionExec`。
- `PlanExtractor` 产出的计划必须通过 `SanityCheckPlan`；CI 中每条测试查询同时跑“DataFusion 规则优化器”和“Cascades”两条路径并比对结果（影子模式的基础）。
- `EXPLAIN` 增加 `EXPLAIN MEMO`（打印 Group、winner、代价）和 `EXPLAIN COSTS`（估计行数，配合 `EXPLAIN ANALYZE` 对比实际行数）。

### 4.9 分阶段落地

| 阶段 | 优化器形态 |
| --- | --- |
| 0 | DataFusion 默认规则；Ferrolap 规则：分桶裁剪提示、count/min/max 聚合下推、DPhyp join 重排（已定见 D3）；`FerrolapStatsProvider` 注入 NDV。点查只锁接口，不交付生产路径（§9.8） |
| 1 | PointLookup 计划与执行：识别对主键的等值 / IN，生成 PointLookup 节点（可用 `UserDefinedLogicalNode` + `ExtensionPlanner`，或物理规划短路）；按主键的 UPSERT / DELETE（§9.8）。与 Cascades 影子模式独立 |
| 1 后半（已定见 D4） | `ferrolap-optimizer` 框架 + 单机实现规则；影子模式：只出 `EXPLAIN`，不执行；CI 比对计划代价与结果 |
| 2 | Cascades 成为默认；分布属性 + enforcer（配合阶段 1 分布式）；`AdaptiveJoin`；runtime filter 规划（§9.6）；行列混存下在 PointLookup 与列存扫描之间按代价 / 访问模式做计划选择（§9.8）；低基数字典优化（取决于 Segment（数据文件）v1 是否有全局字典） |
| 4 | MV 改写规则（§6）；HBO（历史统计反馈） |

## 5. 统计信息与基数估计

### 5.1 来源：写入期统计 + ANALYZE

| 来源 | 内容 | 时机 |
| --- | --- | --- |
| **写入期（文件级）** | 每个数据文件：`row_count`、`size_bytes`；每列 `min` / `max` / `null_count` / `uncompressed_bytes`；**每列 HLL 草图**（NDV） | `TableWriter` 写文件时，存进 Manifest（phase1 §5.2 已有 min/max/null_count，§3.5 已预留 NDV 草图字段） |
| **写入期（表级汇总）** | Snapshot 级：总行数、总字节，各列合并后的 min/max/null_count，草图合并后的 NDV | 提交 Snapshot 时由 `Committer` 增量维护（Append 合并新 Manifest 汇总，Replace 合并剩余 ManifestRef，O(Manifest 数)） |
| **ANALYZE（采样）** | 等高直方图（含桶内 NDV）、MCV（高频值及频率）、平均长度；相关列组 NDV（阶段 2 后期） | `ANALYZE TABLE t [(cols)] [WITH SAMPLE n ROWS / PERCENT]`；自动 ANALYZE 在 background 组执行 |
| **运行期反馈（阶段 4）** | 算子实际行数 → HBO | 查询结束后 |

写入期统计已覆盖代价估计需要的大部分信息（行数、列范围、NDV、空值），所以**MVP 不需要 ANALYZE**；直方图和 MCV 主要改善倾斜数据和范围谓词的估计，放到阶段 2。

### 5.2 草图选择

- **NDV**：已定采用官方 Apache DataSketches Rust crate `datasketches` 0.6.0（Apache-2.0）的可合并草图（已定见 D7）。默认用 HLL（`lg_k` = 12，即原方案 p = 12，每列每文件约 4 KB，标准误差约 1.6%）。**可合并**是硬要求（文件 → Manifest → Snapshot，以及裁剪后文件 / Manifest 子集的合并）。编码与合并放在 `ferrolap-stats`，`storage-api` 只存不透明字节；`ndv_sketch` 从 M4 起写入（不再标阶段 2）。若需与 Iceberg Puffin 的 `apache-datasketches-theta-v1` 互通，再启用同一 crate 的 `theta` 特征。阶段 2 引入删除向量（DelVector，字段 `deletion_vector`）后 HLL 无法扣减，NDV 只能当上界，统计里要标记为 Inexact。体积风险：1 万文件 × 多列 × 约 4 KB 会撑大 Manifest，M4 若不可接受则降级为只在 Manifest / Snapshot 级存草图。HllType、跨语言 hash 编码与 Puffin blob 包装**实现待 M4 前与存储最终确认**。
- **MCV**：ANALYZE 采样时精确计数取 top-N（默认 N = 100）；写入期不维护（流式 top-k 草图合并后误差难控，**建议**不做）。
- **直方图**：等高，默认 64 桶；MCV 中的值从直方图中剔除。
- **字符串 min/max**：截断长度已由存储 Q10 定为 **64 字节**（不是 32）。按 UTF-8 字节截到码点边界，按原始字节序比较（不用 locale collation）。精度按存储 r3.16 §8.6 C4 推断：`StatValue::Utf8` 边界字节长度 ≥ 61 视为可能截断（不精确），< 61 视为精确；`format_version = 1` 不加精度标记。截断时 min 用前缀，max 必须上取整（把前缀视为无符号大端整数，末字节 +1 并进位，进位不改长度）。64 字节全为 `0xFF` 无法进位，或进位后不是合法 UTF-8（C5）时，max 记为无上界（`None`）。不精确边界只能用于裁剪，不能用于 MIN/MAX 聚合下推（已定见 S4 / S10 与存储 §8.6）。超长二进制（min 或 max 超过 64 字节）两端都不写，`StatValue::Bytes` 边界一律精确。

### 5.3 存储

- 写入期统计：在 Manifest / Snapshot 中（不可变对象，随快照版本走，与查询读取的快照天然一致）。
- ANALYZE 结果：写成不可变对象 `stats/<table_id>/<snapshot_version>_<uuid>.stats`（与数据在同一个对象存储），MetaStore 只存 `table_stats_head[table_id] = { snapshot_version, path, analyzed_at }`。这与 phase1“MetaStore 只放指针”的原则一致，阶段 1 换 openraft 时不用迁移大对象。已定见 D6。
- 陈旧度：自 `analyzed_snapshot_version` 以来新增行数 / 总行数 > `stats.auto_analyze_ratio`（默认 0.2，**建议**）时，在 background 组排队 ANALYZE。查询时直方图按“ANALYZE 时行数 → 当前行数”线性放缩，NDV 用写入期 HLL（始终最新）。

### 5.4 基数估计

- 选择率：
  - `col = c`：c 在 MCV 中用其频率；否则 `(1 − Σmcv_freq − null_frac) / (NDV − |MCV|)`；没有 MCV 时 `1 / NDV`。
  - 范围：直方图插值；无直方图时按 `[min, max]` 均匀分布假设。
  - `IN (…)`：各值选择率之和，上限 1。
  - `AND`：默认独立假设，但采用**指数退避**（按选择率升序，`s1 · s2^(1/2) · s3^(1/4) …`），减轻相关列导致的低估；`OR`：容斥。
  - `LIKE 'abc%'`：转成范围；其他 `LIKE`：0.1（启发式）。
- Join：`|R ⋈ S| = |R| · |S| / max(NDV(R.a), NDV(S.b))`（包含假设）；多键时取选择率最低的键，其余键退避；外连接保底为外侧行数。
- 聚合：`groups = min(各分组列 NDV 之积（退避）, input_rows)`。
- 列统计在算子间传播：过滤后列的 NDV 按 `NDV · (1 − (1 − sel)^(rows / NDV))` 缩放（Yao 公式的近似）。
- 统计缺失（`FILES()`、外部表、新建表）：用文件大小估行数；不确定量标为 `Precision::Absent`，代价模型对其加不确定性惩罚（倾向稳健方案，例如 shuffle 而不是 broadcast）。

### 5.5 优化器中的使用

- `DeriveStatsTask` 对每个 Group 惰性计算一次 `GroupStats { rows, cols: Vec<ColStats> }`；同一 Group 内的逻辑表达式等价，统计取“最可信”的推导（例如优先用有直方图的子树）。
- `FerrolapTable::statistics()` 返回 DataFusion `Statistics`，供 MVP 的 `JoinSelection` / `AggregateStatistics` 使用；`ScanArgs::statistics_requests()` 与 `TableScan::statistics_requests`（55 新增）用于按需请求 min / max / NDV，避免为所有列加载统计。

### 5.6 MVP 中的最小落地

- M4（列存）：Manifest 写入 min/max/null_count（phase1 已有）+ **HLL 草图**（建议提前，见 S4）；`FerrolapTable::statistics()` 返回 Snapshot 级汇总。
- M8 之前：`FerrolapStatsProvider` 通过 `SessionStateBuilder::with_statistics_registry` 注册，向 DataFusion 的 `JoinSelection` 提供 NDV；DPhyp 重排规则（已定见 D3）用同一套估计。
- 提供 `SHOW STATS t`（命名**待定**）用于调试。

## 6. 物化视图改写（SPJG）在优化器中的位置

> 阶段 4 落地。本节只确定架构位置，避免前面的设计把路堵死。

### 6.1 规格

- 功能规格以下列**异步物化视图透明改写**能力为基线：SPJG（Select–Project–Join–Group-by）模式；join 衍生（视图比查询多 join 时，用外键 / 非空约束证明不改变结果）；谓词补偿（查询谓词比视图更严时在视图上补 Filter）；聚合上卷（视图粒度更细时再聚合，要求聚合函数可上卷：`sum` / `count` / `min` / `max`、`bitmap_union` 等）；`UNION` 补偿（视图只覆盖部分分区时与基表剩余部分 UNION）。
- 刷新用 Dynamic Table 增量模型，变更源是存储的 `SnapshotDiff::changes_between`。改写时判断 MV 的**新鲜度**是否满足会话要求（**建议**新增会话变量 `mv_rewrite_staleness`，表示允许的滞后）。

### 6.2 位置

```text
RBO（去相关、下推、列裁剪）
   │
   ├─► MV 候选预筛（结构签名：查询涉及的基表集合 ⊇ 视图基表；视图快照足够新）
   │
   ▼
Cascades：
   ExploreGroupTask 中，对以 Join / Aggregate / Filter 为根的 SPJG 子树所在的 Group
   应用 MvRewriteRule：用视图的结构信息（表集合、等价类、范围谓词、残余谓词、输出表达式）
   做包含性检查；成功则把 “MvScan + 补偿算子” 作为同一 Group 的另一个逻辑表达式加入 memo
   │
   ▼
代价比较：MV 方案与原方案在同一 Group 内按代价竞争（不是“能改写就改写”）
```

- 采用 **Cascades 内改写**而非 RBO 阶段硬改写：把 MV 改写结果放进 memo 参与 CBO 选择。已定见 D11。
- 前置约束：Group 的 `LogicalProps` 需要携带**等价类**和**约束（唯一键、外键、非空）**，阶段 2 设计 `LogicalProps` 时就要预留；catalog 需要能声明外键（仅元数据，不强制校验），需与 catalog 负责人对齐。
- 结构信息计算（SPJG 规范化：等价类、范围谓词、残余谓词三分）放在 `ferrolap-optimizer::mv::StructInfo`，视图在 `CREATE` 时预计算并缓存。

## 7. 执行调度：Processor 图

> 阶段 1 落地（phase1 §3.5 已定）。MVP 的执行方式见 §7.7。

### 7.1 模型

执行计划翻译成由 **Processor** 和 **端口**组成的有向图；每个算子按并行度（DOP）展开成多个 Processor 实例。

```rust
// ferrolap-exec（伪代码）
pub enum Event {
    NeedData,     // 输入为空，等待上游
    NeedConsume,  // 输出已满，等待下游
    Sync,         // 有 CPU 工作：调度到 CPU 线程执行 process()
    Async,        // 有 IO 工作：调度到 IO 运行时执行 async_process()
    Finished,
}

#[async_trait]
pub trait Processor: Send {
    fn name(&self) -> &'static str;
    /// 只检查端口状态并决定下一步；必须很快，不做实际计算
    fn event(&mut self) -> Result<Event>;
    /// CPU 计算；应在一个时间片内返回（大块工作自行切分）
    fn process(&mut self) -> Result<()> { unreachable!() }
    /// IO：对象存储读、Exchange 收发、spill 读写、等待 runtime filter
    async fn async_process(&mut self) -> Result<()> { unreachable!() }
    /// 资源记账与 profile
    fn metrics(&self) -> &ProcessorMetrics;
}

/// 单槽位端口：一次最多持有一个 DataBlock（Arrow RecordBatch + 元信息）
impl InputPort  { fn has_data(&self) -> bool; fn pull_data(&self) -> Option<Result<DataBlock>>;
                  fn set_need_data(&self); fn is_finished(&self) -> bool; fn finish(&self); }
impl OutputPort { fn can_push(&self) -> bool; fn push_data(&self, d: Result<DataBlock>);
                  fn is_need_data(&self) -> bool; fn finish(&self); fn is_finished(&self) -> bool; }
```

- `Event` 的五个取值和端口方法名（`push_data` / `pull_data` / `has_data` / `can_push` / `set_need_data` / `is_need_data` / `finish` / `is_finished`）。端口用原子标志位 + 单槽位实现，**天然背压**：下游不 `set_need_data`，上游就只能 `NeedConsume`。
- **push-pull 结合**：某个 Processor 状态变化后，调度器沿端口边唤醒相邻 Processor 并重新调用其 `event()`，既不是纯 pull（火山）也不是纯 push。
- 状态机：

```text
            ┌──────────── event() ────────────┐
            ▼                                 │
  Idle ── NeedData / NeedConsume ──► 挂起，等待端口唤醒
   │
   ├── Sync  ──► 进入 CPU 就绪队列 ──► process() ──► 回到 event()
   ├── Async ──► 提交到 IO 运行时 ──► async_process().await ──► 完成后入队 ──► event()
   └── Finished ──► 通知相邻 Processor；全部 Finished → 查询结束
```

### 7.2 同步 CPU 任务与异步 IO 任务分离

| | CPU 线程池 | IO 运行时 |
| --- | --- | --- |
| 实现 | 自研固定线程池（`cpu_threads`，默认核数），每线程本地队列 + 全局注入队列，work stealing（可用 `crossbeam-deque`） | tokio 多线程运行时（phase1 已有的 IO 运行时） |
| 跑什么 | `Processor::process()`：解码、过滤、hash、聚合、排序 | `async_process()`：对象存储读、预取、Exchange（阶段 1）、spill 读写、等待 runtime filter |
| 约束 | 不得阻塞，不得 `.await` | 不得做重 CPU（超过约 1 ms 的计算应拆回 Sync） |
| 唤醒 | 端口事件 / Async 完成回调把 Processor 放回就绪队列 | `tokio::spawn`，完成后经无锁队列通知 CPU 侧 |

这是架构决策文档风险 8（tokio 与 CPU 密集计算）的直接解法：CPU 计算不在 tokio 线程上跑，tokio 线程只做 IO 和协议，查询再忙也不会饿死连接处理。

### 7.3 时间片与公平

- 模型：固定线程池，一个任务运行超过时间片（默认 100 ms）就让出并重新入队；阻塞条件用依赖表达，不占线程。
- Ferrolap：调度单元是“**Processor 链段**”（同一线程上连续执行的一串 Sync Processor）。工作线程执行链段时累计 CPU 时间，超过 `time_slice`（默认 100 ms，可按调度组配置）就在 Processor 边界让出，把链段放回所属调度组的就绪队列。
- `process()` 必须可切分：每次处理一个 DataBlock（默认 8192 行，对齐 DataFusion `batch_size`），单次 `process()` 远小于时间片；hash 表构建后的大批量输出、排序归并等长任务在算子内部按“最多 N 行 / M 微秒”切分。
- 让出时更新 vruntime（下一节）。

### 7.4 调度组

- 模型：执行上下文是用户态协作线程，分数据绑定、查询、后台三类；**调度组**按 share 和 vruntime 做类 CFS 的公平调度。

```rust
pub struct SchedulingGroup {
    id: SchedulingGroupId,
    shares: u32,                 // CPU 份额（默认 1024）
    vruntime: AtomicU64,         // 累计 CPU 时间 × 1024 / shares（纳秒）
    ready: Injector<TaskRef>,    // 本组就绪的链段
    max_running_tasks: Option<u32>,
    time_slice: Duration,
}
```

- 取任务顺序：先查本地队列（保持缓存局部性，本地队列只放与上一个任务同组的任务）；本地为空时从 **vruntime 最小**的非空组取；仍为空时从其他线程偷。组每运行一段，`vruntime += cpu_time × 1024 / shares`。新激活的组 vruntime 设为 `max(自身, 当前最小 vruntime)`，防止长期空闲的组回来后独占 CPU（CFS 的标准做法）。
- 查询内部：同一查询的所有链段属于同一组；组内多个查询按 FIFO + 时间片轮转。阶段 3 再考虑组内按查询再做一层公平（避免一个大查询的上百个链段挤占同组小查询）。
- **预设组**：`default`；`background`（GC、Compaction、ANALYZE、MV 刷新，shares 低）；**阶段 1** 起的 `point_query`（抓主键点查，时间片更短、shares 高，默认时间片如 20 ms，已定见 D8）。阶段 0 的查询上下文已带 `SchedulingGroupId`（phase1 §3.5），但阶段 0 不交付生产点查路径，也不启用该组承载线上点查。
- 阶段 1 把规划为 PointLookup 的语句分到 `point_query` **调度组**（调度隔离，不是资源组 Classifier，也不能替代 PointLookup 计划算子）。**资源组 Classifier**（按用户、来源 IP、语句类型、优化器估计代价把查询分到资源组）在**阶段 3**（QE-10）。MVP / 阶段 1 只有调度组，不交付 Classifier。

### 7.5 并发控制与排队

- 准入（MVP 已有）：全局 `max_concurrent_queries` 信号量 + `queue_timeout`。
- 阶段 1：每个调度组有 `max_concurrency` + `max_queue_size` + `queue_timeout`；排队状态在 `SHOW PROCESSLIST` 中可见。
- 大查询熔断（阶段 3，`big_query_cpu_second_limit` / `big_query_scan_rows_limit` / `big_query_mem_limit`）：运行中超过阈值即取消。

### 7.6 从 ExecutionPlan 到 Processor 图（PipelineBuilder）

- 输入：优化器输出的 `Arc<dyn ExecutionPlan>`（来自 DataFusion 规则优化器或 Cascades 都可以）。
- 自底向上翻译，在 **pipeline breaker**（hash join build、聚合 final、排序、Exchange）处切段：

| DataFusion 节点 | Processor 翻译 |
| --- | --- |
| `DataSourceExec`（列存） | `ScanSource`（Async：读对象 + 预取）→ `DecodeTransform`（Sync：Parquet 解码 + 谓词） |
| `PointLookupExec`（阶段 1） | `PointLookupSource`（Async：调用 `PointLookup::lookup`，传入语句已绑定的 `ResolvedSnapshot` 与投影） |
| `FilterExec` / `ProjectionExec` | 合并成一个 `ExprTransform`（Sync），复用 DataFusion `PhysicalExpr::evaluate` |
| `AggregateExec(Partial)` → `RepartitionExec(Hash)` → `AggregateExec(FinalPartitioned)` | `AggPartialTransform` ×DOP → `LocalShuffle`（按 hash 分发到 DOP 个输出端口）→ `AggFinalTransform` ×DOP |
| `HashJoinExec` | `HashBuildSink`（breaker，共享 hash 表）+ `HashProbeTransform`；build 完成后发布 runtime filter |
| `SortExec` / `SortPreservingMergeExec` | `PartialSortTransform` ×DOP + `MergeSortTransform` |
| `RepartitionExec` / `CoalescePartitionsExec` | `LocalShuffle` / `Merge` |
| 其他尚未迁移的节点 | **`DataFusionIsland`**，见下 |

- **DataFusion 孤岛（过渡期）**：还没有原生 Processor 的子树整体保留为 `ExecutionPlan`，由 `IslandSource`（Async Processor）调用 `execute(partition, task_ctx)` 拉取 `SendableRecordBatchStream`。它跑在 IO 运行时上，所以孤岛内部的 CPU 计算仍在 tokio 线程上——这是过渡期的已知代价，通过先迁移最重的算子（扫描、过滤、聚合、hash join）来缩小。孤岛的子输入如果已是原生 Processor，则通过 `ProcessorStreamAdapter`（实现 `RecordBatchStream`）反向接入。
- 迁移顺序（建议）：Scan + Filter/Project → HashAgg → HashJoin → Sort/TopN → Window。每迁一个算子，用同一套 `.slt` + TPC-H 在 `DataFusionExecutor` 和 `ProcessorExecutor` 上对比结果与性能（phase1 已规划按配置切换做 A/B）。
- 算子实现优先**复用 DataFusion 中可复用的部件**（`PhysicalExpr`、`GroupValues` / `GroupsAccumulator`、`JoinHashMap`、`arrow-row`、`lexsort`），而不是复用各个 `*Exec` 的流实现。这些部件在 55.2 中的公开程度**需逐个核实**；不公开的要么请求上游公开，要么自研。

### 7.7 MVP（阶段 0）的执行方式

phase1 §3.5 已定：MVP 直接用 DataFusion 执行，`QueryExecutor` trait 只有 `DataFusionExecutor` 一个实现。本文补充：

```rust
// ferrolap-query
#[async_trait]
pub trait QueryExecutor: Send + Sync {
    async fn execute(&self, plan: Arc<dyn ExecutionPlan>, ctx: QueryContext)
        -> Result<SendableRecordBatchStream>;
}
pub struct QueryContext {
    pub query_id: QueryId,
    pub group: SchedulingGroupId,       // 阶段 0：default / background；阶段 1 起含 point_query
    pub memory_limit: Option<usize>,
    pub deadline: Option<Instant>,
    pub cancel: CancellationToken,
    pub snapshot_set: Arc<SnapshotSet>, // 本查询固定的各表快照（§9.2）
}
```

- `DataFusionExecutor` 在 **CPU 运行时**（独立 tokio 运行时，`cpu_threads`）上执行；结果经有界 `mpsc` 通道交给 IO 运行时上的协议层（容量默认 2 个 batch，形成背压）。
- 保留 DataFusion 的 `EnsureCooperative`（55.2 默认物理规则链中已有），让长时间运行的流定期把控制权还给 tokio，避免一个大查询长期占住 CPU 运行时线程、饿死同一运行时上的其他查询。
- 取消：`cancel` 触发时 drop 流（DataFusion 的流在 drop 时会取消下游任务）；`deadline` 用 `tokio::time::timeout` 包装。
- **已知限制**：MVP 没有查询间的 CPU 公平，只有准入并发数；大查询会拖慢并发的小查询。这是 MVP 不做调度器的代价，需写进发布说明。

### 7.8 查询生命周期与可观测性

- 查询注册表 `query_id → { session, group, state, start, memory, cancel }` 供进程内 `SHOW PROCESSLIST`、`KILL QUERY` 和 `/metrics` 使用。
- MySQL 协议连接在认证后登记，握手连接编号通过会话关联内部查询注册项。语句进入会话即登记 SQL、开始时间和取消信号，覆盖准入等待及控制语句。Q13 的 8 列进程列表读取协议连接状态，终止按握手编号寻址。
- Profile：MVP 用 DataFusion `ExecutionPlan::metrics()`（`EXPLAIN ANALYZE`）；阶段 1 起记录 Processor 级指标（CPU 时间、等待时间、行数、字节、被抢占次数、Async 等待时间），汇总成分层的 Query Profile。

## 8. 资源组、内存管理与 spill

### 8.1 三层隔离（架构决策文档第 15 节：调度组、资源组、计算组）

| 层级 | 机制 | 阶段 |
| --- | --- | --- |
| 进程内 | 调度组（share + vruntime，软隔离）→ Resource Group（加权 + **独占核**，`exclusive_cpu_cores`） | 1 / 3 |
| 进程间 | 共享数据的多计算组 | 3 |

### 8.2 Resource Group（阶段 3，属性草案）

| 属性 | 含义 |
| --- | --- |
| `cpu_weight` | 映射为调度组 shares |
| `exclusive_cpu_cores` | 独占的工作线程（单独线程池，不参与共享池偷取，可绑核） |
| `mem_limit` | 组内存上限（占进程查询内存的比例） |
| `spill_mem_limit_threshold` | 组内存用到此比例时触发主动 spill |
| `concurrency_limit` / `max_queue_size` / `queue_timeout` | 并发与排队 |
| `big_query_*` | 大查询熔断 |
| `io_concurrency` | 对象存储并发请求数上限、预取预算（§9.7） |

CPU 隔离不依赖 cgroup，容器内也能工作；需要硬隔离时，部署层可把独占线程绑到 cpuset。

### 8.3 内存管理

- **记账层级**：进程 → 调度组 / 资源组 → 查询 → 算子（`MemoryConsumer`）。阶段 1 实现自定义 `HierarchicalMemoryPool`：
  - 实现 DataFusion `MemoryPool` trait（`register` / `unregister` / `grow` / `shrink` / `try_grow` / `reserved`），DataFusion 算子（包括孤岛内的）无需改动即受控；
  - 每个查询一个子池，`try_grow` 时自下而上检查查询、组、进程三级上限；
  - 可 spill 的消费者（`MemoryConsumer::with_can_spill(true)`）与不可 spill 的分开计额，语义对齐 `FairSpillPool`：不可 spill 的先占，可 spill 的平分剩余。
- MVP：进程级 `FairSpillPool`（phase1 已定，`query.memory_limit = "70%"`）+ 每查询 `memory_limit`（外包一层 `TrackConsumersPool`，报错时列出占用最大的消费者）。
- 非算子内存（扫描预取缓冲、Exchange 缓冲、协议层结果缓冲）也要通过 `MemoryReservation` 记账，否则会出现“记账内存很低但 RSS 很高”。
- **导入与维护内存**（对接总体方案 §7.3 / A-11）：导入与查询共用同一套 DataFusion `MemoryPool`，不另起两套互相挤占的记账。已决上限：导入三层为单次默认 `load_memory_quota = 512MB`（请求头可覆盖）、单次上限 `load_memory_limit = 10%`、用户导入合计 `load_memory_global_limit = 30%`；维护 `maintenance_memory_limit = 15%`；导入 + 维护硬顶 `non_query_memory_limit = 40%`。Routine Load 计入 30%，必须给同步导入让路（让路顺序：维护 → Routine Load → 同步导入）。Routine Load 在阶段 1 落地，阶段 0 先按此规则预留，不交付生产 Routine Load。

### 8.4 Spill

DataFusion 55.2 的现状（已核实：检索 `SpillManager` 的使用方和 hash join build 侧代码）：

| 算子 | 是否支持 spill |
| --- | --- |
| `SortExec`（外排，多级归并） | 是 |
| `AggregateExec`（hash 聚合） | 是 |
| `SortMergeJoinExec` | 是 |
| `NestedLoopJoinExec` | **否**。Ferrolap 禁用该算子的溢写：内存不足时返回资源耗尽，内连接也一样。与上游关闭溢写的做法一致（<https://github.com/apache/datafusion/pull/27583>） |
| `RepartitionExec` | 是（缓冲可 spill） |
| **`HashJoinExec` build 侧** | **否**：build 侧 `reservation.try_grow` 失败直接报错 |

策略：

- MVP：hash join 内存不足时，改用 SMJ（55.2 有 `prefer_hash_join` 配置项）**自动重试一次**，并在结果 warning 中说明（已定见 D9）；排序和聚合依赖 DataFusion spill，spill 目录由 `DiskManager` 指向 `<data_dir>/spill`。
- 阶段 1：自研 **分区 hash join（grace hash join）** Processor：build 侧按 hash 高位分成 2ⁿ 个分区，内存不足时把部分分区写盘，probe 侧对应分区也写盘，再逐对处理。spill 读写是 Async 任务，不阻塞 CPU 线程。
- 主动 spill：组内存达到 `spill_mem_limit_threshold` 时，调度器选组内可 spill 且占用最大的消费者，通知它在下一个 `process()` 边界 spill，而不是等 `try_grow` 失败。
- spill 文件格式：Arrow IPC（DataFusion `SpillManager` 已采用），可选 lz4 压缩。阶段 1 溢写写本地盘；阶段 3 是否改写对象存储届时评估，须先报项目经理（已定见 §11.3 QE-5）。

## 9. 与 ferrolap-storage-api 的接口

> **基线**：phase1 **草案 v5** §5.3 与《存储层详细设计》**r3.16** §3.4 / §9 及点查 / 行存接口已经给出 `TableFormat` / `TableHandle::load_snapshot` / `TableReader::plan` / `TableReader::scan` / `TableHandle::point_lookup` 以及 `ScanPlan`、`PointLookup` / `RowStore` 等接口。本节与已冻结的 O1–O10 / S2–S12（写入存储 r3.2 §9.6，沿用至 r3.12）对齐，并按 D16 写入点查路径（§9.8）。仓库 `main`（4a2d2bb，PR #1 已合入）中只有文档，尚无任何 crate 代码。

### 9.1 原则

1. `ferrolap-storage-api` **不依赖 DataFusion**（phase1 §3.3）：谓词用自有 IR，统计用 `ferrolap-stats` 的结构，runtime filter 用自有句柄。
2. **规划期与执行期分开**（与 phase1 草案 v5 一致）：`load_snapshot`（async，读 Manifest）→ `reader(...)`（同步）→ `plan(&ScanRequest)`（bucket / Manifest / 文件三级裁剪）在规划期完成；row group、页、Bloom 的裁剪交给 DataFusion `ParquetSource`。优化器用 `ScanPlan` 里的“裁剪后文件数和字节数”估代价。
3. **两条扫描路径**：
   - **原生路径**（列存，MVP 主路径）：`ferrolap-query` 的适配层根据 `ScanPlan` 构造 `DataSourceExec` + `ParquetSource` + `FileScanConfig`（phase1 草案 v5：`plan` 的输出“供 DataFusion 适配层构造 FileScanConfig”），并显式装上 `CachedParquetFileReaderFactory`（phase1 草案 v5 §5.6：DataFusion 默认读取工厂不带元数据缓存；已定见 O6）：用 Manifest 中的 footer 大小作 `metadata_size_hint`，用文件创建时间构造 `ObjectMeta.last_modified`，避免额外 HEAD。复用其行级谓词下推（`pushdown_filters`，是否开启见 D14）和动态过滤器（`DynamicFilterPhysicalExpr`）。
   - **通用路径**：`TableReader::scan` 返回 `SendableBatchStream`，供 `MemEngine` 和兜底使用；阶段 1 的原生 Processor 扫描计划支持按 split 打开（见 §9.3）。
4. 能力协商：`FormatCaps.predicate_ops` 声明支持的谓词种类；`ScanPlan.pushdown` 记录每个谓词的实际处理方式（Exact / Inexact / Unsupported）。MVP 文件级裁剪一律 Inexact，`supports_filters_pushdown` 返回 Inexact，扫描之上保留 `FilterExec`（已定见 S2）。若之后开启行级 `pushdown_filters`，再考虑对已精确过滤的谓词声明 Exact。

### 9.2 快照固定

phase1 草案 v5 已定：一条语句中同一张表的所有扫描使用同一个 `ResolvedSnapshot`，GC 保留正在运行的查询所固定的 Snapshot。已与存储 O1、元数据 QE-12 对齐：`ferrolap-session` 的语句上下文按 `TableId` 缓存 `Arc<ResolvedSnapshot>`，`StorageTableProvider` / `FerrolapTable` 从上下文取，绑定阶段每表只 `load_snapshot` 一次，自连接与子查询复用。规划期绑定 `TableSnapshotRef` 并随片段下发；只读查询的整查询重试复用同一组引用，写入因提交冲突或 abort 后重试则重新规划并绑定新的快照引用。统计、裁剪、扫描都基于这一版本；查询结束时释放，GC 据此解除保护。`statistics()` 必须从已缓存的 `ResolvedSnapshot.summary` O(1) 取到，规划期不能遍历 Manifest 再合并（已定见 S5）。

### 9.3 公共扫描类型与查询适配

`ScanRequest`、`ScanPlan`、`PlannedFile` 和 `PushdownKind` 是 `ferrolap-storage-api` 的公共类型，契约见[存储设计 §9.4](storage-layer.md#94-扫描请求与计划)。读取器绑定已解析的快照，规划结果由 `ScanPlan.file_groups` 按执行分区分组。

**阶段 1 未来扩展**。请求字段 `runtime_filters`、`aggregate`，以及原生 Processor 所需的按 split 打开（`open_split`）、预取与 I/O 上下文，尚未进入公共类型。

`ferrolap-query` 侧（依赖 DataFusion）：

```rust
#[async_trait]
impl TableProvider for FerrolapTable {
    fn supports_filters_pushdown(&self, filters: &[&Expr])
        -> Result<Vec<TableProviderFilterPushDown>> {
        // MVP：一律返回 Inexact，保留 FilterExec（S2）
    }
    async fn scan_with_args<'a>(&self, state: &dyn Session, args: ScanArgs<'a>) -> Result<ScanResult> {
        // 1. args.filters() 中的 Expr → ScanPredicate；读取 args.projection()、args.limit()
        // 2. reader.plan(&req)（快照已在绑定阶段 load）
        // 3. 列存：由 ScanPlan 构造 FileScanConfig + ParquetSource（装 CachedParquetFileReaderFactory），
        //    原始 Expr 谓词交给 ParquetSource 做 row group / 页 / Bloom / 行级过滤
        //    其他格式：StorageScanExec（包装 reader.scan 的流）
        // 4. agg_result 存在时直接返回常量计划（§9.5）
        // 5. args.statistics_requests() 按需返回统计
    }
    fn statistics(&self) -> Option<Statistics> { /* ResolvedSnapshot 汇总 → DataFusion Statistics */ }
    async fn insert_into(&self, state: &dyn Session, input: Arc<dyn ExecutionPlan>, op: InsertOp)
        -> Result<Arc<dyn ExecutionPlan>> {
        /* DataSinkExec(FerrolapSink)：会话 / TxnManager 已 begin，把 TxnHandle 与 WriteOptions 交给 DataSink；
           DataSink 不自行 begin/commit，只持有 TableWriter。成功 finish() 交回 PendingCommit，失败 abort()；
           提交权在语句结束处的 coordinator（O10）。INSERT 若因导入中途 TRUNCATE 收到 data_epoch Conflict，必须 abort，不要 rebase。
           阶段 0：MVP 只支持 InsertOp::Append。阶段 1 按主键的 UPSERT / DELETE 走 RowStore::apply（或等价写入路径），提交权仍按 O10，见 §9.8 */
    }
}
```

### 9.4 分区与分桶裁剪

- **分区**：MVP 只有默认分区（phase1 §5.5，`PARTITION BY` 报 `Unsupported`）；阶段 1 起在 `plan` 中基于分区元数据做 Range / List 裁剪。
- **分桶**：`DISTRIBUTED BY HASH(k) BUCKETS n` 时，若谓词含 `k = c` 或 `k IN (...)`，计算 `bucket_id = hash(c) mod n`，只读对应 bucket 的文件（Manifest 中每个文件记录 `bucket_id`）。**已冻结**为 `BUCKET_SCHEME_V1`（架构师对 PR #65 的 C1 定案；编码细则见存储 r3.16 §9.6 S8 与 `docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`）。版本化 hash 函数放 `ferrolap-types`，作为写入、查询裁剪、shuffle 的唯一公共入口；存储只调用它填写 `bucket_id`（见 S8）。NULL 映射为 `HashInput::Null` 哨兵；字符串按 Arrow 存储值的 UTF-8 原始字节计 hash，不做 collation、不去尾空格。哈希定义在列的声明类型上：等值裁剪、shuffle join 时，常量或对端必须先按分布列声明类型强制转换（含 DECIMAL scale）再编码；无法无损转换的谓词不做 bucket 裁剪。colocate 要求双方分布列的类型族与编码一致：整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。Q-T13 仍开放；若其改变 CHAR 尾空格规范，必须走新 scheme 版本，不得改 V1。
- **Manifest / 文件级裁剪**：phase1 草案 v5 已定由 `TableReader::plan` 完成。已定：裁剪求值器基于 `ScanPredicate` 实现在 `storage-api` 中（三值逻辑，一定不满足就跳过），`MemEngine` 和行存实现也能复用；不在 `storage-api` 中使用 DataFusion `PruningPredicate`。完整 `Expr` 另走 `ParquetSource::with_predicate`（已定见 S3）。
- 阶段 1 分布式：bucket 是调度和 colocate join 的单位，`ScanPlan` 需要能按 bucket 分组，优化器据此声明 `DistributionSpec::Hash { kind: Bucket }`。

### 9.5 ZoneMap / 索引 / 聚合 / limit 下推

| 下推 | MVP（Parquet v0） | 阶段 2（Segment v1） |
| --- | --- | --- |
| Manifest / 文件级 min/max | `TableReader::plan`（存储层） | 同左 |
| row group / page 级 | Parquet 统计 + 页索引（`ParquetSource`，`enable_page_index` 默认 true） | granule 级稀疏主键索引 + ZoneMap |
| Bloom | Parquet bloom filter（phase1 草案 v5：表属性 `bloom_filter_columns` 开启），由 `ParquetSource` 使用 | 自研 Bloom |
| 倒排 / Bitmap | 无 | tantivy 倒排、Bitmap 索引（`ScanPredicate` 需增加全文谓词） |
| 延迟物化 | Parquet 行级过滤 `pushdown_filters`（DataFusion 默认 false；QE-1 对比后再定，倾向开启，D14） | 先读谓词列生成选择向量，再读其余列 |
| 聚合下推 | **没有残余谓词**时才能走汇总：无删除向量且行数精确时 `COUNT(*)` 可不读数据文件；min/max 还要求该列边界按存储 §8.6 C4 为精确（`Utf8` 字节长度 < 61；`Bytes` 一律精确）。带 `WHERE` 时文件级 Inexact 不能给出精确 COUNT，必须回退扫描。结果经 `ScanPlan.agg_result` 返回（已定见 S10） | 出现删除向量（DelVector）后一律回退（有精确删除计数时再讨论修正 COUNT） |
| limit 下推 | 没有残余谓词时，存储才允许按行数截断文件列表；MVP 文件级裁剪一律 Inexact，有残余过滤时不把 `LIMIT` 传给扫描（含 `ParquetSource` / `StorageScanExec`），由上层在残余 Filter 之后再应用（已定见 O9） | 同左 |
| TopN / 排序 | 按排序键有序时声明 `output_order`，优化器可消除 Sort；TopN 动态过滤器（`enable_topk_dynamic_filter_pushdown`，默认 true）可跳过后续文件 | 同左 |

### 9.6 Runtime filter 下推

- **MVP**：利用 DataFusion 55 的**动态过滤器**：`HashJoinExec` build 完成后更新 `DynamicFilterPhysicalExpr`（build 侧键的范围，小 build 侧时还有成员判断，具体形式以 55.2 实现为准），`FilterPushdown` 物理规则把它推到 probe 侧 `DataSourceExec`，`ParquetSource` 打开后续文件 / row group 时用它裁剪。相关配置 `enable_join_dynamic_filter_pushdown`、`enable_topk_dynamic_filter_pushdown`、`enable_aggregate_dynamic_filter_pushdown` 和总开关 `enable_dynamic_filter_pushdown` 在 55.2 中默认均为 true（已核实）。已定见 S7：`PlannedFile` 带 `FileStats`；若 55.2 不能在打开文件前按 Manifest 统计跳过整个文件，阶段 1 由存储扫描路径增加“用 runtime filter 转成的谓词对 FileStats 再裁剪”的钩子。Bloom 在 MVP 不与 Parquet / v1 共用（footer Bloom 与 join 侧执行期 Bloom 用途不同），阶段 1 再定句柄（同意 `watch` 通道）和是否共用格式。
- **阶段 1 起**：自研 runtime filter 框架（IN / Bloom / MinMax / IN_OR_BLOOM 类型；Local RF / Global RF）：
  - 规划：优化器在 hash join probe 侧扫描上挂 `ScanPredicate::Runtime(id)`，按 build 侧大小和预估选择率决定是否生成。
  - 执行：扫描 Processor 的 `event()` 在 filter 未到达、且等待未超时（`runtime_filter_wait_ms`，**默认值待定**）时返回 `Async` 等待；到达后在 split 级（文件统计）、row group 级、行级三层应用。
  - 跨节点（阶段 1）：build 分布在多个节点时合并成 Global RF，需要 Exchange 协议支持。

### 9.7 异步 IO 与预取

- 阶段 1 扫描是 **Async Processor**：每个扫描源维护一个预取窗口（`prefetch_bytes`，默认约两个 split 的预计读取量），当前 split 解码时提前发起下一个 split 的 footer / 列块读取；footer 与页索引命中 DataFusion `FileMetadataCache` 时不发请求。
- 合并小范围读：同一文件的多个列块范围合并成大请求（object_store 的 `get_ranges` 会合并相邻范围；阈值需针对 S3 调优）。
- IO 预算属于调度组：`IoContext.io_permits` 来自组的 `io_concurrency`；阶段 3 加本地块缓存（foyer）后，命中缓存的读不占 permit。
- 对象存储延迟高，IO 并发不应等于 CPU 核数：IO 并发 = `min(splits, io_concurrency)`，解码并发 = CPU DOP，两者通过端口解耦——这正是 Processor 图 Sync / Async 分离的收益。
- MVP（DataFusion 执行）：依赖 `ParquetSource` 的异步读取；文件级预取能力有限（55.2 是否有相关配置**待评估**），作为 M4 的性能观察项。

### 9.8 点查与 HSAP（必做，已定见 D16）

HSAP（含行存点查）是必做能力，不再可选。排期以项目经理 2026-11-13 的决定为准：阶段 0 将与存储的点查接口升为正式接口并用替身锁住契约，**不交付生产点查路径**；阶段 1 必达 PointLookup 计划与执行，并同时支持按主键的 UPSERT / DELETE；阶段 2 再做行列混存下的计划选择。

#### 接口（与存储 r3.16 已锁，不另造 trait）

存储已给出如下签名，查询侧原样使用，不改 trait 名、不自撰一套接口：

```rust
pub trait PointLookup: Send + Sync {
    async fn lookup(&self, keys: &RecordBatch, snapshot: &ResolvedSnapshot, projection: &[usize])
        -> Result<(RecordBatch, BooleanArray)>; // found[i] 表示第 i 个键是否命中
}
pub trait RowStore: Send + Sync {
    async fn apply(&self, txn: TxnId, upserts: &RecordBatch, deletes: &RecordBatch)
        -> Result<PendingCommit>;
    fn point_lookup(&self) -> &dyn PointLookup;
}
```

`TableHandle::point_lookup()` 与 `TableReader` 的同一方法均返回 `Option<&dyn PointLookup>`。阶段 0 列存实现可返回 `None`，但上述签名从阶段 0 起锁定。测试可用 mock / `MemEngine` 提供实现。`RowStore::apply` 返回 `PendingCommit`，由调用方交给 `Committer` 提交，实现不得自开事务。

与存储已锁的调用约定：

- `keys`：一行对应一个待查主键；列顺序与表的主键定义一致，类型与主键列一致。
- `projection`：按表 schema 的列下标指定返回列（与已定的 `ColumnId` / field id 映射一致，见 O8）。
- `snapshot`：必须传入本语句已绑定的 `ResolvedSnapshot`（该语句的已提交 Snapshot，含本语句开始前本会话已成功提交的行），与分析查询共用同一套语句级快照（沿用已定的 O1 / QE-12），不得另开一套可见性规则。`TableReader::point_lookup` 使用该 reader 已绑定的 Snapshot，不得改绑到别的 Snapshot，也不得使用早于本会话最近一次成功提交的过期快照。
- 返回的 `BooleanArray`（`found`）长度等于 `keys` 的行数，`found[i]` 表示第 i 个键是否命中。未命中行不出现在返回的 `RecordBatch` 中；`RecordBatch` 中命中行的相对顺序与 `keys` 中对应键的相对顺序一致，执行层按 `found` 对齐。

#### 协议与语法

解析、绑定仍走现有 MySQL `COM_QUERY`，不另开点查协议。`SELECT`、按主键的写入与分析查询一样经 §3 前端处理，标识符规则仍按已定的 MySQL 兼容策略（D2）。按主键的 UPSERT 使用 MySQL 兼容语法（例如 `INSERT ... ON DUPLICATE KEY UPDATE`）；具体句型以产品 / 兼容清单为准，本文不另行创造 SQL。`DELETE` 按已定标识符规则辨识。**禁止**协议层绕过规划器直接调用存储 `point_lookup`：点查必须进入执行计划，做成 PointLookup 计划算子后再执行；带 join 或其他算子时，PointLookup 只是计划里的一个源算子。

#### 规划

优化器识别「对主键的等值或 IN」（`pk = const`、`pk IN (...)`，复合主键则覆盖全部主键列且均为等值 / IN，不含额外残余谓词）为 PointLookup 计划。实现可用 `UserDefinedLogicalNode` + `ExtensionPlanner`，或在物理规划中短路为 `PointLookupExec`。若谓词不是纯主键等值 / IN，退回普通扫描（`TableReader::plan` / `scan`），不走点查路径。

阶段 0：`TableHandle::point_lookup()` 返回 `None` 时，本应走 PointLookup 的 SQL **报 `Unsupported`**，不得静默退化为全表扫描却宣称为已交付点查能力。

#### 执行

阶段 1 执行时绑定该语句的已提交 Snapshot（语句级快照，含本语句开始前本会话已成功提交的行）。短路调用存储的 `TableReader::point_lookup`（与 `TableHandle` 同一方法）或 `PointLookup::lookup` 时，使用该已绑定快照与投影，不得改绑，也不得使用早于本会话最近一次成功提交的过期快照。对此类查询**禁止**退化为全表 `TableReader::scan`，也**禁止**从协议层绕过规划器。阶段 1 须在 `DataFusionExecutor` 与 `ProcessorExecutor` 上都能跑通（利用已定的 DataFusion 孤岛迁移，D5）：前者以 `PointLookupExec` 作为 `ExecutionPlan` 直接执行，后者由 `PipelineBuilder` 译为 `PointLookupSource`（§7.6）。

调度组：阶段 1 起就把规划为 PointLookup 的语句抓进 `point_query` 组（时间片更短，已定见 D8），只做调度隔离，**不能替代** PointLookup 计划算子。

#### 按主键的 UPSERT / DELETE

阶段 1 同时支持按主键的 UPSERT / DELETE，并接受按完整主键或 Unique 键的 `UPDATE`，与按键 UPSERT 走同一套 `RowStore::apply`（或等价路径）和可见性，不另开路径。缺少完整键谓词的 `UPDATE` / `DELETE` 仍报 `Unsupported`。写入在会话 / `TxnManager` 已 `begin` 的事务内进行。查询侧不在 `apply` 之后自行提交：成功则把待提交结果交回，失败则 abort；提交权仍在语句结束处的 coordinator 调用 `Committer.commit`（已定见 O10，不改提交权）。INSERT 若因导入中途 `TRUNCATE` 收到 `data_epoch` Conflict，必须 abort，不要 rebase（O10 已定，对点查写入路径同样适用）。只做全行 UPSERT，阶段 1 不做 `REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义。

点查执行时绑定该语句的已提交 Snapshot（语句级快照），其中包含本会话在本语句开始前已经成功提交的行。本会话已经提交的写入，在后续语句的点查与扫描中必须可见，不读未提交行。`TableReader::point_lookup` 使用该 reader 已绑定的 Snapshot，不得改绑，也不得使用早于本会话最近一次成功提交的过期快照。语句级快照仍与分析查询一致（O1 / QE-12）：后一条语句绑定新的语句快照，以看到本会话前一条已提交的结果。

#### UNIQUE KEY 映射（已定，总体方案 Q13 / 存储 r3.10，沿用至 r3.12）

阶段 1 的 `UNIQUE KEY` 映射到同一套主键实现，查询引擎**不另做独立 Unique 路径**，也不提供 Merge-on-Read Unique。`PRIMARY KEY` 与 `UNIQUE KEY` 两种建表语法都接受；catalog 保留用户写下的 `keys_type`（便于 `SHOW CREATE TABLE` 还原），但点查与按键 UPSERT / DELETE 共用 `PointLookup` / `RowStore::apply`。`UNIQUE KEY (cols)` 的列就是表的键，规划与执行中的「主键等值 / IN」对这两种表同样适用。阶段 1 带 `PRIMARY KEY` 或 `UNIQUE KEY` 的表默认 `orientation = row`。MySQL 式二级 UNIQUE、一张表多个 UNIQUE 索引，阶段 1 不支持，明确报 `Unsupported`。PRIMARY KEY 另加非空约束，由写入路径与存储执行。

#### 阶段 2：行列混存计划选择

行列混存时，优化器按代价与访问模式在 PointLookup 与列存扫描之间选择（点查走行存，分析扫描走列存，或按估计代价二选一）。双写一致性以存储 Hybrid / `Committer` 为准，查询侧不另做一套可见性协议。阶段 2 之前不在查询引擎内实现这套计划选择。

## 10. MVP 范围与里程碑

### 10.1 查询引擎在阶段 0 的范围

**做**：

- `FerrolapDialect` + OLAP DDL；`IdentifierPolicy`（`MySqlPolicy`）与作用域感知的列名改写；MySQL 兼容函数首批清单；`VarProvider`；`EXPLAIN [ANALYZE]`。
- DataFusion 装配：`FerrolapCatalogList`、`FerrolapTable`（`scan_with_args`、过滤下推协商、统计）、`FerrolapSink`、`FILES()`。
- `Expr` → `ScanPredicate` 转换；配合存储层的 Manifest / 文件 / 分桶裁剪；count/min/max 聚合下推；原生路径装上 `CachedParquetFileReaderFactory`。
- `QueryExecutor` + `DataFusionExecutor`；两个运行时；准入、超时、`KILL`、`FairSpillPool` + 每查询内存上限；`SchedulingGroupId` 贯穿。
- `ferrolap-stats` 数据模型；Manifest 中的 NDV 草图（`datasketches` HLL，已定见 D7，与存储层联合写入）；`FerrolapStatsProvider`。
- 按 D3 交付 `DphypJoinReorder` 规则。
- 与存储锁定 `PointLookup` / `RowStore` / `TableHandle::point_lookup` 的 trait 签名及 §9.8 调用约定；测试可用 mock / `MemEngine`。

**不做**：Cascades、Processor 调度器、ANALYZE / 直方图 / MCV、资源组、自研 runtime filter、hash join spill、MV 改写、PG 方言；**不交付生产点查路径**，也不交付按主键的 UPSERT / DELETE（均属阶段 1，已定见 D16）。列存表 `point_lookup()` 返回 `None` 时，点查 SQL 报 `Unsupported`。

### 10.2 里程碑（查询引擎视角，与 phase1 草案 v5 §9 对齐）

| 里程碑 | 对齐 phase1 | 交付物 | 验收标准 |
| --- | --- | --- | --- |
| **QE-0 前端与内存执行** | M2 | `FerrolapDialect`、DDL AST；`MySqlPolicy` + 列名改写；`ferrolap-query` 装配（catalog 适配、基于 `MemEngine` 的 `FerrolapTable`、`FerrolapSink`、`VarProvider`、首批函数）；`QueryExecutor` + `DataFusionExecutor`；准入 / 超时 / 取消 | 基于 `MemEngine` 的仓库内 `.slt` 只放自写用例（DDL、INSERT、大小写规则：表名敏感、列名不敏感、别名、`USING`、子查询、CTE），全部通过；TPC-H 派生 22 条（SF0.01）由测试工具在运行时获取或生成，放入 gitignore 目录，结果正确（符合测试负责人 G-15 / 总体方案 M2 / §8.1）。复用 DataFusion `.slt` 时排除 TPC-H / ClickBench。`KILL QUERY` 在 1 s 内生效 |
| **QE-0b 点查接口锁定** | 阶段 0（与 M1/M2 并行） | 与存储锁定 `PointLookup` / `RowStore` / `TableHandle::point_lookup` 签名及 §9.8 约定；mock / `MemEngine` 可供单测。**不交付生产点查路径** | 列存表 `point_lookup()` 返回 `None` 时，主键等值 / IN 的点查 SQL 报 `Unsupported`（不静默走全表扫描）；对 mock / `MemEngine` 的接口契约测试通过 |
| **QE-1 列存扫描与下推** | M4 | `Expr` → `ScanPredicate`；对接 `TableReader::plan`（文件级 + 分桶裁剪）；原生路径 `DataSourceExec(ParquetSource)` + 元数据缓存；`statistics()`；count/min/max 下推；`ferrolap-stats` 模型 + `datasketches` HLL 写入（与存储层联合，D7）；评估 `pushdown_filters` / `Utf8View`（QE-1 对比后再定，倾向开启，D14） | TPC-H 派生 SF1 由测试工具在运行时获取或生成到 gitignore 目录（G-15，不入库），结果正确；`EXPLAIN` 显示裁剪前后文件数；分桶键等值查询只读约 1/n 的文件；`SELECT COUNT(*)` 不读数据文件；`EXPLAIN ANALYZE` 中可见动态过滤器生效（如 TPC-H Q5 / Q9 probe 侧扫描行数下降） |
| **QE-2 MySQL 语义补齐** | M5 / M7 | 类型 / 运算语义差异修正（兼容清单）；预处理语句；BI 探测语句；`SHOW` 系列；`information_schema` | 经 MySQL 协议跑的全部 `.slt` 通过；phase1 §6.7 的客户端探测语句全部成功 |
| **QE-3 资源治理与统计注入** | M6 前后 | 每查询内存上限 + `TrackConsumersPool` 报错信息；hash join 内存不足时改 SMJ 自动重试（已定见 D9）；spill 目录；`FerrolapStatsProvider` 注入 NDV；按 D3 交付 `DphypJoinReorder` | 10 个并发 TPC-H SF1 查询 + 1 个 SF10 大查询不 OOM；SF10 下单查询内存上限 2 GB 时 Q18 / Q21 能跑完（spill 或重试）；打乱 TPC-H 的 FROM 顺序后，计划估计代价与原顺序相差 < 10% |
| **QE-4 基线** | M8 | 基准脚本中的查询引擎部分；`EXPLAIN ANALYZE` profile 汇总；性能回归门槛 | TPC-H 派生 SF10（22 条）、SSB SF10（13 条）、ClickBench（43 条）查询文本运行时获取、不入库（G-15），结果正确并产出基线；与同机用 DataFusion CLI 直接查询同一批 Parquet 文件相比，总耗时不超过其 1.2 倍（衡量 Ferrolap 封装开销） |

阶段 1~4（概要，后续分别写设计）：

| 里程碑 | 阶段 | 交付物 | 验收标准 |
| --- | --- | --- | --- |
| QE-5 Processor 骨架 | 1 | `ferrolap-exec`：Processor / 端口 / 调度器（CPU 池 + IO 运行时）/ `PipelineBuilder` / DataFusion 孤岛；`ProcessorExecutor` 可配置切换 | 全部 `.slt` 在两种执行器上结果一致；孤岛模式性能不劣于 `DataFusionExecutor` 的 1.1 倍 |
| QE-6 原生算子 + 时间片 + 调度组 | 1 | 原生 Scan / Filter / Project / HashAgg / HashJoin（含 grace spill）/ Sort；时间片；`default` / `background` / `point_query` 组（阶段 1 起对已规划为 PointLookup 的语句做调度隔离，**不能替代** QE-6b 的 PointLookup 算子）；`HierarchicalMemoryPool` | TPC-H SF10 不劣于 QE-4 基线；混合负载：后台 1 个 SF100 大查询运行时，点查询 p99 延迟增幅 < 2 倍（以无调度组时为对照）；hash join 在内存上限下可 spill 完成 |
| QE-6b PointLookup 与按主键写入 | 1 | PointLookup 计划与执行（主键等值 / IN，禁止走全表扫描）；按主键的 UPSERT / DELETE，以及按完整键的 UPDATE（`RowStore::apply`，提交权仍按 O10；缺完整键谓词报 Unsupported）。须在 `DataFusionExecutor` 与 `ProcessorExecutor` 上都能跑通。本行是本文 §10.2 的查询引擎里程碑，**不是** §11.3 元数据对齐项 QE-6 | 主键等值 / IN 的自写 `.slt` 结果正确；`EXPLAIN` 显示 PointLookup 计划算子而不是全表 Scan；执行期短路调用存储 `point_lookup`，禁止走全表扫描，也禁止协议层绕过规划器；与同快照分析查询结果一致（O1 / QE-12）；按主键的 UPSERT / DELETE 以及按完整键的 `UPDATE` `.slt` 通过（`UNIQUE KEY` 表与 `PRIMARY KEY` 表走同一路径）；缺少完整键谓词的 `UPDATE` / `DELETE` 报 `Unsupported`；本会话已提交行在后续语句的点查与扫描中可见，不读未提交行；`point_lookup` 使用语句已绑定快照，不得改绑，也不得使用早于本会话最近一次成功提交的过期快照；两种执行器结果一致；`point_query` 调度组不能替代本项算子验收 |
| QE-7 分布式执行 | 1 | Exchange（Arrow Flight）Processor、全局 runtime filter、bucket / colocate 扫描（与分布式负责人合作） | 3 个计算节点跑 TPC-H 派生 SF100 结果正确，相对单节点加速比 ≥ 2.2 |
| QE-8 统计与 ANALYZE | 2 | 直方图 / MCV / 自动 ANALYZE（background 组）；`SHOW STATS` | 基数估计 q-error 中位数 < 2、p90 < 10（TPC-H / TPC-DS 派生；JOB 需许可确认后再加，已定见 D15） |
| QE-9 Cascades | 2（框架可提前到阶段 1 后半，已定见 D4） | memo、规则、属性 enforcer、代价模型、DPhyp 集成、`EXPLAIN MEMO`；影子模式 → 默认 | 影子模式下 TPC-H 22 条、TPC-DS 派生 99 条全部能出计划且结果与规则优化器一致；切默认前 TPC-DS 派生 SF100 总耗时比规则优化器快 ≥ 20%，单条回退不超过 30%；优化耗时 p99 < 1 s |
| QE-9b 行列混存计划选择 | 2 | 优化器按代价 / 访问模式在 PointLookup 与列存扫描之间选择；双写一致性以存储 Hybrid / `Committer` 为准。本行是本文 §10.2 的查询引擎里程碑，**不是** §11.3 元数据对齐项 | 同一张 Hybrid 表上：主键等值 / IN 的 `EXPLAIN` 选择 PointLookup，分析型扫描选择列存扫描（或按代价可解释地二选一）；点查与同快照分析查询结果一致；相关 `.slt` 通过 |
| QE-10 资源组 | 3 | 属性、Classifier、独占核、大查询熔断 | 两组满负载时 CPU 占比与配置份额偏差在 ±10% 以内 |
| QE-11 MV | 4 | SPJG 改写规则 + MvScan；与 Dynamic Table 刷新联调 | §6 SPJG 能力清单逐项有 `.slt`；SSB 上建 MV 后查询命中改写且加速 |

### 10.3 人力与依赖

- 阶段 0 查询引擎约 1.5 人 × 12 周（与 phase1 的 12~16 周总工期同步）。关键依赖：M1 的 storage-api trait（QE-0 开工前要定 `ScanPredicate` / `ScanRequest`，并与存储锁定 §9.8 的 `PointLookup` / `RowStore` 签名）和 M4 的 Manifest 统计字段（QE-1 前要定 HLL）。
- QE-0 可以先基于 `MemEngine` 开工，不阻塞存储层，也不被存储层阻塞。QE-0b 的接口契约测试同样可先用 mock / `MemEngine`。QE-6b 依赖存储阶段 1 的点查 / 行存实现，但计划节点与 `.slt` 骨架可提前用 mock 并行准备。

## 11. 决策记录与对齐清单

### 11.1 已定决策

项目经理于 2026-11-13 按原文档推荐拍板 D1–D15。同日稍后转达 Wei 决定并给出 HSAP 排期，已写入 D16；同日再确认 `UNIQUE KEY` 映射到同一套主键实现（总体方案 Q13 / 存储 r3.10，沿用至 r3.12），已写入 D17。下表为已定结论，不再作为待决策项。

| # | 问题 | 决定 | 说明 |
| --- | --- | --- | --- |
| D1 | 是否以 DataFusion `LogicalPlan` / `Expr` 作为唯一逻辑 IR | 是；Cascades memo 内部用自有算子枚举包住 `Expr` | 自研完整逻辑 IR + Binder 的工作量以人年计；跟随 DataFusion `Expr` 演进的代价用 §2.4 的隔离措施控制 |
| D2 | MySQL 列名大小写不敏感怎么实现 | 绑定前做作用域感知的 AST 改写，同时向 DataFusion 上游贡献“列名大小写不敏感解析”选项（A + C 并行） | MVP 用改写（可控、可测），上游合入后删掉改写。不自研 Binder 替换 `SqlToRel` |
| D3 | MVP 是否提前上 DPhyp join 重排（作为 DataFusion `OptimizerRule`） | 是，QE-3 交付 | DataFusion 没有基于代价的多表 join 重排；该模块在阶段 2 可原样复用 |
| D4 | Cascades 何时启动 | 阶段 1 后半以影子模式起步，阶段 2 切默认 | Cascades 需要长时间打磨（架构决策文档风险 1）；影子模式不影响线上，能尽早积累计划对比数据 |
| D5 | Processor 调度器怎么迁移 | DataFusion 孤岛 + 逐个算子替换 | 项目经理 2026-11-13 正式确认。每一步都能 A/B 验证，风险可控 |
| D6 | ANALYZE 统计存放在哪 | 不可变对象（与数据同一对象存储）+ MetaStore 只存指针 | 与 phase1“MetaStore 只存指针”一致；内部系统表方案需要先有可写的内部表，MVP 不具备 |
| D7 | NDV 草图的算法与编码 | 采用官方 Apache DataSketches Rust crate **`datasketches` 0.6.0**（Apache-2.0），在 `ferrolap-stats` 中用可合并 HLL（`lg_k` = 12）；`storage-api` 只存不透明字节。不采用 cxx 绑定，也不采用非官方、不与 DataSketches 编解码互通的 HLL crate（不因 ISC 许可证本身排除，总体方案 §4.4 仍允许 ISC）。M4 若 Manifest 体积不可接受，则降级为只在 Manifest / Snapshot 级存草图；HllType、跨语言 hash 与 Puffin 包装在 M4 前与存储最终冻结 | **crates.io 核实（2026-11-13）**：`datasketches` 0.6.0 于 2026-10-29 16:59 UTC（Asia/Shanghai 2026-10-30 00:59）发布，许可证 Apache-2.0，仓库 `apache/datasketches-rust`，是 Apache DataSketches 官方 Rust 组件，当时总下载约 692 万、近 90 日约 501 万。feature `hll` 提供可合并的 `HllSketch` / `HllUnion`，feature `theta` 提供 `ThetaSketch`；README 写明序列化格式经 [DataSketches TCK](https://github.com/apache/datasketches-tck)，用 Java / C++ / Go 夹具测试。示例即为 `HllSketch::new(12, HllType::Hll8)`，对应 p = 12。MSRV 1.86，低于本项目 1.94；目前只支持小端目标；跨语言对同一输入更新时需使用其 `hash::value` 兼容编码。对照：`apache-datasketches` 0.4.0（MIT OR Apache-2.0，2026-11-10）为第三方 C++ cxx 绑定，下载量约 200，不作为首选；`datasketches-sys` 已 yank；`dsrs` 0.6.1 停更于 2021-09。其他 HLL crate 不采用：`hyperloglog` 不因许可证排除（总体方案 §4.4 仍允许 ISC），因其非官方且不与 DataSketches 编解码互通而不采用；`cardinality-estimator` 等同样不声称与 DataSketches 互通。因此按“有成熟且 Apache-2.0/MIT 的兼容实现就用”的已定策略选 B。`storage-api` 只存不透明字节。体积风险与 HllType、跨语言 hash、Puffin `apache-datasketches-theta-v1` blob 包装，**实现待 M4 前与存储最终确认** |
| D8 | 时间片默认值 | 默认 100 ms（phase1 §3.5 已写）；`point_query` 组用更短值（如 20 ms） | QE-6 用混合负载实测后再调 |
| D9 | MVP 中 hash join 内存不足怎么处理 | 报错后改用 SMJ 自动重试一次 | 自研 grace hash join 依赖 Processor 框架，放阶段 1 |
| D10 | runtime filter 方案 | MVP 用 DataFusion 动态过滤器，阶段 1 自研（含跨节点） | 与 S7、§11.3 QE-8 一致 |
| D11 | MV 改写放在哪 | 放在 Cascades 内，与原方案按代价竞争 | 阶段 2 设计 `LogicalProps` 时要预留等价类和约束 |
| D12 | 代价模型形态 | 多维（CPU / 内存 / 网络 / IO）加权 | 权重为会话变量，便于实验 |
| D13 | 新增 crate，以及 phase1 Q7 的范围 | 新增 `ferrolap-stats`（阶段 0，不依赖 DataFusion）和 `ferrolap-optimizer`（阶段 1/2）。phase1 Q7 允许直接依赖 DataFusion 的集合为：`ferrolap-query`、`ferrolap-storage-columnar`、`ferrolap-optimizer`、`ferrolap-exec`、`ferrolap-load`。**依赖方向**（数据接入 A2）：`ferrolap-load` 可以依赖 DataFusion，**不得**依赖 `ferrolap-query`；`ferrolap-query` 可以依赖 `ferrolap-load`。禁止依赖 DataFusion 的集合：`ferrolap-types`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-protocol`、`ferrolap-stats`、`ferrolap-sql` | `ferrolap-stats` 必须独立，否则存储层为写统计要依赖 DataFusion，违反 phase1 §3.3。CI 依赖方向检查须覆盖允许集、禁止集，以及 load 不得依赖 query |
| D14 | MVP 是否开启 `Utf8View` 与 Parquet `pushdown_filters` | **QE-1 用 TPC-H / ClickBench 对比后再定**，倾向开启 | 与存储 O4 一致；存储侧无依赖 |
| D15 | 基数估计用什么数据集评测 | 先用 TPC-H / TPC-DS 派生；JOB（IMDB 数据）等许可确认后再加 | 与 phase1 P4 一样运行时获取、不入库 |
| D16 | HSAP（含行存点查）排期 | **必做，不再可选**。阶段 0 将与存储的 `PointLookup` / `RowStore` / `TableHandle::point_lookup` 升为正式接口并用替身锁住契约（r3.10 起锁定，沿用至 r3.12），**不交付生产点查路径**（列存 `point_lookup()` 返回 `None` 时点查 SQL 报 `Unsupported`）；阶段 1 必达 PointLookup 计划与执行（主键等值 / IN，禁止走全表扫描），语句快照与分析查询一致（O1 / QE-12），并同时支持按主键的 UPSERT / DELETE（走 `RowStore::apply` 或等价路径，提交权仍按 O10）；阶段 2 再做行列混存下的计划选择。协议仍走现有 MySQL `COM_QUERY`，不另开点查协议。UPSERT 为 MySQL 兼容语法，具体句型以产品 / 兼容清单为准 | 项目经理 2026-11-13 已定。不改变 D1–D15、O1–O10、元数据 QE-1～QE-12 的已冻结结论。细节见 §9.8，里程碑见 QE-0b / QE-6b / QE-9b |
| D17 | `UNIQUE KEY` 映射（总体方案 Q13） | 阶段 1 映射到同一套主键实现，**不另做独立 Unique 路径**，也不提供 Merge-on-Read Unique。两种建表语法都接受；catalog 保留用户写下的 `keys_type`，点查与按键 UPSERT / DELETE 共用 `PointLookup` / `RowStore::apply`。`UNIQUE KEY (cols)` 的列即表的键。带键表默认 `orientation = row`。二级 UNIQUE、一张表多个 UNIQUE 索引阶段 1 报 `Unsupported`。只做全行 UPSERT，不做 `REPLACE` / `REPLACE_IF_NOT_NULL` | 项目经理 2026-11-13 转达：架构师已拍板，并已写入存储 r3.10（沿用至 r3.12）。细节见 §9.8 |
| D18 | FLOAT/DOUBLE 谓词比较序 | 采用与存储 r3.20 / r3.21 §8.6 相同的 IEEE-754 数值序（WHERE / 谓词求值，含残余 `FilterExec`），不是 Arrow totalOrder，也不是位型序。条文见 §3.6。合入门禁：`+NaN > +Inf`、`-NaN < -Inf`、同载荷 `NaN = NaN` 不得再出现在 WHERE 真值里。文件级浮点裁剪在门禁 B+C（结果等价矩阵）通过后按存储 r3.21 的保守规则打开；不定 MIN/MAX 聚合语义，不打开 S10 | 架构师 2026-11-28 定案（门禁 A 已合入，门禁 B+C 见 `docs/design/decisions/2026-11-28-m4-float-prune.md`） |

### 11.2 与存储层对齐（O1–O10 与 S1–S12 合并）

对照《存储层详细设计》当前稿 **r3.21**（扫描 / 统计对齐原文写入 r3.2 §9.6 并沿用至 r3.12；点查 / 行存接口见 r3.10 起，会话可见性见 r3.12 / HSAP-3，`UNIQUE KEY` 映射见 Q13；统计见 r3.6+ §8.6，文件级浮点裁剪见 r3.21）。下列 O1–O10 / S2–S12 已于 2026-11-13 双方确认并冻结（r3.2 补充了 field id 写入、O1 重试规则，以及 INSERT 遇到 `data_epoch` Conflict 的处理），结论不变。合并编号避免与存储开放问题重复。点查路径按 D16 与 §9.8 对齐，不改本表已冻结项。

| # | 问题 | 双方提案与结论 | 状态 |
| --- | --- | --- | --- |
| O1 | 一条语句多次引用同一表时如何共享快照 | 同意存储：`ferrolap-session` 语句上下文按 `TableId` 缓存 `Arc<ResolvedSnapshot>`，`StorageTableProvider` 从上下文取；绑定阶段每表只 `load_snapshot` 一次。与元数据 QE-12 一致：只读查询整查询重试复用同一组快照；写入因冲突或 abort 后重试必须重新规划并绑定新快照 | 已对齐（2026-11-13） |
| O2 / S1 | `ScanPredicate` IR 的覆盖范围 | MVP = 列与常量比较、IN、IS NULL、BETWEEN、AND/OR，列用 `ColumnId`；`NOT` 尽量用已有 `negated`。前缀 `LIKE 'abc%'` 转范围比较作为第二步；`date_trunc` 等与 runtime filter 引用放阶段 1。cast 仅在不改变比较顺序时转换 | 已对齐（2026-11-13） |
| S2 | 下推精度语义 | 文件级一律 Inexact；`supports_filters_pushdown` 返回 Inexact，扫描之上保留 `FilterExec`。`ScanPlan` 已加与谓词一一对应的 `pushdown: Vec<PushdownKind>`（用了文件统计为 Inexact，未使用为 Unsupported）。若开启行级 `pushdown_filters`，再考虑对已精确过滤的谓词声明 Exact | 已对齐（2026-11-13） |
| S3 | 裁剪求值器放在哪 | 在 `storage-api`，基于 `ScanPredicate` 做三值逻辑，不依赖 DataFusion `PruningPredicate`。完整 `Expr` 另走 `ParquetSource::with_predicate` | 已对齐（2026-11-13） |
| O3 / S9 | 是否声明 hash 分区和输出有序性 | MVP 不声明 hash 分区，也不声明 `output_order`。阶段 1 在按 bucket 分组且 scheme 一致时声明 `Hash(分桶列)`；Compaction 保证文件间不重叠后再声明 `output_order` | 已对齐（2026-11-13） |
| O4 / D14 | 是否开启 `pushdown_filters` / `Utf8View` | 存储无依赖。QE-1 用 TPC-H 派生 / ClickBench 对比后再定，查询侧倾向开启 | 已对齐（2026-11-13）；最终开关仍待 QE-1 对比 |
| O5 | 文件级统计交给 DataFusion 时的精确性 | 行数、`null_count` 精确。`StatValue::Utf8` 边界按存储 §8.6 C4 推断精度（字节长度 ≥ 61 视为可能截断，不精确；< 61 视为精确）；`StatValue::Bytes` 边界一律精确。不精确边界只能用于裁剪，不能用于 MIN/MAX 聚合下推（S10） | 已冻结（2026-11-27，随 C4） |
| O6 / S6 | `ScanPlan` 字段与 EXPLAIN、缓存读取工厂 | 接受存储现有 `ScanPlan` 为基线（`file_groups` / `statistics` / `pruning` / `pushdown` / `PlannedFile`）。`pruning` 写入扫描算子 metrics 并出现在 `EXPLAIN` / `EXPLAIN ANALYZE`；`est_rows` 进 `TableScanStats`；预留 `agg_result`。必须显式装上 `CachedParquetFileReaderFactory`，用 footer 大小作 `metadata_size_hint`，用 Manifest 创建时间构造文件元数据，避免额外 HEAD | 已对齐（2026-11-13） |
| O7 | 阶段 2 删除向量如何传给 `ParquetSource` | 阶段 2 前再评估当时 DataFusion 的扩展点（例如 `PartitionedFile` 扩展字段 + 自定义 reader factory） | 已对齐（2026-11-13） |
| O8 / S12 schema | Schema 演进：旧文件缺列时补 NULL | 按 `ColumnId` / Parquet field id 映射，缺列补 NULL。已对照 DataFusion 55.2.0：`DefaultPhysicalExprAdapterFactory` 按列名匹配（`index_of(name)`），缺的可空列补 NULL；`SchemaAdapter` 已在 52 移除。按 ColumnId 稳定映射（例如 RENAME）需要自定义 `PhysicalExprAdapterFactory`，用 `PARQUET_FIELD_ID_META_KEY` 匹配。存储已确认：从 MVP 第一批写入起，就在每个 Arrow / Parquet 字段上打 `PARQUET_FIELD_ID_META_KEY`（值 = `ColumnId`），已写入存储 r3.2 §6.2。M7 时查询侧安装按 field id 匹配的 `PhysicalExprAdapterFactory`，缺列补 NULL | 已对齐（2026-11-13） |
| O9 / S10 limit | limit 下推语义 | 没有残余谓词时，存储层才允许按行数截断文件列表。MVP 文件级裁剪一律 Inexact，有残余过滤时不把 `LIMIT` 传给扫描（含 `ParquetSource` / `StorageScanExec`），由上层在残余 Filter 之后再应用 | 已对齐（2026-11-13） |
| S10 聚合下推 | count / min / max 走汇总的前提 | 与 limit 相同，**没有残余谓词**时才能走汇总。无删除向量且行数精确时 `COUNT(*)` 可不读数据文件；min/max 还要求该列边界按存储 §8.6 C4 为精确（`Utf8` 字节长度 < 61；`Bytes` 一律精确）。带 `WHERE` 时，文件级 Inexact 不能给出精确 COUNT（留下的文件可能没有匹配行），必须回退扫描。阶段 2 出现删除向量后一律回退（有精确删除计数时再讨论修正 COUNT）。结果经 `ScanPlan.agg_result` 返回 | 已对齐（2026-11-13） |
| O10 | `TableProvider` / INSERT `DataSink` 的事务边界 | **提交权不在 DataSink**。`TxnManager` / 会话 `begin`，把 `TxnHandle` 与 `WriteOptions` 交给 `DataSink`；`DataSink` 不自己 begin/commit，只持有 `TableWriter`。成功则 `finish()` 把 `PendingCommit` 交回，失败则 `TableWriter.abort()` 并由 coordinator 调 `TxnManager.abort`。提交权在语句结束处（单机即本进程 coordinator）：`Committer.commit(..., TxnManager.commit_extras(h) ⊕ 其他 extras)`，成功后再 `on_committed`。`TxnManager` 放 `ferrolap-catalog`，由元数据工程师负责，已拍板。分布式写入按元数据设计 §7.4，compute 不直接写 Manifest / 表头（见 §11.3 QE-9）。**已定**：导入中途发生 `TRUNCATE` 时，提交返回 Conflict（用 `data_epoch` 检测），不把行写回空表；INSERT 路径碰到这个错误必须 abort，不要 rebase | 已对齐（2026-11-13） |
| S4 / S5 | 写入期统计字段与访问开销 | 接受存储字段：Manifest 每个 Segment 有 `row_count`、`size_bytes`，每列 `min/max/null_count/uncompressed_bytes` 与可合并 NDV 草图（`ndv_sketch` 提前到 M4 写入）。字符串 min/max 截断 **64 字节**（Q10）：按 UTF-8 字节截到码点边界，按原始字节序比较；精度按存储 §8.6 C4 推断（`Utf8` 边界字节长度 ≥ 61 视为可能截断，不精确；< 61 视为精确）。截断时 min 用前缀，max 必须上取整（末字节 +1 并进位，进位不改长度）；全 `0xFF` 无法进位，或进位后不是合法 UTF-8（C5）时，max 记为无上界（`None`）。不精确边界只能用于裁剪，不能用于 MIN/MAX 聚合下推。超长二进制（min 或 max 超过 64 字节）两端都不写，`StatValue::Bytes` 边界一律精确。Snapshot 与 ManifestRef 都持有列级汇总；`Committer` 提交时增量维护（Append 合并新 Manifest 汇总，Replace 合并剩余 ManifestRef，O(Manifest 数)）。`statistics()` 必须从已缓存的 `ResolvedSnapshot.summary` O(1) 取到，规划期不能遍历 Manifest 再合并。编码放 `ferrolap-stats`（`storage-api` 只存不透明字节）。算法按 D7 采用 `datasketches` 0.6.0；体积若 M4 不可接受则降级为只在 Manifest / Snapshot 级存草图 | 已对齐（2026-11-13） |
| S7 | runtime filter 与文件级跳过 | 原则同意。MVP 用 DataFusion 动态过滤器；`PlannedFile` 带 `FileStats`。若 55.2 不能在打开文件前按 Manifest 统计跳过整个文件，阶段 1 由存储扫描路径加“用 runtime filter 转成的谓词对 FileStats 再裁剪”的钩子。Bloom 在 MVP 不与 Parquet / v1 共用（footer Bloom 与 join 侧执行期 Bloom 用途不同）；阶段 1 再定句柄（同意 `watch` 通道）和是否共用格式 | 已对齐（2026-11-13） |
| S8 | 分桶 hash 函数 | **已冻结**为 `BUCKET_SCHEME_V1`（PR #65 C1）。版本化函数放 `ferrolap-types`，写入和查询（含 shuffle）共用，是唯一公共入口；存储只调用它填写 `bucket_id`。NULL 映射为 `HashInput::Null` 哨兵。编码、跨类型强制转换与 colocate 类型族规则见 §9.4 与存储 r3.16 §9.6 S8 | 已冻结（2026-11-27） |
| S11 | 阶段 1 的 split 级读取与 IO 预算 | 阶段 1 增加 `open_split`（或等价接口）与 `IoContext`，阶段 0 不实现。IO / 预取预算由调度组分配，并约定 range 合并阈值。阶段 3 缓存命中是否占预算届时再定 | 已对齐（2026-11-13） |
| S12 指标字段 | 执行期扫描指标 | `ScanMetrics` 字段为 `bytes_read`、`requests`、`files_opened` / `files_skipped`、`row_groups_read` / `row_groups_skipped`、`pages_read` / `pages_skipped`（parquet 层不可得则 0）、`metadata_cache_hits` / `metadata_cache_misses` | 已对齐（2026-11-13） |

### 11.3 与分布式元数据对齐（QE-1～QE-12）

对照《分布式与元数据详细设计》§6、§11.1。编号是该文档的对齐项，**不是**本文 §10.2 的查询引擎里程碑。分布式元数据工程师已于 2026-11-13 确认全部同意、无分歧；下列补充不影响结论。

| # | 问题 | 查询侧立场与补充 | 状态 |
| --- | --- | --- | --- |
| QE-1 | 片段计划 IR | 阶段 1 序列化 DataFusion 物理计划 + datafusion-proto 扩展节点（Exchange、Ferrolap 扫描）；自有 IR 后续替换 | 已对齐（2026-11-13） |
| QE-2 | 分桶 / colocate 的优化器表示与哈希函数 | **已冻结**为 `BUCKET_SCHEME_V1`（PR #65 C1）。哈希函数放 `ferrolap-types` 并版本化，编码见存储 r3.16 §9.6 S8。`DistributionSpec::Hash { kind: Bucket }`；混合 bucket scheme 退化为普通 shuffle。查询侧等值裁剪、shuffle join 时，常量或对端必须先按分布列声明类型强制转换（含 DECIMAL scale）再编码；无法无损转换的谓词不做 bucket 裁剪。colocate 要求双方分布列的类型族与编码一致：整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。 | 已冻结（2026-11-27） |
| QE-3 | Exchange 传输、背压与压缩 | 推送式 + 信用流控；优先 `DoExchange`，否则 `DoPut`；压缩先用默认，ZSTD / LZ4 可配置。**补充**：Flight 由查询引擎实现；元数据提供 `FragmentDispatcher` / `ExchangeService` 和 `ClusterView` 节点发现 | 已对齐（2026-11-13） |
| QE-4 | 片段放置与 file stealing | 扫描按亲和，其余按负载；只允许普通扫描偷取；bucket-aware 不可偷 | 已对齐（2026-11-13） |
| QE-5 | 溢写 / 大中间结果写何处 | 阶段 1 写本地盘，阶段 3 评估对象存储（须先报项目经理） | 已对齐（2026-11-13） |
| QE-6 | 整查询重试与结果缓冲 | 缓冲阈值可配置、默认关；已发送行不再整查询重试 | 已对齐（2026-11-13） |
| QE-7 | 资源组 / 调度组传递与准入 | 两级准入；`QueryContext` 下发 `resource_group_id` 与 `scheduling_group_id` | 已对齐（2026-11-13） |
| QE-8 | Runtime Filter 跨节点传播 | 查询引擎主导；MVP 用 DataFusion 动态过滤器；阶段 1 跨节点，倾向 Exchange 控制帧。**补充**：元数据提供片段通道和 `ClusterView` | 已对齐（2026-11-13） |
| QE-9 | 分布式写入 Sink | 每个写入实例 `DataSink` 产出 `PendingCommitPart`，coordinator 合并提交。**补充**：按其 §7.4，compute 不直接写 Manifest / 表头。单机 MVP 的 `finish` 交回 / `abort` 与存储 O10 对齐，提交权在语句结束处的 coordinator | 已对齐（2026-11-13） |
| QE-10 | 取消与超时传播 | `KILL` / 超时 → coordinator `cancel` → 实例停止 → Exchange 关闭；要能打断 Flight 与本地扫描 | 已对齐（2026-11-13） |
| QE-11 | 优化器所需集群信息与统计来源 | `ClusterView` + Snapshot 汇总统计；规划期近 O(1)。**补充**：规划期通过 `TableStore::statistics` / Snapshot 汇总提供表级及分区级汇总，不必展开全部 Manifest | 已对齐（2026-11-13） |
| QE-12 | 规划期绑定快照引用 | 规划期绑定 `TableSnapshotRef` 并随片段下发，与 O1 一致。**补充**：只读查询的整查询重试复用同一组 `TableSnapshotRef`；写入因提交冲突或 abort 后重试，必须重新规划并绑定新的快照引用 | 已对齐（2026-11-13） |

### 11.4 待核实的事实

- DataFusion 55.2：`ParserOptions.default_null_ordering` 能否表达 MySQL 的 NULL 排序；`GroupValues` / `JoinHashMap` 等内部部件的公开程度；`ParquetSource` 是否有文件级预取配置；sqlparser 0.62 是否保留 hint 注释。动态过滤器能否在打开文件前按 Manifest `FileStats` 跳过整个文件（若不能，按 S7 在阶段 1 加钩子）。
- `NestedLoopJoinExec` 的溢写已核实：Ferrolap 禁用该路径。内存不足时返回资源耗尽，内连接同样不再溢写，与上游 <https://github.com/apache/datafusion/pull/27583> 关闭溢写一致。

## 12. 参考资料

**Ferrolap**
- 架构决策：`docs/architecture/architecture-decisions.md`（PR #1，已合入 main）
- 单机 MVP 设计：`docs/design/phase1-standalone-mvp.md`（以草案 v5 为准）
- 《存储层详细设计》r3.21：`docs/design/storage-layer.md`（点查 / 行存接口；点查会话可见性见 r3.12 / HSAP-3；`UNIQUE KEY` 映射见 r3.10 / Q13，沿用至 r3.12；r3.6+ §8.6 统计，文件级浮点裁剪见 r3.21；§6.2、§9.6 已与本文 O1–O10 / S2–S12 冻结）
- 《术语表》（已冻结）：`docs/glossary.md`
- 《分布式与元数据详细设计》：`docs/design/metadata.md`（§6、§11.1 QE-1～QE-12）

**DataFusion（2026-11-13 对照 crates.io `datafusion` 55.2.0 源码核实）**
- https://crates.io/crates/datafusion/55.2.0 ；子 crate：`datafusion-session`（`TableProvider`、`ScanArgs`、`ScanResult`、`QueryPlanner`、`ExtensionPlanner`、`PhysicalOptimizerRule`）、`datafusion-expr`（`TableScan.statistics_requests`、`TableProviderFilterPushDown`、`ContextProvider`、`ExprPlanner`、`TypePlanner`、`RelationPlanner`）、`datafusion-physical-plan`（`ExecutionPlan`、`StatisticsRegistry`、`StatisticsProvider`、`SpillManager`、`CooperativeExec`）、`datafusion-physical-optimizer`（默认规则链）、`datafusion-optimizer`（默认规则链）、`datafusion-execution`（`MemoryPool`、`FairSpillPool`）、`datafusion-common`（配置项 `enable_ident_normalization`、`enable_dynamic_filter_pushdown` 等）
- https://docs.rs/datafusion/55.2.0/datafusion/ ；查询优化器指南：https://datafusion.apache.org/library-user-guide/query-optimizer.html

**Apache DataSketches（2026-11-13 对照 crates.io / 官方源码核实）**
- `datasketches` 0.6.0（Apache-2.0）：https://crates.io/crates/datasketches/0.6.0 ；源码与 README：https://github.com/apache/datasketches-rust ；TCK：https://github.com/apache/datasketches-tck ；项目主页：https://datasketches.apache.org
- 对照（不采用）：`apache-datasketches` 0.4.0（MIT OR Apache-2.0，第三方 C++ 绑定）；已 yank 的 `datasketches-sys`；停更的 `dsrs` 0.6.1

**论文**

- G. Graefe, “The Cascades Framework for Query Optimization”, IEEE Data Eng. Bull. 1995
- G. Moerkotte, T. Neumann, “Dynamic Programming Strikes Back”（DPhyp）, SIGMOD 2008
- G. Moerkotte, P. Fender, M. Eich, “On the Correct and Complete Enumeration of the Core Search Space”, SIGMOD 2013
- V. Leis et al., “How Good Are Query Optimizers, Really?”（JOB）, VLDB 2015
