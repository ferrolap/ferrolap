---
title: M2 上游 DataFusion .slt 导入评审
lang: zh
status: review
owner: 测试经理
module: testing
doc_version: "2"
product_version: unreleased
milestone: m2
last_updated: 2026-11-27
---

# M2 上游 DataFusion `.slt` 导入评审

> 本文是测试经理对「M2 验收第 5 条」的评审结论，并已按项目经理 2026-11-27 裁定改完。本里程碑尚未导入任何上游 `.slt`。尚未实测通过率，文中不编造数字。
>
> **依据（2026-11-27，Asia/Shanghai）**
> - 候选清单：依据 apache/datafusion tag `55.2.0`，commit `500744d5c25499055e3b2ca46b022bc425989203`，目录 `datafusion/sqllogictest/test_files/`（Apache-2.0，共 504 个 `.slt`）的脚本自动初筛清单，需人工复核。该清单本身不在本仓库。
> - 仓库 `ferrolap/ferrolap` main（查阅时最新提交 `042624954b488222682a8ee85176187b2a9fbdd6`）中的 `tests/sqllogictest/upstream/README.md`，以及同目录现状。
> - `docs/test/test-plan.md`（doc_version 4，`last_updated: 2026-11-20`）§1.4、L3b、§3.2、§4.4 M2 第 5 条。
> - `docs/test/m2-acceptance.md` 第 5 条（未完成：清单待评审、未导入、基线未建立）。
> - 项目经理 2026-11-27 裁定（本文 §6）。DataFusion 配置 `SET` 已由架构师裁定不放行（2026-11-27）：附录 A 的 43 个文件不进入 M2 上游正式导入集。

## 1. 目录与清单现状

- `tests/sqllogictest/upstream/` 在 main 上**只有 README**，没有任何 `.slt`。与项目经理「本里程碑尚未导入」及 `m2-acceptance.md` 第 5 条一致。
- README 原文：「导入清单待测试经理评审。经批准的用例需记录来源及许可证。」
- 候选清单分级：candidate-A 113 个文件、3,719 条 query/statement；candidate-B（needs-adaptation）132 个文件、10,786 条；exclude 259 个文件、5,445 条。三者合计 504，与清单声明一致。
- 自写用例在 `tests/sqllogictest/` 其他目录；`functions/` 目前只有 README。按项目经理安排，`functions/` 的自写 `.slt` 由测试开发工程师补，不在本次导入工作范围内，也不用上游文件替代那批自写用例。

## 2. 哪些可以导入、哪些不能、哪些推迟

原则只采用测试计划与候选清单已写明的纪律，不另发明设计：

- 测试计划 §1.4：复用 DataFusion 上游 `.slt` 时**排除** `clickbench*.slt`、`tpch/` 及其他包含第三方基准查询或答案的文件；允许入库的上游子集须保留来源与许可证头，并带导入清单。TPC-H / SSB / ClickBench 的查询文本、参考答案和数据集一律不入库。
- 候选清单：candidate-A 可直接在进程内 AsyncDB 跑；candidate-B 需改写或按失败登记；exclude 含 spark/、pg_compat/、基准文件；另有因基准表名特征被标 `EXCLUDE?` 的文件，**按 G-15 默认不导入**。
- M2 第 5 条：不要求上游子集 100% 通过，但失败项必须全部登记、不得有未归类失败。

### 2.1 正式导入集（candidate-A，113 个文件）

**已裁定**：A 类 113 个文件作为正式导入集。这些文件在清单中未见外部表、Parquet 文件、COPY、`information_schema`、datafusion 配置 `SET` 依赖。

其中 86 个文件带 `uses:arrow_cast/typeof` 标记。这是「使用」而不是「需要改写」标记，**不作为排除理由**。若 Ferrolap 缺少对应函数或类型表现不一致，在基线中按失败分类登记，不把它们改列入 exclude。

下列 8 个 candidate-A 文件语法是否属于阶段 0 / M2 支持集，测试计划没有逐文件点名（§1.3 与 M2 第 3 条只明确 `UPDATE` / `DELETE` / `INSERT OVERWRITE` 等按 `Unsupported` 验收）。**已裁定**：这 8 个文件随第 3 批导入，按 `unsupported` / `out-of-scope` 登记，不要求通过，也不因此改产品语义：

| 文件 | query/statement 数 | 说明 |
| --- | --- | --- |
| `dml_delete.slt` | 40 | 与 M2 第 3 条「`UPDATE`/`DELETE` 返回 Unsupported」可能冲突 |
| `dml_update.slt` | 56 | 同上 |
| `merge_into.slt` | 35 | 测试计划未单列 MERGE |
| `create_function.slt` | 8 | 测试计划未单列 CREATE FUNCTION |
| `lateral_join.slt` | 77 | 测试计划未单列 |
| `pipe_operator.slt` | 15 | 测试计划未单列 |
| `qualify.slt` | 26 | 测试计划未单列 |
| `table_functions.slt` | 93 | 测试计划未单列 |

完整 A 类文件名以候选清单表格为准，本文不重复 113 行。

### 2.2 不导入（exclude，259 个文件）

| 类别 | 文件数 | 处理 |
| --- | --- | --- |
| `spark/`（`EXCLUDE:spark-compat`） | 244 | 不导入。Spark 兼容不是阶段 0 范围。 |
| `pg_compat/`（`EXCLUDE:pg-compat`） | 6 | 不导入。PostgreSQL 协议在阶段 0 只验收拒绝启动（测试计划 §1.3）。 |
| 明确基准（`EXCLUDE:benchmark`） | 4 | **不导入**：`clickbench.slt`、`clickbench_extended.slt`、`tpch/tpch.slt`、`imdb.slt`。 |
| `EXCLUDE?`（基准表名特征，G-15 默认不导入） | 5 | **已裁定：维持默认不导入**：`aggregate.slt`、`joins.slt`、`parquet.slt`、`predicates.slt`、`subquery.slt`。这 5 个文件同时还依赖外部表 / Parquet / COPY 或 `information_schema`，即使将来人工判断「不含基准查询文本」，也还要按 B 类改写，不能当作 A 类直接跑。若以后要人工审读，仍不得把基准查询文本写入仓库。 |

说明：清单正文写「另 5 个文件因含基准表名特征被标 EXCLUDE?」；表中带 `EXCLUDE?:benchmark-text-hit` 的共 7 个，多出的 2 个是已同时标了 `EXCLUDE:benchmark` 的 `clickbench.slt`、`clickbench_extended.slt`。结论仍是这 7 个都不导入，与正文的 5 个待人工判断项并不矛盾。

### 2.3 推迟导入（candidate-B，132 个文件）

**已裁定**：B 类 132 个文件全部推迟。不在本轮直接入库跑通，可保留在「待适应清单」中，等相应能力或裁定后再分批导入。失败若在探索性试跑中出现，也必须归类，但试跑结果不代替正式基线。

| 子类 | 文件数 | query/statement | 推迟原因 |
| --- | --- | --- | --- |
| 仅依赖 `datafusion` 配置 `SET`（无外部表 / Parquet / COPY / `information_schema`） | 43 | 2,960 | **已裁定**（架构师 2026-11-27，不放行 DataFusion 配置 `SET`）：这 43 个文件不进入 M2 上游正式导入集。名单见附录 A。不得改列入 A 类，本里程碑不导入。 |
| 依赖 `information_schema`（可同时带 `SET`） | 5 | 137 | **已裁定**：这 5 个 B 类一律留到 M7 再评，不纳入本轮上游集。测试计划允许 M2 先做部分，指的是自写用例，不等于现在导入这 5 个上游文件。文件：`cast_to_type.slt`、`ident_normalization.slt`、`information_schema_columns.slt`、`information_schema_multiple_catalogs.slt`、`information_schema_table_types.slt`。 |
| 依赖外部表 / Parquet / COPY（可同时带上述标记） | 84 | 7,689 | 需要改写或测试夹具，清单也写了「需改写或按失败登记」。改写方案未定，本里程碑不导入。 |

B 类完整文件名见候选清单。仅 `SET` 的 43 个文件名单见文末附录 A。

## 3. 导入顺序

在 E0（本地，或将来 Wei 提供的自托管 runner）进程内跑法上执行。M5 之前不把「经 MySQL 协议双跑法」当作本条前提（测试计划：MySQL 协议跑法计划在 M5 接入；L3 双跑法针对仓库内 `.slt`）。托管 CI 批准前不启用。

1. **准备（不入库查询文本）**：钉住 datafusion `55.2.0` / `500744d5c25499055e3b2ca46b022bc425989203`；约定文件头（来源路径、tag、commit、Apache-2.0）；约定基线记录格式与失败分类（§4）；更新 `tests/sqllogictest/upstream/README.md` 为「已评审清单 + 本文件链接或摘录」。许可证守卫须能区分「已批准的 Apache-2.0 上游子集」与「禁止入库的基准查询」。
2. **第 1 批（打通）**：从 candidate-A 中先导入体量较小、与标量表达式 / 字符串 / 日期算术 / 别名相关的文件，目的是打通导入流程、文件头和基线工具，而不是一次灌入全部 3,719 条。
3. **第 2 批（A 类主体）**：其余 candidate-A 查询、聚合与 `array/` 等。`array/` 与 `functions/` 自写补测并行：上游文件是复用集，不替代测试开发工程师要补的自写函数 `.slt`。
4. **第 3 批（A 类预期失败登记）**：§2.1 表中那 8 个文件。随本批导入，按 `unsupported` / `out-of-scope` 登记，不要求通过，也不因此改产品语义。
5. **第 4 批及以后（能力到位后再评）**：仅依赖 DataFusion 配置 `SET` 的 43 个 B 类已裁定不进入 M2 上游正式导入集（不改列入 A 类，本里程碑不导入）；外部表 / Parquet / COPY 的 B 类（等改写方案）；`information_schema` 的 5 个 B 类一律留到 M7 再评，不纳入本轮上游集。

排除集全程不进入 `tests/sqllogictest/upstream/`。

## 4. 如何建立通过率基线

本里程碑**尚未实测**，下面只规定方法和模板，不填写通过率。

### 4.1 基线定义

一次基线是：在声明的来源钉选、Ferrolap 提交、跑法（M2 为进程内 `ferrolap-testkit` / 内存 `Engine`）和配置下，对「已批准导入的文件集合」完整跑一轮后的汇总，且**每一条失败都有分类、没有未归类失败**。这正是测试计划 M2 第 5 条的准出含义：不要求 100% 通过，但不得有未归类失败。

第 5 条要同时满足两件事，缺一不可：

1. 导入清单已经测试经理评审（本文即该项；批准后清单应入库）。
2. 通过率基线已经建立（必须对拟导入集合完整跑一轮并登记）。只完成评审、尚未跑轮次，第 5 条仍为未完成，与当前 `m2-acceptance.md` 一致。

「尚未导入」并不妨碍先完成评审；但基线建立以批准集合导入并能跑通跑法为前提。可以按 §3 分批导入，**每一批都要有基线记录**，分批记录只代表进度，不能单独把第 5 条记为完成。M2 第 5 条的「基线已建立」须覆盖正式导入集的全部 113 个 A 类文件（含第 3 批那 8 个特例，按 `unsupported` / `out-of-scope` 登记），并在记录中写明覆盖了哪些批次。只完成第 1 批或部分批次时，第 5 条仍为未完成。未批准的 B 类、exclude 不计入该基线分母。上游子集按本条单独跟踪，不要求 100% 通过。

### 4.2 第一次怎么跑

在 E0 本地执行，不开启计费的 GitHub Actions。现有进程内入口是 `cargo test --locked --offline -p ferrolap-testkit`（以当时仓库 README / testkit 说明为准）。该入口会递归扫描整个 `tests/sqllogictest/`，并对发现的 `.slt` **断言全部通过**，因此不能直接用来按本条口径建立「允许已归类失败」的上游独立基线。上游子集的独立选集与失败归类，须在后续导入批次落地时另作入口或筛选（只跑 `tests/sqllogictest/upstream/` 下已导入文件，并按 §4.3 登记）；本评审不改测试代码。跑前记录：Ferrolap commit、datafusion tag/commit、日期（Asia/Shanghai）、机器与配置摘要。不把基准查询文本写入仓库或报告正文。

### 4.3 记录字段

**已裁定**基线路径采用：`docs/test/m2-upstream-slt-baseline.md`（人读汇总）与 `tests/sqllogictest/upstream/baseline.json`（机读）。每条文件一行，另有汇总行。字段至少包括：

| 字段 | 含义 |
| --- | --- |
| `source_tag` / `source_commit` | datafusion `55.2.0` / `500744d5c25499055e3b2ca46b022bc425989203` |
| `ferrolap_commit` | 建立基线时的仓库提交 |
| `run_mode` | `in-process`（M2）；M5 起可另增 `mysql-protocol` |
| `file` | 相对 `datafusion/sqllogictest/test_files/` 的路径 |
| `batch` | 第 1 / 2 / 3 批等 |
| `statements` | query/statement 数 |
| `pass` / `fail` / `skip` / `unsupported` | 计数 |
| `fail_class` | 见下表；非失败行为空，失败行必填且只能取所列值之一 |
| `error_excerpt` | 短摘要，**不得**粘贴基准查询文本 |
| `notes` | 例如与自写用例重复、待裁定 |

失败分类（建立基线时必须用这一组，避免未归类）：

| 分类 | 何时使用 |
| --- | --- |
| `unsupported` | 返回 `Unsupported` 或阶段 0 明确不支持的语法 / 函数 |
| `out-of-scope` | 超出本里程碑范围（例如应放到 M7 的 `information_schema`） |
| `missing-function` | 函数未实现但并非清单中的 Unsupported 语法 |
| `type-mismatch` | 列类型标注或显示与 `.slt` 不一致 |
| `result-diff` | 结果值或行数不一致 |
| `runner-limitation` | 跑法或会话能力不足（如未放行的 `SET`、缺少外部文件夹具） |
| `license-excluded` | 因基准 / 许可证纪律不应跑；正常基线中不应出现，若误导入须立即移出 |
| `error-other` | 以上都不适用，必须写明备注，不得留空 |

### 4.4 后续怎么对比

以后每一轮用同一套分类，对比 `pass`/`fail`/`unsupported` 的文件级和语句级变化。新增失败须先归类再合入。来源升级（例如 datafusion 版本变更）视为新基线，保留旧基线记录，不得在未登记的情况下改钉选。许可证守卫继续扫描仓库，已批准上游子集不得被误杀，基准文件不得被误入。

## 5. 清单、README、测试计划与目录的出入

1. 候选清单正文写 5 个 `EXCLUDE?` 文件；表格里带该标记的有 7 个，其中 2 个已同时是 `EXCLUDE:benchmark`。见 §2.2。
2. `tests/sqllogictest/upstream/` 目前只有待评审 README，与「尚未导入」一致，与候选清单「导入后放在该目录并保留来源与许可证头」的建议尚未落地。
3. 一份较早的测试计划工作副本（约 120,187 字节）与仓库 main 的 `docs/test/test-plan.md`（124,381 字节，doc_version 4，`last_updated: 2026-11-20`）不是同一份。本次评审以**仓库 main 的测试计划**为准。
4. 候选清单引用「测试计划 §1.x 第 92 行」与当前 main 测试计划 §1.4 关于排除 `clickbench*.slt`、`tpch/` 的条文相符；L3b、M2 第 5 条也相符。
5. `m2-acceptance.md` 已把第 5 条记为未完成，与目录现状相符。

## 6. 项目经理裁定（2026-11-27）

1. **已裁定**：采纳「A 类 113 个文件作为正式导入集，B 类 132 个全部推迟」。
2. **已裁定**（架构师 2026-11-27，不放行 DataFusion 配置 `SET`）：附录 A 的 43 个文件不进入 M2 上游正式导入集。不得改列入 A 类，本里程碑不导入。公开 `SET` 语义仍是 MySQL 系统变量与客户端探测，走 `VarProvider`；「未知 `SET` 接受并 warning」只覆盖 MySQL 形态的未知系统变量。变量名以 `datafusion.` 开头的语句返回 `Unsupported`（1235 / 42000），不得接受并 warning。
3. **已裁定**：§2.1 那 8 个 A 类文件随第 3 批导入，按 `unsupported` / `out-of-scope` 登记，不要求通过，也不因此改产品语义。
4. **已裁定**：5 个 `EXCLUDE?` 维持默认不导入（G-15）。若以后要人工审读，仍不得把基准查询文本写入仓库。
5. **已裁定**：基线路径采用 `docs/test/m2-upstream-slt-baseline.md` 与 `tests/sqllogictest/upstream/baseline.json`。
6. **已裁定**：`information_schema` 的 5 个 B 类一律留到 M7 再评，不纳入本轮上游集。测试计划允许 M2 先做部分，指的是自写用例，不等于现在导入这 5 个上游文件。

## 附录 A. candidate-B 中仅依赖 datafusion 配置 SET 的文件（43）

`aggregate_memory_spill.slt`，`aggregates_topk.slt`，`array/array_any_match.slt`，`array/array_filter.slt`，`array/array_first.slt`，`array/array_transform.slt`，`async_udf.slt`，`cast.slt`，`datetime/current_date_timezone.slt`，`datetime/current_time_timezone.slt`，`datetime/date_part.slt`，`datetime/interval_mysql.slt`，`datetime/timestamps.slt`，`delete.slt`，`eliminate_outer_join.slt`，`floor_preimage.slt`，`functional_dependencies.slt`，`join_is_not_distinct_from.slt`，`join_limit_pushdown.slt`，`join_only.slt`，`limit_single_row_batches.slt`，`named_arguments.slt`，`negative_zero.slt`，`nested_loop_join_spill.slt`，`operator.slt`，`options.slt`，`ordered_aggregate_spill.slt`，`prepare.slt`，`propagate_empty_relation_outer_join.slt`，`push_down_filter_outer_joins.slt`，`push_down_filter_unnest.slt`，`push_down_topk_through_join.slt`，`pwmj.slt`，`simplify_predicates.slt`，`sort_merge_join.slt`，`sort_merge_join_spill.slt`，`string/string_view.slt`，`strings.slt`，`struct.slt`，`to_timestamp_timezone.slt`，`type_coercion.slt`，`update.slt`，`window_topn.slt`。

其中 `delete.slt`、`update.slt` 即使将来按其他理由再评，也仍须按 M2 第 3 条的 `Unsupported` 口径登记，不能默认当作通过项。
