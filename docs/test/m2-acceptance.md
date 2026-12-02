# M2 SQL 与查询本地验收

依据 [测试计划 §4.4 的 M2 专项验收](test-plan.md#m2-sql-与查询内存)，以 main `433f1a90787b0b973bfe90f62a76ee3b348299fd` 为基准。M2 使用进程内的 `MemEngine` 和内存元数据后端。

下表中的 Rust 测试可随 `cargo test --workspace --locked --offline --all-targets` 运行。可用 `cargo test -p <crate> --locked --offline <测试名>` 单独过滤。第 2 条的执行冒烟需要显式运行忽略测试，并预先在 `FERROLAP_BENCH_CACHE` 指定的目录中备好经过校验的查询。生成的 `.slt` 写入 gitignored 目录。

| 条目 | 测试计划摘要 | 本地验证 | 结果 | 对应 PR |
| --- | --- | --- | --- | --- |
| 1 | 自写 `.slt` 覆盖 DDL、INSERT、查询、函数、标识符和 `Unsupported`，通过率 100% | `ferrolap-testkit` 的 `self_authored_sqllogictests` 运行现有 DDL、INSERT、查询、标识符、系统语句、可见性和 `Unsupported` 用例。Q-T14 另由 `ferrolap-sql` 的 `duplicate_keys_default_to_first_three_without_changing_nullability`、`explicit_duplicate_keys_require_ordered_nonempty_prefix_and_can_exceed_three` 以及 `ferrolap-storage-api` 的 `drop_empty_database_and_if_exists_use_the_two_batch_lifecycle`、`nonempty_database_without_force_keeps_normal_and_submits_no_batch`、`interrupted_force_drop_hides_dropping_database_and_resumes_by_id` 覆盖 | 部分完成。现有自写用例通过。`functions/` 只有 README，函数 `.slt` 尚未补；15 组函数主要由第 4 条的 Rust 测试覆盖 | #28、#30、#32、#33、#35、#37 |
| 2 | 运行时生成 TPC-H 派生 SF0.01 的 `.slt`，22/22 与参考结果一致 | `ferrolap-testkit` 的 `sf001_loads_eight_tables_under_row_budget`、`verified_query_cache_reuses_valid_bytes_and_rejects_tampering`、`smoke_slt_preserves_statement_order` 覆盖数据载入、查询缓存校验及生成顺序。`ferrolap-session` 的 `extract_year_from_date`、`substring_from_for`、`substring_and_extract_columns_nulls_and_edges`、`create_select_and_drop_view_with_column_list`、`view_binds_unqualified_tables_in_its_own_database`、`create_view_validates_before_publishing`、`create_view_rejects_direct_and_indirect_cycles`、`table_and_view_names_are_exclusive`，`ferrolap-storage-api` 的 `table_and_view_cannot_both_claim_one_name`、`view_name_blocks_create_table`、`view_cannot_land_in_a_dropping_database`、`create_view_settles_conflicts_before_validation`、`concurrent_view_replacements_validate_one_at_a_time`、`drop_table_waits_for_view_validation`、`ddl_executor_rejects_create_view_without_a_validator`，以及自写 `tests/sqllogictest/functions/extract.slt`、`functions/substring.slt`、`query/views.slt` 覆盖本次补齐的能力。执行冒烟入口为 `cargo test -p ferrolap-testkit --locked --offline --test tpch sf001_pinned_query_smoke -- --ignored` | 未完成。已补 `EXTRACT`、进程内内存视图、`SUBSTRING`。2026-11-27 本地执行冒烟（上述 `--ignored` 入口，查询文本只在本机缓存）22/22 条能执行，含 Q7–Q9、Q15、Q22，最慢约 155 ms；这只是执行冒烟，未比对结果；仓库仍不收录 TPC-H 查询文本（G-15）。缺冻结版主参考实现和 DataFusion CLI 55.2.0（次参考），尚无 22/22 结果对照。不得改判为已通过 | #38（`e667586`，北京时间 2026-11-26 21:34:17 合入） |
| 3 | 大小写规则全部通过，`Unsupported` 清单逐条返回错误及计划阶段措辞 | `ferrolap-testkit` 的 `self_authored_sqllogictests` 运行 `identifiers/case_and_ambiguity.slt` 和 `unsupported/planned_phases.slt`；`ferrolap-sql` 的 `section_6_8_mysql_database_names_are_case_sensitive`、`section_6_8_mysql_table_names_are_case_sensitive`、`section_6_8_mysql_columns_and_aliases_ignore_case_and_quotes`、`unsupported_ddl_and_dml_report_planned_phases` 检查大小写、错误类型和措辞 | M2 用例通过。多 UNIQUE / 二级 UNIQUE 的阶段措辞已于 2026-11-26 签收定案（见[架构师签收](#架构师签收)），本次同步修正错误信息和测试断言 | #28、#30、#37 |
| 4 | 15 组 MySQL 兼容函数，每组至少 5 条用例，归类与 MySQL 的对照差异 | `cargo test -p ferrolap-session --locked --offline mysql_function_tests::`，包括 `mysql_ifnull`、`mysql_curdate_and_now`、`mysql_date_add_and_sub` 和 `mysql_connection_id`；核对[函数清单](../reference/sql/functions.md)中的已知差异和待定项 | 部分完成。15 组 Rust 用例通过，已记录已知差异。与 MySQL 的对照及差异全部归类尚未验齐，Q-T13 边界留待确认 | #35 |
| 5 | 评审 DataFusion 上游 `.slt` 导入清单，建立通过率基线并归类失败 | 核对 `tests/sqllogictest/upstream/` 的 README | 未完成。清单待测试经理评审、本里程碑未导入、通过率基线未建立 | #37（预留目录） |
| 6 | 许可证守卫检出受限基准查询特征时失败 | `./scripts/check-license.sh` 扫描工作区，`./scripts/check-license.sh --self-test` 验证合成正反例 | 通过 | #29 |
| 7 | 会话层 `KILL QUERY` 取消运行中查询，`SHOW PROCESSLIST` 列出会话及运行中查询 | `ferrolap-session` 的 `processlist_lists_idle_sessions_and_kill_cancels_running_query`、`bare_kill_cancels_running_query_with_all_slots_occupied` | 通过。协议层验收在 M5 | #31 |
| 8 | 两种 INSERT 在写入前复用 Q-T18 门禁，拒绝返回 1235 / 42000 且无可见写入 | `ferrolap-session` 的 `insert_values_and_select_publish_rows_then_truncate_and_reinsert` 验证允许路径，`insert_write_gate_preserves_ddl_and_existing_query_rejections` 验证 PK / UNIQUE / 非空 `primary_key` / row 的阶段 1 措辞、hybrid 的阶段 2 措辞、表头未变化、未开启事务及其他语句的独立路径；`ferrolap-protocol-mysql` 的 `mapping_separates_exists_conflict_and_unsupported` 验证错误码映射 | 通过。列存生产路径回归在 M4 | #28、#32、#33、#37 |

Q-T13 仍未关闭，涉及 `time_zone` 与 DATETIME、超长 VARCHAR 的截断或报错、非法 JSON 的校验、CHAR 尾空格等类型边界。多 UNIQUE / 二级 UNIQUE 在 M2 均明确拒绝，阶段措辞已于 2026-11-26 签收定案，以元数据 §3.10.1、总体方案 Q13 与 MD19 为准（见[架构师签收](#架构师签收)）。[元数据 §3.10.1](../design/metadata.md#3101-阶段-0表级字段读写)

本地检查使用 `CARGO_BUILD_JOBS=3`。格式、全目标构建和测试（338 通过，1 条基准冒烟按标记跳过）、doctest、默认和全 feature 的 Clippy（`-D warnings`）、两套依赖图及许可证守卫（含自测）均通过。相关 crate 保留 `#![deny(missing_docs)]`，本轮无该 lint 诊断。Cargo 仍报告根清单中 20 项预留的未使用 workspace 依赖，包括 `tpchgen-arrow`。

指定的 `/workspace/ferrolap-m2-target` 在沙箱中只读，构建与测试使用 `/tmp` 下的临时目标目录，关闭调试信息和增量编译以节省空间。解析依赖的 Cargo 命令以锁定、离线模式执行。`cargo fmt` 使用独立的格式化命令，因为它不接受 `--locked --offline`。

## 架构师签收

**结论：有保留。** 签收日期 2026-11-26（北京时间）。依据 main `433f1a90787b0b973bfe90f62a76ee3b348299fd`（#39，2026-11-26 22:04 北京时间合入）与本验收记录。架构师未复跑 `cargo test`，采信记录中的本地检查结果。

逐条不得改写成已通过：

1. 部分完成。现有自写 `.slt` 通过；`functions/` 尚未补文件，15 组函数主要由 P8 Rust 测试覆盖。
2. 未完成。运行时生成器已合入（#38，`e667586`）；无冻结版主参考实现和 DataFusion CLI 55.2.0 次参考，因此没有 22/22 结果对照。离线冒烟 17/22 能跑（最慢约 162 ms）；Q7–Q9 缺 `EXTRACT`，Q15 缺视图，Q22 缺 `SUBSTRING`。
3. M2 用例通过。多 UNIQUE / 二级 UNIQUE 的阶段措辞已于本次签收定案（见下），代码与用例需后续改正，本条不因此改判为未通过。
4. 部分完成。15 组 Rust 用例通过，已记录已知差异；与 MySQL 的差异尚未全部归类。Q-T13 仍开放。
5. 未完成。上游 `.slt` 导入清单仅有候选，待测试经理评审；本里程碑未导入，未建立通过率基线。
6. 通过。
7. 通过。协议层验收在 M5。
8. 通过。列存生产路径回归在 M4。

**多 UNIQUE / 二级 UNIQUE：** 跟元数据 §3.10.1、总体方案 Q13 与 MD19，不跟实施计划「阶段 1 才支持」。阶段 1 只交付表级单一 `UNIQUE KEY`（映射到主键实现）；MySQL 式二级 UNIQUE、一张表多个 UNIQUE 索引在阶段 1 仍不支持，DDL 继续返回 `Unsupported`。错误信息与用例不要写「阶段 1 才支持」或 `phase 1 introduces the table key implementation`，也不要把落地阶段写成已拍板的 phase 2。建议 stage 文案统一为 `unsupported in phase 1; no committed later phase`。后续是否交付尚未列入已拍板范围。

未完成项建议在 M4 前补齐第 2 条（含 `EXTRACT` / 视图 / `SUBSTRING`、冻结参考和 22/22 对照），并补 `functions/` 的 `.slt`；第 5 条在测试经理评审候选清单后建立基线。Q-T13 仍待另案定案，本次不发明结论。

后续实现说明（在上述签收之后，不改动签收原文）：已补 `EXTRACT`、进程内内存视图和 `SUBSTRING`。签收所记“离线冒烟 17/22”是签收时的结果；2026-11-27 本地执行冒烟为 22/22 能执行，但只是执行冒烟、未比对结果。第 2 条仍因缺少冻结参考与 22/22 对照保持未完成。Q-T13 与 issue #18 仍开放。

2026-12-02 架构师已裁定 issue #18 第 1 项：省略 `storage.backend`、`Config::default()` 与 `Engine::open()` 均维持 `memory`，生产配置显式选择 `local` 或 `s3`。
