---
title: M4 验收要点
lang: zh
status: review
owner: 测试经理
module: testing
doc_version: "3"
product_version: unreleased
milestone: m4
last_updated: 2026-11-30
---

# M4 列存表格式 v0 + 存储后端本地验收

依据 [测试计划 §4.4 的 M4 专项验收](test-plan.md#m4-列存表格式-v0--存储后端)（ferrolap/ferrolap main，doc_version 5.1，`last_updated: 2026-11-27`），以及 `docs/test/m3-acceptance.md` 中的 M3 保留项和 M4 硬性前置条件，以 main `a9904027eda32257231bab0102fa942c0806e2c0`（[#85](https://github.com/ferrolap/ferrolap/pull/85) 于 2026-11-30 11:16:34 北京时间（Asia/Shanghai）squash 合入）为基准。本文是签收记录，对照测试计划 §4.4 M4 与 2026-11-27 已裁定口径，记录已合入实现与已核实证据；**不是把本里程碑关闭**。

列存生产路径：显式 `storage.backend = local` 时为 `DurableLocalFileSystem` + `ferrolap-meta-local`（redb）+ `ColumnarFormat`。省略 `storage.backend` 时默认仍为 `memory`；`Engine::open()` 仍走内存路径。[issue #18](https://github.com/ferrolap/ferrolap/issues/18) 第 1 项与测试计划 §6.3 的 Q-T13 保持开放，不计入 M4 准出。S3 / MinIO 后端未交付。数据 Compaction 默认关闭，开启后的准出在 M6。

当前默认零费用路径（E0）：本地跑，或将来 Wei 提供的自托管 runner。未经项目经理另行通知，不得开启计费的 GitHub Actions（包括每个 PR 的 Linux 托管 runner），不得采购或开通云资源。批准前不把「计费任务未跑」判为本条失败，也不降低测试计划里的最终准出条数（§4.3、M4 第 1 / 4 / 6 条已有同样口径）。

本文未复跑 `cargo test`。#85 的 825 / 2 忽略分两处来源，都不把 doctest 算进这 825。作者 [PR #85](https://github.com/ferrolap/ferrolap/pull/85) 正文自报：对象 `1b225955a925869ee254efc6b319b77d850788b9`，2026-11-30 10:49:02–10:58:08 北京时间（Asia/Shanghai），825 passed / 0 failed / 2 ignored。合入 main 的 squash 正文另记独立检查：2026-11-30 11:04:26–11:15:04 北京时间（Asia/Shanghai），lib/integration 825 通过 / 2 忽略 / 0 失败，doctest 6 通过。该 PR 没有评论，GitHub 上也没有该提交的检查记录，独立检查只写在 squash 正文。两项忽略与此前一致：`applied_writes_visible_after_kill_1000_rounds`（已在 M3-R01 于 main `cf362e0` 手工记录）、`sf001_pinned_query_smoke`（执行冒烟，未比对结果）。更早 PR 的通过计数只作为该次合入的证据，不以更早 SHA 上的全绿代替本基线。

下表中的 Rust 测试可随 `cargo test --workspace --locked --offline --all-targets` 运行。可用 `cargo test -p <crate> --locked --offline <测试名>` 单独过滤。

## 1. 记录约定

每条验收使用下列状态：

| 状态 | 含义 |
| --- | --- |
| **通过** | 已在声明的环境（默认可为 E0）上按标准执行完毕，结果满足条文，并留下证据（测试名、PR、commit、日期）。 |
| **部分完成** | 实现与部分用例已交付并有通过记录，但测试计划原文中的完整准出条件尚未全部取证。不得改写成已通过。 |
| **未跑** | 实现和用例已具备，或标准允许稍后跑，但本记录尚未执行。 |
| **受阻** | 按现有条件无法执行。受阻原因必须取下列之一，并可附加说明：`前置未完成`、`缺环境`、`设计未决`、`实现未交付`。 |

表格字段：`ID`、`要点`、`来源`、`状态`、`证据`、`受阻原因/依赖`、`备注`。未单列为准出编号的跟踪项（M4-Dxx）不增加门槛编号。浮点相关门禁（Q10 写入、门禁 A、门禁 B+C 文件级裁剪）只作为 M4-05 的证据记录，不开新编号。

## 2. M4 硬性前置条件

以下从 `docs/test/m3-acceptance.md`「M4 硬性前置条件（保留项 4）」**原样引用**，不改写含义：

> 凡读写 MetaStore 或对象存储的后台任务（begin、publish、清理，以及 M4 的 GC、Manifest 合并、快照过期）都必须由引擎持有，并在释放 `LOCK` 之前取消或 join，释放后不得再有任何写入。必需用例：在同一进程内释放旧 `Server`，在同一 `data_dir` 上启动新 `Server`，断言旧任务未在新实例上写入任何内容。

这条是 M4 **开始引入** GC / Manifest 合并等后台任务之前必须满足的前置。本记录中该项已通过；其后 #84（S4 GC）、#85（S5a Manifest 合并）在此前置上交付。

| ID | 要点 | 来源 | 状态 | 证据 | 受阻原因/依赖 | 备注 |
| --- | --- | --- | --- | --- | --- | --- |
| M4-PRE-01 | 后台任务由引擎持有，释放 `LOCK` 前取消或 join；同 `data_dir` 上旧 `Server` 释放后，旧任务不得在新实例写入 | m3-acceptance.md「M4 硬性前置条件（保留项 4）」 | 通过 | [PR #51](https://github.com/ferrolap/ferrolap/pull/51) 于 2026-11-27 12:12:59 北京时间（Asia/Shanghai）squash 合入 main `926f00822920b66853da2a4d748da11d42fe36c5`（基于当时 main `2af2c8f`）。含 `crates/ferrolap-server/tests/lock_lifecycle.rs`（`old_server_tasks_write_nothing_after_lock_release` 等）；合入前工作区测试 430 passed / 2 ignored。 | — | 必需用例如原文。在文档 PR 里记为已通过，不是把本里程碑关闭。 |

## 3. M3 保留项在 M4 中的跟踪

来源：`m3-acceptance.md` 架构师签收保留项（1）–（6），以及文中「测试计划用例设计思路中未在 M3 执行」的条目。M3-R07 按 2026-11-27 裁定继续只记录 / 补测跟踪，**不升为 M4 准出**。

| ID | 要点 | 来源 | 在 M4 中的角色 | 状态 | 证据 | 受阻原因/依赖 | 备注 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| M3-R01 | 1,000 轮 kill -9 重启用例须在 M4 签收前手动跑一次并记录结果；CI 恢复后转每日任务 | 保留项 (1) | **M4 签收前必须补跑并记录**（转为每日任务则须审批后才在计费 CI 上跑） | 通过 | 已核对 [PR #51](https://github.com/ferrolap/ferrolap/pull/51) 正文「手工记录（M3 保留项 1）」：测试 `p5_restart::applied_writes_visible_after_kill_1000_rounds --ignored` 在 main `cf362e0` 上手工运行，1 passed，用时 38.40s，2026-11-27 11:37:03–11:37:48 北京时间（Asia/Shanghai），exit=0。#51 其后已于 2026-11-27 12:12:59 北京时间合入 main `926f008`，但不改写本条证据所依据的运行基线（仍为 main `cf362e0`） | — | 批准前不把「每日任务未挂 CI」判失败。该测试在本基线上仍为 `#[ignore]` |
| M3-R02 | 并发 CAS 吞吐仅记录，不作门槛 | 保留项 (2)；测试计划 M3 第 5 条 | 保持「仅记录」，**不进入 M4 准出门槛** | 未跑 | M3 只输出到本地测试日志，未在固定机器采集，未写数字 | 若要在固定机重采：缺环境 | 有本地日志即可满足「仅记录」；换机器补数字不是硬门槛 |
| M3-R03 | 附加条件失败返回 `PreconditionFailed`、宽限期失败拒绝启动、经 `ferrolapd` 的 `g/dropdb` 续删、redb 路径上的 KILL / 超时：M4 在持久路径上补测 | 保留项 (3) | **M4 持久路径补测** | 通过 | [PR #60](https://github.com/ferrolap/ferrolap/pull/60) 于 2026-11-27 13:24:39 北京时间合入 main `fa8bad52839d1d1f981ed42bccd5611d428488b0`（工作区测试 455 passed / 2 ignored）。`crates/ferrolap-server/tests/m3_persistent.rs`：`commit_is_atomic_with_extras_on_redb`、`failed_grace_period_check_refuses_start_before_lock_and_redb`、`ferrolapd_binary_refuses_start_on_failed_grace_period_check`、`failed_grace_period_check_when_stream_timeout_dominates`、`interrupted_drop_database_resumes_through_ferrolapd`；`crates/ferrolap-server/tests/redb_cancel.rs`：`kill_and_timeout_on_redb`。上述用例仍在本基线，并含于 #85 工作区测试 | — | 不把 M3 已有的内存/替身结果直接记为 M4 通过；本条依据 #60 在持久路径上的补测 |
| M3-R04 | 后台任务与 `LOCK` 生命周期绑定 | 保留项 (4) | 即 §2 硬性前置 M4-PRE-01 | 通过 | 见 M4-PRE-01：[PR #51](https://github.com/ferrolap/ferrolap/pull/51) 已于 2026-11-27 12:12:59 北京时间合入 main `926f00822920b66853da2a4d748da11d42fe36c5` | — | 与 M4-PRE-01 同一条，不重复计门槛 |
| M3-R05 | #46 末轮与 #48 的只读补审 | 保留项 (5) | **已关闭**：补审回写写明阻塞项已在 #48 修复并复审通过 | 通过 | m3-acceptance.md 补审回写 | — | 无需 M4 再验补审本身 |
| M3-R06 | Q-T13 与 issue #18 保持开放 | 保留项 (6) | **不计入 M4 准出**（未决细节不计入里程碑准出，§4.3） | — | issue #18 截至本基线仍为 open（第 1 项：省略 `storage.backend` 时默认 `memory` 还是 `local`）。Q-T13 仍列在测试计划 §6.3：`time_zone` 对 DATETIME 的影响、超长 VARCHAR(n) 插入行为、非法 JSON 是否校验、CHAR 尾部空格语义 | 设计未决 | M4 可以新增显式的 `local` 后端，但省略 `storage.backend` 时默认仍为 `memory`，`Engine::open()` 也不改，直到 #18 第 1 项另行定案。这不是把第 1 项关掉。`default_backend_stays_memory_and_engine_open_is_unchanged`、`engine_open_and_open_with_config_stay_on_the_memory_store` 锁定该口径 |
| M3-R07 | 测试计划 M3 用例思路中未执行项：ID 分配器接近上界、超长 label、同名 label 并发、10,000 张表 catalog 加载时间（记录项）、磁盘满、只读文件系统 | m3-acceptance 正文；测试计划 M3「用例设计思路」 | **已裁定**：继续只记录 / 补测跟踪，**不升为 M4 准出** | 未跑 | — | — | 不计入硬门槛 |

## 4. 测试计划 §4.4 M4 专项验收要点

| ID | 要点 | 来源 | 状态 | 证据 | 受阻原因/依赖 | 备注 |
| --- | --- | --- | --- | --- | --- | --- |
| M4-01 | 存储一致性套件（含故障注入）在列存 + memory、列存 + local 上 100% 通过；§2.7 每个注入点至少一个用例；每日大规模任务在**获批启用后**连续 3 次无失败。批准前不把未运行的每日任务当作未通过 | 测试计划 M4 第 1 条 | 部分完成 | 列存提交、冲突重试与启动恢复见 [PR #62](https://github.com/ferrolap/ferrolap/pull/62)（2026-11-27 14:31:34 北京时间合入 main `6329a739ed4b909266a6a4b3c38b00e4e66cbed7`）。`columnar_commit.rs`：`create_commit_and_read_roundtrip_on_memory` / `on_local`；`fault_after_each_commit_step` 覆盖提交流程第 1–6 步；`fault_on_conflict_retry_leaves_head_and_does_not_rewrite`；`missing_or_corrupt_snapshot_and_manifest_make_table_unavailable`、`damaged_current_snapshot_does_not_fall_back_to_parent`、`local_redb_restart_missing_or_corrupt_is_unavailable` 等（Snapshot / Manifest 缺失或损坏不自动回退，作为本条启动恢复必证用例，不另开编号）。`duplicate_suite_write_then_read_on_memory_and_local` 只调用 `DuplicateSuite::write_then_read_consistent()`。共享套件的其余用例（快照隔离、`commit_is_atomic_with_extras`、abort 不可见、版本单调、`changes_between_*`、`operation_sequence_matches_model` 等）在 `ferrolap-storage-api` 的 `conformance::tests` 上仍以 `MemEngine` 运行，本基线未见在列存 + memory / 列存 + local 上全套重跑。§2.7 中 `DurableLocalFileSystem` 的 fsync / rename / 父目录 fsync、GC 删除阶段之间、redb 事务提交中等注入点，未见与提交第 1–6 步对等的逐点用例。每日大规模任务未获批，保持未跑，不判失败。上述已有用例含于 #85 工作区测试 | — | 不得把「部分套件 + 提交第 1–6 步故障注入」改写成第 1 条已通过。启动恢复必证用例已交付，见 M4-D07 |
| M4-02 | M2 的全部**仓库内自写** `.slt` 在列存格式上 100% 通过 | 测试计划 M4 第 2 条 | 通过 | [PR #60](https://github.com/ferrolap/ferrolap/pull/60) 补齐 `functions/` 自写 `.slt`。[PR #76](https://github.com/ferrolap/ferrolap/pull/76) 于 2026-11-27 22:06:17 北京时间合入 main `2e3f4fe3cc1f2477c938433263ca6466b133743e`（当时工作区测试 654 passed / 2 ignored），新增 `ferrolap-testkit` 的 `self_authored_sqllogictests_on_columnar`：以显式 `backend = local` 的列存生产路径扫描 `tests/sqllogictest/` 下全部 `.slt`。本基线该目录有 29 个自写 `.slt`（含 `functions/` 17 个与 `query/float_cmp.slt`）；`tests/sqllogictest/upstream/` 仅有 README，无上游 `.slt` 文件。该测试非 `#[ignore]`，含于 #85 工作区测试 825 passed | — | **已裁定**：本条只计 M2 自写用例；上游子集按 M2 第 5 条单独跟踪，不要求 100%。基线路径见 `docs/test/m2-upstream-slt-import-review.md` |
| M4-03 | TPC-H 派生 SF1 22/22 正确 | 测试计划 M4 第 3 条；基准方案 §6.1 M4 | 受阻 | [PR #64](https://github.com/ferrolap/ferrolap/pull/64) 于 2026-11-27 14:47:55 北京时间合入 main `f4563a9645337decdd320dc3a1d846d699eba1fa`（503 passed / 2 ignored），补齐 `EXTRACT`、进程内内存视图、`SUBSTRING`。#64 正文记录本地执行冒烟 `sf001_pinned_query_smoke -- --ignored` 22/22 能执行（含 Q7–Q9、Q15、Q22，最慢约 155 ms），只是执行冒烟，未比对结果。仓库仍不收录 TPC-H 查询文本（G-15）。本基线该测试仍为 `#[ignore]` | 前置未完成 / 缺环境：`m2-acceptance.md` 第 2 条 SF0.01 的 22/22 对照尚未完成（缺冻结版主参考实现与 DataFusion CLI 55.2.0 次参考）。SF1 未跑 | **已裁定**：M2 第 2 条不改写成新的硬性前置；但 M4-03 在第 2 条未完成时不能记为通过。不得改判为已通过 |
| M4-04 | MinIO 功能正确性（存储一致性套件 + 后端语义测试）计入准出；性能只记录、不计门槛。每日 MinIO 任务须审批后才启用 | 测试计划 M4 第 4 条；G-16 | 受阻 | [PR #55](https://github.com/ferrolap/ferrolap/pull/55) 正文写明未接入 MinIO / S3 集成测试。[PR #85](https://github.com/ferrolap/ferrolap/pull/85) 正文确认未实现 S3 后端。`startup.rs` 的 `s3_backend_refuses_startup_with_nonzero_exit` 锁定 S3 拒绝启动 | 实现未交付 | 批准前不把「每日任务未跑」判失败。性能数字可记「未跑」 |
| M4-05 | `EXPLAIN` 显示各级裁剪计数；针对排序键 / 分桶列的等值、范围、IN，被裁掉的文件数与预期完全一致 | 测试计划 M4 第 5 条 | 通过 | 主体：[PR #72](https://github.com/ferrolap/ferrolap/pull/72) 于 2026-11-27 18:37:35 北京时间合入 main `46d2d9071b6a89043bc464f2796eb0912dd736b7`（604 passed / 2 ignored）；[PR #75](https://github.com/ferrolap/ferrolap/pull/75) 于 2026-11-27 20:14:25 北京时间合入 main `18164e9459fbfdbd612cd529f7bf395473775486`（640 passed / 2 ignored）。`columnar_sql_pruning.rs` 的 `sql_predicates_prune_columnar_files_without_losing_rows` 要求查询结果与逐行预言一致，且 `EXPLAIN` 给出 `StorageScanExec` 裁剪计数；同一批用例经 `TableReader::scan` 与 `build_parquet_exec` 的计数一致。`columnar_scan_pruning.rs` 的 `pruned_scans_match_full_scans_for_every_rule` 覆盖等值、范围、IN 等规则：等值与 IN 断言 `planned_buckets` 等于预期集合；能裁掉的范围断言 `manifests_after == 1`；不能裁或应删光的断言 `files_after` 等于全部文件数或 0；扫描结果与全扫描等价。SQL 侧 `EXPLAIN` 另有裁剪计数。边界跟踪见 M4-D03。**浮点门禁只记本条证据，不开新编号**：Q10 写入 [PR #81](https://github.com/ferrolap/ferrolap/pull/81)（2026-11-28 10:33:39 北京时间合入 main `21cefce943991696659e15e9487aaedb6236e3b1`，729 passed / 2 ignored；定案 `docs/design/decisions/2026-11-28-q10-float-minmax.md`）；门禁 A [PR #82](https://github.com/ferrolap/ferrolap/pull/82)（2026-11-28 23:13:33 北京时间合入 main `6ae80069633a30211ab2d9445397e47472317a3a`，合入核头 `f5b3ef6117ad3db152660c5645da3253dd489c7f`。squash 正文：lib/integration 746 通过 / 2 忽略 / 0 失败，doctest 6 通过且不计入 746。作者 PR 正文把 745 passed / 2 ignored 记在原 head `0371cf41f9a777599d601aa7e90af8a32fb0fce9` 的自报上；该提交是核头的父提交。squash 正文写明作者原 head 的官方检查因会话专项在默认 2MiB 测试线程栈溢出而失败，不以 745 作为合入计数。定案 `docs/design/decisions/2026-11-28-m4-float-cmp-executor.md`），`float_cmp_tests.rs`、`float_cmp.slt`、`float_cmp_parquet.rs`；门禁 B+C 文件级裁剪 [PR #83](https://github.com/ferrolap/ferrolap/pull/83)（2026-11-29 02:22:30 北京时间合入 main `9d68ccc80c00cefd74f1f958b50aa03cbb541a57`。squash 正文：lib/integration 751 通过 / 2 忽略 / 0 失败，doctest 6 通过且不计入 751，相对 #82 的 746 新增 5。定案 `docs/design/decisions/2026-11-28-m4-float-prune.md`），`float_prune.rs` 的 `float_prune_equivalence_matrix_reader_path`。上述用例含于 #85 工作区测试。未开 S10，未加 `has_nan` / `nan_count` | — | 用例边界见同节「用例设计思路」。浮点 `<>` / 否定 `IN` / `isnan` 在无 `has_nan` 时保守保留文件，以 #83 与浮点裁剪定案为准 |
| M4-06 | Linux 上用 `strace`（或等价）验证 rename/hard_link 前有文件 fsync、之后有父目录 fsync，写入路径 100% 通过。macOS 持久性在获批的每日任务中验收 | 测试计划 M4 第 6 条 | 未跑 | [PR #55](https://github.com/ferrolap/ferrolap/pull/55) 于 2026-11-27 12:58:05 北京时间合入 main `84b94caa75fe2e359095286762ebf49f61c24716`（446 passed / 2 ignored）交付 `DurableLocalFileSystem`（staging 写入 → `sync_all` → rename / `PutMode::Create` 走 hard_link → 沿父目录 fsync）及语义测试 `crates/ferrolap-storage-api/tests/durable_local.rs`（含 `kill_mid_write_leaves_no_visible_target`、list 隐藏 `#<n>` 暂存、`PutMode::Create` 不覆盖）。#55 正文写明：未安装/未使用 strace，未用等价手段做系统调用级 fsync 确认 | — | 实现与对象存储语义测试已交付，但本条准出所需的系统调用级取证尚未执行，不得改判为通过。macOS 每日任务批准前不判失败 |
| M4-07 | GC 属性：随机交替写入 / TRUNCATE / kill / GC 后，当前与保留 Snapshot 引用的文件 100% 存在；宽限期外未引用文件数 = 0；长查询固定的 Snapshot 不被删；晚于进行中事务最早开始时间的文件不被删 | 测试计划 M4 第 7 条；G-07 | 通过 | 泄漏暂存清理见 [PR #79](https://github.com/ferrolap/ferrolap/pull/79)（2026-11-28 06:36:23 北京时间合入 main `fb1770993ea2e742ad709b2dbff5326b30bfa5cd`）。完整 S4 GC 见 [PR #84](https://github.com/ferrolap/ferrolap/pull/84) 于 2026-11-29 21:52:08 北京时间合入 main `d3b350eec5e08ca6307124b495cb819f264dac71`。作者 PR 正文自报对象 `c2658f53fe8f67eda5f907a8cc28884cb745bc74`，2026-11-29 21:29:23–21:35:48 北京时间 ALL GREEN（所引日志名为 `s4-gc-checks-r29.log`）。该 PR 没有评论，GitHub 上也没有该提交的检查记录。合入 squash 正文另记独立检查：2026-11-29 21:41:32–21:50:32 北京时间（Asia/Shanghai），lib/integration 805 通过 / 2 忽略 / 0 失败，doctest 6 通过（相对 #83 的 751 增加 54）。[PR #80](https://github.com/ferrolap/ferrolap/pull/80) 于 2026-11-28 09:02:24 北京时间合入 main `2e0fd5f98439c15bc93f8088adffdfd5b571b695`，squash 正文 lib/integration 719 通过 / 2 忽略，doctest 6。`crates/ferrolap-session/src/s4_gc_tests.rs`：`property_alternating_writes_truncate_kill_and_gc`、`memory_gc_expires_old_snapshots_and_keeps_latest_live_files`、`pinned_snapshot_is_not_deleted`、`published_orphan_past_grace_is_deleted` 等。属性测试里的 kill 是写入进入 PREPARE 后丢弃 INSERT future（请求取消），不是进程级 kill -9；squash 正文把进程级 kill -9 记为不阻断遗留，本条因此仍为通过。#84 未把长期监听接到 `ferrolapd`，也未做可选的 live-handle abort。上述用例含于 #85 工作区测试。#84 正文将「按表 GC 24 小时初始间隔」以及「最终同步复核到发起删除之间的极窄窗口」列为需确认、不阻断；本签收不把这两项自行关掉，也不因此改判本条未通过 | — | 与超时 / 启动检查两道保护并存，以测试计划和已合入存储设计为准。M4-PRE-01 已满足 |
| M4-08 | 性能：① SF1 热几何平均 ≤ 1.3 × DataFusion CLI；② 首个 nightly 基线建立；③ PR 冒烟开始阻塞合入（D8：10% 告警 / 15% 失败 / 几何平均 5%）；④ 复评全部门槛 | 测试计划 M4 第 8 条；基准方案 §6.1 M4 | 受阻 | — | 缺环境（E4 / E5 现在不采购、不开通，须 Wei 批准）。测试计划：性能不以托管 runner 判定 | 无批准机器前保持受阻/缺环境，不把「未跑性能」改写成失败，也不降低门槛 |
| M4-09 | 覆盖率计入准出：高风险 crate 行覆盖 ≥ 80%，其余 ≥ 60% | 测试计划 M4 第 9 条；G-14 / Q-T10。§4.3：M4 前只报告，M4 起计入准出 | 未跑 | 本基线与已合入 PR 正文均未见 `cargo llvm-cov` 报告或达标记录 | — | 可在 E0 采集。**已裁定**高风险 crate 名单以测试计划 G-14 / Q-T10 为准：`storage-api`、`storage-columnar`、`meta-local`、`protocol-mysql` 四个 ≥ 80%，其余 ≥ 60%。未采集不得记为通过 |
| M4-10 | Manifest 合并（默认开启）：连续 1 万次单行 INSERT 后 Manifest 数 ≤ `max_manifests`（存储 r3.15 初始值 64，以当时配置为准）；与 INSERT / TRUNCATE / 查询 / GC 并发正确；合并任务登记为进行中事务（P11） | 测试计划 M4 第 10 条 | 通过 | [PR #85](https://github.com/ferrolap/ferrolap/pull/85) 于 2026-11-30 11:16:34 北京时间 squash 合入 main `a9904027eda32257231bab0102fa942c0806e2c0`。默认 `manifest_merge = true`、`max_manifests = 64`、数据 Compaction `enabled = false`。`crates/ferrolap-session/src/s5a_manifest_merge_tests.rs`：`ten_thousand_single_row_inserts_keep_manifests_within_limit`、`merge_concurrent_with_insert_query_and_gc`、`merge_with_concurrent_truncate_leaves_consistent_empty_or_data`、`replace_conflict_after_truncate_is_abandoned`、`merge_does_not_publish_after_txn_timeout`、`default_compaction_config_keeps_data_compaction_off`；合并事务 `kind = ManifestMerge`。作者 PR 正文自报对象 `1b225955a925869ee254efc6b319b77d850788b9`，2026-11-30 10:49:02–10:58:08 北京时间，825 passed / 0 failed / 2 ignored。合入 squash 正文另记独立检查 2026-11-30 11:04:26–11:15:04 北京时间，lib/integration 825 通过 / 2 忽略，doctest 6（相对 #84 的 805 增加 20）。两处都是 825，来源分开。#85 正文将「同步收口在持久 `Replace` 发布等待期间被取消」以及「选择策略（优先份数最多的 kind，再按 bytes / 文件数 / 路径取较小的若干个）」列为需确认；本签收不自行定案，也不因此改判本条未通过 | — | 不要写死过时默认值，以当时配置为准。数据 Compaction 默认关闭，本条不验收开启态。#85 未改 `m4-acceptance.md`，本记录补记 |
| M4-11 | 元数据缓存：`[storage.cache]` 可配置；必须显式装上 `CachedParquetFileReaderFactory`；连续 1,000 次提交后查询不再读取快照文件；缓存命中（或未命中）有指标，验收命中与配置 | 测试计划 M4 第 11 条 | 通过 | [PR #75](https://github.com/ferrolap/ferrolap/pull/75) 交付 `build_parquet_exec` 显式装上 `CachedParquetFileReaderFactory`，以及 `repeated_queries_hit_the_parquet_metadata_cache`（容量来自 `[storage.cache]`）。[PR #76](https://github.com/ferrolap/ferrolap/pull/76) 交付快照缓存与 `queries_after_1000_commits_read_no_snapshot_or_manifest`、`snapshot_cache_avoids_rereading_the_published_file`、`columnar_format_shares_an_injected_snapshot_cache`；`ferrolap-server/tests/columnar_production.rs` 的 `queries_after_many_commits_read_only_data_files`。`ferrolap-common` 的 `storage_cache_defaults_and_overrides` 锁定 `[storage.cache]` 可配置。上述用例含于 #85 工作区测试 | — | — |
| M4-12 | 在列存生产路径上回归 M2「未实现 PK/UNIQUE 表写入必须报错」，以及 M3 catalog 字段耐久持久化（重启后仍在） | 测试计划 M4 第 12 条；§1.5 | 通过 | [PR #76](https://github.com/ferrolap/ferrolap/pull/76)（654 passed / 2 ignored）。`data_dir_server_persists_columnar_tables_across_restart`：列存 + local + redb 重启后数据仍在，`SHOW CREATE TABLE` 保持 PRIMARY KEY / orientation 等建表字段，对主键表 `INSERT` 返回 `ErrorKind::Unsupported` 且信息含 `primary key`。该重启用例没有另建 UNIQUE 表。UNIQUE 拒绝写入在 `tests/sqllogictest/dml/phase0_write_gate.slt`：`UNIQUE KEY` 表的 `INSERT ... VALUES` 与 `INSERT ... SELECT` 都期望阶段 0 报错。该文件由 `self_authored_sqllogictests_on_columnar` 执行，启动配置为 `backend = local`，并断言直接读 Parquet（与 `ferrolapd` 相同的列存组装）。`insert_write_gate_preserves_ddl_and_existing_query_rejections` 也覆盖 UNIQUE，但是 `Engine::open()` 内存路径。`unimplemented_pk_write_maps_to_mysql_1235` 只对带 `primary_key` 的表调用 `ensure_phase0_write`，把该错误映射为 1235 / 42000，并断言不是 1062；这不是列存生产路径上的 UNIQUE INSERT。上述列存用例含于 #85 工作区测试 | — | 不编造额外指标。1062 / 23000 不是本条错误码 |

## 5. 用例设计思路中须覆盖、但未单列为准出编号的跟踪项

这些行只跟踪挂靠，**不新增准出门槛编号**。

| ID | 要点 | 挂靠 | 状态 | 备注 |
| --- | --- | --- | --- | --- |
| M4-D01 | 提交序列第 1~6 步逐点 kill，重启后可见数据为提交前或提交后之一，label 一致，孤儿随后被 GC | M4-01、M4-07 | 部分完成 | `fault_after_each_commit_step`（#62）在进程内对提交第 1–6 步各注入一次失败，并新建 `ColumnarFormat` 读回可见行（提交前或提交后）。没有逐点 kill 进程再重启，没有逐点断言 label，也没有逐点断言孤儿随后被 GC。#84 的已发布孤儿回收不挂在这六个注入点上。本行不弥补 M4-01 套件尚未全跑的缺口 |
| M4-D02 | 多会话并发 INSERT 同一 Duplicate 表（重试不重写数据与 Manifest）；`commit_max_retries` 用尽返回 `Conflict`（1105 / HY000）；INSERT 与 TRUNCATE 竞争；长查询与 GC 竞争 | M4-01、M4-07 | 部分完成 | 已有：`head_conflict_retries_without_rewriting_manifest` 用提交钩子插入一次竞争提交，重试后不重写数据文件与 Manifest（不是多会话 SQL INSERT）；`fault_on_conflict_retry_leaves_head_and_does_not_rewrite`（#62）；`truncate_bumps_data_epoch_and_rejects_stale_writer` 在 TRUNCATE 后拒绝过期写入，返回不可重试的 `Conflict`（消息含 `data_epoch`）；`pinned_snapshot_is_not_deleted`（#84）。缺口：`crates/` 中没有 `commit_max_retries` 标识，也没有用尽重试后返回 `Conflict`（1105 / HY000）的列存提交用例；没有多会话并发 INSERT 同一 Duplicate 表的用例 |
| M4-D03 | 裁剪边界：全 NULL、单值、NaN、字符串 > 64 字节前缀相同、DECIMAL 极值、DATE 边界；`OR` 只用于文件级裁剪；cast 谓词不得误裁（O2）；`LIMIT` 在有残余谓词时不得截断文件列表（O9） | M4-05 | 通过 | `pruned_scans_match_full_scans_for_every_rule`、`long_strings_are_truncated_with_rounded_up_max`、`unbounded_utf8_max_does_not_prune_upward`；浮点 NaN 页保留与等价矩阵见 #82 / #83。#83：有残余过滤时不把 `LIMIT` 传给扫描 |
| M4-D04 | 分桶：`BUCKETS 1`、bucket 数 > 文件数、HASH 列含 NULL、RANDOM 轮询均匀性 | M4-01 / 存储语义 | 部分完成 | 已有 `hash_distribution_routes_rows_with_shared_bucket_hash`、`hash_distribution_sends_null_keys_to_one_bucket`、`random_distribution_rotates_whole_batches_across_buckets`（#65）；同文件另有 `BucketScheme::Random { buckets: 1 }` 的写入用例；`files_of_another_scheme_version_skip_bucket_pruning`。未见「bucket 数 > 文件数」的断言。写入路径与分桶定案见 #65、#67 |
| M4-D05 | 文件数达 `max_files_per_table` 时拒绝写入（`ResourceExhausted`，1105 / HY000）；测试中调小上限 | M4-01 | 通过 | `max_files_per_table_rejects_at_open`、`max_files_per_table_is_rechecked_at_commit`（#65）。数据 Compaction 在 M4 默认关闭，本条验证关闭时的保护 |
| M4-D06 | 本地后端：写到一半 kill 后目标 key 不存在；`list` 看不到临时文件；临时文件用 `<名>#<n>` 后缀；`PutMode::Create` 不覆盖已存在文件 | M4-01、M4-06 | 通过 | `durable_local.rs`（#55）。显式 `local` 后端已在 M4 新增；省略 `storage.backend` 时默认仍为 `memory`。本行不代替 M4-06 的 strace 取证 |
| M4-D07 | 启动恢复：表头指向的 Snapshot / Manifest 缺失或损坏 → 该表标记不可用并报警，**不自动回退** | M4-01 / 启动恢复 | 通过 | **已裁定**：作为 M4-01 / 启动恢复的必证用例，不另开新的专项编号。证据见 `missing_or_corrupt_snapshot_and_manifest_make_table_unavailable`、`damaged_current_snapshot_does_not_fall_back_to_parent`、`local_redb_restart_missing_or_corrupt_is_unavailable`（#62） |
| M4-D08 | `changes_between`：追加、TRUNCATE（`truncated = true`）、跨多个版本、版本不存在；已被 GC 的版本行为待定（Q-T15） | 测试计划用例思路 | 部分完成 | `truncate_advances_epoch_and_changes_between_reports_it`（#76）覆盖追加、TRUNCATE（`truncated = true`）和跨版本。`MemEngine` 一致性套件另有相等版本与反向区间。未见请求不存在版本的用例。实现在结束版本大于表头版本时返回 `InvalidArgument`，没有对应用例。已被 GC 的版本仍是 Q-T15，不计入准出 |
| M4-D09 | `DROP TABLE` 实际前缀与原子批次、前缀错误返回 `Internal`、提取前缀与提交之间并发同名重建、同名重建后延迟回收 | 测试计划用例思路 | 通过 | `drop_table_from_head_preserves_snapshot_prefix_and_allows_same_name` 断言墓碑前缀等于表头实际前缀，并允许同名重建。`drop_table_from_head_rejects_missing_or_invalid_head`、`drop_table_rejects_invalid_prefix_without_writing` 返回 `Internal` 且不写批次。`stale_drop_cannot_remove_concurrently_recreated_table` 在 catalog 层把旧 DROP 停在提交批次，同时删旧表并以新 `TableId` 同名重建，再放行旧批次：结果为 `Conflict`，新表的 `table_key`（`c/tb`）、`table_head_key`（`t/head`）和名称键与放行前一致。这是两个并发 catalog 任务，不是两条 SQL 会话。延迟回收见 #84 的 `drop_prefix_is_reclaimed_only_after_retention_and_tombstone_waits` |
| M4-D10 | 数据 Compaction 默认关闭时行为正确 | 测试计划 M4 范围与用例思路 | 通过 | `default_compaction_config_keeps_data_compaction_off`（#85）：默认 `enabled = false`、`manifest_merge = true`、`max_manifests = 64`。交付与开启后的准出在 M6，不提前验收开启态门槛 |

## 6. 项目经理裁定（2026-11-27）

1. **已裁定**：M3-R07 那些边界项继续只记录 / 补测跟踪，不升为 M4 准出。
2. **已裁定**：「Snapshot / Manifest 缺失或损坏不自动回退」作为 M4-01 / 启动恢复的必证用例，不另开新的专项编号。
3. **已裁定**：M4-02「全部仓库内 `.slt`」只计 M2 自写用例；上游子集按 M2 第 5 条单独跟踪，不要求 100%。基线路径见 `docs/test/m2-upstream-slt-import-review.md`。
4. **已裁定**：高风险 crate 名单以测试计划已决策的 G-14 / Q-T10 为准：`storage-api`、`storage-columnar`、`meta-local`、`protocol-mysql` 四个 ≥ 80%，其余 ≥ 60%。
5. **已裁定**：M2 第 2 条不改写成新的硬性前置；但 M4-03 在第 2 条未完成时不能记为通过。`EXTRACT` / 视图 / `SUBSTRING` 已由 [PR #64](https://github.com/ferrolap/ferrolap/pull/64) 合入；第 2 条因缺少冻结参考与 22/22 对照仍未完成。
6. **已裁定**：issue #18 保持开放，不计入 M4 准出。M4 可以新增显式的 `local` 后端，但省略 `storage.backend` 时默认仍为 `memory`，`Engine::open()` 也不改，直到 #18 第 1 项另行定案。这不是把第 1 项关掉。

另外：1,000 轮 kill -9 重启已在 2026-11-27 11:37:03–11:37:48 北京时间、main `cf362e0` 上跑过，通过，用时 38.40s。证据写在 [PR #51](https://github.com/ferrolap/ferrolap/pull/51) 正文里。#51 已于 2026-11-27 12:12:59 北京时间 squash 合入 main `926f00822920b66853da2a4d748da11d42fe36c5`（基于当时 main `2af2c8f`，工作区测试 430 passed / 2 ignored）。M4-PRE-01 与 M3-R01 因此记为通过。

浮点门禁（Q10 写入、门禁 A、门禁 B+C 文件级裁剪）只作为 M4-05 的证据记录，不开新的验收编号。

## 7. 测试经理签收

**结论：有保留。本里程碑保持开放，不得当作已关闭。** 签收日期 2026-11-30（北京时间，Asia/Shanghai）。依据 main `a9904027eda32257231bab0102fa942c0806e2c0`（#85，2026-11-30 11:16:34 北京时间合入）与本验收记录。未复跑 `cargo test`。#85 作者正文自报 2026-11-30 10:49:02–10:58:08 北京时间 825 passed / 2 ignored；squash 正文独立检查 2026-11-30 11:04:26–11:15:04 北京时间，lib/integration 825 / 2 ignored，doctest 6。两处来源分开。

逐条不得改写成已关闭里程碑：

1. 通过：M4-PRE-01、M3-R01、M3-R03、M3-R04、M3-R05，以及 M4-02、M4-05、M4-07、M4-10、M4-11、M4-12。跟踪项 M4-D03、M4-D05、M4-D06、M4-D07、M4-D09、M4-D10 按上表为通过，不新增门槛编号。
2. 部分完成：M4-01；跟踪项 M4-D01、M4-D02、M4-D04、M4-D08（缺口见上表，不新增编号）。M4-01：列存提交、启动恢复必证用例和提交第 1–6 步故障注入已有通过记录；存储一致性套件尚未在列存 + memory、列存 + local 上 100% 重跑，§2.7 注入点也尚未全部取证。每日大规模任务未获批，不判失败。
3. 未跑：M4-06（实现已交付，缺 strace 或等价系统调用级 fsync 证据）、M4-09（未见覆盖率报告）、M3-R02（仅记录、不进门槛）、M3-R07（不升为准出）。
4. 受阻：M4-03（M2 第 2 条 22/22 对照未完成，SF1 未跑）、M4-04（S3 / MinIO 未交付）、M4-08（缺已批准的性能环境）。
5. 保持开放、不计入 M4 准出：Q-T13；[issue #18](https://github.com/ferrolap/ferrolap/issues/18)（含第 1 项默认后端）。Q-T15 未决细节不计入准出。
6. #84 / #85 squash 正文中列为需确认、不阻断的项，本签收按原文记下，不自行定案。#84：macOS 路径删除窗口；前缀回收清理到期 `#<n>` 暂存但不计入 staging 轮次；属性测试的 kill 是请求取消，进程级 kill -9 仍是遗留；按表 GC 24 小时初始间隔；最终同步复核到发起删除之间的极窄窗口。#85：存储设计页首仍标 r3.21（修订记录已到 r3.23，与 `docs/design/storage-layer.md` 页首及 §0 一致）；并发测试未覆盖「合并产物已写出、表头尚未发布」窗口；同一快照的 kind 数若超过上限，同 kind 合并的理论下限为 kind 数；同步收口在持久 `Replace` 发布等待期间被取消，可能与已发出批次交错。#84 未把长期监听接到 `ferrolapd`，可选 live-handle abort 未做；#85 同样未把长期监听接到 `ferrolapd`。

DataFusion 配置 `SET` 已裁定为不允许（Unsupported 1235 / 42000），与本篇准出无关，不在此展开。
