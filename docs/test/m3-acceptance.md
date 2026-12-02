# M3 MetaStore 持久化本地验收

依据 [测试计划 §4.4 的 M3 专项验收](test-plan.md#m3-metastore-持久化)及 MVP 总体设计 §9 的 M3 验收补充项，以 main `015c04d201a40e2ac0f738654480ae399fb5c21b`（含 #46、#47、#48）为基准。M3 的元数据后端为 `ferrolap-meta-local`（redb 4.5.0）。对象存储仍为内存，`StorageBackend` 默认值未改（issue #18 仍开放）。`Engine::open()` 仍使用内存 MetaStore；`ferrolapd --config` 在 `<data_dir>` 上取 `LOCK`、打开 `<data_dir>/meta/ferrolap.redb` 并在启动时恢复。

2026-12-02 架构师已裁定 issue #18 第 1 项：省略 `storage.backend`、`Config::default()` 与 `Engine::open()` 均维持 `memory`，生产配置显式选择 `local` 或 `s3`。

进程内租约与 watch 按[架构师 2026-11-27 裁定](../design/decisions/2026-11-27-m3-leases-and-watch.md)在 M3 交付，以使现有一致性套件在 redb 上全绿。节点注册、catalog 缓存、快照钉住等产品用法仍按 D4 / 阶段 1，不在 M3 验收。

下表中的 Rust 测试可随 `cargo test --workspace --locked --offline --all-targets` 运行。可用 `cargo test -p <crate> --locked --offline <测试名>` 单独过滤。

| 条目 | 测试计划摘要 | 本地验证 | 结果 | 对应 PR |
| --- | --- | --- | --- | --- |
| 1 | 随机 DDL / 提交序列后 kill -9 重启，1,000 轮（每日）/ 50 轮（PR）100% 满足：已返回成功的写入全部存在，未返回的写入全有或全无 | `ferrolap-meta-local` 的 `p5_restart`：`applied_writes_visible_after_kill_50_rounds`（种子驱动的多步 DDL / 提交序列，Applied 后 SIGKILL，重启后核对 put、库表、已提交事务、`table_head` 与各 `IdSequence` 游标）、`kill_before_return_is_atomic`（批次已执行、提交前 SIGKILL，成对写入全无或完整）、`applied_writes_survive_close_and_reopen`。1,000 轮为 `applied_writes_visible_after_kill_1000_rounds`，标 `#[ignore]`，需显式 `-- --ignored` 运行 | 50 轮（PR）通过。1,000 轮（每日）用例已就绪，本记录未运行，尚无每日任务 | #45 |
| 2 | 一致性套件在内存与 redb 上都 100% 通过，且二者对同一随机操作序列结果相同（差分） | `ferrolap-meta-local` 的 `redb_conformance_run_all_is_fully_green` 与 `redb_conformance_run_all`（`ferrolap-catalog::conformance::run_all`，含 G7 watch、G8 租约）；`kv_engine` 中逐条用例；`memory_and_redb_agree_on_seeded_random_sequences`（同种子随机批次在 `MemMetaStore` 与 redb 上比较结果、revision 与最终快照）。内存实现的套件自 M1 起运行 | 通过 | #42、#43、#44 |
| 3 | 16 写者 × 每者 1,000 次带 `Expect` 的 `write_batch`：每个版本恰好一个胜者、无丢失更新；ID 分配无重复且单调 | `ferrolap-meta-local` 的 `concurrent_cas_16x1000_has_one_winner_per_version`、`concurrent_next_id_16x1000_is_unique_and_monotonic` | 通过 | #44 |
| 4 | `LOCK`：同一 `data_dir` 第二个进程启动失败且错误明确；进程被 kill 后锁可被下一次启动获取 | `ferrolap-meta-local` 的 `data_dir_lock`：`second_process_fails_with_clear_error`、`lock_reacquired_after_holder_is_killed`、`acquire_creates_lock_file_and_can_be_reacquired_after_drop`；`ferrolap-server` 的 `p6_assembly`：`start_with_data_dir_creates_lock_and_redb`、`second_start_on_same_data_dir_fails_with_lock_conflict`（`Conflict`，报错含 `held by another process`） | 通过。P1 的 `data_dir_lock` 曾出现偶发失败，重跑通过，未改写 | #41、#46 |
| 5 | 并发 CAS 提交吞吐仅记录（基准方案 §6.1 M3） | 第 3 条两个用例在测试日志（stderr）输出耗时与每秒次数 | 仅输出到本地测试日志，未在固定机器上采集，本记录不写数字，也不作为门槛 | #44 |
| 6 | catalog 字段耐久持久化：写入 redb 后重启，相应 catalog 字段仍在 | `ferrolap-meta-local` 的 `hsap_pk_orientation_and_clustering_key_survive_reopen`（`keys_type`、`primary_key`、`orientation`、`clustering_key` 重启读回，对齐 M1 `ddl_round_trips_pk_row_and_unique_hybrid`）；`ferrolap-server` 的 `catalog_survives_restart_on_the_same_data_dir`（经 `ferrolapd` 装配重启后库表仍在） | 通过。列存生产路径上的回归在 M4 | #45、#46 |

MVP §9 的 M3 验收补充项：

| 补充项 | 本地验证 | 结果 | 对应 PR |
| --- | --- | --- | --- |
| 启动时只把 `PREPARE` 置为 `ABORTED`，`PREPARED` 保留 | `ferrolap-meta-local` 的 `recover_on_startup_aborts_prepare_and_keeps_prepared`（原因 `server restarted`，TxnId 与 `next_id` 不回退）；`ferrolap-server` 的 `recover_on_startup_aborts_prepare_after_server_restart`（经 `ferrolapd` 启动恢复） | 通过 | #45、#46 |
| `g/dropdb/` 中断的删库在重启后续做 | `ferrolap-meta-local` 的 `dropdb_scan_resumes_after_reopen`（redb 重开后扫描 `g/dropdb/` 并调用已有 `finish_drop_database`，标记清除；夹具表头用测试自带的前缀解析）。`ferrolapd` 启动时以生产表头的 `head_prefix` 调用同一 `finish_drop_database` | redb 重开后续删的用例通过。经 `ferrolapd` 启动入口的续删未单列验证 | #45、#46 |
| `Expect` 不满足时整批不生效 | `kv_engine` 的 `batch_is_atomic_when_expect_fails`、`expects_see_state_before_the_batch`、`expect_compares_raw_bytes` | 通过 | #42 |
| 附加条件失败返回 `PreconditionFailed`，不进表头重试 | `ferrolap-storage-api` 存储一致性套件的 `commit_is_atomic_with_extras`（在内存 MetaStore 上运行，断言返回 `PreconditionFailed`，表头、附加键与可见行均未变化）。「不进表头重试」由实现分支核对 | 内存路径通过；redb 上未单独验证 | #26 |
| 宽限期检查失败拒绝启动 | `ferrolap-common` 的 `grace_period_must_exceed_the_timeout_ceiling`（`Config::validate()` 拒绝无效宽限期）；`ferrolapd` 在取锁、打开 redb 前先调用 `Config::validate()` | 配置校验用例通过。服务端因此拒绝启动由调用顺序核对，未单列测试 | #6、#46 |
| redb 文件损坏 / 截断拒绝启动，不静默重建 | `ferrolap-meta-local` 的 `truncated_or_corrupt_redb_refuses_to_start`（含已存在的 0 字节文件；缺失路径可首次建库） | 通过 | #45 |
| 持久路径上的 INSERT 与 KILL QUERY / 超时 | `ferrolap-session` 的 `insert::tests`：用包装 `MemMetaStore` 的 `GatedStore` 走非内存 MetaStore 分支（检查通过后 KILL / 超时仍成功，begin 晚到的 `PREPARE` 被 abort，表头冲突后重试、重试前 KILL 不发布，析构不阻塞且引擎释放时排空）。`ferrolap-server` 的 `insert_and_select_on_the_persistent_path` 在真实 redb 上执行 INSERT 后查到两行 | 替身上的取消、超时与重试用例通过；redb 上 INSERT / SELECT 通过，取消与超时未在 redb 上单列验证 | #46 |

测试计划“用例设计思路”中以下项目未在 M3 执行：ID 分配器接近上界、超长 label、同名 label 并发、10,000 张表的 catalog 加载时间（记录项）、磁盘满、只读文件系统。对象存储仍为内存，重启后表数据不在，本里程碑只验收元数据。

本地检查（main `015c04d`，含 #47 文档收口与 #48 清理队列修复）：格式、全目标构建、测试（403 通过，2 条按标记跳过：1,000 轮重启与 TPC-H 执行冒烟）、doctest（6 通过）、默认与全 feature 的 Clippy、两套依赖图（`ferrolap-catalog` / `ferrolap-session` / `ferrolap-storage-api` 不依赖 `ferrolap-meta-local` 或 `redb`）、`cargo deny`（licenses / bans / sources；advisories 无发现）及许可证守卫均通过。

评审说明：#46 的最后一轮修复（持久事务清理改为非阻塞清理线程、重试语义用例）在只读复审之后自审合入，只读补审已完成，见签收段后说明。

## 架构师签收

架构师于 2026-11-27 签收，基准 main 015c04d。测试计划 §4.4 M3 第 1–6 条与 MVP §9 M3 补充项均有对应验证；租约 / watch 按 2026-11-27 决策在 redb 上交付，§1.5 / §1.10 过时措辞已在 #47 修正。保留项：(1) 1,000 轮 kill -9 重启用例未运行，须在 M4 签收前手动跑一次并记录结果（CI 恢复后转每日任务）；(2) 并发 CAS 吞吐仅记录，不作门槛；(3) 附加条件失败返回 PreconditionFailed、宽限期失败拒绝启动、经 ferrolapd 的 g/dropdb 续删、redb 路径上的 KILL / 超时，目前只在内存或替身上验证或由调用顺序核对，M4 在持久路径上补测；(4) Server 析构时仍在运行的后台 begin / publish 任务未绑定 LOCK 生命周期，M4 引入 GC / Manifest 合并等后台任务前必须解决（见下）；(5) #46 末轮与 #48 待只读补审，补审若有改动不影响本签收结论，但须回写本记录；(6) Q-T13 与 issue #18 剩余项保持开放。

2026-12-02 架构师已裁定 issue #18 第 1 项：省略 `storage.backend`、`Config::default()` 与 `Engine::open()` 均维持 `memory`，生产配置显式选择 `local` 或 `s3`。

补审回写：#46 末轮与 #48 的只读补审已完成。补审发现 1 项阻塞（清理线程死锁），已在 #48 修复，复审通过。

## M4 硬性前置条件（保留项 4）

凡读写 MetaStore 或对象存储的后台任务（begin、publish、清理，以及 M4 的 GC、Manifest 合并、快照过期）都必须由引擎持有，并在释放 `LOCK` 之前取消或 join，释放后不得再有任何写入。必需用例：在同一进程内释放旧 `Server`，在同一 `data_dir` 上启动新 `Server`，断言旧任务未在新实例上写入任何内容。
