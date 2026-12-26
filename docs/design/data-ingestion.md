# Ferrolap 数据导入模块详细设计

> **状态**：草案 r6.9（Draft），供项目经理、架构师、存储引擎工程师、元数据工程师评审
> **日期**：2026-11-13（Asia/Shanghai，UTC+8）；r6.6 于 2026-12-07 修订；r6.7 于 2026-12-11 修订；r6.8 于 2026-12-11 按 #154 评审修订；r6.9 于 2026-12-11 按 #154 第二轮评审修订
> **作者角色**：数据接入工程师
> **许可证**：Apache-2.0

## 修订记录

| 版本 | 日期（UTC+8） | 说明 |
| --- | --- | --- |
| r0 | 2026-11-13 | 初稿。依据 PR #1 head `3cc2ba7`（当时未合并） |
| r1 | — | 未单独发布（版本号与项目经理指定的 r2 对齐） |
| **r2** | **2026-11-13 21:10** | ① 权威依据改为 `main`（`4a2d2bb`）。② 术语按术语表统一。③ 写入项目经理 6 项决定与架构师 A1–A5 意见。④ 当时按 v3 草稿把 label 改成“提交时才写入”。⑤ 里程碑 I0~I7 重排。S1~S12 当时仍待存储 r3 |
| **r3** | **2026-11-13 21:20** | 按存储设计 **r3**（`docs/design/storage-layer.md`，2026-11-13 21:10 UTC+8）对齐。第 4 节改为已对齐结论；S1–S12 移入已定。label 改回 begin 时预占；`PendingCommit` 去掉 `label` 字段。当时部分条目（TxnManager 归属、内存名、VARCHAR 计长、TRUNCATE）仍待确认 |
| **r4** | **2026-11-13 21:20** | 写入架构师 2026-11-13 对 v3 合入、编号、CommitExtras、label 预占、TxnManager 归属（转达项目经理已拍板）、VARCHAR、内存三层、依赖方向、TRUNCATE 必须失败、2PC 阶段 1 的确认 |
| **r5** | **2026-11-13 23:18** | 收口积压对齐并叠加已定结论。① 存储接口以 **r3.7** 为准（不再把 r3.3 / r3.4 当现行版）：S10 用 `TableHead.data_epoch`，导入中途 TRUNCATE 返回 Conflict、不进表头重试、不 rebase；DROP 仍为 TableNotFound。② 内存口径已与 r3.7 对齐：`storage.load_memory_quota=512MB`（请求头 `load_mem_limit` 可覆盖）、单次 `load_memory_limit=10%`、用户导入合计 `load_memory_global_limit=30%`（Stream Load / INSERT / 以后的 COPY / Routine Load，不含 Compaction）、维护 `maintenance_memory_limit=15%`、非查询硬顶 `non_query_memory_limit=40%`。30% 内同步导入优先，让路顺序为维护 → Routine Load → 同步导入。③ Routine Load **保持阶段 1**（与 FILES 读 S3、Stream Load 2PC 一起）；COPY INTO / Stage 在阶段 2。架构师曾建议改到阶段 2，现已收回，删除「待项目经理确认是否改阶段」的分歧表述。④ 写入元数据工程师对 M1–M7 的答复与接入侧值格式 / `TxnRecord.ext` 草案（§4.6）。⑤ 超时上限 30 分钟与 label 保留期 3 天分开写清。⑥ `PendingCommit` 无 `label`、增 `expected_data_epoch`。⑦ VARCHAR 按 utf8mb4 字符计长；TxnManager 归 `ferrolap-catalog`；`ferrolap-load` 可依赖 datafusion、禁止依赖 `ferrolap-query` |
| **r6** | **2026-11-13 23:26** | 写入项目经理 2026-11-13 23:20 直接拍板的条目，并与存储现行 **r3.10** 对齐（r5 当时以 r3.7 为准；r3.8 写入 HSAP 排期，r3.9 关闭唯一索引根与 `PkIndexV0`，r3.10 将阶段 1 `UNIQUE KEY` 映射到同一套主键实现。导入提交接口与内存规则相对 r3.7 无变化，只改现行引用）。① P-13：`TxnManager` 归 `ferrolap-catalog`、由元数据工程师负责，项目经理直接确认，删除「架构师转达、待复核」。② P-2：阶段 1 不另做异步批量作业 / Broker Load 式队列，对象存储批量导入即同步 `INSERT ... SELECT FROM FILES()`；服务端攒批仍在阶段 1，但不是异步作业 API。③ P-5：`FILES()` 从 MVP 起支持 JSON/NDJSON；Stream Load 不做 Parquet。④ P-9：M6 性能门槛先不采纳为已定指标，继续标「提议、待确认」。⑤ P-10 / A-10：阶段 1 以 `/api/transaction/{begin,load,prepare,commit,rollback}` 事务接口为准；`two_phase_commit` header 形式若能做成同一套 TxnManager 薄封装则同期做，否则先做完事务接口再报告；`prepared_deadline` 为 prepare 时刻加剩余 `txn_timeout`，且不超过从 begin 起算的 30m；超时 PREPARED 由 `reap_expired` 回滚。⑥ P-11：MVP 只做列名映射，表达式与 `where` 放阶段 1。⑦ P-12：Iceberg 增量导入不进阶段 0/1/2 必达范围。⑧ U1/U2/U3/U7/U9 已定。⑨ A-11：架构师 2026-11-13 拍板、项目经理转达（`max_concurrent_loads` 在 `[server]`，默认 16 等，见 §1.9）。⑩ 拟提交路径 `docs/design/data-ingestion.md`（本文不自行提交或开 PR）。存储 HSAP 为必做，导入侧不预先发明 UPSERT/DELETE API |
| **r6.1** | **2026-11-13 23:31** | 依据改为总体方案**草案 v5**（`docs/design/phase1-standalone-mvp.md`，已核对状态行为 v5）；不再把仓库 main 上的 MVP v2 当权威，去掉【v3 草稿】及「正在合并 v3 / 工作稿可能落后」。文中「MVP §x」改指 v5 对应章节（章节号相对 v2/v3 未变）。存储现行引用改为 **r3.11**（r6 当时为 r3.10；r3.11 补充 TableSummary / ADMIN COMPACT / `prepared_deadline`、Unique 冲突 1062 / 23000 与点查可见性，导入提交接口与内存规则无变化）。Unique/PK 导入通道已定：不必另发明 HTTP API；阶段 0 对 Unique/PK 表的 Stream Load / INSERT / FILES 写入报 `Unsupported`；阶段 1 走与 SQL 相同的全行按键 UPSERT（冲突 1062 / 23000） |
| **r6.2** | **2026-11-20 16:57**（随 PR #7 合入 main） | 按架构师决策 A（元数据 r2.6、存储 r3.13）：§4.6.2 值的外层约定由「1 字节格式版本 + protobuf（prost）」改为紧凑 JSON + `format_version` 首字段；`LabelRecord` 为 `{ format_version, txn_id }`；§4.6.3 的 `LoadTxnExt` 与接入自有 `l/*`、`c/stage/` 值同样改用该约定；正文存储引用统一为 r3.13。r6.1 及以前的修订记录保持原样 |
| **r6.3** | **2026-11-20 17:35** | 按数据接入、代码评审对 PR #7 的复核意见和架构师 M1 待决项结论做文字对齐：`CopyRecord` 的注释移出代码格式；`LoadTxnExt` 的适用类型补上 INSERT；`max_filter_ratio` 由整数千分比改为整数 ppm 并写明取整与比较规则（§4.6.2、§4.6.3、§8.3）；元数据引用改为 r2.7、存储引用改为 r3.14（建表顺序、`DataFileEntry.bucket_scheme_version`、`ScanRequest` 去掉 `snapshot`）。无线格式变更：接入自有 `l/*`、`c/stage/` 值尚未实现，`max_filter_ratio` 由千分比改为 ppm 只是对草案字段的修正，不涉及已冻结的 v1 值（`TableHead` / `TxnRecord` / `LabelRecord`） |
| **r6.4** | **2026-11-20 19:32** | 按架构师决定：§3、§4、§5.6 同步 label 重复错误、`TxnInfo` 事务查询接口及阶段 1 `prepare` 调用。 |
| **r6.5** | **2026-12-04 18:10** | 按议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)（架构师已裁定；来源 [#18](https://github.com/ferrolap/ferrolap/issues/18) 第 7 项）回写提交期 `LabelTaken` 的响应形态，实现见 [#128](https://github.com/ferrolap/ferrolap/pull/128)（`556dbf9`；#128 只实现事务层，HTTP 映射随 M6 实现）：§3.3、§4.6.1、§5.3 写明提交期不重读事务、响应省略 `ExistingJobStatus`；begin 路径继续按 `existing_state` 填写；错误码 1105 / HY000，不用 1062；§16.5 把该项移入已定。无其他语义变更。 |
| **r6.6** | **2026-12-07 10:40** | 按议题 [#144](https://github.com/ferrolap/ferrolap/issues/144)（架构师已裁定，记录见 `docs/design/decisions/2026-12-07-stream-load-json.md`）回写 Stream Load `format=json` 的七项用户可见行为：① §7.2 重写：值映射（标量取与 CSV 相同的文本再走共用 cast，数字保留原字面量，对象 / 数组压缩成 JSON 文本，JSON `null` 为 SQL NULL）；JSON 解码改用 serde_json（需在 `ferrolap-load` 打开 `raw_value`，不开 `arbitrary_precision`），不使用 arrow-json、不新增其直接依赖。② §8.1 / §8.2 增加 JSON 的行级与整体语法两类错误；NDJSON 坏行、非对象行、超长行与数组中的非对象元素计入过滤行，单对象或外层数组的语法错误使事务失败，空行跳过且不计数。③ 缺键为 NULL、多余键忽略、大小写折叠后撞车的键过滤该行。④ `columns` 在 JSON 下为列名子集，含 `=` 返回 `Unsupported`（§5.2）。⑤ `strip_outer_array` 与 `read_json_by_line` 同为 true 在解析 header 时拒绝，不占 label。⑥ 空请求体与只含空白的请求体在三种模式下都是 0 行成功提交。⑦ 单条记录上限沿用 1 MiB，外层数组必须流式拆分元素。另：§5.7 的“JSON 原生类型”表述改为统一读成 Utf8 源列；§7.1 补单行上限说明；§7.4 的 JSON 行；§2 架构图与对照表改解码依赖；§15 补测试项（含深嵌套记录）；§16.1 登记 #144。CSV/JSON 专用 header 互斥为【已定·架构师，#144】（§5.2）；对现行行为的唯一改变是：`format=csv`（含省略 `format`）时，`strip_outer_array` 或 `read_json_by_line` 为 true 改为在解析 header 时拒绝（为 false 仍按未知 header 忽略并写入 Warnings）。对象 / 数组写入 JSON 列的深度上限 N = 127（§7.2.2）；对象 / 数组写入任一列失败一律过滤（§8.2）。 |
| **r6.7** | **2026-12-11** | 按议题 [#143](https://github.com/ferrolap/ferrolap/issues/143)（架构师已裁定，记录见 `docs/design/decisions/2026-12-11-stream-load-errorurl.md`）回写 Stream Load ErrorURL：① §8.5 重写：明细写入表存储所用的同一个对象存储 `<存储根>/load_error_log/<txn_id>.log`，不再写 `<data_dir>/load_error_log/<txn_id>.log`；规定文件格式（首行注释头，每条过滤行一行，行号、原因、原文三列以制表符分隔，原文转义且不截断）；保留 3 天，到期下载返回 404，独立后台任务启动后先跑一轮、之后每小时清理，不并入存储 GC；`GET /api/_load_error_log?file=<txn_id>`，`ErrorURL` 为相对路径，认证同 Stream Load 的 HTTP Basic；上限为前 1000 条且文件不超过 64 MiB，截断在文件末尾标记并写入 `Warnings`；已开始事务且有过滤行时返回 `ErrorURL`，不论成功或失败，事务失败或中止不删除明细；单机与存算分离同一套实现。② §4.6.3 的 `error_log_ref` 改为 txn_id 十进制字符串。③ §5.3 的 `ErrorURL` 说明与示例改为相对路径。④ §5.4 第 8 步补写入时机。⑤ §8.4 补 `ErrorURL` 提示。⑥ §15 扩充 ErrorURL 测试项。⑦ §16.1 登记 #143。最小版“只保存前 N 条”的已定结论不变。上限、保留期与清理周期均为常量，不新增配置项；`conf/ferrolap.toml` 中未被解析的 `http.load_error_log_max_size`、`http.load_error_log_retention` 不读取。 |
| **r6.8** | **2026-12-11** | 按 PR #154 评审修改 #143 设计（决策记录 `docs/design/decisions/2026-12-11-stream-load-errorurl.md` 同步）：① B1：改为先写明细、再写终态批次。行处理结束（含中途失败）后、进入 VISIBLE / ABORTED 的终态批次之前写明细；写成功则终态批次的 `ext` 记 `error_log_ref` = txn_id，写失败则不记 ref，响应省略 `ErrorURL` 并加警告（§4.6.3、§5.4、§8.5.4）。终态批次失败或结果不明时可能留下没有 ref 的文件，由保留期清理删除；下载按文件存在且未到期判断，不读 `error_log_ref`。② B2：超过 1 MiB 的 CSV 行与 NDJSON 行在明细中记录行号和原因，原文列写实际保留的前缀（最多 1 KiB）加截断标记，不增加缓冲（§8.5.2；§7.1、§7.2.6、§8.1 补指向）。③ 清理改为存储 GC 的按表 GC 后台循环：启动后首轮及此后每 24 小时删除 `load_error_log/` 下到期的 `.log`；遗留 `#<n>` 沿用存储 GC 的 `#<n>` 清理（§8.5.5）。④ 明细缓冲计入本次导入内存；下载流式返回；成功响应加 `X-Content-Type-Options: nosniff`。⑤ 原因列同样转义；补 CSV 行号定义；两条警告统一只放 `Warnings` 并按 U9 追加到 `Message`，截断警告同时写入文件末尾；§15 补测试项；§16.1 的 #143 行同步。 |
| **r6.9** | **2026-12-11** | 按 PR #154 第二轮评审修改 #143 设计（决策记录同步）：① N1：明细写入受本次导入的事务 deadline 约束，时限为 min(deadline 剩余时间，30 秒)；超时按明细写入失败处理（ref 为空、省略 `ErrorURL`、`Warnings` 与 `Message` 给出 `error log not saved: timeout`，导入结果不变）；deadline 已过时不写明细，按既有超时规则失败（§5.4、§8.5.4）；§15 补写入超时与 deadline 已过两个用例。② 明细缓冲计入本次导入用量与用户导入合计 30%，用于记账与准入余量，但本身不会触发 `ResourceExhausted`，§4.5 / §5.5 的拒绝判定只看写缓冲（§5.5、§8.5.3）。③ 写明细之后、终态批次之前崩溃：事务停在 PREPARE，由启动恢复置 ABORTED（§3.6），客户端收不到响应；文件无 ref，保留期内可按 txn_id 下载，到期由清理删除（§8.5.4）。④ 超 1 MiB 行是否截断以原因列为准，原因列末尾写 `; retained <n> of > 1 MiB bytes`；原文列只放保留前缀，不再追加标记（§8.5.2）。⑤ 明确明细缓冲包括从过滤到写入期间保留的过滤行原文；现行代码只保留 200 字节预览，实现需保留原文（§8.5.3）。⑥ §16.1 注明重放路径（`AlreadyVisible`）与下载中断留给实现 PR。 |

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**： 阶段 0 的 Stream Load 与本地 `FILES()` 已落地（M6），错误明细 ErrorURL 见 #156。阶段 1 已落地：Stream Load 写入主键 / 唯一键行表 S1-L1 #222、`FILES()` JSON / NDJSON S1-L2 #233、Stream Load 编码校验与导入指标 S1-L4 #242、`FILES()` CSV 方言选项 S1-L3 #246、Stream Load `columns` 表达式与 `where` 过滤 S1-L5 #254。main 上已合入，尚未发布：S1-L6 #289（`e3d9901`，Secret 信封加密与 `FILES()` 读 S3）、S1-L7 #288（`050c0c1`，Kafka Routine Load；默认构建不含 Kafka 后端）、S1-L8 #290（`75e98c0`，`INSERT ... WITH LABEL` 与 `SHOW LOAD`）。Routine Load 的 Kafka 凭据尚未接入 Secret。Stream Load 两阶段提交待 Wei 决定（第九批 §10 W-1），所依赖的 #110 暂缓；gzip / zstd 解压库待 Wei 决定（W-3）。下文正文保留本文各版的原有表述。

---

## 0. 依据、版本与约定

### 0.1 依据

- **总体方案（权威）**：草案 **v5**：`docs/design/phase1-standalone-mvp.md`。文中「MVP §x」均指该 v5 的对应章节（章节编号相对 v2/v3 未变）。v5 以已合入的 main（`4a2d2bb`）为基准，合入 v3 及此后已确认的全部改动。
- **架构决策文档**：`docs/architecture/architecture-decisions.md`（下称架构决策文档）。总体方案依据是草案 v5，不是 `4a2d2bb` 上的 MVP v2。
- **存储设计 r3.15**【存储接口以它为准；现行版本】：`docs/design/storage-layer.md`（草案 **r3.15**）。S1–S12、提交流程、`data_epoch`、内存配置名、Routine Load 阶段与内存归属以 r3.15 对应章节为准（口径自 r3.7 起稳定）。r3.8 写入 HSAP 排期；r3.9 规定唯一索引根挂在 Snapshot 上、格式为自研 `PkIndexV0`；r3.10 将阶段 1 的 `UNIQUE KEY` 映射到同一套主键实现；r3.11 补充 TableSummary / `max_files_per_table` / `ADMIN COMPACT` 规则、`prepared_deadline`（A-10）、Unique 冲突 `ErrorKind::AlreadyExists` → MySQL 1062 / 23000，以及点查须读到本会话已提交行；r3.12 为 DEP-06 里程碑映射；r3.13 给 `TableHead` 加首字段 `format_version`、MetaStore 值不用可选字段（决策 A）；r3.14 补建表顺序（`TableFormat::create` / `initial_head_extras`）、`DataFileEntry.bucket_scheme_version`、`ScanRequest` 去掉 `snapshot` 与无主表前缀 GC。**导入提交接口与内存规则无变化。** 本文不再把 r3.3 / r3.4 / r3.7 / r3.8 / r3.9 / r3.10 / r3.11 / r3.12 / r3.13 当作现行版本。
- **分布式与元数据设计**（M1–M7 的依据）：`docs/design/metadata.md` §1.3–1.9、§2.9、§3.6–3.8、§7.3、§11.3。
- **参考**：`docs/glossary.md`（术语表，已确认、冻结）；`docs/test/benchmarks.md`；`dm-meta.proto`（只参考，不入库）。

### 0.2 历史对照：当时 main（v2，`4a2d2bb`）相对 r0 依据（`3cc2ba7`）的差异

本表记录 r0/r2 时期相对当时已合入 main（MVP v2）的修正，供追溯。**现行总体方案以草案 v5 为准**（§0.1）；表中「MVP §x」在 v5 中章节号未变。

| 文件 / 位置 | `3cc2ba7` | 当时 main `4a2d2bb`（v2） | 对本文的影响 |
| --- | --- | --- | --- |
| MVP §5.4 提交第 4 步 | 直接 CAS 表头 | **先确认 Snapshot 引用的数据文件和 Manifest 都还在**，再 CAS；缺了就放弃提交并报错 | §3.4：提交前核对失败 → 导入 `Fail`（不重试） |
| MVP §5.4 GC | 宽限期（1h）是主要保护 | **进行中事务的文件登记在 MetaStore，GC 跳过**；宽限期是第二道保护；**启动时检查宽限期大于导入超时和事务超时的上限，否则拒绝启动** | 存储 r3（S6）采纳的是：`oldest_active_start()`（仅 PREPARE）+ PREPARED 按引用加入可达集合 + 宽限期；启动检查吸收 main。见 §3.5 |
| MVP §5.4 本地后端 | rename | `PutMode::Create` 用 `hard_link` / `renameat2(RENAME_NOREPLACE)` | 导入不直接受影响 |
| MVP §7.2 Stream Load | 一次 Stream Load = 一次快照提交 | 另加：进行中导入在 MetaStore 记为活动事务；**导入超时必须小于 `storage.orphan_grace_period`，启动时检查** | §3.5 |
| MVP §7.3 配置 | — | **新增 `http.stream_load_max_timeout = "30m"`、`storage.txn_timeout = "30m"`**；`orphan_grace_period = "1h"` 注明须大于二者 | 项目经理决定 4 的“上限 30m”即此项；§3.5 |
| MVP §8、M0、M2 | TPC-H 查询文本入库待定（P4） | TPC-H/ClickBench 查询文本不入库，运行时获取；SSB 用 `ssb-dbgen` | §15 规模测试的数据来源按此 |
| MVP §10.1 | P1、P4、P8 在待决 | P1（object_store 0.13，opendal 阶段 3）、P4、P8（Flight SQL 阶段 4）**已定**；决策 4 范围：opensrv、openraft 可直接依赖 | D6、D10 出处改为 main §10.1 |
| 架构决策文档第 7 节 | `COPY INTO` / Stage “放在阶段 0 之后” | **“放在阶段 2”**；路线图阶段 2 加入 `COPY INTO` / Stage | 与项目经理决定 1 一致；r0 §1.2 的“PR 描述与正文不一致”已消解 |
| 架构决策文档“需要 Wei 决策的事项” | 标题 | 改为 **“已定决策”**，决策 4 写明 Wei 2026-11-13 确认的范围 | 出处名称更新 |
| 架构决策文档依赖表 | parquet 58.x、arrow-flight 58.x | Ferrolap 用 **parquet 59.x**（MVP 钉 59.3.2）、arrow-flight 59.x `flight-sql` | §7 arrow-csv 随 arrow 59.x；JSON 解码用 serde_json，不引入 arrow-json 直接依赖（§7.2，#144） |
| `NOTICE` | 当时 4 行（含一句设计参考说明，尚未包含第三方代码） | 当时该句已移到 `README.md`，正文只保留项目声明（这是 `4a2d2bb` 当时的内容，不代表此后 NOTICE 的行数） | §12.2：引入 librdkafka 等第三方代码时，须在 `NOTICE` / 第三方清单补声明 |
| `README.md`、`docs/README.md`、`LICENSE` | — | 仅 README 一句措辞；其余无差异 | 无 |

### 0.3 约定

- **【已定·项目经理 2026-11-13 决定】**：项目经理直接答复。**【已定·架构师 2026-11-13 意见 / 确认】**：架构师的意见或确认。**【已定·架构师 2026-11-13 拍板 / 项目经理转达】**：架构师已拍板，由项目经理转达（A-11）。**【已定·存储 r3.13】**：存储设计现行版本为 r3.15（带 r3.13 标记的结论在 r3.15 中仍然有效），存储接口以该文件为准，**不再标「待 r3」**，也不再把 r3.3 / r3.4 / r3.7 / r3.8 / r3.9 / r3.10 / r3.11 / r3.12 / r3.13 当现行版。**【已定·元数据 2026-11-13】**：分布式元数据设计中对 M1–M7 的书面答复。**【已定】**：来自总体方案草案 v5 / 架构决策文档。**【建议】**：本文判断。**【待与 X 对齐】**：资料未定。
- **超时与保留期不要混淆**：导入 / 事务超时上限是 **30 分钟**（`stream_load_max_timeout` / `txn_timeout`）；**3 天**只指 label 与带 label 的事务记录的保留期。
- 本文不改仓库、不写代码；接口只用于对齐。外部系统行为于 2026-11-13 查阅官方文档或源码，来源见第 17 节。

### 0.4 术语（按《术语表》统一）

| 本文用词 | 含义 / 说明 | r0 中被替换的写法 |
| --- | --- | --- |
| Snapshot → Manifest → Segment（数据文件） | Segment **只**指数据文件；文件清单称 Manifest | （r0 已一致） |
| **提交批次** | `MetaStore::write_batch` 的一次带 `Expect` 前置条件的批量写；**表头的比较并更新（CAS）发生在这次写入内部**，没有单独的 `compare_and_swap` | “CAS 表头指针”“表头 CAS”“`table_head` CAS” |
| 表头指针（`table_head`） | `MetaStore` 中唯一的可变表状态 | — |
| 元数据节点 / 计算节点 | Ferrolap 节点角色；不用 FE/BE | “FE→BE 重定向”“BE” |
| bucket（分桶） | 分布单位；Tablet 只是内部逻辑视图；Shard 不用 | — |
| 调度组（Scheduling Group） | 阶段 1；MVP 只有 `default` / `background` | “新增 `load` 调度组” |
| 服务端攒批 | 高频小写入在服务端合并；Group Commit 只在对照时出现 | “Group Commit 类” |
| Kafka 分区 / DataFusion 执行分区 | 与表的分区（MVP 只有默认分区）区分 | “分区”（未加限定） |
| 外部 Catalog、资源组（Resource Group，阶段 3）、计算组（Compute Group，阶段 3）、Processor 图 | 照术语表 | — |

---

## 目录

1. 范围、已定决策与里程碑
2. 总体结构与 crate 归属
3. 导入事务模型（label、状态机、提交）
4. 与存储引擎的写入 / 提交接口
5. Stream Load（HTTP）
6. INSERT INTO ... SELECT 与 FILES() 表函数
7. 格式支持：CSV / JSON / Parquet
8. 错误处理、strict_mode、过滤行与 max_filter_ratio
9. 对象存储批量导入（阶段 1）
10. COPY INTO 与 Stage（阶段 2）
11. Kafka Routine Load 与 exactly-once（阶段 1）
12. Kafka 客户端选型（Rust）
13. 外部表与 Iceberg（可选 M9）
14. 可观测性
15. 测试要点
16. 待决问题与对齐清单
17. 参考来源

---

## 1. 范围、已定决策与里程碑

### 1.1 已定决策（总体方案 v5 / 架构决策文档）

| # | 决策 | 出处 | 对导入的影响 |
| --- | --- | --- | --- |
| D1 | 存储接口对象存储优先：不可变文件 + 元数据快照，本地盘只是一种后端 | 架构决策文档决策 3；MVP §1、§5.1 | 导入只能“写新文件 + 提交新快照” |
| D2 | 提交 = 写不可变数据文件 → Manifest → Snapshot → 提交批次更新表头指针（提交点）；不依赖 rename；main 在提交点前加“引用文件仍在”的核对 | MVP §5.1、§5.4 | 导入的可见点就是提交批次；label、事务状态、将来的来源进度必须在同一批次 |
| D3 | MySQL 协议优先；协议层可插拔 | 架构决策文档决策 1；MVP Q1 | 导入 SQL 经 `QueryBackend` 进入；`LOAD DATA LOCAL INFILE` 不支持（MVP §6.3） |
| D4 | Iceberg 只读为可选 M9 | MVP §9 M9、Q8 | 外部表导入只在 M9 后 |
| D5 | MVP / 阶段 0 表模型只有明细模型（Duplicate），写入为追加。不支持通用 `UPDATE` / `DELETE` / `INSERT OVERWRITE`，也**不必另发明**导入侧 HTTP UPSERT/DELETE API。**HSAP 为必做**（存储 r3.8 起，现行 r3.15；总体方案 v5）：阶段 0 只定接口与测试替身；对 Unique/PK 表的 Stream Load / INSERT / FILES 写入必须报 `Unsupported`，不得静默当 Duplicate。阶段 1 这些通道写入 Unique/PK 表走与 SQL 相同的**全行按键 UPSERT**（冲突为 `ErrorKind::AlreadyExists`，映射 MySQL **1062 / 23000**，须与表/库已存在区分）。阶段 1 另交付行存 + Unique/PK + 点查；按完整键的 SQL `UPDATE` / `DELETE` 已由查询引擎定稿。阶段 2 混存 | 总体方案 v5 §2.1、§5.6、§7.1；查询引擎定稿；存储 r3.15；项目经理要求写入 | 见 D13、§5.1、§6.1、§6.2 |
| D6 | 存储访问库 object_store 0.13（opendal 阶段 3） | MVP §10.1 P1；架构决策文档“项目经理补充决定”1 | `FILES()`、将来 Stage 都经 `Arc<dyn ObjectStore>` |
| D7 | HTTP 框架 axum | 架构决策文档补充决定 4；MVP §4.2 | Stream Load 在 `ferrolap-http` |
| D8 | 单机 `MetaStore` = redb，只存 catalog、表头指针、ID、label、事务记录 | MVP §5.5、Q4 | 阶段 1 换 openraft |
| D9 | `max_files_per_table`（默认 10,000）超限拒绝写入；服务端攒批在阶段 1 | MVP §5.4、P9 | 高频小批 Stream Load 可能得到 `ResourceExhausted` |
| D10 | Arrow Flight SQL 在阶段 4 | MVP §10.1 P8 | 不是 MVP 导入通道 |
| D11 | `stream_load_max_timeout = 30m`、`txn_timeout = 30m`；启动时检查 **宽限期须大于超时上限 + 5min，否则拒绝启动** | 总体方案 v5 §7.2、§7.3；存储 r3.15 §5.8 | §3.5 |
| D12 | `COPY INTO` / Stage 在阶段 2 | 架构决策文档第 7 节与路线图；总体方案 v5；术语表 §2.5 | §10 |
| D13 | Unique/PK 表的导入通道：**不必另发明 HTTP API**。阶段 0 对 Unique/PK 表的 Stream Load / INSERT / FILES 写入必须报 `Unsupported`；阶段 1 走同一套全行按键 UPSERT，键冲突 1062 / 23000 | 项目经理要求按架构师建议写入（查询引擎已定稿按完整键的 SQL UPSERT / UPDATE / DELETE；存储 r3.15 对齐错误码） | §5.1、§6.1、§6.2 |

### 1.2 项目经理 2026-11-13 决定（由 r0 待决清单 P-1~P-8 移入）

| # | 决定（项目经理 2026-11-13 决定） | 原待决项 | 本文落点 |
| --- | --- | --- | --- |
| PM-1 | **`COPY INTO` / Stage 放阶段 2**（`ce8718c` 的 PR 描述已被后续提交取代）。**对象存储批量导入（`FILES()` 读 S3 + `INSERT ... SELECT`）放阶段 1** | P-1、P-2（阶段部分） | §9、§10、I5、I7 |
| PM-2 | **Stream Load 两阶段提交放阶段 1**（面向 Flink/Spark connector）；**MVP 不实现，但预留接口** | P-3 | §3.2、§4.2、§5.6、I3、I5 |
| PM-3 | **MVP 增加 `read_json_by_line` 与 `enclose`/`escape`；ErrorURL 做最小版（返回前 N 条错误行）** | P-4 | §5.2、§7、§8.5、I2、I3 |
| PM-4 | **导入超时默认 10m；上限取 `stream_load_max_timeout`（30m，MVP §7.3）；请求头超过上限时按上限截断，并在响应中返回警告** | P-7 | §3.5、§5.3 |
| PM-5 | **支持 `strict_mode`，默认 false；支持 `max_filter_ratio`** | P-6 | §5.2、§8.2、§8.3 |
| PM-6 | **接受 rdkafka 的 C 依赖，但放在可选 feature 后面，默认构建不引入；阶段 1 前用 PoC 定默认实现。`ferrolap-load` 独立成 crate** | P-8；r0 A1、A4 | §2.2、§12.3 |

### 1.3 架构师 2026-11-13 意见（由 r0 待决清单移入）

> **【已定·架构师 2026-11-13 确认】** 编号对照已按内容确认：他的 A1 = 本文 A3（调度/准入/内存），A2 = A5（表达式求值），A3 = A6（凭证），A4 = A7（多表原子导入），A5 = S1（`CommitExtras`）。**之后双方按本文（导入设计）编号说话。**

| # | 意见（架构师 2026-11-13 意见） | 本文落点 |
| --- | --- | --- |
| AR-1 调度、准入、内存 | Stream Load / INSERT 走 `default` 调度组（用户同步等待）；Compaction、Manifest 合并、GC 走 `background`；Routine Load 默认 `background`。与查询共用准入控制器，导入另设并发上限 `max_concurrent_loads`，**超限直接返回 `ResourceExhausted`，不排队**。内存共用 DataFusion 全局 `MemoryPool`，每个导入有 `load_mem_limit`，全部导入合计不超过总内存的一定比例（建议默认 30%）；内存不够时**提前刷出一个 Segment，不做 spill**。阶段 3 资源组用 Classifier 按作业类型分配，现在接口保留 `job_kind` 字段。与存储 r3 S4 的内存配置并存，三层关系与冲突见 §4.5 | §5.5、§4.5 |
| AR-2 表达式求值 | 复用 DataFusion：`columns` 的 `c=expr` 和 `where` 用 `ferrolap-sql`（MySQL 方言）解析，转成 DataFusion `Expr`，再编译为 `PhysicalExpr`，在 `RecordBatch` 上做投影和过滤；**必须与查询共用同一个函数注册表和类型转换规则，不自写求值器**。`ferrolap-load` 可以依赖 datafusion。strict_mode=false 时类型转换失败按 §8.2 处理 | §2.2、§5.2、§7.4、§8.2 |
| AR-3 凭证 | 凭证作为 catalog 中的 **Secret** 对象存入 `MetaStore`，信封加密：每个 Secret 用 AES-256-GCM 加密，主密钥经 `[security] master_key_file` 或环境变量提供，后续可接 KMS；`SHOW` 和日志一律脱敏；证书存成 Secret 或只引用本地路径；优先支持不落盘方式（AWS 默认凭证链、IAM role）。**MVP 只写设计、预留接口，阶段 1 做 `FILES()` 读 S3 时落地** | §9.3、§10.1、§11.6 |
| AR-4 多表原子导入 | 进路线图，**阶段 2，可选**。单机上用一个带 `Expect` 的提交批次同时更新多个表头；集群上取决于 openraft 状态机是否支持多 key 条件写。**MVP 只支持单表提交，但 `PendingCommit` 不要假设单表** | §3.7、§4.2、S13 |
| AR-5 提交批次形式 | 沿用带 `Expect` 的批量写，**附带写入放进同一原子批次，不另开提交接口**。存储 r3 以类型化的 `CommitExtras{expects, writes}` 作为调用方入口，由 Committer 并入同一个 `write_batch`（M3 的 redb 实现使用同一写事务），与本意见一致（S1 已退结）。键空间见 §4.6（M2 已定） | §4.1、§4.2、§4.6 |

### 1.4 导入能力的阶段划分（r2）

| 能力 | 阶段 | 出处 |
| --- | --- | --- |
| `INSERT INTO ... VALUES / SELECT` | **MVP**（M2 内存 → M4 列存） | MVP §2.1、§7.1 |
| HTTP Stream Load（CSV/JSON，常用 header 子集；含 `read_json_by_line`、`enclose`/`escape`、`strict_mode`、最小版 ErrorURL；**不做 Parquet**） | **MVP**（M6） | MVP §7.2；PM-3、PM-5、P-5 |
| `INSERT ... SELECT * FROM FILES(...)`（只读本地白名单路径；格式为 Parquet / CSV / JSON/NDJSON） | **MVP**（M6） | MVP §7.1；术语表 §2.5；P-5 |
| Stream Load 两阶段提交 | **阶段 1**；MVP 预留接口 | PM-2 |
| 对象存储批量导入：`FILES()` 读 S3 + `INSERT ... SELECT` | **阶段 1** | PM-1 |
| Routine Load（Kafka） | **阶段 1** | 架构决策文档路线图与项目经理默认范围。架构师曾建议改为阶段 2，**现已收回**，保持阶段 1（与 FILES 读 S3、Stream Load 2PC 一起） |
| 服务端攒批（小请求合并，不是异步作业 API） | **阶段 1** | MVP §2.2、P9；P-2 明确这不是 Broker Load / 异步作业 |
| `COPY INTO` / Stage | **阶段 2** | PM-1；架构决策文档第 7 节（main） |
| 多表原子导入 | **阶段 2，可选** | AR-4 |
| Iceberg 只读外部 Catalog（从湖全量导入复用 INSERT） | **可选 M9** | MVP §9 M9。**增量导入不进阶段 0/1/2 必达范围**，随 M9 之后再评估（P-12） |

阶段 1 **不另做**异步批量作业，也不做 Broker Load 式作业队列（P-2）；对象存储批量导入就是同步的 `INSERT ... SELECT FROM FILES()`（PM-1）。

### 1.5 MVP 中与导入直接相关的验收（总体方案 v5）

- **M6**：`ferrolap-http`（health、metrics、Stream Load、`_compact`）；`FILES()`。验收：curl 示例可用；label 重复返回 `Label Already Exists`；导入 10GB CSV 时 RSS 不随文件线性增长；可导入 TPC-H 派生 SF10；开启 Compaction 后连续 1 万次单行 Stream Load 不触发 `max_files_per_table`（MVP §9）。
- **测试**：“Stream Load：curl + 集成测试，CSV/JSON、label 去重、过滤率、大文件流式，每个 PR”（MVP §8.1）。
- **依赖**：M6 依赖 M4，M4 依赖 M3（带 `Expect` 的提交批次、label、事务记录；总体方案 v5）。
- 基准方案草案中的 M6 导入性能门槛仍是「提议、待确认」，**【已定·项目经理 2026-11-13 决定】** 先不采纳为已定指标。由性能基准工程师稍后给建议，未经项目经理确认前**不写成已定数字**（P-9）。

### 1.6 导入里程碑 I0~I7（r2 调整）

| 里程碑 | 交付物 | 验收 | 对应 |
| --- | --- | --- | --- |
| **I0 事务骨架** | 调用 `TxnManager`（trait 在 `ferrolap-catalog`，由元数据工程师负责，P-13 已由项目经理直接确认）：`begin` 预占 label、`commit_extras`、`abort`、`recover_on_startup`（只清 PREPARE）、`reap_expired`；2PC 预留 PREPARED 状态和 `prepare(&TxnHandle)` 占位方法（默认返回 `Unsupported`，PM-2 / S5） | 内存 `MetaStore` 上：“VISIBLE ⇔ 数据可见”；同 label 并发在 begin 即只成功一次；ABORTED 的 label 可复用；启动后 PREPARE 被清理、PREPARED 保留 | M1~M3 |
| **I1 INSERT 事务化** | INSERT `DataSink` 走 `TxnManager`（O10） | INSERT 原子可见；失败语句不留可见数据 | M2 / M4 |
| **I2 解码与转换层** | CSV（含 `enclose`/`escape`）/ JSON（含 `strip_outer_array`、`read_json_by_line`）流式解码；**MVP 只做列名映射**（P-11）；与查询共用的类型转换（AR-2）；`strict_mode`（默认 false）与 `max_filter_ratio`（中途超限提前失败，U3）；错误行收集（前 N 条） | 解码器单元 / 模糊测试；strict_mode 两种取值的转换矩阵测试（§8.2） | M4 前后，可与 M5 并行 |
| **I3 Stream Load** | `PUT /api/{db}/{table}/_stream_load`、Basic 认证、header 子集（CSV/JSON，**不做 Parquet**，P-5）、`Expect: 100-continue`、流式请求体、兼容响应；超时默认 10m、上限 30m 截断 + 警告（PM-4；警告用 `Message` 追加并加 `Warnings`，U9）；未知 header 忽略并警告（U2）；`max_concurrent_loads`（A-11，§5.5）；内存配额见 §4.5；**最小版 ErrorURL**（PM-3）；`/api/transaction/*` 与 `two_phase_commit` 路由预留（返回 `Unsupported`） | MVP M6 Stream Load 全部条目；超时截断与警告；并发超限返回 `ResourceExhausted` | **M6** |
| **I4 FILES()（本地）** | 本地 Parquet / CSV / JSON（含 NDJSON，与 Stream Load 共用解码，含 `read_json_by_line`）表函数、白名单、路径规范化、schema 推断（P-5） | `INSERT ... SELECT * FROM FILES(...)` 导入 TPC-H 派生 SF10 | **M6** |
| **I5 阶段 1：对象存储批量导入 + 2PC + 表达式** | 同步 `FILES()` 读 S3 + `INSERT ... SELECT`（不另做异步作业 / Broker Load，P-2）；Secret 落地（AR-3）；Stream Load 两阶段提交以 `/api/transaction/*` 事务接口为准（P-10）；`columns` 表达式与 `where`（P-11）；`INSERT ... WITH LABEL`（U7） | §9.5；§5.6、§5.7 验收 | **阶段 1** |
| **I6 阶段 1：Routine Load** | Kafka 持续导入，offset 与数据同批提交（exactly-once）；一次提交建议最多约 490 个 Kafka 分区（M6）；Kafka 客户端在可选 feature 后（PM-6）；内存计入用户导入 30%（§4.5） | §11.7 | **阶段 1** |
| **I7 阶段 2：COPY INTO / Stage** | Stage 对象、`COPY INTO`、已加载文件去重；单事务建议 ≤ 400 个文件（M6） | §10.5 | **阶段 2** |

说明：r0 的 I7（外部表导入）不再单列——M9 落地后，从湖导入复用 I1 的 INSERT 路径（§13）；多表原子导入（阶段 2，可选）也不单列。

### 1.7 架构师 2026-11-13 确认（由待决清单移入）

| # | 结论 | 标注 | 本文落点 |
| --- | --- | --- | --- |
| AC-1（原 A-9） | 两项 30m 超时、启动时检查宽限期须大于超时上限 + 5min 否则拒绝启动、提交前核对引用文件仍在：已写入总体方案草案 v5 | 架构师 2026-11-13 确认；现以 v5 为准 | §0.1、§3.5 |
| AC-2 | 编号对照按内容确认（见 §1.3）；之后按导入文档编号说话 | 架构师 2026-11-13 确认 | §1.3 |
| AC-3 | S1 / `CommitExtras` 形式同意，已写入总体方案草案 v5 | 架构师 2026-11-13 确认；现以 v5 为准 | §4.1、§4.4 S1 |
| AC-4 | label 在 begin 时预占；提交时 `Expect(labels[db,label]==txn)` 和 `Expect(txns[txn]==PREPARE)`；已写入总体方案草案 v5（不再使用「`Expect(label 不存在)`」） | 架构师 2026-11-13 确认；现以 v5 为准 | §3.3、§4.3 |
| AC-5 | `TxnManager` 放在 `ferrolap-catalog`，由分布式元数据工程师负责。归属已定 | **项目经理 2026-11-13 确认**（直接答复，P-13） | §2.2、§4.2 |
| AC-6 | `VARCHAR(n)` **按字符计长**，utf8mb4 下最多占用 4n 字节。检查函数放在 `ferrolap-types`，sql / storage / load 共用 | 架构师 2026-11-13 确认 | §7.4、§4.4 S3、U5 |
| AC-7 | 内存配置名与语义见 §4.5。用户导入合计 30%（含 Routine Load）、维护 15%、非查询硬顶 40%；已与存储 **r3.15** 对齐 | 架构师 2026-11-13 确认 | §4.5 |
| AC-8 | 允许 `ferrolap-load` 依赖 datafusion，**禁止** `ferrolap-load` 依赖 `ferrolap-query`（CI 加一条检查），避免环。允许 `ferrolap-query` 依赖 `ferrolap-load`。表达式求值不经 query 转一圈：由调用方注入和查询同一份 `FunctionRegistry` / `SessionState`，load 自己把 `c=expr` 和 `where` 编成 `PhysicalExpr` | 架构师 2026-11-13 确认 | §2.2、§5.7 |
| AC-9 | **TRUNCATE 与进行中导入冲突时，导入提交必须失败**，不能 rebase 写回空表。检测靠 `TableHead.data_epoch`。存储 r3.2 起（含 r3.15）已按此更正（P-c），**两边已对齐** | 架构师 2026-11-13 确认；存储 r3.15 | §4.3、§4.4 S10 |
| AC-10 | 2PC / PREPARED 放在阶段 1，MVP 只预留接口 | 架构师 2026-11-13 确认（与项目经理原决定 PM-2 一致） | §5.6 |
| AC-11 | 维护任务单独预算：`maintenance_memory_limit=15%`、`non_query_memory_limit=40%`；紧张时维护先让路，不把前台导入打成 `ResourceExhausted` | 架构师 2026-11-13 确认；存储 r3.15 | §4.5 |
| AC-12 | Routine Load 算进用户导入 30%，不算维护 15%，不另开档；30% 内同步导入优先，紧张时 Routine Load 先让路 | 架构师 2026-11-13 确认 | §4.5、§11.3 |

### 1.8 元数据工程师 2026-11-13（M1–M7 已定）

M1–M7 的结论与接入侧值格式、`TxnRecord.ext` 草案见 **§4.6**。归属与接口：`TxnManager` 在 `ferrolap-catalog`（P-13 已由项目经理直接确认，与 AC-5 一致）。

### 1.9 项目经理 2026-11-13 23:20 确认（由 §16.4 待决移入）及 A-11

以下 P-13、P-2、P-5、P-9～P-12、U1、U2、U3、U7、U9、A-10 均为项目经理**直接答复**，标注 **【已定·项目经理 2026-11-13 决定 / 确认】**，不再写「待复核」。A-11 为 **【已定·架构师 2026-11-13 拍板 / 项目经理转达】**。

| # | 决定 | 本文落点 |
| --- | --- | --- |
| P-13 | **`TxnManager` 放在 `ferrolap-catalog`，由分布式元数据工程师负责。** 项目经理直接确认 | §2.2、§4.2、§4.6.4 |
| P-2 | 阶段 1 **不另做**异步批量作业，也不做 Broker Load 式作业队列。对象存储批量导入就是同步的 `INSERT ... SELECT FROM FILES()`。已定的「服务端攒批」（小请求合并）仍在阶段 1，但那不是异步作业 API | §1.4、§9、I5 |
| P-5 | `FILES()` 从 **MVP 起**支持 JSON/NDJSON（与 Stream Load 共用解码，含 `read_json_by_line`）。**Stream Load 不做 Parquet**；Parquet 只走 `FILES()` | §5.2、§6.2、§7、I3、I4 |
| P-9 | 基准方案中的 M6 导入性能门槛**先不采纳为已定指标**。由性能基准工程师稍后给建议，未经项目经理确认前文档里继续标「提议、待确认」，不写成已定数字 | §1.5、§17 |
| P-10 / A-10 | 阶段 1 以**事务接口**为准（`/api/transaction/{begin,load,prepare,commit,rollback}`）。`two_phase_commit` header 及随后的提交/中止，若能做成同一套 `TxnManager` 上的薄封装，也在阶段 1 一起做；若工作量明显变大，先把事务接口做完并报告项目经理再排 header 形式。**`prepared_deadline`**：默认为 `prepare` 时刻加上该事务剩余的 `txn_timeout`，且不超过从 `begin` 起算的 `stream_load_max_timeout`（30m）。超时的 PREPARED 由 `reap_expired` 回滚；启动宽限期仍须大于该上限 + 5min，否则拒绝启动 | §3.5、§5.6、I5 |
| P-11 | **MVP 只做列名映射**；`columns` 表达式与 `where` **放阶段 1**。实现路径仍按架构师已定方案（DataFusion `Expr`，不自写求值器） | §5.2、§5.7、I2、I5 |
| P-12 | Iceberg **增量导入**不进阶段 0/1/2 必达范围，随可选 M9 之后再评估 | §1.4、§13 |
| U1 | 自动生成的 label 用 **`ferrolap_` + UUIDv7** | §3.3 |
| U2 | 未知 header **忽略并警告**，不要严格报错。上表「不支持」的语义性 header 仍须报错，不能静默忽略 | §5.2 |
| U3 | 过滤率中途超限就**提前失败** | §8.3 |
| U7 | `INSERT ... WITH LABEL` **不进 MVP**，阶段 1 再加 | §6.1、I5 |
| U9 | 警告用 `Message` 追加，并加扩展字段 `Warnings` | §5.3 |
| A-11 | `max_concurrent_loads` 放在 `[server]`，默认 16（初始值，待压测），只计入同步用户导入（Stream Load、INSERT、以后同步 COPY）。`INSERT ... SELECT` / `INSERT ... FILES()` 同时占用一个查询名额和一个导入名额；`INSERT ... VALUES` 只占导入名额。Routine Load 不计入该上限，走 `background` 调度组，另受 `[server] max_concurrent_background_loads`（默认 4，初始值待压测）限制。超出仍返回 `ResourceExhausted`，不排队。阶段 1 没有单独的异步批量作业 API，因此也不占这个上限 | §5.5、§6.1、§11.3 |

U4、U5（DECIMAL 余项）、U6、U10 仍待实现或与 SQL / 产品对齐，见 §16.6。

---

## 2. 总体结构与 crate 归属

### 2.1 数据流

```text
            ┌──────────── MySQL 协议（INSERT / FILES() / 阶段 2 COPY INTO / 阶段 1 CREATE ROUTINE LOAD）
            │
 客户端 ────┼──────────── HTTP :8030  PUT /api/{db}/{table}/_stream_load（axum）
            │
 Kafka ─────┘（阶段 1，后台任务拉取，background 调度组）
                   │
                   ▼
   ┌────────────────────────────────────────────────────┐
   │ 导入层 ferrolap-load（解码 → 列映射/表达式 → 类型转换 → 过滤计数）│  ← 本文负责
   │   CSV 解码器（arrow-csv，arrow 59.x）/ JSON 解码器（serde_json）│
   │   表达式与类型转换：DataFusion PhysicalExpr（与查询共用注册表）│
   │   LoadTxn：label、状态、统计、超时、取消、内存配额        │
   └───────────────┬────────────────────────────────────┘
                   │ RecordBatch（已是目标表 schema）
                   ▼
   TableHandle::writer(txn, opts) → TableWriter.write()* → finish() → PendingCommit   ← 存储引擎
                   │
                   ▼
   Committer::commit(table, pending, TxnManager.commit_extras(&h) ⊕ 来源进度) → Snapshot v+1 + 提交批次：
     Expect(表头) + Put(表头 v+1) + Expect(txns[txn]==PREPARE) + Expect(labels[db,label]==txn) + Put(txn=VISIBLE) [+ 来源进度]
                   │
                   ▼
              可见；返回响应
```

### 2.2 crate 归属

MVP §3.2 已有：`ferrolap-http`（health 与 metrics 已由 `ferrolapd` 提供；Stream Load 尚未提供，本轮不注册该路由）；`ferrolap-query`（INSERT `DataSink`、`FILES()`）；`ferrolap-session`（会话、`QueryEngine`、后台任务框架）。

- **【已定·项目经理 2026-11-13 决定】`ferrolap-load` 独立成 crate**：导入执行（解码、列映射与类型转换、错误行收集、统计、Stream Load / FILES / Routine Load 调度、COPY INTO 执行器）。
- **【已定·项目经理 2026-11-13 确认】+【已定·元数据 2026-11-13】**：`TxnManager` trait、`TxnRecord` 与 txn/label 键编码放在 **`ferrolap-catalog`**，由分布式元数据工程师负责（P-13，项目经理直接确认）。`ferrolap-load` **调用**它，不拥有其定义。外部 crate 使用根级重导出，例如 `use ferrolap_catalog::{BeginTxn, TxnConflict, TxnManager};`。
- **【已定·架构师 2026-11-13 确认】依赖方向**：允许 `ferrolap-load` 依赖 datafusion；**禁止** `ferrolap-load` 依赖 `ferrolap-query`（CI 加一条检查），避免环。允许 `ferrolap-query` 依赖 `ferrolap-load`（例如 INSERT）。表达式求值不经 query 转一圈：由调用方注入和查询同一份 `FunctionRegistry` / `SessionState`，load 自己把 `c=expr` 和 `where` 编成 `PhysicalExpr`。总体方案 v5 已按此改写依赖方向（不再要求只有 query 与 storage-columnar 直接接触 DataFusion）。依赖方向图与 CI 第 3 步加入 `ferrolap-load`、`ferrolap-load-kafka`。
- `ferrolap-http` 只做 HTTP 适配，调用 `ferrolap-load`。
- `ferrolap-query` 的 INSERT `DataSink` / `FILES()` 调用 `ferrolap-load` 的事务路径（`TxnManager` 在 catalog），不直接调用 `Committer`。
- **Kafka 客户端**（阶段 1 落地）：独立 crate `ferrolap-load-kafka`，经 cargo feature 引入，默认构建不包含（PM-6，§12.3）。

---

## 3. 导入事务模型（label、状态机、提交）

### 3.1 概念

| 概念 | 含义 | 存放 |
| --- | --- | --- |
| **TxnId** | 单调递增，由 `MetaStore::next_id` 分配 | redb `id_alloc` |
| **Label** | 用户指定或自动生成的导入名，**数据库内**唯一；同一 label 只能成功提交一次。**begin 时预占**（存储 r3 / S2） | redb `labels` |
| **事务记录** | `TxnRecord` 是 catalog 内部线格式（元数据 §3.6.2）；`TxnManager::get` / `by_label` 返回 `Result<Option<TxnInfo>>`。GC 用 `oldest_active_start()` 读取开始时间下界（存储 §3.6.3、§5.8） | redb `txns` |
| **来源进度**（阶段 1+） | Routine Load：`(job_id, Kafka 分区) → next_offset`；COPY INTO（阶段 2）：已加载文件清单 | redb，与表头同一提交批次 |

label 作用域：按数据库唯一【建议】。保留期“3 天”【已定，MVP §7.2】。

### 3.2 状态机

```text
               begin()                         提交批次成功
   (none) ───────────► PREPARE ─────────────────────────────► VISIBLE ── 保留期到期 ──► (删除)
                          │  │
                          │  │ 阶段 1：2PC prepare（MVP 只预留）
                          │  └──────► PREPARED ── commit ──► VISIBLE
                          │              │
                          │ 失败/超时/取消/重启清理 │ rollback / 超时
                          ▼              ▼
                       ABORTED ◄──────────
```

- `PREPARE`：已分配 TxnId，事务记录已写入 `txns`；导入类已预占 label，正在接收/写入数据。
- `VISIBLE`：提交批次成功，数据可见（单机没有 COMMITTED→VISIBLE 两步，`Publish Timeout` 不会出现）。
- `ABORTED`：失败、超时、取消、重启清理；label 可再次使用。
- `PREPARED`：**阶段 1 的 Stream Load 两阶段提交**（PM-2）。存储 r3：`PendingCommit` 已序列化进事务记录；**启动时不清理**，重启后仍可提交或回滚；GC 按引用保护，不计入 `oldest_active_start()`（S5、S6）。**MVP 预留**：状态枚举和 `prepare(&TxnHandle)` 占位方法。该方法默认返回 `Unsupported`，排除在 M1 接口冻结范围之外。阶段 1 改为 `prepare(h, pending)`，并计划加入 `commit_prepared` 和 `rollback`。

### 3.3 label 幂等语义（r3：begin 时预占）

**【已定·存储 r3 / 2026-11-13】** label 在 `TxnManager::begin` 时预占，与写 `txns[txn] = PREPARE` 在同一个 `write_batch` 中：`Expect(labels[db,label] 不存在或指向 ABORTED 事务)` + `Put(labels[db,label] = txn)`。提交时检查 `Expect(labels[db,label] == txn)` 和 `Expect(txns[txn] == PREPARE)`，并把 txn 改为 `VISIBLE`（r3 §3.6.3、§5.5）。这与较早草稿曾写的 `Expect(label 不存在)` + 提交时才 `Put(label)` 不同；本文 r2 曾按当时草稿改过，**现以总体方案 v5、存储 r3.15 与元数据 M1 为准**（begin 预占；已写入 v5）。键名为 `x/lbl/{db}/{label}`、`x/txn/{id}`（§4.6）。

同 label 的并发请求在 begin 就会被拒绝（`AlreadyExists(Label { db, label, existing_txn, existing_state })`，`retryable=false`），不必等到提交，也不依赖导入层的内存映射。

| 情形 | 行为 | 响应 |
| --- | --- | --- |
| label 不存在，或指向已 ABORTED 的事务 | begin 预占 `labels[db,label] = txn`，写 `txns[txn] = PREPARE`，开始导入 | 正常 |
| label 存在且对应事务为 PREPARE | begin 拒绝 | `Label Already Exists`，`ExistingJobStatus = "RUNNING"` |
| label 存在且对应事务为 PREPARED（阶段 1） | begin 拒绝 | `Label Already Exists`，`ExistingJobStatus` 的文案【建议】为 `"PREPARED"` |
| label 存在且对应事务为 VISIBLE | begin 拒绝 | `Label Already Exists`，`ExistingJobStatus = "FINISHED"` |
| 提交时 label 条件失败 | 先调用 `classify_conflict(&h, &key, actual.as_ref())`，按 §4.6.1 处理。`LabelTaken` 不重读事务 | 重放成功、`Label Already Exists`（**省略** `ExistingJobStatus`，#111）或 `Fail` |
| 未指定 label | 自动生成，格式为 **`ferrolap_` + UUIDv7**（U1，**【已定·项目经理 2026-11-13 决定】**）；同样预占并写入 `labels`，便于 `SHOW LOAD` | `Label` 返回生成值 |

- **响应丢失后重试**：提交批次已生效但响应没送达时，客户端用同一 label 重试，begin 发现该 label 已指向 VISIBLE 事务，得到 `Label Already Exists` + `FINISHED`，从而知道已导入。前提是 label 与表头在同一个提交批次中把 txn 改为 VISIBLE。
- **冲突重试用尽（S8）**：`commit` 消费 `PendingCommit` 后返回 `Conflict`，导入层必须 `abort`（txn → ABORTED；label 指向 ABORTED 事务，可被复用），响应 `Fail`。客户端用**同一个 label** 重试会走 begin 的“指向 ABORTED 则可复用”路径，分配新 TxnId。
- **2PC（阶段 1）**：label 从 begin 起一直由本 txn 占用，经过 PREPARE → PREPARED → VISIBLE，不再需要 r2 设想的 Reserved 状态。`prepare` 把 txn 改为 PREPARED（`PendingCommit` 序列化进事务记录）；`commit_prepared` 的 `commit_extras` 改为 `Expect(txns[txn] == PREPARED 字节)`（r3 §5.8）。

### 3.4 提交流程（导入层视角）

见 §4.3（已按存储 r3 §5.5 重写）。要点：

1. `begin` 预占 label、写入 PREPARE；
2. `writer` 为 async，打开时预检文件数；同一 txn 可开多个 writer，`finish` 后合并为 `Append{manifests}`；
3. 提交用 `Committer.commit(table, pending, TxnManager.commit_extras(&h) ⊕ 来源进度)`；
4. coordinator 在新提交成功后调用 `on_committed`；txn/label 条件失败时先按 §4.6.1 分类，`AlreadyVisible` 视为重放成功，其余失败执行 `abort`。

### 3.5 超时、取消与 GC

- **【已定·项目经理 2026-11-13 决定】** `timeout` header 默认 **10m**；上限 **`http.stream_load_max_timeout` = 30m**；请求头超过上限时按上限截断，并在响应中返回警告（§5.3）。**超时上限是 30 分钟，不是 3 天**；3 天只指 label 保留期（§4.6.4）。【建议】`timeout ≤ 0` 或无法解析时返回 `Fail`。
- **按事务种类的超时（存储 r3.15 §5.8）**：INSERT / `FILES()` 用 `query.query_timeout`（默认 300s），上限 `storage.txn_timeout`（30m）；Stream Load 用 header / 默认 10m，上限 30m；Compaction / Manifest 合并用 `storage.txn_timeout`。
- **启动检查【已定】**：`orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin`（余量初始 5min），不满足则拒绝启动。
- **GC 保护【已定·存储 r3 / 2026-11-13，S6】**：GC 调用 `TxnManager::oldest_active_start()`（`txns` 中 **PREPARE** 的最小 `created_at`），创建时间晚于该时刻的文件一律不删。**PREPARED 不计入该时间点**，改为经 `prepared_manifests()` 把其 Manifest 及数据文件并入可达集合，避免长时间 prepare 拖住整表 GC。文件年龄以 UUIDv7 文件名时间戳为准（本地时钟），加 `gc_clock_skew_margin`。这取代了本文 r2 中“main 的文件登记 vs v3/r2 的最早开始时间”两种机制并列的待决表述。
- `TxnManager::reap_expired` 每 60s（初始值）在 `background` 调度组运行，把超过 `deadline` 的 PREPARE 置为 ABORTED。提交批次带 `Expect(txns[txn] == PREPARE)`，被回收的事务即使稍后走到提交也只会得到 `PreconditionFailed`。`TableWriter` 在每次 `write` / `finish` 时检查 `WriteOptions.deadline`。
- HTTP 客户端断开：请求体流出错 → 取消导入 → abort。
- **2PC 的 prepare 窗口【已定·项目经理 2026-11-13 决定】（P-10，同时结掉 A-10）**：`prepared_deadline` 默认为 `prepare` 时刻加上该事务剩余的 `txn_timeout`，且不超过从 `begin` 起算的 `stream_load_max_timeout`（30m）。超时的 PREPARED 由 `reap_expired` 回滚。启动宽限期仍须大于该上限 + 5min，否则拒绝启动。PREPARED 按引用保护、不拖住 `oldest_active_start`，因此该窗口不再迫使再调大 `orphan_grace_period`。

### 3.6 启动恢复

**【已定·存储 r3 / 2026-11-13，S5】** 由 `TxnManager::recover_on_startup()` 执行（r3 §5.6、§5.8）：

1. 所有 **PREPARE** 事务置为 ABORTED（reason = `"server restarted"`）；它们占用的 label 因指向 ABORTED 而可被复用。
2. **PREPARED**（2PC）事务**保留**，重启后仍可 `commit_prepared` 或 rollback。MVP 阶段 0 不实现 2PC，此分支为空。
3. 被中止事务写出的文件未被 Snapshot 引用，由 GC 回收。
4. 启动时同时检查 `orphan_grace_period` 与各超时上限的关系，不满足拒绝启动。

归属：方法在 `TxnManager` 上；trait 放在 `ferrolap-catalog`，由元数据工程师负责（**【已定·项目经理 2026-11-13 确认】**，P-13；**【已定·元数据 2026-11-13】**）。

### 3.7 并发与多表

- 同一张表的多个导入可以并行写文件；发布由表头 CAS 仲裁，列存 Committer 遇到表头冲突时按 `commit_max_retries` 重试（存储 §5.5）。明细模型追加不冲突。
- **【已定·架构师 2026-11-13 意见】多表原子导入进路线图，阶段 2，可选**。`BeginTxn.tables` 已是 `Vec<TableId>`；r3 的 `Committer::commit` 仍是单表签名（§4.1）。MVP 只做单表提交。

## 4. 与存储引擎的写入 / 提交接口（已对齐，存储 r3.15）

> 基线：存储层详细设计 **r3.15**（`docs/design/storage-layer.md`）§3.4、§3.6、§5.5–§5.9、§6.1–§6.3。本节是已对齐结论（导入提交接口与内存规则自 r3.7 起稳定；r3.8～r3.15 的 HSAP / 索引根 / UNIQUE KEY 映射与 Unique 冲突码不改变本节调用约定）。内存与 Routine Load 口径见 §4.5；与元数据的键和组装见 §4.6。行存共用现有 `Committer` + `TxnManager`，不另起事务栈。Unique/PK 导入通道口径见 D5 / D13：不必另发明 HTTP API；阶段 0 报 `Unsupported`，阶段 1 走全行按键 UPSERT（冲突 1062 / 23000）。

### 4.1 对齐后的接口（存储 r3.15 §3.4）

```rust
#[async_trait]
pub trait TableHandle: Send + Sync {
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>>;
    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>>;
    /// r3：改为 async——打开时读表头做 max_files_per_table 预检（S7）；同一 txn 可打开多个（S11）
    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>>;
    fn point_lookup(&self) -> Option<&dyn PointLookup> { None }
}

#[async_trait]
pub trait TableWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    async fn finish(self: Box<Self>) -> Result<PendingCommit>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

pub struct PendingCommit {
    pub txn: TxnId,
    pub base_version: Version,
    pub expected_schema_version: u32,   // 来自 WriteOptions，提交时校验（S12）
    pub expected_data_epoch: u64,       // writer 打开时的 TableHead.data_epoch（S10 / r3.2+）
    pub op: CommitOp,
    pub stats: WriteStats,              // rows / bytes / files（S9）
}
// r3 起删去 `label` 字段——label 由 TxnManager 经 CommitExtras 写入（S2）。
// 实现 Serialize/Deserialize（只含 ID、版本号、epoch 和已写入的 Manifest 引用），
// 为 2PC（PREPARED）预留；阶段 0 不持久化（S5）。

pub struct WriteStats { pub rows: u64, pub bytes: u64, pub files: u32 }

pub enum CommitOp {
    Append { manifests: Vec<ManifestRef> },   // 一个 txn 的多个 writer 各产出一个（S11）
    Replace { remove: Vec<String>, add: Vec<ManifestRef> },
    Truncate,
}

/// 调用方随提交一起原子写入的附加元数据（S1）。
/// Committer 把它与表头的 Expect/Put 合成一个 MetaStore::write_batch。M3 的 redb 实现使用同一写事务。
/// 这不是另一条提交路径，与架构师 AR-5「附带写入放进同一原子批次、不另开提交接口」一致。
#[derive(Default)]
pub struct CommitExtras {
    pub expects: Vec<MetaExpect>,   // 例：txn 仍为 PREPARE、label 属于本 txn、Kafka epoch/offset
    pub writes: Vec<MetaWrite>,     // 例：txn = VISIBLE、Kafka offset 前移、COPY 已加载文件
}
pub struct MetaExpect { pub key: MetaKey, pub expected: Option<Bytes> }
pub enum MetaWrite { Put { key: MetaKey, value: Bytes }, Delete { key: MetaKey } }

pub enum CommitOutcome {
    Committed(CommitResult),
    /// extras 中某个 Expect 不满足；不进表头重试。导入层据此判断（label 被改写、僵尸 Kafka 任务等）
    PreconditionFailed { key: MetaKey, actual: Option<Bytes> },
}

pub struct CommitResult {
    pub table: TableId,
    pub version: Version,
    pub snapshot_path: String,
    pub base_version: Version,
    pub retries: u32,
    pub lock_wait: Duration,
    pub commit_time: Duration,          // 对应 Stream Load 的 CommitAndPublishTimeMs
    pub stats: WriteStats,
}

#[async_trait]
pub trait Committer: Send + Sync {
    /// Err：TableNotFound（表已 DROP，S10）、SchemaChanged（Conflict 类，S12）、
    ///   Conflict（表头冲突重试用尽，S8）、ResourceExhausted（文件数超限）、
    ///   Internal（含 extras 触碰保留键）
    async fn commit(&self, table: TableId, pending: PendingCommit, extras: CommitExtras)
        -> Result<CommitOutcome>;
}

pub struct WriteOptions {
    pub expected_schema_version: u32,  // 提交时不等 → SchemaChanged（映射 ErrorKind::Conflict）
    pub source: WriteSource,           // 指标 / footer / tracing；对应架构师 AR-1 的 job_kind（见 §4.5）
    pub memory_quota: Option<u64>,     // 单事务写缓冲上限；None = storage.load_memory_quota（S4）
    pub deadline: Option<Instant>,     // 由 TxnManager 给出；write/finish 超时停止写文件
}
pub enum WriteSource { Insert, StreamLoad, Files, Copy, RoutineLoad, Compaction, ManifestMerge, Upsert, Delete, RowCompaction }
```

合并多个 `PendingCommit`（S11）：要求 `txn`、`expected_schema_version`、`expected_data_epoch` 相同，`base_version` 取最小值（Append 不靠它做冲突判断，只用于诊断）。`commit` 按值消费 `PendingCommit`，返回 `Conflict` / `PreconditionFailed` / `Err` 后不得再次提交同一份 pending；按 §4.6.1 处理重放和 abort。

**与架构师 AR-4 的关系**：r3 的 `commit(table, pending, extras)` 仍以单表为参数；`PendingCommit` 也不含 `table`。`TxnManager::BeginTxn` 已有 `tables: Vec<TableId>`，为阶段 2 可选的多表原子导入留了事务侧入口。多表一次提交的 `commit_many` 与 `PendingCommit` 是否带表列表，仍按 AR-4 在阶段 2 评估（§16.4）。

### 4.2 TxnManager trait 草案（存储 r3.15 §3.6.3）

较早的总体方案草稿与存储 r2 都引用了 `TxnManager` 但未定义。存储 r3 起给出了 trait 草案：

- **【已定·项目经理 2026-11-13 确认】+【已定·元数据 2026-11-13】**：trait、`TxnRecord`、txn/label 键编码放在 **`ferrolap-catalog`**，由分布式元数据工程师负责（P-13，项目经理直接确认）；默认实现只依赖 `MetaStore`，阶段 1 换 openraft 时不必改调用方。导入层是 label 语义的需求方；存储是 GC 保护与维护任务事务的需求方。
- `ferrolap-load` 仍然是导入执行 crate（PM-6），调用 `TxnManager`，不拥有其定义。接口在存储 r3.15 `begin` / `commit_extras` / `on_committed` / `abort` / `oldest_active_start` / `prepared_manifests` / `recover_on_startup` / `reap_expired` 之外，元数据还保留 `get` / `by_label` / `classify_conflict`（M5）。

```rust
// ferrolap-catalog（签名摘录，省略默认方法体）
#[async_trait]
pub trait TxnManager: Send + Sync {
    /// 分配 TxnId，同批登记 PREPARE 记录和 x/run/ 索引。
    /// 随请求提供的 label 在同批预占。空 label 返回 InvalidArgument，已占用返回 AlreadyExists。
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle>;
    /// 给 Committer 的附加条件与写入：
    ///   Expect(txns[txn] == 本 handle 持有的 PREPARE 字节)、
    ///   Expect(labels[db,label] == txn)（若有）、
    ///   Put VISIBLE 事务记录、Delete x/run/ 索引、Put x/exp/ 索引
    fn commit_extras(&self, handle: &TxnHandle) -> CommitExtras;
    /// 用最终提交的版本更新内存状态。
    fn on_committed(&self, handle: TxnHandle, committed: &CommittedVersion);
    /// 置 ABORTED{reason}；Expect 仍为 PREPARE，已 VISIBLE 的不改
    async fn abort(&self, handle: TxnHandle, reason: AbortReason) -> Result<()>;
    /// 状态为 PREPARE 的事务中最早的 start_ms；无则 None（GC 用）
    async fn oldest_active_start(&self) -> Result<Option<SystemTime>>;
    /// PREPARED（2PC）事务引用的 Manifest，GC 把它们加入可达集合；阶段 0 恒为空
    async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>>;
    /// 启动恢复：中止 PREPARE，保留未过期的 PREPARED。
    async fn recover_on_startup(&self) -> Result<u64>;
    /// 回收超时的 PREPARE、PREPARED 和过期的终态记录。
    async fn reap_expired(&self, now: SystemTime) -> Result<u64>;
    async fn get(&self, _txn: TxnId) -> Result<Option<TxnInfo>>;
    async fn by_label(&self, _db: DbId, _label: &str) -> Result<Option<TxnInfo>>;
    fn classify_conflict(
        &self,
        _h: &TxnHandle,
        _key: &MetaKey,
        _actual: Option<&Bytes>,
    ) -> TxnConflict;
    /// 阶段 1 的 2PC 占位方法，默认返回 Unsupported。
    async fn prepare(&self, handle: &TxnHandle) -> Result<()>;
}

pub struct BeginTxn {
    pub db: DbId,
    pub tables: Vec<TableId>,
    pub kind: TxnKind,
    pub label: Option<String>,
    pub timeout: Duration,
    pub ext: Bytes,              // 接入层自定义字节
}
```

`Committer` **不依赖** `TxnManager`，只接收 `CommitExtras`。coordinator 的调用顺序：

```text
h = TxnManager.begin(req).await?
... writers ...
extras = TxnManager.commit_extras(&h)  ⊕  调用方追加的来源进度（Kafka offset、COPY 文件清单等）
outcome = Committer.commit(table, pending, extras).await
  Ok(Committed(result)) → TxnManager.on_committed(h, &CommittedVersion::from(&result))
  Ok(PreconditionFailed { key, actual })（txn/label 键）
    → TxnManager.classify_conflict(&h, &key, actual.as_ref())
        AlreadyVisible → 重放成功
        Aborted / LabelTaken / Unclassified → TxnManager.abort(h, reason).await（响应见 §4.6.1）
  其他 Ok(PreconditionFailed { .. }) / Err → TxnManager.abort(h, reason).await   # 文件交给 GC
```

`extras` 不得写存储保留前缀（`t/head/`、catalog 对象），项数 ≤ `meta_batch_max_ops`（初始值 1024），否则 `Internal`（r3 §5.5 第 0 步、§3.6.2）。

### 4.3 提交批次（存储 r3.15 §5.5，导入层视角）

```text
h = TxnManager.begin(BeginTxn{ db, tables, kind, label, timeout, ext }).await?
  ├─ 准入：max_concurrent_loads 超限 → ResourceExhausted（不排队，AR-1）
  └─ 同批：Put(txns[txn] = PREPARE)，带 label 时 Expect(label 不存在或指向 ABORTED) + Put(labels[db,label] = txn)
TableHandle.writer(txn, WriteOptions{ expected_schema_version, source, memory_quota, deadline }).await
  └─ 预检 max_files_per_table（S7）；同一 txn 可开多个 writer（S11，建议不超过 CPU 核数）
loop 解码 → 列映射/表达式 → 类型转换（strict_mode）→ 过滤计数 → TableWriter.write(batch)
     write()：内存不够时先 flush 本事务最大的 MemTable，再 await 许可，不报错；
              只有等待超过 deadline 才返回 ResourceExhausted（S4）
              写入中「可见文件数 + 本 txn 已写文件数」超限则提前失败（S7）
TableWriter.finish()* → 合并为 PendingCommit{ op = Append{manifests}, stats, ... }
检查最终 max_filter_ratio；不满足 → abort
Committer.commit(table, pending, TxnManager.commit_extras(&h) ⊕ 来源进度)
  0. 校验 extras（保留键、项数）
  3. 读表头：不存在 → TableNotFound（DROP，不重试）；
     schema 版本不等 → SchemaChanged（Conflict 类，不重试）；
     data_epoch ≠ pending.expected_data_epoch → Conflict（表已被 TRUNCATE，不重试、不 rebase）；
     提交前核对本次新增 Manifest 仍在；缺失 → 放弃并报错；
     文件数终检
  4. write_batch([
        Expect(table_head[t] == 读到的原始字节 B),   # 必须是第一项
        Put(table_head[t] = (v+1, path')),
        extras.expects...,    # Expect(txns[txn] == PREPARE 字节)、Expect(labels[db,label] == txn)、来源进度
        extras.writes...      # Put(txns[txn] = VISIBLE)、来源进度写入
     ])                                              ← 原子提交点（M1 内存批次；M3 redb 使用同一写事务）
  5. Conflict{key == table_head} → 存储内部重试（不重写数据文件和 Manifest）；
     超过 commit_max_retries → Err(Conflict)
     其他 key → Ok(PreconditionFailed{key, actual})，不重试
  6. 发布新版本；返回 Ok(Committed(CommitResult))
coordinator：
  Committed(result) → TxnManager.on_committed(h, &CommittedVersion::from(&result))，再用 result 填响应（含 CommitAndPublishTimeMs）
  PreconditionFailed{key, actual}（txn/label 键）→ TxnManager.classify_conflict(&h, &key, actual.as_ref())
    AlreadyVisible → 重放成功
    Aborted / LabelTaken / Unclassified → abort，按 §4.6.1 映射响应
  其他 PreconditionFailed / Err（含 Conflict）→ abort，返回 Fail
```

与较早草稿曾写的「`Expect(label 不存在)`」的差别：label 在 `begin` 预占，提交时检查 `Expect(x/lbl/{db}/{label} == txn)` 与 `Expect(x/txn/{id} == PREPARE 原始字节)`。该改动已写入总体方案草案 v5。键名见 §4.6。

### 4.4 S1–S12 已定结论（存储 r3.15，详见 r3.15 §5.9）

| # | 结论（存储 r3 / 2026-11-13） | 仍待确认 |
| --- | --- | --- |
| **S1** | 接受。`commit(table, pending, extras: CommitExtras{expects, writes})`，与表头更新在同一原子批次，M3 的 redb 实现使用同一写事务。附加条件失败返回 `Ok(PreconditionFailed{key, actual})`，不进表头重试。extras 不能写存储保留键，项数 ≤ `meta_batch_max_ops` = 1024 | 无。与 AR-5「同一批次、不另开提交接口」一致；键空间见 §4.6（M2 已定） |
| **S2** | Committer 只管表头。txn/label 的键由 `TxnManager` 统一定义（`ferrolap-catalog`，已定）。导入层调用 `commit_extras(&h)` 再追加 offset、COPY 文件等。label 在 begin 时预占，提交时 `Expect(x/lbl==txn)` + `Expect(x/txn==PREPARE)` | 归属已定（P-13，项目经理直接确认） |
| **S3** | 同意。导入层（INSERT 由 `DataSink` 负责）转成严格符合 schema 的 batch 并统计过滤行。VARCHAR(n)、DECIMAL 范围、NOT NULL 都由导入层检查，检查函数放 `ferrolap-types`（sql / storage / load 共用）。存储只断言 schema 逐字段相等、非空列没有 null，不满足就整批报 `Internal` | **VARCHAR 按 utf8mb4 字符计长（最多 4n 字节）已定**（架构师确认，存储 r3.2 起一致） |
| **S4** | 配置名与语义见 §4.5（已与存储 r3.15 对齐，含 Routine Load 计入 30%） | 无 |
| **S5** | `PendingCommit` 可序列化，阶段 0 不持久化。2PC 用单独的 PREPARED 状态，重启不清理；启动时只把 PREPARE 置为 ABORTED | 无（与 PM-2「MVP 预留、阶段 1 实现」一致） |
| **S6** | GC 调 `TxnManager::oldest_active_start()`，即 state 为 PREPARE 的最小 `created_at`。PREPARED 不计入这个时间点，而是把它引用的 Manifest 直接加进可达集合（`prepared_manifests()`） | 无。文件年龄用 UUIDv7 时间戳 + `gc_clock_skew_margin`（5min），不依赖 S3 `last_modified`（r3 §5.7） |
| **S7** | 接受。writer 打开时预检、写入中提前失败、提交时终检；不预留配额（并发导入仍可能在提交时失败） | 无 |
| **S8** | 导入层不重试。`commit` 会消费 `PendingCommit`；返回 `Conflict` 后应 abort，回 `Fail`，让客户端用同一个 label 重试（label 已是 ABORTED，可复用） | 无 |
| **S9** | 接受。`CommitResult` 带 `version`、`snapshot_path`、`retries`、`lock_wait`、`commit_time`、`stats` | 无 |
| **S10** | DROP 返回 `TableNotFound`，不重试；重建同名表 `table_id` 不同。导入中途若表被 **TRUNCATE**：`data_epoch` 已变，Committer 返回 `Conflict`（不进表头重试），导入层 abort，**不要 rebase**；需要数据时在 TRUNCATE 之后重新发起。建表 `data_epoch=0`，每次 TRUNCATE +1，writer 打开时记入 `PendingCommit.expected_data_epoch` | **已定**。架构师确认与存储 r3.2 起（含 r3.15）已对齐 |
| **S11** | 接受。`CommitOp::Append { manifests: Vec<_> }`，一个 txn 可以开多个 writer，建议不超过 CPU 核数 | 无 |
| **S12** | 接受 `expected_schema_version`、`source`、`memory_quota`，另加 `deadline`。schema 变了返回 `SchemaChanged`（归 Conflict 类） | 无。架构师 AR-1 的 `job_kind` 与 r3 的 `WriteSource` / `TxnKind` 对应关系见 §4.5 |
| **超时上限** | 存储工程师建议 Stream Load timeout 上限先取 30m（宽限期必须比它长） | 已与项目经理决定 4（默认 10m、上限 `stream_load_max_timeout` 30m）一致，不另开待决项 |

### 4.5 导入与维护内存（已与存储 r3.15 对齐；架构师 2026-11-13 确认）

导入设计与存储设计使用同一组配置名（均带 `storage.` 前缀；均不计入 `query.memory_limit`）。单次有效上限、统计范围与拒绝规则以存储 r3.15 §6.2 / §5.9 S4 为准（口径自 r3.7 起稳定）。

| 配置 | 初始值 | 统计范围与行为 |
| --- | --- | --- |
| `storage.load_memory_quota` | 512MB | 单次导入默认上限；Stream Load 请求头 `load_mem_limit` 可覆盖，映射为 `WriteOptions.memory_quota` |
| `storage.load_memory_limit` | 10% 进程内存（或 cgroup 上限） | **单次**上限 |
| `storage.load_memory_global_limit` | 30% | **仅用户数据导入合计**：Stream Load、INSERT、以后的 COPY，以及 **Routine Load**。不计入 Compaction / Manifest 合并 |
| `storage.maintenance_memory_limit` | 15% | Compaction 与 Manifest 合并的写缓冲。达到上限提前 flush，不做 spill |
| `storage.non_query_memory_limit` | 40% | 导入 + 维护的合计硬顶，给查询留余量。不变式：用户导入用量（同步 + Routine Load）≤ 30%，维护用量 ≤ 15%，两者之和 ≤ 40% |

- 单次有效上限 = `min(请求头 load_mem_limit 或 quota, 进程内存 × load_memory_limit)`。本事务写缓冲（MemTable + 正在编码的 Parquet row group）达到有效上限时，**提前刷出一个 Segment，不做 spill**。过大 batch 在 writer 内部按行切片。
- **30% 内部优先级（架构师 2026-11-13 确认）**：同步导入（Stream Load / INSERT / 以后同步的 COPY）优先；Routine Load 只使用同步导入腾出来的余量。Routine Load 是用户数据导入，只是默认走 `background` 调度组，**算进 30%，不算维护的 15%，不另开一档**。
- **拒绝与让路**：
  - 让路顺序是 **维护 → Routine Load → 同步导入**（暂停消费、提前 flush、降并发）。
  - **不得**因 Routine Load 或维护占着内存，就把正在等待的同步导入变成 `ResourceExhausted`。
  - **只有这次同步导入自身就会使同步导入合计超过 30%** 时，才对这次同步导入返回 `ResourceExhausted`。
  - **错误明细缓冲（#143）**：Stream Load 的错误明细缓冲计入本次导入的用量与用户导入合计 30%，用于记账与准入余量；但它本身不会触发 `ResourceExhausted`。上面“只有这次同步导入自身就会使合计超过 30% 才返回 `ResourceExhausted`”的判定只看写缓冲，明细缓冲不参与该判定（§8.5.3）。
- 打开新 writer 或 `write()` 再申请时即做上述判定：若占用可以靠 Routine Load / 维护让路腾出来，就让它们让路，不等待超时也不报错。Routine Load 自己申请内存时，只能使用 30% 里同步导入剩下的余量，没有余量则该 Routine Load 被拒绝或暂停，不得挤占同步导入。初始值待 M6「10GB CSV RSS 不线性增长」验收中实测调整。提前 flush 会增加小文件，需在 M6 观察。
- `job_kind` / `WriteSource`：r3.15 用 `WriteOptions.source` 与 `BeginTxn.kind`。导入层以此承担 AR-1 的作业类型字段；Routine Load 与维护任务必须能被会计区分，以便计入 30% 或 15%。

### 4.6 与元数据的键、提交组装与 TxnRecord.ext（【已定·元数据 2026-11-13；值编码按架构师决策 A 修订，见元数据 r2.8】）

依据 `docs/design/metadata.md` §1.3–1.9、§2.9、§3.6–3.8、§7.3。M1–M7 由此退结。完整键表见该文档 §1.8；本文只转接入相关项，**不改他的键前缀**。任何 crate 不手拼键，一律走 `MetaKeys`。

#### 4.6.1 `write_batch` 语义与组装分工（M1）

`MetaOp::{Put, Delete, Expect}`。先求值全部 `Expect`，全部满足才应用全部写，原子生效。`Conflict` 是正常结果（`BatchOutcome`），不是错误。

组装分工：

```text
write_batch([
  // 1. 表头：Committer 只写这两项（键由 MetaKeys 提供；Expect 用读到的原始字节）
  Expect(t/head/{t} == 原始字节),  Put(t/head/{t} = 新 TableHead，含 data_epoch),
  // 2. 事务 / label：TxnManager::commit_extras(&h)
  Expect(x/lbl/{db}/{label} == txn)（若有 label）,
  Expect(x/txn/{id} == PREPARE 原始字节),
  Put(x/txn/{id} = VISIBLE{...}),  Delete(x/run/..),  Put(x/exp/..),
  // 3. 接入层自己的 extras（只允许落在约定的接入前缀，如 l/*）
  Expect / Put / Delete   // Kafka offset、COPY 去重等
])
```

`Conflict` / 失败按 key 区分：表头冲突（其他 Append 的版本变化）由 Committer 内部 rebase 重试；`data_epoch` 已变（TRUNCATE）或表头不存在（DROP）不进该重试，分别返回 `Conflict` / `TableNotFound`。附加条件失败（txn/label 或 extras）→ `Ok(PreconditionFailed{key, actual})`，不进表头重试。coordinator 对 txn/label 条件失败先调用 `classify_conflict(&h, &key, actual.as_ref())`：

| 分类 | 处理 |
| --- | --- |
| `AlreadyVisible` | 返回重放成功，跳过 abort 和 `on_committed` |
| `Aborted` | 调用 `abort`，返回 `Fail` |
| `LabelTaken` | 调用 `abort`，返回 `Label Already Exists`；响应**省略** `ExistingJobStatus`（【已定】#111，见 §5.3） |
| `Unclassified` | 调用 `abort`，返回 `Fail` |

begin 阶段的 `AlreadyExists(Label)` 已带 `existing_state`，响应据此填写 `ExistingJobStatus`。提交期的 `TxnConflict::LabelTaken` 不携带状态，**【已定·架构师裁定，议题 #111】**：不重读 label 指向的事务，响应省略 `ExistingJobStatus`，不填 `"UNKNOWN"`。`classify_conflict` 只靠观察到的 label 值判定 `LabelTaken`，不读事务。错误形态为 HTTP `Label Already Exists`；经 MySQL 协议为 1105 / HY000，**不使用 1062**（1062 / 23000 只用于阶段 1 的 Unique / PK 键冲突）。该分类与 begin 预占已在 main 落地（#128：`TxnConflict::LabelTaken` 文档注释、`classify_conflict`、begin 的 `Error::label_already_exists`）；Stream Load 的 HTTP 响应映射随 M6 的 HTTP 路径实现，M6 验收见测试计划 M6 专项第 2 条。

其他附加条件失败和提交错误也调用 `abort` 并返回 `Fail`。按 S8，服务端不重试提交；客户端可用同一 label 重新 begin，仍受 §3.3 的预占规则约束。coordinator 仅在新提交成功后调用 `on_committed`。

#### 4.6.2 键前缀（M2，摘自元数据 §1.8）

| 前缀 | Key | 值的定义方 | 写入时机 |
| --- | --- | --- | --- |
| `t/head/` | `t/head/{table_id}` | 存储（`TableHead`，含 `data_epoch`） | 建表；每次提交（Committer） |
| `x/txn/` | `x/txn/{txn_id}` | 元数据（`TxnRecord`，含接入的 `ext`） | TxnManager |
| `x/lbl/` | `x/lbl/{db_id}/{label}` | 元数据（`LabelRecord { format_version, txn_id }`） | `begin` 预占 |
| `x/run/` | `x/run/{start_ms}/{txn_id}` | 元数据（空） | begin 写入，进入终态时同批删除 |
| `x/exp/` | `x/exp/{expire_ms}/{txn_id}` | 元数据（空） | 进入终态时同批写入，供清理扫描 |
| `l/rl/job/` | `l/rl/job/{db_id}/{job_id}` | **接入**（`RoutineLoadJob`，必须含 `state`、`epoch`、`table_id`） | DDL |
| `l/rl/jobn/` | `l/rl/jobn/{db_id}/{name}` | **接入**（`job_id`） | DDL |
| `l/rl/prog/` | `l/rl/prog/{job_id}/{partition}` | **接入**（下一条 offset） | 与表头同批提交 |
| `l/copy/` | `l/copy/{table_id}/{stage_id}/{path_hash}` | **接入**（`CopyRecord`；`path_hash` = 路径 SHA-256 前 16 字节，值中存完整路径） | 与表头同批提交 |
| `l/copyexp/` | `l/copyexp/{expire_ms}/...` | **接入**（空） | 与 `l/copy/` 同批 |
| `c/stage/`、`c/stagen/` | 见元数据 §1.8 | **接入**（`StageMeta`，凭证只存引用） | `CREATE STAGE` |
| `g/drop/` | `g/drop/{table_id}` | 元数据 | DROP TABLE 同批 |

值的外层约定（MetaStore 值部分为【已定·元数据 r2.6，架构师决策 A】，取代原先的「1 字节格式版本 + protobuf（prost）载荷」）：MetaStore 值一律用 serde_json 紧凑编码，`format_version: u32`（阶段 0 = 1）为首字段，字段顺序固定，没有可选字段（无值写 `0` / 空串 / 空数组，不用 `Option` / `null`），遇到未知 `format_version`（以及缺少该字段、未知键、重复键）明确报错，不按旧格式猜测。`TxnRecord` 的 `ext` 在 JSON 中是标准带填充的 base64 字符串。接入层自己定义的 `l/*`、`c/stage/` 值，决策 A 只建议沿用（由接入层决定）；**接入层 r6.2 决定遵守**，这是接入层自己的决定，不属于架构师决策 A。v1 格式合入 main 时冻结，之后任何线格式变更必须升 `format_version`。`Expect` 读改写时一律用读到的原始字节。详见元数据 §1.9 与 `docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`。

#### 4.6.3 接入侧值格式与 `TxnRecord.ext` 草案（M2）

`l/*` 与 `c/stage/` 的值由接入层定义（草案如下，字段可在实现前微调；编码遵守上一节的外层约定，即决策 A 的紧凑 JSON + `format_version`，不再用 protobuf）。接入自有值不用浮点数和无序 map；`max_filter_ratio` 存为整数 ppm（百万分比，0～1,000,000），取整规则见 §8.3；列映射用有序数组。

```text
RoutineLoadJob（l/rl/job）：
  job_id, db_id, name, table_id, state, epoch,
  topic, brokers, partitions, format + 列映射（有序数组）,
  strict_mode, max_filter_ratio（存为整数 ppm，见 §8.3）, max_error_number,
  max_batch_interval / max_batch_rows / max_batch_size,
  secret_ref（SASL/TLS），created_at, paused_at, reason

rl_progress（l/rl/prog）：next_offset, last_end_offset, updated_at

CopyRecord（l/copy）：path, etag, size, mtime_ms, txn_id, loaded_at   // 无 ETag 写空串，无 size / mtime 写 0

StageMeta（c/stage）：stage_id, db_id（全局 Stage 写 0）, name, kind, url, file_format, secret_ref, created_at
```

`TxnRecord` 由元数据定义；接入需要的来源信息放进 **`TxnRecord.ext`**（不透明字节，元数据不解析）。草案：

```text
LoadTxnExt（UTF-8 紧凑 JSON 对象；先序列化成这段 JSON，再作为 `TxnRecord.ext` 以 RFC 4648 标准字母表、带填充的 base64 写入）
  所有导入类型（INSERT / Stream Load / FILES() / COPY INTO / Routine Load）共用同一组字段，全部必有，
  JSON 键按下列顺序固定输出；不适用的字段写空串 / 0 / 空数组，不省略键：
   1  format_version               // 首字段，阶段 0 = 1
   2  user, client_addr
   3  http_path, statement_fingerprint   // 不适用写空串
   4  job_id, job_epoch            // Routine Load；其他类型写 0
   5  partition_ids[]              // 可为空数组
   6  file_count                   // 可为 0
   7  number_total_rows, number_loaded_rows, number_filtered_rows,
      number_unselected_rows, load_bytes
   8  error_summary                // 前 N 条错误样本的截断文本（合计 ≤ 4 KiB）
   9  error_log_ref                // 终态批次之前成功写入错误行明细时为 txn_id 的十进制字符串（§8.5.4）；否则写空串
  10  warnings[]                   // 如 timeout 被截断；可为空数组
```

`begin` 时写入当时已有的字段；提交或 abort 时可通过后续批次更新 `ext` 中的统计与错误摘要（具体是否允许终态前更新 `ext`，实现时与元数据工程师按「终态记录不可再变」对齐：建议在进入 VISIBLE/ABORTED 的那一次提交/abort 批次里一次写完）。`error_log_ref` 同样在这一次终态批次里写定：导入层先写明细文件，再按写入结果填写 `ext` 并编码进终态批次（§8.5.4）。

#### 4.6.4 label 清理（M3）、TxnId（M4）、TxnManager 接口（M5）

- **保留期**：label 与带 label 的事务记录默认 **3 天**。3 天只指保留期，**不是**导入超时（超时上限是 30 分钟，见 §3.5）。由元数据后台按 `x/exp/` 扫描清理，不用 KV TTL，也不由接入层清理。ABORTED 的 label **立即可复用**，记录仍保留 3 天供 `SHOW LOAD`。清理时若 `x/lbl` 已指向新事务，则不动该 label。清理分批、限速。无 label 的事务（INSERT、维护任务）建议保留 1 小时。
- **TxnId**：`next_id(IdSequence::Txn)` 分配；唯一、永不复用；分配顺序严格递增，允许空洞。**不得用 TxnId 大小推断先后**，先后以表 `version` 和事务记录的时间字段为准。
- **TxnManager** 归 `ferrolap-catalog`，由元数据负责。默认实现只依赖 `MetaStore`，阶段 1 换 openraft 不用改调用方。接口向存储 r3.15 §3.6.3 对齐（`begin` / `commit_extras` / `on_committed` / `abort` / `oldest_active_start` / `prepared_manifests` / `recover_on_startup` / `reap_expired`），并保留 `get` / `by_label` / `classify_conflict`，供 `SHOW LOAD` 和重试判定。`get` / `by_label` 返回 `Result<Option<TxnInfo>>`，接入层从 `TxnInfo.ext` 读取原始字节，线格式 `TxnRecord` 由 catalog 内部处理（元数据 §3.6.3）。label 规则按本文 §3.1 / §3.3；响应映射由接入层负责。

#### 4.6.5 批次大小上限（M6）

一条日志项 = 一个 `write_batch`。上限：编码后 **1 MiB**、**1024** 个操作（与存储 `meta_batch_max_ops` 及元数据 §11.3 更正一致；元数据 §1.7 表里曾写初值 1,000）。超限在进入 Raft 之前返回 `TooLarge`，整批不生效。**接入层用 `MetaStore::limits()` 动态切分，不要写死常量。**

一次表提交基础开销约 7 个操作、约 2–4 KiB（JSON 编码，TxnRecord 含 base64 ext，Expect 与 Put 各一份；ext 中 error_summary 截断至 ≤ 4 KiB）。Routine Load 约 490 个分区、COPY INTO ≤ 400 个文件均受操作数约束，按 JSON 估算字节分别约 130 KiB / 600 KiB，低于 1 MiB，数值不变。据此：Routine Load 一次提交大约最多 **490** 个 Kafka 分区；COPY INTO 单事务建议 **≤ 400** 个文件（见 §11.3、§10.3、I6/I7）。

#### 4.6.6 DROP 级联（M7）

- **DROP TABLE**（同一批次）：按键删除名字、表元数据和表头，写入带有实际对象前缀 `storage_prefix` 的 `g/drop/{t}`（元数据 §3.8）；把目标为该表、尚未结束的 Routine Load 作业同批置为 CANCELLED 并 `epoch+1`。进行中的导入因表头 `Expect` 失败而中止（`TableNotFound`），事务置 ABORTED。label/txn **不立即删**，按自身 3 天过期，保留期内 `SHOW LOAD` 仍可查。ID 永不复用。
- **DROP DATABASE**：先释放库名并标为 `Dropping`（新库得到新 `db_id`），再逐表执行、取消剩余作业、删 Stage，最后删库记录；可中断、可续做。

## 5. Stream Load（HTTP）

### 5.1 接口

- `PUT /api/{db}/{table}/_stream_load`，`http.port` 默认 8030【已定，MVP §7.2】。
- 认证：HTTP Basic【已定】，用户来自 `[[auth.users]]`（与 MySQL 共用）。
- `Expect: 100-continue`【已定】——【建议】发送 `100 Continue` 前完成认证、库表存在性、并发准入，并完成 `TxnManager.begin`（含 label 预占），失败时直接返回最终响应、不读请求体。
- 请求体：`Content-Length` 与 `Transfer-Encoding: chunked`（两者都支持）；按流解码不落盘；上限 `http.stream_load_max_bytes = 10GB`【已定，MVP §7.3】。
- 单机没有由元数据节点把请求重定向到计算节点的步骤；客户端常用的 `curl --location-trusted` 不受影响。
- 【建议】`POST` 也接受【待实测主流客户端后定】。
- **Unique / PK 表【已定，D5 / D13】**：不必另发明 HTTP UPSERT/DELETE API。阶段 0 对 Unique/PK 表的 Stream Load 必须返回 `Unsupported`（不得静默按 Duplicate 追加）。阶段 1 写入 Unique/PK 表走与 SQL 相同的全行按键 UPSERT；键冲突为 `ErrorKind::AlreadyExists`，映射 MySQL 1062 / 23000，须与表/库已存在区分。

### 5.2 Header 支持范围

| Header | Ferrolap MVP | 说明 |
| --- | --- | --- |
| `label` | **必做**【已定】 | §3.3 |
| `format` | **csv、json**【已定】；**不做 Parquet**（P-5） | 其他值（含 parquet）`Fail` + `Unsupported`；Parquet 只走 `FILES()`（§7.3） |
| `column_separator` | **必做**【已定】 | 支持 `\x01` 形式与多字符分隔符【建议】 |
| `row_delimiter` / `line_delimiter` | **必做** | 【建议】两个名字都接受；同时出现且不同 → 报错 |
| `columns` | **MVP 只做列名映射**【已定，MVP §7.2；P-11】 | 表达式 `c=expr` 的实现路径已定（AR-2，§5.7），**排期为阶段 1**（P-11）。MVP 中含 `=` 时返回 `Unsupported`。JSON 下的语义见 §7.2：本片只接受列名，作为要装入的列的子集（#144） |
| `skip_header` / `skip_lines` | **必做** | 【建议】两个名字都接受 |
| `strip_outer_array` | **必做**【已定】 | JSON；默认 false。与 `read_json_by_line=true` 同时为 true → **【已定·架构师，#144】** 解析 header 时拒绝，不占 label，不规定谁优先（错误类别与其他非法 header 相同，`InvalidArgument`，§7.2） |
| `read_json_by_line` | **必做【已定·项目经理 2026-11-13 决定】** | NDJSON；默认 false。与 `strip_outer_array=true` 同时为 true → **【已定·架构师，#144】** 解析 header 时拒绝，不占 label，不规定谁优先（错误类别与其他非法 header 相同，`InvalidArgument`） |
| `enclose` / `escape` | **必做【已定·项目经理 2026-11-13 决定】** | 单字节字符；`trim_double_quotes` 后续 |
| `max_filter_ratio` | **必做**【已定；项目经理 2026-11-13 决定再次确认】 | §8.3 |
| `strict_mode` | **必做，默认 false【已定·项目经理 2026-11-13 决定】** | §8.2 |
| `timeout` | **必做；默认 10m、上限 30m 截断 + 警告【已定·项目经理 2026-11-13 决定】** | §3.5；单位为秒【建议】 |
| `two_phase_commit` / `/api/transaction/*` | **阶段 1；MVP 预留**【已定·项目经理 2026-11-13 决定】 | MVP 收到 `two_phase_commit: true` 返回 `Fail` + `Unsupported`；§5.6 |
| `where` | **阶段 1**【已定·项目经理 2026-11-13 决定，P-11】 | 实现路径已定（AR-2，§5.7）；MVP 收到 `where` 返回 `Unsupported` |
| `jsonpaths` / `json_root` | 后续 | |
| `timezone` | 【待对齐】 | DATETIME 解析需要；与会话 `time_zone` 一致 |
| `compress_type` | 后续 | |
| `partitions`、`merge_type`、`delete`、`partial_columns`、`sequence_col`、`hidden_columns` | **不支持**（不另发明这些 HTTP API 做 UPSERT/DELETE，D13） | 阶段 0 只有明细模型、只有默认分区。阶段 1 Unique/PK 表走全行按键 UPSERT，不靠这些 header |

未知 header：**忽略并在响应警告中列出**【已定·项目经理 2026-11-13 决定，U2】，不要严格报错。上表「不支持」的语义性 header 必须报错，不能静默忽略。

**CSV 与 JSON 专用 header 互斥【已定·架构师，#144】**：与上一段“语义性 header 必须报错、不能静默忽略”一致。`format=json` 时，只要出现任一 CSV 专用 header（`column_separator`、`row_delimiter` / `line_delimiter`、`enclose`、`escape`、`skip_header` / `skip_lines`），解析 header 时即以 `InvalidArgument` 拒绝，不占 label。`format=csv`（省略 `format` 视同 `csv`）时，`strip_outer_array` 或 `read_json_by_line` 为 true 同样拒绝；为 false 则保持现行行为：按未知 header 忽略，并写入 `Warnings`（U2）。对现行行为的唯一改变是：当前这两个 JSON 开关尚未识别，`format=csv`（含省略 `format`）时出现即按未知 header 忽略并写入 `Warnings`（`docs/user-guide/stream-load.md`）；为 true 时改为在解析 header 时拒绝。实现本条的 PR 须同时改用户指南。

### 5.3 响应

MVP §7.2 已定字段：`TxnId`、`Label`、`Status`、`Message`、`NumberTotalRows`、`NumberLoadedRows`、`NumberFilteredRows`、`LoadBytes`、`LoadTimeMs`【已定】。

begin 阶段的 `AlreadyExists(Label)` 已带 `existing_state`，HTTP `Label Already Exists` 响应据此填写 `ExistingJobStatus`。PREPARE 对应 `"RUNNING"`，VISIBLE 对应 `"FINISHED"`。阶段 1 的 PREPARED 文案【建议】为 `"PREPARED"`（§3.3；#111 未单独规定，与 `TxnState` 的显示名一致）。

提交期的 `TxnConflict::LabelTaken` 不携带状态，**【已定·架构师裁定，议题 #111】**：响应的 `Status` 为 `Label Already Exists`，**省略** `ExistingJobStatus` 字段；不填 `"UNKNOWN"`，也不为补这个字段而重读事务（§4.6.1）。因此 `ExistingJobStatus` 只在 begin 路径的 `Label Already Exists` 响应中出现，客户端不能假定该字段必有。该响应经 MySQL 协议为 1105 / HY000，不使用 1062。

【建议】补充字段：`NumberUnselectedRows`（MVP 恒为 0）、`BeginTxnTimeMs`、`ReadDataTimeMs`、`WriteDataTimeMs`、`CommitAndPublishTimeMs`、`ErrorURL`（明细写入成功且有过滤行时，相对路径，§8.5.4）、`TwoPhaseCommit`（MVP 恒为 `"false"`）。

**警告（PM-4；U9【已定·项目经理 2026-11-13 决定】）**：不改变 `Status`（仍为 `Success`），在 `Message` 末尾追加警告文字，同时增加 Ferrolap 扩展字段 `Warnings`（字符串数组）。例：`"timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s"`。

`Status` 取值：`Success`、`Fail`、`Label Already Exists`；`Publish Timeout` 单机不会出现。

```json
{
  "TxnId": 1003,
  "Label": "orders_20261113_001",
  "Status": "Success",
  "Message": "OK; warning: timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s",
  "Warnings": ["timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s"],
  "NumberTotalRows": 1000000,
  "NumberLoadedRows": 999999,
  "NumberFilteredRows": 1,
  "NumberUnselectedRows": 0,
  "LoadBytes": 40888898,
  "LoadTimeMs": 2144,
  "BeginTxnTimeMs": 1,
  "ReadDataTimeMs": 325,
  "WriteDataTimeMs": 1933,
  "CommitAndPublishTimeMs": 6,
  "ErrorURL": "/api/_load_error_log?file=1003"
}
```

**HTTP 状态码**：【建议】进入导入流程的请求一律 HTTP 200 + JSON，认证失败 401【待实测，U4】。

### 5.4 处理流程

```text
axum handler
 1. Basic 认证 → Principal；解析 db/table → catalog 查表（不存在 → Fail）
 2. 解析 header → LoadOptions（timeout 截断并记警告；未知/不支持的 header 见 §5.2）
 3. TxnManager.begin(BeginTxn{ db, tables: vec![t], kind: TxnKind::StreamLoad, label, timeout, ext }).await
      → Ok(h)：继续处理请求体
      → Err(e)：直接返回对应响应（如 ResourceExhausted、Label Already Exists）
 4. 若带 Expect: 100-continue，此时才发送 100 Continue
 5. 请求体 Stream<Bytes> → 解码器 → 类型转换（strict_mode）→ RecordBatch + 错误行
      在 CPU 运行时解码；IO 运行时只搬字节；有界通道形成背压；default 调度组（AR-1）
 6. TableHandle.writer(h.txn(), WriteOptions{ source=StreamLoad, memory_quota, deadline, ... }).await
      → TableWriter.write(batch)*（内存不够则 flush 后 await，S4）；累计 LoadBytes / 行数；超过 stream_load_max_bytes → Fail
 6a. 行处理结束（请求体读完，或中途失败，如 max_filter_ratio 超限）后、写终态批次之前：有过滤行则先写明细文件；
      写入时限为 min(本次事务 deadline 剩余时间, 30 秒)；写成功则在随后的提交或 abort 批次的 ext 中记 error_log_ref；
      写入失败或超时不影响导入结果（§8.5.4）
 7. 请求体结束 → finish()（可合并多个 writer，S11）→ 检查 max_filter_ratio
      → Committer.commit(table, pending, TxnManager.commit_extras(&h))（§4.3）
      → 新提交成功：coordinator 调用 TxnManager.on_committed(h, &CommittedVersion::from(&result))
      → txn/label 条件失败：先调用 TxnManager.classify_conflict(&h, &key, actual.as_ref())
           AlreadyVisible → 重放成功
           Aborted / LabelTaken / Unclassified → TxnManager.abort(h, reason).await，按 §4.6.1 映射响应
 8. 构造响应 JSON（新提交使用 CommitResult.commit_time 等；含警告）；更新指标；写导入历史（§14.2）
取得 h 后，写入、校验或提交的其他失败 → TxnManager.abort(h, reason).await，返回 Fail（S8）
```

### 5.5 资源、准入与安全【已定·架构师 2026-11-13 意见】

- **调度组**：Stream Load 与 INSERT 走 `default`（用户同步等待）；Compaction、Manifest 合并、GC 走 `background`；Routine Load 默认 `background`。阶段 1 没有单独的异步批量作业 API（P-2）。
- **准入【已定·架构师 2026-11-13 拍板 / 项目经理转达】（A-11）**：与查询共用准入控制器；导入另设并发上限 **`[server] max_concurrent_loads`**，**默认 16**（初始值，待压测）。该上限**只计入同步用户导入**（Stream Load、INSERT、以后同步 COPY）。`INSERT ... SELECT` / `INSERT ... FILES()` **同时占用一个查询名额和一个导入名额**；`INSERT ... VALUES` **只占导入名额**。Routine Load **不计入**该上限，走 `background` 调度组，另受 **`[server] max_concurrent_background_loads`**（**默认 4**，初始值待压测）限制。超出仍返回 `ResourceExhausted`，不排队（Stream Load：`Status = "Fail"`，`Message` 写明原因）。阶段 1 没有单独的异步批量作业 API，因此也不占 `max_concurrent_loads`。
- **内存**：口径见 §4.5（已与存储 r3.15 对齐）。错误明细缓冲（#143）计入本次导入用量与 30% 合计，但本身不会触发 `ResourceExhausted`；下面的拒绝判定只看写缓冲（§8.5.3）。单次超过有效上限则提前 flush Segment，不做 spill；不得因 Routine Load 或维护占内存就把正在等待的同步导入变成 `ResourceExhausted`；只有这次同步导入自身就会使同步导入合计超过 30% 时，才对该同步导入返回 `ResourceExhausted`。提前刷出会增加小文件，需在 M6 观察。
- **资源组预留**：阶段 3 资源组用 Classifier 按作业类型分配；现在用 `BeginTxn.kind` / `WriteOptions.source`（存储 r3.15）承担 AR-1 的 `job_kind` 职责（§4.5）。
- 监听地址：默认 `listen_host = "127.0.0.1"`，`root` 空密码只允许本地；阶段 0 无 TLS（MVP §6.1），Basic 认证明文传输，部署文档需说明。

### 5.6 两阶段提交（阶段 1；MVP 预留接口）

- **【已定·项目经理 2026-11-13 决定】** 放阶段 1，面向 Flink / Spark connector；MVP 不实现，但预留接口。
- 两种接口形态：`two_phase_commit: true` header + 后续提交/中止请求；以及 `/api/transaction/{begin,load,prepare,commit,rollback}`（可配合 Flink 实现 exactly-once）。两者不同。
- **接口形态【已定·项目经理 2026-11-13 决定】（P-10）**：阶段 1 以**事务接口**为准（`/api/transaction/{begin,load,prepare,commit,rollback}`）。`two_phase_commit` header 及随后的提交/中止，若能做成同一套 `TxnManager` 上的薄封装，也在阶段 1 一起做；若工作量明显变大，先把事务接口做完并报告项目经理再排 header 形式。
- **MVP 预留清单**（I0、I3）：`TxnState::Prepared`；`TxnManager::prepare(&TxnHandle)` 占位方法（默认返回 `Unsupported`，排除在 M1 接口冻结范围之外，阶段 1 改为 `prepare(h, pending)`）；`PendingCommit` 可序列化但阶段 0 不持久化（S5）；HTTP 路由占位（`/api/transaction/*` 与 `two_phase_commit: true` 返回 `Unsupported`）。label 从 begin 起一直由本 txn 占用，不必另设 Reserved 状态（§3.3）。
- `commit_prepared` 和 `rollback` 是阶段 1 规划，M1 trait 中没有这两个方法。
- 阶段 1 实现要点（存储 r3.15 §5.8）：`prepare(h, pending)` 在全部 `TableWriter.finish()` 完成后执行，用一个批次 `Expect(txns[txn] == PREPARE)` + `Put(txns[txn] = PREPARED{pending, prepared_at, prepared_deadline})`；`commit_prepared` 的 `commit_extras` 改为 `Expect(txns[txn] == PREPARED 字节)`，再走 `Committer.commit`。启动不清理 PREPARED。**`prepared_deadline`**：默认为 `prepare` 时刻加上该事务剩余的 `txn_timeout`，且不超过从 `begin` 起算的 `stream_load_max_timeout`（30m）；超时的 PREPARED 由 `reap_expired` 回滚（P-10 / A-10）。GC 按 `prepared_manifests()` 引用保护，不拖住 `oldest_active_start()`。

### 5.7 列映射表达式与 `where`（实现路径已定；排期为阶段 1）

**【已定·架构师 2026-11-13 确认】** `columns` 中的 `c=expr` 和 `where` 用 `ferrolap-sql`（MySQL 方言）解析，转成 DataFusion `Expr`，由 `ferrolap-load` 自己编译成 `PhysicalExpr`，在 `RecordBatch` 上做投影和过滤。与查询共用同一个函数注册表和类型转换规则，不自写求值器：由调用方注入同一份 `FunctionRegistry` / `SessionState`；`ferrolap-load` 可依赖 datafusion，禁止依赖 `ferrolap-query`（§2.2）。

- 【建议】流程：源列按 CSV/JSON 一律读成 Utf8 的“源 schema”（JSON 的取值规则见 §7.2，不按原生类型解码，#144） → 表达式在源 schema 上求值 → 再按目标列类型转换（§7.4）。`where` 过滤掉的行计入 `NumberUnselectedRows`，不计入过滤率。
- 表达式求值出错（例如函数报错）与类型转换失败的区别：函数计算得到的 NULL 不算转换失败【建议】。
- **【已定·项目经理 2026-11-13 决定】（P-11）**：MVP 只做列名映射；`columns` 表达式与 `where` 放阶段 1。MVP 收到表达式或 `where` 时返回 `Unsupported`。

---

## 6. INSERT INTO ... SELECT 与 FILES() 表函数

### 6.1 INSERT

- `INSERT INTO t [(cols)] VALUES ... / SELECT ...`【已定，MVP §7.1】，由 `ferrolap-query` 的 INSERT `DataSink` 实现；按存储 §9.6 O10，`DataSink` 内部持有 `TableWriter`。
- **事务边界（O10，已定）**：会话中的 coordinator 在语句开始时调用 `TxnManager::begin`，把 `TxnHandle` 和 `WriteOptions` 交给 `DataSink`。`DataSink` 持有 `TableWriter`，成功时用 `finish` 交回 `PendingCommit`，写入失败时调用 `TableWriter::abort`，由 coordinator 调用 `TxnManager::abort`。语句结束时由 coordinator 调用 `Committer::commit`，传入 `TxnManager::commit_extras(&h)`，并按 §4.6.1 处理结果。
- INSERT 也有 TxnId、出现在导入历史和指标中、受 GC 的 PREPARE 保护、计入 `max_concurrent_loads`（A-11：`INSERT ... SELECT` / `INSERT ... FILES()` 同时占用一个查询名额和一个导入名额；`INSERT ... VALUES` 只占导入名额）。类型转换与 NOT NULL / VARCHAR / DECIMAL 检查由 `DataSink` 负责，建议函数放 `ferrolap-types`（S3）。
- INSERT 的严格性：【建议】`INSERT ... VALUES / SELECT` 遇类型转换失败整句失败（MySQL 语义），不受 Stream Load `strict_mode` 影响。`INSERT ... FROM FILES()` 是否提供类似的会话变量【待与项目经理 / SQL 侧对齐，U10】。
- MySQL 的 `BEGIN/COMMIT/ROLLBACK` 被接受但每条语句独立提交【已定，MVP §6.7】。
- **`INSERT ... WITH LABEL`**【已定·项目经理 2026-11-13 决定，U7】**不进 MVP，阶段 1 再加**。
- **Unique / PK 表【已定，D5 / D13】**：阶段 0 对 Unique/PK 表的 `INSERT` 必须返回 `Unsupported`，不得静默按 Duplicate 追加。阶段 1 走与 SQL 相同的全行按键 UPSERT；键冲突为 1062 / 23000。不另发明导入侧 HTTP/SQL 形态（按完整键的 `UPDATE` / `DELETE` 已由查询引擎定稿）。

### 6.2 FILES()

- 语法【已定】：`INSERT INTO t SELECT * FROM FILES('path'='...', 'format'='parquet|csv|json|ndjson')`，**阶段 0 只读本地白名单路径**（`storage.files_allowed_dirs`，默认空）。
- 实现【建议】：DataFusion 文件数据源（`ListingTable`），`LocalFileSystem`（D6）；路径先规范化（解析 `..`、符号链接）再做白名单前缀检查。
- 参数：`path`、`format`（**parquet / csv / json / ndjson**）。`column_separator`【已定】默认 `\t`，本片已打开。省略时用 `\t`。显式传入时按转义解析，至少覆盖字面单字节、`\t` 和 `\xNN`（两个十六进制数字，一个字节）；解析结果不是恰好一个字节时返回错误。多字符分隔符不在本片，待共享解码落地后再与 §7.1 的建议范围对齐。`skip_header` / `enclose` / `escape` 本片不打开。`path` 的 `*` 通配本片不打开。**【已定·项目经理 2026-11-13 决定】（P-5）**：`FILES()` 从 MVP 起支持 JSON/NDJSON，与 Stream Load 共用解码（含 `read_json_by_line`）。JSON/NDJSON 仍是 M6 验收项；本片尚未实现，调用时返回不支持。
- 事务：一条 `INSERT ... FROM FILES()` = 一个导入事务、一次提交；DataFusion 执行分区并行读取，写入侧可能需要多个 `TableWriter`（S11）。
- **阶段 1**：`path` 支持 `s3://`（PM-1，§9），凭证按 AR-3 的 Secret / 默认凭证链。
- **Unique / PK 表【已定，D5 / D13】**：阶段 0 对 Unique/PK 表的 `INSERT ... FILES()` 必须返回 `Unsupported`。阶段 1 走同一套全行按键 UPSERT，键冲突 1062 / 23000。

---

## 7. 格式支持：CSV / JSON / Parquet

### 7.1 CSV

- 解码：arrow-csv（arrow 59.x，与 DataFusion 55.2 的 `^59.2` 一致，main 架构决策文档依赖表）；流式，批大小【建议】8192 行或按字节切分。
- 分隔符：`column_separator` 默认 `\t`，`row_delimiter` 默认 `\n`。这个默认分隔符同时用于 Stream Load 和 `FILES()`，两条路径不得使用不同的默认值。arrow-csv 是否支持任意多字节行分隔符【待实现时核实】；不支持时导入层先按行分隔符切块。
- **`enclose` / `escape`【已定·项目经理 2026-11-13 决定】**：映射到 arrow-csv 的 quote / escape 配置；`enclose` 包围的字段内可以出现列分隔符和行分隔符，因此切块逻辑必须感知引号状态（跨 chunk 的引号字段是测试重点，§15）。
- NULL：`\N` 表示 NULL，空字段表示空字符串【建议】。
- 列数不匹配：计为过滤行，与 `strict_mode` 无关。
- 单行上限：一条物理行（含引号与分隔符，不含行分隔符）最多 **1 MiB**（1,048,576 字节），超出计为过滤行并跳到下一个行分隔符，不缓存其余部分（解析器只保留该行的前 1 MiB）。这类行在错误明细中的写法见 §8.5.2。同一个上限也用于 JSON 的单条记录（§7.2）；不新增配置项。

### 7.2 JSON

**【已定·架构师裁定，议题 [#144](https://github.com/ferrolap/ferrolap/issues/144)】** 本节是 Stream Load `format=json` 的行为规定；`FILES()` 的 JSON/NDJSON 落地时共用本节规则（P-5），不另立行为。记录见 `docs/design/decisions/2026-12-07-stream-load-json.md`。

#### 7.2.1 解码与依赖

- 解码用 **serde_json**（`ferrolap-load` 已直接依赖）。**不使用 arrow-json，也不新增 arrow-json 的直接依赖**（它只作为 arrow 的传递依赖留在锁文件里）。此前写的“arrow-json 原生支持按行对象流”不再作为依据。
- 数字必须保留请求体里的原始字面量文本，不经过 `f64` 往返，否则 DECIMAL / BIGINT 会丢精度。做法：把每个值先读成 `serde_json::value::RawValue`，再按首个非空白字节判断类型。这要求在 `ferrolap-load` 的 `serde_json` 上**打开 `raw_value` feature**；**不开 `arbitrary_precision`**（它会改变整个工作区里 `serde_json::Number` 的表示，影响其他 crate 的 JSON 编码）；也不开 `preserve_order`。不得依赖其他 crate 恰好把 `raw_value` 带进依赖图，必须在 `ferrolap-load/Cargo.toml` 里写明。
- 三种输入（均已定）：
  - 单个对象（`strip_outer_array` 与 `read_json_by_line` 都为 false，默认）：整个请求体是一个 JSON 对象。
  - `strip_outer_array = true`：整个请求体是一个数组，元素是对象。
  - **`read_json_by_line = true`**【已定·项目经理 2026-11-13 决定】：按行对象流（NDJSON），行分隔符是 `\n`；行尾的 `\r` 当作空白。
  - 两个开关同时为 true：解析 header 时拒绝，见 §5.2。
- 字段匹配：键名 = 列名，列名大小写不敏感（`IdentifierPolicy`，MVP §6.8；代码里用 `column_name_matches`）；`jsonpaths` / `json_root` 后续。

#### 7.2.2 值如何写入各列（#144 第 1 项）

JSON 值先变成与 CSV 同样的文本，再走 §7.4 / §8.2 与查询共用的 cast（源列统一是 Utf8，见 §5.7）：

| JSON 值 | 变成的文本 | 说明 |
| --- | --- | --- |
| 数字 | 请求体里的原始字面量，原样不变（`1.10`、`12345678901234567890`、`1e2` 都不改写） | 之后能否转成目标类型由共用 cast 决定，与 CSV 的同一文本一致 |
| 字符串 | 反转义后的内容 | 总是字面文本：内容恰为 `\N` 的字符串**不是** NULL，空字符串是空字符串（与 CSV 中被引号包住的字段一致）。写入 VARBINARY 时取该文本的 UTF-8 字节 |
| `true` / `false` | 文本 `true` / `false` | |
| `null` | SQL NULL | 目标列是 NOT NULL 时过滤该行（与 CSV 的 `\N` 相同） |
| 对象、数组 | 压缩后的 JSON 文本 | 去掉字符串之外的空白，其余原样：键的顺序、重复键、字符串转义、数字字面量都不变；不经过 `serde_json::Value` 往返（`Value` 会排序键并把浮点规范化）。写入 JSON 列时先做深度检查再走共用解析器（深度超过 N，或对象 / 数组经共用解析器的其他失败，则过滤该行，见下）；写入其他类型的列时走 cast |

- **对象或数组写入任一列，只要失败就过滤该行，不受 `strict_mode` 影响，也不写 NULL**（§8.2）。写入非 JSON 列：转换失败即过滤（例：对象写入 INT、DATE、BOOLEAN 列；写入 VARCHAR / VARBINARY 列则能成功，超长仍按 §7.4 过滤）。写入 JSON 列：深度超过 N，或对象 / 数组经共用解析器的其他失败，一律过滤。
- 标量的转换失败按 §8.2 原有规则处理（`strict_mode=false` 且目标列可空则写 NULL，`strict_mode=true` 或目标列 NOT NULL 则过滤）。
- 写入 JSON 列的 JSON 字符串值按“字符串内容”处理，因此内容必须自己是合法 JSON 才能装入（例如 `"abc"` 的内容 `abc` 不是合法 JSON，按 §7.4 属转换失败；要装入 JSON 字符串 `"abc"` 需写成 `"\"abc\""`）。JSON 字符串的内容即使是深层嵌套的 JSON 文本（例如内容为 200 层数组），导入层也不做深度预检查；由共用解析器在第 128 层失败，并按标量规则处理（§8.2：可空且 `strict_mode=false` 时写 NULL）。数字、`true` / `false` 可以直接装入。对象、数组在深度不超过 N 且共用解析器接受时可以装入；否则过滤该行（见下）。
- JSON `null` 只会得到 SQL NULL，不会得到 JSON 的 `null` 值。
- **对象 / 数组写入 JSON 列的深度上限 N = 127【已定·架构师，#144】**。N 是固定常量，不新增配置项。深度定义：该值最外层的对象或数组为 1，每向内一层加 1。在走共用 cast / JSON 解析器之前，导入层只对**实际将写入 JSON 类型列**的对象 / 数组值做深度检查；检查必须迭代，不得按输入深度递归。深度大于 N 时过滤该行，计入过滤率，与 `strict_mode` 无关，绝不写成 NULL。非 JSON 列上的对象 / 数组仍按转换失败规则处理，不做这项深度检查；被忽略的多余键、以及 `columns` 未列出因而不读的列，其值不做深度检查，不影响该行。
- 取 N = 127 是为了与现行共用 JSON 解析器对齐：`ferrolap-load` 写入 JSON 列时用 `serde_json::from_str::<serde_json::Value>`（`convert.rs`）。钉版 serde_json 1.0.154 的 `remaining_depth` 初值为 128，每进入一层对象或数组（含最外层）减 1，减到 0 即失败，因此按上述深度定义最多接受 127 层，第 128 层报 `recursion limit exceeded`。导入层的预检查与这条路径使用同一上限，避免结果分叉。
- 写入 JSON 列时，**对象 / 数组**经共用解析器的其他失败同样过滤该行，不写 NULL，不受 `strict_mode` 影响。对象 / 数组的压缩文本由边界扫描保证语法合法，这里的“其他失败”不包括“非法 JSON 文本”，而是深度检查之后共用解析器仍可能出现的失败。JSON 字符串的内容不是合法 JSON 时，与其他标量一样，仍按 §8.2 原有规则处理（:901、:902）。
- 扫描元素边界、读取 `RawValue`、压缩 JSON 文本、以及上述深度检查，均不得按输入深度递归，须用迭代或显式栈。钉版 serde_json 1.0.154 的 `ignore_value`（`RawValue` 的底层跳过路径）是堆上 scratch 栈的迭代实现，不检查 `remaining_depth`；即便如此，导入层自己的路径仍不得递归。

#### 7.2.3 畸形数据（#144 第 2 项）

| 位置 | 情形 | 处理 |
| --- | --- | --- |
| NDJSON | 一行不是合法 JSON；合法但不是对象（含 `null`、数组、标量）；单行超过 1 MiB（纯空白行除外，见下行） | **过滤行**，计入 `NumberFilteredRows` 和过滤率 |
| NDJSON | 空行或只含空白的行，包括正文末尾的换行，以及超过 1 MiB 的纯空白行 | **跳过**，不算过滤行，也不计入总行数。超长纯空白行必须流式跳过，不得整行缓冲 |
| 数组 | 元素是合法 JSON 但不是对象 | **过滤行** |
| 数组 | 元素不是合法 JSON（一律事务失败）；外层不是数组；`]` 之后还有非空白内容；数组未闭合。空体见 §7.2.5 | **事务失败**（abort，`Fail`） |
| 单对象 | 语法错误；请求体不是对象；对象之后还有非空白内容（例如两个对象连写）。空体见 §7.2.5 | **事务失败** |

- 过滤行与 `strict_mode` 无关（与 CSV 的列数不匹配相同），计入 `NumberFilteredRows`，记录错误样本，参与 `max_filter_ratio` 的提前失败判定（§8.3）。
- 错误样本里的行号：NDJSON 用从 1 开始的物理行号（空行也占行号）；数组用元素序号（从 1 开始）。预览取原文前若干字节，截断方式与 CSV 一致。
- 请求体中的非法 UTF-8 属于语法错误，按所在位置处理。

#### 7.2.4 键与列（#144 第 3、4 项）

- **缺键**：该列取 NULL。目标列是 NOT NULL 时，该行被过滤（“NULL 写入 NOT NULL 列”，§8.1）。当前列元数据没有“列默认值”，CSV 对没有列出的列也是取 NULL，因此 JSON 与它一致；日后若加入列默认值，缺键与 CSV 未列出的列同时改用默认值，不另立规则。
- **多余键**（表里没有对应列的键）：忽略，不报错、不计数。
- **大小写折叠后撞车的两个键**（包括完全相同的重复键，例如 `{"a":1,"A":2}`）：过滤该行，原因写“重复键”。
- **`columns`**：本片只接受列名，作为**要装入的列的子集**，与 CSV 的 `columns` 共用同一套名字解析：列名按大小写不敏感匹配；名字不存在返回列不存在错误（`ColumnNotFound`）；名字重复返回 `InvalidArgument`；这些错误都在解析 header 时给出，此时尚未占 label。列表的顺序对 JSON 没有意义，只决定集合。
  - 列表里的列按键取值（缺键为 NULL）；**没有列出的列取 NULL，即使 JSON 里有对应的键也不读**（与 CSV 没有列出的列同样处理）。没有列出的列是 NOT NULL 时，每一行都会被过滤，这与 CSV 一致，不在解析 header 时额外检查。
  - 含 `=` 的表达式（`col=expr`）在本片对 JSON 同样返回 `Unsupported`，与 CSV 相同，阶段 1 才做（§5.7）。
  - 没有 `columns` 时，所有表列都按键取值。

#### 7.2.5 空请求体（#144 第 6 项）

三种模式下，**空请求体**或**只含空白的请求体**都是 0 行成功：`NumberTotalRows = 0`，`Status = Success`。它与 CSV 空请求体的行为完全一致：照常开启事务并提交，提交会产生一个没有数据文件的新表版本（版本号加 1）。数组模式下 `[]` 同样是 0 行成功。

#### 7.2.6 记录大小与流式解析（#144 第 7 项）

- 单条记录上限沿用 CSV 的 **1 MiB**（1,048,576 字节；恰为该值可以通过，超过才算超限），**不新增配置项**。计法按输入形态分开：
  - 单对象请求体和数组元素：从第一个非空白字节算起，到该记录结束，不含前后的空白和记录之间的逗号。
  - NDJSON：按物理行的原始字节计，不含行结束符。行结束符是 `\n`，以及紧挨在它前面的那个 `\r`（与 §7.2.1 把行尾 `\r` 当作空白一致，无条件排除）。行内其余空白一律计入，不裁掉行首或行尾空白。这与 CSV 不同：CSV 默认行分隔符是 `\n`，行尾的 `\r` 会计入物理行。
- NDJSON 的一行超过上限：若该行只含空白，仍按空行跳过、不计数，实现必须流式跳过、不得整行缓冲；否则为过滤行，并跳到下一个 `\n`，不缓存其余部分（与 CSV 的超长数据行相同）。这类行在错误明细中的写法见 §8.5.2。
- 单对象请求体超过上限，或数组中的某个元素超过上限：**事务失败**。超过的那一刻就失败，不继续读取后面的字节。
- **外层数组必须流式拆分元素，不得把整个请求体读进内存。** 请求体上限是 `http.stream_load_max_bytes = 10GB`（§5.1），数组模式下导入层要自己做一个跨 chunk 的元素边界扫描：记录字符串与转义状态和括号深度，在最外层逗号处切出一个元素，再交给 serde_json 解析；内存最多只缓存一个未完成的元素（≤ 1 MiB）和当前批。serde_json 的流式反序列化只处理“连续的多个顶层值”，不能直接用在外层数组上。
- 批的切分沿用 §7.1：每批 8192 行**或**按字节切分，取先到者，避免一批里全是接近 1 MiB 的记录。
- 请求体累计字节数超过 10GB 仍是事务失败，与 CSV 共用同一处检查。


### 7.3 Parquet

- `FILES()`：MVP 支持 Parquet，并自 MVP 起支持 JSON/NDJSON（P-5）【已定】。
- Stream Load：**不做 Parquet**【已定·项目经理 2026-11-13 决定，P-5】；Stream Load 只做 CSV/JSON。Parquet 只走 `FILES()`。

### 7.4 类型转换（输入 → 表类型）

**【已定·架构师 2026-11-13 意见】** 类型转换规则与查询共用（DataFusion `cast` 加 Ferrolap 的 MySQL 兼容规则），不在导入层另写一套。导入层只负责：逐行判定“转换失败”、按 `strict_mode` 决定写 NULL 还是过滤（§8.2）、记录错误样本。

| 表类型（MVP §6.5） | 规则（建议，最终以查询侧共用规则为准） |
| --- | --- |
| BOOLEAN | `true/false/1/0`（大小写不敏感） |
| 整数 | 十进制；**溢出视为转换失败**（例如 `2000` 转 TINYINT 得 NULL，按 strict_mode 处理） |
| FLOAT/DOUBLE | 标准浮点文本 |
| DECIMAL(p,s) | 非数字文本 → 转换失败；整数位超出精度时 Ferrolap 的处理（过滤 / 报错）【待定，U5】；小数位超出 scale 时舍入还是过滤【U5】 |
| DATE / DATETIME | `YYYY-MM-DD`、`YYYY-MM-DD HH:MM:SS[.ffffff]`；`timezone` 待对齐 |
| CHAR/VARCHAR(n) | 超长 → 过滤行，与 strict_mode 无关；**按 utf8mb4 字符计长**（最多 4n 字节，**【已定·架构师 2026-11-13 确认】**）。检查在导入层，检查函数放 `ferrolap-types`，sql / storage / load 共用 |
| JSON | 校验是否为合法 JSON【建议】；非法 → 转换失败。来自 JSON 请求体时，字符串值取反转义后的内容再校验；数字、布尔的文本本身即合法 JSON。对象、数组的文本本身语法合法，但写入 JSON 列时还须深度 ≤ N（N = 127，§7.2.2）；超限或对象 / 数组经共用解析器的其他失败一律过滤该行，不写 NULL（§8.2）。JSON 字符串内容不合法仍按标量规则（§8.2） |
| VARBINARY | CSV 中的编码方式【待对齐】 |

---

## 8. 错误处理、strict_mode、过滤行与 max_filter_ratio

### 8.1 错误分类

| 类别 | 例子 | 处理 |
| --- | --- | --- |
| 请求级 | 认证失败、库表不存在、header 非法/不支持（含 `strip_outer_array` 与 `read_json_by_line` 同时为 true，以及 CSV/JSON 专用 header 互斥，§5.2）、label 已存在、`max_concurrent_loads` 超限 | 不开始事务或立即 abort；`Fail` / `Label Already Exists` |
| 行级数据质量 | 列数不对、类型转换失败（strict_mode=true）、转换得 NULL 写入 NOT NULL 列、超长 | 计入 `NumberFilteredRows`，记录错误样本，继续导入 |
| JSON 记录级（#144） | NDJSON 的坏行、非对象行、超 1 MiB 行（纯空白超长行除外，仍跳过；明细中的原文列见 §8.5.2）；数组中的非对象元素；大小写折叠后撞车的键；缺键使 NOT NULL 列为 NULL；对象 / 数组写入任一列失败（含写入 JSON 列时深度超过 N 或共用解析器失败，以及写入非 JSON 列时转换失败） | 计入 `NumberFilteredRows`，记录错误样本，继续导入；与 `strict_mode` 无关。空行跳过，不计数 |
| 事务级 | 超时、请求体超限、客户端断开、存储写入失败、`ResourceExhausted`、提交冲突重试用尽、提交前文件核对失败、过滤率超限 | abort；`Fail` + `Message` |
| JSON 整体语法（#144） | 单对象请求体或外层数组的语法错误（一律事务失败）；形态不符（要数组却得到对象，反之亦然）；`]` 或对象之后还有非空白内容；单对象请求体或数组元素超过 1 MiB。空体见 §7.2.5 | abort；`Fail` + `Message`（已读入并写入的行随事务回滚） |

### 8.2 strict_mode（【已定·项目经理 2026-11-13 决定】支持，默认 false）

Ferrolap 对应规则（strict_mode 作用于 Stream Load；阶段 1 的批量导入与 Routine Load 同样提供该属性）：

| 源值 | 转换结果 | 目标列 | strict_mode=false（默认） | strict_mode=true |
| --- | --- | --- | --- | --- |
| `\N`（NULL） | NULL | 可空 | 写 NULL | 写 NULL |
| `\N`（NULL） | NULL | NOT NULL | **过滤** | **过滤** |
| 非 NULL，转换成功 | 值 | 任意 | 写入 | 写入 |
| 非 NULL，**转换失败**（非数字文本、整数溢出、非法日期、非法 JSON） | NULL | 可空 | **写 NULL**（不计入过滤行） | **过滤** |
| 非 NULL，转换失败 | NULL | NOT NULL | **过滤**（NULL 进 NOT NULL 列） | **过滤** |
| 列数不匹配、VARCHAR 超长 | — | 任意 | 过滤（与 strict_mode 无关） | 过滤 |
| JSON 的对象 / 数组写入任一列失败（#144；含写入 JSON 列时深度超过 N 或共用解析器失败，以及写入非 JSON 列时转换失败） | NULL | 任意 | **过滤**（不写 NULL） | **过滤** |
| 表达式（`columns` 中的函数）结果为 NULL | NULL | 可空 / NOT NULL | 不算转换失败；NOT NULL 列则过滤 | 同左 |
| DECIMAL 整数位超范围 | — | — | 【待实测，U5】 | 【待实测，U5】 |

- 实现【建议】：对每一列执行共用的 cast 后，计算“源非 NULL ∧ 结果 NULL”位图作为转换失败掩码；strict=true 时据此过滤并记录错误；strict=false 时保留（值已是 NULL）。最后对 NOT NULL 列计算“结果 NULL”掩码并过滤。两个掩码都用 arrow 的 `is_null` / `and` / `filter` 内核。
- strict_mode=false 下被写成 NULL 的行**不计入** `NumberFilteredRows`，因此不会触发 `max_filter_ratio`；【建议】另计一个指标 `ferrolap_load_null_converted_rows_total`（及可选的响应扩展字段），方便发现静默转换。警告字段本身已按 U9 定为 `Message` 追加 + `Warnings`。

### 8.3 max_filter_ratio（【已定】支持；默认 0）

- 计算：`Filtered / (Filtered + Loaded)`，`Unselected Rows`（`where` 过滤）不计入；与 r0 引用的 `Filtered / (Total - Unselected)` 等价。超过阈值则导入失败。默认 0。
- 判定时机：**【已定·项目经理 2026-11-13 决定】（U3）**过滤率中途超限就**提前失败**（不必等请求体读完）。
- 精度与存储（r6.3）：用户给出的十进制小数（`0`～`1`）在入口转成整数 **ppm**（百万分比，`0`～`1,000,000`）后保存和比较，接入自有值（`RoutineLoadJob` 等）不存浮点数。取整规则：超过 6 位的小数**向下截断**到 1e-6（偏严格：阈值只会变小，不会放宽）；不接受科学计数法；小于 0、大于 1 或不是十进制小数 → `InvalidArgument`（1210 / HY000）。Routine Load 默认 `1.0` 即 1,000,000。判定用整数运算：`filtered × 1,000,000 > max_filter_ratio_ppm × (filtered + loaded)` 时超限（中间值用 `u128`，不会溢出），`filtered + loaded = 0` 时不超限。

### 8.4 Message 内容

`Fail` 时 `Message` 给出：原因分类、前 10 条【建议】错误样本（行号、字段、原因、截断后的原文）；响应带 `ErrorURL` 时，`Message` 不另加提示文字；有警告时追加警告（§5.3）。

### 8.5 错误日志 ErrorURL（【已定·项目经理 2026-11-13 决定】最小版：返回前 N 条错误行；细节【已定·架构师，#143】）

最小版：每个导入只保存前 N 条错误行，超出部分只计数不保存。以下细节按议题 #143 裁定，记录见 `docs/design/decisions/2026-12-11-stream-load-errorurl.md`。

#### 8.5.1 存放位置与写入节点

- 路径：`<存储根>/load_error_log/<txn_id>.log`。存储根即存储设计 §5.1 的 `<storage root>`：`local` 后端为 `<data_dir>/storage`，`s3` 后端为 `s3://bucket/prefix`，`memory` 后端为进程内存。txn_id 用十进制，不补零。存储设计 §5.1 的布局中登记了这一顶层目录。
- 由执行这次导入的节点写入，create-only，一次写成，之后不修改。写入时机见 §8.5.4。
- 不写 `<data_dir>/load_error_log/`（原【建议】）：阶段 1 计算节点无持久状态，其他节点读不到本地目录。写入表存储所用的对象存储后，单机与存算分离共用一套实现；`local` 后端下文件实际位于 `<data_dir>/storage/load_error_log/`。
- 不放表前缀 `db_<db_id>/tbl_<table_id>/` 下：按表 GC 把表前缀下不在 `snapshot/`、`manifest/` 的对象当作数据文件；DROP TABLE 后整个前缀被删除，明细会早于保留 3 天的事务记录消失。无主前缀 GC 只进入 `db_<数字>` 顶层前缀，不会访问 `load_error_log/`。

#### 8.5.2 文件格式

UTF-8 文本，`\n` 分行。下例中列之间是真实制表符；原文中的制表符按转义规则写成 `\t`：

```text
# ferrolap-load-error-log v1	txn_id=1003	db_id=1	table_id=7	label=orders_20261113_001	format=csv	filtered=4	saved=4
2	column count mismatch (3 != 2)	2,alice,extra
5	conversion failed for column 'id'	abc\tBob
9	NULL into NOT NULL column 'name'	9\t\\N
12	malformed row (row exceeds byte limit); retained 1024 of > 1 MiB bytes	xxxx...
```

- 首行以 `# ` 开头，字段以制表符分隔：格式版本 `v1`、`txn_id`、`db_id`、`table_id`、`label`、`format`（`csv` 或 `json`）、`filtered`（过滤行总数）、`saved`（保存条数）。
- 明细行：`<行号>\t<原因>\t<原文>`。
- **行号**：与 `Message` 中错误样本的行号相同，取自 `CsvRow.line`。
  - CSV：从 1 开始的记录序号，每遇到一个不在引号内的行分隔符（或请求体结束）加 1。被 `skip_header` / `skip_lines` 跳过的行也计数，所以 `skip_header: 1` 时第一条数据行的行号是 2。引号内的行分隔符不结束记录，含这种换行的记录只算一条，行号仍按记录计。
  - NDJSON：从 1 开始的物理行号，空行也占行号。
  - JSON 数组：从 1 开始的元素序号。单对象 JSON 请求体为 1。
- **原因**：与 `Message` 样本中的原因相同，但去掉末尾附带的原文预览。
- **原文**：该行或记录在请求体中的原始字节，不含行分隔符。未超过 1 MiB 的记录按原样保存，单条最多 1 MiB；这与样本所用的 200 字节预览不同。
- **超过 1 MiB 的记录**：只有 CSV 行与 NDJSON 行会作为过滤行出现（§7.1、§7.2.6）；单对象请求体或数组元素超过 1 MiB 是事务失败，不产生过滤行。这类行的明细：
  - 原因写 `malformed row (row exceeds byte limit); retained <n> of > 1 MiB bytes`，其中 `<n>` 是原文列实际写入的前缀字节数。前半段与 `Message` 样本一致；解析器不统计超限行的总长度，所以总长度写“> 1 MiB”，不写具体字节数。
  - 原文列**只写**解析器**实际保留的前缀**，最多取前 **1 KiB**（1,024 字节，常量），不追加任何标记。
  - **是否截断以原因列为准**：原因列末尾带 `; retained <n> of > 1 MiB bytes` 的行，其原文列是被截断的前缀。原文本身即使以同样的文字结尾，也不会改变原因列，因此不会混淆。
  - 前缀按字节截取，可能截在多字节字符中间，截断处按下面的转义规则写成 `\xHH`。
  - 实际保留的前缀：CSV 解析器在 `raw` 达到 1 MiB 后不再追加（`csv.rs`），保留前 1 MiB，明细取其中前 1 KiB；NDJSON 超过上限时只保留前 200 字节（`json.rs`），明细写这 200 字节；若没有保留任何字节，原文列为空，原因列写 `; retained 0 of > 1 MiB bytes`。
  - 不为明细额外缓冲超限行的其余部分，不改变“不缓存其余部分”的流式要求。
- **转义**（原因列、原文列与首行 label）：`\` → `\\`，制表符 → `\t`，换行 → `\n`，回车 → `\r`；其他小于 0x20 的字节、0x7F 以及非法 UTF-8 字节逐字节写成 `\xHH`（两位大写十六进制）。原因中可能含列名，列名可以含制表符或换行，因此原因列同样转义。每条明细恰好占一行、恰好三列。
- 原文只做转义，不做脱敏。§9.3 的“ErrorURL 一律脱敏”针对 FILES() 读 S3 的凭证，Stream Load 请求本身不带对象存储凭证。
- 明细按原始行序排列。

#### 8.5.3 单次上限、截断与内存

- 每次导入最多保存前 **1000** 条过滤行，且明细文件（含首行与末尾标记）编码后不超过 **64 MiB**，先到者为准。两者都是常量。原【建议】的可配置 N 与 `http.load_error_log_max_rows` 不采用。
- 达到上限后不再保存后续过滤行，仍照常计数。加入下一条会使文件超过 64 MiB 时不保存这一条，也不保存半条。过滤率提前失败时，明细只包含失败判定之前（含判定的那一条）的过滤行。
- 截断时的警告文字为 `error log truncated: saved <已保存条数> of <过滤行总数> filtered rows`：
  - 响应 `Warnings` 追加这条文字，并按 U9 同时追加到 `Message` 末尾。
  - 明细文件末尾追加一行 `# truncated: saved=<已保存条数> filtered=<过滤行总数> limits=rows:1000,bytes:67108864; error log truncated: saved <已保存条数> of <过滤行总数> filtered rows`。
  - 截断不改变 `Status`。
- **内存**：明细缓冲指从某行被过滤起、到明细写入完成为止，为明细保留的内容：未超过 1 MiB 的过滤行保留整行原文，超过 1 MiB 的行保留其前缀（最多 1 KiB），加上编码所需的副本。合计最多 64 MiB，另受 1000 条与每个超限前缀 1 KiB 的限制。
  - 现行代码在发出行时丢弃 `raw`，`CsvRow` 只保留 200 字节 `preview`（`csv.rs`，JSON 同样经 `preview_of`）。按 §8.5.2 保存整行原文，需要把过滤行的原文保留到明细写入，这部分就是明细缓冲的主体；`Message` 样本仍只用 200 字节预览。
  - 明细缓冲计入本次导入的内存用量，与写缓冲一起对照本次导入的单次有效上限（§4.5：`min(请求头 load_mem_limit 或 storage.load_memory_quota, 进程内存 × storage.load_memory_limit)`），并计入用户导入合计 30%（`storage.load_memory_global_limit`），用于记账与准入余量。
  - 明细缓冲**本身不会触发 `ResourceExhausted`**。§4.5 / §5.5 中“只有这次同步导入自身就会使同步导入合计超过 30% 时才返回 `ResourceExhausted`”的判定只针对写缓冲，明细缓冲不参与该判定；明细缓冲也不能靠提前 flush 释放。它使本次导入的用量超过单次有效上限或合计上限时，不因此让导入失败，也不丢弃已收集的明细。
  - 明细写完或导入结束后立即释放。

#### 8.5.4 何时保存与返回

- 只记录计入 `NumberFilteredRows` 的行（§8.1 行级数据质量、JSON 记录级）。`strict_mode=false` 下写成 NULL 的转换失败不记录；跳过的头部行与 JSON 空行不记录。
- **写入顺序：先写明细，再写终态批次。** 行处理结束（请求体读完，或中途失败，例如 `max_filter_ratio` 超限、超时、客户端断开、存储写入失败、JSON 整体语法错误）后，在写入使事务进入 VISIBLE 或 ABORTED 的终态批次之前，若本次已判定至少一条过滤行，执行导入的节点写 `<存储根>/load_error_log/<txn_id>.log`。这与现行实现一致：提交前 `commit_extras_with_ext` 编码 `ext`（`execute.rs`），abort 时 `abort_with_ext` 编码 `ext`，都在进入终态之前。
- **写入时限（N1）**：明细写入受本次导入的事务 deadline 约束。deadline 为 begin 时刻加本次有效 `timeout`：`timeout` 默认 10 分钟，上限为 `min(http.stream_load_max_timeout, storage.txn_timeout)`，即 30 分钟（§3.5）；writer 的 `WriteOptions.deadline` 也取 begin 加本次 `timeout`。写入的时限为 **min(deadline 剩余时间，30 秒)**。
  - 30 秒是固定常量，不新增配置项。它足以写出最多 64 MiB 的对象，同时把对象存储变慢或挂起时拖住响应、占用 `max_concurrent_loads` 名额的时间限制在 30 秒内。
  - 终态批次（提交或 abort）本身不受这 30 秒限制，按既有规则执行；写明细最多用到 deadline，因此不会因为写明细而使事务越过 deadline。若写入用尽了剩余时间，随后的终态批次按既有的 deadline 规则处理，与没有明细时相同。
  - 写入超过时限即取消，按明细写入失败处理：`error_log_ref` 为空串，响应省略 `ErrorURL`，`Warnings` 追加 `error log not saved: timeout`，并按 U9 同时追加到 `Message` 末尾；导入结果和 `Status` 不变。超时后写入仍可能在对象存储上完成，留下的文件按下面“终态批次失败或结果不明”一条处理。
  - 行处理结束时 deadline 已经过去（例如本次导入本来就因超时失败）：不写明细，导入按既有超时规则失败，该规则优先。`error_log_ref` 为空串，响应省略 `ErrorURL`，不追加 `error log not saved` 警告。
  - 明细写入成功：随后的终态批次在 `ext` 中记 `error_log_ref` = txn_id 的十进制字符串；响应带 `ErrorURL`。
  - 明细写入失败：`error_log_ref` 为空串；响应省略 `ErrorURL`，`Warnings` 追加 `error log not saved: <原因>`，并按 U9 同时追加到 `Message` 末尾。导入结果和 `Status` 不变。
  - 终态之后不再写明细，也不再修改 `ext`（§4.6.3“终态记录不可再变”）。
- **终态批次失败或结果不明**：包括提交冲突后 abort（如 `LabelTaken`）、abort 批次失败、提交结果不明，以及写明细之后、终态批次之前进程崩溃。崩溃时事务停在 PREPARE，客户端收不到响应；重启后由启动恢复 `TxnManager::recover_on_startup()` 把所有 PREPARE 事务置为 ABORTED（§3.6），未重启而超过 deadline 的 PREPARE 由 `reap_expired` 置为 ABORTED（§3.5）。此时明细文件可能已经写好，而事务记录中没有 ref，或者事务最终状态与预期不同。这类文件不单独删除，由保留期清理按文件自身的写入时刻删除；在保留期内，下载仍按 §8.5.6 的规则返回它。文件由 txn_id 唯一确定，内容只属于这一次导入，不会与其他导入混淆。提交冲突后 abort 的导入同样保留明细。
- **返回 `ErrorURL` 的条件**：明细写入成功，不论最终 `Status` 是 `Success` 还是 `Fail`。包括成功且有过滤行（`max_filter_ratio` 放宽后）、因 `max_filter_ratio` 超限提前失败，以及已有过滤行之后因其他原因失败。事务失败或中止不删除明细。
- **不返回**的情况：没有过滤行；事务尚未开始的失败（库表不存在、header 非法、`Label Already Exists`、并发超限等）；明细写入失败。`Label Already Exists` 响应中的 `TxnId` 属于先前的导入，本次不返回 `ErrorURL`。
- `error_log_ref` 只作记录，下载不读它（§8.5.6）。

#### 8.5.5 保留与清理

- 保留 **3 天**（常量），从明细文件写入时刻算起，与 label 保留期一致。
- 到期后下载返回 404，即使文件尚未删除；按对象 `last_modified` 判断。因此清理的执行频率不影响到期语义。
- **清理并入现有存储 GC**：在按表 GC 的后台循环中执行，该循环在启动恢复返回后先跑首轮，此后每 24 小时一轮。每轮列举 `load_error_log/`，删除 `last_modified` 距今已满 3 天的 `.log` 对象。删除失败只记日志，下一轮重试。多节点重复删除是幂等的。
  - 不放进 `staging_gc.rs` 的 `#<n>` 清理：它只挂接 `local` 后端，按本地目录遍历，只处理 `#<n>` 文件；`s3` 与 `memory` 后端上的明细需要经 `ObjectStore` 列举和删除，按表 GC 循环已经持有这份 `ObjectStore`。
  - `load_error_log/` 下遗留的 `#<n>` 暂存文件（仅 `local` 后端写入中断时可能留下）沿用存储 GC 已有的 `#<n>` 清理，它遍历整个存储根；不另设删除规则。
- DROP TABLE / DROP DATABASE 不提前删除明细。

#### 8.5.6 URL 与鉴权

- `GET /api/_load_error_log?file=<txn_id>`。`file` 为 txn_id：全局唯一、永不复用。不用 label：label 只在库内唯一，不同库可同名，ABORTED 后立即可复用。不用随机令牌。
- 响应中的 `ErrorURL` 为相对路径 `/api/_load_error_log?file=<txn_id>`，不带主机和端口：服务端不知道客户端应使用的对外地址，按请求 `Host` 头拼接会把客户端可控的值写进响应。
- 认证与 Stream Load 相同，HTTP Basic；URL 中不放令牌。

| 情况 | HTTP 状态 |
| --- | --- |
| 缺少或错误的 Basic 凭证 | 401 |
| `file` 缺失、不是十进制 `u64`，或有多余查询参数 | 400 |
| txn_id 对应的事务不存在或不是 Stream Load 事务；明细文件不存在；或明细已到期 | 404 |
| 对象存储读取失败 | 500 |
| 成功 | 200，`Content-Type: text/plain; charset=utf-8`，`Content-Disposition: attachment; filename="load_error_log_<txn_id>.log"`，`X-Content-Type-Options: nosniff` |

- 服务端按 `TxnManager::get(txn_id)` 核对事务存在且 `kind = StreamLoad`，再按 txn_id 拼路径并读取文件。**是否返回内容只看文件是否存在且未到期，不读 `error_log_ref`**，也不看事务最终是 VISIBLE 还是 ABORTED。因此终态批次失败而留下的文件在保留期内仍可下载。
- 成功响应**流式返回**：对象存储的 `get` 结果可以转成字节流（`GetResult::into_stream`），HTTP 层以流式响应体逐块发送，不把整个文件（最多 64 MiB）读进内存。
- 当前没有权限模型，任意已认证用户可下载。原【建议】“只允许该导入所在库的有权限用户读取”等权限模型落地后再实现。
- 下载不占 `server.max_concurrent_loads` 名额。
- `Label Already Exists` 的重复请求不返回 `ErrorURL`；丢失首次响应的客户端需要自己保存首次响应中的 `TxnId` 才能下载。

#### 8.5.7 单机与存算分离

- 阶段 0（单机）：同一进程写入并提供下载。`memory` 后端的明细随进程退出丢失。
- 阶段 1（存算分离）：执行导入的节点写入共享对象存储；下载请求到达任何一个对外提供 HTTP 的节点时，该节点读事务记录、从共享对象存储读取并直接返回，不转发、不重定向。
- 全量错误日志与分页仍不在 MVP。

---

## 9. 对象存储批量导入（阶段 1）

> **【已定·项目经理 2026-11-13 决定】** 对象存储批量导入 = 同步的 `FILES()` 读 S3 + `INSERT ... SELECT`，放阶段 1。不实现 Broker 进程。阶段 1 **不另做**异步批量作业，也不做 Broker Load 式作业队列（P-2）。已定的「服务端攒批」仍在阶段 1，但那不是异步作业 API。

### 9.1 形态

- 基本形态：`INSERT INTO t SELECT ... FROM FILES('path'='s3://bucket/prefix/*.parquet', 'format'='parquet', 'credential'='my_secret')`（参数名【建议】）——同步执行，一条语句一个导入事务、一次提交，复用 §6.2 路径。
- **不另提供**异步作业（不做 `LOAD LABEL ... WITH S3` 或 `SUBMIT TASK AS INSERT ...` 这类作业队列，P-2）。进度查看复用同步语句结果与 `SHOW LOAD`（按 label / 事务记录）。

### 9.2 与存储后端阶段的关系

- MVP §2.2：远端对象存储**作为表存储后端**的生产化在阶段 3。阶段 1 的 `FILES()` 读 S3 只把 S3 当**外部源**读取（object_store 的 S3 实现），不改变表存储后端。CI 中已有 MinIO 兼容测试（MVP §8），可复用。

### 9.3 凭证（【已定·架构师 2026-11-13 意见】）

- 凭证作为 catalog 中的 **Secret** 对象存入 `MetaStore`；信封加密：每个 Secret 用 AES-256-GCM 加密；主密钥由 `[security] master_key_file` 或环境变量提供（环境变量名待定），后续可接 KMS。
- `SHOW`、日志、错误信息、ErrorURL 一律脱敏。
- 优先支持不落盘方式：AWS 默认凭证链、IAM role（此时 `FILES()` 不需要 `credential` 参数）。
- **MVP 只写设计、预留接口，阶段 1 随 `FILES()` 读 S3 落地。** 阶段 1 落地时与元数据工程师对齐 Secret 对象类型、DDL（例如 `CREATE SECRET`，语法待对齐）和键空间。

### 9.4 其他要点

- 大量文件：一条语句一个事务；文件数很多时是否按批拆成多个事务【待评审】。
- 失败重试：同步 `INSERT` 失败后整体重试；阶段 1 提供 `WITH LABEL`（U7）后可按 label 幂等。

### 9.5 验收（草案）

MinIO 上的 Parquet/CSV 批量导入行数一致；凭证经 Secret 与 IAM/默认凭证链两种方式都可用；`SHOW` 与日志中看不到明文凭证；导入中途 kill 后无可见的部分数据。

---

## 10. COPY INTO 与 Stage（阶段 2）

> **【已定·项目经理 2026-11-13 决定】** `COPY INTO` / Stage 放阶段 2（`ce8718c` 的 PR 描述已被后续提交取代；main 架构决策文档第 7 节与路线图同为阶段 2；术语表 §2.5 同）。以下为设计草案，语法细节【待对齐】。

### 10.1 Stage 对象

| 类型 | 含义 | 存放 |
| --- | --- | --- |
| 内部 Stage | Ferrolap 管理的对象存储前缀，例如 `<storage root>/_stage/<stage_id>/` | 与表数据同一个 `ObjectStore`；不受表快照 GC 管理 |
| 外部 Stage | 用户的 S3/GCS/Azure/本地路径 + 凭证 + 默认文件格式 | catalog 中只存 URL、格式选项和 **Secret 引用**（AR-3） |
| 用户 Stage（`@~`） | 每个用户一个内部 Stage | 更后 |

catalog 新对象：键与类型由元数据 `CatalogStore` / `MetaKeys` 提供（`c/stage/`、`c/stagen/`，§4.6.2）；值格式由接入定义。草案：`StageMeta { stage_id, db_id（全局 Stage 写 0）, name, kind, url, file_format, secret_ref, created_at }`（M2 / M6 已定）。

### 10.2 语法（草案）

```sql
CREATE STAGE my_stage [URL = 's3://bucket/path/' CONNECTION = (SECRET = my_secret)] [FILE_FORMAT = (TYPE = CSV ...)];
LIST @my_stage [PATTERN = '.*\.parquet'];
REMOVE @my_stage/path;
COPY INTO t FROM @my_stage[/path]
    [FILES = ('a.csv', ...)] [PATTERN = '...']
    [FILE_FORMAT = (TYPE = PARQUET | CSV | NDJSON ...)]
    [ON_ERROR = ABORT_STATEMENT | CONTINUE | SKIP_FILE]
    [FORCE = TRUE | FALSE];
```

- 上传到内部 Stage：【建议】`PUT /api/stage/{stage}/{path}`（复用 Stream Load 的认证与流式请求体）。
- `ON_ERROR` 与 `max_filter_ratio` / `strict_mode` 的映射【待对齐】。

### 10.3 去重（COPY INTO 的幂等）

- 每张表维护已加载文件记录：键为 `l/copy/{table_id}/{stage_id}/{path_hash}`，值为接入定义的 `CopyRecord { path, etag, size, mtime_ms, txn_id, loaded_at }`（无 ETag 写空串，无 size / mtime 写 0）（§4.6.3），放在 `MetaStore`，保留期可配置，经 `l/copyexp/` 清理。
- **与数据在同一个提交批次写入**（接入 extras 并入 `CommitExtras`，§4.6.1），否则崩溃后会重复加载或漏记。
- 一条 `COPY INTO` = 一个事务 = 一次快照提交。按 M6 批次上限，单事务建议 **≤ 400 个文件**，超出则切成多个事务。同名不同 ETag 视为新文件。

### 10.4 执行

复用 `FILES()`（阶段 1 已支持 S3）的读取路径和导入层的转换、错误处理；文件列表来自 Stage 列举 + 去重过滤。

### 10.5 验收（草案）

同一批文件重复 `COPY INTO` 只导入一次；“写完数据、提交前”注入 kill 后重启再执行仍恰好一次；`FORCE = TRUE` 重导；外部 Stage（MinIO）通过。

---

## 11. Kafka Routine Load 与 exactly-once（阶段 1）

> 阶段 1【已定】（架构决策文档路线图；MVP §2.2 非目标）。以下为设计草案。

### 11.1 模型

Routine Load 作业拆成若干任务，**每个任务是一个独立事务**；支持 exactly-once。`property.*` 直接引用 librdkafka 配置。

| 对象 | 内容 | 存放 |
| --- | --- | --- |
| `RoutineLoadJob` | job_id、db、目标表、topic、broker 列表、Kafka 分区、格式与列映射、`strict_mode` / `max_filter_ratio`、批阈值（`max_batch_interval` / `max_batch_rows` / `max_batch_size`）、`max_error_number`、状态（NEED_SCHEDULE / RUNNING / PAUSED / STOPPED / CANCELLED）、`epoch`、SASL/TLS 的 Secret 引用 | `MetaStore`（键 `l/rl/job/` 由元数据提供，值格式由接入定义，§4.6；M2 已定） |
| 进度 | `l/rl/prog/{job_id}/{partition}` = 下一条要读的 offset（接入定义） | `MetaStore`，与表头同一提交批次 |
| 任务 | 一次“拉一批 → 写文件 → 提交”；label = `rl_<job_id>_<epoch>_<seq>` | 内存 + `txns` |

SQL（语法子集）：`CREATE ROUTINE LOAD db.job ON t [COLUMNS ...] PROPERTIES(...) FROM KAFKA(...)`、`PAUSE / RESUME / STOP ROUTINE LOAD FOR job`、`SHOW ROUTINE LOAD [FOR job]`、`SHOW ROUTINE LOAD TASK`。

### 11.2 exactly-once 的实现

```text
task 开始：读取 MetaStore 中 rl_progress[job, p]（每个分配给本任务的 Kafka 分区）
  → Kafka fetch：从 next_offset 开始（assign 方式，不依赖消费组 rebalance）
  → 解码、转换、过滤、TableWriter.write（直到批阈值或超时）
  → TableWriter.finish() → PendingCommit
  → extras = TxnManager.commit_extras(&h)
  → extras.expects += [ Expect(rl_job[job].epoch == my_epoch),
                        Expect(rl_progress[job,p] == start_offset)  for p in parts ]
  → extras.writes  += [ Put(rl_progress[job,p] = end_offset + 1)     for p in parts ]
  → Committer.commit(table, pending, extras)
     —— 与 Expect(table_head)、Expect(txns[txn]==PREPARE)、Expect(labels[db,label]==txn)、Put(txn=VISIBLE)
        在同一个提交批次（存储 r3.15 S1 / AR-5）
```

- **原子性**：offset 前移与数据可见在同一个提交批次中完成（依赖 S1）。崩溃在提交点前 → 重放同一段；在提交点后 → 二者都已持久化。
- **防“僵尸任务”**：`Expect(rl_progress == start_offset)` 与 `Expect(epoch)` 保证重复下发的任务只有一个能提交，另一个得到 `PreconditionFailed` 后 abort。
- **不依赖 Kafka 侧 offset 提交**：权威记录在 `MetaStore`。【建议】可选地异步提交到消费组，仅用于外部监控 lag。
- **上游为事务性生产者**：必须 `isolation.level = read_committed` 并正确跳过已中止事务和控制批次——客户端选型的硬要求（§12）。
- **offset 跳跃**：控制批次、compacted topic 会让 offset 不连续，进度一律记“下一条要读的 offset”。
- **retention 越界**：`next_offset` 小于 Kafka 分区最早 offset 时作业暂停并报错，不自动跳过；提供 `ALTER ROUTINE LOAD ... kafka_offsets` 人工处理。

### 11.3 调度

- **【已定·架构师 2026-11-13 意见】默认 `background` 调度组。** 阶段 1 起有多个计算节点时，任务数 = `min(Kafka 分区数, desired_concurrent_number, 全局上限)`。**【已定·架构师 2026-11-13 拍板 / 项目经理转达】（A-11）**：Routine Load **不计入** `max_concurrent_loads`，另受 `[server] max_concurrent_background_loads`（默认 4，初始值待压测）限制；超出返回 `ResourceExhausted`，不排队。
- **内存**【已定，§4.5】：计入用户导入 30%，不算维护 15%；只能使用同步导入腾出的余量。内存紧张时先于同步导入让路（暂停消费、提前 flush、降并发），不得把正在等待的同步导入挤成 `ResourceExhausted`。
- 一次提交建议最多约 **490** 个 Kafka 分区（每个分区 `Expect` + `Put`，受 M6 批次上限约束，§4.6.5）；实际切分以 `MetaStore::limits()` 为准。
- 小文件：每个任务一次提交至少产生一个 Segment。【建议】默认批间隔 ≥ 10 秒，配合阶段 1 的服务端攒批 / Compaction，避免触发 `max_files_per_table`。
- 阶段 1 `MetaStore` 换 openraft 后，提交批次作为一条“带前置条件的日志项”；形式可参考 etcd 式 `TxnRequest { condition, if_then, else_then }`。

### 11.4 错误处理

采样窗口 `max_batch_rows × 10` 内错误行数超过 `max_error_number`（默认 0）或比例超过 `max_filter_ratio`（Routine Load 默认 1.0）时作业暂停；数据质量导致的暂停不自动恢复，Kafka 故障导致的暂停自动恢复。【建议】沿用；`strict_mode` 默认 false，与 Stream Load 一致（PM-5）。

### 11.5 格式

【建议】阶段 1 只做 CSV（每条消息一行）/ JSON；Avro / Protobuf + Schema Registry 后续。

### 11.6 安全

SASL（PLAIN、SCRAM、GSSAPI/Kerberos）、TLS——依赖客户端能力（§12）。**【已定·架构师 2026-11-13 意见】** SASL 密码存为 Secret；证书 / keytab 存成 Secret 或只引用本地路径；日志与 `SHOW ROUTINE LOAD` 脱敏。

### 11.7 验收（草案）

- 在“写完文件 / 提交前 / 提交后 / 响应前”各点注入 kill，重启后目标表行数 = Kafka 分区中已提交消息数（无重无漏）。
- 上游事务性生产者中止的消息不出现在表中。
- 两个任务竞争提交同一 offset 区间时只有一个成功。
- offset 越界时作业暂停且不丢数据。
- 默认构建（不开 Kafka feature）中 `CREATE ROUTINE LOAD` 返回清晰的 `Unsupported`。

---

## 12. Kafka 客户端选型（Rust）

> 2026-11-13 查阅 crates.io、GitHub 与各仓库源码/README。只列事实与来源；结论见 12.3。

### 12.1 候选对比

| 项目 | rdkafka（rust-rdkafka） | rskafka | kafka（kafka-rust） |
| --- | --- | --- | --- |
| 最新发布 | 0.39.0（2026-01-25）；rdkafka-sys 4.10.0+2.12.1 | 0.6.0（2025-03-20） | 0.10.0（2023-09-24） |
| 仓库活跃度 | 最近提交 2026-11-08；2,016 stars | 最近提交 2026-10-29（main 上的 CI 改动）；344 stars | 最近提交 2026-07-02；README 称新维护者正在更新依赖；master 上 0.11.0 未发布 |
| 许可证 | crate：MIT；内置 librdkafka：BSD-2-Clause | MIT OR Apache-2.0 | MIT OR Apache-2.0 |
| 实现方式 | librdkafka（C）的安全封装 | 纯 Rust（tokio） | 纯 Rust（同步 API） |
| C 依赖 | **有**：默认从源码编译并静态链接 librdkafka（需要 C 工具链；`cmake-build` 可选；`dynamic-linking` 改为链接系统库）；SSL 走 openssl-sys，GSSAPI 走 libsasl2，可选 zstd/lz4/curl 的 sys crate | 核心无；默认开启的 lz4、zstd feature 引入 `lz4-sys`、`zstd-sys`（随 crate 编译的 C 代码）；TLS 用 rustls | 无 |
| 消费组 | ✓ | ✗（README：“No support for offset tracking, consumer groups, transactions”） | 部分 |
| offset 管理 | 自定义 offset 提交、`store_offset`、按时间查 offset | 由调用方管理；可查 Earliest / Latest / 按时间戳 | 获取 topic offset、提交/获取 group offset |
| 事务 / EOS | ✓ 幂等与事务性生产者、`read_committed` 消费者 | 读取请求固定 `ReadCommitted`（`build_fetch_request`），跳过控制批次；**源码中未见按 `aborted_transactions` 过滤已中止事务记录的逻辑**，需 PoC | 未声明；兼容性测试到 Kafka 3.1.0 |
| SASL / TLS | 全部（PLAIN、SCRAM、GSSAPI、OAUTHBEARER；TLS） | SASL PLAIN、SCRAM-SHA-2、OAUTHBEARER；TLS（rustls）；无 GSSAPI | TLS；未见 SASL |
| async | futures，默认 tokio 集成 | 原生 tokio | 同步 |
| MSRV | 1.74 | 0.6.0 为 1.85；main 分支 1.95（未发布） | master 1.85 |
| 生产使用 | 广泛 | README：上游已独立演进，不再绑定最初的单一产品（“but no longer is”） | — |

### 12.2 与本项目约束的对照

- **许可证**：三者均为宽松许可证，在 MVP §4.4 `deny.toml` 允许列表内。rdkafka 静态链接 librdkafka 时，二进制分发需在根目录 `NOTICE` 和/或第三方许可证清单中加入 librdkafka 的 BSD-2-Clause 声明及其内置第三方组件声明（librdkafka `LICENSES.txt`）【待发布时核对】。本文不构成法律意见。
- **exactly-once 所需能力**（§11.2）：按 Kafka 分区从指定 offset 拉取、查询最早/最新 offset、`read_committed` 且正确过滤已中止事务、SASL/TLS。不需要消费组 rebalance 和事务性生产者。
- **纯 Rust 偏好**：MVP 选 redb 的理由之一是“纯 Rust，不需要 C++ 工具链”；rdkafka 默认构建需要 C 工具链。

### 12.3 结论（【已定·项目经理 2026-11-13 决定】+ 建议）

1. **【已定】接受 rdkafka 的 C 依赖，但放在可选 feature 后，默认构建不引入**；**阶段 1 前用 PoC 定默认实现**。
2. 【建议】落地方式：Kafka 访问封装在 `ferrolap-load-kafka` crate 的 `KafkaSource` trait 后（`partitions()`、`offsets(p, Earliest|Latest|Timestamp)`、`fetch(p, from, max_bytes) -> RecordBatch 流`）；feature 例如 `kafka-rdkafka` 与 `kafka-rskafka`（名称待定），都不在 `default` 中；`deny.toml` 与依赖方向检查对 C 依赖单独管控；CI 增加一个开启 feature 的构建任务。
3. **PoC 内容**（阶段 1 开工前）：Kafka 3.x + Redpanda；事务性 / 非事务性生产者（重点验证 rskafka 在 `read_committed` 下能否过滤已中止事务）；SASL/SCRAM、TLS；吞吐与内存。PoC 结论决定“默认实现”与“发行版二进制是否开启 Kafka feature”。
4. 【建议】rdkafka 仍是功能最全的首选候选；rskafka 是去掉 C 依赖的备选；不选 kafka-rust（同步 API、无 SASL、最近发布 2023-09）。

---

## 13. 外部表与 Iceberg（可选 M9）

- 【已定】Iceberg 只读为可选 M9，已以自研只读路径落地，原因见 `docs/design/m9-iceberg-slice-1.md`。原定前提是 iceberg-rust 发布支持 arrow/parquet 59.x、`iceberg-datafusion` 支持 DataFusion 55.x 的版本（0.11.0 仍为 arrow `^58.4`、datafusion `^54`），且 MSRV 提高到至少 1.95；实际未采用 `iceberg` / `iceberg-datafusion`，不依赖自维护的 iceberg-rust 分支。后续是否换用官方库见 `docs/design/m9-iceberg-slice-1.md`。M9 仍为可选项，不自动纳入阶段 1（阶段 1 已含 HSAP v1）（MVP §9 M9、Q8、P7）。
- `CREATE EXTERNAL CATALOG` 最初在 MVP 报 `Unsupported`；M9 落地后已支持 `type` 为 `iceberg_filesystem` 与 `iceberg_rest` 的只读外部目录（`crates/ferrolap-catalog/src/external.rs`），其他类型仍不支持。
- M9 落地后：`INSERT INTO internal_t SELECT ... FROM iceberg_catalog.db.tbl` 复用 §6.1 的 INSERT 路径，不另设导入里程碑。**【已定·项目经理 2026-11-13 决定】（P-12）**：Iceberg **增量导入不进阶段 0/1/2 必达范围**，随可选 M9 之后再评估；若届时做增量，需记录已导入的 Iceberg `snapshot_id`，经 `CommitExtras` 写入提交批次。外部 Catalog 凭证按 AR-3 的 Secret。
- Iceberg 回写在阶段 4；Hive 分区目录、Paimon/Hudi/Delta（阶段 4）不在 MVP。

---

## 14. 可观测性

### 14.1 指标（`GET /metrics`，Prometheus）

【建议】前缀 `ferrolap_load_`：

| 指标 | 类型 | 标签 |
| --- | --- | --- |
| `requests_total` | counter | job_kind（stream_load / insert / files / batch / routine / copy）、status（success / fail / label_exists / resource_exhausted） |
| `rows_total`、`filtered_rows_total`、`null_converted_rows_total` | counter | job_kind |
| `bytes_total` | counter | job_kind |
| `duration_seconds` | histogram | job_kind、phase（read / write / commit） |
| `in_flight` | gauge | job_kind |
| `memory_bytes`、`early_flush_total` | gauge / counter | —（`early_flush_total`：因 `load_mem_limit` 提前刷出 Segment 的次数，AR-1） |
| `txn_aborted_total` | counter | reason（timeout / client_disconnect / filter_ratio / resource_exhausted / conflict / missing_files / restart / internal） |
| `timeout_clamped_total` | counter | —（PM-4） |
| `labels_stored` | gauge | — |
| Routine Load：`kafka_lag`、`kafka_fetch_bytes_total`、`job_state` | gauge / counter | job、Kafka 分区 |

### 14.2 导入历史与 SHOW

- 【建议】`SHOW LOAD [FROM db] [WHERE LABEL = '...']` 与 `information_schema.loads`：从 `txns` + `labels` 生成（保留期内）。Ferrolap 因 label 本来就存 3 天，可直接提供。
- `SHOW PROCESSLIST` 是否显示进行中的导入【待对齐】。

### 14.3 tracing 与日志

每个导入一个 span（`txn_id`、`label`、`db`、`table`、`job_kind`），子 span 对应解码、写入、提交；结束时输出一行结构化日志；凭证与 Secret 一律脱敏（AR-3）。

---

## 15. 测试要点

| 层次 | 内容 | 时机 |
| --- | --- | --- |
| 单元 | header 解析（别名、冲突、`timeout` 截断与警告）；CSV/JSON 解码边界（`\N`、空字段、`enclose`/`escape`、引号字段跨 chunk、多字节分隔符、UTF-8 截断、NDJSON 空行）；JSON：数字字面量不丢精度（大整数、高精度 DECIMAL）、字符串 / 布尔 / null / 对象 / 数组各自的文本、缺键 / 多余键 / 折叠撞车键、`columns` 子集与错误、两个开关同为 true 被拒且不占 label、空体与空白体、1 MiB 边界（NDJSON 行与单对象 / 数组元素）、跨 chunk 的数组元素切分、坏行与非对象行计入过滤率、深嵌套对象 / 数组（例如 10,000 层、不超过 1 MiB）：写入 JSON 列时过滤该行且不崩溃；写入非 JSON 列按对象 / 数组转换规则（如 INT 过滤，VARCHAR 成功）；落在被忽略的多余键下时该行正常装入；深度恰好为 127 的值写入 JSON 列可装入，深度 128 的值过滤；strict_mode 两种取值的转换矩阵（§8.2 表格逐行）；`max_filter_ratio` 计算；label 状态机 | 每个 PR |
| 模糊测试 | 解码器：任意字节输入不 panic、不超内存 | 每日 |
| 属性测试 | “txn 为 VISIBLE ⇔ 数据可见”；同 label 并发 N 次在 begin 即只成功一次；ABORTED 的 label 可复用（含 S8：Conflict 后 abort 再以同一 label 重试成功）；提交时 `PreconditionFailed`（label 被改写）的映射 | 每个 PR |
| 故障注入 | 在 begin 后、写文件中、finish 后、提交批次前、提交批次后、响应前 kill；重启后 PREPARE 被置 ABORTED、PREPARED 保留、孤儿文件被 GC；提交前删掉一个数据文件，验证提交前核对使导入 `Fail` | 每个 PR（小规模）/ 每日 |
| 兼容性 | 常见 Stream Load curl 示例原样回放；DataX / Flink connector 冒烟【待选定清单】 | 每日 |
| 规模 | 10GB CSV 与 10GB 外层数组 JSON：RSS 不随文件线性增长；全部导入内存不超过配置比例；TPC-H 派生 SF10 经 Stream Load 与 FILES() 导入后行数一致（数据由 `tpchgen` 运行时生成，不入库，MVP §8） | 每日 / 每周 |
| 超时与断连 | `timeout` 到期、超过上限被截断、客户端中途断开、`Expect: 100-continue` 下认证失败不读请求体；启动时宽限期检查（超时上限 ≥ `orphan_grace_period` 时拒绝启动） | 每个 PR |
| 资源 | `max_files_per_table` 在 writer 预检 / 写入中 / 提交终检三次触发时的响应（S7）；`max_concurrent_loads` / `max_concurrent_background_loads` 超限直接返回 `ResourceExhausted`（A-11）；超过单次内存上限提前 flush；不得因维护 / Routine Load 占用而把同步导入打成 `ResourceExhausted`；只有这次同步导入自身会使同步导入合计超过 30% 才对该导入返回 `ResourceExhausted`（§4.5）；TRUNCATE 后提交返回 `Conflict` 且不 rebase（S10） | 每个 PR |
| ErrorURL | 只保存前 1000 条且文件不超过 64 MiB，明细文件末尾的截断说明与 `Warnings`；成功与失败（含 `max_filter_ratio` 超限等中途失败）有过滤行时返回相对路径 `ErrorURL`，无过滤行与 `Label Already Exists` 不返回；明细在终态批次之前写入，写成功时终态 `ext` 的 `error_log_ref` 为 txn_id，写入失败时 ref 为空、省略 `ErrorURL` 并在 `Warnings` 与 `Message` 给出 `error log not saved`；明细写入超过 min(deadline 剩余时间, 30 秒) 时导入照常成功（或保持原有失败结果），不带 `ErrorURL`，`Warnings` 含 `error log not saved: timeout`；行处理结束时 deadline 已过时按既有超时规则失败，不写明细、不带 `ErrorURL`；提交冲突后 abort、终态批次失败或写明细后终态前崩溃时，已写出的文件在保留期内仍可下载，之后由清理删除；明细格式：原因列与原文列中的制表符、换行转义，CSV 行号含 `skip_header` 行、引号内换行不另计；超过 1 MiB 的 CSV 行与 NDJSON 行的原文列只含实际保留前缀的前 1 KiB，是否截断以原因列末尾的 `; retained <n> of > 1 MiB bytes` 为准；明细缓冲计入用量但不触发 `ResourceExhausted`；下载需 Basic 认证（401）、参数非法 400、无明细或到期 404，成功响应带 `nosniff` 且流式返回；不同库同名 label 互不影响；保留期到期后由按表 GC 循环删除；重启后仍可下载（`local` / `s3` 后端）；`s3` 后端下由另一节点下载 | 每个 PR |
| 2PC 预留 | `two_phase_commit: true` 与 `/api/transaction/*` 返回 `Unsupported` | 每个 PR |
| 阶段 1 | 对象存储批量导入（§9.5）、2PC（§5.6）、Routine Load（§11.7） | 阶段 1 |
| 阶段 2 | COPY INTO（§10.5） | 阶段 2 |

---

## 16. 待决问题与对齐清单

### 16.1 已从待决移入已定

| 原编号 | 结论 | 依据 |
| --- | --- | --- |
| P-1～P-8、A1、A4（crate / rdkafka feature） | 见 §1.2 | 项目经理 2026-11-13 决定 |
| P-13 | `TxnManager` 放在 `ferrolap-catalog`，由分布式元数据工程师负责 | **项目经理 2026-11-13 确认**（直接答复） |
| P-2 | 阶段 1 不另做异步批量作业 / Broker Load 式作业队列；对象存储批量导入即同步 `INSERT ... SELECT FROM FILES()`。服务端攒批仍在阶段 1，但不是异步作业 API | 项目经理 2026-11-13 决定 |
| P-5 | `FILES()` 从 MVP 起支持 JSON/NDJSON；Stream Load 不做 Parquet，Parquet 只走 `FILES()` | 项目经理 2026-11-13 决定 |
| P-9 | M6 导入性能门槛先不采纳为已定指标；未经项目经理确认前继续标「提议、待确认」 | 项目经理 2026-11-13 决定 |
| P-10 / A-10 | 阶段 1 以 `/api/transaction/{begin,load,prepare,commit,rollback}` 事务接口为准；`two_phase_commit` header 形式若能做成同一套 TxnManager 薄封装则同期做，否则先做完事务接口再报告。`prepared_deadline` 与宽限期规则见 §1.9 | 项目经理 2026-11-13 决定 |
| P-11 | MVP 只做列名映射；`columns` 表达式与 `where` 放阶段 1 | 项目经理 2026-11-13 决定 |
| P-12 | Iceberg 增量导入不进阶段 0/1/2 必达范围，随可选 M9 之后再评估 | 项目经理 2026-11-13 决定 |
| U1、U2、U3、U7、U9 | 自动 label 为 `ferrolap_` + UUIDv7；未知 header 忽略并警告；过滤率中途超限提前失败；`INSERT ... WITH LABEL` 阶段 1 再加；警告用 `Message` 追加并加 `Warnings` | 项目经理 2026-11-13 决定 |
| #111（来自 #18 第 7 项） | 提交期 `LabelTaken` 的响应省略 `ExistingJobStatus`（不填 `"UNKNOWN"`，不重读事务）；begin 路径按 `existing_state` 填写；HTTP `Label Already Exists`，MySQL 1105 / HY000，不用 1062 | 架构师裁定；实现 #128（#128 只实现事务层，HTTP 映射随 M6 实现） |
| #144（Stream Load `format=json`） | 七项行为见 §7.2 与 §5.2：值映射用同一文本再走共用 cast、数字保留原字面量；坏行 / 非对象行过滤，整体语法错误使事务失败，空行跳过；缺键 NULL、多余键忽略、折叠撞车过滤；`columns` 为列名子集；两个开关同为 true 在解析 header 时拒绝；空体 0 行成功；单条记录 1 MiB、数组必须流式；JSON 解码用 serde_json（`raw_value`），不使用 arrow-json。对象 / 数组写入 JSON 列的深度上限 N = 127，超过或共用解析器失败一律过滤；对象 / 数组写入任一列失败一律过滤，不受 `strict_mode` 影响。专用 header 互斥见 §5.2 | 架构师裁定；记录 `docs/design/decisions/2026-12-07-stream-load-json.md` |
| #143（Stream Load ErrorURL） | 明细存对象存储 `load_error_log/<txn_id>.log`；格式为行号、原因、原文三列，超 1 MiB 的行原文列只写保留前缀，截断信息写在原因列末尾；明细写入时限为 min(deadline 剩余时间, 30 秒)，超时按写入失败处理；先写明细再写终态批次，`error_log_ref` 记录写入结果，下载按文件存在且未到期判断；保留 3 天，由按表 GC 循环清理，到期 404；`GET /api/_load_error_log?file=<txn_id>`，相对路径，Basic 认证，流式返回；前 1000 条且不超过 64 MiB，明细计入导入内存；有过滤行即返回，失败或中止也保留；单机与存算分离同一实现。见 §8.5 | 架构师裁定，#143 |
| #143 实现时补定的边角 | `AlreadyVisible` 重放沿用这次提交前已经写出的明细：写入成功则响应带 `ErrorURL`，并且不再 abort。下载过程中客户端断开或响应被取消时停止读取，不删除文件；之后的 GET 仍返回全文。不另设下载超时。明细字节计数已实现，按合计内存的准入待 §4.5 落地 | 实现 #156 |
| A-11 | `max_concurrent_loads` 在 `[server]`，默认 16；只计同步用户导入；`INSERT ... SELECT` / `FILES()` 同时占查询与导入名额，`VALUES` 只占导入；Routine Load 不计入，另受 `max_concurrent_background_loads`（默认 4）限制；超限 `ResourceExhausted`、不排队 | **架构师 2026-11-13 拍板 / 项目经理转达** |
| A3、A5、A6、A7、S1 形式 | 调度/准入、表达式、凭证、多表、`CommitExtras` | 架构师 2026-11-13 意见；S1 形式已由存储与架构师确认 |
| S1–S12（除下述已改定者） | 见 §4.4；存储接口以 **r3.15** 为准 | 存储 r3 起逐次修订，现行 r3.15 |
| S3 VARCHAR 计长 | 按 utf8mb4 **字符**计长（最多 4n 字节）；检查函数放 `ferrolap-types` | 架构师确认；存储 r3.2 起一致 |
| S4 / 内存口径 | 见 §4.5 | 架构师确认；已与存储 **r3.15** 对齐（口径自 r3.7 起稳定） |
| S10 TRUNCATE | 导入中途 TRUNCATE 返回 `Conflict`，不进表头重试、不 rebase；靠 `data_epoch` 检测。DROP 仍为 `TableNotFound` | 架构师确认与存储 r3.2 起（含 r3.15）已对齐（P-c） |
| 维护内存与 Routine Load 内存 | 维护不计入 30%；Routine Load 算进 30%，不算 15%；让路顺序见 §4.5 | 架构师确认；存储 r3.5 / r3.7 写入，r3.15 保持 |
| Routine Load 里程碑 | **阶段 1**（与 FILES 读 S3、Stream Load 2PC 一起）；COPY INTO / Stage 在阶段 2。架构师曾建议改到阶段 2，现已收回 | 架构决策文档与项目经理原范围；架构师收回；存储 r3.7 起 |
| A-9 | 两项 30m 超时、宽限期检查、提交前核对已写入总体方案草案 v5 | 架构师确认；现以 v5 为准 |
| A-8 依赖方向 | `ferrolap-load` 可依赖 datafusion，禁止依赖 `ferrolap-query`（CI 检查）；query 可依赖 load | 架构师确认 |
| AC-4 label 预占 | begin 预占；提交时 `Expect(x/lbl==txn)` + `Expect(x/txn==PREPARE)`；已写入总体方案草案 v5 | 架构师确认；现以 v5 为准 |
| 2PC 阶段 | 阶段 1 落地，MVP 只预留接口 | 项目经理 PM-2；P-10 补接口形态与 deadline |
| M1–M7 | 见 §4.6 | **元数据 2026-11-13** |
| HSAP 排期与 Unique/PK 导入通道 | 必做，不是可选、也不是阶段 3 以后。阶段 0 只定接口与测试替身，对 Unique/PK 表的 Stream Load / INSERT / FILES 报 `Unsupported`；阶段 1 这些通道走全行按键 UPSERT（冲突 1062 / 23000），不必另发明 HTTP API；阶段 2 混存。r3.9 起唯一索引根挂在 Snapshot 上、格式为 `PkIndexV0`；r3.10 起 `UNIQUE KEY` 映射到同一套主键实现；r3.11 对齐 Unique 冲突码 | 总体方案 v5；查询引擎定稿；存储 r3.15；D5 / D13 |

### 16.2 与存储引擎工程师（已对齐项不再列出）

存储接口以 `docs/design/storage-layer.md` **草案 r3.15** 为准，不再标「待 r3」，也不再把 r3.3 / r3.4 / r3.7 / r3.8 / r3.9 / r3.10 / r3.11 / r3.12 / r3.13 当作现行版本。r3.11 相对此前版本补充了 TableSummary / ADMIN COMPACT / `prepared_deadline` 与 Unique 冲突 1062 / 23000，**导入提交接口与内存规则无变化**。仍开放：

| # | 问题 | 说明 |
| --- | --- | --- |
| S13 / AR-4 | 多表 `commit` 签名 | 阶段 2 可选；r3.15 的 `commit` 仍为单表 |

Unique/PK 导入通道口径已定（D5 / D13），不再待对齐。r3.11 相对此前版本补充了 TableSummary / ADMIN COMPACT / `prepared_deadline` 与 Unique 冲突码，**导入提交接口与内存规则无变化**。

### 16.3 与元数据工程师

M1–M7 已全部退结，见 §4.6。实现期若文档个别用名或 `max_batch_ops` 初值有出入，以 `MetaStore::limits()` 和双方对过的 trait 为准，不另开待决项。阶段 1 Secret 对象类型与 DDL 落地时再与元数据对齐，不单列待决。

### 16.4 与项目经理

本期原列于本节的待确认项（P-13、P-2、P-5、P-9～P-12）已由项目经理 2026-11-13 23:20 直接拍板，见 §1.9、§16.1。A-11 已由架构师拍板、经项目经理转达写入。**目前没有仍待项目经理确认的导入设计项。**

### 16.5 与架构师

原列于本节的 A-10 已随 P-10 退结；A-11 已由架构师 2026-11-13 拍板、经项目经理转达写入（§1.9、§5.5）。

- **已定（r6.5）：提交期 `TxnConflict::LabelTaken` 的 HTTP 响应省略 `ExistingJobStatus`。** 议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)（来源 #18 第 7 项）已由架构师裁定：不重读事务、不填 `"UNKNOWN"`；begin 路径继续按 `existing_state` 填写；错误形态为 HTTP `Label Already Exists`、MySQL 1105 / HY000，不用 1062。已同步 §3.3、§4.6.1、§5.3 与测试计划 M6 专项验收；实现见 #128（#128 只实现事务层，HTTP 映射随 M6 实现）。原先此处记为「Issue #25」的待办，#25 实为已合并的文档 PR，该项由 #111 跟踪。

### 16.6 其他未定（本文内部；留到实现或与 SQL / 产品对齐时再定）

| # | 问题 |
| --- | --- |
| U4 | HTTP 状态码策略需实测后确认 |
| U5（余） | DECIMAL 小数位超出 scale 时舍入还是过滤；DECIMAL 整数位超范围在两种 `strict_mode` 下的处理（需实测）。VARCHAR 计长已定 |
| U6 | 单个 Stream Load 内部是否并行解码（多 writer，S11） |
| U10 | `INSERT ... FROM FILES()` 是否提供类似 `enable_insert_strict` / `insert_max_filter_ratio` 的会话变量 |

---

## 17. 参考来源

**总体方案（权威：草案 v5）**
- `docs/design/phase1-standalone-mvp.md`（草案 v5）。文中「MVP §x」指该文件对应章节。
- 架构决策文档：`docs/architecture/architecture-decisions.md`。PR #1：https://github.com/ferrolap/ferrolap/pull/1 。总体方案依据是草案 v5，不是 `4a2d2bb` 上的 MVP v2。
- **存储设计 r3.15**：`docs/design/storage-layer.md`。存储接口、S1–S12、内存配置名、Routine Load 阶段与 HSAP 排期以该文件为准。本文不再把 r3.3 / r3.4 / r3.7 / r3.8 / r3.9 / r3.10 / r3.11 / r3.12 / r3.13 当作现行版本
- **分布式与元数据设计**：`docs/design/metadata.md` §1.3–1.9、§2.9、§3.6–3.8、§7.3、§11.3（M1–M7）
- 术语表：`docs/glossary.md`
- `docs/test/benchmarks.md`（其中 M6 导入性能门槛为提议值，待确认，P-9）；`dm-meta.proto`（只参考，不入库）

**Kafka 客户端（2026-11-13 查阅）**
- rdkafka：https://crates.io/crates/rdkafka ；https://github.com/fede1024/rust-rdkafka
- librdkafka 许可证：https://github.com/confluentinc/librdkafka/blob/master/LICENSE
- rskafka：https://crates.io/crates/rskafka ；https://github.com/influxdata/rskafka
- kafka-rust：https://crates.io/crates/kafka ；https://github.com/kafka-rust/kafka-rust
