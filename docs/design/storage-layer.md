# Ferrolap 存储层详细设计

> **状态**：草案 r3.30（架构师已确认），回写 #143 错误明细的 GC 计数与页首状态；r3.29 的提交结果不明回读、r3.28 的错误明细布局、r3.27 的 HTTP `_compact` 接线、r3.26 的 M6 P0 size-tiered 数据 Compaction 维护任务、r3.25 的选择规则裁定、r3.24 的 S3 后端方案、r3.23 的 S5a、r3.22 的 S4、r3.21 的文件级浮点裁剪定案仍有效。
> **日期**：2026-12-11
> **许可证**：Apache-2.0
> **作者角色**：存储层开发
>
> **依据的上游文档版本**
> - **总体方案草案 v5**（当前依据；文中较早修订仍简称“v3”的章节号，与 v5 相同处不再逐条改写）：`docs/design/phase1-standalone-mvp.md`。v5 已以已合入的 main（`4a2d2bb`）为基准，并已改引存储设计 r3.12。
> - **历史分叉说明**：较早本机 v3 与远端 PR #1 分支 `cursor/add-design-docs-ebb8` 上该文件 `686a6c9f00ff58d4143d4116f2abf9a9acafacb2`（仍标草案 v2）曾分叉。本文 §5.8 已吸收远端新增的 `stream_load_max_timeout = "30m"`、`txn_timeout = "30m"` 和启动检查；v5 已基于 main 合入这些项。分叉历史仍见 §12.2 第 1 条。
> - **查询引擎设计草案**：`docs/design/query-engine.md`（对方提出的 S1–S12 在本文 §9.6 对齐冻结）。
> - **导入设计草案**：`docs/design/data-ingestion.md`（初稿 r0，修改时间 2026-11-13 21:01:20 UTC+8，SHA-256 `63dbbc5b…0aa2`），§4 的 S1–S12 在本文 §5.9 答复。
> - 架构决策：`docs/architecture/architecture-decisions.md`（原文档 @ PR #1 `0aab9c19b7727b7ef1cd49420be85f104faa0aae`）。
>
> 依赖与 API 均于 2026-11-13 在 crates.io 下载的源码中核实：object_store 0.13.2、datafusion 55.2.0（含 `datafusion-datasource-parquet`、`datafusion-execution`、`datafusion-common` 55.2.0）、parquet ≥59.2.0（API 于 59.2.0 核实；workspace 钉 59.3.3，与 MVP §4.2 一致，同一 59.x 系列，本文用到的 API 未变）、roaring 0.12.0。标“建议”的是判断。本文没有任何自测的性能数字，需要实测的参数一律标为“初始值，待基准验证”。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**：阶段 0 列存表格式、提交、GC 与存储后端已落地（M4）。阶段 1 行存 `ferrolap-storage-row` 已落地：S1-A #196、S1-AB #200、行存 Compaction 与 GC #204、serving 缓存 #220 与 #244、按 `BUCKET_SCHEME_V1` 分桶 #223、扫描裁剪 #237、热缓存点查本地回归套件 S1-F5 #253。按 PK 的 `UPDATE` / `DELETE` 见 #198，`REPLACE INTO` 真 UPSERT 见 S1-E9 #248。部分列 `UPDATE` 待 Wei 决定（第九批 §10 W-5）。列存删除向量（DelVector）与 HSAP v2 行列混存仍属阶段 2。下文正文保留本文各版的原有表述。

---

## 目录

0. [修订说明](#0-修订说明)
1. [目标、非目标与和总体方案的关系](#1-目标非目标与和总体方案的关系)
2. [术语与分层映射](#2-术语与分层映射)
3. [ferrolap-storage-api 接口设计](#3-ferrolap-storage-api-接口设计)
4. [存储后端：object_store 抽象](#4-存储后端object_store-抽象)
5. [文件布局、元数据快照、提交与事务](#5-文件布局元数据快照提交与事务)
6. [写入路径与 Compaction](#6-写入路径与-compaction)
7. [缓存](#7-缓存)
8. [索引与统计](#8-索引与统计)
9. [与查询引擎的扫描 / 谓词下推接口](#9-与查询引擎的扫描--谓词下推接口)
10. [MVP 范围与里程碑](#10-mvp-范围与里程碑)
11. [决策记录与待定问题](#11-决策记录与待定问题)
12. [与总体方案的不一致点](#12-与总体方案的不一致点)
13. [参考资料](#13-参考资料)

---

## 0. 修订说明

### r3.29 → r3.30（2026-12-11，#143 错误明细实现）

- §5.7：按表 GC 删除到期的 `load_error_log/*.log` 已实现。删除数与失败数记在 `TableGcStats` 的 `load_error_logs_deleted` 与 `load_error_logs_delete_failures`，不计入按表对象的 `deleted` / `delete_failures`。
- 页首状态改为 r3.30。

### r3.28 → r3.29（2026-12-11，#103 提交结果不明时回读表头）

- 页首状态此前仍写 r3.26（本次并入 main 前修订记录已到 r3.28），本次一并改为 r3.29。
- §5.5：把 r3.24 写下的「改为回读表头属后续项」写成正式算法（新增 `OutcomeUnknown` 回读判定一条，见 §5.5「提交结果不明时的回读」）。判定依据只有表头：回读 `t/head/{table}`，等于本轮写入的新表头即已生效，等于本轮 `Expect` 的旧值即未生效；已生效按提交成功返回 `Committed`，未生效返回可重试的 `Internal`（本轮不再重试），回读失败或表头与二者都不符返回不可重试的 `Internal`（结果不明），表头不存在返回 `TableNotFound`。回读在表级提交锁内、批次返回之后立即进行；只对 `MetaError::OutcomeUnknown` 触发，`Timeout` / `Unavailable` 等确定未生效的错误和发布检查失败不回读。
- §5.5 与元数据 §3.6.4 / §8.3 / G9 的分工：阶段 0 单机 Committer 以回读表头为准；重读 `x/txn/{id}` 是事务层（TxnManager）与集群形态的判定规则，保留。两者在阶段 0 的事务提交上等价（表头与 `VISIBLE` 记录在同一批次写入），但 Committer 只认识表头，且 `TRUNCATE` 等提交的 extras 不带事务记录，所以 Committer 不能依赖事务记录。
- §3.2：错误表补两行（结果不明且回读判定未生效；结果不明且无法判定）。原 §5.5 「当前 `OutcomeUnknown` 直接转为 `Internal`」一句删去。
- 影响面：`MemCommitter::commit_with` 是列存、Manifest 合并、数据 Compaction、Stream Load 与 `TRUNCATE` 共用的提交实现，改一处即覆盖；INSERT 的 SQL 层不加兜底。不新增配置键，不改表头、Snapshot、事务记录的编码。
- 测试：`meta_batch_outcome_unknown_after_apply_is_not_retried` 改为锁住「已生效 → SQL 成功且可见」，并补「未生效」「回读失败」「表头不符」「表头缺失」各一条（用例清单见 §5.5）。不改 `Engine::open()`，省略 `storage.backend` 时默认仍为 memory。

### r3.27 → r3.28（2026-12-11，#143 Stream Load 错误明细）

- §5.1：布局中登记存储根下的 `load_error_log/<txn_id>.log`（Stream Load 错误行明细，见数据接入设计 §8.5）。
- §5.7：按表 GC 的后台循环新增清理 `load_error_log/` 下到期明细文件的职责。`#<n>` 暂存清理不变。其余布局与 GC 规则不变。

### r3.26 → r3.27（2026-12-04，HTTP `_compact` 接到 `start_data_compaction`）

- §6.5：`POST /api/{db}/{table}/_compact` 已调用 `Engine::start_data_compaction`。没有可合并文件时 HTTP `Status` 为 `OK`、`TxnId` 为空、`Message` 为 `no compaction needed`；已启动或该表已在运行时返回事务号；错误为 `Fail`。不再把该路由写成阶段 0 的失败桩。

### r3.25 → r3.26（2026-12-04，M6 P0 size-tiered 数据 Compaction 落地）

- §6.5 (a)：size-tiered 数据 Compaction 维护任务已落地，选择与提交规则沿用 r3.25。默认 `storage.compaction.enabled = false`，关闭时行为与 M4 相同（Manifest 合并仍由 `storage.compaction.manifest_merge` 独立控制，默认开启）。开启后按 r3.25 的分档与选择规则归并；提交走 `CommitOp::Replace`，维护任务以 `kind = Compaction` 登记，在 `background` 运行时执行。冲突（例如 TRUNCATE）放弃本次结果，产物交给 GC。列存 Duplicate 按排序键归并，不改变可见行集合。
- 手动触发：`ADMIN COMPACT TABLE` 与 `Engine::start_data_compaction` 共用同一入口，不受 `enabled` 门控。同一表已有 Compaction 在运行时不再启动第二次，并返回该表进行中的维护事务编号。没有可合并文件时返回 `NotNeeded`，不登记事务。HTTP `POST /api/{db}/{table}/_compact` 由协议侧接线，本片只导出启动接口与 SQL 触发。SQL 立即返回（Status / TxnId / Message），不等待完成。监听 8030、挂载 `/metrics` 与 Stream Load 鉴权仍属协议与工程基础（S0 / S2），本片不代做。
- 不实现默认开启的自动数据 Compaction，也不实现行存 / 主键 Compaction（阶段 1，本里程碑明确不做）。`maintenance_memory_limit` 仍未进入配置，本片沿用现有写入路径的 `memory_quota: None`，不自创记账方案。§7.4 仍不预先冻结数据 Compaction 指标系列名称；文件数变化继续体现在已有的 `ferrolap_table_files` / `ferrolap_table_manifests`。
- 不改 `Engine::open()`，省略 `storage.backend` 时默认仍为 memory。本文不更新 `docs/test/m4-acceptance.md`。

### r3.24 → r3.25（2026-12-04，size-tiered 选择规则裁定）

- §6.5 (a)：补全分层公式：`[0, base)` 为第 0 档；第 i 档（i≥1）为 `[base × fanout^(i-1), base × fanout^i)`；已达 `target_file_size` 的文件仍不参与。`base = 0` 或 `tier_fanout < 2` 时不分档。
- §6.5 (a) 选择规则：按 `(bucket, tier, schema_version)` 分组，只在同一版本内取最旧一组；多个分组同时达标时先较低档，再较小 `bucket_id`，每次只选一组。不新增配置键，不做可调优先级。调度在提交后重新选择，或跳过进行中的 `(bucket, tier)`，以便各桶都有机会。
- §6.5 (a) 提交规则：一次替换所触及的 Manifest 必须 `schema_version` 相同，新 Manifest 沿用该版本。选择阶段已按版本分组；计划阶段的一致性检查作为不变量保留。本条只约束数据 Compaction；Manifest 合并应对齐同一原则（选择时按版本分组，而不是拼接时才 Internal），实现另述。
- §6.5「参数」：写明现有键合法范围（`tier_fanout ≥ 2`，`min_merge_count ≥ 2`，`max_merge_count ≥ min_merge_count`，`tier_base_size > 0`，`target_file_size > 0`）。`target_file_size` 与 `tier_base_size` 的相对大小不做硬性拒绝。默认值不变。不新增配置键；启动配置校验由后续调度 / 接入片接入。
- 不改 `Engine::open()`，省略 `storage.backend` 时默认仍为 memory。本文不更新 `docs/test/m4-acceptance.md`。

### r3.23 → r3.24（2026-12-01，M4-04 S3 后端方案定案）

- 页首状态此前仍写 r3.21（修订记录已到 r3.23），本次一并改为 r3.24。
- §4.1 / §4.2：`s3` 后端改为自研最小 S3 客户端（`ferrolap-storage-api::s3`），实现 object_store 0.13.x 的 `ObjectStore` trait，不启用 object_store `aws` 特性，依赖树中不得出现 quick-xml。不升级 object_store、DataFusion 大版本或 arrow。阶段 0 只支持 http；新增配置段 `[storage.s3]`（`endpoint`、`bucket`、`prefix`、`region`、`allow_http`，未知键报错）；凭据只从环境变量读取。
- §4.4：S3 的 `PutMode::Create` 依赖服务端 `If-None-Match: *`，启动时探测，不符即拒绝启动；删除「配置 `Disabled` 并退化为覆盖写」一句，不支持条件写关闭的退化模式，不新增 `conditional_put` 配置键。
- §4.5：重试改为 S3 客户端内部常量；`Create` 重试陷阱只在同一次调用中此前有结果不明的尝试、重试得到 412 时才读回整份字节比较；未完成 multipart 的处理与测试门控写明。
- §5.5：`storage.commit_max_retries` 接入配置（默认 10，范围 0–100，不含首次尝试，总尝试 n+1），用尽返回可重试的 `Conflict`（1105 / HY000）。redb `txn.commit()` 内部不可注入故障，注入点放在 MetaStore 边界，并以进程级 kill 覆盖。
- §3.4 `TableFormat::create` 注释与 §7.1：S3 例外统一引用 §4.5 的触发条件（首次即 412 仍为 `AlreadyExists`）；§5.2 理由 3 不再引用上游退化选项名。Q3：MinIO 测试在零费用路径上本机运行，CI 保持关闭。
- 不改 `Engine::open()`，省略 `storage.backend` 时默认仍为 memory。

### r3.22 → r3.23（2026-11-30，S5a Manifest 合并落地）

- `[storage.compaction]`（含 `manifest_merge` / `max_manifests` 及本节已写明的其余键）进入 `StorageConfig`。默认 `manifest_merge = true`、`max_manifests = 64`、`enabled = false`。
- §6.5 (b)：Manifest 合并已落地。成功提交后唤醒后台检查；当前 Snapshot 的 Manifest 数超过 `max_manifests` 时，把同一 `ManifestKind` 中较小的若干个合并成一份（只改写元数据）；维护任务以 `kind = ManifestMerge` 登记为进行中事务，在 `background` 运行时执行，经 `CommitOp::Replace` 提交。被替换的 Manifest 若已不在最新 Snapshot 中（例如被 TRUNCATE），本次结果放弃，产物交给 GC。
- 数据 Compaction 仍默认关闭，本片不启动、不实现 size-tiered 与 `ADMIN COMPACT`（S5b / M6）。
- 不新增 Manifest 合并指标系列，也不预先冻结其名称（沿用 §7.4 口径）。不改 `Engine::open()`，省略 `storage.backend` 时默认仍为 memory。本文不更新 `docs/test/m4-acceptance.md`。

### r3.21 → r3.22（2026-11-29，完整 S4 GC 落地）

- §5.7：回写已落地事实。快照过期、`Live(R)` 已发布孤儿、DROP 前缀回收、无主前缀回收与按表指标已实现；删除按对象逐个进行，并在两次删除之间让出执行权（按本节限速原则落地，未新增配置键或速率数值）。Q8 `#<n>` 暂存 GC 的判定、24h 初始间隔与进程级 staging 指标口径不变。不改动本节既有规则与默认值。
- §7.4：完整 S4 按表系列已按已冻结名称导出，刮取时仍不得加载 Snapshot。

### r3.20 → r3.21（2026-11-28，架构师对文件级浮点裁剪的定案）

回写架构师对文件级浮点裁剪的定案。门禁 A（执行器按 IEEE 数值序对齐）已合入。本片打开文件级浮点 min/max 裁剪，使用与写入/合并相同的 IEEE 数值序，并按下表保守规则实现（不加 `nan_count` / `has_nan`，不加配置，不升 `format_version`，不打开 S10，不重开 Q10 写入/合并）。Q-T13 与 issue #18 剩余项保持开放。无新配置项。决策记录：`docs/design/decisions/2026-11-28-m4-float-prune.md`。

### r3.19 → r3.20（2026-11-28，架构师对 Q10 浮点 min/max 的定案）

回写架构师对 Q10 浮点 min/max 的定案。C2「必须新增 `StatValue` 变体、不在现有变体里塞浮点位型」保留；「只写 NDV、不写 min/max」及「NaN / `-0.0` / 比较规则届时再定」由本条取代。Q6b「FLOAT/DOUBLE 仍不裁剪」本片不改。Q-T13 与 issue #18 剩余项保持开放。无新配置项。

### r3.18 → r3.19（2026-11-28，架构师对 M4 /metrics 收尾的定案）

- 展开 §5.7 指标，并新增 §7.4 `/metrics` 契约：保持已落地的缓存系列不变名、不改口径；本片暴露已有 `#`+数字暂存 GC 的进程级累计系列，以及当前表头运维 gauge `ferrolap_table_files` / `ferrolap_table_manifests`（提交发布与 DROP 时维护，禁止在刮取时加载 Snapshot）。
- 完整 S4 的每表 Snapshot / `Live(R)` / 已发布孤儿系列只定名，等 S4 落地再实现。连接数、QPS、查询耗时、导入量、数据 Compaction 与 Manifest 合并系列，以及导入设计 §14.1 的 `ferrolap_load_*`，不在本片，也不预先冻结它们的系列名。
- 本片不启动 HTTP 服务；`ferrolapd` 入口仍只组装、不监听。`Engine::open()` 与当前阶段默认 backend 仍为 memory；#18 与 Q-T13 保持开放。


### r3.17 → r3.18（2026-11-27，架构师对 M4 Q7 待决问题的定案，北京时间约 21:24；2026-11-28 按方案 C 补定关闭路径）

- §4.2：当前阶段默认后端标为「当前阶段默认 memory，见 #18」，保留对象存储优先的原则；`Engine::open()` 仍为 memory。
- §6.2：列存写入参数收入内部 `ColumnarWriteOptions`（带默认值，测试用 builder 注入），本阶段不开放 `[storage]` 配置项；实际使用的值写入段 footer（`ferrolap.write.*`），读取端只依赖文件里记录的值。
- §7.3：同步 `Server::close()` 采用方案 C：协议监听由 Server 持有，跑在独立于调用方的专用运行时上（与引擎后台任务相同，不是阶段 3 弹性）。第一步发出停止接受的信号并 join 该运行时（取消在途连接、等待连接任务与协议侧 `close_session` 退出），然后再取消剩余会话、关闭引擎、关闭对象存储、关闭 MetaStore 栅栏、释放 LOCK。`close()` 必须幂等。#51 的 Drop 路径只做兜底：只发停止信号，不 join，不释放 LOCK，不做阻塞 I/O，也不产生新写入。同步汇合落地后，`ferrolapd` 入口目前仍只做组装；此后若把长期监听接到其关闭路径，必须经 `Server::listen` 登记并由同步 `Server::close()` 汇合。禁止在监听专用线程上调用同步 `close`。
- §7.3：闲置的对象存储 multipart 句柄不占用关闭栅栏；`close()` 不等待、不依赖它们结束。句柄所有者在请求或会话结束时 abort 或 Drop。关闭后对闲置句柄调用 `complete` / `put_part` 必须失败，且不得把暂存 rename / hard_link 为正式对象。未发布的 `#<n>` 暂存在 abort、失败的 complete 以及句柄 Drop 时尽力删除；`close()` 不对目录做 `#<n>` 清扫。进程崩溃或句柄泄漏留下的 `#<n>`，由 §5.7 GC 在超过 `orphan_grace_period` 且通过进行中事务保护后清理（M4 Q8）。LOCK 释放后，迟到的 Drop 只可以删除该句柄自己未发布的暂存，不得发布，不得删除其它上传的文件。
- `backend=s3` 启动失败、进程非零退出，文案为 `s3 backend unsupported in current phase`；未知 backend 返回 `InvalidArgument`。以前会静默回退到 memory，记入已知差异文档。

### r3.16 → r3.17（2026-11-27，架构师对 M4 Q6b 评审遗留两项的定案，北京时间 20:16）

- §7.1（新增）：Parquet 数据文件、Snapshot、Manifest 都不可变，禁止同路径替换；缓存键不加 ETag 或版本号，快照缓存与 Parquet 元数据缓存都按路径做键。写入一律仅创建（`PutMode::Create`），路径带唯一 id 且不复用，GC 只删除；路径已存在时返回 Internal，唯一例外是 S3 条件 PUT 超时或返回 412 时读回整份字节比较，相同才算成功。以后若要原地替换（例如外表直接读用户的桶），届时再加 ETag 或版本号，M4 不做。
- §7.2（新增）：Parquet 元数据缓存的命中指标定为「缓存键查找次数」，并说明与 footer 复用次数的关系。
- §8.6：C5 允许单侧裁剪：缺 max 时只用 min，缺 min 时只用 max，缺的一侧按无界处理；FLOAT/DOUBLE 仍按 C2 不裁剪，仍按 `Inexact` 下推。
- 以上在 M4 Q7 落地，同一 PR 把列存接到 `ferrolapd` 带 `data_dir` 时的生产路径（§7.3）。

### r3.15 → r3.16（2026-11-27，架构师对 PR #65 的 C1–C5 定案）

- §8.6：冻结写入期统计（C2–C5）。FLOAT/DOUBLE 只写 NDV、不写 min/max（Q10 已知缺口）；DATE/DATETIME 冻结为 Arrow 物理值 + `StatValue::Int64`；超长二进制两端都不写，`StatValue::Bytes` 边界一律精确；`StatValue::Utf8` 按边界字节长度 ≥ 61 / < 61 推断是否可能截断；进位后不是合法 UTF-8 时 max 为 `None`。`format_version = 1` 不加精度标记。原「未截断即标精确」的表述改为 C4 的长度推断，不另加字段。Q-T13 仍开放。
- §9.6 S8：分桶哈希冻结为 `BUCKET_SCHEME_V1`。类型编码与 `bucket_hash` 放在 `ferrolap-types`，作为写入、查询裁剪、shuffle 的唯一公共入口；并写入跨类型强制转换与 colocate 的类型族规则（C1，含 15:40 更正）。
- 决策记录：`docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`。

### r3.14 → r3.15（2026-11-20，架构师决定：建表路径、Manifest 二进制编码、2PC 接口）

- §3.4 / §5.7：建表时使用 `TableMeta.db_id` 计算对象路径，此后以表头及墓碑记录的路径为准。
- §3.6.3：同步 label 重复错误与事务查询接口。
- §5.3：明确二进制统计的规范 base64 编码，Manifest 格式版本仍为 1。
- §5.8：`prepare` 签名冻结已推迟到阶段 1。

### r3.13 → r3.14（M1 待决项结论：建表写表头、分桶方案版本、ScanRequest）

- §3.4：`TableFormat` 改为 `#[async_trait]`，新增 `create(&self, table, store) -> Result<TableHead>`：用 `PutMode::Create` 写 Version 0 空 Snapshot，返回尚未发布的表头，只写对象存储、不碰 MetaStore。新增自由函数 `initial_head_extras(table, head) -> Result<CommitExtras>` 和纯函数 `check_create_age`（P7）。`TableHead` 和编解码仍留在 `storage-api`（架构师 M1 待决项 1，不下沉）。
- §5.5：补建表顺序 `allocate_table_id` → 填 `TableMeta` → `TableFormat::create` → `initial_head_extras` → `check_create_age` → `CatalogStore::create_table`（catalog 合成一次 `write_batch`，不解码表头）；DROP 由 catalog 按键删表头；TRUNCATE 仍走 `CommitOp::Truncate`。
- §5.3：`DataFileEntry` 新增必填 `bucket_scheme_version: u32`（阶段 0 写 `BUCKET_SCHEME_V1`），不加 `serde(default)`、不用 `Option`。
- §5.7：新增「无主表前缀」GC，回收建表批次未生效时留下的 Version 0 Snapshot。它与并发建表的竞态由 `g/orphan/{table_id}` 墓碑批次与建表批次的 `Expect` 串行化解决（键名见元数据 r2.7 §1.8，墓碑永久保留）；建表可重试错误为 `Conflict { retryable: true }`；DDL 层用 `check_create_age` 做 `create_table_max_age` 快速失败检查。
- §9.4：`ScanRequest` 去掉 `snapshot`（由 `reader(ResolvedSnapshot)` 绑定），保留 `target_partitions`。
- M1 工厂只实现 memory 后端；`DurableLocalFileSystem` 与 S3 在 S1。`MemEngine` 在 M1 经 `dyn MetaStore` 提交，用 `table_head_expect_from_get`（§3.6.2 规则 (1)）。

### r3.12 → r3.13（架构师决策 A：MetaStore 值编码与提交结果）

- §3.3：`TableHead` 增加首字段 `format_version: u32`（阶段 0 = 1）。表状态仍是 `{version, snapshot_path, data_epoch}` 三项，`format_version` 只表示编码版本。
- §3.6.2：MetaStore 中会被 `Expect` 的值（`TableHead`、`TxnRecord`、label 值）不使用可选字段，无值写 0 或空串；紧凑 JSON，`format_version: u32 = 1` 为首字段，字段顺序固定，遇到未知版本报错（与元数据 r2.6 一致）。Snapshot / Manifest 不受此约束，仍保留 `#[serde(default)]` 前向兼容（§5.4）；M1 前补 `MANIFEST_FORMAT_VERSION` 常量与 v2 拒绝测试。
- §3.3 / §3.4：`Version` 定义位置改为 `ferrolap-common`；`CommitResult` 增加 `table: TableId`。
- §3.6.3：`TxnManager::on_committed` 改为接收 `&CommittedVersion { table, version, snapshot_path }`（定义在 `ferrolap-catalog`，`ferrolap-storage-api` 提供 `From<&CommitResult>`），`ferrolap-catalog` 因此不依赖 `storage-api`。
- PR #7 评审后补充：§5.4 正文写明 `MANIFEST_FORMAT_VERSION` 单独定义、M1 的 `decode_snapshot` / `decode_manifest` 只接受 1 并各有 v2 被拒绝测试；表头指针各处写全四个字段（`format_version` + 三个状态字段）；`TableHead` 不直接 derive serde，只经专用 codec；`point_lookup` 的快照不一致返回 Internal 写入 §3.4；测试要求改为黄金字节 + 往返单测（阶段 0；M1 前补 proptest 是代码评审的建议，不属于决策 A）；决策记录见 `docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`。
- §1.2.1、§6.7 开头、§11.2：`storage-hsap-draft.md` 已被本文取代，不在仓库中；仍开放的行存实现细节改指本文 §6.7。

### r3.11 → r3.12（DEP-06 里程碑映射：S0 / 未实现写入报错）

- 按架构师 DEP-06 正式映射对齐 §10：M1 只验收接口可测（`storage-api` + `MemEngine` 替身契约测试）与内存 catalog 字段可读写；用户可见「未实现 PK/UNIQUE 表写入必须报错」在 M2（SQL / 写入开始处）；catalog 字段耐久持久化在 M3（redb，重启后仍在）；M4 在列存生产路径上回归 M2 报错与 M3 持久化。S0 验收不再包含该报错，也不把这条挂在产品决策 D2 上（D2 不是里程碑）。
- 架构师确认 r3.12 后，在本版内把 §1.2.1、§1.4、§3.7 标题、§6.7 开头残留的「现行稿 r3.11」改为 r3.12（不升版本）；同时把文首与 §12.2 第 9 条改为：总体方案草案 v5 已改引 r3.12。

### r3.10 → r3.11（TableSummary / ADMIN COMPACT / A-10 / Unique 错误码）


- Unique 但无 PRIMARY KEY 的表与有 PRIMARY KEY 的表相同，阶段 1 默认 `orientation=row`，共用同一套实现。这与 Q13 一致，r3.10 已有，口径不改，仅再写明确。
- `TableSummary` / `max_files_per_table` / `ADMIN COMPACT` 规则已决策，见 §5.3、§6.3、§6.5、§6.7.5。
- `prepared_deadline` 按 A-10 已定，见 §5.8、§11.1 P-d。
- Unique 冲突映射已定为 `ErrorKind::AlreadyExists` → MySQL 1062 / 23000，须与表/库已存在区分。
- 点查必须读到本会话已提交行（语句级已提交 Snapshot）。
- 文首改引总体方案草案 v5；§12.2 第 9 条改建议引用 r3.11。

### r3.9 → r3.10（UNIQUE KEY 映射到主键，总体方案 Q13）


- 阶段 1 的 `UNIQUE KEY` 映射到 Primary Key，不另做独立 Unique 存储模型，也不提供 Merge-on-Read Unique。两种建表语法都接受，catalog 保留用户写下的 `keys_type`（便于 `SHOW CREATE TABLE` 还原），但共用 `ferrolap-storage-row`、同一套主键索引、`point_lookup` 和按键 UPSERT / DELETE；阶段 1 都默认 `orientation = row`。`UNIQUE KEY (cols)` 的列就是表的键。MySQL 式二级 UNIQUE、一张表多个 UNIQUE 索引阶段 1 不支持，明确报错。`REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义阶段 1 不做，只做全行 UPSERT。对应总体方案 Q13（产品经理 Q6）。

### r3.8 → r3.9（关闭元数据 §3.10.4 的两点）


- **唯一索引根挂在 Snapshot 上，不挂在表头。** `TableHead` 的表状态保持 `{version, snapshot_path, data_epoch}`，不加 `unique_index_root`。索引根就是该 Snapshot 中 `ManifestKind::PkIndex` 的 Manifest 列表（一份 base，外加若干 delta）。新根随新 Snapshot 一起发布，线性化点仍是表头 CAS 所在的同一个 `write_batch`。
- **索引文件格式已决策**：自研不可变 `PkIndexV0`（`data/<uuidv7>.pkidx`），在树内实现，许可证 Apache-2.0。禁止 RocksDB / 任何本地 LSM 作为格式或事实来源，禁止 cxx，不得引入 BUSL / Elastic / SSPL / AGPL / GPL / LGPL。细节见 §6.7.3。
- 元数据设计 §3.10.4 其余已在 r3.8 关闭的项一并重申：Hybrid 不是 Unique/PK 默认形态；点查进计划后短路；阶段 1 必达按 PK 的 UPSERT / DELETE。

### r3.7 → r3.8（HSAP 排期与行存格式已决策）


- 项目经理转达 Wei 已确认的排期，架构师给出详细结论，二者重叠处一致。架构师原先把阶段 1 的按 PK `UPSERT` / `DELETE` 写成「建议同期交付 / 待排期确认」，项目经理现已拍板为阶段 1 **必达**，不再降为次优先。本文按已决策写入，不再待确认。
- **阶段 0**（单机 MVP）：只定正式可测试接口与元数据，不交付生产行存。`point_lookup`、`EngineKind::Row | Hybrid`、`orientation` 升为正式接口，用内存或测试替身锁契约。`primary_key` / `orientation` / `clustering_key` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回。阶段 0 写入仍是 Duplicate；对尚未实现的 PK / Unique 表写入必须明确报错，不能静默当 Duplicate。`ferrolap-storage-row` 阶段 1 再创建。
- **阶段 1**（存算分离，多节点必须配对象存储）：HSAP v1 必达——生产行存、Unique/PK 表、等值与批量 IN 的 `point_lookup`、按 PK 的 `UPSERT` / `DELETE`、行存 serving 缓存。事实来源是对象存储上的不可变文件 + 同一套 Manifest / Snapshot / GC / TRUNCATE（`data_epoch` 变了返回 `Conflict`，不重试、不 rebase）。本地只有缓存，禁止把节点本地 RocksDB 或任何本地 LSM 当作系统事实来源。
- **阶段 2**：HSAP v2 行列混存。对象存储优先和 MySQL 协议范围都不缩小，点查仍走现有 `COM_QUERY`。列存删除向量（DelVector）仍在阶段 2，不提前到阶段 1。
- **格式已决策**：自研不可变 RowSegment + PK 索引文件上传到对象存储，而不是把本地 SST / WAL 当事实来源的 LSM。理由与文件草图见 §6.7。
- 系统默认仍是 `orientation=column` 的 Duplicate 列存表；阶段 1 带 `PRIMARY KEY` 的表默认 `orientation=row`；`hybrid` 只在阶段 2 提供，且必须显式声明，不能变成建表默认值。
- 点查必须进入执行计划，做成 PointLookup 算子，执行时短路调用存储的 `point_lookup`，不得走 scan + filter，也不得从协议层绕过规划器。
- 行存共用现有 `Committer` + `TxnManager`，不另起事务栈。行存数据文件和主键索引文件进入同一 Snapshot 的可达集合；同一 Snapshot 下按 kind 分 Manifest（`ColumnSegment` / `RowSegment` / `PkIndex`）。TableHead 仍然只有一个当前 Snapshot 指针。
- 此前草案中的 `FormatKind` 更名为 `EngineKind`（`Column` / `Row` / `Hybrid`），与 `orientation` 一一对应，见 §3.7。不再保留两套互相冲突的枚举。

### r3.6 → r3.7（Routine Load 改回阶段 1）

- 数据接入工程师指出：架构师已收回「Routine Load 放阶段 2」的建议，仍按项目经理原先范围放在阶段 1（与 FILES 读 S3、Stream Load 2PC 一起）；COPY INTO / Stage 才是阶段 2。内存规则不变，只改正落地阶段。

### r3.5 → r3.6（HSAP 改为必做）


- 项目经理转达 Wei 决定：HSAP（含行存点查）必须做，不再是可选能力。本文不再按「接口预留、阶段 3 以后再说」来写。行存 / 主键点查的详细设计等架构师给出落地阶段后再写入；预备草案见同目录 `storage-hsap-draft.md`，排期以架构师修订为准。该草案已被取代，不在仓库中。

### r3.4 → r3.5（Routine Load 内存归属 + NDV 已决策）


- Routine Load（阶段 2 落地，规则先留下）计入 `load_memory_global_limit` 的 30%，不计入维护的 15%。30% 内部由同步导入（Stream Load / INSERT / 以后的同步 COPY）优先，Routine Load 只用余量。内存紧张时让路顺序是维护 → Routine Load → 同步导入。不得因为 Routine Load 占着内存，就把正在等待的同步导入变成 `ResourceExhausted`。
- NDV 已决策（架构师转达项目经理拍板）：`ferrolap-stats` 用官方 `datasketches` 0.6.0（Apache-2.0，可合并 HLL，`lg_k=12`），`storage-api` 只存不透明字节，禁止 cxx 绑定和未白名单的 HLL crate。文件级草图是否因 Manifest 体积降级，仍在 M6/M4 基准中评估，不改算法。

### r3.3 → r3.4（维护任务单独内存预算）


- 按架构师决定：`load_memory_global_limit = 30%` **只统计用户导入**（Stream Load、INSERT，以及以后的 COPY），不再计入 Compaction / Manifest 合并。
- 新增 `storage.maintenance_memory_limit = 15%`：Compaction 和 Manifest 合并的写缓冲。达到上限时提前 flush，不做 spill。
- 新增 `storage.non_query_memory_limit = 40%`：导入 + 维护的合计硬顶，给查询留余量。内存紧张时维护任务先让路（降并发或提前 flush）；只有用户导入自身会超过 30% 时，才对这次导入返回 `ResourceExhausted`。

### r3.2 → r3.3（导入内存三层配置）


- 导入内存改为与架构师、数据接入同一组名字：`load_memory_quota = 512MB`（单次默认，请求头可覆盖）、`load_memory_limit = 10%`（**单次**上限）、`load_memory_global_limit = 30%`（全部并发导入合计）。单次有效上限 = `min(请求值或 quota, 进程内存 × 10%)`。超过单次上限则提前 flush Segment，不做 spill；再接受一次会超过合计 30% 则拒绝，返回 `ResourceExhausted`。注意：这修正了 r3/r3.2 把 `load_memory_limit=10%` 当作全局预算的写法，也扩展了项目经理 P-b 的“全局 10%、单事务 512MB”。
- NDV 候选库许可证限制写入 §8.6：不得引入 BUSL / Elastic / SSPL / AGPL / GPL / LGPL。

### r3.1 → r3.2（项目经理决定 + 查询侧 O8 补充）


- **P-a**：`http.stream_load_max_timeout = 30m`；Stream Load 默认超时 10m；请求头超过上限则截到 30m 并返回警告。要更长必须同时调大 `orphan_grace_period`；阶段 1 的长导入 / Routine Load 再评估。
- **P-b**：`load_memory_limit = 10%`、`load_memory_quota = 512MB`，M6 实测后调整。
- **P-c（否决原建议）**：导入中途若表被 `TRUNCATE`，提交失败并返回 `Conflict`，不把行写回清空后的表。用 `TableHead.data_epoch` 检测：`TRUNCATE` 使 epoch +1，writer 打开时记下，提交时不等则不重试。
- **P-d**：2PC / `PREPARED` 放阶段 1；`prepared_deadline` 当时待定，**已在 r3.11 按 A-10 关闭**（见 §5.8、§11.1 P-d）。阶段 0 只保留可序列化的 `PendingCommit`，启动只清 `PREPARE`、保留尚未过期的 `PREPARED` 的接口语义。
- **A1–A5** 已定，见 §11.1。VARCHAR(n) 按 utf8mb4 **字符**计长（最多 4n 字节），检查函数放 `ferrolap-types`。`ErrorKind` 新增 `Timeout`（3024 / HY000）、`Cancelled`（1317 / 70100）。
- **O8**：从 MVP 写入起，Arrow / Parquet 字段必须带 `PARQUET_FIELD_ID_META_KEY`（值 = `ColumnId`），以便 M7 按 ID 而不是列名做 schema 映射。
- **O1 补充**：只读查询整查询重试复用同一组快照引用；写入因冲突或 abort 后重试要重新规划并绑定新快照。

### r3 → r3.1（与查询引擎工程师对齐后冻结）


- **O1–O10 全部冻结**，结论见 §9.6；`DataSink` 不自行 begin/commit，提交权在语句结束处的 coordinator（O10）。
- **S2**：`ScanPlan` 增加与谓词一一对应的 `pushdown: Vec<PushdownKind>`；MVP 文件级裁剪一律 `Inexact`。
- **S4 / S5**：`ColumnStats` 增加 `uncompressed_bytes`，`ndv_sketch` 提前到 M4 写入（不再标为阶段 2）；`TableSummary` / `ManifestRef` 持有可合并的列级汇总；`Committer` 提交时增量维护 Snapshot 汇总；`statistics()` 从已缓存的 `ResolvedSnapshot.summary` O(1) 读取。字符串 min/max 截断 64 字节（Q10）及 max 上取整规则见 §8.6。
- **S7 / S11**：阶段 1 事项，原则确认，阶段 0 预留。
- **S8**：分桶 hash 放 `ferrolap-types`，写入与查询共用。
- **S10**：无残余谓词时，`COUNT(*)` / 边界按 §8.6 C4 为精确的列的 min/max 可走 Snapshot/Manifest 汇总；`ScanPlan.agg_result` 预留。
- **S12**：约定执行期 `ScanMetrics` 字段。

### r2 → r3


- **v3 核对**：r2 §12 的 9 条和 N1–N3 已全部落入 v3（逐条结果见 §12.1），r2 的不一致表因此清空；§12 只列 v3 仍需改的条目。
- **提交接口**（§3.4，S1/S2/S9/S11）：`Committer::commit` 增加 `CommitExtras`（附加前置条件 + 附加写入，与表头 CAS 同一个 redb 写事务），返回 `CommitOutcome`（`Committed(CommitResult)` / `PreconditionFailed`）；附加条件失败不进入表头冲突重试；`CommitOp::Append` 改为多个 Manifest；`CommitResult` 带 Snapshot 路径与耗时。
- **txn / label 键归属**（§3.6、§5.5，S2）：`Committer` 只认识表头；txn 与 label 的键和值由 `TxnManager`（建议放 `ferrolap-catalog`，§3.6.3）生成，经 extras 传入。v3 §5.4 的 `Expect(label 不存在)` 改为 `Expect(label 属于本 txn)`，因为 label 在 begin 时已被预占。
- **事务生命周期**（新 §5.8，P10/P11/S5/S6）：状态 `PREPARE / PREPARED / VISIBLE / ABORTED`；启动时只把 `PREPARE` 置为 `ABORTED`，`PREPARED`（2PC，阶段 0 不实现）保留；超时取值与远端 PR 的 30m 上限一致，并要求 `orphan_grace_period` 大于所有超时上限；Compaction 和 Manifest 合并也登记为事务。
- **GC**（§5.7）：用 UUIDv7 文件名中的时间戳（写入方本地时钟）判断文件年龄，不依赖 S3 `last_modified`；进行中事务的保护点通过 `TxnManager::oldest_active_start()` 获取；`PREPARED` 事务改为按“引用的 Manifest 显式加入可达集合”保护，不拖住全表 GC。
- **MetaStore**（§3.6）：redb 同步 API 在 `spawn_blocking` 中调用；`Expect` 按字节比较，表头等值使用确定性编码，并且 Committer 用“读到的原始字节”做 `Expect`；redb 串行化写事务的影响已说明。
- **写入**（§6.1–6.3，S3/S4/S7/S12）：导入层负责转成严格符合 schema 的数据并统计过滤行，存储只断言；`write()` 超过单次内存上限则提前 flush，超过全局上限则返回 `ResourceExhausted`；`writer()` 打开时预检 `max_files_per_table`；`WriteOptions` 增加 schema 版本、来源、内存配额、截止时间。`writer()` 因预检需要读表头，改为 `async`。
- **Compaction 参数**（§6.5）：与 v3 §7.3 对齐，删去 `max_compaction_bytes`，改用 `max_merge_count`（初始值 16）+ 跳过已达 `target_file_size` 的文件来限定单次合并量；HTTP `_compact` 的语义补全。
- 里程碑 S5 拆分：Manifest 合并跟 v3 M4，数据 Compaction 跟 v3 M6。

## 1. 目标、非目标与和总体方案的关系

### 1.1 必须遵守的决策

| # | 决策 | 在本文中的落点 |
| --- | --- | --- |
| D1 | 对象存储优先：不可变文件 + 元数据快照，本地盘只是一种后端 | 所有 IO 只经 `Arc<dyn object_store::ObjectStore>`，只用整对象写、范围读、列举、删除和 `PutMode::Create`（§4）；唯一可变状态是 `MetaStore` 里的表头指针（§5） |
| D2 | HSAP（含行存点查）必须做，不再是可选能力（项目经理转达 Wei 决定，r3.6）。排期与格式已决策（现行稿 r3.16，排期自 r3.8 起）：阶段 0 只定正式接口与测试替身，阶段 1 交付 HSAP v1（行存 + Unique/PK + 点查 + 按 PK 的 UPSERT/DELETE + serving 缓存），阶段 2 做行列混存与列存 DelVector | 接口见 §3.7（`EngineKind`、`orientation`、`TableHandle::point_lookup`、`RowStore`）；格式、可见性与 GC 见 §6.7；排期见 §10、§11.1 |
| D3 | 不引入外部元数据服务 crate | 快照模型自研，不引入其他数据库项目的元数据或表格式 crate |
| D4 | Tablet→Rowset→Segment 分层；列存数据文件 v0 = Parquet；阶段 0 只支持 Duplicate。主键 / Unique 表在阶段 1 以行存实现（§6.7），不走列存 Delete+Insert+DelVector。列存删除向量仍在阶段 2 预留，供阶段 2 混存表对齐两边删除可见性 | 分层按 §2 重新映射；行存见 §6.7；Manifest 中列存文件仍预留 `deletion_vector` 字段（§5.3、§6.6）；roaring 0.12 |
| D5 | 项目经理对 Q1–Q12 的决定（2026-11-13） | 见 §11.1 |

### 1.2 目标（阶段 0 存储层交付）

1. `ferrolap-storage-api`：v3 §5.3 的 trait 落地（签名细化见 §3）、Snapshot/Manifest 数据模型、`Committer`、`SnapshotDiff`、存储后端工厂、`MemEngine`。
2. 后端：`local`（object_store `LocalFileSystem` 外包一层持久化写入，§4.3）、`memory`（`InMemory`，测试用）；S3 后端（r3.24：自研最小 S3 客户端）只对 MinIO 做冒烟与一致性测试，在零费用路径上本机运行（Q3）。
3. 格式：数据文件 v0 = Parquet（排序、列统计、页索引、可选 Bloom）；Manifest/Snapshot 用 JSON（Q5/P3 已定）。
4. 正确性：快照隔离读；提交原子；任何时刻崩溃后，可见数据等于最后一次成功提交；孤儿文件可由 GC 清理。
5. 读性能基础：先用 Manifest 里的文件级统计裁剪文件，再交给 DataFusion `ParquetSource` 做 row group / 页级裁剪；Parquet 元数据用 DataFusion 自带的缓存（§7）。
6. 维护：快照过期与孤儿 GC；最简 size-tiered Compaction 与 Manifest 合并，默认关闭（Q7 已定，§6.5）。

### 1.2.1 HSAP（必做，排期已定）

HSAP（含行存点查）是必做能力，不是可选项，也不再写成「先留接口、阶段 3 以后再说」。排期与格式已决策（现行稿 r3.16，项目经理确认、架构师详细结论已生效），正文见 §3.7、§6.7、§10。较早的 `storage-hsap-draft.md` 已被本文取代，不在仓库中。

- **阶段 0**（单机 MVP）：只定正式可测试接口和元数据，不交付生产行存。`point_lookup`、`EngineKind::Row | Hybrid`、`orientation` 升为正式接口，用内存或测试替身锁契约。`primary_key` / `orientation` / `clustering_key` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回。阶段 0 写入仍是 Duplicate；对尚未实现的 PK / Unique 表写入必须明确报错，不能静默当 Duplicate。`ferrolap-storage-row` 阶段 1 再创建。
- **阶段 1**（存算分离，多节点必须配对象存储）：HSAP v1 必达。生产行存 + Unique/PK 表 + 点查（等值与批量 IN）+ 按 PK 的 UPSERT / DELETE（必达，不是次优先）+ 行存 serving 缓存。正确性来源是对象存储上的不可变文件 + 同一套 Manifest / 快照 / GC / TRUNCATE（`data_epoch` 变了返回 `Conflict`，不重试、不 rebase）。本地只有缓存，禁止把节点本地 RocksDB 或任何本地 LSM 当作系统事实来源。
- **阶段 2**：HSAP v2 必达，做行列混存。对象存储优先和 MySQL 协议范围都不缩小，点查仍走现有 `COM_QUERY`。列存删除向量（DelVector）仍在阶段 2，不提前到阶段 1；阶段 1 的 PK DELETE / UPSERT 用行存自己的墓碑或“同一 Snapshot 中同一主键只保留最新一行”，不复用列存 DelVector 格式。混存表在阶段 2 再解决两边删除的可见性对齐。

### 1.3 非目标（阶段 0 不做）

- 阶段 0 不实现主键表的生产写入，也不实现 `UPDATE` / `DELETE` 与列存删除向量。阶段 0 对尚未实现的 `PRIMARY KEY` / `UNIQUE KEY` 表写入必须明确报错，不得静默当 Duplicate（用户可见验收在 M2，见 §10 DEP-06；不是 D2 里程碑，也不是 S0/M1 验收项）。阶段 1 交付主键表（`UNIQUE KEY` 映射到同一套实现，Q13）、按键 UPSERT / DELETE 与行存点查（§6.7）；不交付独立 Unique 模型、Merge-on-Read Unique、二级 UNIQUE，以及 `REPLACE` / `REPLACE_IF_NOT_NULL`。列存 DelVector 仍在阶段 2（§6.6）。
- 自研列存 Segment v1、granule 稀疏索引、列存独立索引文件、倒排 / Bitmap 索引。行存的 RowSegment 与 PkIndex 在阶段 1 交付，不算本条非目标。
- 数据块缓存（内存/磁盘，foyer）：阶段 3（Q6 已定只做元数据缓存）。
- S3 等远端后端的生产化；opendal 后端（阶段 3 之后视需要）。
- Time Travel SQL 语法；服务端攒批写入（阶段 1）。

### 1.4 与总体方案的关系

当前依据是总体方案草案 v5。总体方案 §5 只给接口与原则，并写明“文件格式、Manifest 编码、GC 细节、并发冲突处理等详见《存储层详细设计》”。本文就是该文档（现行稿 r3.16）。与总体方案一致的部分直接沿用：原则（§5.1）、快照模型与术语（§5.2）、提交顺序与崩溃语义（§5.4）、redb 只存少量可变状态（§5.5）、存储布局（§5.6）、配置项（§7.3 `[storage]`）、依赖版本（§4.2）。较早的 v3 已吸收 r2 的全部对齐意见（§12.1）；本文相对总体方案仍需回写的地方集中在 §12.2。文中部分历史互引仍写“v3 §X”，在章节号与 v5 相同处即指总体方案对应节。

## 2. 术语与分层映射

### 2.1 统一术语

| Ferrolap 术语 | 含义 | 可变性 | 存放 |
| --- | --- | --- | --- |
| **表头指针**（table head） | `table_head[table_id] = TableHead { format_version, version, snapshot_path, data_epoch }`（三个状态字段加编码版本，§3.3） | **唯一可变状态**，CAS 更新 | `MetaStore`（redb） |
| **Snapshot** | 表某一版本的清单根：版本号、父版本、schema 版本、Manifest 列表及每个 Manifest 的汇总统计、表级汇总统计 | 不可变 | 对象存储 |
| **Manifest** | 一组数据文件的清单 + 文件级统计；正常写入时一次提交产生一个，Compaction / Manifest 合并会产生新的 Manifest；可被多个 Snapshot 共享 | 不可变 | 对象存储 |
| **Segment**（数据文件） | 不可变数据文件。列存 v0 = Parquet，列存 v1 = 阶段 2 自研列式；行存 v0 = RowSegment（阶段 1，§6.7） | 不可变 | 对象存储 |
| **PkIndex** | 不可变主键索引文件：PK →（RowSegment 文件、页、行）或等价定位；一个 Snapshot 可有基址索引加增量索引 | 不可变 | 对象存储，阶段 1 |
| **bucket**（Tablet） | 数据分布单位：`DISTRIBUTED BY HASH(...) BUCKETS n` 中的一个桶，记为数据文件的 `bucket_id` 属性 | — | 只是属性，不对应目录 |
| **删除向量**（DelVector，预留） | 某个**列存** Segment 中已删除行号的 roaring bitmap。阶段 1 的 PK DELETE / UPSERT 不用此格式，走行存墓碑或“同一 Snapshot 中同一主键只保留最新一行”（§6.7） | 不可变（新删除写新文件） | 对象存储，阶段 2 |

**阅读外部资料时的换算**：Iceberg 的 Snapshot / Manifest（及 manifest list）/ Data file 分别对应 Snapshot / Manifest / Segment。

### 2.2 Tablet / Rowset 分层的重新映射

| 原分层概念 | 原含义 | Ferrolap 中的对应 | 变化说明 |
| --- | --- | --- | --- |
| Table / Partition | 表、分区 | Table（catalog）；MVP 只有默认分区，分区 ID 作为数据文件属性预留 | 不变 |
| **Tablet** | 分区内一个 bucket 的数据，副本与调度单位，物理上一组 Rowset | **bucket**：数据文件的 `bucket_id` 属性；按 bucket 并行扫描；阶段 1 的调度/分布单位 | 不再是目录或元数据对象，只是文件属性；“某个 Tablet 的全部数据”= 当前 Snapshot 中 `bucket_id = b` 的所有 Segment |
| **Rowset** | 一次导入事务在一个 Tablet 上产生的不可变数据集合，带版本号 | **Manifest 中的条目组**：一次提交的 Manifest 里 `bucket_id = b` 的那些文件，就是原分层意义上该 Tablet 的一个 Rowset；其版本 = 引入它的 Snapshot 版本（Manifest 记录 `added_in_version`） | 不再是物理目录，也没有独立 ID。Compaction 产物写在新的 Manifest 中，相当于原分层的“合并后 Rowset” |
| **Segment** | Rowset 内的不可变列式文件 | **Segment**（数据文件），v0 = Parquet | 一致 |
| 版本号（按分区推进） | 每次导入/合并推进分区可见版本 | 表级 `version`（u64），每次提交 +1 | 阶段 0 按表（Q8 已定），阶段 1 前再评估分区级 |
| Rowset 元数据（存在 BE 本地 / 存算分离时存对象存储） | Rowset 列表 | Snapshot 中的 Manifest 列表 | 都在对象存储，redb 只存指针（Q1 已定） |
| DelVector | 列存 Segment 的删除位图 | Manifest 列存文件条目的 `deletion_vector` 字段 | 阶段 2；阶段 1 主键表用行存可见性（§6.7），不复用此格式 |
| Base / Cumulative Compaction | 按 Rowset 版本区间合并 | size-tiered：在同一 bucket 内选一组 Segment 合并（§6.5） | 规则更简单 |

## 3. ferrolap-storage-api 接口设计

### 3.1 通用约定

- **async**：凡涉及 IO 的方法都是 `async`。需要 `dyn` 分发的 trait 用 `#[async_trait]`，与 v3 §3.4 的协议 trait 一致（v3 §5.3 已统一加上）。
- **运行时**：对象存储 IO 跑在 IO 运行时；排序、Parquet 编码、JSON 编解码跑在 CPU 运行时或 `spawn_blocking`（v3 §3.5 的两个运行时）。object_store 的 `LocalFileSystem` 本身就在 tokio 运行时内用 `spawn_blocking` 做同步文件 IO（源码 `maybe_spawn_blocking`）。
- **取消安全**：唯一提交点是 `MetaStore` CAS。任何 future 在提交点之前被 drop，最多留下孤儿文件，由 GC 回收。
- **数据面**：Arrow `RecordBatch` 与 `SendableBatchStream = Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>`；arrow 59.x 直接依赖（v3 §3.3）。
- **存储后端类型**：`Arc<dyn object_store::ObjectStore>`（v3 §3.2），路径用 `object_store::path::Path`。
- **不依赖 DataFusion**：`storage-api` 的谓词用自有 IR（v3 §3.3）；DataFusion 专有的扫描计划由 `storage-columnar` 提供（§9）。

### 3.2 错误类型

`storage-api` 返回 `ferrolap_common::Error`（v3 §3.4 的 `Error { kind: ErrorKind, .. }`）。存储层需要的分类：

| 情形 | 建议 `ErrorKind` | 来源 |
| --- | --- | --- |
| 对象不存在 | `Internal`（附路径；正常流程不应出现） | object_store `Error::NotFound` |
| 条件写失败：目标已存在 | 存储内部处理（§4.4），不向上暴露 | `Error::AlreadyExists` |
| 表头 CAS 冲突且重试用尽 | **`Conflict`** | `MetaStore::write_batch` 返回 `Conflict{table_head}` |
| 提交时 schema 版本已变（M7 起） | `Conflict`（消息为 schema changed，不重试） | §5.5 第 3 步 |
| 提交时表已 DROP | `TableNotFound` | §5.5 第 3 步 |
| 提交时表已被 TRUNCATE（`data_epoch` 已变） | **`Conflict`**（不重试，避免把行写回清空后的表，P-c） | §5.5 第 3 步 |
| 附加前置条件不满足 | **不是错误**：`Ok(CommitOutcome::PreconditionFailed)` | §5.5 第 5 步 |
| 提交结果不明（`OutcomeUnknown`），回读表头判定批次**未生效** | `Internal`（附 `retryable = true`；不是 `Conflict`，调用方不得当作输入已变化而重放） | §5.5「提交结果不明时的回读」 |
| 提交结果不明，回读失败或表头与本轮新旧值都不符 | `Internal`（`retryable = false`，消息含“提交结果不明”）；调用方以 label 或重读数据确认 | §5.5「提交结果不明时的回读」 |
| 事务或查询超时 | **`Timeout`**，MySQL 3024 / HY000（`ER_QUERY_TIMEOUT`） | `WriteOptions.deadline`、`query_timeout` |
| 被取消（`KILL QUERY` 等） | **`Cancelled`**，MySQL 1317 / 70100（`ER_QUERY_INTERRUPTED`） | 会话取消 |
| 同步导入合计将超过 `load_memory_global_limit` | `ResourceExhausted` | §6.2 |
| 文件数超过 `max_files_per_table` | **`ResourceExhausted`** | `writer()` 预检、写入中、提交前（§6.3） |
| 后端暂时性错误（重试后仍失败） | `Internal`（附 `retryable = true`） | object_store 重试层 |
| 文件损坏 / 格式版本不认识 | `Internal`（附路径与版本） | Parquet / JSON 解析 |
| Unique / 主键冲突（键已存在） | **`AlreadyExists`**，MySQL 1062 / 23000（`ER_DUP_ENTRY`）；须与「表或库已存在」的错误码区分 | §6.7.3；对象条件写的 `AlreadyExists` 仍按 §4.4 内部消化，不向上暴露 |
| 能力不支持（阶段 0 对尚未实现的 PK / Unique 表写入、阶段 0 生产点查、阶段 2 之前对 `hybrid` 表的写入） | `Unsupported` | 表格式 / catalog |

`Conflict`、`ResourceExhausted` 映射 1105 / HY000；`Timeout` 映射 3024 / HY000，`Cancelled` 映射 1317 / 70100（A4，已请协议负责人核对，核对前按此写入）。存储内部可以用 `thiserror` 定义 `StorageError`，在 crate 边界转换为 `ferrolap_common::Error`。

### 3.3 ID、版本与路径类型

```rust
// ferrolap-common 已定义：DbId, TableId, TxnId（v3 §3.2）；Version 也定义在 ferrolap-common（r3.13，
// 供 ferrolap-catalog 的 CommittedVersion 使用而不依赖 storage-api），storage-api 直接引用
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Version(pub u64);          // 表级；0 = 建表时的空 Snapshot；每次提交 +1

pub type BucketId = u32;
pub type FileId = uuid::Uuid;         // UUIDv7（v3 §4.2），列存/行存数据文件、PkIndex、Manifest、Snapshot 都用它命名

/// MetaStore 中的表头，唯一可变状态。不直接 derive serde：只经 storage-api 的专用 codec 编解码（§3.6.2），
/// 这样才能拒绝未知键、重复键和未知 format_version
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableHead {
    pub format_version: u32,          // 首字段；编码版本，阶段 0 = 1，不是表状态（r3.13）
    pub version: Version,
    pub snapshot_path: String,        // 对象存储中的 key，见 §5.1
    pub data_epoch: u64,              // 建表为 0；每次 TRUNCATE +1（P-c）。DROP 直接删除表头
}
```

### 3.4 表格式接口（细化 v3 §5.3）

```rust
#[async_trait]                                       // r3.14：因 create 改为 async
pub trait TableFormat: Send + Sync {
    fn kind(&self) -> EngineKind;                    // Column | Row | Hybrid；取代此前草案的 FormatKind，见 §3.7
    fn capabilities(&self) -> FormatCaps;
    fn open(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<Arc<dyn TableHandle>>;
    /// r3.14（M1 待决项 1）：用 PutMode::Create 写 Version 0 空 Snapshot。路径由 PathLayout 生成。
    /// 表前缀仅在建表时由 table.db_id 与 table.id 计算一次，前缀下的相对路径为
    /// snapshot/00000000000000000000_<uuidv7>.json。summary 全 0，返回尚未发布的
    /// TableHead::new(Version(0), snapshot_path, 0)。只写对象存储、不碰 MetaStore；
    /// 批次没生效时该文件是孤儿，由 §5.7「无主表前缀」GC 回收，这里不回滚。
    /// 每个 table.id 只调用一次（重复调用生成不同 key，只多一个孤儿，不影响正确性）。
    /// 对象已存在 → Internal（§4.4：撞名即 bug）。不映射 1062。唯一例外按 §4.5「Create 的重试陷阱」：
    /// 仅 S3 客户端在同一次调用中此前有结果不明的尝试、重试得到 412 时读回整份字节比较，相同视为成功；
    /// 首次即 412 仍为 `AlreadyExists`（上层 Internal）。
    async fn create(&self, table: &TableMeta, store: Arc<dyn ObjectStore>) -> Result<TableHead>;
}

/// r3.14：纯编码函数，不做 IO。
/// expects = [Expect(t/head/{table} = None)]
/// writes  = [Put(t/head/{table} = encode_table_head(head))]（决策 A 紧凑 JSON，§3.6.2）
/// 要求 version == 0、data_epoch == 0、format_version == 1，否则 Internal。
/// catalog 按元数据 r2.8 §3.1 的顺序合成一次 write_batch（Expect c/db、Expect g/orphan/{table_id} = None、Expect c/tbn = None、head.expects、Put c/tb、Put c/tbn、head.writes），不解码表头。
pub fn initial_head_extras(table: TableId, head: &TableHead) -> Result<CommitExtras>;

/// 建表超龄检查。纯函数，从 head.snapshot_path 中的 UUIDv7 取时间戳，
/// 以 now_ms 计算年龄，超过 max_age 返回 Conflict { retryable: true }，原因 CreateTooSlow。
/// 由 DDL 层在 initial_head_extras 之后、CatalogStore::create_table 之前调用，随 P7 实现。
pub fn check_create_age(head: &TableHead, now_ms: u64, max_age: Duration) -> Result<()>;

pub struct FormatCaps {
    pub key_models: &'static [KeysType],             // 阶段 0：[DupKeys]；阶段 1 行存实现 PrimaryKey（UNIQUE KEY 映射到同一套，catalog 仍区分 keys_type，Q13）
    pub predicate_ops: PredicateOps,                 // 支持下推的谓词种类（§9.3）
    pub point_lookup: bool,                          // 阶段 0 生产列存：false（测试替身可为 true）；阶段 1 行存：true
    pub deletion_vector: bool,                       // 阶段 0/1：false；列存 DelVector 在阶段 2
}

#[async_trait]
pub trait TableHandle: Send + Sync {
    /// 读取并解析某版本的 Snapshot 及其引用的全部 Manifest（经 §7 的快照缓存）
    async fn load_snapshot(&self, head: &TableHead) -> Result<Arc<ResolvedSnapshot>>;
    fn reader(&self, snapshot: Arc<ResolvedSnapshot>) -> Result<Box<dyn TableReader>>;
    /// [r3] async：打开时读表头做 max_files_per_table 预检（S7）；同一 txn 可打开多个（S11）
    async fn writer(&self, txn: TxnId, opts: WriteOptions) -> Result<Box<dyn TableWriter>>;
    /// 点查入口，与 TableReader 同一方法语义（§3.7）。阶段 0 生产列存返回 None；
    /// 测试替身与阶段 1 行存返回 Some。协议层不得绕过规划器把本方法当成唯一入口。
    fn point_lookup(&self) -> Option<&dyn PointLookup> { None }
}

pub trait TableReader: Send {
    /// 文件级裁剪后的扫描计划：供 DataFusion 适配层构造 FileScanConfig（§9）
    fn plan(&self, req: &ScanRequest) -> Result<ScanPlan>;
    /// 通用扫描（MemEngine 与兜底路径）；列存的主路径是 §9 的 DataFusion 原生计划
    fn scan(&self, req: ScanRequest) -> Result<SendableBatchStream>;
    /// 与 TableHandle::point_lookup 同一方法。reader 已绑定快照，lookup 时传入该快照，不得改绑到别的 Snapshot；
    /// 实现发现传入的快照与绑定的不一致（按 `snapshot_path` 比较）时返回 Internal。
    fn point_lookup(&self) -> Option<&dyn PointLookup> { None }
}

#[async_trait]
pub trait TableWriter: Send {
    async fn write(&mut self, batch: RecordBatch) -> Result<()>;
    /// 写完所有数据文件和 Manifest，返回待提交结果（尚不可见）
    async fn finish(self: Box<Self>) -> Result<PendingCommit>;
    /// 尽力删除已写文件；失败也没关系，GC 兜底
    async fn abort(self: Box<Self>) -> Result<()>;
}

pub struct PendingCommit {
    pub txn: TxnId,
    pub base_version: Version,                       // 写入开始时看到的版本
    pub expected_schema_version: u32,                // 来自 WriteOptions，提交时校验（S12）
    pub expected_data_epoch: u64,                    // writer 打开时的 TableHead.data_epoch（P-c）
    pub op: CommitOp,
    pub stats: WriteStats,                           // [r3] rows / bytes / files，供响应与指标（S9）
}
// r3：删去 r2 的 `label` 字段——label 是导入语义，由 TxnManager 经 CommitExtras 写入（S2，§5.5）。
// PendingCommit 实现 Serialize/Deserialize（只含 ID、版本号和已持久化的 Manifest 引用），
// 为将来的 2PC（PREPARED）预留；阶段 0 不持久化它（S5，§5.8）。

pub struct WriteStats { pub rows: u64, pub bytes: u64, pub files: u32 }

pub enum CommitOp {
    /// INSERT / Stream Load：追加一个或多个新 Manifest（[r3] 一个 txn 的多个 writer 各产出一个，S11）
    Append { manifests: Vec<ManifestRef> },
    /// Compaction / Manifest 合并 / 行存 Compaction：用新 Manifest 替换若干旧 Manifest（§6.5、§6.7）
    Replace { remove: Vec<String>, add: Vec<ManifestRef> },
    /// TRUNCATE：空 Snapshot（v3 §5.4）
    Truncate,
}

/// [r3] 调用方随提交一起原子写入的附加元数据（S1）。用类型限制：expects 只能是条件，writes 只能是写。
/// r3.13：`CommitExtras`、`MetaExpect`、`MetaWrite` 定义在 `ferrolap-catalog`，由 `ferrolap-storage-api` 再导出（`pub use`）。
/// Committer 把它们与表头的 Expect/Put 合成一个 MetaStore::write_batch，即同一个 redb 写事务。
#[derive(Default)]
pub struct CommitExtras {
    pub expects: Vec<MetaExpect>,                    // 例：txn 仍为 PREPARE、label 属于本 txn、Kafka epoch/offset
    pub writes: Vec<MetaWrite>,                      // 例：txn = VISIBLE、Kafka offset 前移、COPY 已加载文件
}
pub struct MetaExpect { pub key: MetaKey, pub expected: Option<Bytes> }
pub enum MetaWrite { Put { key: MetaKey, value: Bytes }, Delete { key: MetaKey } }

/// [r3] 提交结果。表头冲突在 Committer 内部重试；附加条件失败是正常业务结果，用 Ok 变体返回，不重试。
pub enum CommitOutcome {
    Committed(CommitResult),
    /// extras 中某个 Expect 不满足；key 与当前值原样返回，调用方据此判断（label 已用、僵尸 Kafka 任务、文件已加载）
    PreconditionFailed { key: MetaKey, actual: Option<Bytes> },
}

pub struct CommitResult {
    pub table: TableId,                              // r3.13：供 CommittedVersion 转换
    pub version: Version,
    pub snapshot_path: String,                       // 新 Snapshot 的对象 key（S9）
    pub base_version: Version,
    pub retries: u32,                                // 表头冲突重试次数
    pub lock_wait: Duration,                         // 等待表级提交锁
    pub commit_time: Duration,                       // 第 3~6 步总耗时（§5.5），对应 Stream Load 的 CommitAndPublishTimeMs
    pub stats: WriteStats,
}

/// 与表格式无关的提交器（v3 §5.3），流程见 §5.5
#[async_trait]
pub trait Committer: Send + Sync {
    /// 错误（Err）：TableNotFound（表已 DROP，S10）、SchemaChanged（Conflict 类，S12）、
    ///   Conflict（表头冲突重试用尽）、ResourceExhausted（文件数超限）、Internal（含 extras 触碰保留键）
    async fn commit(&self, table: TableId, pending: PendingCommit, extras: CommitExtras)
        -> Result<CommitOutcome>;
}

/// 快照差异（v3 §5.3）：阶段 4 Dynamic Table 的增量变更源；M4 实现并测试
#[async_trait]
pub trait SnapshotDiff: Send + Sync {
    async fn changes_between(&self, table: TableId, from: Version, to: Version) -> Result<FileChanges>;
}

pub struct FileChanges {
    pub added: Vec<DataFileEntry>,
    pub removed: Vec<DataFileEntry>,                 // Compaction 产生的移除，增量消费方需能区分
    pub truncated: bool,
}

/// [r3] 写入选项（S12）
pub struct WriteOptions {
    /// 打开 writer 时读到的 TableMeta.schema_version；提交时不等则返回 SchemaChanged（映射 ErrorKind::Conflict，消息写明；阶段 0 没有 ALTER，恒等）
    pub expected_schema_version: u32,
    /// 来源：用于指标、Parquet footer 的 `ferrolap.write.source` 和 tracing；不影响语义
    pub source: WriteSource,
    /// 单次有效写缓冲上限（字节）；None = 按 §6.2 用 min(quota 或请求头, 进程内存 × load_memory_limit)
    pub memory_quota: Option<u64>,
    /// 事务截止时间（TxnManager 给出）；超过后 write/finish 返回 Timeout，避免无谓写文件
    pub deadline: Option<Instant>,
}
pub enum WriteSource { Insert, StreamLoad, Files, Copy, RoutineLoad, Compaction, ManifestMerge, Upsert, Delete, RowCompaction }
```

与 v3 §5.3 的差别（r3 新增，需要回写 v3，见 §12）：`writer` 改为 `async` 并接收 `WriteOptions`（打开时要读表头做 `max_files_per_table` 预检，S7）；`PendingCommit` 去掉 `label`、增加 `expected_schema_version` 与 `stats`；`CommitOp::Append` 带多个 Manifest；`Committer::commit` 增加 `CommitExtras`、返回 `CommitOutcome`。一个 txn 可以并发打开多个 `TableWriter`（`Send`，不要求 `Sync`），各自 `finish` 后由调用方把 `manifests` 合并成一个 `Append` 一次提交（S11）；多个 `PendingCommit` 合并时要求 `txn`、`expected_schema_version`、`expected_data_epoch` 相同，`base_version` 取最小值（Append 不依赖它做冲突判断，只用于诊断）。

`TableMeta.db_id: DbId` 是紧跟 `id` 的必填字段（元数据 §1.8、§3.1）。建表后以 `TableHead.snapshot_path` 中的表前缀及墓碑记录的 `storage_prefix` 为权威值，后续提交、读取和 GC 均沿用这些路径，不重新按 `TableMeta.db_id` 计算。将来跨库 RENAME 对这一约定的影响仅限于修改 `TableMeta.db_id`，对象前缀不变；跨库 RENAME 不在本阶段范围内。

### 3.5 格式内部接口（`storage-columnar` 与将来 v1 共用）

放在 `storage-api::segment` 模块，只依赖 Arrow 和 object_store：

```rust
pub trait SegmentFormat: Send + Sync {
    fn format_id(&self) -> SegmentFormatId;           // 列存：ParquetV0 = 0；NativeV1 = 1（阶段 2）。行存 RowSegmentV0 / PkIndexV0 见 §6.7，不走本 trait 的列存 writer
    fn extension(&self) -> &'static str;              // "parquet"
    fn writer(&self, store: Arc<dyn ObjectStore>, path: Path, ctx: SegmentWriteContext)
        -> Result<Box<dyn SegmentWriter>>;
}

#[async_trait]
pub trait SegmentWriter: Send {
    /// 输入已按排序键排好序（MemTable / Compaction 保证）
    async fn write(&mut self, batch: &RecordBatch) -> Result<()>;
    fn bytes_written(&self) -> u64;
    /// 关闭文件，返回文件条目（行数、大小、各列 min/max/null_count、footer 大小等）
    async fn finish(self: Box<Self>) -> Result<DataFileEntry>;
    async fn abort(self: Box<Self>) -> Result<()>;
}
```

Segment 的**读取**在 MVP 不单独抽象：列存直接交给 DataFusion `ParquetSource`（§9）；通用 `scan` 用 parquet-rs 的 `ParquetRecordBatchStreamBuilder` + `ParquetObjectReader`（parquet 59 自带，基于 object_store）。阶段 2 引入 v1 时再抽 `SegmentReader`，读取时按文件条目的 `format` 字段分派。

### 3.6 MetaStore 需要的能力与 TxnManager

各 MetaStore 实现必须满足的语义见[元数据 §1.10](metadata.md#110-各实现必须一致的语义)。

#### 3.6.1 条件批量写（v3 §5.5 已采纳）

```rust
pub enum MetaOp {
    Put { key: MetaKey, value: Bytes },
    Delete { key: MetaKey },
    /// 前置条件：key 当前值等于 expected（None 表示不存在），否则整个批次不生效
    Expect { key: MetaKey, expected: Option<Bytes> },
}
async fn write_batch(&self, ops: Vec<MetaOp>) -> Result<BatchOutcome>; // Applied | Conflict { key, actual }
```

v3 §5.5 已按此形式定义，原来单独的 `compare_and_swap` 变成批次中的 `Expect` 项。`BatchOutcome::Conflict` 返回**第一个**不满足的 key；Committer 依靠这个 key 区分“表头冲突”（重试）与“附加条件失败”（`PreconditionFailed`，不重试），所以 redb 实现必须**按批次顺序**检查 `Expect`，Committer 提交批次把表头的 `Expect` 放在第一项（§5.5）。CREATE TABLE 批次按元数据 §3.1，以 `c/db` 的 `Expect` 开头。

#### 3.6.2 redb 实现约束（架构师意见 5）

- **同步 API**：redb 是同步库，`ferrolap-meta-local` 的每次调用在 `tokio::task::spawn_blocking` 中执行；一次 `write_batch` = 一个 `WriteTransaction`：逐项读取并比较 `Expect` → 任一不满足就 `abort` 返回 `Conflict` → 全部满足再执行写入，`Durability::Immediate` 提交。
- **确定性编码**：`Expect` 按字节比较。规则：(1) Committer 做表头 `Expect` 时使用**第 3 步 `get` 读到的原始字节**，不把解码后的结构重新编码再比较，这是主要保证；(2) 所有会被 `Expect` 的值（`TableHead`、`TxnRecord`、label 值）用固定字段顺序的 struct 编码（`serde_json::to_vec` 紧凑格式，不含 `HashMap`、浮点数；**不使用可选字段**，无值写 0 或空串；`format_version: u32 = 1` 为首字段，字段顺序固定；读到未知 `format_version` 报错，不按旧格式猜测解析，r3.13 / 架构师决策 A，与元数据 r2.7 一致）。`TxnRecord` 的 `ext` 为标准 base64 字符串、`committed` 为 `[{table, version}]`，详见元数据 r2.8 §3.6.2。v1 格式在合入 main 时冻结，之后任何线格式变更必须升 `format_version`。Snapshot / Manifest 不在此列，仍按 §5.4 保留 `#[serde(default)]`；(3) 阶段 0 用黄金字节单测加“编码 → 解码 → 编码字节不变”的往返单测（M1 前补 proptest 属性测试是代码评审的建议，不属于决策 A）。决策记录：`docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`。
- **串行化**：redb 同一时刻只允许一个写事务，所有表的提交、label 预占、txn 状态更新都在 redb 内串行。每个写事务都带 fsync（`Immediate`），所以提交吞吐的上限约等于“每秒可完成的 fsync 次数”。这不影响正确性；阶段 0 的高频小写入已由 `max_files_per_table` 保护（v3 P9），提交延迟与吞吐在 M8 基准中实测，不在此给数字。为了不让长批次拖慢别人：`CommitExtras` 项数上限 `meta_batch_max_ops`（初始值 1,024），label 过期清理分批删除（每批 ≤ 1,024 键）。
- 阶段 1 的 openraft 状态机把整个批次作为一条带前置条件的日志项确定性地应用（v3 §5.5）。

#### 3.6.3 TxnManager（v2/r2 引用但未定义，v3 也未定义）

v3 只在 §5.5 / §9 M3 写了“事务记录（含开始时间，供 GC 保护使用）”“启动时清理未完成事务”，没有定义 `TxnManager` 的接口与归属。**建议**：

- **归属**：trait 与 `TxnRecord`、txn/label 键编码放在 **`ferrolap-catalog`**（与 `MetaStore` trait 同处，v3 §3.2；`storage-api` 和导入层都已依赖 catalog），由**元数据工程师**负责；默认实现 `MetaTxnManager` 只依赖 `MetaStore`，阶段 1 换 openraft 时无需改。导入层是 label 语义（作用域、保留期、状态机）的需求方，存储是 GC 保护和维护任务事务的需求方。已定（A1）：放 `ferrolap-catalog`，由分布式元数据工程师负责。
- 不放存储：存储不应知道 label 的作用域与 3 天保留期；不放导入层：Compaction / Manifest 合并也要登记事务（P11），GC 要读它，存储不能依赖导入 crate。

```rust
// ferrolap-catalog（建议）
#[async_trait]
pub trait TxnManager: Send + Sync {
    /// 分配 TxnId，写 txns[txn] = PREPARE{start_ms, deadline_ms, kind, tables}；带 label 时同批预占
    /// labels[db,label]（Expect 不存在或指向 ABORTED 事务）。label 已被占用 → AlreadyExists(Label { db, label, existing_txn, existing_state })，retryable=false（元数据 §3.6.3）。
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle>;
    /// 给 Committer 用的附加条件与写入：Expect(txns[txn] == 本 handle 持有的 PREPARE 字节)、
    /// Expect(labels[db,label] == txn)（若有）、Put(txns[txn] = VISIBLE{committed, finish_ms})
    fn commit_extras(&self, h: &TxnHandle) -> CommitExtras;
    /// 提交成功后的内存状态更新（事务状态已随批次更新）。
    /// r3.13：参数为 ferrolap-catalog 的 CommittedVersion { table, version, snapshot_path }，
    /// 由 storage-api 的 `impl From<&CommitResult> for CommittedVersion` 转换，catalog 不依赖 storage-api
    fn on_committed(&self, h: TxnHandle, c: &CommittedVersion);
    /// 置 ABORTED{reason}；Expect 仍为 PREPARE，已 VISIBLE 的不改
    async fn abort(&self, h: TxnHandle, reason: AbortReason) -> Result<()>;
    /// 状态为 PREPARE 的事务中最早的 start_ms；无则 None（GC 用，§5.7）
    async fn oldest_active_start(&self) -> Result<Option<SystemTime>>;
    /// PREPARED（2PC）事务引用的 Manifest，GC 把它们加入可达集合（§5.8，阶段 0 恒为空）
    async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>>;
    /// 启动恢复：PREPARE → ABORTED("server restarted")；后台：PREPARE 且超过 deadline → ABORTED("timeout")
    async fn recover_on_startup(&self) -> Result<u64>;
    async fn reap_expired(&self, now: SystemTime) -> Result<u64>;
}

pub struct BeginTxn {
    pub db: DbId, pub tables: Vec<TableId>,
    pub kind: TxnKind,                   // Insert | StreamLoad | Files | Copy | RoutineLoad | Compaction | ManifestMerge | Upsert | Delete | RowCompaction
    pub label: Option<String>,           // 只有导入类有
    pub timeout: Duration,               // 按 kind 取默认值并受上限约束（§5.8）
}
```

事务查询使用元数据 §3.6.3 定义的 `get` / `by_label`，返回 `Result<Option<TxnInfo>>`。

存储侧只调用 `begin`（维护任务）、`commit_extras`、`abort`、`oldest_active_start`、`prepared_manifests`。`Committer` 本身**不依赖** `TxnManager`，只接收 `CommitExtras`，因此 `MemEngine` 与单元测试可以不带事务记录提交。

### 3.7 行存与点查接口（正式接口，现行稿 r3.16）

此前草案中的 `FormatKind` 更名为 **`EngineKind`**，避免与列存 `SegmentFormatId`（ParquetV0 / NativeV1）混淆。二者不要并存为两套互相冲突的枚举。映射为：`FormatKind::Columnar` → `EngineKind::Column`，`FormatKind::Row` → `EngineKind::Row`，`FormatKind::Hybrid` → `EngineKind::Hybrid`。`TableFormat::kind()` 返回 `EngineKind`。表属性 `orientation` 与 `EngineKind` 一一对应，取值 `column` / `row` / `hybrid`，由 catalog 持久化。

`primary_key` / `orientation` / `clustering_key` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回。规则（已决策）：

- 系统默认仍是 `orientation=column` 的 Duplicate 列存表。
- 阶段 1 带 `PRIMARY KEY` 或 `UNIQUE KEY` 的表默认 `orientation=row`（建表也可显式指定 `row`）。
- **`UNIQUE KEY` 映射到主键（已决策，总体方案 Q13）**：阶段 1 不实现独立的 Unique 存储模型，也不提供 Merge-on-Read Unique。`UNIQUE KEY` 与 `PRIMARY KEY` 两种建表语法都接受；catalog 保留用户写下的 `keys_type`（`UNIQUE_KEYS` 或 `PRIMARY_KEYS`），以便 `SHOW CREATE TABLE` 还原。存储层二者共用 `ferrolap-storage-row`、同一套主键索引、`point_lookup` 以及按键的 UPSERT / DELETE。`UNIQUE KEY (cols)` 的列就是表的键，等价于 `PRIMARY KEY (cols)`。MySQL 式二级 UNIQUE 约束、一张表多个 UNIQUE 索引，阶段 1 不支持，必须明确返回 `Unsupported`。`REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义阶段 1 不做，只做全行 UPSERT。PRIMARY KEY 另加非空约束，由写入路径与存储执行。仅有 `UNIQUE KEY`、没有 `PRIMARY KEY` 的表与有 `PRIMARY KEY` 的表相同：阶段 1 默认 `orientation=row`，共用同一套实现。
- `hybrid` 只在阶段 2 提供，且必须显式声明，不能变成建表默认值。阶段 0 / 阶段 1 若收到 `orientation=hybrid`，必须返回 `Unsupported`。
- 阶段 0 写入仍然只实现 Duplicate。对尚未实现的 PK / Unique 表（catalog 已记下 `primary_key` 或非 Duplicate 模型）发起写入，必须报错（建议 `Unsupported`，阶段 0 具体错误码见测试计划 Q-T18，不用 1062 / 23000），并在消息中写明“阶段 0 尚未实现主键 / Unique 表写入”，**不得**静默按 Duplicate 追加。用户可见验收在 **M2**（SQL / 写入开始处），列存生产路径回归在 **M4**；不挂在 S0/M1，也不挂在产品决策 D2 上（DEP-06，§10）。
- `ferrolap-storage-row` 在阶段 1 创建，不在阶段 0 创建。阶段 0 用 `storage-api` 内的内存或测试替身（`MemEngine` 的行存 / 点查路径）锁住下述契约：同一套 `Committer` + Snapshot 可见性、墓碑 / “同一主键只保留最新一行”、`data_epoch` 变了不重试。测试替身不是生产行存，也不把数据写到对象存储之外的“本地事实来源”。

```rust
/// 表引擎形态，与 catalog 的 orientation 一一对应。
/// 取代此前草案中的 FormatKind（见本节开头的映射）。
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EngineKind { Column, Row, Hybrid }

/// D2：HSAP 点查。keys 是一行一个主键（或主键列组成的 RecordBatch），用于等值与批量 IN。
/// 不得用 scan + filter 实现。found[i] == false 包含“键不存在”和“已被墓碑删除”。
#[async_trait]
pub trait PointLookup: Send + Sync {
    async fn lookup(&self, keys: &RecordBatch, snapshot: &ResolvedSnapshot, projection: &[usize])
        -> Result<(RecordBatch, BooleanArray)>;     // found[i] 表示第 i 个键是否命中且可见
}

/// 行存写入。upserts / deletes 按主键列编码。
/// apply 只写出不可见的 RowSegment / PkIndex（或 delta）并返回 PendingCommit，
/// 由调用方交给现有 Committer 提交；实现不得自开事务、不得自己把数据变可见。
/// 生产实现放在阶段 1 的 ferrolap-storage-row；阶段 0 由 MemEngine 测试替身提供。
#[async_trait]
pub trait RowStore: Send + Sync {
    async fn apply(&self, txn: TxnId, upserts: &RecordBatch, deletes: &RecordBatch)
        -> Result<PendingCommit>;
    fn point_lookup(&self) -> &dyn PointLookup;
}

/// 写入 / Compaction 合并策略（架构决策文档第 6 节）；阶段 0 只有 Duplicate（恒等）
pub trait MergePolicy: Send + Sync {
    fn keys_type(&self) -> KeysType;
    fn merge_sorted(&self, batch: RecordBatch) -> Result<RecordBatch>;
}
```

相对 r3.7 的接口形状，`RowStore::apply` 的返回值由 `Result<()>` 改为 `Result<PendingCommit>`，以便与“DataSink / 行存不自己开事务、提交权在 coordinator”一致。

**点查路径（已决策）**：

- 点查必须进入查询执行计划，做成 **PointLookup 算子**（EXPLAIN、权限检查、语句快照、投影与残余谓词、以及以后的 Processor 迁移都需要它）。
- 该算子执行时短路调用存储的 `point_lookup`（`TableHandle::point_lookup` 与 `TableReader` 的同一方法），**不得**再走 scan + filter。
- **不得**从协议层绕过规划器直接调存储。语句带 join 或其他算子时，PointLookup 只是计划里的一个源算子。
- 对象存储优先和 MySQL 协议范围都不缩小；点查仍走现有 `COM_QUERY`，不新增协议路径。
- **点查必须读到本会话已提交行**：执行时绑定该语句的已提交 Snapshot（语句级快照），其中包含本会话在本语句开始前已经成功提交的行。不得使用早于本会话最近一次成功提交的过期快照。`TableReader::point_lookup` 使用该 reader 已绑定的 Snapshot，不得改绑。

**事务与提交（已决策）**：行存必须共用现有 `Committer` + `TxnManager`，不另起事务栈。label、Expect、`data_epoch`、`CommitExtras`、冲突重试（仅当 epoch 未变才重试，且重试前必须重新绑定快照）规则与列存完全相同。阶段 1 的并发写入仍走 Committer CAS；除已有的 `PREPARED` 预留外，阶段 1 不再为行级另外做 2PC。

Hybrid 在阶段 2 的意向仍是列存 + 行存双写、同一次 `Committer` 提交，但 `hybrid` 不是默认形态，必须显式声明。阶段 2 还要解决两边删除的可见性对齐，见 §6.6、§6.7。

## 4. 存储后端：object_store 抽象

### 4.1 选型（Q2 已定）

- 阶段 0 后端层就是 `object_store` 0.13.x 的 `ObjectStore` trait（DataFusion 55.2 要求 `object_store ^0.13.2`），不再自定义 `ObjectStorage` trait，**不引入 opendal**。
- 存储后端工厂（v3 §3.2）按配置 `storage.backend = local | memory | s3` 生成 `Arc<dyn ObjectStore>`（**M1 只实现 `memory`**：`local` / `s3` 能解析配置，但构造时返回 `Unsupported`，消息注明「存储 S1」；M1 不启用 `object_store` 的 `fs` / `aws` feature），同一个实例同时交给表格式（写）和 DataFusion `RuntimeEnv`（读），两边看到的是同一套语义。
- **r3.24**：`s3` 由自研最小 S3 客户端（`ferrolap-storage-api::s3`）实现同一个 `ObjectStore` trait，**不启用** object_store 的 `aws` 特性（它引入的 quick-xml 0.39 有未修补的安全公告，修补版需要 object_store 0.14，而 DataFusion 55 / parquet 59 要求 object_store ^0.13.2）。自研客户端只是该 trait 的另一个实现，不违反 Q2，读写栈、DataFusion 读路径与关闭栅栏都不改。
- opendal 留作后续实现：需要 HDFS / OSS / COS 等 object_store 不支持的后端时，用 `object_store_opendal` 把 opendal 包成 `ObjectStore` 接入，对上层透明；适配代码届时单独建 crate（Q2 已定）。版本约束见 v3 §4.2（0.58.0 是最后一个支持 object_store 0.13 的版本）。

### 4.2 后端

| 后端 | 实现 | 阶段 0 | 说明 |
| --- | --- | --- | --- |
| `local` | `DurableLocalFileSystem`：包装 `object_store::local::LocalFileSystem`（§4.3） | 已实现 | root = `<data_dir>/storage`（v3 §5.6）。对象存储优先的目标后端，须在配置中显式选择 |
| `memory` | `object_store::memory::InMemory` | 省略时的默认值 | 省略 `storage.backend` 时使用；对象随进程消失。`Engine::open()` 也走 memory 路径 |
| `s3` | 自研最小 S3 客户端（`ferrolap-storage-api::s3`），实现 object_store 0.13.x `ObjectStore` trait，不启用 object_store `aws` 特性（r3.24） | 仅 MinIO 冒烟（Q3） | 阶段 0 只支持 http，endpoint 须为回环地址或显式 `allow_http = true`；`https` 返回 Unsupported 并拒绝启动。凭据只从 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 环境变量读取，不得进入配置文件和日志。配置段 `[storage.s3]`：`endpoint`、`bucket`、`prefix`、`region`（默认 `us-east-1`）、`allow_http`（默认 false），`deny_unknown_fields`（未知键报错）。path-style 寻址，SigV4 签名。S3 不产生 `#<n>` 暂存。启动时做条件写探测（§4.4），不符即拒绝启动、非零退出（M4-04 已落地） |

`Config::default()` 同样使用 memory。生产配置须显式选择 local 或 s3。将来若将省略值改为 local，须另开同时修改文档和代码的 PR。

### 4.3 `LocalFileSystem` 的实际行为（object_store 0.13.2 `src/local.rs`，已核实）

| 操作 | 源码行为 | 对 Ferrolap 的含义 |
| --- | --- | --- |
| `put_opts`，`PutMode::Overwrite` | 在目标同目录下用 `create_new` 建临时文件 `<目标名>#<n>`（`new_staged_upload`），写完后 `std::fs::rename` 到目标名 | 读者看不到半个文件，但**全程没有任何 `sync_all` / `sync_data` 调用**（文件内搜索不到 `sync`），掉电后内容和目录项都可能丢失 |
| `put_opts`，`PutMode::Create` | 写临时文件后用 `std::fs::hard_link(临时, 目标)`，目标已存在时返回 `Error::AlreadyExists`，然后删除临时文件 | **put-if-absent 是原子的**（依赖文件系统支持硬链接）；同样不 fsync |
| `put_opts`，`PutMode::Update` | 直接返回 `NotImplemented` | 本地后端**不能**做基于版本的 CAS，所以提交点不能放在对象存储上（P2 的理由之一） |
| `put_multipart_opts` → `complete` | 临时文件分片写入，`complete` 时 `rename` 到目标；`PutMultipartOptions` 没有 `mode` 字段 | 大文件上传没有条件写，也不 fsync |
| `list` | 名字中含 `#<数字>` 的文件被视为未完成上传，不出现在列举结果里（`is_valid_file_path`，测试 `list_hides_incomplete_uploads`）；用户路径不允许以 `#<数字>` 结尾 | 临时文件天然对列举不可见 |
| 进程崩溃后的临时文件 | 不会自动清理 | 由 GC 清理（§5.7） |

v3 §5.4 的描述（“先写临时文件再 rename，但不做 fsync”）与源码一致。

**`DurableLocalFileSystem`**：实现 `ObjectStore`，读、列举、删除、`head` 都委托给内部的 `LocalFileSystem`，只重写两个写入入口：

```text
put_opts(path, payload, mode):
  1. 在目标目录建临时文件 <目标名>#<n>（create_new，n 冲突则 +1；与 LocalFileSystem 同一约定）
  2. 写入 payload → file.sync_all()
  3. mode = Overwrite：rename(临时, 目标)
     mode = Create：hard_link(临时, 目标)（已存在 → AlreadyExists），再删除临时文件
     mode = Update：NotImplemented（与上游一致）
  4. fsync 父目录（打开目录 fd 后 sync_all）；如果第 1 步新建了中间目录，逐级 fsync 新建目录的父目录
  5. 返回
put_multipart_opts → complete:
  分片写入临时文件；complete 时 sync_all → rename → fsync 父目录
```

- 临时文件命名沿用 object_store 的 `#<n>` 后缀（v3 §5.4 已采纳；远端 PR 分支仍写 `.tmp-` 前缀，见 §12.2 第 1 条）：这样 `LocalFileSystem::list` 会自动隐藏它们，读者和 GC 的列举逻辑都不用特殊处理，也不会和用户路径冲突（§12.2 第 5 条）。
- fsync 父目录用 `std::fs::File::open(dir)?.sync_all()`（Linux/macOS 可用；Windows 不支持对目录这样 fsync，阶段 0 只承诺 Linux/macOS 的持久性）。
- 这一层大约一两百行代码，放在 `storage-api` 的后端工厂模块中；同一套存储一致性测试必须在 `InMemory`、`DurableLocalFileSystem`、MinIO 上都通过。

### 4.4 一致性假设

存储层只依赖下列语义，三种后端都满足：

| 语义 | 用途 | local（包装后） | memory | S3 |
| --- | --- | --- | --- | --- |
| 写成功后可读、内容完整 | 所有写入 | ✅ | ✅ | ✅（自 2020-12 起强一致） |
| 写成功即持久 | 提交点之前必须持久 | ✅（§4.3 补强） | 不适用 | ✅ |
| `PutMode::Create` | Snapshot 写入的防御性检查（§5.5） | ✅（hard_link） | ✅ | 依赖服务端 `If-None-Match: *`。启动时在 `<prefix>/_ferrolap/probe/<uuidv7>` 探测：首次 Create 须 200、再次须 412，探测对象随后删除；不符即以 Unsupported 拒绝启动。不支持条件写关闭的退化模式（r3.24） |
| 范围读 | Parquet footer / 列块 | ✅ | ✅ | ✅ |
| 列举 | 只用于 GC，不在查询路径上 | ✅ | ✅ | ✅ |
| 不依赖 | rename、追加写、`PutMode::Update`、目录 | — | — | — |

正确性不依赖 `PutMode::Create`：所有文件名都含 UUIDv7，正常流程中两个写者不会写同一个 key；提交点在 `MetaStore`。`Create` 只用来提前发现 bug（例如 UUID 生成错误）。

### 4.5 重试、超时与大文件上传

- **重试（r3.24）**：S3 客户端内部重试，常量：首次之后最多重试 10 次、总时长 3 分钟、指数退避加全抖动（初始 100ms，上限 15s）；单请求超时 30s、连接超时 5s，均为内部常量，不进配置。可重试：连接错误、408/429/500/502/503/504、响应体 `SlowDown` / `InternalError`；409 仅对 Create 重试，之后按下条判定。各操作：GET / HEAD / LIST / DELETE 可重试，DELETE 的 404 视为成功；PUT Overwrite 与 UploadPart 可重试；Abort 可重试，`NoSuchUpload` 视为成功；Create 按下条；Complete 可重试，若前次结果不明、重试得到 `NoSuchUpload`，HEAD 目标并比对 ETag 是否为 `…-N`。其余 4xx 不重试。本地后端不重试 IO 错误。
- **`Create` 的重试陷阱（r3.24）**：第一次请求实际已成功但响应丢失时，重试会得到 412。仅当同一次调用中此前有结果不明的尝试（超时、连接断开、5xx、409），而重试得到 412 时，读回整份对象与本次字节逐字节比较，相同即成功，不同按 `AlreadyExists` 处理（上层为 `Internal`）。首次尝试即 412 直接按 `AlreadyExists` 处理，与 memory / local 一致（Q6b，撞名即 bug）。ETag 不作为相同的依据（只可用于快速判「不同」）。同一规则也适用于 §3.4 `TableFormat::create`。
- **大文件**：数据文件用 parquet 59 的 `AsyncArrowWriter` 直接包一个 `object_store::buffered::BufWriter`（小于缓冲阈值时单次 `put`，超过则自动走 `put_multipart`）。parquet 59.2 中的 `ParquetObjectWriter` 已标记为 deprecated，其说明要求改为直接传 `BufWriter`（arrow-rs issue #10308），所以不用它。流式写出，不在内存中拼完整文件。S3 分片下限为 5 MiB、单对象最多 10,000 片；`BufWriter` 默认容量与分片大小的取值在 S3 冒烟测试中确认，本文不预设。
- **未完成的 multipart（r3.24）**：上传失败或被 Drop 时尽力 Abort（在 runtime 上 spawn）；Complete 返回 412 后必须 Abort（实测 412 后该 upload 仍残留）；close 之后 put_part / complete 失败且不发布。残留对列举不可见，不影响正确性。按 `orphan_grace` 用 `ListMultipartUploads` 回收为后续项；运维建议配置 `AbortIncompleteMultipartUpload` 生命周期规则。S3 不产生 `#<n>` 暂存，staging GC 对 S3 为空操作；本地后端的残留 `#<n>` 文件由 GC 清理。生产写入目前不走 multipart（段、Manifest、Snapshot 都是单次 `put_create`）。
- **测试（r3.24）**：MinIO 用例经产品后端工厂运行，标 `#[ignore]`，由 `FERROLAP_TEST_S3_*` 与 AWS 凭据环境变量启用，只在本机运行；被显式运行但缺环境变量时直接失败。客户端语义与暂时性错误用例用进程内故障代理，不依赖 MinIO，作为普通测试常跑。

### 4.6 opendal 作为后续实现

触发条件：需要 object_store 不支持的后端，或需要 opendal 的某个 layer。做法：新 crate（例如 `ferrolap-storage-opendal`）用 `object_store_opendal` 把 opendal `Operator` 包成 `ObjectStore`，在后端工厂中加一个 `backend` 取值即可，表格式与查询层不改。约束：`object_store_opendal` 版本必须与当时 DataFusion 依赖的 object_store 主版本一致（2026-11-13：最新 0.60.5 要求 `object_store ^0.14.1`；0.58.x 对应 0.13），这一点由 CI 的 `cargo tree -d` 检查（v3 §8.3）兜底。

## 5. 文件布局、元数据快照、提交与事务

### 5.1 布局（沿用 v3 §5.6）

```text
<storage root>/                                  # local：<data_dir>/storage；s3：s3://bucket/prefix
├── db_<db_id>/tbl_<table_id>/
│   ├── data/<uuidv7>.parquet                    # 列存 Segment（数据文件）
│   ├── data/<uuidv7>.row                        # 阶段 1：RowSegment（§6.7）
│   ├── data/<uuidv7>.pkidx                      # 阶段 1：PkIndex（§6.7）
│   ├── data/<uuidv7>.del                        # 预留：列存删除向量（roaring），阶段 2
│   ├── manifest/<uuidv7>.json                   # Manifest（按 kind 区分 ColumnSegment / RowSegment / PkIndex）
│   └── snapshot/<version 补零 20 位>_<uuidv7>.json  # Snapshot
└── load_error_log/<txn_id>.log                # Stream Load 错误行明细（数据接入设计 §8.5）；按表 GC 循环删除到期文件
<data_dir>/
├── meta/ferrolap.redb                           # MetaStore：catalog、table_head、ID、label、事务记录
├── LOCK
└── log/
```

- 建表时用数字 ID 生成表前缀（§3.4）。后续沿用表头与墓碑记录的路径，重命名不影响对象路径。
- 版本号补零到 20 位（`u64` 最大 20 位），使字典序等于数值序，GC 和运维工具按版本列举时直接有序。
- Snapshot 文件名同时带版本号和 UUIDv7：同一版本号的两次提交尝试（CAS 失败后重试、崩溃后重做）写的是不同文件，不会互相覆盖。
- 扩展名 `.json` 标识编码（P3）；将来换编码只需换扩展名，读取时按扩展名 + `format_version` 分派。
- S3 单前缀请求速率（AWS 文档：每个分区前缀每秒 3,500 次写类请求、5,500 次读类请求）在阶段 0 不处理，不加哈希前缀（Q11 已定）；路径生成集中在一个 `PathLayout` 模块里，将来改动只动一处。

### 5.2 P2 结论：表头指针放在 MetaStore（redb），用 CAS 更新

**结论**：`table_head[table_id] = TableHead { format_version, version, snapshot_path, data_epoch }`（三个状态字段加编码版本，§3.3）存在 `MetaStore` 中，提交点是 redb 事务中的 CAS（`Durability::Immediate`）。catalog 也在 `MetaStore`。对象存储条件写（Iceberg/Delta 式）作为阶段 3 的可选“无状态”模式（Q9 已定）。

**理由**：
1. **本地后端做不到对象存储 CAS**：object_store 0.13.2 的 `LocalFileSystem` 对 `PutMode::Update` 直接返回 `NotImplemented`（§4.3）；只靠 `PutMode::Create` 做“版本文件抢占”还需要额外的“最新版本发现”机制（列举或指针文件），复杂度更高。
2. **原子性**：Stream Load label、txn 状态本来就在 redb 中，和表头放在同一个事务里提交最简单，天然保证“label 存在 ⇔ 数据可见”。
3. **远端兼容性**：S3 兼容存储对条件写的支持不一致（上游 object_store 为此专门提供了不做条件写的选项；Ferrolap 的 S3 后端不支持该退化，以启动探测拒绝，见 §4.4）；在 S3 上实现多写者提交通常需要额外的协调服务，正是要避免的依赖。
4. **演进**：阶段 1 换成 openraft 元数据服务时只替换 `MetaStore` 实现，提交逻辑不变；Snapshot 文件本身完整自描述，将来做“对象存储条件写”模式时不需要改格式。

### 5.3 Snapshot 与 Manifest 格式

```rust
#[derive(Serialize, Deserialize)]
pub struct Snapshot {
    pub format_version: u32,                   // 阶段 0 = 1
    pub snapshot_id: Uuid,                     // 与文件名中的 UUIDv7 相同
    pub table_id: TableId,
    pub version: Version,
    pub parent_version: Option<Version>,
    pub parent_path: Option<String>,           // 上一版本 Snapshot 的 key，供 GC 和审计沿链回溯
    pub schema_version: u32,
    pub timestamp_ms: i64,
    pub operation: SnapshotOp,                 // Create | Append{txn}（label 经 txn 记录查，Committer 不认识 label）| Replace{reason, txn} | Truncate
    pub manifests: Vec<ManifestRef>,           // 当前可见的全部 Manifest（可含多种 kind，见下）
    pub summary: TableSummary,                 // 行数、字节数、文件数、Manifest 数
    #[serde(default)]
    pub properties: BTreeMap<String, String>,  // 扩展用；未知键原样保留
}

#[derive(Serialize, Deserialize)]
pub enum ManifestKind {                       // 同一 Snapshot 下按 kind 分 Manifest
    ColumnSegment,                             // 阶段 0 默认；缺省值保持前向兼容
    RowSegment,                                // 阶段 1
    PkIndex,                                   // 阶段 1
}

pub struct ManifestRef {
    pub path: String,
    #[serde(default)]
    pub kind: ManifestKind,                    // 缺省 = ColumnSegment
    pub added_in_version: Version,             // 引入该 Manifest 的版本（Rowset 版本的对应物）
    pub num_files: u32,
    pub num_rows: u64,
    pub bytes: u64,
    pub buckets: Vec<BucketId>,                // 含有哪些 bucket，用于 bucket 裁剪时跳过整个 Manifest
    pub column_ranges: Vec<ColumnRange>,       // Manifest 级 min/max（只记排序键列），不读 Manifest 也能裁剪
    pub columns: Vec<ColumnStats>,             // Manifest 级完整列汇总（含 NDV），供 Snapshot 增量合并与 statistics()
}

#[derive(Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    pub manifest_id: Uuid,
    pub table_id: TableId,
    pub schema_version: u32,
    #[serde(default)]
    pub kind: ManifestKind,                    // 与 ManifestRef.kind 一致；缺省 = ColumnSegment
    pub created_by: ManifestOrigin,            // Commit{txn} | Compaction | ManifestMerge | RowCompaction
    pub files: Vec<DataFileEntry>,
}

#[derive(Serialize, Deserialize)]
pub struct DataFileEntry {
    pub path: String,
    pub format: SegmentFormatId,               // 列存：ParquetV0，v1 推出后按此分派（v3 §5.6）；行存：RowSegmentV0 / PkIndexV0，见 §6.7
    pub bucket_id: BucketId,
    pub bucket_scheme_version: u32,            // r3.14：必填，不加 serde(default)；阶段 0 = BUCKET_SCHEME_V1。缺失即报错
    pub partition_id: Option<PartitionId>,     // MVP 恒为 None（默认分区）
    pub num_rows: u64,
    pub file_size: u64,
    pub footer_size: u32,                      // 用作 metadata_size_hint，一次读到 footer
    pub created_ms: i64,                       // 用于构造 DataFusion ObjectMeta.last_modified，免 HEAD 请求
    pub columns: Vec<ColumnStats>,             // 按列 ID：min / max / null_count / uncompressed_bytes / ndv_sketch
    pub sort_key: Vec<ColumnId>,               // 文件内的排序键
    #[serde(default)]
    pub deletion_vector: Option<DeletionVectorRef>,  // 预留，阶段 2（v3 §5.6）
}

#[derive(Serialize, Deserialize)]
pub struct ColumnStats {
    pub column_id: ColumnId,
    pub min: Option<StatValue>,                // 字符串截断规则见 §8.6
    pub max: Option<StatValue>,
    pub null_count: u64,
    pub uncompressed_bytes: u64,               // 该列未压缩字节，可加总
    #[serde(default)]
    pub ndv_sketch: Option<Vec<u8>>,           // M4 起写入；算法与编码见 §8.6，JSON 编码见下文
}

pub struct TableSummary {
    pub num_rows: u64,
    pub bytes: u64,
    pub num_files: u32,
    pub num_manifests: u32,
    pub columns: Vec<ColumnStats>,             // 全表合并后的 min/max/null_count/uncompressed_bytes/ndv
}
```

- `StatValue` 是存储层自己的可序列化标量（类型标签 + 值，Decimal 用字符串），不使用 DataFusion 的 `ScalarValue`，保持 `storage-api` 不依赖 DataFusion。DATE / DATETIME、浮点列、二进制与字符串精度的冻结规则见 §8.6（C2–C5）。
- **二进制统计的 JSON 编码（M1，#22）**。`StatValue::Bytes` 和 `ndv_sketch` 与决策 A 的 `TxnRecord.ext` 一致，使用 RFC 4648 §4 标准字母表、带填充的 base64 字符串。例如 `{"Bytes":"AP8="}`。解码只接受规范形式，拒绝缺填充、多余填充、URL-safe 字母表、空白、非零尾位及数组形式；解码错误归为 `Internal`。`ndv_sketch` 的 `None` 与 `Some(vec![])` 同义，编码器对两者都写 `""`。字段缺失或值为 `""` 时解码为 `None`，`null` 和数组均以 `Internal` 拒绝。`Manifest.format_version` 仍为 1，M4 前没有非内存 Manifest 实例，无需迁移。
- 统计列范围按 Q10（已定，按推荐）：排序键列 + 所有定长数值/日期列 + 前 32 个字符串列（截断 64 字节）；表属性 `stats_columns` 可覆盖。NDV 草图覆盖同一列集合。
- Snapshot 持有完整的 Manifest 列表（不是增量），读一个 Snapshot 就能知道全部可见 Manifest；列表随提交次数增长，由 §6.5 的 Manifest 合并控制。
- **按 kind 分 Manifest（已决策，r3.8）**：行存数据文件和主键索引文件必须进入**同一个 Snapshot** 的可达集合。推荐在同一 Snapshot 下按 `ManifestKind` 分 Manifest（`ColumnSegment` / `RowSegment` / `PkIndex`）；也可以是 Snapshot 引用的兄弟 Manifest 列表。无论哪种，`TableHead` 仍然只能有一个当前 Snapshot 指针。阶段 0 的 `kind` 缺省为 `ColumnSegment`，`#[serde(default)]` 保证旧 JSON 可读。GC 与 `statistics()` 都必须按 kind 解释条目，不能把 PkIndex 文件当成列存 Segment 扫描。
- **`TableSummary` 计数规则（已决策）**：
  - `num_rows` 是该 Snapshot 下的**可见行**：Duplicate 列为各 ColumnSegment 行数之和；主键 / Unique 表为「同一主键的最新一行」，**不含墓碑**。PkIndex 条目数不加进行数。行存 Manifest / 文件条目上的 `num_rows` 可以记录物理行数（含过期版本与墓碑）供诊断，但不得把这些值简单加总写入 `TableSummary.num_rows`；`Committer` 按本次提交的净可见行变化增量维护（新插入的活行减去被更新或墓碑隐藏的活行）。
  - `bytes` 与 `num_files` 计入当前 Snapshot **可达的全部数据与索引文件**（`ColumnSegment` + `RowSegment` + `PkIndex`）。Snapshot / Manifest 文件本身计入 `num_manifests`，**不计入** `num_files` 和（就文件本体而言的）数据 `bytes`。
  - `max_files_per_table`（默认 10,000）按这个 `num_files` 计算；S7 的三次预检同样适用（§6.3）。一次主键写入若同时新增 RowSegment 与 PkIndex 文件，按两个文件计数。
  - Manifest 个数仍由 `max_manifests`（初始值 64）单独限制，且不得跨 `ManifestKind` 合并（§6.5）。
- `TableSummary` 和每个 `ManifestRef` 都带列级汇总（`ManifestRef.column_ranges` 仍只用于排序键的快速裁剪；完整列汇总放在 `ManifestRef.columns`，与 `TableSummary.columns` 同结构）。列级统计的增量合并不变：Append 为 `merge(旧汇总, 新 Manifest 汇总)`；Replace 为剩余 `ManifestRef.columns` 的合并（O(Manifest 数)，有合并策略时通常 ≤ 64），不打开数据文件、也不遍历文件条目。`num_rows` / `num_files` / `bytes` 按上款规则维护，不得把 PkIndex 的条目数并进 `num_rows`。因此 `statistics()` 从已缓存的 `ResolvedSnapshot.snapshot.summary` O(1) 取值，规划期禁止重新遍历 Manifest 合并统计。
- 编码由 `ferrolap-stats`（独立 crate，不依赖 DataFusion）提供合并与序列化；`storage-api` 只存不透明字节，`storage-columnar` 的 `TableWriter` / `Committer` 调用它。算法已决策，见 §8.6。

### 5.4 P3 结论：Manifest / Snapshot 编码用 JSON

**结论**：阶段 0 用 `serde_json`，文件扩展名 `.json`，每个文件带 `format_version`；读取时按扩展名和 `format_version` 分派，与版本无关的新字段（`properties`、`kind`、`deletion_vector`、`ndv_sketch` 等）一律 `#[serde(default)]`，读者忽略未知字段，保证前向兼容；`DataFileEntry.bucket_scheme_version`（r3.14）是例外：必填，缺失即报错，阶段 0 写 `BUCKET_SCHEME_V1`。暂不压缩。v1 读者（本变更之后）接受 `StatValue::F64`；`format_version != 1` 仍拒绝；不得把未知 `StatValue` 变体当成缺省字段忽略。

**格式版本（r3.13，决策 A 的边界）**：`format_version` 对 Snapshot 和 Manifest 都是必填字段，不用 `serde(default)` 补默认值；只有与版本无关的字段（`properties`、`kind`、`deletion_vector`、`ndv_sketch`）可以 `serde(default)`。Snapshot 与 Manifest 各自定义版本常量，Manifest 单独用 `MANIFEST_FORMAT_VERSION`，不复用 `SNAPSHOT_FORMAT_VERSION`。M1 的 `decode_snapshot` / `decode_manifest` 按扩展名和 `format_version` 分派，只接受 `format_version = 1`，两者各有一条“v2 被拒绝”的测试。这两类文件不做字节比较，所以不受 MetaStore 值“无可选字段”规则约束（§3.6.2）。

**理由**：MVP 的规模下（单表文件数上限 `max_files_per_table = 10,000`，v3 §5.4）Manifest 和 Snapshot 都很小，JSON 的解析开销不是瓶颈，且已有快照缓存（§7），常规查询根本不读这些文件；JSON 便于人工检查、测试比对和故障排查；serde 让以后切到二进制编码（protobuf/prost 等）只需新增一种扩展名，不改数据模型。何时切换由 S3 冒烟测试和 M8 基准中的快照加载耗时决定（Q5 已定 JSON）。

### 5.5 提交流程（v3 §5.4 的细化）

**建表（r3.14，M1 待决项 1）**：`allocate_table_id` → 填 `TableMeta` → `TableFormat::create`（写 Version 0 空 Snapshot，返回未发布表头）→ `initial_head_extras`（`Expect(t/head/{table} = None)` + `Put` 表头）→ `check_create_age`（由 DDL 层调用，超龄返回 `Conflict { retryable: true }`，原因 `CreateTooSlow`）→ `CatalogStore::create_table`（入口先校验 `meta.db_id == db` 以及 head 的键和唯一一项 `Put`，再把 `Expect(c/db/{db} == Normal 原始字节)`、`Expect(g/orphan/{table_id} = None)`、`Expect(c/tbn = None)`、`head.expects`、`Put c/tb`、`Put c/tbn`、`head.writes` 按序合成一次 `write_batch`，完整顺序与错误映射见元数据 r2.8 §3.1；`g/orphan` 的 `Expect` 失败时返回 `Conflict { retryable: true }`，原因 `OrphanTombstoned`）。DDL 层处理这两种可重试冲突，从 `allocate_table_id` 重来，最多重试 3 次，仍失败返回 1105/HY000。批次生效即建表完成；不生效则 Version 0 Snapshot 成为孤儿，由 §5.7 回收。table id 不重用（元数据 r2.8 §3.1，依据 §3.6.5，前提是 `id/*` 事务用 `Durability::Immediate`），失败的 id 作废；id 跨节点不保证按时间递增。DROP 由 DDL 层从表头取得实际表前缀并传给 catalog，catalog 按键删除 `t/head/{table}`（§5.7）；TRUNCATE 走下文的 `CommitOp::Truncate`。

```text
TxnManager.begin(...) → TxnHandle                          # 导入层或维护任务调用；label 在此预占（§5.8）
TableHandle.writer(txn, opts)（可多个，S11）                 # 预检 max_files_per_table（S7）
TableWriter.finish()
 1. 写数据文件：列存为 data/<uuidv7>.parquet；阶段 1 行存为 data/<uuidv7>.row 与 data/<uuidv7>.pkidx（同样使用流式 put / multipart，等待对象写入成功后再继续）
 2. 写 Manifest：manifest/<uuidv7>.json（put，PutMode::Create；行存按 kind 分别写 RowSegment / PkIndex Manifest）
 → 返回 PendingCommit{ txn, base_version, expected_schema_version, expected_data_epoch, op = Append{manifests}, stats }

Committer.commit(table, pending, extras = TxnManager.commit_extras(h) ⊕ 调用方自己的 extras)
                                                  # 单机：按表持有提交锁，锁内只做 3~5
 0. 校验 extras：键不得落在存储保留前缀（`t/head/`、catalog 对象），项数 ≤ meta_batch_max_ops，否则 Internal
 3. get(table_head[t]) → 原始字节 B 与解码值 head（version v、snapshot_path、data_epoch；经 codec 解码，未知 format_version 报错）；不存在 → TableNotFound（表已 DROP，S10），不重试
    从快照缓存取 ResolvedSnapshot（未命中则从对象存储读）
    检查：schema_version ≠ pending.expected_schema_version → SchemaChanged，不重试（S12）
          data_epoch ≠ pending.expected_data_epoch → Conflict（表已被 TRUNCATE，P-c），不重试，避免把行写回空表
          op = Append：仅当 data_epoch 未变，才把本次 Manifest 追加到最新 Snapshot（中间若有其他 INSERT，rebase 到新版本后重试）
          op = Replace：remove 中的 Manifest 必须全部仍在 v 的列表中，否则放弃（产物交给 GC）
          op = Truncate：生成空 Snapshot，data_epoch' = data_epoch + 1
          文件数 + 新增 ≤ max_files_per_table，否则 ResourceExhausted
          首次进入第 3 步时 head 一次本次新增的每个 Manifest，确认仍存在（吸收远端 PR 的“CAS 前核对”）
    生成 Snapshot v+1：Append/Replace 为 旧列表（Replace 时去掉 remove）+ 新 Manifest；Truncate 为 空列表
    put snapshot/<v+1 补零 20 位>_<uuidv7>.json（PutMode::Create）
    Put 表头时写入 TableHead{format_version=1, v+1, path', data_epoch'}（Truncate 时 epoch +1，其余不变）
 4. MetaStore.write_batch([
        Expect(table_head[t] == B),                         # 第一项（§3.6.1）
        Put(table_head[t] = TableHead{format_version=1, v+1, path', data_epoch'}),   # 编码后的紧凑 JSON
        extras.expects...,                                   # 例：Expect(txns[txn] == PREPARE 字节)、Expect(labels[db,label] == txn)
        extras.writes...                                     # 例：Put(txns[txn] = VISIBLE)、Put(rl_progress[...])
    ])                                                    ← 批次生效即为提交点
 5. Conflict{key}：
      key == table_head[t] → 回到第 3 步（不重写数据文件和 Manifest；上一轮写出的 Snapshot 成为孤儿，交给 GC），
                              超过 storage.commit_max_retries（默认 10，范围 0–100；不含首次尝试，总尝试 n+1）返回可重试的 Conflict（1105 / HY000）
      其他 key            → 返回 Ok(PreconditionFailed{key, actual})，不重试；本轮 Snapshot 交给 GC
    OutcomeUnknown       → 回读表头判定（下文「提交结果不明时的回读」）：已生效 → 第 6 步；未生效 → 可重试的 Internal，不重试；回读失败或表头不符 → 不可重试的 Internal；表头不存在 → TableNotFound
 6. 增量维护 Snapshot.summary（Append：与新 Manifest 汇总合并；Replace：合并剩余 ManifestRef 汇总），把新 ResolvedSnapshot 放入快照缓存，发布新版本；返回 Ok(Committed(CommitResult))
```

- **与 v3 §5.4 的差别**：v3 第 4 步写的是 `Expect(label 不存在), Put(label → txn), Put(txn = Visible)`。r3 中 label 在 `TxnManager::begin` 时已经写入（导入设计 §3.3：同 label 并发请求要立刻拒绝，所以不能等到提交才占用），因此提交时检查的是 `Expect(labels[db,label] == txn)` + `Expect(txns[txn] == PREPARE)`，并把 txn 改为 `VISIBLE`。“label 对应的事务为 VISIBLE ⇔ 数据可见”仍然成立，因为二者在同一个批次中写入。这三项由 `TxnManager` 生成，Committer 不解析它们。v3 需同步修改（§12）。
- **Label Already Exists 的两条路径**：begin 时被占用 → 导入层直接返回（大多数情况）；提交时 `PreconditionFailed{key = labels[...]}` 只会在 label 记录被外部改写时出现（例如被 `reap_expired` 置为 ABORTED 后又被新请求复用），导入层同样映射为 `Label Already Exists` / `Fail`。
- **单机冲突**：列存 Committer 在第 5 步遇到表头 CAS 冲突时，按 `commit_max_retries` 重新基于最新表头执行 rebase 并提交。一致性测试用注入冲突覆盖重试。
- **M1 提交语义**：内存 MetaStore 搭配 memory 对象存储，仅保证进程内批次原子可见。表头、事务状态与附加写入在第 4 步一并生效。进程崩溃后，内存中的对象和元数据随进程丢失。
- **崩溃耐久（M3+）**：仅在持久对象后端与 redb（使用 `Durability::Immediate`）合用时，或在后续提供同等保证的生产路径上适用。数据文件、Manifest 和 Snapshot 须在提交点前完成耐久写入。提交点前崩溃，本次写入的对象从已提交表头不可达，由 GC 回收；遗留的 PREPARE 事务在启动时置为 ABORTED（§5.8）。提交点后崩溃，重启后可读取本次提交的数据、元数据、事务状态和附加写入（如 Kafka offset）。
- **可见性**：一次 INSERT / Stream Load 的所有 bucket、所有 writer 的 Manifest 在同一次提交中，要么整体可见要么整体不可见；INSERT 在第 6 步完成后才返回 OK，因此同会话的下一条语句一定能读到。
- **快照隔离**：查询开始时取一次表头并固定使用该 `ResolvedSnapshot`（§9.2）。
- **`commit_max_retries`（r3.24）**：`storage.commit_max_retries` 进入 `StorageConfig`，默认 10，合法范围 0–100，越界返回 `InvalidArgument`。语义为首次尝试之后的重试次数，总尝试次数为 n + 1；用尽返回可重试的 `Conflict`（MySQL 1105 / HY000），消息不变。
- **元数据提交的故障注入边界（r3.24）**：redb `txn.commit()` 内部不可注入（不 fork redb）。注入点放在 MetaStore 边界：`write_batch` 包装器注入「apply 前失败」与「apply 后返回 `OutcomeUnknown`（批次实际已生效）」两类，加上现有 `set_write_in_flight_hook` 与进程级 kill 用例。`OutcomeUnknown` 的处理见下一条（r3.29）。
- **提交结果不明时的回读（r3.29，#103）**：第 4 步的 `write_batch` 返回 `MetaError::OutcomeUnknown`（调用方无法判断批次是否已生效）时，Committer 不再把它直接转成 `Internal`，而是按下列算法判定。
  - **触发条件**：只对 `OutcomeUnknown` 回读。`Timeout`、`Unavailable`、`TooLarge` 按元数据契约是确定未生效（元数据 §1.3 `MetaError` 注释），仍按原映射返回，不回读；发布检查（`check`，取消或超时）在批次提交之前失败，也不回读。实现上 `commit_with` 的发布闭包必须把 `OutcomeUnknown` 以可区分的形式交给 `commit_with`，不得先转成 `Error`。
  - **判定依据只有表头**。回读发生在第 4 步内部、表级提交锁仍被持有时（上面流程图注：单机按表持有提交锁，锁内只做 3~5），读取 `t/head/{table}`，`ReadOptions` 取默认（线性一致），读一次，不重试。设本轮第 3 步读到的原始字节为 B，本轮写入的新表头为 H′（版本 v+1、本轮新生成的 `snapshot_path'`、`data_epoch'`；`snapshot_path'` 含本轮新生成的 UUIDv7，不会与其他尝试混淆）：

    | 回读结果 | 判定 | 返回 |
    | --- | --- | --- |
    | 解码后的 `version`、`snapshot_path`、`data_epoch` 与 H′ 全部相同 | **已生效** | 与第 4 步 `Applied` 完全相同的后续（第 6 步：表头 gauge、`after_meta_batch` / `before_publish` / `publish_resolved`、快照缓存），返回 `Ok(Committed(CommitResult))`，`retries` 为已用重试次数 |
    | 原始字节等于 B | **未生效** | 可重试的 `Internal`（`Error::backend_transient`，消息写明“提交结果不明，回读表头确认批次未生效”）；本轮不再重试；本轮写出的 Snapshot 成为孤儿，由 GC 回收 |
    | 表头不存在 | 表已被 DROP | `TableNotFound`（与第 3 步一致；DROP 与提交可以交错，此时表已不存在，批次是否生效不再有意义） |
    | 回读本身失败（含 `Timeout` / `Unavailable`、解码失败） | 结果不明 | 不可重试的 `Internal`，消息含“提交结果不明” |
    | 其他（既不是 H′ 也不是 B，包括版本更大或相同版本的不同路径） | 结果不明 | 不可重试的 `Internal`，消息含“提交结果不明，表头与本轮不符” |

  - **为什么表头足够**：提交批次把 `Put(t/head)` 与 `extras.writes`（含 `Put(x/txn/{id} = VISIBLE)`、删 `x/run/`、写 `x/exp/`）放在同一个 `write_batch` 里（G1 批次原子，单机 redb 为同一个写事务、一次 `commit`），所以对由 `TxnManager::commit_extras` 生成 extras 的提交（INSERT、Stream Load、Manifest 合并、数据 Compaction），表头前进当且仅当事务记录为 `VISIBLE`；对 extras 不带事务记录的提交（`TRUNCATE`），表头是唯一证据。批次中的 `Expect(t/head == B)` 同时是 G9 的“自证前置条件”：批次生效后表头不再等于 B，未生效则仍等于 B，所以回读表头与重读 `x/txn/{id}` 等价。
  - **“表头既非 H′ 也非 B”不会因并发提交者合法出现**：单机下所有写 `t/head` 的提交都经 Committer 并持同一把表级提交锁（`DROP TABLE` 只删表头，不推进；`CREATE TABLE` 写初始表头发生在表存在之前），回读在锁内，所以批次生效到回读之间表头不会被别的提交推进。出现这种情况只能是锁外的篡改或存储损坏，一律按结果不明处理，不做自愈。此规则以“回读在提交锁内”为前提；将来多个提交者不共享同一把锁（集群形态）时，须改用元数据 §3.6.4 的 `x/txn/{id}` 重读，或沿 Snapshot 的 `parent_path` 回溯到 v+1 比对路径，那是后续阶段的事，本片不做。
  - **未生效不在本轮内重试**：`OutcomeUnknown` 说明后端刚刚出过故障，原地重放会把故障放大，也会和后端迟到的原批次竞争。调用方（INSERT、Stream Load、Manifest 合并、Compaction）收到错误后照常对事务 `abort`（`PREPARE → ABORTED` 的条件写）。该 `abort` 同时是封堵：原批次若迟到生效，其 `Expect(x/txn == PREPARE)` 不再成立，整批作废（元数据 §3.6.4 防僵尸提交）。Manifest 合并与 Compaction 只对 `Conflict` 重放，这里返回的是 `Internal`，不会被当作输入变化而重放。
  - **调用方语义不变**：判定已生效即返回 `Committed`，调用方照常 `on_committed`；`abort` 遇到 `VISIBLE` 仍返回非重试的 `Conflict`（“transaction is already VISIBLE”），不改成成功。这个 `Conflict` 此后只会出现在回读失败或表头不符之后（批次可能已生效，调用方随后的 `abort` 发现事务已 `VISIBLE`）：此时调用方收到的是“结果不明”类错误，不得盲目重放，应以 label 或重读数据确认。
  - **用例（`crates/ferrolap-server/tests/columnar_production.rs` 的 `FaultMeta`）**：`meta_batch_outcome_unknown_after_apply_is_not_retried` 改为「已生效 → INSERT 成功、表头前进一版、数据可见、事务记录为 `VISIBLE`、`head_batches == 1`、重开后仍可见」（建议改名 `meta_batch_outcome_unknown_after_apply_commits_visible`）；新增「apply 前返回 `OutcomeUnknown`（批次未生效）→ 可重试的 `Internal`、表头不变、事务 `ABORTED`、`head_batches == 1`、随后同一语句再执行恰好写入一次」「apply 后回读失败 → 不可重试的 `Internal`、不重放、数据可见」「apply 后表头被改成既非新值也非旧值 → 不可重试的 `Internal`」「apply 后表头被删除 → `TableNotFound`」；Committer 层对 `CommitExtras::default()`（`TRUNCATE`）补「已生效 → `Committed`」。

### 5.6 启动恢复

1. 获取 `LOCK`。
2. `TxnManager::recover_on_startup()`：`PREPARE` → `ABORTED`，`PREPARED` 保留（§5.8）；检查 `orphan_grace_period` 与各超时上限的关系，不满足拒绝启动。
3. 从 `MetaStore` 读所有表头；**懒加载**：表第一次被访问时才读 Snapshot 与 Manifest（v3 §5.4：启动时不需要恢复扫描）。
4. 如果表头指向的 Snapshot 或其 Manifest 缺失 / 损坏：该表标记为不可用并报警，**不自动回退**到旧版本（回退会丢已确认的提交，需要人工处理），运维工具提供按版本回退的命令。

### 5.7 GC 与快照过期

后台任务，跑在 v3 §3.5 的 `background` 调度组，按表执行，参数沿用 v3 §7.3：

- **快照过期**：Snapshot 文件名本身带版本号与 UUIDv7。从当前 Snapshot 沿 `parent_path` 回溯，保留 `snapshot_retention`（默认 24h）内的所有 Snapshot，且至少保留最新一个；正在运行的查询所固定的 Snapshot 也保留（查询开始/结束时在内存注册表登记/注销）。保留集合记为 R。
- **可达集合**：`Live(R)` = R 中所有 Snapshot 引用的 Manifest，以及这些 Manifest 列出的数据文件（含列存 Segment、阶段 1 的 RowSegment 与 PkIndex）与删除向量。
- **删除顺序**（反向引用顺序，任何时刻都不会出现“被引用的文件已删除”）：先删过期的 Snapshot 文件 → 再删不在 `Live(R)` 中的 Manifest → 最后删不在 `Live(R)` 中的数据文件（含 RowSegment、PkIndex）与删除向量。GC 只能删除“所有保留快照都不可达”的文件，并继续遵守进行中事务和 UUIDv7 宽限期。行存 Compaction 的新文件必须先进入新 Snapshot，旧文件才能回收（§6.7）。
- **孤儿文件**：`list` 当前 `snapshot_path` 所在的表前缀（`LocalFileSystem` 会自动隐藏 `#<n>` 临时文件，因此另外用本地目录遍历清理早于宽限期的 `#<n>` 残留），不在 `Live(R)` 中、且**年龄**超过 `orphan_grace_period`（默认 1h）的对象删除。**附加保护**：GC 开始时调用 `TxnManager::oldest_active_start()`（即 `txns` 中状态为 `PREPARE` 的事务的最小 `created_at`），创建时间晚于该时刻的文件一律不删；`PREPARED` 事务（2PC，阶段 0 没有）引用的 Manifest 及其文件经 `prepared_manifests()` 显式并入 `Live(R)`（§5.8）。Compaction / Manifest 合并也登记为事务（P11），同样受此保护。
  阶段 0 已实现的切片（M4 Q8）：本地后端对存储根做目录遍历（`list` 会隐藏 `#<n>`），按本款的 `last_modified`、`gc_clock_skew_margin`、`orphan_grace_period` 与 `TxnManager::oldest_active_start()` 删除符合条件的 `#<n>` 残留；memory 后端无磁盘 `#<n>`，为空操作。启动恢复在事务回收之后跑一轮，随后经引擎后台运行时按 24 小时间隔再跑（沿用本款无主前缀已给出的低频初始值，未新增配置项；正式间隔待确认）。读不到事务状态或列举失败则跳过本轮。快照过期、`Live(R)` 已发布孤儿、DROP 前缀回收、无主前缀与按表指标已落地（完整 S4）；删除按对象逐个进行，并在两次删除之间让出执行权（按本款限速原则落地，未新增配置键或速率数值）。`#<n>` 暂存清理的判定与 24h 初始间隔保持本款既有规则。指标契约见 §7.4。
- **无主表前缀（r3.14，元数据提议、架构师采纳）**：上面的按表 GC 从已知表和 `g/drop/` 出发，覆盖不到「建表批次未生效」留下的 `db_<db>/tbl_<t>/`（只有 Version 0 Snapshot，该 table_id 从未进入 catalog）。规则：表前缀对应的 id 不在 `c/tb`、不在 `g/drop/`（正在 DROP 的表已没有 `c/tb` 和 `t/head`，只走 DROP 的前缀删除路径，不由本规则重复处理），且前缀下最新对象的 UUIDv7 年龄超过 `orphan_grace_period`，删除整个前缀，与 DROP 后的前缀删除共用实现。不采用「create 前先登记建表意图」（多一次元数据写）。`orphan_grace_period` 必须远大于建表批次的最长耗时（即 id 已分配、批次尚未生效的窗口）。约束：
  - **与并发建表的竞态（由 MetaStore 串行化保证）**：GC 删无主前缀前，先提交一次 `write_batch`：`Expect(c/tb/{id} = None)`、`Expect(t/head/{id} = None)`、`Expect(g/drop/{id} = None)`，并 `Put g/orphan/{table_id}`（墓碑，决策 A 编码，值为 `{format_version, tombstoned_ms, storage_prefix}`；键名见元数据 r2.8 §1.8）。批次成功才删前缀；批次失败则放弃本轮。**墓碑永久保留、不删除**：停顿的建表进程即使已通过 `create_table_max_age` 检查，也可能在墓碑删除之后才发出批次，从而重新打开竞态；墓碑条数等于建表失败次数，量很小。建表批次带 `Expect(g/orphan/{table_id} = None)`（§5.5）。两个批次先生效的一方赢，另一方必然失败，与时钟和进程停顿无关（阶段 1 存算分离下 GC 和建表可能不在同一节点）。墓碑只在发现孤儿时写，正常建表不多写元数据；删前缀中途失败或崩溃时，下一轮看到墓碑（按 `storage_prefix`）直接续删。
  - **建表时限（快速失败）**：DDL 层在 `initial_head_extras` 之后、`CatalogStore::create_table` 之前调用 `check_create_age`（§3.4）。年龄超过 `create_table_max_age` 就返回 `Conflict { retryable: true }`（`CreateTooSlow`），按 §5.5 换新 id 重试。初始值为 `orphan_grace_period / 2`，启动检查要求它严格小于 `orphan_grace_period`。检查与提交批次之间仍可能停顿，竞态由上一条的批次串行化保证。
  - **检查顺序**：先列举前缀并按年龄筛选候选，再读 MetaStore 确认 `c/tb`、`t/head` 与 `g/drop/` 都没有该 id，再提交墓碑批次，最后删除；读 MetaStore 失败则本轮跳过（宁可漏删）。DROP 的清理须先删前缀、再删 `g/drop/` 项；之后该 id 落入本规则，再删一次也是空操作。
  - **id 不重用**：依赖 `allocate_table_id` 不重用（元数据 r2.8 §3.1，依据 §3.6.5，前提是 `id/*` 事务用 `Durability::Immediate`），失败的 id 作废。id 跨节点不保证按时间递增，GC 不得用 id 大小判断先后，只看对象的 UUIDv7 年龄和 MetaStore 状态。
  - **列举成本**：只在库前缀下用 `list_with_delimiter` 取表级公共前缀（每库一次分页 LIST），与 catalog 中的 id 集合求差；只有候选前缀才列 `snapshot/` 取最新 UUIDv7。低频运行（初始值每 24 小时一轮，与按表 GC 分开限速），不进查询路径。**库无独立对象**：CREATE DATABASE 不写任何对象，`db_<db>/` 只是表前缀的父路径（对象存储上是虚拟前缀；本地后端删完表前缀后顺手清理空目录），本规则只作用于表级前缀。`g/orphandb/{db_id}` 预留，暂不启用；若以后库级写对象再启用。
- **文件年龄用哪个时钟**（架构师意见 6）：数据文件、Manifest、Snapshot 都用 UUIDv7 命名，UUIDv7 的前 48 位是写入方生成时的本地 Unix 毫秒。GC 以**文件名中的 UUIDv7 时间戳**作为创建时间，和 `created_at`、`now` 来自同一个本地时钟（阶段 0 单进程），不受 S3/MinIO 服务端 `last_modified` 与本地时钟偏差的影响。比较时再留 `gc_clock_skew_margin`（初始值 5min）的余量：年龄 = `now − uuid_ts − margin`；保护判断为 `uuid_ts + margin ≥ oldest_active_start` 即保留。文件名解析不出 UUIDv7 的对象（如 `#<n>` 残留、人工放入的文件）退回用 `last_modified`（本地后端即本机 mtime），同样减去余量。阶段 1 多节点时各节点时钟可能不同，届时改为由元数据服务分配 `created_at`，并把余量与 NTP 偏差告警一起评估。
- **安全规则**：读不到 `MetaStore` 或当前 Snapshot 时，本轮跳过（宁可漏删不可错删）；删除限速；S3 上批量删除走 object_store 的 `delete_stream`。
- **TRUNCATE**：提交空 Snapshot，同时 `TableHead.data_epoch + 1`（P-c）；旧文件在快照过期后被回收。进行中的导入 / Compaction / 行存提交因 epoch 不匹配一律返回 `Conflict`，不重试、不 rebase，不会把行写回空表。
- **DROP TABLE（Issue #25，选项 2 已定）**：DDL 层读取并解码当前 `TableHead`，通过 storage-api 辅助函数（如 `prefix_from_snapshot_path`）从 `snapshot_path` 的 `<表前缀>/snapshot/<文件名>` 中取出对象实际所在的表前缀，再调用 `drop_table(db, table, storage_prefix: &str)`。表头不可读（含缺失或解码失败）、路径无法提取合法前缀或前缀校验失败时返回 `Internal`。DROP 禁止用 `PathLayout` 重算前缀。catalog 校验前缀非空且符合 §5.1 的表前缀形态，不解码表头，同批写入含 `storage_prefix` 的 `g/drop/{table_id}` 并按键删除 `c/tbn`、`c/tb`、`t/head`（元数据 §3.8）。
- **DROP 回收**：GC 扫描 `g/drop/`，在 `snapshot_retention` 之后按记录的 `storage_prefix` 删除对象，全部删完后才删除对应的 `g/drop/{table_id}`。未清理完的项留待后续重试。
- **指标**：接入 `/metrics`，完整契约见 §7.4。已暴露泄漏 `#`+数字暂存清理统计（进程级、无标签，不是 `Live(R)` 孤儿），以及当前表头运维 gauge `ferrolap_table_files` / `ferrolap_table_manifests`（口径为当前 `TableHead` 所指数 Snapshot 的 `TableSummary.num_files` / `num_manifests`，只在提交发布与 DROP 时维护，禁止在刮取时加载 Snapshot，不得冒充 `Live(R)`）。完整 S4 已按表导出 `ferrolap_gc_retained_snapshots`、`ferrolap_gc_live_*`、`ferrolap_gc_orphan_*`、`ferrolap_gc_last_success_timestamp_seconds`、`ferrolap_gc_delete_failures_total`（标签仅 `table_id`），不要与当前表头 gauge 或暂存 GC 系列合成一套。刮取时不得加载 Snapshot 来填这些系列。
- **Stream Load 错误明细清理（#143）**：按表 GC 的后台循环在启动恢复返回后的首轮及此后每 24 小时一轮中，同时列举存储根下的 `load_error_log/`，删除 `last_modified` 距今已满 3 天的 `.log`（数据接入设计 §8.5.5）。该目录不属于任何表前缀，不参与可达集合、DROP 前缀回收与无主前缀回收；到期与否在下载时另行判定。`load_error_log/` 下遗留的 `#<n>` 暂存文件仍由本节已有的 `#<n>` 清理处理。

### 5.8 事务生命周期、超时与 GC 保护（P10、P11、S5、S6）

**状态**（与导入设计 §3.2 一致，由 `TxnManager` 维护，存在 `txns[txn_id]`）：

| 状态 | 含义 | 是否计入 GC 保护 | 启动时 |
| --- | --- | --- | --- |
| `PREPARE` | 已分配 TxnId（导入类已占 label），正在写文件 | 是：参与 `oldest_active_start` | 置为 `ABORTED("server restarted")` |
| `PREPARED` | 2PC 第一阶段完成：`PendingCommit` 已序列化进事务记录，等待 commit / rollback。**阶段 0 不实现**，只预留 | 是：其 Manifest 经 `prepared_manifests` 并入可达集合；**不**参与 `oldest_active_start` | **保留**，重启后仍可提交或回滚 |
| `VISIBLE` | 提交批次已落盘 | 否 | 不变 |
| `ABORTED` | 失败 / 超时 / 取消 / 重启 | 否 | 不变 |

`VISIBLE` / `ABORTED` 记录随 label 保留期（v3 §7.2：3 天）由 `TxnManager` 后台分批清理；无 label 的事务（INSERT、维护任务）结束后可更早清理（建议 1h，便于 `SHOW` 排查）。

**超时**（P10，细化 v3 §10.2 P10 的“取较大值”，按事务种类分别取，并吸收远端 PR 的上限）：

| 事务种类 | 超时 | 上限 |
| --- | --- | --- |
| INSERT / `INSERT ... SELECT` / `FILES()` | `query.query_timeout`（默认 300s） | `storage.txn_timeout` |
| Stream Load | header `timeout`，缺省 **10m**（P-a） | `http.stream_load_max_timeout = 30m`；超过上限则截到 30m 并在响应中返回警告 |
| Compaction / Manifest 合并 / 行存 Compaction | `storage.txn_timeout` | — |
| 通用上限 | `storage.txn_timeout = "30m"` | — |

- **启动检查**：`orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin`，不满足则拒绝启动（与远端 PR 一致）。这样即使事务记录丢失或被提前清理，宽限期也足以覆盖仍在写入的文件。
- **超时回收**：`TxnManager::reap_expired` 每 60s（初始值）在 `background` 调度组运行，把超过 `deadline` 的 `PREPARE`、以及超过 `prepared_deadline` 的 `PREPARED`，置为 `ABORTED("timeout")`。提交批次中带 `Expect(txns[txn] == PREPARE)`，所以被回收的事务即使之后才走到第 4 步也只会得到 `PreconditionFailed`，不会提交已可能被 GC 的文件。`TableWriter` 在每次 `write` 与 `finish` 时检查 `WriteOptions.deadline`，超时即停止写文件。
- **维护任务**（P11）：Compaction、Manifest 合并与阶段 1 的行存 Compaction 开始前 `TxnManager::begin(kind = Compaction | ManifestMerge | RowCompaction, label = None)`，结束时提交或 abort。它们因此参与 GC 保护，超时规则同上。行存 Compaction 计入维护内存，见 §6.7.5。
- **2PC（S5，已推迟到阶段 1）**：现有 `prepare(&TxnHandle)` 是阶段 1 占位，排除在 M1 接口冻结范围之外。阶段 1 改为 `TxnManager::prepare(h, pending)`，传入待提交内容（`PendingCommit` 可序列化，含 ID、版本号和 Manifest 引用），并记录 `prepared_deadline`。该方法 用一个批次 `Expect(txns[txn] == PREPARE)` + `Put(txns[txn] = PREPARED{pending, prepared_at, prepared_deadline})`；重启后读出 `pending`，`commit_extras` 改为 `Expect(txns[txn] == PREPARED 字节)`。PREPARED 可能持续很久，所以不用“最早开始时间”保护（否则会让整张表的 GC 停住），改为按引用保护：GC 把 `prepared_manifests` 及其列出的数据文件加入 `Live(R)`。`prepared_deadline` 已按 A-10 确定：为 prepare 时刻加上该事务剩余的 `txn_timeout`，且不超过从 `begin` 起算的 `http.stream_load_max_timeout`（30 分钟）。过期的 `PREPARED` 由 `reap_expired` 回滚为 `ABORTED`；启动宽限期仍须大于该上限 + 5 分钟（即已有的 `orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin` 检查覆盖此上限）。

### 5.9 与导入层的分工（S1–S12 答复）

| # | 问题 | 结论 | 接口 / 章节 |
| --- | --- | --- | --- |
| S1 | 提交能否带附加前置条件与写入 | **接受**。`commit(table, pending, extras: CommitExtras)`，extras 与表头 CAS 合成同一个 `write_batch`（同一 redb 写事务）。附加条件失败返回 `Ok(PreconditionFailed{key, actual})`，不进表头重试循环。extras 不得写存储保留键，项数 ≤ `meta_batch_max_ops` | §3.4、§3.6.1、§5.5 第 0/4/5 步 |
| S2 | txn / label 键由谁写 | **同意 Committer 只管表头**。但键格式不由导入层私有定义，而由 `TxnManager`（建议在 `ferrolap-catalog`，元数据工程师负责）统一定义，导入层通过 `TxnManager::commit_extras` 取得 txn/label 条件与写入，再追加自己的来源进度键。v3 §5.4 的 `Expect(label 不存在)` 改为 `Expect(labels[db,label] == txn)` + `Expect(txns[txn] == PREPARE)` | §3.6.3、§5.5 |
| S3 | 类型转换 / 过滤行分工 | **同意**：导入层（INSERT 路径由 `ferrolap-query` 的 `DataSink`）把数据转换成严格符合表 schema 的 `RecordBatch`，并统计过滤行；VARCHAR(n) 长度、DECIMAL 值范围、NOT NULL 由**导入层**检查，检查函数放 `ferrolap-types` 供 sql / storage / load 共用。VARCHAR(n) **按 utf8mb4 字符计长**（最多 4n 字节，A3 已定）。存储只做廉价断言（Arrow schema 与表 schema 逐字段相等、非空列 `null_count == 0`），不满足时整批返回 `Internal`，不逐行过滤 | §6.1 |
| S4 | 导入与维护内存上限 | 导入三层配置，与导入层同一组名字：`storage.load_memory_quota = "512MB"`（单次默认，请求头 `load_mem_limit` 可覆盖）、`storage.load_memory_limit = "10%"`（单次上限，相对物理内存或 cgroup）、`storage.load_memory_global_limit = "30%"`（用户导入合计：同步导入 Stream Load / INSERT / 以后的同步 COPY，以及阶段 1 的 Routine Load；**不含**维护）。单次有效上限 = `min(请求值或 quota, 进程内存 × 10%)`。超过单次上限则提前 flush Segment，不做 spill。30% 内部同步导入优先，Routine Load 只用余量。维护单独预算 `storage.maintenance_memory_limit = 15%`，导入+维护硬顶 `storage.non_query_memory_limit = 40%`。内存紧张时让路顺序：维护 → Routine Load → 同步导入。不得因 Routine Load 或维护占着内存而让同步导入变成 `ResourceExhausted`；只有这次同步导入自身会使同步导入合计超过 30% 时，才对该导入返回 `ResourceExhausted`。初始值待 M6 实测 | §6.2 |
| S5 | `PendingCommit` 序列化与重启后提交 | 可序列化（已加 `Serialize/Deserialize`），**阶段 0 不持久化**。2PC 用独立状态 `PREPARED`；启动时只把 `PREPARE` 置为 `ABORTED`，`PREPARED` 保留 | §3.4、§5.8 |
| S6 | GC 保护读哪个键 / 字段 | 存储不直接解析键：调用 `TxnManager::oldest_active_start()` = `txns` 中 `state == PREPARE` 的最小 `created_at`。`PREPARED` 不计入该时间点，改为经 `prepared_manifests()` 按引用保护 | §3.6.3、§5.7、§5.8 |
| S7 | `max_files_per_table` 预检 | **接受**：`writer()` 打开时预检（当前可见文件数 ≥ 上限即 `ResourceExhausted`）；写入中“可见数 + 本 txn 已写文件数”超限即提前失败；提交时最终检查。预检不预留配额，并发导入仍可能在提交时失败 | §3.4、§6.3 |
| S8 | 冲突重试用尽后导入层是否重试 | **不重试**。重试在 Committer 内部；`commit` 按值消费 `PendingCommit`，返回 `Conflict` 后本事务应 abort，导入层返回 `Fail`，客户端用同一 label 重试（label 已 ABORTED，可复用）。 | §5.5 第 5 步 |
| S9 | `CommitResult` 带耗时与 Snapshot 路径 | **接受**：`snapshot_path`、`retries`、`lock_wait`、`commit_time`、`stats` | §3.4 |
| S10 | 导入中途 DROP / TRUNCATE | DROP：第 3 步读不到表头 → `TableNotFound`，不重试；导入层 abort；文件随表前缀由 GC 回收。DROP 后同名重建的表 `table_id` 不同，旧事务不会提交到新表。TRUNCATE：提交时 `data_epoch` 已变 → 返回 `Conflict`，不重试、不把行写回空表（P-c）；导入层 abort，需要数据时在 TRUNCATE 之后重新发起。Replace（Compaction）同样因 epoch 或 remove 列表失败而放弃 | §5.5 第 3 步 |
| S11 | 一个 txn 多个 writer、多 Manifest 一次提交 | **接受**：`CommitOp::Append { manifests: Vec<ManifestRef> }`；多个 writer 各自 `finish`，调用方合并。单次 Stream Load 产生多个 Manifest 会更快触发 Manifest 合并，建议 writer 数不超过 CPU 核数 | §3.4 |
| S12 | `WriteOptions` 字段 | **接受** `expected_schema_version`、`source`、`memory_quota`，另加 `deadline`。schema 版本不等时提交返回 `SchemaChanged`（阶段 0 没有 ALTER，恒等；M7 起只对不兼容变更报错的规则另定） | §3.4、§5.5 第 3 步 |
| — | `TxnManager` 归属 | v2、r2、v3 都没有定义。建议 trait + 键编码放 `ferrolap-catalog`，元数据工程师负责，默认实现基于 `MetaStore`；需架构师确认 | §3.6.3 |

## 6. 写入路径与 Compaction

### 6.1 流程

```text
INSERT / Stream Load / FILES()  →  RecordBatch 流
   ▼
TxnManager.begin(kind, label?, timeout)        # 分配 TxnId、预占 label（§3.6.3、§5.8）
   ▼
导入层：解码、列映射、类型转换为严格符合表 schema 的 batch，统计过滤行（S3）
   ▼
TableHandle.writer(txn, opts).await → TableWriter   # 预检 max_files_per_table（S7）；可开多个（S11）
TableWriter.write(batch).await*                  # 超过单次上限提前 flush；导入合计将超 30% 则 ResourceExhausted（S4，§6.2）
   ├─ 断言 schema（逐字段相等、非空列无 null），不做转换（S3）
   ├─ 按 HASH(cols) 计算 bucket_id（RANDOM 分布轮询），切分成每个 bucket 的子 batch
   └─ 追加到该 bucket 的 MemTable
        MemTable 达到阈值 → 按排序键排序 → MergePolicy::merge_sorted（Duplicate 恒等）
        → SegmentWriter（Parquet）流式写 data/<uuidv7>.parquet（字段打上 field id，§6.2）→ 记下 DataFileEntry
   ▼
TableWriter.finish()：flush 所有 MemTable → 写 Manifest → PendingCommit
   ▼
Committer.commit(table, pending, TxnManager.commit_extras(h) ⊕ 来源进度)（§5.5）
   → Committed：新版本可见 → 唤醒后台维护检查（Manifest 合并；若开启则数据 Compaction）
   → PreconditionFailed / Err：TableWriter 已消费，调用方 TxnManager.abort(h)，文件交给 GC
```

### 6.2 MemTable 与数据文件参数

- 每个 `(writer, bucket)` 一个 MemTable（`Vec<RecordBatch>`），不做行级合并。
- flush 阈值：单个 MemTable 达到 `write_buffer_size`（v3 默认 256MB）；或本事务写缓冲达到单次有效上限（`WriteOptions.memory_quota`，缺省按 §6.2 计算）时提前 flush Segment。
- **导入与维护内存**（S4，与架构师、数据接入同一组名字；均不计入 `query.memory_limit`）：
  - `storage.load_memory_quota = "512MB"`：单次导入的默认上限，请求头 `load_mem_limit` 可覆盖。
  - `storage.load_memory_limit = "10%"`：**单次**上限，相对物理内存或 cgroup 上限。
  - `storage.load_memory_global_limit = "30%"`：全部并发**用户导入**合计上限，统计同步导入（Stream Load、INSERT，以及以后的同步 COPY）和阶段 1 的 Routine Load，**不计入** Compaction / Manifest 合并。Routine Load 在阶段 1 落地（与 FILES 读 S3、Stream Load 2PC 一起；COPY INTO / Stage 为阶段 2），本规则现在就生效。
  - 单次有效上限 = `min(请求值或 quota, 进程内存 × load_memory_limit)`，写入 `WriteOptions.memory_quota`。
  - 本事务写缓冲（MemTable + 正在编码的 Parquet row group）达到有效上限时，提前 flush 成 Segment（数据文件），**不做 spill**。过大的 batch 在 writer 内部按行切片。
  - 30% 内部优先权：同步导入优先，Routine Load 只用余量。内存紧张时让路顺序是 **维护 → Routine Load → 同步导入**（降并发或提前 flush）。不得因为 Routine Load 或维护占着内存，就把正在等待的同步导入变成 `ResourceExhausted`。
  - 打开新的**同步导入** writer 或 `write()` 再申请内存时：若占用可以靠 Routine Load / 维护让路腾出来，就让它们让路，不等待超时也不报错；只有这次同步导入自身会使**同步导入合计**超过 30% 时，才立即返回 `ResourceExhausted`。Routine Load 自己申请内存时，只能使用 30% 里同步导入剩下的余量，没有余量则该 Routine Load 被拒绝或暂停（阶段 1 实现时再定接口），不得挤占同步导入。
  - `storage.maintenance_memory_limit = "15%"`：Compaction 和 Manifest 合并的写缓冲上限。达到上限时提前 flush，行为与导入相同，不做 spill。
  - `storage.non_query_memory_limit = "40%"`：导入 + 维护的合计硬顶，给查询留余量。不变式是：用户导入用量（同步 + Routine Load）≤ 30%，维护用量 ≤ 15%，两者之和 ≤ 40%。接近或触及 40% 时按上面的让路顺序压缩占用。
  - 实现为按字节计数的会计（导入全局一张、维护一张、合计一张，单次导入再受有效上限约束）。空闲事务占用的内存靠它自身的超时或 flush 释放。初始值待 M6“10GB CSV 导入 RSS 不线性增长”验收中实测调整。排序用 `arrow::compute::lexsort_to_indices` + `take`，在 CPU 运行时执行。
- 排序键 = `DUPLICATE KEY`（省略时默认前 1~3 列，v3 §7.1）。一次导入中同一 bucket 多次 flush 会产生多个文件，各自内部有序，文件之间可能重叠；Duplicate 读路径不需要合并。
- Parquet 写入参数（v3 §5.6 写明“具体参数见存储层详细设计”）：

| 参数 | 值 | 说明 |
| --- | --- | --- |
| 压缩 | ZSTD(3) | 初始值 |
| row group 行数上限 | 1M 行（`set_max_row_group_size`） | 初始值，待 M8 基准调整 |
| 页行数上限 | 约 8192 行（`set_data_page_row_count_limit`） | 取常见 granule 大小，使排序键列的页级 min/max 起到稀疏索引的作用（§8.2）；对压缩率的影响需实测 |
| 统计 | `EnabledStatistics::Page`（列统计 + 页索引） | v3 §5.6 |
| 列索引截断 | `set_column_index_truncate_length(64)` | 控制页索引体积 |
| Bloom filter | 按表属性 `bloom_filter_columns` 开启（`set_column_bloom_filter_enabled`），默认只对排序键首列开启 | 见 §8.4 |
| 字典编码 | 字符串列开启 | |
| 排序声明 | `set_sorting_columns`（Parquet 标准字段） | 供 DataFusion 识别文件内有序 |
| footer key-value | `ferrolap.segment.format=parquet-v0`、`ferrolap.schema.version`、`ferrolap.table.id`，以及实际使用的写入参数 `ferrolap.write.buffer_size` / `max_files_per_table` / `row_group_rows` / `data_page_rows` / `column_index_truncate` / `compression` | 格式版本同时写入 Manifest（v3 §5.6）。读取端只看文件里记录的值与 Parquet 自身元数据，不回退到进程内默认写入参数来解释已有段 |
| 字段 field id | 每个 Arrow / Parquet 字段写入 `PARQUET_FIELD_ID_META_KEY`，值 = `ColumnId` | **从 MVP 第一批写入就要打上**（O8）。DataFusion 55.2 默认按列名匹配；查询侧将在 M7 安装按 field id 匹配的 `PhysicalExprAdapterFactory`。不打 id 的旧文件无法在 `RENAME COLUMN` 后按 ID 对齐 |

本阶段这些写入参数放在内部结构体 `ColumnarWriteOptions` 中，带上表默认值；测试通过 builder 注入，不新增 `[storage]` 配置项（架构师 M4 Q7 定案第 2 条）。

### 6.3 小文件保护

- 单表当前 Snapshot 的 `TableSummary.num_files`（可达的全部数据与索引文件，含 RowSegment 与 PkIndex，不含 Manifest 本身）超过 `max_files_per_table`（默认 10,000）时拒绝写入（`ResourceExhausted`，提示开启 Compaction 或改用批量导入）。检查三次（S7）：`writer()` 打开时（当前 `num_files` ≥ 上限即失败）、写入中（当前 `num_files` + 本事务已写文件数 > 上限即提前失败，避免写完 10GB 才失败）、提交第 3 步（最终检查）。预检不预留配额，并发导入仍可能在提交时失败。Manifest 个数由 `max_manifests` 单独限制，不占用本上限。
- 服务端攒批写入在阶段 1（v3 §10.2 P9）；`TableWriter` 不假设“一个事务对应一个客户端请求”，便于将来接入。

### 6.4 版本与可见性

- 每次成功提交（含 Compaction、Manifest 合并、行存 Compaction、TRUNCATE）版本 +1；只增不减、不复用。阶段 0 按表（Q8 已定）。
- 列存 Compaction 不改变数据内容，只改变文件组织；查询在提交前后看到的行集合相同。行存 UPSERT / DELETE 的可见性是“同一 Snapshot 内某一主键的最新记录胜出，墓碑隐藏更早的行”，见 §6.7；行存 Compaction 在此前提下丢掉过期版本和已可清除的墓碑，不改变提交后已可见的行集合。

### 6.5 Compaction 与 Manifest 合并（Q7 已定：做最简版、默认关闭）

列存有两类维护任务，都以 `CommitOp::Replace` 提交，都在 `background` 调度组执行，开始前都经 `TxnManager::begin(kind = Compaction | ManifestMerge)` 登记事务（P11，受 GC 保护，§5.8）。开关与 v3 §7.3 一致：数据 Compaction 由 `storage.compaction.enabled`（默认 `false`）控制；Manifest 合并由 `storage.compaction.manifest_merge`（默认 `true`）控制。阶段 1 的行存 Compaction 是第三类维护任务，规则见 §6.7.5，同样用 `Replace` 提交并登记事务（`kind = RowCompaction`）。

**手动触发**：`ADMIN COMPACT TABLE t` 与 `Engine::start_data_compaction` 共用同一入口，不受 `storage.compaction.enabled` 限制。同一表已有 Compaction 在运行时不再启动第二次，并返回该表进行中的维护事务编号；没有可合并文件时返回 `NotNeeded`，不登记事务。SQL 立即返回 Status / TxnId / Message（STARTED / RUNNING / OK），不等待完成；结果在 `/metrics` 与日志中可见。HTTP `POST /api/{db}/{table}/_compact`（总体方案 §7.1、§7.2）已接到上述启动接口，鉴权同 Stream Load（HTTP Basic），不读取 `enabled`，立即返回 JSON。没有可合并文件时 `Status` 为 `OK`、`TxnId` 为空、`Message` 为 `no compaction needed`；已启动或该表已在运行时带上事务号；错误为 `Fail`。阶段 1 起 SQL 手动触发覆盖行存：归并 RowSegment 并重写 PkIndex（通常写出新的 base），见 §6.7.5。列存 Duplicate 仍走原 size-tiered。阶段 2 的 hybrid 表分别维护两边（列存 size-tiered 与行存归并各做各的，同一次手动触发可以先后或并行调度，但同一表仍不重复启动已在运行的任务）。

**(a) 数据 Compaction（size-tiered）**

- 按 bucket 独立进行。在当前 Snapshot 中取数据文件，按文件大小分层（初始值 `base = 16MB`、`fanout = 4`，待验证）：`[0, base)` 为第 0 档；第 i 档（i≥1）为 `[base × fanout^(i-1), base × fanout^i)`。已达 `target_file_size` 的文件不参与。`base = 0` 或 `tier_fanout < 2` 时不分档（见「参数」）。
- 选择按 `(tier, bucket_id, schema_version)` 分组（先较低档，再较小 `bucket_id`，再较小 `schema_version`），只在同一版本内比较。某一组文件数 ≥ `min_merge_count`（初始值 4）时，按 `created_ms`、其次路径取该组最旧的一组（最多 `max_merge_count` 个，初始值 16；因此单次合并输入不超过 `max_merge_count × target_file_size` = 4GB，不再单设 `max_compaction_bytes`，与 v3 §7.3 一致）。多个 bucket / 档同时达标时，先较低档，再较小 `bucket_id`；每次只选一组，不新增配置键，也不做可调优先级。调度在提交后重新选择，或跳过进行中的 `(bucket, tier)`，以便各桶都有机会（选择本身是纯函数，调度器另述）。
- 选中后按排序键归并（Duplicate 只需归并排序；阶段 2 经 `MergePolicy` 应用删除向量/聚合），写出新的数据文件，单文件目标大小 `target_file_size`（初始值 256MB）。
- 提交：一次替换所触及的 Manifest 必须 `schema_version` 相同，新 Manifest 沿用该版本。受影响的旧 Manifest（含有被合并文件的那些）整体从 Snapshot 中移除；写一个新 Manifest，内容 = 这些旧 Manifest 中未被合并的文件条目 + 新文件条目。Manifest 不可变，所以“从 Manifest 里删掉几个文件”就是“写一个新 Manifest 替换它”。选择阶段已按版本分组；计划阶段仍校验该不变量，被破坏时返回 Internal。本条只约束数据 Compaction；Manifest 合并应对齐同一原则（选择时按版本分组，而不是拼接时才 Internal），实现另述。
- 冲突：提交时被替换的 Manifest 若已不在最新 Snapshot 中（例如被 TRUNCATE），放弃本次结果，产物交给 GC。
- 版本连续性：列存 Duplicate 不要求合并“版本连续”的文件。阶段 1 行存 Compaction 按主键归并并丢掉过期版本 / 墓碑（§6.7），不是按列存 DelVector 做。若阶段 2 列存也要按 `added_in_version` 连续区间选择，选择器接口已带该字段。

**(b) Manifest 合并（元数据压缩）**

- 每次 INSERT 增加一个 Manifest，Snapshot 中的 Manifest 列表随提交次数线性增长。当前 Snapshot 的 Manifest 数超过 `max_manifests`（初始值 64）时，把其中较小的若干个 Manifest 合并成一个（只改写元数据，不读写数据文件）。合并不得跨 `ManifestKind`：`ColumnSegment`、`RowSegment`、`PkIndex` 各自合并。
- Manifest 合并默认开启（N1，v3 已写入），与数据 Compaction 开关独立。

**参数**（`[storage.compaction]`，初始值待基准验证）：`enabled = false`、`manifest_merge = true`、`max_manifests = 64`、`target_file_size = "256MB"`、`tier_base_size = "16MB"`、`tier_fanout = 4`、`min_merge_count = 4` 与 v3 §7.3 完全一致；r3 只建议 v3 补一项 `max_merge_count = 16`（§12）。合法范围（不新增配置键）：`tier_fanout ≥ 2`，`min_merge_count ≥ 2`，`max_merge_count ≥ min_merge_count`，`tier_base_size > 0`，`target_file_size > 0`。`target_file_size` 与 `tier_base_size` 的相对大小不做硬性拒绝。默认值不变。选择纯函数对非法值返回「不选」，作为防御；启动配置校验（`Config::validate()`）由后续调度 / 接入片接入。

**参考**：思路是 size-tiered 后台合并；Iceberg 也区分“重写数据文件”和“重写 Manifest”两类维护操作。本文在快照模型下不用 base/cumulative 两级 Compaction，而用更简单的分层规则。

### 6.6 列存删除向量（阶段 2，不用于阶段 1 主键表）

主键表、主键索引和行存点查在**同一阶段（阶段 1）**交付，没有主键就没有点查，实现见 §6.7。列存删除向量（DelVector）**仍在阶段 2**，不提前到阶段 1。

- 阶段 1 的 PK `DELETE` / `UPSERT` 使用行存自己的墓碑，或“同一 Snapshot 中同一主键只保留最新一行”，**不**复用本节的列存 DelVector 格式，也不把行存墓碑写成 `.del`。
- 每个**列存**数据文件的删除向量是一个 roaring bitmap（roaring 0.12，v3 §4.2），序列化为独立的不可变文件 `data/<uuidv7>.del`，采用 roaring 的标准可移植序列化格式。
- 新的删除写新的 `.del`（内容为“旧 bitmap ∪ 新删除”的完整副本，避免读时链式合并），并通过“写新 Manifest 替换旧 Manifest”更新文件条目的 `deletion_vector`。
- 读路径：删除向量转成 parquet 的 `RowSelection`。DataFusion 中如何把它传进 `ParquetSource`（逐文件的行选择）是阶段 2 与查询引擎对齐的事项（§9.6 O7）。
- 阶段 2 的混存表必须再解决行存与列存两边删除的可见性对齐，不能假设阶段 1 的墓碑格式可以直接当成 `.del`。

### 6.7 行存与 HSAP

本节是现行稿 r3.16 的正式设计（排期与格式自 r3.8 写入），接口见 §3.7，快照 / GC / `data_epoch` 规则见 §5，排期见 §10，决策记录见 §11.1。较早的 `storage-hsap-draft.md` 已被本文取代，不在仓库中。

#### 6.7.1 格式选择与理由（已决策）

阶段 1 采用**自研不可变 RowSegment + PK 索引文件，上传到对象存储**。不采用把本地 SST / WAL 当作事实来源的 LSM。

理由：

- 与已经冻结的列存模型一致：对象存储优先，不可变文件 + 同一套 Snapshot / Manifest / GC / TRUNCATE / `data_epoch`。
- 避免第二套事务或 WAL 栈，也避免节点本地 RocksDB / LSM 成为系统事实来源（明确禁止）。
- 许可证保持在树内 Apache-2.0；不得引入 BUSL / Elastic / SSPL / AGPL / GPL / LGPL 的 crate，不得使用 cxx 绑定；任何额外 crate 必须已在白名单中，或按白名单新增（仅 Apache-2.0 或 MIT）。
- 阶段 1 的 serving 缓存可以在本地缓存索引块和行页（内存为主，本地磁盘只作为缓存），但一律从该 Snapshot 引用的对象存储文件填充或重建，不是事实来源。

若提及 RocksDB 或 LSM：它们**不是**阶段 1 的设计。本地 RocksDB（或任何本地 LSM、本地 SST / WAL）禁止作为系统事实来源。即便只把 LSM 当作可由 Snapshot 重建的本地缓存，阶段 1 也不采用这种实现，以免事实来源再次滑向节点本地状态。

生产实现放在阶段 1 创建的 `ferrolap-storage-row`，不把实现细节塞进 `storage-columnar`。阶段 0 只用 §3.7 的内存 / 测试替身锁契约，不创建该 crate，也不交付生产行存。

#### 6.7.2 RowSegment v0

RowSegment 是按主键排序的行式不可变文件，路径为 `data/<uuidv7>.row`（§5.1）。实现草图如下；页大小等为初始值，待基准验证，不作为性能承诺。

- **文件头**：magic、`format_version`、field ids / schema（列 ID 与类型；须带与列存相同的 `ColumnId` / `PARQUET_FIELD_ID_META_KEY` 语义，以便按 ID 投影）、`row_count`、codec（`none` 或可选 zstd）。
- **页**：每页约 8192 行（初始值，待基准验证），页内行按主键顺序存放。行编码须足以按投影列重建 Arrow `RecordBatch`。
- **主键编码**：memcomparable / 二进制可比较，保证页内与页间有序。阶段 1 的点查只做等值与 IN，但有序有助于 Compaction 和将来的范围扫描。各类型的具体编码表在实现时写入 `ferrolap-types`，与分桶 hash 一样由写入和查询共用；本文不预先给出未核实的字节布局。
- **文件尾**：页目录（每页 `first_key`、`last_key`、`offset`、`size`）+ 校验和。

`DataFileEntry.format` 对行存使用 `RowSegmentV0`（或等价的 `SegmentFormatId` 变体）；条目仍进入 Manifest，统计字段能填的填（行数、大小、主键范围），列存专用的 Parquet footer 字段对行存可为空或零。

#### 6.7.3 唯一索引根与 PkIndexV0（已决策，关闭元数据 §3.10.4）

**索引根挂在 Snapshot 上，不挂在 `TableHead` 上。**

- 索引根的具体形状：当前 Snapshot 里 `kind = PkIndex` 的 Manifest 列表。列表中有一份 base，以及按 `added_in_version` 递增的若干 delta。不另做内容摘要字段；文件完整性由 `PkIndexV0` 的校验和保证。
- `TableHead` 的表状态保持 `{version, snapshot_path, data_epoch}`，**不**增加 `unique_index_root`。发布新索引根的方式就是 CAS 表头，使 `snapshot_path` 指向包含新 PkIndex Manifest 的 Snapshot。这满足元数据“索引根与表头在同一 `write_batch` 里 `Expect` + `Put`”的要求，线性化点仍是这一个批次。
- 理由：查询按语句快照读，旧 Snapshot 必须看到旧索引，不能被表头上一个会漂移的根带走；GC 的可达集合以 Snapshot 为准，根若只挂在表头，保留快照可能丢索引文件，或反过来让已过期索引删不掉；`TRUNCATE` 提交空 Snapshot 并 `data_epoch + 1` 即可丢掉旧索引，不必再清表头字段；也避免 `snapshot_path` 与 `unique_index_root` 两个指针不一致。

**索引文件不进 MetaStore**，由存储层维护，放在对象存储，并必须进入该 Snapshot 的可达集合（`ManifestKind::PkIndex`）。不得为每个 unique key 写一条 MetaStore 记录或 `Expect`。

**Unique 检查接口**（供 `Committer` 在 rebase 循环内调用，与元数据 §3.10.2 对齐）：存储根据当前 Snapshot 的索引根检查本事务的 key；已存在的 key 在首次检查时就可以失败，不必先写对象。无冲突则写出新的 PkIndex 文件（通常是一份 delta，Compaction 时则是新的 base）和新的 PkIndex Manifest，把它们编进新 Snapshot 后交给 `Committer`。两个事务插入同一个新 key 时，先成功提交者胜出；后提交者碰到表头 `Conflict` 后，若 `data_epoch` 未变则重新绑定最新 Snapshot，对照新索引根再检查——发现 Unique 冲突则返回与表头冲突可区分的错误：`ErrorKind::AlreadyExists`，MySQL 映射为 1062 / 23000（`ER_DUP_ENTRY`），须与「表或库已存在」区分，**不**当作成功重试。`data_epoch` 已变则仍返回 `Conflict`，不重试。

**格式：自研 `PkIndexV0`，路径 `data/<uuidv7>.pkidx`。** 在 `ferrolap-storage-row`（阶段 1）与测试替身中实现，代码许可证 Apache-2.0，不引入新的非白名单依赖。禁止用 RocksDB、RocksDB SST、或任何本地 LSM 作为索引格式或事实来源；禁止 cxx；不得引入 BUSL / Elastic / SSPL / AGPL / GPL / LGPL。可选压缩若使用 zstd，与列存 Parquet 已用的依赖相同。

文件布局（小端）：

- 文件头：魔数 `FLPK`、`format_version = 0`、标志位、主键列的 field id / 类型、条目数、块内是否压缩、校验算法。
- 数据块：块内按 memcomparable 主键（编码函数放 `ferrolap-types`）有序。每条记录为（key，flags，`row_segment_file_id`，page，row，`added_in_version`）。`flags` 区分存活行与墓碑；墓碑没有有效的行定位。
- 文件尾：块目录（每块的 first_key、last_key、offset、size、条目数）+ 文件校验和。找不到合法文件尾视为损坏，按 §3.2 的 `Internal` 处理。
- 查找：先读文件尾定位块，再在块内二分。一个 Snapshot 上先查最新 delta、再查更早的 delta、最后查 base；较新的墓碑或更新版本覆盖旧条目。
- 初始块大小约 4–16 KiB 未压缩数据，待基准验证，不阻塞格式冻结。

PRIMARY KEY 与 UNIQUE KEY 共用这一套索引、冲突检测、`point_lookup` 和按键 UPSERT / DELETE（Q13）：不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。`UNIQUE KEY (cols)` 的列就是表的键。PRIMARY KEY 另加非空约束，由写入路径与存储执行。没有表级键就没有点查，也没有这份索引。阶段 1 不支持二级 UNIQUE 或一张表多个 UNIQUE 索引；不支持 `REPLACE` / `REPLACE_IF_NOT_NULL` 聚合列语义，只做全行 UPSERT。

#### 6.7.4 UPSERT / DELETE 的可见性

- 同一 Snapshot 内，某一主键的最新记录胜出；墓碑隐藏更早的行。`point_lookup` 对已删除的键返回 `found=false`，不返回该行。点查绑定语句级已提交 Snapshot，必须读到本会话在本语句开始前已经成功提交的行（§3.7）。
- 并发写入仍走 `Committer` CAS；除已有的 `PREPARED` 预留外，阶段 1 不再为行级另外做 2PC。
- 冲突重试只在 `data_epoch` 未变时进行，且重试前必须重新绑定快照。`TRUNCATE` 使 `data_epoch + 1`，进行中的行存提交返回 `Conflict`，不得 rebase，以免把行写回空表（P-c，§5.5、§5.7）。
- 不在阶段 1 复用列存 DelVector 格式。

`RowStore::apply` 写出新的 RowSegment（或只含变更的较小文件）以及对应的 PkIndex delta，返回 `PendingCommit`（`CommitOp::Append` 或在 Compaction 时为 `Replace`），由调用方加上 `TxnManager` 的 `CommitExtras` 交给 `Committer`。PK 表的写入不得走 Duplicate 追加语义。

#### 6.7.5 行存 Compaction

后台归并 RowSegment，丢掉过期版本和已可清除的墓碑，写出新的 RowSegment + 新的 PkIndex（通常是一份新的 base），经同一套 `Committer` 提交，`TxnKind` / `WriteSource` 为 `RowCompaction`，`CommitOp::Replace`。新文件进入新 Snapshot 之后，GC 才能回收旧文件。行存 Compaction 登记为维护事务（P11），计入 `maintenance_memory_limit`，不占用用户导入的 30%（§6.2）。达到维护内存上限时提前 flush，不做 spill；内存紧张时维护任务先让路，规则与列存维护相同。

阶段 1 起，`ADMIN COMPACT TABLE` 与 `POST /api/{db}/{table}/_compact` 覆盖行存，走本小节的归并与 PkIndex 重写，不受 `storage.compaction.enabled` 限制；列存 Duplicate 仍走 §6.5 的 size-tiered。阶段 2 hybrid 分别维护两边。同一表已有 Compaction 在运行时不重复启动。

#### 6.7.6 Serving 缓存（阶段 1）

阶段 1 一并做行存 serving 缓存：缓存 PkIndex 块和热点 RowSegment 页，键为 Snapshot 身份 + 文件 id + 范围；新 Snapshot 使相关条目失效。本地内存为主，本地磁盘只作为缓存，**不是**事实来源；进程崩溃后一律从该 Snapshot 引用的对象存储文件重建，因此崩溃安全。容量与淘汰策略为初始配置，待基准验证，不在此给出未实测的数字。

这与阶段 3 的列存 foyer 数据块缓存不是同一回事，也不取代 §7 的元数据缓存（快照缓存、Parquet footer 缓存）。列存 foyer 仍按 Q6 留到阶段 3。

#### 6.7.7 阶段行为对照

| 项 | 阶段 0 | 阶段 1 | 阶段 2 |
| --- | --- | --- | --- |
| 正式接口 `point_lookup` / `EngineKind` / `orientation` | 有，测试替身锁契约 | 生产实现 | 不变；增加 `hybrid` |
| `ferrolap-storage-row` | 不创建 | 创建并交付 | 继续演进 |
| 生产行存 / Unique / PK 表 | 无；PK 写入必须明确报错 | 有，默认 `orientation=row` | 有 |
| 点查（等值 / 批量 IN） | 仅测试替身 | 生产必达，经 PointLookup 算子 | 仍走 `COM_QUERY` |
| 按 PK 的 UPSERT / DELETE | 无 | 必达 | 继续；混存要对齐两边删除 |
| serving 缓存 | 无 | 有 | 继续 |
| 事实来源 | 列存对象存储文件 | 同上，加上 RowSegment / PkIndex | 同上 |
| `orientation=hybrid` | `Unsupported` | `Unsupported` | 必须显式声明，不得成为默认 |
| 列存 DelVector | 字段预留 | 字段预留，不实现 | 实现，并做混存可见性对齐 |

## 7. 缓存

Q6 已定：阶段 0 只做**元数据缓存**，数据块缓存（foyer，内存 + 磁盘）留到阶段 3。

| 缓存 | 内容 | 实现 | 阶段 0 |
| --- | --- | --- | --- |
| 快照缓存 | 已解析的 `ResolvedSnapshot`（Snapshot + 全部 Manifest，含文件级统计） | `storage-columnar` 内的 LRU，按表保留最近若干版本；新提交在 §5.5 第 6 步直接放入 | ✅ |
| Parquet 元数据缓存 | 每个数据文件解析后的 footer 与页索引 | **DataFusion 自带**的 `FileMetadataCache` + `CachedParquetFileReaderFactory` | ✅ |
| 行存 serving 缓存 | PkIndex 块与热点 RowSegment 页 | `ferrolap-storage-row` 内的缓存，键为 Snapshot 身份 + 文件 id + 范围；本地只是缓存 | ❌ 阶段 1（§6.7.6），不是事实来源 |
| 数据块缓存 | 列块 / 页字节 | foyer `HybridCache` | ❌ 阶段 3 |

行存 serving 缓存与上表 foyer 列存数据块缓存不是同一回事：前者在阶段 1 随 HSAP v1 交付，只能缓存对象存储上已提交文件的副本，见 §6.7.6。Q6 对列存“阶段 0 只做元数据缓存、数据块缓存留到阶段 3”的决定不变。

**是否需要自实现 `ParquetFileReaderFactory`：阶段 0 不需要。** 依据（DataFusion 55.2.0 源码）：

- `datafusion-datasource-parquet` 提供 `CachedParquetFileReaderFactory`，它创建的读取器在 `get_metadata` 时先查缓存，未命中才读 footer 和页元数据并写入缓存。
- 缓存实例来自 `RuntimeEnv` 的 `CacheManager::get_file_metadata_cache()`，容量由 `datafusion.runtime.metadata_cache_limit` 配置，默认 `DEFAULT_METADATA_CACHE_LIMIT = 50MB`。
- **注意**：只有走 `ParquetFormat::create_physical_plan`（ListingTable 路径）时 DataFusion 才自动装上这个工厂；如果直接构造 `ParquetSource`，默认用的是**不带缓存**的 `DefaultParquetFileReaderFactory`（`source.rs` 中 `unwrap_or_else(|| DefaultParquetFileReaderFactory::new(..))`）。Ferrolap 的扫描计划是自己构造 `ParquetSource` 的（§9），所以**必须显式调用** `with_parquet_file_reader_factory(Arc::new(CachedParquetFileReaderFactory::new(store, runtime.cache_manager.get_file_metadata_cache())))`。这是给查询引擎工程师的对齐项（§9.6）。
- 同时把 `DataFileEntry.footer_size` 作为 `metadata_size_hint` 传入，让第一次读取就拿到完整 footer。
- 由于文件不可变、路径唯一，缓存不需要失效机制。
- 只有到阶段 3 需要数据块缓存（foyer）时，才需要自实现 `ParquetFileReaderFactory` / `AsyncFileReader`，把 `get_bytes` / `get_byte_ranges` 接到 foyer；届时元数据部分仍可复用 DataFusion 的 `FileMetadataCache`。

配置（追加到 v3 §7.3 的 `[storage]`）：

```toml
[storage.cache]
snapshot_cache_entries = 1024      # 快照缓存条目数（每条 = 一个表的一个版本）
metadata_cache_size = "512MB"      # 写入 datafusion.runtime.metadata_cache_limit（DataFusion 默认 50MB）
```

两个值都是初始值，计入进程内存预算（DataFusion `memory_limit` 之外），命中率与容量通过 `/metrics` 暴露。

### 7.1 不可变对象与缓存键（架构师 M4 Q6b 定案第 1 条）

- **对象不可变，禁止同路径替换。** 适用于 Parquet Segment 和 Snapshot / Manifest 文件。表的当前版本只由 MetaStore 中的 `TableHead` 决定，对象本身发布后不再变化。
- **写入一律仅创建。** 用 `PutMode::Create`，路径带唯一 id（UUIDv7）且不复用。GC 只删除，不在原路径重写。路径已存在时返回 `Internal`；唯一例外见 §4.5「Create 的重试陷阱」（只属于 S3 后端）。现状（M4 Q7）：列存写 Parquet 段、Manifest 和初始 Snapshot 用的 `put_create`，以及提交器第 4 步写新 Snapshot 用的 `put_object`，遇到已存在一律返回 `Internal`（字节相同也一样），原对象不变。S3 例外的触发条件按 §4.5（r3.24）：仅在同一次调用中此前有结果不明的尝试、重试得到 412 时才读回比较，首次即 412 仍为 `AlreadyExists`；memory 与 local 后端都不走例外。
- **缓存键不加 ETag 或版本号。** 快照缓存按 `(表, Snapshot 路径)` 做键；Parquet 元数据缓存按对象路径做键，`ObjectMeta` 直接取自 Manifest 的同一条记录（`e_tag`、`version` 为空），DataFusion 按大小与修改时间做的条目校验在当前格式下不会失败。因此两个缓存都不需要失效机制。
- **以后如需原地替换**（例如外表直接读用户自己的桶），届时再给缓存键加 ETag 或版本号，M4 不做。
- 测试：`ferrolap-server` 的 `columnar_production` 用例对已发布的 Snapshot、Manifest、Parquet 段按原路径再写，memory 与 local 后端都以 `AlreadyExists` 拒绝，之后查询结果不变，两个缓存都没有新的未命中；`ferrolap-storage-columnar` 的 `put_create` 单测在两种后端上覆盖同字节与不同字节再写，都返回 `Internal`，原对象不变。

### 7.2 缓存指标的口径

| 指标（`/metrics`） | 含义 |
| --- | --- |
| `ferrolap_snapshot_cache_hits` / `_misses` | 按 `(表, Snapshot 路径)` 查快照缓存的命中 / 未命中次数；未命中时从对象存储读 Snapshot 与全部 Manifest |
| `ferrolap_snapshot_cache_entries` / `_capacity` | 当前条目数 / `snapshot_cache_entries` |
| `ferrolap_parquet_metadata_cache_key_lookup_hits` / `_key_lookup_misses` | **缓存键查找次数**：`CachedParquetFileReaderFactory` 读 footer 前按对象路径查缓存，查到条目记一次命中，查不到记一次未命中 |
| `ferrolap_parquet_metadata_cache_entries` / `_used_bytes` / `_capacity_bytes` | 当前文件数 / 已用字节 / `metadata_cache_size` |

元数据缓存的计数发生在 DataFusion 校验条目（大小、修改时间）之前，所以键命中本身不等于「复用了 footer」。按 §7.1，对象不可变且 `ObjectMeta` 取自 Manifest，校验不会失败，键命中次数等于 footer 复用次数，键未命中次数等于 footer 读取次数。选择改名而不是把计数挪到实际复用 footer 的位置，是因为那个位置在 DataFusion 内部的读取器里，要计数只能自实现 `ParquetFileReaderFactory`，而本节上文已定阶段 0 不自实现；若以后允许原地替换对象，再改为在复用点计数。

### 7.3 列存生产路径（M4 Q7）

`ferrolapd` 带配置文件（即带 `data_dir`）启动时，引擎使用 `ColumnarFormat` 及其提交器，查询经 `build_parquet_exec` 直接读 Parquet；对象存储按 `[storage] backend` 构造（省略时使用 memory）。引擎按 `snapshot_cache_entries` 建一个进程快照缓存，经 `ColumnarFormat::with_snapshot_cache` 交给列存，引擎的缓存指标读到的就是列存实际使用的实例；Parquet 元数据缓存是执行器 `RuntimeEnv` 中的那一个。`Engine::open()` 与不带配置文件的版本打印路径均使用 memory。`ferrolapd` 仅在带配置文件启动且省略 `storage.backend` 时发出一条 WARN，提示数据仅存于内存，退出即丢失。版本打印路径不发出这条 WARN。

各后端的效果：

- `memory`（默认）：只有元数据（redb）跨重启保留，对象随进程消失，重启后已有表的数据不可读。
- `local`：对象写入 `<data_dir>/storage`（`DurableLocalFileSystem`），数据跨重启保留。
- `s3`：对象写入 `[storage.s3]` 指定的桶与前缀，数据跨重启保留。缺配置段或凭据环境变量、`https` endpoint、条件写探测不符时启动失败，进程以非零码退出（M4-04 之前以「s3 backend unsupported in current phase」拒绝启动，更早会静默回退到 memory，见已知差异文档）。

`/metrics` 是 `ferrolap-http` 路由挂载后才有的能力；当前 `ferrolapd` 入口只做组装，不启动 HTTP 服务。

关闭顺序（架构师 M4 Q7 定案第 1 条，2026-11-28 按方案 C 补定）：协议监听由 Server 持有，跑在独立于调用方的专用运行时上（与引擎后台任务相同，不是阶段 3 弹性）。同步 `Server::close()` 是显式步骤，第一步发出停止接受的信号，并 join 该运行时（取消在途连接、等待连接任务与协议侧 `close_session` 退出），然后再取消剩余会话并对每个会话调用 `close_session`（幂等，同 M5 Q12）；关闭引擎，取消并 join 全部后台任务（begin、publish、cleanup、GC、Manifest 合并、快照过期）；调用对象存储的 `close()` 完成 flush / fsync（必须幂等）；关闭 MetaStore 栅栏；最后释放 `LOCK`。`close()` 必须幂等。#51 的 Drop 路径只是兜底：只发停止信号，不 join，不释放 `LOCK`，不做阻塞 I/O，也不产生新写入。同步汇合落地后，`ferrolapd` 入口目前仍只做组装；此后若把长期监听接到其关闭路径，必须经 `Server::listen` 登记并由同步 `Server::close()` 汇合。须有回归：附接监听且存在在途语句时，同步 `close` 在调用方 current-thread runtime 上也能结束，且 `LOCK` 释放后对象存储不再出现新文件。禁止在监听专用线程上调用同步 `close`。被取消但已完成的写入若未被任何 Snapshot 引用，留待后续 GC 清理。

闲置的对象存储 multipart 句柄（已创建、尚未 `complete` / `abort`、且当前没有已准入栅栏的在途 I/O；不是 tablet / fragment / segment）不占用关闭栅栏；`close()` 不等待、不依赖它们结束。句柄所有者在请求或会话结束时 abort 或 Drop。关闭后对闲置句柄调用 `complete` / `put_part` 必须失败，且不得把暂存 rename / hard_link 为正式对象。未发布的 `#<n>` 暂存在 abort、失败的 complete 以及句柄 Drop 时尽力删除；`close()` 不对目录做 `#<n>` 清扫。进程崩溃或句柄泄漏留下的 `#<n>`，由 §5.7 GC 在超过 `orphan_grace_period` 且通过进行中事务保护后清理（M4 Q8）。LOCK 释放后，迟到的 Drop 只可以删除该句柄自己未发布的暂存，不得发布，不得删除其它上传的文件。列存生产路径目前走 `put_opts(..., PutMode::Create)`，不走 multipart，但合约与本地实现仍覆盖 multipart。


### 7.4 `/metrics` 契约

`/metrics` 输出 Prometheus 文本。已落地的缓存系列见 §7.2，本裁定不改名。

**M4 本片（S4 未齐即可做，且不得改变 `#`+数字暂存 GC 行为）** 增加进程级系列，无标签：`ferrolap_staging_gc_scanned_total`、`ferrolap_staging_gc_deleted_total`、`ferrolap_staging_gc_retained_total`、`ferrolap_staging_gc_failed_total`（均为 counter，累计已完成轮次中 `StagedOrphanGcStats` 对应字段）、`ferrolap_staging_gc_rounds_skipped_total`（counter，因读不到事务状态或整轮列举失败而跳过的轮次）、`ferrolap_staging_gc_last_run_timestamp_seconds`（gauge，最近一次完成收集的 Unix 秒；跳过的轮次不更新；从未运行过为 0）。这些系列描述泄漏的 `#`+数字暂存清理，不是 `Live(R)` 孤儿。memory 或未挂接本地后端时，这六个系列仍须输出：计数为 0，`last_run` 为 0。

**当前表头运维 gauge**（在提交发布与 DROP 时维护，禁止在刮取时强制加载 Snapshot）：`ferrolap_table_files`、`ferrolap_table_manifests`，类型 gauge，标签仅 `table_id`（`TableId` 的十进制 u64）。口径为当前 `TableHead` 所指数 Snapshot 的 `TableSummary.num_files` / `num_manifests`（§5.3）。DROP 后必须撤掉该 `table_id` 的样本。不要导出当前表头 Snapshot 数。

**完整 S4 已导出**（按表，标签仅 `table_id`）：`ferrolap_gc_retained_snapshots`（gauge，保留集合 R 的 Snapshot 数，即「每表 Snapshot 数」）、`ferrolap_gc_live_manifests` / `ferrolap_gc_live_files`（gauge，`Live(R)`）、`ferrolap_gc_orphan_files` / `ferrolap_gc_orphan_bytes`（gauge，已发布且不在 `Live(R)`、超过宽限期的对象；不含 `#`+数字暂存）、`ferrolap_gc_last_success_timestamp_seconds`（gauge，Unix 秒）、`ferrolap_gc_delete_failures_total`（counter）。不得用当前表头的文件/Manifest 数冒充 `Live(R)`。禁止刮取时加载 Snapshot 来填这些系列。

新系列：counter 以 `_total` 结尾，时间用 `_seconds`，字节用 `_bytes`，并写 `# TYPE`。已运的缓存系列保持现名，不补 `_total`。

本片不启动 HTTP 服务。连接数、QPS、查询耗时、导入量、数据 Compaction 统计，以及导入设计 §14.1 的 `ferrolap_load_*`，不在本片，本片也不预先冻结它们的系列名。正式验收仍按测试计划 F38 / 运维接口与 PRD R0-18 放在 M6（回归 M8）。数据 Compaction 系列等到 M6 / S5b 有实现再定名。§14.1 整表仍为【建议】；M6 开始导入实现时再把 `stream_load` / `insert` / `files` 子集升为已定。

## 8. 索引与统计

### 8.1 总表

| 索引 / 统计 | 作用 | 存放 | 阶段 0 |
| --- | --- | --- | --- |
| bucket 裁剪 | HASH 分布列上的等值 / IN 定位 bucket | 计算得出；`ManifestRef.buckets` 用来跳过整个 Manifest | ✅ |
| Manifest 级排序键范围 | 不读 Manifest 即可跳过 | `Snapshot.manifests[*].column_ranges`（单独存） | ✅ |
| 文件级 min/max/null_count/uncompressed_bytes/行数（zone map） | 不打开数据文件即可裁剪；也提供给 DataFusion 作为 `Statistics` | `Manifest.files[*].columns`（单独存） | ✅ |
| NDV 草图（可合并） | 基数估计、裁剪后子集再合并 | 文件 / ManifestRef / Snapshot.summary 各一份 | ✅ M4 起写入 |
| row group 统计 | row group 裁剪 | Parquet 自带 | ✅（DataFusion 原生） |
| 页索引（Column Index + Offset Index） | 页级裁剪；排序键列上相当于稀疏索引 | Parquet 自带 | ✅（DataFusion `enable_page_index` 默认 true） |
| Bloom filter | 高基数列等值 / IN | Parquet 自带（row group 级） | ✅ 可选（DataFusion `bloom_filter_on_read` 默认 true） |
| 排序声明 | 文件内有序 | Parquet `sorting_columns` | ✅ |
| 行存 PkIndex 与 RowSegment 页目录 | Unique/PK 表等值与批量 IN 点查；页级定位 | 对象存储上的不可变 `.pkidx` / `.row`，serving 缓存只作加速 | ❌ 阶段 1（§6.7） |
| granule 稀疏主键索引、自研 ZoneMap/Bloom | 精确定位、对齐 granule | 列存 Segment v1 / 独立索引文件 | ❌ 阶段 2 |
| Bitmap / 倒排索引 | 低基数等值 / 全文 | 独立文件（roaring / tantivy） | ❌ 阶段 2+ |
| 列存删除向量 | 列存删除行号；阶段 2 混存可见性对齐 | 独立 `.del`（roaring 0.12） | ❌ 阶段 2，字段已预留；阶段 1 主键表不用此格式 |

v3 §2.2 已写明：阶段 2 的“ZoneMap、Bloom”指自研 Segment v1 中的索引；阶段 0 使用 Parquet 内置统计 / 页索引 / 可选 Bloom 和 Manifest 中的文件级统计。

### 8.2 排序键与稀疏索引

granule 稀疏主键索引是每个 granule（8192 行）一条、常驻内存。Parquet v0 用以下组合接近这个效果：文件内按排序键排序 → 排序键列的页级 min/max 单调，页索引就是“每页一条”的稀疏索引；页行数上限约 8192；页索引随 Parquet 元数据缓存常驻内存。局限：Parquet 各列页边界不对齐，跨列定位要靠 Offset Index 换算行号（parquet-rs 的 `RowSelection` 已处理）。这是 Segment v1 引入对齐 granule 的主要动机。

### 8.3 多级裁剪

裁剪顺序：bucket → Manifest（`ManifestRef` 中的 bucket 集合与排序键范围）→ 数据文件（`ColumnStats`）→ row group → 页 → Bloom。前三级在存储层完成，不产生数据文件 IO；后三级交给 DataFusion。这是 Snapshot / Manifest / Segment 多级统计裁剪。

### 8.4 Bloom filter

只用 Parquet 内置的 split-block Bloom filter，按表属性 `bloom_filter_columns` 开启，默认只对排序键首列开启；阶段 0 不写独立 Bloom 文件。

### 8.5 roaring 的用途

阶段 0 不使用。阶段 2：删除向量、Bitmap 索引、二级索引的行号集合、作为 `RowSelection` 的来源。版本 0.12.0（v3 §4.2）。

### 8.6 写入期统计：截断规则、NDV 与 Snapshot 汇总

r3.16 按架构师对 [PR #65](https://github.com/ferrolap/ferrolap/pull/65) 的 C2–C5 定案冻结下列规则。决策记录：`docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`。Q10 浮点 min/max 见 r3.20 与 `docs/design/decisions/2026-11-28-q10-float-minmax.md`。Q-T13 仍开放。

- **覆盖列**：与 Q10 相同（排序键 + 定长数值/日期列 + 前 32 个字符串列，表属性 `stats_columns` 可覆盖）。
- **浮点列 min/max（Q10，取代 C2 的「不写边界」；C2「新变体、不塞位型」仍有效）：** FLOAT/DOUBLE 仍覆盖并写 NDV。min/max 写入新增变体 `StatValue::F64`（IEEE-754 binary64 的 `to_bits()`，JSON 为 16 位小写十六进制字符串，例如 `{"F64":"3ff0000000000000"}`，这是 u64 的十六进制，不是小端字节序）。只要一个变体：FLOAT 先提升为 f64（`f64::from(f32)`，对有限值、±0、±Inf 精确），再按 DOUBLE 规则编码。禁止把浮点位型写入 `Int64` / `Bytes` / `Decimal` / `Utf8`。NaN 不进入 min/max；去掉 NaN 与 NULL 后若无剩余值，则 min/max 为 `None`。不得写出 NaN 位型；读到则视为损坏，拒绝解码。本片不新增 `nan_count` / `has_nan`。±Inf 作为普通端点写入。`-0.0` 不按 C1 归为 `+0.0`：位型保留符号；若最小值为 0 且出现过 `-0.0` 则 min 存 `-0.0`，若最大值为 0 且出现过 `+0.0` 则 max 存 `+0.0`。合并边界时用同一规则。C1 的「`-0.0` 归 `+0.0`、NaN 归 `0x7FF8000000000000`」仍只用于分桶哈希与 NDV 输入，不用于 min/max。比较序（用于合并统计，以及文件级裁剪）为 IEEE 数值序：`-Inf < 有限 < +Inf`，`-0.0 == +0.0`；`Eq` 按位型；与其它 `StatValue` 变体不可比则不裁。`format_version` 仍为 1：旧文件无浮点边界，新文件带 `F64`。未知 `StatValue` 变体不得按未知字段忽略。不打开 S10 的 MIN/MAX 下推。
- **文件级浮点裁剪（r3.21）**：FLOAT/DOUBLE 文件级裁剪使用与写入/合并相同的 IEEE 数值序，且仅在执行器谓词比较已按同一序对齐（见查询引擎「FLOAT/DOUBLE 比较」）之后启用。缺一侧边界时仍按 Q6b 单侧规则，前提不变。`StatValue::F64` 与其它变体不可比则不裁。谓词常量必须先变成与执行器相同的 f64（FLOAT 先 `f64::from(f32)`）；无法按执行器路径转换则不裁。原始字符串字面量即使被类型分析隐式转换成浮点，也不得据此做文件级裁剪；显式浮点 CAST 仍可按执行器路径提升后裁剪。NaN 不在 min/max 中，有有限或 ±Inf 边界的文件仍可能含 NaN 行，裁剪规则见下节。在结果等价矩阵通过前，实现须保留「关闭浮点 min/max 裁剪」的能力；未通过不得去掉该保守路径。本片等价矩阵已通过，生产路径已去掉 `strip_floats` 硬条件。
- **无 `has_nan` 时的裁剪规则：** `col = c`（`c` 为有限或 ±Inf）和范围（`<` `<=` `>` `>=` `BETWEEN`）在数值序下与区间不相交时可裁。`col = NaN`、`<>` / `NOT (=)` / 否定 `IN`、`isnan` / `NOT isnan` 必须保守不裁（整列全 NULL 已由 null_count 裁掉的除外）。`IN` 非否定按各个 `=` 的析取，全不可满足才裁。`min=max=None` 且 `null_count < num_rows` 不得推断为全 NaN。仍按 `Inexact` 下推、保留精确过滤；有残余过滤时不把 `LIMIT` 传给扫描。本片不加 `nan_count` / `has_nan`。
- **DATE / DATETIME 的 `StatValue`（C3，已冻结）**：冻结为「Arrow 物理值 + `StatValue::Int64`」：DATE 为 Unix 纪元起的天数（Date32），DATETIME 为 `Timestamp(Microsecond, None)` 的微秒数，无时区。读者按 `TableMeta` 中该列的逻辑类型解释，谓词常量必须先换成同单位再比较。单位不得再改；Q-T13 若改变 DATETIME 的语义（如时区或精度），须走新格式版本或新变体，不得重新解释已写入的 Int64。
- **字符串 min/max 截断**（长度已由 Q10 定为 **64 字节**，不是查询草案里举例的 32 字节）：
  - 按 UTF-8 **字节**计，截断到不超过 64 字节的码点边界，按原始字节序比较（与分桶 hash 一致，不用 locale collation）。
  - 若截断：min 使用前缀本身（前缀在字节序下 ≤ 原值，可作为下界）；max 必须**上取整**：把前缀视为无符号大端整数，末字节 +1，进位直至某字节未溢出。进位不改变长度。
  - 若 64 个字节全为 `0xFF` 无法进位，则该列 max 记为“无上界”（`None`）。
  - **非法 UTF-8 上界（C5，已冻结）**：进位后不是合法 UTF-8 时 max 为 `None`（无上界），与全 `0xFF` 无法进位的处理同向。不改成 `StatValue::Bytes`，M4 也不改进位规则（按码点进位会改变长度，可能破坏下方 C4 的 ≥ 61 推断规则）。代价是这类列不能做上界裁剪，接受。
  - **单侧裁剪（架构师 M4 Q6b 定案第 2 条，M4 Q7 实现）**：统计缺 max 时允许只用 min 做单侧裁剪，缺 min 时同理只用 max，缺的一侧按无界处理。前提是保留的一侧是真实边界，且与执行器用同一种比较方式（按原始字节序比较的同类 `StatValue`；类型不同时不裁剪）。截断后的字符串 min 仍是有效下界，可以用。单侧边界只能排除文件，不能证明整文件满足。FLOAT/DOUBLE 在执行器已按数值序对齐、且本表所列保守规则下打开文件级 min/max 裁剪，单侧规则同样适用，NULL 计数不受影响。仍按 `Inexact` 下推、保留精确过滤；有残余过滤时不把 `LIMIT` 传给扫描。某种类型若无法证明边界与比较方式一致，继续保守、不裁剪。
- **二进制超长值（C4，已冻结）**：超长二进制（min 或 max 超过 64 字节）两端都不写。由此规定：`StatValue::Bytes` 边界一律是精确值。`format_version = 1` 不加精度标记。
- **字符串精度推断（C4，已冻结）**：`StatValue::Utf8` 边界的字节长度 ≥ 61 视为可能截断（不精确），< 61 视为精确。这与 64 字节截断到码点边界的规则一致（截断结果为 61–64 字节，进位不改长度）。不精确边界只能用于裁剪，不能用于 MIN/MAX 聚合下推（S10）。以后若加显式精度标记，放在 `ColumnStats` 上作为新增字段。
- **NDV 草图**（已决策）：必须可合并（文件 → Manifest → Snapshot，以及裁剪后文件/Manifest 子集的合并）。`ferrolap-stats` 使用 crates.io 官方包 `datasketches` 0.6.0（Apache-2.0）的可合并 HLL，精度 `lg_k=12`（每列每文件约 4 KB）。`storage-api` 只存不透明字节，编解码与合并只在 `ferrolap-stats` 中进行。**禁止** cxx 绑定，也**禁止**再引入未白名单的 HLL / sketch crate。许可证政策不变：不得引入 BUSL / Elastic / SSPL / AGPL / GPL / LGPL，CI 会检查。阶段 2 引入删除向量后，HLL 无法扣减，NDV 只能当上界并标为不精确。
  - 体积风险：若单表接近 `max_files_per_table`（1 万）且统计列较多，每文件每列 4 KB 会显著增大 Manifest。M4 基准若不可接受，则降级为只在 Manifest 级与 Snapshot 级保存草图，文件级不再保存（裁剪后 NDV 用剩余 Manifest 的草图，偏向上界）。
- **Snapshot 级汇总**：见 §5.3，提交时增量维护，供 `statistics()` O(1) 使用。

## 9. 与查询引擎的扫描 / 谓词下推接口

本节已与查询引擎工程师按 glossary 对齐：Segment 首次出现写「Segment（数据文件）」。O1–O10 及对方提出的 S2–S12 在 §9.6 冻结（r3.1）。阶段 1 起，主键等值 / IN 点查必须进入执行计划，做成 PointLookup 算子，执行时短路调用存储 `point_lookup`，不得走本节的 scan + filter 路径，也不得从协议层绕过规划器，详见 §3.7、§6.7。本节其余部分仍描述列存扫描与谓词下推。

### 9.1 分工

| 职责 | 负责方 |
| --- | --- |
| DataFusion `TableProvider` 实现（`StorageTableProvider`）、`Expr` → 存储谓词 IR 转换、`supports_filters_pushdown` | `ferrolap-query` |
| 快照固定、bucket / Manifest / 文件级裁剪、生成扫描计划（文件列表 + 统计 + 分组） | `storage-api` / `storage-columnar` |
| 构造 `FileScanConfig` + `ParquetSource`（含缓存读取工厂、谓词、投影、limit） | `storage-columnar` 提供函数，`ferrolap-query` 调用 |
| row group / 页 / Bloom 裁剪与解码 | DataFusion |

### 9.2 快照固定

- 一条语句中对同一张表的所有扫描使用同一个 `ResolvedSnapshot`：`StorageTableProvider` 在规划时（`TableProvider::scan` 被调用时）取一次表头并持有 `Arc<ResolvedSnapshot>`，直到执行计划被释放；期间向 GC 的活跃快照注册表登记。
- 自连接、子查询中多次引用同一表时，应复用同一个快照（O1）。

### 9.3 谓词 IR（`storage-api`）

```rust
pub enum ScanPredicate {
    Compare { col: ColumnId, op: CmpOp, value: StatValue },   // = != < <= > >=
    InList  { col: ColumnId, values: Vec<StatValue>, negated: bool },
    IsNull  { col: ColumnId, negated: bool },
    Between { col: ColumnId, low: StatValue, high: StatValue },
    And(Vec<ScanPredicate>),
    Or(Vec<ScanPredicate>),                                   // 只在文件级裁剪中使用
}
```

- 语义是**保守的**：存储层只用它排除“一定不匹配”的文件；任何无法判断的谓词视为“可能匹配”。所以 `supports_filters_pushdown` 一律返回 `Inexact`，DataFusion 在扫描之上保留 `FilterExec`（或由 Parquet 行级过滤处理）。
- `ferrolap-query` 负责把 DataFusion `Expr` 转成 IR：只转“列 op 常量”形式；涉及 cast 的谓词只在 cast 不改变比较顺序时才转（例如整数宽化），否则丢弃（O2）。
- DataFusion 的完整 `Expr`（转成物理表达式后）同时传给 `ParquetSource::with_predicate`，由 DataFusion 自己做 row group / 页 / Bloom 裁剪。存储 IR 和 DataFusion 谓词是两条并行路径，前者只用于文件级裁剪。

### 9.4 扫描请求与计划

本节与 `ferrolap-storage-api` 定义的公共类型是 `ScanRequest` 的唯一权威。

```rust
pub struct ScanRequest {                  // r3.14：去掉 snapshot，快照由 reader(ResolvedSnapshot) 绑定（§3.4、§9.2）
    pub projection: Option<Vec<ColumnId>>,
    pub predicates: Vec<ScanPredicate>,
    pub limit: Option<usize>,             // 只有在没有残余过滤时才能用于提前截断文件列表
    pub buckets: Option<Vec<BucketId>>,   // 由 HASH 等值谓词算出，或由调度层指定
    pub target_partitions: usize,         // 期望的并行度
}

pub enum PushdownKind { Exact, Inexact, Unsupported }

pub struct TableScanStats {
    pub est_rows: Precision<u64>,             // 裁剪后估计行数
    pub bytes: Precision<u64>,
    pub columns: Vec<ColumnStats>,            // 裁剪后子集合并；字符串截断后的 min/max 标不精确
}

pub struct PruningMetrics {
    pub manifests_before: u32, pub manifests_after: u32,
    pub files_before: u32, pub files_after: u32,
    pub bytes_before: u64, pub bytes_after: u64,
}

pub struct ScanPlan {
    pub file_groups: Vec<Vec<PlannedFile>>,   // 每组对应 DataFusion 的一个分区
    pub statistics: TableScanStats,
    pub pruning: PruningMetrics,              // 写入扫描算子 metrics，并出现在 EXPLAIN / EXPLAIN ANALYZE
    pub pushdown: Vec<PushdownKind>,          // 与 ScanRequest.predicates 一一对应；MVP 文件级一律 Inexact
    pub agg_result: Option<AggPushdownResult>,// 预留：count/min/max 走汇总（S10）
    pub output_order: Option<Vec<ColumnId>>,  // MVP 为 None（O3）
}

pub struct ScanMetrics {                      // 执行期，供 EXPLAIN ANALYZE 与代价校准（S12）
    pub bytes_read: u64,
    pub requests: u64,                        // GET / get_ranges 次数
    pub files_opened: u32,
    pub files_skipped: u32,                   // 执行期（含 runtime filter）跳过的文件
    pub row_groups_read: u32, pub row_groups_skipped: u32,
    pub pages_read: u32, pub pages_skipped: u32,   // 若 parquet 层不可得则留 0
    pub metadata_cache_hits: u64, pub metadata_cache_misses: u64,
}

pub struct PlannedFile {
    pub path: object_store::path::Path,
    pub size: u64,
    pub last_modified: SystemTime,            // 来自 DataFileEntry.created_ms，免 HEAD
    pub footer_size_hint: usize,
    pub bucket_id: BucketId,
    pub stats: FileColumnStats,               // 转换为 DataFusion Statistics
    pub row_groups: Option<Vec<usize>>,       // 文件内的行组下标
}
```

- `PlannedFile.last_modified` 取自 `DataFileEntry.created_ms`，保留毫秒精度，仅在 `build_parquet_exec` 边界转换为 DataFusion 所需的时间类型。`ferrolap-storage-api` 无需依赖 chrono。
- `row_groups` 若为 `Some`，其元素是该 Parquet 文件内从 0 开始的行组下标，按升序排列且无重复。阶段 0 生产路径恒为 `None`。`build_parquet_exec` 经 `partitioned_file` 收到 `Some` 时返回 Unsupported 类错误（`DataFusionError::NotImplemented`），不得 panic 或忽略该字段。实际消费行组列表须另开实现片。

`storage-columnar` 提供：

```rust
/// 把 ScanPlan 变成 DataFusion 执行计划（DataSourceExec + ParquetSource）
pub fn build_parquet_exec(
    plan: &ScanPlan,
    table_schema: SchemaRef,
    projection: Option<&[usize]>,
    df_predicate: Option<Arc<dyn PhysicalExpr>>,
    limit: Option<usize>,
    runtime: &RuntimeEnv,                     // 取 object store 和 FileMetadataCache
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>>;
```

内部要点：`ObjectStoreUrl` 注册为存储根（如 `ferrolap-local://` 或 `s3://bucket`），对应后端工厂产出的同一个 `Arc<dyn ObjectStore>`；每个 `PlannedFile` → `PartitionedFile`（带 `ObjectMeta`、`Statistics`）；装上 `CachedParquetFileReaderFactory`（§7）；`metadata_size_hint` 取文件的 footer 大小。

### 9.5 分组与并行

- 默认按 bucket 分组：同一 bucket 的文件进同一个分区（为阶段 1 按 bucket 调度、bucket shuffle join 做准备）；bucket 数少于 `target_partitions` 时按文件大小拆分，多于时按大小装箱合并。
- MVP 不向 DataFusion 声明 hash 分区，也不声明 `output_order`（O3 已冻结）。阶段 1 在按 bucket 分组且 `bucket_scheme_version` 一致时，再声明 `Hash(分桶列)`；Compaction 能保证文件间不重叠后再声明 `output_order`。

### 9.6 已冻结的对齐结论（查询引擎 O1–O10 / S1–S12）

| # | 结论 |
| --- | --- |
| O1 快照共享 | 在 `ferrolap-session` 语句上下文按 `TableId` 缓存 `Arc<ResolvedSnapshot>`，`StorageTableProvider` 从上下文取。绑定阶段每表只 `load_snapshot` 一次，自连接/子查询复用。与元数据侧 QE-12 一致：**只读查询**整查询重试复用同一组引用；**写入**因冲突或 abort 后重试要重新规划并绑定新快照。 |
| O2 / S1 谓词 IR | MVP：列与常量的比较、IN、IS NULL、BETWEEN，以及 AND/OR；列用 `ColumnId`。`NOT` 尽量用已有 `negated`。前缀 `LIKE 'abc%'` 转范围比较作为第二步（QE-1 或紧随其后）。`date_trunc` 等分区裁剪函数和 runtime filter 引用放到阶段 1。求值器做在 `storage-api`，基于 `ScanPredicate` 三值逻辑，不依赖 DataFusion `PruningPredicate`（S3）。完整 `Expr` 另走 `ParquetSource::with_predicate`。 |
| O3 / S9 | MVP 不声明 hash 分区、不声明 `output_order`。阶段 1 条件见 §9.5。 |
| O4 / D14 | 存储无依赖。QE-1 用 TPC-H 派生 / ClickBench 对比后再决定是否开 `pushdown_filters` / `reorder_filters` / `Utf8View`，查询侧倾向开启。 |
| O5 | 行数、`null_count` 标精确。`StatValue::Utf8` 边界按 §8.6 C4 推断精度（字节长度 ≥ 61 视为可能截断，不精确；< 61 视为精确）；`StatValue::Bytes` 边界一律精确。不精确边界只能用于裁剪，不能用于 MIN/MAX 聚合下推（S10）。 |
| O6 / S6 | 以本节 `ScanPlan`（`file_groups` / `statistics` / `pruning` / `pushdown` / `PlannedFile`）为基线。`pruning` 写入扫描算子 metrics 并出现在 `EXPLAIN` / `EXPLAIN ANALYZE`；不够用时再加只读包装节点。`est_rows` 在 `TableScanStats`。`agg_result` 预留；`output_order`、每谓词 `PushdownKind` 已纳入结构，MVP 的 `output_order` 为 `None`。必须显式装上 `CachedParquetFileReaderFactory`（§7）。 |
| O7 | 阶段 2 前再评估当时 DataFusion 把删除向量变成逐文件 `RowSelection` 的扩展点。 |
| O8 / S12 schema | 查询侧已对照 DataFusion 55.2.0：默认 `DefaultPhysicalExprAdapterFactory` **按列名**匹配，缺的可空列补 NULL，不够做 `RENAME COLUMN` 的稳定映射。**存储从 MVP 写入起**就在 Arrow / Parquet 字段上打 `PARQUET_FIELD_ID_META_KEY`（值 = `ColumnId`，§6.2）。查询侧在 M7 为 `FileScanConfig` / `ParquetSource` 安装按 field id 匹配的自定义 `PhysicalExprAdapterFactory`，缺列补 NULL。 |
| O9 / S10 limit | 没有残余谓词时，存储层才允许按行数截断文件列表。MVP 文件级裁剪一律 Inexact，有残余过滤时不把 `LIMIT` 传给扫描（含 `ParquetSource` / `StorageScanExec`），由上层在残余 Filter 之后再应用。 |
| O10 事务边界 | 由 `TxnManager` / 会话开启事务并把 `TxnHandle` 与 `WriteOptions` 交给 `DataSink`；`DataSink` **不**自己 `begin`，内部只持有 `TableWriter`。成功：`write_all` 结束时 `finish()`，把 `PendingCommit` 交回 coordinator；失败：`TableWriter::abort()`，由 coordinator 调 `TxnManager::abort`。提交权在**语句结束处**（单机即本进程 coordinator）：`Committer::commit(..., TxnManager::commit_extras(h) ⊕ 其他 extras)`，成功后再 `TxnManager::on_committed`。这修正了 r3 初稿“DataSink 自己 commit”的说法。 |
| S2 下推精度 | MVP 文件级裁剪一律 Inexact，`supports_filters_pushdown` 返回 Inexact，扫描之上保留 `FilterExec`。`ScanPlan.pushdown` 记录每个谓词的实际处理方式（用了文件统计则为 Inexact，未能使用则为 Unsupported），便于 EXPLAIN。若之后开启行级 `pushdown_filters`，再考虑对已精确过滤的谓词声明 Exact。 |
| S4 / S5 统计 | 见 §5.3、§8.6。Manifest 每个 Segment（数据文件）有 `row_count`、`size_bytes`，每列 `min/max/null_count/uncompressed_bytes` 与可合并 NDV 草图。字符串截断 64 字节、max 上取整、浮点列、DATE/DATETIME、二进制与精度推断见 §8.6（C2–C5）。Snapshot 级汇总在提交时增量维护。`statistics()` 必须从已缓存的 `ResolvedSnapshot.summary` O(1) 取到。算法已决策：官方 `datasketches` 0.6.0 可合并 HLL，`lg_k=12`（§8.6）。 |
| S7 runtime filter | 原则同意。MVP 用 DataFusion 动态过滤器；`PlannedFile` 带 `FileStats`，若 55.2 不能在打开文件前按 Manifest 统计跳过整个文件，阶段 1 由存储扫描路径增加“用 runtime filter 转成的谓词对 `FileStats` 再裁剪”的钩子。阶段 1 自研时再定句柄（建议 `watch` 通道）以及 Bloom 是否与 Parquet / v1 共用（MVP 不共用：Parquet Bloom 在文件 footer，join 侧 Bloom 是执行期构造的，用途不同）。 |
| S8 分桶 hash | **已冻结**为 `BUCKET_SCHEME_V1`（架构师对 PR #65 的 C1 定案，2026-11-27；colocate 以同日 15:40 北京时间更正为准）。类型编码与 `bucket_hash` 放在 `ferrolap-types`，作为写入、查询裁剪、shuffle 的唯一公共入口，`storage-columnar` 只调用它填写 `bucket_id`。NULL 映射为 `HashInput::Null` 哨兵。须有黄金向量测试：每种类型至少一组固定输入 → 固定 `bucket_id`，向量变化即视为破坏 V1。完整编码、跨类型转换与 colocate 规则见本表下方。 |
| S10 聚合下推 | **同意，并补充前提**：仅当**没有残余谓词**（与 limit 相同）时，`SELECT COUNT(*)` 在无删除向量且行数精确的情况下可走 Snapshot/Manifest 汇总、不读数据文件；min/max 还要求该列边界按 §8.6 C4 为精确（`Utf8` 字节长度 < 61；`Bytes` 一律精确）。带 `WHERE` 时，文件级 Inexact 裁剪不能给出精确 COUNT（保留的文件可能不含匹配行），必须回退真实扫描。阶段 2 出现删除向量后一律回退真实扫描（或在有精确删除计数时再讨论修正 COUNT）。结果经 `ScanPlan.agg_result` 返回。 |
| S11 | 同意阶段 1 增加 `open_split`（或等价接口）给原生 Processor 扫描和预取；IO/预取预算由调度组通过 `IoContext` 分配，并约定 range 合并阈值。阶段 0 不实现。阶段 3 缓存命中是否占预算届时再定。 |
| S12 扫描指标 | 执行期使用 §9.4 的 `ScanMetrics`：`bytes_read`、`requests`、`files_opened` / `files_skipped`、`row_groups_read` / `row_groups_skipped`、`pages_read` / `pages_skipped`（若 parquet 层不可得则 0）、`metadata_cache_hits` / `misses`。由读取工厂与 DataFusion 指标汇总，供 `EXPLAIN ANALYZE` 和代价校准。 |

查询引擎设计草案路径：`docs/design/query-engine.md`。无新的付费依赖。

**S8 / `BUCKET_SCHEME_V1` 编码（已冻结，C1）**。决策记录：`docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`。Q-T13 仍开放；若 Q-T13 改变 CHAR 尾空格规范，必须走新 scheme 版本，不得改 V1。

- TINYINT/SMALLINT/INT/BIGINT、DATE（Date32 天数）、DATETIME（`Timestamp(µs, None)` 微秒）：符号扩展为 i64 小端 8 字节；不带类型标签，同值不同宽度整数哈希相同。
- FLOAT/DOUBLE：转 f64 后按位小端 8 字节；`-0.0` 归 `+0.0`；所有 NaN 归规范位型 `0x7FF8000000000000`。（FLOAT/DOUBLE 不能做键列；此规则只保证 shuffle 等内部路径一致，分布列类型限制沿用 Q-T14 键列类型清单。）
- DECIMAL(p,s)：按列声明 scale 的未缩放整数，i128 小端 16 字节；不按值归一化 scale。
- BOOLEAN：1 字节，false=0x00、true=0x01。
- CHAR/VARCHAR/STRING：Arrow 存储值的 UTF-8 原始字节，不做 collation、不去尾空格。
- VARBINARY：原始字节。
- NULL：`HashInput::Null` 哨兵。多列分布键按定义顺序送入，沿用主线 V1 的版本前缀和长度标签。`bucket_id = hash % bucket_num`（无符号），沿用主线。
- 跨类型语义：哈希定义在列的声明类型上。查询侧等值裁剪、shuffle join 时，常量或对端必须先按分布列声明类型强制转换（含 DECIMAL scale）再编码；无法无损转换的谓词不做 bucket 裁剪。
- colocate：要求双方分布列的类型族与编码一致。整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。

## 10. MVP 范围与里程碑

存储里程碑记为 S0~S5b，右列为对应的 v3 里程碑（v3 §9）。

| 里程碑 | 交付物 | 验收标准 | 对应 v3 |
| --- | --- | --- | --- |
| **S0 接口与模型** | `storage-api` 的 trait（§3，含正式的 `EngineKind` / `orientation` / `PointLookup` / `RowStore`）、Snapshot/Manifest 数据结构与 JSON 编解码（含 `ManifestKind` 缺省值）、谓词 IR、`MemEngine`（含行存 / 点查测试替身，遵守同一套提交与 Snapshot 可见性）、存储一致性测试套件（写后读一致、快照隔离、提交原子、abort 不可见、并发提交、版本单调、`changes_between`；替身覆盖墓碑可见性与 `data_epoch` 冲突不重试）；内存 catalog 字段（`primary_key` / `orientation` / `clustering_key` / `keys_type`）可读写 | rustdoc 完整；`MemEngine` 通过一致性套件与行存 / 点查替身契约测试；内存 catalog 字段可读写；`storage-api` 依赖图中没有 `datafusion`、`parquet`；**不**创建 `ferrolap-storage-row`，**不**交付生产行存。**本行不验收**用户可见的「未实现 PK/UNIQUE 表写入报错」（见下方 DEP-06，该条在 M2） | M1 |
| **S1 后端** | 后端工厂（local / memory / s3）；`DurableLocalFileSystem`（fsync 文件与父目录、`#<n>` 临时文件）；后端语义测试（put / range get / list / delete / `PutMode::Create` / multipart） | 后端测试在三种后端上通过（S3 = 本机 MinIO，r3.24）；故障注入：写到一半 kill 后目标 key 不存在、`list` 看不到临时文件；`strace` 或等价手段确认 rename 之前有 fsync、之后有目录 fsync | M1~M3 之间，可与 M2 并行 |
| **S2 提交与恢复** | `Committer`（`CommitExtras` / `CommitOutcome`）、`MetaStore` 条件批量写（与 `meta-local` 协作）、事务超时与启动恢复、快照缓存、懒加载恢复 | 在提交第 1~6 步之间逐一注入 kill，重启后可见数据等于“提交前”或“提交后”之一，label / txn 状态与附加写入（模拟 Kafka offset）都与数据一致；附加条件失败不重试、整批不生效；并发 CAS 冲突重试正确；连续 1,000 次提交后查询不读快照文件（缓存命中） | M3 |
| **S3 列存 v0** | MemTable、分桶、排序、Parquet `SegmentWriter`、文件级统计、多级裁剪、`build_parquet_exec`（含缓存读取工厂）、`TRUNCATE`、`DROP` | 一致性套件在列存 + local / memory 上通过；v2 M2 的全部 `.slt` 在列存上通过；TPC-H 派生 SF1 结果正确；`EXPLAIN` 显示各级裁剪计数；Parquet 元数据缓存命中率有指标；在列存生产路径上回归 M2「未实现 PK/UNIQUE 表写入必须报错」与 M3 catalog 字段耐久持久化（DEP-06） | M4 |
| **S4 GC** | 快照过期、孤儿清理（含 `#<n>` 残留）、进行中事务保护、DROP 表回收、限速、指标 | 属性测试：随机交替写入 / TRUNCATE / kill / GC，任何时刻当前 Snapshot 引用的文件都存在；GC 后不存在早于宽限期的未引用文件；长查询固定的 Snapshot 不被删除 | M4 |
| **S5a Manifest 合并（默认开启）** | `Replace` 提交与冲突放弃、Manifest 合并、维护任务登记事务、后台调度组 | 连续 1 万次单行 INSERT 后 Manifest 数不超过 `max_manifests`；与 INSERT / TRUNCATE / 查询 / GC 并发时结果正确 | M4 |
| **S5b 数据 Compaction（默认关闭）** | size-tiered 选择器（`max_merge_count`）、归并写、`ADMIN COMPACT TABLE` 与 `POST /api/{db}/{table}/_compact` | 开启后连续 1 万次单行 Stream Load 不触发 `max_files_per_table`；关闭时行为与 M4 相同；手动触发与导入、查询并发时结果正确 | M6 |

依赖：S0 → {S1, S2} → S3 → S4 → S5a → S5b。S2 包含 `TxnManager` 的存储侧调用、事务超时回收与启动恢复测试（与元数据工程师的 `meta-local` 协作）。

**阶段 0 HSAP 与 catalog 字段的里程碑映射（DEP-06，已决策）**。D2 是 HSAP **产品决策编号**（§11.1），**不是里程碑**；下列验收不挂在 D2 上。阶段 0 最迟在收口前必须同时满足这几条：

- **M1**（对应 S0）：接口可测（`storage-api` + `MemEngine` 替身契约测试）；内存 catalog 字段可读写。
- **M2**：用户可见「未实现 PK/UNIQUE 表写入必须报错」（SQL / 写入开始处），不得静默当 Duplicate，也不得写成可见数据。阶段 0 的具体错误码与语句清单见测试计划 Q-T18，本文不编造；**不是**阶段 1 Unique/PK 冲突码 1062 / 23000。
- **M3**（与 `meta-local` / S2 协作）：catalog 字段耐久持久化（redb，重启后仍在）。
- **M4**（对应 S3）：在列存生产路径上回归 M2 报错与 M3 持久化。

阶段 0 仍按列存 Duplicate 交付生产写入，并在 S0 / M1 把 `EngineKind` / `orientation` / `point_lookup` / `RowStore` 升为正式接口，用内存或测试替身锁契约；内存 catalog 字段在 M1 即可读写，M3 使用 redb 验收重启后可读回。**不**创建 `ferrolap-storage-row`，**不**交付生产行存。对尚未实现的 PK / Unique 表写入必须报错，用户可见验收在 M2，列存生产路径回归在 M4。

**阶段 1**（存算分离；多节点必须配对象存储）HSAP v1 必达，建议记为后续里程碑 **S6**（具体编号随总体方案）：创建 `ferrolap-storage-row`；`PRIMARY KEY` / `UNIQUE KEY` 表（二者映射到同一套主键实现，默认 `orientation=row`，Q13）；`point_lookup`（等值与批量 IN）；按 PK 的 UPSERT / DELETE（必达，不是次优先）；行存 serving 缓存；事实来源 = 对象存储上的不可变 RowSegment + PkIndex + 同一套 Manifest / Snapshot / GC / TRUNCATE。本地只有缓存，禁止本地 RocksDB / LSM 当作系统事实来源。

**阶段 2** HSAP v2 必达，建议记为 **S7**：`orientation=hybrid`（必须显式声明，不得成为建表默认值）、列存 DelVector、混存表两边删除可见性对齐。对象存储优先和 MySQL 协议范围都不缩小；点查仍走现有 `COM_QUERY`，经规划器的 PointLookup 算子，不新增协议路径。

阶段 0 仍不交付：列存 Segment v1、列存独立索引文件、列存数据块缓存（foyer）、Time Travel 语法、生产级 S3 部署。

## 11. 决策记录与待定问题

### 11.1 已定（项目经理 2026-11-13 决定，或本文给出结论）

| # | 事项 | 结论 |
| --- | --- | --- |
| Q1 | Manifest / 数据文件清单放哪 | 放在对象存储的不可变 Snapshot / Manifest 中，`MetaStore` 只存表头指针 |
| Q2 | 后端抽象与 opendal | 阶段 0 后端层用 object_store 0.13.x；opendal 作为后续实现，届时单独建 crate；阶段 0 不引入（r1 的 C6 不采纳） |
| Q3 | 阶段 0 对 S3 的承诺 | 只对 MinIO 做冒烟测试；r3.24 起在零费用路径上本机运行，CI 保持关闭 |
| Q4 | DataFusion 读取 Parquet 的 IO 路径 | 用 object_store，直接使用 DataFusion 自带的 Parquet 读取；元数据缓存用 DataFusion 自带的 `CachedParquetFileReaderFactory` + `FileMetadataCache`，阶段 0 不自实现读取工厂（理由见 §7） |
| Q5 / P3 | Manifest / Snapshot 编码 | JSON，带 `format_version`，扩展名分派（§5.4） |
| Q6 | 阶段 0 缓存范围 | 只做元数据缓存（快照缓存 + Parquet 元数据缓存） |
| Q7 | 阶段 0 Compaction | 做最简 size-tiered，默认关闭，可手动触发；覆盖 v2 Q12，v3 已改 |
| Q8 | 版本号粒度 | 阶段 0 按表 |
| Q9 | 纯对象存储提交模式 | 阶段 3 可选 |
| Q10 | 文件级统计覆盖的列 | 排序键 + 定长数值/日期列 + 前 32 个字符串列（截断 64 字节），表属性可覆盖。FLOAT/DOUBLE 写 NDV，min/max 用 `StatValue::F64`（规则见 §8.6）。文件级浮点裁剪在执行器已按数值序对齐、且本表所列保守规则下打开（r3.21）；S10 浮点 MIN/MAX 下推仍关闭。 |
| Q11 | S3 路径哈希前缀 | 阶段 0 不加；路径生成集中在 `PathLayout` |
| Q12 / A4 | 新增错误分类 | `ErrorKind` 新增 `ResourceExhausted`、`Conflict`、`Timeout`、`Cancelled` |
| P2 | 表头指针放哪 | `MetaStore`（redb）CAS；对象存储条件写为阶段 3 可选（理由见 §5.2）——**已建议** |
| P3 | Manifest 编码 | JSON（理由见 §5.4）——**已建议**，与 Q5 一致 |
| N1 | Compaction 默认关闭时 Manifest 合并是否默认开启 | 默认开启（只改写元数据）；数据 Compaction 仍默认关闭 |
| N2 | 本地后端临时文件命名 | 沿用 object_store 的 `<目标名>#<n>` 后缀；由架构师同步修改 v3 §5.4 |
| N3 | 掉电持久性承诺的平台 | 阶段 0 只承诺 Linux / macOS；Windows 可运行但不保证掉电持久 |
| P10 | 事务记录生命周期（v3 §10.2） | 启动时清理 + 超时都做：启动只把 `PREPARE` 置 `ABORTED`，`PREPARED` 保留；超时按事务种类取（§5.8 表），上限 `storage.txn_timeout = 30m`、`http.stream_load_max_timeout = 30m`；`orphan_grace_period` 必须大于上限 + 时钟余量，启动检查 |
| P11 | 维护任务是否登记事务（v3 §10.2） | 登记，`kind = Compaction / ManifestMerge`，与导入同一套事务记录（§5.8、§6.5） |
| R1 | 提交批次的 label 条件（架构师意见 1） | label 在 `begin` 预占；提交批次为 `Expect(table_head)` + `Expect(labels[db,label] == txn)` + `Expect(txns[txn] == PREPARE)` + `Put(table_head)` + `Put(txns[txn] = VISIBLE)` + 调用方 extras（§5.5） |
| R2 | Compaction 参数与 HTTP（架构师意见 4） | 参数与 v3 §7.3 一致，删去 `max_compaction_bytes`，补 `max_merge_count = 16`；`_compact` 语义见 §6.5 |
| R3 | redb 约束（架构师意见 5） | `spawn_blocking`、按顺序检查 `Expect`、用原始字节做表头 `Expect`、确定性编码、写事务串行的影响（§3.6.2） |
| R4 | GC 时钟（架构师意见 6） | 用 UUIDv7 文件名时间戳（本地时钟），`gc_clock_skew_margin = 5min`，不依赖 S3 `last_modified`（§5.7） |
| A1 | `TxnManager` 归属 | 放 `ferrolap-catalog`，由分布式元数据工程师负责；管 label 预占、事务状态机（启动清理、超时）和带 Expect 的提交批次。存储只通过 catalog 接口参与，不自己实现事务生命周期 |
| A2 | label 语义 | begin 预占；提交批次为 Expect 表头（原始字节）+ `Expect(labels[db,label]==txn)` + `Expect(txns[txn]==PREPARE)`，再 Put 表头、`Put(txn=VISIBLE)` 和调用方 extras。附加条件失败返回 `PreconditionFailed`，不进表头重试。v3 删除 `Expect(label 不存在)` |
| A3 | VARCHAR(n) 计长 | 按 utf8mb4 **字符**计长（最多 4n 字节）；检查函数放新建的 `ferrolap-types`（阶段 0，不依赖 DataFusion），供 sql / storage / load 共用 |
| A4 | `Timeout` / `Cancelled` | 新增这两个 `ErrorKind`。Timeout → 3024 / HY000（`ER_QUERY_TIMEOUT`），Cancelled → 1317 / 70100（`ER_QUERY_INTERRUPTED`）；核对前按此写入 §3.2 |
| A5 | 远端与本机 v3 分叉 | 以本机 v3 为底，合入 `txn_timeout`、`stream_load_max_timeout`，以及“宽限期必须大于超时上限 + 5min，否则拒绝启动” |
| P-a | Stream Load 超时 | 上限 30m，默认 10m；请求头超过上限则截到 30m 并返回警告。更长必须同时调大 `orphan_grace_period`；阶段 1 长导入 / Routine Load 再评估 |
| P-b | 导入与维护内存初始值 | 导入三层 + 维护单独预算（r3.4，项目经理已同意），r3.5 补上 Routine Load 归属：单次默认 `load_memory_quota=512MB`（请求头可覆盖），单次上限 `load_memory_limit=10%`，用户导入合计 `load_memory_global_limit=30%`（含阶段 1 的 Routine Load，不含维护），维护 `maintenance_memory_limit=15%`，导入+维护硬顶 `non_query_memory_limit=40%`。30% 内部同步导入优先，Routine Load 只用余量。让路顺序：维护 → Routine Load → 同步导入。M6 实测后调整 |
| NDV | 基数估计草图 | 已决策（架构师转达项目经理拍板，r3.5）：`ferrolap-stats` 用官方 `datasketches` 0.6.0（Apache-2.0，可合并 HLL，`lg_k=12`），`storage-api` 只存不透明字节，禁止 cxx 绑定和未白名单的 HLL crate。文件级草图体积策略仍可在基准中降级，不改算法 |
| D2 / HSAP | 行存点查是否可选、排期与格式 | 已改为必做（项目经理转达 Wei 决定，r3.6）。排期与格式已决策（现行稿 r3.16；项目经理确认，含阶段 1 UPSERT/DELETE 必达；架构师详细结论已生效）：阶段 0 只定正式接口与测试替身，不交付生产行存；阶段 1 交付 HSAP v1（`ferrolap-storage-row`、Unique/PK、`point_lookup` 等值/IN、按 PK 的 UPSERT/DELETE、serving 缓存，对象存储为事实来源）；阶段 2 交付 HSAP v2 混存与列存 DelVector。格式为自研不可变 RowSegment + PkIndex，禁止本地 RocksDB/LSM 当系统事实来源。未实现 PK/UNIQUE 表写入必须报错，按 DEP-06 在 **M2** 做用户可见验收、**M4** 在列存路径回归，**不挂在 D2 上**（D2 不是里程碑）。详见 §3.7、§6.7、§10 |
| HSAP-1 | 主键表 / 主键索引 / 点查同阶段 | 三者同在阶段 1。没有主键就没有点查。列存 DelVector 仍在阶段 2，阶段 1 不提前、不复用其格式 |
| HSAP-2 | Hybrid 不是默认形态 | 系统默认仍是 `orientation=column` 的 Duplicate 列存。阶段 1 带 `PRIMARY KEY` 或 `UNIQUE KEY` 的表默认 `orientation=row`（也可显式指定）。`hybrid` 只在阶段 2 提供，必须显式声明，不得成为建表默认值 |
| HSAP-8 | UNIQUE KEY 映射（总体方案 Q13 / 产品经理 Q6） | 阶段 1 映射到同一套主键实现，不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。两种建表语法都接受；catalog 保留用户写下的 `keys_type`，存储共用 `ferrolap-storage-row`、主键索引、`point_lookup` 与按键 UPSERT / DELETE。`UNIQUE KEY (cols)` 的列即表的键。仅有 UNIQUE KEY、无 PRIMARY KEY 的表同样默认 `orientation=row`。二级 UNIQUE、一张表多个 UNIQUE 索引阶段 1 明确报错。不做 `REPLACE` / `REPLACE_IF_NOT_NULL`，只做全行 UPSERT |
| HSAP-9 | TableSummary / `max_files_per_table` / `ADMIN COMPACT` | `num_rows` 为该 Snapshot 可见行（同一主键最新一行，不含墓碑），PkIndex 条目不加进行数；`bytes` 与 `num_files` 计入可达的 ColumnSegment + RowSegment + PkIndex，Manifest 只计入 `num_manifests`。`max_files_per_table`（默认 10,000）按这个 `num_files`，S7 三次预检同样适用；`max_manifests` 单独限制且不得跨 kind 合并。阶段 1 起 `ADMIN COMPACT TABLE` 与 `POST /api/{db}/{table}/_compact` 覆盖行存（归并 RowSegment 并重写 PkIndex），列存 Duplicate 仍走 size-tiered，阶段 2 hybrid 分别维护两边；同一表已有 Compaction 在运行时不重复启动，不受 `storage.compaction.enabled` 限制 |
| HSAP-3 | 点查路径 | 必须进入执行计划，做成 PointLookup 算子（EXPLAIN、权限、语句快照、投影/残余谓词、以及以后的 Processor 迁移都需要它）。该算子执行时短路调用存储 `point_lookup`（`TableHandle` / `TableReader` 同一方法），不得再走 scan + filter，也不得从协议层绕过规划器直接调存储。带 join 或其他算子时，PointLookup 只是计划里的一个源算子。点查仍走现有 COM_QUERY，不新增协议路径。点查必须读到本会话已提交行（语句级已提交 Snapshot） |
| HSAP-4 | 行存事务与提交 | 行存必须共用现有 `Committer` + `TxnManager`，不另起事务栈。label、Expect、data_epoch、CommitExtras、冲突重试（epoch 未变才重试并重新绑定快照）规则完全相同。TRUNCATE 使 data_epoch +1，进行中的行存提交返回 Conflict，不得 rebase |
| HSAP-5 | 行存文件、Manifest 与 GC | 行存数据文件和主键索引文件必须进入同一 Snapshot 的可达集合。同一 Snapshot 下按 kind 分 Manifest（ColumnSegment / RowSegment / PkIndex），或 Snapshot 引用的兄弟 Manifest；TableHead 只能有一个当前 Snapshot 指针。GC 只能删除“所有保留快照都不可达”的文件，并继续遵守进行中事务和 UUIDv7 宽限期。行存 compaction 的新文件必须先进入新 Snapshot，旧文件才能回收 |
| HSAP-6 | 唯一索引根位置（元数据 §3.10.4） | **挂在 Snapshot 上，不挂在表头。** 索引根 = Snapshot 中 `ManifestKind::PkIndex` 的 Manifest 列表（base + delta）。`TableHead` 不加 `unique_index_root`，表状态保持 `{version, snapshot_path, data_epoch}`。新根随新 Snapshot 经表头 CAS 在同一 `write_batch` 发布 |
| HSAP-7 | 唯一索引文件格式（元数据 §3.10.4） | 自研不可变 `PkIndexV0`（`data/<uuidv7>.pkidx`），在树内 Apache-2.0 实现，见 §6.7.3。文件在对象存储、由存储层维护，不进 MetaStore，必须进入该 Snapshot 可达集合。禁止 RocksDB / 本地 LSM 当格式或事实来源，禁止 cxx 与非白名单许可证 |
| P-c | 导入中途 TRUNCATE | **提交失败**，返回 `Conflict`，不把行写回空表。用 `TableHead.data_epoch` 检测（§5.5）。需要数据时在 TRUNCATE 之后重新发起导入 |
| P-d | 2PC / `prepared_deadline`（A-10） | 放阶段 1（与 Stream Load 两阶段提交一致）。`prepared_deadline` = prepare 时刻 + 剩余 `txn_timeout`，且不超过从 begin 起算的 `stream_load_max_timeout`（30 分钟）；过期 PREPARED 由 `reap_expired` 回滚；启动宽限期仍须大于该上限 + 5 分钟。阶段 0 只保留可序列化的 `PendingCommit`，启动只清 PREPARE、保留尚未过期的 PREPARED 的接口语义 |
| S1–S12 | 导入层接口问题 | 见 §5.9；其中 S10 的 TRUNCATE 语义已按 P-c 修正 |
| O1–O10 | 与查询引擎的扫描接口 | 已冻结，见 §9.6（r3.1/r3.2） |

### 11.2 仍待决策

产品与排期决策已无待确认项。元数据 §3.10.4、`UNIQUE KEY` 映射（Q13）、TableSummary / `ADMIN COMPACT`、`prepared_deadline`（A-10）、Unique 冲突码（1062 / 23000）、点查的会话可见性，以及 DEP-06 里程碑映射（S0=M1 接口可测；未实现写入报错在 M2，不挂 D2）均已关闭。查询引擎相关接口见 §9.6，已冻结。行存实现级参数（RowSegment 页行数、PkIndex 初始块大小、serving 缓存容量）以 §6.7 的初始值为准，待基准验证，不阻塞格式与排期冻结。仍开放的实现细节见本文 §6.7（`storage-hsap-draft.md` 已被本文取代，不在仓库中）。

## 12. 与总体方案的不一致点

### 12.1 r2 §12 的 9 条与 N1–N3 在总体方案中的落实情况

| r2 条目 | v3 落点 | 结果 |
| --- | --- | --- |
| 1 Compaction 阶段 0 做最简版、默认关闭 | §2.2 非目标、§9 M4/M6、§10.1 Q12、§7.3 `[storage.compaction]` | 已落实 |
| 2 阶段 0 做元数据缓存 | §2.2、§5.6、§7.3 `[storage.cache]`、§10.1 | 已落实 |
| 3 `write_batch` 带 `Expect` | §3.2 catalog 职责、§5.5 | 已落实 |
| 4 §5.3 接口（`load_snapshot`、`#[async_trait]`、`plan`、`PendingCommit`/`CommitOp`） | §5.3 | 已落实（r3 又有新改动，见 12.2 第 3 条） |
| 5 `#<n>` 临时文件 | §5.4 | 已落实 |
| 6 GC 进行中事务保护 | §5.4 GC 条 | 已落实 |
| 7 §2.2 索引措辞 | §2.2 | 已落实 |
| 8 错误码 `Conflict` / `ResourceExhausted` | §3.4、§6.6 | 已落实 |
| 9 P1–P3 移入已决策 | §10.1 | 已落实 |
| N1 Manifest 合并默认开启 | §5.4、§7.3 `manifest_merge = true`、§9 M4 | 已落实 |
| N2 `#<n>` 后缀 | §5.4、§10.1 | 已落实 |
| N3 只承诺 Linux / macOS 掉电持久 | §5.4、§8.3、§10.1 | 已落实 |

小偏差（不需要改 v3 正文）：v3 §5 开头和 §11 引用的是“存储设计 r2”，下次修订改为 r3；v3 M4 验收“连续 1 万次单行 INSERT”在数据 Compaction 关闭时正好落在 `max_files_per_table = 10,000` 的边界上（每次单行 INSERT 只产生 1 个文件，第 10,000 次仍能通过），测试时注意不要超过 10,000 次。

### 12.2 仍需总体方案修改的条目

当前总体方案已是草案 v5（正文目前仍引存储设计 r3.15，章节号与 r3.16 相同）。本文已是 r3.16。下表早期按 v3 列出；第 9 条已关闭。其余条目若 v5 已吸收，以 v5 正文为准，不必倒退。

| # | v3 现状 | 本设计（r3） | 建议 v3 怎么改 |
| --- | --- | --- | --- |
| 1 | 较早本机 v3 与远端 PR 分支 `686a6c9f` 曾分叉：远端仍是 v2 内容（`.tmp-` 前缀、无 Compaction），但新增了 `txn_timeout`、`stream_load_max_timeout` 和启动检查 | 本文 §5.8 已吸收远端两项超时与启动检查 | 总体方案草案 v5 已基于 main 合入这些项，不必再按 v3 回写 |
| 2 | §5.4 第 4 步 `Expect(label 不存在), Put(label → txn), Put(txn = Visible)`；第 5 步“label 已存在则返回 Label Already Exists” | label 在 begin 预占；提交时 `Expect(labels[db,label] == txn)` + `Expect(txns[txn] == PREPARE)`，`Put(txns[txn] = VISIBLE)`；附加条件失败返回 `PreconditionFailed`，不重试 | 第 4 步改为“表头 Expect/Put + `TxnManager` 生成的 txn/label 条件与写入 + 调用方附加条件与写入（如 Kafka offset）”；第 5 步区分表头冲突（重试）与附加条件失败（不重试） |
| 3 | §5.3：`writer` 同步、无 `WriteOptions`；`PendingCommit` 含 `label`；`Append { manifest }` 单个；`commit(table, pending) -> CommittedVersion` | §3.4：`async writer(txn, WriteOptions)`；`PendingCommit` 去 `label`、加 `expected_schema_version` 与 `stats`；`Append { manifests: Vec<_> }`；`commit(table, pending, CommitExtras) -> CommitOutcome` | 以本文 §3.4 替换 §5.3 对应代码 |
| 4 | §5.5 / §9 M3 只写“事务记录”“启动时清理未完成事务”，没有 `TxnManager` 定义，状态只有 Visible / Aborted / “进行中” | §3.6.3 `TxnManager` trait；状态 `PREPARE / PREPARED / VISIBLE / ABORTED`；启动时只清 `PREPARE` | §5.5 增加 `TxnManager` 一段（归属已定 A1：`ferrolap-catalog`）；M3 交付物写明“TxnManager 与事务超时回收” |
| 5 | §3.4 `ErrorKind` 无超时 / 取消类 | 已定新增 `Timeout`、`Cancelled` 及 MySQL 映射（A4，§3.2） | 写入 v3 §3.4 与 §6.6 |
| 6 | §7.3 缺少导入内存、事务超时、GC 时钟余量等配置 | §5.8、§6.2、§3.6.2、§6.5 | `[storage]` 增加 `txn_timeout = "30m"`、`load_memory_quota = "512MB"`、`load_memory_limit = "10%"`（单次）、`load_memory_global_limit = "30%"`（仅用户导入）、`maintenance_memory_limit = "15%"`、`non_query_memory_limit = "40%"`、`gc_clock_skew_margin = "5m"`、`meta_batch_max_ops = 1024`；`[http]` 增加 `stream_load_max_timeout = "30m"`；`[storage.compaction]` 增加 `max_merge_count = 16` |
| 7 | §10.2 P10、P11 仍为待决策 | 已给结论（§11.1） | 移入 §10.1：P10 按事务种类取超时 + 上限 + 启动检查；P11 登记 |
| 8 | §5.4 GC 条只说“创建时间” | 创建时间 = UUIDv7 文件名时间戳（本地时钟）+ 5min 余量；`PREPARED` 按引用保护 | GC 条补一句时钟来源；`PREPARED` 的保护方式在 2PC 立项时再写入 |
| 9 | 较早总体方案引用存储设计 r2 / 后来的 r3.8；主键表曾按后续列存 Delete+Insert+DelVector 叙述 | r3.11：HSAP 必做；阶段 0 只定接口与测试替身；阶段 1 行存 + Unique/PK（Q13 映射到同一套实现）+ 点查 + UPSERT/DELETE；阶段 2 混存与列存 DelVector；`FormatKind` 更名为 `EngineKind`（§3.7、§6.7、§10） | 总体方案草案 v5 已改引 r3.12，主键表 / 点查章节请与本文保持一致 |

## 13. 参考资料

**项目内**
- 总体方案草案 v5：`docs/design/phase1-standalone-mvp.md`（修订时读取的工作副本 SHA-256 `04022876…e37d`）；较早引用的 v3 为 SHA-256 `a8fbd2ec…8de31`，r2 依据的 v2 为 SHA-256 `ff109537…f1fb461`
- 远端 PR 分支该文件最新提交：https://github.com/ferrolap/ferrolap/commit/686a6c9f00ff58d4143d4116f2abf9a9acafacb2
- 导入设计草案 r0：`docs/design/data-ingestion.md`（SHA-256 `63dbbc5b…0aa2`）
- 架构决策：`docs/architecture/architecture-decisions.md`（原文档 @ `0aab9c19b7727b7ef1cd49420be85f104faa0aae`）
- PR #1：https://github.com/ferrolap/ferrolap/pull/1

**源码核实（2026-11-13，crates.io 下载）**
- object_store 0.13.2 `src/local.rs`（`put_opts`、`new_staged_upload`、`LocalUpload::complete`、`is_valid_file_path`、测试 `list_hides_incomplete_uploads`）；`src/aws/precondition.rs`（`S3ConditionalPut` 默认 `ETagMatch`）；`src/client/retry.rs`（`RetryConfig` 默认值）：https://github.com/apache/arrow-rs-object-store
- datafusion-datasource-parquet 55.2.0 `src/reader.rs`（`CachedParquetFileReaderFactory`）、`src/source.rs`（默认 `DefaultParquetFileReaderFactory`）、`src/file_format.rs`；datafusion-execution 55.2.0 `src/cache/cache_manager.rs`（`DEFAULT_METADATA_CACHE_LIMIT`）；datafusion-common 55.2.0 `src/config.rs`（`enable_page_index`、`pushdown_filters`、`bloom_filter_on_read`、`metadata_size_hint`）：https://github.com/apache/datafusion
- parquet ≥59.2.0，workspace 钉 59.3.3（API 于 59.2.0 核实：`WriterProperties` 各 setter、`ParquetObjectWriter`、`ParquetObjectReader`、`RowSelection`）：https://github.com/apache/arrow-rs
- roaring 0.12.0：https://github.com/RoaringBitmap/roaring-rs

**设计参考**
- Apache Iceberg 表规范：https://iceberg.apache.org/spec/
- UUIDv7 时间戳布局：RFC 9562 §5.7 https://www.rfc-editor.org/rfc/rfc9562#section-5.7
- redb（单写事务、`Durability`）：https://github.com/cberner/redb
- Amazon S3：强一致性 https://aws.amazon.com/s3/consistency/ ；条件写 https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html ；限制 https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html ；性能 https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html
