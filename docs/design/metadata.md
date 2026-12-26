# Ferrolap 分布式与元数据详细设计

> **状态**：草案 **r2.13**（Draft），供项目经理 / Wei / 架构师 / 查询引擎工程师 / 存储引擎工程师 / 数据接入工程师评审
> **日期**：2026-12-11（r2.13，UTC+8）；2026-11-27（r2.11–r2.12，UTC+8）；2026-11-21（r2.9–r2.10，UTC+8）；2026-11-20（r2.6–r2.8）；r2.5 及以前为 2026-11-13
> **许可证**：Apache-2.0
> **作者角色**：分布式与元数据（元数据 owner）
> **本版依据**：
> - 仓库 `main` @ **`4a2d2bb`**（PR [#1](https://github.com/ferrolap/ferrolap/pull/1) 已合并）上的当时文本：`docs/architecture/architecture-decisions.md`（下称“架构决策文档”）、`docs/design/phase1-standalone-mvp.md` v2
> - MVP 总体设计（草案 **v5**，下称“MVP v5”）：`docs/design/phase1-standalone-mvp.md`。正文部分章节号仍沿用 v3 起已稳定的编号
> - 《存储层详细设计》草案 **r3.16**：`docs/design/storage-layer.md`。本版回写 PR #65 的 C1（`BUCKET_SCHEME_V1`，见 S13 / QE-2）。正文中未改动章节的出处仍可能写作「存储 r3.15 §x」，章节号与 r3.16 相同
> - 架构师对 r2.1 的评审（`docs/design/reviews/distributed-metadata-design-review.md`）及对 r2.3 的书面复审（`docs/design/reviews/distributed-metadata-design-review-r2.3.md`）：第 1 项（基线与 HSAP）已在 r2.3 写入；第 2、3 项（`data_epoch` 冲突、MD12 宽限期公式）已在 r2.4 改正，本版按复审用语写清并改引存储 r3.15
> - 术语表（`docs/glossary.md`，下称“术语表”）
> - PR #6 代码骨架定稿（2026-11-14）与架构师决策 A（2026-11-20，决策记录 `docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`）：`on_committed` 改收 `CommittedVersion`；MetaStore 值（`TableHead`、`x/txn/`、`x/lbl/`）编码为 `format_version = 1` 的紧凑 JSON（§1.9、§3.6、§7.2，r2.6）。仓库已迁至 [ferrolap/ferrolap](https://github.com/ferrolap/ferrolap)，旧地址由项目经理在文档 PR 中统一修改
> - 《数据接入详细设计》草案（`docs/design/data-ingestion.md`，下称“接入草案”）第 3、4、10、11、16 节
> - 项目经理 2026-11-13 对本文 r1 决策项的答复（§10）
> - 项目经理 2026-11-13 转达的 HSAP 排期及同日对 §3.10.4 的拍板（MD18 / §3.10）：表级 `keys_type` / `primary_key` / `orientation` / `clustering_key` 在 M1 的内存 catalog 中可读写，M3 使用 redb 验收重启后可读回；阶段 1 交付生产 Unique/PK 表（默认行存点查）及按 PK 的 UPSERT / UPDATE / DELETE；Unique 冲突在同一 `write_batch` 线性化，错误码 `1062` / `23000`；索引根挂在 Snapshot 上，不进 MetaStore、不加表头指针；点查提交后 read-your-writes，默认仍为快照隔离；`hybrid` 为阶段 2 必达且须显式声明；TxnManager 仍在 `ferrolap-catalog`
> - 存储 r3.12 写入的 UNIQUE KEY 映射（总体方案 Q13 / HSAP-8，本文 MD19）：阶段 1 的 `UNIQUE KEY` 与 `PRIMARY KEY` 共用同一套主键实现，catalog 原样保留 `keys_type`
>
> 本文不含实现代码，只给 trait / 接口签名草案。依赖版本与源码事实均于 2026-11-13 在 crates.io 与 crate 源码中核实。标“建议”的是判断；标“初始值，待验证”的数字不是实测结果；标“待定”的是尚无依据、需要压测或评审确定的事项。文中没有任何自测性能数据。

## 修订记录

| 版本 | 时间（UTC+8） | 主要变更 |
| --- | --- | --- |
| r1 | 2026-11-13 约 20:55 | 初稿。依据 PR #1 head `3cc2ba7`（MVP v2）与存储层草案 r1；提出决策项 MD1~MD17、对齐清单 QE-1~QE-12、S1~S17 |
| **r2** | 2026-11-13 21:15 | 1. 按项目经理答复把 MD1~MD17 全部改为“已决”并写明结论（§10），据此改写 §3.9 GC 参数、§9 里程碑、§0.1 方向 F1<br>2. 基线换为 main `4a2d2bb` + MVP v3 + 存储 r2 + 术语表；角色改为**元数据节点 / 计算节点**，“warehouse”改为**计算组**，分布单元改为 **bucket**，自有 gRPC 服务不再叫 `MetaService`，“组提交”改为“服务端攒批”<br>3. `MetaStore` 改为 MVP v3 / 存储 r2 §3.6 的形式：`get` / `list` / `next_id` + 带 `Expect` 前置条件的 `write_batch`；删去 r1 的 `txn` / `compare_and_swap` / `request_id` 去重表（§1.3、§1.4）<br>4. 删除所有基于存储 r1 / opendal 的表述（`TabletManifest`、Rowset 目录、`TableHeadStore` 等）；§7 按存储 r2 的 `TableHead`、`PendingCommit`、`CommitOp`、`Committer`、`ScanPlan` 重写；S1~S17 逐项标注“已对齐（存储 r2 §x）/ 仍开放”（§7.6）<br>5. 回答数据接入工程师 M1~M7：新增**大小上限**（§1.7）、**完整键空间表**（§1.8）与值格式归属（§1.9）、**TxnManager 归属与接口**（§3.6）、TxnId 保证（§3.6.5）、label 过期清理（§3.7）、DROP 级联清理（§3.8）、日志项上限依据（§2.9）<br>6. 新增分区级冲突检测方案（§3.4，MD7 的细节，待与存储共同确认）<br>7. QE-1~QE-12 已与查询引擎工程师对齐并写入 §6.7 / §11.1（含 QE-3 / QE-5 / QE-8 / QE-11 / QE-12 的补充） |
| **r2.1** | 2026-11-13 21:20 | 1. 基线换成存储设计（指定 r3.1；路径上当前为 r3.3），接口向存储 r3.3 §3.4 / §3.6.3 / §5.5 / §5.7 / §5.8 对齐<br>2. TxnManager 归属已确认：放在 `ferrolap-catalog`，由元数据工程师负责（架构师确认，项目经理已拍板，存储 r3.3 §11.1 A1）；导入是 label 语义的需求方<br>3. `commit_ops` 更名为 `commit_extras`，返回 `CommitExtras`；提交批次必须同时包含 `Expect(x/lbl/{db}/{label} == txn)`（若有 label）和 `Expect(x/txn/{id} == PREPARE 原始字节)`，再 `Put(txn = VISIBLE)`（初稿漏了 label 这项 Expect，已补）<br>4. 补齐 `on_committed`、`oldest_active_start`（`min_running_start_ms` 为别名，对外以存储的名为准）、`prepared_manifests`、`reap_expired`；保留 `get` / `by_label` / `classify_conflict` 给接入；`oldest_active_start` 只统计 PREPARE，PREPARED（2PC）经 `prepared_manifests` 按引用保护<br>5. 状态名统一为 PREPARE / PREPARED / VISIBLE / ABORTED<br>6. `max_batch_ops` 改为 **1024**，与存储 `meta_batch_max_ops` 对齐；`max_batch_bytes` 仍为 1 MiB<br>7. 无 label 的事务（INSERT、维护任务）终态保留 1 小时；有 label 的仍为 3 天<br>8. 按存储 r3.3 重盘 S 项：S2（含 `data_epoch`）、S5、S17、S18 等改为已对齐；MD7 分区冲突细节与 MetaStore 值编码（MD5 protobuf vs 存储 §3.6.2 serde_json）仍开放（§7.6） |
| **r2.2** | 2026-11-13 23:20 | 1. 按项目经理已定的 HSAP 排期新增 §3.10、F10、MD18<br>2. `TableMeta` 包含 `primary_key`、`orientation`、`clustering_key`，M1 内存可读写，M3 使用 redb 验收重启后可读回；阶段 0 对外仍只提供 Duplicate + `orientation=column` 的可写可查表，其余组合的字段照常写入 catalog，但表数据写入/查询返回 Unsupported<br>3. 阶段 1 交付生产 Unique/PK 表；Unique 冲突的线性化点是与表头同一 `write_batch`；唯一索引文件放对象存储，不进 MetaStore<br>4. 行存与列存共用同一套 `TableHead` / `data_epoch` / 快照事务，同一 `Committer` 提交；TxnManager 仍在 `ferrolap-catalog`<br>5. 里程碑：D0–D2（阶段 0）交付字段读写、M3 重启读回验收与 Unsupported 行为；新增 D8（阶段 1）交付生产 Unique/PK、catalog 批次内 Unique 冲突检测与行存/列存共用表头事务；按 bucket 单写者是阶段 1 可选优化、正确性不依赖它（可与 D4 路由一起做）；原 D7 改为只覆盖阶段 2 的 DELETE/UPDATE 冲突规则，不再写「阶段 2 主键表按 bucket 单写者」<br>6. 超时表述与接入确认对齐：默认 10 分钟、上限 30 分钟；3 天只是 label 保留期<br>7. 补 §7.7 存储交界面；统一 TableHead 为 `{version, snapshot_path, data_epoch}`；`max_batch_ops = 1024`；提交协议改用 `commit_extras` |
| **r2.3** | 2026-11-13 23:26 | 1. 按项目经理对原 §3.10.4 的拍板：Hybrid 不是 Unique/PK 默认形态，阶段 1 按行存点查交付，行列混存为阶段 2 必达且须显式声明；阶段 1 同时交付按 PK 的 UPSERT / UPDATE / DELETE（改 D8 验收与 D7 范围）；点查必须读到本会话已提交的行（提交后 read-your-writes），默认仍为 SI；Unique/PK 冲突用 `1062` / `23000`，TRUNCATE 等通用 Conflict 仍用 `1105` / `HY000`<br>2. 按存储 r3.10（HSAP-6 / HSAP-7）：索引根挂在 Snapshot（`ManifestKind::PkIndex`），`TableHead` 保持 `{version, snapshot_path, data_epoch}`，不加 `unique_index_root`；格式为自研不可变 `PkIndexV0`，元数据不另造一份<br>3. 按存储 r3.10 / 总体方案 Q13（MD19）：`UNIQUE KEY` 映射到同一套主键实现；catalog 保留用户写下的 `keys_type`；阶段 1 不支持二级 UNIQUE 或一张表多个 UNIQUE 索引，DDL 明确报错<br>4. 存储引用由 r3.3 改为 r3.10；预定入库路径记为 `docs/design/metadata.md`，不单独开 docs PR |
| **r2.4** | 2026-11-13 23:30 | 1. 按架构师对 r2.1 的必须修改（项目经理要求改完再送复审）：§3.3 冲突矩阵 APPEND×OVERWRITE 改为进行中事务在 `data_epoch` 变化时返回 Conflict、不得 rebase；MD12 / §3.9 废弃「有效宽限期 = max(配置, 2×最长超时)」，只保留启动检查 `orphan_grace_period > 超时上限 + 5 分钟`，否则拒绝启动<br>2. 基线说明与第 1 项必须修改对齐：总体方案草案 v5、存储 r3.10（现行文件为 r3.11）<br>3. 按存储 r3.11 A-10 / P-d：`prepared_deadline` = prepare 时刻 + 剩余 `txn_timeout`，且不超过从 begin 起算的 `stream_load_max_timeout`（30 分钟）；`reap_expired` 同时回滚过期的 PREPARED |
| **r2.5** | 2026-11-13 23:31 | 1. 对照架构师对 r2.3 的书面复审（`docs/design/reviews/distributed-metadata-design-review-r2.3.md`）：第 2、第 3 项必须修改已在 r2.4 写入（APPEND×OVERWRITE 在 `data_epoch` 变化时 Conflict、不得 rebase；MD12 以启动检查为唯一公式）。本版按评审用语把注 1 中「TRUNCATE 之前就开始的事务」与「已提交之后的新追加」再分开写清<br>2. 按项目经理要求，正文存储引用由 r3.10 改为当时的现行 **r3.11**；正文中仍写「MVP v3」的章节引用改为 **MVP v5**（章节号自 v3 起稳定）。修订记录中的历史表述不改 |
| **r2.6** | 2026-11-20 | 1. 按 PR #6 骨架：`TxnManager::on_committed` 的参数改为 `CommittedVersion { table, version, snapshot_path }`；`Version` 放在 `ferrolap-common`；`CommittedVersion` 定义在 `ferrolap-catalog`（`txn.rs`），`impl From<&CommitResult> for CommittedVersion` 在 `ferrolap-storage-api`（`commit.rs`）（架构师已定）；`CommitExtras` 定义在 `ferrolap-catalog`，由 `ferrolap-storage-api` 再导出（§3.6.3）<br>2. 按架构师决策 A：MetaStore 值（`TableHead`、`x/txn/`、`x/lbl/`）改为 `format_version: u32 = 1` 首字段、固定字段顺序、无可选字段的 serde_json 紧凑编码，未知版本明确报错；取代原 MD5 的「1 字节版本 + prost」（§1.9、MD5）；S19 改为已决（§7.6、§11.2）；时间戳键名为 `start_ms`；`TxnRecord.ext` 编码为标准带填充 base64 字符串，非规范填充或非零尾位一律拒绝<br>3. §3.6.2 `TxnRecord` 去掉 `Option`：`label` / `reason` 无值为空串，`finish_ms` 无值为 0；确认状态 PREPARE / PREPARED / VISIBLE / ABORTED、`owner {node_id, incarnation}`、`kind` 含 `Internal`、`committed: Vec<(TableId, Version)>`；按架构师已定与代码对齐：`TxnKind` 补 `Upsert` / `Delete` / `RowCompaction`，`owner` 的 `node_id` / `incarnation` 为 `u64`<br>4. 本版正文中的存储引用统一改为现行 **r3.13**（r2.5 及以前的修订记录保持原样；MD19 等历史归因仍写 r3.12）；随 PR #7（`docs/decision-a-metadata-r2.6-storage-r3.13`）引入，决策记录见 `docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md` |
| **r2.7** | 2026-11-20 | 以 main 上合入的 r2.6 为底稿，回写架构师 M1 待决项 1 的结论（架构师《M1 核心抽象实施拆分》（2026-11-20）的「待决项结论」及「待决项 1 补充」）：<br>1. §3.1 `CREATE TABLE`：新增 `CatalogStore::allocate_table_id` / `create_table` 签名、整体顺序（`allocate_table_id` → 填 `TableMeta` → `TableFormat::create` → `initial_head_extras` → `check_create_age` → `CatalogStore::create_table`）、批次顺序（第 0 项 `Expect(c/db/{db})`）、head 校验与错误映射<br>2. §3.1 / §3.6.5：`TableId` 与 `TxnId` 同样单调递增、永不复用，失败的 id 作废；它是存储「无主表前缀」GC 的前提。写明 redb 必须用 `Durability::Immediate` 提交 `id/*`<br>3. §3.1 建表与「无主表前缀」GC 的竞态：GC 先写 `g/orphan/{id}` 墓碑再删前缀，`create_table` 批次加 `Expect(g/orphan/{id} = None)`，DDL 层调用 storage-api 的 `check_create_age` 做超龄快速失败检查；失败返回 `Conflict { retryable: true }`，DDL 层换新 id 重试；§1.8 新增 `g/orphan/`、预留 `g/orphandb/`；`MemMetaStore` 只能配 memory 对象存储<br>4. §3.8 DROP DATABASE 第一批加对称的 `Expect(c/db/{db} == Normal 原始字节)`<br>5. §3.6.3 删除 `min_running_start_ms` 别名，只保留 `oldest_active_start`<br>6. `TableMeta` 的分区 / 分桶方案随 M2 的 DDL 加入（M3 持久化之前）<br>7. §1.10 明确包括 M3 redb 在内的各 MetaStore 实现都必须满足的五项语义 |
| **r2.8** | 2026-11-20 | 按架构师决定：补充 `TableMeta.db_id` 与建表路径规则（§1.8、§3.1；路径规则见存储 §3.4）；事务查询改用 `TxnInfo`，明确 label 重复错误映射，`prepare` 签名冻结推迟到阶段 1（§3.6.3）。 |
| **r2.9** | 2026-11-21 | 回写架构师结论 Q-T14：空库可直接删除，非空库无 `FORCE` 时拒绝，带 `FORCE` 仍按可续做的多批次流程级联删除（§3.8）；M2 不引入 `ORDER BY` 排序键语法（§3.10.1）。 |
| **r2.10** | 2026-11-21（UTC+8） | 落实 r2.9 的无 `FORCE` 空库删除与并发建表不变量。CREATE TABLE 同批 `Put` 更新后的 `c/db`（`table_epoch + 1`，`state` 仍为 `Normal`），使删库第一批的 `Expect(c/db)` 与并发建表冲突（§3.1、§3.8）。不新增键空间。 |
| **r2.11** | 2026-11-27（UTC+8） | 按架构师 2026-11-27 裁定（`docs/design/decisions/2026-11-27-m3-leases-and-watch.md`）逐句修正过时措辞：§1.1、§1.2、§1.3 注释、§1.5、§1.10 第 4 款与 §7.1 的 MetaStore 行不再把租约、watch、`PutLeased`、`get_many` 写成「阶段 1 追加」，改为 M3 单机 redb 提供进程内语义；产品用法仍按 D4 / 阶段 1。不改语义，不新增键空间。 |
| **r2.12** | 2026-11-27（UTC+8） | 回写架构师对 PR #65 的 C1 定案（`docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`）：S13 / QE-2 将分桶哈希冻结为 `BUCKET_SCHEME_V1`；写入跨类型强制转换与 colocate 的类型族规则（以 15:40 北京时间更正为准）。存储基线改为 r3.16。Q-T13 仍开放。 |
| **r2.13** | 2026-12-11（UTC+8） | 回写 #103：`OutcomeUnknown` 的判定分阶段。阶段 0 Committer 只认识表头，结果不明时回读 `t/head` 判定（存储 r3.29 §5.5）；重读 `x/txn/{id}` 保留为事务层与集群形态的规则。改动位置：§1.4 G9 补一句；§3.6.4「结果未知」改写、「Committer 只认识表头」补一句；§8.3 表第三行与 §8.5「表提交」行补阶段 0 说明。不新增键空间、配置键或错误码，不改 `MetaStore` 接口。 |

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**： 单机 `MetaStore`（redb）的租约与 watch 已在 M3 交付。阶段 1 的 `ferrolap-meta-raft` 已落地：S1-C1 #193（`NodeRegistry` 与脚手架）、S1-C2 #225（openraft 与 tonic gRPC 元数据集群）、S1-C3 #238（动态成员变更与集群状态导出）；S1-E3 #247 在 `ferrolap-server` 内新增内部 `cluster` 模块装配 Raft 元数据集群。S1-C4（Raft 指标接入与 `MetaClient::watch` 切主自动续订）已合入 #275（`a030d86`），main 上已合入，尚未发布；后续跟进见 #277。用户可见的 `cluster` 配置段尚未新增。Issue #110（2PC）暂缓。下文正文保留本文各版的原有表述。

---

## 目录

0. [方向与术语](#0-方向与术语)
1. [MetaStore：统一的元数据 KV 抽象](#1-metastore统一的元数据-kv-抽象)
2. [基于 openraft 的元数据服务](#2-基于-openraft-的元数据服务)
3. [目录、事务与 TxnManager](#3-目录事务与-txnmanager)（含 [§3.10 HSAP 与 Unique/PK 表（已决 MD18 / MD19）](#310-hsap-与-uniquepk-表已决-md18--md19)）
4. [节点角色与计算节点管理](#4-节点角色与计算节点管理)
5. [数据分布与分桶](#5-数据分布与分桶)
6. [分布式查询调度与 Shuffle 接口](#6-分布式查询调度与-shuffle-接口)
7. [与存储层的接口](#7-与存储层的接口)
8. [故障恢复](#8-故障恢复)
9. [里程碑拆分](#9-里程碑拆分)
10. [决策记录（已决）](#10-决策记录已决)
11. [对齐清单汇总](#11-对齐清单汇总)
12. [参考资料](#12-参考资料)

---

## 0. 方向与术语

### 0.1 已定方向（本文必须遵守）

| # | 方向 | 出处 | 本文落点 |
| --- | --- | --- | --- |
| F1 | 存储对象存储优先；**分布式阶段直接采用共享数据（shared-data），多节点部署必须配置对象存储**，“多副本”只指元数据副本 | 架构决策文档决策 3；项目经理答复 MD1 | 计算节点无状态（§4）；不做数据副本放置、迁移、修复（§5.1） |
| F2 | 元数据层次 Snapshot → Manifest → Segment；**提交点是 MetaStore 中以 `Expect` 前置条件更新表头** | MVP v5 §5.2、§5.4；存储 r3.15 §5.5 | §3、§7 |
| F3 | MVP 单机用 redb 存少量可变状态（catalog、表头、ID、label、事务记录） | MVP v5 §5.5 | §1.5 |
| F4 | 分布式共识用 openraft，阶段 1 起；版本 0.10.x | 架构决策文档决策 4；术语表“元数据节点”；MD3 | §2 |
| F5 | 不依赖其他数据库项目的元数据服务 crate；不参考 Elastic-2.0 许可的代码 | 架构决策 决策 4 | KV / Txn / Watch / TTL 语义自行实现 |
| F6 | 三层隔离：调度组（阶段 1；MVP 只有 `default` / `background`）、资源组（阶段 3）、计算组（阶段 3） | 术语表 | §4.5 |
| F7 | 存储访问库 object_store 0.13 | 存储 r3.15 §4 | 本文不直接依赖对象存储库，只经存储层接口 |
| F8 | 跨节点 Exchange 用 Arrow Flight（阶段 1） | 架构决策文档路线图 | §6 只定义调度与 Shuffle 的边界接口 |
| F9 | **分布式在阶段 1 交付；D3（openraft 元数据服务）可在 MVP 后期提前开工；不追加人力** | 项目经理答复 MD16 | §9 |
| F10 | **HSAP（含行存点查）必须做。** `keys_type` / `primary_key` / `orientation` / `clustering_key` 在 M1 内存可读写，M3 使用 redb 验收重启后可读回。阶段 1 按行存点查交付生产 Unique/PK 表（默认 `orientation=row`），并交付按 PK 的 UPSERT / UPDATE / DELETE；Unique 冲突在同一 `write_batch` 检测，错误码 `1062` / `23000`。索引根挂在 Snapshot 上，`TableHead` 不加索引指针。点查提交后 read-your-writes，默认仍为 SI。`hybrid` 为阶段 2 必达且须显式声明。`UNIQUE KEY` 与 `PRIMARY KEY` 共用同一套主键实现，catalog 保留 `keys_type`。TxnManager 仍在 `ferrolap-catalog` | 项目经理 2026-11-13 排期与拍板（MD18）；存储 r3.15 / Q13（MD19） | §3.1、§3.10、§7.7、§9 D8 |

### 0.2 术语（以术语表为准）

| 术语 | 本文用法 |
| --- | --- |
| **元数据节点（Metadata Node）** | 负责协议接入、解析、优化、调度、提交和元数据；阶段 1 起其中 3 或 5 个运行 openraft 元数据服务（voter），其余可作 learner |
| **计算节点（Compute Node）** | 执行查询片段、写数据文件、持有本地缓存的无状态节点（对照 BE / CN 只出现在对比列） |
| **MetaStore** | 元数据 KV 抽象：`get` / `list` / `next_id` + 带 `Expect` 前置条件的 `write_batch`（术语表；MVP v5 §5.5）。CAS 就是批次中的 `Expect`。本文**不用** “MetaService” 指代自有组件 |
| **表头（table head）** | 每张表在 MetaStore 中唯一的高频可变值 `TableHead`（三个状态字段 `{version, snapshot_path, data_epoch}` 加编码版本 `format_version`，共 4 个字段；存储 r3.15 §3.3；S2 已对齐） |
| **Snapshot / Manifest / Segment** | 存储 r3.15 §2.1：Snapshot 是某版本的清单根（含全部 Manifest 引用）；Manifest 是一次提交新增的数据文件清单与统计；Segment 是数据文件。文件清单一层称 Manifest，不称 Segment |
| **bucket（分桶）** | 分布单元；每个 Segment 只属于一个 bucket（`DataFileEntry.bucket_id`）。“Tablet” 只作内部逻辑视图 =“某个 bucket 在当前 Snapshot 中的全部 Segment”，不对用户暴露；不使用 “Shard” 作产品术语 |
| **调度组 / 资源组 / 计算组** | Scheduling Group / Resource Group / Compute Group（术语表）。不使用 “warehouse”“Workload Group” |
| **服务端攒批** | 服务端把多个小写入合并成一次提交（术语表），不称“组提交 / Group Commit” |
| **DelVector** | 删除向量的显示名；代码字段仍为 `deletion_vector`（存储 r3.15 §5.3） |
| **Revision** | MetaStore 全局单调递增的写序号；每个成功的写批次一个 |
| **TxnManager** | 事务与 label 的管理组件，**归 `ferrolap-catalog`，由元数据工程师负责**（已确认，§3.6）。行存维护事务同样走它（§3.10.3） |
| **阶段 / 里程碑** | “阶段 0~4”指架构决策文档路线图；“M0~M9”指 MVP 里程碑；本文里程碑记为 **D0~D8**（§9；D8 为阶段 1 的生产 Unique/PK、按 PK 的 DML 与 HSAP 提交点；D7 为阶段 2 的混存与可选可串行化） |

### 0.3 总体结构

```text
                 ┌──────────── 客户端（MySQL 协议 / HTTP Stream Load）────────────┐
                 ▼                                                              ▼
   ┌───────────────────────────────────┐          ┌───────────────────────────────────┐
   │ 元数据节点（voter）                 │   ...    │ 元数据节点（learner / 非 raft 成员） │
   │ 协议 / 解析 / 优化 / 调度 / 提交     │          │ 协议 / 解析 / 优化 / 调度 / 提交     │
   │ openraft 元数据服务（3 或 5 voter）  │◄────────►│ MetaClient（catalog 缓存 + watch）   │
   │ TxnManager / 元数据后台任务          │  Raft    │                                   │
   └──────┬────────────────────────────┘          └──────────────┬────────────────────┘
          │ 片段下发 / Exchange（Arrow Flight，阶段 1）              │
          ▼                                                       ▼
   ┌──────────── 计算组 default ─────────────┐   ┌── 计算组 B（阶段 3）──┐
   │ 计算节点  计算节点  计算节点 ...           │   │ 计算节点 ...          │
   │ 执行片段 / 写 Segment / 本地缓存           │   │                      │
   └────────────────┬────────────────────────┘   └──────────┬───────────┘
                    │ 只读写不可变对象（object_store）          │
                    ▼                                         ▼
          ┌───────────────────────────────────────────────────────────┐
          │ 对象存储：Snapshot / Manifest / Segment（不可变）            │
          └───────────────────────────────────────────────────────────┘
   MetaStore 中的可变状态：catalog、表头、ID、label、事务记录、导入进度、节点租约
```

- 单机 MVP 是退化形态：一个进程同时是元数据节点和计算节点，MetaStore 用 redb，对象存储后端是本地文件系统。
- **计算节点不访问 MetaStore 的数据路径**：读路径只用元数据节点下发的快照引用（§6.3），写路径只把待提交结果交回元数据节点（§7.4）；计算节点只用 MetaStore 注册与续约（§4.3）。

---
## 1. MetaStore：统一的元数据 KV 抽象

### 1.1 设计目标

1. **一个 trait，两种实现，同一套语义**：单机 redb（MVP M3）与集群 openraft（阶段 1）对上层透明，换实现时上层代码不改（MVP v5 §1 原则 4）。
2. **只存少量可变状态**：catalog、表头、ID 分配器、label、事务记录、导入进度与去重记录、节点注册与租约、计算组 / 资源组配置。Snapshot、Manifest、Segment 都在对象存储。容量预期 MB 到百 MB 级，不随数据量增长。
3. **接口以 MVP v5 §5.5 / 存储 r3.15 §3.6 为准**：`get` / `list` / `next_id` + 一个带 `Expect` 前置条件的 `write_batch`。租约、watch、多键一致读已在 trait 中：内存实现与 M3 单机 redb 都提供进程内语义，通过同一套件（决策记录 2026-11-27）；节点注册、catalog 缓存、快照钉住等产品用法仍按 D4 / 阶段 1。之后只做**向后兼容的增加**，不改 MVP 已有签名。语义参考 etcd v3（`TxnRequest { condition, if_then, else_then }`、`WatchRequest`、值上的 `expire_at`，见其 `meta.proto`，只参考不依赖）。

### 1.2 数据模型

```text
key:      字节串，按字节序排序；编码规则见 §1.8
value:    字节串；值格式与归属见 §1.9
revision: 全局写序号；每个 Applied 的 write_batch 分配一个新 revision（只读操作不分配）
lease:    可选；绑定租约的 key 在租约过期时被删除（M3 起单机 redb 提供进程内租约；产品用法按 D4 / 阶段 1）
```

r1 中每个 key 的 `create_rev` / `mod_rev` / `version` 元数据**不再对外暴露**：MVP v5 的 `Expect` 按值的字节比较，不需要按 revision 比较。实现内部仍记录 revision，用于 watch 和 `min_revision` 读。

### 1.3 trait 签名草案（`ferrolap-catalog`）

```rust
pub type MetaKey = Bytes;
pub type Revision = u64;
pub type LeaseId = u64;

/// 与 MVP v5 §5.5 / 存储 r3.15 §3.6 相同的三个变体，另有 `PutLeased`（M3 单机 redb 已实现；产品用法按 D4 / 阶段 1）；之后只追加变体，不改已有变体
pub enum MetaOp {
    Put { key: MetaKey, value: Bytes },
    Delete { key: MetaKey },
    /// 前置条件：key 当前值逐字节等于 expected（None 表示 key 不存在），否则整个批次不生效
    Expect { key: MetaKey, expected: Option<Bytes> },
    /// 写入并绑定租约（M3 起单机 redb 提供进程内语义；节点注册、快照钉住、后台任务选主等产品用法按 D4 / 阶段 1）
    PutLeased { key: MetaKey, value: Bytes, lease: LeaseId },
}

pub enum BatchOutcome {
    /// [建议补充 revision 字段] 阶段 1 读己之写（min_revision）需要；MVP 可以先不用
    Applied { revision: Revision },
    /// 第一个不满足的 Expect；actual 是该 key 的当前值
    Conflict { key: MetaKey, actual: Option<Bytes> },
}

pub enum ReadConsistency { Linearizable, LeaseRead, Local }   // 单机三者等价；集群含义见 §2.6
pub struct ReadOptions { pub consistency: ReadConsistency, pub min_revision: Option<Revision> }

pub struct KeyRange { pub start: MetaKey, pub end: MetaKey }  // [start, end)；提供 KeyRange::prefix()

#[async_trait]
pub trait MetaStore: Send + Sync + 'static {
    // ---- MVP（v5 §5.5）----
    async fn get(&self, key: &[u8], opt: ReadOptions) -> MetaResult<Option<Bytes>>;
    /// 分页范围扫描；同一次调用返回的一页来自同一 revision
    async fn list(&self, range: KeyRange, limit: usize, cursor: Option<ListCursor>, opt: ReadOptions)
        -> MetaResult<ListPage>;
    /// 原子批量写：先求值全部 Expect，全部满足才应用全部 Put / Delete
    async fn write_batch(&self, ops: Vec<MetaOp>) -> MetaResult<BatchOutcome>;
    /// 分配 n 个连续 ID，返回 [start, start + n)；单调、永不复用（§3.6.5）
    async fn next_id(&self, seq: IdSequence, n: u64) -> MetaResult<std::ops::Range<u64>>;
    fn limits(&self) -> MetaLimits;      // §1.7

    // ---- 多键一致读、租约与 watch（M3 单机 redb 提供进程内语义；产品用法按 D4 / 阶段 1）----
    /// 多 key 在同一 revision 上读出（一致的多表快照读，§3.5 L1）
    async fn get_many(&self, keys: &[MetaKey], opt: ReadOptions) -> MetaResult<(Revision, Vec<Option<Bytes>>)>;
    async fn lease_grant(&self, ttl: Duration) -> MetaResult<LeaseInfo>;
    async fn lease_keep_alive(&self, id: LeaseId) -> MetaResult<LeaseInfo>;
    async fn lease_revoke(&self, id: LeaseId) -> MetaResult<()>;          // 同时删除绑定的 key
    async fn watch(&self, range: KeyRange, start: WatchStart) -> MetaResult<BoxStream<'static, MetaResult<WatchEvent>>>;
}

pub enum WatchStart { Now, FromRevision(Revision), InitialSnapshot }
pub enum WatchEvent {
    Put { key: MetaKey, value: Bytes, revision: Revision },
    Delete { key: MetaKey, revision: Revision },
    Synced { revision: Revision },                // InitialSnapshot 结束
    Compacted { oldest_available: Revision },     // 事件历史不足，调用方须全量重读
}

pub enum MetaError {
    Timeout, Unavailable,                         // 可重试，且确定未生效
    TooLarge { limit: LimitKind, actual: u64 },   // 超过 §1.7 的上限，确定未生效
    LeaseNotFound(LeaseId),
    /// 写请求结果未知（集群 leader 切换导致日志被丢弃等）：调用方按 §1.4 G9 重读判定
    OutcomeUnknown,
    Internal(String),
}
```

- **`Conflict` 不是错误**：它是 `write_batch` 的正常结果，调用方据 `key` 判断是哪一个前置条件失败（表头、事务记录还是接入层附加条件，见 §7.3）。
- **上层分层**：`ferrolap-catalog` 在 `MetaStore` 之上提供强类型组件：`CatalogStore`（库表 / Stage DDL）、`TxnManager`（事务、label，§3.6）、`ClusterRegistry`（节点、计算组、资源组）、`MetaKeys`（键编码，§1.8）。其他 crate 不手拼 key，只调用 `MetaKeys` 构造键。

<a id="14-语义保证两种实现都必须满足"></a>

### 1.4 语义保证（各实现都必须满足 G1–G4、G6–G9；G5 只适用于持久实现）

| # | 保证 | 说明 |
| --- | --- | --- |
| G1 | **批次原子性** | 所有 `Expect` 在同一时刻求值；所有写要么全部生效，要么全部不生效 |
| G2 | **可串行化写** | 所有写批次存在全序，与 revision 顺序一致 |
| G3 | **线性一致读**（`Linearizable`） | 读到的状态包含所有在读开始前已返回 `Applied` 的写 |
| G4 | **快照读** | `get_many` 与 `list` 的一页结果来自同一 revision |
| G5 | **持久性** | 仅适用于 redb、raft，内存实现不适用。返回 `Applied` 时，单机已 fsync（redb `Durability::Immediate`）；集群已被多数派持久化并提交 |
| G6 | **revision 单调** | 同一客户端观察到的 revision 不回退 |
| G7 | **watch 有序、不丢** | 事件按 revision 递增送达；做不到时返回 `Compacted`，不静默跳过 |
| G8 | **租约确定性** | 租约过期判断在所有副本上结果相同（§2.7） |
| G9 | **可判定重试** | `OutcomeUnknown` 后，调用方能通过重读判定是否已生效。手段是“**自证前置条件**”规则：每个非幂等的写批次必须包含一个 `Expect`，其本身成功会使该条件变为不成立（例如提交批次 `Expect(x/txn/{id} == Prepare 记录)`，成功后变为 Visible）。重放时得到 `Conflict`，`actual` 即可说明“已经由自己完成”。因此**不再需要 r1 的 `request_id` 去重表**。表提交批次同时含 `Expect(t/head/{table} == B)`，批次生效后表头不再等于 B，也满足本规则；阶段 0 Committer 据此以回读表头为准（§3.6.4） |

一致性测试套件 `ferrolap-catalog::conformance` 对内存实现、redb 实现、1 节点与 3 节点 raft（含故障注入）分别运行，覆盖 G1–G4、G6–G9 和 §1.10 的适用条款，不测 G5；MVP v5 M3 验收的“`MetaStore` 一致性套件”即指此套件。

### 1.5 单机实现：`ferrolap-meta-local`（redb 4.6.0）

- **执行**：一个 `WriteTransaction` 内先逐项读取并比较 `Expect`，任一不满足就 abort 并返回 `Conflict`；全部满足再写入并以 `Durability::Immediate` 提交（MVP v5 §5.5）。redb 单写者模型天然满足 G1、G2；redb 为同步 API，调用放在 `spawn_blocking` 中。
- **表**：`kv`（key → value + 内部 revision）、`leases` 与 `lease_bindings`（M3 进程内租约）、`sys`（当前 revision、ID 计数器、格式版本）。
- **快照读**：redb 读事务是 MVCC 快照，满足 G4。
- **watch**（M3 交付，进程内）：进程内 `tokio::sync::broadcast` + 按 revision 编号的环形缓冲（初始值 10,000 条，待验证），落后超出缓冲时返回 `Compacted`。
- **进程互斥**：`<data_dir>/LOCK`（MVP v5 §5.6）。

### 1.6 集群实现：`ferrolap-meta-raft`（openraft 0.10）

- **同一份执行核心**：把“在 redb 写事务里执行一个 `write_batch`”抽成 `KvEngine`（输入：当前状态 + 批次 + 命令时间戳；输出：新状态 + `BatchOutcome`）。单机实现直接调用；集群实现在状态机 `apply()` 中调用（MVP v5 §5.5：“阶段 1 的 openraft 状态机把整个批次作为一条带前置条件的日志项，确定性地应用”）。
- 集群特有部分（日志、快照、成员、读一致性、路由、网络分批）见第 2 节。

### 1.7 大小上限（回答接入 M6，依据见 §2.9）

两种实现**用同一组上限、在同一处（`KvEngine` 入口）检查**，超限返回 `MetaError::TooLarge`、整批不生效。这样单机能通过的批次，到集群上也一定能通过，避免阶段 1 才暴露问题。

| 上限 | 初始值 | 说明 |
| --- | --- | --- |
| `max_batch_ops` | **1024** 个 `MetaOp`（含 `Expect`） | 与存储 r3.15 §3.6.2 的 `meta_batch_max_ops`（初始值 1,024）对齐；对应 r1 的 `max_txn_ops` |
| `max_batch_bytes` | **1 MiB**（所有 key + value 字节之和，编码后） | 一条 Raft 日志项的主体 |
| `max_key_bytes` | **1 KiB** | label、名字等字符串段放在 key 末尾，受此约束；配置不得超过 1024 字节（§1.10） |
| `max_value_bytes` | **256 KiB** | 单个值；Stage 外部配置、Routine Load 作业定义都远小于此 |

- 都是**初始值，待 D1（redb）与 D3（raft）压测后定稿**，其中 `max_key_bytes` 受 §1.10 的硬上限约束；`limits()` 对外报告，接入层按它切分批次，而不是写死常量。
- 一次表提交的“基础开销”（表头 `Expect` + `Put`、事务记录 `Expect` + `Put`、label、运行中索引删除、过期索引写入）约 8 个操作、2 KiB 以内（估算，待实测）。**留给接入层附加内容的预算约为 1016 个操作、约 1 MiB**。按此估算：
  - Routine Load：每个 Kafka 分区一个 `Expect` + 一个 `Put`，一次提交最多约 490 个分区；
  - COPY INTO：每个文件一条去重记录 + 一条过期索引，约 2 个操作，一次提交最多约 490 个文件。建议接入层把单条 `COPY INTO` 按 **≤ 400 个文件**切成多个事务（接入草案 §10.3 已列为待评审），并以 `limits()` 动态计算。

### 1.8 键空间（回答接入 M2）

**编码规则**：ASCII 前缀 + `/` 分隔的段；数字 ID 一律 8 字节大端 `u64`（字节序 = 数值序，定长，所以解析按位置进行）；时间戳为 8 字节大端毫秒；名字、label 等变长字符串只出现在**最后一段**，原样 UTF-8（名字按 MVP v5 §6.8 规范化）。键由元数据层的 `MetaKeys` 统一构造，任何 crate 不手拼。

| 前缀 | Key | Value（定义方） | 写入方 / 时机 | 清理 |
| --- | --- | --- | --- | --- |
| `c/db/` | `c/db/{db_id}` | `DatabaseMeta`（元数据），含 `state: Normal \| Dropping` 与必填的 `table_epoch: u64` | DDL | DROP DATABASE 级联最后一步（§3.8） |
| `c/dbn/` | `c/dbn/{name}` | `db_id` | DDL，`Expect(None)` 保证唯一 | DROP DATABASE 第一批 |
| `c/tb/` | `c/tb/{table_id}` | `TableMeta`（元数据）：`id`、必填的 `db_id: DbId`（紧跟 `id`）、列、`keys_type`（按用户语法原样保留）、`primary_key`、`orientation`、`clustering_key`、分区 / 分桶方案、属性、`schema_version`、状态（§3.10） | DDL | DROP TABLE 同批 |
| `c/tbn/` | `c/tbn/{db_id}/{name}` | `table_id` | DDL | DROP TABLE 同批 |
| `c/sch/` | `c/sch/{table_id}/{schema_version}` | 历史 schema（元数据） | ALTER | 表的 GC 完成后 |
| `c/stage/` | `c/stage/{stage_id}` | `StageMeta`（**接入定义**；凭证只存引用） | `CREATE STAGE`，经 `CatalogStore` | `DROP STAGE` / DROP DATABASE |
| `c/stagen/` | `c/stagen/{db_id}/{name}` | `stage_id` | 同上；全局 Stage 的 `db_id = 0` | 同上 |
| `t/head/` | `t/head/{table_id}` | `TableHead { format_version, version, snapshot_path, data_epoch }`（三个状态字段 `{version, snapshot_path, data_epoch}` 加编码版本 `format_version`；**存储定义**，存储 r3.15 §3.3） | 建表；每次提交（`Committer`） | DROP TABLE 同批 |
| `t/pin/` | `t/pin/{table_id}/{pin_id}` | `{version, holder}`（元数据），绑定租约 | 超过保留窗口的长任务（阶段 1） | 租约到期自动删除 |
| `x/txn/` | `x/txn/{txn_id}` | `TxnRecord`（**元数据定义**，含接入自定义的 `ext` 字节，§3.6.2） | `TxnManager` | 过期后由元数据后台任务删除（§3.7） |
| `x/lbl/` | `x/lbl/{db_id}/{label}` | `LabelRecord { format_version, txn_id }`（元数据） | `TxnManager.begin` | 同上；仅当仍指向该事务时删除 |
| `x/run/` | `x/run/{start_ms}/{txn_id}` | 空 | `begin` 写入，进入终态时同批删除 | 随状态迁移；“最早进行中事务”= 该前缀第一个 key（GC 安全点，§3.9） |
| `x/exp/` | `x/exp/{expire_ms}/{txn_id}` | 空 | 进入终态时同批写入 | §3.7 清理任务按时间顺序扫描 |
| `l/rl/job/` | `l/rl/job/{db_id}/{job_id}` | `RoutineLoadJob`（**接入定义**，必须含 `state`、`epoch`、`table_id`） | `CREATE/ALTER/PAUSE/RESUME/STOP ROUTINE LOAD` | 作业 STOPPED / CANCELLED 后保留期满（接入定，建议沿用 label 的 3 天）由清理任务删除 |
| `l/rl/jobn/` | `l/rl/jobn/{db_id}/{name}` | `job_id` | 同上 | 同上 |
| `l/rl/prog/` | `l/rl/prog/{job_id}/{partition}` | 下一条要读的 offset 等（**接入定义**） | 与表头**同批**提交（§7.3） | 随作业删除 |
| `l/copy/` | `l/copy/{table_id}/{stage_id}/{path_hash}` | `CopyRecord { path, etag, size, mtime_ms, txn_id, loaded_at }`（**接入定义**；无 ETag 写空串，无 size / mtime 写 0）；`path_hash` = 路径的 SHA-256 前 16 字节，值中存完整路径用于校验 | 与表头**同批**提交 | 按保留期（接入定）经 `l/copyexp/` 清理；表删除后级联（§3.8） |
| `l/copyexp/` | `l/copyexp/{expire_ms}/{table_id}/{stage_id}/{path_hash}` | 空 | 与 `l/copy/` 同批 | §3.7 |
| `id/` | `id/{sequence}` | 计数器 | `next_id` | 永不删除 |
| `n/node/` | `n/node/{node_id}` | `NodeInfo`（元数据），绑定节点租约 | 节点注册（§4.3，阶段 1） | 租约到期自动删除 |
| `n/cg/` | `n/cg/{group}` | `ComputeGroupSpec`（元数据） | 阶段 3 | DDL |
| `n/rg/` | `n/rg/{compute_group}/{group}` | `ResourceGroupSpec` + 分类器 | 阶段 3 | DDL |
| `g/drop/` | `g/drop/{table_id}` | `{db_id, dropped_ms, storage_prefix}` | DROP TABLE 同批 | 存储 GC 删完对象前缀后删除 |
| `g/dropdb/` | `g/dropdb/{db_id}` | `{dropped_ms}` | DROP DATABASE 第一批 | 级联完成后删除（§3.8） |
| `g/orphan/` | `g/orphan/{table_id}` | `{format_version, tombstoned_ms, storage_prefix}` | 存储「无主表前缀」GC 删前缀前的墓碑批次（§3.1） | 阶段 0 / 1 永久保留（条数 = 建表失败次数，很少）；删前缀中途崩溃时，GC 见到墓碑就续删 |
| `g/orphandb/` | `g/orphandb/{db_id}` | 同上（预留） | 只在存储于 CREATE DATABASE 时就写对象前缀的情况下启用；目前库没有自己的前缀，不使用 | 同上 |
| `sys/` | `sys/cluster`、`sys/owner/{task}` | 集群 ID、格式版本；后台任务选主（绑定租约） | 初始化 / 阶段 1 | — |

`IdSequence`：`db`、`table`、`partition`、`txn`、`stage`、`rl_job`、`node`、`pin`。

### 1.9 值格式与归属（回答接入 M2 中“值格式由谁定”）

- **键编码、前缀、ID 分配归元数据**（上表），接入层在 `ferrolap-catalog::MetaKeys` 中按需申请新前缀，评审后加入本表。
- **值格式按“谁拥有语义谁定义”**：`l/*` 与 `c/stage/` 的值由**接入层定义**（同意接入方的意见）；`x/txn/`、`x/lbl/`、`x/run/`、`x/exp/` 由元数据定义，因为 GC 安全点、过期清理、超时中止、DROP 级联都依赖这些字段；接入层需要的来源信息放进 `TxnRecord.ext`（不透明字节，接入定义）。`t/head/` 由存储定义。
- **统一外层约定**（**已决 MD5，r2.6 按架构师决策 A 修订**）：元数据与存储定义的 MetaStore 值（`t/head/` 的 `TableHead`、`x/txn/` 的 `TxnRecord`、`x/lbl/` 的 `LabelRecord`；`x/run/`、`x/exp/` 的值为空，其余元数据值同理）一律用 **serde_json 紧凑编码**（`serde_json::to_vec`，与存储 r3.15 §3.6.2 一致），规则：
  1. **`format_version: u32` 为首字段**，阶段 0 取 **1**；
  2. **字段顺序固定**（按结构体声明顺序），不用 `HashMap` 等无序容器；
  3. **没有可选字段**：不用 `Option` / `null`，也不用 `skip_serializing_if`；“无值”用类型的零值表示（数字为 `0`，字符串为空串 `""`，列表为空数组），每个字段都总会被编码；
  4. 解码时遇到未知的 `format_version` **明确报错**（不猜、不降级），由调用方返回错误而不是当作缺失；缺少 `format_version`、未知键、重复键同样报错；
  5. 阶段 0 用黄金字节单测加 encode → decode → encode 往返单测保证字节不变；M1 前补 proptest 属性测试是代码评审的建议，不属于决策 A。
  **v1 格式在合入 main 时冻结，之后任何线格式变更（含重命名键、改状态名或字符串值）必须升 `format_version` 并写明迁移。** 决策记录：`docs/design/decisions/2026-11-20-decision-a-metastore-value-encoding.md`。只增加字段时提升 `format_version` 并写明迁移；接入层自有的 `l/*`、`c/stage/` 值建议沿用同一约定（由接入层决定；接入 r6.2 已采纳）。原 MD5 的「1 字节格式版本 + protobuf（prost）」已废弃（S19 已决）。对象存储上的 Snapshot / Manifest 用 JSON（存储 r3.15 §5.4，Q5 / P3）是另一件事，不受本条影响。
- **`Expect` 的用法约定**：读改写时，`expected` 一律使用**读到的原始字节**，不要“解码后再编码”回填，这样即使将来编码库升级导致字节变化也不会误报冲突。`TableHead` 也一样：Committer 做表头 `Expect` 时使用 `get` 读到的原始字节（存储 r3.15 §3.6.2 规则 (1)；代码侧为 `ferrolap-storage-api` 的 `table_head_expect_from_get`），不由调用方自己构造期望字节。确定性编码只是兜底保证（MVP v5 §5.5）。

### 1.10 各实现必须一致的语义

每个 `MetaStore` 实现都必须满足以下契约，包括 M1 内存实现、M3 单机 redb 和阶段 1 raft。与 §1.4 的 G1–G4、G6–G9 和 §1.7 的大小上限一并验收。G5 只适用于持久实现（redb、raft），一致性套件不测 G5。

1. **`next_id`**：每个序列从 **1** 开始，0 保留给全局对象。`n = 0` 返回空区间，不改变状态。
2. **`list`**：`limit = 0` 返回 `Internal`。成功返回的一页仍满足 G4。
3. **`ReadOptions.min_revision`**：三种读模式（`Linearizable`、`LeaseRead`、`Local`）都必须满足此 revision 下限。当前 revision 未达下限时，单机实现立即返回 `Unavailable`；集群实现可立即返回 `Unavailable`，也可有界等待，到期仍未达标则返回 `Unavailable`。成功读取仍满足 G4、G6。
4. **`WatchStart::FromRevision(r)`**：每个提供 watch 的实现都从 revision `r` 开始，**包含 `r`**。历史不足时按 G7 返回 `Compacted`。M3 单机 redb 交付进程内 watch，同样按此执行（决策记录 2026-11-27）。
   - **客户端合成的 `Compacted`**（阶段 1 S1-C4，2026-12-26 补充）：集群客户端 `MetaClient::watch` 在断流后无法无损续订时（初始快照尚未收完即断流，或续订后同一修订号的事件比对不一致），也会自行合成 `Compacted` 交付给调用方并结束流，详见 `phase1-batch9-slices.md` §3。此时 `oldest_available` 只是诊断信息，**不一定**是服务端仍能重放的最旧修订号。调用方收到任何 `Compacted`（服务端发出或客户端合成）后，都必须丢弃按该流维护的状态，重新以 `WatchStart::InitialSnapshot` 订阅（或全量重读后再订阅），不得把 `oldest_available` 当作 `FromRevision` 的续订起点。
5. **`KeyRange`**：严格按半开区间 `[start, end)` 解释，空 `end` 表示空区间。`KeyRange::all()`、空前缀和全 `0xFF` 前缀都以 1025 个 `0xFF` 字节（`KEY_SPACE_END_LEN`）为有限上界。该上界只在 `max_key_bytes <= 1024` 时精确，因此每个实现接受的键长必须 ≤ 1024。配置超过 1024 时，构造器（含参考实现 `MemMetaStore::with_limits`）通过 `ferrolap_common::Result` 返回 `Error`（`ErrorKind::InvalidArgument`），不 panic。运行期超限返回 `MetaError::TooLarge`。

---
## 2. 基于 openraft 的元数据服务

### 2.1 openraft 0.10.0 核实结果

以下事实来自 crates.io API 与 `openraft-0.10.0.crate` 源码（含 `docs/upgrade_guide/upgrade-v09-v10.md`、`docs/protocol/read.md`、`src/config/config.rs`、`README.md`），于 2026-11-13 读取：

| 项目 | 事实 |
| --- | --- |
| 发布 | `openraft 0.10.0` 于 2026-11-10 13:26 UTC（UTC+8 当日 21:26）发布；同日发布 `openraft-legacy`、`openraft-multi`、`openraft-rt-tokio` 0.10.0。此前 0.10 系列有 38 个 alpha。0.9 分支同期发布 0.9.26，README 标注 0.9 为“Bug fixes only” |
| 许可证 / 工具链 | MIT OR Apache-2.0；Edition 2024，需要 Rust ≥ 1.88、tokio ≥ 1.39 |
| API 稳定性 | README：“OpenRaft's API continues to evolve. Upgrades before 1.0.0 may include incompatible changes” |
| 测试 | README 称单元测试覆盖率 92%，CI 运行确定性模拟（turmoil），每次推送 main 运行 8 种 Jepsen nemesis 场景 |
| 存储 API | 只剩 v2：**`RaftLogStorage`**（`append(entries, IOFlushed)`、`truncate_after`、`purge`、`save_vote`；`read_vote` 移到 `RaftLogReader`，新增 `entries_stream()`）与 **`RaftStateMachine`**（流式 **`apply(Stream<EntryResponder>)`**、`try_create_snapshot_builder`、按值 `install_snapshot`；`SnapshotData` 为状态机关联类型） |
| 网络 | 核心只提供 **`RaftNetworkV2`**：`append_entries`、`stream_append`、`vote`、`pre_vote`、`full_snapshot`、`transfer_leader`、`backoff`；`new_heartbeat_client()` / `new_snapshot_client()` 可建独立连接；v1 分块快照协议在 `openraft-legacy` |
| 读 | `ensure_linearizable(ReadPolicy)`，`ReadPolicy::{ReadIndex, LeaseRead}`；`get_local_read_linearizer` 配合 `Config::enable_local_lease_read` |
| 写 | `client_write` / `client_write_many`；`ClientWriteError::LogEntryDiscarded`（**提交状态未知，需应用层判定**）与 `PreconditionFailed` |
| 成员 | `add_learner`、`change_membership`；`Precondition::LastMembershipLogId` 防止并发成员变更互相覆盖 |
| 默认配置 | `election_timeout_min = 150ms`、`heartbeat_interval = 50ms`、`snapshot_policy = LogsSinceLast(5000)`、`max_in_snapshot_log_to_keep = 1000`；leader lease 取 `election_timeout_max` |
| **日志项 / 复制大小**（M6 依据） | `Config` 里**只有按条数的限制，没有按字节的限制**：`max_payload_entries` 默认 **300**（“每次复制请求最多携带的日志条数”）、`max_append_entries` 默认 **4096**（每次日志存储 append I/O 的条数）、`snapshot_max_chunk_size` 默认 3 MiB（仅 legacy 分块快照）。升级指南：**`RPCError::PayloadTooLarge` 及其自动重试已在 0.10 删除**，“Limit the payload with `Config::max_payload_entries`, and split or resend an oversized request in the network implementation”。`AppendEntriesResponse::PartialSuccess(log_id)` 允许网络层只发送一部分条目并报告已匹配到的位置 |
| 现成存储 | `openraft-rocksstore` / `openraft-sledstore` 未为 0.10 发布（最后版本 0.9.21） |

**版本策略（已决 MD3）**：采用 0.10.x；D3 开工前复核补丁版本与变更日志后再钉精确版本（`=0.10.x`）。风险控制：只在 `ferrolap-meta-raft` 内依赖 openraft，对外只暴露 `MetaStore`；对日志存储运行 `openraft::testing::log::Suite`；用确定性模拟运行时与故障注入跑 `MetaStore` 一致性套件。

### 2.2 TypeConfig 与命令

```rust
// 示意：只列关键选择
openraft::declare_raft_types!(
    pub MetaTypeConfig:
        D = MetaCommand,                 // 需实现 Debug + Display
        R = MetaReply,
        NodeId = u64,
        Node = MetaNodeAddr,             // {raft_addr, api_addr, zone}
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,   // 每 term 单 leader（MD17）
);

pub struct MetaCommand {
    pub time_ms: u64,                    // leader 提议时的墙钟；状态机只用它判断租约（§2.7）
    pub body: MetaCommandBody,
}
pub enum MetaCommandBody {
    Batch(Vec<MetaOp>),                  // 即 MetaStore::write_batch；受 §1.7 上限约束
    NextId { seq: IdSequence, n: u64 },
    LeaseGrant { id: LeaseId, ttl_ms: u64 },
    LeaseKeepAlive { id: LeaseId },
    LeaseRevoke { id: LeaseId },
    ExpireLeases { up_to_ms: u64 },      // leader 周期性提议
}
```

- 租约续约是高频写。leader 内存维护 `lease_id → last_keepalive_ms`，只在接近半个 TTL 时提议一条日志；leader 切换时所有租约统一顺延一个 TTL（etcd 做法）。具体策略在 D3 用压测确定。

### 2.3 状态机：redb 承载

- 状态机数据放在 redb（与单机实现同一套表结构与 `KvEngine`）。重启时打开 redb 文件，按 `last_applied` 从日志补应用；redb 读事务即 MVCC 快照，导出快照不阻塞 apply。
- **apply 的持久性**：Raft 日志已持久化，状态机写事务用 `Durability::None`，每 N 条或每 T 毫秒做一次 `Immediate` 提交，`last_applied` 与数据在同一事务。N、T 待压测。
- **流式 `apply()`**：一个 redb 写事务应用一批条目，提交后再逐个通过 responder 回复（保证回复时状态已可读）。
- **watch**：apply 产生的变更写入环形缓冲，本节点的订阅者消费；任何副本（含 learner）都能服务 watch。

### 2.4 日志存储（已决 MD4：redb）

- 独立文件 `raft-log.redb`：日志条目按 index 存表；vote、committed 存元信息表；`append` 写事务 `Immediate` 后调用 `IOFlushed`。放在 `RaftLogStore` 抽象后，压测不达标时再评估 `raft-log` 0.4.6（MIT OR Apache-2.0）。
- redb 4.5.0 / 4.6.0 单个值上限均为 3 GiB（源码 `MAX_VALUE_LENGTH = 3 * 1024 * 1024 * 1024`），远大于 §1.7 的批次上限，日志存储不是约束因素。
- 快照建好后 `purge` 早于快照的日志，保留 `max_in_snapshot_log_to_keep` 条。

### 2.5 快照、成员变更

- **快照**：开一个 redb 读事务，把全部 KV、租约、`sys` 连同 `last_applied`、`last_membership` 流式写到本地快照文件（带格式版本与校验和）。`SnapshotData` = 快照文件句柄；发送用 `RaftNetworkV2::full_snapshot`，网络层以 gRPC 流分块（每块 ≤ 3 MiB，低于 tonic 默认 4 MiB 接收上限）；接收方校验后新建 redb 文件导入、原子替换、重建 watch 缓冲（订阅者收到 `Compacted`）。快照策略沿用 `LogsSinceLast(5000)`，待压测调整。
- **成员**：集群用 1 或 3 个 voter 初始化，生产推荐 3 或 5 个 voter 跨可用区。加节点 = `add_learner(blocking)` 追上日志 → `change_membership` 提升；所有成员变更带 `Precondition::LastMembershipLogId`。learner 作只读副本，可服务 `Local` 读与 watch。管理命令 `ferrolapd admin meta {status|add-learner|promote|remove|transfer-leader|snapshot}`，SQL `SHOW META NODES`。

### 2.6 读一致性（已决 MD6）

三种读模式都必须满足 `min_revision` 下限。未达下限时，单机实现立即返回 `Unavailable`；集群实现可立即返回 `Unavailable`，也可有界等待，到期仍未达标则返回 `Unavailable`（§1.10）。

| `ReadConsistency` | 集群实现 | 用途 |
| --- | --- | --- |
| `Linearizable` | 转到 leader，`ensure_linearizable(ReadPolicy::ReadIndex)` 后读 | DDL 校验、label 查重、事务状态查询、提交前读表头 |
| `LeaseRead` | leader 上 `get_local_read_linearizer(ReadPolicy::LeaseRead)`；租约失效时回退 ReadIndex | 查询开始读表头、名字解析 |
| `Local` | 任意副本读本地状态机；本地 apply 未达 `min_revision` 时可立即返回 `Unavailable`，也可有界等待，到期仍未达标则返回 `Unavailable` | catalog 缓存（watch）、`SHOW` 类语句 |

- 正确性不依赖读的新鲜度：提交以 `Expect` 前置条件为准，读到旧表头最坏只是 `Conflict` 后重试。
- 读己之写：会话记住自己写批次返回的 revision（`BatchOutcome::Applied { revision }`），之后的读带 `min_revision`。
- `LeaseRead` 假设时钟漂移有界，部署要求 NTP / chrony。follower 线性一致读（向 leader 取 `read_log_id` 的 RPC）放到 D4 之后。

### 2.7 租约与 TTL 的确定性

- 状态机**不读本地时钟**，以“已应用的最大 `time_ms`”作为逻辑当前时间判断租约过期，所有副本结论相同（G8）。日志条目带 `time_ms`、值带 `expire_at`。
- leader 周期性（初始值每秒，待验证）提议 `ExpireLeases`；读路径对“逻辑上已过期、尚未清理”的 key 视为不存在。
- **label / 事务记录的保留期不使用租约**（§3.7：有 label 为 3 天，无 label 为 1 小时；3 天不是超时上限）：那是业务保留期，用过期索引 + 清理任务实现，避免为每个 label 建租约。

### 2.8 服务接口与客户端路由

- **两个 gRPC 服务**（tonic 0.14.x，MIT）：`RaftService`（节点间：append / vote / pre_vote / snapshot / transfer_leader）与 **`KvApi`**（客户端：`WriteBatch`、`Get`、`GetMany`、`List`（流式）、`NextId`、`Watch`（流式）、`Lease*`、`MemberList`、`ClusterStatus`）。服务名不使用 “MetaService”（术语表）。
- **`MetaClient`**（实现 `MetaStore`，供元数据节点与计算节点使用）：缓存 leader；写与 `Linearizable` / `LeaseRead` 读发给 leader，收到 `ForwardToLeader` 时更新并重发；`Local` 读与 watch 发给就近副本；超时、连接失败按指数退避重试。**写请求重试安全性由 G9 的“自证前置条件”保证**，`LogEntryDiscarded` 映射为 `OutcomeUnknown`。
- 内嵌模式：本节点是 voter 且为 leader 时，`MetaClient` 走进程内通道。
- 安全：阶段 1 支持节点间 mTLS 与集群 ID 校验。

### 2.9 日志项大小与网络分批（M6 的依据）

| 层 | 事实（2026-11-13 源码核实） | 对我们的约束 |
| --- | --- | --- |
| openraft 0.10.0 | 没有按字节的日志项或复制请求上限；`max_payload_entries = 300`、`max_append_entries = 4096` 只按条数；`PayloadTooLarge` 已删除，超大请求要由网络实现自行拆分（`PartialSuccess`） | 单条日志项大小**完全由应用决定**，必须自己设上限；最坏情况下一个复制请求 = 300 × 单条上限 |
| tonic 0.14.9 | 解码默认上限 `DEFAULT_MAX_RECV_MESSAGE_SIZE = 4 * 1024 * 1024`，发送默认无限制（`usize::MAX`）；可用 `max_decoding_message_size` 调整 | 不拆分时，一个 AppendEntries 超过 4 MiB 会被接收端拒绝 |
| redb 4.5.0 / 4.6.0 | 单值上限 3 GiB | 日志存储不是约束 |
| etcd（对照） | 官方文档：默认单个请求上限 1.5 MiB，可用 `--max-request-bytes` 调整；“etcd is designed to handle small key value pairs typical for metadata” | 元数据型 Raft KV 的常见量级 |

**我们的规定**：

1. **单条日志项**：= 一个 `write_batch`，受 §1.7 约束（≤ 1 MiB、≤ 1024 个操作），在提议之前由 `KvEngine` 检查；超限直接 `TooLarge`，不进入 Raft。
2. **复制请求按字节切分**：`RaftNetworkV2::append_entries` 的实现按累计字节（初始值 **4 MiB**，待定）截取前缀发送，返回 `PartialSuccess(最后发送的 log_id)`，由 openraft 继续发送剩余条目；接收端 `max_decoding_message_size` 设为 **8 MiB**（待定），保证单条最大日志项加上协议开销总能装下。`max_payload_entries` 保持默认 300。
3. **存储 append**：`max_append_entries` 初始值下调为 **256**（待定）。原因：默认 4096 × 1 MiB 的最坏情况是一次写事务 4 GiB；实际条目通常为 KB 级，下调不影响吞吐（待压测确认）。
4. 以上 2、3 两项的数值都是**待定**，D3 用“全部条目都接近 1 MiB”的极端用例和真实负载各压测一次后定稿；§1.7 的批次上限是对上层的承诺，D3 之后只放宽、不收紧。

---
## 3. 目录、事务与 TxnManager

### 3.1 对象与版本

```text
internal catalog
└── Database(db_id)
    ├── Table(table_id)
    │   ├── TableMeta   : id、db_id（必填，紧跟 id）、列、keys_type（按用户语法原样保留）、primary_key、orientation、clustering_key、分区方案、分桶方案、properties、schema_version（§3.10；M1 在内存中可读写 keys_type、primary_key、orientation、clustering_key，M3 才验收重启后可读回）
    │   ├── schema 历史  : c/sch/{table_id}/{schema_version}
    │   └── TableHead   : {format_version, version, snapshot_path, data_epoch}（三个状态字段 `{version, snapshot_path, data_epoch}` 加编码版本 `format_version`；存储 r3.15 §3.3；行存与列存共用）
    ├── Stage(stage_id)            （接入草案 §10；阶段由项目经理定）
    └── RoutineLoadJob(job_id)     （阶段 1，接入草案 §11）
```

| 版本号 | 粒度 | 何时变化 | 用途 |
| --- | --- | --- | --- |
| `revision` | 全局 MetaStore | 每个 `Applied` 写批次 | 一致读点、watch、catalog 缓存失效 |
| `schema_version` | 表 | 改列定义的 DDL（MVP M7 可选） | 冲突检测；读旧 Segment 时选 schema（存储 r3.15 §5.3 `Manifest.schema_version`） |
| `version` | **表（已决 MD7，与存储 r3.15 §6.4 / §11.1 Q8 一致）** | 每次成功提交 +1 | 快照隔离、Time Travel、`SnapshotDiff` |

- **DDL 是一个写批次。`CREATE TABLE` 的流程（架构师已定，m1-plan 待决项 1）**：

  ```rust
  // ferrolap-catalog
  #[async_trait]
  pub trait CatalogStore: Send + Sync {
      /// next_id(IdSequence::Table, 1)；只分配、不占名，未用的 id 作废（不回收、不复用）。
      async fn allocate_table_id(&self) -> Result<TableId>;
      /// 一次 write_batch，原子生效。head 来自存储的 initial_head_extras，catalog 不解码。
      async fn create_table(&self, db: DbId, meta: TableMeta, head: CommitExtras) -> Result<()>;
      async fn get_table(&self, table: TableId) -> Result<Option<TableMeta>>;
      async fn table_by_name(&self, db: DbId, name: &str) -> Result<Option<TableMeta>>;
  }
  ```

  1. **整体顺序**：`allocate_table_id` → 填 `TableMeta` → `TableFormat::create` → `initial_head_extras` → `check_create_age` → `CatalogStore::create_table`。`TableFormat::create` 先写 Version 0 的空 Snapshot。DDL 层在组装表头附加操作后调用 storage-api 的纯函数 `check_create_age`（存储 §3.4，随 P7 实现），从 `head.snapshot_path` 里的 UUIDv7 取时间戳，年龄超过 `create_table_max_age` 则快速失败。`create_table_max_age` 初始值为 `orphan_grace_period / 2`，启动检查要求它严格小于 `orphan_grace_period`。超龄检查只在此处执行。
  2. **入口校验**：`CatalogStore::create_table(db, meta, head)` 校验 `meta.db_id == db`；表名先按 MVP v5 §6.8 规范化，再构造 `c/tbn` 键。`head.expects` 与 `head.writes` 的每个键都必须等于 `table_head_key(meta.id)`，且 `writes` 恰好一项、必须是 `Put`；否则返回 `Internal`，不发批次。
  3. **批次顺序**：`CatalogStore::create_table` 沿用上述签名，catalog 不解码表头、不接触 UUIDv7。建表与 GC 的竞态由批次中的 `Expect` 处理。 CREATE TABLE 以 `c/db` 的 `Expect` 开头，表头 `Expect` 放第一项的规则只适用于 Committer 提交批次。
     - 第 0 项：`Expect(c/db/{db} == 读到的原始字节)`，前提是读到的 `state == Normal`，以防与 DROP DATABASE 并发（§3.8）；
     - 第 0b 项：`Expect(g/orphan/{id} = None)`，确认该前缀没有被「无主表前缀」GC 打上墓碑；
     - 第 1 项：`Expect(c/tbn/{db}/{name} = None)`；
     - 第 2 项：`head.expects`，原样放入；
     - 第 3 项：`Put c/tb/{id}`，`TableMeta` 的 `id` 后紧跟必填的 `db_id: DbId`，并含 `keys_type` / `primary_key` / `orientation` / `clustering_key`。阶段 0 即使语句带了 UNIQUE / PRIMARY KEY 或 `orientation=row/hybrid`，这些字段也照常写入 MetaStore，写入与查询返回 Unsupported（§3.10.1；`hybrid` 计划在阶段 2，其余在阶段 1）。值按 §1.9 编码：紧凑 JSON，首字段 `format_version = 1`。分区 / 分桶方案随 M2 的 DDL 加入。M3 之前 `c/tb` 只存在于 `MemMetaStore`，增加 `db_id` 无需迁移；
     - 第 4 项：`Put c/tbn/{db}/{name} = id`；
     - 第 5 项：`head.writes`，原样放入；
     - 第 6 项：`Put c/db/{db}`，同一条 `DatabaseMeta` 的 `table_epoch` 加 1，`state` 仍为 `Normal`。新库从 0 起，字段追加在现有字段之后，沿用紧凑 JSON 和 `format_version = 1`。该 Put 改变 `c/db` 原始字节，与 §3.8 无 `FORCE` 删库第一批的 `Expect(c/db)` 互斥。
  4. **错误映射**：
     - `c/db` 的 Expect 失败：重读 `c/db`。已不存在或为 `Dropping` → `NotFound(Database)`（MySQL 1049）；仍为 `Normal` → 基于重读的原始字节及其 `table_epoch` 更新同批的 `Expect` 和 `Put`，重试一次。
     - 名字的 Expect 失败 → `AlreadyExists(Table)`。
     - `g/orphan/{id}` 的 Expect 失败时，`CatalogStore::create_table` 返回 `Conflict { retryable: true }`，原因记为 `OrphanTombstoned`。建表超龄时，`check_create_age` 返回同类冲突，原因记为 `CreateTooSlow`。DDL 层对两种冲突都从 `allocate_table_id` 重新开始，最多重试 3 次；仍失败则映射为 `1105` / `HY000`。旧 id 作废，旧前缀交给 GC。
     - head 的 Expect 失败或出现其他键 → `Internal`。
     - 超出批次限制（§1.7）→ `ResourceExhausted`。
  5. **TableId 的保证**：与 TxnId 相同（§3.6.5），单调递增、永不复用，失败的 id 作废。存储「无主表前缀」GC 依赖这一点：如果某个前缀存在，但既没有 `t/head` 也没有 `c/tb`（也不在 `g/drop/`），并且其中最新的对象已超过 `orphan_grace_period`，就按前缀删除。这样回收建表失败留下的空 Snapshot，不需要为每次建表额外写元数据；只有 GC 真正回收某个前缀时才写 `g/orphan/{id}` 墓碑（架构师已定，存储已同意）。只要 id 不复用，这个前缀就不会再被新表认领。建表进程在 `TableFormat::create` 与 `write_batch` 之间停顿过久时，由 MetaStore 串行化保证正确性（架构师已定）：GC 删前缀前，先提交 `[Expect(c/tb/{id} = None), Expect(t/head/{id} = None), Expect(g/drop/{id} = None), Put g/orphan/{id}]`，成功后才删对象；`create_table` 批次带 `Expect(g/orphan/{id} = None)`。两个批次谁先落盘，另一个就失败，不会出现“表已建成、前缀已被删”。
  6. **DROP TABLE**：在 catalog 批次里按键 `Delete t/head/{id}`，不解码表头（§3.8）。
- **catalog 缓存**：每个元数据节点用 `watch(prefix("c/"), InitialSnapshot)` 维护内存缓存（阶段 1；单机直接读 redb）；收到 `Compacted` 时全量重建。

### 3.2 快照隔离（已决 MD10）

- **读**：查询开始时对涉及的所有表做一次 `get_many(t/head/..)`，得到同一 revision 上的一组表头，整个查询固定使用（存储 r3.15 §9.2）。
- **写**：记下 `base_version`（存储 r3.15 `PendingCommit.base_version`），提交时基于最新表头做冲突检测。
- **隔离级别**：默认快照隔离（SI）。看不到其他事务未提交的写入。
- **提交后 read-your-writes（已决）**：本会话已经提交的行，随后在本会话中的点查必须读到。实现上，会话在提交成功后重新绑定到新的表头 / Snapshot，再做后续点查；不得一直沿用提交前的快照以致看不到自己刚提交的行。可选的可串行化校验仍按 MD10，在阶段 2（D7）按语句选择；阶段 1 已交付按 PK 的 UPSERT / UPDATE / DELETE（D8），不再把 DML 本身留到阶段 2。

### 3.3 并发提交：协议与冲突矩阵

**提交协议**（存储 r3.15 §5.5 的分布式推广；批次组装见 §7.3）：

```text
1. 写入方（单机：本进程；分布式：计算节点）写完 Segment 与 Manifest，产出 PendingCommit
2. 元数据节点上的 Committer（存储实现）：
   a. 读最新表头 (v, path, data_epoch)                            // Linearizable
      若 expected_data_epoch != 当前 data_epoch → 返回 Conflict，不 rebase、不重试（注 1）
   b. v == base_version → 跳到 d
   c. 读 base_version+1 .. v 的 Snapshot（快照缓存），按下方冲突矩阵与 §3.4 判断：
      冲突 → 返回 Conflict；不冲突且 data_epoch 未变 → rebase
   d. 生成 Snapshot v+1 并 put（PutMode::Create，唯一文件名）
   e. extras = TxnManager.commit_extras(h) ⊕ 调用方 extras
      MetaStore.write_batch([
        Expect(t/head/{t} == B),  Put(t/head/{t} = (v+1, path', data_epoch')),
        extras.expects...,  // 必须含 Expect(x/lbl == txn)（若有 label）、Expect(x/txn == PREPARE 原始字节)
        extras.writes...    // 含 Put(x/txn = VISIBLE) 及接入附加写入
      ])                                                          ← 提交点（阶段 1 Unique 的索引根也在此批次发布，§3.10.2）
   f. 表头冲突由 Committer 内部 rebase 重试（上限 commit_max_retries = 10），且仅当 data_epoch 未变；
      data_epoch 已变 → Conflict（1105 / HY000），不重试；
      Unique 冲突（rebase 后对照新索引根发现）返回 Unique 冲突，不作为成功重试；
      extras 冲突 → PreconditionFailed，不重试（§7.3）
```

Iceberg 规范同样说明重试时只需重写清单根，manifest 写一次即可复用。

**操作分类**（与存储 r3.15 §3.4 `CommitOp` / §5.3 `SnapshotOp` 对应）：

| 操作 | `CommitOp` / `SnapshotOp` | 来源 | 对文件集合的影响 |
| --- | --- | --- | --- |
| APPEND | `Append{manifest}` / `Append{txn, label}` | INSERT、Stream Load、`FILES()`、COPY INTO、Routine Load | 只新增 |
| OVERWRITE | `Truncate`；阶段 1 起 `INSERT OVERWRITE`、分区替换（`SnapshotOp` 需扩展，§3.4） | TRUNCATE、INSERT OVERWRITE、DROP PARTITION | 删除目标范围全部文件，可能新增 |
| COMPACTION | `Replace{remove, add}` / `Replace{reason}` | 数据 Compaction、Manifest 合并（存储 r3.15 §6.5） | 删除一组输入、新增等价输出，数据不变 |
| PK UPSERT / UPDATE / DELETE | 行存 `Append` / `Replace`（RowSegment + PkIndex，存储 r3.15 §6.7） | 阶段 1 按主键的 UPSERT / UPDATE / DELETE | 写出新的行存记录或墓碑；唯一性在同一 `write_batch` 检测 |
| DELETE/UPDATE（列存） | 阶段 2（DelVector） | 列存表上的 DELETE、UPDATE | 为已有列存 Segment 新增 / 替换 DelVector |
| SCHEMA | 不产生 Snapshot，改 `c/tb` 的 `schema_version` | ALTER TABLE | 不改文件 |

**冲突矩阵**（行 = 正在提交的事务 T；列 = T 的 `base_version` 之后已提交的操作 C；“范围”= 分区集合，见 §3.4）：

| T \ C | APPEND | OVERWRITE | COMPACTION | PK DML | DELETE/UPDATE（列存） | SCHEMA |
| --- | --- | --- | --- | --- | --- | --- |
| **APPEND** | ✅ rebase | ❌ Conflict¹ | ✅ rebase | ✅ rebase⁷ | ✅ rebase | ⚠️ 兼容则 rebase，否则冲突² |
| **OVERWRITE** | ⚠️ 目标范围内有新增文件则冲突³ | ⚠️ 范围相交则冲突 | ✅ rebase⁴ | ⚠️ 范围相交则冲突 | ⚠️ 范围相交则冲突 | ⚠️ 同 APPEND |
| **COMPACTION** | ✅ rebase | ❌ 任一被替换 Manifest / 文件已不在最新快照则放弃⁵ | ❌ 输入相交则放弃⁵ | ❌ 输入文件被行存提交替换则放弃⁵ | ❌ 输入有新 DelVector 则放弃 | ⚠️ 兼容则 rebase |
| **PK DML**（阶段 1） | SI ✅ rebase；同一 unique key 则 Unique 冲突⁷ | ❌ 触及范围被覆盖则冲突 | ❌ 触及文件被重写则冲突 | 同一 key → Unique 冲突⁷；否则 rebase | ⚠️ 触及同一逻辑行则冲突 | ⚠️ 同 APPEND |
| **DELETE/UPDATE**（阶段 2，列存） | SI ✅；可串行化：读取范围内有新增则冲突⁶ | ❌ 触及文件被删除则冲突 | ❌ 触及文件被重写则冲突 | ⚠️ 触及同一逻辑行则冲突 | ⚠️ 触及同一文件则冲突 | ⚠️ 同 APPEND |
| **SCHEMA** | ✅ | ✅ | ✅ | ✅ | ✅ | ❌（DDL 串行） |

注：
1. **已决（P-c）**：TRUNCATE / 整表 OVERWRITE 推进 `data_epoch + 1`，**不得**走「先覆盖、后追加」。须区分两类 APPEND：（a）**TRUNCATE / OVERWRITE 之前就开始的进行中事务**：提交时若 `expected_data_epoch` 与当前表头不一致，必须返回 `Conflict`（`1105` / `HY000`），**不重试、不得 rebase**，以免把行写回已清空或已覆盖的表；（b）**上述操作已提交之后新开始的追加**：会带上新的 `data_epoch` 与 `base_version`，与当前表头一致，按普通 APPEND 绑定当时的 Snapshot，不落入「进行中事务跟在 OVERWRITE 后 rebase」这一格。仅当 `expected_data_epoch` 与当前表头一致时，才允许重新绑定最新 Snapshot。
2. “兼容”指 T 的写入 schema 可无损映射到新 schema（例如只新增了可空列），否则报元数据已变更，由客户端重试。
3. **已决 MD9**：OVERWRITE 遇到目标范围内的并发追加时失败，由用户重试，不静默覆盖并发数据。
4. COMPACTION 不改数据，OVERWRITE 删除整个范围时连同合并产物一起删除即可。
5. 与存储 r3.15 §5.5 第 3 步“remove 中的 Manifest 必须全部仍在 v 的列表中”一致；与 Iceberg 规范“a change that rewrites files can be applied to a new table snapshot if all of the rewritten files are still in the table”一致。放弃代价低，不重试。
6. INSERT 与 UPDATE / DELETE / MERGE 是否冲突，取决于是否作用于同一组文件。
7. 阶段 1 按 PK 的 UPSERT / UPDATE / DELETE 走行存可见性（同一 Snapshot 内同一主键的最新记录胜出，见存储 r3.15 §6.7.4），唯一性在与表头同一 `write_batch` 检测。撞键返回 Unique 冲突（`1062` / `23000`），**不**映射为通用 `Conflict`（`1105` / `HY000`）。`data_epoch` 变化仍走通用 Conflict，且不重试。

**提交热点与服务端攒批**：同一张表的高频小写入会在表头上互相冲突重试。缓解：分布式下同一张表的提交路由到固定的元数据节点（按 `table_id` 对存活元数据节点做一致性哈希），由它排队，把同一时刻的多个 APPEND 合成一个 Snapshot、一次提交（服务端攒批，阶段 1，架构决策文档第 7 节）。路由只是性能优化，失效时多个提交者并存，正确性由 `Expect` 保证。

### 3.4 分区级冲突检测（MD7 的细节；待与存储共同确认）

版本仍是表级（一个表头、一次提交），只在冲突检测时按分区判断“范围是否相交”。MVP 只有默认分区（`DataFileEntry.partition_id = None`），以下规则退化为表级，**与存储 r3.15 现行行为完全相同**。

**需要的信息与来源**：

| 信息 | 存储 r3.15 现状 | 建议 |
| --- | --- | --- |
| 每次提交新增了哪些分区的文件 | `ManifestRef.added_in_version` 能找到某版本新增的 Manifest，但 `ManifestRef` 只有 `buckets`，没有分区 | **P-1**：`ManifestRef` 增加 `partitions: Vec<PartitionId>`（与 `buckets` 同理，写 Manifest 时汇总），MVP 为空列表 = 默认分区 |
| 每次提交删除了哪些 Manifest | 由“父 Snapshot 的 `manifests` − 本 Snapshot 的 `manifests`”推导 | 不新增字段；Committer 已缓存近期 Snapshot（存储 r3.15 §5.5 第 3 步） |
| OVERWRITE 的目标范围 | `SnapshotOp` 只有 `Create \| Append \| Replace{reason} \| Truncate` | **P-2**：阶段 1 增加 `Overwrite { txn, label, partitions: Option<Vec<PartitionId>> }`（`None` = 整表），`Truncate` 视为 `Overwrite { partitions: None }` |
| 被替换的分区（COMPACTION / Manifest 合并） | 可由被删除 Manifest 的 `partitions` 得到 | 依赖 P-1 |

**算法**（Committer 内，存储实现，规则由本节与 §3.3 定义）：

```text
touched(C)  = ∪ partitions(m) for m in C 新增的 Manifest（added_in_version == C.version）
            ∪ ∪ partitions(m) for m in C 删除的 Manifest
target(C)   = OVERWRITE 时为其 partitions（None = 全部分区），其余操作为 touched(C)
相交(T, C)  = target(T) ∩ target(C) ≠ ∅（任一方为“全部分区”时恒为相交）
对 base_version+1..v 的每个 C，按 §3.3 冲突矩阵 + 相交(T, C) 判定
```

- **P-3**：DROP PARTITION 实现为一次 `Overwrite { partitions: [p] }` 提交，与 `c/tb` 中分区定义的修改放在同一个写批次（表头 `Expect` + `Put c/tb`）。按注 1，推进 `data_epoch` 时，进行中向该表（含分区 p）追加的事务返回 `Conflict`，不得 rebase。
- **P-4**：规则用一份共享的测试向量（`(T, C, 分区集合) → 期望结果`）同时驱动存储的 Committer 测试和本文 D5 验收，避免两边理解不一致。
- 代价：只读 `base_version+1..v` 之间的 Snapshot，通常只有几个，且在快照缓存中。

### 3.5 多表事务（已决 MD8：L1 + L2）

| 级别 | 内容 | 落点 |
| --- | --- | --- |
| L0 | 每条语句单表提交（MVP 现状） | MVP |
| L1 | 一致的多表快照读：`get_many` 在同一 revision 读多个表头 | 阶段 0 起具备 |
| L2 | 原子多表提交：一个写批次中对多张表头各一个 `Expect` + `Put`，冲突检测逐表做 | 阶段 1 内部 API（MV 刷新、INSERT OVERWRITE 换分区、跨表导入），SQL 不暴露；受 §1.7 上限约束 |
| L3 | 交互式多语句事务 | 推迟到阶段 2 之后视需求 |

### 3.6 TxnManager（回答接入 M5；归属已确认）

#### 3.6.1 归属（已确认）

- **trait、`TxnRecord`、txn / label 键编码放在 `ferrolap-catalog`**，由**元数据工程师**负责。架构师已确认，项目经理已拍板（存储 r3.15 §3.6.3、§11.1 A1）。默认实现 `MetaTxnManager` 只依赖 `MetaStore`，阶段 1 换 openraft 时不必改。
- **导入是 label 语义的需求方**（作用域、保留期、状态机、`Label Already Exists` 响应）；存储是 GC 保护与维护任务事务的需求方。不放存储：存储不应知道 label 的作用域与保留期；不放导入层：Compaction / Manifest 合并也要登记事务（存储 r3.15 P11），GC 要读它，存储不能依赖导入 crate。
- **调用方**：接入层（Stream Load、`FILES()`、COPY INTO、Routine Load）、会话层的 INSERT / 后续 DML、存储后台的 Compaction 与 Manifest 合并（调用 `begin`）、存储的 Committer（只接收 `commit_extras` 返回的 `CommitExtras`，**不依赖** `TxnManager` 本身，便于 `MemEngine` 与单元测试不带事务记录提交）。
- TxnManager 负责：TxnId 分配、label 预占与查重、事务记录与状态机、超时中止、启动恢复、GC 安全点、过期清理。label 的用户语义采纳接入草案 §3.1、§3.3，由 TxnManager 实现；响应映射由接入层负责。

#### 3.6.2 事务记录与状态机

状态名与存储 r3.15 §5.8、接入草案 §3.2 统一为 **PREPARE / PREPARED / VISIBLE / ABORTED**。

```rust
pub(crate) struct TxnRecord {                  // x/txn/{txn_id} 的值（元数据定义）；紧凑 JSON，字段按此顺序编码（§1.9）
    pub format_version: u32,            // 首字段；阶段 0 = 1；未知版本解码报错
    pub txn_id: TxnId,
    pub db_id: DbId,
    pub tables: Vec<TableId>,
    pub label: String,                  // 无 label 为空串 ""（不用 Option）
    pub kind: TxnKind,                  // Insert | StreamLoad | Files | Copy | RoutineLoad | Compaction | ManifestMerge | Internal；Upsert | Delete | RowCompaction 阶段 1 启用，阶段 0 不生成
    pub state: TxnState,                // PREPARE | PREPARED | VISIBLE | ABORTED（PREPARED 预留给 2PC，阶段 0 不实现）
    pub owner: TxnOwner,                // {node_id: u64, incarnation: u64}；单机为本进程
    pub start_ms: u64,                  // 事务开始时间（Unix 毫秒）；JSON 键名同名，不用 created_at_ms
    pub deadline_ms: u64,               // 超时截止时间（Unix 毫秒）；JSON 键名同名
    pub finish_ms: u64,                 // 未结束为 0（不用 Option）
    // MetaStore JSON v1 已冻结，保留此字段。持久化 VISIBLE 时写空数组。
    // 读方不得依赖此字段，已发布版本以表头和最终 CommitResult 为准。
    pub committed: Vec<(TableId, Version)>,
    pub reason: String,                 // ABORTED 时填写，其余为空串 ""
    pub ext: Vec<u8>,                   // 线上为 base64 字符串；接入层自定义（来源信息、统计等），元数据不解析；无则为空。JSON 中编码为标准字母表、带填充的 base64 字符串（RFC 4648 §4；空为 ""），解码拒绝非规范填充与非零尾位
}

pub struct TxnOwner {
    pub node_id: u64,
    pub incarnation: u64,
}

pub struct LabelRecord {                // x/lbl/{db}/{label} 的值
    pub format_version: u32,            // 首字段；阶段 0 = 1
    pub txn_id: TxnId,
}
```

“无值”的判定一律看零值：`label == ""` 表示没有 label，`finish_ms == 0` 表示未结束，`reason == ""` 表示无中止原因；因此用户提交的 label 不得为空串（`begin` 校验）。

**v1 线格式（与 PR #6 的 `ferrolap-catalog/src/record.rs` 一致）**：
- `TxnRecord` 的 JSON 键按此顺序：`format_version`、`txn_id`、`db_id`、`tables`、`label`、`kind`、`state`、`owner`、`start_ms`、`deadline_ms`、`finish_ms`、`committed`、`reason`、`ext`。时间键名是 `start_ms` 与 `deadline_ms`（结构体字段同名，均为 `u64` Unix 毫秒），不是 `created_at_ms`。
- `state` 的字符串值：`"PREPARE"`、`"PREPARED"`、`"VISIBLE"`、`"ABORTED"`（大写，不接受旧的小写名，也没有 `Unknown`）。
- `kind` 的字符串值（snake_case）：`"insert"`、`"stream_load"`、`"files"`、`"copy"`、`"routine_load"`、`"compaction"`、`"manifest_merge"`、`"upsert"`、`"delete"`、`"row_compaction"`、`"internal"`。其中 `upsert` / `delete` / `row_compaction` 阶段 1 启用，阶段 0 不生成，但编码保留。
- `owner` 编码为对象 `{"node_id":..,"incarnation":..}`；`committed` 编码为对象数组 `[{"table":..,"version":..}]`，每项对应 `(TableId, Version)`，无提交时为 `[]`。
- `ext` 编码为 RFC 4648 §4 标准字母表、带 `=` 填充的 base64 字符串，空为 `""`；解码要求规范形式（拒绝缺填充、多余填充和非零尾位），因此 encode → decode → encode 字节不变。
- `LabelRecord` 为 `{"format_version":1,"txn_id":..}`。
- 解码直接反序列化为带 `deny_unknown_fields` 的结构，重复键、未知键与未知 `format_version` 都报错。

状态迁移：`PREPARE → VISIBLE`（提交批次中）、`PREPARE → ABORTED`（失败 / 取消 / 超时 / 重启 / 所属节点失联）、`PREPARE → PREPARED → VISIBLE | ABORTED`（2PC，阶段 1）。终态记录不可再变。`x/run/` 索引只包含 **PREPARE** 事务；进入 PREPARED / 终态时从该索引删除。

#### 3.6.3 接口（与存储 r3.15 §3.6.3 对齐，并保留接入所需方法）

```rust
// ferrolap-catalog
#[async_trait]
pub trait TxnManager: Send + Sync {
    /// 分配 TxnId，写 x/txn/{id} = PREPARE{start_ms, deadline_ms, kind, tables}，并写入 x/run/。
    /// 带 label 时同批预占 x/lbl/{db,label}（Expect 不存在或指向 ABORTED 事务）。
    /// label 已被占用 → AlreadyExists(Label { db, label, existing_txn, existing_state })，retryable=false。
    async fn begin(&self, req: BeginTxn) -> Result<TxnHandle>;

    /// 给 Committer 用的附加条件与写入，必须同时包含：
    ///   Expect(x/lbl/{db}/{label} == txn)（若有 label；label 已在 begin 预占，不能再用“不存在”）
    ///   Expect(x/txn/{id} == 本 handle 持有的 PREPARE 原始字节)
    ///   Put(x/txn/{id} = VISIBLE{...})、Delete(x/run/...)、Put(x/exp/...)
    fn commit_extras(&self, h: &TxnHandle) -> CommitExtras;

    /// 提交成功后的内存状态更新（事务状态已随提交批次更新）。
    /// 参数用本 crate（ferrolap-catalog，txn.rs）的 CommittedVersion，catalog 因此不依赖 storage-api 的 CommitResult。
    fn on_committed(&self, h: TxnHandle, v: &CommittedVersion);

    /// 置 ABORTED{reason}；Expect 仍为 PREPARE，已 VISIBLE 的不改
    async fn abort(&self, h: TxnHandle, reason: AbortReason) -> Result<()>;

    /// 状态为 PREPARE 的事务中最早的 start_ms；无则 None（GC 用，存储 r3.15 §5.7）。
    /// 只统计 PREPARE，不含 PREPARED。
    async fn oldest_active_start(&self) -> Result<Option<SystemTime>>;

    /// PREPARED（2PC）事务引用的 Manifest，GC 把它们加入可达集合（存储 r3.15 §5.8）。
    /// 阶段 0 恒为空。
    async fn prepared_manifests(&self, table: TableId) -> Result<Vec<String>>;

    /// 启动恢复：PREPARE → ABORTED("server restarted")；尚未过期的 PREPARED 保留。
    /// 随后（或同一过程中）调用 `reap_expired`，过期的 PREPARED 仍回滚。
    async fn recover_on_startup(&self) -> Result<u64>;
    /// 后台超时回收：超过 deadline 的 PREPARE、以及超过 prepared_deadline 的 PREPARED
    /// → ABORTED("timeout")；并清理到期的终态记录（§3.7）
    async fn reap_expired(&self, now: SystemTime) -> Result<u64>;

    // ---- 给接入层保留 ----
    async fn get(&self, txn: TxnId) -> Result<Option<TxnInfo>>;
    async fn by_label(&self, db: DbId, label: &str) -> Result<Option<TxnInfo>>;   // SHOW LOAD、重试判定
    /// 解释提交返回的 PreconditionFailed 落在 x/txn 或 x/lbl 上的含义：
    /// 已 VISIBLE（重放成功）/ 已 ABORTED（被中止）/ label 已被他人复用
    fn classify_conflict(&self, h: &TxnHandle, key: &MetaKey, actual: Option<&Bytes>) -> TxnConflict;
}

pub struct BeginTxn {
    pub db: DbId,
    pub tables: Vec<TableId>,
    pub kind: TxnKind,
    pub label: Option<String>,          // 只有导入类有；None 时由接入层自行生成并传入（接入草案 U1），或不设 label。这是 API 入参；编码 TxnRecord 时 None 编码为空串 ""
    pub timeout: Duration,              // 按 kind 取默认值并受上限约束
    pub ext: Bytes,
}

// ferrolap-common（PR #6 骨架）
pub struct Version(pub u64);            // 表版本号；catalog / storage 共用

// ferrolap-catalog，txn.rs（架构师已定）
pub struct CommittedVersion {
    pub table: TableId,
    pub version: Version,
    pub snapshot_path: String,          // 相对存储根
}
// ferrolap-storage-api，commit.rs：impl From<&CommitResult> for CommittedVersion
// （storage-api 依赖 catalog，满足孤儿规则；Committer 的 CommitResult → on_committed 入参）

// ferrolap-catalog 定义，ferrolap-storage-api 再导出（pub use），与存储 r3.15 §3.6.3 一致。
/// 与存储 r3.15 §3.4 相同的形状：用类型限制 expects 只能是条件、writes 只能是写
pub struct CommitExtras {
    pub expects: Vec<MetaExpect>,
    pub writes: Vec<MetaWrite>,
}
pub struct MetaExpect { pub key: MetaKey, pub expected: Option<Bytes> }
pub enum MetaWrite { Put { key: MetaKey, value: Bytes }, Delete { key: MetaKey } }
```

- **事务查询**（架构师决定，选项 B）：`get` / `by_label` 返回 `TxnInfo`。其字段为 `label: Option<String>`、`reason: Option<String>`、`finish_ms: Option<u64>`、`ext: Vec<u8>`，其余字段与 `TxnRecord` 一致，省略 `format_version`。`TxnRecord` 是 catalog 内部的线格式结构体，`TxnManager` API 不暴露 `TxnRecord`，将来升级 `format_version` 不影响 API。在转换到 API 时，只有 `From<TxnRecord> for TxnInfo` 将 `label`、`reason` 的 `""` 和 `finish_ms` 的 `0` 转成 `None`；无反向转换。
- **label 已占用**：`begin` 返回 `AlreadyExists(Label { db, label, existing_txn, existing_state })`，`retryable=false`。MySQL 映射为 **1105 / HY000**，消息为 `label '<label>' already used by txn <id> (<state>)`。Stream Load HTTP 返回 `Label Already Exists`，`ExistingJobStatus` 按接入设计 §3.3 映射。
- **2PC（已推迟到阶段 1）**：现有 `prepare(&TxnHandle)` 是阶段 1 占位，排除在 M1 接口冻结范围之外。阶段 1 改为 `prepare(h, pending)`，由 `pending` 携带待提交内容与 Manifest 引用，并记录 `prepared_deadline`（存储 §5.8）。
- **label 复用 ABORTED 的条件写**：`begin` 读到 `x/lbl` 指向旧事务且旧事务为 ABORTED 时，批次为 `[Expect(x/lbl == 旧 LabelRecord 原始字节), Expect(x/txn/{旧} == 旧记录原始字节), Put(x/lbl → 新), Put(x/txn/{新} = PREPARE), Put(x/run/..)]`；旧事务记录保留到自己的过期时间。
- **Committer 只认识表头**：label、事务状态由 `commit_extras` 提供，Committer 不再自己写 `txn` / `label` 键（已与存储 r3.15 §3.4、§5.5、§11.1 A2 / 导入侧 S2 对齐，见【S18】）。因此提交结果不明时，Committer 自己能回读判定的只有表头（见下一节「结果未知」）；`TRUNCATE` 等提交的 extras 不带事务记录，更没有 `x/txn/{id}` 可读。
- **已发布版本**。持久的 `VISIBLE` 记录不写具体版本，`committed` 保持为空。表头和 Committer 最终返回的 `CommitResult` 是已发布版本的唯一权威。列存 Committer 在内部根据 `commit_max_retries` 处理表头冲突与 rebase（存储 §5.5）。保留 `commit_extras(&TxnHandle)`，`on_committed` 只更新内存状态和指标，其 `CommittedVersion` 来自最终的 `CommitResult`。MetaStore JSON v1 已冻结，保留 `TxnRecord.committed` 字段，读方不得依赖它。

#### 3.6.4 超时、中止与恢复

- `deadline_ms = start_ms + min(timeout, 上限)`。按事务种类取值（存储 r3.15 §5.8，P-a）：INSERT / `FILES()` 默认 `query_timeout`（300s），上限 `txn_timeout = 30m`；Stream Load 默认 **10 分钟**，上限 `stream_load_max_timeout = 30m`（请求头超过上限则截到 30m 并警告）；Compaction / Manifest 合并用 `txn_timeout`。数据接入已确认：导入 / 事务超时默认 10 分钟、上限 30 分钟；**3 天只是 label 保留期，不是超时上限**。以这一理解为准。
- **`prepared_deadline`（存储 r3.15 A-10 / P-d）**：阶段 1 的 2PC 在 `prepare` 时写入。值为 prepare 时刻加上该事务剩余的 `txn_timeout`，且不超过从 `begin` 起算的 `stream_load_max_timeout`（30 分钟）。因此 2PC 不会把“最长事务超时”抬到超过 30 分钟，启动宽限期检查不必另加一项。
- **`reap_expired`**（单机：本进程 `background` 调度组，间隔初始值 60 秒，与存储 r3.15 §5.8 一致；集群：持有 `sys/owner/meta-janitor` 租约的那个元数据节点）必须同时处理两类超时：已过 `deadline` 的 PREPARE，以及已过 `prepared_deadline` 的 PREPARED，均置为 `ABORTED("timeout")`。PREPARE 扫描 `x/run/`，批次为 `[Expect(x/txn == PREPARE 原始字节), Put(x/txn = ABORTED{reason}), Delete(x/run/..), Put(x/exp/..)]`；（集群）`owner` 节点已不存在 / incarnation 不同的 PREPARE 同样中止。PREPARED 不在 `x/run/`，扫描结构阶段 1 与存储对齐（例如 prepare 时写入到期索引），批次 `Expect` 为 PREPARED 原始字节。同一方法也扫描 `x/exp/` 做终态清理（§3.7）。
- **防僵尸提交**：被中止事务的持有者稍后提交时，`Expect(x/txn == PREPARE)`（或 2PC 的 `Expect(PREPARED)`）不满足，整批不生效。
- **结果未知**（`OutcomeUnknown`）分两层判定，两层结论一致，只是依据不同：
  - **阶段 0 Committer 以回读表头为准**（单机；存储 r3.29 §5.5「提交结果不明时的回读」）。表头与 `VISIBLE` 事务记录在同一个 `write_batch` 里写入（G1），所以表头等于本轮写入的新值即已生效，等于本轮 `Expect` 的旧值即未生效。已生效按提交成功返回；未生效返回可重试的 `Internal`，Committer 本轮不重放，由调用方 `abort` 事务（该 `abort` 同时封堵迟到的原批次，见上「防僵尸提交」）后重新发起；回读失败或表头与二者都不符返回不可重试的 `Internal`（结果不明）；表头不存在返回 `TableNotFound`。只对 `OutcomeUnknown` 回读，`Timeout` / `Unavailable` / `TooLarge` 是确定未生效，不回读。
  - **事务层与集群形态重读 `x/txn/{id}`**（保留，不因阶段 0 的做法而取消）：VISIBLE → 成功；PREPARE → 可以重试同一提交（由调用方以同一 label 或重新发起语句完成，不在同一次 Committer 调用内重放）；PREPARED 且未过期 → 可走 2PC 提交路径；ABORTED → 失败。集群里多个提交者不共享同一把表级提交锁，回读表头可能遇到别的提交者已推进的表头，须用这条规则判定。

#### 3.6.5 TxnId 的保证（回答接入 M4）

- 由 `next_id(IdSequence::Txn, n)` 从计数器 `id/txn` 分配。**唯一、永不复用；在分配顺序上严格递增**：计数器推进与普通写一样持久化（单机 redb `Immediate`；集群为已提交日志项），先持久化再返回，所以进程重启、leader 切换都不会回退。
- **以上保证适用于所有 `id/*` 序列**，包括 `IdSequence::Table`（§3.1，存储「无主表前缀」GC 依赖它）。单机 redb 推进 `id/*` 的事务**必须用 `Durability::Immediate`**（redb 默认值），不得为性能改为 `Eventual` / `None`，否则崩溃后计数器可能回退，导致 id 被复用。集群中各节点预取的 ID 段在计数器推进的日志项提交后才可使用；节点崩溃只丢弃未用完的段，形成空洞，不会复用。`MemMetaStore`（`mem-store` feature）重启后计数器从头开始，只能用于单进程测试，**只能与 memory 对象存储搭配**：工厂或启动检查必须拒绝「`MemMetaStore` + 持久对象存储（本地盘 / S3 / MinIO 等）」的组合，并在 rustdoc 中写明（架构师已定）。**DROP 不回收 id**：DROP TABLE / DROP DATABASE 之后，`table_id` / `db_id` 永不再分配给新对象；同名重建得到新 id。将来若提供 `RECOVER TABLE`，恢复的是同一张表（同一 id、同一前缀，取自 `g/drop/` 回收期内的记录），不算复用；回收期内前缀因在 `g/drop/` 中而不会被「无主表前缀」GC 删除。
- **允许空洞**：分配后未使用、批量预取未用完、`next_id` 结果未知后重试，都会跳号。
- **不保证时间序或提交序**：集群中各元数据节点可批量预取 ID 段，不同节点上 TxnId 的使用顺序与时间不一致。**任何逻辑都不得用 TxnId 大小推断先后**，先后以表 `version` 与事务记录的时间字段为准。
- 灾备恢复（阶段 3，§8.6）从备份恢复元数据时，所有 `id/*` 计数器统一前移一个安全量（数值待定），以维持“永不复用”。

### 3.7 label 与事务记录的过期清理（回答接入 M3）

- **由元数据清理，不由接入层清理，不用 KV TTL**。原因：清理必须与 label 复用、DROP 级联、GC 安全点使用同一套条件写规则；为每个 label 建租约会让租约数量随导入次数增长。由 `TxnManager::reap_expired` 执行。
- **保留期**（事务进入终态时在同一批次写 `x/exp/{finish_ms + keep}/{txn_id}`）：
  - **有 label** 的事务：默认 **3 天**（MVP v2 §7.2 已定），可配置。ABORTED 的 label 立即可复用，记录同样保留 3 天供 `SHOW LOAD` 查询。
  - **无 label** 的事务（INSERT、Compaction、Manifest 合并等维护任务）：终态建议保留 **1 小时**，便于 `SHOW` 排查（存储 r3.15 §5.8 的建议，本文采纳）。
- **清理任务**：按 `x/exp/` 的 key 顺序扫描 `expire_ms < now` 的项，每批操作数 ≤ 1024（与 `meta_batch_max_ops` 一致；建议每批最多 200 个事务）：删除 `x/txn/{id}`、`x/exp/..`；若 `x/lbl/{db}/{label}` 仍指向该事务，加 `Expect(x/lbl == 原始字节)` 后删除，否则不动 label。批次 `Conflict`（并发复用 label）时重读后重做该批。`l/copyexp/` 按同样方式清理 COPY 去重记录，保留期由接入层定义。
- **对提交延迟的影响**：清理批次与提交共用 redb 单写者 / Raft 日志，所以限速：每批之间至少间隔 100 ms，单轮最多 5 秒（初始值，待 D1 压测）；运行在 `background` 调度组。即使每天 100 万次导入，每秒平均只需清理约 12 个事务（简单换算，非实测），远低于限速上限。

### 3.8 DROP 的级联清理（回答接入 M7）

基本原则：**ID 永不复用**（§3.6.5），所以以 `db_id` / `table_id` 为前缀的残留记录不会被新对象误认，可以安全地延迟清理；必须同步完成的只有“让名字可复用”和“阻止进行中的工作继续生效”。

**DROP TABLE**（Issue #25，选项 2 已定）：DDL 层先按表名解析出 `TableId`，用该 ID 加载 `TableHead`，再用 storage-api 的前缀提取辅助函数（如 `prefix_from_snapshot_path`）从 `snapshot_path` 取得对象实际所在的表前缀，随后调用 `drop_table(db, table: TableId, storage_prefix: &str)`。参数 `table` 必须是 DDL 层读取该表头时使用的同一个 `TableId`。表头缺失、读取或解码失败，或路径无法提取合法前缀，均返回 `Internal`，不使用 `PathLayout` 重算。

catalog 不解码表头。它在写入前校验 `storage_prefix` 非空且符合存储 §5.1 的表前缀形态，校验失败返回 `Internal`。校验通过后同批写入 `g/drop/{t}`，并按键删除 `c/tbn`、`c/tb` 和 `t/head`（受 §1.7 上限）：

```text
[ Expect(c/tbn/{db}/{name} == 参数 table 的 TableId 原始字节),  Delete c/tbn/{db}/{name},  Delete c/tb/{t},
  Expect(t/head/{t} == 当前原始字节),            Delete t/head/{t},
  Put g/drop/{t} = {db_id, dropped_ms, storage_prefix},
  对每个目标为 t、状态不是 STOPPED/CANCELLED 的 Routine Load 作业：
      Expect(l/rl/job/.. == 原始字节),  Put(state = CANCELLED, epoch + 1, reason = "table dropped") ]
```

其中 `{t}` 为参数 `table`，`{name}` 为该 ID 对应的规范化表名。若提取前缀后、提交批次前旧表被删除且同名新表已创建，`c/tbn/{db}/{name}` 将指向新 ID，名称映射的 `Expect` 不满足，整批失败。新表元数据保持原样，本批次不会写入携带旧前缀的 DROP 墓碑。

| 对象 | 处理 |
| --- | --- |
| 进行中的导入 / INSERT | 提交批次中的 `Expect(t/head)` 因 key 不存在而失败，返回“表已删除”；事务由提交方或后台任务置 ABORTED（接入草案 §4.3 S10） |
| Routine Load 作业 | 同批置为 CANCELLED 并 `epoch + 1`；在途任务的 `Expect(epoch)` 失败，不会再提交（接入草案 §11.2） |
| `l/rl/prog/`、作业记录 | 作业保留期满后由清理任务删除 |
| `x/txn/`、`x/lbl/` | 不立即删除，按自身 3 天过期（§3.7）；`SHOW LOAD` 在保留期内仍可查到 |
| `l/copy/{t}/..` | 后台任务处理 `g/drop/{t}` 时按前缀分批删除 |
| `c/sch/{t}/..`、`t/pin/{t}/..` | 同上（pin 绑定租约，通常已自行消失） |
| 对象存储文件 | 存储 GC 在 `snapshot_retention` 之后按 `storage_prefix` 删除（存储 r3.15 §5.7），完成后删除 `g/drop/{t}` |

**DROP DATABASE [IF EXISTS] [FORCE]**（Q-T14，架构师 2026-11-21 定稿）：

- 库不存在且指定 `IF EXISTS` 时成功。空库（没有仍可见的表）可以直接删除。
- 第一批写入前先判断是否有仍可见的表。非空库未指定 `FORCE` 时整句失败，不写任何批次、不删除名字、不进入 `Dropping`。返回 `ErrorKind::Internal`（1105 / HY000，`retryable=false`），文案为 `database '<name>' is not empty; drop the tables first or use FORCE`。1064 仅用于语法错误。MVP 无 `RECOVER`，此规则用于避免不可恢复的误删。

未指定 `FORCE` 时，实现必须保证判空与进入 `Dropping` 的第一批写入在并发建表下仍满足同一条件：提交时若已有仍可见的表，须返回上述非空库错误，第一批不得提交，库不得进入 `Dropping`，避免跳过这些表的清理。删库先读取 `Normal` 库的 `c/db` 原始字节，再判空，第一批用这些字节作 `Expect(c/db)`。并发建表在发布表的同一批递增 `table_epoch`（§3.1），若先提交，就会使删库的 `Expect(c/db)` 失败。冲突后重读库元数据。同一 ID 的库仍为 `Normal` 时，无 `FORCE` 则重新判空，有仍可见的表就返回上述非空库错误，仍为空则用重读的字节重试。带 `FORCE` 时，同一 ID 的库仍为 `Normal` 就重试第一批。

带 `FORCE` 时逐表执行 DROP TABLE，再删库。清理沿用以下多批次流程，可中断、可续做。空库直接进入删库流程，无需逐表清理。

1. 第一批：`Expect(c/db/{db} == 读到的 state 为 Normal 的原始字节)`、`Expect(c/dbn/{name} == db_id)`、`Delete c/dbn/{name}`（名字立即可复用，新库得到新的 `db_id`）、`Put c/db/{db}.state = Dropping`、`Put g/dropdb/{db}`。删库第一批先提交时，之后的建表会因 `CREATE TABLE` 第 0 项的 `Expect(c/db)` 失败。
2. 后台任务在 `FORCE` 路径逐表执行上面的 DROP TABLE 流程（先从当前表头取得实际表前缀，再执行写批次）；把库内剩余的 Routine Load 作业置为 CANCELLED；删除库内 Stage（`c/stage/`、`c/stagen/{db}/..`；内部 Stage 的对象前缀交给 GC，接入草案 §10.1）。
3. 最后一批：`Delete c/db/{db}`、`Delete g/dropdb/{db}`。
4. 流程中断后，后台任务扫描 `g/dropdb/` 续做；`Dropping` 状态的库对用户不可见。M2 使用内存后端，续做限于同一进程。后续支持重启恢复的后端在后台任务启动时扫描 `g/dropdb/` 接续清理。

`RECOVER TABLE / DATABASE`：MVP 不提供（MVP v5 DROP 语义）。若阶段 1 增加 `RECOVER`，再评估非空库无 `FORCE` 时是否可进入回收期。

### 3.9 GC 安全点与参数（已决 MD12）

GC 由存储层执行（存储 r3.15 §5.7、§5.8），元数据提供“哪些是安全的”：

| 输入 | 来源 | 含义 |
| --- | --- | --- |
| 当前表头 | `t/head/{t}` | 当前 Snapshot 及其引用永不删除 |
| 快照保留 | `snapshot_retention` = **24h**（MVP v5、存储 r3.15 一致） | 至少保留最新一个 |
| 运行中查询 | 单机：内存注册表（存储 r3.15 §5.7）；集群：查询时长受 `query_timeout`（300 s）限制，远小于 24h，不登记 | |
| 快照钉住 | `t/pin/{t}/*`（绑定租约，阶段 1） | 可能超过保留窗口的长任务显式登记 |
| 最早进行中事务 | `TxnManager::oldest_active_start()`（只统计 **PREPARE**，来自 `x/run/` 第一个 key） | 晚于它创建的未引用文件不删（存储 r3.15 §5.7 附加保护） |
| PREPARED 引用 | `TxnManager::prepared_manifests(table)`（阶段 0 恒为空） | 这些 Manifest 及其数据文件并入可达集合，**不**拖住全表 GC（存储 r3.15 §5.8） |
| 孤儿宽限期 | 配置项 `orphan_grace_period`。**启动检查（唯一公式）**：`orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin`（余量初始值 5 分钟），不满足则**拒绝启动**。实现不得再计算另一套“有效宽限期” | 见下表 |
| 已删除表 | `g/drop/{t}` | 回收期满后按前缀删除 |

| 部署 | `orphan_grace_period` 默认 | 超时上限 | 启动检查（默认是否满足） |
| --- | --- | --- | --- |
| 单机 | **1h**（沿用 MVP） | 30m（`txn_timeout` = `stream_load_max_timeout` = 30m） | 1h > 30m + 5m，满足 |
| 集群 | **6h** | 30m | 6h > 30m + 5m，满足 |

- 单机默认 1h 大于 30 分钟超时的两倍，这只是默认值的选取，**不是**第二套公式；配置偏小时不得在运行时把宽限期抬到 `2 × 超时`，而是启动失败，需调大 `orphan_grace_period`。
- 文件年龄用 UUIDv7 文件名时间戳（存储 r3.15 §5.7），阶段 1 多节点时钟再评估。
- 孤儿删除条件：`不被任何保留 Snapshot 引用` ∧ `创建时间 < now − orphan_grace_period`（配置值本身） ∧ `创建时间 < oldest_active_start`（仅 PREPARE）；再加上 `prepared_manifests` 的引用保护。
- 读 MetaStore 失败时本轮跳过（宁可漏删不可错删）。集群中 GC 只在持有 `sys/owner/gc` 租约的节点上运行。
- 阶段 1 的 2PC（存储 r3.15 A-10 / P-d）：`prepared_deadline` 不超过从 begin 起算的 30 分钟，启动检查的超时上限不变。过期 PREPARED 由 `reap_expired` 回滚；文件在被回滚前由 `prepared_manifests` 按引用保护，不靠拉长宽限期。

### 3.10 HSAP 与 Unique/PK 表（已决 MD18 / MD19）

项目经理于 2026-11-13 通知 HSAP 排期，并于同日就原 §3.10.4 开放点拍板（MD18）。存储 r3.12 已写入索引根位置、索引格式，以及 UNIQUE KEY 映射（总体方案 Q13 / HSAP-8，本文 MD19）。本节只写元数据与 catalog 必须遵守的约定；行存文件格式、PkIndex 布局和点查实现以存储 r3.12 §3.7 / §6.7 为准，元数据不另造一份。

#### 3.10.1 阶段 0：表级字段读写

`TableMeta`（`c/tb/{table_id}`）从阶段 0 就包含以下字段，避免阶段 1 再做 catalog 格式升级。M1（D0）在内存中可读写，M3（D1）使用 redb 验收重启后可读回。

| 字段 | 含义 | 阶段 0 的写入与行为 |
| --- | --- | --- |
| `keys_type` | 用户写下的表模型（`DUP_KEYS` / `UNIQUE_KEYS` / `PRIMARY_KEYS`，名称以术语表 / 存储 `KeysType` 为准） | 按建表语法**原样保留**，供 `SHOW CREATE TABLE` 还原。不得把 `UNIQUE_KEYS` 改写成 `PRIMARY_KEYS` 再写入 catalog |
| `primary_key` | 主键或 Unique 列的有序列表，可为空 | `CREATE TABLE` 解析后写入。Duplicate 表为空列表。`UNIQUE KEY (cols)` 的列就是表的键，写入同一字段 |
| `orientation` | `column` / `row` / `hybrid` | 系统默认 `column`（Duplicate 列存）。语句带 `PRIMARY KEY` 或 `UNIQUE KEY` 且未声明 orientation 时，写入 `row`。合法值都写入 catalog |
| `clustering_key` | 聚簇 / 排序列的有序列表；**TableMeta 的正式字段** | 列存下与排序键同一来源、只存一份：建表语法中的 `ORDER BY` / 排序键写入同一个 `clustering_key`，读路径与写入切分都读它，禁止再单独维护一套会互相漂移的 `sort_key`。M2 不引入 `ORDER BY` 排序键语法；引入前不适用两者同时出现时必须一致的检查。建表未指定时，按现有 MVP 规则推导后写入同一字段 |

- **对外能力**：阶段 0 只提供 Duplicate + `orientation = column` 的可写可查表（与 MVP 一致）。若语句带了 `UNIQUE KEY` / `PRIMARY KEY`，或 `orientation` 为 `row`，**字段照常写入 catalog**，写入与查询返回 `Unsupported`（计划阶段为阶段 1）。若 `orientation` 为 `hybrid`，字段同样写入 catalog，写入与查询返回 `Unsupported`（计划阶段为阶段 2）。不得把尚未实现的 PK / Unique 表静默当成 Duplicate 追加。
- 阶段 1 不支持 MySQL 式二级 UNIQUE、一张表多个 UNIQUE 索引：DDL 明确返回 `Unsupported`。不做 `REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义，只做全行 UPSERT。
- `CREATE TABLE` 仍是一个写批次：名字占用、`TableMeta`（含上述字段）、表头（`version = 0`，空 Snapshot，`data_epoch = 0`）。
- `ALTER` 改这些字段的规则阶段 1 再定；阶段 0 不提供把 Duplicate 表改成 Unique/PK，或改 `orientation` 的语法。

#### 3.10.2 阶段 1：生产 Unique/PK、按 PK 的 DML，以及批次内冲突检测

阶段 1 交付生产可用的 Unique / Primary Key 表，形态为**行存点查**（默认 `orientation = row`）。`UNIQUE KEY` 与 `PRIMARY KEY` 两种语法都接受，并映射到同一套主键实现（MD19）：不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。`UNIQUE KEY (cols)` 的列就是表的键。PRIMARY KEY 另加非空约束（由写入路径与存储执行）。存储共用 `ferrolap-storage-row`、同一套主键索引、`point_lookup` 和按键 UPSERT / UPDATE / DELETE。阶段 0 已纳入 catalog 格式的 `keys_type` / `primary_key` / `orientation` 在阶段 1 启用，无需迁库。

阶段 1 **同时交付按 PK 的 UPSERT / UPDATE / DELETE**（已决，必达）。这三项走行存可见性（同一 Snapshot 内同一主键的最新记录胜出，墓碑隐藏更早的行，见存储 r3.15 §6.7.4），经同一套 `Committer` 提交，不复用阶段 2 的列存 DelVector。列存 DelVector 与 `orientation = hybrid` 仍在阶段 2。

唯一性的**线性化点**是与表头同一个 `write_batch`：不存在“两个事务都以为自己拿到了某个 unique key”的窗口。

**索引不放进 MetaStore，也不要为每个 unique key 在提交批次里做一条 `Expect`。** 把每个 unique key 做成一条 MetaStore 记录（或一条 Expect）会让可变状态随数据量增长，并打爆 `max_batch_ops = 1024` / `max_batch_bytes = 1 MiB` 的上限（§1.7）。因此：

1. 唯一索引文件写在对象存储，由存储层维护，必须进入该 Snapshot 的可达集合。按存储 r3.15（HSAP-6 / HSAP-7）：**索引根挂在 Snapshot 上，不挂在表头。** `TableHead` 的表状态保持 `{version, snapshot_path, data_epoch}`，不加 `unique_index_root`。索引根就是该 Snapshot 中 `ManifestKind::PkIndex` 的 Manifest 列表（一份 base，外加若干 delta）。格式为自研不可变 `PkIndexV0`（`data/<uuidv7>.pkidx`）。元数据不另定格式，也不另挂一份表头索引指针。新根随新 Snapshot 一起发布，线性化点仍是表头 CAS 所在的同一个 `write_batch`。
2. 提交流程：存储对照当前索引根检查本事务的 key；无冲突则写出新的索引文件（及行存数据文件），把新 Snapshot（含新的 PkIndex Manifest）交给 `Committer`。`write_batch` 只 CAS 表头指针（`snapshot_path` 指向新 Snapshot，并带上 `data_epoch`）。
3. 两个事务插入同一个新 key：先成功提交者胜出。后提交者碰到表头冲突后 rebase，对照新索引根再检查，发现冲突则返回 Unique 冲突，**不**当作成功重试。已存在的 key 在首次检查时就可以失败，不必先写对象。
4. `TRUNCATE` 仍靠 `data_epoch`；epoch 变化时 Unique 提交与明细提交一样失败且不重试，返回通用 `Conflict`，**不**映射为 Unique 冲突。`DROP` 后 `table_id` 不复用，旧索引不会套到新表上。

**错误码（已决，勿混用）**：

- Unique / PK 冲突（重复键，含 INSERT 与按 PK 的 UPSERT / UPDATE 撞键）：MySQL `1062` / SQLSTATE `23000`（Duplicate entry）。
- `TRUNCATE`、`data_epoch` 变化、表头 CAS 重试用尽等通用 `Conflict`：`1105` / `HY000`。不得把 Unique 冲突映射成 `1105`，也不得把通用 Conflict 映射成 `1062`。

**点查可见性（已决）**：点查必须读到本会话已经提交的行（提交后 read-your-writes）。默认仍是快照隔离：看不到其他事务未提交的写入。点查路径由存储 r3.15 §3.7 规定：进入执行计划的 PointLookup 算子，执行时短路调用存储 `point_lookup`，不得走 scan + filter，也不得从协议层绕过规划器。元数据侧只保证会话在提交成功后绑定到新的表头 / Snapshot，使后续点查能读到刚提交的行。

#### 3.10.3 行存与列存共用提交点

行存与列存共用同一套 `TableHead`、`data_epoch` 和快照事务。

**Hybrid 不是 Unique/PK 的默认形态。** 阶段 1 的 Unique/PK 按行存点查交付。行列混存是阶段 2 必达，且必须显式声明 `orientation = hybrid`，不能变成建表默认值。阶段 0 / 阶段 1 若收到 `hybrid`，返回 `Unsupported`。

- 若阶段 2 做 Hybrid 双写，必须经**同一次** `Committer` 提交，同一 `TableHead.version` 上同时对查询可见，不另设行存提交点，也不用独立 WAL 来决定可见性。
- 行存文件以及 Unique 索引文件（PkIndex）必须进入该 Snapshot 的可达集合，以免被列存 GC 误删。GC 安全点规则（§3.9）同样适用。
- **TxnManager 仍在 `ferrolap-catalog`**。行存或 Unique 表上的用户事务、以及存储维护任务（Compaction、索引合并），都通过同一个 `TxnManager` 登记，不另建事务管理器。

按 bucket 单写者是阶段 1 的可选性能优化（减少 Unique 表上的 rebase），不是正确性前提；正确性只依赖上述同一批次的冲突检测。若采用单写者，路由与 fencing 可与 D4 的单表单提交者路由共用。

#### 3.10.4 原开放点的关闭情况

原 §3.10.4 各条均已关闭，元数据不再另列待确认项，也不再另造与存储并行的设计：

- 索引根位置与格式：存储 r3.15 HSAP-6 / HSAP-7（见 §3.10.2）。
- Hybrid 不是 Unique/PK 默认形态；阶段 2 必达且须显式声明（项目经理拍板）。
- 点查提交后 read-your-writes；默认 SI（项目经理拍板）。路径见存储 r3.15 §3.7。
- Unique / PK 冲突错误码 `1062` / `23000`，通用 Conflict 仍为 `1105` / `HY000`（项目经理拍板）。请协议侧按此映射；存储 r3.15 §11.2 仍写“请协议侧核对”。
- 阶段 1 同时交付按 PK 的 UPSERT / UPDATE / DELETE（项目经理拍板，D8）。
- `UNIQUE KEY` 映射到同一套主键实现，catalog 保留 `keys_type`（存储 r3.15 / 总体方案 Q13，MD19）。

---

## 4. 节点角色与计算节点管理

### 4.1 角色（已决 MD2）

同一二进制 `ferrolapd` 按配置启动角色，默认同进程（术语表：元数据节点 / 计算节点）。

| 角色 | 职责 | 状态 | 对照 |
| --- | --- | --- | --- |
| **元数据节点（Metadata Node）** | 协议接入、会话、解析、优化、调度、提交、catalog 缓存、TxnManager、后台任务（GC 调度、janitor、Compaction 调度）；其中 3 或 5 个运行 openraft 元数据服务（voter），其余可作 learner | 有状态部分只在运行 raft 的节点上（日志 + 状态机）；协议 / 调度部分无状态 | FE |
| **计算节点（Compute Node）** | 执行片段、Exchange、写 Segment 与 Manifest、本地缓存（foyer，阶段 3） | 无状态（缓存可丢） | BE / CN |

部署形态：
- 单机（MVP）：两种角色同进程，MetaStore 用 redb（无 raft）。
- 小集群：3 台机器每台都跑两种角色（3 个 voter），即“元数据内嵌”。
- 大集群：3/5 台专用元数据节点，计算节点按计算组独立扩缩。

配置项建议：`roles = ["metadata", "compute"]`（不再使用 `meta` / `coordinator` / `warehouse` 作为配置名）。单机默认两项都开。

### 4.2 节点信息

```rust
pub struct NodeInfo {
    pub node_id: NodeId,                 // 首次启动从 id/node 分配，持久化在 <data_dir>/node_id
    pub roles: RoleSet,
    pub compute_group: Option<ComputeGroupName>,  // 计算节点必填；阶段 3 前恒为 "default"
    pub addrs: NodeAddrs,                // rpc（控制面 gRPC）、flight（数据面）、mysql/http（元数据节点）
    pub resources: NodeResources,        // cpu_cores、memory_bytes、cache_bytes
    pub zone: Option<String>,
    pub build: BuildInfo,
    pub state: NodeState,                // Joining | Active | Draining | Decommissioned
    pub started_ms: u64,                 // incarnation，区分同一 node_id 的不同进程
}
```

### 4.3 注册、心跳与租约

```text
启动：
  1. lease = lease_grant(ttl = node_lease_ttl)                 // 初始值 10s，待验证
  2. write_batch: PutLeased n/node/{id} = NodeInfo{state: Joining, started_ms}
  3. 本地自检通过（对象存储可读写、缓存目录可用，§7.6 S12）→ Expect + Put state: Joining → Active
运行：
  每 ttl/3 调用 lease_keep_alive；连续失败超过 ttl 时节点自行停止接收新片段
下线：
  主动：state → Draining → 等待运行中的片段结束或超时 → lease_revoke
  被动：进程崩溃 / 网络隔离 → 租约过期 → key 被删除 → watcher 收到 Delete
```

- 元数据节点通过 `watch(prefix("n/node/"))` 维护 `ClusterView`（每个计算组的 Active 节点集合 + 一致性哈希环），调度只用 Active 节点。
- 租约是成员关系的唯一事实来源；调度器另有 RPC 级健康探测，只影响本次调度，不改 MetaStore。
- 同一 `node_id` 重启：新进程 `started_ms` 不同，旧进程遗留的片段视为失效。

### 4.4 弹性扩缩

- **扩容**：新节点注册即进入哈希环。文件 / bucket 到节点的分配用一致性哈希，节点变化时**惰性迁移**：不预热、不搬数据，部分 bucket 的读落到新节点，新节点按需从对象存储拉取并缓存（架构决策文档第 12 节）。存算分离下计算节点增删无需数据重平衡。
- **缩容**：Draining → 片段排空 → 离开。
- **自动扩缩（阶段 3，已决 MD15）**：只提供计算组级排队长度、CPU 利用率、缓存命中率等指标（`/metrics`、`information_schema.compute_groups`）和可选的扩缩建议接口，供 Kubernetes Operator / HPA 执行。内置“排队触发启动新集群”放在阶段 3 之后视需求。

### 4.5 三层隔离（术语表）

| 层 | 阶段 | 作用 |
| --- | --- | --- |
| **调度组（Scheduling Group）** | 阶段 1；MVP 只有 `default` / `background` | 进程内时间片调度（总体设计 §3.5） |
| **资源组（Resource Group）** | 阶段 3 | 进程内配额与准入（下表） |
| **计算组（Compute Group）** | 阶段 3 | 进程间隔离的一组计算节点；会话 `SET compute_group = 'xxx'`；一个查询只在一个计算组内执行。所有计算组共享同一份元数据与对象存储数据，写入可来自任意计算组，提交仍走同一 MetaStore。单机与小集群只有 `default` |

资源组参数建议名称：`cpu_weight`、`exclusive_cpu_cores`（与前者互斥）、`mem_limit`、`concurrency_limit`、`big_query_cpu_second_limit` / `big_query_scan_rows_limit` / `big_query_mem_limit`、`spill_mem_limit_threshold`。分类器沿用 `user`、`role`、`query_type`、`source_ip`、`db`；按代价分类依赖阶段 2 的 CBO。资源组映射到调度组；`exclusive_cpu_cores > 0` 映射为独立绑核线程池。配置存 `n/rg/{compute_group}/{group}`，计算节点 watch 后热更新；元数据节点在分类后把 `resource_group_id` 写入片段上下文（§6）。

---

## 5. 数据分布与分桶

### 5.1 分区 + 分桶

```text
Table
└── Partition（range / list；MVP 只有默认分区，PARTITION BY 报 Unsupported，MVP v5 §5.5）
    └── Bucket（HASH(cols) BUCKETS n 或 RANDOM）
          内部逻辑视图：某个 bucket 在当前 Snapshot 中的全部 Segment
```

- **分区**：裁剪与生命周期单位（按分区 TTL、`INSERT OVERWRITE PARTITION`、冲突范围，§3.4）。阶段 1 起支持 range / list。
- **分桶**：并行度与亲和单位。写入时按桶切分文件，每个 Segment 只属于一个桶，`bucket_id` 记在 `DataFileEntry`（存储 r3.15 §5.3）。`RANDOM` 分布时由写入方轮转分配。
- **对象存储下没有数据副本**：shared-data（已决 MD1），数据可靠性交给对象存储。bucket 只决定（1）扫描并行切分，（2）缓存亲和（§5.2），（3）bucket-aware Join / 聚合的物理性质（§6.4）。没有副本放置、没有 tablet 迁移、没有 clone 修复。“Tablet” 不对用户暴露；不使用 “Shard” 作产品术语。

### 5.2 本地缓存亲和（已决 MD11：按 bucket + file stealing）

- **分配键**：`(table_id, partition_id, bucket_id)`，哈希到所在计算组的 Active 计算节点。
- **算法（建议）**：带权重的 rendezvous hashing 或带虚拟节点的哈希环。D4 实现时二选一并做分布均匀性测试。
- 同一 bucket 的文件落在同一节点，bucket-aware Join（colocate / bucket shuffle）不必再移动数据。大 bucket 倾斜用 file stealing 弥补（节点完成自己的扫描单元后，可从同计算组慢节点的待扫描队列“偷”文件，直接从对象存储读，不进入对方缓存）。接口见 §6.5。
- 单机 MVP：只有一个节点，分配恒为本节点；接口照常走 `ScanAssigner`。

### 5.3 桶数与重分桶

- 桶数可以按分区不同；分桶方案记在分区元数据中，带 `bucket_scheme_version`。
- **重分桶 = 新写入用新方案 + 后台重写**：`ALTER TABLE … DISTRIBUTED BY … BUCKETS m` 只修改 `TableMeta`（新 `bucket_scheme_version`）；同一分区内新旧方案的文件可以共存，读路径对“混合方案”的分区放弃 bucket-aware 优化。后台 Compaction 把旧方案文件重写为新方案后恢复。Manifest 文件条目需要记录 `bucket_scheme_version`（【S13】，已由存储 r3.16 §5.3 的必填 `bucket_scheme_version: u32` 承担；`BUCKET_SCHEME_V1` 编码已冻结，见存储 r3.16 §9.6 S8）。
- 自动桶数放到阶段 1 后段。

### 5.4 Colocate

- 只要同组表**分桶方案相同**，一致性哈希的分配键用 `(colocate_group_id, bucket_id)` 代替 `(table_id, partition_id, bucket_id)`，同桶号自然落在同一节点。元数据：`TableMeta.colocate_group`；组定义存 `c/cg/{group_id}`。阶段 1 后段实现。分桶列的类型族与编码是否一致，按已冻结的 C1 规则判断（见本节不重复展开；完整条文在存储 r3.16 §9.6 S8 与下方 QE-2）：colocate 要求双方分布列的类型族与编码一致。整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。

---
## 6. 分布式查询调度与 Shuffle 接口

> 本节定义**分布式层与查询引擎之间的边界**。片段内的执行属于查询引擎，本文不展开。**【QE-1 ~ QE-12 已于 2026-11-13 与查询引擎工程师对齐】**，结论与补充记在 §6.7、§11.1。

### 6.1 流程

```text
元数据节点：
  1. 解析 / 优化 → 物理计划
  2. 读表头（同一 revision）→ 绑定 TableSnapshotRef
  3. 存储层 plan → ScanPlan（按 bucket 分组，带文件级统计，存储 r3.15 §9.4、§9.5）
  4. 片段切分：在 Exchange 处把物理计划切成 Fragment DAG          【QE-1，已对齐】
  5. 分配：ScanAssigner 把扫描片段实例放到节点（§5.2 亲和）；
           其他片段实例按并行度与节点负载放置                       【QE-4，已对齐】
  6. 下发：FragmentDispatcher.exec(fragment instances)（gRPC 控制面）
  7. 收集：根片段（Gather）在元数据节点执行，结果流回协议层
  8. 结束：成功 / 失败 / 取消 → 释放资源；写查询进入提交（§7.4）
计算节点：
  接收片段 → 构建本地执行管道 → ExchangeSource 从上游拉 / 收数据 → ExchangeSink 按分区方式发给下游
```

### 6.2 片段与实例

```rust
pub struct QueryId(Uuid);                // UUIDv7
pub struct FragmentId(u32);
pub struct InstanceId { query: QueryId, fragment: FragmentId, index: u32 }

pub struct FragmentSpec {
    pub fragment: FragmentId,
    pub plan: PlanBytes,                 // 片段计划的序列化形式（【QE-1】：阶段 1 为 DataFusion 物理计划 + 扩展节点）
    pub output: OutputPartitioning,
    pub inputs: Vec<ExchangeInput>,
    pub parallelism: u32,
}

pub struct InstanceAssignment {
    pub instance: InstanceId,
    pub node: NodeId,
    pub node_incarnation: u64,           // NodeInfo.started_ms
    pub scan_units: Vec<ScanUnitRef>,
    pub exchange_peers: ExchangeRouting,
}

pub struct QueryContext {
    pub query_id: QueryId,
    pub snapshots: Vec<TableSnapshotRef>,
    pub resource_group: ResourceGroupId,          // 【QE-7，已对齐】
    pub scheduling_group: SchedulingGroupId,
    pub deadline_ms: u64,
    pub session_vars: SessionVarsDigest,
    pub attempt: u32,
}

#[async_trait]
pub trait FragmentDispatcher: Send + Sync {
    async fn exec(&self, ctx: &QueryContext, plan: &[FragmentSpec], assign: &[InstanceAssignment]) -> Result<QueryHandle>;
    async fn cancel(&self, query: QueryId, reason: CancelReason) -> Result<()>;
}

pub enum InstanceReport {
    Started { instance: InstanceId },
    Progress { instance: InstanceId, rows: u64, bytes: u64 },
    Finished { instance: InstanceId, stats: ExecStats, write_result: Option<PendingCommitPart> },
    Failed { instance: InstanceId, error: ExecError, retryable: bool },
}
```

**分工补充（【QE-3】）**：Arrow Flight 传输由**查询引擎实现**；元数据侧提供 `FragmentDispatcher` / `ExchangeService` 的接口定义，以及调度所需的 `ClusterView`（节点地址、计算组、哈希环）。

### 6.3 快照绑定（【QE-12，已对齐】）

```rust
pub struct TableSnapshotRef {
    pub table_id: TableId,
    pub version: Version,
    pub snapshot_path: String,
    pub schema_version: u32,
}
```

- 元数据节点在规划时绑定版本，计算节点按 `snapshot_path` 从对象存储（经缓存）读取 Snapshot 与 Manifest，**不访问 MetaStore**。
- **只读查询重试复用同一组 `TableSnapshotRef`**，重试结果与首次一致。
- **写入因冲突或 abort 后重试，必须重新规划并绑定新的 `TableSnapshotRef`**（新的 `base_version`）；不得复用失败尝试的引用。
- 好处：(1) 一次查询的所有片段看到同一版本；(2) 计算节点数量增加不放大 MetaStore 读压力。

### 6.4 分区方式与 Shuffle 接口

```rust
pub enum OutputPartitioning {
    Gather,
    Broadcast,
    Hash { keys: Vec<ExprRef>, partitions: u32, hash: HashFunctionId },
    Bucket { scheme: BucketSchemeRef },   // 【QE-2，已对齐】
    RoundRobin { partitions: u32 },
    Forward,
}

#[async_trait]
pub trait ExchangeSink: Send {
    async fn send(&mut self, partition: u32, batch: RecordBatch) -> Result<()>;
    async fn finish(self: Box<Self>) -> Result<()>;
    async fn abort(self: Box<Self>, err: ExecError);
}
pub trait ExchangeSource: Send {
    fn stream(self: Box<Self>) -> SendableRecordBatchStream;
}
#[async_trait]
pub trait ExchangeService: Send + Sync {
    async fn open_sink(&self, ctx: &QueryContext, from: InstanceId, routing: &ExchangeRouting,
                       part: &OutputPartitioning) -> Result<Box<dyn ExchangeSink>>;
    async fn open_source(&self, ctx: &QueryContext, to: InstanceId, upstream: &[InstanceId])
        -> Result<Box<dyn ExchangeSource>>;
}
```

- **传输（【QE-3，已对齐】）**：阶段 1 用 Arrow Flight；推送式 + 信用流控。由查询引擎实现。
- **哈希函数（【QE-2，已冻结为 `BUCKET_SCHEME_V1`】）**：`Hash` 与 `Bucket` 所用哈希必须与写入时计算 `bucket_id` 的是同一个版本化实现，放在 `ferrolap-types`（与 `bucket_hash` 一起，作为写入、查询裁剪、shuffle 的唯一公共入口），存储写入与查询 shuffle 共用。编码细则见存储 r3.16 §9.6 S8 与 `docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`。哈希定义在列的声明类型上。查询侧等值裁剪、shuffle join 时，常量或对端必须先按分布列声明类型强制转换（含 DECIMAL scale）再编码；无法无损转换的谓词不做 bucket 裁剪。colocate 要求双方分布列的类型族与编码一致：整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。优化器所需的分桶列、桶数、`bucket_scheme_version` 是否在所选分区上一致、以及 colocate group，由 catalog 提供。
- **Runtime Filter（【QE-8，已对齐】）**：跨节点传播由**查询引擎主导**；元数据侧提供片段通道（Exchange 控制帧或独立 RPC）和 `ClusterView`。

### 6.5 扫描分配与 file stealing

```rust
pub struct ScanUnitRef {
    pub table_id: TableId,
    pub partition_id: Option<PartitionId>,  // MVP 恒为 None；存储 r3.15 PlannedFile 尚未带此字段，见【S6】
    pub bucket_id: BucketId,
    pub files: Vec<FileRef>,
    pub est_bytes: u64,
}

pub trait ScanAssigner: Send + Sync {
    fn assign(&self, units: Vec<ScanUnitRef>, view: &ComputeGroupView, policy: AssignPolicy) -> Assignment;
}

#[async_trait]
pub trait ScanWorkSource: Send + Sync {
    async fn next(&self, instance: InstanceId) -> Option<ScanUnitRef>;
}
```

- 偷取的单元直接从对象存储读，不写入本节点缓存；bucket-aware 片段的扫描单元**不可偷**，只有普通扫描可偷。【QE-4，已对齐】
- `ScanUnitRef` 由存储 `ScanPlan` / `PlannedFile`（存储 r3.15 §9.4）转换而来；`PlannedFile` 已有 `bucket_id`，缺 `partition_id` 与估算字节（可用 `size`），见【S6】。

### 6.6 失败处理与重试

- **整查询重试**：任一实例失败且 `retryable`、且结果尚未开始向客户端发送时，元数据节点取消全部实例，基于最新 `ClusterView` 重新调度，`attempt + 1`，最多 `max_query_retries` 次（初始值 2，待验证）。只读查询复用同一组 `TableSnapshotRef`；写查询按 §6.3 重新规划。【QE-12】
- 结果已开始流向客户端时不重试。可选：小结果先缓冲再发送以扩大可重试窗口（可配置，默认关闭）。【QE-6，已对齐】
- 写查询失败：已写的文件成为孤儿（GC 回收），事务记录置 `ABORTED`；Stream Load 由客户端用同一 label 重试。
- 取消传播：`KILL QUERY` / 超时 → `cancel` → 所有实例停止 → Exchange 通道关闭。【QE-10，已对齐】

### 6.7 与查询引擎的对齐结论（已全部确认）

| # | 问题 | 结论（查询引擎已同意，项目经理已确认） |
| --- | --- | --- |
| QE-1 | 片段计划 IR | 阶段 1 用 DataFusion 物理计划 + 自定义扩展节点（Exchange、Ferrolap 扫描）；自有 IR 随 Processor 图与 Cascades 迁移逐步替换 |
| QE-2 | `Bucket` 分区与 colocate；哈希函数归属 | **已冻结**为 `BUCKET_SCHEME_V1`（PR #65 C1）。哈希函数放 `ferrolap-types` 并版本化，与存储写入共用；编码见存储 r3.16 §9.6 S8。查询侧等值裁剪、shuffle join 时，常量或对端必须先按分布列声明类型强制转换（含 DECIMAL scale）再编码；无法无损转换的谓词不做 bucket 裁剪。colocate 要求双方分布列的类型族与编码一致：整数各宽度之间可以 colocate（都编码为 i64）；DECIMAL 必须 scale 相同（p 可以不同）；CHAR/VARCHAR/STRING 之间可以 colocate（都是原始 UTF-8 字节）；DATE 与 DATETIME 不能互相 colocate，也不能与整数 colocate。 |
| QE-3 | Exchange 传输 | 推送式 + 信用流控；**Flight 由查询引擎实现**；元数据侧提供 `FragmentDispatcher` / `ExchangeService` 和 `ClusterView` |
| QE-4 | 片段放置与 file stealing | 扫描按亲和，其余按负载；只允许普通扫描偷取；bucket-aware 扫描不可偷 |
| QE-5 | 溢写 / 大中间结果 | 阶段 1 写本地盘；**阶段 3 若用对象存储做中间结果，由查询引擎向项目经理报成本** |
| QE-6 | 重试窗口、结果缓冲阈值 | 可配置，默认关闭 |
| QE-7 | resource group / scheduling group 传递与准入 | 两级：元数据节点并发准入，计算节点内存 / CPU 准入 |
| QE-8 | Runtime Filter 跨节点传播 | **由查询引擎主导**；元数据侧提供片段通道和 `ClusterView` |
| QE-9 | 分布式写入 Sink 产出 `PendingCommitPart` | 随 `InstanceReport::Finished` 回传，元数据节点合并后提交（§7.4） |
| QE-10 | 取消与超时传播 | 见 §6.6 |
| QE-11 | 优化器所需集群信息与统计 | `ClusterView` + **`TableStore::statistics` / Snapshot 汇总统计，规划期接近 O(1) 提供，不必展开全部 Manifest** |
| QE-12 | `TableSnapshotRef` 绑定 | 规划阶段绑定，在 `TableProvider` / 扫描节点中携带；**只读重试复用同一组引用；写入因冲突或 abort 后重试须重新规划并绑定新引用** |

---
## 7. 与存储层的接口

> 基线为存储设计草案 r3.15（`docs/design/storage-layer.md`）与总体方案草案 v5 §5。r1 / opendal / `TabletManifest` / Rowset 目录等表述已全部删除。标 **【S-n】** 的条目在 §7.6 给出“已对齐 / 仍开放”状态。

### 7.1 术语与分工（S1、S3 已对齐）

| 方面 | 约定（存储 r3.15 + 本文） |
| --- | --- |
| 元数据层次 | Snapshot → Manifest → Segment（存储 r3.15 §0、§2.1；术语表） |
| 存储访问库 | object_store 0.13（存储 r3.15 §4）；本文不直接依赖 |
| 提交器 | `ferrolap-storage-api::Committer`（存储 r3.15 §3.4） |
| MetaStore | `get` / `list` / `next_id` + `write_batch(Vec<MetaOp>)`，`MetaOp::{Put, Delete, Expect}`（存储 r3.15 §3.6.1，MVP v5 §5.5）；本文 §1.3 完全兼容，并增加 `PutLeased`、`get_many`、租约、watch（内存实现与 M3 单机 redb 已实现进程内语义；产品用法按 D4 / 阶段 1）。`Expect` 按批次顺序检查。Committer 提交批次的表头 `Expect` 放第一项（存储 r3.15 §3.6.1）；CREATE TABLE 批次按 §3.1，以 `c/db` 的 `Expect` 开头 |

**分工原则**：存储层拥有 Snapshot / Manifest / Segment 的格式、读写、冲突检测的执行、GC 执行；元数据层拥有表头指针、TxnManager、键空间、冲突规则（§3.3、§3.4）、GC 安全点。`Committer` 位于 `ferrolap-storage-api`，通过 `MetaStore::write_batch` 提交，**不直接拼 key**：表头键由 `MetaKeys::table_head` 提供，事务 / label 操作由 `TxnManager::commit_extras` 提供，接入附加操作并入同一份 `CommitExtras`（§7.3）。Committer **不依赖** `TxnManager`，只接收 `CommitExtras`（存储 r3.15 §3.6.3）。

### 7.2 `TableHead`（S2 已对齐）

存储 r3.15 §3.3 的权威定义（相对 r2 增加了 `data_epoch`，本文采纳；r2.6 按架构师决策 A 在首字段加 `format_version`，属编码外壳，不是新增语义字段）：

```rust
pub struct TableHead {                  // t/head/{t} 的值；紧凑 JSON，字段按此顺序编码（§1.9）
    pub format_version: u32,             // 首字段；阶段 0 = 1；未知版本解码报错
    pub version: Version,
    pub snapshot_path: String,           // 相对存储根（S10 已对齐，存储 r3.15 §5.3）
    pub data_epoch: u64,                 // 建表为 0；每次 TRUNCATE +1（P-c）。DROP 直接删除表头
}
```

- `data_epoch` 用于检测“导入中途表被 TRUNCATE”：writer 打开时记下，提交时不等则返回 `Conflict` 且不重试，避免把行写回清空后的表（存储 r3.15 §5.5、§11.1 P-c）。本文不再建议往表头追加 `summary` 等字段，也**不加** `unique_index_root`：索引根挂在 Snapshot 上（§3.10.2，存储 r3.15 HSAP-6）。规划期统计走已与查询引擎对齐的 `statistics()` / Snapshot 汇总（存储 r3.15 §3.4 起由 Committer 增量维护 `Snapshot.summary`，`statistics()` 从已缓存的 `ResolvedSnapshot.summary` O(1) 读取）。

### 7.3 提交批次的组装（S18 已对齐）

与存储 r3.15 §5.5 第 4 步一致。label 在 `begin` 时已预占，提交时不能再用“label 不存在”：

```text
write_batch([
    // 1. 表头（Committer 组装；Expect 使用第 3 步 get 到的原始字节 B，放第一项）
    Expect(t/head/{t} == B),  Put(t/head/{t} = (v+1, path', data_epoch')),
    // 2. 事务与 label（TxnManager::commit_extras，§3.6.3）——两项 Expect 必须同时存在（有 label 时）
    Expect(x/lbl/{db}/{label} == txn),                 // 若有 label
    Expect(x/txn/{id} == PREPARE 原始字节),
    Put(x/txn/{id} = VISIBLE{...}), Delete(x/run/..), Put(x/exp/..),
    // 3. 接入附加（调用方把自己的 extras 与 commit_extras 合并后交给 Committer）
    Expect(...)*, Put(...)*, Delete(...)*              // 只允许 l/* 等约定前缀，不得碰表头、catalog、事务键
])
```

`CommitExtras` 的形状与存储 r3.15 §3.4 相同（`expects` + `writes`）。`Committer::commit(table, pending, extras)` 的结果：

```rust
pub enum CommitOutcome {
    Committed(CommitResult),             // 含 version、snapshot_path、耗时等（存储 r3.15 §3.4）
    /// extras 中某个 Expect 不满足，不进入表头冲突重试循环
    PreconditionFailed { key: MetaKey, actual: Option<Bytes> },
}
```

- 表头冲突由 Committer 内部 rebase 重试（上限 `commit_max_retries = 10`），用尽返回 `Err(Conflict)`。
- extras（含 txn / label）的 `Expect` 失败 → `PreconditionFailed`，由调用方用 `TxnManager::classify_conflict` 解释。
- 表已被 DROP → `Err(TableNotFound)`；`data_epoch` 已变 → `Err(Conflict)`（不重试，P-c）；schema 已变 → `Err(SchemaChanged)`。
- extras 项数 ≤ `meta_batch_max_ops`（1024），键不得落在存储保留前缀，否则 `Internal`（存储 r3.15 §5.5 第 0 步）。

### 7.4 分布式写入：`PendingCommit` 的拆分与合并（S5 已对齐）

```text
计算节点实例 i：TableWriter.finish() → PendingCommit（含本实例写出的 Manifest）
                 └── 随 InstanceReport::Finished 交给元数据节点（§6.2，QE-9 已对齐）
元数据节点：把多个 PendingCommit 的 manifests 合并为
            CommitOp::Append { manifests: Vec<ManifestRef> }
         → Committer.commit(table, pending, extras = commit_extras(h) ⊕ 调用方 extras)
```

与存储 r3.15 §3.4、§5.5 一致：

- `PendingCommit` 已去掉 `label`（由 TxnManager 经 extras 写入），并增加 `expected_schema_version`、`expected_data_epoch`、`stats`；实现 `Serialize/Deserialize`，阶段 0 不持久化，2PC 时再写入 `x/txn`（PREPARED）。
- `CommitOp::Append { manifests: Vec<ManifestRef> }`：一个 txn 可并发打开多个 `TableWriter`，各自 `finish` 后由调用方合并为一次提交。合并时要求 `txn`、`expected_schema_version`、`expected_data_epoch` 相同，`base_version` 取最小值。
- Manifest 数量由已默认开启的 Manifest 合并消化。单机 MVP 通常只有一个 `PendingCommit`，路径不变。

### 7.5 读路径接口（S6 部分对齐）

- 元数据节点用 `get_many(t/head/..)` 得到 `TableSnapshotRef`（§6.3），交给存储 `TableHandle::load_snapshot` → `ResolvedSnapshot` 与 `TableReader::plan`（存储 r3.15 §3.4、§9.4）。
- 存储 r3.15 §9.4 `PlannedFile` 已有 `bucket_id`、`size`（可作为 `est_bytes`）；**缺 `partition_id`**（`DataFileEntry.partition_id` 已有，阶段 1 多分区时 `PlannedFile` 需要带上，供 `ScanAssigner` 使用）。请存储在阶段 1 补上，MVP 可暂缺。【S6，仍开放】
- 计算节点用 `snapshot_path` 直接加载 Snapshot（存储快照缓存），不经 MetaStore。
- 规划期统计：**已对齐**。存储 r3.15（自 r3.1 起）规定 `statistics()` 从已缓存的 `ResolvedSnapshot.summary` O(1) 读取，Committer 提交时增量维护汇总，不必展开全部 Manifest（与 QE-11 一致）。

### 7.6 S1~S19 对照存储 r3.15（S19 于 r2.6 已决）

| # | 内容 | 状态 | 依据 / 仍需确认 |
| --- | --- | --- | --- |
| S1 | 术语 Snapshot → Manifest → Segment | **已对齐** | 存储 r3.15 §0、§2.1；术语表 |
| S2 | `TableHead` 字段 | **已对齐** | 存储 r3.15 §3.3：三个状态字段 `version` + `snapshot_path` + `data_epoch`（P-c），外加编码版本 `format_version`（r2.6，决策 A）。本文采纳，不加 `summary`，也不加 `unique_index_root`（存储 r3.15 HSAP-6） |
| S3 | 提交器命名 `Committer` | **已对齐** | 存储 r3.15 §3.4 |
| S4 | 冲突检测所需的增量摘要（operation、增删 Manifest、**分区集合**、DelVector、`schema_version`） | **部分对齐，仍开放（MD7 细节）** | 存储 r3.15 §5.3：`Snapshot.operation`、完整 `manifests` 列表、`ManifestRef.added_in_version` / `buckets` / 列汇总，增删 Manifest 可推导；`statistics()` 增量汇总已具备。**仍没有分区集合**（`ManifestRef` 无 `partitions`；`SnapshotOp` 无 Overwrite 目标范围）。提案见 §3.4 P-1~P-4 |
| S5 | `PendingCommit` 可序列化、可合并；谁写 Manifest | **已对齐** | 存储 r3.15 §3.4、§5.5：`Append { manifests: Vec }`，去掉 `label`，可序列化；阶段 0 不持久化，2PC 时再要求。调用方合并多个 writer 的 Manifest |
| S6 | 扫描计划输出 `(partition_id, bucket_id)` 与估算字节 | **部分对齐，仍开放** | 存储 r3.15 §9.4 `PlannedFile.bucket_id`、`size` 已有；缺 `partition_id`（阶段 1 补，MVP 可暂缺） |
| S7 | 旧 `schema_version` 文件的读取（补 NULL，按列 ID 匹配） | **已对齐（存储侧）** | 存储 r3.15 §9.6 O8：从 MVP 写入起 Arrow / Parquet 字段带 `PARQUET_FIELD_ID_META_KEY`（值 = `ColumnId`）。其余是查询侧事项 |
| S8 | 版本粒度：表级 | **已对齐** | 存储 r3.15 §6.4、§11.1 Q8；本文 MD7。分区级冲突检测细节见 §3.4，待共同确认 |
| S9 | `DROP TABLE` 回收与 `g/drop/` | **已定（Issue #25，选项 2）** | DDL 层从当前表头取得实际表前缀，catalog 按 §3.8 同批写入 `g/drop/{t}` 并删除 catalog 项与表头。GC 扫描 `g/drop/`，用记录的 `storage_prefix` 回收对象（存储 §5.7） |
| S10 | 路径一律相对存储根 | **已对齐** | 存储 r3.15 §5.3 `ManifestRef.path`、`DataFileEntry.path` 为相对路径 |
| S11 | 启动恢复的调用方 | **单机已对齐，分布式仍开放** | 存储 r3.15 §5.6 已把 `TxnManager::recover_on_startup()` 列入启动流程（只把 PREPARE 置 ABORTED，PREPARED 保留）。分布式建议由持有 `sys/owner/gc` 租约的元数据节点做表头 / Snapshot 完整性的后台校验（例如 `StorageEngine::verify_heads`），不阻塞服务启动。请存储确认该接口 |
| S12 | 对象存储语义自检 | **部分对齐，仍开放** | 存储 r3.15 §4.4 给出一致性假设。节点进入 Active 前的“新建对象后立即读、列举可见”自检尚未规定，请存储提供或同意由节点管理调用存储的探测接口 |
| S13 | 文件条目记录 `bucket_id` + `bucket_scheme_version`；共用分桶哈希 | **已冻结（r2.12，架构师对 PR #65 的 C1 定案）** | `bucket_id` 已有；哈希放 `ferrolap-types`，与 `bucket_hash` 一起作为写入、查询裁剪、shuffle 的唯一公共入口（QE-2 / 存储 r3.16 §9.6 S8）。`DataFileEntry` 必填 `bucket_scheme_version: u32`（不用 `Option`，不用 `serde(default)`），阶段 0 写 `BUCKET_SCHEME_V1`（存储 r3.16 §5.3）。`BUCKET_SCHEME_V1` 的类型编码、`bucket_id = hash % bucket_num`（无符号）、跨类型强制转换与 colocate 类型族规则已冻结，见存储 r3.16 §9.6 S8 与 `docs/design/decisions/2026-11-27-m4-q5-bucket-stats.md`。须有黄金向量测试。Q-T13 仍开放；若其改变 CHAR 尾空格规范，必须走新 scheme 版本，不得改 V1。`TableMeta` 的分区 / 分桶方案随 M2 的 DDL 加入，赶在 M3 持久化之前 |
| S14 | 提交提示对象 `_head/<version>`（灾备） | **仍开放，阶段 3** | 已决 MD13：阶段 3 做备份 + 提交提示。MVP / 阶段 1 不做。请存储列入阶段 3 接口预留 |
| S15 | `ErrorKind::Conflict` / `ResourceExhausted` | **已对齐** | 存储 r3.15 §3.2、§11.1 Q12 / A4（另增 `Timeout` / `Cancelled`） |
| S16 | GC 参数与安全点接口 | **公式已对齐**（其余见右） | 存储 r3.15 §5.7 / §5.8 已调用 `oldest_active_start()`（只计 PREPARE），`prepared_manifests` 按引用保护，启动检查 `orphan_grace_period > 超时上限 + 5min`。**MD12 现以该启动检查为唯一公式**，不再定义「有效宽限期 = max(配置, 2×超时)」。单机默认 1h、集群默认 6h，均满足 30m + 5m。请存储按配置值本身做 GC，不要再计算第二套宽限期；单机内存 pin 保留，集群普通查询不登记 pin（§3.9） |
| S17 | 单机也写事务记录，启动时把未完成的 PREPARE 置为 ABORTED | **已对齐** | 存储 r3.15 §5.6、§5.8、§11.1 P10：启动调用 `recover_on_startup`，只清 PREPARE，保留 PREPARED |
| S18 | 提交批次开放 `CommitExtras`；Committer 只写表头；txn / label 由 TxnManager 经 extras 传入；label 在 begin 预占 | **已对齐** | 存储 r3.15 §3.4、§3.6.3、§5.5、§11.1 A2 / R1 / 导入侧 S1–S2。提交批次含 `Expect(label == txn)`（若有）+ `Expect(txn == PREPARE)` + `Put(txn = VISIBLE)` |
| **S19** | MetaStore 值编码 | **已决（r2.6，架构师决策 A）** | `TableHead`、`x/txn/`、`x/lbl/` 的值为 `format_version = 1` 首字段、固定顺序、无可选字段的 serde_json 紧凑编码，未知版本报错（§1.9）。与存储 r3.15 §3.6.2 一致：serde_json 紧凑编码，**不再有可选字段 / `null`**，无值用 `0` / 空串；存储 r3.15 §3.6.2 已同步。原 MD5 的 protobuf 方案废弃。代码侧由 PR #6 对齐 |

---

### 7.7 HSAP / Unique 与行存交界面（阶段 1，MD18 / MD19）

按 §3.10 与存储 r3.15，交界面如下（阶段 0 不要求实现生产检查逻辑，但表头形状与 Snapshot 扩展必须向后兼容）。

- **表头**：表状态保持 `{version, snapshot_path, data_epoch}`（§7.2）。**不加** `unique_index_root`。索引根是新 Snapshot 中 `ManifestKind::PkIndex` 的 Manifest 列表，随 `snapshot_path` 在同一个 `write_batch` 里发布，且必须带上 `data_epoch`。
- **Unique 检查发生在 Committer 的 rebase 循环内**，由存储基于最新 PkIndex 检查本事务 key 并产出新的 PkIndex Manifest。元数据不把单个 unique key 写成 `MetaOp::Expect`。Unique 冲突必须作为独立错误返回，以便协议层映射 `1062` / `23000`，不得与通用 `ErrorKind::Conflict`（`1105` / `HY000`）混用。
- **行存**：`Committer::commit` 仍是唯一提交点。`PendingCommit` / `CommitOp` 需能携带行存文件清单（RowSegment / PkIndex），写入同一 Snapshot；GC 的可达集合必须包含这些文件（§3.10.3，存储 r3.15 HSAP-5）。阶段 2 的 Hybrid 双写同样经同一次 `Committer` 提交。
- 行存维护事务通过 `TxnManager`（`ferrolap-catalog`）登记，与列存维护任务相同，Committer 只接收 `commit_extras`。

---

## 8. 故障恢复

### 8.1 元数据节点故障

| 场景 | 行为 |
| --- | --- |
| 少数派 voter 宕机 | 服务不受影响；恢复后从 leader 追日志或接收快照 |
| leader 宕机 | 选举新 leader（约 `election_timeout` 量级；openraft 默认 `election_timeout_min = 150ms`，生产值待压测）；切换期间写请求报 `Unavailable` / `ForwardToLeader`，`MetaClient` 重试；结果未知的写按 §1.4 G9、§3.6.4 判定 |
| 多数派宕机 | 写不可用；`Local` 读仍可由存活副本提供；查询可用已缓存的表头（可能稍旧）；提交与 DDL 失败 |
| 本地数据损坏 | openraft 0.10 启动检查会对不一致的存储报错；处理：清空该节点数据、作为 learner 重新加入 |
| 时钟跳变 | 租约判断只用日志中的 `time_ms`（§2.7）；`LeaseRead` 要求 NTP |
| 网络分区中的旧 leader | 不能确认近期多数派的 leader 拒绝写与租约读（`LeaseExpired`） |

### 8.2 计算节点故障

- 租约过期（初始值 10 秒，待验证）后从 `ClusterView` 移除；哈希环重算，该节点的 bucket 由其他节点接手（惰性，无数据迁移）。
- 运行中的查询：Exchange 断连或片段失败 → 整查询重试（§6.6）；只读复用 `TableSnapshotRef`，写入重新规划（QE-12）。
- 运行中的写入：该实例的 `PendingCommitPart` 缺失 → 整个写事务失败、`ABORTED`；已写文件为孤儿，GC 回收。
- 本地缓存丢失只影响性能。

### 8.3 提交中途崩溃（元数据节点）

| 崩溃点 | 状态 | 恢复 |
| --- | --- | --- |
| Segment / Manifest 写到一半 | 未被引用的对象 | GC 按宽限期清理；事务记录 `PREPARE` 因超时或所属节点失联被 `reap_expired` 置为 `ABORTED` |
| Snapshot 已 put，`write_batch` 未发出 | Snapshot 是孤儿 | 同上 |
| `write_batch` 已发出，响应未收到 | 可能已提交，也可能没有（`OutcomeUnknown`） | 阶段 0 Committer 以回读表头为准（等于新值 → 已提交；等于旧值 → 未提交，返回可重试错误，由调用方中止事务；二者都不是或回读失败 → 结果不明，不可重试）。事务层与集群形态重读 `x/txn/{id}`：`VISIBLE` 则成功；`PREPARE` 且尚未超时则可重试同一提交；已过期则 `reap_expired` 中止；客户端用 label 重试得到确定结果 |
| 批次成功后、通知客户端前 | 已提交 | 客户端超时重试同一 label → `Label Already Exists` + 原事务状态 |

- **防僵尸提交**：被中止事务的持有者稍后提交时，`Expect(x/txn == PREPARE)` 不满足，整批不生效（§3.6.4）。
- 单机 MVP：启动时 `TxnManager::recover_on_startup` 把所有 `PREPARE` 置为 `ABORTED`，`PREPARED` 保留（S17 已对齐）。

### 8.4 对象存储一致性

- 只依赖：新建对象的写后读一致、对象原子可见、删除最终生效、LIST 可以稍旧（只用于 GC）。所有对象名全局唯一（UUIDv7），从不覆盖已有对象（存储 r3.15 §4.4）。
- Amazon S3 自 2020 年 12 月起对 GET / PUT / LIST 提供强一致。其他 S3 兼容存储语义不一，所以节点启动时做自检（【S12】，仍开放）；不满足“新建对象写后读”的存储不支持。
- 提交点在 MetaStore，不需要对象存储条件写。

### 8.5 幂等提交

| 层 | 机制 |
| --- | --- |
| MetaStore 写 | 自证前置条件（§1.4 G9）；`LogEntryDiscarded` 映射为 `OutcomeUnknown`，重读判定 |
| 表提交 | `x/txn/{id}` + `Expect(PREPARE 原始字节)`：已 `VISIBLE` 视为成功重放；阶段 0 Committer 另以回读表头判定（§3.6.4） |
| 用户导入 | Stream Load label（保留 3 天）；`INSERT` 无 label，失败由用户决定是否重试 |
| 对象写 | 文件名唯一，旧对象成为孤儿 |

### 8.6 灾难恢复（阶段 3，已决 MD13）

- **元数据备份**：定期把 Raft 快照（或单机 redb 的一致性导出）上传到对象存储的 `_meta_backup/`，保留若干份。这是权威来源。
- **提交提示对象**（【S14】）：CAS 成功后异步写 `_head/<version>` 小对象，用于把备份之后的提交补回来，尽力而为，非权威。不能只靠“版本号最大的 Snapshot 文件”重建表头，因为失败的尝试也会留下 Snapshot 文件。

---

## 9. 里程碑拆分

> **已决 MD16**：分布式在**阶段 1 交付**；D3（openraft 元数据服务）**可以在 MVP 后期提前开工**；**不追加人力**。D0~D2 嵌入 MVP 的 M1 / M3 / M4，不单独成对外里程碑。
> **已决 MD18**：阶段 0 的 `keys_type` / `primary_key` / `orientation` / `clustering_key` 在 M1 内存中可读写，M3 才验收重启后可读回。阶段 1 按行存点查交付生产 Unique / PK 表，并交付按 PK 的 UPSERT / UPDATE / DELETE；Unique 冲突在 catalog 提交批次内检测。不改此排期。
> **已决 MD19**：阶段 1 的 `UNIQUE KEY` 映射到同一套主键实现；catalog 保留用户写下的 `keys_type`。

| 里程碑 | 对应 | 交付 | 验收标准 |
| --- | --- | --- | --- |
| **D0 MetaStore 抽象** | MVP **M1** / **M2** 起 | `MetaStore` trait（§1.3）、内存实现、`CatalogStore` / `TxnManager` / `MetaKeys` 骨架、一致性测试套件（G1–G4、G6–G9 中单机可测部分）、键空间编码；**`TableMeta` 类型即包含 `primary_key`、`orientation`、`clustering_key`**（§3.10.1） | 套件在内存实现上全绿；trait 全部有 rustdoc；`TableHead` / `TxnRecord` / `LabelRecord` 编码往返字节不变、未知 `format_version` 解码报错的单测通过；`ferrolap-catalog` 不依赖 redb / openraft；建表 API 能写入上述三字段 |
| **D1 单机 redb 实现** | MVP **M3** | `ferrolap-meta-local`：`KvEngine`、带 `Expect` 的 `write_batch`、ID 分配（含 TxnId 保证）、租约 / watch（进程内）、label 过期清理、`LOCK`；`TxnManager`（begin / commit_extras / abort / recover_on_startup / oldest_active_start / reap_expired）；**上述三字段随 `c/tb/` 持久化** | 套件在 redb 上全绿；kill -9 后已确认写全部可见、未确认写要么全有要么全无；并发 CAS 无丢失更新；重启后元数据完整，未完成的 PREPARE 全部为 ABORTED（PREPARED 保留）；TxnId 重启后不回退；重启后三字段仍在 |
| **D2 提交协议落地** | MVP **M4**（与存储、接入一起） | `Committer` 经 `write_batch` 提交，批次含表头 + `commit_extras` + `CommitExtras`；APPEND / OVERWRITE(TRUNCATE) 冲突规则（若启用 Compaction 则加 COMPACTION 规则）；GC 安全点接口；`TableMeta` 持久化 `primary_key` / `orientation` / `clustering_key`，非 Duplicate 或非 column 的表写入与查询返回 `Unsupported` | 存储一致性套件中的并发提交、故障注入用例通过；label 与数据同批提交；8 个并发写入者对同一表持续 APPEND，最终行数等于成功提交之和；重建进程后 `TableMeta` 仍能读出这三项；Unique/PK 或 `orientation=row/hybrid` 的建表语句字段落盘且写/读为 `Unsupported` |
| **D3 openraft 元数据服务** | 阶段 1 前段；**可在 MVP 后期（M5~M8）开工** | `ferrolap-meta-raft`：TypeConfig、redb 日志存储与状态机、快照、`RaftNetworkV2` over tonic（含按字节切分，§2.9）、`KvApi` gRPC、`MetaClient`、成员管理、`ReadIndex` / `LeaseRead` | openraft `testing::log::Suite` 通过；`MetaStore` 套件在 1 节点与 3 节点 raft 上全绿；故障注入下线性一致性检查器无违例、已确认写零丢失；1 MiB 批次与切分复制通过；leader 切换后写可用时间达到初始目标（≤ 2 × `election_timeout_max`，待压测） |
| **D4 节点管理与分布式调度骨架** | 阶段 1 | 角色启动、节点注册 / 租约、`ClusterView`、按 bucket 的一致性哈希 `ScanAssigner`、`FragmentDispatcher` / `ExchangeService`（Flight 由查询引擎实现）、整查询重试（QE-12）、分布式写入 `PendingCommitPart` 合并、单表单提交者路由 | 3 计算节点 + 3 元数据节点跑通 TPC-H 派生 SF10 且结果与单机一致；扩缩容期间查询不报错（允许重试）；kill 计算节点后只读查询自动重试成功；kill 元数据节点后其 PREPARE 事务在超时 / 租约 TTL 内被中止 |
| **D5 分区、分桶与冲突细化** | 阶段 1 后段 | range / list 分区元数据、按分区的冲突检测（§3.4）、`INSERT OVERWRITE`、分区级桶数、`bucket_scheme_version` 与重分桶、colocate、多表原子提交内部 API（L2）、服务端攒批 | 冲突矩阵（§3.3）每个格子有对应测试（P-4 测试向量）；重分桶期间查询结果正确；不同分区的并发导入互不冲突 |
| **D6 计算组与资源隔离** | 阶段 3 | 计算组元数据与路由、资源组 + 分类器、file stealing、缓存亲和与 foyer 联动、扩缩容指标、元数据备份到对象存储与提交提示 | 两个计算组并发负载互不影响（指标定义待定）；资源组 CPU 权重在满载时按比例生效（误差范围待定）；从备份恢复元数据后所有表可读 |
| **D7 实时更新配合与混存** | 阶段 2 | HSAP v2：`orientation=hybrid`（必须显式声明，不得成为默认）；列存 DelVector 与混存删除可见性对齐；DELETE / UPDATE 的可选可串行化校验（MD10）。按 PK 的 UPSERT / UPDATE / DELETE 已在 D8，不放本里程碑。按 bucket 单写者不是本里程碑的前提 | 冲突矩阵「DELETE/UPDATE（列存）」行全部有测试；未显式声明的建表不得得到 `hybrid`；显式 `hybrid` 在阶段 2 可写可查 |
| **D8 生产 Unique/PK、按 PK 的 DML 与 HSAP 提交点** | 阶段 1 | 生产 Unique / Primary Key 表（默认 `orientation=row`；`UNIQUE KEY` 与 `PRIMARY KEY` 同一套实现，catalog 保留 `keys_type`）；catalog 提交批次内的 Unique 冲突检测（§3.10.2）；按 PK 的 UPSERT / UPDATE / DELETE（必达）；点查提交后 read-your-writes；行存与列存共用 `TableHead` / `data_epoch` / 快照事务；行存与 `PkIndex` 文件进入 Snapshot 可达集合（`ManifestKind::PkIndex`），表头不加索引指针。按 bucket 单写者作为可选优化，可与 D4 的单表单提交者路由一起做 | 两事务并发插入同一新 unique key，恰好一个成功、另一个得到 Unique 冲突（`1062` / `23000`，不是 `1105`）；rebase 后不会把重复 key 提交成功；按 PK 的 UPSERT / UPDATE / DELETE 可用，撞键同样返回 `1062`；本会话提交后点查能读到刚提交的行，且读不到其他事务未提交的写入；kill -9 后重启，已提交的 Unique 约束仍然成立；一次行存提交后，点查与扫描看到同一 `version`；GC 不删除仍被该 Snapshot 引用的行存 / PkIndex 文件；`SHOW CREATE TABLE` 能还原用户写下的 `UNIQUE KEY` 或 `PRIMARY KEY` |

依赖：D0 → D1 → D2（MVP 内）→ D3 → D4 → D5；D6 依赖 D4；**D8 依赖 D2，与 D3 / D4 并行（阶段 1）**，生产 Unique/PK 与按 PK 的 DML 还依赖存储层的行存与 PkIndex 实现；D7 依赖 D5 与 D8（阶段 2 混存与可选可串行化；按 PK 的 DML 已在 D8）。D3 只依赖 D1 的 `KvEngine`，与 MVP 的协议、导入工作并行，不追加人力。

---

## 10. 决策记录（已决）

项目经理于 2026-11-13 答复 r1 的 MD1~MD17，并于同日通知 HSAP 排期、就原 §3.10.4 拍板（MD18）。存储 r3.12 写入的 UNIQUE KEY 映射记为 MD19。结论如下，不再作为开放问题。

| # | 问题 | 结论 | 本文落点 |
| --- | --- | --- | --- |
| **MD1** | 分布式是否直接 shared-data | **直接 shared-data**。多节点部署必须配置对象存储；“多副本”只指元数据副本与可选的缓存副本。单机仍可用本地盘。架构决策文档路线图阶段 1 的“分区分桶与多副本”由架构师改写 | §0.1 F1、§5.1 |
| **MD2** | 角色部署形态 | **同一二进制按配置启动角色，默认同进程，可拆出** | §4.1；角色名为元数据节点 / 计算节点 |
| **MD3** | openraft 版本 | **0.10.x**；D3 开工前复核补丁版本与变更日志，再钉精确版本。不选 0.9 | §2.1 |
| **MD4** | Raft 日志存储 | **redb 起步**，放在抽象后，压测不达标再评估 `raft-log` | §2.4 |
| **MD5** | MetaStore 值编码 | **r2.6 修订（架构师决策 A）**：`TableHead`、`x/txn/`、`x/lbl/` 等值为 `format_version: u32 = 1` 首字段、固定字段顺序、无可选字段（无值为 `0` / 空串）的 serde_json 紧凑编码，未知版本明确报错。`Expect` 按字节比较，依赖确定性编码（MVP v5 §5.5）；接入层拥有的值由接入定义（§1.9）。原结论「1 字节版本 + protobuf（prost）」废弃 | §1.9、§3.6.2、§7.2 |
| **MD6** | 读一致性默认 | **提交 / DDL 用 ReadIndex，查询开始读表头用 LeaseRead，catalog 缓存用 watch + `min_revision`** | §2.6 |
| **MD7** | 版本粒度 | **表级版本**，与存储 r3.15 §6.4 / Q8 一致。**分区级冲突检测的细节由元数据与存储共同确定**，方案见 §3.4 | §3.3、§3.4 |
| **MD8** | 多表事务范围 | **L1 + L2**（一致多表读 + 内部原子多表提交）；L3 推迟到阶段 2 之后视需求 | §3.5 |
| **MD9** | `INSERT OVERWRITE` 与并发导入 | **目标范围内有并发新增文件时 OVERWRITE 失败**（用户重试），不静默覆盖 | §3.3 注 3 |
| **MD10** | 隔离级别 | **默认 SI**，看不到其他事务未提交的写入。阶段 1 点查必须读到本会话已提交的行（read-your-writes）。DELETE / UPDATE 的可选可串行化校验仍在阶段 2（D7） | §3.2、§3.10.2 |
| **MD11** | 缓存亲和哈希粒度 | **按 bucket + file stealing** | §5.2 |
| **MD12** | GC 参数 | **快照保留 24h**。孤儿宽限期以配置项 `orphan_grace_period` 为准，**唯一公式是启动检查**：`orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + 5 分钟`，否则拒绝启动。单机默认 1h、集群默认 6h（均满足 30m + 5m）。**不再**用 `max(配置值, 2 × 最长超时)` 定义另一套有效宽限期。另加“晚于最早进行中事务开始时间的文件不删”；PREPARED 按引用保护，过期由 `reap_expired` 回滚（存储 r3.15 A-10） | §3.9、§3.6.4 |
| **MD13** | 元数据灾备 | **阶段 3 做备份 + 提交提示对象** | §8.6、S14 |
| **MD14** | 计算节点是否访问 MetaStore 数据路径 | **只注册与续约**；读写路径全部经元数据节点下发的快照引用 | §0.3、§6.3 |
| **MD15** | 自动扩缩 | **阶段 3 先只提供指标与外部编排接口** | §4.4 |
| **MD16** | 分布式节奏与人力 | **分布式在阶段 1 交付；D3 可在 MVP 后期提前开工；不追加人力** | §9 |
| **MD17** | `LeaderId` 类型 | **`leader_id_std`（每 term 单 leader）** | §2.2 |
| **MD18** | HSAP 排期与 Unique/PK | **HSAP 必须做，排期不改。** 阶段 0 的 `keys_type`、`primary_key`、`orientation`、`clustering_key` 在 M1 内存中可读写，M3 才验收重启后可读回。对外仍只开放 Duplicate + `orientation=column` 的可写可查表，其余组合的字段照常写入 catalog，写入 / 查询返回 Unsupported（`row` / Unique/PK 计划阶段 1，`hybrid` 计划阶段 2），不必再做 catalog 格式升级。<br>**阶段 1 按行存点查交付生产 Unique/PK 表**（默认 `orientation=row`），并**同时交付按 PK 的 UPSERT / UPDATE / DELETE**（必达）。Unique 冲突在与表头同一 catalog `write_batch` 里检测；错误码为 `1062` / `23000`，TRUNCATE 等通用 Conflict 仍为 `1105` / `HY000`，不得混用。<br>**索引根挂在 Snapshot 上，不挂在表头**：`TableHead` 的表状态保持 `{version, snapshot_path, data_epoch}`，不加 `unique_index_root`；PkIndex 作为 `ManifestKind::PkIndex` 进入该 Snapshot 可达集合，文件在对象存储、不进 MetaStore，不为每个 unique key 做 Expect。格式以存储 r3.15 的自研 `PkIndexV0` 为准，元数据不另造一份。<br>点查必须读到本会话已提交的行（read-your-writes）；默认仍是快照隔离。<br>**Hybrid 不是 Unique/PK 的默认形态**；行列混存是阶段 2 必达，且必须显式声明。<br>行存与列存共用同一套 `TableHead` / `data_epoch` / 快照事务；阶段 2 Hybrid 双写经同一次 `Committer` 提交。TxnManager 仍在 `ferrolap-catalog`，行存维护事务同样走它。 | §0.1 F10、§3.10、§7.7、§9 D2 / D8 |
| **MD19** | UNIQUE KEY 映射 | 按存储 r3.12 写入的总体方案 Q13（HSAP-8）：阶段 1 的 `UNIQUE KEY` 映射到同一套主键实现，不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。两种建表语法都接受；**catalog 原样保留用户写下的 `keys_type`**（`UNIQUE_KEYS` 或 `PRIMARY_KEYS`），以便 `SHOW CREATE TABLE` 还原。存储共用同一套主键索引与冲突检测。`UNIQUE KEY (cols)` 的列就是表的键。阶段 1 带 `PRIMARY KEY` 或 `UNIQUE KEY` 的表都默认 `orientation=row`。MySQL 式二级 UNIQUE、一张表多个 UNIQUE 索引，阶段 1 DDL 明确报错。 | §3.10、§9 D8 |

---
## 11. 对齐清单汇总

### 11.1 与查询引擎工程师（QE-1~QE-12 **已于 2026-11-13 全部对齐**）

查询引擎工程师已同意原设计立场，项目经理已确认。补充记入 §6.7，此处不重复展开。要点：Flight 由查询引擎实现（QE-3）；Runtime Filter 由查询引擎主导（QE-8）；规划期统计接近 O(1)、不展开全部 Manifest（QE-11）；只读重试复用 `TableSnapshotRef`，写入重试重新规划（QE-12）；阶段 3 若用对象存储做中间结果，由查询引擎向项目经理报成本（QE-5）。

### 11.2 与存储引擎工程师

已对齐（无需再确认，除非存储有异议）：**S1、S2（含 `data_epoch`）、S3、S5、S7（存储侧）、S8、S10、S15、S17、S13（`BUCKET_SCHEME_V1` 已由 PR #65 C1 冻结，见 §7.6）、S18、S19（值编码，r2.6 已决：紧凑 JSON，见 §1.9）**；规划期 `statistics()` O(1)（存储 r3.16，自 r3.1 起）。

仍开放、需要确认（详见 §7.6；分区级冲突检测方案见 §3.4）：

| # | 接口点 | 本文位置 |
| --- | --- | --- |
| S4 + §3.4 P-1~P-4 | 冲突检测所需的分区集合与 `SnapshotOp::Overwrite`（MD7 细节） | §3.4、§7.6 |
| S6 | `PlannedFile` 阶段 1 增加 `partition_id` | §7.5 |
| S9 | GC 扫描 `g/drop/` 作为待清理清单 | §3.8、§7.6 |
| S11 | 分布式下表头 / Snapshot 完整性校验的调用方与接口 | §7.6 |
| S12 | 节点进入 Active 前的对象存储语义自检 | §7.6、§8.4 |
| S14 | 提交提示对象（阶段 3 预留） | §8.6 |
| S16 | MD12 现以启动检查为唯一宽限期公式（已与存储启动检查对齐）；请存储按配置值本身做 GC，采用集群默认 6h | §3.9 |
| **S20 / H1–H4** | HSAP 交界面（索引根、可达集合、Unique 错误码） | **已对齐**（存储 r3.15 HSAP-5/6/7）：索引根在 Snapshot，表头不加指针；PkIndex 进入可达集合。Unique 冲突错误码见 §3.10.2（`1062` / `23000`），请协议侧按此映射 | §3.10、§7.7 |

### 11.3 与数据接入工程师（M1~M7，本文作为元数据 owner 的答复）

M1~M7 的完整答复已于 2026-11-13 发出。本文 r2.1 相对该答复有以下与文档同步的修正，如需可另发简短更正：

- 归属已确认（不再请架构师确认）：`ferrolap-catalog`，元数据工程师负责；导入是 label 语义的需求方。
- `commit_ops` 更名为 `commit_extras`，返回 `CommitExtras`；提交批次补上 `Expect(x/lbl/{db}/{label} == txn)`。
- `max_batch_ops` 由 1,000 改为 **1024**（与存储 `meta_batch_max_ops` 对齐）；`max_batch_bytes` 仍为 1 MiB。
- 无 label 的事务终态保留 1 小时；有 label 的仍为 3 天。
- 状态名统一为 PREPARE / PREPARED / VISIBLE / ABORTED；对外 GC 接口名为 `oldest_active_start`。
- 导入 / 事务超时默认 **10 分钟**、上限 **30 分钟**（与存储 P-a 一致）。**3 天只是 label 保留期，不是超时上限**。数据接入已确认，不必再请他们改“上限 3 天”。

| # | 问题（接入草案 §16.2 / 工程问题邮件） | 答复位置 |
| --- | --- | --- |
| M1 | `write_batch` 是否带 `Expect`；begin 与提交能否把附加记录放进同一批次 | **采纳**。接口见 §1.3；提交批次组装见 §7.3（含 `CommitExtras`，已与存储 r3.15 对齐） |
| M2 | 导入相关键空间与值格式归属 | 键由元数据统一编码（§1.8）；`l/*` 与 `c/stage/` 的值由接入定义，事务 / label 由元数据定义、接入扩展放 `TxnRecord.ext`（§1.9） |
| M3 | label 3 天保留由谁清理 | 元数据 `reap_expired` 按 `x/exp/` 扫描，不用 KV TTL（§3.7）；无 label 事务终态保留 1 小时 |
| M4 | TxnId 是否单调且永不复用 | **是**：唯一、永不复用、分配序严格递增，允许空洞，不用 TxnId 比较先后（§3.6.5） |
| M5（工程邮件） | TxnManager 归属 | **已确认**归 `ferrolap-catalog`，由元数据工程师负责（§3.6.1） |
| M6（工程邮件） / 草案 §16.2 M5 | 阶段 1 单条日志项大小上限 | **单批次 ≤ 1 MiB、≤ 1024 个操作**（初始值，待压测）；依据见 §2.9，对外承诺见 §1.7 |
| M7（工程邮件） / 草案 §16.2 M7 | `DROP DATABASE` 时 label、事务、Routine Load 如何级联 | §3.8 |
| 草案 §16.2 M6 | catalog 新对象（Routine Load、Stage）的 DDL 与持久化归属 | **键与 catalog 对象类型由元数据 `CatalogStore` 提供，值格式由接入定义**（§1.8、§1.9） |

> **编号对照**：接入草案 §16.2 的 M5 是“日志项大小”，M6 是“catalog 新对象归属”，与工程问题邮件的 M5（TxnManager 归属）、M6（日志项大小）、M7（级联清理）编号不一致。已发出的答复按工程问题邮件编号；上表把草案 §16.2 的对应项一并列出。

---

## 12. 参考资料

**项目内**
- 仓库 `main` @ `4a2d2bb`（PR [#1](https://github.com/ferrolap/ferrolap/pull/1) 已合并）：`docs/architecture/architecture-decisions.md`；`docs/design/phase1-standalone-mvp.md` v2
- MVP 总体设计（草案 v5）：`docs/design/phase1-standalone-mvp.md`
- 《存储层详细设计》草案 r3.16：`docs/design/storage-layer.md`
- 术语表：`docs/glossary.md`
- 《数据接入详细设计》草案：`docs/design/data-ingestion.md`（§3、§4、§10、§11、§16）

**openraft**（2026-11-13 读取 `openraft-0.10.0.crate` 源码）
- crates.io：https://crates.io/crates/openraft （0.10.0，2026-11-10；MIT OR Apache-2.0）
- 仓库与 README：https://github.com/databendlabs/openraft
- 0.9 → 0.10 升级指南（含 `PayloadTooLarge` 删除）：https://docs.rs/openraft/0.10.0/openraft/docs/upgrade_guide/upgrade_09_10/index.html
- 读一致性：https://docs.rs/openraft/0.10.0/openraft/docs/protocol/read/index.html
- 动态成员与 `Precondition`：https://docs.rs/openraft/0.10.0/openraft/docs/cluster_control/dynamic_membership/index.html
- `Config` 默认值（`max_payload_entries = 300`、`max_append_entries = 4096`、`snapshot_max_chunk_size = 3 MiB`）：crate 源码 `src/config/config.rs`

**表格式与并发控制**
- Apache Iceberg 表规范，Optimistic Concurrency：https://iceberg.apache.org/spec/
- Iceberg 表维护（过期快照、删除孤儿文件、默认 3 天及风险提示）：https://iceberg.apache.org/docs/latest/maintenance/

**其他**
- etcd v3 API 语义：https://etcd.io/docs/v3.5/learning/api/
- etcd 请求大小上限（默认 1.5 MiB）：https://etcd.io/docs/v3.5/dev-guide/limit/
- Amazon S3 强一致性：https://aws.amazon.com/s3/consistency/
- redb `Durability`：https://docs.rs/redb/4.5.0/redb/enum.Durability.html
- redb 4.5.0 源码 `MAX_VALUE_LENGTH = 3 GiB`（`src/tree_store/page_store/base.rs`）
- tonic 0.14.9 源码 `DEFAULT_MAX_RECV_MESSAGE_SIZE = 4 MiB`（`src/codec/mod.rs`）
- crates.io 版本（2026-11-13 查询）：redb 4.5.0、tonic 0.14.9（MIT）、raft-log 0.4.6（MIT OR Apache-2.0）
