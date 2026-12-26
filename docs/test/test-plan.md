---
title: 阶段 0 测试策略与测试计划
lang: zh
status: review
owner: 测试经理
module: testing
doc_version: "5.10"
product_version: unreleased
milestone: phase-0
last_updated: 2026-12-26
---

# 阶段 0 测试策略与测试计划

> **面向阶段 0（单机 MVP），软件尚未发布。** 覆盖里程碑 M0–M9（M9 可选）。
>
> **修订（2026-11-20）**：按架构师决定同步存储设计引用、二进制统计编码及 label 重复错误验收。
> **修订（2026-11-27）**：按架构师 M5 协议定案回写协议被测面、空密码策略（收紧为任一账户）、Q6 / Q7 口径、P4 可登记的上游差额，以及断连取消 / `close_session`。单个协议 PR 以单元测试和 `mysql_async` 为准出；真实客户端探测 100% 是 M5 / P9 总验收门禁；精确版本 P9 前冻结，本次不编造数字。不重开 DataFusion 配置 `SET` 裁定。Q-T13 保持开放。详见 [M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md)。
> **修订（2026-12-01，doc_version 5.2）**：按存储设计 r3.24 回写 §2.8 对象存储 / MinIO：S3 后端为自研最小客户端（不经 object_store `AmazonS3`），`Create` 重试陷阱改为整份字节比较，删除 `Disabled` 退化路径，写明本机运行与环境变量门控。
> **修订（2026-12-01，doc_version 5.3）**：按架构师对 M4-03 / TPC-H 派生 q8 DECIMAL 比较的裁定，回写 §2.4 / §2.5：结果类型为 DECIMAL 时仍做精确比较，不改用 DOUBLE 的 1e-9 / 1e-6 容差；「精确」指先把参考量化到该结果列的实际 scale（四舍五入），再与 Ferrolap 返回的 DECIMAL 字面量精确相等，不对 Ferrolap 一侧再量化；缓存保留主参考的原始打印，量化发生在比对时，不把某一固定小数位数冻成新的标准答案。主次交叉核对若一侧为 FLOAT/DOUBLE、一侧为 DECIMAL，同样先量化到该 DECIMAL 列的实际 scale 再精确比较，不得仅凭浮点容差宣布相符。本规则不套用到 `avg` 列（`avg` 仍按基准方案 §2.2 既有规则）。若日后结果列 scale 大到浮点主参考可能影响该位，改用 DECIMAL 主参考或精确有理数，不得自动当成引擎缺陷。DECIMAL 除法向零截断。当时所写「本查询（q8）不受影响」只对应向零截断与四舍五入结果相同的规模；其后已按引擎舍入语义裁定，见下一则修订。本轮 q8 主参考与次参考按该规则一致，不定为 `reference_disputed`。对应基准方案修订为 v4.2。
> **修订（2026-12-15，doc_version 5.4）**：按已合入的基准方案 v4.3 §2.2，同步 TPC-H Q8 DECIMAL 除法舍入裁定到 §2.4 / §2.5。仍是精确比较，不放宽容差。非 `avg` 的 DECIMAL 除法，以及结果为 DECIMAL 的 `avg`，先把参考的精确值向零截断到该结果列的实际 scale，再与 Ferrolap 返回的 DECIMAL 字面量精确相等。结果为 DOUBLE 的 `avg` 走 DOUBLE 容差。其余 DECIMAL 仍先四舍五入量化到该结果列的实际 scale，再精确相等。上一则修订所写「本查询（q8）不受影响」只对应向零截断与四舍五入结果相同的规模。本修订不表示 M8 通过。
> **修订（2026-12-25，doc_version 5.5）**：按 issue #100 的有条件接受裁定（见 [issue #100 评论](https://github.com/ferrolap/ferrolap/issues/100#issuecomment-7385032533)，zhangweiwhim 于 2026-12-04 00:33:08 北京时间发布），回写 §2.7「redb 事务提交中」：不 fork redb、不向 `txn.commit()` 内部插桩；替代覆盖为 MetaStore 边界注入与提交第 1–6 步（含 `txn.commit()` 调用前钩子）的进程级 kill，内部窗口委托所钉 redb 在 `Durability::Immediate` 下的文档保证。不把「进程杀在 redb 自行 commit/fsync 之中」写成已由上述用例直接覆盖。
> **修订（2026-12-25，doc_version 5.6）**：按 main（`ab8bca7`）上已合入的能力，在 §1.3、§1.5、§2.10.2、§2.10.3、§2.10.7、§2.11 与 §4.4 的前瞻性状态描述后追加合入状态，统一写为「main 上已合入，尚未发布」或「规划中」。阶段 0 的验收条文、各里程碑准出条件与既有修订记录原文不改。本次修订不表示任何里程碑签收，也不表示软件已发布。
> **修订（2026-12-26，doc_version 5.7）**：按评审意见消除 5.6 追加状态后同一行内的矛盾。对已标为「main 上已合入，尚未发布」的项，把行首的 ⛔、◐ 等原标记与原状态写法改为删除线保留，并在其后写明当前合入状态；同一行内既有已合入部分又有未合入部分的，分别写明。§4.4 的用例设计思路与里程碑准出条件原文不改，合入状态只放在其后追加的说明里。按 #225、#238、#247 的 PR 说明、所改文件与对应设计文档，并核对 #205、#216、#250，重写 §1.3 中「分布式」「多节点」的合入状态，逐部分列出已合入与未合入。本次修订不表示任何里程碑签收，也不表示软件已发布。
> **修订（2026-12-26，doc_version 5.8）**：按评审意见修正四处。§4.4 M6 错误路径中「`columns` 含表达式（期望拒绝）」的原期望改为删除线保留，并写明 #254 合入后 `columns` 含表达式现应成功、原期望已作废（§2.10.7 的 `columns` header 行已在 5.7 处理）。§2.10.3 的 `CREATE EXTERNAL CATALOG` 由 #197 合入，写明「main 上已合入，尚未发布」及其只读、仅 Iceberg 的限制，同行其余语句仍为 ⛔。§1.3 写明「副本」指数据副本，「规划中」，元数据多副本已由 #225 合入。§2.10.3 的 `UPDATE` / `DELETE` 补充 #198 的条件限制与部分列 `UPDATE` 待决定 W-5。按后续评审意见补充：在 §2.10 图例后写明，本计划中追加的合入状态所用的 ✅ 仅表示已合入 main，不代表已通过验收，也不代表已发布；§2.10.3 的 `ALTER TABLE ADD/DROP COLUMN` 行与 F45 的里程碑列恢复为原文「M7（若做）」，两行的 ✅ 合入状态保留；§2.10.3 `CREATE EXTERNAL CATALOG` 所在行的「其余语句」中，`ALTER TABLE` 限定为「除 ADD/DROP COLUMN 以外的形式」（#161 已支持 ADD/DROP COLUMN）。按 #259 评审意见再修正三处：§2.10.3 的 `UPDATE` / `DELETE` 改为 `UPDATE` 要求单个完整主键等值条件、`DELETE` 另外接受完整主键的 `IN` 条件（`crates/ferrolap-session/src/dml.rs`）；§2.10.3 `CREATE EXTERNAL CATALOG` 的限制改为 Iceberg v2 的 position delete 与 equality delete 自 M9-3A（#213）起在读取时合并，只有非 Parquet 的数据文件或 delete 文件仍返回 `Unsupported`，v1 元数据仍被拒绝；§4.4 M6 的 `columns` 表达式改为合法的表达式现应成功，子查询、聚合函数、窗口函数与非法表达式仍失败（#254）。本次修订不表示任何里程碑签收，也不表示软件已发布。
> **修订（2026-12-26，doc_version 5.10）**：按 main（`d5e6c32`）上的代码对齐 Iceberg 状态。§1.2 可选范围表中 Iceberg 只读外部 Catalog 的里程碑「M9（有前提）」改为删除线保留，并写明自研只读读取路径「main 上已合入，尚未发布」（#197–#249）。§4.4 M9 的「范围」原文（基于 iceberg-rust，及其上游版本前提）改为删除线保留，其后写明实际实现：自研读取路径 `crates/ferrolap-query/src/iceberg/`，不使用 iceberg-rust，Iceberg 读取只新增 `apache-avro = "=0.23.0"`，M9-8A（#249）为外部目录 REST 与 S3 的 HTTPS 新增 `hyper-rustls =0.27.11`、`rustls =0.23.49`、`webpki-roots =1.0.12` 三个 TLS 依赖，以及仅用于测试的 `tokio-rustls =0.26.6`（按评审意见更正），并列出 M9 各切片 PR 与支持、拒绝的范围。§4.4 M9 新增「已知风险」（现有测试表均由自有代码生成，仓库内 Parquet 测试夹具共 17 个，尚未用其他工具写出的真实 Iceberg v2 表验证）与待补用例 `TC-M9-CAT-001`（「规划中」，用 pyiceberg 生成真实表并逐行比较）。Q-T05 仍开放。本次修订不表示 M9 已验收或签收，也不表示软件已发布。
> **修订（2026-11-27，doc_version 5.1）**：以仓库 main `#57` / `a8cad511d0ceab2c5c2fc2d866fd206276734cf4` 的 doc_version 5 为基底，仅叠加探测清单修订相关的克制补丁，不改写第 5 版已回写的 M5 协议定案正文。探测清单与版本草案分别为 `tests/clients/probe_queries.md`、`tests/clients/versions.md`（协议与工程基础工程师 2026-11-27 确认可按现口径落地；YAML 保持 draft）。此处「P9」在与真实客户端探测、版本冻结连用时，指 M5 工作包 P9，不是 MVP §10.2 的 Compaction 待决策项。
>
> **上游依据**（2026-11-13 读取，Asia/Shanghai）：
> - 《Ferrolap 第一阶段技术方案：单机 MVP》草案 **v5**：`docs/design/phase1-standalone-mvp.md`。现行配置与接口以该 v5 为准。
> - 《存储层详细设计》**r3.15**：`docs/design/storage-layer.md`。**存储细节以它为准。**
> - 《Ferrolap 基准测试方案》（`docs/test/benchmarks.md`，现行稿 v4.2，下称「基准方案」）。**性能门槛与基准跑法以它为准，本文只引用、不重复定义。**
> - 文档约定：`docs/contributing/doc-conventions.md` §6.4 测试计划模板；术语：`docs/glossary.md`（已冻结）。
> - **项目经理 2026-11-13 决策**已关闭原文 G-01–G-17、Q-T01–Q-T04、Q-T06–Q-T12 对应缺口，相关条文按已决定的规范执行，不再写「若采纳」「取决于决策」。
> - **Wei 2026-11-13 决定**（项目经理转达，Asia/Shanghai）：
>   1. **CI 与云资源先走完全不花钱的方案。** 在 Wei 另行提供机器或明确批准之前：不要开启任何可能产生费用的 GitHub Actions（**包括每个 PR 的 Linux 托管 runner**）；不要采购或开通云资源；不得打开会超额计费的预算。若要用 CI，只允许不产生账单的做法（例如本地跑，或将来 Wei 提供的自托管 runner）。托管 runner 与云资源一律待批准。此前「当前可开：仅 PR Linux」的口径作废。估算数字保留，只改启用纪律，见 `ci-cost-estimate.md` 与 §5.2、R-09、DEP-05。
>   2. **HSAP（含行存点查）必须做，改为正式能力。** 分阶段验收已定，见 §1.5：阶段 0 验收接口，以及「未实现 PK/UNIQUE 表写入必须报错」（纳入本阶段 0 正式准出，§4.3）；阶段 1 验收 Unique/PK、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE；阶段 2 验收行列混存。后两阶段是既定范围，不纳入阶段 0 准出。M2 写入门禁见 §2.10.3（Q-T18）。
> - **架构师已给出 DEP-06 正式里程碑映射**（项目经理 2026-11-13 转达，Asia/Shanghai），见 §1.5：**接口可测在 M1**（storage-api + MemEngine 替身契约测试）；**用户可见「未实现 PK/UNIQUE 表写入必须报错」在 M2**（SQL / 写入开始处）；**catalog 字段耐久持久化在 M3**（redb，重启后仍在；内存 catalog 字段在 M1 就可读写）；**M4** 在列存生产路径上回归 M2 报错与 M3 持久化。阶段 0 最迟在收口前必须同时满足这几条。**D2 是 HSAP 产品决策编号**（存储设计 §11.1），**不是里程碑**；本映射不挂在 D2 上。DEP-06 改为已落地的映射记录（§6.4），不再作为开放依赖。
> - **架构师 2026-11-21 决策**已关闭 Q-T14，并确定 Q-T18 在 M2 的错误码与语句清单（§6.3）。仍开放 Q-T05（Iceberg，靠近 M9 再补）、Q-T13、Q-T15–Q-T17，以及 Q-T18 的阶段 0 接口验收所覆盖的符号与可见性、阶段 1 点查「不得全表扫描」的判定方式。
> - **v3 入库阻塞项**（已决策的依赖跟踪，不是未决问题）：G-15 许可证相关措辞必须在 v3 入库前恢复；G-07 中 v3 删掉超时配置是回退，架构师须在入库前恢复 `txn_timeout`、`stream_load_max_timeout`（均 30m）及启动检查。均已请架构师处理，见 §6.4。
>
> **注意**：`docs/design/phase1-standalone-mvp.md` 现为草案 v5，与 `4a2d2bb` 的 v2 有差异。凡本次已决策的事项，本文以项目经理结论与 glossary / 存储设计 / 基准方案 D8 为准。存储设计现行稿为 r3.15（`docs/design/storage-layer.md`）。HSAP 相关章节见其 §1.2.1、§3.7、§6.7、§10、§11。
>
> **术语**：以 `docs/glossary.md` 为准，本文不擅自生造定义。HSAP 为必做能力，分阶段验收见 §1.5，与术语表 HSAP 行、对比决策 2、MVP v5 Q2 一致。
>
> **术语提示**：存储层次为 Snapshot → Manifest → 数据文件；**Segment 只表示数据文件**（v0 = Parquet）。文件清单这一层称为 Manifest。分布单位为 bucket（分桶）。提交是 MetaStore 的一次带 `Expect` 前置条件的批量写（下称「条件批量写」），表头指针（table head）CAS 比较发生在这次写入内部。

---

## 1. 范围与非范围

### 1.1 本计划规定什么

1. **测试策略**：测试分层、各层工具与运行时机、环境与数据、准入准出、缺陷分级（§2、§3、§4.1–§4.3）。
2. **里程碑测试计划**：M0–M9 每个里程碑的测试范围、可度量的质量验收标准、用例设计思路（§4.4）。
3. **覆盖矩阵**：兼容性覆盖矩阵与功能覆盖矩阵（§2.10、§2.11）。
4. **分工**：测试经理与测试开发工程师、缺陷管理工程师、性能基准工程师的分工与接口点（§5）。
5. **已关闭决策、仍开放的待决问题、风险与 v3 入库依赖跟踪**（§6）；CI 费用估算见 `ci-cost-estimate.md`。

### 1.2 被测范围（MVP v5 §2.1）

| 类别 | 被测内容 | 主要里程碑 |
| --- | --- | --- |
| 部署 | 单机单进程 `ferrolapd`，一个 TOML 配置文件，环境变量覆盖（`FERROLAP__MYSQL__PORT` 形式）；单元级配置校验从 M0 做；`[postgres] enabled=true`、任一账户（含缺省的隐式 root）空密码且监听非回环、宽限期检查不通过均拒绝启动（拒绝启动行为在 ferrolapd 装配后的 M5 验收；空密码策略于 2026-11-27 收紧为任一账户） | M0、M5、M8 |
| 接入 | MySQL 协议（端口 9030）：`mysql` CLI、Connector/J、PyMySQL、Go `go-sql-driver/mysql`；DBeaver/BI 探测语句 | M5、M7 |
| SQL | `CREATE/DROP DATABASE`、`CREATE/DROP/TRUNCATE TABLE`（OLAP DDL 子集）、`INSERT ... VALUES/SELECT`、DataFusion `SELECT` 全集、`EXPLAIN [ANALYZE]`、`SHOW`/`DESC`/`USE`、`KILL QUERY`、`SHOW PROCESSLIST`、第一批 MySQL 兼容函数；`information_schema` 按 M7 验收，M2 起可先做部分 | M2、M4、M5、M7 |
| 表模型 | 明细模型（Duplicate） | M2、M4 |
| 存储 | 对象存储语义接口；不可变 Parquet 数据文件 + Snapshot/Manifest；快照隔离读；本地持久后端、内存后端；S3（MinIO）功能正确性计入 M4、性能不计；快照过期与孤儿 GC；Manifest 合并（默认开启，M4 验收）；元数据缓存（快照缓存 + 显式装上 `CachedParquetFileReaderFactory`，M4 验收命中与配置）；数据 Compaction（默认关闭，M6 交付，可用 `ADMIN COMPACT` / HTTP 手动触发） | M1、M3、M4、M6 |
| 导入 | `INSERT`；HTTP Stream Load（端口 8030，CSV/JSON）；`INSERT INTO ... SELECT * FROM FILES(...)`（本地白名单路径） | M2、M6 |
| 元数据 | redb 持久化 catalog、表头指针、ID、label、事务记录；`LOCK` 互斥。HSAP 相关 catalog 字段：内存可读写在 M1，耐久持久化（重启后仍在）在 M3，M4 在列存生产路径回归（§1.5） | M1、M3、M4 |
| 运维接口 | `GET /api/health`、`GET /metrics`；`ADMIN COMPACT TABLE` 与 `POST /api/{db}/{table}/_compact`（M6，手动触发 Compaction） | M6 |
| 质量 | sqllogictest 回归；客户端集成；TPC-H 派生 SF1/SF10、SSB SF10、ClickBench | 全程，M8 收口 |
| HSAP（含行存点查） | **正式能力**（Wei 2026-11-13 决定，不再是可选或仅预留接口）。阶段 0 验收接口，以及「未实现 PK/UNIQUE 表写入必须报错」，并按架构师正式映射验收 catalog 字段耐久持久化。纳入本阶段 0 正式准出（§4.3、§1.5）：接口可测 **M1**；用户可见未实现写入报错 **M2**；catalog 字段耐久持久化 **M3**（内存字段 M1 可读写）；**M4** 在列存生产路径回归 M2 报错与 M3 持久化。最迟在阶段 0 收口前必须同时满足。阶段 1 / 阶段 2 既定范围见 §1.5，不纳入阶段 0 准出。D2 是产品决策编号，不是里程碑 | M1、M2、M3、M4 |
| 可选 | Iceberg 只读外部 Catalog | ~~M9（有前提）~~ M9：自研只读读取路径「main 上已合入，尚未发布」（#197–#249），见 §4.4 M9 |

### 1.3 非范围（MVP v5 §2.2，阶段 0 不测或只测“明确报 Unsupported”）

- 分布式、多节点、副本、openraft 元数据服务、跨节点 Exchange（阶段 1）；Processor 图调度器、调度组间公平调度（阶段 1，MVP 只测 `default` / `background` 两个组存在且后台任务进 `background`）。
- Aggregate 模型、`INSERT OVERWRITE`、服务端攒批写入：**只测返回 `Unsupported` 且错误信息注明计划阶段**。Unique / Primary Key 的**实现**、点查（等值/IN）、按 PK 的 UPSERT/DELETE 是 **阶段 1** 既定范围，不纳入阶段 0 准出；阶段 0 只验收「未实现 PK/UNIQUE 表写入必须报错」（§1.5）。

上述非范围各项在 main 上的合入状态（只记状态，不改变本节阶段 0 的测试范围）：

- Unique / Primary Key 的实现、点查（等值/IN）、按 PK 的 UPSERT/DELETE：「main 上已合入，尚未发布」。`PRIMARY KEY` / `UNIQUE KEY` 且 `orientation=row` 的行表现已可写（`ensure_table_write`）；按 PK 的 `UPDATE` / `DELETE` 见 S1-B（#198），`REPLACE INTO` 真 UPSERT 见 S1-E9（#248），行存见 S1-A（#196）、S1-AB（#200）。
- 分布式与多节点，按部分列出（依据各 PR 的说明、所改文件与对应设计文档，并已在 main 上核对代码）：
  - 已合入，「main 上已合入，尚未发布」：
    - openraft 元数据集群：Raft 日志与状态机、`RaftService` / `KvApi` gRPC、`MetaClient`，以及三节点集群与 leader 切换（S1-C2，#225；设计见 `docs/design/phase1-batch1-slices.md`）。
    - 元数据集群动态成员变更与集群状态导出（S1-C3，#238；设计见 `docs/design/phase1-batch7-slices.md` §3）。
    - `NodeRegistry` 与 `ferrolap-meta-raft` 脚手架（S1-C1，#193）。
    - 进程内分布式规划与调度：一致性哈希 `ScanAssigner`、`FragmentSpec` DAG、进程内 `LocalChannelExchange`（S1-E1/E2，#205）；`FragmentSpec` 版本化二进制编解码（S1-E5，#210）。
    - 会话 SQL 接入进程内分布式规划：只在内部开关启用时走分布式路径，默认会话仍走单机（S1-E6，#216）；显式列投影与别名（S1-E7，#229）；主键 / 唯一键行表接入分布式查询路径（S1-E8，#239）。
    - 跨进程多计算节点：独立元数据节点与计算节点的内部编排入口、计算节点注册与租约摘除、控制面 gRPC `SubmitFragment` / `CancelFragment` / `ReportStatus`（S1-E3，#247；设计见 `docs/design/phase1-batch6-slices.md` §3）。跨进程小结果经控制面响应携带 Arrow IPC 批次，单次上限 16 MiB。单机默认 `ferrolapd --config` 路径不变。
    - 跨节点 Arrow Flight 数据面 Exchange：阶段 A 独立的 Flight 服务端、客户端与测试（#250），以及阶段 B `do_put` / `do_get` 接线与多节点验收（S1-E4 阶段 B，#294）。
    - Raft 元数据指标与 `MetaClient::watch` 切主自动续订（S1-C4，#275）；集群状态接口 `GET /api/cluster/status` 与 `SHOW COMPUTE NODES`（S1-P2，#269）。
    - Secret 信封加密与 `FILES()` 读 S3（S1-L6，#289）、Kafka Routine Load 与可选 `ferrolap-load/kafka` 后端（S1-L7，#288）、`INSERT INTO ... WITH LABEL` 与 `SHOW LOAD`（S1-L8，#290）。
  - 未合入，「规划中」：
    - `ferrolapd` 进程级多节点启动装配与 `[cluster]` 配置（`docs/design/phase1-batch9-slices.md`）。main 上 `ferrolapd` 的启动入口没有集群装配。
    - 数据副本：main 上未见数据副本实现。
- 副本、Processor 图调度器、调度组间公平调度、Aggregate 模型、`INSERT OVERWRITE`、服务端攒批写入、自研 Segment v1、删除向量（DelVector）实现：本次未在 main 上确认，「规划中」。此处「副本」指数据副本，「规划中」；元数据多副本（openraft 元数据集群）已由 #225 合入，「main 上已合入，尚未发布」。
- 行列混存：「规划中」。main 上 `orientation=hybrid` 的写入仍返回 `Unsupported`。
- 自研 Segment v1、granule 稀疏索引、自研 ZoneMap/Bloom、倒排/Bitmap 索引、删除向量（DelVector）实现。阶段 0 只测 Manifest 中 `deletion_vector` 字段预留且当前实现恒为空（与阶段 1 主键实现的关系以架构师修订为准）。
- 行列混存的**实现**是 **阶段 2** 既定范围，不纳入阶段 0 准出（§1.5）。阶段 0 对 HSAP 验收接口、「未实现 PK/UNIQUE 表写入必须报错」，以及 catalog 字段按 §1.5 映射（内存读写在 M1、耐久持久化在 M3、列存路径回归在 M4），不再把「仅预留接口 / 恒为 Unsupported」当作 HSAP 的出口标准。
- PostgreSQL 协议（阶段 3 前后）：只测 `[postgres] enabled = true` 时 `ferrolapd` **拒绝启动并给出明确错误**（单元级配置校验从 M0 做，拒绝启动行为在 M5 验收）。Arrow Flight SQL（阶段 4）不测。
- S3 等远端后端的生产化、更完整的数据缓存、资源组（Resource Group）、计算组（Compute Group）（阶段 3）。v2 里「缓存放阶段 3」指更完整的数据缓存；阶段 0 的元数据缓存（快照缓存 + `CachedParquetFileReaderFactory`）在范围内，M4 验收。
- 物化视图 / Dynamic Table（阶段 4）：只测 `CREATE MATERIALIZED VIEW` / `CREATE DYNAMIC TABLE` 返回 `Unsupported`，以及 `SnapshotDiff::changes_between` 本身（M4）。
- RBAC、TLS、审计日志、`ALTER TABLE ADD PARTITION`、动态分区、Routine Load、Broker Load、Time Travel SQL、`LOAD DATA LOCAL INFILE`、`COM_STMT_SEND_LONG_DATA` / `COM_CHANGE_USER` / `COM_RESET_CONNECTION`（只测返回 1047 或 `Unsupported`）。
- Windows 掉电持久性（存储 r3.15 N3：只承诺 Linux / macOS）。
- 对外发布任何基准结果（须经 Wei 审批，基准方案 §8.3）；不向 ClickBench 榜单提交。

### 1.4 关于基准查询文本（已决策 P4，强制）

> **TPC-H、SSB、ClickBench 三套基准的查询文本、参考答案和数据集一律不入库，运行时获取（G-09）。** 本文不贴任何查询文本；用例、清单和报告中只引用**查询编号**（如 `tpch#Q6`、`clickbench#Q3`、`ssb#Q2.1`）。SSB 的口径是 tpchgen 数据转换 + 上游 Apache-2.0 仓库固定 commit 查询，报告须注明不可与外部 SSB 数字直接比较（G-08）。

获取方式（细节以基准方案 §2、§8 为准）：

| 基准 | 数据 | 查询文本（运行时获取，固定 commit） | 参考结果 | 落地位置 |
| --- | --- | --- | --- | --- |
| TPC-H 派生 | `tpchgen` / `tpchgen-arrow` 4.0.0 生成（不使用 TPC 官方工具包） | 主来源 apache/datafusion `benchmarks/queries/`（固定 commit，冻结前确认）；备选 `tpchgen` 的 `q_and_a`（需自写参数代入） | 运行时由独立参考引擎（主）+ DataFusion CLI 55.2.0（次）在同一份 Parquet 上计算；不使用 TPC 答案集，不使用任何 `tpch/dbgen` 扩展自带的 queries/answers（TPC EULA） | `$FERROLAP_BENCH_CACHE`（默认 `~/.cache/ferrolap-bench`），`.gitignore` 排除 |
| SSB | **已确认**：由 tpchgen 数据经自写脚本转换（脚本入库） | 上游 Apache-2.0 仓库 `tools/ssb-tools/ssb-queries/` 固定 commit | 独立参考引擎 + DataFusion | 同上；**报告必须注明不可与外部 SSB 数字直接比** |
| ClickBench | 从 ClickBench 官方数据集地址下载 `hits` Parquet，校验 sha256 | ClickBench 仓库固定 commit 的 `queries.sql`（CC BY-NC-SA 4.0，零拷贝） | ClickBench 上游参考结果 + 独立参考引擎 | 同上 |

- 供 sqllogictest 使用的 TPC-H 派生 `.slt`（M2 起，SF0.01）由 `ferrolap-testkit` 在运行时生成到缓存目录，**不入库**；仓库内 `.slt` 只放自写用例（MVP v5 §8.2、§9 M2）。
- 复用 DataFusion 上游 `.slt` 时**排除** `clickbench*.slt`、`tpch/` 及其他包含第三方基准查询或答案的文件（MVP v5 §8.1、基准方案 §9 C4）；导入清单入库，由 CI「许可证守卫」检查（基准方案 §8.1 第 5 条）。
- 允许入库：自写建表语句、自写 `.slt`、SSB 转换脚本、参数化胶水脚本、只含查询编号的抽样清单与结果 JSON。
- 对外一律称“derived from TPC-H / 基于 TPC-H 的派生测试”，附基准方案 §8.2 的免责声明。

### 1.5 HSAP（含行存点查）分阶段验收（已定）

Wei 2026-11-13 决定（项目经理转达）：HSAP（含行存点查）必须做，是正式能力，不再写成可选、若采纳或仅预留接口。分阶段验收如下，**不在本文编造额外指标**。

**阶段 0（纳入本计划正式准出，不再待定）**

1. **验收接口。** 接口形状以存储 r3.15 §3.7 为准：`EngineKind::Row` / `EngineKind::Hybrid`（此前草案的 `FormatKind` 已更名为 `EngineKind`，不保留两套枚举）；`PointLookup::lookup(keys, snapshot, projection) -> (RecordBatch, found mask)`；`RowStore::apply(txn, upserts, deletes)` 并提供 `point_lookup()`；`TableHandle::point_lookup`。阶段 0 把这些升为正式可测试接口，用替身锁契约，不验收生产点查实现，不验收行列混存实现，不交付生产行存。
2. **未实现的表写入必须报错。** M2 的 `INSERT ... VALUES` 与 `INSERT ... SELECT` 在写入开始处调用 `ensure_phase0_write`，拒绝时返回 `ErrorKind::Unsupported`（1235 / 42000），不得静默丢弃或写成可见数据。适用表模型和语句边界见 §2.10.3。1062 / 23000 用于阶段 1 Unique/PK 冲突。

以上验收写入阶段 0 总体准出（§4.3）。**架构师已给出 DEP-06 正式里程碑映射**（项目经理 2026-11-13 转达）。只写下列条文，不编造额外指标：

- **接口可测：M1**（storage-api + MemEngine 替身契约测试）。验收须覆盖哪些符号及其可见性仍开放（Q-T18，§6.3）。
- **用户可见「未实现 PK/UNIQUE 表写入必须报错」：M2**（SQL / 写入开始处）。
- **catalog 字段耐久持久化：M3**（redb，重启后仍在）。内存 catalog 字段在 M1 就可读写。
- **M4**：在列存生产路径上回归 M2 报错与 M3 持久化。
- **阶段 0 最迟在收口前必须同时满足这几条。**

**D2 是 HSAP 产品决策编号**（存储设计 §11.1），**不是里程碑**。不要把 DEP-06 或上述验收挂在 D2 上，也不要把 D2 写成里程碑。DEP-06 的里程碑映射本身已定，改为已落地的映射记录（§6.4），不再作为开放依赖。

**阶段 1（后续阶段既定范围，不纳入阶段 0 准出）**

验收 Unique/PK、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE。这是阶段 1 的正式能力与验收，详细用例在阶段 1 测试计划中展开。

合入状态：「main 上已合入，尚未发布」。依据：S1-A（#196）、S1-B（#198）、S1-AB（#200）、S1-E9（#248），以及 main 上的 `crates/ferrolap-storage-row`、`crates/ferrolap-session/src/dml.rs`、`crates/ferrolap-query/src/pk_lookup.rs`。点查「不得全表扫描」的判定方式仍开放（Q-T18 阶段 1 部分），此处不判定阶段 1 验收是否通过。

**阶段 2（后续阶段既定范围，不纳入阶段 0 准出）**

验收行列混存。这是阶段 2 的正式能力与验收，详细用例在阶段 2 测试计划中展开。

合入状态：「规划中」。main 上 `orientation=hybrid` 的写入仍返回 `Unsupported`。

---

## 2. 测试层次（单元 / 存储一致性 / SQL 回归 / 客户端矩阵 / 基准）

### 2.1 分层总览

| # | 层次 | 目标 | 工具 / 载体 | 被测入口 | 运行时机 | 用例设计归属 | 自动化归属 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| L1 | 单元测试 | 类型映射、DDL 解析、标识符策略、谓词 IR、Snapshot/Manifest 构造与 JSON 编解码、CAS 冲突重试、MySQL 包编解码 | `cargo nextest`、proptest | crate 内 | 每个 PR | 模块开发者（测试经理评审关键清单） | 模块开发者 |
| L2 | 集成测试 | crate 间装配：`Engine::open(config).execute(sql)`、`QueryBackend`、`DataSink` 事务边界、后台任务框架、配置加载与启动检查 | `ferrolap-testkit` 进程内实例 | 内嵌 API | 每个 PR | 测试经理 | 测试开发工程师 |
| L3 | SQL 正确性（sqllogictest） | SQL 语义回归；同一份 `.slt` 两种跑法：进程内直连、经 MySQL 协议（`mysql_async`） | sqllogictest 0.29.1、`ferrolap-testkit` 的 `AsyncDB` 实现 | 内嵌 API / 9030 | 每个 PR | 测试经理 | 测试开发工程师 |
| L3b | 上游用例复用 | DataFusion `.slt` 中与 SQL 语义相关的子集（排除基准相关文件） | 同上 + 导入清单 | 内嵌 API | 每个 PR | 测试经理（选取清单） | 测试开发工程师 |
| L4 | 差异对比（结果对照） | 同一 SQL 在 Ferrolap 与参考系统上的结果、列元数据、错误码对比 | 结果对比工具（§2.5） | 9030 vs 参考系统 | 每日（全量）、PR（抽样） | 测试经理 | 测试开发工程师 |
| L5 | 协议与客户端兼容 | 握手、认证、命令、结果集编码、类型/错误码映射、探测语句、预处理语句 | 单元测试 + `mysql_async`（协议 PR 准出）；Docker 客户端矩阵与探测语句回放（M5 / P9 总验收） | 9030 | 协议 PR：单元测试 + `mysql_async`；真实客户端探测 100% 计入 M5 / P9 总验收；每日：全矩阵（规划） | 测试经理 | 测试开发工程师 |
| L6 | 存储一致性 | 同一套用例跑在 `MemEngine`、列存 + 内存后端、列存 + 本地后端：写后读一致、快照隔离、提交原子、abort 不可见、并发提交、版本单调、`changes_between` | 自研套件 + proptest | `storage-api` trait | PR：小规模；每日：大规模 | 测试经理 | 测试开发工程师（与存储负责人共建） |
| L7 | 故障注入与崩溃恢复 | 在提交序列第 1~6 步之间逐点 kill；写到一半 kill；重启后可见数据 = 提交前或提交后之一，label 与数据一致，孤儿文件可被 GC 清掉 | 故障注入点（fail point）+ 进程 kill + `strace` 或等价手段 | 进程级 | PR：小规模；每日：大规模 | 测试经理 | 测试开发工程师 |
| L8 | 对象存储兼容（MinIO） | 存储一致性套件跑在 S3 语义上，验证“对象存储优先”没有被本地后端特性破坏 | 本机 MinIO + 产品 `s3` 后端（经后端工厂，§2.8）；进程内故障代理 | `storage-api` | M4 本机显式运行（§2.8）；每日任务批准前禁用 | 测试经理 | 测试开发工程师 |
| L9 | 导入（Stream Load / `FILES()`） | header 语义、label 幂等、过滤率、大文件流式、超时、`Expect: 100-continue` | curl + 集成测试 | 8030 / SQL | 每个 PR（功能）；每日（10GB 级） | 测试经理 | 测试开发工程师 |
| L10 | 性能基准 | TPC-H 派生、SSB、ClickBench 正确性 + 耗时；相对 DataFusion CLI 的比例 R | 基准 harness（基准方案） | embedded（M4 前）/ 9030 | 见基准方案 §7.1 | 性能基准工程师 | 性能基准工程师 |
| L11 | 性能回归 | PR 冒烟、nightly、bisect | 回归专用固定机 | 9030 | 见基准方案 §7 | 性能基准工程师 | 性能基准工程师 |
| L12 | 工程门禁 | fmt、clippy、`cargo deny`、依赖方向、`cargo tree -d` 单一主版本、许可证守卫 | CI 第 1~3 步 | 仓库 | 每个 PR | 测试经理（负向用例） | 测试开发工程师 |
| L13 | 模糊测试 | MySQL 包解析、SQL 解析、Stream Load 解码的短时 fuzz | `cargo fuzz` | 对应 crate | 规划为 Linux 每日短时；托管任务 **批准前禁用**（Q-T09）。允许在 E0 本地短时试跑以校准时长 | 测试经理（目标与时长） | 测试开发工程师 |

上表「运行时机」中的「每个 PR / 每日」是规划频率，当前默认在 E0 零费用路径上执行；GitHub 托管 runner（包括每个 PR 的 Linux）批准前不开，见 §5.2。

### 2.2 单元测试（L1）

- 由模块开发者随代码交付；测试经理对**高风险单元**给出必测清单并在 PR 评审中检查：
  - `ferrolap-types`：§6.5 类型映射全部行（含 `Dictionary` / `Utf8View` / `LargeUtf8` 编码前 cast）；不支持类型（LARGEINT、无符号整数、Decimal256、ARRAY/MAP/STRUCT）被拒。
  - `ferrolap-sql`：OLAP DDL 扩展（`DUPLICATE KEY`、`DISTRIBUTED BY HASH ... BUCKETS`、`PROPERTIES`、`COMMENT`）；§7.1 的 `Unsupported` 语法清单逐条；`MySqlPolicy` 大小写规则。
  - `ferrolap-storage-api`：Snapshot/Manifest JSON 往返（含读取时忽略未知字段、`#[serde(default)]` 前向兼容、`format_version` 分派）；`StatValue` 序列化（Decimal 字符串））；字符串 min/max 截断 64 字节后 max 向上取整；版本号补零 20 位后字典序 = 数值序；谓词 IR 的保守语义。
  - `ferrolap-storage-api` 二进制统计的 JSON 编码（#22）。验证 `StatValue::Bytes` 和非空 `ndv_sketch` 使用标准字母表、带填充的规范 base64 往返，重新编码的字节保持一致。验证 `ndv_sketch` 的 `None` 和 `Some(vec![])` 均编码为 `""`，解码 `""` 或缺失字段均得到 `None`。验证数组、缺填充、多余填充、URL-safe 字母表、空白和非零尾位均以 `Internal` 拒绝，`ndv_sketch` 为 `null` 时同样返回 `Internal`。
  - `ferrolap-protocol-mysql`：包编解码、长度编码整数边界（250/251/2^16/2^24）、NULL = `0xFB`、值格式（§6.4）。
- 覆盖率（**已决策** G-14 / Q-T10）：用 `cargo llvm-cov` 统计行覆盖率，`storage-api`、`storage-columnar`、`meta-local`、`protocol-mysql` 四个高风险 crate ≥ 80%，其余 ≥ 60%；M4 前只报告不阻塞，M4 起作为准出条件之一。

### 2.3 集成测试（L2）

- 基于 `ferrolap-testkit` 的进程内实例与临时目录。重点：配置加载与校验（非法值、环境变量覆盖、启动期约束检查）、`QueryExecutor` / `DataFusionExecutor` 装配、准入控制（`max_concurrent_queries`、`queue_timeout`）、`query_timeout`、`KILL QUERY`、INSERT `DataSink` 与 `TxnManager` 的事务边界（存储 r3.15 O10）、后台任务进入 `background` 调度组。
- 两种 MetaStore（内存 / redb）、三种后端（memory / local / s3）以参数化方式组合。

### 2.4 SQL 正确性：sqllogictest（L3）

- **双跑法**：每个仓库内 `.slt` 必须同时在进程内与经 MySQL 协议两种模式下通过；两种模式按同一份预期逐条验证，结果不一致本身即缺陷。测试驱动统一文本显示，`SHOW PROCESSLIST` 按各自接口的列形状验收（见 §4.4 M5 和 [SQL 回归说明](../../tests/sqllogictest/README.md)）。
- **目录约定（建议，与测试开发工程师对齐）**：`tests/sqllogictest/` 下按功能分目录：`ddl/`、`dml/`、`query/`、`functions/`、`types/`、`identifiers/`、`unsupported/`、`system/`（SHOW/DESC/变量/information_schema）、`storage/`（快照可见性、TRUNCATE、DROP）、`upstream/`（DataFusion 子集，带来源与许可证头）。运行时生成的基准 `.slt` 只出现在缓存目录。
- **用例命名**：`<区域>/<功能>_<要点>.slt`；每个文件头注明对应的设计条目（如 `# design: MVP v5 §6.8`）与用例 ID 前缀（§4.2）。
- **结果比较**：无 `ORDER BY` 的查询使用 `rowsort`；浮点按 §2.5 容差；DECIMAL 精确比较（含义见 §2.5 与基准方案 §2.2：结果类型为 DECIMAL 时仍做精确比较，不改用 DOUBLE 容差，不放宽容差。非 `avg` 的 DECIMAL 除法，以及结果为 DECIMAL 的 `avg`，先把参考的精确值向零截断到该结果列的实际 scale，再与 Ferrolap 返回的 DECIMAL 字面量精确相等，不对 Ferrolap 一侧再量化。结果为 DOUBLE 的 `avg` 走 DOUBLE 容差。其余 DECIMAL 仍先把参考量化到该结果列的实际 scale（四舍五入），再精确相等）。
- **数据规模**：PR 内用小数据（≤ 10 万行）；SF0.01 TPC-H 派生在 M2 起每个 PR 跑。

### 2.5 结果对照（L4）

| 参考系统 | 用途 | 版本 | 比较对象 | 说明 |
| --- | --- | --- | --- | --- |
| 独立参考引擎 | **SQL 语义主参考**：查询结果正确性（基准与自写查询） | 冻结时锁定（基准方案 §3.1） | 结果集 | 与 Ferrolap 内核无关，适合发现 DataFusion 与 Ferrolap 共有的 bug |
| DataFusion CLI 55.2.0 | 次参考 | 冻结为 55.2.0（依赖 2026-11-30 起为 55.3.0 补丁版） | 结果集 | 与 Ferrolap 共享内核，**不能单独作为参考**（基准方案 §2.2） |
| MySQL 8.0 | **MySQL 方言与行为对照**：SHOW/DESC 输出、系统变量、MySQL 兼容函数、错误码、类型显示 | 冻结时锁定 | 结果集 + 列元数据 + errno/SQLSTATE | 行为对照，**不是**正确性裁判 |
| ClickBench 上游参考结果 | ClickBench 参考结果 | 随 ClickBench 固定 commit | 结果集 | 仅基准使用 |

- **判定规则**：
  - 正确性（独立参考引擎为主）：主参考与 DataFusion 一致 → 作为参考；二者不一致 → `reference_disputed`，人工裁决，不计入门槛。比对规则沿用基准方案 §2.2：有 `ORDER BY` 按序比（并列组内排序）；结果类型为 DECIMAL 时仍做精确比较，不得改用 DOUBLE 的相对误差 ≤ 1e-9 或绝对误差 ≤ 1e-6 容差，也不放宽容差。对不是 DECIMAL 除法、也不是 DECIMAL `avg` 的结果列，「精确」指先把参考量化到该结果列的实际 scale（四舍五入），再与 Ferrolap 返回的 DECIMAL 字面量要求精确相等，不对 Ferrolap 一侧再量化或四舍五入；缓存仍保留主参考的原始打印，量化发生在比对时，不把某一固定小数位数冻成新的标准答案。非 `avg` 的 DECIMAL 除法，以及结果为 DECIMAL 的 `avg`，先把参考的精确值向零截断到该结果列的实际 scale，再与 Ferrolap 返回的 DECIMAL 字面量精确相等。向零截断指去掉该 scale 之后的数位、符号不变，不是向下取整，也不是四舍五入。结果为 DOUBLE 的 `avg` 走 DOUBLE 容差。主次交叉核对时，若一侧为 FLOAT/DOUBLE、另一侧为 DECIMAL，同样先把浮点一侧量化到该 DECIMAL 列的实际 scale 再精确比较；量化方式与该 DECIMAL 列的比对方式相同：非 `avg` 的 DECIMAL 除法，以及结果为 DECIMAL 的 `avg`，用向零截断；其余 DECIMAL 用四舍五入。不得仅凭浮点容差宣布类型不一致的值相符；若日后某结果列的 scale 大到浮点主参考在该位上可能引入误差，应改用 DECIMAL 主参考或精确有理数，不得自动当成引擎缺陷。DECIMAL 除法向零截断。「本查询（q8）不受影响」只对应向零截断与四舍五入结果相同的规模。字符串去尾部空格；`LIMIT` 且无全序的查询只比行数与可判定部分。
  - 行为对照（MySQL 8.0）：每个差异归为三类之一：**一致**；**已知差异**（登记在[兼容性差异清单](../reference/compatibility-differences.md)，注明理由，例如“每条语句独立提交”）；**缺陷**（录入缺陷库）。
- **对比语料**：自写 `.slt` 中的查询 + 兼容性语句清单（函数、SHOW、变量、错误路径）；基准查询只在运行时语料上对比，结果文件只记编号。
- **环境**：MySQL 8.0 行为对照可用 Docker 单机镜像（不用于性能）；性能测量按基准方案 §3.2。

### 2.6 协议与客户端兼容（L5）

- 按 M5 协议裁决 Q6.3，协议集成测试及 SLT 驱动使用已 pin 的 `mysql_async =0.37.1`。
- 被测面：握手（Protocol 10、capability 位、`server_version` 默认 `8.0.33-ferrolap`、总是 `CLIENT_DEPRECATE_EOF`、M5 签收时 collation 45）、认证（`mysql_native_password`、对所有用户统一 AuthSwitch、任一账户空密码仅在回环监听时允许）、命令（§6.3）、文本与二进制结果集、类型映射（§6.5）、错误码映射（§6.6）、探测语句（§6.7）、多语句与多结果集、`max_connections`、断连取消与 `close_session`。
- 探测语句清单维护在 `tests/clients/probe_queries.md`（MVP v5 §6.7；草案 doc_version 2，协议与工程基础工程师 2026-11-27 评审确认可按现口径落地，YAML 保持 draft）。精确版本推荐写入 `tests/clients/versions.md`（正式落地；现在不要新建 `benchmarks/versions.toml`）。**分工已定**（G-11 / Q-T08）：测试经理于 M5 前起草，协议与工程基础工程师评审。函数清单路径由技术文档工程师确定。每个客户端的冒烟脚本按“连接 → 回放探测语句 → 建表 → 导入少量数据 → 查询每种类型 → 错误路径 → 断开”的固定剧本执行。100% 按 PQ-id 计，分母规则见该清单。
- 清单落地前，单个协议 PR 只以单元测试和 `mysql_async` 集成为准出，不把真实 CLI / JDBC / PyMySQL / mysqlclient 探测 100% 成功绑在某一个 PR 上。那是 M5 / P9 总验收门禁。
- 客户端版本矩阵见 §2.10.1。

### 2.7 存储一致性与故障注入（L6、L7）

- **一致性模型断言**（来自 MVP v5 §5、存储 r3.15 §5）：
  1. 写后读一致：INSERT 返回 OK 后同会话下一条语句一定可见。
  2. 快照隔离：查询开始时固定 `ResolvedSnapshot`，期间的提交、TRUNCATE、GC 不影响其结果；同一语句多次引用同一表使用同一快照（存储 r3.15 O1）。
  3. 提交原子：一次 INSERT / Stream Load 的所有 bucket 要么全部可见，要么全部不可见。
  4. abort 不可见；版本只增不减、不复用。
  5. 崩溃语义：任意时刻 kill，重启后可见数据 = 最后一次成功提交；label 存在 ⇔ 数据可见。
  6. GC 安全：任何时刻当前 Snapshot（以及保留期内、被运行中查询固定的 Snapshot）引用的文件都存在；GC 后不存在早于宽限期的未引用文件；进行中事务的文件不被删。
- **故障注入点**（与测试开发工程师对齐命名，见 §5.3）：提交流程第 1 步数据文件 put 中/后、第 2 步 Manifest put 后、第 3 步 Snapshot put 后、第 4 步条件批量写前/后、第 5 步冲突重试中、第 6 步发布前；`DurableLocalFileSystem` 的 fsync 前、rename/hard_link 前后、父目录 fsync 前；GC 的三个删除阶段之间；redb 事务提交中（不 fork redb，不向 `txn.commit()` 内部插桩）。该点的替代覆盖为：MetaStore 边界对带表头 `Expect` 的 `write_batch` 注入「apply 前失败」与「apply 后返回 `OutcomeUnknown`（批次已生效）」；以及提交第 1–6 步与冲突重试的进程级 `SIGKILL` 再重启，并包含在调用 `txn.commit()` 之前由 `set_write_in_flight_hook` 中断的用例。`txn.commit()` 过程内部（含其 fsync）的原子性与崩溃恢复，委托给所钉 redb 版本在 `Durability::Immediate` 下的文档保证：`commit` 返回即持久，提交变更整体生效或整体不生效，崩溃后打开时选用最近一个校验和有效的提交槽。不把「进程杀在 redb 自行 commit/fsync 之中」或「真实崩溃后的 `OutcomeUnknown`」写成已由上述用例直接覆盖。
- **方法**：确定性 fail point（编译期 feature 开启）+ 进程级 `SIGKILL`；proptest 随机生成“写入 / TRUNCATE / DROP / kill / GC / 查询”交替序列（存储 r3.15 S4），失败时输出可重放的种子。
- **持久性验证**：`strace`（或等价手段）确认 rename 之前有文件 fsync、之后有父目录 fsync。平台矩阵已定（G-17 / Q-T06）：Linux 全量、macOS 持久性、Windows 只编译 + 单元。**当前默认在零费用路径上执行**（本地跑，或将来 Wei 提供的自托管 runner）。在 Wei 另行提供机器或明确批准之前，不要开启任何可能产生费用的 GitHub Actions（包括每个 PR 的 Linux 托管 runner）；macOS 持久性、每日大规模任务同样批准前禁用。

### 2.8 对象存储 / MinIO（L8）

- 本机 MinIO（只监听回环地址）+ 产品 `s3` 后端（自研最小 S3 客户端，存储 r3.24 §4.2），经产品后端工厂跑完整存储一致性套件（`DuplicateSuite`、列存一致性用例，含生成序列）、`ferrolapd` 端到端用例与后端语义测试（put / range get / list / delete / `PutMode::Create` / multipart）。
- 额外用例：`PutMode::Create` 重试陷阱（此前尝试结果不明、重试得 412 → 读回**整份字节**比较，相同视为成功，不同为 `AlreadyExists`；首次即 412 直接为 `AlreadyExists`；存储 r3.24 §4.5）；条件写启动探测不符即拒绝启动（不支持条件写关闭的退化模式，存储 r3.24 §4.4）；暂时性错误重试（进程内故障代理注入 503 / SlowDown / 响应丢失 / 412 / 409）；未完成 multipart 残留对列举不可见、不影响正确性，Complete 返回 412 后 Abort。
- 门控：用到 MinIO 的用例标 `#[ignore]`，由 `FERROLAP_TEST_S3_ENDPOINT`、`FERROLAP_TEST_S3_BUCKET` 与 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 环境变量启用；被显式运行但缺环境变量时直接失败，不静默跳过；每个用例用随机前缀并清理。故障代理用例不依赖 MinIO，作为普通测试常跑。仓库内不放任何凭据，默认工作区测试计数不受 MinIO 影响。
- 阶段 0 对 S3 的承诺仅为 MinIO 冒烟（存储 Q3），当前在零费用路径上本机运行，CI 保持关闭。**MinIO 功能正确性计入 M4 准出，性能不计**（G-16；基准方案 §6.1 M4 的“只记录”仅指性能）。

### 2.9 性能基准与回归（L10、L11）

- 完全按基准方案执行：跑法（§2）、对比对象与公平性（§3）、环境指纹（§4.3）、指标与结果 JSON（§5）、里程碑门槛（§6）、CI 回归（§7）。本文 §4.4 各里程碑只引用其门槛编号。
- 回归阈值以**基准方案 D8**为准（G-05 / Q-T04，已决策）：单查询中位数变慢 > 10% 告警、> 15% 失败；热几何平均 > 5% 失败；PR 冒烟从 M4 起阻塞合入。MVP v2 §8.1 的旧口径不再使用。
- 测试经理对基准的职责：把“结果正确”作为性能数字的前置条件纳入里程碑准出；审阅里程碑报告中的通过率、`wrong_result` 与 `reference_disputed` 清单。

### 2.10 兼容性覆盖矩阵

图例：✅ 必测且计入验收；◐ 测试但只记录 / 可选；⛔ 只测“明确拒绝”（`Unsupported` / 1047 / 报错退出）；— 不适用。“里程碑”列为首次计入验收的里程碑。本计划中追加的合入状态所用的 ✅ 仅表示已合入 main，不代表已通过验收，也不代表已发布。

#### 2.10.1 MySQL 协议：客户端与驱动

| 客户端 / 驱动 | 版本（CLI 8.4 LTS / 9.x、Connector/J 8.x / 9.x、PyMySQL、mysqlclient-python 的精确 patch 由测试经理 **P9 前冻结**，本次不编造数字；未列入该范围的驱动不因此改冻结时点） | 关键模式 | 里程碑 | PR | 每日 | 验收口径 |
| --- | --- | --- | --- | --- | --- | --- |
| `mysql` CLI | **8.4 LTS**（Q-T07，已纳入） | 交互 + `-e` 批量 | M5 | — | ✅ | 探测语句 100% 成功；`.slt` 经协议 100% 通过（M5 / P9 总验收；不作为单个协议 PR 合入门禁） |
| `mysql` CLI | 8.x 其他小版本（如需对照） | 同上 | M5 | — | ◐ | 与 8.4 LTS 差异记入兼容性清单 |
| `mysql` CLI | 9.x | 同上 | M5 | — | ◐ | 必须实测，不得预写结论；结论记入 P5。若失败需要提前做 `caching_sha2_password`，须先单独授权，未授权前不得实现、不得打开 `tls`（MVP v5 §6.2） |
| Connector/J | 8.x | `sslMode=DISABLED`，默认客户端拼参 | M5 | — | ✅ | 探测语句 100% 成功（M5 / P9 总验收；不作为单个协议 PR 合入门禁） |
| Connector/J | 9.x | 同上 | M5 | — | ✅ | 同上 |
| Connector/J | **26.10.0**（非门禁对照，不替代 9.7.0） | `sslMode=DISABLED`，默认客户端拼参 | M5 | — | ◐ | 对照结果记入兼容性记录，不计入探测 100% 分母 |
| Connector/J | 8.x / 9.x | `useServerPrepStmts=true` | M7 | — | ✅ | 预处理语句用例 100% 通过 |
| PyMySQL | P9 前冻结精确版本 | 文本协议 | M5 | — | ✅ | 探测语句 100% 成功（M5 / P9 总验收；不绑在某一个协议 PR 上） |
| mysqlclient（mysqlclient-python） | P9 前冻结精确版本 | libmysqlclient 文本 / 本地协议 | M5 | — | ✅ | 探测语句 100% 成功（Q-T07，已纳入；同上，总验收门禁） |
| Go `go-sql-driver/mysql` | M5 前冻结 | 默认配置（服务端预处理） | M7 | — | ✅ | 默认配置下用例 100% 通过 |
| Go `go-sql-driver/mysql` | 同上 | `interpolateParams=true` | M5（◐）/ M7 | — | ◐ | M5 期间可用于提前验证文本路径 |
| DBeaver / BI | 探测语句回放（不驱动 GUI） | `SHOW VARIABLES LIKE`、`SHOW FULL COLUMNS`、`SHOW WARNINGS`、`CONNECTION_ID()`、`information_schema.*` | M7 | — | ✅ | 回放 100% 成功；GUI 手工冒烟 1 次/里程碑 |
| `mysql_async` 0.37.1 | 已 pin 的测试依赖（P4 集成测试授权提前引用，将进入 `Cargo.lock`；不是新选 crate） | `.slt` 协议跑法；单个协议 PR 的集成准出 | M5 | ✅ | ✅ | 清单落地前，协议 PR 以此与单元测试为准出 |

客户端精确版本草案已写在 `tests/clients/versions.md`（正式落地；YAML 保持 draft，P9 前正式冻结；现在不要新建 `benchmarks/versions.toml`）。查阅日已核实的精确 patch 见该草案，本文不另编造数字。该草案含 Connector/J **26.10.0** 非门禁对照，不得替代 9.7.0。测试环境默认 E0 本地 + 本地 E3 公共镜像；不得为此打开会花钱的托管 CI / 云主机。上表「PR」列只表示单个协议 PR 的合入门禁：清单落地前，协议 PR 只以单元测试和 `mysql_async` 集成为准出。真实 CLI / JDBC / PyMySQL / mysqlclient 探测 100% 成功是 M5 / P9 总验收门禁，不绑在某一个协议 PR 上，故这些行的「PR」列为 —。

#### 2.10.2 MySQL 协议：命令、认证与会话

| 项 | MVP v5 出处 | 期望 | 里程碑 | 测试类型 |
| --- | --- | --- | --- | --- |
| Protocol 10 握手、capability 位（`CLIENT_PROTOCOL_41`、`SECURE_CONNECTION`、`PLUGIN_AUTH`、`CONNECT_WITH_DB`、`TRANSACTIONS`、`MULTI_RESULTS`、`MULTI_STATEMENTS`） | §6.1 | ✅ M5 签收 / P6 之前必须正确声明后三位；不声明 `CLIENT_SSL`。P4 可暂缺 `TRANSACTIONS`、`MULTI_RESULTS`、`MULTI_STATEMENTS` 并登记差异 | M5（P6 前补齐后三位） | 单元 + 客户端 |
| `CLIENT_DEPRECATE_EOF` | §6.1 | ✅ 总是开启（2026-11-27 关闭原 P6 对该位的产品悬念） | M5 | 客户端 |
| `server_version` 默认 `8.0.33-ferrolap`、可配置，不要拼产品版本号；产品版本在 `@@version_comment`（或等同变量） | §6.1、Q6 | ✅ | M5 | 集成 |
| `mysql_native_password` + AuthSwitch（8.x 默认 `caching_sha2_password` 客户端） | §6.2 | ✅ 默认插件固定，对所有用户（含未知用户）统一 AuthSwitch，失败一律 1045 | M5 | 客户端 |
| 任一账户（含缺省的隐式 root）空密码仅在回环监听时允许 | §6.2 | ✅ 任一账户 `password_sha1` 为空且监听非回环时**拒绝启动**并给出明确错误（Q-T12 的收紧，2026-11-27）；启动后空密码账户只有客户端按空密码证明通过才成功。单元级配置校验从 M0 做，拒绝启动行为在 M5 验收 | M0（校验）/ M5（拒绝启动） | 单元 + 集成 |
| 错误密码 / 未知用户 | §6.6 | ✅ 1045 / 28000，文案不得泄露用户是否存在。P4 认证恒失败时可以暂时是上游 1698，必须登记；P5 起且 `authenticate` 可返回 Ok 之前必须改为 1045 | M5 | 客户端 |
| `COM_QUERY` + 多语句 | §6.3 | ✅ 协议层拆分（P6）：多次 `execute`、按序多个结果集；中途失败则已成功结果仍发出随后跟 ERR。客户端未声明 `MULTI_STATEMENTS` 却发来多语句：拒绝并报错。P4 会话层对整段返回 Unsupported，可接受 | M5（多语句在 P6） | 客户端 |
| `COM_INIT_DB` / `COM_PING` / `COM_QUIT` / `COM_FIELD_LIST` | §6.3 | ✅ `COM_INIT_DB` 已实现，覆盖握手初始库、会话选库及不存在的库（1049 / 42000）。`COM_FIELD_LIST` 线上包测试覆盖列定义、LIKE 过滤、空结果、查表错误及两种结束包 | M5 | 客户端 |
| `COM_STMT_PREPARE/EXECUTE/CLOSE/RESET`（二进制行协议） | §6.3、Q5.6、PQ-CM-06 | ~~已实现 `PREPARE`、`RESET` 和可达的 `EXECUTE` 回调返回 1047 / 08S01，保持到 M7。~~ 服务端预处理 `PREPARE` / `EXECUTE`：✅「main 上已合入，尚未发布」（#161）。`COM_STMT_RESET`：仍返回 1047 / 08S01，按项目约定暂缓，「规划中」。`CLOSE` 按协议无响应。未知语句 ID 的 `EXECUTE` 同样返回 1047 / 08S01，连接仍可继续使用 | M7 | 客户端 |
| `COM_STMT_SEND_LONG_DATA`、`COM_CHANGE_USER`、`COM_RESET_CONNECTION` | §6.3、Q5.6、PQ-CM-06 | 均返回 1047 / 08S01，包括未知语句 ID 的 `COM_STMT_SEND_LONG_DATA`，连接仍可继续使用 | M5 | 客户端 |
| `COM_PROCESS_INFO` / `COM_PROCESS_KILL` | §6.3、Q13、PQ-CM-07 | 已分别复用普通 `SHOW PROCESSLIST` 和 `KILL CONNECTION`。覆盖结果集一致、未知或已关闭的连接返回 1094 / HY000、错误后连接可复用、终止其他连接及终止自身先回 OK | M5 | 协议集成 |
| `LOAD DATA LOCAL INFILE` | §6.3 | ⛔ | M5 | 客户端 |
| `BEGIN` / `COMMIT` / `ROLLBACK` | §6.7 | ✅ 接受，但每条语句独立提交（`ROLLBACK` 不撤销已执行语句，登记为已知差异） | M5 | `.slt` + 客户端 |
| 未知 `SET`（仅 MySQL 形态的未知系统变量） | §6.7 | ✅ 接受并给 warning。不含 DataFusion 配置项 | M5 | 客户端 |
| `datafusion.*` 配置 `SET` | §6.7 | ⛔ 返回 `Unsupported`（1235 / 42000），不得接受并 warning；不要用 1064（除非该语句按 MySQL 方言已经解析失败）；不要把已识别的 `datafusion.*` 当成 `InvalidArgument` 1210。不论写成一段还是多段标识符，全量或子集都不转发 | M5 | 客户端 |
| `max_connections`（默认 1024）超限 | §7.3 | ✅ 已实现，握手前拒绝新连接并返回 1040 / 08004 | M5 | 集成 |
| 1000 个空闲连接内存 < 200MB | §9 M5 | ✅ 门槛为被测 `ferrolapd` 进程 RSS < 200MB，**不扣基线**；同时记录 0 连接基线 RSS 与增量供诊断。release、与将发二进制一致（不开 tls），不临时改分配器。正式口径为 E4/E5（`c6a.4xlarge` 级，Ubuntu 24.04）；E0 本地可先跑并标记「已跑但非正式机型」，不能代替正式签收。完全测不了则记为未跑。该项是 M5 硬门禁，正式签收前必须补跑或作有保留签收；**不阻塞 P4–P8 合入** | M5 | 资源测试 |
| TLS | §6.1 | — 阶段 0 不支持 | — | — |

#### 2.10.3 SQL 语法

| 语法 | 期望 | 里程碑 | 对照 |
| --- | --- | --- | --- |
| `CREATE DATABASE [IF NOT EXISTS]`、`DROP DATABASE [IF EXISTS] [FORCE]`、`USE` | ✅ 空库直接删除；非空库无 `FORCE` 在首批写入前拒绝（1105 / HY000），带 `FORCE` 逐表删除后再删库；不存在且带 `IF EXISTS` 时成功 | M2 | [元数据 §3.8](../design/metadata.md#38-drop-的级联清理回答接入-m7)；Q-T14 |
| `CREATE TABLE [IF NOT EXISTS]` + `DUPLICATE KEY`（无 KEY 子句时取定义顺序的前 `min(3, 列数)` 列）+ `DISTRIBUTED BY HASH(...) BUCKETS n`（可省略：RANDOM、BUCKETS = CPU 核数）+ `PROPERTIES("orientation"="column")` + 列 `COMMENT` | ✅ | M2 | [MVP §7.1](../design/phase1-standalone-mvp.md#71-sql-子集) 键列规则 |
| HSAP 接口（`EngineKind::Row` / `Hybrid`、`PointLookup`、`RowStore`、`TableHandle::point_lookup`） | ✅ 接口可测（storage-api + MemEngine 替身契约测试；形态见存储 r3.15 §3.7） | M1；M4 在列存生产路径回归相关契约 | 存储 r3.15 §3.7；§1.5 |
| catalog 字段（HSAP 相关） | ✅ 内存 catalog 字段在 M1 可读写；耐久持久化在 M3（redb，重启后仍在）；M4 在列存生产路径回归 | M1（内存）/ M3（耐久）/ M4（回归） | §1.5 |
| 未实现表模型的写入 | ✅ `INSERT ... VALUES` 与 `INSERT ... SELECT` 在写入开始处复用 `ensure_phase0_write`，拒绝时返回 1235 / 42000 | M2；M4 在列存生产路径回归 | §1.5；Q-T18 |
| Unique/PK 实现、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE | 阶段 1 既定范围，不纳入阶段 0 准出。实现之后的 Unique/PK 冲突码已定为 `1062` / `23000`。合入状态：「main 上已合入，尚未发布」（#196、#198、#200、#248） | 阶段 1 | 见 §1.5 |
| 行列混存实现 | 阶段 2 既定范围，不纳入阶段 0 准出。合入状态：「规划中」 | 阶段 2 | 见 §1.5 |
| `DROP TABLE [IF EXISTS]`、`TRUNCATE TABLE` | ✅ | M2（内存）/ M4（列存） | 同上 |
| `SHOW DATABASES/TABLES`、`SHOW CREATE TABLE`、`DESC`、`SHOW FULL COLUMNS`、`SHOW VARIABLES [LIKE]`、`SHOW PROCESSLIST` | ✅ | M2 会话层（`SHOW PROCESSLIST`）；`SHOW FULL COLUMNS` 计入 M7 BI 探测；`SHOW PROCESSLIST` 协议层 M5 | MySQL |
| `INSERT INTO t [(cols)] VALUES / SELECT` | ✅ | M2 | 独立参考引擎 |
| `INSERT INTO t SELECT * FROM FILES('path'=..., 'format'='parquet\|csv')` | ✅ | M6 | — |
| DataFusion `SELECT` 全集（JOIN、聚合、窗口、子查询、CTE）、`EXPLAIN [ANALYZE]` | ✅ | M2 | 独立参考引擎 |
| `AGGREGATE KEY`、`PARTITION BY`、`ALTER TABLE`、`CREATE INDEX`、`CREATE MATERIALIZED VIEW`、`CREATE DYNAMIC TABLE`、`CREATE EXTERNAL CATALOG` | ~~⛔~~ `CREATE EXTERNAL CATALOG`：✅「main 上已合入，尚未发布」（M9-1A，#197）。限制：只支持 Iceberg 外部目录（`type` 为 `iceberg_filesystem` 或 `iceberg_rest`），且只读，向外部目录表 `INSERT` 返回 `Unsupported`；拒绝 Iceberg v1 元数据；Iceberg v2 的 position delete 与 equality delete 自 M9-3A（#213）起在读取时合并，只有非 Parquet 的数据文件或 delete 文件仍返回 `Unsupported`。其余语句（`AGGREGATE KEY`、`PARTITION BY`、`ALTER TABLE`（除 ADD/DROP COLUMN 以外的形式）、`CREATE INDEX`、`CREATE MATERIALIZED VIEW`、`CREATE DYNAMIC TABLE`）：⛔ `Unsupported`（1235 / 42000），错误信息注明计划阶段。`UNIQUE KEY` / `PRIMARY KEY` **不在本行**：未实现写入按本节 Q-T18 写入门禁验收，不把「建表语法本身一律 Unsupported」当作阶段 0 出口 | M2 | — |
| `ALTER TABLE ADD/DROP COLUMN` | ~~◐ 可选~~ ✅（只改元数据，读旧文件补 NULL）。「main 上已合入，尚未发布」（#161） | M7（若做） | — |
| `UPDATE`、`DELETE`、`INSERT OVERWRITE` | ~~⛔~~ 主键 / 唯一键行表上按 PK 的 `UPDATE` / `DELETE`：✅「main 上已合入，尚未发布」（#198）。`UPDATE` 要求单个完整主键等值条件，`DELETE` 另外接受完整主键的 `IN` 条件；部分列 `UPDATE` 仍不支持，`SET` 未列出全部非主键列时返回 `Unsupported`，是否纳入阶段 1 待决定 W-5（`docs/design/phase1-batch9-slices.md` §10，原文状态「待 Wei 决定」）；`INSERT OVERWRITE`：⛔ 仍被拒绝，「规划中」 | M2 | — |
| `KILL QUERY` | ✅ 取消运行中查询 | M2 会话层 + M5 协议层（G-13 / Q-T11，已请架构师写入 v3） | MySQL |
| 标识符：库表名大小写敏感、列名/别名不敏感且输出保留定义写法、反引号引用、建表列名大小写不敏感查重 | ✅ | M2 | MySQL `lower_case_table_names=0` |

**Q-T18 写入门禁**：M2 在写入开始处用目标表的 `TableMeta` 调用现有 `ensure_phase0_write`。仅 `keys_type=DupKeys`、`primary_key` 为空且 `orientation=column` 可写。PK / UNIQUE / 非空 `primary_key` / `orientation=row` 使用现有阶段 1 措辞，`orientation=hybrid` 使用现有阶段 2 措辞。

`CREATE` / `SELECT` / `SHOW` / `DROP` / `TRUNCATE` 不走这道写入门禁。`UPDATE` / `DELETE` / `INSERT OVERWRITE` 在阶段 0 对所有表均返回 `Unsupported`，不计入 M2 门禁语句清单。Stream Load / `FILES()` 仍在 M6，~~同样调用 `ensure_phase0_write`~~（当前写入准入见下一段）。`FILES()` 若仅为 `INSERT ... SELECT` 的数据源，M2 SQL 门禁已覆盖目标表；M6 重点验收不走 SQL INSERT 的 Stream Load HTTP 路径。

合入状态：main 上 SQL `INSERT` 与 Stream Load 的写入准入已改用 `ensure_table_write`，`PRIMARY KEY` / `UNIQUE KEY` 且 `orientation=row` 的行表可以写入，「main 上已合入，尚未发布」（#198、#200、#222）。上文 M2 写入门禁的阶段 0 条文不改。

#### 2.10.4 函数

| 类别 | 清单（MVP v5 §7.1） | 期望 | 里程碑 | 对照 |
| --- | --- | --- | --- | --- |
| DataFusion 内置 | 全集 | ✅ 由上游 `.slt` 子集 + 自写用例覆盖 | M2 | 独立参考引擎 |
| MySQL 兼容（第一批） | `ifnull`、`if`、`date_format`、`str_to_date`、`unix_timestamp`、`from_unixtime`、`curdate`/`now`、`datediff`、`date_add`/`date_sub`、`concat_ws`、`substring_index`、`database()`、`version()`、`connection_id()`、`last_insert_id()` | ✅ 每个函数至少覆盖：正常值、NULL 输入、边界值、非法参数、类型推导；与 MySQL 逐项对照 | M2（`connection_id()` 计入 M5） | MySQL |
| 清单外的 MySQL 函数 | — | 不承诺；报错信息清晰 | — | 清单维护在 `docs/reference/sql/functions.md`（取代 MVP 引用的 `docs/compat/functions.md`，见 G-11） |

#### 2.10.5 数据类型

| Ferrolap 类型 | Arrow | MySQL 列类型 | 存储往返（Parquet） | 协议文本 | 协议二进制 | 统计 / 裁剪 | 边界用例要点 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| BOOLEAN | Boolean | `TINY`(len=1) | M4 | M5（`1/0`） | M7 | M4 | NULL、true/false |
| TINYINT / SMALLINT / INT / BIGINT | Int8/16/32/64 | `TINY`/`SHORT`/`LONG`/`LONGLONG` | M4 | M5 | M7 | M4 | 最小/最大值、溢出报错、负数 |
| FLOAT / DOUBLE | Float32/64 | `FLOAT`/`DOUBLE` | M4 | M5（Rust 最短十进制，`2.0` → `2`；与 mysql CLI 显示差异见[兼容性清单](../reference/compatibility-differences.md)） | M7 | M4 | NaN、±Inf、-0.0、次正规数；NaN 对 min/max 统计的影响 |
| DECIMAL(p,s)，p ≤ 38 | Decimal128 | `NEWDECIMAL` | M4 | M5（按 scale 补零） | M7 | M4（统计用字符串） | p=38、s=0、s=p、舍入、p>38 被拒 |
| DATE | Date32 | `DATE` | M4 | M5（`YYYY-MM-DD`；合法范围 `1000-01-01`–`9999-12-31`；非法年份编码时语句失败，1235 / 42000，不饱和、不按 ISO 写出） | M7 | M4 | `1000-01-01`、`9999-12-31`；`0001-01-01` 等非法年份须拒绝；闰日、非法日期。不涉及 Q-T13 时区 |
| DATETIME | Timestamp(µs) | `DATETIME` | M4 | M5（仅当微秒非零时追加 6 位；不按会话变量截断） | M7 | M4 | 整数秒与非零微秒两种形式；时区变量 `time_zone` 影响仍待定（Q-T13 保持开放） |
| CHAR / VARCHAR / STRING | Utf8 | `VAR_STRING`(charset 45)；STRING 按 `BLOB` 长度报告 | M4 | M5 | M7 | M4（截断 64 字节） | 空串、多字节 UTF-8、> 64 字节前缀相同的串（统计截断）、CHAR 尾部空格、超长 VARCHAR(n) 行为（待定，Q-T13） |
| VARBINARY | Binary | `BLOB`(charset 63) | M4 | M5 | M7 | M4（base64） | 0x00 字节、空值 |
| JSON | Utf8 | `JSON` | M4 | M5 | M7 | — | 非法 JSON 行为（待定，Q-T13） |
| LARGEINT、无符号整数、Decimal256、ARRAY/MAP/STRUCT | — | — | — | — | — | — | ⛔ 建表被拒（Q11） |

#### 2.10.6 错误码映射（MVP v5 §6.6）

| ErrorKind | errno / SQLSTATE | 触发用例（至少） | 里程碑 |
| --- | --- | --- | --- |
| Parse | 1064 / 42000 | 语法错误（只用于 SQL 语法，不用于配置错误） | M5 |
| InvalidArgument | **1210 / HY000**（已决；`ER_WRONG_ARGUMENTS`） | ① 配置：TOML 解析失败、`auth.users` 重名、`listen_host = "localhost"`（只接受 IP 字面量）、时长格式非法（`"10x"`、`"30"`、`"1.5h"`、`"-5m"`；非法单位优先于数值溢出，`"18446744073709551616x"` 也是 1210）、宽限期不满足 `orphan_grace_period > max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin`；② 参数：`BeginTxn` 的 label 为空串 | M1（common / protocol-mysql：`ErrorKind::InvalidArgument` → 1210 / HY000 映射单测、配置校验与 `BeginTxn::validate` 单测）/ M5（配置错误发生在监听之前，进程级验收只看启动失败的退出码和诊断信息，不经协议；经协议的 1210 / HY000 由 label 为空等运行期用例验收） |
| 不属于 InvalidArgument 的边界 | `[postgres] enabled=true` → `Unsupported`（1235 / 42000）；任一账户空密码且监听非回环 → `AccessDenied`（1045 / 28000）；读配置文件失败、合法单位下的时长数值溢出 → `Internal`（1105 / HY000） | 断言这些情形**没有**被归为 1210；Snapshot / Manifest / TableHead 的格式解码错误同样保持 `Internal` | M1 单测 / M5 |
| DatabaseNotFound | 1049 / 42000 | `USE` 不存在的库 | M5 |
| TableNotFound | 1146 / 42S02 | 查询不存在的表 | M5 |
| ColumnNotFound | 1054 / 42S22 | 引用不存在的列 | M5 |
| AlreadyExists（表 / 库） | 1050 / 42S01；1007 / HY000 | 重复建表 / 建库 | M5 |
| AlreadyExists（Label） | 1105 / HY000 | `label '<label>' already used by txn <id> (<state>)`，`retryable=false` | M5（协议映射） |
| AccessDenied | 1045 / 28000 | 错误密码 | M5 |
| Unsupported | 1235 / 42000 | §2.10.3 ⛔ 清单；Q-T18 的两种 INSERT 写入门禁 | M2（SQL / 写入入口）/ M5（协议） |
| 其他（含 Internal） | 1105 / HY000 | 内部错误；非空库无 `FORCE` 的 `DROP DATABASE`（`retryable=false`），文案为 `database '<name>' is not empty; drop the tables first or use FORCE` | M2（Q-T14）/ M5（协议） |
| Conflict、ResourceExhausted | 1105 / HY000（G-03，已决策） | 提交冲突重试用尽；超过 `max_files_per_table` | M4（存储触发）/ M5（经协议映射） |
| Unique/PK 冲突（实现 Unique/PK **之后**） | **1062 / 23000**（已决） | 主键 / Unique 键冲突 | 阶段 1（不纳入阶段 0 准出） |

#### 2.10.7 行为要点（重点项）

| 行为 | Ferrolap 期望 | 对照方式 | 里程碑 |
| --- | --- | --- | --- |
| 建表 DDL 子集与 `SHOW CREATE TABLE` 输出 | 接受同一份 DDL；输出格式差异登记 | 结果对比工具 | M2 / M5 |
| `DUPLICATE KEY` 省略时的默认排序键 | 未写任何 KEY 子句时按定义顺序取前 `min(3, 列数)` 列，不跳过非法类型，不补 `NOT NULL`（Q-T14） | 同上 | M2 |
| `STRING` 作为键列 | 禁止 | [兼容性差异清单](../reference/compatibility-differences.md) | M2 |
| 非空库的 `DROP DATABASE` 未指定 `FORCE` | 拒绝，MVP 无 `RECOVER` | [兼容性差异清单](../reference/compatibility-differences.md) | M2 |
| `BUCKETS` 省略、RANDOM 分布 | BUCKETS = CPU 核数 | 同上 | M2 |
| Stream Load header 子集与响应字段（`TxnId`、`Label`、`Status`、`Message`、`NumberTotalRows`、`NumberLoadedRows`、`NumberFilteredRows`、`LoadBytes`、`LoadTimeMs`） | 字段名与语义按上述列表 | curl 对照脚本 | M6 |
| label 重复 | `Label Already Exists` | 同上 | M6 |
| `max_filter_ratio` 超限 | 整体失败，不可见 | 同上 | M6 |
| `columns` header | ~~**只做列名映射**；表达式被拒（已知差异）~~ `columns` 表达式与 `where` 过滤：✅「main 上已合入，尚未发布」（S1-L5，#254） | 同上 | M6 |
| 系统变量与探测语句返回值 | 客户端可用即可；数值差异登记 | 探测回放 | M5 / M7 |
| 事务语句 | 接受但每条独立提交（已知差异） | `.slt` | M5 |
| `information_schema.schemata/tables/columns` | 列集合满足 BI 探测 | 结果对比工具 | M7 |
| 错误码 | 按 §2.10.6 | 结果对比工具 | M5 |
| 默认端口 9030 / 8030 | 默认 9030 / 8030 | 集成 | M5 / M6 |

### 2.11 功能覆盖矩阵

测试类型缩写：U 单元、I 集成、S sqllogictest、D 结果对比、C 客户端矩阵、SC 存储一致性、F 故障注入、O MinIO、L 导入、B 基准、R 性能回归、G 工程门禁。自动化归属：**开发**（模块开发者）、**测开**（测试开发工程师）、**基准**（性能基准工程师）、**手工**（测试经理执行/评审）。

| # | 功能 | 首个里程碑 | 后续回归里程碑 | 测试类型 | 自动化归属 | 运行频率 |
| --- | --- | --- | --- | --- | --- | --- |
| F01 | workspace、工具链 1.100.0、MSRV 1.94 | M0 | 全程 | G | 测开 | PR |
| F02 | `deny.toml` 许可证 / advisories / bans | M0 | 全程 | G（含负向 fixture） | 测开 | PR |
| F03 | 依赖方向检查、`cargo tree -d` 单一主版本 | M0 | 全程 | G（含负向 fixture） | 测开 | PR |
| F04 | `ferrolapd --config` 启动 / 退出、配置校验、环境变量覆盖；`[postgres] enabled=true`、任一账户空密码且非回环监听、宽限期检查不通过均拒绝启动 | M0（单元级校验） | M5（拒绝启动行为）、M8 | U、I | 测开 | PR |
| F05 | `ferrolap-common` 错误分类、ID、配置结构 | M0 | M1 | U | 开发 | PR |
| F06 | `ferrolap-types` 类型映射 | M1 | M4、M5、M7 | U、S | 开发 / 测开 | PR |
| F07 | `MetaStore` trait + 内存实现 | M1 | M3 | U、SC | 开发 / 测开 | PR |
| F08 | `storage-api` trait、Snapshot/Manifest 模型、`Committer`、`SnapshotDiff`、`MemEngine` | M1 | M4 | U、SC | 开发 / 测开 | PR + 每日 |
| F09 | `ferrolap-protocol` 抽象（`QueryBackend`、`QueryOutput`） | M1 | M5 | U | 开发 | PR |
| F10 | `IdentifierPolicy` / `MySqlPolicy`（MVP §6.8）。列名查找与 DDL 查重共用 `column_matches`，按 `to_uppercase().to_lowercase()` 折叠，无土耳其语定制或 Unicode 规范化。覆盖 ß/SS、Σ/σ/ς、I/i/ı 等价，İ 与 i 不等价，İ 与 `i + U+0307` 等价，ẞ 与 ß 不等价，预组与分解不等价（é 与 `e + U+0301`），é 与 e 不等价。以 `mysql_unicode_folding_approximation_boundaries` 及 §6.8 折叠用例为金标准；映射来自 Rust 标准库的 Unicode 表，工具链升级若改变断言结果，回归须失败并先单独裁定。 | M1（trait）/ M2 | M5 | U、S、D | 开发 / 测开 | PR |
| F11 | OLAP DDL 子集与 `Unsupported` 清单（`UNIQUE KEY` / `PRIMARY KEY` 未实现写入见 F56，不按本条一律 Unsupported） | M2 | M4、M5 | U、S、D | 测开 | PR |
| F12 | INSERT VALUES / SELECT、INSERT `DataSink` | M2 | M4 | S、SC | 测开 | PR |
| F13 | SELECT 全集、`EXPLAIN [ANALYZE]` | M2 | M4、M5 | S、D | 测开 | PR + 每日 |
| F14 | 系统变量（`VarProvider`）、SHOW / DESC | M2 | M5、M7 | S、D、C | 测开 | PR |
| F15 | MySQL 兼容函数（第一批） | M2 | M5 | S、D | 测开 | PR |
| F16 | 会话、`Engine` 内嵌 API、调度组字段 | M2 | — | I | 测开 | PR |
| F17 | 准入控制、`queue_timeout`、`query_timeout`、内存上限 | M2 | M8 | I | 测开 | PR + 每日 |
| F18 | `KILL QUERY`、`SHOW PROCESSLIST` | M2（会话层） | M5（协议层） | I、C | 测开 | PR |
| F19 | TPC-H 派生 22 条（SF0.01，运行时获取） | M2 | M4、M5 | S、B | 测开（`.slt` 生成器）/ 基准 | PR |
| F20 | redb `MetaStore`：catalog、表头、ID、label、事务记录 | M3 | M4、M6 | U、SC、F | 开发 / 测开 | PR + 每日 |
| F21 | MetaStore 条件批量写 / 并发 CAS | M3 | M4 | SC、F | 测开 | PR + 每日 |
| F22 | `LOCK` 进程互斥 | M3 | — | I | 测开 | PR |
| F23 | 列存 v0：MemTable、分桶、排序、Parquet 写、文件级统计 | M4 | M6、M8 | U、SC、S | 开发 / 测开 | PR |
| F24 | 提交与冲突重试、`commit_max_retries` | M4 | — | SC、F | 测开 | PR + 每日 |
| F25 | 多级裁剪（bucket → Manifest → 文件）与 `EXPLAIN` 裁剪计数 | M4 | M8 | S、B | 测开 / 基准 | PR |
| F26 | 本地持久后端（`DurableLocalFileSystem`，fsync） | M4 | — | U、F | 测开 | PR 门禁在 E0 执行；每日 macOS 持久性（托管 **批准前禁用**） |
| F27 | 内存后端 / S3 后端（MinIO，功能正确性计入 M4，性能不计） | M4 | M8 | SC、O | 测开 | PR 子集在 E0 执行；每日托管任务**批准前禁用**（本地可行时不产生账单） |
| F28 | `changes_between` | M4 | — | SC | 测开 | PR |
| F29 | 快照过期与孤儿 GC（进行中事务保护、宽限期、限速、指标） | M4 | M6 | SC、F | 测开 | PR + 每日 |
| F30 | `TRUNCATE` / `DROP TABLE` / `DROP DATABASE [FORCE]` 的存储语义 | M4 | — | S、SC | 测开 | PR |
| F31 | 小文件保护 `max_files_per_table` | M4 | M6 | SC、L | 测开 | 每日 |
| F32 | 元数据缓存：快照缓存 + 显式装上 `CachedParquetFileReaderFactory`（G-02，已决策；验收命中与 `[storage.cache]` 配置） | M4 | M8 | SC、B | 测开 / 基准 | PR 配置用例 + 每日 |
| F33 | Manifest 合并（默认开启，G-01，已决策） | M4 | M6 | SC、F | 测开 | PR 小规模 + 每日 |
| F34 | MySQL 握手、认证、命令、文本结果集流式编码 | M5 | M7 | U、C、S | 开发 / 测开 | PR + 每日 |
| F35 | 类型 / 错误码映射 | M5 | M7 | U、C、D | 开发 / 测开 | PR |
| F36 | 客户端探测语句（CLI 8.4 LTS、JDBC、PyMySQL、mysqlclient-python） | M5 | M7、M8 | C | 测开 | M5 / P9 总验收（不作为单个协议 PR 合入门禁）；每日全矩阵（规划，**批准前禁用**） |
| F37 | 连接资源（1000 空闲连接、`max_connections`） | M5 | M8 | I、R | 测开 / 基准 | 每日 |
| F38 | `/api/health`、`/metrics` | M6 | M8 | I | 测开 | PR |
| F39 | Stream Load（CSV/JSON、header、label、过滤率、超时、100-continue、流式） | M6 | M8 | L、D、F | 测开 | PR + 每日 |
| F40 | `FILES()` 表函数、`files_allowed_dirs` 白名单 | M6 | — | S、L | 测开 | PR |
| F41 | 大文件导入（10GB CSV）、SF10 导入 | M6 | M8 | L、B | 测开 / 基准 | 每日 / 每周 |
| F42 | 数据 Compaction（默认关闭，M6 交付；可用 `ADMIN COMPACT TABLE` / `POST /api/{db}/{table}/_compact` 手动触发，G-01） | M6 | M7 | SC、F、L | 测开 | PR 功能 + 每日 |
| F43 | `COM_STMT_*` 与二进制协议 | M7 | M8 | C、U | 测开 | 每日 |
| F44 | `information_schema`（M7 验收，M2 起可先做部分）、BI 探测 | M7（M2 起 ◐） | M8 | S、C、D | 测开 | PR |
| F45 | `ALTER TABLE ADD/DROP COLUMN`（~~可选~~「main 上已合入，尚未发布」，#161） | M7（若做） | — | S、SC | 测开 | PR |
| F46 | 基准脚本、ClickBench 运行时下载、许可证守卫 | M8 | — | B、G | 基准 / 测开 | 每日 |
| F47 | SF10 / SSB SF10 / ClickBench 43 条正确性与基线 | M8 | — | B | 基准 | 每周 / 发版 |
| F48 | 每日性能回归连续 7 天稳定 | M8 | — | R | 基准 | 每日 |
| F49 | 部署文档、v0.1.0 发布说明的可执行性 | M8 | — | 手工 | 手工 | 发版 |
| F50 | Iceberg 只读外部 Catalog（可选；只读外部 Catalog 与扫描「main 上已合入，尚未发布」，M9-1A #197 起至 M9-8A #249） | M9 | — | S、B | 测开 / 基准 | 验收细节待 Q-T05，靠近 M9 再补 |
| F51 | 配置拒绝启动：`[postgres] enabled=true`、任一账户空密码且非回环、宽限期检查失败 | M0（单元校验） | M5（拒绝启动） | U、I | 测开 | PR |
| F52 | `cargo fuzz`（MySQL 包解析、SQL 解析、Stream Load 解码） | M5 起语料就绪 | M6（Stream Load 解码） | L13 | 测开 | 零费用路径可本地短时试跑以校准时长；托管 / 每日 CI **批准前禁用** |
| F53 | HSAP 接口可测：storage-api + MemEngine 替身契约测试 | M1 | M4 | U、SC | 测开 | 随 M1 门禁（零费用路径） |
| F54 | HSAP 阶段 1：Unique/PK、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE | 阶段 1（不纳入阶段 0 准出） | — | 待阶段 1 计划细化 | — | 不在阶段 0 运行。冲突码已定为 `1062` / `23000`。合入状态：「main 上已合入，尚未发布」（#196、#198、#200、#248） |
| F55 | HSAP 阶段 2：行列混存 | 阶段 2（不纳入阶段 0 准出） | — | 待阶段 2 计划细化 | — | 不在阶段 0 运行。合入状态：「规划中」 |
| F56 | 未实现 PK/UNIQUE 表写入必须报错（SQL / 写入开始处） | M2 | M4 | S、I | 测开 | 用户可见报错在 M2 验收；M4 在列存生产路径回归。两种 INSERT 的门禁返回 1235 / 42000（§2.10.3，Q-T18） |
| F57 | HSAP catalog 字段耐久持久化（redb，重启后仍在）；内存 catalog 字段在 M1 可读写 | M3（耐久）；M1（内存读写） | M4 | U、SC、I | 测开 | M4 在列存生产路径回归持久化 |

---

## 3. 环境与数据（注明哪些运行时下载，哪些允许入库）

### 3.1 测试环境

| 环境 | 用途 | 规格 / 来源 | 备注 |
| --- | --- | --- | --- |
| E0 零费用路径（**当前默认**） | L1~L9、L12 等与 PR 门禁相同的检查；本地短时试跑（含校准 fuzz 时长） | 开发者 / 测试人员本地机器；或将来 **Wei 提供的**自托管 runner | 不产生 GitHub Actions 托管账单，不采购云主机。自托管 runner 只有 Wei 提供机器后才能用，本计划不自行开通云资源。workflow 可以先写，但不得挂到会计费的托管 runner 上 |
| E1 GitHub 托管 runner（Linux x86_64） | 规划中的 PR Linux 全量、SF0.01 正确性冒烟（L1~L9、L12） | GitHub Actions 托管 | **不用于性能判定**（基准方案 §7.2）。用量估算见 `ci-cost-estimate.md`。**批准前禁用**，包括每个 PR 的 Linux 托管任务。Wei 另行提供机器或明确批准前不开 |
| E2 macOS（arm64）托管 runner | 本地后端持久性（平台矩阵已采纳） | GitHub Actions macOS | 规划为每日任务，**不挂每个 PR**。单价高于 Linux，**批准前禁用** |
| E3 Docker 服务容器 | MinIO；客户端矩阵（CLI 8.4 LTS/9.x、JDBC、PyMySQL、mysqlclient-python、Go）；MySQL 8.0 单机镜像（行为对照） | 公共镜像，版本在 `benchmarks/versions.toml` 或测试专用版本清单中锁定 | 可在 E0（本地）使用。若放到会计费的托管 runner 上，**批准前禁用** |
| E4 回归专用固定机 | 性能回归、nightly 基准 | 基准方案 §4.1、§11 | **现在不采购、不开通**；须经 Wei 批准。规格与运维与发布工程师对齐 |
| E5 标准对比机（按需） | 里程碑验收基准 | `c6a.4xlarge` + 500 GB gp2（基准方案） | 按需计费，**现在不采购、不开通**；启用前报项目经理转 Wei 审批 |
| E6 测试经理本地环境 | 手工探索测试、DBeaver GUI 冒烟、用例评审 | — | 与 E0 共用本地机器时，手工结果与自动化结果分开记录 |

### 3.2 测试数据

| 数据 | 来源 | 是否入库 | 说明 |
| --- | --- | --- | --- |
| 自写 `.slt` 中的内联小数据 | 测试经理 / 测开编写 | ✅ 入库 | Apache-2.0 |
| 类型边界数据集（每种类型的最小/最大/NULL/特殊值） | 自写生成器（`ferrolap-testkit` 数据生成） | ✅ 生成器入库；生成结果不入库 | 固定种子，可重放 |
| proptest 随机序列 | proptest | 只入库失败回归种子（`proptest-regressions/`） | 种子文件不含第三方内容 |
| Stream Load 样例 CSV/JSON（小于 1MB） | 自写 | ✅ 入库 | 含畸形行、编码错误、超宽行、空文件 |
| 10GB 级 CSV | 运行时生成（tpchgen 或自写生成器） | ❌ | 缓存目录 |
| TPC-H 派生 SF0.01/SF1/SF10/SF100 数据 | tpchgen 运行时生成 | ❌ | `$FERROLAP_BENCH_CACHE` |
| TPC-H 派生查询文本、运行时生成的 `.slt` | apache/datafusion 固定 commit | ❌ | 同上 |
| SSB 数据 / 查询 | tpchgen 转换（脚本入库）+ 上游 Apache-2.0 仓库固定 commit 查询（G-08，已确认） | 脚本 ✅；数据与查询 ❌ | 报告注明不可与外部 SSB 数字直接比 |
| ClickBench 数据 / DDL / 查询 | ClickBench 固定 commit、ClickBench 官方数据集地址 | ❌（CC BY-NC-SA 4.0，零拷贝） | Ferrolap 方言 `hits` 建表语句按基准方案 D13 运行时转换，不入库 |
| 参考结果（独立参考引擎 / DataFusion 计算，ClickBench 上游参考结果） | 运行时计算 | ❌ | 缓存 |
| DataFusion 上游 `.slt` 子集 | apache/datafusion（Apache-2.0） | ✅ 入库（保留来源与许可证头，带导入清单） | 排除基准相关文件 |
| 自写建表语句（TPC-H/SSB 的 Ferrolap 版本） | 自写 | ✅ 入库 | 基准方案 D6 |
| 探测语句清单 `tests/clients/probe_queries.md` | 测试经理整理（来源：客户端源码/抓包） | ✅ 入库 | 只含客户端发出的系统语句，不含基准查询 |

### 3.3 配置基线

- 默认用 MVP v5 §7.3 的配置；测试专用覆盖项（如缩短 `snapshot_retention`、`orphan_grace_period` 以加速 GC 用例）只通过环境变量或测试配置文件注入，并在结果中记录配置 sha256。
- 需要“时间推进”的用例（label 保存 3 天、快照保留 24 小时、宽限期 1 小时）**不得真实等待**：需要测试开发工程师提供可注入时钟或等价机制（§5.3 接口点 I-07）。

---

## 4. 通过准则

### 4.1 缺陷分级

| 级别 | 定义 | 典型例子 | 处置时限（建议） |
| --- | --- | --- | --- |
| **S1 致命** | 数据错误、数据丢失、违反一致性模型、崩溃后不可恢复、安全或许可证合规问题 | 查询结果错误（`wrong_result`）；已确认提交在崩溃后丢失；GC 删除被引用文件；label 与数据不一致；`ferrolapd` panic/崩溃；ClickBench/TPC 文本被提交进仓库；`files_allowed_dirs` 被绕过 | 立即处理；阻塞合入与里程碑准出 |
| **S2 严重** | 主要功能不可用或无合理绕行 | 某个必测客户端无法连接；Stream Load 某 header 失效；性能门槛未达；内存随导入大小线性增长 | 当前里程碑内修复；阻塞里程碑准出 |
| **S3 一般** | 功能可用但行为与设计/对照不符，有绕行 | 错误码映射不对；`SHOW` 输出与 MySQL 不一致且未登记；错误信息不清晰 | 可延期，需在测试报告中列出 |
| **S4 轻微** | 文案、日志、文档、易用性 | 警告措辞；指标名称不规范 | 排期处理 |

- 优先级（P0~P3）由缺陷管理工程师在分诊时结合影响面设定；**S1 默认 P0**。性能回归自动开出的 `perf-regression` issue 默认 S2，确认后调整。
- “结果错误”不论出现在哪个入口（内嵌 / 协议 / 基准），一律 S1。

### 4.2 用例标识与追溯

- 用例 ID：`TC-<里程碑>-<区域>-<三位序号>`，区域取 `ENG`（工程）、`TYP`、`CAT`、`STO`、`MET`、`SQL`、`FUN`、`PRO`（协议）、`CLI`（客户端）、`LOD`（导入）、`GC`、`FLT`（故障注入）、`OBJ`（MinIO）、`PRF`（性能，引用基准方案）。例：`TC-M4-FLT-007`。
- 每条用例标注：设计出处（如 `MVP v5 §5.4`、`存储 r3.15 §5.5`）、测试类型、自动化归属、是否计入验收。
- 追溯矩阵 = §2.11 功能覆盖矩阵 + 用例 ID 列（随用例落地补全，存放于 `docs/test/` 下的配套表，待定）。

### 4.3 通用准入与准出

**里程碑测试准入（进入验收测试）**

1. 里程碑变更在**当前零费用路径**上检查全绿（本地跑，或将来 Wei 提供的自托管 runner）。这对应 MVP v5 §9「每个 PR 能独立合入、CI 全绿」的质量要求，但**不以 GitHub 托管 runner 已经运行为准入前提**。托管 CI（包括每个 PR 的 Linux）在批准前保持关闭。
2. 本里程碑新增功能的用例已评审（测试经理）并已自动化（测开），自动化率见各里程碑。
3. 前一里程碑的回归集全绿；无未关闭的 S1。
4. 本次已决策事项按本文执行。仍开放的待决项见 §6.3，未决细节不计入里程碑准出。v3 入库阻塞项（§6.4）未解除前，不得把未恢复的 v3 草案当作验收依据。

**里程碑测试准出（通用条件，各里程碑另有专项标准）**

1. 本里程碑计入验收的用例**通过率 100%**；已知差异全部登记且经项目经理确认。
2. 缺陷阈值（G-14 / Q-T10，已决策）：**S1 = 0；S2 = 0**（书面豁免须带修复里程碑）；S3 未关闭数 ≤ 10 且全部有处理计划。
3. 回归：此前所有里程碑的验收用例在本里程碑末全部通过。
4. 覆盖率（G-14 / Q-T10，已决策）：M4 前只报告；M4 起计入准出，高风险 crate 行覆盖率 ≥ 80%，其余 ≥ 60%。
5. 性能：达到基准方案 §6.1 对应行的门槛（“仅记录”的项只要求有记录）。
6. 产出里程碑测试报告（§5.1），列出通过率、缺陷统计、已知差异、豁免与风险。
7. **阶段 0 HSAP 正式准出**（Wei 2026-11-13，详见 §1.5；不编造额外指标）：验收接口，以及「未实现 PK/UNIQUE 表写入必须报错」，并按正式映射验收 catalog 字段耐久持久化。纳入本阶段 0 总体准出，按架构师映射执行：**M1** 接口可测（storage-api + MemEngine 替身契约测试），内存 catalog 字段可读写；**M2** 用户可见「未实现 PK/UNIQUE 表写入必须报错」（SQL / 写入开始处）；**M3** catalog 字段耐久持久化（redb，重启后仍在）；**M4** 在列存生产路径上回归 M2 报错与 M3 持久化。阶段 0 最迟在收口前必须同时满足这几条。D2 是产品决策编号，不是里程碑，验收不挂在 D2 上。阶段 1 的 Unique/PK、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE，以及阶段 2 的行列混存，**不纳入**本阶段 0 准出。

**发布准出（M8 / v0.1.0）**：除上述外，许可证守卫与 `cargo deny` 全绿；部署文档按步骤在干净环境执行一次成功。全客户端矩阵每日任务连续 7 天全绿、故障注入大规模任务连续 7 天无 S1：若相应任务尚未获批在计费环境运行，则在零费用路径上按已能执行的范围验收，**不把「托管任务未跑」判为测试失败，也不降低最终准出条数**（R-12）；需要时由项目经理调整窗口。§1.5 的阶段 0 HSAP 条文须已按 M1–M4 映射验收并完成 M4 回归；最迟在阶段 0 收口（含本发布准出）前必须同时满足。

### 4.4 里程碑测试计划（M0–M9）

> 里程碑名称、交付物与原始验收标准取自 MVP v5 §9；“专项验收标准”在原文基础上量化；性能门槛编号引用基准方案 §6.1。“初始值，M4 复评”的数值以基准方案最新版为准。

#### M0 工程骨架

- **范围**：workspace、`rust-toolchain.toml`（1.100.0）、`deny.toml`、各 crate 空壳与依赖方向、`ferrolap-common`、CI 第 1~4 步；**单元级配置校验**（Q-T12，2026-11-27 收紧）：`[postgres] enabled=true`、任一账户（含缺省的隐式 root）空密码且监听非回环、宽限期必须大于最长超时（存储 r3.15 公式另含 `gc_clock_skew_margin`）。拒绝启动的进程级行为在 ferrolapd 装配完成后的 M5 验收。
- **专项验收标准**：
  1. build / test / clippy（`-D warnings`）/ deny 在 `main` 上全绿。
  2. 依赖方向检查脚本可用，且**负向用例 100% 被拦截**：至少 4 个故意违规的 fixture（核心 crate 依赖 `ferrolap-protocol-*`；`storage-api` 依赖 `datafusion`；出现第二个 arrow 主版本；引入禁用许可证依赖）各自让 CI 失败。
  3. `ferrolapd --config <合法配置>` 能启动并在收到退出信号后正常退出（退出码 0）；非法配置、缺失文件时非 0 退出且错误信息可读。
  4. 配置校验单元测试覆盖 Q-T12 三类非法组合，均判定为不可接受配置（给出明确错误信息）。此时若尚无完整装配后的守护进程，不要求在本里程碑做进程级拒绝启动验收。
  5. 缺陷：S1 = S2 = 0。
- **用例设计思路**：
  - 等价类：合法配置 / 缺项（取默认值）/ 非法类型 / 未知键 / 环境变量覆盖（`FERROLAP__...`）优先级。
  - 错误路径：配置文件不存在、无读权限、端口被占用（若 M0 已监听）。
  - 门禁负向测试：用独立的 fixture 分支或 `xtask` 自检模式，避免污染 `main`。
  - 启动策略（已决策，空密码于 2026-11-27 收紧为任一账户）：`[postgres] enabled=true` 拒绝启动并给出明确错误；任一账户（含缺省的隐式 root）空密码且监听非回环时拒绝启动；宽限期检查不通过也拒绝启动。进程级验收见 M5。

#### M1 核心抽象

- **范围**：`ferrolap-types`、`ferrolap-catalog`（`MetaStore` trait + 内存实现）、`ferrolap-storage-api`（trait、Snapshot/Manifest 模型、`Committer`、`SnapshotDiff`、存储后端工厂、`MemEngine`）、`ferrolap-protocol`、`IdentifierPolicy` trait。按 §1.5：**HSAP 接口可测**（storage-api + MemEngine 替身契约测试）；**内存 catalog 字段可读写**。用户可见的未实现写入报错在 M2，catalog 耐久持久化在 M3，本里程碑不提前按那两条做用户可见 / 耐久验收。
- **专项验收标准**：
  1. 所有公开 trait 有 rustdoc（建议以 `missing_docs` lint 强制，0 告警）。
  2. `MemEngine` **100% 通过存储一致性套件**（存储 r3.15 S0 清单：写后读一致、快照隔离、提交原子、abort 不可见、并发提交、版本单调、`changes_between`）；PR 规模 proptest 每属性 ≥ 256 例，每日 ≥ 10,000 例（G-14 已采纳的规模）。每日大规模任务**批准前禁用**，启用前该每日规模不强制执行。
  3. 依赖图检查：`storage-api`、`types`、`catalog`、`protocol` 中无 `datafusion`、`parquet`（存储 r3.15 S0）、无任何具体格式 / 协议 / MetaStore 实现。
  4. `MetaStore` 内存实现通过 `MetaStore` 一致性套件（为 M3 双实现对比打底）。
  5. Snapshot/Manifest JSON 往返与前向兼容单元测试 100% 通过。
  6. **HSAP 接口可测**（§1.5）：`storage-api` + `MemEngine` 替身契约测试通过。验收须覆盖哪些符号及其可见性仍开放（Q-T18，§6.3）。
  7. **内存 catalog 字段可读写**（§1.5）。耐久持久化（redb，重启后仍在）在 M3 验收，不在本里程碑要求重启后仍在。
- **用例设计思路**：
  - 状态机 / 属性测试：随机提交序列下版本单调、可见集合 = 已提交 Manifest 并集。
  - 边界：空表（Version 0 空 Snapshot）、空批次写入、单行、超宽 schema；`changes_between(from == to)`、`from > to`、跨 TRUNCATE。
  - 并发：N 个写者同时 `commit`，Duplicate 无冲突、最终行数 = 所有成功写入之和、无重复无丢失。
  - 错误路径：`abort` 后不可见；`finish` 后不 `commit` 不可见。现行列存 Duplicate 路径在阶段 1 / 阶段 2 实现到位前，对非 `column` 的 `orientation` 或尚未实现的点查调用仍可能拒绝 / 报错；这只是当前列存实现的过渡行为，**不是** HSAP 正式出口标准。
  - HSAP（§1.5）：针对 storage-api 与 MemEngine 替身编写契约测试，覆盖接口可测；对内存 catalog 字段做读写检查。用户可见「未实现 PK/UNIQUE 表写入必须报错」放到 M2（SQL / 写入开始处），不要在本里程碑按 SQL 入口验收，也不要把 D2 当作本条的挂载点。
  - 接口一致性（G-04，已决策）：以 glossary / 存储 r3.15 为准，套件按 `write_batch` + `Expect` **一次原子批次**编写；不再使用 v2 独立 `compare_and_swap` 形态。

#### M2 SQL 与查询（内存）

- **范围**：`ferrolap-sql`（方言、DDL、`MySqlPolicy`）、`ferrolap-query`（DataFusion 适配、`QueryExecutor` + `DataFusionExecutor`、INSERT Sink、系统变量、函数）、`ferrolap-session`（会话、`Engine`、调度组字段、准入控制、**会话层 `KILL QUERY` / `SHOW PROCESSLIST`**）、`ferrolap-testkit` 与进程内 sqllogictest。`information_schema` 本里程碑可先做部分（◐），正式验收在 M7。按 §1.5：本里程碑验收用户可见「未实现 PK/UNIQUE 表写入必须报错」（SQL / 写入开始处）。
- **专项验收标准**：
  1. 仓库内自写 `.slt` 覆盖 DDL、INSERT、查询、函数、标识符、`Unsupported`，在 `MemEngine` 上**通过率 100%**。
  2. TPC-H 派生 22 条（SF0.01）由测试工具运行时获取并生成 `.slt`（缓存目录，不入库），**22/22 与参考结果一致**；单条 < 1s 仅记录（基准方案 §6.1 M2）。
  3. 大小写规则用例 100% 通过；§7.1 的 `Unsupported` 语法清单**逐条**返回 `Unsupported` 且错误信息注明计划阶段（9 类语法 + `UPDATE`/`DELETE`/`INSERT OVERWRITE`，100%）。`UNIQUE KEY` / `PRIMARY KEY` **不按本条「一律 Unsupported」验收**；其未实现写入报错见第 8 条。
  4. 第一批 MySQL 兼容函数 15 组**每组至少 5 条用例**（正常 / NULL / 边界 / 非法参数 / 类型），与 MySQL 对照的差异全部归类。
  5. DataFusion 上游 `.slt` 子集：导入清单经测试经理评审；通过率基线建立，失败项全部登记（不要求 100%，但不得有未归类失败）。
  6. 许可证守卫在 M2 起生效（因运行时生成 TPC-H `.slt` 从本里程碑开始）：仓库中检出基准查询特征即失败。
  7. 会话层 `KILL QUERY` 能取消运行中查询；`SHOW PROCESSLIST` 在内嵌 / 会话 API 下列出会话与运行中查询（协议层验收在 M5）。
  8. **SQL 写入门禁**（Q-T18）：`INSERT ... VALUES` 与 `INSERT ... SELECT` 在写入开始处复用 `ensure_phase0_write`。不满足 §2.10.3 写入条件时返回 `Unsupported`（1235 / 42000），不得静默成功或写成可见数据。列存生产路径上的回归在 M4。
- **用例设计思路**：
  - DDL 等价类（Q-T14）：无 KEY 子句时覆盖 1、2、3 和多于 3 列、默认键不补 `NOT NULL`、前缀中有非法类型时整句失败。显式 `DUPLICATE KEY` 覆盖合法前 K 列（含 K>3）、跳列和错序。覆盖键列类型、PK / UNIQUE 不应用默认排序键、PK 非空约束、DECIMAL 精度边界和 M2 不接受 `ORDER BY` 排序键语法（MVP §7.1），断言非法类型返回 1210 / HY000 且包含列名和类型。分布覆盖 HASH / 省略分布、`BUCKETS` 1、默认、大值、0 与负数（错误），以及 `IF [NOT] EXISTS` 组合。
  - 删库（Q-T14）：空库可删；非空无 `FORCE` 断言 1105 / HY000、指定文案、`retryable=false`，库名与原表仍可见且库未进入 `Dropping`。带 `FORCE` 验证逐表删除后再删库；不存在且带 `IF EXISTS` 时成功。
  - 标识符：库表名大小写敏感（`Db1` vs `db1` 是两个对象）；列名大小写不敏感且输出保留定义写法；反引号含空格/保留字/中文；建表时 `a` 与 `A` 列名冲突必须报错；别名大小写；`USE` 与 `CLIENT_CONNECT_WITH_DB` 的一致性（M5 回归）。
  - 查询：JOIN 类型全覆盖（含 NULL 键）、聚合空输入、窗口帧边界、相关子查询、递归 CTE（若 DataFusion 支持）、`EXPLAIN` / `EXPLAIN ANALYZE` 输出可解析。
  - 准入控制：并发数 = `max_concurrent_queries` 时第 N+1 个排队、超过 `queue_timeout` 报错；`query_timeout` 到期取消；内存超过 `memory_limit` 时报错而非崩溃。
  - 错误路径：语法错误、未知表/列/库、类型不匹配插入、NOT NULL 列插入 NULL。
  - HSAP（Q-T18）：两种 INSERT 均覆盖可写的列存 Duplicate 空主键表，以及 PK、UNIQUE、非空 `primary_key`、row、hybrid 的拒绝路径。断言返回 1235 / 42000、现有阶段 1 或阶段 2 措辞及无可见写入；另验收 §2.10.3 所列不走门禁的语句。阶段 1 点查「不得全表扫描」的判定不在 M2。

#### M3 MetaStore 持久化

- **范围**：`ferrolap-meta-local`（redb）：catalog、`table_head` CAS、ID 分配、label、事务记录；`LOCK` 文件。按 §1.5：本里程碑验收 **catalog 字段耐久持久化**（redb，重启后仍在）。
- **专项验收标准**：
  1. 重启后元数据完整：随机 DDL/提交序列后 kill -9 重启，**1,000 轮（每日）/ 50 轮（PR）中 100%** 满足“已返回成功的写入全部存在、未返回的写入要么全有要么全无”。
  2. `MetaStore` 一致性套件在内存与 redb 两种实现上**都 100% 通过**，且二者对同一随机操作序列产生相同结果（差分测试）。
  3. 并发条件批量写：16 个并发写者 × 每者 1,000 次带 `Expect` 的 `write_batch`（G-14 已采纳的规模），每个版本恰好一个胜者、无丢失更新、ID 分配无重复且单调。
  4. `LOCK`：同一 `data_dir` 第二个进程启动失败且错误信息明确；进程被 kill 后锁可被下一次启动获取。
  5. 并发 CAS 提交吞吐**仅记录**（基准方案 §6.1 M3）。
  6. **catalog 字段耐久持久化**（§1.5）：写入 redb 后重启，相应 catalog 字段仍在。不在此编造额外指标或字段清单。内存 catalog 字段的可读写已在 M1 验收，不推迟到本里程碑才开始读写。
- **用例设计思路**：
  - 原子批次（G-04，已决策）：以 glossary / 存储 r3.15 为准，`write_batch` + `Expect` 为一次原子批次；前置条件不满足时整批不生效（不允许“表头没变但 label 已写入”）；同一批次中可含多个 `Expect`。
  - 持久性：`Durability::Immediate` 返回后立刻 kill，重启必须可见；返回前 kill，必须不可见或完整可见。
  - 边界：ID 分配器接近上界；超长 label；同名 label 并发；大量表（10,000 张）的 catalog 加载时间（记录）。
  - HSAP（§1.5）：重启后检查已写入的 catalog 字段仍然存在（redb 耐久持久化）。列存生产路径上的回归在 M4。
  - 错误路径：redb 文件损坏 / 截断 → 拒绝启动并报错（不静默重建）；磁盘满；只读文件系统。
  - 事务记录生命周期（G-07 / Q-T02，已决策，两道保护并存）：保留 `txn_timeout`、`stream_load_max_timeout`（均 30m）及启动检查（宽限期必须大于最长超时，否则拒绝启动；存储 r3.15 公式另含 `gc_clock_skew_margin`）。GC 同时不删除晚于进行中事务最早开始时间的文件。P10：启动时把残留进行中事务标为 Aborted（存储 r3.15 精细语义：仅将 `PREPARE` 置为 `ABORTED`，`PREPARED` 保留；阶段 0 无 2PC）。事务加超时。P11：合并任务（Manifest 合并与数据 Compaction）必须登记为进行中事务。v3 删掉超时配置是回退，须在 v3 入库前由架构师恢复（§6.4 DEP-02）。

#### M4 列存表格式 v0 + 存储后端

- **范围**：`ferrolap-storage-columnar`（Parquet 数据文件、Manifest、Snapshot、提交与冲突重试、文件级统计裁剪、原生 Parquet 扫描计划）；本地持久后端（fsync 文件与父目录）与内存后端；`changes_between`；快照过期与孤儿 GC；`TRUNCATE` / `DROP`；**Manifest 合并（默认开启）**；**元数据缓存**（快照缓存 + 显式装上 `CachedParquetFileReaderFactory`）。数据 Compaction 默认关闭，不在本里程碑交付。按 §1.5：本里程碑在**列存生产路径上回归 M2 报错与 M3 持久化**。
- **专项验收标准**：
  1. 存储一致性套件（含故障注入）在列存 + memory、列存 + local 上 **100% 通过**；故障注入点覆盖率 100%（§2.7 清单中每个注入点至少一个用例）；每日大规模任务在**获批启用后**连续 3 次无失败（G-14 已采纳的规模）。批准前不把未运行的每日任务当作未通过。
  2. M2 的全部仓库内 `.slt` 在列存格式上 **100% 通过**。
  3. TPC-H 派生 SF1 **22/22 正确**（基准方案 §6.1 M4）。
  4. MinIO 功能正确性（存储一致性套件 + 后端语义测试）计入本里程碑准出；性能只记录、不计门槛（G-16）。每日 MinIO 任务同样须审批后才启用。
  5. `EXPLAIN` 显示各级裁剪计数；针对排序键 / 分桶列的等值、范围、IN 谓词，裁剪用例中“被裁掉的文件数”与预期**完全一致**。
  6. 持久性：`strace`（或等价）验证 rename/hard_link 前有文件 fsync、之后有父目录 fsync，Linux 上 100% 写入路径通过。macOS 持久性在获批的每日任务中验收。
  7. GC 属性测试：随机交替写入 / TRUNCATE / kill / GC 后，当前与保留 Snapshot 引用的文件 100% 存在；宽限期外未引用文件数 = 0；长查询固定的 Snapshot 不被删；晚于进行中事务最早开始时间的文件不被删（与超时 / 启动检查两道保护并存）。
  8. 性能（基准方案 §6.1 M4）：① SF1 热几何平均 ≤ 1.3 × DataFusion CLI；② 首个 nightly 基线建立；③ PR 冒烟开始阻塞合入（阈值按 D8：10% 告警 / 15% 失败 / 几何平均 5%）；④ 复评全部门槛。
  9. 覆盖率计入准出（G-14）：高风险 crate 行覆盖 ≥ 80%，其余 ≥ 60%。
  10. Manifest 合并（默认开启）：连续 1 万次单行 INSERT 后 Manifest 数 ≤ `max_manifests`（存储 r3.15 初始值 64，以当时配置为准）；与 INSERT / TRUNCATE / 查询 / GC 并发时结果正确；合并任务登记为进行中事务（P11）。
  11. 元数据缓存：`[storage.cache]` 可配置；必须显式装上 `CachedParquetFileReaderFactory`；连续 1,000 次提交后查询不再读取快照文件；缓存命中（或未命中）有指标，验收命中与配置。
  12. **HSAP 回归**（§1.5）：在列存生产路径上回归 M2「未实现 PK/UNIQUE 表写入必须报错」，以及 M3 catalog 字段耐久持久化（重启后仍在）。不编造额外指标。
- **用例设计思路**：
  - 提交序列故障注入：对第 1~6 步逐点 kill（§2.7），每点断言“重启后可见数据 = 提交前或提交后之一，label 状态一致，孤儿文件随后被 GC”。
  - 并发：多会话并发 INSERT 同一表（Duplicate 无冲突，验证重试不重写数据与 Manifest）；`commit_max_retries` 用尽返回 `Conflict`（映射 1105 / HY000，G-03）；INSERT 与 TRUNCATE 竞争；查询与 GC 竞争（长查询期间 GC 运行）。
  - 统计与裁剪边界：全 NULL 列、单值列、NaN、字符串 > 64 字节且前缀相同（截断后 max 向上取整，不能误裁）、DECIMAL 极值、DATE 边界；`OR` 只用于文件级裁剪；cast 谓词不得误裁（存储 r3.15 O2）；`LIMIT` 在有残余谓词时不得截断文件列表（O9）。
  - 分桶：`BUCKETS 1`、bucket 数 > 文件数、HASH 列含 NULL、RANDOM 轮询均匀性。
  - 小文件保护：文件数达 `max_files_per_table` 时拒绝写入（`ResourceExhausted`，映射 1105 / HY000，G-03）；测试中把上限调小加速。
  - 本地后端：写到一半 kill 后目标 key 不存在；`list` 看不到临时文件；临时文件使用 object_store 的 `<名>#<n>` 后缀（G-06，已决策，不以 v2 的 `.tmp-` 前缀为准）；`PutMode::Create` 对已存在文件不覆盖。
  - 启动恢复：表头指向的 Snapshot / Manifest 缺失或损坏 → 该表标记不可用并报警，**不自动回退**（存储 r3.15 §5.6）。
  - `changes_between`：追加、TRUNCATE（`truncated = true`）、跨多个版本、版本不存在、已被 GC 的版本（行为待定，Q-T15）。
  - `DROP TABLE` 实际前缀与原子批次：构造当前表头中的表前缀与按当前 catalog 信息计算的前缀不同的场景，断言 `g/drop/{table_id}.storage_prefix` 等于表头中的实际表前缀，且 `c/tbn`、`c/tb`、`t/head` 同批删除。
  - `DROP TABLE` 前缀错误：表头缺失、读取或解码失败、`snapshot_path` 无法提取合法表前缀，以及直接传给 catalog 的前缀为空或形态非法，均返回 `Internal`，不写 DROP 墓碑、不删除元数据键。
  - `DROP TABLE` 提取前缀与提交之间并发同名重建：会话 A 读取旧表的表头并提取前缀后暂停，会话 B 删除旧表并以新 `TableId` 创建同名表，再让会话 A 提交以旧 `TableId` 为参数的批次。断言名称映射的 `Expect` 失败，整批不生效，`c/tbn` 仍指向新表，新表的 `c/tb` 和 `t/head` 保持原样，DROP 墓碑相对会话 A 提交前无变化。
  - `DROP TABLE` 后同名重建与延迟回收：新表 ID 不同，GC 在 `snapshot_retention` 后仅按墓碑中的前缀删除旧表对象，确认新表和按当前 catalog 信息计算的其他前缀不受影响。对象删完才清除墓碑，删除失败时保留墓碑供重试。
  - Manifest 合并与元数据缓存的用例按上面第 10、11 条计入本里程碑准出。数据 Compaction 默认关闭，本里程碑只验证关闭时行为正确，交付与开启后的准出在 M6。
  - HSAP（§1.5）：在列存生产路径上回归 M2 的未实现写入报错，以及 M3 的 catalog 字段耐久持久化（重启后字段仍在）。

#### M5 MySQL 协议 v1

- **范围**：`ferrolap-protocol-mysql`（握手、`mysql_native_password` + AuthSwitch、`COM_QUERY` 等、文本结果集流式编码、类型与错误码映射、compat 模块）；`ferrolapd` 装配完成；**协议层 `KILL QUERY` / `SHOW PROCESSLIST`**；装配后的拒绝启动行为（Q-T12）。
- **专项验收标准**：
  1. CLI **8.4 LTS**、Connector/J 8.x/9.x、PyMySQL、**mysqlclient-python** 的探测语句 **100% 成功**（以 `tests/clients/probe_queries.md` 为清单；草案 doc_version 2，协议与工程基础工程师 2026-11-27 评审确认可按现口径落地，YAML 保持 draft。100% 按 PQ-id 计，分母规则见该清单）。这是 M5 / P9 总验收门禁，不把探测 100% 成功绑在某一个协议 PR 上；单个协议 PR 只以单元测试和 `mysql_async` 集成为准出。各驱动**精确** patch 见 `tests/clients/versions.md`（正式落地；YAML 保持 draft，P9 前正式冻结；现在不要新建 `benchmarks/versions.toml`）。含 Connector/J 26.10.0 非门禁对照，不替代 9.7.0。测试环境默认 E0 本地 + 本地 E3 公共镜像。
  2. 经协议跑的 `.slt` **100% 通过**，且与进程内跑法结果逐条一致。显示转换和 `SHOW PROCESSLIST` 的形状按 §2.4 验收。
  3. MySQL 9.x CLI 实测结论记入 P5（通过 / 不通过 + 证据）；必须实测，不得预写结论。若不通过且需要提前做 `caching_sha2_password`，先回来单独授权；未授权前不得实现该路径，也不得打开 `tls`。
  4. 1000 个空闲连接时 RSS < 200MB（MVP v5 §9；基准方案 §6.1 M5②）。构建为 release，与将要发布的二进制一致（不开 tls）。分配器用生产二进制实际使用的分配器；当前仓库未见 jemalloc，不要为这次测量临时改分配器。指纹记录分配器、commit、`Cargo.lock` sha256。正式口径对齐基准方案标准对比机（E4/E5，`c6a.4xlarge` 级，Ubuntu 24.04）。机器未到位时，允许在记录完整指纹的 E0 本地先跑一版，标记为「已跑但非正式机型」，不能代替正式机型上的签收数字。「空闲」指已完成认证（P4 可用测试 backend 放行），无在途查询、无未消费结果流；不强制已选库。建立 1000 条连接后稳定数秒再采样。门禁用被测 `ferrolapd` 进程的 RSS，**不扣基线**；同时记录 0 连接基线 RSS 和增量，供诊断，不另设新的协议开销数字。完全测不了：记入验收记录为未跑。该项是 M5 硬门禁，正式签收前必须补跑或作有保留签收（对该项保留）。**不阻塞 P4–P8 合入**。
  5. 类型映射（§2.10.5）与错误码映射（§2.10.6）表格**每一行**至少一个经协议的用例，100% 通过（含 `Conflict`、`ResourceExhausted` → 1105 / HY000）。监听之前的启动失败（配置类 `InvalidArgument`、`[postgres] enabled=true`、非回环地址下任一账户空密码、读配置文件失败等）按进程退出码与诊断信息验收，不要求经协议；运行期非法参数（如空 label）经 MySQL 验证 1210 / HY000。JSON / `CHAR(n)` / `VARCHAR(n)` 须在类型表验收前把 `LogicalType` 传到编码器（Arrow 字段元数据，例如 `ferrolap.logical_type`）。
  6. 性能（基准方案 §6.1 M5）：经协议 SF1 22/22；协议开销（MySQL vs embedded 热几何平均差）≤ 10%。
  7. Q13 经 MySQL 协议验收。按握手连接编号升序返回 `Id, User, Host, db, Command, Time, State, Info`。无符号 `Id` 等于 `CONNECTION_ID()`，`User` 为认证用户名，`Host` 含对端端口（IPv6 带方括号），`db` 未选库时为 NULL。执行中（含准入等待及观察语句自身）为 `Query`，空闲为 `Sleep`，`Time` 为当前状态的整秒数，`State` 恒空，`Info` 在空闲时为 NULL，普通列表限前 100 字符，`FULL` 返回完整 SQL。跨连接 `KILL QUERY` 回 1317 / 70100（`Query execution was interrupted`）给被取消语句，连接可复用且多语句请求停止执行；对空闲连接或自身执行则直接成功。裸 `KILL` 和 `KILL CONNECTION` 取消当前语句并关闭目标连接，自身先收 OK 再断开。未知、已关闭或超出 u32 的编号回 1094 / HY000（`Unknown thread id: <id>`），`KILL MUTATION` 回 1235 / 42000。进程内 `.slt` 按原会话层列验收。协议测试比较 `COM_PROCESS_INFO` 与普通列表结果，并验证 `COM_PROCESS_KILL` 与 SQL 终止连接语义一致。取消写出测试覆盖满长消息以空续包收尾后直接回 1317，以及跨包行先写完真实续包再回 1317。
  8. 拒绝启动（装配后验收）：`[postgres] enabled=true` 拒绝启动并给出明确错误；任一账户（含缺省的隐式 root）空密码且监听非回环时拒绝启动；宽限期检查不通过也拒绝启动。
- **用例设计思路**：
  - 握手 / 认证：正确 / 错误密码；未知用户（文案不得泄露用户是否存在）；空密码 + 非回环监听（任一账户）；客户端默认 `caching_sha2_password` 触发 AuthSwitch；`CLIENT_CONNECT_WITH_DB` 指定不存在的库（1049）。P4 须覆盖每连接随机 `salt()`。
  - 结果集：0 行、1 行、跨多个 RecordBatch 的大结果集（验证流式、不物化，观察 RSS）；超宽行；每种类型 + NULL；`Dictionary` / `Utf8View` / `LargeUtf8` 列；DECIMAL 补零；DATETIME 仅当微秒非零时追加 6 位；FLOAT/DOUBLE 最短十进制；Date32 非法年份拒绝；JSON / `CHAR(n)` / `VARCHAR(n)` 的 `LogicalType` 元数据。
  - 多语句：成功 + 失败混合时的结果序列（已成功结果仍发出，随后跟 ERR）；未声明 `MULTI_STATEMENTS` 的多语句须拒绝。默认 flags 下必须跑多语句探测的是 CLI 8.4 与 mysqlclient（JDBC / PyMySQL 默认不宣告 `MULTI_STATEMENTS`，只在显式打开后对照）。`SHOW WARNINGS` 跟在「MySQL 形态未知系统变量」的未知 `SET` 之后（「未知 `SET` 接受并 warning」不覆盖 DataFusion 配置项）。变量名以 `datafusion.` 开头的 `SET`（包括 `datafusion.execution.*`、`optimizer.*`、`sql_parser.*`、`catalog.*`、`runtime.*`、`explain.*` 等全部前缀，无论写成一段还是多段标识符）必须返回 `Unsupported`（1235 / 42000），不得接受并 warning。预处理命令的 1047 / 08S01 实现范围及 `CLOSE` 的无响应行为见 §2.10.2。
  - 连接生命周期：`COM_PING`、`COM_QUIT`、客户端异常断开（半开连接）时服务端资源回收；查询执行中断开连接 → 查询被取消（不要故意跑完）；连接任务退出时必须调用 `close_session`（含 QUIT、错误、取消、对端掉线），漏调导致进程行泄漏视为实现缺陷；`max_connections` 达上限。
  - 并发：多个连接并发查询与 DDL；同一连接的命令顺序性。
  - 错误路径：超过 `max_allowed_packet` 的请求；畸形包。注意 opensrv 对精确匹配 `SELECT @@max_allowed_packet` 会拦截并写死 67108864，不走 `on_query`（已知差异）。`cargo fuzz` 覆盖 MySQL 包解析、SQL 解析（M6 再纳入 Stream Load 解码），放在 Linux 每日短时任务；**纳入费用估算，批准前禁用**（Q-T09）。
  - `COM_FIELD_LIST` 已实现，覆盖当前库查表、通配符及错误响应。
  - 已知差异登记：事务语句每条独立提交，`ROLLBACK` 不撤销。FLOAT / DOUBLE 与 mysql CLI 的显示有差异。`SELECT @@max_allowed_packet` 由 opensrv 拦截。P4 登记的问候 collation、列 charset / decimals、认证错误码、未支持命令响应及 capability 后三位均已修正，见 §2.10.2。

#### M6 导入

- **范围**：`ferrolap-http`（health、metrics、Stream Load）；`FILES()` 表函数；**数据 Compaction**（默认关闭，本里程碑交付；可用 `ADMIN COMPACT TABLE` 与 `POST /api/{db}/{table}/_compact` 手动触发，不受 `enabled` 限制）。
- **专项验收标准**：
  1. 用户文档中的 curl 示例全部可执行并得到文档所述结果。
  2. begin 阶段发现 label 重复时返回 `Label Already Exists`，`ExistingJobStatus` 对 PREPARE 为 `RUNNING`、对 VISIBLE 为 `FINISHED`（PREPARED 的文案按接入设计 §5.3 为建议值 `"PREPARED"`，阶段 1 才会出现）。同一 label 并发提交时**恰好一个成功**，数据只出现一次。提交期 `LabelTaken`（议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)，已裁定）：响应 `Status` 为 `Label Already Exists`，**不含** `ExistingJobStatus` 字段（不得出现 `"UNKNOWN"`，也不得为补该字段而重读事务）；经 MySQL 协议为 1105 / HY000，**不是 1062**（接入设计 §4.6.1、§5.3、§16.5；实现 #128；#128 只实现事务层，HTTP 映射随 M6 实现）。
  3. 导入 10GB CSV 时 RSS 不随文件大小线性增长（1GB / 5GB / 10GB 三档峰值 RSS 斜率接近 0），峰值 ≤ 4 GiB（基准方案 §6.1 M6②）。
  4. 可导入 TPC-H 派生 SF10，**行数 100% 一致**。
  5. Stream Load header 子集（`label`、`format`、`column_separator`、`row_delimiter`、`columns`、`skip_header`、`strip_outer_array`、`max_filter_ratio`、`timeout`）**每个 header 至少 3 条用例**（正常 / 边界 / 非法），响应字段与上文所列字段的差异全部归类。
  6. 导入中途 kill：重启后数据不可见、label 未被占用（可重试成功），孤儿文件被 GC。
  7. 性能（基准方案 §6.1 M6）：记录 Stream Load 速度与存储总量并建立基线；SSB 转换脚本就绪（口径见 G-08）。
  8. 数据 Compaction 准出（G-01，按原预备追加项计入）：开启后连续 1 万次单行 Stream Load 不触发 `max_files_per_table`；关闭时行为与 M4 相同；手动触发（`ADMIN COMPACT` / HTTP）与导入、查询并发时结果正确；Compaction 任务登记为进行中事务（P11）。
- **用例设计思路**：
  - 等价类：CSV / JSON（对象数组 + `strip_outer_array`、逐行 JSON）；分隔符为多字符 / 特殊字符 / 与数据冲突；`skip_header` 0/1/大于行数。
  - 边界：空请求体；只有表头；单行；最后一行无换行；`max_filter_ratio` = 0、恰好等于、略超（精度 1 ppm：多于 6 位小数向下截断，小于 0、大于 1 或科学计数法为 1210 / HY000，见接入 §8.3）；请求体等于 / 超过 `stream_load_max_bytes`；`timeout` 极小值。
  - 错误路径：库 / 表不存在；HTTP Basic 认证失败；类型不可转换的行（计入 `NumberFilteredRows`）；列数不匹配；非 UTF-8 字节；`columns` 含表达式（~~期望拒绝~~：#254 合入后，`columns` 中合法的表达式现应成功，原期望对合法表达式已作废；子查询、聚合函数、窗口函数与非法表达式仍失败）；未知 header。
  - 协议细节：`Expect: 100-continue` 有 / 无；chunked 传输；客户端中途断开（不可见、不占 label）。
  - 并发与 GC：长导入超过 `orphan_grace_period` 时文件不被 GC 误删。两道保护并存（G-07）：超时与启动检查，以及 GC 不删除晚于进行中事务最早开始时间的文件。导入与查询、TRUNCATE、手动 Compaction 并发。
  - label：保存 3 天后过期可复用（用可注入时钟验证，I-07）；跨重启去重仍有效。
  - `FILES()`：`files_allowed_dirs` 为空时全部拒绝；白名单内 / 外；`..` 路径穿越、符号链接指向白名单外、绝对 / 相对路径；parquet / csv；文件不存在；schema 不匹配。
  - `/api/health`：启动中 / 就绪 / 关闭中的状态；`/metrics`：连接数、QPS、查询耗时、导入量、文件数、GC 统计等指标存在且随操作变化。
  - 数据 Compaction：默认关闭时的行为与 M4 一致；手动触发立即返回、不重复启动同一表已在运行的任务；开启自动 Compaction 后的小文件收敛见上面第 8 条。

  合入状态（单独注明，不改上面的用例设计思路原文）：`columns` 表达式与 `where` 过滤「main 上已合入，尚未发布」（S1-L5，#254）；`FILES()` 的 JSON / NDJSON 与 CSV `skip_header` / `enclose` / `escape`「main 上已合入，尚未发布」（S1-L2 #233、S1-L3 #246）。

#### M7 兼容性补齐

- **范围**：`COM_STMT_*` 与二进制协议；`information_schema`、BI 探测语句；可选 `ALTER TABLE ADD/DROP COLUMN`。
- **专项验收标准**：
  1. Go 驱动（默认配置）用例 **100% 通过**；DBeaver 探测语句回放 100% 成功，GUI 手工冒烟（连接、浏览库表、查看列、执行查询）通过。
  2. JDBC `useServerPrepStmts=true` 下用例 100% 通过。
  3. 二进制协议：§2.10.5 每种类型经 `COM_STMT_EXECUTE` 的参数绑定与结果解码各至少 1 条用例，100% 通过。
  4. 若交付 `ALTER TABLE ADD/DROP COLUMN`：旧文件读出新列为 NULL、删除列不可见，跨 Compaction（若有）后仍正确。
  5. 性能：相对 M6 基线，SF1 热几何平均回退 ≤ 5%（基准方案 §6.1 M7）。
- **用例设计思路**：
  - 预处理语句生命周期：PREPARE → 多次 EXECUTE（不同参数）→ RESET → CLOSE；未 PREPARE 直接 EXECUTE；CLOSE 后 EXECUTE；参数个数不匹配；NULL 参数；同一连接大量未关闭语句（资源上限，待定）。
  - 参数类型边界：每种类型的最小 / 最大值、DECIMAL 文本形式、DATETIME 微秒、长字符串（`COM_STMT_SEND_LONG_DATA` 不支持 → 1047）。
  - `information_schema`：DDL 后立即可见；大小写；`TABLE_SCHEMA` 过滤；与 `SHOW` 结果一致。
  - BI 探测：`SHOW FULL COLUMNS`、`SHOW VARIABLES LIKE '%'` 通配、`SELECT CONNECTION_ID()`。
  - ALTER（可选）：添加已存在列（大小写不敏感冲突）；删除排序键 / 分布列（应拒绝，待定）；ALTER 与并发 INSERT / 查询（`schema_version` 与快照隔离，存储 r3.15 O8）。

#### M8 基准与发布

- **范围**：`benchmarks/` 脚本（ClickBench 运行时下载）、每日性能回归、部署文档、v0.1.0 发布说明。
- **专项验收标准**：
  1. TPC-H 派生 SF10、SSB SF10、ClickBench 43 条**全部正确**并产出基线（MVP v5 §9）。三套基准的查询和数据均运行时获取、不入库（G-09）。SSB 报告必须注明：数据来自 tpchgen 转换、查询来自上游 Apache-2.0 仓库固定 commit，**不可与外部 SSB 数字直接比较**（G-08）。
  2. 性能门槛（基准方案 §6.1 M8）：相对性能门槛在 M4 复评时另定；SF100 探索性一次，通过率 ≥ 20/22（仅记录数字）。
  3. 性能回归任务连续 7 天稳定，A/A 测试 CV ≤ 5%。
  4. 发布准出（§4.3）全部满足；全客户端矩阵、故障注入大规模任务、MinIO 每日任务在**获批启用后**各连续 7 天全绿。这些每日任务批准前禁用，不提前开启；审批时间可能影响本里程碑窗口。
  5. 许可证守卫：仓库、发布包、镜像中**零**第三方基准查询文本 / 数据（扫描通过）。
  6. 部署文档在干净 Ubuntu 24.04 环境按步骤执行一次成功；发布说明中的已知差异与兼容性矩阵状态一致。
  7. 发布测试报告（§5.1）经项目经理确认。
- **用例设计思路**：
  - 端到端剧本：安装 → 配置 → 启动 → 建库建表 → Stream Load / `FILES()` 导入 → 查询（各客户端）→ 重启 → 再查询 → GC 观察 → 优雅退出。
  - 长稳：24 小时混合负载（导入 + 查询 + DDL + GC），观察 RSS、文件数、Snapshot 数、错误率（建议，规模与机器待定，Q-T16）。
  - 资源边界：`memory_limit` 下的大 JOIN / 大聚合是否溢出到报错而非 OOM 崩溃。
  - 升级 / 兼容：v0.1.0 是首个版本，不测升级；但验证 `format_version` 不认识时的报错路径。

#### M9（可选）Iceberg 只读

- **范围**：~~基于 iceberg-rust 的只读外部 Catalog。**前提**：iceberg-rust 发布支持 arrow/parquet 59.x 且 `iceberg-datafusion` 支持 DataFusion 55.x 的版本，同时 MSRV 提高到至少 1.95；依赖未对齐则继续可选推迟，不自动纳入阶段 1（阶段 1 已含 HSAP v1；MVP v5 §9、P7）。~~
  - **实际实现**：「main 上已合入，尚未发布」。main 上的 M9 是自研的 Iceberg 只读读取路径，位于 `crates/ferrolap-query/src/iceberg/`，不使用 iceberg-rust：工作区 `Cargo.toml` 虽声明了 `iceberg` 与 `iceberg-datafusion`（均为 `=0.11.0`），但没有任何 crate 引用它们，`Cargo.lock` 中也没有这两个包。Iceberg 读取只新增 `apache-avro = "=0.23.0"`（M9-1B，#199，用于读取 Avro Manifest List 与 Manifest）；M9-8A（#249）为外部目录 REST 与 S3 的 HTTPS 新增 `hyper-rustls =0.27.11`、`rustls =0.23.49`、`webpki-roots =1.0.12` 三个 TLS 依赖，以及仅用于测试的 `tokio-rustls =0.26.6`。
  - **切片**：M9-1A #197（外部目录与只读扫描，v2 元数据解析）；M9-1B #199（Avro Manifest 读取、异步 REST 只读扫描）；M9-2A #202（S3 warehouse）；M9-2B #207（分区裁剪与统计谓词下推）；M9-2C #208（`iceberg_rest` 加固与元数据缓存）；M9-3C #212（非 identity 分区 transform 保守裁剪）；M9-3A #213（position delete 与 equality delete 读时合并）；M9-3B #214（只读时间旅行）；M9-4B #218（外部表目录浏览）；M9-4A #224（按 field id 处理 schema 演化）；M9-5C #227（命名空间列举）；M9-5A #230（schema 演化与缺失分区规范下的保守裁剪）；M9-5B #232（`$snapshots`、`$refs`）；M9-6B #234（演化表目录浏览一致性与指标）；M9-6A #235（惰性流式读取、列投影与行组统计下推）；M9-7A #240（`$history`、`$manifests`、`$files`）；M9-8A #249（HTTPS/TLS 与 REST OAuth2 client_credentials）；M9-9A #279（REST `/v1/config` 前缀发现、`decimal`/`fixed` 映射、`$partitions` 与元数据表 `DESC`）。另有测试补充 #203、#206、#211、pyiceberg 互通测试 #283，以及修复 #228、#293（decimal identity 分区值解码与裁剪）。
  - **支持**：`iceberg_filesystem` 与 `iceberg_rest` 两类外部目录；只接受 Iceberg v2 元数据；只读取 Parquet 数据文件与 Parquet delete 文件；position delete 与 equality delete 在读取时合并；identity 及 `bucket`、`truncate`、`year`、`month`、`day`、`hour` 分区 transform 的保守裁剪；按 field id 对齐的 schema 演化，不带 field id 的文件经 `schema.name-mapping.default` 解析。
  - **拒绝**：v1 及 v2 以外的元数据版本；非 Parquet 的数据文件或 delete 文件；向外部目录表 `INSERT`（`INSERT INTO an external catalog table is unsupported in M9`）；其他 `type` 的外部目录；嵌套类型（list、map、struct）。
- **合入状态**：Iceberg 只读外部 Catalog 与只读扫描「main 上已合入，尚未发布」（M9-1A #197 起，至 M9-9A #279，含 #283、#293）。Q-T05 仍开放，本节不判定 M9 验收。
- **专项验收标准**：
  1. 启动前置检查：前提是否满足由项目经理确认；不满足则 M9 标记“顺延”，本节不执行。
  2. 若启用：SF1 Iceberg 表 22/22 正确（基准方案 §6.1 M9），性能仅记录。
  3. 其余验收标准（支持的 Catalog 类型、Iceberg 规范版本、schema 演进、分区裁剪、对象存储凭据等）：**靠近 M9 再补**（Q-T05）。见 §6.3。
- **用例设计思路（待定，前提满足后细化）**：只读语义（任何写入被拒）、快照选择、schema 演进后的读取、删除文件（position/equality delete）是否支持、与内部 catalog 同名对象的解析优先级。
- **已知风险**：早期 M9 测试夹具由项目自有代码生成；现已补齐 pyiceberg 生成的真实 Iceberg v2 互通测试夹具（#283、#293），覆盖分区、schema 演化、position delete、equality delete 与 decimal 分区值。互通验证暴露并仍开放的问题见 #281（文件系统目录识别 `0000N-<uuid>.metadata.json`）、#282（时间旅行查询旧快照按当前 schema 解析列名）与 #285（表不存在时 `DESC` 元数据表与普通表错误类别不一致）。
- **互通测试** `TC-M9-CAT-001`（「main 上已合入，尚未发布」，#283、#293）：已通过 `crates/ferrolap-testkit/tests/m9_iceberg_interop_e2e.rs` 与 `scripts/iceberg-interop/` 落地，用 pyiceberg 生成真实 Iceberg v2 表并与 Ferrolap 读取结果逐行比对。本用例不改变 Q-T05 仍开放的状态，也不表示 M9 已验收或签收。

#### 后续阶段的 HSAP 既定范围（不纳入本阶段 0 准出）

阶段 0 的 HSAP 条文已按 §1.5 映射到 M1–M4，并计入相应里程碑准出。下列条文已由 Wei 2026-11-13 决定，作为后续阶段的正式能力与验收写入本计划，便于范围对齐；**不计入** M0–M9 的阶段 0 准出，也不在此编造额外指标或用例细节。

- **阶段 1**：验收 Unique/PK、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE。合入状态：「main 上已合入，尚未发布」（#196、#198、#200、#248）。
- **阶段 2**：验收行列混存。合入状态：「规划中」。

---

## 5. CI 与日常任务的分工

### 5.1 角色分工

| 角色 | 负责 | 交付物 |
| --- | --- | --- |
| **测试经理**（本文作者） | 测试策略与本计划；用例设计（L2~L9、L13 的用例清单与断言）；兼容性 / 功能覆盖矩阵维护；里程碑验收标准与准入准出判定；探测语句清单起草（M5 前，交协议与工程基础工程师评审）；已知差异清单评审；缺陷分级口径；里程碑与发布测试报告；DBeaver 等 GUI 手工冒烟；CI 费用估算（先报项目经理） | 本文；用例清单（按 §4.2 ID）；`tests/clients/probe_queries.md` 初稿；`docs/test/` 下的追溯表；里程碑测试报告；`ci-cost-estimate.md` |
| **测试开发工程师** | 自动化实现：sqllogictest 框架与双跑法驱动（`ferrolap-testkit` 的 `AsyncDB`）、TPC-H 派生 `.slt` 运行时生成器、上游 `.slt` 导入与清单、结果对比工具（独立参考引擎 / DataFusion / MySQL 8.0）、存储一致性套件框架与 proptest 生成器、故障注入框架（fail point + kill + 重启编排）、MinIO 集成、客户端矩阵容器与冒烟脚本（含 CLI 8.4 LTS、mysqlclient-python）、Stream Load 测试工具、可注入时钟、许可证守卫与依赖方向检查脚本的负向 fixture、配置拒绝启动用例、Manifest 合并 / 元数据缓存 / Compaction 验收套件、HSAP 阶段 0 验收夹具（I-17）、`cargo fuzz` 目标（批准前禁用）、CI workflow 集成与结果汇总 | 测试框架代码、CI workflow、结果汇总（JUnit XML / JSON） |
| **协议与工程基础工程师** | 评审探测语句清单；协议与 CI 基础设施协作 | 对 `tests/clients/probe_queries.md` 的评审结论 |
| **技术文档工程师** | 确定函数清单路径（取代 MVP 引用的 `docs/compat/functions.md`） | 函数清单的文档路径与初稿位置 |
| **模块开发者** | 单元测试；为故障注入预留 fail point；为可测性暴露必要的内部钩子 | 单元测试、fail point |
| **性能基准工程师** | 基准 harness、L10/L11 全部任务、门槛计算、基线管理、bisect、回归 issue | 按基准方案 |
| **缺陷管理工程师** | 缺陷库与字段规范、分诊节奏、优先级、状态流转、统计报表、回归验证追踪 | 缺陷库与报表 |

### 5.2 CI 任务编排（与 MVP v5 §8.3 对齐）

**纪律（Wei 2026-11-13，先走完全不花钱的方案）**：在 Wei 另行提供机器或明确批准之前，不要开启任何可能产生费用的 GitHub Actions（**包括每个 PR 的 Linux 托管 runner**），不要采购或开通云资源，不得打开会超额计费的预算。当前默认做法是同一套检查在 **E0 零费用路径**上执行（本地跑，或将来 Wei 提供的自托管 runner）。下表「触发」列是规划中的编排，不是已批准的托管启用状态。workflow 可以先写，但托管 job 必须保持关闭。估算见 `ci-cost-estimate.md`，数字保留，启用口径已改为全部待批。

| 任务 | 规划触发 | 内容 | 规划中的合入门禁 | 实现 | 启用状态 |
| --- | --- | --- | --- | --- | --- |
| `ci-lint` | 每个 PR（Linux） | fmt、clippy、`cargo deny`、依赖方向、`cargo tree -d`、许可证守卫 | ✅ | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用** |
| `ci-unit` | 每个 PR（Linux） | `cargo nextest run --workspace` | ✅ | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用** |
| `ci-slt` | 每个 PR（Linux） | 仓库内 `.slt` × {进程内, MySQL 协议（M5 起）}；上游子集；TPC-H 派生 SF0.01（M2 起） | ✅ | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用** |
| `ci-storage-small` | 每个 PR（Linux） | 存储一致性 + 故障注入小规模（MemEngine / memory / local）；含 Manifest 合并 / 元数据缓存的小规模用例（M4 起） | ✅ | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用** |
| `ci-clients-smoke` | 规划可在 M5 起于 E0 跑（Linux） | CLI 8.4 LTS + Connector/J 冒烟 | —（不作为单个协议 PR 合入门禁；真实客户端探测 100% 是 M5 / P9 总验收） | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用**；不得为此打开会花钱的托管 CI |
| `ci-load-smoke` | 每个 PR（Linux，M6 起） | Stream Load 功能用例（非 10GB） | ✅ | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用** |
| `bench-smoke` | 见基准方案 §7.1（Linux） | TPC-H / ClickBench / load 冒烟 | M4 起 ✅（D8 阈值） | 基准 | 当前在 E0 / 已有机器上按基准方案能跑的范围执行；**托管 runner 批准前禁用** |
| `ci-config-guard` | 每个 PR（Linux） | 配置校验与（M5 起）拒绝启动：`[postgres] enabled=true`、任一账户空密码且非回环、宽限期检查 | ✅ | 测开 | 当前在 E0 执行；**托管 runner 批准前禁用** |
| `nightly-storage` | 每日（Linux） | 存储一致性 + 故障注入大规模；MinIO 功能正确性（未来任务；M4 验收按 §2.8 本机运行） | 失败开 issue | 测开 | **批准前禁用**（托管）；本地可行时不产生账单 |
| `nightly-macos-persist` | 每日（macOS） | macOS 持久性（fsync 等价验证、存储一致性子集） | 失败开 issue | 测开 | **批准前禁用**；不要挂到每个 PR |
| `ci-windows-unit` | 待审批后定（每 PR 或每日） | Windows 只编译 + 单元 | 待审批 | 测开 | **批准前禁用**（托管 runner 计费，见费用估算） |
| `nightly-clients` | 每日 | 全客户端矩阵（CLI 8.4 LTS / 9.x、JDBC 9.x、PyMySQL、mysqlclient-python、Go、DBeaver 回放） | 失败开 issue | 测开 | **批准前禁用**（托管）；本地可行时不产生账单 |
| `nightly-diff` | 每日 | 与独立参考引擎 / MySQL 8.0 结果对比（MySQL 容器） | 失败开 issue | 测开 | **批准前禁用**（托管）；本地可行时不产生账单 |
| `nightly-load` | 每日（M6 起） | 10GB 级导入、RSS 曲线 | 失败开 issue | 测开 | **批准前禁用** |
| `nightly-fuzz` | 每日（Linux 短时） | `cargo fuzz`：MySQL 包解析、SQL 解析、Stream Load 解码（M6 起含后者） | 失败开 issue | 测开 | **批准前禁用**（托管）；允许在 E0 本地短时试跑以校准时长，不开启计费任务 |
| `bench-nightly` / `bench-weekly` / `bench-release` / `bench-bisect` | 见基准方案 | 见基准方案；固定机科目由基准工程师另报 | 见基准方案 | 基准 | 花钱的资源另报且须 Wei 批准；不在未批准的托管 runner 上开大规模基准；现在不采购固定机 |

- 平台矩阵（G-17 / Q-T06，已采纳）：Linux 全量、macOS 持久性、Windows 只编译 + 单元。这是**测试覆盖**口径，不是托管 runner 启用许可。
- **启用口径（覆盖此前「当前可开：仅 PR Linux」）**：在 Wei 另行提供机器或明确批准之前，**一项托管任务都不开**，包括每个 PR 的 Linux。当前默认用 E0。估算见 `ci-cost-estimate.md`。可以先写 workflow，但不得打开会计费的 job，也不得打开会超额计费的预算。
- 每日任务的失败 issue 与 `perf-regression` issue 采用统一标签体系（§5.4）。
- 每日任务时间建议避开 `bench-nightly` 的 02:00（UTC+8）；固定机在获批之前不存在，获批后与托管 runner 不冲突，但汇总报告需要先后顺序（待与测开、基准对齐）。
- 任何可能产生费用的 CI / 云资源都先报项目经理（R-09）。本文作者不开启这些任务、不采购、不开通云资源、不打开会超额计费的预算。

### 5.3 与测试开发工程师的接口点（待对齐）

| # | 接口点 | 测试经理提供 | 测开提供 | 待确认 / 约束 |
| --- | --- | --- | --- | --- |
| I-01 | `.slt` 目录结构、命名、文件头元数据（设计出处、用例 ID） | 约定草案（§2.4）；含 `KILL QUERY` / `SHOW PROCESSLIST`、`information_schema`（M2 ◐ / M7）、Compaction 相关 `.slt` 的目录归属 | 驱动按目录 / 标签筛选运行 | 是否用 sqllogictest 的 `include` / 标签机制区分“PR / 每日 / 仅进程内” |
| I-02 | 双跑法驱动 | 哪些用例允许只跑一种模式（如依赖协议特有行为）；M5 起协议层 `KILL QUERY` 必须两种入口都能测 | `AsyncDB` 两个实现 + 结果一致性比较 | 协议模式下 `rowsort`、浮点格式化、DECIMAL 文本是否与进程内一致；类型标注（`query ITR`）如何映射 |
| I-03 | 基准派生 `.slt` 运行时生成器（TPC-H / SSB / ClickBench 均运行时获取） | 查询编号清单、比对规则（§2.5）；SSB 报告须带“不可与外部 SSB 数字直接比”的声明字段 | 从固定 commit 获取文本 → 生成 `.slt` → 参考结果（独立参考引擎 + DataFusion）→ 缓存；SSB 走 tpchgen 转换 + 上游 Apache-2.0 仓库固定 commit 查询 | 生成器放在 `ferrolap-testkit` 还是 `benchmarks/`；与基准工程师共用同一获取逻辑与 `versions.toml` |
| I-04 | 结果对比工具 | 对比语料、差异分类规则、已知差异清单格式 | 多系统执行、结果 / 列元数据 / 错误码比较、差异报告 | 输出格式（JSON + Markdown）；MySQL 容器启动时长与资源（该每日任务**批准前禁用**）；浮点 / DECIMAL / 时间格式规范化 |
| I-05 | 存储一致性套件框架（含已决策的存储语义） | 属性清单与断言（§2.7）；临时文件按 `<名>#<n>` 后缀；`write_batch` + `Expect` 一次原子批次；GC 两道保护；P10 / P11；Manifest 合并与元数据缓存的属性 | 参数化跑在 MemEngine / memory / local / s3 上的框架、proptest 策略、失败种子落盘 | 套件放在 `storage-api` 的 `testing` 模块还是 `ferrolap-testkit`；与存储负责人谁写属性实现 |
| I-06 | 故障注入框架与平台持久性 | 注入点清单（§2.7）、每点的期望结果；Linux 全量在 E0 / 获批后的门禁执行，macOS 每日持久性 | fail point 宏与命名规范、kill + 重启编排、Linux `strace` 与 macOS 等价验证脚本 | fail point 库选型（如 `fail` crate）与 feature 名；是否在 release 构建中完全剔除；macOS 上 `strace` 的等价手段（`dtruss` 需 SIP 配置）。macOS 托管 job **批准前禁用** |
| I-07 | 可注入时钟 / 时间推进 / 启动检查 | 需要时间推进的用例（label 3 天、快照保留 24h、宽限期 1h、`txn_timeout` / `stream_load_max_timeout` 30m）；宽限期必须大于最长超时的启动检查用例 | `Clock` trait 或测试配置缩短参数；启动检查失败时的拒绝启动夹具（与 I-15 衔接） | 是否需要开发在 `ferrolap-common` 引入 `Clock` 抽象（需与架构师确认）；v3 须先恢复超时配置（DEP-02） |
| I-08 | MinIO 环境 | S3 语义用例（§2.8）；功能正确性计入 M4，性能不计 | 本机 MinIO（只监听回环地址）、进程内故障代理（注入 503/SlowDown/响应丢失，§2.8） | 完整每日托管任务**批准前禁用**（未来任务）；M4 功能正确性按 §2.8 在本机经产品后端工厂显式运行验收 |
| I-09 | 客户端矩阵 | 探测语句清单（测试经理 M5 前起草，协议与工程基础工程师评审；草案 `tests/clients/probe_queries.md`，YAML 保持 draft）、每客户端剧本、版本清单（**精确 patch 在 P9 前正式冻结**，推荐落地 `tests/clients/versions.md`；现在不要新建 `benchmarks/versions.toml`；含 CLI 8.4 LTS、mysqlclient-python） | 容器镜像、各语言冒烟脚本、结果收集 | 版本锁定文件位置已推荐为 `tests/clients/versions.md`；DBeaver 只回放语句还是加 GUI 自动化；每日全矩阵**批准前禁用**；不得为此打开会花钱的托管 CI / 云主机。单个协议 PR 不以真实客户端探测 100% 为准出 |
| I-10 | Stream Load 测试工具与 Compaction 手动触发 | header 用例矩阵、畸形样例文件；`ADMIN COMPACT` / HTTP 手动触发的用例与并发期望 | 并发导入、断连、chunked、100-continue 模拟；大文件生成与 RSS 采样；手动 / 自动 Compaction 夹具 | RSS 采样方式与基准工程师一致（cgroup v2 `memory.peak`）；10GB 每日任务**批准前禁用** |
| I-11 | 结果上报与覆盖率 | 报告模板、通过率统计口径；覆盖率门槛（高风险 ≥ 80%，其余 ≥ 60%；M4 前只报告，M4 起计入准出） | JUnit XML / JSON 汇总、与用例 ID 关联、CI summary、`cargo llvm-cov` 报告 | 是否需要独立的测试结果看板（与基准方案“看板后定”一起决定，Q-T17） |
| I-12 | 许可证守卫与门禁负向 fixture | 需要拦截的内容清单（三套基准查询与数据均不得入库） | 扫描脚本、fixture 分支 / `xtask` | 与基准工程师共用守卫，避免两套；关注 v3 入库前 G-15 措辞是否已恢复 |
| I-13 | `cargo fuzz`（MySQL 包解析、SQL 解析、Stream Load 解码） | 目标范围、语料约束（不得引入基准查询文本）、每日短时预算建议 | fuzz 目标、语料、CI job 草稿 | **批准前禁用**；单次时长用本地试跑校准后再纳入费用重估 |
| I-14 | CI 平台矩阵与费用门禁 | 平台矩阵（Linux 全量 / macOS 持久性 / Windows 只编译+单元）；**当前默认 E0 零费用路径**；全部托管任务（含每个 PR 的 Linux）待 Wei 批准；`ci-cost-estimate.md` | workflow 拆分且默认关闭所有托管 job；本地 / 自托管脚本与 job 定义可先对齐 | 自托管 runner 只能用 Wei 提供的机器，不得自行开通云资源；不得打开会超额计费的预算；任何可能产生费用的 job 先报项目经理（R-09） |
| I-15 | 配置拒绝启动 | 三类用例：`[postgres] enabled=true`；任一账户（含缺省的隐式 root）空密码且监听非回环；宽限期检查不通过。均须明确错误。M0 单元校验，M5 进程级验收 | 配置夹具、启动失败断言（退出码与错误信息） | 宽限期公式与存储 r3.15 的 `gc_clock_skew_margin` 对齐；依赖 DEP-02 恢复超时配置 |
| I-16 | Manifest 合并、元数据缓存、数据 Compaction 验收套件 | M4：连续 1 万次单行 INSERT 后 Manifest 数 ≤ `max_manifests`；1,000 次提交后查询不再读快照文件；缓存命中与 `[storage.cache]` 配置；须显式装上 `CachedParquetFileReaderFactory`。M6：默认关闭行为与 M4 相同；开启后 1 万次单行 Stream Load 不触发 `max_files_per_table`；`ADMIN COMPACT` / HTTP 与导入、查询并发正确；合并 / Compaction 登记为进行中事务 | 可重复的长序列夹具、指标读取、手动触发客户端 | `max_manifests` 等初始值以存储 r3.15 / 当时配置为准，不要在用例里写死过时默认值 |
| I-17 | HSAP 阶段 0 验收夹具（按 §1.5 正式映射，不挂 D2） | M1：storage-api + MemEngine 替身契约测试，以及内存 catalog 字段读写。M2：SQL / 写入开始处「未实现 PK/UNIQUE 表写入必须报错」（不得静默成功）。M3：catalog 字段 redb 耐久持久化，重启后仍在。M4：在列存生产路径上回归 M2 报错与 M3 持久化。M2 两种 INSERT 的门禁返回 1235 / 42000（§2.10.3，Q-T18）；`1062` / `23000` 只用于阶段 1 Unique/PK 冲突 | 契约测试、SQL / 写入入口报错夹具、redb 重启后读回、列存路径回归 | 当前在 E0 零费用路径执行；不要把阶段 1 冲突码用到阶段 0 未实现写入 |

### 5.4 与缺陷管理工程师的衔接

- **缺陷库**：建议使用仓库 GitHub Issues（与基准方案“告警先用 GitHub Issue”一致），待缺陷管理工程师确认。
- **标签约定（建议）**：`type/bug`、`severity/S1`~`S4`、`priority/P0`~`P3`、`milestone/M0`~`M9`、`area/<区域>`（与用例 ID 区域一致）、`found-by/<测试类型>`、`compat-known-diff`（已知差异，不是缺陷）、`perf-regression`（基准自动开）、`reference-disputed`。
- **缺陷必填字段**：复现步骤（自包含，基准相关只写查询编号与 `run_id`）、期望与实际、环境指纹 / commit、关联用例 ID、proptest 种子或故障注入点（如有）。**不得在 issue 中粘贴 TPC-H / ClickBench 查询文本**（仓库私有也一样，避免后续公开时泄露）。
- **流程**：自动化失败 → 测开初筛（排除环境 / 用例问题）→ 开缺陷 → 缺陷管理工程师分诊（每个工作日一次，建议）→ 修复 → 测试经理或测开回归验证 → 关闭。里程碑准出前缺陷管理工程师提供统计（按级别、区域、状态），测试经理据此判定准出。

### 5.5 与性能基准工程师的衔接

- 基准的**正确性**部分（参考结果、比对规则）与 L4 结果对比工具共用规则（§2.5），由两方共同维护一份比对规则说明，避免口径分叉。
- TPC-H 派生查询获取逻辑、`versions.toml`、`$FERROLAP_BENCH_CACHE` 由基准工程师主导，测开的 `.slt` 生成器复用（I-03）。
- 里程碑测试报告引用基准结果的 `run_id` 与汇总（R、通过率）；性能门槛未达按 S2 处理。
- 回归固定机、标准对比机、对象存储结果库等**花钱的资源由基准工程师按基准方案申请，经项目经理转 Wei 批准后方可采购或开通**；现在不采购、不开通。本计划不新增采购。

---

## 6. 风险与缺口

### 6.1 已关闭的设计差异与待决问题（项目经理 2026-11-13 决策）

下列原 G / Q 编号已关闭，正文已改为规范表述，不再使用「若采纳」「取决于决策」。v2 文档的过时口径由架构师在后续修订中同步；测试以本表「决定」列为准。

| # | 原分歧摘要 | 决定（已写入本计划） |
| --- | --- | --- |
| G-01 / Q-T01 | Compaction / Manifest 合并是否进入阶段 0 | 按存储 r3.15 与 MVP v5。Manifest 合并默认开启，**M4 验收**；数据 Compaction 默认关闭、**M6 交付**（可用 `ADMIN COMPACT` / HTTP 手动触发），M6 准出按原预备追加项计入 |
| G-02 | 缓存是否做、何时验收 | 阶段 0 做**元数据缓存**（快照缓存 + 显式装上 `CachedParquetFileReaderFactory`），M4 验收命中与配置。v2 里「缓存放阶段 3」指更完整的数据缓存 |
| G-03 | `ErrorKind` 缺 `Conflict`、`ResourceExhausted` | 补这两类，映射 **1105 / HY000** |
| G-04 | MetaStore 提交接口形态 | 以 glossary / 存储 r3.15 为准：`write_batch` + `Expect` **一次原子批次** |
| G-05 / Q-T04 | 性能回归阈值口径不一致 | 以基准方案 **D8** 为准（10% 告警 / 15% 失败 / 几何平均 5%，M4 起阻塞） |
| G-06 | 临时文件命名 | 使用 object_store 的 `<名>#<n>` 后缀 |
| G-07 / Q-T02 | GC 保护与超时配置 | **两道保护并存**。保留 `txn_timeout`、`stream_load_max_timeout`（均 30m）及启动检查（宽限期必须大于最长超时，否则拒绝启动）；GC 同时不删除晚于进行中事务最早开始时间的文件。P10：启动时把残留进行中事务标为 Aborted（存储 r3.15：`PREPARE` → `ABORTED`，`PREPARED` 保留），事务加超时。P11：合并任务必须登记为进行中事务。v3 删掉超时配置是回退，须在入库前恢复（§6.4 DEP-02，已请架构师处理） |
| G-08 / Q-T03 | SSB 数据与查询来源 | 确认 SSB = tpchgen 数据转换 + 上游 Apache-2.0 仓库固定 commit 查询；报告注明不可与外部 SSB 数字直接比 |
| G-09 | 是否只有 ClickBench 运行时获取 | 三套基准（TPC-H、SSB、ClickBench）的查询和数据都运行时获取，不入库 |
| G-10 | 基准方案与存储设计的上游引用 | 已关闭。当时的现行稿为存储 r3.13 与基准 v4.1，已随本批入库（当前引用已是存储 r3.15）。不再作为开放缺口 |
| G-11 / Q-T08 | 探测清单与函数清单缺失 | 探测清单由测试经理 **M5 前起草**，协议与工程基础工程师评审（草案已写在 `tests/clients/probe_queries.md`，2026-11-27 确认可按现口径落地，YAML 保持 draft）。函数清单路径由技术文档工程师定 |
| G-12 | `information_schema` 的里程碑 | 按 **M7 验收**，M2 起可先做部分 |
| G-13 / Q-T11 | `KILL QUERY`、`SHOW PROCESSLIST` 无里程碑 | **M2 会话层 + M5 协议层**（已请架构师写入 v3） |
| G-14 / Q-T10 | 覆盖率、缺陷阈值等建议值 | **采纳**。覆盖率：高风险 crate 行覆盖 ≥ 80%、其余 ≥ 60%，M4 前只报告、M4 起计入准出。缺陷阈值：S1=0、S2=0（书面豁免须带修复里程碑）、S3 未关闭 ≤ 10 且都有处理计划。原计划中的故障注入 / proptest 规模一并按已采纳值执行 |
| G-15 | v3 工作副本两处许可证相关措辞回退 | **必须在 v3 入库前恢复**。已请架构师处理。这是 **v3 入库阻塞项**，不是已关闭而无依赖，见 §6.4 DEP-01 |
| G-16 | MinIO「通过」vs「只记录」 | MinIO **功能正确性计入 M4，性能不计** |
| G-17 / Q-T06 | 平台矩阵与 CI 范围 | 采纳平台矩阵（Linux 全量、macOS 持久性、Windows 只编译 + 单元）。其后 Wei 2026-11-13 补充决定覆盖「每个 PR 跑 Linux」的启用许可：先走完全不花钱的方案；在另行提供机器或明确批准之前，不要开启任何可能产生费用的 GitHub Actions（**包括每个 PR 的 Linux 托管 runner**），不要采购或开通云资源，不得打开会超额计费的预算。当前默认 E0 |
| Q-T07 | 是否加入 8.4 LTS 与 mysqlclient-python | **加入** MySQL CLI 8.4 LTS 和 mysqlclient-python；精确版本由测试经理在 **P9 前**冻结（本次不编造数字） |
| Q-T09 | 是否引入 cargo fuzz | **引入** `cargo fuzz`（MySQL 包解析、SQL 解析、Stream Load 解码），先放 Linux 每日短时；纳入费用估算，**批准前不要开** |
| Q-T12 | 拒绝启动的具体行为与里程碑 | `[postgres] enabled=true` 拒绝启动并给出明确错误；空密码且监听非回环时拒绝启动（2026-11-27 收紧：任一账户，含缺省的隐式 root，不限于 root）；宽限期检查不通过也拒绝启动。单元级配置校验从 **M0** 做，拒绝启动行为在 ferrolapd 装配后（**M5**）验收 |
| Wei / CI | 托管 CI 与云资源何时可开 | **先走完全不花钱的方案**（2026-11-13，覆盖此前「当前可开：仅 PR Linux」）。在 Wei 另行提供机器或明确批准之前，不要开启任何可能产生费用的 GitHub Actions（包括每个 PR 的 Linux 托管 runner），不要采购或开通云资源，不得打开会超额计费的预算。当前默认 E0。见 §5.2、R-09、DEP-05 |
| Wei / HSAP | HSAP（含行存点查）是否可选、验收落在哪一阶段 | **必须做，改为正式能力**。阶段 0：验收接口，以及「未实现 PK/UNIQUE 表写入必须报错」（纳入本阶段 0 正式准出）。阶段 1：Unique/PK、点查（等值/IN，不得全表扫描）、按 PK 的 UPSERT/DELETE。阶段 2：行列混存。后两阶段不纳入阶段 0 准出。M2 写入门禁见 §2.10.3（Q-T18）。见 §1.5 |
| DEP-06 映射 | 阶段 0 HSAP 验收具体落到哪个里程碑 | **架构师已给出正式映射**（项目经理 2026-11-13 转达）。接口可测 **M1**（storage-api + MemEngine 替身契约测试）；用户可见「未实现 PK/UNIQUE 表写入必须报错」**M2**（SQL / 写入开始处）；catalog 字段耐久持久化 **M3**（redb，重启后仍在；内存字段 M1 可读写）；**M4** 在列存生产路径回归 M2 报错与 M3 持久化。阶段 0 最迟在收口前必须同时满足。**D2 是 HSAP 产品决策编号，不是里程碑**，本条不挂在 D2 上。DEP-06 改为已落地的映射记录（§6.4） |

### 6.2 风险

| # | 风险 | 影响 | 缓解 |
| --- | --- | --- | --- |
| R-01 | v3 工作副本曾有必须恢复的回退（DEP-01、DEP-02） | 若误按未恢复的 v3 草稿验收，会重新引入许可证风险或丢掉超时保护 | 验收以本计划与 glossary / 存储设计 / 基准方案 D8 为准；对照草案 v5 检查 §6.4 |
| R-02 | 两个参考引擎同时出错 | 误判正确性 / 兼容性 | 双引擎交叉核对；`reference_disputed` 人工裁决；行为对照以 MySQL 8.0 为参照 |
| R-03 | 故障注入用例不稳定（时序相关、flaky） | 门禁误报，团队对测试失去信任 | 确定性 fail point 优先于随机 kill；失败保存种子可重放；flaky 用例隔离区 + 7 天内修复规则 |
| R-04 | 许可证污染：运行时生成的 `.slt`、对比报告、缺陷描述中混入基准查询文本 | 合规风险 | 缓存目录 `.gitignore`；许可证守卫覆盖仓库与 CI 构件；缺陷模板禁止粘贴查询文本；跟踪 G-15 |
| R-05 | MySQL 9.x 客户端可能仅靠 AuthSwitch 连不上（P5）。`CLIENT_DEPRECATE_EOF` 的产品悬念已关闭（总是开启）；AuthSwitch 产品选择已定，连通性实测并入 P5 | M5 客户端验收受阻 | 于 E0 本地 + E3 公共镜像尽早做 CLI 9.x / libmysqlclient 系实测，不得预写结论，也不得为此打开会花钱的托管 CI。结论写入 P5 / M5 验收记录 / `user-guide/connect.md` |
| R-06 | 测试依赖开发预留可测性钩子（fail point、可注入时钟） | 故障注入与时间相关用例无法自动化 | M1 前与架构师 / 开发对齐 I-06、I-07 |
| R-07 | 对照容器启动慢、资源占用大；标准私有 runner 磁盘可能不够 | 每日对照任务失败但仍计费 | 批准前先做可行性核验；必要时使用 larger runner / 自托管 / 固定机（均须报批） |
| R-08 | 回归固定机 M4 前才申请（基准方案 D4） | M4 PR 冒烟阻塞门禁可能延后 | 由基准工程师在 M3 期间与运维对齐 |
| R-09 | **费用**：私有仓库 GitHub Actions 分钟数（包括每个 PR 的 Linux 托管 runner，以及 macOS、每日大规模故障注入、对照容器、10GB 导入、cargo fuzz）可能超出包含计算量或产生账单 | 产生未经批准的费用 | **先走完全不花钱的方案**（E0）。在 Wei 另行提供机器或明确批准之前，不要开启任何可能产生费用的 GitHub Actions（含 PR Linux），不要采购或开通云资源，不得打开会超额计费的预算。任何可能产生费用的 CI / 云资源都先报项目经理。估算见 `ci-cost-estimate.md` |
| R-10 | 测试开发人力与 2~3 名 Rust 工程师、12~16 周的节奏（v2 §9）不匹配 | 自动化落后于功能 | 按 §2.11 优先级先做 L3、L6、L7；客户端全矩阵与差异对比可滞后一个里程碑，但不晚于 M7 |
| R-11 | 阶段 0 无 CBO 统计，多表 JOIN 的 R 偏大 | M8 性能门槛未达 | 基准方案 M4 复评门槛；default / tuned 分开报告 |
| R-12 | M4 / M8 部分准出依赖每日大规模任务或托管 PR 门禁连续通过，但计费任务须审批后才能开 | 里程碑窗口被审批时间拖住 | 当前用 E0 执行已能跑的检查；批准前不把「托管任务未跑」判为测试失败，但也不降低最终准出条数；需要时由项目经理调整窗口 |

### 6.3 仍开放的待决问题

架构师于 2026-11-21 关闭 **Q-T14**（排序键、删除库与 ALTER 规则，见 MVP §7.1、元数据 §3.8），并关闭 **Q-T18 的 M2 部分**（写入门禁错误码与语句清单，见 §2.10.3、§4.4 M2）。HSAP 阶段 0 验收与正式里程碑映射见 §1.5，DEP-06 已落地。下表只跟踪仍开放的细节。

| # | 问题 | 状态 / 建议 | 需谁决定 |
| --- | --- | --- | --- |
| Q-T05 | M9 Iceberg 只读的验收标准细节（Catalog 类型、规范版本、delete 文件、schema 演进、分区裁剪、对象存储凭据等） | **仍开放**；靠近 M9 再补 | 项目经理 |
| Q-T13 | 类型细节：`time_zone` 对 DATETIME 的影响、超长 VARCHAR(n) 插入行为（截断 / 报错）、非法 JSON 是否校验、CHAR 尾部空格语义 | 设计未写，需定后才能写期望 | 架构师、查询负责人 |
| Q-T15 | `changes_between` 请求已被 GC 的版本时的行为 | 建议返回明确错误 | 存储负责人 |
| Q-T16 | M8 是否要求长稳测试（如 24 小时混合负载）及其机器 | 建议要求；机器沿用基准固定机，费用另报 | 项目经理 |
| Q-T17 | 测试结果看板 / 追溯表放在哪里（`docs/test/`、CI 构件、对象存储） | 与基准方案“看板后定”一起决定 | 项目经理 |
| Q-T18（阶段 0 / M1） | 「验收接口」须覆盖哪些符号及其可见性 | 仍开放，见 §1.5、§4.4 M1 | 架构师；项目经理同步 |
| Q-T18（阶段 1） | 点查「不得全表扫描」的判定方式 | 仍开放，阶段 1 验收时确定 | 架构师；项目经理同步 |

### 6.4 已决策的依赖跟踪（含 v3 入库阻塞项）

这些不是未决的产品问题。尚未落地的依赖在本表跟踪，不得写成「已关闭而无依赖」；已经落地的映射予以标明，保留为记录。

| # | 依赖 | 性质 | 状态 |
| --- | --- | --- | --- |
| DEP-01（G-15） | v3 工作副本相对 v2 的两处许可证相关措辞回退必须恢复：M2 验收不得把 TPC-H 派生 22 条查询文本写成可入库覆盖；§8.1 上游 `.slt` 复用须恢复「排除 TPC-H / ClickBench 相关用例」 | **v3 入库阻塞项** | 已请架构师处理；未恢复不得把该 v3 草稿入库 |
| DEP-02（G-07） | v3 删掉 `txn_timeout`、`stream_load_max_timeout` 与启动检查是回退，须在 v3 入库前恢复（均为 30m；宽限期必须大于最长超时，否则拒绝启动） | **v3 入库阻塞项**（与 G-15 同类，但是超时恢复） | 已请架构师处理；本计划已按“两道保护并存”写验收，等待设计文档恢复 |
| DEP-03（G-10） | 基准方案与存储设计的引用复核 | 已关闭：当时的现行稿为存储 r3.13 与基准 v4.1（当前引用已是 r3.15） | 本批文档已入库 |
| DEP-04（G-11） | 函数清单路径尚未给出 | 已分工，路径待技术文档工程师指定 | 不影响探测清单由测试经理起草 |
| DEP-05 | 全部可能产生费用的 GitHub Actions（**包括每个 PR 的 Linux 托管 runner**）、macOS / Windows 托管 runner、每日大规模任务、对照容器、10GB 导入、`cargo fuzz`，以及云资源采购或开通 | 先走完全不花钱的方案（E0）。估算已报；在 Wei 另行提供机器或明确批准之前一项都不开；不得打开会超额计费的预算 | 估算见 `ci-cost-estimate.md`；启用口径已改为全部待批 |
| DEP-06 | 阶段 0 HSAP 验收的正式里程碑映射 | **已关闭：已落地的映射记录。** 架构师已给出正式映射（项目经理 2026-11-13 转达），见 §1.5：接口可测 **M1**（storage-api + MemEngine 替身契约测试）；用户可见「未实现 PK/UNIQUE 表写入必须报错」**M2**（SQL / 写入开始处）；catalog 字段耐久持久化 **M3**（redb，重启后仍在；内存字段 M1 可读写）；**M4** 在列存生产路径回归 M2 报错与 M3 持久化。阶段 0 最迟在收口前必须同时满足这几条。**D2 是 HSAP 产品决策编号，不是里程碑**；本条不挂在 D2 上，也不再把 D2 当作里程碑编号 | 映射已写入 §1.5、§2.10、§2.11、§4.3、§4.4 M1–M4 与 I-17；不再作为开放依赖 |

---

## 7. 已知问题与暂缓事项（截至 `origin/main` `c059368`）

### 7.1 仍开放的已知问题

以下为截至 2026-12-26 在仓库中仍处于开放状态的已知缺陷与后续事项：

| Issue | 标题 | 说明 |
| --- | --- | --- |
| [#271](https://github.com/ferrolap/ferrolap/issues/271) | 测试缺陷：`s1e3_multi_node_cluster` 的 `three_meta_two_compute_end_to_end_and_lease_eviction_reassignment` 在高负载下偶发失败（第 119 行活跃计算节点数为 1，期望 2） | 高负载下偶发活跃计算节点数为 1 而期望 2 的竞态测试失败。 |
| [#272](https://github.com/ferrolap/ferrolap/issues/272) | 计算节点租约续期失败被忽略，租约过期后节点永久掉出集群 | 计算节点心跳续期出错未触发恢复，租约过期后节点不会自动重连注册。 |
| [#276](https://github.com/ferrolap/ferrolap/issues/276) | 测试缺陷：`s1_c3_membership` 的 `membership_error_variants_and_client_set_endpoints` 偶发失败（`leader_id` 为 `None`） | 集群选主时序导致成员变更测试偶发读到空 `leader_id`。 |
| [#277](https://github.com/ferrolap/ferrolap/issues/277) | S1-C4 后续：`watch` 跨续订总上限、测试断言精确化与补充测试 | S1-C4 合入后的非阻塞跟进项，补齐 `watch` 续订上限与测试断言。 |
| [#281](https://github.com/ferrolap/ferrolap/issues/281) | Iceberg 文件系统目录无法识别 pyiceberg 写出的 `0000N-<uuid>.metadata.json` | 文件系统目录扫描元数据文件命名时未兼容 pyiceberg 的带 UUID 文件名格式。 |
| [#282](https://github.com/ferrolap/ferrolap/issues/282) | Iceberg 时间旅行查询旧快照时按当前 schema 解析列名 | `VERSION AS OF` / `TIMESTAMP AS OF` 查询历史快照时仍使用最新 schema 绑定列名。 |
| [#285](https://github.com/ferrolap/ferrolap/issues/285) | Iceberg 表不存在时 `DESC` 元数据表、`DESC` 普通表与 `SELECT` 的错误类别不一致 | 外部表不存在时，不同查询入口返回的错误码 / 错误类别尚不统一。 |
| [#287](https://github.com/ferrolap/ferrolap/issues/287) | 数字字面量写入 `DATE` / `DATETIME` 列时被当作自 1970-01-01 起的天数或微秒数，静默存成错误日期 | 行存 DML 与 `INSERT` 将裸数字字面量按 epoch 偏移转换写入日期时间列。 |
| [#295](https://github.com/ferrolap/ferrolap/issues/295) | 分布式内联结果路径在流内 schema 不一致时静默改写数据 | 分布式查询内联结果路径遇到批次间 schema 不一致时未报错而静默改写。 |

### 7.2 暂缓项（保持不变）

以下暂缓项与[项目约定 §10.1](../process/project-conventions.md#101-暂缓)一致，本次交接保持不变：

- [#101](https://github.com/ferrolap/ferrolap/issues/101)（M4-08 性能环境与待批准的每日任务，涉及付费机器）
- [#121](https://github.com/ferrolap/ferrolap/issues/121)（M5 PQ-RES-01 正式机型 RSS 复测，涉及付费机器）
- [#110](https://github.com/ferrolap/ferrolap/issues/110)（2PC 的 `prepare` / `commit_prepared` / `rollback` 与 pending 编码）
- `COM_STMT_RESET`
- `DphypJoinReorder`
