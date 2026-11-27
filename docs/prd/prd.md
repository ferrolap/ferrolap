---
title: Ferrolap 产品需求文档（PRD）
lang: zh
status: draft
owner: prd
module: prd
doc_version: "7"
product_version: unreleased
milestone: phase-0
last_updated: 2026-11-27
---

# Ferrolap 产品需求文档（PRD）

> **上游**：[olap-architecture-comparison.md](../architecture/olap-architecture-comparison.md)（下称「对比」）与 [phase1-standalone-mvp.md](../design/phase1-standalone-mvp.md)（草案 v5，下称「MVP」）；术语以 [glossary.md](../glossary.md) 为准；格式遵循《文档目录与写作约定》（[doc-conventions.md](../contributing/doc-conventions.md)）。
> **范围**：本文规定产品定位、目标用户与场景、对 MySQL / Doris / StarRocks 的兼容目标、各阶段需求优先级与版本规划、验收标准、风险与待决问题、文档与发布说明交付要求。**不规定**实现细节（见 MVP、对比和各模块设计文档）。
> **适用阶段**：主要覆盖阶段 0（单机 MVP，工程里程碑 M0–M9）；阶段 1–4 为方向性规划。软件尚未发布（`product_version: unreleased`）。
> **写法约定**：
> - 「已决策」只引用对比文档「已定决策 / 项目经理补充决定」和 MVP §10.1 中已有的结论；本文自行推断的产品决策一律标 **建议** 或 **待确认**。
> - 「阶段 0–4」是产品路线图；「M0–M9」是阶段 0 内的工程里程碑。MVP 文件名为 `phase1-standalone-mvp.md`，但其内容即**阶段 0**（MVP 文首说明）。
> - 本文的需求优先级写作 **P0 / P1 / P2**；MVP §10.2 的待决策编号（P2–P9）一律写作「MVP 待决策 P5」等，以免混淆。
> - 本文没有任何自测性能数字。设计文档未给出的指标一律写「待性能基准工程师确定」。

> **文档修订**
> - **doc_version 2（2026-11-13）**：HSAP（含行存点查）由「可选能力」改为必须交付的正式产品能力；当时落地阶段未定。
> - **doc_version 3（2026-11-13）**：项目经理确定 HSAP 排期初稿——阶段 0 接口与报错；阶段 1 HSAP v1；阶段 2 行列混存。
> - **doc_version 4（2026-11-13）**：第 4.8 节定为正式排期（不再使用「阶段待定」），并回填兼容表：阶段 0 对尚未实现的 PK 表写入必须明确报错，不能静默当 Duplicate；阶段 1（存算分离）HSAP v1 含 Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT/DELETE；阶段 2 HSAP v2 为行列混存（同一 Snapshot 下，行存服务点查、列存服务分析）。对象存储优先、先做 MySQL 协议不变。
> - **doc_version 5（2026-11-13）**：明确阶段 1（存算分离）的范围——多节点必须配对象存储、计算节点无状态、可多计算节点；弹性伸缩等仍留在第 4.6 节 / 阶段 3，不把阶段 3 的弹性能力一并前移。用语统一交由架构师修订总体方案。
> - **doc_version 6（2026-11-13）**：补入架构师对 Q6 的拍板（总体方案编号为 Q13，避免与握手版本号 Q6 重号）：阶段 1 的 `UNIQUE KEY` 映射到 Primary Key，不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。详见已决策 D7。
> - **doc_version 7（2026-11-27）**：回写架构师 M5 协议定案：`server_version` 默认改为 `8.0.33-ferrolap`（产品版本放在 `@@version_comment` 或等同变量）；空密码策略收紧为任一账户；原 MVP 待决策 P6 产品悬念关闭；P5 仍须实测、不得预写结论。详见 [M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md)。

---

## 目录

1. [背景、产品定位、目标与非目标](#1-背景产品定位目标与非目标)
2. [目标用户与核心使用场景](#2-目标用户与核心使用场景)
3. [与 MySQL / Doris / StarRocks 的兼容目标](#3-与-mysql--doris--starrocks-的兼容目标)
4. [分阶段需求清单、优先级与版本规划](#4-分阶段需求清单优先级与版本规划)
5. [验收标准](#5-验收标准)
6. [风险、依赖与待决问题](#6-风险依赖与待决问题)
7. [用户文档与发布说明的交付要求](#7-用户文档与发布说明的交付要求)
8. [参考](#8-参考)

---

## 1. 背景、产品定位、目标与非目标

### 1.1 背景

Ferrolap 是用 Rust 编写的开源 MPP OLAP 数据库，许可证 **Apache-2.0**。对比文档逐模块比较了 Apache Doris、StarRocks、Hologres、ClickHouse、Databend、DuckDB、Apache DataFusion、Snowflake，按「谁的设计好就用谁的」选定每个模块的方案。阶段 0 尽量复用 DataFusion / arrow-rs / sqlparser-rs，自研精力放在表格式、元数据，以及后续的调度与分布式层（MVP §1）。

当前仓库只有文档，没有代码（MVP 文首「仓库现状」）。

### 1.2 产品定位

**一句话定位（建议）**：一个 MySQL 协议兼容、存储按对象存储设计、以 Doris / StarRocks 用户为首批迁移对象的 Rust 原生开源分析型数据库；从单机起步，逐步演进到分布式、存算分离和湖仓一体。

定位由以下**已决策**事项支撑：

| # | 已决策事项 | 产品含义 | 出处 |
| --- | --- | --- | --- |
| D1 | **先 MySQL 协议，阶段 3 前后加 PostgreSQL 协议**（具体时间视需求）；协议层从第一天可插拔 | 首批用户可直接用 MySQL 客户端、驱动和 BI 工具；PG 生态用户需等到阶段 3 前后 | 对比 决策 1；MVP Q1 |
| D2 | **HSAP（含行存点查）是正式产品能力，必须交付**。正式排期见第 4.8 节：阶段 0（单机 MVP）只定接口与错误行为，无用户可见 HSAP 功能，尚未实现的 PK 表写入必须明确报错、不能静默当 Duplicate；阶段 1（存算分离）必达 HSAP v1（Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT/DELETE）；阶段 2 必达 HSAP v2（行列混存：同一 Snapshot 下，行存服务点查、列存服务分析） | 分析（OLAP）仍是主线，同时承诺点查与按主键更新；对象存储优先、先做 MySQL 协议不变 | 项目经理 2026-11-13 转达 Wei 的决定及正式排期（修订原对比 决策 2）；MVP Q2 |
| D3 | **对象存储优先**：不可变文件 + 元数据快照，本地盘只是一种后端 | 阶段 0 用本地文件系统后端跑通；阶段 1 起多节点必须配对象存储；S3 等作为默认后端（含单机部署）仍在阶段 3。弹性伸缩留在阶段 3 | 对比 决策 3；MVP §5.1；项目经理 2026-11-13 对阶段 1 范围的确认 |
| D4 | **Apache-2.0**；依赖许可证白名单与禁用清单由 `deny.toml` 强制 | 用户可商用、可二次分发；项目不得引入 BUSL / Elastic / SSPL / AGPL / GPL 依赖 | MVP §4.4 |
| D5 | Arrow Flight SQL 在阶段 4 交付，不与阶段 0 同时提供 | 阶段 0 大结果集只能走 MySQL 协议 | 对比 项目经理补充决定 2；MVP P8 |
| D6 | 默认端口沿用 9030（MySQL）/ 8030（HTTP），可配置 | 降低 Doris / StarRocks 用户的迁移成本 | MVP Q9 |
| D7 | 阶段 1 的 `UNIQUE KEY` **映射到 Primary Key**：不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。接受 `PRIMARY KEY` 与 `UNIQUE KEY` 两种建表语法；catalog 保留用户写下的 `keys_type`，以便 `SHOW CREATE TABLE` 还原。两者共用同一套行存、主键索引、点查和按键 UPSERT/DELETE，阶段 1 都默认 `orientation = row`。`UNIQUE KEY (cols)` 的列就是表的键。MySQL 式二级 UNIQUE 约束、一张表多个 UNIQUE 索引，阶段 1 不支持，明确报错。`REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义阶段 1 不做，只做全行 UPSERT | 迁移用户可沿用 Unique 建表语句，运行时行为与主键表一致 | 架构师拍板（总体方案写作 Q13；本文原 Q6，现已关闭） |

**差异化（建议，供对外文案使用，需项目经理确认）**：

1. 单二进制、零外部依赖（阶段 0 为单进程 `ferrolapd` + 一个 TOML 配置）。
2. Doris / StarRocks 风格的 DDL 与 Stream Load，现有导入脚本与客户端可低成本迁移（兼容范围见第 3 节）。
3. 存储从第一天按对象存储语义设计，Snapshot → Manifest → 数据文件（Segment）的快照模型天然提供快照隔离，后续支撑 Time Travel 与 Dynamic Table 增量刷新。
4. Rust 实现，可内嵌（`Engine::open(config).execute(sql)`，MVP §7.4）。

### 1.3 目标

| 层级 | 目标 | 状态 |
| --- | --- | --- |
| 阶段 0（v0.1.0） | 单机单进程可用：MySQL 客户端可连、Doris/StarRocks 风格 DDL 子集、完整 `SELECT`、INSERT / Stream Load / `FILES()` 导入、重启不丢数据；TPC-H 派生测试、SSB、ClickBench 正确并产出性能基线 | 来自 MVP §2.1、§9 |
| 阶段 1（存算分离） | **已决策**：HSAP v1（Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT/DELETE）；多节点必须配对象存储、计算节点无状态、可多计算节点。规划（建议）：openraft 元数据服务（元数据可多副本）、分区分桶（**不做数据多副本**）、自研 Processor 图调度、Aggregate 模型、Routine Load、服务端攒批 | HSAP 见第 4.8 节；存算分离基本形态见第 4.9 节。数据可靠性交给对象存储。对比文档原称本阶段为「分布式 MPP」。弹性伸缩不在本阶段，见阶段 3 |
| 阶段 2 | **已决策**：HSAP v2 行列混存（同一 Snapshot 下，行存服务点查、列存服务分析）。规划（建议）：Segment v1 与索引、自研 Cascades CBO + DPhyp、`COPY INTO` / Stage | HSAP v2 来自正式排期（第 4.8 节）；其余来自对比路线图（建议性） |
| 阶段 3 | 弹性与默认对象存储：S3 等成为默认后端、缓存、Resource Group、计算组（Compute Group）与弹性伸缩、PostgreSQL 协议。无状态计算与多计算节点已在阶段 1 交付 | 弹性能力留在本阶段，不从阶段 3 前移（项目经理 2026-11-13 确认） |
| 阶段 4 | 物化视图与湖仓增强：SPJG 改写、Dynamic Table、湖格式与 Unified Catalog、Arrow Flight SQL、Time Travel / Clone | 同上 |

对比文档注明「阶段划分和顺序可随团队规模调整」，因此阶段 1–4 中除已决策项外的范围在本文中都是**规划**，不是承诺。HSAP 正式排期见第 4.8 节与 D2。

### 1.4 非目标

**阶段 0 非目标**（来自 MVP §2.2，已决策）：

- 分布式：多节点、副本、openraft 元数据服务、跨节点 Exchange（阶段 1）。
- 自研 Processor 图调度器（阶段 1）。
- Aggregate 模型、Compaction、服务端攒批（阶段 1，规划）。Unique/主键表、点查、按主键的 UPSERT/DELETE 属阶段 1 HSAP v1，本阶段无用户可见 HSAP 功能；相关语法与写入必须明确报错，不能静默当 Duplicate。
- 自研 Segment v1、granule 稀疏索引、ZoneMap、Bloom、倒排索引、删除向量（DelVector）（阶段 2）。
- 生产行存、点查与行列混存（阶段 0 只定接口与错误行为；HSAP v1 在阶段 1，HSAP v2 行列混存在阶段 2）。
- PostgreSQL 协议（阶段 3 前后）；Arrow Flight SQL（阶段 4）。
- 自研 Cascades CBO + DPhyp、写入期统计驱动的代价模型（阶段 2）。
- 远端对象存储作为单机默认后端、缓存、计算组、资源隔离与弹性伸缩（阶段 3）。阶段 0 的 S3 后端只在每日 CI 中做兼容性验证。阶段 1 起多节点必须配对象存储，但不把弹性能力提前到本阶段。
- 物化视图（Dynamic Table 与 SPJG 改写，阶段 4）。
- 外部 Catalog（Iceberg 只读为可选 M9）。
- RBAC、TLS、审计日志；`ALTER TABLE ADD PARTITION`、动态分区；Routine Load、Broker Load；Time Travel SQL 语法。

**产品层面的长期非目标（建议，待确认）**：

- 不做 OLTP 事务数据库：不提供多语句事务语义（阶段 0 的 `BEGIN/COMMIT/ROLLBACK` 只被接受，每条语句独立提交，MVP §6.7）。
- 不追求 MySQL 全量兼容：MySQL 兼容只覆盖协议、客户端探测语句与一份受控的函数清单（对比 风险 4）。
- 不提供 Merge-on-Read 的 Unique 模型，也不另做独立 Unique 模型；`UNIQUE KEY` 在阶段 1 映射到 Primary Key（已决策 D7）。
- 不提供 ClickHouse 式非原子 mutation（对比 §8）。

---

## 2. 目标用户与核心使用场景

> 本节画像与优先级是产品推断，整体标为 **建议**，需项目经理确认。

### 2.1 用户画像

| 编号 | 画像 | 现状与痛点（建议） | Ferrolap 给他们什么 | 首次可用阶段 |
| --- | --- | --- | --- | --- |
| U1 | **Doris / StarRocks 现有用户**（数据平台工程师） | 已有 MySQL 客户端、Stream Load 脚本、Doris/SR 风格建表语句；希望更轻的部署或 Rust 技术栈 | 9030/8030 端口、DDL 子集、Stream Load header 子集、响应字段兼容 | 阶段 0（单机、明细模型）；集群形态需阶段 1 |
| U2 | **数据分析师 / BI 用户** | 用 `mysql` CLI、DBeaver、JDBC 系 BI 工具跑分析 SQL | MySQL 协议、`information_schema`、BI 探测语句、完整 `SELECT`（JOIN、聚合、窗口、子查询、CTE） | 阶段 0（M7 起 DBeaver 可用） |
| U3 | **应用 / 后端开发者** | 用 Python、Go、Java 驱动把分析查询嵌到服务里 | PyMySQL、Go `go-sql-driver/mysql`（服务端预处理）、Connector/J；内嵌 API | 阶段 0（Go 驱动 M7） |
| U4 | **单机分析 / 评估者**（个人、小团队、PoC） | 想在一台机器上快速导入 CSV/Parquet 并分析，不想维护集群 | 单二进制、零依赖、`FILES()` 读本地文件、Stream Load | 阶段 0 |
| U5 | **云原生 / 对象存储用户** | 数据在 S3 等对象存储，希望存算分离、弹性计算 | 阶段 1：多节点必须配对象存储、无状态多计算节点；阶段 3：S3 成默认后端、计算组与弹性伸缩 | 基本形态阶段 1；弹性阶段 3（阶段 0 仅接口与 CI 兼容性验证） |
| U6 | **PostgreSQL 生态用户** | 工具链基于 PG 驱动 / PG 方言 | PostgreSQL 协议（pgwire）、`PgPolicy` 标识符规则 | 阶段 3 前后（视需求） |
| U7 | **开源贡献者 / Rust 数据库开发者** | 想参与一个 Apache-2.0、依赖清晰的 Rust OLAP 项目 | 清晰的 crate 边界与依赖方向检查、sqllogictest、设计文档 | 阶段 0 |

**首批核心用户（建议）**：U1、U2、U4。理由：阶段 0 的协议、DDL、导入兼容面正是为它们设计的；U5、U6 依赖阶段 3 能力。

### 2.2 核心使用场景

| 编号 | 场景 | 主要画像 | 关键能力 | 阶段 |
| --- | --- | --- | --- | --- |
| S1 | **本地快速分析**：下载 `ferrolapd`，启动，用 `mysql` 连接 9030，建明细表，导入 CSV/Parquet，跑分析查询 | U4、U2 | 单二进制、DDL、`FILES()` / Stream Load、`SELECT` | 0 |
| S2 | **从 Doris / StarRocks 迁移评估**：复用建表语句（`DUPLICATE KEY`、`DISTRIBUTED BY HASH ... BUCKETS`）和 Stream Load 脚本，对比查询结果与性能 | U1 | DDL 子集、Stream Load 兼容、清晰的 `Unsupported` 报错 | 0（仅明细模型；Aggregate 阶段 1 规划，Unique/PK 表阶段 1 HSAP v1） |
| S3 | **BI 报表 / 即席查询**：DBeaver 或 JDBC 系工具浏览库表、执行报表 SQL | U2 | 客户端探测语句、`information_schema`、`SHOW FULL COLUMNS` | 0（M7） |
| S4 | **应用内嵌分析查询**：服务通过 Go / Python / Java 驱动执行参数化查询 | U3 | `COM_STMT_*` 服务端预处理、二进制结果集 | 0（M7） |
| S5 | **批量追加型日志 / 事件明细分析** | U1、U4 | 明细模型、Stream Load、文件级 min/max 裁剪 | 0（高频小写入需阶段 1 服务端攒批） |
| S6 | **实时更新 / Upsert**（订单状态、维表） | U1 | Unique/主键表、按主键的 UPSERT/DELETE | 1（存算分离，HSAP v1） |
| S7 | **Kafka 持续导入** | U1 | Routine Load | 1 |
| S8 | **弹性伸缩与多租户隔离** | U5 | 计算组、Resource Group、缓存、自动扩缩 | 3（多节点无状态计算在阶段 1） |
| S9 | **湖仓查询与加速**：查 Iceberg / Paimon 等外表，物化视图透明加速 | U1、U5 | 外部 Catalog、SPJG 改写、Dynamic Table | 4（Iceberg 只读可选 M9） |
| S10 | **高 QPS 主键点查服务（HSAP）** | U3 | 单点等值与批量 IN 点查（HSAP v1）；同一 Snapshot 下的行列混存（HSAP v2） | 1（点查）；2（行列混存） |

**阶段 0 不应对外宣传的场景**（建议）：生产级高可用、在线更新、高 QPS 点查（HSAP）、高频小批写入、远端对象存储生产部署、TLS 加密连接、多用户权限。

---

## 3. 与 MySQL / Doris / StarRocks 的兼容目标

### 3.1 兼容级别定义

| 级别 | 含义 |
| --- | --- |
| **必须兼容** | 该阶段发布阻塞项。对应客户端/语法按列出的范围行为一致，有自动化测试覆盖 |
| **部分兼容** | 支持列出的子集；子集之外返回明确错误（`Unsupported`，MySQL errno 1235）或 warning，并在用户文档列明 |
| **计划（阶段 N）** | 当前阶段不支持，返回 `Unsupported` 并在错误信息中注明计划阶段（MVP §7.1 要求） |
| **不兼容 / 不计划** | 没有计划支持；用户文档给出替代方案 |
| **待确认** | 设计文档未给出阶段；需项目经理决定 |

除特别标注外，阶段 1–4 列的内容来自对比路线图（建议性）。标 **建议** 的是本文推断。

### 3.2 协议与客户端层（参照：MySQL）

| 能力 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3 | 阶段 4 | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| MySQL 协议握手（Protocol 10），端口 9030，`server_version` 默认 `8.0.33-ferrolap`（不要拼产品版本号；产品版本放在 `@@version_comment` 或等同变量） | 必须兼容（M5） | 必须兼容 | 必须兼容 | 必须兼容 | 必须兼容 | MVP §6.1、§10.1 Q6；[M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md) |
| 认证 `mysql_native_password` + AuthSwitch | 必须兼容（M5） | 必须兼容 | ← | ← | ← | 用户来自配置 `[[auth.users]]`；默认插件固定为 `mysql_native_password`，对所有用户（含未知用户）统一 AuthSwitch；任一账户（含缺省的隐式 root）`password_sha1` 为空且监听非回环时拒绝启动。`authenticate` 在 P5 按 2026-11-27 裁定落地之前不得返回 Ok |
| `caching_sha2_password` 完整支持 | 取决于 **MVP 待决策 P5**：MySQL 9.x 能否仅靠 AuthSwitch 连上必须实测，不得预写结论；若实测失败需要提前做（不依赖 TLS 的 RSA 交换），须先单独授权新 crate 或打开 opensrv `tls`，未授权前不得实现，也不得为此打开 `tls` | 计划（与 TLS 一起） | ← | ← | ← | MVP §6.2 |
| TLS（`CLIENT_SSL`） | 不支持（JDBC 需 `sslMode=DISABLED`） | 计划 | ← | ← | ← | MVP §6.1、§6.2 |
| `COM_QUERY`（含多语句）、`COM_INIT_DB`、`COM_PING`、`COM_QUIT`、`COM_FIELD_LIST` | 必须兼容（M5） | ← | ← | ← | ← | MVP §6.3 |
| `COM_STMT_PREPARE/EXECUTE/CLOSE/RESET`，二进制结果集 | 必须兼容（M7） | ← | ← | ← | ← | Go 驱动默认使用服务端预处理 |
| `COM_STMT_SEND_LONG_DATA`、`COM_CHANGE_USER`、`COM_RESET_CONNECTION` | 不支持（errno 1047） | 待确认 | 待确认 | 待确认 | 待确认 | MVP §6.3 |
| `LOAD DATA LOCAL INFILE` | 不支持，替代：Stream Load | 待确认 | ← | ← | ← | MVP §6.3 |
| 事务语句 `BEGIN/COMMIT/ROLLBACK` | 部分兼容：接受，但每条语句独立提交 | ← | ← | ← | ← | MVP §6.7；多语句事务长期不计划（建议） |
| 错误码映射（ErrorKind → errno / SQLSTATE） | 必须兼容（MVP §6.6 列表） | ← | ← | ← | ← | |
| 客户端矩阵 | 必须兼容：`mysql` CLI 8.x、Connector/J 8.x/9.x、PyMySQL（M5）；Go 驱动默认配置、DBeaver（M7）；`mysql` CLI 9.x 取决于 MVP 待决策 P5 | ← | ← | ← | ← | MVP §6.7、§8.1、§9 |
| PostgreSQL 协议（pgwire） | 不支持（配置 `postgres.enabled=true` 时报错退出） | 不支持 | 不支持 | 计划（阶段 3 前后，视需求） | ← | MVP §7.3；对比 决策 1 |
| Arrow Flight SQL | 不支持 | 不支持 | 不支持 | 不支持 | 计划 | 已决策 D5 |
| 标识符大小写 | 必须兼容 MySQL `lower_case_table_names=0`：库表名敏感，列名/别名不敏感 | ← | ← | PG 会话用 `PgPolicy` | ← | MVP §6.8 |

### 3.3 DDL（参照：Doris / StarRocks，部分 MySQL）

| 语法 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3 | 阶段 4 | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `CREATE DATABASE [IF NOT EXISTS]`、`DROP DATABASE [IF EXISTS] [FORCE]`、`USE` | 必须兼容（M2） | ← | ← | ← | ← | |
| `CREATE TABLE ... DUPLICATE KEY(...)`（可省略，默认取前 1~3 列） | 必须兼容（M2） | ← | ← | ← | ← | 明细模型（Duplicate） |
| `DISTRIBUTED BY HASH(cols) BUCKETS n` / 省略时 RANDOM、`BUCKETS` = CPU 核数 | 必须兼容（M2/M4） | ← | ← | ← | ← | 阶段 0 写入时按 bucket 切分文件 |
| `PROPERTIES (...)` | 部分兼容：`orientation` 只接受 `column`；其他值明确报错，不能静默当列存/Duplicate | Unique/主键表默认 `orientation = row`（已决策 D7）；明细表仍为 `column` | 必须：支持行列混存所需的 `orientation`（建议 `row,column`，具体语法待详细设计） | ← | ← | 阶段 0 无用户可见 HSAP 功能 |
| 列 `COMMENT`、`NOT NULL` | 必须兼容（M2） | ← | ← | ← | ← | MVP §7.1 示例 |
| `PARTITION BY`、`ALTER TABLE ADD PARTITION` | 计划（`Unsupported`） | 计划（建议：随「分区分桶」） | ← | ← | ← | 路线图阶段 1 写「分区分桶」；`ADD PARTITION` 的阶段待确认 |
| 动态分区 | 不支持 | 待确认 | 待确认 | 待确认 | 待确认 | MVP §2.2 未给阶段 |
| `AGGREGATE KEY` | 计划（`Unsupported`） | 计划 | ← | ← | ← | Aggregate 模型 |
| `PRIMARY KEY` | 不支持：必须明确报错（`Unsupported` 或等价）；不能静默当 `DUPLICATE KEY`，不得写出生产行存 | 必须兼容（HSAP v1）；默认 `orientation = row`；与 `UNIQUE KEY` 共用同一套实现 | ← | ← | ← | 已决策 D2、D7 |
| `UNIQUE KEY` | 不支持：必须明确报错（同 `PRIMARY KEY`）；不能静默当 `DUPLICATE KEY` | 必须兼容（HSAP v1）：**映射到 Primary Key**，不另做独立 Unique 模型；`UNIQUE KEY (cols)` 的列就是表的键；默认 `orientation = row` | ← | ← | ← | 已决策 D7。不提供 Merge-on-Read Unique。MySQL 式二级 UNIQUE 约束、一张表多个 UNIQUE 索引：阶段 1 不支持，明确报错 |
| `ALTER TABLE ADD/DROP COLUMN` | 部分兼容（M7 可选，只改元数据，读旧文件补 NULL） | 待确认 | ← | ← | ← | 其他 `ALTER TABLE` 形式阶段 0 不支持 |
| `CREATE INDEX` | 计划（`Unsupported`） | — | 计划（建议：随 Segment v1 索引、tantivy 倒排） | ← | ← | |
| `CREATE MATERIALIZED VIEW` / `CREATE DYNAMIC TABLE` | 计划（`Unsupported`） | — | — | — | 计划 | Dynamic Table 刷新 + SPJG 改写 |
| `CREATE EXTERNAL CATALOG` | 计划（`Unsupported`）；Iceberg 只读为可选 M9 | 不因 M9 未满足而自动纳入本阶段 | — | — | 计划（Paimon/Hudi/Delta、Unified Catalog、Iceberg 回写） | 依赖对齐前继续可选推迟 |
| `TRUNCATE TABLE`、`DROP TABLE [IF EXISTS]` | 必须兼容（M4） | ← | ← | ← | ← | |
| `SHOW DATABASES/TABLES/CREATE TABLE/FULL COLUMNS/VARIABLES/PROCESSLIST`、`DESC` | 必须兼容（M2/M7） | `SHOW CREATE TABLE` 必须按 catalog 中保存的 `keys_type` 还原用户写下的 `PRIMARY KEY` 或 `UNIQUE KEY` | ← | ← | ← | 已决策 D7 |
| Resource Group / 计算组相关 DDL | 不支持 | 不支持 | 不支持 | 计划（语法待设计） | ← | |
| 用户与权限（`CREATE USER`、`GRANT`、RBAC） | 不支持（用户来自配置） | 待确认 | 待确认 | 待确认 | 待确认 | MVP §2.2 未给阶段 |

### 3.4 DML

| 语法 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3 | 阶段 4 | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| `INSERT INTO t [(cols)] VALUES ...` / `INSERT INTO t SELECT ...` | 必须兼容（M2） | ← | ← | ← | ← | 一条语句 = 一次快照提交 |
| `INSERT INTO t SELECT * FROM FILES('path'=..., 'format'='parquet\|csv')` | 部分兼容（M6）：只读本地路径，受 `storage.files_allowed_dirs` 白名单限制 | 待确认 | 待确认 | 建议：随对象存储默认后端支持远端路径（待确认） | ← | StarRocks `FILES()` 风格 |
| `UPDATE` / `DELETE` | 不支持：必须明确报错 | 必须：按 PK 的 `DELETE`；不按主键条件的 `UPDATE`/`DELETE` 行为待详细设计确认（建议明确报错或文档化限制） | ← | ← | ← | 已决策 D2（阶段 1 必达按 PK 的 UPSERT/DELETE） |
| `INSERT ... ON CONFLICT`（upsert） | 不支持：必须明确报错 | 必须：按键的**全行 UPSERT**（具体语法待详细设计，可以是 `ON CONFLICT` 或等价）；`REPLACE` / `REPLACE_IF_NOT_NULL` 等聚合列语义本阶段不做 | ← | ← | ← | 已决策 D2、D7；原对比路线图在阶段 2，现提前到阶段 1 |
| MySQL 式二级 UNIQUE 约束 / 一张表多个 UNIQUE 索引 | 不支持：明确报错 | 不支持：明确报错 | 待确认 | ← | ← | 已决策 D7（阶段 1 不做） |
| 按主键点查（单点等值、批量 `IN`） | 无用户可见功能（无 Unique/主键表） | 必须（HSAP v1） | ←（HSAP v2 下由行存服务点查） | ← | ← | 已决策 D2。单点等值如 `WHERE pk = ?`，批量如 `WHERE pk IN (...)` |
| `INSERT OVERWRITE` | 不支持 | 待确认 | 待确认 | 待确认 | 待确认 | MVP §7.1 |
| `KILL QUERY` | 支持（M2；本文优先级 P1，见 R0-21） | ← | ← | ← | ← | MVP §3.5 列为 MVP 公平性手段 |

### 3.5 查询语法与函数

| 能力 | 阶段 0 | 后续 | 说明 |
| --- | --- | --- | --- |
| `SELECT`（JOIN、聚合、窗口、子查询、CTE） | 必须兼容：DataFusion 支持的 `SELECT` 全集 | 阶段 1 起由 Processor 图执行，阶段 2 起由自研 Cascades + DPhyp 优化，语义不应退化（建议） | 能力来自 DataFusion；与 MySQL 在类型推导、隐式转换、排序规则等细节上的差异需逐项记录（风险 R3） |
| `EXPLAIN [ANALYZE]` | 必须兼容（M2；M4 起能看到文件级裁剪） | ← | 输出格式不承诺与 MySQL/Doris/StarRocks 一致（建议） |
| 系统变量与客户端探测语句 | 必须兼容（MVP §6.7 列出的语句，M5/M7） | ← | MySQL 形态的未知系统变量接受并给 warning；`datafusion.*` 配置 `SET` 返回 `Unsupported`（1235 / 42000），见 MVP §6.7 与 [#54](https://github.com/ferrolap/ferrolap/pull/54) |
| `information_schema`（`schemata`、`tables`、`columns`） | 必须兼容（M7） | 待确认（是否扩展更多视图） | |
| 内置函数 | 部分兼容：DataFusion 内置函数 + 第一批 MySQL 兼容函数：`ifnull`、`if`、`date_format`、`str_to_date`、`unix_timestamp`、`from_unixtime`、`curdate`/`now`、`datediff`、`date_add`/`date_sub`、`concat_ws`、`substring_index`、`database()`、`version()`、`connection_id()`、`last_insert_id()` | 每阶段按用户需求扩充（建议） | 清单必须受控维护（对比 风险 4）。MVP 写的路径 `docs/compat/functions.md` 尚不存在；写作约定建议改为 `docs/reference/sql/functions.md`（待确认） |
| Doris / StarRocks 特有函数（MySQL 之外的部分） | 不兼容（不在第一批清单中的一律视为不支持） | 待确认 | 需要迁移用户反馈驱动（建议） |
| 物化视图透明改写（SPJG） | 不支持 | 阶段 4 | 以 Doris SPJG 能力清单为规格 |
| Time Travel / Clone SQL | 不支持 | 阶段 4 | 存储层快照已天然支持版本读（MVP §5.1） |
| UDF | 不支持 | 阶段 4：沙箱 UDF（参考 arrow-udf-runtime） | |
| PostgreSQL 方言 | 不支持 | 阶段 3 前后，随 PG 协议 | 两套函数语义需单独兼容清单（对比 风险 3） |

### 3.6 数据类型

| Ferrolap 类型 | 阶段 0 | MySQL 列类型（协议上报） | 说明 |
| --- | --- | --- | --- |
| BOOLEAN | 必须兼容 | `TINY`（len=1） | 文本值 `1/0` |
| TINYINT / SMALLINT / INT / BIGINT | 必须兼容 | `TINY` / `SHORT` / `LONG` / `LONGLONG` | |
| FLOAT / DOUBLE | 必须兼容 | `FLOAT` / `DOUBLE` | |
| DECIMAL(p,s)，p≤38 | 必须兼容 | `NEWDECIMAL` | 按 scale 补零 |
| DATE / DATETIME | 必须兼容 | `DATE` / `DATETIME` | DATE 合法范围 `1000-01-01`–`9999-12-31`，非法年份编码时语句失败（1235 / 42000）；DATETIME 仅当微秒非零时追加 6 位。时区等细节仍见 Q-T13 |
| CHAR / VARCHAR / STRING | 必须兼容 | `VAR_STRING`（charset 45）；STRING 按 `BLOB` 长度报告 | |
| VARBINARY | 必须兼容 | `BLOB`（charset 63） | |
| JSON | 部分兼容（以字符串存储） | `JSON` | JSON 函数范围待确认 |
| LARGEINT、无符号整数列、Decimal256 | **不支持**（已决策 MVP Q11） | — | 后续阶段待确认；迁移指南需给替代写法（建议：BIGINT / DECIMAL(38,s)，待确认） |
| ARRAY / MAP / STRUCT | 不支持 | — | 后续阶段待确认 |
| Doris / StarRocks 专有类型（如 HLL、BITMAP） | 不支持 | — | 设计文档未规划，待确认 |

### 3.7 数据导入

| 方式 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3+ | 说明 |
| --- | --- | --- | --- | --- | --- |
| `INSERT` | 必须兼容（M2） | ← | ← | ← | |
| Stream Load（`PUT /api/{db}/{table}/_stream_load`，端口 8030） | 部分兼容（M6）：HTTP Basic；header `label`（幂等，保存 3 天）、`format`（csv/json）、`column_separator`、`row_delimiter`、`columns`（仅列名映射）、`skip_header`、`strip_outer_array`、`max_filter_ratio`、`timeout`；`Expect: 100-continue`；响应字段沿用 Doris/StarRocks；请求体默认上限 10GB | 待确认（扩大 header 子集） | ← | ← | 不在子集中的 header 的行为（忽略 / 报错）：**待确认**，建议报错以免静默语义差异 |
| `FILES()` 表函数 | 部分兼容（M6，本地白名单路径，parquet/csv） | 待确认 | ← | 建议支持对象存储路径（待确认） | |
| 服务端攒批（对照 Doris Group Commit / ClickHouse 异步插入） | 不支持（以 `max_files_per_table` 文件数上限保护） | 计划 | ← | ← | 取决于 MVP 待决策 P9 |
| Routine Load（Kafka） | 不支持 | 计划（Kafka 客户端待评估） | ← | ← | |
| `COPY INTO` / Stage | 不支持 | — | 计划 | ← | 不写进快速开始 |
| Broker Load | 不支持 | 待确认 | 待确认 | 待确认 | MVP §2.2 未给阶段 |
| `LOAD DATA LOCAL INFILE` | 不支持 | 待确认 | ← | ← | 替代：Stream Load |
| Spark Load、Pipe、MySQL Load 等其他 Doris/SR 导入方式 | 不计划（建议） | — | — | — | 设计文档未提及 |

### 3.8 表模型与存储特性

| 能力 | 阶段 0 | 阶段 1 | 阶段 2 | 阶段 3 | 阶段 4 | 说明 |
| --- | --- | --- | --- | --- | --- | --- |
| 明细模型（Duplicate） | 必须兼容 | ← | ← | ← | ← | 键为排序键而非唯一约束 |
| 聚合模型（Aggregate） | 不支持 | 计划 | ← | ← | ← | 合并逻辑参考 ClickHouse Aggregating |
| 主键模型（Primary Key） | 不支持：明确报错，不能静默当 Duplicate，不定生产行存 | 必须（HSAP v1）：行存墓碑，或同一 Snapshot 内主键最新一行 | ← | ← | ← | 已决策 D2；存储 r3.15。列存 DelVector 在阶段 2 |
| Merge-on-Read Unique 模型 | 不计划 | — | — | — | — | 已决策 D7（此前对比 §6 为建议，现已拍板） |
| 快照隔离读 | 必须（每次查询钉在一个 Snapshot） | ← | ← | ← | ← | MVP §5.1 |
| 数据文件（Segment）格式 | v0 = Parquet | ← | v1 自研（granule 稀疏索引、ZoneMap、Bloom、DelVector；倒排评估 tantivy） | ← | ← | 格式版本写入文件与 Manifest，供按版本分派读取 |
| Compaction | 不支持 | 计划 | ← | ← | ← | MVP Q12 |
| 存储后端 | 本地文件系统（生产）、内存（测试）；S3 仅每日 CI 兼容验证 | 多节点必须配对象存储；单机仍可用本地文件系统 | ← | S3 等对象存储成为默认后端（含单机）；OpenDAL 可选后端 | ← | 已决策：阶段 1 多节点必须配对象存储；默认后端仍在阶段 3（D3、第 4.9 节） |
| 缓存（块缓存、结果缓存） | 不支持 | — | — | 计划 | ← | |
| HSAP 行存 / 行列混存 + 点查 | 只定接口与错误行为，无用户可见 HSAP 功能；尚未实现的 Unique/主键表写入必须明确报错，不能静默当 Duplicate | 必须：HSAP v1（Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT/DELETE） | 必须：HSAP v2 行列混存（同一 Snapshot 下，行存服务点查、列存服务分析） | ← | ← | 已决策 D2；正式排期见第 4.8 节 |
| 多副本 / 高可用 | 不支持 | 元数据可多副本（openraft）。**数据多副本不在范围内**；数据可靠性交给对象存储 | ← | ← | ← | 对比路线图阶段 1。不要把数据多副本写成阶段 1 交付 |

### 3.9 明确不兼容 / 不计划项汇总（对外文档必须列出）

1. **阶段 0 不支持**：TLS、`UPDATE` / `DELETE` / `INSERT OVERWRITE`、`LOAD DATA LOCAL INFILE`、`COM_STMT_SEND_LONG_DATA` / `COM_CHANGE_USER` / `COM_RESET_CONNECTION`、`PARTITION BY`、`AGGREGATE KEY` / `UNIQUE KEY` / `PRIMARY KEY`、`CREATE INDEX`、物化视图、外部 Catalog（M9 可选除外）、LARGEINT / 无符号整数 / Decimal256 / ARRAY / MAP / STRUCT、多语句事务、RBAC、审计日志、PostgreSQL 协议、Arrow Flight SQL。
2. **任何阶段都不计划**（已决策 D7 及对比 §8）：Merge-on-Read Unique 模型、独立 Unique 模型；ClickHouse 式非原子 mutation。`UNIQUE KEY` 只作为 Primary Key 的建表语法别名（catalog 保留 `keys_type`）。
3. **不追求**：MySQL 全量函数与语义兼容；Doris / StarRocks 全量 DDL 兼容（只取 OLAP DDL 的交集子集，对比 §2）。
4. 所有不支持的语法必须返回 `Unsupported`（errno 1235），并在错误信息中注明计划阶段（MVP §7.1）；没有计划的写「不计划」。

---

## 4. 分阶段需求清单、优先级与版本规划

### 4.1 优先级定义

| 级别 | 含义 |
| --- | --- |
| **P0** | 本阶段（或本版本）发布阻塞项，缺失则不发布 |
| **P1** | 本阶段应交付；可在不影响发布的前提下顺延到下一个版本 |
| **P2** | 可选 / 机会性；有前提条件或依赖外部进展 |

阶段 0 的需求逐条映射到 MVP §9 的里程碑。阶段 1–4 中，HSAP 相关需求的优先级与阶段为**已决策**；其余需求的优先级仍是**建议**，待各阶段设计文档确定后修订。

### 4.2 版本规划与里程碑对齐

**阶段 0 的工程里程碑**（名称与编号均取自 MVP §9，不另设）：

| 里程碑 | 名称 | 依赖 | 对用户可见的产出 |
| --- | --- | --- | --- |
| M0 | 工程骨架 | — | 无（`ferrolapd --config` 可启动退出） |
| M1 | 核心抽象 | M0 | 无 |
| M2 | SQL 与查询（内存） | M1 | 内嵌 API 下可执行 DDL / INSERT / SELECT（内存） |
| M3 | MetaStore 持久化 | M2 | 元数据重启不丢 |
| M4 | 列存表格式 v0 + 存储后端 | M3 | 数据持久化、快照读、GC |
| M5 | MySQL 协议 v1 | M2（与 M3→M4 并行） | `mysql` CLI / JDBC / PyMySQL 可连接 |
| M6 | 导入 | M4 | Stream Load、`FILES()`、health / metrics |
| M7 | 兼容性补齐 | M5 | Go 驱动、DBeaver、服务端预处理、`information_schema` |
| M8 | 基准与发布 | M6、M7 | **v0.1.0** 发布、部署文档、发布说明、性能基线 |
| M9（可选） | Iceberg 只读 | 前提见 MVP §9 | 只读外部 Catalog |

依赖关系（MVP §9）：M0 → M1 → M2 → {M3 → M4} 与 {M5} 并行 → M6（依赖 M4）→ M7（依赖 M5）→ M8。MVP 估算：2~3 名全职 Rust 工程师约 12~16 周。本文不给出日历日期（待项目经理排期）。

**产品版本**：

| 版本 | 对应 | 状态 |
| --- | --- | --- |
| **v0.1.0** | 阶段 0，M8 完成时发布（MVP §9 M8 交付「v0.1.0 发布说明」） | 已在 MVP 中确定 |
| v0.1.0 预览版（如 `v0.1.0-alpha.N`），在 M5、M6、M7 完成后各打一个预发布标签 | 阶段 0 内部 | **建议，待确认**（用于早期用户 U1/U2 试用与反馈） |
| v0.1.x | 阶段 0 补丁；M9 若满足前提，可在 v0.1.x 中以可选功能提供 | **建议，待确认** |
| v0.2.0 / v0.3.0 / v0.4.0 / v0.5.0 | 分别对应阶段 1 / 2 / 3 / 4 的首个版本 | **建议，待确认**（设计文档未规定阶段 1–4 的版本号） |
| v1.0.0 | 建议在阶段 3 之后、存储格式与元数据升级路径稳定时考虑 | **待确认** |

### 4.3 阶段 0（单机 MVP，v0.1.0）需求清单

| ID | 需求 | 优先级 | 里程碑 | 出处 |
| --- | --- | --- | --- | --- |
| R0-01 | 单进程 `ferrolapd`、一个 TOML 配置文件、零外部依赖；所有配置项可用环境变量覆盖（`FERROLAP__MYSQL__PORT` 形式） | P0 | M0（启动）/ M5（装配完成） | MVP §2.1、§7.3 |
| R0-02 | 协议层可插拔：核心 crate 不依赖任何 `ferrolap-protocol-*`，依赖方向由 CI 强制检查 | P0 | M0、M1 | MVP §3.3；已决策 D1 |
| R0-03 | 存储接口按对象存储语义设计（整对象写、按范围读、不追加、不 rename 依赖）；本地文件系统后端（含 fsync 文件与父目录）与内存后端 | P0 | M1、M4 | MVP §5；已决策 D3 |
| R0-04 | S3 语义兼容验证：存储一致性套件每日在 MinIO 上运行 | P0 | M4 | MVP §8.1、§9 |
| R0-05 | DDL 子集（第 3.3 节阶段 0「必须兼容」各项），不支持的语法返回 `Unsupported` 并注明计划阶段 | P0 | M2 | MVP §7.1 |
| R0-06 | 明细模型（Duplicate）；`DUPLICATE KEY` 与 `DISTRIBUTED BY HASH ... BUCKETS` 默认值规则 | P0 | M2、M4 | MVP §5.5、§7.1 |
| R0-07 | `INSERT ... VALUES / SELECT` | P0 | M2 | MVP §7.1 |
| R0-08 | DataFusion 支持的 `SELECT` 全集、`EXPLAIN [ANALYZE]` | P0 | M2 | MVP §7.1 |
| R0-09 | 第一批 MySQL 兼容函数（第 3.5 节清单），并维护兼容函数清单文档 | P0 | M2 | MVP §7.1 |
| R0-10 | MySQL 标识符规则（`MySqlPolicy`） | P0 | M2 | MVP §6.8 |
| R0-11 | 元数据持久化（redb `MetaStore`）：catalog、表头指针 CAS、ID、label、事务记录；`LOCK` 进程互斥 | P0 | M3 | MVP §5.5、§9 |
| R0-12 | 列存表格式 v0（Parquet 数据文件 + Manifest + Snapshot）、快照隔离、崩溃语义（提交点 = 表头 CAS）、文件级统计裁剪 | P0 | M4 | MVP §5.2–5.4 |
| R0-13 | 快照过期与孤儿 GC（默认保留 24h、宽限期 1h，启动时校验超时关系）、`TRUNCATE` / `DROP` | P0 | M4 | MVP §5.4 |
| R0-14 | 小文件保护：单表可见数据文件数超过 `max_files_per_table`（默认 10,000）时拒绝写入并提示 | P0 | M4 | MVP §5.4 |
| R0-15 | MySQL 协议 v1：握手、`mysql_native_password` + AuthSwitch、`COM_QUERY` 等、文本结果集流式编码、类型与错误码映射、客户端探测语句 | P0 | M5 | MVP §6 |
| R0-16 | Stream Load（第 3.7 节子集），label 幂等去重，一次 Load = 一次快照提交 | P0 | M6 | MVP §7.2 |
| R0-17 | `FILES()` 表函数，本地白名单路径 | P0 | M6 | MVP §7.1 |
| R0-18 | `GET /api/health`、`GET /metrics`（连接数、QPS、查询耗时、导入量、文件数、GC 统计） | P0 | M6 | MVP §7.2 |
| R0-19 | 服务端预处理语句 `COM_STMT_*` 与二进制结果集 | P0 | M7 | MVP §6.3（Go 驱动默认需要） |
| R0-20 | `information_schema` 与 BI 探测语句（DBeaver 可用） | P0 | M7 | MVP §6.7、§9 |
| R0-21 | 准入控制（`max_concurrent_queries`、排队超时）、内存上限、查询超时、`KILL QUERY` | P1 | M2 | MVP §3.5、§7.1 |
| R0-22 | 基准：TPC-H 派生 SF10、SSB SF10、ClickBench 43 条结果正确并产出基线；每日性能回归 | P0 | M8 | MVP §9 |
| R0-23 | 许可证合规：`deny.toml` 策略；ClickBench DDL/查询/数据与 TPC-H 查询文本不入库；TPC-H 结果对外标注「非官方、未经审计、不可与 TPC 公布的结果比较」 | P0 | M0（deny）/ M8（发布） | MVP §4.4、§8.2 |
| R0-24 | 用户文档与 v0.1.0 发布说明（第 7 节） | P0 | M8 | MVP §9 M8 |
| R0-25 | `ALTER TABLE ADD/DROP COLUMN`（只改元数据，读旧文件补 NULL） | P1 | M7（MVP 标为可选） | MVP §9 |
| R0-26 | `caching_sha2_password`（快速认证 + RSA 公钥交换，不依赖 TLS） | P1。若 MVP 待决策 P5 实测失败且确需提前实现：须先单独授权新 crate（例如 `rsa`）或打开 opensrv `tls`；未授权前不得实现、不得打开 `tls`，也不得因此自动升为 P0 | M5 | MVP §6.2 |
| R0-27 | `mysql` CLI 9.x 可连接 | 同 R0-26 | M5 | MVP §8.1 |
| R0-28 | 内嵌 API `Engine::open(config).execute(sql)` 对外可用（作为 Rust 库的产品形态） | P1（建议：v0.1.0 先作为测试/工具接口，是否对外承诺 API 稳定性待确认） | M2 | MVP §7.4 |
| R0-29 | `SnapshotDiff::changes_between`（为阶段 4 Dynamic Table 预留的增量变更源） | P1（对用户不可见，但 M4 验收需要） | M4 | MVP §5.6 |
| R0-30 | HSAP 正式接口（`EngineKind::Row` / `Hybrid`、`point_lookup`、`orientation`；此前草案的 `FormatKind` 已更名为 `EngineKind`）与错误行为：阶段 0 把接口升为正式可测试接口，无用户可见 HSAP 功能、不交付生产行存；对尚未实现的 Unique/主键表定义与写入必须明确报错（`Unsupported` 或等价），不能静默当 Duplicate，不得写出生产数据。`postgres` 配置节预留 | P0（接口与报错；无用户可见 HSAP 功能） | M1（接口）/ M2（DDL 与写入报错） | 已决策 D2；MVP §5.3、§7.3；存储 r3.15 §3.7 |
| R0-31 | Iceberg 只读外部 Catalog | P2（可选推迟，直到 iceberg-rust 与 arrow/parquet 59.x、DataFusion 55.x 对齐且 MSRV 满足。未对齐时不自动纳入阶段 1；阶段 1 已含 HSAP v1） | M9 | MVP §9；对比路线图「可选 / 推迟」 |

**阶段 0 P0 摘要**：单二进制部署；协议可插拔 + MySQL 协议 v1（含服务端预处理、BI 探测）；Doris/SR 风格 DDL 子集与明细模型；INSERT / Stream Load / `FILES()`；完整 `SELECT`；持久化与快照隔离、GC、小文件保护；对象存储语义（MinIO 每日验证）；基准正确并出基线；许可证合规；文档与发布说明。

### 4.4 阶段 1（存算分离）需求清单

| ID | 需求 | 优先级 | 出处 |
| --- | --- | --- | --- |
| R1-01 | openraft 元数据服务（参考 databend-meta，不直接依赖），替换 `MetaStore` 实现 | P0 | 对比 路线图 |
| R1-02 | 元数据节点 / 计算节点按角色启动（同一二进制） | P0 | 对比 §1 |
| R1-03 | 分区分桶（`PARTITION BY`、bucket）。**数据多副本不在范围内**，数据可靠性交给对象存储。元数据多副本属于元数据服务（R1-01），不是数据副本 | P0（分桶）；数据多副本不做 | 对比路线图阶段 1 |
| R1-04 | 跨节点 Exchange（Arrow Flight） | P0 | 对比 路线图 |
| R1-05 | 自研 Processor 图调度器 + 时间片 + 调度组（Scheduling Group）；可与 DataFusion 执行 A/B 切换 | P0 | MVP §3.5 |
| R1-06 | 聚合模型（Aggregate） | P1 | 对比 路线图 |
| R1-07 | Compaction 与服务端攒批写入 | P0（建议：对象存储上小文件问题直接影响可用性） | MVP Q12；对比 §7 |
| R1-08 | Routine Load（Kafka；客户端选型待评估） | P1 | 对比 路线图、待确认事项 |
| R1-09 | TLS 与 `caching_sha2_password` 完整支持 | P1 | MVP §6.2 |
| R1-10 | 阶段 0 → 阶段 1 的数据与元数据升级路径（redb → openraft） | P0（建议） | 本文推断；设计文档未覆盖，待确认 |
| R1-11 | Iceberg 只读不因 M9 前提未满足而自动进入本阶段；依赖对齐前继续可选推迟 | 不在本阶段排期 | MVP §9；对比路线图「可选 / 推迟」 |
| R1-12 | HSAP v1：Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT/DELETE。其中 `UNIQUE KEY` 映射到 Primary Key（D7）：两种建表语法都接受，catalog 保留 `keys_type` 供 `SHOW CREATE TABLE` 还原；共用行存、主键索引、点查和按键全行 UPSERT/DELETE；默认 `orientation = row`；二级 UNIQUE / 多 UNIQUE 索引明确报错；不做 `REPLACE` / `REPLACE_IF_NOT_NULL` 聚合列语义 | P0（已决策） | 已决策 D2、D7（正式排期第 4.8 节；总体方案 Q13） |
| R1-13 | 多节点必须配对象存储；计算节点无状态；可部署多个计算节点 | P0（已决策） | 项目经理 2026-11-13 确认的阶段 1 存算分离范围（第 4.9 节） |

对比文档原称本阶段为「分布式 MPP」；本次正式名称为「存算分离」。本阶段只覆盖多节点必须配对象存储、计算节点无状态、可多计算节点；弹性伸缩等仍留在第 4.6 节 / 阶段 3，不前移。用语统一由架构师修订总体方案。

**阶段 1 P0 摘要**：已决策——HSAP v1（Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT/DELETE）；多节点必须配对象存储、计算节点无状态、可多计算节点。建议（来自对比路线图）——openraft 元数据服务（元数据可多副本）、按角色部署、分区分桶（不做数据多副本）、跨节点 Exchange、Processor 图调度、Compaction + 服务端攒批、阶段 0 升级路径。写入可见性（即写即见等）为实现细节，待详细设计，本 PRD 不擅自规定。

### 4.5 阶段 2（HSAP v2 与自研存储）需求清单

| ID | 需求 | 优先级 | 出处 |
| --- | --- | --- | --- |
| R2-01 | （已并入 R1-12）主键模型与 `UPDATE`/`DELETE` 改在阶段 1 HSAP v1 交付 | — | 原对比路线图在本阶段，已被 D2 排期取代 |
| R2-02 | 每个 bucket 单写者 + WAL + MemTable 即写即见（对比原文写作 Shard，按 glossary 统一为 bucket） | P1（建议；是否为阶段 1 HSAP v1 的实现前提待详细设计） | 对比 路线图 |
| R2-03 | （已并入 R1-12）按 PK 的 UPSERT 与点查改在阶段 1 交付 | — | 原对比路线图在本阶段，已被 D2 排期取代 |
| R2-04 | Segment v1（granule 稀疏主键索引、ZoneMap、Bloom），可读 v0 文件 | P0（建议） | 对比 路线图；MVP §5.6 |
| R2-05 | 倒排索引（评估 tantivy）与 `CREATE INDEX` | P1 | 对比 §5 |
| R2-06 | 自研 Cascades CBO + DPhyp + 写入期统计 | P0（建议） | 对比 路线图 |
| R2-07 | `COPY INTO` / Stage | P1 | 对比 §7 |
| R2-08 | HSAP v2：行列混存。同一 Snapshot 下，行存服务点查、列存服务分析 | P0（已决策） | 已决策 D2（正式排期，第 4.8 节） |

**阶段 2 P0 摘要**：已决策——HSAP v2 行列混存（同一 Snapshot 下，行存服务点查、列存服务分析）。建议（来自对比路线图）——Segment v1（向后可读 v0）、自研 CBO。

### 4.6 阶段 3（存算分离与弹性）需求清单（建议）

| ID | 需求 | 优先级 | 出处 |
| --- | --- | --- | --- |
| R3-01 | S3 等对象存储成为默认后端（含单机部署）。无状态计算节点与「可多计算节点」已在阶段 1（R1-13）交付，本条不再重复 | P0（建议：默认后端） | 对比 路线图；范围按第 4.9 节收窄 |
| R3-02 | 一致性哈希文件分配 + file stealing；foyer 块缓存、结果缓存 | P0 | 对比 路线图 |
| R3-03 | Resource Group（进程内配额） | P1 | 对比 §15 |
| R3-04 | 计算组（Compute Group）：共享数据、独立扩缩、排队触发自动扩缩 | P1 | 对比 §15 |
| R3-05 | PostgreSQL 协议（pgwire）+ `PgPolicy` + PG 类型 OID 映射 + 单独的 PG 兼容清单 | P1（**视需求**；已决策为阶段 3 前后） | 对比 决策 1；MVP §6.5、§6.8 |
| R3-06 | OpenDAL 作为可选后端（HDFS / OSS / COS 等），需先与 object_store 版本对齐 | P2 | MVP §4.2 |

**阶段 3 P0 摘要（建议）**：对象存储成为默认后端 + 缓存 + 弹性伸缩（计算组自动扩缩等）。无状态多计算节点已在阶段 1，不把弹性能力前移。对象存储优先的决策不变（D3）。

### 4.7 阶段 4（物化视图与湖仓增强）需求清单（建议）

| ID | 需求 | 优先级 | 出处 |
| --- | --- | --- | --- |
| R4-01 | Dynamic Table 增量刷新（freshness、状态表、级联） | P0 | 对比 §9 |
| R4-02 | SPJG 透明改写（以 Doris SPJG 为规格） | P0 | 对比 §9 |
| R4-03 | Arrow Flight SQL | P0（已决策在本阶段交付） | 已决策 D5 |
| R4-04 | Paimon / Hudi / Delta 与 Unified Catalog；Iceberg 回写 | P1 | 对比 路线图 |
| R4-05 | Time Travel / Clone | P1 | 对比 路线图 |
| R4-06 | HBO；沙箱 UDF | P2 | 对比 路线图 |

**阶段 4 P0 摘要（建议）**：Dynamic Table、SPJG 改写、Arrow Flight SQL。

### 4.8 HSAP 正式排期（已决策）

本节为正式排期，不再使用「阶段待定」。对象存储优先（D3）与先做 MySQL 协议（D1）不变。

| 阶段 | 必达范围 | 对应需求 |
| --- | --- | --- |
| 阶段 0（单机 MVP） | 只定接口与错误行为，没有用户可见的 HSAP 功能；对尚未实现的 PK 表写入必须明确报错，不能静默当 Duplicate | R0-30 |
| 阶段 1（存算分离） | HSAP v1 必达：Unique/主键表、单点等值与批量 IN 点查、按主键的 UPSERT / DELETE | R1-12 |
| 阶段 2 | HSAP v2 必达：行列混存（同一 Snapshot 下，行存服务点查、列存服务分析） | R2-08 |

### 4.9 阶段 1 存算分离范围（已决策）

阶段 1 正式名称为「存算分离」，但**不要**把对比文档里阶段 3 的弹性能力一并前移。用语统一交由架构师修订总体方案。

| 范围 | 阶段 | 对应需求 |
| --- | --- | --- |
| 多节点必须配对象存储；计算节点无状态；可多计算节点 | 阶段 1 | R1-13 |
| 弹性伸缩等（计算组自动扩缩、缓存、Resource Group，以及对象存储成为默认后端） | 阶段 3，见第 4.6 节 | R3-01～R3-04 |

单机在阶段 1 仍可使用本地文件系统；只有多节点部署必须配置对象存储。

---

## 5. 验收标准

> 设计文档已有的数值直接引用；未给出的性能指标写「待性能基准工程师确定」。性能基准工程师的《基准测试方案》（[benchmarks.md](../test/benchmarks.md)，v4.1）提出了一组初始门槛（如 M4 起 SF1 热几何平均相对 DataFusion CLI、M8 相对 Doris / StarRocks 的比值），注明「初始值，M4 复评」；本 PRD 不把它们当作已定指标，经项目经理确认后再回填本节。

### 5.1 阶段 0 各里程碑验收（功能）

| 里程碑 | 功能验收（MVP §9） | 可度量指标 |
| --- | --- | --- |
| M0 工程骨架 | build / test / clippy / deny 全绿；依赖方向检查脚本可用；`ferrolapd --config` 能启动并正常退出 | CI 第 1~4 步全部通过 |
| M1 核心抽象 | trait 都有 rustdoc；`MemEngine` 通过存储一致性套件；不依赖任何具体格式、协议或 DataFusion | 依赖方向检查通过 |
| M2 SQL 与查询（内存） | 基于 `MemEngine` 的 `.slt` 覆盖 DDL、INSERT；TPC-H 22 条查询在运行时获取或生成、不入库；大小写规则用例通过；不支持的 DDL 返回清晰的 `Unsupported`；对 Unique/主键表定义与写入明确报错，不能静默当 Duplicate，不得写出生产行存（R0-30） | TPC-H 派生 22/22 结果正确；性能：仅记录，阈值待性能基准工程师确定 |
| M3 MetaStore 持久化 | 重启后元数据完整；`MetaStore` 一致性套件在内存和 redb 上都通过；并发 CAS 测试通过 | 提交吞吐：待性能基准工程师确定 |
| M4 列存表格式 v0 + 存储后端 | 存储一致性套件（含故障注入）通过；M2 全部 `.slt` 在列存上通过；TPC-H 派生 SF1 结果正确；MinIO 兼容测试通过；`EXPLAIN` 能看到文件级裁剪 | SF1 22/22 正确；性能门槛待性能基准工程师确定 |
| M5 MySQL 协议 v1 | CLI 8.x、Connector/J 8.x/9.x、PyMySQL、mysqlclient-python 的探测语句全部成功（M5 / P9 总验收门禁；单个协议 PR 以单元测试和 `mysql_async` 集成为准出）；经协议跑的 `.slt` 全部通过；MySQL 9.x CLI 实测结论记入 MVP 待决策 P5（必须实测，不得预写结论） | **1000 个空闲连接时 RSS < 200MB**（不扣基线；正式机型签收，E0 非正式机型不能代替；硬门禁不阻塞 P4–P8 合入）；协议开销门槛待性能基准工程师确定 |
| M6 导入 | curl 示例可用；label 重复时返回 `Label Already Exists`；可导入 TPC-H 派生 SF10 | **导入 10GB CSV 时 RSS 不随文件大小线性增长**（MVP）；导入吞吐、峰值内存、存储占用门槛待性能基准工程师确定 |
| M7 兼容性补齐 | Go 驱动（默认配置）和 DBeaver 可用；JDBC 在 `useServerPrepStmts=true` 下测试通过 | 相对 M6 的性能回退门槛待性能基准工程师确定 |
| M8 基准与发布 | TPC-H 派生 SF10、SSB SF10、ClickBench 43 条结果正确并产出基线；部署文档、v0.1.0 发布说明完成 | **性能回归任务连续 7 天稳定**（MVP）；相对 Doris / StarRocks 的性能目标待性能基准工程师确定 |
| M9（可选） | Iceberg 只读可用 | 待性能基准工程师确定 |

### 5.2 v0.1.0 发布准入（阶段 0 整体）

1. 第 4.3 节所有 P0 需求完成，对应里程碑验收通过。
2. 第 3 节阶段 0「必须兼容」各项有自动化测试覆盖（sqllogictest 进程内 + 经 MySQL 协议两种跑法；客户端矩阵；Stream Load 集成测试）。
3. 第 3.9 节不兼容项全部返回 `Unsupported` 并注明计划阶段，且列入用户文档。
4. 性能回归门禁：单条查询变慢 10% 告警、15% 失败；热运行几何平均变慢 5% 失败（Q7 已关闭，以 MVP v5 §10.1 与基准方案 D8 为准）。
5. 许可证合规检查通过（`cargo deny check`；仓库内无 ClickBench 内容与 TPC-H 查询文本）。
6. 第 7 节 v0.1.0 必交文档全部完成（中文 + 必要的英文）。
7. 性能目标（相对 Doris / StarRocks 或 DataFusion 的比值、绝对耗时）：**待性能基准工程师确定**。

### 5.3 阶段 1–4 验收（方向性，建议）

| 阶段 | 功能验收（建议） | 可度量指标 |
| --- | --- | --- |
| 阶段 1（存算分离） | **已决策**：`PRIMARY KEY` 与 `UNIQUE KEY` 均可建表且行为一致（映射到同一套 Primary Key 实现）；`SHOW CREATE TABLE` 能还原用户写下的 `keys_type`；默认 `orientation = row`；单点等值与批量 IN 点查结果正确；按键全行 UPSERT/DELETE 语义正确；二级 UNIQUE / 多 UNIQUE 索引与 `REPLACE` / `REPLACE_IF_NOT_NULL` 聚合列语义明确不支持并报错；多节点部署必须使用对象存储；计算节点无状态且可部署多个。规划（建议）：元数据节点故障切换后服务可用；分区分桶表建表与查询正确；Processor 图执行结果与 DataFusion 执行一致（A/B）；Aggregate 模型语义正确；Routine Load 可持续导入；阶段 0 数据可升级 | 单点与批量 IN 点查延迟、更新正确性，以及多计算节点下的查询正确性：待性能基准工程师确定。弹性扩缩指标不在本阶段 |
| 阶段 2 | **已决策**（HSAP v2）：同一 Snapshot 下，点查由行存服务、分析查询由列存服务，两类结果正确且相互一致。规划（建议）：Segment v1 读写正确且可读 v0；自研 CBO 下 TPC-H 派生结果正确 | 行列混存相对纯行存/纯列存的存储与查询收益，以及 v1 相对 v0 的收益：待性能基准工程师确定 |
| 阶段 3 | S3 等成为默认后端（含单机）时存储一致性套件通过；弹性伸缩（计算组自动扩缩等）行为正确；PG 协议（若交付）客户端矩阵通过。无状态多计算节点已在阶段 1 验收 | 冷 / 热读性能、扩缩时间：待性能基准工程师确定 |
| 阶段 4 | Dynamic Table 刷新结果与全量计算一致；SPJG 改写命中且结果正确；Flight SQL 客户端可用 | 刷新延迟、改写命中率：待性能基准工程师确定 |

---

## 6. 风险、依赖与待决问题

### 6.1 产品风险

| # | 风险 | 影响 | 缓解（建议） | 出处 |
| --- | --- | --- | --- | --- |
| R1 | **兼容面无限扩大**（MySQL + Doris/SR + 后续 PG） | 进度失控、行为不一致 | 受控的函数与语法清单；不在清单内一律 `Unsupported`；PG 单独清单 | 对比 风险 3、4 |
| R2 | **阶段 0 仅明细模型**，Doris/SR 用户常见的 Aggregate / Unique / Primary Key 表无法直接迁移 | S2 场景迁移成功率低 | 迁移指南给出逐项替代方案；对外明确阶段 0 定位为评估与追加型分析 | MVP §2.2 |
| R3 | **语义差异**：执行与类型推导来自 DataFusion，与 MySQL 在隐式转换、NULL、排序规则（握手声明 `utf8mb4_general_ci`）等细节可能不同 | 结果不一致、迁移踩坑 | 建立「已知语义差异」清单并入用户文档；sqllogictest 对照用例（待确认是否以 MySQL/Doris 结果为对照基准） | 本文推断，待确认 |
| R4 | **高频小写入**：阶段 0 无 Compaction、无服务端攒批，只有文件数上限 | 用户触发写入拒绝 | 文档明确推荐批量导入；MVP 待决策 P9 | MVP §5.4、P9 |
| R5 | **MySQL 9.x 客户端认证**（`mysql_native_password` 变为动态加载插件） | 新版客户端连不上 | 必须实测，不得预写结论；若失败需提前做 `caching_sha2_password` 时先回来单独授权，未授权前不得实现、不得打开 `tls` | MVP 待决策 P5 |
| R6 | **对 DataFusion 的耦合与升级成本**（4 周内跟随大版本） | 行为变化、回归 | 只在 `ferrolap-query` / `storage-columnar` 接触 DataFusion；回归测试 | 对比 风险 2；MVP Q7 |
| R7 | **存储格式长期兼容**：Segment 格式一旦发布要长期兼容；快照累积旧文件 | 升级困难、存储膨胀 | 格式版本写入文件与 Manifest；GC 与保留策略 | 对比 风险 6 |
| R8 | **阶段 0 → 阶段 1 升级路径未设计**（redb → openraft） | 早期用户数据无法平滑升级 | v0.1.0 发布说明声明升级兼容承诺范围（待确认） | 本文推断 |
| R9 | **安全**：阶段 0 无 TLS、无 RBAC，空密码账户 | 误部署到公网导致数据泄露 | 默认只监听 127.0.0.1；任一账户（含缺省的隐式 root）`password_sha1` 为空且监听非回环时拒绝启动；发布说明与部署文档醒目警告 | MVP §6.2、§7.3 |
| R10 | **基准许可证**：ClickBench 为 CC BY-NC-SA 4.0；TPC 名称与结果发布受 EULA 限制 | 合规风险 | 运行时下载、不入库；TPC-H 结果标注「派生、非官方」 | MVP §8.2 |
| R11 | **HSAP 与阶段 1 存算分离基本形态同阶段交付，范围膨胀** | 阶段 1 同时承担 HSAP v1 与多节点对象存储 / 无状态计算，进度被拖累；或把点查做成完整 OLTP；或把弹性伸缩提前进来 | 阶段 0 只定接口与报错；阶段 1 的 HSAP 范围见第 4.8 节，存算分离范围见第 4.9 节（不含弹性伸缩）；行列混存放到阶段 2 HSAP v2 | 对比 风险 7；已决策 D2、第 4.9 节 |
| R12 | **优化器难度**（阶段 2 自研 Cascades） | 阶段 2 延期 | 先用 DataFusion 规则优化器，尽早建立回归基线 | 对比 风险 1 |

### 6.2 依赖

| 依赖 | 影响的需求 | 状态 |
| --- | --- | --- |
| DataFusion 55.2 / arrow 59.x / sqlparser 0.62 / object_store 0.13 | 全部阶段 0 SQL 与存储能力 | 已选型（MVP §4.2） |
| opensrv-mysql（git 固定提交 `de6178b2`） | R0-15、R0-19 | 已决策，并已授权在 `ferrolap-protocol-mysql` 激活（`default-features = false`）。总是 `CLIENT_DEPRECATE_EOF`；默认插件 + 对所有用户统一 AuthSwitch 为产品选择。9.x / AuthSwitch 连通性实测并入 MVP 待决策 P5。必要 fork 与工程补丁见 [M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md) |
| redb | R0-11 | 已选型 |
| iceberg-rust 发布与 arrow 59.x / DataFusion 55.x 对齐的版本；MSRV 提升到 1.95 | R0-31（M9） | 外部依赖，未满足（MVP 待决策 P7） |
| 固定机型的性能回归 runner 与对比机 | R0-22、第 5 节性能指标 | 待性能基准工程师与运维确定；涉及费用，需项目经理批准 |
| MinIO 容器（每日 CI） | R0-04 | 已规划 |
| 存储层详细设计 r3.15（`docs/design/storage-layer.md`）。表头指针在 MetaStore（redb）（MVP v5 §10.1 P2）；Manifest/Snapshot 编码为 JSON（MVP v5 §10.1 P3） | R0-12、R0-13 | 已入库 |
| Kafka 客户端选型 | R1-08 | 未评估 |
| pgwire、openraft、roaring、foyer、tantivy | 阶段 1–3 | 预留 |

### 6.3 待决问题（需项目经理确认）

| # | 问题 | 选项 / 本文建议 | 影响 |
| --- | --- | --- | --- |
| Q1 | 产品定位一句话与首批核心画像（U1、U2、U4） | 采纳第 1.2、2.1 节建议 / 修改 | 对外文案、文档优先级 |
| Q2 | 阶段 1–4 的版本号映射（v0.2.0–v0.5.0）与 v1.0.0 条件 | 采纳第 4.2 节建议 / 另定 | 发布节奏 |
| Q3 | 阶段 0 是否在 M5/M6/M7 后发布预览版（`v0.1.0-alpha.N`） | 建议发布，便于早期反馈 | 用户反馈周期 |
| Q4 | v0.1.0 对存储格式与元数据的**升级兼容承诺**（阶段 1 能否原地升级 v0.1.0 数据） | 建议 v0.1.0 声明「不保证跨阶段原地升级」，阶段 1 设计时再定 | 早期用户信任、R8 |
| Q5 | 不在 Stream Load 支持子集内的 header：忽略还是报错 | 建议报错 | 迁移体验 vs 安全 |
| Q6 | ~~阶段 1 的 `UNIQUE KEY` 是独立模型还是映射到 Primary Key~~ | **已关闭（2026-11-13）**：映射到 Primary Key，不另做独立 Unique 模型，也不提供 Merge-on-Read Unique。完整结论见已决策 D7。总体方案将本问题写作 **Q13**，以避免与握手版本号 Q6 重号；本文保留 Q6 编号并关闭，引用时请同时注明「总体方案 Q13」 | 已决策 D7 |
| Q7 | ~~性能回归阈值以 MVP §8.1（15% / 5%）还是基准测试方案（10% 告警 / 15% 失败 / 几何平均 5%）为准~~ | **已关闭**：以 MVP v5 §10.1 与基准方案 D8 为准。单条查询变慢 10% 告警、15% 失败；热运行几何平均变慢 5% 失败 | v0.1.0 发布准入 |
| Q8 | 相对 Doris / StarRocks 的性能目标是否写入 PRD 作为发布准入 | 待性能基准工程师定稿后由项目经理确认 | 第 5 节 |
| Q9 | 兼容函数清单的仓库路径：MVP 写 `docs/compat/functions.md`，写作约定建议 `docs/reference/sql/functions.md` | 建议采用写作约定路径并修订 MVP | 文档结构 |
| Q10 | 未给阶段的能力：RBAC / 用户管理、审计日志、Broker Load、动态分区、`ALTER TABLE ADD PARTITION`、`INSERT OVERWRITE`、`LOAD DATA LOCAL INFILE`、ARRAY/MAP/STRUCT、LARGEINT/无符号整数、JSON 函数范围、Doris/SR 专有类型（HLL/BITMAP） | 逐项排入阶段或标「不计划」 | 第 3 节表格中的「待确认」项 |
| Q11 | ~~HSAP 是否可选及落地阶段~~ | **已关闭（2026-11-13）**：必须交付。正式排期为第 4.8 节：阶段 0 接口与报错（不能静默当 Duplicate）、阶段 1（存算分离）HSAP v1、阶段 2 HSAP v2 行列混存。原「阶段待定」「阶段 3 或更晚，可选」作废 | 已决策 D2 |
| Q12 | 内嵌 API（`Engine`）是否作为对外产品形态承诺稳定性 | 建议 v0.1.0 不承诺 | U3/U7 用户 |
| Q13 | 语义差异对照基准：sqllogictest 是否以 MySQL / Doris 实际结果为预期值 | 待测试负责人与项目经理确认 | R3 |
| Q14 | 发布说明的存放位置（GitHub Release、`docs/release-notes/`、站点「发布说明」） | 建议 `docs/release-notes/v0.1.0.md` + GitHub Release 同步 | 第 7 节 |

P2（表头指针在 MetaStore / redb）与 P3（Manifest/Snapshot 用 JSON）已在 MVP v5 §10.1 关闭。原 §10.2 P6（`CLIENT_DEPRECATE_EOF` / AuthSwitch 产品悬念）已于 2026-11-27 关闭，见 [M5 协议定案](../design/decisions/2026-11-27-m5-protocol.md)。仍沿用尚未关闭的待决策：P5（MySQL 9.x 能否仅靠 AuthSwitch 连上，必须实测、不得预写结论）、P7（MSRV）、P9（高频小写入）。Q-T13 与 issue #18 剩余项保持开放。

---

## 7. 用户文档与发布说明的交付要求

### 7.1 通用要求

- 目录、命名、front-matter、中英配对方式遵循写作约定（`foo.md` 中文源 + `foo.en.md` 英文）。
- 发布前用户文档 `product_version: unreleased`，正文标明「面向阶段 0，软件尚未发布」与适用里程碑；发布后按产品版本 v0.1.0 走站点版本机制。
- 术语以 glossary 为准：用户文档首次出现写「数据文件（Segment，v0 为 Parquet）」；不用 FE/BE/CN/Shard/Pipeline 指 Ferrolap 自身。
- SQL 关键字、HTTP 路径、配置键保持原文。
- 不在用户文档讨论 crate 名或未发布的内部 trait。
- 每篇用户文档的示例必须在对应里程碑的 CI 中可运行（建议：示例 SQL 纳入 sqllogictest，curl 示例纳入集成测试）。

### 7.2 v0.1.0 必交文档

| 文档（写作约定路径） | 内容要求 | 英文 | 完成时点（建议） | 优先级 |
| --- | --- | --- | --- | --- |
| `user-guide/quick-start.md` | 下载/构建、启动 `ferrolapd`、`mysql -h127.0.0.1 -P9030 -uroot` 连接、建表、导入、查询；不写 `COPY INTO` | 必须 | M6 初稿，M8 定稿 | P0 |
| `user-guide/connect.md` | `mysql` CLI、Connector/J（`sslMode=DISABLED`、`useServerPrepStmts`）、PyMySQL、Go 驱动、DBeaver；MySQL 9.x 注意事项（依 MVP 待决策 P5 结论） | 必须 | M5 / M7 | P0 |
| `user-guide/load-data.md` | INSERT、Stream Load（header 子集、label 幂等、响应字段、10GB 上限）、`FILES()`（白名单配置）；小文件与文件数上限说明 | 必须 | M6 | P0 |
| `user-guide/tables.md` | 明细模型、`DUPLICATE KEY` / `DISTRIBUTED BY` 默认规则、`PROPERTIES` | 必须 | M4 | P0 |
| `reference/sql/ddl.md`、`dml.md`、`types.md` | 第 3 节阶段 0 的全部支持与不支持项，含错误码 | 必须 | M7 | P0 |
| `reference/sql/functions.md` | 兼容函数清单（受控维护） | 必须 | M2 起持续 | P0 |
| `reference/api/http.md` | `/api/health`、`/metrics`、Stream Load | 必须 | M6 | P0 |
| `migration/from-doris-starrocks.md` | 兼容矩阵（第 3 节的用户版）、不支持项及替代方案、端口与客户端配置差异 | 必须 | M8 | P0 |
| `ops/deployment.md` | 单机部署、配置项与环境变量覆盖、数据目录、安全警告（无 TLS、默认只监听 127.0.0.1） | 不必（内部 runbook 先内后外；对外发布时待确认） | M8（MVP M8 交付「部署文档」） | P0 |
| `ops/monitoring.md`、`ops/troubleshooting.md` | 关键 metrics、GC、文件数上限、常见报错 | 不必 | M8 | P1 |
| 兼容性与已知差异清单（可并入 migration 或 reference） | 语义差异（R3）、客户端已知问题 | 随所在文档 | M8 | P1 |

### 7.3 发布说明要求（v0.1.0 及以后每个版本）

发布说明（中文为源，配英文）至少包含：

1. **版本与定位**：对应阶段与里程碑（v0.1.0 = 阶段 0 / M0–M8；M9 是否包含）；「单机 MVP，不建议生产使用」的声明（建议，待确认）。
2. **新功能**：按第 3 节分层列出（协议/客户端、DDL、DML、查询与函数、类型、导入、表模型）。
3. **兼容矩阵**：客户端版本矩阵（含 MySQL 9.x 实测结论）、Stream Load header 子集。
4. **不支持与已知限制**：第 3.9 节清单；文件数上限；无 Compaction；无 TLS / RBAC。
5. **安全提示**：任一账户（含缺省的隐式 root）空密码只允许回环监听；对外监听前必须为所有账户配置密码。
6. **升级与兼容承诺**：存储格式版本（数据文件 v0 = Parquet）、元数据格式；跨版本升级是否支持（依 Q4 决定）。
7. **基准结果**（如发布）：标注「基于 TPC-H 的派生测试，非官方、未经审计、不可与 TPC 公布的结果比较」；ClickBench 只发布结果、注明运行时获取的上游提交；注明机型与环境；不得在仓库中附带 ClickBench 查询或数据。
8. **依赖与许可证**：Apache-2.0；第三方依赖许可证由 `cargo deny` 检查；移植代码保留 NOTICE。
9. **已知问题与路线图预告**：下一阶段主要能力（以「计划」措辞，不作承诺）。

---

## 8. 参考

- 对比文档：[olap-architecture-comparison.md](../architecture/olap-architecture-comparison.md)（`main` @ `4a2d2bb`）——已定决策、项目经理补充决定、§1–§15、分阶段路线图、关键风险。
- MVP：[phase1-standalone-mvp.md](../design/phase1-standalone-mvp.md)（草案 v5）——§2 目标与非目标、§6 MySQL 协议、§7 对外接口、§8 测试、§9 里程碑、§10 决策。
- 术语表：[glossary.md](../glossary.md)（提案）。
- 写作约定：[doc-conventions.md](../contributing/doc-conventions.md)。
- 基准测试方案：[benchmarks.md](../test/benchmarks.md)（v4.1）：仅用于第 5 节说明，其数值未被本文采纳为指标。
