---
title: 阶段 3 PostgreSQL 协议设计
lang: zh
status: draft
owner: 架构师
module: protocol
doc_version: "1"
product_version: unreleased
milestone: phase-3
last_updated: 2026-12-04
---

# 阶段 3 PostgreSQL 协议设计

> **状态**：草案
> **日期**：2026-12-04
> **作者**：Wayne Zhang <zhangweiwhim@gmail.com>
> **基线**：main `6b9d84e`（PR #125）
> **上游**：[架构决策](../architecture/architecture-decisions.md) 决策 1 与第 14 节、路线图阶段 3；[总体方案](phase1-standalone-mvp.md) Q1、§3.4、§6.5、§6.8、§7.3；[PRD](../prd/prd.md) D1、U6、§3.2、§4.6 R3-05；[M5 协议定案](decisions/2026-11-27-m5-protocol.md)；[查询引擎](query-engine.md) §3.1–§3.3。

本文规定：在已经可插拔的协议层上，增加 PostgreSQL 线协议前端时必须遵守的合同。协议层从第一天就是可插拔的；MySQL 前端继续保留，本文件不改写已裁定的 MySQL 行为，只增加 PostgreSQL 这一路。查询引擎、catalog 与存储不依赖具体线协议；结果仍以 Arrow `RecordBatch` 流交付，由各协议自行编码。

本文是 PRD R3-05 一旦交付时的规格。R3-05 的产品优先级与排期不变，见第 1 节。阶段 1 的 catalog 两阶段提交（issue #110）不在本文范围。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**： 阶段 3 能力，尚未开始：`main` 上尚无 `ferrolap-protocol-pg` crate。协议路线“先 MySQL，后加 PostgreSQL”为既有决策（架构决策 决策 1）。

## 目录

1. [范围、优先级与非目标](#1-范围优先级与非目标)
2. [协议层关系](#2-协议层关系)
3. [配置键](#3-配置键)
4. [启动、认证、TLS](#4-启动认证tls)
5. [启动参数、编码、会话方言与标识符](#5-启动参数编码会话方言与标识符)
6. [简单查询与扩展查询](#6-简单查询与扩展查询)
7. [类型 OID 与文本编码](#7-类型-oid-与文本编码)
8. [ErrorKind 到 SQLSTATE](#8-errorkind-到-sqlstate)
9. [取消、PID、函数与 pg_stat_activity](#9-取消pid函数与-pg_stat_activity)
10. [事务状态与 ReadyForQuery](#10-事务状态与-readyforquery)
11. [最小 pg_catalog 与数据库、schema 映射](#11-最小-pg_catalog-与数据库schema-映射)
12. [明确不做的能力](#12-明确不做的能力)
13. [客户端矩阵与验收](#13-客户端矩阵与验收)
14. [将进入独立 PostgreSQL 兼容清单的要点](#14-将进入独立-postgresql-兼容清单的要点)
15. [对既有文档的交叉引用](#15-对既有文档的交叉引用)
16. [实现开工时再核实的项](#16-实现开工时再核实的项)

## 1. 范围、优先级与非目标

本文覆盖 PostgreSQL 线协议前端的监听、启动与认证、消息处理、结果与错误编码、取消、会话方言，以及为让客户端矩阵能够通过而必须提供的最小目录视图。SQL 引擎的语义、存储与导入不在本文展开，只规定协议与引擎的边界。

R3-05 的产品地位不变：优先级是 P1，时间为「阶段 3 前后、视需求」，不列入阶段 3 的 P0 摘要，也不必与 R3-01（默认对象存储后端）或 R3-02（缓存与文件分配）同一发布。阶段 3 的验收口径仍是：PostgreSQL 协议若交付，则第 13 节的客户端矩阵必须通过。

在本设计落地、并且 `postgres.enabled` 可以安全地打开之前，阶段 0 保持现状：配置 `postgres.enabled=true` 时整个进程拒绝启动，错误为 `Unsupported`（MySQL 路径仍映射 1235 / 42000）。不得提前打开一个半成品监听。

非目标见第 12 节。本文不引入多语句事务，也不把 issue #110 提前进来。

## 2. 协议层关系

新增 crate `ferrolap-protocol-pg`，实现 `ProtocolFrontend`，对核心只调用 `QueryBackend`。该 crate 不得依赖 `opensrv-mysql`，也不得依赖 DataFusion。类型 OID 映射与 SQLSTATE 映射都放在这个 crate 里，与 `ferrolap-protocol-mysql` 的 MySQL 类型码和 `errors.rs` 相互独立。

会话由 PostgreSQL 前端打开时，必须使用 `SqlDialectKind::Postgres` 与 `IdentifierPolicyKind::Postgres`。`Engine` 目前拒绝非 MySQL 的方言和标识符策略；实现本前端时要打开这条路径，不得再把 PostgreSQL 会话判为 `Unsupported`。

`[mysql]` 与 `[postgres]` 可以同时 `enabled=true`，也可以只开其中一种。两者共用 `server.listen_host`。两者都关闭时启动失败：进程至少要启用一种线协议。`assemble_frontends` 与 `Server::listen` 改为可以挂多个前端，不再假设只有一条 MySQL 监听。每个前端使用自己的端口和连接上限，接受循环独立，但连接编号见下文，必须共用一份分配器。

握手连接编号（MySQL 问候包中的连接 id，以及 PostgreSQL `BackendKeyData` 中的 pid）在整个进程内由同一分配器发放，处于同一编号空间：任一时刻，一个编号至多属于一条存活连接，无论它属于哪个协议。该分配器应从目前仅存在于 `ferrolap-protocol-mysql` 的实现上移到 `ferrolap-protocol`（或同等的、不为某一前端私有的位置），供两个前端调用。分配发生在握手或启动包完成之前；认证失败的连接占用号码，但不出现在进程列表或 `pg_stat_activity`。

M5 Q13 对 MySQL 的合同不变：MySQL 连接编号取自完整的非零 `u32` 范围，回绕时跳过仍存活的编号。PostgreSQL 的 pid 是协议里的有符号 32 位字段，因此 PostgreSQL 前端从同一编号空间的 `1..=i32::MAX` 子区间取号，同样不得为 0、回绕时跳过仍存活的编号（包括 MySQL 连接占用的编号）。该子区间内没有空闲编号时拒绝这条新连接；拒绝方式与第 3 节达到 `postgres.max_connections` 时相同，SQLSTATE 均为 `53300`。MySQL 的 `CONNECTION_ID()` 与 PostgreSQL 的 `pg_backend_pid()` 都返回本连接的这个编号。

由于编号跨协议唯一，一个编号只指向一条连接，跨协议寻址不需要协议前缀：MySQL 的 `KILL QUERY` / `KILL CONNECTION` 可以按编号指向 PostgreSQL 连接；`pg_cancel_backend` / `pg_terminate_backend` 可以指向编号不超过 `i32::MAX` 的 MySQL 连接。PostgreSQL 会话里没有 SQL `KILL`，见第 9 节。编号大于 `i32::MAX` 的 MySQL 连接无法用 PostgreSQL 的 pid 表示，因此只能从 MySQL 会话用 `KILL` 取消或终止；这是已知差异，写入兼容清单。

`QueryBackend` 的既有方法保持一次一条 SQL：`execute` 不改为一次返回多个 `QueryOutput`。多语句由协议层拆分，见第 6 节。点查必须走规划器，不得为点查或 HSAP 在 PostgreSQL 前端上另做捷径。查询路径上的结果仍是带 `ferrolap.logical_type` 元数据的 Arrow `RecordBatch` 流，由 `ferrolap-protocol-pg` 编码。

HTTP 管理面与导入接口仍按既有设计演进，不因本前端改变。不经协议暴露按内部 QueryId 终止的方式仍然保留给以后的 HTTP 或管理接口，本文不新增这条通路。

## 3. 配置键

本裁定授权下列 `[postgres]` 键。它们镜像已有的 `mysql.*`，不得再发明其它协议键。默认值如下。

| 键 | 默认 | 校验 |
| --- | --- | --- |
| `postgres.enabled` | `false`（已有） | 本前端落地前，`true` 仍使整个进程拒绝启动。落地后按第 2 节与其它前端组合生效。 |
| `postgres.port` | `5432` | 与 `mysql.port` 一样是该前端的 TCP 端口。 |
| `postgres.server_version` | `16.0-ferrolap` | 不得为空，不得含 NUL；校验与 `mysql.server_version` 相同。 |
| `postgres.max_connections` | `1024` | 必须大于 0。 |

两个前端的连接上限相互独立：MySQL 连接只计入 `mysql.max_connections`，PostgreSQL 连接只计入 `postgres.max_connections`。PostgreSQL 前端有两种连接准入失败：存活的 PostgreSQL 连接数已达到 `postgres.max_connections`，或第 2 节的 pid 子区间内没有空闲编号。两种情况都在收到启动包后、认证之前判定，顺序固定为：先占用 `postgres.max_connections` 的一个名额，名额已满时不再取号；占到名额后再取 pid，取号失败时归还刚占用的名额。认证失败或连接在任何阶段关闭时，都释放 pid 与名额。准入失败时由 PostgreSQL 前端发送 ErrorResponse（SQLSTATE `53300`，`too_many_connections`）拒绝这次新会话，然后关闭连接；不分配会话，不出现在 `pg_stat_activity`。`53000` 不用于连接准入，见第 8 节。M5 Q7 的口径原样沿用：1000 条空闲连接时，`ferrolapd` 的 RSS 低于 200 MB，不扣除基线；Q7 定案中的其余条件（release 构建、正式机型、「空闲」的定义）继续适用；本文不另定 PostgreSQL 门槛。两个前端同时启用时，这 1000 条空闲连接在两个前端之间如何配比、以及具体测法，待定，在实现开工时由测试提出并另行确认；确认之前不以单前端结果代替双前端结论。正式机型复测仍等待 issue #121，本文不把它改写成已经签收。

环境变量覆盖形式与现有配置系统一致，例如 `FERROLAP__POSTGRES__PORT`。

示例（落地后的形态；在实现合并之前，`enabled=true` 仍应拒绝启动）：

```toml
[postgres]
enabled = false
port = 5432
server_version = "16.0-ferrolap"
max_connections = 1024
```

消息与启动包大小不新增配置键。查询消息和启动包的上限与系统变量 `max_allowed_packet` 的默认值一致，为 64 MiB（67108864 字节）。

因明文口令而在非回环地址上打开 PostgreSQL 监听时，只打一条启动 WARN（见第 4 节）。这是日志，不是新配置键。

## 4. 启动、认证、TLS

版本政策与 MySQL 相同：`postgres.server_version` 是兼容版本串，不要拼接产品版本号。产品版本仍放在既有的 Ferrolap 变量（MySQL 路径是 `@@version_comment`），不绑在这条默认串上。

`server_version_num` 由该配置串开头的数字前缀导出：解析 `主版本[.次版本]`，次版本缺省为 0，`server_version_num = 主版本 * 10000 + 次版本`。默认值 `16.0-ferrolap` 得到 `160000`。无法解析出主版本时拒绝启动。这只描述兼容族编号，不是声称实现了 PostgreSQL 16 的全部 SQL。

SQL 函数 `version()` 返回 `PostgreSQL 16.0 (Ferrolap)` 这种可被客户端解析出主版本的形式，同样不拼接产品版本号。若用户修改了 `postgres.server_version` 的数字前缀，`version()` 中的 `16.0` 应与之一致。

启动成功后，ParameterStatus 至少发送：

| 名称 | 取值 |
| --- | --- |
| `server_version` | `postgres.server_version` 的配置值 |
| `server_encoding` | `UTF8` |
| `client_encoding` | `UTF8` |
| `DateStyle` | `ISO, MDY` |
| `integer_datetimes` | `on` |
| `standard_conforming_strings` | `on` |
| `application_name` | 启动参数中提供了则原样发送；未提供则发送空串 |
| `is_superuser` | `off`。权限模型落地前一律为 `off` |

认证用户表仍是 `[[auth.users]]`，两套协议共用，不新增口令字段。首交付只做 `AuthenticationCleartextPassword`。PostgreSQL 前端不读取用户表，只把启动参数中的用户名和客户端送来的明文放入已有的 `Credential.password`，并将 `plugin` 留空，然后调用 `QueryBackend::authenticate`。这一路径已经存在：`plugin` 为空时，Engine 按 `SHA1(SHA1(password))` 与 `password_sha1` 比较。未知用户仍做哑哈希比较，失败一律 `AccessDenied`，错误文案不得泄露该用户是否存在。协议层把该错误映射为 SQLSTATE `28000`，线上不带 MySQL errno。

不做 trust。不做 MD5，也不做 SCRAM-SHA-256：现有 `password_sha1` 推不出这些方法所需的秘密。SCRAM 留到可以存储独立秘密时再设计，届时再授权新的配置字段。兼容清单必须写明：客户端需要接受明文口令。

空密码且 `listen_host` 非回环时拒绝启动的规则沿用，并覆盖 PostgreSQL 监听。也就是说，只要进程会打开任何一个非回环监听，任一账户（含缺省的隐式 root）的空密码都不能通过启动检查。

当 `postgres.enabled` 为 true 且 `listen_host` 非回环时，启动打一条 WARN，说明本前端使用明文口令。这不构成拒绝启动的理由，只要没有空密码。

首交付不做 SSL。客户端在启动前发送 SSLRequest 时，服务端回单字节 `N`，然后继续未加密的启动流程。客户端需要使用 `sslmode=disable`。本文不新增证书类配置键。PostgreSQL 前端以后是否启用 TLS、以及是否与阶段 1 规划的 MySQL TLS 共用配置，另写裁定，本文不预先决定。

## 5. 启动参数、编码、会话方言与标识符

启动包识别下列参数：`user`（用于认证）、`database`、`application_name`、`client_encoding`。提供了 `database` 时，该数据库必须已经存在，否则启动失败，SQLSTATE 为 `3D000`。省略 `database` 时，当前库为空，不自动创建名为 `postgres` 的库；需要选库的客户端应在启动参数里显式给出库名。`open_session` 已有的 `initial_db` 继续沿用：有值就按它打开会话。`replication` 参数一律拒绝。其它未知启动参数忽略，并且不放入 ParameterStatus。`application_name` 写入 ParameterStatus 和 `pg_stat_activity`。

只支持 UTF8。`client_encoding` 的值为 `UTF8`、`utf8` 或 `UNICODE` 时接受，并在 ParameterStatus 中报告 `UTF8`。其它值使启动失败。不做转码。

PostgreSQL 前端打开的会话使用 `SqlDialectKind::Postgres` 和已经实现的 `PgPolicy`：未加引号的标识符转小写，双引号内保留原样；会话打开 DataFusion 的 `enable_ident_normalization`，不做 MySQL 会话那一套列名 AST 改写。

解析器不是「纯 PostgreSQL SQL」，而是 Ferrolap SQL 加上 PostgreSQL 的标识符与字面量规则，并保留现有的 OLAP DDL 解析钩子。MySQL 独有的书写形式（例如反引号标识符）在 PostgreSQL 会话中拒绝，并给出明确错误。

目录里的对象名按**创建该对象的会话策略规范化之后的形态**存储。查找时按**当前会话策略**规范化后再做大小写敏感的精确匹配。因此，跨协议使用未加引号的标识符可能对不上。这是已知差异，写入兼容清单。不要为了跨前端再做一层隐式折叠。

## 6. 简单查询与扩展查询

简单查询与 M5 Q4 相同：在协议层按语句拆开，对 `QueryBackend` 一次执行一条；按顺序写出每个结果。中途失败时，已经发给客户端的结果保留，随后发送错误，停止后续语句，最后发送 ReadyForQuery。核心继续保持「一次一条」。客户端在一条简单查询消息里发送多条语句时，适用本规则，不得静默只跑第一条。

扩展查询纳入首交付，不与 M7 的 `COM_STMT_*` 绑定期次，也不等待 M7。首交付支持 Parse、Describe、Bind、Execute、Sync、Close，支持具名与无名预备语句，以及隐式与具名 portal。Execute 的 max-rows 必须实现：行数达到上限时返回 `PortalSuspended`，客户端再次 Execute 可以继续取行。这是 JDBC 会用到的行为。

不做可滚动游标，不做 `WITH HOLD`。计划缓存和参数敏感性标记不是本阶段的前提。MySQL 的 `COM_STMT_*` 在 M7 之前仍返回 1047，这不阻碍本前端：PostgreSQL 扩展查询在首交付时，`QueryBackend` 的 `prepare` / `execute_prepared`（或等价接口）必须对 PostgreSQL 会话可用。必要的接口补全属于实现，不另做产品选型，也不得把这项工作排到 M7 之后。

客户端在 Bind 中指定格式，包括参数格式码与结果列格式码；Execute 只携带 portal 名与 max-rows，不涉及格式。Bind 中任一参数格式码或结果格式码为 1（二进制）时，该 Bind 失败，返回 `feature_not_supported`（SQLSTATE `0A000`），不创建该 portal，也不要默默改成文本格式。扩展查询中任何消息出错后，服务端丢弃此后收到的消息，直到收到 Sync，再发送 ReadyForQuery（状态为 `I`，见第 10 节）。首交付只做文本格式，见第 7 节。

## 7. 类型 OID 与文本编码

映射表放在 `ferrolap-protocol-pg`，与 MySQL 列类型码相互独立。总体方案 §6.5 末句已随本文改为指向本节，不再使用简称；这同时处理了 issue #107 中与协议相关的文档待办。

下表以 main `6b9d84e` 上 `ferrolap-types::LogicalType` 的完整枚举为准。引擎现有逻辑类型是：`Boolean`、`TinyInt`、`SmallInt`、`Int`、`BigInt`、`Float32`、`Float64`、`Decimal`、`Date`、`Datetime`、`Char`、`Varchar`、`String`、`Varbinary`、`Json`。没有 LARGEINT、无符号整数、Decimal256、ARRAY、MAP、STRUCT，也没有枚举、复合类型或 range；那些类型不出现在本表中。JSON 是引擎已有类型，使用 `json`（114）。数组、复合、range、枚举不在首交付范围。

| Ferrolap 逻辑类型 | PostgreSQL 类型名 | OID |
| --- | --- | --- |
| BOOLEAN | bool | 16 |
| TINYINT | int2 | 21 |
| SMALLINT | int2 | 21 |
| INT | int4 | 23 |
| BIGINT | int8 | 20 |
| FLOAT | float4 | 700 |
| DOUBLE | float8 | 701 |
| DECIMAL(p,s) / NUMERIC | numeric | 1700 |
| DATE | date | 1082 |
| DATETIME | timestamp（无时区） | 1114 |
| CHAR(n) | bpchar | 1042 |
| VARCHAR(n) | varchar | 1043 |
| STRING | text | 25 |
| VARBINARY | bytea | 17 |
| JSON | json | 114 |

TINYINT 在仓库中是已支持的有符号 8 位整数，但 PostgreSQL 没有对应的 1 字节整数 OID。首交付把它按 int2（21）做文本编码，并在兼容清单中写明：它与 SMALLINT 共用 OID，客户端看到的类型宽度不是 1 字节。这是按仓库实有类型对映射表做的补全，不引入新的 SQL 类型。

首交付只编码文本格式。RowDescription 中的格式码为 0。客户端在 Bind 中请求格式码 1（二进制）时，按第 6 节返回 `0A000`。文本内容遵循各 OID 的常规文本表示：布尔为 `t` / `f`；整数为十进制；浮点采用引擎已有的最短十进制表示；NUMERIC 按 scale 补零；DATE 为 `YYYY-MM-DD`；DATETIME 按无时区 timestamp 输出，微秒部分为 0 时不带小数，非 0 时带到微秒；CHAR / VARCHAR / STRING / JSON 为 UTF-8 文本；BYTEA 使用 PostgreSQL 十六进制转义形式。非法 DATE 年份仍按已裁定的规则使语句失败，由协议层映射为 `0A000`（见第 8 节的 `Unsupported`）。

`pg_type` 以及结果元数据中的 typmod，应与上表和列的声明精度、长度一致。实现时按冻结的客户端矩阵补齐 typmod 细节，不得为未支持的逻辑类型发明 OID。

## 8. ErrorKind 到 SQLSTATE

在 `ferrolap-protocol-pg` 中维护一张与 `ferrolap-protocol-mysql` 的 `map_error_kind` 平行的表。下表覆盖 main `6b9d84e` 上 `ferrolap_common::ErrorKind` 的全部变体，以及 `AlreadyExists` 的全部目标。PostgreSQL 线上只发送 SQLSTATE 与错误消息，不带 MySQL errno。

| ErrorKind | SQLSTATE | 说明 |
| --- | --- | --- |
| `Parse` | `42601` | SQL 语法错误。 |
| `InvalidArgument` | `22023` | 参数或配置值非法，不是语法错误。语法走 `Parse` / `42601`。 |
| `NoDatabaseSelected` | `3D000` | 会话尚未选择数据库。与库不存在共用这一 SQLSTATE，以消息区分。 |
| `DatabaseNotFound` | `3D000` | 无效的数据库名。启动参数中的未知 `database` 也使用它。 |
| `TableNotFound` | `42P01` | 表不存在。 |
| `ColumnNotFound` | `42703` | 列不存在。 |
| `AmbiguousColumn` | `42702` | 列引用歧义。 |
| `AlreadyExists(Database)` | `42P04` | 数据库已存在。 |
| `AlreadyExists(Table)` | `42P07` | 表已存在。 |
| `AlreadyExists(UniqueKey)` | `23505` | 主键或 Unique 键冲突，对应 MySQL 路径的 1062 / 23000 那一类。 |
| `AlreadyExists(Label)` | `42710` | 导入 label 已被占用。这不是键冲突，不得使用 `23505`。 |
| `AccessDenied` | `28000` | 认证或权限失败。未知用户与错误密码不可区分。 |
| `Unsupported` | `0A000` | 功能未实现，包括线协议 COPY、LISTEN/NOTIFY、二进制绑定格式、可滚动游标等。 |
| `Conflict` | `40001` | 并发提交冲突且重试用尽，或与进行中的操作不兼容。 |
| `ResourceExhausted` | `53000` | 资源上限，例如文件数、导入并发或内存合计超限。不用于连接准入：PostgreSQL 前端的两种连接准入失败一律以 `53300` 拒绝，见第 3 节。 |
| `Timeout` | `57014` | 查询、导入或事务超过截止时间。与 `Cancelled` 共用 SQLSTATE，以消息区分。 |
| `Cancelled` | `57014` | 语句被取消，包括 CancelRequest、`pg_cancel_backend` 以及断连取消。 |
| `UnknownThread` | `42704` | 协议连接编号不存在。`pg_cancel_backend` / `pg_terminate_backend` 对未知 pid 返回 `false`、不报错；本行只用于仍需把该错误送上线的路径。 |
| `Internal` | `XX000` | 内部错误，包括存储格式解码失败。 |

## 9. 取消、PID、函数与 pg_stat_activity

进程内共用第 2 节所述的连接编号分配器。PostgreSQL 在启动成功后发送 `BackendKeyData`：pid 就是该编号；secret 是每连接随机生成的取消键，不是 pid 本身。

CancelRequest 只作用于 PostgreSQL 连接：只有 PostgreSQL 连接持有 secret，pid 指向 MySQL 连接时按密钥不匹配处理。CancelRequest 走另开的连接，不经过启动认证。若 pid 与 secret 都匹配，行为等同 `KILL QUERY`：取消该连接当前正在执行的语句，连接保持打开，然后关闭这条取消连接。密钥不匹配时静默忽略，不得泄露该 pid 是否存在。空闲连接上的匹配取消视为成功，什么也不做。

提供以下 SQL 函数：

- `pg_backend_pid()` 返回本连接的 pid。
- `pg_cancel_backend(pid)` 等同 `KILL QUERY`：取消目标连接的当前语句，连接保留。未知 pid 返回 `false`，不报错。
- `pg_terminate_backend(pid)` 等同 `KILL CONNECTION`：取消当前语句并关闭目标连接。未知 pid 返回 `false`，不报错。
- `current_user`、`session_user`、`current_database()`、`current_schema()` 纳入首交付。

`pg_cancel_backend` / `pg_terminate_backend` 的参数类型为 integer（int4），返回 boolean；参数为 NULL 时返回 NULL。参数可以来自更宽的整数表达式，但实现必须按原值判断，不得截断、取模或回绕成 `u32`。取值不在 `1..=i32::MAX` 内（0、负数、超出 int4 的值）的，一律视为未知 pid，返回 `false`，不报错，也不会命中编号大于 `i32::MAX` 的 MySQL 连接。

PostgreSQL 会话不接受 SQL `KILL`（`KILL`、`KILL QUERY`、`KILL CONNECTION`、`KILL MUTATION`），返回 `feature_not_supported`（`0A000`），消息提示改用 `pg_cancel_backend` / `pg_terminate_backend`。这一拒绝按会话协议判定，必须发生在任何按连接编号取消或终止的副作用之前，并同时覆盖现有的两条路径：

- `QueryBackend::execute` 在方言解析之前的 `protocol_kill()` 快速识别路径；
- 解析之后进入 `Statement::Kill` 分支、按完整 `u32` 调用 `kill_connection` 的路径。

识别必须按单条语句、按词法进行，不得只比较原始文本的前几个字符：前导空白、注释，以及多语句拆分之后的每一条语句都要正确识别。覆盖范围是 PostgreSQL 会话的所有执行入口：简单查询（含多语句拆分后的每一条）、扩展查询的 Parse 及其后的 Bind / Execute，以及 `QueryBackend` 的 `execute`、`prepare`、`execute_prepared`（或等价接口）和其它执行方法；`prepare` 阶段就应拒绝，不得等到执行时。不得依赖 PostgreSQL 方言解析器碰巧报错来实现这一拒绝。

本文规定 PostgreSQL 会话拒绝 `KILL` 时返回 `0A000`，而不是语法错误 `42601`：这类语句属于第 8 节中对应 `0A000` 的 `Unsupported`，也与第 5 节「MySQL 独有书写形式明确报错」的口径一致。

权限模型落地之前，不检查调用者身份：MySQL 会话中任意已认证用户可以用 `KILL` 取消或终止任意连接（含 PostgreSQL 连接）；PostgreSQL 会话中任意已认证用户可以用 `pg_cancel_backend` / `pg_terminate_backend` 取消或终止任意 PostgreSQL 连接，以及编号不超过 `i32::MAX` 的 MySQL 连接。这与 M5 Q13 是同一缺口，权限落地时重新裁定。

客户端断连后，必须调用 `close_session`。执行过程中断开连接则取消已接纳、仍在执行的语句，对齐 M5 Q12。漏调 `close_session` 导致进程行泄漏，视为实现缺陷。

首交付提供最小的 `pg_stat_activity`，不是完整克隆。至少包含以下列：`pid`、`usename`、`datname`、`client_addr`、`client_port`、`state`、`query`、`query_start`、`application_name`。`state` 在语句执行中为 `active`，空闲为 `idle`。`query` 为完整 SQL 文本，对齐 `SHOW FULL PROCESSLIST`。视图包含另一协议（MySQL）的连接；编号大于 `i32::MAX` 的 MySQL 连接，其 `pid` 列为 NULL。嵌入式会话不列出，对齐 Q13。本协议没有 `SHOW PROCESSLIST` 这条命令；如果 SQL 引擎仍然能够解析 `SHOW PROCESSLIST`，不禁止，但其结果不得替代 `pg_stat_activity`。

## 10. 事务状态与 ReadyForQuery

引擎语义仍然是每条语句独立提交。`BEGIN` / `COMMIT` / `ROLLBACK` 的接受规则与现有相同：这些语句被接受，但互不影响提交，`ROLLBACK` 不撤销已经执行的语句。本文不引入多语句事务，也不提前 issue #110。

ReadyForQuery **一律发送事务状态块 `I`（Idle）**。不要在 `BEGIN` 之后改报 `T`。报 `T` 会让客户端以为随后可以 `ROLLBACK`，与实际语义不符。这是已知差异，必须写入兼容清单。

与系统变量的关系：`transaction_read_only` 仍在现有的 `SystemVariables` / `VarProvider` 模型之内，向闭集增加一项并给出类型即可，不需要新的 trait。真正的只读事务语义超出该模型，本文不做。MySQL 侧由既有路径补类型化变量（issue #120）；PostgreSQL 首交付不强制暴露这一 GUC。

## 11. 最小 pg_catalog 与数据库、schema 映射

一个 PostgreSQL database 对应一个 Ferrolap 数据库。库内的用户表位于 schema `public`。另有 `pg_catalog`。若客户端矩阵需要 PostgreSQL 形态的 `information_schema`，可以提供，但不得复用 M7 为 MySQL 准备的 `information_schema` 布局。首交付不支持用户自定义 schema。默认 `search_path` 为 `public, pg_catalog`。

会话只看到本协议形态的目录视图：PostgreSQL 会话看 `pg_catalog`（以及如需提供的 PostgreSQL 形态 `information_schema`），MySQL 会话看 MySQL 的 `information_schema`。

最小 `pg_catalog` 只覆盖首交付范围，目的是让第 13 节的客户端矩阵能够通过，不是完整克隆，本文也不承诺完整的 `pg_catalog`。起始关系如下：

- `pg_database`
- `pg_namespace`
- `pg_class`
- `pg_attribute`
- `pg_type`（与第 7 节 OID 表一致）
- `pg_roles`，或足以支撑 `current_user` 的同等物
- `pg_settings`，或足以支撑 `SHOW`
- 矩阵探测所必需的空壳或最小实现：`pg_proc`、`pg_index`、`pg_constraint`、`pg_description`、`pg_attrdef`

实现开工时，按当时冻结的客户端矩阵补列。未列出的关系可以不存在，也可以是空壳，并写入兼容清单。

## 12. 明确不做的能力

下列能力在首交付中不做，协议上返回 `0A000`（或在启动阶段直接失败，如另有规定）：

- SSL / TLS，以及证书类配置。SSLRequest 的应答是 `N`，见第 4 节。
- trust、MD5、SCRAM-SHA-256 认证。
- 线协议 COPY（CopyIn / CopyOut / CopyBoth）。阶段 2 的 SQL `COPY INTO` 是导入语法，不接到这条线上；以后若要接，另写裁定。
- `LISTEN` / `NOTIFY`。
- 扩展查询中的二进制参数或二进制结果格式（在 Bind 中拒绝）。
- 可滚动游标与 `WITH HOLD`。
- 用户自定义 schema。
- 完整的 `pg_catalog`。
- 多语句事务，以及 issue #110 的 catalog 两阶段提交。
- 真正的只读事务语义。
- 非 UTF8 的 `client_encoding` 与任何转码。
- 为 HSAP 或点查绕过规划器的专用路径。
- 按内部 QueryId 经本协议终止语句。

## 13. 客户端矩阵与验收

本草案只定客户端类别，不冻结补丁版本号。实现开工时把精确版本写入测试计划。类别如下：

- psql / libpq 16 与 17
- pgJDBC 42.7.x
- psycopg 3

矩阵通过是「若交付」时的验收条件。阶段 3 若决定交付本前端，未通过矩阵不得把 R3-05 标为完成。探测清单由测试在开工后起草，本文不创建该文件，也不编造补丁号。

## 14. 将进入独立 PostgreSQL 兼容清单的要点

交付时新增一份独立的 PostgreSQL 兼容清单（PRD R3-05 与架构决策风险 3 已经要求这样做），至少登记：

- 认证仅为明文口令，客户端需要接受 cleartext；没有 SCRAM 或 MD5。
- 没有 SSL，客户端需要 `sslmode=disable`。
- 非回环监听上启用本前端时，启动会打明文口令 WARN。
- 解析器是 Ferrolap SQL 加上 PostgreSQL 标识符与字面量规则，不是完整的 PostgreSQL SQL。MySQL 独有书写形式在本会话中报错。
- 跨前端使用未加引号的标识符可能对不上，因为对象名按创建时的会话策略存储，查找按当前会话策略精确匹配。
- 省略启动参数 `database` 时不会自动创建或选择名为 `postgres` 的库。
- 每条语句独立提交；ReadyForQuery 始终为 `I`；`BEGIN` 之后也不能 `ROLLBACK` 已执行的语句。
- TINYINT 与 SMALLINT 共用 int2 OID。
- 浮点文本采用引擎已有的最短十进制表示。
- 首交付只有文本格式；在 Bind 中请求二进制参数或结果格式得到 `0A000`。
- 编号大于 `i32::MAX` 的 MySQL 连接在 `pg_stat_activity` 中 `pid` 为 NULL，不能用 `pg_cancel_backend` / `pg_terminate_backend` 处理，只能从 MySQL 会话用 `KILL`。
- PostgreSQL 会话不接受 SQL `KILL`，返回 `0A000`；请改用 `pg_cancel_backend` / `pg_terminate_backend`。
- 连接数达到 `postgres.max_connections` 或 pid 编号耗尽时，新会话以 `53300` 被拒绝。
- 没有线协议 COPY，没有 `LISTEN` / `NOTIFY`。
- `pg_catalog` 只是矩阵所需的最小集合；未列出的关系可能不存在或为空壳。
- 权限模型落地前，任意已认证用户可以查看任意连接，并可用 `pg_cancel_backend` / `pg_terminate_backend` 取消或终止这两个函数能够寻址的任意连接。
- `is_superuser` 始终为 `off`。
- `version()` 与 `server_version` 使用兼容族名称，不表示完整的 PostgreSQL 16 SQL。
- PostgreSQL 首交付不强制暴露 `transaction_read_only` 这一 GUC。

## 15. 对既有文档的交叉引用

实现本设计的文档 PR 应做交叉引用，不必在那些文档里重写本规格：

- [总体方案](phase1-standalone-mvp.md) Q1、§3.1 预留 crate、§3.4 协议抽象、§6.8 `PgPolicy`、§7.3 配置样例：补上第 3 节的键，并说明落地前 `enabled=true` 仍拒绝启动。
- 总体方案 §6.5 末句已随本文改为：类型码映射放在 `protocol-mysql` 中；PostgreSQL 前端的 OID 映射见[阶段 3 PostgreSQL 协议设计](phase3-postgresql-protocol.md)第 7 节。这是 issue #107 在协议文档上的收口，不扩大该议题里其它测试与注释待办。
- [PRD](../prd/prd.md) D1、§3.2、§4.6 R3-05、§5.3：指向本文，不改变 P1 与「视需求」的优先级表述。
- [架构决策](../architecture/architecture-decisions.md) 第 14 节与路线图阶段 3：指向本文。
- [查询引擎](query-engine.md) §3.1–§3.3：已经写明 PostgreSQL 会话换标识符策略并打开规范化；实现时与本文第 5 节对齐。
- [测试计划](../test/test-plan.md)：开工时写入第 13 节的客户端类别与随后冻结的补丁版本；阶段 0 对 `postgres.enabled=true` 的拒绝启动用例，在本前端落地后改为按第 2、3、4 节验收。
- [兼容性差异清单](../reference/compatibility-differences.md)：新增独立的 PostgreSQL 一节，收入第 14 节的要点。
- [连接指南](../user-guide/connect.md)：交付时补充 PostgreSQL 连接方式，包括端口、`sslmode=disable` 与明文口令。
- 预留但尚未创建的 `docs/design/protocol.md` 若在此后编写，应链接到本文，不要把阶段 3 的合同再抄写一遍。

## 16. 实现开工时再核实的项

下列事项在开工时核实或补写，不得在本文里伪装成已经冻结。

- 预留的 `pgwire =0.42.2` 是实现的默认起点，不是永远不可更改的 pin。开工时再核实该版本是否仍适用，以及许可证是否与 Apache-2.0 兼容。核实之后，把 `scripts/check-deps.sh` 中的 `pgwire` 从整库禁止改为「只允许出现在 `ferrolap-protocol-pg`」。若该库不足以覆盖取消、扩展查询或其它首交付行为，实现变更可以提议更新 pin，或改用直接实现，但必须经过许可证检查。
- 客户端矩阵的精确补丁版本写入测试计划，本文只定类别。
- `pg_catalog` 各关系的列集合，按当时冻结的矩阵补齐；未写入第 11 节的关系保持「不存在或空壳」。
- typmod、`pg_type` 行的完整字段，以及 RowDescription 中长度与 typmod 的填法，按矩阵探测补齐，不得突破第 7 节的类型范围。
- issue #121 的正式机型 RSS 复测仍待批准，不以本机非正式数字代替签收。
- `Engine` 打开 PostgreSQL 方言与 `PgPolicy` 的路径、连接编号分配器上移、以及 `assemble_frontends` / `Server::listen` 改为多前端，属于实现落地，不改变本文已经裁定的行为。
- PostgreSQL 前端以后是否启用 TLS、以及是否与阶段 1 规划的 MySQL TLS 共用配置，另写裁定。
- SCRAM 所需的独立秘密与配置字段，另写裁定。
