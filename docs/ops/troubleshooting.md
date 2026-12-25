---
title: 排障
lang: zh
status: draft
owner: 运维与发布工程师
module: ops
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-26
---

# 排障

> 本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。适用于里程碑 M8 及之后已合入 `main` 的相关能力，只描述当前代码与本地 `ferrolapd` 实测中确实出现的现象。本文不表示 M8 通过，也不表示软件已发布。

本文按场景列出常见失败：启动失败、连接与鉴权、写入与导入、查询错误码，以及与 Segment（数据文件）文件数上限相关的报错。每条给出客户端或标准错误里能看到的信息，以及处理建议。部署与安全约束见[单机部署](./deployment.md)；指标见[监控](./monitoring.md)；HTTP 细节见 [HTTP API 参考](../reference/api/http.md)。

说明：

- MySQL 协议错误以 **errno** 与消息为准（PyMySQL 等客户端通常把二者放在异常参数里）。
- Stream Load 多数业务失败时 HTTP 仍为 **200**，结果在 JSON 的 `Status` / `Message`；鉴权失败为 **401**。
- 启动失败写到标准错误，进程退出码为 **1**，前缀一般为 `ferrolapd: <kind>: <message>`。

## 1. 启动失败

下列情形在加载配置或占用数据目录阶段就会失败。多数情况下还不会监听端口；数据目录 `LOCK` 冲突是例外，见表中对应行。

| 现象（标准错误，实测） | 常见原因 | 处理 |
| --- | --- | --- |
| `ferrolapd: invalid argument: listen_host "localhost" is not an IP address; names such as "localhost" are not resolved` | `server.listen_host` 写成了主机名 | 改成 IP 字面量，例如 `127.0.0.1` 或 `::1`。主机名不会被解析。 |
| `ferrolapd: access denied: refusing to start: user "root" has an empty password and listen_host 0.0.0.0 is not loopback` | 任一账户（含隐式 `root`）`password_sha1` 为空，且监听地址不是回环 | 保持回环监听，或为**所有**账户设置非空密码后再改 `listen_host`。此路径**不会**创建数据目录。 |
| `ferrolapd: conflict: acquire (held by another process) <data_dir>/LOCK: operation would block`（标准输出会先出现 `http listening 127.0.0.1:<port>`，随后进程以退出码 1 结束） | 同一 `storage.data_dir` 上已有进程持有 `LOCK` | 确认不要对同一数据目录启动第二个 `ferrolapd`；若确认没有存活进程，再检查是否有异常残留占用（正常退出或进程被杀死后锁应释放）。 |
| `ferrolapd: invalid argument: parse config: ...` | TOML 语法错误，或枚举值非法（例如 `storage.backend = "tape"`） | 对照示例 `conf/ferrolap.toml` 修正。`backend` 仅接受 `local` / `memory` / `s3`。 |
| `ferrolapd: unsupported: refusing to start: [postgres] enabled=true is not implemented in phase 0` | 配置了 `postgres.enabled = true` | 阶段 0 不支持，删除该项或设为 `false`。 |
| `ferrolapd: invalid argument: invalid duration "soon": expected an integer followed by s, m, h, or d` | `storage.snapshot_retention`、`storage.orphan_grace_period`、`storage.gc_clock_skew_margin` 等时长写法非法（此例为 `snapshot_retention = "soon"`） | 时长写成整数加 `s` / `m` / `h` / `d`，例如 `24h`。 |
| `ferrolapd: invalid argument: refusing to start: storage.orphan_grace_period (2100s) must be greater than max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin (2100s)` | `storage.orphan_grace_period` 不满足约束（此例为 `35m`，其余取默认值；括号内秒数随相关配置而变） | 把 `orphan_grace_period` 调到严格大于 `max(txn_timeout, http.stream_load_max_timeout)` 加 `gc_clock_skew_margin`。 |
| `ferrolapd: internal: read <path>: No such file or directory (os error 2)` | `--config` 指向的文件不存在 | 检查路径；`ferrolapd` 必须带 `--config` 才会作为服务启动。 |

其它启动相关提示（不一定是失败）：

- 省略 `storage.backend` 时，标准错误可能出现：`WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失`。
- 空密码 + 非回环的拒绝发生在占用数据目录之前；`LOCK` 冲突发生在已能通过校验、准备打开该 `data_dir` 时。

## 2. 连接与鉴权

### 2.1 MySQL 协议

默认 `mysql.port = 9030`，账户与 `[[auth.users]]` 一致。阶段 0 无 TLS；客户端需关闭 TLS（例如 `mysql` 的 `--ssl-mode=DISABLED`，或 PyMySQL `ssl_disabled=True`）。

| 实测 errno | 消息 | 原因 | 处理 |
| --- | --- | --- | --- |
| **1045** | `Access denied for user 'root' (using password: YES)` | 密码错误 | 核对 `password_sha1`；示例配置里 `root` 为空密码，应使用空口令连接。 |
| **1045** | `Access denied for user 'nobody' (using password: NO)` | 用户不存在且未提供口令 | 使用已配置账户名。 |

连接成功但未 `USE` 数据库时，访问需要当前库的对象会失败，见第 4 节。

### 2.2 HTTP（Stream Load 等）

`GET /api/health` 与 `GET /metrics` **不鉴权**。Stream Load、错误日志下载、手动 Compaction 使用 **HTTP Basic**，与 MySQL 共用账户。

| 实测 HTTP | 正文（`text/plain; charset=utf-8`） | 原因 | 处理 |
| --- | --- | --- | --- |
| **401** | `Access denied for user '' (using password: NO)` | 未带 `Authorization` | 使用 `-u user:password`（空密码示例：`-u root:`）。 |
| **401** | `Access denied for user 'root' (using password: YES)` | 用户名或口令错误 | 与 MySQL 侧同一套账户核对。 |

实测 401 响应**没有** `WWW-Authenticate` 头。

## 3. 写入与导入失败

### 3.1 SQL `INSERT` / DDL 写入

| 实测 errno | 消息（摘要） | 原因 | 处理 |
| --- | --- | --- | --- |
| **1146** | `table '<db>.<table>' not found` | 表不存在 | 先建表或检查库名。 |
| **1049** | `no database selected` | 未选择当前库就访问相对表名 | 先 `USE <db>`，或使用 `db.table` 限定名（若语句支持）。 |
| **1235** | `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` | 对明细（Duplicate）行存表（`orientation=row`）执行 `INSERT` | 明细行存表不能写入。改用明细列存表，或主键 / 唯一键行存表。 |
| **1235** | `column orientation with primary key / unique key table writes is not implemented` | 对列存（`orientation=column`）主键 / 唯一键表执行 `INSERT` | 列存主键 / 唯一键表不能写入。改用默认行存方向的主键 / 唯一键表。 |
| **1235** | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` | 对 `orientation=hybrid` 的表执行 `INSERT` | 行列混存为规划中。 |
| **1062** | `Duplicate entry for key` | 向主键 / 唯一键行存表 `INSERT` 已存在的键；同一语句内出现重复键时消息为 `Duplicate entry for key within the same statement` | 核对键值；需要按主键整行覆盖时用 `REPLACE INTO ... VALUES`，但受 3.4 所述列类型限制。见 3.4。 |
| **1050** | `table '<name>' already exists` | 重复建表 | 换表名或先 `DROP`。 |
| **1007** | `database '<name>' already exists` | 重复建库 | 换库名或先处理已有库。 |

### 3.2 Stream Load（`PUT /api/{db}/{table}/_stream_load`）

业务失败时 HTTP 多为 **200**，看 JSON：

| 实测 `Status` | `Message`（摘要） | 原因 | 处理 |
| --- | --- | --- | --- |
| `Fail` | `table '<db>.<table>' not found` | 表不存在 | 先建明细列存表。 |
| `Fail` | `database '<db>' not found` | 库不存在 | 先 `CREATE DATABASE`。 |
| `Fail` | `format=parquet is not supported` | `format` 不受支持 | 使用省略或 `csv`，或 `json`（见用户指南）。 |
| `Fail` | `stream load header 'merge_type' is not supported` | 语义性不支持头 | 去掉 `merge_type` 等阶段 0 不支持的头。 |
| `Fail` | `two_phase_commit is not supported in this version` | 请求了两阶段提交 | 不要传 `two_phase_commit: true`。 |
| `Fail` | `request body exceeds the stream load byte limit (10737418240)` | 声明的体超过 `http.stream_load_max_bytes`（默认 10GiB） | 减小请求或提高配置上限（仍受实现约束）。 |
| `Fail` | `phase 0 has not implemented primary key / unique key table writes; ...` | 目标表是明细（Duplicate）行存表 | 换明细列存表，或主键 / 唯一键行存表。 |
| `Fail` | `column orientation with primary key / unique key table writes is not implemented` | 目标表是列存主键 / 唯一键表 | 换默认行存方向的主键 / 唯一键表。 |
| `Fail` | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` | 目标表是 `orientation=hybrid` | 行列混存为规划中。 |
| `Fail` | `table file limit reached: <n> files >= max_files_per_table <limit>; enable Compaction or load in larger batches` | 目标表已达文件数上限，见 5.1 | 先做 Compaction 或改用更大批量。 |
| `Label Already Exists` | `label '<label>' already used by txn ...` | 同一库内 label 幂等命中 | 换新 `label`，或确认已有导入结果是否可接受（响应可带 `ExistingJobStatus`）。 |

成功时 `Status` 为 `Success`，`Message` 多为 `OK`。

主键 / 唯一键行存表的 Stream Load 写入在 main 上已合入，尚未发布（#222）。这类表按只插入方式写入：与已有键或同一导入内的重复键冲突时整个导入失败，不做覆盖写。本机实测：向主键行存表 Stream Load 成功；重复导入已有键时失败。失败时响应的 HTTP 状态码为 200，`Status` 为 `Fail`，`Message` 为 `Duplicate entry for key`。`columns` 表达式映射与 `where` 行过滤在 main 上已合入，尚未发布（#254）。

### 3.3 `FILES()`

| 实测 errno | 消息 | 原因 | 处理 |
| --- | --- | --- | --- |
| **1235** | `FILES() is disabled because storage.files_allowed_dirs is empty` | 白名单为空（示例配置默认 `[]`） | 在配置中设置可读目录列表后重启。 |
| **1210** | `FILES() arguments must be name = string` / `FILES() requires path and format` | 参数形式不符合要求 | 使用具名参数，例如 `FILES(path='...', format='csv')`。 |

`FILES()` 支持 `csv`、`parquet`、`json` 与 `ndjson`。JSON / NDJSON 在 main 上已合入，尚未发布（#233）；CSV 的 `skip_header`、`enclose`、`escape` 选项在 main 上已合入，尚未发布（#246）。本机实测：`format='json'` 与 `format='ndjson'` 可以读取白名单目录内的文件。`enclose` 与 `column_separator` 相同时失败，返回 1210 / HY000，消息为 `FILES() enclose must differ from column_separator`。

### 3.4 `UPDATE` / `DELETE` / `REPLACE INTO`

按主键的 `UPDATE` / `DELETE`，以及 `REPLACE INTO ... VALUES`，只作用于主键 / 唯一键行存表，在 main 上已合入，尚未发布（#198、#200、#248）。本机实测：对主键行存表执行 `UPDATE`、`DELETE`、`REPLACE INTO` 成功。

| 实测 errno | 消息（摘要） | 原因 | 处理 |
| --- | --- | --- | --- |
| **1235** | `UPDATE/DELETE/REPLACE by primary key requires orientation=row` | 对明细列存表、列存主键 / 唯一键表或 `orientation=hybrid` 表执行 `UPDATE` / `DELETE` / `REPLACE INTO` | 这些语句只支持 `orientation=row` 的主键 / 唯一键表。 |
| **1235** | `UPDATE by primary key currently supports a single equality key` | `UPDATE` 的 `WHERE` 用 `IN`，且去重、去掉 NULL 后多于一个键 | `UPDATE` 改用单个完整主键的等值条件。 |
| **1235** | `UPDATE/DELETE requires a complete primary-key equality or IN predicate` | 主键条件不完整，或复合主键使用 `IN` | 写出每个主键列与字面量的等值比较，用 `AND` 连接；`IN` 只用于单列主键的 `DELETE`。 |
| **1210** | `REPLACE INTO unsupported column type ...` | `REPLACE INTO` 的表中有不支持的列类型 | 见下面的列类型限制。 |
| **1210** | `literal type mismatch for UPDATE/DELETE key or SET value` | `UPDATE` 涉及的列或 `DELETE` 的主键列是不支持的列类型 | 见下面的列类型限制。 |
| **1210** | `REPLACE INTO VALUES supports literals only` | `REPLACE INTO` 的值不是整数、字符串、布尔值或 NULL，例如小数字面量 `1.5` | 只写支持的字面量。 |
| **1235** | `UPDATE SET currently supports literals only` | `UPDATE` 的 `SET` 写入小数字面量，例如 `1.5` | 只写整数、字符串、布尔值或 NULL。 |
| **1235** | `UPDATE is unsupported in M2 (UPDATE requires a WHERE primary-key predicate)` / `DELETE is unsupported in M2 (DELETE requires a WHERE primary-key predicate)` | `UPDATE` / `DELETE` 没有 `WHERE` 主键条件 | `UPDATE` 加上单个完整主键的等值条件；`DELETE` 加上完整主键的等值条件，单列主键时也可以用 `IN`。复合主键用 `IN`，或 `UPDATE` 用多个键，都返回 1235 / 42000。 |

列类型限制（实测见 [#268](https://github.com/ferrolap/ferrolap/issues/268)）：`REPLACE INTO` 检查表的每一列，`UPDATE` 检查表的全部列，`DELETE` 只检查主键列。涉及的列必须是 `INT`、`BIGINT`、`CHAR`、`VARCHAR`、`STRING`、`JSON` 或 `BOOLEAN`；是 `TINYINT`、`SMALLINT`、`FLOAT`、`DOUBLE`、`DECIMAL`、`DATE`、`DATETIME` 或 `VARBINARY` 时返回 1210 / HY000。`REPLACE INTO` 的这一限制与该列是否出现在列清单中、写入的值是否为 NULL 无关。例外：`UPDATE` 把非主键列写成 NULL 时不报这个错误，这一例外只适用于非主键列；主键条件为 `pk = NULL` 或 `IN (NULL)` 时，`UPDATE` / `DELETE` 不检查列类型，语句成功，影响 0 行。主键不存在时仍会检查列类型：例如 `UPDATE t_dec SET c = 9 WHERE id = 999` 返回 1210，而 `UPDATE t_dec SET c = NULL WHERE id = 999` 成功，影响 0 行。小数字面量：`REPLACE INTO` 写入小数字面量（如 `1.5`）返回 1210 / HY000，消息为 `REPLACE INTO VALUES supports literals only`；`UPDATE` 的 `SET` 写入小数字面量返回 1235 / 42000，消息为 `UPDATE SET currently supports literals only`。本机实测与 #268 的实测一致：含 `DECIMAL` 列的主键表上，`REPLACE INTO ... VALUES (1, NULL)` 返回 1210，`UPDATE ... SET c = 2 WHERE id = 1` 返回 1210，`UPDATE ... SET c = NULL WHERE id = 1` 成功，`DELETE` 成功；主键为 `TINYINT` 的表上 `DELETE` 返回 1210；主键为 `DATE` 的表上 `DELETE` 返回 1210。

部分列 `UPDATE` 仍不支持：`SET` 未列全非主键列时失败，本机实测消息为 `UPDATE must assign column 'b'; phase 1 literal SET only covers assigned columns and primary key`。`REPLACE INTO ... SELECT` 不支持，本机实测消息为 `REPLACE INTO ... SELECT is unsupported in this slice`。

## 4. 查询常见错误码

| 实测 errno | SQLSTATE（映射） | 消息（摘要） | 含义 / 处理 |
| --- | --- | --- | --- |
| **1064** | 42000 | `sql parser error: ...` | SQL 语法错误，检查语句。 |
| **1049** | 42000 | `database '<name>' not found` | 库不存在；`USE` 目标错误。 |
| **1049** | 42000 | `no database selected` | 未选择当前库（实现上部分路径使用与「库不存在」相同的 errno）。 |
| **1146** | 42S02 | `table '...' not found` | 表不存在。 |
| **1054** | 42S22 | `Schema error: No field named ...` | 列不存在；消息里可能列出合法字段。 |
| **1235** | 42000 | `PARTITION BY is unsupported in M2 (phase 1)` | 分区语法未支持；去掉 `PARTITION BY` 或等待后续阶段。 |
| **1235** | 42000 | `column orientation with primary key / unique key tables is not implemented` | 查询列存主键 / 唯一键表。列存主键 / 唯一键表仍不能读写。 |
| **1235** | 42000 | `this table model is not implemented for queries` | 查询明细（Duplicate）行存表。 |
| **1235** | 42000 | `orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly` | 访问 `orientation=hybrid` 表。行列混存为规划中。 |
| **1210** | HY000 | `PRIMARY KEY column '...' of type ... must be NOT NULL` | 主键列未声明 `NOT NULL` 等参数错误（建表参数仍会校验）。 |
| **3024** | HY000 | `query execution timed out` | 语句执行超过 `query.query_timeout`（默认 300s）。文本协议与服务端预处理下的 `SELECT`、`INSERT ... SELECT` 均返回此码。调大 `query.query_timeout` 或缩小查询。 |
| **1045** | 28000 | Access denied ... | 见第 2 节。 |
| **1050** / **1007** | 见上 | 对象已存在 | 见第 3 节。 |

主键 / 唯一键行存表的查询在 main 上已合入，尚未发布（#198、#200）。本机实测：主键行存表与唯一键行存表可以 `SELECT`。

阶段 0 还会用到以下 MySQL errno（供对照，不必在每次故障里都遇到）：参数错误 1210；列名歧义 1052；资源耗尽、冲突与内部错误 **1105**；语句已取消 1317；未知连接 1094。语句超时为 3024，见上表。以客户端实际收到的 errno 与消息为准。

未选择数据库在普通 SQL 上返回 1049 / 42000；1046 / 3D000 只出现在旧的字段列表命令（COM_FIELD_LIST）上。

## 5. GC 与文件数上限

### 5.1 文件数上限（与 Segment 相关）

单表当前 Snapshot 中可见 Segment 数默认上限为 **10_000**。超过后写入失败，错误种类为资源耗尽；经 MySQL 协议映射为 errno **1105**（`HY000`）。

客户端消息形态。同一张表连续 10000 次单行 `INSERT` 之后，再写入返回 1105，消息与下面「打开写入时」一条一致：

- 打开写入时：`table file limit reached: <n> files >= max_files_per_table <limit>; enable Compaction or load in larger batches`
- 写入过程中（与并发写入竞争时才可能出现）：`table file limit exceeded: <n> files > max_files_per_table <limit>; enable Compaction or load in larger batches`

Stream Load 撞上文件数上限时，HTTP 状态码为 200，`Status` 为 `Fail`，`Message` 与 SQL 相同。

处理：

1. 减少单行 / 小批量高频写入，改用更大批量或 Stream Load。
2. 手动或开启后台数据 Compaction（见[数据 Compaction](../user-guide/compaction.md)）。
3. 用 `GET /metrics` 的 `ferrolap_table_files{table_id}` 观察是否接近上限（见[监控](./monitoring.md)）。

示例配置里 `max_files_per_table` **尚未对用户配置开放**；不能指望改 TOML 调高上限。

### 5.2 GC

暂存 GC 与按表 GC 在后台运行，正常完成时**不会**向 MySQL / Stream Load 客户端返回错误。运维侧通过 `/metrics` 中的 `ferrolap_staging_gc_*` 与 `ferrolap_gc_*` 观察扫描、删除失败与上次成功时间。若 `ferrolap_gc_delete_failures_total` 持续增加，检查对象存储 / 本地数据目录权限与磁盘，而不是在 SQL 客户端里等一条「GC 失败」错误包。

与 GC 相关的启动校验失败（例如保留期 / 宽限期配置不合法）会在启动阶段以 `ferrolapd: ...` 形式出现；请对照配置项 `storage.snapshot_retention`、`storage.orphan_grace_period`、`storage.gc_clock_skew_margin`。

## 6. 相关文档

- [单机部署](./deployment.md)
- [监控](./monitoring.md)
- [HTTP API 参考](../reference/api/http.md)
- [用 Stream Load 导入数据](../user-guide/stream-load.md)
- [数据 Compaction](../user-guide/compaction.md)
- [连接与客户端](../user-guide/connect.md)
