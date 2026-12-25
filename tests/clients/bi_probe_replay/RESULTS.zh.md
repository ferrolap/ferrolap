# M7 PQ-M7-01：经 Connector/J 的 DBeaver / BI 探测语句回放记录

> 本地回放，未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`，未注册 `DphypJoinReorder`。
>
> **本记录是经 Connector/J 8.4.0 和 9.7.0 的 BI 探测语句回放，不是 DBeaver 本身。** 本轮没有下载、安装或启动 DBeaver，没有做 GUI 冒烟，**不把 DBeaver 记为通过**。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `efb4af71680aa3ecfcbfc81cac0fe6f21c7aef2e`（`m7-jdbc-prepared-probe`） |
| 回放分支 | `m7-bi-probe-replay` |
| 工作树 | `/workspace/ferrolap-m7-bi-probe-replay` |
| `ferrolapd` 二进制 | 复用 `/opt/ferrolap/tmp/ferrolap-m7-go-prepared-probe-target/debug/ferrolapd`，sha256 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3`，与给定值一致；基线 `efb4af7` 相对 `17294a3` 只新增 `tests/clients/` 下的探测程序和记录，没有生产代码差异。本轮未重新构建 |
| 服务端监听 | `127.0.0.1:19041`（HTTP 关闭）；回放结束后已停止本次启动的 `ferrolapd` |
| JDK | Eclipse Temurin **25.0.5.1+2-LTS**，sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK**（复用，未重新下载） |
| Connector/J 8.4.0 | sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK** |
| 连接串 | `jdbc:mysql://127.0.0.1:19041/?sslMode=DISABLED&connectTimeout=10000&socketTimeout=30000` |
| `useServerPrepStmts` | 连接串**未设置**，保持驱动默认。两个版本经 `Driver.getPropertyInfo` 报告的默认值都是 **`false`**；连接建立后从连接属性读到的实际值也都是 **`false`** |
| 执行方式 | `java.sql.Statement`（`createStatement` + `executeQuery` / `execute`），文本协议 |
| 测试数据 | 库 `m7_bi_replay`，表 `orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)`，两行数据 |
| 日志目录 | `/workspace/ferrolap-m7-bi-probe-replay-logs/` |
| 回放时间（Asia/Shanghai） | 2026-12-13 约 20:46 CST |

## 回放程序

路径：`tests/clients/bi_probe_replay/`

- `BiProbeReplay.java`：建库建表后，依次回放下列语句，记录结果列名、JDBC 列类型和全部行。
- `run_replay.sh`：本地启动辅助。

## 逐条结果

两个 Connector/J 版本的结果列和返回值完全一致，只有 `SELECT CONNECTION_ID()` 的编号不同（8.4.0 连到时为 `1`，9.7.0 连到时为 `2`），符合连接编号随连接递增的预期。下表对两个版本同时适用。

「执行成功」指语句没有报错并能读出结果集；本片只记录结果，不另行判定 BI 语义是否完全对齐 MySQL。

| 语句 | 8.4.0 | 9.7.0 | 结果列 | 关键返回值 |
| --- | --- | --- | --- | --- |
| `SHOW VARIABLES LIKE 'autocommit'` | 执行成功 | 执行成功 | `Variable_name`、`Value`（2 列） | 1 行：`autocommit` = `ON` |
| `SHOW VARIABLES LIKE '%'` | 执行成功 | 执行成功 | `Variable_name`、`Value`（2 列） | 26 行。例如 `autocommit`=`ON`、`character_set_server`=`utf8mb4`、`lower_case_table_names`=`0`、`version_comment`=`Ferrolap`、`max_allowed_packet`=`67108864`；`character_set_results` 为 NULL。完整列表见结果 JSON |
| `SHOW FULL COLUMNS FROM m7_bi_replay.orders` | 执行成功 | 执行成功 | `Field`、`Type`、`Collation`、`Null`、`Key`、`Default`、`Extra`、`Privileges`、`Comment`（9 列） | 3 行：`id` / `INT` / Collation NULL / `NO` / Key `MUL` / Comment `pk`；`label` / `VARCHAR(20)` / `YES`；`amount` / `DECIMAL(10,2)` / `YES` |
| `SHOW FULL COLUMNS FROM information_schema.columns` | 执行成功 | 执行成功 | 同上 9 列 | 22 行，从 `TABLE_CATALOG` 到 `SRS_ID`；Collation 全部为 NULL；类型为 `VARCHAR(1024)` 或 `BIGINT` |
| `SET unknown_setting = 7`（`SHOW WARNINGS` 之前） | 执行成功 | 执行成功 | 无结果集 | `hasResultSet=false`，`updateCount=0`；JDBC `getWarnings()` 得到 1 条：`1193/HY000 Unknown system variable 'unknown_setting'` |
| `SHOW WARNINGS`（紧接未知 `SET`） | 执行成功 | 执行成功 | `Level`、`Code`、`Message`（3 列） | 1 行：`Warning` / `1193` / `Unknown system variable 'unknown_setting'` |
| `SELECT CONNECTION_ID()` | 执行成功 | 执行成功 | `CONNECTION_ID()`（1 列，`BIGINT UNSIGNED`） | 8.4.0：`1`；9.7.0：`2` |
| `SELECT * FROM information_schema.schemata ORDER BY SCHEMA_NAME` | 执行成功 | 执行成功 | `CATALOG_NAME`、`SCHEMA_NAME`、`DEFAULT_CHARACTER_SET_NAME`、`DEFAULT_COLLATION_NAME`、`SQL_PATH`（5 列） | 2 行：`def` / `information_schema` / `utf8mb4` / `utf8mb4_general_ci` / NULL；`def` / `m7_bi_replay` / `utf8mb4` / `utf8mb4_general_ci` / NULL |
| `SELECT * FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_bi_replay'` | 执行成功 | 执行成功 | 21 列：`TABLE_CATALOG`、`TABLE_SCHEMA`、`TABLE_NAME`、`TABLE_TYPE`、`ENGINE`、`VERSION`、`ROW_FORMAT`、`TABLE_ROWS`、`AVG_ROW_LENGTH`、`DATA_LENGTH`、`MAX_DATA_LENGTH`、`INDEX_LENGTH`、`DATA_FREE`、`AUTO_INCREMENT`、`CREATE_TIME`、`UPDATE_TIME`、`CHECK_TIME`、`TABLE_COLLATION`、`CHECKSUM`、`CREATE_OPTIONS`、`TABLE_COMMENT` | 1 行：`def` / `m7_bi_replay` / `orders` / `BASE TABLE`；`ENGINE` 等统计类列为 NULL，`TABLE_COMMENT` 为空串 |
| `SELECT * FROM information_schema.columns WHERE TABLE_SCHEMA = 'm7_bi_replay' AND TABLE_NAME = 'orders' ORDER BY ORDINAL_POSITION` | 执行成功 | 执行成功 | 22 列：`TABLE_CATALOG`、`TABLE_SCHEMA`、`TABLE_NAME`、`COLUMN_NAME`、`ORDINAL_POSITION`、`COLUMN_DEFAULT`、`IS_NULLABLE`、`DATA_TYPE`、`CHARACTER_MAXIMUM_LENGTH`、`CHARACTER_OCTET_LENGTH`、`NUMERIC_PRECISION`、`NUMERIC_SCALE`、`DATETIME_PRECISION`、`CHARACTER_SET_NAME`、`COLLATION_NAME`、`COLUMN_TYPE`、`COLUMN_KEY`、`EXTRA`、`PRIVILEGES`、`COLUMN_COMMENT`、`GENERATION_EXPRESSION`、`SRS_ID` | 3 行：`id` / 1 / `NO` / `int` / `INT` / `COLUMN_KEY`=`MUL` / 注释 `pk`；`label` / 2 / `YES` / `varchar` / `VARCHAR(20)` / `utf8mb4` / `utf8mb4_general_ci`；`amount` / 3 / `YES` / `decimal` / `DECIMAL(10,2)` |

汇总：8.4.0 为 9 条执行成功、0 条报错；9.7.0 为 9 条执行成功、0 条报错。

## 观察（未改实现）

- `SHOW FULL COLUMNS` 和 `information_schema.columns` 对 `DUPLICATE KEY (id)` 的 `id` 列，`Key` / `COLUMN_KEY` 都是 `MUL`。这里只记录，不判定。
- `information_schema.tables` 的 `ENGINE`、`TABLE_ROWS` 等列为 NULL。这里只记录，不判定。

## 原始输出

- `/workspace/ferrolap-m7-bi-probe-replay-logs/replay-8.4.0.run.log`、`replay-8.4.0-results.json`
- `/workspace/ferrolap-m7-bi-probe-replay-logs/replay-9.7.0.run.log`、`replay-9.7.0-results.json`
- `/workspace/ferrolap-m7-bi-probe-replay-logs/ferrolapd.log`、`ferrolap.toml`、`client-checksums.txt`、`binary.sha256`
- 同目录副本：`tests/clients/bi_probe_replay/replay-*-results.json`、`replay-*.run.log`

## 结论边界

本轮只说明：在 `sslMode=DISABLED`、`useServerPrepStmts` 保持驱动默认（实际为 `false`）时，Connector/J **8.4.0** 和 **9.7.0** 经 `Statement` 回放上述 BI 探测语句都执行成功，结果列和关键返回值已记录。

**这不是 DBeaver 验收，DBeaver 未测，不记为通过。** 也不把 Connector/J 或 Go 驱动写成已全部验收通过。

## 仍未覆盖的缺口

1. **DBeaver**：未下载、未启动，GUI 冒烟（连接、浏览库表、查看列、执行查询）未做。
2. DBeaver 实际发出的语句文本和顺序没有抓包核对；本轮按测试计划列出的语句形态回放，没有经抓包代理。
3. JDBC `DatabaseMetaData` 接口（`getTables`、`getColumns`、`getSchemas` 等）未单独调用；DBeaver 浏览库表时可能走这些接口。
4. 默认 `useServerPrepStmts=false` 下用 `PreparedStatement` 回放这些语句：未测。
5. Connector/J 26.10.0：未测。
6. `COM_STMT_RESET`、`ALTER TABLE ADD/DROP COLUMN`：按要求不做。
7. TLS：本轮只在回环明文连接上回放。
