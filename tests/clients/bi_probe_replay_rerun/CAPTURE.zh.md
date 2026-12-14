# M7-01 BI 探测语句回放本地重跑 — 抓包记录

> **本地重跑，不是 DBeaver 验收。** 不把 M7-01 / M7 写成通过。
>
> 代理：`tests/clients/go_prepared_probe/capture_raw_frames.py`（复用 `tests/clients/capture_proxy.py`）。认证应答字节只记长度，不写入日志；事件日志副本 `capture-*-events.jsonl` 已删除 greeting 中的 `scramble`。raw 帧留在仓库外 `/workspace/ferrolap-m7-bi-probe-rerun-logs/`。

## 拓扑

| 项 | 值 |
| --- | --- |
| 上游 ferrolapd | `127.0.0.1:19061` |
| 8.4.0 代理 | `127.0.0.1:36955` |
| 9.7.0 代理 | `127.0.0.1:44461` |
| 连接 | 每个驱动版本 2 个连接：连接 1 为 `BiProbeReplay`，连接 2 为 `DatabaseMetaDataRerunProbe` |

## 命令计数

| 版本 | COM_QUERY | COM_QUIT | COM_STMT_PREPARE / EXECUTE | 服务端 ERR 包 |
| --- | --- | --- | --- | --- |
| 8.4.0 | 47 | 2 | 0 | 0 |
| 9.7.0 | 49 | 2 | 0 | 0 |

所有语句都走文本协议 `COM_QUERY`，与 `useServerPrepStmts=false` 一致。

## 连接 1（回放程序）：顺序，两个版本相同

| # | 命令 | 分类 | 语句 |
| --- | --- | --- | --- |
| 1 | COM_QUERY | 驱动初始化 | `/* mysql-connector-j-<版本> (Revision: ...) */SELECT  @@session.auto_increment_increment AS auto_increment_increment, ... @@wait_timeout AS wait_timeout` |
| 2 | COM_QUERY | 驱动初始化 | `SET character_set_results = NULL` |
| 3 | COM_QUERY | 驱动初始化 | `SET autocommit=1` |
| 4 | COM_QUERY | 驱动内部 | `SELECT @@session.transaction_read_only` |
| 5 | COM_QUERY | 建库建表 | `CREATE DATABASE IF NOT EXISTS m7_bi_replay` |
| 6 | COM_QUERY | 驱动内部 | `SELECT @@session.transaction_read_only` |
| 7 | COM_QUERY | 建库建表 | `DROP TABLE IF EXISTS m7_bi_replay.orders` |
| 8 | COM_QUERY | 驱动内部 | `SELECT @@session.transaction_read_only` |
| 9 | COM_QUERY | 建库建表 | `CREATE TABLE m7_bi_replay.orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)` |
| 10 | COM_QUERY | 驱动内部 | `SELECT @@session.transaction_read_only` |
| 11 | COM_QUERY | 建库建表 | `INSERT INTO m7_bi_replay.orders VALUES (1, 'a', 1.50), (2, 'b', 2.25)` |
| 12 | COM_QUERY | 建库建表 | `USE m7_bi_replay` |
| 13 | COM_QUERY | 回放 1 | `SHOW VARIABLES LIKE 'autocommit'` |
| 14 | COM_QUERY | 回放 2 | `SHOW VARIABLES LIKE '%'` |
| 15 | COM_QUERY | 回放 3 | `SHOW FULL COLUMNS FROM m7_bi_replay.orders` |
| 16 | COM_QUERY | 回放 4 | `SHOW FULL COLUMNS FROM information_schema.columns` |
| 17 | COM_QUERY | 回放 5 前置 | `SET unknown_setting = 7`（OK，warnings=1） |
| 18 | COM_QUERY | 驱动内部（`getWarnings()`） | `SHOW WARNINGS` |
| 19 | COM_QUERY | 回放 5 | `SHOW WARNINGS` |
| 20 | COM_QUERY | 回放 6 | `SELECT CONNECTION_ID()` |
| 21 | COM_QUERY | 回放 7 | `SELECT * FROM information_schema.schemata ORDER BY SCHEMA_NAME` |
| 22 | COM_QUERY | 回放 8 | `SELECT * FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_bi_replay'` |
| 23 | COM_QUERY | 回放 9 | `SELECT * FROM information_schema.columns WHERE TABLE_SCHEMA = 'm7_bi_replay' AND TABLE_NAME = 'orders' ORDER BY ORDINAL_POSITION` |
| 24 | COM_QUIT | 关闭 | — |

9 条回放语句在抓包中的文本与程序中的文本一致，顺序也与程序一致。

## 连接 2（DatabaseMetaData 程序）

开头两个版本都是：驱动初始化 3 条（版本注释查询、`SET character_set_results = NULL`、`SET autocommit=1`），然后 `USE m7_bi_replay`。之后按标记划分：

| 调用 | 8.4.0 标记之间实际发出 | 9.7.0 标记之间实际发出 |
| --- | --- | --- |
| `getSchemas()` | 无语句 | `SELECT SCHEMA_NAME AS TABLE_SCHEM, CATALOG_NAME AS TABLE_CATALOG FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ORDER BY TABLE_CATALOG, TABLE_SCHEM` |
| `getCatalogs()` | `SHOW DATABASES` | `SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` |
| `getTables` 用户库（types=TABLE） | 查 `INFORMATION_SCHEMA.TABLES`，`TABLE_SCHEMA = 'm7_bi_replay'`，`HAVING TABLE_TYPE IN ('TABLE',null,...)` | 同类查询 `INFORMATION_SCHEMA.TABLES` |
| `getTables` 用户库（types=null） | 查 `INFORMATION_SCHEMA.TABLES`，无 HAVING | 同类查询 |
| `getTables` information_schema | 查 `INFORMATION_SCHEMA.TABLES`，`TABLE_SCHEMA = 'information_schema'`，`HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',...)` | 同类查询 |
| `getColumns` 用户表 | 查 `INFORMATION_SCHEMA.COLUMNS`，`TABLE_NAME = 'orders'` | 先 `SELECT DEFAULT_COLLATION_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'information_schema'`，再查 `INFORMATION_SCHEMA.COLUMNS`（比较处带 `COLLATE utf8mb4_general_ci`） |
| `getColumns` information_schema.columns | 查 `INFORMATION_SCHEMA.COLUMNS`，`TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns'` | 查 `INFORMATION_SCHEMA.COLUMNS` |

完整语句文本见 `capture-8.4.0-decoded.txt`、`capture-9.7.0-decoded.txt`。
