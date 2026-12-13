# M7：Connector/J DatabaseMetaData 大小写匹配重测抓包记录

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码。认证应答字节未写入日志。
>
> 这是 Connector/J `DatabaseMetaData` 重测的抓包，**不是 DBeaver**。

## 方法

- 代理：`tests/clients/go_prepared_probe/capture_raw_frames.py`（复用 `tests/clients/capture_proxy.py`）
- 上游：`ferrolapd` `127.0.0.1:19042`（本轮从 `61f11f2` 重建，sha256 `a83faedf22b563154e8ad7b2913ce6bc92bdadca241d5ec01ed3a7c1cd7565d6`）
- 代理：`127.0.0.1:52451`
- JDBC 经代理，`sslMode=DISABLED`，**未**设置 `useServerPrepStmts`（实际 false）
- 探测程序在每次 API 调用前后发送 `SELECT 'BEFORE|AFTER:<id>' AS m7_jdbc_metadata_marker` 以便对齐

## 命令类型统计（两连接合计）

| 命令 | 次数 |
| --- | ---: |
| COM_QUERY (0x03) | 见 events（含握手初始化、建库建表、标记、元数据 SQL） |
| COM_QUIT (0x01) | 2 |
| COM_STMT_* | **0** |

## 库名 / 视图名大小写（抓包所见）

驱动发出的元数据 SQL 仍使用大写限定名：

- `INFORMATION_SCHEMA.SCHEMATA`
- `INFORMATION_SCHEMA.TABLES`
- `INFORMATION_SCHEMA.COLUMNS`

相对上一轮：这些大写引用**不再**触发 `1049 database 'INFORMATION_SCHEMA' not found`；失败点后移到规划/函数。

## 按驱动 / 调用对应的发出语句

### Connector/J 8.4.0（connection=1）

| 调用 | command_id | 命令 | SQL 摘要（大小写） | 服务端结果 |
| --- | ---: | --- | --- | --- |
| getSchemas | （无） | — | BEFORE/AFTER 之间无 SQL | 驱动本地空结果集 |
| getCatalogs | 16 | COM_QUERY 0x03 | `SHOW DATABASES` | OK，返回 information_schema / m7_jdbc_metadata |
| getTables_user | 19 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' ...` | ERR 1210 HAVING/TABLE_TYPE |
| getTables_information_schema | 22 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME LIKE 'columns' ...` | ERR 1210 HAVING/TABLE_TYPE |
| getColumns_user | 25 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.COLUMNS ...`（含 `LOCATE`） | ERR 1210 Invalid function 'locate' |
| getColumns_information_schema | 28 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.COLUMNS ...` | ERR 1210 Invalid function 'locate' |

### Connector/J 9.7.0（connection=2）

| 调用 | command_id | 命令 | SQL 摘要（大小写） | 服务端结果 |
| --- | ---: | --- | --- | --- |
| getSchemas | 14 | COM_QUERY 0x03 | `SELECT ... FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ...` | **OK**（上一轮 1049） |
| getCatalogs | 17 | COM_QUERY 0x03 | `SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` | **OK**（上一轮 1049） |
| getTables_user | 20 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES ...`（含 sys 系统库分支） | ERR 1210 HAVING/TABLE_TYPE |
| getTables_information_schema | 23 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES ... TABLE_NAME LIKE 'columns'` | ERR 1210 HAVING/TABLE_TYPE |
| getColumns_user | 26+27 | COM_QUERY 0x03 | 先 `FROM INFORMATION_SCHEMA.SCHEMATA` 取校对规则 → **OK**；再 `FROM INFORMATION_SCHEMA.COLUMNS`（`LOCATE`） | SCHEMATA OK；COLUMNS ERR 1210 locate |
| getColumns_information_schema | 30 | COM_QUERY 0x03 | `FROM INFORMATION_SCHEMA.COLUMNS`（校对规则已缓存，无 SCHEMATA 预查） | ERR 1210 locate |

## 认证脱敏

两条连接的客户端认证应答：`length=60`，`redacted=认证应答字节，不记录`。

## 日志

- `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest-logs/capture-events.jsonl`
- `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest-logs/capture-raw.jsonl`
- `/workspace/ferrolap-m7-jdbc-database-metadata-case-retest-logs/capture-call-map.json`
