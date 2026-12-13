# M7：Connector/J DatabaseMetaData 本地重测抓包记录（虚拟视图 TABLE_TYPE 改为 VIEW 后）

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码。认证应答字节未写入日志，只记长度。
>
> 这是 Connector/J `DatabaseMetaData` 重测的抓包，**不是 DBeaver**。

## 方法

- 代理：`tests/clients/go_prepared_probe/capture_raw_frames.py`（复用 `tests/clients/capture_proxy.py`）
- 上游：`ferrolapd` `127.0.0.1:19042`（本轮在新工作树从 `94b98218` 重建，sha256 `177d12dab891fce09d5ae1902f327d9a5802291885ff94a3e4ddf42765610679`）
- 代理：`127.0.0.1:60151`（上一轮端口 51405 未沿用，由系统分配）
- JDBC 经代理，`sslMode=DISABLED`，**未**设置 `useServerPrepStmts`（实际 false）
- 探测程序在每次 API 调用前后发送 `SELECT 'BEFORE|AFTER:<id>' AS m7_jdbc_metadata_marker` 以便对齐
- 抓包结束后已停掉本轮启动的 `ferrolapd` 与抓包代理

## 命令类型统计（两连接合计）

| 命令 | 次数 |
| --- | ---: |
| COM_QUERY (0x03) | 60 |
| COM_QUIT (0x01) | 2 |
| COM_STMT_* | **0** |

服务端响应：62 条命令对应 62 个 OK，抓包中**没有错误响应**，未出现 1049、1210 或 `Invalid function 'locate'`。

## 库名 / 视图名大小写（抓包所见）

驱动发出的元数据 SQL 仍使用大写限定名：

- `INFORMATION_SCHEMA.SCHEMATA`
- `INFORMATION_SCHEMA.TABLES`
- `INFORMATION_SCHEMA.COLUMNS`

条件中的库名值为小写：`TABLE_SCHEMA = 'm7_jdbc_metadata'`、`TABLE_SCHEMA = 'information_schema'`、`SCHEMA_NAME = 'information_schema'`。本轮抓包中所有命令的服务端响应均为 OK，**未出现 1049**。

## information_schema getTables 的 TABLE_NAME 条件原文

两版驱动抓包原文（`capture-raw.jsonl` 中 COM_QUERY 负载解码，与 `capture-events.jsonl` 一致）均为：

```
WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null) ORDER BY TABLE_TYPE, TABLE_SCHEMA, TABLE_NAME
```

即条件为 **`TABLE_NAME = 'columns'`**（等号），**不是** `TABLE_NAME LIKE 'columns'`。

## 按驱动 / 调用对应的发出语句

### Connector/J 8.4.0（connection=1）

| 调用 | command_id | 命令 | SQL 摘要（大小写） | 服务端结果 |
| --- | ---: | --- | --- | --- |
| getSchemas | （无） | — | BEFORE(13)/AFTER(14) 之间无 SQL | 驱动本地空结果集 |
| getCatalogs | 16 | COM_QUERY 0x03 | `SHOW DATABASES` | OK，2 行：information_schema / m7_jdbc_metadata |
| getTables_user | 19 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME LIKE '%' HAVING TABLE_TYPE IN ('TABLE',null,null,null,null) ...` | OK，1 行：orders，TABLE_TYPE=TABLE |
| getTables_information_schema | 22 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null) ...` | OK，**1 行**：columns，TABLE_TYPE=VIEW |
| getColumns_user | 25 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'orders' AND COLUMN_NAME LIKE '%' ...`（含 `LOCATE`） | OK，3 行 |
| getColumns_information_schema | 28 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' AND COLUMN_NAME LIKE '%' ...` | OK，22 行 |

### Connector/J 9.7.0（connection=2）

| 调用 | command_id | 命令 | SQL 摘要（大小写） | 服务端结果 |
| --- | ---: | --- | --- | --- |
| getSchemas | 14 | COM_QUERY 0x03 | `SELECT ... FROM INFORMATION_SCHEMA.SCHEMATA WHERE FALSE ...` | OK，0 行 |
| getCatalogs | 17 | COM_QUERY 0x03 | `SELECT SCHEMA_NAME AS TABLE_CAT FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY TABLE_CAT` | OK，2 行 |
| getTables_user | 20 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' ...` | OK，1 行：orders，TABLE_TYPE=TABLE |
| getTables_information_schema | 23 | COM_QUERY 0x03 | `... FROM INFORMATION_SCHEMA.TABLES ... AND TABLE_NAME = 'columns' HAVING TABLE_TYPE IN ('VIEW','SYSTEM TABLE','TABLE',null,null) ...` | OK，**1 行**：columns，TABLE_TYPE=VIEW |
| getColumns_user | 26+27 | COM_QUERY 0x03 | 先 `SELECT DEFAULT_COLLATION_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = 'information_schema'` → OK；再 `FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'orders' ...`（含 `LOCATE`、`COLLATE`） | 均 OK；主查询 3 行 |
| getColumns_information_schema | 30 | COM_QUERY 0x03 | `FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'columns' ...`（校对规则已缓存，无 SCHEMATA 预查） | OK，22 行 |

抓包中各命令返回行数与探测程序 JSON 中的 `rowCount` 一致。

## 认证脱敏

两条连接的客户端认证应答：`length=60`，`redacted=认证应答字节，不记录`。

## 日志

- `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/capture-events.jsonl`
- `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/capture-raw.jsonl`
- `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/capture-call-map.json`
- `/workspace/ferrolap-m7-jdbc-database-metadata-system-view-retest-logs/capture-decoded.txt`
