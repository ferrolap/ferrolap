# M7：覆盖实现后 Connector/J DatabaseMetaData 重测抓包记录

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码。认证应答字节未写入日志，只记长度。
>
> 这是 Connector/J DatabaseMetaData 重测的抓包，不是 DBeaver。

## 方法

- 代理：tests/clients/go_prepared_probe/capture_raw_frames.py + capture_proxy.py
- 上游：ferrolapd 127.0.0.1:19042（从 bb65b6d 重建，sha256 cf0af0c9d54c12cc1185b7150c7e343c3132a75db2a1028322bd736b22a9c3a8）
- 代理：127.0.0.1:33699 → 127.0.0.1:19042，仅回环
- sslMode=DISABLED；useServerPrepStmts 未设置（实际 false）
- 连接顺序：retest-8.4.0 → retest-9.7.0（各 1 条连接）

## 命令统计

| 命令 | 次数 |
| --- | ---: |
| COM_QUERY | 200 |
| COM_QUIT | 2 |
| COM_STMT_* | 0 |

## 关键调用与抓包 SQL 摘要

| 调用 | 8.4.0 | 9.7.0 |
| --- | --- | --- |
| getPrimaryKeys_user | STATISTICS … PRIMARY → ok 0 行 | 同左 |
| getIndexInfo_user | STATISTICS → ok 0 行 | 同左 |
| getImportedKeys_user | KEY_COLUMN_USAGE+TABLE_CONSTRAINTS+REFERENTIAL_CONSTRAINTS → ok 0 行 | 同左 |
| getExportedKeys_user | 同上 → ok 0 行 | 同左 |
| getCrossReference_user | 同上 → ok 0 行 | 同左 |
| getVersionColumns_user | COLUMNS + LCASE + EXTRA LIKE … → ok 0 行（不再 Invalid function 'lcase'） | COLUMNS + EXTRA LIKE … → ok 0 行 |
| getBestRowIdentifier_user | SHOW COLUMNS → 服务端 3 行 / JDBC 0 | COLUMNS+PRIMARY KEY → 0 行 |
| getTables_is_percent | TABLES → 7 行 VIEW | 同左 |
| getProcedures_user / getFunctions_user | ROUTINES → 42S02 | 同左 |
| getProcedureColumns_user / getFunctionColumns_user | PARAMETERS → 42S02 | 同左 |
| getTableTypes / getTypeInfo | 无服务端 SQL（驱动本地） | 同左 |

完整 SQL 见 capture-call-map.json 与 capture-decoded.txt。

## 仍缺失对象（错误原文）

- information_schema.ROUTINES — table 'information_schema.ROUTINES' not found
- information_schema.PARAMETERS — table 'information_schema.PARAMETERS' not found

## 认证脱敏

两条连接：认证应答字节 redacted，不记录内容，只记长度。

## 日志

- /workspace/ferrolap-m7-jdbc-database-metadata-coverage-impl-retest-logs/capture-events.jsonl
- capture-raw.jsonl / capture-call-map.json / capture-decoded.txt
