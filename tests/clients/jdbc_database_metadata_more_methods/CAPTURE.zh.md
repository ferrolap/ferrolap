# M7：Connector/J DatabaseMetaData 更多方法探测抓包记录

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码。认证应答字节未写入日志，只记长度。
>
> 这是 Connector/J DatabaseMetaData 更多方法探测的抓包，不是 DBeaver。

## 方法

- 代理：tests/clients/go_prepared_probe/capture_raw_frames.py + capture_proxy.py
- 上游：ferrolapd 127.0.0.1:19042（从 448e3c8 重建，sha256 fce1af39a8798f0225f170b970175673f45d774f5913bafed594637b0d2a9a07）
- 代理：127.0.0.1:41397 → 127.0.0.1:19042，仅回环
- sslMode=DISABLED；useServerPrepStmts 未设置（实际 false）
- 连接顺序：more-methods-8.4.0 → more-methods-9.7.0

## 命令统计

| 命令 | 次数 |
| --- | ---: |
| COM_QUERY | 86 |
| COM_QUIT | 2 |
| COM_STMT_* | 0 |

## 调用与抓包 SQL 摘要

| 调用 | 8.4.0 | 9.7.0 |
| --- | --- | --- |
| getTables_user_col_percent | TABLES + LIKE 'col%' → 0 行 ok | 同左 |
| getExportedKeys_user | KEY_COLUMN_USAGE(+TABLE_CONSTRAINTS/REFERENTIAL_CONSTRAINTS) → 42S02 | 同左 |
| getCrossReference_user | 同上 → 42S02 | 同左 |
| getTableTypes | 无服务端 SQL（驱动本地）→ 5 行 | 同左 |
| getTypeInfo | 无服务端 SQL（驱动本地）→ 44 行 | 同左 |
| getBestRowIdentifier_user | SHOW COLUMNS → 服务端 3 行 / JDBC 0 行 | COLUMNS+PRIMARY KEY → 0 行 |
| getVersionColumns_user | COLUMNS + LCASE → HY000 lcase | COLUMNS + EXTRA LIKE … → 0 行 ok |
| getProcedures_user | ROUTINES → 42S02 | 同左 |
| getProcedureColumns_user | PARAMETERS → 42S02 | 同左 |
| getFunctions_user | ROUTINES → 42S02 | 同左 |
| getFunctionColumns_user | PARAMETERS → 42S02 | 同左 |

完整 SQL 见 capture-call-map.json 与 capture-decoded.txt。

## 缺失对象（错误原文）

- `information_schema.KEY_COLUMN_USAGE` — table 'information_schema.KEY_COLUMN_USAGE' not found
- `information_schema.ROUTINES` — table 'information_schema.ROUTINES' not found
- `information_schema.PARAMETERS` — table 'information_schema.PARAMETERS' not found
- SQL 中一并引用但未先报错：`TABLE_CONSTRAINTS`、`REFERENTIAL_CONSTRAINTS`
- 函数：8.4.0 getVersionColumns 的 `lcase` — Invalid function 'lcase'

## 认证脱敏

两条连接：length=60，redacted=认证应答字节，不记录。

## 日志

- /workspace/ferrolap-m7-jdbc-database-metadata-more-methods-logs/capture-events.jsonl
- capture-raw.jsonl / capture-call-map.json / capture-decoded.txt
