# M7：Connector/J DatabaseMetaData 覆盖探测抓包记录

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码。认证应答字节未写入日志，只记长度。
>
> 这是 Connector/J DatabaseMetaData 覆盖探测的抓包，不是 DBeaver。

## 方法

- 代理：tests/clients/go_prepared_probe/capture_raw_frames.py + capture_proxy.py
- 上游：ferrolapd 127.0.0.1:19042（从 1a86614 重建，sha256 d11a6cc4a451add3b982d05713407fc861a9c838fc52b663dec4770c23c73c55）
- 代理：127.0.0.1:52787 → 127.0.0.1:19042，仅回环
- sslMode=DISABLED；useServerPrepStmts 未设置（实际 false）
- 连接顺序：baseline-8.4.0 → baseline-9.7.0 → coverage-8.4.0 → coverage-9.7.0 → direct-8.4.0

## 命令统计

| 命令 | 次数 |
| --- | ---: |
| COM_QUERY | 176 |
| COM_QUIT | 5 |
| COM_STMT_* | 0 |

## 通配符与 types=null

- col% → TABLE_NAME LIKE 'col%'
- % → TABLE_NAME LIKE '%'
- types=null → LIKE '%' 且无 HAVING TABLE_TYPE
- schemata/tables → TABLE_NAME = '…'

## 失败抓包

- getPrimaryKeys/getIndexInfo → INFORMATION_SCHEMA.STATISTICS → 42S02 not found
- getImportedKeys → INFORMATION_SCHEMA.KEY_COLUMN_USAGE → 42S02 not found

## 认证脱敏

五条连接：length=60，redacted=认证应答字节，不记录。

## 日志

- /workspace/ferrolap-m7-jdbc-database-metadata-coverage-logs/capture-events.jsonl
- capture-raw.jsonl / capture-call-map.json / capture-decoded.txt
