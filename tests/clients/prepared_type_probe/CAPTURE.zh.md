# M7 预处理类型探测抓包记录

> 本地抓包。认证应答字节未记录。未改生产代码。

## 方法

- 代理：`tests/clients/go_prepared_probe/capture_raw_frames.py`（复用 `capture_proxy.py`）
- 解码：`tests/clients/prepared_type_probe/decode_execute_params.py`
- 上游：`ferrolapd` `127.0.0.1:19050`（从 `3f84a00` 重建，sha256 `cc2dd83707ac51de054190aea87760e04f43ee68c6376b8704a3d007660bd515`）
- 代理：`127.0.0.1:57995`

## 命令计数（整次会话，含 Go + JDBC 8.4/9.7 + NULL 隔离）

| 命令 | 次数 |
| --- | --- |
| COM_STMT_PREPARE (0x16) | 69 |
| COM_STMT_EXECUTE (0x17) | 69 |
| COM_STMT_CLOSE (0x19) | 67 |
| COM_STMT_RESET (0x1a) | 0 |
| COM_QUERY (0x03) | 203（建库建表、USE、驱动初始化等） |

## EXECUTE 参数类型字节（摘录）

| 来源 | 绑定意图 | 实际 type byte | 服务端 |
| --- | --- | --- | --- |
| Go nil | NULL | NULL 0x06 | 成功（空行） |
| Go bool / JDBC setBoolean | 布尔 | TINY 0x01 | 1210 type_coercion |
| Go int64 / JDBC setLong | 整数 | LONGLONG 0x08 | 成功 |
| Go float64 / JDBC setDouble | 浮点 | DOUBLE 0x05 | 1235 |
| Go string 十进制 | DECIMAL | STRING 0xfe | 成功 |
| JDBC setBigDecimal | DECIMAL | NEWDECIMAL 0xf6 | 成功 |
| Go time.Time | DATE/DATETIME | STRING 0xfe | 成功（字符串路径） |
| JDBC setDate | DATE | DATE 0x0a | 1235 |
| JDBC setTimestamp | DATETIME | TIMESTAMP 0x07 | 1235 |
| 非 UTF-8 bytes | 二进制 | STRING/VAR_STRING | 1235 not valid UTF-8 |
| JDBC setNull | NULL | null bitmap，类型表异常 | opensrv panic → 08S01 |

## 二进制结果行

成功的 EXECUTE 响应首包为列数包（非 OK `0x00`），随后列定义与二进制行。结果解码用例（BOOL/INT/DOUBLE/DECIMAL/DATE/DATETIME/VARCHAR/BLOB/NULL）均观察到二进制结果集。

## 日志

- 仓库内：`capture-decoded.json`（解码摘要）
- 仓库外：`/workspace/ferrolap-m7-prepared-type-probe-logs/capture-raw.jsonl`、`capture-events.jsonl`、`capture-raw-go-and-jdbc-crash.jsonl`（首轮 JDBC crash 前备份）
