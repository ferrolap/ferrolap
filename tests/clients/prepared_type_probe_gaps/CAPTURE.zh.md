# M7-03 缺少类型本地补测 — 抓包记录

> 认证应答字节未写入 raw 日志。代理：capture_raw_frames.py + capture_proxy.py。
>
> **本地补测，不是客户端验收。** 不要把 M7-03 / M7 写成通过。

## 拓扑

| 项 | 值 |
| --- | --- |
| 上游 ferrolapd | 127.0.0.1:19051 |
| 抓包代理监听 | 127.0.0.1:49799 |
| 事件日志 | /workspace/ferrolap-m7-prepared-type-gaps-logs/capture-events.jsonl |
| raw 帧 | /workspace/ferrolap-m7-prepared-type-gaps-logs/capture-raw.jsonl |
| 解码摘要 | 本目录 capture-decoded.json、capture-summary.json |

## 命令计数（全会话合计）

| 命令 | 次数 |
| --- | --- |
| COM_STMT_PREPARE (0x16) | 51 |
| COM_STMT_EXECUTE (0x17) | 51 |
| COM_STMT_CLOSE (0x19) | 51 |
| COM_STMT_RESET | **0** |
| COM_QUERY | 157 |
| COM_PING | 1 |
| COM_QUIT | 37 |
| 连接数（open） | 37 |
| 服务端 ERR 包 | **0** |

结论：带 ? / Prepare 的 SELECT 均走服务端预处理，不是客户端拼接。未观察到 COM_STMT_RESET。结果用例 EXECUTE 均为二进制结果集。

## 参数类型字节（缺类型补测）

| 客户端 | 用例 | type 字节 | 类型名 |
| --- | --- | --- | --- |
| Go | TINYINT/SMALLINT/INT | 0x08 | LONGLONG |
| Go | FLOAT | 0x05 | DOUBLE |
| Go | CHAR / STRING | 0xfe | STRING |
| Connector/J 8.4/9.7 | setByte | 0x01 | TINY |
| Connector/J 8.4/9.7 | setShort | 0x02 | SHORT |
| Connector/J 8.4/9.7 | setInt | 0x03 | LONG |
| Connector/J 8.4/9.7 | setLong | 0x08 | LONGLONG |
| Connector/J 8.4/9.7 | setFloat | 0x04 | FLOAT |
| Connector/J 8.4/9.7 | setDouble | 0x05 | DOUBLE |
| Connector/J 8.4/9.7 | CHAR/STRING setString | 0xfd | VAR_STRING |

## 结果列协议类型（PREPARE 列定义）

| 列 | SQL 类型 | 协议 type |
| --- | --- | --- |
| t | TINYINT | TINY 0x01 |
| s | SMALLINT | SHORT 0x02 |
| i | INT | LONG 0x03 |
| f | FLOAT | FLOAT 0x04 |
| c | CHAR(8) | VAR_STRING 0xfd |
| str | STRING | VAR_STRING 0xfd |

## 备注

- raw / events 保留在仓库外 logs 目录；仓库内提交解码摘要与探测结果 JSON。
- 未改生产代码；未推送。
