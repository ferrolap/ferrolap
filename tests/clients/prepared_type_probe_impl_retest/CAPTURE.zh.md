# M7 预处理参数类型实现重测 — 抓包记录

> 认证应答字节未写入 raw 日志。代理：`tests/clients/go_prepared_probe/capture_raw_frames.py` + `tests/clients/capture_proxy.py`。

## 拓扑

| 项 | 值 |
| --- | --- |
| 上游 ferrolapd | `127.0.0.1:19050` |
| 抓包代理监听 | `127.0.0.1:50629`（系统分配；上次探测为 57995） |
| 事件日志 | `/workspace/ferrolap-m7-prepared-type-impl-retest-logs/capture-events.jsonl` |
| raw 帧 | `/workspace/ferrolap-m7-prepared-type-impl-retest-logs/capture-raw.jsonl` |
| 解码摘要 | 本目录 `capture-decoded.json`、`capture-summary.json` |

## 命令计数（全会话合计）

| 命令 | 次数 |
| --- | --- |
| COM_STMT_PREPARE (0x16) | 75 |
| COM_STMT_EXECUTE (0x17) | 75 |
| COM_STMT_CLOSE (0x19) | 75 |
| COM_STMT_RESET | **0** |
| COM_QUERY | 219 |
| COM_PING | 1 |
| COM_QUIT | 53 |
| 连接数（open） | 53 |

结论：带 `?` / `Prepare` 的 SELECT 均走服务端预处理，不是客户端拼接。未观察到 `COM_STMT_RESET`。

## 参数类型字节（首见示例，来自 raw）

| 类型名 | type 字节 | 示例 EXECUTE 要点 |
| --- | --- | --- |
| TINY | 0x01 | 布尔 `value=01` |
| DOUBLE | 0x05 | 浮点 3.5 |
| NULL | 0x06 | Go `nil`：null bitmap=01，new_params_bound=1 |
| TIMESTAMP | 0x07 | Connector/J `setTimestamp` |
| LONGLONG | 0x08 | 整数 42 |
| DATE | 0x0a | Connector/J `setDate` |
| NEWDECIMAL | 0xf6 | Connector/J `setBigDecimal` |
| VAR_STRING | 0xfd | Connector/J 字符串 / 字节 / JSON |
| STRING | 0xfe | Go 字符串 / DECIMAL 文本 / 日期文本 |

## NULL 隔离（8.4.0 / 9.7.0）

### Connector/J 8.4.0 — 连接 52

- 事件：`COM_STMT_PREPARE` → `COM_STMT_EXECUTE` → `COM_STMT_CLOSE` → `COM_QUERY SELECT 1` → `COM_QUIT`
- EXECUTE 全载荷十六进制：`170100000000010000000100`
- 解析：stmt_id=1，flags=0，iteration=1，null_bitmap=`01`，**new_params_bound=0**（无类型表）
- 客户端：`NULL_OK rows=0`，`CONN_ALIVE after_null select1=1`，非 08S01

### Connector/J 9.7.0 — 连接 53

- 事件：同上完整链路（含 PREPARE / EXECUTE）
- EXECUTE 全载荷十六进制：`170100000000010000000100`（与 8.4.0 相同）
- 客户端：`NULL_OK rows=0`，`CONN_ALIVE after_null select1=1`，非 08S01
- 与探测期对比：探测期 9.7.0 隔离连接只有 open/close、**未**抓到 EXECUTE；本次代理连接 53 **已抓到** PREPARE 与 EXECUTE，可与客户端 `bound setNull(INTEGER)` 日志对应

## 备注

- raw / events 体积较大，保留在仓库外 logs 目录；仓库内提交解码摘要与探测结果 JSON。
- 未改生产代码；未推送。
