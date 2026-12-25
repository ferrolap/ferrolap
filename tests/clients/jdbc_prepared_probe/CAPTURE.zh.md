# M7 Connector/J 服务端预处理协议抓包记录

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码。认证应答字节未写入日志。

## 方法

- 代理：`tests/clients/go_prepared_probe/capture_raw_frames.py`（复用 `tests/clients/capture_proxy.py`，额外写原始帧）
- 解码：`tests/clients/go_prepared_probe/decode_prepared_capture.py`
- 上游：`ferrolapd` `127.0.0.1:19040`
- 代理：`127.0.0.1:53727`
- JDBC DSN 经代理，`useServerPrepStmts=true`，**未**设客户端插值

## 命令序列（两连接：先 8.4.0，后 9.7.0；结构相同）

每条连接大致为：

1. 若干 `COM_QUERY`（驱动握手后的会话初始化 + 建库建表插入）
2. **COM_STMT_PREPARE** `SELECT id, name FROM t ORDER BY id` → PREPARE OK column_count=**2**
3. **COM_STMT_EXECUTE** → 结果集
4. **COM_STMT_CLOSE**
5. **COM_STMT_PREPARE** `SELECT id, name FROM t WHERE id = ?` → column_count=**2**，param_count=1
6. **COM_STMT_EXECUTE** → 结果集
7. **COM_STMT_CLOSE**
8. **COM_STMT_PREPARE** `SELECT id, name FROM t WHERE id = ?` → column_count=**2**
9. **COM_STMT_EXECUTE** → 结果集
10. **COM_STMT_CLOSE**
11. **COM_STMT_PREPARE** `SELECT id FROM t WHERE id = ?` → column_count=**1**
12. **COM_STMT_CLOSE**（随后客户端拦截「关闭后再执行」，无 EXECUTE）
13. `COM_QUIT`

合计：PREPARE 8、EXECUTE 6、CLOSE 8；无 `COM_STMT_RESET`。

## PREPARE 响应与 EXECUTE 结果集区分

- PREPARE 响应首包是 OK 包（`0x00` 开头），其中 2 字节 column_count 为本记录所用。
- EXECUTE 响应首包是列数包，其后列定义属于执行结果集，**未**计入 PREPARE 列数。

## 日志

见 `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/capture-*.jsonl` 与 `capture-decoded.json`。
