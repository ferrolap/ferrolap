# M7 Go 驱动服务端预处理协议抓包记录

> 本地抓包，未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`，未注册 `DphypJoinReorder`。未测 Connector/J / DBeaver。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `78c70aafbdf903f91839d2194cab05847c2d636c`（`m7-go-prepared-probe`） |
| 抓包分支 | `m7-go-prepared-capture` |
| 工作树 | `/workspace/ferrolap-m7-go-prepared-capture` |
| `ferrolapd` 二进制 | 复用 `/opt/ferrolap/tmp/ferrolap-m7-go-prepared-probe-target/debug/ferrolapd`（上一轮在 `78c70aa` 工作树构建的 debug 版；`78c70aa` 相对父提交 `17294a3` 只新增探测程序和记录，服务端实现相同），sha256 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3`。本轮未重新构建 |
| 服务端监听 | `127.0.0.1:19031`（HTTP 关闭） |
| 抓包代理监听 | `127.0.0.1:34583`，上游 `127.0.0.1:19031`，仅回环 |
| Go | go1.27.3 |
| 驱动 | `github.com/go-sql-driver/mysql@v1.9.2`（`GOMODCACHE=/opt/ferrolap/tmp/gopath/pkg/mod`，`GOPROXY=off` 离线构建成功） |
| DSN | `root@tcp(127.0.0.1:34583)/?timeout=10s&readTimeout=30s&writeTimeout=30s`，**未**设置 `interpolateParams=true` |
| 探测程序 | 复用上一轮 `tests/clients/go_prepared_probe/main.go`，未改 |
| 日志目录 | `/workspace/ferrolap-m7-go-prepared-capture-logs/` |

## 抓包方法

仓库原有 `tests/clients/capture_proxy.py` 能识别 `COM_STMT_PREPARE`/`COM_STMT_EXECUTE`/`COM_STMT_CLOSE`，但不解析 `COM_STMT_PREPARE` 响应的 statement id、column count、param count（它把 PREPARE 的 OK 包按普通 OK 包解析，事件日志里出现的 `status=0, warnings=2` 并非列数，不能据此读列数）。

因此本轮新增两个只用于抓包的脚本，原代理未改：

- `capture_raw_frames.py`：复用原代理的转发与事件解析，另外把每个完整 MySQL 帧的方向、序号和负载十六进制写入 `capture-raw.jsonl`。认证阶段客户端发出的应答包不写字节，只记长度和“认证应答字节，不记录”。
- `decode_prepared_capture.py`：按命令归组，解析 PREPARE 响应（OK 包 + statement id 4 字节 + column count 2 字节 + param count 2 字节，再按 param count 读参数定义、按 column count 读 PREPARE 结果列定义），并单独统计 EXECUTE 结果集（首包是列数，不是 OK 包）。

## 探测结果

探测程序 7 条用例仍为 7 通过 / 0 失败，见 `/workspace/ferrolap-m7-go-prepared-capture-logs/probe.run.log`。

## 抓包命令序列（单连接，connection 1）

| 序号 | 客户端命令 | 内容 | 服务端响应要点 |
| --- | --- | --- | --- |
| 1 | COM_PING | | OK |
| 2 | COM_QUERY | `CREATE DATABASE IF NOT EXISTS m7_go_probe` | OK |
| 3 | COM_QUERY | `USE m7_go_probe` | OK |
| 4 | COM_QUERY | `DROP TABLE IF EXISTS t` | OK |
| 5 | COM_QUERY | `CREATE TABLE t (id INT, name VARCHAR(32)) DUPLICATE KEY (id)` | OK |
| 6 | COM_QUERY | `INSERT INTO t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')` | OK |
| 7 | **COM_STMT_PREPARE** | `SELECT id, name FROM t ORDER BY id` | PREPARE OK：stmt_id=1，**column_count=2**，param_count=0；随后 PREPARE 列定义 `id`、`name`，EOF |
| 8 | **COM_STMT_EXECUTE** | stmt_id=1 | 结果集列数包 `02`，列定义 `id`、`name`，EOF，3 条二进制行，EOF |
| 9 | **COM_STMT_CLOSE** | stmt_id=1 | 无响应 |
| 10 | **COM_STMT_PREPARE** | `SELECT id, name FROM t WHERE id = ?` | PREPARE OK：stmt_id=2，**column_count=2**，param_count=1；参数定义 `?1`，EOF；PREPARE 列定义 `id`、`name`，EOF |
| 11 | **COM_STMT_EXECUTE** | stmt_id=2 | 结果集列数 2，1 条二进制行 |
| 12 | **COM_STMT_CLOSE** | stmt_id=2 | 无响应 |
| 13 | **COM_STMT_PREPARE** | `SELECT id, name FROM t WHERE id = ?` | PREPARE OK：stmt_id=3，**column_count=2**，param_count=1 |
| 14 | **COM_STMT_EXECUTE** | stmt_id=3 | 结果集列数 2，1 条二进制行 |
| 15 | **COM_STMT_CLOSE** | stmt_id=3 | 无响应 |
| 16 | **COM_STMT_PREPARE** | `SELECT id, name FROM t WHERE name = ?` | PREPARE OK：stmt_id=4，**column_count=2**，param_count=1 |
| 17 | **COM_STMT_EXECUTE** | stmt_id=4 | 结果集列数 2，1 条二进制行 |
| 18 | **COM_STMT_CLOSE** | stmt_id=4 | 无响应 |
| 19 | **COM_STMT_PREPARE** | `SELECT id FROM t WHERE id = ?` | PREPARE OK：stmt_id=5，**column_count=1**，param_count=1 |
| 20 | **COM_STMT_CLOSE** | stmt_id=5 | 无响应（关闭后再执行被 database/sql 客户端拦截，未发出 EXECUTE） |
| 21 | COM_QUERY | `SET unknown_setting = 1` | OK，warnings=1 |
| 22 | COM_QUERY | `SHOW WARNINGS` | 文本结果集 3 列 |
| 23 | COM_QUERY | `SELECT ... FROM information_schema.tables ...` | 文本结果集 3 列 |
| 24 | COM_QUIT | | |

序号 7–9 对应用例“SELECT 无参数”；10–12 对应“SELECT 带参数”；13–15 对应“PREPARE 结果列可见”；16–18 对应“EXECUTE 二进制结果行”；19–20 对应“关闭后再执行报错”。

## PREPARE 响应结果列数量

| 用例 | SQL | PREPARE OK 包十六进制 | statement id | PREPARE column_count | param_count | PREPARE 响应中的结果列定义 |
| --- | --- | --- | --- | --- | --- | --- |
| 无参数 | `SELECT id, name FROM t ORDER BY id` | `000100000002000000000000` | 1 | **2** | 0 | `id`、`name`（2 个） |
| 有参数 | `SELECT id, name FROM t WHERE id = ?` | `000200000002000100000000` | 2 | **2** | 1 | `id`、`name`（2 个） |
| 有参数（结果列可见） | `SELECT id, name FROM t WHERE id = ?` | `000300000002000100000000` | 3 | **2** | 1 | `id`、`name`（2 个） |
| 有参数（二进制行） | `SELECT id, name FROM t WHERE name = ?` | `000400000002000100000000` | 4 | **2** | 1 | `id`、`name`（2 个） |
| 有参数（关闭后再执行） | `SELECT id FROM t WHERE id = ?` | `000500000001000100000000` | 5 | **1** | 1 | `id`（1 个） |

结论：

- 客户端确实发出了 `COM_STMT_PREPARE`（0x16）、`COM_STMT_EXECUTE`（0x17）、`COM_STMT_CLOSE`（0x19）。五次 SELECT Prepare 都走 `COM_STMT_PREPARE`，没有一条 SELECT Prepare 退化成 `COM_QUERY`。
- 无参数 SELECT 的 PREPARE 响应结果列数为 2；有参数 SELECT（两列）的 PREPARE 响应结果列数为 2，单列有参数 SELECT 为 1。PREPARE 响应里的 column_count 与随后 PREPARE 阶段实际收到的结果列定义数量一致。
- PREPARE 响应和 EXECUTE 结果集已区分：PREPARE 响应首包是 OK 包（`0x00` 开头，12 字节）；EXECUTE 响应首包是单字节列数 `02`，其后的列定义属于执行结果集，未计入 PREPARE 列数。
- 未出现 `COM_STMT_RESET`。

## 认证信息

原始帧日志中认证阶段客户端应答只有一条记录，标记为已隐去，不含字节。原代理事件日志只记录登录用户名、库名、能力和插件名，不含认证应答。

## 原始日志

- `/workspace/ferrolap-m7-go-prepared-capture-logs/capture-events.jsonl`：原代理解析事件
- `/workspace/ferrolap-m7-go-prepared-capture-logs/capture-raw.jsonl`：原始帧（认证应答已隐去）
- `/workspace/ferrolap-m7-go-prepared-capture-logs/capture-decoded.json`：按命令解码结果
- `/workspace/ferrolap-m7-go-prepared-capture-logs/probe.run.log`、`probe-results.json`：探测输出

## 仍未覆盖的缺口

1. Connector/J、DBeaver：本机无 Java，未测，不能记为通过。
2. 未知 statement id 的服务端 1047：未测。关闭后再执行只看到客户端 `sql: statement is closed`，抓包中关闭后没有 EXECUTE。
3. `COM_STMT_RESET`：按要求不做。
4. `interpolateParams=true` 文本插值对照路径：未测。
5. 非 SELECT 的 Prepare、`COM_STMT_SEND_LONG_DATA`、游标 `COM_STMT_FETCH`：未测。
6. `ALTER TABLE ADD/DROP COLUMN`：按要求不做。
7. 本轮只在回环明文连接上抓包，未覆盖 TLS。
