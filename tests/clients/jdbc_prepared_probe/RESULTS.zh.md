# M7 Connector/J `useServerPrepStmts=true` 探测记录

> 本地探测，未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`，未注册 `DphypJoinReorder`。未测 DBeaver。此前 Go 驱动结论仍不是「默认配置已全部验收通过」。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `7a5ddce4633045931cd8d34df645b50de80647ee`（`m7-go-prepared-capture`） |
| 探测分支 | `m7-jdbc-prepared-probe` |
| 工作树 | `/workspace/ferrolap-m7-jdbc-prepared-probe` |
| `ferrolapd` 二进制 | 复用 `/opt/ferrolap/tmp/ferrolap-m7-go-prepared-probe-target/debug/ferrolapd`（来源：`/workspace/ferrolap-m7-go-prepared-probe` 构建；相对 `17294a3` 仅测试文件，相对 `7a5ddce` 无生产代码差异），sha256 `038ec342d6541e318af321eb7983163c30bad8c3bc2570120b28855eb29874b3`。本轮未重新构建 |
| 服务端监听 | `127.0.0.1:19040`（HTTP 关闭） |
| 抓包代理监听 | `127.0.0.1:53727`，上游 `127.0.0.1:19040`，仅回环 |
| JDK | Eclipse Temurin **25.0.5.1+2-LTS**（`OpenJDK25U-jdk_x64_linux_hotspot_25.0.5.1_2.tar.gz`），sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK** |
| Connector/J 8.4.0 | `mysql-connector-j-8.4.0.jar`，sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | `mysql-connector-j-9.7.0.jar`，sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK** |
| 客户端目录 | `/opt/ferrolap/tmp/ferrolap-m7-jdbc-clients`（地址与校验和来自 `tests/clients/fetch_clients.sh`，未测 26.10.0） |
| 连接串 | `sslMode=DISABLED&useServerPrepStmts=true&readOnlyPropagatesToServer=false` |
| 日志目录 | `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/` |
| 探测时间（Asia/Shanghai） | 2026-12-13 约 20:42–20:43 CST |

## 探测程序

路径：`tests/clients/jdbc_prepared_probe/`

- `PreparedProbe.java`：四条探测用例（无参数 / 有参数 SELECT 的 Prepare·执行·Close、结果列、关闭后再执行）
- `run_probe.sh`：本地启动辅助

## Connector/J 8.4.0 逐条结果

| 用例 | 结果 | 实际观察 |
| --- | --- | --- |
| SELECT 无参数 Prepare / 执行 / Close | 通过 | `rows=[1:alice,2:bob,3:carol]` |
| SELECT 带参数 Prepare / 执行 / Close | 通过 | `id=2 name=bob`（`WHERE id = ?`，参数 `2`） |
| PREPARE 结果列可见 | 通过 | `columns=[id/INT/nullable=true; name/VARCHAR/nullable=true] count=2`（驱动侧 ResultSetMetaData；PREPARE 响应列数见抓包） |
| 关闭后再执行报错 | 通过 | Close 后再执行得 `No operations allowed after statement closed.`（客户端拦截；未向服务端发关闭后的 EXECUTE） |

汇总：**4 通过 / 0 失败**。

## Connector/J 9.7.0 逐条结果

| 用例 | 结果 | 实际观察 |
| --- | --- | --- |
| SELECT 无参数 Prepare / 执行 / Close | 通过 | `rows=[1:alice,2:bob,3:carol]` |
| SELECT 带参数 Prepare / 执行 / Close | 通过 | `id=2 name=bob` |
| PREPARE 结果列可见 | 通过 | `columns=[id/INT/nullable=true; name/VARCHAR/nullable=true] count=2` |
| 关闭后再执行报错 | 通过 | `No operations allowed after statement closed.` |

汇总：**4 通过 / 0 失败**。

## 抓包摘要（两版本合计，2 条连接）

原始帧里看到：

- `COM_STMT_PREPARE` **8** 次
- `COM_STMT_EXECUTE` **6** 次
- `COM_STMT_CLOSE` **8** 次
- 无 `COM_STMT_RESET`

每个版本各 1 条连接，各 4 次 PREPARE / 3 次 EXECUTE / 4 次 CLOSE（关闭后再执行被客户端拦截，未发 EXECUTE）。

PREPARE OK 包给出的结果列数（按 SQL，两个版本相同）：

| SQL | column_count | param_count |
| --- | ---: | ---: |
| `SELECT id, name FROM t ORDER BY id` | **2** | 0 |
| `SELECT id, name FROM t WHERE id = ?` | **2** | 1 |
| `SELECT id, name FROM t WHERE id = ?`（结果列用例） | **2** | 1 |
| `SELECT id FROM t WHERE id = ?` | **1** | 1 |

认证应答字节未写入日志（原始帧中 2 条认证应答仅记长度与「认证应答字节，不记录」）。

## 原始输出

- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/probe-8.4.0.run.log`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/probe-9.7.0.run.log`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/probe-8.4.0-results.json`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/probe-9.7.0-results.json`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/capture-raw.jsonl`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/capture-events.jsonl`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/capture-decoded.json`
- `/workspace/ferrolap-m7-jdbc-prepared-probe-logs/client-checksums.txt`

## 结论边界

本轮只证明：在 `useServerPrepStmts=true` + `sslMode=DISABLED` 下，Connector/J **8.4.0** 与 **9.7.0** 对无参数/有参数 SELECT 发出了 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`，PREPARE 响应列数正确，探测用例通过。

**不要**写成「Connector/J 默认配置已全部验收通过」；也不要把未测的 26.10.0 或 DBeaver 记为通过。Go 驱动此前结论仍不是「默认配置已全部验收通过」。

## 仍未覆盖的缺口

1. **DBeaver**：本机未装，本轮明确未测、未下载。
2. **Connector/J 26.10.0**：非本片门禁，未测。
3. **`COM_STMT_RESET`**：按要求不做。
4. **未知 statement id 的服务端错误**：关闭后再执行只看到客户端拦截，抓包中关闭后无 EXECUTE。
5. **`useServerPrepStmts=false` 对照路径**：未测。
6. **非 SELECT 的 Prepare**、`COM_STMT_SEND_LONG_DATA`、游标 `COM_STMT_FETCH`：未测。
7. **`ALTER TABLE ADD/DROP COLUMN`**：按要求不做。
8. 本轮只在回环明文连接上抓包，未覆盖 TLS。
9. Go 驱动默认配置仍有此前记录的缺口，不能因本轮 JDBC 通过而写成已全部验收。
