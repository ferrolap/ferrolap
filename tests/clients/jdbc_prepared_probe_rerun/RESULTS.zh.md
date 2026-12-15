# M7-02 JDBC 预处理生命周期探测 — 本地重跑记录

> **本地重跑，只记录。** 未推送、未开 PR、未开 CI。未改生产代码、依赖 pin、`deny.toml`、`.github`、opensrv pin。未改旧目录 `tests/clients/jdbc_prepared_probe/`，未改 `docs/test/m7-acceptance.md`。
>
> **这是 Connector/J 8.4.0 与 9.7.0 的预处理生命周期四条用例本地重跑，不是客户端验收。不把 M7-02 或 M7 写成通过，也不把 Connector/J 写成已全部验收通过。** 本轮不重做类型矩阵，不做非 SELECT 的 Prepare、`COM_STMT_SEND_LONG_DATA`、游标、`COM_STMT_RESET`。

## 环境

| 项 | 值 |
| --- | --- |
| 基线提交 | `4277922feecbb7c9c5e6a9d1ecf72cfbc8782dcc`（`m7-acceptance-bi-probe-rerun`） |
| 重跑分支 | `m7-jdbc-prepared-rerun` |
| 工作树 | `/workspace/ferrolap-m7-jdbc-prepared-rerun` |
| 构建目录 | `/opt/ferrolap/tmp/ferrolap-m7-jdbc-prepared-rerun-target`（新建，未复用旧二进制） |
| 构建来源 | 本工作树 `4277922feecbb7c9c5e6a9d1ecf72cfbc8782dcc`，`cargo build -p ferrolap-server --bin ferrolapd --locked --offline`；`CARGO_HOME=/opt/ferrolap/cargo-home`；toolchain 1.100.0 |
| `ferrolapd` | `/opt/ferrolap/tmp/ferrolap-m7-jdbc-prepared-rerun-target/debug/ferrolapd`，sha256 `306f074c7437fa04f46646861dd9dbf0da2d64eecbbbd55fb938662ad234505d`（见 `binary.sha256`、`build-source-commit.txt`） |
| 服务端监听 | `127.0.0.1:19073`（HTTP 关闭） |
| 抓包代理 | `tests/clients/go_prepared_probe/capture_raw_frames.py`（基于 `tests/clients/capture_proxy.py`）；8.4.0：`127.0.0.1:33779`，9.7.0：`127.0.0.1:49057`，均转发到 `19073` |
| JDK | Eclipse Temurin 25.0.5.1+2-LTS（`OpenJDK25U-jdk_x64_linux_hotspot_25.0.5.1_2.tar.gz`），sha256 `760f91b22c3efc9bd1b64ff950598231be82928cc807e30691a0e7a2995a62c0`，校验 **OK** |
| Connector/J 8.4.0 | sha256 `d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5`，校验 **OK** |
| Connector/J 9.7.0 | sha256 `0353648eaa1c91e0f4020c959abf756bc866ffd583df22ae6b6f6e0cbd43eb44`，校验 **OK**（见 `client-checksums.txt`） |
| 连接串 | `jdbc:mysql://127.0.0.1:<代理端口>/?sslMode=DISABLED&useServerPrepStmts=true&readOnlyPropagatesToServer=false&connectTimeout=10000&socketTimeout=30000`，与旧探测相同 |
| 旧探测基线 | `tests/clients/jdbc_prepared_probe/`，基线 `7a5ddce`，早于预处理参数类型实现 |
| 仓库外日志 | `/workspace/ferrolap-m7-jdbc-prepared-rerun-logs/`（原始帧、ferrolapd.log、配置） |
| 重跑时间（Asia/Shanghai） | 2026-12-14 19:36 CST |

## 程序

- `PreparedProbe.java`：从 `tests/clients/jdbc_prepared_probe/PreparedProbe.java` 逐字节复制（`cmp` 相同），用例、建库 `m7_jdbc_probe`、建表 `t (id INT, name VARCHAR(32))` 和三行数据不变。
- `run_probe.sh`：单文件启动辅助。
- `PrepPropCheck.java`：单独一条连接，只读取 `useServerPrepStmts`，不执行用例。
- `decode_capture.py`：把原始帧整理成按连接、按顺序的命令清单，并统计服务端 ERR 包。
- `unknown_stmt_probe.py`：附加探测，见下文；不是四条用例本身。

## `useServerPrepStmts`

| 版本 | 连接串是否写入 | 驱动默认值 | 连接后实际值 |
| --- | --- | --- | --- |
| 8.4.0 | 是（`useServerPrepStmts=true`） | `false` | `true` |
| 9.7.0 | 是（`useServerPrepStmts=true`） | `false` | `true` |

- 驱动默认值从不含该属性的连接串调用 `Driver.getPropertyInfo` 读取，并与驱动 `PropertyDefinitions` 中登记的默认值核对，两处都是 `false`。
- 注意：对**已写入**该属性的连接串调用 `getPropertyInfo`，返回的是连接串中的值 `true`，不是驱动默认值。
- 连接后实际值从连接对象的属性集读取 `useServerPrepStmts` 得到 `true`。见 `prop-8.4.0.json`、`prop-9.7.0.json`。
- 抓包侧印证：四条用例的 SELECT 都经 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE`，没有把带 `?` 的 SELECT 作为文本 `COM_QUERY` 发出。

## Connector/J 8.4.0 逐条结果

| 用例 | 结果 | 实际观察 |
| --- | --- | --- |
| SELECT 无参数 Prepare / 执行 / Close | 通过 | `rows=[1:alice,2:bob,3:carol]` |
| SELECT 带参数 Prepare / 执行 / Close | 通过 | `id=2 name=bob`（`WHERE id = ?`，参数 `2`） |
| PREPARE 结果列可见 | 通过 | `columns=[id/INT/nullable=true; name/VARCHAR/nullable=true] count=2`（驱动侧 ResultSetMetaData） |
| 关闭后再执行 | 通过 | Close 后再执行得 `No operations allowed after statement closed.`（客户端拦截，见抓包） |

汇总：**4 通过 / 0 失败**。

## Connector/J 9.7.0 逐条结果

| 用例 | 结果 | 实际观察 |
| --- | --- | --- |
| SELECT 无参数 Prepare / 执行 / Close | 通过 | `rows=[1:alice,2:bob,3:carol]` |
| SELECT 带参数 Prepare / 执行 / Close | 通过 | `id=2 name=bob` |
| PREPARE 结果列可见 | 通过 | `columns=[id/INT/nullable=true; name/VARCHAR/nullable=true] count=2` |
| 关闭后再执行 | 通过 | `No operations allowed after statement closed.`（客户端拦截，见抓包） |

汇总：**4 通过 / 0 失败**。

## 与旧记录逐字段比较

旧记录：`tests/clients/jdbc_prepared_probe/probe-8.4.0-results.json`、`probe-9.7.0-results.json`、`probe-*.run.log`、`RESULTS.zh.md`。

结果 JSON（每个版本 22 个叶子字段）：

| 字段 | 8.4.0 | 9.7.0 |
| --- | --- | --- |
| `driver` | 相同 | 相同 |
| `useServerPrepStmts` | 相同（`true`） | 相同（`true`） |
| `sslMode` | 相同（`DISABLED`） | 相同（`DISABLED`） |
| `url` | **不同**：仅代理端口 `53727` → `33779` | **不同**：仅代理端口 `53727` → `49057` |
| `pass` / `fail` | 相同（4 / 0） | 相同（4 / 0） |
| 四条用例的 `name`、`pass`、`detail`、`observe` | 全部相同 | 全部相同 |

运行日志：

- 把代理端口归一化并去掉 `wrote <路径>` 行后，本轮 `probe-*.stdout` 与旧 `probe-*.run.log` 内容相同。
- 旧 `probe-*.run.log` 每份是同一段输出重复两遍（38 行），原因是标准输出被重定向进了程序自己写入的 `PROBE_LOG` 文件。本轮 `probe-*.run.log` 只含程序写入的一份（19 行），标准输出另存为 `probe-*.stdout`（38 行，含重复）。这是日志收集方式差异，不是探测结果差异。

`RESULTS.zh.md` 逐条结论：旧记录两个版本四条用例均通过，观察值与本轮相同。环境差异：旧记录的 `ferrolapd` 复用了 `7a5ddce` 时期的二进制（sha256 `038ec342…74b3`，旧记录写明未重新构建）；本轮从 `4277922` 重新构建。

## 抓包摘要

详见 `CAPTURE.zh.md`。每个版本的探测连接各有 `COM_STMT_PREPARE` 4 次、`COM_STMT_EXECUTE` 3 次、`COM_STMT_CLOSE` 4 次，与旧记录一致；两个版本抓包中服务端 ERR 包均为 0。「关闭后再执行」仍只是客户端拦截：`COM_STMT_CLOSE` 之后、`COM_QUIT` 之前没有 `COM_STMT_EXECUTE`。

## 附加记录：服务端对未知 / 已关闭 statement id 的响应

**这不是四条生命周期用例本身。** 不经 Connector/J，用最小协议客户端 `unknown_stmt_probe.py` 直接连接，未改驱动或生产代码。结果见 `unknown-stmt-result.json`、`capture-unknown-stmt-decoded.txt`。

| 步骤 | 服务端响应 |
| --- | --- |
| `COM_INIT_DB m7_jdbc_probe` | OK |
| `COM_STMT_EXECUTE` 从未 prepare 过的 statement id 9999 | ERR 1047，SQLSTATE `08S01`，`Unknown command` |
| `COM_STMT_PREPARE SELECT id FROM t WHERE id = ?` | PREPARE OK，statement id 1，column_count 1，param_count 1 |
| `COM_STMT_CLOSE` statement id 1 | 无响应（协议规定） |
| `COM_STMT_EXECUTE` 已关闭的 statement id 1 | ERR 1047，SQLSTATE `08S01`，`Unknown command` |
| `COM_QUERY SELECT 1` | 正常返回结果集（1 列，值 `1`），连接仍可用 |

观察：服务端把未知或已关闭 statement id 的 `COM_STMT_EXECUTE` 当作未知命令处理，返回 1047 / `08S01` / `Unknown command`。仓库中 `crates/ferrolap-protocol-mysql/tests/mysql_auth.rs` 的用例「登录后未支持的命令返回_1047_且连接仍可用」对「未知编号的 COM_STMT_EXECUTE」也断言 1047 / `08S01`，说明这是当前已有测试固定下来的行为；SQLSTATE `08S01` 是否合适留待评审判断，本轮不改实现，也不据此判定缺陷。

## 失败项

无。两个版本四条用例均为通过，抓包中无服务端 ERR 包，`ferrolapd` 日志无 panic。

## 结论边界

本轮只记录：在 `4277922` 重新构建的 `ferrolapd` 上，`useServerPrepStmts=true` + `sslMode=DISABLED` 时，Connector/J 8.4.0 与 9.7.0 的四条生命周期用例结果与旧记录一致，并经 `COM_STMT_PREPARE` / `COM_STMT_EXECUTE` / `COM_STMT_CLOSE`。

**不把 M7-02 或 M7 写成通过，不把 Connector/J 写成已全部验收通过。**

## 仍未覆盖

1. DBeaver 与其他图形客户端：未测。
2. 非 SELECT 的 Prepare、`COM_STMT_SEND_LONG_DATA`、游标、`COM_STMT_RESET`：按要求本轮不做。
3. `useServerPrepStmts=false` 对照路径：未测。
4. 类型矩阵：本轮按要求不重做。
5. 只在回环明文连接上抓包，未覆盖 TLS。
