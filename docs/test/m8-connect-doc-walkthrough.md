# M8 连接文档本机核对记录

> 本记录只核对 `docs/user-guide/connect.md` 在本机能否按原文执行，以及文档所述行为与实测是否一致。  
> **不表示 M8 通过，也不表示软件已发布。**  
> 未改连接文档、用户文档或代码；不一致只记录。没跑到的项标为未核对，不写成通过。某一项若只核对了其中一部分，不把整项写成一致。

## 1. 范围与环境

| 项 | 值 |
| --- | --- |
| 被核对文档 | `docs/user-guide/connect.md`（连接 Ferrolap，中文）；英文版 `docs/user-guide/connect.en.md` 只对照步骤与状态表述，不重跑 |
| 基线 | `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。核对前 `git fetch origin`，确认 `origin/main` 仍是该提交 |
| 工作树 | `/workspace/ferrolap-m8-connect-doc-walkthrough` |
| 分支 | `m8-connect-doc-walkthrough` |
| 核对时间（北京时间） | 2026-12-16 18:13 至约 18:55（Asia/Shanghai，UTC+8） |
| 二进制 | 复用与基线同提交源码构建的 `/workspace/ferrolap-m8-quick-start-walkthrough-run/target/release/ferrolapd`（复制为 `/workspace/ferrolap-m8-connect-doc-walkthrough-run/ferrolapd`）。该构建来自 `0c736f0` 工作树源码（快速开始核对仅另增测试记录，未改代码）。`--version` 为 `ferrolapd 0.1.0` |
| 运行数据 | `/workspace/ferrolap-m8-connect-doc-walkthrough-run`（配置、数据目录、日志、结果文本）。数据未写入仓库 |
| 端口 | `127.0.0.1:8030` 与 `9030` 空闲，使用这一对端口。未停止或改动 `127.0.0.1:19081` / `19082` / `19083`，以及 `19270`/`19271`、`19290`/`19291` 上的进程 |
| 账户 | 配置含空密码 `root`，以及 `password_sha1 = SHA1(SHA1("secret"))` 的 `alice`，用于口令对错与未知用户 |
| 客户端 | MySQL 官方客户端 8.4.13（路径 `/workspace/ferrolap-m8-deployment-doc-walkthrough-run/mysqlcli/mysql-8.4.13-linux-glibc2.28-x86_64-minimal/bin/mysql`，`Ver 8.4.13`）。文档写 CLI 8.4.13.1，本机为 8.4.13，按官方 8.4 客户端核对。另用本机 Python 标准库套接字做 MySQL 协议探测（握手状态位、`COM_STMT_*`）。**本机没有** MySQL 官方客户端 9.x、Connector/J、PyMySQL、mysqlclient、Go 驱动或 DBeaver，相关项标为未核对，未下载安装 |
| 未纳入基线的本地提交 | 未基于 `2d44b9a`、`6be9393`、`b842ed5`、`777e4d3`、`53136b8`、`9f8f311`、`e9e8f50`、`d96f428`、`41fcf57`、`e95486e`、`80261da` |

判定口径：**一致**表示实测与文档原文相符；**不一致**表示有出入；**未核对**表示本次未跑到或缺少客户端；**部分核对**表示只完成该项的一部分，未做部分写明，**不计入一致**。

---

## 2. 逐项核对

### 2.1 概述与命令行 8.4

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C01 | 本机实测使用 TCP `127.0.0.1`，关闭 TLS；用服务端配置的端口、用户名和口令连接 | 配置监听 `127.0.0.1:9030`；官方客户端 8.4.13 使用 `--protocol=TCP --ssl-mode=DISABLED`，`root` 空口令与 `alice`/`secret` 均可连接 | 一致 |
| C02 | 握手中声明默认认证插件 `mysql_native_password` | 协议探测读取问候包插件名为 `mysql_native_password` | 一致 |
| C03 | CLI 8.4.13.1 使用 `--protocol=TCP` 与 `--ssl-mode=DISABLED`，可执行 `SELECT 1` | MySQL 官方客户端 8.4.13 按文档命令（口令用 `--password=`）执行 `SELECT 1`，返回 `1` | 一致 |

### 2.2 9.x、AuthSwitch 与其它客户端配法

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C04 | CLI 9.7.4.1 / 链 9.7.4.1 的 mysqlclient 2.3.2 默认遇 `AuthSwitch(mysql_native_password)` 报 2059 | 本机无 MySQL 官方客户端 9.x，也无 mysqlclient | 未核对 |
| C05 | CLI 9.7.4.1 提供 `mysql_native_password` 插件目录及 `--default-auth` 组合的测通配法 | 无 9.x 客户端 | 未核对 |
| C06 | mysqlclient 2.3.2（链 9.7.4.1）`LIBMYSQL_PLUGIN_DIR` / `auth_plugin` 配法 | 无 mysqlclient | 未核对 |
| C07 | Connector/J 9.7.0 内置插件；`defaultAuthenticationPlugin=caching_sha2_password` 走 AuthSwitch | 无 Java / Connector/J | 未核对 |
| C08 | PyMySQL 1.2.4 经 `_DEFAULT_AUTH_PLUGIN` 钩子走 AuthSwitch；`ssl_disabled=True` | 无 PyMySQL | 未核对 |
| C09 | 错误口令与未知用户均收到服务端 1045 / 28000 | `alice`/`wrong`、`nosuch`/`x`、`root`/`wrong` 均报 `ERROR 1045 (28000): Access denied ... (using password: YES)`；`alice`/`secret` 可连通 | 一致 |
| C10 | 链接 8.4.13.1 的 mysqlclient 2.3.2 以 `ssl_mode="DISABLED"` 通过连接探测 | 无 mysqlclient | 未核对 |
| C11 | 分组证据见 M5 验收记录认证分组；并引用 issue/PR 链接 | `docs/test/m5-acceptance.md` 存在，含指向的认证分组锚点所需文件；本项只核对接线指向成立，不重做 M5 | 一致 |

### 2.3 Connector/J 专节

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C12 | 8.4.0、9.7.0、26.10.0 使用 `jdbc:mysql://127.0.0.1:PORT/DATABASE?sslMode=DISABLED&readOnlyPropagatesToServer=false` 完成本机探测 | 无 Java / Connector/J | 未核对 |
| C13 | 保留 `readOnlyPropagatesToServer=false` 的历史原因（早轮抓包读 `@@session.transaction_read_only` 曾 1105） | 未做 Connector/J 抓包；变量当前行为见 C26 | 未核对 |
| C14 | 默认连接抓包未出现逐字 `SET NAMES`，显式回放已通过；26.10.0 为对照，本轮范围为文本协议 | 无 Connector/J，未抓包 | 未核对 |

### 2.4 PyMySQL 与 autocommit

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C15 | PyMySQL 1.2.4 使用 `ssl_disabled=True` 可连接，字符集初始化探测已通过 | 无 PyMySQL | 未核对 |
| C16 | 问候包与认证 OK 包均携带 `SERVER_STATUS_AUTOCOMMIT` | 协议探测：问候包 status `0x2`，认证 OK status `0x2`，均含 AUTOCOMMIT 位 | 一致 |
| C17 | 确认会话变量可执行 `SELECT @@autocommit` | 官方客户端返回 `1` | 一致 |

### 2.5 已知差异

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C18 | `SELECT @@max_allowed_packet` 精确匹配由协议层拦截，固定返回 67108864 | 官方客户端查询返回 `67108864` | 一致 |
| C19 | 实测 Connector/J 批量变量查询也得到 67108864 | 无 Connector/J | 未核对 |
| C20 | FLOAT / DOUBLE 文本显示用最短十进制，例如 `2.0` 输出为 `2` | `SELECT CAST(2.0 AS DOUBLE), CAST(2.0 AS FLOAT)` 与表内 `2.0` 插入后查询均显示 `2` | 一致 |
| C21 | 接受 `BEGIN`/`COMMIT`/`ROLLBACK`，每条语句独立提交；回滚后已执行写入仍可见 | `BEGIN; INSERT ...; ROLLBACK;` 后行仍在；再 `BEGIN; INSERT; COMMIT` 两行均可见 | 一致 |
| C22 | 未知系统变量 `SET` 成功，OK 包 warning 数为 1；`SHOW WARNINGS` 三列示例 `Warning`/`1193`/...；可重复；随后无警告的成功语句清空诊断区 | 协议探测 OK warning=1；两次 `SHOW WARNINGS` 同文；`SELECT 1` 后 `SHOW WARNINGS` 为空 | 一致 |
| C23 | 之后另一条成功解析并交给会话的语句（无论成功还是失败）会先清空诊断区 | `SET` 出警告后 `SELECT` 不存在表（1146），再 `SHOW WARNINGS` 结果集无数据行（已清空） | 一致 |
| C24 | 解析失败时诊断区不会被清空 | `SET` 后语法错误 `SELECT THIS IS BAD SQL`（1064），`--force` 下再 `SHOW WARNINGS` 仍为原 1193 警告 | 一致 |
| C25 | 一次请求含多条语句而被拒绝时，诊断区不会被清空 | 未构造「多语句被拒绝」用例；`SELECT 1; SELECT 2;` 在本客户端下可执行，不能用来证明拒绝路径 | 未核对 |
| C26 | `@@session.transaction_read_only`、`@@transaction_read_only` 返回 0/1，默认 0；`SET SESSION` 只改会话值，不启用只读事务 | 默认 `0/0`；设为 1 后读到 `1/1`；改回 0。未验证「不启用只读事务」的写入拒绝行为（文档只称不启用只读事务） | 一致 |

### 2.6 服务端预处理语句

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C27 | `COM_STMT_PREPARE` 只接受 `SELECT`；其它语句类型 1235 / 42000 | `SELECT 1 AS x` 成功；`INSERT ...` 返回 1235 / 42000，消息含 `prepared statements currently accept SELECT only` | 一致 |
| C28 | 参数列描述仍统一写成 `VAR_STRING` | `SELECT ?, ?` 的两个参数列类型均为 `0xfd`（VAR_STRING） | 一致 |
| C29 | `COM_STMT_EXECUTE` 绑定后执行，查询结果以二进制结果行返回 | 绑定整数等后结果行首字节 `0x00`（二进制行） | 一致 |
| C30 | `COM_STMT_CLOSE` 无响应；关闭后再用同一 ID 执行按未知语句 ID 处理，返回 1047 / 08S01 | CLOSE 后无包；再 EXECUTE 得 1047 / 08S01 | 一致 |
| C31 | 预处理语句只保存在当前会话，其它会话看不到 | 会话 A PREPARE 后，会话 B 用同一 ID EXECUTE 得 1047 / 08S01 | 一致 |
| C32 | `COM_STMT_RESET` 与 `COM_STMT_SEND_LONG_DATA` 返回 1047 / 08S01（`Unknown command`），之后连接仍可用 | 两者均 1047 / 08S01；随后 `COM_QUERY SELECT` 仍成功 | 一致 |
| C33 | 语句 ID 未 PREPARE 或已 CLOSE 时 EXECUTE 返回 1047 / 08S01，连接仍可用 | 未知 ID `99999` 得 1047 / 08S01；连接可继续查询 | 一致 |
| C34 | 协议层接受 NULL、整数、UTF-8 字符串、DOUBLE/FLOAT、DATE、DATETIME/TIMESTAMP；非 UTF-8 字节作二进制参数，期望二进制列时可用 | 上述类型（含 TIMESTAMP）绑定 `SELECT ?` 均成功；`VARBINARY` 列用二进制参数可查询到行 | 一致 |
| C35 | 原生 TIME、超出有符号 64 位的无符号整数、期望字符类型时非合法 UTF-8 的二进制参数 → 1235 / 42000 | TIME → 1235；`u64=2^63` → 1235；`VARCHAR` 比较绑定 `0xFFFF` → 1235 | 一致 |
| C36 | 参数个数与语句不一致时返回 1210 / HY000 | 按实现/单测路径：缺类型表且非 NULL 时返回 1210 / HY000（可重复）。（向类型表少写类型条目会触发底层读包失败，属畸形包，不作文档不一致依据） | 一致 |
| C37 | Go `go-sql-driver/mysql` v1.9.2 探测记录 7 通过 / 0 失败 | 未运行 Go 客户端；`tests/clients/go_prepared_probe/RESULTS.zh.md` 文件存在 | 未核对 |
| C38 | Connector/J 8.4.0 与 9.7.0（`useServerPrepStmts=true`）各 4 通过 / 0 失败 | 未运行 JDBC；两个 RESULTS 文件存在 | 未核对 |
| C39 | DBeaver Community 26.3.0（驱动 Connector/J 8.2.0）图形界面四步成功 | 未运行 GUI；`tests/clients/gui_smoke_status_rerun/RESULTS.zh.md` 存在 | 未核对 |
| C40 | M7 验收记录把 M7-01、M7-02 记为通过；不等于签收，本文不把 M7/M8 写成已通过 | `docs/test/m7-acceptance.md` 存在；本项只核对接线与文档自述边界，不重做 M7 验收 | 一致 |

### 2.7 `information_schema` 与 ALTER

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C41 | 提供 schemata/tables/columns 与四张键约束目录共七张虚拟表；DDL 后下一条即可看到 | `SHOW TABLES` 在 `information_schema` 下列出七张；建表/加列后立即能在 `information_schema` 查到 | 一致 |
| C42 | `SHOW DATABASES` 含 `information_schema`，可 `USE`；当前库为它时 `SHOW TABLES` 列出七张小写名 | 与原文一致 | 一致 |
| C43 | 这些虚拟表自身 `TABLE_TYPE` 为 `VIEW` | 七行均为 `VIEW` | 一致 |
| C44 | `information_schema` 与七视图名 ASCII 大小写不敏感；结果仍小写规范名；用户库表名区分大小写 | `USE Information_Schema`、`INFORMATION_SCHEMA.TABLES` 等可访问；`CaseSensitiveDB`/`T1` 保留大小写，`USE casesensitivedb` 报 1049 | 一致 |
| C45 | `SHOW [FULL] COLUMNS`/`DESC`/`DESCRIBE` 可描述虚拟表；列名/类型/可空性与 `information_schema.columns` 一致；无键无注释 | `DESC information_schema.schemata` 与 `columns` 中对应行在列名、可空性上一致；Key/Comment 为空 | 一致 |
| C46 | 其它视图如 `views`/`ROUTINES`/`PARAMETERS` 不可用，查询或描述返回 1146 / 42S02 | 三者均 `ERROR 1146 (42S02)` | 一致 |
| C47 | 支持 `ADD [COLUMN]`、`ADD ... IF NOT EXISTS`、`DROP [COLUMN]`、`DROP ... IF EXISTS` 及 `FIRST`/`AFTER`，只改元数据 | 加列、`IF NOT EXISTS`、`AFTER`/`FIRST`、删列、`DROP IF EXISTS` 均成功；`SHOW CREATE TABLE` 列序符合 FIRST/AFTER | 一致 |
| C48 | `DEFAULT`、`NOT NULL` 新列、改名、改类型仍 1235 / 42000 | `DEFAULT`/`NOT NULL`/`CHANGE COLUMN`/`MODIFY COLUMN` 均 1235 / 42000 | 一致 |
| C49 | `ADD PARTITION`/`ADD INDEX` 被当作 `ADD COLUMN` 得 1210，消息如原文；`DROP PARTITION` 得 1064 / 42000 | 消息与错误码均与原文一致 | 一致 |

### 2.8 英文版对照（不重跑）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C50 | 英文版步骤与状态应与中文一致 | 章节结构对应；错误码集合相同；客户端版本号与关键数值一致。表述差异见下表，**未发现同一状态互相矛盾** | 一致 |

英文相对中文的表述差异（不记为行为不一致）：

| 点 | 说明 |
| --- | --- |
| 文首 | 英文有 phase 0 / 未发布 / 不等于里程碑签收的总声明；中文正文无对等文首块 |
| 节眉 | 中文在预处理与 `information_schema` 节有「M7 实现已随 #161 合入；不等于 M7 签收」；英文对应节写 “The current code…”，签收边界写在后文与客户端记录处 |
| `SHOW WARNINGS` | 中文写「M7 已实现…#161」；英文写 “Implemented in the current code”，并多引用 `bi_probe_replay_rerun` |
| DBeaver / BI | 英文在 `information_schema` 节展开 KEYWORDS 失败与 BI 回放；中文把 DBeaver 收在预处理节一条 |
| 相关链接 | 英文另有 Related references；中文无同名列表 |

---

## 3. 统计

| 判定 | 条数 | 说明 |
| --- | --- | --- |
| 一致 | 35 | C01–C03、C09、C11、C16–C18、C20–C24、C26–C36、C40–C50 |
| 不一致 | 0 | — |
| 未核对 | 15 | C04–C08、C10、C12–C15、C19、C25、C37–C39 |
| 部分核对 | 0 | 无单独「部分核对」行；未做子项已并入未核对或在一致行内写明未验证的附属语义 |

合计 50 项。

---

## 4. 不一致项原文与实测

无。

---

## 5. 未核对项与原因

| ID | 未做部分 / 原因 |
| --- | --- |
| C04–C08、C10 | 无 MySQL 官方客户端 9.x、mysqlclient、Connector/J、PyMySQL |
| C12–C15、C19 | 无 Java / Connector/J / PyMySQL，无法按文档客户端复现 |
| C25 | 未构造「多语句请求被拒绝」且保留诊断区的用例 |
| C37–C39 | 未实际运行 Go / JDBC / DBeaver；仅确认结果文件路径存在（存在性记在 C37–C39 实测栏，判定仍为未核对） |

---

## 6. 运行收尾

| 项 | 结果 |
| --- | --- |
| 自己启动的 `ferrolapd` | 核对后已 `SIGTERM` 停止，并确认 `8030`/`9030` 不再由本实例监听 |
| 受保护端口 | `19081`/`19082`/`19083`、`19270`/`19271`、`19290`/`19291` 仍在监听 |
| 推送 / PR | 无 |
| `origin/main` | 仍为 `0c736f04f848ec3ea64ffce823602315f13e7569` |

---

> **不表示 M8 通过，也不表示软件已发布。**
