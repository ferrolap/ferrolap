# M8 连接文档本机核对记录

> 本记录只核对 `docs/user-guide/connect.md` 在本机能否按原文执行，以及文档所述行为与实测是否一致。  
> **不表示 M8 通过，也不表示软件已发布。**  
> 未改连接文档、用户文档或代码；不一致只记录。没跑到的项标为未核对，不写成通过。某一项若只核对了其中一部分，标为部分核对或未核对，**不把整项写成一致**。

## 1. 范围与环境

| 项 | 值 |
| --- | --- |
| 被核对文档 | `docs/user-guide/connect.md`（连接 Ferrolap，中文）；英文版 `docs/user-guide/connect.en.md` 只对照步骤与状态表述，不重跑 |
| 基线 | `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。核对前 `git fetch origin`，确认 `origin/main` 仍是该提交 |
| 工作树 | `/workspace/ferrolap-m8-connect-doc-walkthrough` |
| 分支 | `m8-connect-doc-walkthrough` |
| 核对时间（北京时间） | 2026-12-16 18:13 至 18:25（Asia/Shanghai，UTC+8） |
| 二进制 | `/workspace/ferrolap-m8-connect-doc-walkthrough-run/ferrolapd`（复制自 quick-start 在 `0c736f0` 源码上的 release 构建）。`--version` 为 `ferrolapd 0.1.0` |
| 运行数据 | `/workspace/ferrolap-m8-connect-doc-walkthrough-run`（配置、数据目录、日志、探测输出）。数据未写入仓库 |
| 端口 | `127.0.0.1:8030` 与 `9030`。未停止或改动 `127.0.0.1:19081` / `19082` / `19083`，以及 `19270`/`19271`、`19290`/`19291` |
| 账户 | 空密码 `root`；`alice` 口令 `secret`（`password_sha1 = SHA1(SHA1(password))`） |
| 客户端（本机已有，未新装） | 见下表 |
| 未纳入基线的本地提交 | 未基于 `2d44b9a`、`6be9393`、`b842ed5`、`777e4d3`、`53136b8`、`9f8f311`、`e9e8f50`、`d96f428`、`41fcf57`、`e95486e`、`80261da` |

### 1.1 本机客户端

| 客户端 | 路径 / 依据 |
| --- | --- |
| MySQL 官方客户端 8.4.13 | `/workspace/ferrolap-m8-deployment-doc-walkthrough-run/mysqlcli/mysql-8.4.13-linux-glibc2.28-x86_64-minimal/bin/mysql`（文档写 8.4.13.1） |
| Connector/J 8.4.0 | `/opt/ferrolap/tmp/ferrolap-m7-jdbc-clients/dl/mysql-connector-j-8.4.0.jar`；Java `/opt/ferrolap/tmp/ferrolap-m7-jdbc-clients/jdk-25.0.5.1+2/bin/java`（OpenJDK 25.0.5.1） |
| Connector/J 9.7.0 | `/opt/ferrolap/tmp/ferrolap-m7-jdbc-clients/dl/mysql-connector-j-9.7.0.jar` |
| Connector/J 8.2.0 | `/home/box/.local/share/DBeaverData/drivers/maven/maven-central/com.mysql/mysql-connector-j-8.2.0.jar`（供 DBeaver；本次未做 GUI） |
| PyMySQL | venv `/workspace/ferrolap-m8-troubleshooting-doc-run/venv`：`importlib.metadata.version('PyMySQL')=1.2.4`，`pymysql.VERSION_STRING='1.2.4'`，`VERSION=(1,2,4,'final')`；`pymysql.__version__` 显示 `2.2.8`，**以元数据与 VERSION_STRING 为准记为 1.2.4** |
| Go `go-sql-driver/mysql` v1.9.2 | Go `/usr/local/bin/go`（go1.27.3）；模块 `/opt/ferrolap/tmp/gopath/pkg/mod/github.com/go-sql-driver/mysql@v1.9.2`；探测脚本 `tests/clients/go_prepared_probe` |
| DBeaver 26.3.0 | `/opt/ferrolap/tmp/ferrolap-m7-gui-smoke/dbeaver`（`dbeaver -help` 显示 DBeaver 26.3.0） |
| MySQL 官方客户端 9.x / mysqlclient | **本机未找到**可执行的 9.x `mysql` 或已安装的 mysqlclient（`MySQLdb`），相关项保持未核对 |

判定口径：**一致**＝整项实测与原文相符；**不一致**＝有出入；**未核对**＝未跑到或缺少客户端/环境；**部分核对**＝只完成一部分（单列统计，**不计入一致**）。

---

## 2. 逐项核对

### 2.1 概述与命令行 8.4

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C01 | 本机实测使用 TCP `127.0.0.1`，关闭 TLS；用服务端配置的端口、用户名和口令连接 | 监听 `127.0.0.1:9030`；官方客户端 8.4.13 与 `root`/空口令、`alice`/`secret` 可连 | 一致 |
| C02 | 握手中声明默认认证插件 `mysql_native_password` | 协议探测问候包插件名为 `mysql_native_password` | 一致 |
| C03 | CLI 8.4.13.1 使用 `--protocol=TCP` 与 `--ssl-mode=DISABLED`，可执行 `SELECT 1` | MySQL 官方客户端 8.4.13 按文档命令成功返回 `1` | 一致 |

### 2.2 9.x、AuthSwitch 与其它客户端配法

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C04 | CLI 9.7.4.1 / 链 9.7.4.1 的 mysqlclient 默认遇 AuthSwitch 报 2059 | 再查仍无 MySQL 官方客户端 9.x 可执行文件 | 未核对 |
| C05 | CLI 9.7.4.1 提供插件目录及 `--default-auth` 组合 | 无 9.x 客户端 | 未核对 |
| C06 | mysqlclient 2.3.2（链 9.7.4.1）配法 | 无已安装 mysqlclient（`MySQLdb`） | 未核对 |
| C07 | Connector/J 9.7.0 内置插件；URL 加 `defaultAuthenticationPlugin=caching_sha2_password` 走 AuthSwitch 并测通 | 9.7.0 用该参数连接 `root` 成功 `SELECT 1`；错误口令 `alice`/`wrong` 得 1045/28000 | 一致 |
| C08 | PyMySQL 1.2.4 经 `_DEFAULT_AUTH_PLUGIN` 钩子强制首包 `caching_sha2_password`，`ssl_disabled=True` | 钩子存在；设置后可连并 `SELECT 1`；错误口令 1045。版本依据见 §1.1 | 一致 |
| C09 | 错误口令与未知用户均 1045 / 28000 | 官方客户端与 Connector/J、PyMySQL 均观察到 1045/28000 | 一致 |
| C10 | 链接 8.4.13.1 的 mysqlclient 2.3.2 以 `ssl_mode="DISABLED"` 通过连接探测 | 无 mysqlclient | 未核对 |
| C11 | 分组证据见 M5 验收记录认证分组 | `docs/test/m5-acceptance.md` 存在；本项只核对接线指向成立 | 一致 |

### 2.3 Connector/J 专节

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C12 | 8.4.0、9.7.0 和 26.10.0 使用 `jdbc:mysql://127.0.0.1:PORT/DATABASE?sslMode=DISABLED&readOnlyPropagatesToServer=false` | **8.4.0、9.7.0** 用该 URL 连接成功。本机**没有** Connector/J **26.10.0** JAR，该版本未跑 | 部分核对 |
| C13 | 保留 `readOnlyPropagatesToServer=false`，因早轮抓包读 `@@session.transaction_read_only` 曾返回 1105 | 当前用该参数连接后查询返回 0/1，可 `SET SESSION`。**早轮 1105 抓包未复现、未核** | 部分核对 |
| C14 | 默认连接抓包中未出现逐字 `SET NAMES`，显式回放已通过 | Connector/J 8.4.0/9.7.0 开启 `profileSQL`：默认建连未见 `SET NAMES`（仅见 `SET autocommit=1`）；显式 `SET NAMES utf8mb4` 成功 | 一致 |

### 2.4 PyMySQL 与 autocommit

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C15 | PyMySQL 1.2.4 使用 `ssl_disabled=True` 可连接，字符集初始化探测已通过 | 1.2.4（见 §1.1）`ssl_disabled=True` 连接成功；`SHOW VARIABLES LIKE 'character_set%'` 可读 | 一致 |
| C16 | 问候包与认证 OK 包均携带 `SERVER_STATUS_AUTOCOMMIT` | 协议探测问候包与认证 OK 的 status 均为 `0x2`（含 AUTOCOMMIT） | 一致 |
| C17 | 确认会话变量可执行 `SELECT @@autocommit` | 官方客户端返回 `1`；PyMySQL 连接后可读（本次为 `0`，符合驱动在服务端声明 AUTOCOMMIT 后可能调整会话的行为） | 一致 |

### 2.5 已知差异

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C18 | `SELECT @@max_allowed_packet` 固定返回 67108864 | 官方客户端与 Connector/J 均返回 67108864 | 一致 |
| C19 | Connector/J 批量变量查询也得到 67108864 | `SELECT @@max_allowed_packet, @@autocommit`（8.4.0/9.7.0）中 `max_allowed_packet=67108864` | 一致 |
| C20 | FLOAT / DOUBLE 最短十进制，`2.0`→`2` | 官方客户端查询显示 `2` | 一致 |
| C21 | `BEGIN`/`COMMIT`/`ROLLBACK` 每条独立提交；回滚后写入仍可见 | `ROLLBACK` 后插入行仍在 | 一致 |
| C22 | 未知变量 `SET` 成功，OK warning=1；`SHOW WARNINGS` 可重复；随后无警告成功语句清空诊断区 | 协议与官方客户端均符合 | 一致 |
| C23 | 成功解析并交给会话的失败语句也会先清空诊断区 | 警告后查不存在表（1146），再 `SHOW WARNINGS` 为空 | 一致 |
| C24 | 解析失败时诊断区不清空 | 语法错误后 `SHOW WARNINGS` 仍为原 1193 | 一致 |
| C25 | 一次请求含多条语句而被拒绝时，诊断区不清空 | 未声明 `CLIENT_MULTI_STATEMENTS` 时 `SELECT 1; SELECT 2` 返回 1235 / 42000（`multiple statements require CLIENT_MULTI_STATEMENTS`）；拒绝前后 `SHOW WARNINGS` 仍为原 1193。PyMySQL 默认同样拒绝且警告保留 | 一致 |
| C26 | `@@session.transaction_read_only` / `@@transaction_read_only` 为 0/1，默认 0；`SET SESSION` 只改会话值，**不会启用只读事务** | 默认 0；设为 1 后读到 1；在值为 1 时 `INSERT` 仍成功（未变成只读事务）。官方客户端与 Connector/J 均测 | 一致 |

### 2.6 服务端预处理语句

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C27 | `COM_STMT_PREPARE` 只接受 `SELECT`；其它类型 1235 / 42000 | 协议探测：`SELECT` 成功；`INSERT` 1235 / 42000 | 一致 |
| C28 | 参数列描述统一为 `VAR_STRING` | 参数列类型 `0xfd` | 一致 |
| C29 | `COM_STMT_EXECUTE` 二进制结果行 | 结果行首字节 `0x00` | 一致 |
| C30 | `COM_STMT_CLOSE` 无响应；之后同 ID 执行 1047 / 08S01 | 符合 | 一致 |
| C31 | 预处理语句仅当前会话可见 | 跨会话同 ID 执行 1047 / 08S01 | 一致 |
| C32 | `COM_STMT_RESET` / `COM_STMT_SEND_LONG_DATA` → 1047 / 08S01，连接仍可用 | 符合 | 一致 |
| C33 | 未知或已 CLOSE 的语句 ID 执行 → 1047 / 08S01 | 符合 | 一致 |
| C34 | 接受 NULL、整数、UTF-8 字符串、DOUBLE/FLOAT、DATE、DATETIME/TIMESTAMP；二进制参数可用于二进制列 | 协议探测上述类型成功；`VARBINARY` 绑定成功 | 一致 |
| C35 | TIME、超出 s64 无符号整数、字符列非法 UTF-8 → 1235 / 42000 | 均 1235 / 42000 | 一致 |
| C36 | 参数个数不一致 → 1210 / HY000 | 缺类型表且非 NULL 路径返回 1210 / HY000 | 一致 |
| C37 | Go `go-sql-driver/mysql` v1.9.2 默认配置 7 通过 / 0 失败 | 本次运行 `tests/clients/go_prepared_probe`：`SUMMARY pass=7 fail=0 total=7` | 一致 |
| C38 | Connector/J 8.4.0 与 9.7.0（`useServerPrepStmts=true`）各 4 通过 / 0 失败 | 本次运行 `tests/clients/jdbc_prepared_probe`：两版本均为 `SUMMARY pass=4 fail=0 total=4` | 一致 |
| C39 | DBeaver Community 26.3.0（驱动 Connector/J 8.2.0）图形界面四步成功 | 本机有 DBeaver 26.3.0 与 DISPLAY，但本执行环境**无法操作图形界面**完成连接/浏览库表/查看列/执行查询，未做 GUI 冒烟 | 未核对 |
| C40 | M7 验收记录将 M7-01、M7-02 记为通过；不等于签收 | `docs/test/m7-acceptance.md` 存在；本项只核对接线与文档自述边界 | 一致 |

### 2.7 `information_schema` 与 ALTER

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C41 | 七张虚拟表；DDL 后下一条可见 | 符合 | 一致 |
| C42 | `SHOW DATABASES` 含 `information_schema`；`USE` 后 `SHOW TABLES` 列七张 | 符合 | 一致 |
| C43 | 虚拟表 `TABLE_TYPE` 为 `VIEW` | 符合 | 一致 |
| C44 | `information_schema` 与七视图名 ASCII 大小写不敏感；用户库表名区分大小写 | 符合 | 一致 |
| C45 | `DESC`/`SHOW COLUMNS` 与 `columns` 一致；无键无注释 | 符合 | 一致 |
| C46 | 其它视图查询/描述 → 1146 / 42S02 | 符合 | 一致 |
| C47 | `ADD`/`DROP COLUMN`（含 IF NOT EXISTS/IF EXISTS）及 `FIRST`/`AFTER` | 符合 | 一致 |
| C48 | `DEFAULT`、`NOT NULL`、改名、改类型 → 1235 / 42000 | 符合 | 一致 |
| C49 | `ADD PARTITION`/`ADD INDEX` → 1210 消息如原文；`DROP PARTITION` → 1064 / 42000 | 符合 | 一致 |

### 2.8 英文版对照（不重跑）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| C50 | 英文版步骤与状态应与中文一致 | 错误码与关键版本/数值一致；未发现同一状态互相矛盾。表述差异（文首声明、节眉/#161、DBeaver/BI 展开、Related references）不记为行为不一致 | 一致 |

---

## 3. 统计

| 判定 | 条数 | 说明 |
| --- | --- | --- |
| 一致 | 43 | 见各表「一致」行 |
| 不一致 | 0 | — |
| 部分核对 | 2 | C12（缺 26.10.0）、C13（早轮 1105 未核） |
| 未核对 | 5 | C04、C05、C06、C10、C39 |

合计 50 项。部分核对**不计入**一致。

---

## 4. 不一致项原文与实测

无。

---

## 5. 未核对 / 部分核对

| ID | 判定 | 未做部分 / 原因 |
| --- | --- | --- |
| C04、C05 | 未核对 | 无 MySQL 官方客户端 9.x |
| C06、C10 | 未核对 | 无 mysqlclient（`MySQLdb`） |
| C12 | 部分核对 | 已测 8.4.0、9.7.0；无 26.10.0 JAR |
| C13 | 部分核对 | 当前变量行为与 URL 参数已测；早轮 1105 抓包未复现 |
| C39 | 未核对 | 有 DBeaver 安装，但不能在本环境完成图形四步 |

---

## 6. 运行收尾

| 项 | 结果 |
| --- | --- |
| 自己启动的 `ferrolapd` | 结束后已停止；`8030`/`9030` 由本实例释放 |
| 受保护端口 | `19081`/`19082`/`19083`、`19270`/`19271`、`19290`/`19291` 仍在 |
| 推送 / PR | 无 |
| `origin/main` | 仍为 `0c736f04f848ec3ea64ffce823602315f13e7569` |

---

> **不表示 M8 通过，也不表示软件已发布。**
