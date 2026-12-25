# M8 发布说明与兼容性文档一致性核对记录

> **声明：** 本记录是对文档的只读对照，**不表示 M8 通过，也不表示软件已发布**。
>
> 核对时间：2026-12-16（北京时间）。

## 1. 范围与方法

- 基线：`origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。核对前已 fetch，`origin/main` 仍为该提交。
- 工作树：`/workspace/ferrolap-m8-release-notes-compat-consistency`，分支 `m8-release-notes-compat-consistency`，从上述提交新建。
- 对照文档（均为该提交上的内容，只读）：
  - `docs/release-notes/v0.1.0.md`（下称「发布说明（中）」）§3、§4、§9.1
  - `docs/release-notes/v0.1.0.en.md`（下称「发布说明（英）」）§3、§4、§9.1
  - `docs/reference/compatibility.md`（下称「兼容性文档（中）」）
  - `docs/reference/compatibility.en.md`（下称「兼容性文档（英）」）
  - `docs/reference/compatibility-differences.md`（下称「差异清单」）
- 方法：逐项摘录发布说明原文，再找兼容性文档或差异清单中的对应原文，比较状态是否一致。本次不运行服务、不执行探测，也不回头核对测试记录本身的内容；对测试记录路径只检查其在该提交上是否存在。
- 判定：
  - **一致**：双方对同一事项给出的状态相同，或一方是另一方的摘要且不改变状态。
  - **不一致**：双方对同一事项给出的状态、范围或限定条件不同。
  - **未核对**：兼容性文档和差异清单没有对应表述，无法比较状态。未核对不等于通过。
- 原文中如含其他数据库产品名，本记录改用不点名的说法转述。
- 本记录只记录，不修改发布说明、兼容性文档、用户文档或代码。

## 2. 逐项对照

### 2.1 发布说明 §3 兼容矩阵

| 编号 | 事项 | 发布说明原文摘要 | 兼容性文档对应原文摘要 | 判定 |
| --- | --- | --- | --- | --- |
| 1 | §3 范围声明 | 只写已有测试 / 探测记录支持的结论；没有记录的版本或客户端标为「未在本草稿中写成已验证」；不宣称 M5 / M7 / M8 签收通过 | 兼容性文档 §2：只列出仓库内已有测试或探测记录的客户端和版本；没有记录的不表示已验证；草稿不表示任何里程碑已签收 | 一致 |
| 2 | `mysql` CLI 8.4.13.1 | 本机探测可连接（`--protocol=TCP`、`--ssl-mode=DISABLED`）；M5 门禁客户端之一 | 兼容性文档 §2：可连接，可执行 `SELECT 1`；`--protocol=TCP`、`--ssl-mode=DISABLED` | 一致 |
| 3 | `mysql` CLI 9.7.4.1 | 提供 `mysql_native_password` 插件目录（及/或 AuthSwitch 路径）后可连接；默认组缺插件目录时报 2059；其他 9.x 安装包未测 | 兼容性文档 §2：默认配置收到 AuthSwitch 后报 2059，不能连接；提供插件目录后可连接；强制首个登录包为 `caching_sha2_password` 时仅靠 AuthSwitch 也能连接 | 一致 |
| 4 | Connector/J 8.4.0、9.7.0 | 文本协议探测、BI 语句回放、`useServerPrepStmts=true` 生命周期与类型矩阵有通过记录；需 `sslMode=DISABLED` | 兼容性文档 §2：文本协议探测通过；BI 回放各 9 条成功；预处理生命周期各 4 通过 / 0 失败；类型矩阵未抛错；`sslMode=DISABLED`，实测连接串另带 `readOnlyPropagatesToServer=false` | 一致 |
| 5 | Connector/J 26.10.0 | 非门禁对照；本轮记录范围为文本协议；不替代 9.7.0 | 兼容性文档 §2：非门禁对照版本，记录范围是文本协议探测，不替代 9.7.0 | 一致 |
| 6 | Connector/J 8.2.0 | 仅作为 DBeaver GUI 冒烟所用驱动出现在记录中 | 兼容性文档 §2：只作为 DBeaver 图形界面冒烟所用驱动出现，没有单独的探测记录 | 一致 |
| 7 | PyMySQL 1.2.4 | 可连接（`ssl_disabled=True`）；AuthSwitch 路径有记录；其他 PyMySQL 版本未测 | 兼容性文档 §2：可连接，字符集初始化探测通过；AuthSwitch 路径有连通记录；`ssl_disabled=True` | 一致 |
| 8 | mysqlclient 2.3.2（链 8.4.13.1 / 9.7.4.1） | 连接探测有记录；9.x 链需插件目录等配置 | 兼容性文档 §2 分两行：链 8.4.13.1 连接探测通过；链 9.7.4.1 默认配置报 2059，设置 `LIBMYSQL_PLUGIN_DIR` 后可连接 | 一致 |
| 9 | Go `go-sql-driver/mysql` v1.9.2 | 默认配置，未设 `interpolateParams=true`；预处理相关用例 7/7 有通过记录；见 `tests/clients/go_prepared_probe/` | 兼容性文档 §2：默认配置（未设 `interpolateParams=true`）；7 通过 / 0 失败；类型矩阵参数绑定与结果解码未抛错 | 一致 |
| 10 | DBeaver Community 26.3.0（驱动 Connector/J 8.2.0） | 最新一轮 GUI 手工冒烟四项（连接、浏览库表、查看列、执行查询）成功；初始化日志仍可能有 keywords / plugins 相关错误，未列入该四项 | 兼容性文档 §2：最近一轮四项成功；初始化日志仍有读取 `information_schema.KEYWORDS` 和插件信息失败的记录，没有阻止这四项 | 一致 |
| 11 | 未写成已验证：未列入表的客户端与版本 | 未列入上表的客户端与版本 | 兼容性文档 §2「尚未记录为已验证」：上表以外的客户端和版本，包括 9.7.4.1 以外的 9.x 命令行版本及 1.2.4 以外的 PyMySQL 版本 | 一致 |
| 12 | 未写成已验证：TLS | TLS 开启的连接 | 兼容性文档 §2「尚未记录为已验证」：启用 TLS 的连接；§1、§5 另写 TLS 不提供 | 一致 |
| 13 | 未写成已验证：Go `interpolateParams=true` | Go `interpolateParams=true` | 兼容性文档 §2「尚未记录为已验证」：Go 驱动 `interpolateParams=true` 的文本插值路径 | 一致 |
| 14 | 未写成已验证：非 SELECT Prepare、`COM_STMT_SEND_LONG_DATA`、游标 | 列为「未写成已验证」 | 兼容性文档 §2「尚未记录为已验证」同样列出这三项；§4 另写 PREPARE 只接受 `SELECT`（其他返回 1235），`COM_STMT_SEND_LONG_DATA` 返回 1047 | 一致（发布说明只说未写成已验证，兼容性文档给出了不支持的行为，两者不冲突） |
| 15 | 未写成已验证：`COM_STMT_RESET` | 「未写成已验证」列表含 `COM_STMT_RESET`；§9.1 写「仍不支持或未纳入已验证范围」 | 兼容性文档 §2「尚未记录为已验证」列表**未列** `COM_STMT_RESET`；§4 写 `COM_STMT_RESET` 返回 1047 / 08S01 | 一致（兼容性文档把它归为不支持的命令，发布说明 §9.1 的「不支持或未纳入已验证范围」覆盖这一状态；§4 协议条目未点名 `COM_STMT_RESET`，见第 29 项） |
| 16 | 兼容性文档额外列出的未验证项 | 发布说明未写成已验证列表未点名 Connector/J 26.10.0 的服务端预处理 | 兼容性文档 §2「尚未记录为已验证」：Connector/J 26.10.0 的服务端预处理 | 一致（发布说明对 26.10.0 写「记录范围为文本协议」，隐含服务端预处理未验证；发布说明用「等」收尾，不冲突） |
| 17 | §3.2 Stream Load 请求头子集 | 见 §2.6；语义性不支持头（如 `merge_type`、`partial_columns`、`partitions`、`delete`、`sequence_col`、`hidden_columns`）返回错误；其余未知头忽略并写入 `Warnings`；`jsonpaths` / `json_root` 仍按未知头忽略 | 兼容性文档与差异清单均未描述 Stream Load 请求头子集（仅 §5 写两阶段提交请求头返回不支持，见第 38 项） | 未核对 |
| 18 | §3.1 中引用的记录路径 | `tests/clients/go_prepared_probe/`、`tests/clients/gui_smoke_status_rerun/` | 兼容性文档引用同一批目录及其 `RESULTS.zh.md`。两个目录在该提交上存在 | 一致（只核对路径存在，未核对记录内容） |

### 2.2 发布说明 §4 不支持与已知限制

| 编号 | 事项 | 发布说明原文摘要 | 兼容性文档对应原文摘要 | 判定 |
| --- | --- | --- | --- | --- |
| 19 | 安全与权限 | 无 TLS、无 RBAC；用户来自配置文件 | 兼容性文档 §1：TLS 不提供，用户来自 `[[auth.users]]`，没有 `CREATE USER` / `GRANT`；§5：TLS 不提供，基于角色的权限控制返回 1235 | 一致 |
| 20 | `UPDATE` / `DELETE` / `INSERT OVERWRITE` | 无 | 兼容性文档 §5：`UPDATE`、`DELETE` 返回 1235；`INSERT OVERWRITE` 返回 1235 | 一致 |
| 21 | 分区 | 无分区 | 兼容性文档 §5：`PARTITION BY`、`TRUNCATE ... PARTITION` 返回 1235 | 一致 |
| 22 | `AGGREGATE KEY` | 无 | 兼容性文档 §5：返回 1235 | 一致 |
| 23 | `PRIMARY KEY` / `UNIQUE KEY` 生产写入 | 无 | 兼容性文档 §5：可以建表，写入和查询返回 1235 | 一致 |
| 24 | `CREATE INDEX` | 无 | 兼容性文档 §5：`CREATE INDEX`、`CREATE UNIQUE INDEX` 返回 1235 | 一致 |
| 25 | 物化视图 | 无 | 兼容性文档 §5：物化视图、Dynamic Table 返回 1235 | 一致 |
| 26 | 外部 Catalog | 无（M9 可选，本版本不包含） | 兼容性文档 §5：外部 Catalog 返回 1235 | 一致 |
| 27 | `INSERT ... WITH LABEL` | §4 未列（§2.3 写不支持，返回 `Unsupported` 或等价错误） | 兼容性文档 §5：解析失败 | 一致（§4 未列，但 §2.3 的说法与兼容性文档不冲突） |
| 28 | 行存 / 混合存储表 | §4 未列（§2.2 写 `orientation=row`、`orientation=hybrid` 的表查询时返回 `Unsupported`） | 兼容性文档 §5：可以建表，读写返回 1235 | 一致（不在 §4 范围内，附带核对） |
| 29 | 协议：`COM_STMT_SEND_LONG_DATA` / `COM_CHANGE_USER` / `COM_RESET_CONNECTION`（1047） | 无这三项命令（1047） | 兼容性文档 §4：`COM_STMT_RESET`、`COM_STMT_SEND_LONG_DATA` 返回 1047 / 08S01；`COM_CHANGE_USER`、`COM_RESET_CONNECTION` 返回 1047 / 08S01。差异清单「未支持命令」行同样列出这四项 | 一致（发布说明所列三项与兼容性文档相同；兼容性文档另列 `COM_STMT_RESET` 也返回 1047，发布说明 §4 未点名，不构成矛盾） |
| 30 | `LOAD DATA LOCAL INFILE` | 无（请用 Stream Load） | 兼容性文档 §5：解析失败；改用 Stream Load 或 `INSERT ... SELECT ... FROM FILES()` | 一致 |
| 31 | 其他线协议、Arrow Flight SQL | 无除 MySQL 以外的线协议；无 Arrow Flight SQL | 兼容性文档 §1：只提供 MySQL 协议；§5：其他线协议、Arrow Flight SQL 不提供 | 一致 |
| 32 | `LARGEINT`、无符号整数列 | 无 | 兼容性文档 §5：建表时报类型不支持（1210） | 一致 |
| 33 | Decimal256 | 无 | 兼容性文档与差异清单均未提及 | 未核对 |
| 34 | ARRAY / MAP / STRUCT | 无 | 兼容性文档 §5：建表时报类型不支持（1210） | 一致 |
| 35 | 专有聚合类型 | 无 | 兼容性文档与差异清单均未提及 | 未核对 |
| 36 | `FILES()` | 无通配、无远端路径、无 JSON/NDJSON | 兼容性文档 §5：通配、URL / 对象存储路径、JSON / NDJSON 失败 | 一致 |
| 37 | Stream Load 两阶段提交 | 未交付 | 兼容性文档 §5：请求头 `two_phase_commit: true` 返回不支持 | 一致 |
| 38 | Routine Load / `COPY INTO` 等 | 无 | 兼容性文档与差异清单均未提及 | 未核对 |
| 39 | Compaction | 自动数据 Compaction 默认关闭；开启后为 size-tiered，仅覆盖列存明细表；不是「完全没有 Compaction」 | 兼容性文档与差异清单均未描述 Compaction | 未核对 |
| 40 | 文件数与小文件 | 以配置中的表文件数上限等保护机制约束；高频小写入策略仍受 MVP 待决策约束 | 兼容性文档与差异清单均未描述文件数上限 | 未核对 |
| 41 | 语义差异：事务语句 | 事务语句独立提交 | 兼容性文档 §6：每条语句独立提交，回滚后已执行的写入仍然可见；§5：`ROLLBACK` 不撤销已执行的写入。差异清单「SQL 语义」：接受，但每条语句独立提交；`ROLLBACK` 不撤销已执行的语句 | 一致 |
| 42 | 语义差异：FLOAT / DOUBLE | 最短十进制文本 | 兼容性文档 §6：使用最短十进制表示。差异清单：最短十进制（`2.0` → `2`） | 一致 |
| 43 | 语义差异：`SELECT @@max_allowed_packet` | 固定返回 67108864 | 兼容性文档 §6：固定返回 67108864。差异清单：写死 67108864 | 一致 |

状态更新（2026-12-26）：第 20 项所记的 `UPDATE` / `DELETE`，在主键 / 唯一键行表上执行时，`UPDATE` 要求单个完整主键等值条件，`DELETE` 另外接受完整主键的 `IN` 条件。满足这些条件的 `UPDATE` / `DELETE` 由 #198 合入，当前状态为「main 上已合入，尚未发布」；`INSERT OVERWRITE` 在 main 上仍返回 1235。
状态更新（2026-12-26）：第 28 项所记的行存表读写，对主键 / 唯一键行表由 #198、#200 合入，当前状态为「main 上已合入，尚未发布」；混合存储（`orientation=hybrid`）表的读写在 main 上仍返回 `Unsupported`。
状态更新（2026-12-26）：第 36 项所记的 `FILES()` JSON / NDJSON，由 #233 合入，当前状态为「main 上已合入，尚未发布」；`FILES()` 的通配与远端路径不在此说明范围内。
状态更新（2026-12-26）：第 47 项所记的 `FILES()` JSON / NDJSON，由 #233 合入，当前状态为「main 上已合入，尚未发布」。

### 2.3 「更多见」指向

| 编号 | 事项 | 发布说明原文摘要 | 兼容性文档对应原文摘要 | 判定 |
| --- | --- | --- | --- | --- |
| 44 | §4 指向差异清单 | 「更多见 `docs/reference/compatibility-differences.md`」 | 该路径在该提交上存在。文件标题为「兼容性差异清单」，无锚点要求。内容包括 SQL 语义（事务语句独立提交）、MySQL 协议与显示（FLOAT / DOUBLE 最短十进制、`SELECT @@max_allowed_packet` 固定 67108864）、协议已知差异、列存扫描限制、执行计划、标识符、存储后端等，覆盖发布说明 §4 列举的三个示例，并含更多差异。兼容性文档引言和 §6 也指向同一文件（「完整清单」） | 一致（指向成立：路径存在，所指文件覆盖发布说明所说内容） |

### 2.4 发布说明 §9.1 已知问题

| 编号 | 事项 | 发布说明原文摘要 | 兼容性文档对应原文摘要 | 判定 |
| --- | --- | --- | --- | --- |
| 45 | 签收与发布准入 | M5 / M7 / M8 签收与发布准入尚未在本草稿中关闭 | 兼容性文档开头：草稿，不表示任何里程碑已经签收。差异清单：M5 签收待确认 | 一致 |
| 46 | 预处理缺口 | 非 SELECT Prepare、`COM_STMT_SEND_LONG_DATA`、游标、`COM_STMT_RESET` 等仍不支持或未纳入已验证范围 | 兼容性文档 §4：PREPARE 只接受 `SELECT`；`COM_STMT_SEND_LONG_DATA`、`COM_STMT_RESET` 返回 1047。§2「尚未记录为已验证」：非 `SELECT` 语句的服务端预处理、`COM_STMT_SEND_LONG_DATA`、游标 | 一致 |
| 47 | `FILES()` JSON/NDJSON | JSON/NDJSON 等能力尚未提供 | 兼容性文档 §5：`FILES()` 的 JSON / NDJSON 失败 | 一致 |
| 48 | 图形客户端初始化 | 初始化阶段仍可能查询不存在的系统表或未实现语句（不一定阻断 §3.1 所列四项冒烟） | 兼容性文档 §2 DBeaver 行：初始化日志仍有读取 `information_schema.KEYWORDS` 和插件信息失败的记录，没有阻止这四项 | 一致 |

## 3. 中英文说法对照

### 3.1 发布说明中英文

逐项对照发布说明（中）与发布说明（英）的 §3、§4、§9.1：客户端表 9 行、未写成已验证列表、§3.2 请求头、§4 各条限制、语义差异示例与「更多见 / more in」指向、§9.1 四条，**未发现对同一状态说法不同的项**。

仅有一处不影响状态的措辞差别：发布说明（中）Go 驱动行写「未设 `interpolateParams=true`」，发布说明（英）写「`interpolateParams` not set」。英文没有限定为 `true`，但下一行未验证列表英文同样写 `interpolateParams=true`，状态一致。

### 3.2 兼容性文档中英文

逐项对照兼容性文档（中）与兼容性文档（英）的 §1–§6，包括客户端矩阵、尚未记录为已验证列表、服务端预处理、不支持功能表、已知语义差异表，**未发现对同一状态说法不同的项**。英文版在指向仅有中文版的文件时加注「(Chinese only)」，不影响状态。

## 4. 统计

| 判定 | 条数 | 编号 |
| --- | --- | --- |
| 一致 | 42 | 1–16、18–32、34、36、37、41–48 |
| 不一致 | 0 | — |
| 未核对 | 6 | 17、33、35、38、39、40 |
| 合计 | 48 | 1–48 |

## 5. 结论

- 在可比对的 42 项中，发布说明 §3、§4、§9.1 与兼容性文档、差异清单的状态一致，未发现不一致。
- 6 项因兼容性文档和差异清单没有对应表述而未核对：Stream Load 请求头子集、Decimal256、专有聚合类型、Routine Load / `COPY INTO`、Compaction、文件数与小文件。这些项未核对，不能视为通过。
- 发布说明 §4「更多见 `docs/reference/compatibility-differences.md`」（英文「more in」）指向成立。
- 发布说明中英文、兼容性文档中英文均未发现对同一状态说法不同的项。

> **声明：** 本记录**不表示 M8 通过，也不表示软件已发布**。
