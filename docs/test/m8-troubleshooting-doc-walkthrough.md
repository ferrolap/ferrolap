# M8 排障文档可执行性核对记录

> 本记录只核对 `docs/ops/troubleshooting.md` 在本机能否按原文执行，以及文档所述行为与实测是否一致。  
> **不表示 M8 通过，也不表示软件已发布。**  
> 未改排障文档或代码；不一致只记录。本文面向阶段 0，软件尚未发布。

## 1. 范围与环境

| 项 | 值 |
| --- | --- |
| 被核对文档 | `docs/ops/troubleshooting.md`（排障） |
| 基线 | `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。核对前 `git fetch origin`，确认 `origin/main` 仍是该提交 |
| 工作树 | `/workspace/ferrolap-m8-troubleshooting-doc-walkthrough` |
| 分支 | `m8-troubleshooting-doc-walkthrough` |
| 核对时间（Asia/Shanghai） | 2026-12-16 17:05 至 17:36（UTC+8） |
| 构建 | `CARGO_TARGET_DIR=/workspace/ferrolap-m8-troubleshooting-doc-walkthrough-run/target`，`cargo build -p ferrolap-server --bin ferrolapd --release --locked --offline`；产物 `ferrolapd 0.1.0` |
| 运行数据 | `/workspace/ferrolap-m8-troubleshooting-doc-walkthrough-run`（配置、数据目录、日志、结果文本） |
| 本机监听 | 正常实例 `127.0.0.1:19110`（MySQL 协议）/ `127.0.0.1:19111`（HTTP）；临时用例另用 `19112`–`19121`、`19130`–`19131`、`19140`–`19141`。未停止或改动 `127.0.0.1:19081` / `19082` / `19083` 上的 `ferrolapd` |
| 客户端 | MySQL 官方客户端 8.4.13（`--ssl-mode=DISABLED`）；HTTP 用本机 `curl` / Python `urllib` |
| 未纳入基线的本地提交 | 未基于、未检出 `e9e8f50`、`9f8f311`、`53136b8`、`777e4d3`、`b842ed5`、`6be9393`、`2d44b9a` |

判定口径：**一致**表示实测与文档原文相符；**不一致**表示有出入；**未核对**表示本次未跑到或未能在合理成本内完成，不写成通过。

---

## 2. 逐项核对

### 2.1 启动失败（第 1 节）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| S1 | `listen_host "localhost" is not an IP address; names such as "localhost" are not resolved`；前缀 `ferrolapd: invalid argument:`；退出码 1 | 标准错误原文一致；退出码 1；标准输出为空 | 一致 |
| S2 | 空密码 + 非回环：`refusing to start: user "root" has an empty password and listen_host 0.0.0.0 is not loopback`；前缀 `ferrolapd: access denied:`；**不会**创建数据目录 | 标准错误原文一致；退出码 1；启动前删除的 `data_s2` 在失败后仍不存在 | 一致 |
| S3 | `LOCK` 冲突：`ferrolapd: conflict: acquire (held by another process) <data_dir>/LOCK: operation would block`；标准输出先出现 `http listening ...`，随后退出码 1 | 第二进程标准错误含上述冲突句；标准输出仅 `http listening 127.0.0.1:19117`；退出码 1 | 一致 |
| S4a | `ferrolapd: invalid argument: parse config: ...`（例：`storage.backend = "tape"`）；`backend` 仅 `local` / `memory` / `s3` | `parse config: unknown variant `tape`, expected one of `local`, `memory`, `s3` ...`；退出码 1 | 一致 |
| S4b | TOML 语法错误同样走 `parse config` | `parse config: key with no value, expected `=` ...`；退出码 1 | 一致 |
| S5 | 原文第 35 行：配置某保留协议节 `enabled=true` 时拒绝启动，消息含 `enabled=true is not implemented in phase 0`，前缀 `ferrolapd: unsupported:` | 标准错误与第 35 行一致；退出码 1 | 一致 |
| S6 | `invalid duration "soon": expected an integer followed by s, m, h, or d`（例：`snapshot_retention = "soon"`） | 标准错误原文一致；退出码 1 | 一致 |
| S7 | `orphan_grace_period (2100s) must be greater than max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin (2100s)`（例：`35m`） | 标准错误原文一致；退出码 1 | 一致 |
| S8 | 配置文件不存在：`ferrolapd: internal: read <path>: No such file or directory (os error 2)` | 标准错误原文一致；退出码 1 | 一致 |
| S9 | 省略 `storage.backend`：标准错误 `WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失`（不一定失败） | 警告原文一致；服务仍 `ferrolapd ready` | 一致 |
| S10 | 空密码 + 非回环的拒绝发生在占用数据目录之前；`LOCK` 冲突发生在已能通过校验、准备打开该 `data_dir` 时 | S2 未创建数据目录；S3 第一进程已 ready 且写出 `http listening` 后第二进程才因 `LOCK` 失败 | 一致 |

### 2.2 连接与鉴权（第 2 节）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| A1 | MySQL 协议 **1045**：`Access denied for user 'root' (using password: YES)`（密码错误） | `ERROR 1045 (28000): Access denied for user 'root' (using password: YES)` | 一致 |
| A2 | MySQL 协议 **1045**：`Access denied for user 'nobody' (using password: NO)`（用户不存在且未提供口令） | `ERROR 1045 (28000): Access denied for user 'nobody' (using password: NO)` | 一致 |
| A3 | HTTP **401**，正文 `Access denied for user '' (using password: NO)`，`text/plain; charset=utf-8`（未带 Authorization） | 状态 401；`Content-Type: text/plain; charset=utf-8`；正文一致 | 一致 |
| A4 | HTTP **401**，正文 `Access denied for user 'root' (using password: YES)`（口令错误） | 状态 401；正文一致 | 一致 |
| A5 | 实测 401 响应**没有** `WWW-Authenticate` 头 | A3/A4 响应头均无 `WWW-Authenticate` | 一致 |
| A6 | `GET /api/health` **不鉴权** | 无认证返回 200，JSON 含 `ready: true` | 一致 |
| A7 | `GET /metrics` **不鉴权** | 无认证返回 200，Prometheus 文本 | 一致 |

### 2.3 写入与导入失败（第 3 节）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| W1 | SQL **1146** `table '<db>.<table>' not found` | `ERROR 1146 (42S02): table 'tw.no_such' not found` | 一致 |
| W2 | SQL **1049** `no database selected` | `ERROR 1049 (42000): no database selected` | 一致 |
| W3 | SQL **1235** 主键/唯一键表 `INSERT`：`phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`；建表可成功 | 主键表与唯一键表均可 `CREATE`；`INSERT` 均为 `ERROR 1235 (42000)`，消息与原文一致 | 一致 |
| W4 | SQL **1050** `table '<name>' already exists` | `ERROR 1050 (42S01): table 'dup' already exists` | 一致 |
| W5 | SQL **1007** `database '<name>' already exists` | `ERROR 1007 (HY000): database 'tw' already exists` | 一致 |
| W6 | Stream Load `Status=Fail`，`table '<db>.<table>' not found`；HTTP 多为 200 | HTTP 200；`Status` `Fail`；`Message` `table 'tw.no_such' not found` | 一致 |
| W7 | Stream Load `database '<db>' not found` | HTTP 200；`Fail`；`database 'no_db_xyz' not found` | 一致 |
| W8 | Stream Load `format=parquet is not supported` | HTTP 200；`Fail`；消息一致 | 一致 |
| W9 | Stream Load `stream load header 'merge_type' is not supported` | HTTP 200；`Fail`；消息一致 | 一致 |
| W10 | Stream Load `two_phase_commit is not supported in this version` | HTTP 200；`Fail`；消息一致 | 一致 |
| W11 | Stream Load `request body exceeds the stream load byte limit (10737418240)`（默认 10GiB） | 为控制成本，临时配置 `http.stream_load_max_bytes = "64"`：HTTP 200；`Fail`；`request body exceeds the stream load byte limit (64)`。括号内为当前配置上限。示例配置默认 `"10GB"`；`parse_size` 按 1024 进制，`10GB = 10737418240`。未向默认 10GiB 上限发送接近该大小的请求体 | 一致 |
| W12 | Stream Load 主键/唯一键表写入失败，消息与 SQL 同文 | HTTP 200；`Fail`；消息与 W3 同文 | 一致 |
| W13 | Stream Load 撞文件数上限：HTTP 200，`Status=Fail`，`Message` 与 SQL 相同（`table file limit reached: ...`） | 未跑到默认 10000 上限（见 F1），故本条未核对 | 未核对 |
| W14 | `Label Already Exists`，`label '<label>' already used by txn ...`（可带 `ExistingJobStatus`） | 首次 `Success`/`OK`；重复 label：`Status` `Label Already Exists`，`Message` `label 'lbl_walk_1' already used by txn 1 (VISIBLE)`，`ExistingJobStatus` `FINISHED` | 一致 |
| W15 | `FILES()` **1235**：`FILES() is disabled because storage.files_allowed_dirs is empty` | `ERROR 1235 (42000)`，消息一致 | 一致 |
| W16 | `FILES()` **1210**：`FILES() arguments must be name = string` / `FILES() requires path and format` | 位置参数调用返回前者；仅 `path` 无 `format` 返回后者；均为 `ERROR 1210 (HY000)` | 一致 |

### 2.4 查询常见错误码（第 4 节）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q1 | **1064** / 42000 `sql parser error: ...` | `ERROR 1064 (42000): sql parser error: Expected: an SQL statement, found: SELEC ...` | 一致 |
| Q2 | **1049** / 42000 `database '<name>' not found` | `ERROR 1049 (42000): database 'no_such_db_xyz' not found` | 一致 |
| Q3 | **1049** / 42000 `no database selected` | 未 `USE` 时相对名查询：`ERROR 1049 (42000): no database selected` | 一致 |
| Q4 | **1146** / 42S02 `table '...' not found` | `ERROR 1146 (42S02): table 'tw.missing_tbl' not found` | 一致 |
| Q5 | **1054** / 42S22 `Schema error: No field named ...`（可能列出合法字段） | `ERROR 1054 (42S22): Schema error: No field named no_col. Valid fields are dup.id, dup.v.` | 一致 |
| Q6 | **1235** / 42000 `PARTITION BY is unsupported in M2 (phase 1)` | `ERROR 1235 (42000)`，消息一致 | 一致 |
| Q7 | **1235** / 42000 查询主键/唯一键或 `orientation=row` 表 | 主键表与 `orientation=row` 表明细查询均为 `ERROR 1235 (42000)`，消息含 `primary key / unique key or orientation=row table queries` | 一致 |
| Q8 | **1210** / HY000 `PRIMARY KEY column '...' of type ... must be NOT NULL` | `ERROR 1210 (HY000): PRIMARY KEY column 'id' of type INT must be NOT NULL` | 一致 |
| Q9 | **3024** / HY000 `query execution timed out`（超过 `query.query_timeout`，默认 300s） | 为控制成本，临时 `query_timeout = "2s"` 后跑大笛卡尔积：`ERROR 3024 (HY000): query execution timed out`。未在默认 300s 上限下等待超时 | 一致 |
| Q10 | 普通 SQL 未选库为 1049/42000；**1046 / 3D000** 只出现在旧字段列表命令（COM_FIELD_LIST） | 普通 SQL 侧已见 1049（Q3）。COM_FIELD_LIST / 1046 本次未发协议包 | 未核对 |
| Q11 | 文内列举供对照、不必每次遇到的 errno：1052、1105、1317、1094 等 | 本次未专门复现这些码（1105 文件数上限见 F1） | 未核对 |

### 2.5 GC 与文件数上限（第 5 节）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| F1 | 单表可见 Segment 默认上限 **10_000**；连续 10000 次单行 `INSERT` 后再写入返回 **1105**（`HY000`），消息为打开写入时那条 `table file limit reached: ...` | 代码默认 `ColumnarWriteOptions.max_files_per_table: 10_000`。本机对同一表连续单行 `INSERT`：持久连接约 200 条 / 10s，但接近数千文件后明显变慢；约 20 分钟内仅推进到约 7200 个文件（`ferrolap_table_files{table_id="8"}`），未能在合理时间内跑满 10000 并捕获 1105。**未核对**默认上限撞线行为 | 未核对 |
| F2 | 写入过程中（并发竞争）消息：`table file limit exceeded: ...` | 未构造并发撞线；未核对 | 未核对 |
| F3 | Stream Load 撞上限时 HTTP 200 / `Fail`，`Message` 与 SQL 相同 | 依赖 F1，未核对 | 未核对 |
| F4 | 示例配置里 `max_files_per_table` **尚未对用户配置开放**；不能指望改 TOML 调高上限 | 在 `[storage]` 写入 `max_files_per_table = 10` 仍可启动（`StorageConfig` 未 `deny_unknown_fields`，未知键被忽略）。该实例上连续 12 次单行 `INSERT` 均成功，`ferrolap_table_files` 为 12，说明 TOML 未把上限改成 10 | 一致 |
| F5 | 用 `GET /metrics` 的 `ferrolap_table_files{table_id}` 观察是否接近上限 | 指标存在；随单行 `INSERT` 增加（本机见到 `table_id="8"` 增至数千） | 一致 |
| F6 | 运维侧通过 `ferrolap_staging_gc_*` 与 `ferrolap_gc_*` 观察；`ferrolap_gc_delete_failures_total` 等 | `/metrics` 含 `ferrolap_staging_gc_*` 样本，以及 `ferrolap_gc_retained_snapshots`、`ferrolap_gc_live_manifests`、`ferrolap_gc_live_files`、`ferrolap_gc_orphan_files`、`ferrolap_gc_orphan_bytes`、`ferrolap_gc_last_success_timestamp_seconds`、`ferrolap_gc_delete_failures_total` 的 `# TYPE` 行（本机当时无按表样本值） | 一致 |
| F7 | 暂存 GC 与按表 GC 正常完成时**不会**向 MySQL / Stream Load 客户端返回错误 | 核对期间常规 SQL / Stream Load 成功路径未收到“GC 失败”类错误包；与“看 metrics 而非等错误包”的表述相符。未故意制造删除失败 | 一致 |
| F8 | 与 GC 相关的启动校验失败（保留期/宽限期等）以 `ferrolapd: ...` 出现 | 已由 S7（`orphan_grace_period`）覆盖 | 一致 |

---

## 3. 汇总

| 判定 | 条数 |
| --- | --- |
| 一致 | 47 |
| 不一致 | 0 |
| 未核对 | 6 |
| **合计** | **53** |

表内 ID 清单（53）：S1–S10（10），A1–A7（7），W1–W16（16），Q1–Q11（11），F1–F8（8）。
未核对 ID：W13、Q10、Q11、F1、F2、F3。

**结论：** 本次能在本机低成本复现的启动失败、鉴权、SQL/Stream Load/FILES 常见失败、查询错误码，以及 GC 指标名与“文件数上限不可靠 TOML 调节”等，均与 `docs/ops/troubleshooting.md` 原文一致。未发现不一致项。未核对项集中在：默认 10000 文件上限撞线及对应 Stream Load 消息、写入过程中并发超限消息、COM_FIELD_LIST 的 1046，以及文内标明仅供对照的若干 errno。

本记录不表示 M8 通过，也不表示软件已发布。
