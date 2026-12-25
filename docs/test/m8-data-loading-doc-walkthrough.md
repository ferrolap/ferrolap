# M8 导入数据文档本机核对记录

> 本记录只核对 `docs/user-guide/data-loading.md` 在本机能否按原文执行，以及文档所述行为与实测是否一致。  
> **这不表示 M8 通过，也不表示软件已发布。**  
> 未改导入文档、用户文档或代码；不一致只记录。英文版 `docs/user-guide/data-loading.en.md` 只对照步骤与状态表述，不重跑。

## 1. 范围与环境

| 项 | 值 |
| --- | --- |
| 被核对文档 | `docs/user-guide/data-loading.md`（中文全文）；英文版只对照 |
| 基线 | `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。开始前 `git fetch origin`，确认仍是该提交 |
| 工作树 | `/workspace/ferrolap-m8-data-loading-doc-walkthrough` |
| 分支 | `m8-data-loading-doc-walkthrough` |
| 核对时间（北京时间） | 2026-12-17 01:38 至 01:42（Asia/Shanghai，UTC+8） |
| 二进制 | 复用 `/workspace/ferrolap-m8-connect-doc-walkthrough-run/ferrolapd`（来自 `0c736f0` 源码），并复制到运行目录 `/workspace/ferrolap-m8-data-loading-doc-walkthrough-run/ferrolapd`。`--version` 输出 `ferrolapd 0.1.0` |
| 运行目录 | `/workspace/ferrolap-m8-data-loading-doc-walkthrough-run`（配置、数据、样例、日志、结果）。未写入仓库 |
| 端口 | 实测 `127.0.0.1:8030` / `9030` 空闲，主流程使用这两个端口。空白名单 FILES 用例用 `18040`/`19040`；`enabled=true` Compaction 用例用 `18041`/`19041`。未停止或改动 `19081`/`19082`/`19083`、`19270`/`19271`、`19290`/`19291` |
| 客户端 | HTTP 用本机 `curl`；SQL 用 MySQL 官方客户端 8.4.13（`/workspace/ferrolap-m8-deployment-doc-walkthrough-run/mysqlcli/mysql-8.4.13-linux-glibc2.28-x86_64-minimal/bin/mysql`，`Ver 8.4.13`），`--protocol=TCP --ssl-mode=DISABLED` |
| 账户 | 配置 `root` 空口令；另配 `alice` / `secret`（与 MySQL 协议共用，本记录主流程用 `root`） |
| 未纳入基线的本地提交 | 未基于、未检出 `2d44b9a`、`6be9393`、`b842ed5`、`777e4d3`、`53136b8`、`9f8f311`、`e9e8f50`、`d96f428`、`41fcf57`、`e95486e`、`80261da`、`c1923e1`、`3912f9e` |

判定口径：**一致**表示实测与文档原文相符；**不一致**表示有出入；**部分核对**表示只核了对其中一部分；**未核对**表示本次未跑到或未能在合理成本内完成，不写成通过。

「当前尚未落地」或「本里程碑不提供」的项：按原文所述状态核对。若实测仍不可用，记为与原文一致；若实测已可用，记为不一致。

---

## 2. 逐项核对

### 2.1 文档元数据与开篇

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL01 | 面向阶段 0，软件尚未发布；设计中已规划但尚未提供的能力标为「尚未提供」或「本里程碑不提供」 | 开篇原文存在；未把未落地能力当作可用来宣传。本记录亦按此口径 | 一致 |
| DL02 | 中文 frontmatter `milestone: M6`、`last_updated: 2026-12-07` | 英文 `data-loading.en.md` frontmatter 为 `milestone: M8`、`last_updated: 2026-12-15`；英文正文另写 “It applies to milestone M8”。两边「计划表」又都写 M6 P0 | 不一致 |

### 2.2 当前可用：明细列存写入与 FILES()

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL03 | 可写入 **明细（Duplicate）且列存（`orientation=column`）** 的表 | `CREATE TABLE orders (...) DUPLICATE KEY (id)` 成功；`SHOW CREATE TABLE` 含 `PROPERTIES ("orientation"="column")`；随后 `INSERT`/`SELECT` 成功 | 一致 |
| DL04 | `INSERT INTO t [(列名)] VALUES ...` | `INSERT INTO orders VALUES (...)` 与 `INSERT INTO orders (id, name) VALUES (...)` 成功；未列 `amount` 为 NULL | 一致 |
| DL05 | `INSERT INTO t [(列名)] SELECT ...`（从已有表或查询结果） | `INSERT INTO orders2 SELECT * FROM orders WHERE id >= 100` 成功，行与源表一致 | 一致 |
| DL06 | `INSERT INTO t SELECT * FROM FILES(...)`；也可 `SELECT ... FROM FILES(...)` 不写入表 | `INSERT INTO from_files SELECT * FROM FILES(...tsv...)` 得到 3 行；`SELECT column_1, column_2, column_3 FROM FILES(...)` 可读出数据 | 一致 |
| DL07 | 目录须先写入 `storage.files_allowed_dirs`；列表默认为空，空列表拒绝 `FILES()` | 主配置允许 `.../samples` 时可读。另起 `files_allowed_dirs = []` 实例（19040）：`ERROR 1235 ... FILES() is disabled because storage.files_allowed_dirs is empty`。样例 `conf/ferrolap.toml` 默认亦为 `[]` | 一致 |
| DL08 | 路径先规范化，再按目录边界对照白名单 | 白名单外 `/tmp/ferrolap-dl-outside.tsv` → `ERROR 1210 ... FILES() path is outside storage.files_allowed_dirs` | 一致 |
| DL09 | `format='csv'` 默认分隔符是制表符，第一行是数据 | 无 `column_separator` 读 TSV 三列成功；首行即数据（无表头跳过） | 一致 |
| DL10 | 需要别的单字节分隔符时写 `column_separator` | `column_separator=','` 读 CSV 两行成功 | 一致 |
| DL11 | `format='csv'\|'parquet'`；Parquet 可读 | 将既有列存 `*.parquet` 样例放入白名单目录后，`SELECT`/`INSERT ... FILES(... 'format'='parquet')` 成功读出 3 行 | 一致 |

### 2.3 写入拒绝与未提供 DML

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL12 | 主键表、唯一键表，或带非空 `primary_key`、`orientation=row` 的表，写入被拒绝；MySQL 协议 **1235 / 42000**，消息为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1` | `PRIMARY KEY` 表（`id INT NOT NULL`）、`UNIQUE KEY` 表、`orientation=row` 的 Duplicate 表，`INSERT` 均返回 `ERROR 1235 (42000)`，消息与原文一致 | 一致 |
| DL13 | `UPDATE`、`DELETE`、`INSERT OVERWRITE` 均尚未提供 | `UPDATE`/`DELETE`/`INSERT OVERWRITE` 均 `ERROR 1235 (42000)`，提示 unsupported / 尚未实现 | 一致 |
| DL14 | `INSERT ... WITH LABEL` **尚未提供** | `INSERT INTO orders WITH LABEL 'lab1' VALUES (...)` → `ERROR 1064` 解析失败（Expected: AS）。仍不可用，与「尚未提供」一致 | 一致 |
| DL15 | `BEGIN` / `COMMIT` / `ROLLBACK` 会被接受，但每条语句仍独立提交 | `BEGIN; INSERT ...; ROLLBACK;` 后该行仍在（计数 2→3）；再 `BEGIN; INSERT; COMMIT` 正常。说明回滚未撤销已执行语句 | 一致 |

状态更新（2026-12-26）：DL12 所记的主键 / 唯一键行表（`orientation=row`）写入，由 #198、#200 合入，当前状态为「main 上已合入，尚未发布」；`orientation=row` 的明细（Duplicate）表写入与列存主键 / 唯一键表写入在 main 上仍被拒绝。
状态更新（2026-12-26）：DL13 所记的 `UPDATE` / `DELETE`，在主键 / 唯一键行表上执行时，`UPDATE` 要求单个完整主键等值条件，`DELETE` 另外接受完整主键的 `IN` 条件。满足这些条件的 `UPDATE` / `DELETE` 由 #198 合入，当前状态为「main 上已合入，尚未发布」；`INSERT OVERWRITE` 在 main 上仍被拒绝，当前状态为「规划中」。

### 2.4 Compaction 与 HTTP 相关（「当前可用」段）

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL16 | `[storage.compaction] enabled` 默认 `false`：后台自动数据 Compaction 不会运行 | 样例配置与运行配置均为 `enabled = false`；主实例可正常服务 | 一致 |
| DL17 | 写成 `true` 后会启动后台任务 | 另起实例 `enabled = true`（18041/19041）可启动。源码在 `enabled` 时调用 `spawn_compaction_loop`。本次未等到满足 `min_merge_count` 的自动归并完成，**未观察到一次后台自动合并成功** | 部分核对 |
| DL18 | Manifest 合并默认仍开启 | 样例与运行配置 `manifest_merge = true` | 一致 |
| DL19 | SQL `ADMIN COMPACT TABLE` 与 HTTP `POST /api/{db}/{table}/_compact` 都已可用，不受 `enabled` 限制，立即返回 | 主实例 `enabled=false` 下 `ADMIN COMPACT TABLE orders` 立即返回；HTTP `POST .../_compact` 立即返回 JSON | 一致 |
| DL20 | 没有可合并文件时 HTTP `Status` 为 `OK`，`TxnId` 为 `null`，`Message` 为 `no compaction needed` | HTTP 响应：`{"Status":"OK","TxnId":null,"Message":"no compaction needed"}`。SQL 结果行：`OK` / 空 TxnId / `no compaction needed` | 一致 |

### 2.5 「本里程碑计划提供、当前尚未落地」表

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL21 | HTTP Stream Load：`PUT /api/{db}/{table}/_stream_load`，导入 CSV 或 JSON；Basic 认证；JSON `LoadResponse`；省略 `format` 视同 CSV | `PUT` TSV（省略 format）成功 `Status=Success`；JSON 对象与 `strip_outer_array` 数组均成功。失败路径亦返回 JSON `LoadResponse` | 一致 |
| DL22 | 未带 `timeout` 时使用 `http.stream_load_default_timeout`；并发受 `max_concurrent_loads` 限制；有过滤行且错误明细写入成功时带 `ErrorURL` | 配置中确有 `stream_load_default_timeout = "10m"`、`max_concurrent_loads = 16`。本次**未单独测超时默认值、并发上限与 ErrorURL**（详见 Stream Load 专项核对） | 部分核对 |
| DL23 | `FILES()`：**已可用**，须配置 `files_allowed_dirs`；`column_separator` 可用默认制表符；通配、URL/对象存储、`skip_header`/`enclose`/`escape`、JSON/NDJSON 尚未提供 | 与 DL06–DL11、以及下文「不提供」项实测一致 | 一致 |
| DL24 | 健康检查与指标：`GET /api/health`、`GET /metrics`（默认 8030）；健康检查三态 JSON；指标含连接、查询和 `stream_load` 导入计数 | `/api/health` 返回含 `status`/`live`/`ready` 的 JSON；`/metrics` 含 `ferrolap_connections*`、`ferrolap_query_*`、`ferrolap_load_requests_total{job_kind="stream_load",...}` | 一致 |
| DL25 | 数据 Compaction：默认关闭；可用 SQL 或 HTTP 手动触发；`enabled=true` 启动后台自动归并 | 与 DL16–DL20、DL17 一致；表内状态描述与正文一致 | 一致 |

状态更新（2026-12-26）：DL23 所记的 `FILES()` JSON / NDJSON，由 #233 合入，当前状态为「main 上已合入，尚未发布」；DL23 所记的 `FILES()` CSV `skip_header` / `enclose` / `escape`，由 #246 合入，当前状态为「main 上已合入，尚未发布」。

### 2.6 「本里程碑不提供」

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL26 | Stream Load 两阶段提交：带 `two_phase_commit: true` 时 HTTP 200，JSON `Status`=`Fail`，`Message`=`two_phase_commit is not supported in this version`；`TwoPhaseCommit` 恒为 `"false"` | `http_code=200`；`Status=Fail`；`Message` 与原文一致；`TwoPhaseCommit":"false"`。仍不可用 → 与「不提供」一致 | 一致 |
| DL27 | `FILES()` 的通配、对象存储路径，以及外部凭证 / Secret | 通配 `*.tsv` → `FILES() does not support glob patterns`；`s3://`/`http://` → `FILES() does not support URL schemes`。**未单独构造外部凭证/Secret 配置项** | 部分核对 |
| DL28 | `FILES()` 的 JSON / NDJSON（调用会失败） | `format='json'`/`'ndjson'` → `ERROR 1235 ... FILES() format 'json'/'ndjson' is not supported`。仍失败 → 与原文一致 | 一致 |
| DL29 | `FILES()` 的 `skip_header`、`enclose`、`escape` | 分别返回 `FILES() argument '...' is not supported`。仍不可用 → 与原文一致 | 一致 |
| DL30 | 持续流式导入、`COPY INTO` / Stage、多表原子导入 | `COPY INTO`/`CREATE STAGE`/`CREATE ROUTINE LOAD` 均解析失败。`BEGIN` 下多语句仍各自提交（见 DL15），未见多表原子导入能力。仍不可用 → 与原文一致 | 一致 |
| DL31 | 默认开启的自动数据 Compaction | 默认 `enabled=false`（DL16）。「不提供默认开启」成立 | 一致 |
| DL32 | 行存归并与主键表 Compaction | 对 `PRIMARY KEY` 表与 `orientation=row` 表执行 `ADMIN COMPACT` / HTTP `_compact`，返回与写入门禁相同的 `phase 0 has not implemented primary key / unique key table writes...`（HTTP `Status=Fail`）。不可用 → 与原文一致 | 一致 |
| DL33 | 导入历史类 `SHOW` / 系统表 | `SHOW LOAD` / `SHOW LOAD FROM demo` → `statement is not implemented`；`information_schema.loads` → table not found。仍不可用 → 与原文一致 | 一致 |

状态更新（2026-12-26）：DL28 所记的 `FILES()` JSON / NDJSON，由 #233 合入，当前状态为「main 上已合入，尚未发布」。
状态更新（2026-12-26）：DL29 所记的 `FILES()` CSV `skip_header` / `enclose` / `escape`，由 #246 合入，当前状态为「main 上已合入，尚未发布」。
状态更新（2026-12-26）：DL32 所记的行存归并与主键表 Compaction，由 #204 合入，当前状态为「main 上已合入，尚未发布」。#204 交付行存多段 Compaction、墓碑物理回收与旧文件 GC 联调，并把行存主键 / 唯一键表接入 `ADMIN COMPACT TABLE` 与 HTTP `_compact`，其测试覆盖 `PRIMARY KEY` 且 `orientation=row` 的表；非全量选择的行存 Compaction 仍返回 `Unsupported`。

### 2.7 相关参考与英文对照

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| DL34 | 相关参考指向 Stream Load、FILES()、HTTP 入口、Compaction | `docs/user-guide/` 下 `stream-load.md`、`files-table-function.md`、`http-interfaces.md`、`compaction.md` 均存在 | 一致 |
| DL35 | 英文版步骤与状态表述对照 | 正文能力边界（可用 INSERT/FILES/Stream Load/手动 Compaction；不提供 2PC、FILES JSON/通配/skip_header 等；1235 消息；`no compaction needed`）与中文同向。差异见 DL02：frontmatter 里程碑与英文开篇 “milestone M8” 对中文 `M6` / 双方表格 “M6 P0” | 部分核对 |

---

## 3. 统计

| 判定 | 条数 |
| --- | --- |
| 一致 | 30 |
| 不一致 | 1 |
| 部分核对 | 4 |
| 未核对 | 0 |
| 合计 | 35 |

不一致项：

- **DL02**：中文 `data-loading.md` frontmatter `milestone: M6`；英文 `data-loading.en.md` frontmatter `milestone: M8`，且英文开篇写 “It applies to milestone M8”。两边「计划提供」表均写 M6 P0。正文行为描述同向，元数据/里程碑标注不同。

部分核对：

- **DL17**：`enabled=true` 可启动进程，源码确有后台循环；未在本机等到一次自动归并完成。
- **DL22**：Stream Load 超时默认值、并发上限、`ErrorURL` 未在本记录单独复现（配置项存在；专项见 Stream Load 核对）。
- **DL27**：通配与 URL/对象存储路径已拒绝；外部凭证/Secret 未单独测。
- **DL35**：英文只做表述对照；里程碑标注差异已在 DL02 记为不一致。

未核对：无。

「尚未落地 / 本里程碑不提供」判定说明：DL14、DL26–DL33 等均按原文「不可用」核对；实测仍失败或未交付，记为**一致**。未发现「文档写未提供但实测已可用」的情况。

---

## 4. 收尾

- 自己启动的 `ferrolapd`（8030/9030、18040/19040、18041/19041）已停止；受保护端口 `19081`/`19082`/`19083`、`19270`/`19271`、`19290`/`19291` 仍在监听。
- 未推送，未开 PR，未改 CI / `.github` / 依赖版本。
- **这不表示 M8 通过，也不表示软件已发布。**
