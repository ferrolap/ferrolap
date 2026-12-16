# M8 快速开始文档本机逐步核对记录

> 本记录只核对 `docs/user-guide/quick-start.md` 在本机能否按原文逐步完成，以及文档所述行为与实测是否一致。  
> **不表示 M8 通过，也不表示软件已发布。**  
> 未改快速开始、用户文档或代码；不一致只记录。本文面向阶段 0，软件尚未发布。

## 1. 范围与环境

| 项 | 值 |
| --- | --- |
| 被核对文档 | `docs/user-guide/quick-start.md`（快速开始，中文）；英文版 `docs/user-guide/quick-start.en.md` 只对照步骤，不重跑 |
| 基线 | `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。核对前 `git fetch origin`，确认 `origin/main` 仍是该提交 |
| 工作树 | `/workspace/ferrolap-m8-quick-start-walkthrough` |
| 分支 | `m8-quick-start-walkthrough` |
| 核对时间（北京时间） | 2026-12-16 18:00 至 18:07（Asia/Shanghai，UTC+8） |
| 构建 | `CARGO_TARGET_DIR=/workspace/ferrolap-m8-quick-start-walkthrough-run/target`，在仓库根目录执行文档命令 `cargo build --release --bin ferrolapd`；约 5 分 38 秒完成；产物实际路径为 `/workspace/ferrolap-m8-quick-start-walkthrough-run/target/release/ferrolapd`（下文记为 `<bin>`）。因构建产物放到仓库外，未使用文档示例路径 `target/release/ferrolapd`；路径差异按核对要求不记为文档错误 |
| 版本 | `<bin> --version` 输出 `ferrolapd 0.1.0` |
| 工具链 | `rust-toolchain.toml` 指定 Rust 1.100.0；构建使用该工具链 |
| 运行数据 | `/workspace/ferrolap-m8-quick-start-walkthrough-run`（配置副本、数据目录、`orders.tsv`、日志、结果文本）。主流程配置在示例基础上把 `storage.data_dir` 与 `log.dir` 改为该目录下的绝对路径，端口保持文档默认 `8030`/`9030`；数据未写入仓库 |
| 端口 | 实测 `127.0.0.1:8030` 与 `9030` 空闲，主流程使用这两个端口。数据目录冲突用例改用 `18030`/`19030` 与 `18040`/`19040`。未停止或改动 `127.0.0.1:19081` / `19082` / `19083` 上的 `ferrolapd` |
| 客户端 | MySQL 官方客户端 8.4.13（路径 `/workspace/ferrolap-m8-deployment-doc-walkthrough-run/mysqlcli/mysql-8.4.13-linux-glibc2.28-x86_64-minimal/bin/mysql`，`Ver 8.4.13`）。连接时使用 `--protocol=TCP --ssl-mode=DISABLED`；亦验证了文档首条不带 TLS 选项的连接命令可成功。HTTP 用本机 `curl` |
| 未纳入基线的本地提交 | 未基于、未检出 `2d44b9a`、`6be9393`、`b842ed5`、`777e4d3`、`53136b8`、`9f8f311`、`e9e8f50`、`d96f428`、`41fcf57`、`e95486e` |

判定口径：**一致**表示实测与文档原文相符；**不一致**表示有出入；**未核对**表示本次未跑到或未能在合理成本内完成，不写成通过。路径因核对要求改到仓库外的差异不记为不一致。

---

## 2. 逐项核对

### 2.1 构建与不带配置运行（§1、§2）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q1 | 仓库根目录执行 `cargo build --release --bin ferrolapd`；产物为 `target/release/ferrolapd` | 命令成功，退出码 0，约 5 分 38 秒。产物为可执行文件；因 `CARGO_TARGET_DIR` 指向仓库外，实际路径为 `<bin>`，`--version` 为 `ferrolapd 0.1.0` | 一致 |
| Q2 | `target/release/ferrolapd --version` 输出 `ferrolapd 0.1.0` | `<bin> --version` 输出 `ferrolapd 0.1.0` | 一致 |
| Q3 | 不带 `--config` 只打印版本号后退出，不监听任何端口 | 标准输出仅 `ferrolapd 0.1.0`，标准错误为空，退出码 0；`8030`/`9030` 未监听 | 一致 |

### 2.2 启动与健康检查（§2）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q4 | 带 `--config` 启动成功时，终端依次输出：`http listening 127.0.0.1:8030`、`ferrolapd 0.1.0`、`config ok (mysql); listen 127.0.0.1`、`mysql listening 127.0.0.1:9030`、`ferrolapd ready` | 使用仓库外配置副本（数据/日志目录绝对路径，端口仍为 8030/9030）启动，标准输出五行顺序与原文完全一致；标准错误为空。另在仓库根目录用 `conf/ferrolap.toml` 启动，标准输出同样一致（随后删除工作树内 `./data`/`./log`，未入库） | 一致 |
| Q5 | `9030` 为 MySQL 协议端口，`8030` 为 HTTP 端口 | `ss` 显示本进程监听 `127.0.0.1:9030` 与 `127.0.0.1:8030` | 一致 |
| Q6 | 示例配置显式 `backend = "local"`；数据目录由 `storage.data_dir` 指定，默认为 `./data` | 示例 `conf/ferrolap.toml` 含 `backend = "local"` 与 `data_dir = "./data"`。主流程用绝对路径数据目录；重启后计数仍为 5，与 local 持久化相符 | 一致 |
| Q7 | 省略 `storage.backend` 时标准错误提示：`WARN ferrolapd: 省略 storage.backend，数据仅存于内存，进程退出即丢失` | 从示例配置去掉 `backend` 行后启动，标准错误原文一致；服务仍就绪 | 一致 |
| Q8 | `curl -i http://127.0.0.1:8030/api/health` 就绪时 HTTP 200，响应体形如文档 JSON（含 `status`/`live`/`ready`/`checks`） | HTTP/1.1 200 OK；响应体为 `{"status":"ok","live":true,"ready":true,"checks":{"metastore":"open","listeners":{"http":"listening","mysql":"listening"},"shutting_down":false}}`，与原文一致 | 一致 |

### 2.3 连接（§3）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q9 | `mysql -h127.0.0.1 -P9030 -uroot` 可连接 | 用 MySQL 官方客户端 8.4.13 执行该命令，`SELECT 1` 成功返回 `1` | 一致 |
| Q10 | 若客户端默认尝试 TLS 而失败，可用 `mysql --protocol=TCP -h127.0.0.1 -P9030 -uroot --ssl-mode=DISABLED` | 该命令连接成功；后续 SQL 均用此形式 | 一致 |
| Q11 | `SHOW DATABASES;` 结果仅含 `information_schema` | 结果行为 `information_schema`（客户端默认非表格边框格式，内容与原文表一致） | 一致 |

### 2.4 建库建表（§4）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q12 | `CREATE DATABASE demo;` 与 `USE demo;` | 执行成功，无错误 | 一致 |
| Q13 | `CREATE TABLE orders (... ) DUPLICATE KEY (id);` | 建表成功 | 一致 |
| Q14 | 省略 `DUPLICATE KEY (id)` 时报 `column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY` | `ERROR 1210 (HY000): column 'amount' of type DECIMAL(18,2) cannot be used in DUPLICATE KEY`，与原文一致 | 一致 |
| Q15 | `SHOW CREATE TABLE orders;` 形如文档所示；`BUCKETS` 默认值与 CPU 核数有关，可能不同 | 返回语句与原文一致，本次为 `DISTRIBUTED BY RANDOM BUCKETS 8`（本机 `nproc=8`） | 一致 |

### 2.5 导入数据（§5）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q16 | `INSERT INTO orders VALUES (1001,...)` 三行 | 执行成功，退出码 0 | 一致 |
| Q17 | `printf '1004\tgizmo\t5.50\n1005\twidget\t1.25\n' > orders.tsv` | 在运行目录生成 `orders.tsv`，内容两行制表符分隔 | 一致 |
| Q18 | Stream Load 成功时 JSON 中 `Status` 为 `Success`；`NumberTotalRows`/`NumberLoadedRows` 为 2；`TxnId`/`LoadTimeMs` 会变化 | 响应含 Status=Success，NumberTotalRows=2，NumberLoadedRows=2，NumberFilteredRows=0，Label=orders_qs_001，LoadBytes=33；本次 TxnId=2，LoadTimeMs=6 | 一致 |
| Q19 | 重复同一 `label` 时 `Status` 为 `Label Already Exists`，数据不再次写入 | 再次 PUT 同 label：Status=Label Already Exists；随后查询仍为 5 行 | 一致 |

### 2.6 查询（§6）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q20 | `SELECT * FROM orders ORDER BY id;` 五行使 id 为 1001–1005，金额与名称与原文表一致 | 表格输出五行，内容与原文一致 | 一致 |
| Q21 | 按 `name` 汇总：`gadget/1/3.00`、`gizmo/1/5.50`、`widget/3/21.00` | 结果三行，数值与原文一致（客户端列宽空白略有不同，不影响内容） | 一致 |

### 2.7 停止与重启（§7）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q22 | 向进程发送 SIGTERM（或 Ctrl+C）可停止 | `kill -TERM` 后进程退出，`8030`/`9030` 不再监听 | 一致 |
| Q23 | `backend = "local"` 时重启后 `USE demo; SELECT COUNT(*) FROM orders;` 为 5 | 重启后计数为 5，表格与原文一致 | 一致 |
| Q24 | 省略 `storage.backend` 的内存后端：重启后表元数据仍在，但查询或写入失败，报错形如 `internal: table is unavailable: object missing at ...` | 重启后 `SHOW TABLES` 仍见表 `t`；`SELECT * FROM t` 报 `ERROR 1105 (HY000): internal: table is unavailable: object missing at db_1/tbl_1/snapshot/...json; not rolled back`，与原文形态一致 | 一致 |

### 2.8 常见问题（FAQ）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q25 | 同一 `data_dir` 同时只能被一个进程打开；需先停已运行进程 | 第二进程同数据目录、不同端口启动：标准输出先有 `http listening ...`，标准错误 `ferrolapd: conflict: acquire (held by another process) <data_dir>/LOCK: operation would block`，退出码 1 | 一致 |
| Q26 | 建表时报 `no database selected`：需先 `CREATE DATABASE` 与 `USE` | 未选库时 `CREATE TABLE ...` 报 `ERROR 1049 (42000): no database selected` | 一致 |
| Q27 | 端口被占用：修改配置中的 `mysql.port` 或 `http.port`，连接时用相同端口 | 主流程用 8030/9030；冲突用例改用 18030/19030 可正常就绪，说明改端口可行。本次默认端口空闲，未再人为制造占用后改回同一对端口 | 一致 |

### 2.9 英文版步骤对照（不重跑）

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q28 | 英文版步骤应与中文版对应；本次只对照、不重跑 | 中英文各 26 个代码块（bash/sql/json/text）内容逐字相同；章节结构一一对应（构建→启动→连接→建库建表→导入→查询→停止重启→FAQ）。未发现中英文对同一状态说法不同 | 一致 |

### 2.10 未执行的交叉引用

| ID | 文档原文（摘要） | 实测结果 | 一致？ |
| --- | --- | --- | --- |
| Q29 | 也可用 `FILES()` 表函数读本地文件，但需先配置 `storage.files_allowed_dirs`，见相关文档 | 快速开始正文未给出可直接粘贴的 `FILES()` 导入步骤，仅交叉引用；本次未执行 `FILES()` | 未核对 |

---

## 3. 汇总

| 判定 | 条数 |
| --- | --- |
| 一致 | 28 |
| 不一致 | 0 |
| 未核对 | 1 |
| **合计** | **29** |

表内 ID 清单（29）：Q1–Q29。  
未核对 ID：Q29（`FILES()` 交叉引用未实跑）。

**结论：** 按 `docs/user-guide/quick-start.md` 从构建、启动、健康检查、连接、建库建表、INSERT、Stream Load、查询到停止与重启后计数，以及文中失败示例与 FAQ 中能低成本复现的项，实测均与原文一致。未发现不一致项。英文版命令与示例输出块与中文版一致。构建产物、数据目录与日志均放在仓库外；自己启动的实例已全部停止；`19081`/`19082`/`19083` 上的 `ferrolapd` 仍在。

**不表示 M8 通过，也不表示软件已发布。**
