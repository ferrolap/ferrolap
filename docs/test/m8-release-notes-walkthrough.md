# M8 发布说明核对（v0.1.0 草稿）

> **声明：** 本记录只核对 `docs/release-notes/v0.1.0.md` / `v0.1.0.en.md` 与当前代码、已有测试记录是否一致。  
> **不表示 M8 通过，也不表示软件已发布。**  
> 未改发布说明、用户文档或代码；不一致只记录。

## 元信息

| 项 | 值 |
| --- | --- |
| 核对日期（Asia/Shanghai） | 2026-12-16 |
| 基线提交 | `0c736f04f848ec3ea64ffce823602315f13e7569`（origin/main，#177） |
| 工作树 | `/workspace/ferrolap-m8-release-notes-walkthrough` |
| 分支 | `m8-release-notes-walkthrough` |
| 对照对象 | 该提交上的代码与仓库内已有记录（`docs/test/`、`tests/clients/` 等） |
| 本机冒烟 | 自该工作树 `cargo build -p ferrolap-server --bin ferrolapd --locked --offline`；监听 `127.0.0.1:19100` / `19101`；数据目录 `/workspace/ferrolap-m8-release-notes-walkthrough-run/data`；核对后已停止。未改动 `19081` / `19082` / `19083` |
| 未纳入基线的本地提交 | 未基于、未检出 `53136b8`、`777e4d3`、`b842ed5`、`6be9393`、`2d44b9a` |

**关于 `6be9393`：** 该本地提交拟在发布说明中补充「#175 之后，结束引号后有多余字节或引号未闭合的行会判为坏行」。**main 上的中英文发布说明都还没有这一句。** 下文单独记为缺口，不把它当作 main 已有内容。

---

## 核对方法

1. 通读中英文发布说明全文，按章节摘录主张。  
2. 对照 `crates/` 默认值与实现、`docs/test/m5-acceptance.md`、`docs/test/m7-acceptance.md`、`docs/test/m3-acceptance.md`、`docs/test/m4-acceptance.md`、`docs/test/m8-*-validation.md`、`tests/clients/**/RESULTS.zh.md` 等。  
3. 对本机可低成本复现的项做一次冒烟（握手版本、`@@max_allowed_packet`、健康检查、明细表读写、拒绝的 DML、主键写入拒绝、orientation 查询拒绝、事务语句独立提交、Stream Load、空 `files_allowed_dirs`）。  
4. 每条给出：发布说明原文（摘要）、对照、实际结论、是否一致。

---

## 逐条核对

### A. 草稿声明与「不表示 M8 通过」

| ID | 发布说明原文（摘要） | 对照 | 实际结论 | 一致？ |
| --- | --- | --- | --- | --- |
| A1 | 中文：软件尚未发布；不是已发布的 v0.1.0，也不是 GitHub Release 正文。英文同义。 | 文首 front matter `status: draft`、`product_version: unreleased` | 草稿声明完整 | 一致 |
| A2 | 中文：部署文档本地提交并通过只读评审，**不表示 M8 通过**，也不表示阶段 0 已准出。英文同义。 | `docs/test/m5-acceptance.md` §5、`docs/test/m7-acceptance.md` §9 均写签收待确认；本草稿 §3、§9.1 亦不宣称 M5/M7/M8 通过 | 未把 M8 写成通过 | 一致 |
| A3 | 未取证的客户端结论不写成「已验证」 | §3.1 表后有「未写成已验证」清单 | 表述与矩阵结构相符 | 一致 |

### B. §1 版本与定位

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| B1 | 计划产品版本 v0.1.0；阶段 0 单机 MVP；M0–M8；M9 不包含；单进程 `ferrolapd` | `conf/ferrolap.toml` 与本机启动日志 `ferrolapd 0.1.0` / `ferrolapd ready` | 形态与草稿定位相符；产品仍为 unreleased | 一致 |
| B2 | 定位「不建议生产使用」标为 PRD 建议、待 Wei 确认 | 文内已标「待确认」 | 未写成已确认对外承诺 | 一致 |

### C. §2 新功能（能力是否确实已具备）

#### C.1 协议与客户端（§2.1）

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| C1 | MySQL 协议，默认端口 **9030**；`server_version` 默认 `8.0.33-ferrolap`（不拼产品版本号） | `crates/ferrolap-common/src/config.rs`：`DEFAULT_PORT = 9030`、`DEFAULT_SERVER_VERSION = "8.0.33-ferrolap"`；本机握手 payload 为 `8.0.33-ferrolap` | 握手默认值与端口一致。说明：SQL `VERSION()` 本机返回 `8.0.0-Ferrolap-0.1.0`，与握手 `server_version` 不是同一字段；发布说明写的是握手 `server_version`，未把 `VERSION()` 写成 `8.0.33-ferrolap` | 一致 |
| C2 | 默认插件 `mysql_native_password`，支持 AuthSwitch；用户来自 `[[auth.users]]`（可含隐式空密码 `root`） | `config.rs` 隐式 root 注释与测试；`docs/test/m5-acceptance.md` AuthSwitch / 9.x 记录 | 与代码和 M5 记录相符 | 一致 |
| C3 | 已实现 `COM_QUERY`（含多语句）、`COM_INIT_DB`、`COM_PING`、`COM_QUIT`、`COM_FIELD_LIST`；预处理 PREPARE/EXECUTE/CLOSE（PREPARE 仅 SELECT）；无 TLS | 协议 crate 与 M5/M7 记录；本机 `--skip-ssl` 可连 | 与已有实现与记录相符 | 一致 |
| C4 | `BEGIN`/`COMMIT`/`ROLLBACK` 接受，但每条语句独立提交，`ROLLBACK` 不撤销已执行写入 | 本机：`BEGIN; INSERT ...; ROLLBACK;` 后行仍在 | 行为与原文一致 | 一致 |

#### C.2 DDL / DML / 查询（§2.2–2.4）

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| C5 | `CREATE`/`DROP DATABASE`、`CREATE TABLE` 明细模型、`SHOW*`、`KILL QUERY` 等 | M3/M4 验收、本机建库建表 `SHOW`；`KILL QUERY` 有 `ferrolap-server` / `ferrolap-session` 测试 | 已具备 | 一致 |
| C6 | `orientation=row` / `hybrid` 可解析入库，查询时返回 `Unsupported` | `ferrolap-query/src/catalog.rs`：row 查询消息含 phase 0 未实现；hybrid 为 phase 2。本机均为 `ERROR 1235 (42000)`，Message 分别为上述英文句 | 能力判断正确。协议可见码为 1235/42000；`Unsupported` 对应 `ErrorKind::Unsupported`（见 `ferrolap-storage-api/src/phase0.rs` 注释）。记入备注，不算与代码矛盾 | 一致（附注：用户可见为 1235/42000） |
| C7 | `INSERT VALUES` / `INSERT SELECT`；不支持 `UPDATE`/`DELETE`/`INSERT OVERWRITE`/`INSERT ... WITH LABEL` | 本机 INSERT 成功；`UPDATE`/`DELETE` 为 1235/42000 | 一致 | 一致 |
| C8 | `SELECT` JOIN/聚合/窗口/子查询/CTE；`EXPLAIN [ANALYZE]`；`information_schema`；第一批兼容函数清单见 `functions.md` | `docs/test/m8-tpch-query-validation.md`、`m8-ssb-query-validation.md`、`m8-clickbench-*.md`；`docs/reference/sql/functions.md` 存在 | 查询与函数面有代码与验证记录支撑；发布说明未把基准正确性写成性能基线 | 一致 |

状态更新（2026-12-26）：C6 所记的 `orientation=row` 查询，对主键 / 唯一键行表由 #198 合入（持久化行存由 #200 接入 `ferrolapd`），当前状态为「main 上已合入，尚未发布」；`orientation=hybrid` 的查询与 `orientation=row` 的明细表查询在 main 上仍返回 `Unsupported`。
状态更新（2026-12-26）：C7 所记的 `UPDATE` / `DELETE`，在主键 / 唯一键行表上执行时，`UPDATE` 要求单个完整主键等值条件，`DELETE` 另外接受完整主键的 `IN` 条件。满足这些条件的 `UPDATE` / `DELETE` 由 #198 合入，当前状态为「main 上已合入，尚未发布」；`INSERT OVERWRITE` 与 `INSERT ... WITH LABEL` 在 main 上仍不可用。

#### C.3 类型 / 导入 / 表模型（§2.5–2.7）

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| C9 | 已具备类型列表（含 `DECIMAL(p,s)` p≤38、`JSON` 以字符串存储等） | 用户/参考文档与类型相关会话测试；本机 `DECIMAL` 列可建 | 与「已具备」表述相符；JSON 函数范围文内已标待确认 | 一致 |
| C10 | Stream Load `PUT /api/{db}/{table}/_stream_load`，默认 HTTP **8030**，CSV/JSON，体默认上限 10GB；label 幂等约 3 天；`Label Already Exists`；`two_phase_commit` 恒 `false` | `HttpConfig::DEFAULT_PORT = 8030`；`default_stream_load_max_bytes = "10GB"`；`LABELED_KEEP_MS = 3 * 24 * UNLABELED_KEEP_MS`（`txn_manager.rs`）；本机 Stream Load Success，重复 label 返回 `Label Already Exists`，`TwoPhaseCommit:"false"` | 一致 | 一致 |
| C11 | 识别的请求头子集；语义性不支持头报错；`jsonpaths`/`json_root` 按未知头忽略 | `docs/user-guide/stream-load.md` 与发布说明 §3.2 同义 | 与用户指南一致 | 一致 |
| C12 | `FILES()` 本地 csv/parquet；默认空 `files_allowed_dirs` 拒绝 | `files_messages.rs` `EMPTY_WHITELIST`；本机 1235：`FILES() is disabled because storage.files_allowed_dirs is empty` | 一致 | 一致 |
| C13 | 仅明细列存可写；主键/唯一键写入明确报错；Segment **v0 = Parquet**；Compaction `enabled` 默认关闭，可手动触发 | `PHASE0_PK_UNIQUE_WRITE`；本机 PK/UK `INSERT` 1235；`SEGMENT_FORMAT_PARQUET_V0`；`StorageCompactionConfig::default().enabled == false` | 一致 | 一致 |
| C14 | `GET /api/health`、`GET /metrics` | 本机 health JSON `ready:true`；metrics 为 Prometheus 文本 | 一致 | 一致 |

状态更新（2026-12-26）：C13 所记的主键 / 唯一键写入，对行存主键 / 唯一键表由 #198、#200 合入，当前状态为「main 上已合入，尚未发布」；列存主键 / 唯一键表写入在 main 上仍被拒绝。

### D. §3 客户端矩阵

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| D1 | `mysql` CLI 8.4.13.1 / 9.7.4.1 结论 | `docs/test/m5-acceptance.md` §2、§3 | 版本与「可连接 / 9.x 需插件目录否则 2059」相符；未把其他 9.x 写成已测 | 一致 |
| D2 | Connector/J 8.4.0、9.7.0（含预处理矩阵）；26.10.0 非门禁文本协议；8.2.0 仅 DBeaver 驱动 | M5 验收；`docs/test/m7-acceptance.md` M7-02；`tests/clients/gui_smoke_status_rerun/RESULTS.zh.md`（驱动 8.2.0） | 未把 26.10.0 写成替代 9.7.0 | 一致 |
| D3 | PyMySQL 1.2.4；mysqlclient 2.3.2；Go `go-sql-driver/mysql` v1.9.2 预处理 7/7 | M5；`tests/clients/go_prepared_probe/RESULTS.zh.md`（7 通过） | 一致 | 一致 |
| D4 | DBeaver Community 26.3.0 四项冒烟成功 | `tests/clients/gui_smoke_status_rerun/RESULTS.zh.md` | 与「最新一轮」记录相符；且记录本身声明不作 M7 签收 | 一致 |
| D5 | 未列入上表者、TLS、Go `interpolateParams=true`、非 SELECT Prepare 等「未写成已验证」 | 与 M7 「未验证范围」及文内排除项 | 没有把未测客户端写成已验证 | 一致 |

### E. §4 限制

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| E1 | 无 TLS、无 RBAC；无 UPDATE/DELETE/分区/生产 PK·UK 写入等 | 代码与本机冒烟；配置中预留的非 MySQL 协议开关为 true 时拒绝启动 | 一致 | 一致 |
| E2 | 无 `COM_STMT_SEND_LONG_DATA` / `COM_CHANGE_USER` / `COM_RESET_CONNECTION`（1047）；无 `LOAD DATA LOCAL INFILE` | `docs/test/m7-acceptance.md` §8：`COM_STMT_RESET` 1047 | 与记录相符 | 一致 |
| E3 | 自动数据 Compaction 默认关闭；不是「完全没有 Compaction」 | config 默认 `enabled: false`，`manifest_merge` 默认 true；手动 `ADMIN COMPACT` / HTTP `_compact` 文档存在 | 一致 | 一致 |
| E4 | `@@max_allowed_packet` 固定 67108864 | `ferrolap-query/src/variables.rs`；本机查询返回 67108864 | 一致 | 一致 |

状态更新（2026-12-26）：E1 所记的 `UPDATE` / `DELETE` 与生产主键 / 唯一键写入，对主键 / 唯一键行表由 #198、#200 合入，当前状态为「main 上已合入，尚未发布」；E1 所列的 TLS、RBAC 与分区不在此说明范围内。

### F. §5 安全提示

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| F1 | 空密码账户仅允许回环监听，否则拒绝启动 | `config.rs` `refusing to start: user ... empty password and listen_host ... is not loopback`；M5-08 startup 用例 | 一致 | 一致 |
| F2 | `/api/health` 与 `/metrics` 无独立鉴权；无 TLS | 本机无认证即可 GET；配置无 TLS 开关交付 | 一致 | 一致 |

### G. §7 基准结果（无性能数字）

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| G1 | 正式性能基线尚未产出；不提供、不编造任何耗时或对比数字 | 通读 §7 中英文；无 ms/QPS/几何平均等数字。`docs/test/m8-*-validation.md` 亦声明不产出性能基线；M7-05 / M5-06 记为未跑 | 一致 | 一致 |
| G2 | 仓库有基准脚本 ≠ 正式基线或 M8 性能门禁已满足 | `docs/test/benchmarks.md` 存在；M8 验证记录明确「不表示 M8 通过」 | 一致 | 一致 |

### H. §8 许可证

| ID | 原文摘要 | 对照 | 结论 | 一致？ |
| --- | --- | --- | --- | --- |
| H1 | 项目许可证 Apache-2.0；`cargo deny` 检查；移植代码保留 NOTICE | 根目录 `LICENSE`（Apache 2.0）、`NOTICE`、`deny.toml` `licenses` 含 `Apache-2.0` | 一致 | 一致 |

### I. 中英文是否互相矛盾

| ID | 检查 | 结论 | 一致？ |
| --- | --- | --- | --- |
| I1 | 章节结构（§1–§9 及小节） | 中英文均为 167 行，小节一一对应 | 一致 |
| I2 | 草稿/里程碑声明、客户端版本号、端口、限制、安全、基准「无数字」、许可证 | 抽样对照含义相同 | 一致 |
| I3 | 未发现中英文对同一事实给出相反结论 | — | 一致 |

### J. 缺口与观察（不记为「与原文主张矛盾」，但需单独说明）

| ID | 说明 | 依据 |
| --- | --- | --- |
| J1 | **main 中英文发布说明均未记载** #175 之后带引号 CSV「结束引号后多余字节 / 引号未闭合 → 坏行、过滤行数可能变化」 | 对 `docs/release-notes/` 检索无「坏行 / #175 / 引号未闭合」等句。本地未合入提交 `6be9393` 曾拟补充；**核对时不把它当作 main 已有内容** |
| J2 | 发布说明多处使用反引号 `Unsupported` 描述拒绝类错误；本机 MySQL 协议路径可见为 `ERROR 1235 (42000)` + 具体 Message | 与 `ErrorKind::Unsupported` 及错误映射一致；与近期部分用户文档「去掉内部类别名、保留 1235/42000」的收口方向相比，发布说明仍偏内部类别名。属表述风格观察，未把能力写错 |
| J3 | SQL `VERSION()` 本机为 `8.0.0-Ferrolap-0.1.0`，握手 `server_version` 为 `8.0.33-ferrolap` | 发布说明 §2.1 写的是握手默认值，未把二者写成同一个串；读者若把 `VERSION()` 当成 `server_version` 可能误读。属易混点观察，不判 §2.1 原文错误 |

---

## 汇总

| 类别 | 数量 |
| --- | --- |
| 判定为**一致**的核对项（A–I 表内） | **36** |
| 判定为**不一致**（发布说明主张与代码/已有记录相反） | **0** |
| 缺口 / 观察（J1–J3） | **3**（其中 J1 为 main 尚未收录的 #175 行为说明） |

**总评：** 在 `0c736f0` 基线上，v0.1.0 发布说明草稿的草稿声明、能力清单、客户端矩阵边界、限制、安全提示、无性能数字、许可证，以及中英文对应关系，与当前代码和已有测试记录**未发现事实性不一致**。需要单独跟踪的是：**main 仍未写入 #175 带引号 CSV 坏行判定变化说明（J1）**。

本记录**不表示 M8 通过，也不表示软件已发布**。

## 本机冒烟环境（已停止）

| 项 | 值 |
| --- | --- |
| 二进制 | `/workspace/ferrolap-m8-release-notes-walkthrough-run/target/debug/ferrolapd`（由本工作树 `0c736f0` 构建） |
| MySQL | `127.0.0.1:19100` |
| HTTP | `127.0.0.1:19101` |
| 客户端 | 本机 `mysql` 命令行客户端 15.2，使用 `--skip-ssl`。发布说明写的 `--ssl-mode=DISABLED` 未在本机这个客户端二进制上复测 |
| 他人进程 | `127.0.0.1:19081` / `19082` / `19083` 上的 `ferrolapd` 在核对前后均在监听，未停止 |
