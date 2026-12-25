# M8 Stream Load 文档本机核对记录

> 本记录只核对 `docs/user-guide/stream-load.md` 在本机能否按原文执行，以及文档所述行为与实测是否一致。  
> **这不表示 M8 通过，也不表示软件已发布。**  
> 未改 Stream Load 文档、用户文档或代码；不一致只记录。英文版 `docs/user-guide/stream-load.en.md` 只对照步骤与状态表述，不重跑。

## 1. 范围与环境

| 项 | 值 |
| --- | --- |
| 被核对文档 | `docs/user-guide/stream-load.md`（中文全文）；英文版只对照 |
| 基线 | `origin/main` 的 `0c736f04f848ec3ea64ffce823602315f13e7569`（#177）。开始前 `git fetch origin`，确认仍是该提交 |
| 工作树 | `/workspace/ferrolap-m8-stream-load-doc-walkthrough` |
| 分支 | `m8-stream-load-doc-walkthrough` |
| 核对时间（北京时间） | 2026-12-16 18:34 至 18:38（Asia/Shanghai，UTC+8） |
| 二进制 | 复用 `/workspace/ferrolap-m8-connect-doc-walkthrough-run/ferrolapd`（来自 `0c736f0` 源码），并复制到运行目录 `/workspace/ferrolap-m8-stream-load-doc-walkthrough-run/ferrolapd`。`--version` 输出 `ferrolapd 0.1.0` |
| 运行目录 | `/workspace/ferrolap-m8-stream-load-doc-walkthrough-run`（配置、数据、样例、日志、结果）。未写入仓库 |
| 端口 | 实测 `127.0.0.1:8030` / `9030` 空闲，主流程使用这两个端口。请求体上限用例用 `18030`/`19030`；并发上限用例用 `18031`/`19031`。未停止或改动 `19081`/`19082`/`19083`、`19270`/`19271`、`19290`/`19291` |
| 客户端 | HTTP 用本机 `curl`；SQL 用 MySQL 官方客户端 8.4.13（`/workspace/ferrolap-m8-deployment-doc-walkthrough-run/mysqlcli/mysql-8.4.13-linux-glibc2.28-x86_64-minimal/bin/mysql`，`Ver 8.4.13`），`--protocol=TCP --ssl-mode=DISABLED` |
| 账户 | 配置 `root` 空口令；`alice` / `secret`（与 MySQL 协议共用） |
| 未纳入基线的本地提交 | 未基于、未检出 `2d44b9a`、`6be9393`、`b842ed5`、`777e4d3`、`53136b8`、`9f8f311`、`e9e8f50`、`d96f428`、`41fcf57`、`e95486e`、`80261da`、`c1923e1` |

判定口径：**一致**表示实测与文档原文相符；**不一致**表示有出入；**部分核对**表示只核了对其中一部分；**未核对**表示本次未跑到或未能在合理成本内完成，不写成通过。

---

## 2. 逐项核对

### 2.1 接口：URL、方法与失败形态

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL01 | `PUT /api/{db}/{table}/_stream_load`；监听 `http.port`，默认 **8030**；`http.enabled` 默认 true | 配置 `http.enabled=true`、`port=8030`；`PUT http://127.0.0.1:8030/api/demo/orders/_stream_load` 可导入 | 一致 |
| SL02 | 本里程碑只注册 **PUT**；POST、GET 返回 **405**，响应头 `Allow: PUT` | `GET` → 405，头 `allow: PUT`；不带 `-X PUT` 的 `--data-binary`（POST）→ 405，头 `allow: PUT` | 一致 |
| SL03 | 下文「失败」除另有说明外，客户端看到 HTTP 200，JSON `Status` 为 `Fail`，原因在 `Message` | 库不存在、非法 `format`、冲突请求头、主键表写入等失败路径均为 HTTP 200 且 `Status=Fail` | 一致 |
| SL04 | 一次 Stream Load 对应一次快照提交 | 成功导入前后，数据目录下 snapshot 文件数由 38 增至 39（`label: snap_one`） | 一致 |

### 2.2 认证与 Expect

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL05 | 使用 HTTP Basic；用户来自 `[[auth.users]]`，与 MySQL 协议共用 | `root` 与 `alice:secret` 均可 Stream Load；同一 `alice` 可经 MySQL 协议连接 | 一致 |
| SL06 | 认证失败返回 401，且在读请求体之前；带 `Expect: 100-continue` 时不会先发 100 | 无认证、错误口令均 401；`curl -v` 带 `Expect: 100-continue` 时直接 `HTTP/1.1 401`，未见 `100 Continue` | 一致 |
| SL07 | 库表不存在或请求头无法接受时，返回 200 和 `Status=Fail`，此时还没有预占 label | `no_such_db` → 200 `Fail` `database 'no_such_db' not found`；`format=parquet` 失败后同 label `fmt_parquet` 可再成功导入，说明该失败路径未预占 label | 一致 |

### 2.3 请求体与 format

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL08 | 可带 `Content-Length` 或 chunked；上限 `http.stream_load_max_bytes`，默认 **10GB**；声明长度超限时在读体前失败 | 主配置为 `10GB`。另起实例将上限改为 **64** 字节：`Content-Length: 100` → 200 `Fail`，`Message` 含 `request body exceeds the stream load byte limit (64)`，`LoadBytes=0`。**未向默认 10GB 上限灌满实测** | 部分核对 |
| SL09 | 未声明长度时，读到的字节累计超过同一上限也会失败 | 同一 64 字节上限实例，chunked 发送 100 字节 → 200 `Fail`，同类超限消息，`LoadBytes=100` | 一致 |
| SL10 | 省略 `format` 与 `format=csv` 相同；其他 `format` 失败；`format: parquet` 的 `Message` 为 `format=parquet is not supported` | 省略 `format` 用默认 `\t` 成功；`format: parquet` → `Fail`，`Message` 正为文档所写 | 一致 |

### 2.4 本阶段支持的请求头

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL11 | 请求头名称不区分大小写 | `Label` / `Format` / `Column_Separator` 成功导入 | 一致 |
| SL12 | `column_separator` 默认制表符；`row_delimiter` 默认 `\n`；`line_delimiter` 为别名；两者都写且值不同则失败 | 默认 TSV 成功；仅 `line_delimiter` 成功；二者取值不同 → `Fail`，`Message`：`headers 'row_delimiter' and 'line_delimiter' are both set and differ` | 一致 |
| SL13 | `columns` 只做列名映射；未列出的列取 NULL；名字不存在 / 重复 / 含 `=` 表达式失败；`where` 失败；消息同文档 | 子集列导入后 `amount` 为 NULL；`no_such_col` → `stream load column 'no_such_col' not found`；重复 `id`、表达式、`where` 的 `Message` 均与文档一致 | 一致 |
| SL14 | `skip_header` / 别名 `skip_lines`；两者不同则失败 | `skip_header: 1` 成功；仅 `skip_lines: 1` 成功；两者不同 → 冲突失败 | 一致 |
| SL15 | `enclose` / `escape` 为单字节；包围字段内可含列/行分隔符 | `enclose: "` 导入含逗号与换行的字段成功 | 一致 |
| SL16 | `strip_outer_array` 与 `read_json_by_line` 不能同时为 true；消息 `strip_outer_array and read_json_by_line cannot both be true` | 同时为 true → `Fail`，消息一致 | 一致 |
| SL17 | CSV 下上述两开关为 true 失败（`Message` 分别为 `header '…' is not valid for format=csv`）；值为 false 时作未知头忽略并进 `Warnings` | true 两种均失败且消息一致；`strip_outer_array: false` + CSV 成功，`Warnings` 含 `unknown header 'strip_outer_array' ignored` | 一致 |
| SL18 | `max_filter_ratio` 默认 0；超限整次失败且可中途提前失败；须为 0～1 十进制，不接受科学计数法 | 默认 0 时列数不匹配立即 `Fail`；`1e-3` → `max_filter_ratio must be a decimal from 0 to 1 without an exponent`；`0.5` 下先好后坏，在 11/21 时提前 `Fail` | 一致 |
| SL19 | `timeout` 超过上限截断，导入继续，带 `Warnings`，`Status` 仍可为 `Success` | `timeout: 7200` → `Success`，`Warnings`：`timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s` | 一致 |
| SL20 | 语义性不支持头（含 `merge_type`、`partial_columns` 等）返回错误；其余未知头忽略并进 `Warnings`/`Message` | `merge_type` / `partial_columns` → `stream load header '…' is not supported`；`foo: bar` 成功且警告未知头 | 一致 |
| SL21 | `format=json` 带 CSV 专用头（如 `column_separator`）解析即失败 | `Message`：`header 'column_separator' is not valid for format=json` | 一致 |
| SL22 | `jsonpaths`、`json_root` 按未知头忽略并写 `Warnings` | 二者分别成功，`Warnings` 含对应未知头提示 | 一致 |

状态更新（2026-12-26）：SL13 所记的 `columns` 表达式与 `where` 过滤，由 #254 合入，当前状态为「main 上已合入，尚未发布」。

### 2.5 响应字段

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL23 | 进入导入后 HTTP 均为 200；`Status` 为 `Success` / `Fail` / `Label Already Exists`；单机不出现 `Publish Timeout` | 成功、失败、label 冲突均为 200；未见 `Publish Timeout` | 一致 |
| SL24 | 已定字段含 `TxnId`、`Label`、`Status`、`Message`、行计数、`LoadBytes`、`LoadTimeMs`、`ErrorURL`、`ExistingJobStatus`、`Warnings`、`TwoPhaseCommit`；`NumberUnselectedRows` 为 0；`TwoPhaseCommit` 恒 `"false"`；分阶段耗时尚未提供 | 成功响应该有字段齐全；`NumberUnselectedRows=0`；各响应 `TwoPhaseCommit` 均为 `"false"`；未见分阶段耗时字段 | 一致 |
| SL25 | 失败 `Message` 可附带最多 10 条错误样本；成功响应不附带错误样本 | `Fail` 多样本时 `Message` 含 10 个 `row N:`；`Success` 且有过滤行时 `Message` 为 `OK`，不含错误样本 | 一致 |

### 2.6 label 幂等

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL26 | `VISIBLE`：`Status` `Label Already Exists`，`ExistingJobStatus` `"FINISHED"` | 重复成功 label → `FINISHED`，`Message` 含 `(VISIBLE)` | 一致 |
| SL27 | `PREPARE`：`ExistingJobStatus` `"RUNNING"` | 大导入进行中并发同 label → `RUNNING`，`Message` 含 `(PREPARE)` | 一致 |
| SL28 | 已 `ABORTED` 的 label 可以复用 | 中途杀掉客户端后，同 label 再次导入成功 | 一致 |
| SL29 | `PREPARED` 若出现则 begin 拒绝，`ExistingJobStatus` `"PREPARED"` | 两阶段提交不可用，无法构造 `PREPARED` | 未核对 |
| SL30 | 提交期 `LabelTaken`：`Status` 仍为 `Label Already Exists`，但省略 `ExistingJobStatus` | 未构造提交期竞态 | 未核对 |
| SL31 | 经查询协议暴露同一冲突时错误码 **1105 / HY000**，不使用 1062 | 本次未把 label 冲突改经查询协议复现 | 未核对 |

### 2.7 表模型与两阶段提交

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL32 | 主键/唯一键表 Stream Load 返回 200 `Fail`，`Message` 为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`；经 MySQL 协议为 **1235 / 42000** | Stream Load 消息一致；`INSERT` 到主键表得 `ERROR 1235 (42000)` 且同一消息 | 一致 |
| SL33 | `two_phase_commit: true` → `Fail`，`Message` `two_phase_commit is not supported in this version`；`TwoPhaseCommit` 恒 `"false"` | 实测一致 | 一致 |

### 2.8 CSV / JSON 格式、过滤、并发与错误日志

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL34 | 列数不匹配计过滤；未包围 `\N` 为 NULL；空字段为空串；包围的 `\N` 为普通文本 | 与文档一致（`enclose` 下验证三类写法） | 一致 |
| SL35 | JSON 三种形态；空体、只含空白、`[]` 均为 0 行成功 | 三种形态成功；空体/空白/`[]` 均为 0 行 `Success` | 一致 |
| SL36 | 键名大小写不敏感；缺键 + `NOT NULL` 过滤；`columns` 未列出的列不读键；折叠后重复键过滤 | 均与文档一致 | 一致 |
| SL37 | JSON `null` 为 SQL NULL；字符串 `\N` 不是 NULL；对象写入数值列过滤 | 均与文档一致 | 一致 |
| SL38 | NDJSON 空白行跳过；非空白超长行（>1 MiB）为过滤行 | 空白行不计入总行；>1 MiB 行 `Filtered=1` | 一致 |
| SL39 | `VARCHAR` 超长始终过滤，与 `strict_mode` 无关 | `strict_mode` false/true 下均过滤超长行 | 一致 |
| SL40 | 有过滤行且明细写入成功时带 `ErrorURL`；可下载错误日志 | `ErrorURL` 形如 `/api/_load_error_log?file=<txn_id>`；下载含 `ferrolap-load-error-log v1` 与明细 | 一致 |
| SL41 | `max_concurrent_loads` 已满时 `Status=Fail`，消息 `server.max_concurrent_loads is full`，且不开始导入 | 实例设为 1，占用中并发第二次 → 消息一致，`LoadBytes=0` | 一致 |

### 2.9 curl 示例与当前限制

| ID | 文档原文（摘要） | 实测结果 | 判定 |
| --- | --- | --- | --- |
| SL42 | 文档 CSV curl 示例 | 按示例成功，装入 2 行 | 一致 |
| SL43 | 文档按行 JSON curl 示例 | 按示例成功，装入 2 行 | 一致 |
| SL44 | 客户端中途断开或请求体空闲超过 `timeout`，已保留 label 会被中止 | 中途杀客户端后同 label 可复用（见 SL28）。**未单独构造请求体空闲超时** | 部分核对 |
| SL45 | 主键表和唯一键表仍返回失败 | 见 SL32 | 一致 |
| SL46 | `jsonpaths` 与 `json_root` 尚未提供 | 见 SL22 | 一致 |
| SL47 | 进行中 Stream Load 与同表 `TRUNCATE` 没有单独 `Conflict` 响应 | 本次未跑该组合 | 未核对 |
| SL48 | 错误明细最多 1000 条 / 64 MiB 截断；label 保留 3 天 | 未构造截断，也未验证 3 天保留 | 未核对 |
| SL49 | 单个 JSON 对象或数组元素超过 1 MiB 则整次失败；深度超过 127 层过滤 | 未构造单对象/元素超限，也未测 127/128 层 | 未核对 |

### 2.10 英文版对照（不重跑）

| ID | 对照点 | 结论 | 判定 |
| --- | --- | --- | --- |
| SL50 | 步骤与状态主张（方法、认证、请求头、label begin 路径、超时截断、主键/两阶段、过滤与 `ErrorURL`、并发满载等） | 与中文同向；关键实测 `Message` 两边均有对应 | 一致 |
| SL51 | `read_json_by_line` 在 CSV 下非法时的 `Message` | 中文写明 `header 'read_json_by_line' is not valid for format=csv`；英文写「与上一行互斥规则相同」，未逐字重复该 Message。属表述详略，不是相反状态 | 一致 |
| SL52 | 文前元数据 `milestone` | 中文 frontmatter 为 `M6`，英文为 `M8` | 不一致 |

---

## 3. 统计

| 判定 | 条数 |
| --- | --- |
| 一致 | 43 |
| 不一致 | 1 |
| 部分核对 | 2 |
| 未核对 | 6 |
| 合计 | 52 |

不一致项：

- **SL52**：中文 `stream-load.md` frontmatter `milestone: M6`；英文 `stream-load.en.md` frontmatter `milestone: M8`。正文行为描述同向，仅元数据标注不同。

部分核对：

- **SL08**：用 64 字节上限验证了超限失败机制；未灌满默认 10GB。
- **SL44**：验证了客户端中途断开后 label 可复用；未单独测请求体空闲超时。

未核对：

- **SL29**：`PREPARED` / `ExistingJobStatus=PREPARED`
- **SL30**：提交期 `LabelTaken` 省略 `ExistingJobStatus`
- **SL31**：查询协议下 label 冲突 1105 / HY000
- **SL47**：与 `TRUNCATE` 并发组合
- **SL48**：错误日志 1000 条 / 64 MiB 截断与 label 3 天保留
- **SL49**：单对象/元素 >1 MiB 整次失败；JSON 深度 127/128

---

## 4. 收尾

- 自己启动的 `ferrolapd`（8030/9030，以及 18030/19030、18031/19031）已停止；受保护端口 `19081`/`19082`/`19083`、`19270`/`19271`、`19290`/`19291` 仍在监听。
- 未推送，未开 PR，未改 CI / `.github` / 依赖版本。
- **这不表示 M8 通过，也不表示软件已发布。**
