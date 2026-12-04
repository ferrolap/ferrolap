---
title: 用 Stream Load 导入数据
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M6
last_updated: 2026-12-04
---

# 用 Stream Load 导入数据

本文面向阶段 0，软件尚未发布。

> `ferrolapd --config` 会监听 HTTP，并提供 `PUT /api/{db}/{table}/_stream_load`。CSV 导入在 Basic 认证成功后执行，响应是 JSON `LoadResponse`。`format=json`（#144）和 `ErrorURL`（#143）尚未提供。

## 你将完成什么

用 curl 把 CSV 导入一张明细列存表，并了解认证、label、超时和并发限制。JSON 请求体还不能用。

## 计划接口

### URL 与方法

```text
PUT /api/{db}/{table}/_stream_load
```

`ferrolapd` 监听 `http.port`，默认 **8030**。`http.enabled` 默认为 true。

本里程碑以 **PUT** 为准。是否同时接受 POST，设计仍待实测确定，本文不把它写成已定行为。

一次 Stream Load 对应一次快照提交。

### 认证与 Expect

使用 **HTTP Basic**，用户来自配置中的 `[[auth.users]]`，与 MySQL 协议共用同一套账户。

认证失败返回 401，并且发生在读取请求体之前，因此带 `Expect: 100-continue` 时不会先发 100。库表不存在或请求头无法接受时，返回 200 和 `Status=Fail`，此时还没有预占 label。

### 请求体

计划同时支持 `Content-Length` 与 `Transfer-Encoding: chunked`。请求体按流解码、不落盘。设计中的大小上限为 `http.stream_load_max_bytes`，示例配置为 **10GB**。该配置键目前未被解析。

当前只支持 CSV。`format=json` 尚未提供（#144）。其他 `format` 值返回失败。

### 本阶段支持的请求头

下列名称以本里程碑 P0 清单为准。实现落地前，不要假设进程会识别这些头。

| 请求头 | 计划行为 |
| --- | --- |
| `label` | 幂等键，在同一库内唯一，保留 3 天。详见下文「label 幂等」。 |
| `format` | `csv` 或 `json`。 |
| `column_separator` | CSV 列分隔符。设计默认值为制表符 `\t`。 |
| `row_delimiter` | CSV 行分隔符。设计默认值为 `\n`。设计建议同时接受 `line_delimiter`；该别名尚未实现，以落地后的行为为准。 |
| `columns` | 阶段 0 只做**列名映射**。`columns` 中带表达式的写法（值中含 `=`）返回 `Unsupported`；`where` 请求头同样返回 `Unsupported`。表达式与 `where` 排在下一阶段（已定，尚未提供）。 |
| `skip_header` | 跳过 CSV 文件头部的行数。设计建议同时接受 `skip_lines`。 |
| `enclose` / `escape` | CSV 的包围符与转义符，均为单字节字符。 |
| `strip_outer_array` | JSON：把外层数组拆成多条记录。 |
| `read_json_by_line` | JSON：按行读取对象（NDJSON）。 |
| `max_filter_ratio` | 过滤行比例上限，默认 **0**。计算为 `Filtered / (Filtered + Loaded)`；超过阈值则整次导入失败，且计划在中途超限时提前失败。取值须为 `0`～`1` 的十进制小数，不接受科学计数法；超过 6 位的小数向下截断到 1e-6。 |
| `strict_mode` | 默认 `false`。为 `false` 时，类型转换失败的非 NULL 值写入可空列会变成 NULL，且不计入过滤行；为 `true` 时，这类行计为过滤行。列数不匹配、`VARCHAR` 超长始终计为过滤行，与该开关无关。向 `NOT NULL` 列写入 NULL 也始终过滤。 |
| `timeout` | 单位是秒。省略时使用 `http.stream_load_default_timeout`（默认 10 分钟），不是写死的 600 秒。上限是 `http.stream_load_max_timeout`（默认 30 分钟）与 `storage.txn_timeout` 中较小的一个。超过上限时按上限截断，导入继续，响应带 `Warnings`。 |
| `two_phase_commit` | 见下文「两阶段提交」。 |

**未知请求头的处理（已定，计划行为，尚未在 `main` 上实现）：**

- 语义性的不支持请求头（`merge_type`、`partial_columns`、`partitions`、`delete`、`sequence_col`、`hidden_columns`）**返回错误**，不会被静默忽略。
- 其余普通的未知请求头**被忽略**，并在响应的 `Warnings` 与 `Message` 中列出。
- `columns` 表达式与 `where` 在阶段 0 返回 `Unsupported`（见上表）。

`jsonpaths`、`json_root`、`compress_type` 不在本里程碑范围。`timezone` 与会话时区的对齐尚未确定，本文不描述其行为。

### 计划中的响应

进入导入流程后的 HTTP 状态码，设计建议一律使用 200 加 JSON，认证失败建议为 401。上述状态码尚未实现或实测，不能当作当前约定。

已定的 JSON 字段：

| 字段 | 含义 |
| --- | --- |
| `TxnId` | 导入事务标识 |
| `Label` | 本次使用的 label |
| `Status` | `Success`、`Fail` 或 `Label Already Exists`。单机不会出现 `Publish Timeout`。 |
| `Message` | 说明；失败时应包含原因，并附带前 10 条错误样本（已定）。有警告时追加警告文字。 |
| `NumberTotalRows` | 总行数 |
| `NumberLoadedRows` | 成功写入的行数 |
| `NumberFilteredRows` | 过滤行数 |
| `LoadBytes` | 读取的字节数 |
| `LoadTimeMs` | 耗时（毫秒） |
| `ErrorURL` | 仅在存在错误行时返回，用于取回错误日志的 URL；没有错误行则不返回 |
| `ExistingJobStatus` | 仅在 **begin 路径**因 label 已被占用而拒绝时填写，见下文。提交期 `LabelTaken` **省略**该字段（议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)）。 |
| `Warnings` | 字符串数组；出现超时截断等提示时才出现。有警告时不改变 `Status`（仍可为 `Success`）。 |
| `TwoPhaseCommit` | 本里程碑**恒为** `"false"`。 |

设计还建议补充 `NumberUnselectedRows` 以及若干分阶段耗时。这些字段尚未实现，是否出现以实现为准。

示例（展示计划形态，**不是**当前进程的实际输出）。该响应对应的请求：加载 1,000,000 行，请求头显式设置了 `max_filter_ratio: 0.001` 与 `timeout: 7200`。`max_filter_ratio` 默认为 0，若不显式放宽，存在过滤行时整次导入会失败；示例中有 1 行被过滤，过滤率为 1e-6，未超过 0.001，所以仍是 `Success`。`timeout: 7200` 超过 30 分钟上限，被截断并产生 `Warnings`；存在过滤行，所以返回 `ErrorURL`。按 U3（数据接入设计 §8.3，已定），过滤率中途超限就提前失败（不必等请求体读完）；本示例假定这 1 行过滤行是最后一行，过滤率在中途和结束时都未超限，因此导入没有提前失败，最终 `Status` 为 `Success`。

```json
{
  "TxnId": 1003,
  "Label": "orders_20261113_001",
  "Status": "Success",
  "Message": "OK; warning: timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s",
  "Warnings": ["timeout 7200s exceeds stream_load_max_timeout 1800s, clamped to 1800s"],
  "NumberTotalRows": 1000000,
  "NumberLoadedRows": 999999,
  "NumberFilteredRows": 1,
  "LoadBytes": 40888898,
  "LoadTimeMs": 2144,
  "ErrorURL": "http://127.0.0.1:8030/api/_load_error_log?file=1003",
  "TwoPhaseCommit": "false"
}
```

## label 幂等与提交期冲突

begin 时预占 label，事务记为 `PREPARE`。同一 label 的并发请求在 begin 就只成功一次，不必等到提交。已 `ABORTED` 的 label 可以复用。

**begin 路径**（label 已被占用时拒绝开始导入）：

| 现有 label 指向的事务状态 | 行为 | HTTP |
| --- | --- | --- |
| 不存在，或指向已 `ABORTED` 的事务 | 预占成功，开始导入 | 正常 |
| `PREPARE` | begin 拒绝 | `Status` 为 `Label Already Exists`，`ExistingJobStatus` 为 `"RUNNING"` |
| `VISIBLE` | begin 拒绝 | `Status` 为 `Label Already Exists`，`ExistingJobStatus` 为 `"FINISHED"` |
| `PREPARED` | 本里程碑不作为成功路径；若出现则 begin 拒绝 | `Status` 为 `Label Already Exists`；`ExistingJobStatus` 的文案建议为 `"PREPARED"`（两阶段提交不在本里程碑，该状态不是正式成功路径） |

**提交期冲突**（议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)，已裁定，必须写入本里程碑）：

- 提交期出现 `LabelTaken` 时，HTTP 响应的 `Status` 仍为 `Label Already Exists`，但**省略** `ExistingJobStatus`：不填 `"UNKNOWN"`，也不重读事务状态来补这个字段。
- begin 路径继续按已有事务状态填写 `ExistingJobStatus`，规则见上表。

错误形态：HTTP 使用 `Label Already Exists`。若经 MySQL 协议暴露同一错误（例如带 label 的 SQL 路径在后续出现），错误码为 **1105 / HY000**，**不使用 1062**。当前 `main` 上，`Error::label_already_exists` 经 MySQL 协议映射已经是 1105 / HY000，消息形如 `label '<label>' already used by txn <id> (<state>)`。Stream Load 的 HTTP 响应映射尚未实现。

## 超时截断

`timeout` 超过上限时按上限截断，导入照常进行，响应带 `Warnings`（例如说明已被截断），`Status` 仍可为 `Success`。省略 `timeout` 时使用 `http.stream_load_default_timeout`。超过 `http.stream_load_max_timeout` 或 `storage.txn_timeout` 时按较小的上限截断，导入继续，响应带 `Warnings`，`Status` 仍可为 `Success`。

## 进行中导入遇到 `TRUNCATE`

计划行为：进行中的 Stream Load 若遇到对该表的 `TRUNCATE`，提交返回 `Conflict`，不把本批行追加到清空后的表，表仍为空。该冲突经 MySQL 协议时，`ErrorKind::Conflict` 已映射为 **1105 / HY000**。HTTP 上的具体 JSON 字段以实现为准；当前没有 Stream Load 路径可以触发这一组合。

## 表模型与两阶段提交

- 只写入明细（Duplicate）、列存表。对未实现的唯一键表、主键表，必须明确报错，不得按明细表静默追加。脚手架里的 `ensure_stream_load_allowed` 已按同一规则检查表模型；经 MySQL 协议的对应消息为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`（1235 / 42000）。
- **两阶段提交不在本里程碑提供**，只预留接口。请求带 `two_phase_commit: true` 时计划返回 `Unsupported`；无论是否带该请求头，响应中的 `TwoPhaseCommit` **恒为** `"false"`。`TxnManager::prepare` 在本阶段同样为 `Unsupported`。现有脚手架 `prepare_two_phase` 的消息为 `two_phase_commit is not implemented in phase 0`。

## 格式、资源与错误行（计划）

**CSV**：`column_separator` 默认 `\t`，`row_delimiter` 默认 `\n`。`enclose` 包围的字段内可以出现列分隔符和行分隔符。列数与表定义不匹配时，该行计为过滤行。`\N` 表示 NULL、空字段表示空字符串，是设计建议，实现时待确认。

**JSON**：单个对象、`strip_outer_array=true` 的数组，或 `read_json_by_line=true` 的按行对象流。字段名按列名匹配，列名大小写不敏感。

**类型转换**：计划与查询共用同一套转换规则。`VARCHAR(n)` 按字符计长（utf8mb4）。整数溢出视为转换失败。`DECIMAL` 超出精度或标度时如何处理、以及 `VARBINARY` 在 CSV 中的编码，尚未完全确定，本文不展开。

**并发与内存**：HTTP Stream Load 与 SQL `INSERT` 共用 `[server] max_concurrent_loads`（默认 16）。名额在导入开始前占用，导入结束、失败、label 冲突、取消、超时或任务退出时释放。已满时 HTTP 返回 `Status=Fail`，消息为 `server.max_concurrent_loads is full`，并且不会开始这次导入。超过单次有效内存上限时的行为仍按存储实现；相关内存配置键目前多数仅出现在示例配置中，尚未全部接入配置结构。

**错误行与错误日志**：

- 每次导入只保存前 N 条错误行，超出部分只计数、不保存（已定）。N 可配置，设计建议默认 1000、配置名为 `http.load_error_log_max_rows`；**这个默认值与配置名只是建议，尚未确定，当前 `conf/ferrolap.toml` 与 `HttpConfig` 中也没有这一项**。
- 只有存在错误行时，响应才带 `ErrorURL`；没有错误行则不返回。
- 仅失败响应的 `Message` 附带前 10 条错误样本（已定，见 M6 P0 清单）。设计文档里该数字仍标为建议，以 P0 清单为准。成功响应不在 `Message` 中附带错误样本。
- 错误日志写入本地文件，不进入对象存储，也不由快照回收管理；取回接口需认证。见 [HTTP 入口](./http-interfaces.md)。

## 计划中的 curl 示例

CSV 示例可以对正在监听的 `ferrolapd` 使用。JSON 示例对应的 `format=json` 尚未提供。

CSV：

```bash
curl --location-trusted -X PUT \
  -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -H "Expect: 100-continue" \
  -H "label: orders_20261113_001" \
  -H "format: csv" \
  -H "column_separator: ," \
  -H "columns: id,name,amount" \
  --data-binary @orders.csv \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

按行 JSON：

```bash
curl --location-trusted -X PUT \
  -u "$FERROLAP_USER:$FERROLAP_PASSWORD" \
  -H "Expect: 100-continue" \
  -H "label: orders_json_001" \
  -H "format: json" \
  -H "read_json_by_line: true" \
  --data-binary @orders.ndjson \
  "http://127.0.0.1:8030/api/demo/orders/_stream_load"
```

## 当前限制

- 客户端中途断开，或请求体空闲超过本次 `timeout`，已保留的 label 会被中止，不会一直挂着。
- 主键表和唯一键表仍返回失败，不会按明细表写入。
- `ErrorURL` 尚未返回（#143）。有错误行时，失败响应的 `Message` 仍可附带最多 10 条样本。
- `format=json` 尚未提供（#144）。

SQL `INSERT` 仍然可用，说明见 [导入数据](./data-loading.md)。

## 相关参考

- [导入数据](./data-loading.md)
- [FILES() 表函数](./files-table-function.md)
- [HTTP 入口](./http-interfaces.md)
- [数据 Compaction](./compaction.md)
