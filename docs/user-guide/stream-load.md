---
title: 用 Stream Load 导入数据
lang: zh
status: draft
owner: 技术文档工程师
module: ingestion
doc_version: "1"
product_version: unreleased
milestone: M8
last_updated: 2026-12-25
---

# 用 Stream Load 导入数据

本文描述当前 `main` 上已合入、尚未发布的行为。软件尚未发布。

> `ferrolapd --config` 会监听 HTTP，并提供 `PUT /api/{db}/{table}/_stream_load`。CSV 与 JSON 导入在 Basic 认证成功后执行，响应是 JSON `LoadResponse`。有过滤行且错误明细写入成功时，响应带相对路径 `ErrorURL`。

## 你将完成什么

用 curl 把 CSV 或 JSON 导入一张明细列存表，或主键 / 唯一键行存表，并了解认证、label、超时和并发限制。

## 接口

### URL 与方法

```text
PUT /api/{db}/{table}/_stream_load
```

`ferrolapd` 监听 `http.port`，默认 **8030**。`http.enabled` 默认为 true。

本里程碑只注册 **PUT**。POST 和 GET 返回 **405**，响应头为 `Allow: PUT`，不会进入该导入路径。curl 用 `--data-binary` 而不写 `-X PUT` 时发出的是 POST，同样得到 405。

下文所说的请求「失败」，除另有说明外，客户端看到的都是 HTTP 200，响应 JSON 的 `Status` 为 `Fail`，原因写在 `Message` 中。

一次 Stream Load 对应一次快照提交。

### 认证与 Expect

使用 **HTTP Basic**，用户来自配置中的 `[[auth.users]]`，与 MySQL 协议共用同一套账户。

认证失败返回 401，并且发生在读取请求体之前，因此带 `Expect: 100-continue` 时不会先发 100。库表不存在或请求头无法接受时，返回 200 和 `Status=Fail`，此时还没有预占 label。

### 请求体

请求可以带 `Content-Length`，也可以用 `Transfer-Encoding: chunked`。请求体按流读取，不落盘。大小上限是 `http.stream_load_max_bytes`，默认 **10GB**。该配置已解析并用作请求体上限：声明的 `Content-Length` 超过上限时，在读取请求体之前返回 200 和 `Status=Fail`。未声明长度时，读到的字节累计超过同一上限也会失败。

支持 CSV 和 JSON。省略 `format` 与 `format=csv` 相同。其他 `format` 值返回失败。

### 当前支持的请求头

下列请求头会被识别。名称不区分大小写。`jsonpaths` 与 `json_root` 为规划中，见下表之后的说明。

| 请求头 | 行为 |
| --- | --- |
| `label` | 幂等键，在同一库内唯一，保留 3 天。详见下文「label 幂等」。 |
| `format` | 省略或 `csv` 表示 CSV。`json` 表示 JSON。其他值失败，`Status` 为 `Fail`，例如 `format: parquet` 的 `Message` 为 `format=parquet is not supported`。 |
| `column_separator` | CSV 列分隔符。默认是制表符 `\t`。 |
| `row_delimiter` | CSV 行分隔符。默认是 `\n`。`line_delimiter` 是已实现的别名。两者都写上且值不同时，请求失败。 |
| `columns` | 支持**列名映射**，以及 `目标列 = 表达式` 的表达式映射。CSV 与 JSON 共用同一套名字解析。只做列名映射时，列出的名字是要装入的列子集；没有列出的列取 NULL，即使 JSON 里有对应的键也不读。名字不存在返回列不存在，名字重复失败（`Message`：`stream load column 'id' is listed more than once`）。表达式映射与 `where` 在 main 上已合入，尚未发布（#254）。表达式中的子查询、聚合函数和窗口函数会在预留 label 之前失败。 |
| `where` | 按表达式过滤行。不满足条件的行计入 `NumberUnselectedRows`，不计入过滤行。在 main 上已合入，尚未发布（#254）。 |
| `skip_header` | 跳过 CSV 文件头部的行数。`skip_lines` 是已实现的别名。两者都写上且值不同时，请求失败。 |
| `enclose` / `escape` | CSV 的包围符与转义符，均为单字节字符。`enclose` 与列分隔符相同（包括默认的 `\t`）时失败，`Message` 为 `header 'enclose' must not be the same as 'column_separator'`，且发生在预留 label 之前。该校验在 main 上已合入，尚未发布（#242）。 |
| `strip_outer_array` | JSON 数组开关，默认 false。为 true 时请求体是一个数组。与 `read_json_by_line=true` 同时出现时，解析请求头即失败（`Message`：`strip_outer_array and read_json_by_line cannot both be true`），此时还没有占 label。省略 `format` 或 `format=csv` 时，值为 true（或 `1`）同样失败（`Message`：`header 'strip_outer_array' is not valid for format=csv`）；值为 false 时仍按未知请求头忽略，并写入 `Warnings`。 |
| `read_json_by_line` | NDJSON 开关，默认 false。为 true 时按 `\n` 分隔的一行一个对象读取，紧挨在 `\n` 前的 `\r` 不计入该行字节数。与 `strip_outer_array=true` 同时出现时，解析请求头即失败（消息同上一行），此时还没有占 label。省略 `format` 或 `format=csv` 时，值为 true（或 `1`）同样失败（`Message`：`header 'read_json_by_line' is not valid for format=csv`）；值为 false 时仍按未知请求头忽略，并写入 `Warnings`。 |
| `max_filter_ratio` | 过滤行比例上限，默认 **0**。计算为 `Filtered / (Filtered + Loaded)`；超过阈值则整次导入失败，中途超限时提前失败。取值须为 `0`～`1` 的十进制小数，不接受科学计数法；超过 6 位的小数向下截断到 1e-6。 |
| `strict_mode` | 默认 `false`。为 `false` 时，类型转换失败的非 NULL 值写入可空列会变成 NULL，且不计入过滤行；为 `true` 时，这类行计为过滤行。列数不匹配、`VARCHAR` 超长始终计为过滤行，与该开关无关。向 `NOT NULL` 列写入 NULL 也始终过滤。 |
| `timeout` | 单位是秒。省略时使用 `http.stream_load_default_timeout`（默认 10 分钟），不是写死的 600 秒。上限是 `http.stream_load_max_timeout`（默认 30 分钟）与 `storage.txn_timeout` 中较小的一个。超过上限时按上限截断，导入继续，响应带 `Warnings`。 |
| `two_phase_commit` | 见下文「两阶段提交」。 |

**未知请求头：**

- 语义性的不支持请求头（`merge_type`、`partial_columns`、`partitions`、`delete`、`sequence_col`、`hidden_columns`）**返回错误**，不会被静默忽略。
- 其余普通的未知请求头**被忽略**，并在响应的 `Warnings` 与 `Message` 中列出。
- `columns` 表达式与 `where` 已可用（#254）。其中的子查询、聚合函数和窗口函数失败，`Status` 为 `Fail`。

`format=json` 时如果带了 CSV 专用请求头（`column_separator`、`row_delimiter` / `line_delimiter`、`enclose`、`escape`、`skip_header` / `skip_lines`），解析请求头即失败，此时还没有占 label。例如带 `column_separator` 时 `Message` 为 `header 'column_separator' is not valid for format=json`。

`jsonpaths`、`json_root` 为**规划中**，当前仍按未知请求头忽略并写入 `Warnings`。`compress_type` 为**规划中**。请求头 `Content-Encoding` 只接受缺失、空值或 `identity`；其他取值（例如 `gzip`、`zstd`）在预留 label 和开启事务之前返回 HTTP 200、`Status` 为 `Fail`，`Message` 为 `Content-Encoding '<value>' is not supported`。该校验在 main 上已合入，尚未发布（#242）。`timezone` 与会话时区的对齐尚未确定，本文不描述其行为。

### 响应

认证失败返回 401，并且发生在读取请求体之前。进入导入之后，无论成功、失败还是 label 冲突，HTTP 状态码都是 200，结果在 JSON 的 `Status` 里。正文由 `LoadResponse::to_json()` 生成。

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
| `NumberUnselectedRows` | 被 `where` 排除的行数。未使用 `where` 时为 0 |
| `LoadBytes` | 读取的字节数 |
| `LoadTimeMs` | 耗时（毫秒） |
| `ErrorURL` | 明细写入成功且本次有过滤行时出现，值为相对路径 `/api/_load_error_log?file=<txn_id>`。没有过滤行、begin 时 label 已被占用、明细写入失败或行处理结束时事务已经超时，则省略该字段 |
| `ExistingJobStatus` | 仅在 **begin 路径**因 label 已被占用而拒绝时填写，见下文。提交期 `LabelTaken` **省略**该字段（议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)）。 |
| `Warnings` | 字符串数组；出现超时截断等提示时才出现。有警告时不改变 `Status`（仍可为 `Success`）。 |
| `TwoPhaseCommit` | 本里程碑**恒为** `"false"`。 |

响应 JSON 不包含分阶段耗时字段，该字段为**规划中**。分阶段耗时已写入 `/metrics` 的 `ferrolap_load_duration_seconds{job_kind,phase}`，在 main 上已合入，尚未发布（#242）。

示例对应当前 JSON。该请求加载 1,000,000 行，请求头显式设置了 `max_filter_ratio: 0.001` 与 `timeout: 7200`。`max_filter_ratio` 默认为 0，若不显式放宽，存在过滤行时整次导入会失败；示例中有 1 行被过滤，过滤率为 1e-6，未超过 0.001，所以仍是 `Success`。`timeout: 7200` 超过 30 分钟上限，被截断并产生 `Warnings`。这 1 行过滤行的明细已写入，所以响应带 `ErrorURL`。`Message` 不另加指向该地址的提示。按 U3（数据接入设计 §8.3，已定），过滤率中途超限就提前失败（不必等请求体读完）；本示例假定这 1 行过滤行是最后一行，过滤率在中途和结束时都未超限，因此导入没有提前失败，最终 `Status` 为 `Success`。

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
  "NumberUnselectedRows": 0,
  "LoadBytes": 40888898,
  "LoadTimeMs": 2144,
  "ErrorURL": "/api/_load_error_log?file=1003",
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
| `PREPARED` | 不作为成功路径；若出现则 begin 拒绝 | `Status` 为 `Label Already Exists`，`ExistingJobStatus` 为 `"PREPARED"`（两阶段提交为暂缓，该状态不是正式成功路径） |

**提交期冲突**（议题 [#111](https://github.com/ferrolap/ferrolap/issues/111)，已裁定，必须写入本里程碑）：

- 提交期出现 `LabelTaken` 时，HTTP 响应的 `Status` 仍为 `Label Already Exists`，但**省略** `ExistingJobStatus`：不填 `"UNKNOWN"`，也不重读事务状态来补这个字段。
- begin 路径继续按已有事务状态填写 `ExistingJobStatus`，规则见上表。

错误形态：HTTP 响应的 `Status` 为 `Label Already Exists`，正文由 `LoadResponse::to_json()` 生成。begin 路径带 `ExistingJobStatus`；提交期 `LabelTaken` 省略该字段。同一错误经查询协议暴露时，错误码为 **1105 / HY000**，**不使用 1062**。`Error::label_already_exists` 的消息形如 `label '<label>' already used by txn <id> (<state>)`。

## 超时截断

`timeout` 超过上限时按上限截断，导入照常进行，响应带 `Warnings`（例如说明已被截断），`Status` 仍可为 `Success`。省略 `timeout` 时使用 `http.stream_load_default_timeout`。超过 `http.stream_load_max_timeout` 或 `storage.txn_timeout` 时按较小的上限截断，导入继续，响应带 `Warnings`，`Status` 仍可为 `Success`。

## 进行中导入遇到 `TRUNCATE`

进行中的 Stream Load 与同一张表的 `TRUNCATE` 没有单独实现的冲突类型或 JSON 字段。不要把这一组合写成已可用的 `Conflict` 响应。

## 表模型与两阶段提交

- 可以写入明细（Duplicate）列存表，以及主键 / 唯一键行存表。主键 / 唯一键行表按 InsertOnly 写入：与已有键或同一导入内的重复键冲突时整个导入失败，不做覆盖写。该写入在 main 上已合入，尚未发布（#222）。
- `orientation=hybrid`、列存主键 / 唯一键表，以及明细行存表仍返回失败，不会按明细表静默追加。明细行存表的 `Message` 为 `phase 0 has not implemented primary key / unique key table writes; they take effect in phase 1`；列存主键 / 唯一键表的 `Message` 为 `column orientation with primary key / unique key table writes is not implemented`。
- **两阶段提交为暂缓**（#110），只预留接口。请求带 `two_phase_commit: true` 时返回 HTTP 200，JSON `Status` 为 `Fail`，`Message` 为 `two_phase_commit is not supported in this version`。无论是否带该请求头，响应中的 `TwoPhaseCommit` **恒为** `"false"`。

## 格式、资源与错误行

**CSV**：`column_separator` 默认 `\t`，`row_delimiter` 默认 `\n`。`enclose` 包围的字段内可以出现列分隔符和行分隔符。列数与表定义不匹配时，该行计为过滤行。未被包围的 `\N` 表示 NULL；空字段表示空字符串。被包围的 `\N` 是普通文本。

**JSON** 有三种形态，由上面两个开关选择。两个开关都为 false（默认）时，整个请求体是一个 JSON 对象。`strip_outer_array=true` 时，请求体是数组，元素按对象导入。`read_json_by_line=true` 时，一行一个对象。空请求体、只含空白的请求体，以及数组模式下的 `[]`，都是 0 行成功，仍会提交一个没有数据文件的新版本。

键名按列名匹配，大小写不敏感。缺键写入 NULL；目标列是 `NOT NULL` 时该行被过滤。多余键忽略。大小写折叠后相同的两个键（包括完全相同的重复键，也包括表里没有的多余键）过滤该行。`columns` 未列出的列不读 JSON 里的对应键。

数字保留请求体里的原字面量，再按与 CSV 相同的文本做类型转换。字符串取反转义后的内容；内容恰好是 `\N` 时不是 NULL。JSON `null` 是 SQL NULL。对象和数组先压成紧凑 JSON 文本。写入 `VARCHAR` 时保存这段文本；写入 `INT` 等不能承接对象的列时，该行被过滤，不写成 NULL，与 `strict_mode` 无关。写入 `JSON` 列时，对象或数组最外层计为第 1 层，超过 127 层就过滤该行，不写成 NULL，也不受 `strict_mode` 影响；恰好 127 层可以装入。第 128 层会被过滤。被忽略的多余键不做这个深度检查。内容不是合法 JSON 的字符串写入 `JSON` 列时仍按标量规则：列可空且 `strict_mode` 为 false 时写成 NULL，否则过滤该行。

NDJSON 的空行和只含空白的行（包括超过 1 MiB 的纯空白行）跳过，不计入总行数，也不计入过滤行。单条记录超过 1 MiB（1,048,576 字节）时：NDJSON 的非空白超长行是过滤行；单个对象或数组元素超限则整次导入失败。NDJSON 的字节数不含结尾的 `\n`，也不含紧挨在它前面的 `\r`；行内其他空白计入。

**类型转换**：计划与查询共用同一套转换规则。`VARCHAR(n)` 按字符计长（utf8mb4）。整数溢出视为转换失败。`DECIMAL` 超出精度或标度时如何处理、以及 `VARBINARY` 在 CSV 中的编码，尚未完全确定，本文不展开。

**并发与内存**：HTTP Stream Load 与 SQL `INSERT` 共用 `[server] max_concurrent_loads`（默认 16）。名额在导入开始前占用，导入结束、失败、label 冲突、取消、超时或任务退出时释放。已满时 HTTP 返回 `Status=Fail`，消息为 `server.max_concurrent_loads is full`，并且不会开始这次导入。超过单次有效内存上限时的行为仍按存储实现；相关内存配置键目前多数仅出现在示例配置中，尚未全部接入配置结构。

**错误行与错误日志**：

- 失败响应的 `Message` 附带最多 10 条错误样本。成功响应不附带错误样本。
- 有过滤行时，服务端在进入终态之前把明细写到表存储的 `load_error_log/<txn_id>.log`。写入成功则响应带 `ErrorURL`，并在事务记录里记下 `error_log_ref`。写入失败或超过 `min(事务剩余时间, 30 秒)` 时省略 `ErrorURL`，`Warnings` 与 `Message` 追加 `error log not saved: ...`（超时的原因是 `timeout`），导入原来的成功或失败不变。行处理结束时事务 deadline 已经过去，则不写明细，也不加这条警告。
- 明细最多保存前 1000 条，文件不超过 64 MiB。超出时文件末尾有截断说明，`Warnings` 为 `error log truncated: saved <已保存条数> of <过滤行总数> filtered rows`。上限和 3 天保留期都是常量，不在配置文件里。
- 下载见 [HTTP 入口](./http-interfaces.md) 的 `GET /api/_load_error_log`。

## curl 示例

CSV 与 JSON 示例都可以对正在监听的 `ferrolapd` 使用。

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
- 主键 / 唯一键行存表可以写入；`orientation=hybrid` 和列存主键 / 唯一键表仍返回失败，不会按明细表写入。
- 有过滤行时，失败响应的 `Message` 仍可附带最多 10 条样本；明细写入成功时同时带 `ErrorURL`。
- `jsonpaths` 与 `json_root` 为**规划中**。

SQL `INSERT` 仍然可用，说明见 [导入数据](./data-loading.md)。

## 相关参考

- [导入数据](./data-loading.md)
- [FILES() 表函数](./files-table-function.md)
- [HTTP 入口](./http-interfaces.md)
- [数据 Compaction](./compaction.md)
