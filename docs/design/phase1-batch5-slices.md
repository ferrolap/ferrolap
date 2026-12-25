---
title: 阶段 1 第五批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-18
---

# 阶段 1 第五批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-18
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：设计基于 `origin/main` 提交 `36f6af2f9ee9485769771051d502c97f6d11d3bd`（已合入 #216 S1-E6）；状态已核对到 `origin/main` `544d504`（#218 M9-4B 外部表目录浏览，第四批中已合入的一项）。第四批其余实现（S1-F1、S1-F2、S1-L1）与 M9-4A 实现**尚未合入** `main`
> **范围**：从 `docs/design/phase1-batch4-slices.md` §5 的暂缓项及阶段 1 既有设计的其他缺口中，挑出前置条件在 `36f6af2` 上已满足、零新依赖、且不必等第四批实现合入即可开工的并行切片，按模块边界分配角色；其余项列出暂缓原因与前置条件。
> **硬约束**：
> - **严格排除 Issue #110（多表 / 目录 2PC）**，不排入本批，不实现 `TxnManager::prepare`（`crates/ferrolap-catalog/src/txn.rs:415` 的默认实现继续返回 `Unsupported`）。
> - 不涉及 DphypJoinReorder。
> - 不涉及 S1-C2 中等待 `hyper` 版本决定的部分，以及依赖它的 S1-E3、S1-E4。
> - 不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`；不新增配置键。
> - 依赖表状态照抄仓库已有设计文档的写法。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-L2 `FILES()` 支持 JSON / NDJSON | 已完成：#233（`abff52c`） |
> | S1-E7 分布式单表扫描支持显式列投影 | 已完成：#229（`bed0bbe`） |
> | 部分列 `UPDATE`（§5 写明另行裁定是否纳入阶段 1） | 待 Wei 决定（第九批 §10 W-5） |

---

## 1. 基线现状与并行总览

设计基于 `36f6af2`，状态已核对到 `544d504`：核对了 `docs/design/phase1-batch{1,2,3,4}-slices.md`、`phase1-standalone-mvp.md`、`storage-layer.md`、`metadata.md`、`query-engine.md`、`data-ingestion.md` 与代码，并在 `/tmp` 下的 detached 临时 worktree（基于 `36f6af2`，不进入提交）中用探针实测。

第四批未合入改动的文件（用于判断触点）：

| 第四批切片 | 状态 | 改动文件 |
| --- | --- | --- |
| S1-F1 | 评审中 | `ferrolap-server/src/lib.rs`、`ferrolap-storage-row/src/{cache,commit,compaction,handle,lib,snapshot,writer}.rs`、`ferrolap-storage-row/tests/s1f1_row_serving_cache.rs` |
| S1-F2 | 开发中 | `ferrolap-storage-row/src/{bucket,compaction,lib,writer}.rs`、`ferrolap-storage-row/tests/{s1a_row_engine,s1f2_row_bucket}.rs` |
| S1-L1 | 评审中 | `ferrolap-load/src/{execute,lib,pipeline_tests}.rs`、`ferrolap-storage-api/src/mem.rs`、`ferrolap-server/tests/s1l1_stream_load_pk.rs` |

### 1.1 第四批 §5 暂缓项逐项核对

| 暂缓项 | `36f6af2` 现状 | 本批是否纳入 | 依据 / 前置条件 |
| --- | --- | --- | --- |
| S1-E3 跨进程控制面 gRPC | 未合入 | 不纳入 | 依赖 S1-C2 合入（S1-C2 等待 `hyper` 版本决定） |
| S1-E4 跨节点 Arrow Flight Exchange | 未合入 | 不纳入 | 依赖 S1-E3 与 `arrow-flight` |
| S1-E6 后续：主键行表进入分布式路径 | 主键 / 唯一键表在 `plan_needs_pk_visibility`（`ferrolap-session/src/distributed_sql.rs:235`、`:906`）处整体回退单机 | 不纳入，暂缓 | 见 §5 |
| S1-E6 后续：按 `NodeRegistry` 自动启用 | 归属 S1-E3 | 不纳入 | S1-E3 |
| Stream Load `columns` 表达式与 `where` | `ferrolap-load/Cargo.toml` 仍无 `datafusion` 依赖 | 不纳入 | 需清单变更审批 |
| `FILES()` 读 S3 | `files.rs:548` 仍拒绝 URL scheme | 不纳入 | Secret 方案与 `aes-gcm` 审批 |
| Routine Load | `rdkafka` 未进 `Cargo.lock` | 不纳入 | `rdkafka` 审批 |
| Stream Load 两阶段提交 | 依赖 `TxnManager::prepare` | 不纳入 | 另行裁定 |
| Issue #110 | 严格排除 | 不纳入 | — |
| 行存部分 Compaction、行表列统计、二级索引、行列混存 | 不变 | 不纳入 | 后续里程碑 |

### 1.2 其他缺口（本批候选）

1. **`FILES()` 不支持 JSON / NDJSON**：`parse_format`（`crates/ferrolap-query/src/files.rs:516-530`）只接受 `csv` 与 `parquet`，其余返回 `Unsupported`。探针实测 `SELECT * FROM FILES('path'=..., 'format'='json')` 与 `'format'='ndjson'` 均返回 `Unsupported: FILES() format 'json' / 'ndjson' is not supported`。`data-ingestion.md §6.2` 规定 `FILES()` 的 `format` 为 `parquet / csv / json / ndjson`，并注明 JSON / NDJSON 当时尚未实现。`ferrolap-load` 已有 Stream Load 的 JSON 解码器 `JsonParser`（`crates/ferrolap-load/src/json.rs`），但它是 `pub(crate)`（`lib.rs:15` 的 `mod json;`），`ferrolap-query` 不能直接调用。
2. **分布式 SQL 子集只接受单表 `SELECT *`**：`distributed_sql.rs:9-12` 记录的子集中，单表扫描只接受 `SELECT * FROM t [WHERE col = N]`；`:372` 要求投影只有一个通配符。显式列清单的单表查询静默回退单机。
3. **`UPDATE` 只能写字面量且必须给全部非主键列赋值**：探针实测 `UPDATE pk SET v = 11 WHERE id = 1` 返回 `Unsupported`（`"UPDATE must assign column 's' ..."`，`ferrolap-session/src/dml.rs:423-425`），`SET v = v + 1` 返回 `Unsupported`（`"UPDATE SET currently supports literals only"`）。`storage-layer.md §6.7.3` 规定阶段 1 只做全行写入。

| 切片 | 主责角色 | 依赖第四批合入 | 依赖 S1-C2 | 依赖 pin | 可否立即开工 |
| --- | --- | --- | --- | --- | --- |
| **S1-L2**：`FILES()` 支持 JSON / NDJSON | 数据接入工程师 | 否 | 否 | **零新依赖** | **可立即开工** |
| **S1-E7**：分布式单表扫描支持显式列投影 | 查询引擎工程师 | 否 | 否 | **零新依赖** | **可立即开工** |
| **M9-5C**：外部目录命名空间列举（见 `m9-iceberg-slice-5.md` §4） | 数据接入工程师 | 否（前置 M9-4B 已作为 #218 合入） | 否 | **零新依赖** | **可立即开工** |

---

## 2. 子切片 S1-L2：`FILES()` 支持 JSON / NDJSON

### 2.1 模块边界与范围

- **负责角色**：数据接入工程师（主责）；查询引擎工程师评审 `FILES()` 绑定与 schema 推导。
- **主责模块**：`crates/ferrolap-query/src/files.rs`（格式解析、读取与 schema 推导）、`crates/ferrolap-load/src/{json,lib}.rs`（仅在 `ferrolap-load` 内新增公开的 JSON 文本解码入口，供 `ferrolap-query` 调用；不改 `Cargo.toml`）；新增测试。
- **范围**：
  1. `format` 接受 `json` 与 `ndjson`（大小写不敏感）。
     - `ndjson`：每行一个 JSON 对象，语义与 Stream Load `read_json_by_line` 一致。
     - `json`：整个文件是一个 JSON 对象数组，或单个 JSON 对象（视为一行）。
  2. **输出 schema**：扫描文件中全部对象的键，按键首次出现的顺序生成列；列名保留首次出现时的写法，按大小写不敏感去重。所有列类型为可空 `Utf8`，与 CSV 路径“源列统一是文本”的规则一致，后续类型转换由既有 `INSERT` 路径完成。
  3. **值转文本**：沿用 `data-ingestion.md §7.2.2` 的规则：数字保留原始字面量文本；字符串取反转义内容；`true` / `false` 为文本；`null` 为 SQL NULL；对象、数组取压缩后的 JSON 文本。缺键为 NULL。
  4. **错误口径**：`FILES()` 没有 `strict_mode` 与 `max_filter_ratio`，因此 Stream Load 中“过滤行”的情形在 `FILES()` 中一律使查询失败并返回 `InvalidArgument`（含文件路径与行号 / 元素序号）：NDJSON 中一行不是合法 JSON 或不是对象；数组元素不是对象；大小写折叠后重复的键。NDJSON 空行或纯空白行跳过。整体语法错误、`json` 顶层既不是数组也不是对象、数组未闭合、结尾有多余内容，返回 `InvalidArgument`。单条记录超过既有 `MAX_RECORD_BYTES` 返回 `InvalidArgument`。
  5. 路径白名单、URL scheme 拒绝、通配符拒绝、`WITH ORDINALITY` 拒绝等既有规则不变。`column_separator` 与 `json` / `ndjson` 同时出现返回 `Unsupported`，与 `parquet` 的既有处理一致。
  6. `INSERT INTO <表> SELECT ... FROM FILES(... json ...)` 复用既有写入路径；写入主键 / 唯一键行表时语义与 SQL `INSERT` 一致。
- **非目标**：
  - 不做 `FILES()` 读 S3。
  - 不做 `jsonpaths` / `json_root`。
  - 不改 Stream Load 行为；不新增配置键。

### 2.2 依赖其他子切片

- 不依赖 S1-E7、S1-C2。
- 与第四批的触点：S1-L1 评审改动涉及 `ferrolap-load/src/lib.rs`。S1-L2 若在 `lib.rs` 中导出新入口，与 S1-L1 有同一文件触点，后合入的一方把 main merge 进自己的分支解决冲突，只追加新提交。S1-L2 不改 `execute.rs`。

### 2.3 零新依赖

是。复用 `ferrolap-load` 已有的 `serde_json`（含 `raw_value`）与 JSON 解码逻辑；`ferrolap-query` 已依赖 `ferrolap-load`。

### 2.4 验收标准（S1-L2）

- `SELECT * FROM FILES('path'=..., 'format'='ndjson')` 与 `'format'='json'`（数组、单对象）返回全部记录；列顺序为键首次出现顺序；数字 `1.10`、`12345678901234567890` 以原始文本返回。
- `INSERT INTO <Duplicate 列存表> SELECT ... FROM FILES(...)` 对 JSON / NDJSON 成功，结果与等价 CSV 导入一致。
- 缺键写入为 NULL；对象 / 数组值以压缩 JSON 文本写入 JSON 列或 VARCHAR 列。
- NDJSON 中非法行、非对象行、重复键：查询失败，`InvalidArgument`，含文件路径与行号；NDJSON 空行跳过。
- `json` 顶层为标量、数组未闭合、结尾多余内容：`InvalidArgument`。
- 白名单之外的路径、URL scheme、通配符继续按既有错误拒绝；`column_separator` 与 JSON 同用返回 `Unsupported`。
- CSV / Parquet 的 `FILES()` 行为零回归；`Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/` 零改动。

---

## 3. 子切片 S1-E7：分布式单表扫描支持显式列投影

### 3.1 模块边界与范围

- **负责角色**：查询引擎工程师（主责）。
- **主责模块**：`crates/ferrolap-session/src/distributed_sql.rs`（子集判定与输出投影）；必要时 `crates/ferrolap-query/src/distributed/{compute,ops}.rs` 的投影处理；`s1e6_session_distributed_tests.rs` 补充测试。
- **范围**：
  1. 分布式子集增加：`SELECT <列> [, <列> ...] FROM t [WHERE col = N]`，每个投影项是列引用或列引用加别名，列类型为 Int64（与现有子集一致），`N` 为 Int64 字面量。
  2. 输出列顺序与别名和单机结果一致；输出列名重复时沿用 S1-E6 的处理（回退单机，由单机给出结果或错误）。
  3. 扫描侧可只读取所需列。过滤列不在输出列中时（例如 `SELECT a FROM t WHERE b = 2`），扫描投影必须同时包含过滤列；计算节点先按 `filter_i64_eq` 过滤，再投影到输出列，输出中不含过滤列。输出投影在过滤之后进行，不得提前裁掉过滤列。
  4. 含表达式（如 `v + 1`）、非 Int64 列、`DISTINCT`、`ORDER BY`、`LIMIT`、聚合等仍按 S1-E6 规则静默回退单机。
  5. 主键 / 唯一键表继续整体回退单机；默认会话仍走单机路径；不依据 `NodeRegistry` 自动启用。
- **非目标**：
  - 不扩展 `JOIN` 的 `SELECT *`，不扩展 `GROUP BY` 的聚合函数种类。
  - 不实现跨进程分发；不新增配置键、SQL 语法或会话变量。

### 3.2 依赖其他子切片

- 依赖已合入的 S1-E6（#216）。
- 不依赖 S1-L2。与第四批未合入改动无文件交集（S1-F1 / S1-F2 / S1-L1、M9-4A / M9-4B 均不改 `distributed_sql.rs` 与 `distributed/`）。

### 3.3 零新依赖

是。

### 3.4 验收标准（S1-E7）

- 内部开关启用、2–3 个进程内计算节点时，`SELECT b, a FROM t`、`SELECT a AS x FROM t WHERE b = 2` 等查询经内部路径标记 / 计数器确认走分布式路径，结果（含列顺序、列名）与单机逐行一致。
- 过滤列不在输出列中：`SELECT a FROM t WHERE b = 2`、`SELECT a AS x FROM t WHERE b = 2` 经内部路径标记 / 计数器确认走分布式路径，结果（行集合、列名）与单机逐行一致；结果中只含 `b = 2` 的行，且不输出 `b` 列。
- 含表达式、非 Int64 列、`ORDER BY`、`LIMIT` 的查询回退单机，路径计数器记录回退，结果与单机一致。
- 主键行表的显式列查询仍回退单机。
- 未启用内部开关的默认会话行为不变；既有 S1-E6 测试零回归。
- 仅 1 个计算节点时结果与多节点一致。
- 零新依赖；不触及 #110。

---

## 4. 角色分配

| 角色 | 本批切片 | 说明 |
| --- | --- | --- |
| 查询引擎工程师 | M9-5A、M9-5B（见 `m9-iceberg-slice-5.md`）、S1-E7 | 即将空出，优先安排；建议顺序 M9-5A → S1-E7 → M9-5B |
| 数据接入工程师 | S1-L2、M9-5C（见 `m9-iceberg-slice-5.md` §4） | 即将空出；M9-4B 已作为 #218 合入，命名空间列举的前置条件已满足，纳入本批为 M9-5C |
| 存储引擎工程师 | 无 | 仍在做 S1-F2；其后可选的行存项（扫描裁剪、部分 Compaction）要么与 S1-F1 / S1-F2 改同一批文件，要么设计未要求，见 §5 |
| 分布式元数据工程师 | 无 | 该角色在阶段 1 的后续工作是 S1-C2 及其后的 S1-E3，均在等待 `hyper` 版本决定；`ferrolap-meta-raft` 的其余能力在 S1-C2 分支上，不另拆零依赖切片 |

---

## 5. 暂缓项

| 项 | 暂缓原因 | 前置条件 |
| --- | --- | --- |
| **S1-E3** 跨进程控制面 gRPC | 依赖 S1-C2 | S1-C2 合入 |
| **S1-E4** 跨节点 Arrow Flight Exchange | 依赖 S1-E3 与 `arrow-flight` | S1-E3 合入且 `arrow-flight` 获批 |
| **主键行表进入分布式路径** | 分布式扫描直接解码 RowSegment 全部页（`ferrolap-server/tests/s1e6_session_rowsegment.rs:79` 的 `read_all_pages`），不经 PkIndex 过滤墓碑与旧版本；可见性扫描目前只在 `ferrolap-storage-row` 内部实现，而 `ferrolap-query` / `ferrolap-session` 按依赖方向约束不得依赖具体表格式实现。另需消费 S1-F2 的 bucket | S1-F2 合入；确定经 `ferrolap-storage-api` 暴露可见性扫描或由计算侧注入读取器的方案 |
| **按 `NodeRegistry` 自动启用分布式路径** | 归属 S1-E3 | S1-E3 |
| **行存扫描按谓词裁剪段 / 页** | 性能项；需改 `ferrolap-storage-row/src/handle.rs`，与评审中的 S1-F1 同文件 | S1-F1 合入 |
| **`UPDATE` 表达式赋值与部分列更新** | 阶段 1 设计只做全行写入；部分列更新需要先读旧行再合并，属于语义扩展 | 另行裁定是否纳入阶段 1 |
| **Stream Load `columns` 表达式与 `where`** | `ferrolap-load` 需新增 `datafusion` 依赖项 | 清单变更审批 |
| **`FILES()` 读 S3** | 需要 Secret 方案 | `aes-gcm` 审批与 Secret 方案 |
| **Routine Load** | `rdkafka` 未批准 | `rdkafka` 审批 |
| **Stream Load 两阶段提交 / `/api/transaction/*`** | 依赖 `TxnManager::prepare` | 另行裁定 |
| **Issue #110（多表 / 目录 2PC）** | 严格排除 | — |
| **行存部分 Compaction、行表列统计、二级索引、行列混存** | 设计未要求或属后续阶段 | 后续里程碑 |

---

## 6. 后续依赖表（本批不使用）

| 所属项 | 候选 crate | 建议 pin | 许可证 | 用途 | 当前状态 |
| --- | --- | --- | --- | --- | --- |
| S1-E3（继承 S1-C2） | `openraft`、`openraft-rt-tokio` | `=0.10.2`（workspace 当前预留 `=0.10.0`） | MIT OR Apache-2.0 | Raft 共识内核 | 随 S1-C2，S1-C2 分支已采用 `=0.10.2`，尚未合入 `main`；S1-C2 合入待 Wei 决定 `hyper` 是否由 `=1.12.0` 升至 `=1.13.1` |
| S1-E3（继承 S1-C2） | `tonic`、`tonic-prost`、`prost` | `=0.14.11` / `=0.14.11` / `=0.14.6` | MIT / MIT / Apache-2.0 | gRPC 控制面 | 随 S1-C2，S1-C2 分支已采用上述 pin，尚未合入 `main` |
| S1-E4 | `arrow-flight` | `=59.3.3`（与 `arrow` 精确同版本） | Apache-2.0 | 跨节点数据面 | **未批准** |
| `FILES()` 读 S3 | `aes-gcm` | `=0.11.1`（workspace 已预留，未进 `Cargo.lock`） | Apache-2.0 OR MIT | Secret 信封加密 | **未批准** |
| Routine Load | `rdkafka` | `=0.39.0`（workspace 已预留，未进 `Cargo.lock`） | MIT | Kafka 客户端（可选 feature） | **未批准** |
| Stream Load 表达式 / `where` | `datafusion`（`ferrolap-load` 新增依赖项，非新 crate） | `=55.3.0`（workspace 现有 pin） | Apache-2.0 | 表达式求值（AR-2） | 需清单变更审批 |
| HTTPS/TLS（M9 外部目录） | `hyper-rustls` + `rustls`（及根证书 crate） | 待审批时按与 `hyper = "=1.12.0"` 兼容的版本确定 | Apache-2.0 / MIT / ISC | HTTPS 访问 | **未批准** |

S1-L2 / S1-E7 / M9-5C **零新依赖**，上表任一 crate 或依赖项均不得在本批合入。

---

## 7. 推进顺序与并行排布

```text
立即并行开工（零新依赖，不依赖第四批合入、不依赖 S1-C2）：
  ├─ M9-5A（查询引擎工程师）：Iceberg 分区裁剪保守正确性
  ├─ S1-E7（查询引擎工程师）：分布式单表扫描显式列投影
  ├─ M9-5B（查询引擎工程师）：Iceberg 快照与引用元数据浏览
  ├─ S1-L2（数据接入工程师）：FILES() 支持 JSON / NDJSON
  └─ M9-5C（数据接入工程师）：Iceberg 外部目录命名空间列举

第四批合入之后：流式读取与投影下推（M9-4A 之后）、
                行存扫描裁剪（S1-F1 之后）、评估主键行表进入分布式路径（S1-F2 之后）
S1-C2 合入之后：S1-E3；S1-E3 合入且 arrow-flight 获批之后：S1-E4
```

---

## 8. 架构裁定

1. **`FILES()` JSON 输出类型（已裁定）**：全部列为可空 `Utf8` 文本，类型转换交给既有 `INSERT` 路径，与 CSV 路径一致。
2. **`FILES()` JSON 列集合（已裁定）**：取文件中全部对象键的并集，按首次出现顺序排列；不按目标表 schema 裁剪。
3. **`FILES()` JSON 错误口径（已裁定）**：`FILES()` 没有过滤率参数，Stream Load 中过滤行的情形一律使查询失败（`InvalidArgument`），不静默丢行；NDJSON 空行跳过。
4. **JSON 解码复用（已裁定）**：通过 `ferrolap-load` 新增的公开入口复用既有解码逻辑，不在 `ferrolap-query` 另写一套，不改依赖清单。
5. **分布式显式投影（已裁定）**：只扩展单表扫描的列引用投影，列类型仍限 Int64；其余情况保持静默回退单机；过滤列不在输出列中时，扫描投影包含过滤列，过滤之后再投影到输出列。
6. **主键行表分布式路径（已裁定）**：本批不做；前置条件为 S1-F2 合入并确定不违反依赖方向的可见性扫描方案。
7. **`UPDATE` 部分列更新与表达式赋值（已裁定）**：本批不做，是否纳入阶段 1 另行裁定。
8. **存储引擎工程师与分布式元数据工程师（已裁定）**：本批没有满足前置条件的合适切片，不硬凑。
9. **外部目录命名空间列举（已裁定）**：纳入本批，作为 M9-5C，交数据接入工程师。M9-4B 已作为 #218 合入 `main`（`544d504`），其 `iceberg/browse.rs` 已提供 `list_rest_namespaces` 与 `list_filesystem_namespaces`；M9-5C 零新依赖，规模小，与本批其他切片的文件交集仅为 `iceberg/mod.rs` 的导出列表（与 M9-5B），冲突时后合入的一方把 main merge 进自己的分支解决冲突，只追加新提交。详见 `m9-iceberg-slice-5.md` §4、§7。
10. 本文没有需要 Wei 决定的未决项。
