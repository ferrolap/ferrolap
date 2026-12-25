---
title: M9（Iceberg）只读查询第六切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-19
---

# M9（Iceberg）只读查询第六切片设计

> **状态**：草案，待评审
> **日期**：2026-12-19
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：设计分支基于 `origin/main` 提交 `35b8d6b4a0270481d65750cbadad9035f5ff9570`（已合入 #218 M9-4B、#224 M9-4A、#225 S1-C2 含 `hyper = "=1.13.1"`、#227 M9-5C、#228 M9-4B 后续修复）；评审修订时状态已核对到 `origin/main` `12a5ff71c08e292c0829cf832e94b38112fe9896`，其中已合入 #229 S1-E7（`bed0bbe`）与 #230 M9-5A（`12a5ff7`）。第五批中 M9-5A 与 M9-5C 已合入 `main`；M9-5B（`$snapshots` / `$refs` 元数据浏览）尚未合入 `main`。
> **范围**：在第五切片设计（`docs/design/m9-iceberg-slice-5.md`）§5 所列暂缓项中，挑出前置条件已全部满足、零新依赖且可与未合入第五批切片并行的子切片，并对仍暂缓项给出原因与前置条件。
> **硬约束**：严格排除 Issue #110（多表 / 目录 2PC）；不涉及 DphypJoinReorder；不新增配置键（优先使用内部常量）；不修改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`；外部目录与外部表继续只读；Iceberg v1 继续不支持；嵌套类型继续暂缓；HTTPS/TLS 依赖继续未批准；只提供 `credential` 的 `iceberg_rest` 目录继续返回 `Unsupported`，同时提供 `token` 与 `credential` 继续返回 `InvalidArgument`。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | M9-6A 惰性流式读取与 Parquet 投影和行组统计下推 | 已完成：#235（`e5aadea`） |
> | M9-6B 演化外部表目录浏览一致性验收与 Iceberg 指标接入 | 已完成：#234（`c10a95a`） |

---

## 1. 基线现状与第六切片目标

在设计基线 `35b8d6b` 上对照源码逐项核对第五切片（`m9-iceberg-slice-5.md` §5）的暂缓项，并在 `12a5ff7` 上复核（行号均以 `12a5ff7` 为准）：

| 项（出处） | `35b8d6b` / `12a5ff7` 现状（代码依据） | 本批是否纳入 | 依据 / 前置条件 |
| --- | --- | --- | --- |
| **数据文件流式读取与投影 / 行组下推**（slice-5 §5） | `IcebergTableProvider::scan`（`crates/ferrolap-query/src/iceberg/provider.rs:505-590`）仍在规划期经 `read_parquet_file`（`:266`）/ `read_parquet_bytes`（`:295`）把每个数据文件整文件读入 `Vec<RecordBatch>`，忽略 `projection` 与 `limit`，也未做 Parquet 行组裁剪 | **纳入（M9-6A）** | 前置 M9-4A 已作为 #224 合入；零新依赖；M9-5A 已作为 #230 合入并改动 `iceberg/{stats,mod}.rs`，与 M9-6A 零文件交集 |
| **演化后外部表的 `DESC` 与 `SELECT *` 一致性补充验收**（slice-5 §5） | #224（M9-4A）已合入，但 `crates/ferrolap-session/src/m9_4b_tests.rs` 尚未补充列改名、新增列、类型提升后 `DESC` / `information_schema.columns` 与 `SELECT *` 一致的验收 | **纳入（M9-6B）** | 前置 M9-4A（#224）与 M9-4B（#218/#228）均已合入 |
| **裁剪与缓存指标对外暴露**（slice-5 §5） | `last_prune_metrics`（`provider.rs:253`）与 `CacheStats`（`cache.rs:73`）仍只在测试中读取；`OpsMetrics`（`crates/ferrolap-common/src/ops_metrics.rs:239`）已通过 `/metrics` 输出 Prometheus 指标 | **纳入（M9-6B）** | 复用既有 `OpsMetrics` 与 `/metrics`，零新依赖、不新增配置键 |
| **按分支 / tag 名的 `VERSION AS OF`**（slice-5 §5） | `sqlparser 0.62` 仅接受数字字面量，字符标签仍需新语法 | 不纳入，暂缓 | 另行裁定语法；此前可用 M9-5B 的 `$refs` 查出 snapshot-id 后查询 |
| **其他元数据表（`$files` / `$manifests` / `$history` 等）** | M9-5B 尚未合入 `main`（`12a5ff7`），元数据表框架尚未合入 | 不纳入，暂缓 | 等 M9-5B 合入后按需排期 |
| **嵌套类型、Iceberg v1**（slice-5 §5） | `meta.rs` 继续对 `list`/`map`/`struct` 与 `format_version != 2` 返回 `Unsupported` | 不纳入，暂缓 | 既有裁定不变 |
| **HTTPS/TLS、`credential` OAuth2**（slice-5 §5） | `external.rs` 拒绝 `https://`；`hyper` 已随 #225 升至 `=1.13.1`，但 TLS crate 未批准 | 不纳入，暂缓 | 等 Wei 审批 `hyper-rustls` + `rustls` |
| **外部表写入、增量导入**（slice-5 §5） | `crates/ferrolap-session/src/insert.rs:54-75` 拒绝写入外部表 | 不纳入，暂缓 | 外部表只读；增量导入属后续里程碑 |

本切片拆分出两个可并行、零新依赖的子切片：**M9-6A**（查询引擎工程师）与 **M9-6B**（数据接入工程师）。

---

## 2. 子切片 M9-6A：数据文件流式读取与 Parquet 投影 / 行组下推

- **负责角色**：查询引擎工程师（主责）。

### 2.1 模块边界与范围

- **主责模块**：
  - `crates/ferrolap-query/src/iceberg/provider.rs`（`IcebergTableProvider::scan`、惰性 `PartitionStream` 实现、Parquet 投影与行组下推、`limit` 早停）；
  - `crates/ferrolap-query/src/iceberg/schema_evolution.rs`（将目标 Iceberg `field_id` 集合反向映射为 Parquet 物理列下标与行组统计列下标，复用既有 field-id 与 `schema.name-mapping.default` 解析逻辑）；
  - `crates/ferrolap-query/src/iceberg/m9_2b_tests.rs` 或新增专项测试文件（覆盖投影、行组裁剪、流式执行、equality-delete 与 position delete 交互）。
- **范围**：
  1. **惰性流式读取**：将 Parquet 文件打开、批次解码、`align_batches` 与 `apply_index_to_data_batches` 从 `TableProvider::scan` 规划期移至 `PartitionStream::execute` 执行期。`scan()` 只完成 manifest / 文件级裁剪、delete 索引构建与物理计划装配，不再在规划期把全部数据文件物化为 `Vec<RecordBatch>`。
     - **错误时机**：数据文件读取、schema 对齐与 M9-4A 合规校验的错误类别与文案保持不变，只是发生时机从规划期移到执行期。只规划不执行的语句（如 `EXPLAIN`）不再读取数据文件，因此不再因数据文件内容错误而失败；`SELECT` 执行时返回与修改前相同类别与文案的错误。
     - **S3 异步读取**：S3 后端的 `read_bytes` 是异步接口，而 `PartitionStream::execute` 是同步方法；在 `execute` 返回的流内部异步读取对象内容，不在 `execute` 中阻塞。
  2. **Parquet 列投影下推**：
     - 计算本文件需要读取的目标列集合 = `projection` 请求列 ∪ 该文件适用的 equality-delete 所需的 `equality_ids` 列。
     - 通过 `schema_evolution.rs` 的 field-id（或无 id 时的 `schema.name-mapping.default`）解析器，将目标列集合映射为 Parquet 物理根列下标，构造 `ProjectionMask` 传给 `ParquetRecordBatchReaderBuilder`。
     - 对 schema 演化新增的缺列（补 `initial-default` 或 `NULL`）与 identity 分区列（分区值优先），不从 Parquet 读取物理列，由对齐阶段直接生成。
     - 若文件因部分列带 id 或缺少 `name-mapping` 应返回 `Unsupported`（沿用 #217/#224 裁定），仍返回同样的 `Unsupported`，不得因投影裁掉问题列而绕过校验。
     - **与 `StreamingTableExec` 的配合**：现状 `provider.rs:605-611` 把 `projection` 原样传给 `StreamingTableExec`，后者要求每个分区流输出完整表 schema，并在输出时按 `projection` 投影。因此分区流一律输出完整表 schema（全部表列，按表列顺序），**不在分区流内按 `projection` 裁列**，也不得为仅为 equality-delete 读取的辅助列改动 schema；传给 `StreamingTableExec` 的 `projection` 继续使用调用方给出的下标。物理层 `ProjectionMask` 只影响 Parquet 解码的列，对齐阶段对未解码的列按既有规则补值，输出 schema 不变。
  3. **Parquet 行组下推**：
     - 在打开 Parquet metadata 后，读取每个 row group 的 `RowGroupMetaData` 列统计（min / max / null_count），经同一套 field-id 映射定位物理列。
     - 对 `filters` 中可识别的顶层合取单列比较谓词（`=`、`<`、`<=`、`>`、`>=`、`IS NULL`、`IS NOT NULL`），**仅当**满足下列全部条件时才跳过不可能满足条件的行组：
       - field-id（或 `schema.name-mapping.default`）映射明确且无歧义；
       - 该物理列类型与表当前列类型**精确一致**，或为 `int -> long`（`Int32 -> Int64`）整数提升；其余类型提升一律保守保留，包括 `float -> double` 与 decimal 精度提升；
       - 该列在该行组有完整统计（min / max / null_count）；统计缺失时保守保留。
     - **浮点 NaN**：谓词字面量为 NaN，或该列行组统计的 min / max 为 NaN 时，保守保留该行组（与文件级裁剪 `stats.rs:40-57`、`:142-145` 对 NaN 放弃裁剪的口径一致）。
     - **字符串 / 二进制截断统计**：min / max 被截断时，截断后的 min 只会变小、max 只会变大。只能按区间包含关系做保守排除（谓词取值范围与 `[截断 min, 截断 max]` 完全不相交时才可跳过）；不得把截断边界当作精确边界用于等值或边界相等判断；无法证明不可能命中时保留。
     - **position delete 的文件内行号基准**：每个保留行组中第一个批次的起始文件行号 = 该文件中排在该行组之前的**全部**行组（**包含被行组裁剪跳过的行组**）的 `num_rows` 之和，取自各行组的 `RowGroupMetaData`；同一行组内后续批次在此基础上累加本行组内已解码批次的过滤前行数。不得按实际解码产出的行数从 0 开始累加。现状 `apply_index_to_data_batches`（`provider.rs:375-394`）从 `offset = 0` 起按已读批次行数累加，`deletes.rs:336-337`、`:354` 以 `file_row_offset + i` 判断 position delete；改为按行组跳过后必须改用上述基准。
     - 同步通过内部计数器（测试可读）记录跳过与保留的行组数，便于验收验证。
  4. **`limit` 早停**：
     - 因为 `supports_filters_pushdown` 返回 `TableProviderFilterPushDown::Inexact`，当 `filters` 非空时上层仍存在 `FilterExec`；因此**仅当 `filters.is_empty()` 且 `limit = Some(n)`** 时，流式执行在 delete 过滤后累计产出达到 `n` 行即可提前结束读取后续行组 / 文件。`filters` 非空时不做扫描层 `limit` 截断，避免提前截断导致过滤后行数不足。
     - 早停只停止后续读取，不改变已读批次的行号计算；若同一文件在早停后仍处理后续批次，其起始行号仍按第 3 条的「前面全部行组 `num_rows` 之和」计算。
- **非目标**：
  - 不改动 manifest 级与文件级分区 / 统计裁剪（`iceberg/stats.rs`，已由 M9-5A #230 合入）。
  - 不引入 DataFusion 的 `ParquetExec` 或 `datafusion-datasource-parquet`（遵守 `scripts/check-deps.sh` 依赖约束）。
  - 不改变对象存储读取的沙箱校验逻辑（本地 `Sandbox` 与 S3 `S3Sandbox` 继续生效）。
  - 不新增配置键；流式批大小使用内部常量（如 `DEFAULT_ICEBERG_BATCH_ROWS = 8192`）。

### 2.2 依赖与并行关系

- 前置 M9-4A（#224）已合入 `main`。
- 第五批 **M9-5A**（`iceberg/{stats,mod}.rs`）已作为 #230 合入 `main`，与 M9-6A 零文件交集；尚未合入的 **M9-5B**（`identifiers.rs`、`iceberg/metadata_tables.rs`、`iceberg/mod.rs`）与 M9-6A **零文件交集**，可并行。M9-6A 基于含 #230 的 `main` 开发。
- 与本切片 **M9-6B** 在 `iceberg/provider.rs` 有轻度触点（M9-6B 仅在 `scan()` 写入 `last_prune` 处追加指标上报）。后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 2.3 零新依赖

是。复用工作区已有 `parquet` crate 的 `ProjectionMask`、`RowGroupMetaData` 与 `ParquetRecordBatchReaderBuilder`；不改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`。

### 2.4 验收标准（M9-6A）

- **投影下推**：宽表（含至少 5 列，涵盖改名列、新增带 `initial-default` 列与类型提升列）执行 `SELECT c1 FROM ...`，只解码所需物理列，结果与全表扫描投影逐行一致。
- **投影 + equality-delete**：表存在基于列 `k` 的 equality-delete，查询 `SELECT v FROM ...`（输出列不含 `k`）仍正确过滤被删除行，且结果只含 `v` 列。
- **校验不绕过**：部分列带 field id、或无 field id 且无 `schema.name-mapping.default` 的文件，即使只投影其中一个带 id 的列或新增缺列，仍按 M9-4A 裁定返回 `Unsupported`。
- **行组下推**：单文件含多个 row group 且统计区间互不相交，带 `WHERE id = ...` / `WHERE id > ...` 查询通过内部行组计数器验证至少跳过不命中的 row group，查询结果与全扫描一致；缺失统计时保守不跳过，无错删行。
- **类型提升口径**：`int -> long` 提升列允许参与行组统计裁剪，内部行组计数器确认可跳过不命中行组，结果与全扫描一致；`float -> double` 与 decimal 精度提升列保守不跳过行组，由上层过滤算子完成过滤，结果与全扫描一致。
- **NaN 与截断统计**：浮点谓词字面量为 NaN、或行组 min / max 为 NaN 时保守不跳过行组；字符串 / 二进制统计被截断时按区间包含关系保守排除，结果与全扫描一致，无错删行。
- **position delete + 行组裁剪**：单文件含至少 3 个 row group，position delete 删除靠后行组中的若干行；带 `WHERE` 使前面的行组被行组裁剪跳过时，靠后行组中的删除仍按文件内真实行号生效，结果与不裁剪（或不带 `WHERE`）时同一查询的对应行逐行一致，无误删、无漏删。另覆盖 position delete 删除靠前行组中的行、靠后行组被保留的场景。
- **position delete + `limit`**：无 `WHERE` 的 `LIMIT n` 在含 position delete 的多行组文件上，返回的行与不带 `LIMIT` 的同一查询前 n 行逐行一致（按确定顺序比较），不因早停产生误删或漏删。
- **错误时机**：损坏或不合规的数据文件在 `SELECT` 执行时返回与修改前相同类别与文案的错误；`EXPLAIN` 不因数据文件内容错误而失败。
- **`limit` 早停**：无 `WHERE` 条件的 `SELECT * FROM ... LIMIT 5` 在多文件 / 多行组表上提前停止读取，返回 5 行；带 `WHERE` 条件加 `LIMIT 5` 时不因早停少返回行（过滤结果足够时精确返回 5 行）。
- **本地与 S3 一致**：本地 filesystem、S3 filesystem 与 REST 目录测试均通过，不越出 warehouse 沙箱；既有 M9 测试零回归。

---

## 3. 子切片 M9-6B：演化后目录浏览一致性验收与裁剪 / 缓存可观测指标暴露

- **负责角色**：数据接入工程师（主责）；查询引擎工程师评审 `provider.rs` 与 `OpsMetrics` 指标命名。

### 3.1 模块边界与范围

- **主责模块**：
  - `crates/ferrolap-common/src/ops_metrics.rs`（在 `OpsMetrics` 中增加 Iceberg 裁剪与缓存原子计数器并在 Prometheus 文本导出中输出）；
  - `crates/ferrolap-query/src/iceberg/cache.rs`（将缓存命中、未命中、淘汰同步计入可选 `Arc<OpsMetrics>`）；
  - `crates/ferrolap-query/src/iceberg/provider.rs`（在 `scan()` 记录 `last_prune` 时同步上报裁剪计数至可选 `Arc<OpsMetrics>`）；
  - `crates/ferrolap-session/src/lib.rs`（将 `Engine` 持有的 `OpsMetrics` 传入外部表缓存与 provider）；
  - `crates/ferrolap-session/src/m9_4b_tests.rs`（补充演化后外部表的 `DESC` / `information_schema.columns` 与 `SELECT *` 一致性验收，以及 `INSERT INTO <内部表> SELECT ... FROM <演化后外部表>` 全量导入端到端验收）。
- **范围**：
  1. **Iceberg 指标接入 `OpsMetrics`**：
     - 在 `OpsMetrics` 新增单调递增计数器（不改变既有 `PruneMetrics` / `CacheStats` 测试接口）：
       - `ferrolap_iceberg_manifests_total`、`ferrolap_iceberg_manifests_pruned_total`
       - `ferrolap_iceberg_files_total`、`ferrolap_iceberg_files_pruned_total`
       - `ferrolap_iceberg_cache_hits_total`、`ferrolap_iceberg_cache_misses_total`、`ferrolap_iceberg_cache_evictions_total`
     - 缓存统计口径：`CacheStats`（`cache.rs:73-81`）分别统计表位置缓存（`table_hits` / `table_misses`）与不可变对象缓存（`immutable_hits` / `immutable_misses`）。`ferrolap_iceberg_cache_hits_total` = 两类命中之和，`ferrolap_iceberg_cache_misses_total` = 两类未命中之和（表位置缓存的 TTL 过期计入未命中，与 `CacheStats` 一致）；`ferrolap_iceberg_cache_evictions_total` = 两类缓存因容量上限被淘汰的条目数之和。
     - 通过既有 HTTP `GET /metrics` 端点自然输出，不新增 HTTP 路由，不新增配置键。
     - 未注入 `OpsMetrics` 的单元测试路径保持静默无副作用。
  2. **演化后外部表目录浏览与读取一致性验收**：
     - 补齐 M9-4B 延后至 M9-4A 合入后的验收项：构造经历过**列改名、新增列（含 `initial-default`）、类型提升（`int -> bigint` / `float -> double`）**的 Iceberg 表，验证 `DESC <catalog>.<ns>.<table>`、`DESCRIBE`、`information_schema.columns` 与 `SELECT *` 的列名、类型与可空性完全一致。
     - 验证在 `SHOW TABLES` / `DESC` 过程中若发现不一致性缺口（如有），在本切片内一并修复并回归。
  3. **外部表全量导入内部表回归验收**：
     - 端到端验证 `INSERT INTO <内部 Duplicate 列存表> SELECT ... FROM <演化后外部表>` 与 `INSERT INTO <内部 PRIMARY KEY 行表> SELECT ... FROM <演化后外部表>` 成功写入且结果一致；重复主键导入内部主键行表继续按 `AlreadyExists(UniqueKey)` 拒绝；`INSERT INTO <外部表>` 继续返回 `Unsupported`。
- **非目标**：
  - 不新增外部表写入或增量导入能力。
  - 不改动 `iceberg/stats.rs`、`iceberg/metadata_tables.rs` 或 `ferrolap-load`。

### 3.2 依赖与并行关系

- 前置 M9-4A（#224）、M9-4B（#218/#228）与 M9-5C（#227）均已合入 `main`，**可立即开工**（数据接入工程师当前空闲）。
- 与第五批已合入的 **M9-5A**（#230）、**S1-E7**（#229）以及尚未合入的 **M9-5B**、**S1-L2** **零文件交集**。
- 与本切片 **M9-6A** 在 `iceberg/provider.rs` 有轻度触点；后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 3.3 零新依赖

是。复用既有 `OpsMetrics` 与 `std::sync::atomic::AtomicU64`；不改 `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/`。

### 3.4 验收标准（M9-6B）

- 执行外部表带过滤条件的查询后，`GET /metrics` 文本中包含上述 7 个 `ferrolap_iceberg_*` 指标且数值与本次裁剪及缓存行为一致（二次相同查询命中数递增，未命中数不变）。
- 未注入 `OpsMetrics` 时所有既有 `ferrolap-query` 单元测试正常通过。
- 演化后外部表（列改名 + 新增列 + 类型提升）在本地 filesystem、S3 filesystem 与 REST 目录下，`DESC`、`information_schema.columns` 与 `SELECT *` 的列清单、类型、可空性完全一致。
- `INSERT INTO <内部列存表 / 主键行表> SELECT ... FROM <演化后外部表>` 成功且数据逐行一致；向外部表执行 `INSERT INTO` 仍返回 `Unsupported`。
- 既有 M9 测试与 HTTP `/metrics` 测试零回归。

---

## 4. 暂缓项

| 项 | 暂缓原因 | 前置条件 |
| --- | --- | --- |
| **按分支 / tag 名的 `VERSION AS OF`** | `sqlparser 0.62` 仅接受数字字面量，支持字符引用需新增语法形式 | 另行裁定语法；此前可用 M9-5B 的 `$refs` 查 snapshot-id 替代 |
| **其他元数据表（`$files` / `$manifests` / `$history` 等）** | M9-5B 尚未合入 `main`，待元数据表路由合入后再扩展 | M9-5B 合入 |
| **嵌套类型（`list` / `map` / `struct`）、Iceberg v1** | 既有裁定不变 | 产品明确优先级 |
| **HTTPS/TLS、`credential` OAuth2** | TLS 依赖尚未获批；`credential` 单独使用继续返回 `Unsupported` | Wei 审批与 `hyper = "=1.13.1"` 兼容的 `hyper-rustls` + `rustls` |
| **外部表写入、增量导入** | 外部表只读；增量导入不在阶段 0/1/2 必达范围 | 后续里程碑 |

---

## 5. 并行关系与待审批依赖表

| 子切片 | 负责角色 | 依赖 pin | 可否立即开工 | 主要改动文件 |
| --- | --- | --- | --- | --- |
| **M9-6B**（演化一致性验收与指标暴露） | 数据接入工程师 | 零新依赖 | **可立即开工**（角色当前空闲，与第五批未合入切片零交集） | `ops_metrics.rs`、`iceberg/cache.rs`、`iceberg/provider.rs`、`ferrolap-session/src/lib.rs`、`m9_4b_tests.rs` |
| **M9-6A**（流式读取与投影 / 行组下推） | 查询引擎工程师 | 零新依赖 | **可立即开工**（第五批收尾后优先；M9-5A 已合入，与 M9-5B 零交集） | `iceberg/provider.rs`、`iceberg/schema_evolution.rs` |

说明：M9-6A 与 M9-6B 均改动 `iceberg/provider.rs`，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 5.1 后续待审批依赖表（本切片不使用）

| 候选依赖 | 建议 pin | 许可证 | 用途 | 当前状态 |
| --- | --- | --- | --- | --- |
| `hyper-rustls` + `rustls`（及根证书 crate） | 审批时按与当前已合入的 `hyper = "=1.13.1"` 兼容的版本确定 | Apache-2.0 / MIT / ISC（须过 `cargo deny`） | 为 `iceberg_rest` 与 S3 warehouse 提供 HTTPS/TLS | **未批准**（继续仅支持 HTTP） |

---

## 6. 架构裁定

1. **投影下推与 equality-delete（已裁定）**：物理读取列必须取「请求输出列 ∪ 有效 equality-delete 所需的 `equality_ids` 列」的并集；delete 过滤之后再裁剪输出列，不得提前丢弃删除键列。
2. **投影下推与 M9-4A 合规校验（已裁定）**：部分列带 field id、或无 field id 且缺少 `schema.name-mapping.default` 的文件校验必须在投影裁剪之前执行，不得因裁剪掉问题列而静默绕过 `Unsupported`。
3. **行组裁剪口径（已裁定）**：仅当 field-id 映射明确、统计完整，且物理列类型与表当前类型精确一致或为 `int -> long` 整数提升时，才允许按行组统计跳过行组。`float -> double`、decimal 精度提升及其他类型提升一律保守保留，由上层过滤算子完成过滤。谓词字面量或行组 min / max 为 NaN 时保守保留；字符串 / 二进制截断统计只按区间包含关系保守排除，不把截断边界当作精确边界。
4. **position delete 行号基准（已裁定）**：每个保留行组的起始文件行号 = 该文件中排在它前面的全部行组（包含被行组裁剪跳过的行组）的 `num_rows` 之和，取自 `RowGroupMetaData`；不得按实际解码产出的行数累加。`limit` 早停只停止后续读取，不改变行号计算。
5. **`limit` 早停边界（已裁定）**：仅在 `filters.is_empty()` 时允许扫描流在 delete 过滤后按 `limit` 早停；`filters` 非空时由上层 `FilterExec` 过滤后再截断，扫描层不提前截断。
6. **指标暴露方式（已裁定）**：Iceberg 裁剪与缓存指标统一并入既有 `OpsMetrics` 并经 `/metrics` 输出，不新增配置键，不新增独立 HTTP 端点，保留既有测试用 `last_prune_metrics()` 与 `CacheStats` 接口。
7. **既有裁定继续有效**：Iceberg v1 不支持；嵌套类型暂缓；外部表只读；HTTPS/TLS 未批准；只提供 `credential` 的目录返回 `Unsupported`，同时提供 `token` 与 `credential` 返回 `InvalidArgument`。
8. 本文没有需要 Wei 决定的本批未决项（HTTPS/TLS 依赖列于 §5.1 待审批表，本批不使用）。
