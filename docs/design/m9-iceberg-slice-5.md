---
title: M9（Iceberg）只读查询第五切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-18
---

# M9（Iceberg）只读查询第五切片设计

> **状态**：草案，待评审
> **日期**：2026-12-18
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `36f6af2f9ee9485769771051d502c97f6d11d3bd`（已合入 #215 第四批设计、#216 S1-E6、#217 M9-4A 设计裁定）；第四批实现（M9-4A、M9-4B）**尚未合入** `main`
> **范围**：在第四切片设计（`docs/design/m9-iceberg-slice-4.md`）的 §1.1、§5 所列遗留 / 延后项中，挑出前置条件在 `36f6af2` 上已满足、零新依赖、且不必等第四批实现合入即可开工的子切片，并对其余项给出暂缓原因与前置条件。
> **硬约束**：严格排除 Issue #110（多表 / 目录 2PC）；不涉及 DphypJoinReorder；不涉及 S1-C2 中等待 `hyper` 版本决定的部分；不新增配置键；外部目录与外部表继续只读；Iceberg v1 继续不支持；嵌套类型继续暂缓；HTTPS/TLS 依赖继续未批准；只提供 `credential` 的 `iceberg_rest` 目录继续按第四切片裁定报错。

---

## 1. 基线现状与第五切片目标

在 `36f6af2` 上核对了 `docs/design/m9-iceberg-slice-{1,2,3,4}.md` 与代码，并在 `/tmp` 下的 detached 临时 worktree（基于 `36f6af2`，不进入提交）中写入探针实测。第四切片已排定的两项尚未合入：M9-4A（按 field id 的 schema 演化读路径，评审分支改动 `iceberg/{deletes,meta,mod,provider}.rs`，新增 `iceberg/schema_evolution.rs`）与 M9-4B（外部表目录浏览，评审中的改动涉及 `iceberg/{browse,mod}.rs`、`information_schema.rs`、`ferrolap-query/src/{lib,warnings}.rs`、`ferrolap-session/src/{lib,show}.rs`、`ferrolap-sql/src/{ddl,lib}.rs`）。

### 1.1 第四切片遗留 / 延后项逐项核对

| 项（出处） | `36f6af2` 现状（代码依据） | 本批是否纳入 | 依据 / 前置条件 |
| --- | --- | --- | --- |
| Schema 演化读路径（slice-4 §1.1） | 由 M9-4A 实现，未合入 | 不重复排入 | 等 M9-4A 合入 |
| 外部表目录浏览（slice-4 §1.1） | 由 M9-4B 实现，未合入 | 不重复排入 | 等 M9-4B 合入 |
| 嵌套类型（slice-4 §1.1、§5） | `iceberg_type_to_arrow` 对 `list` / `map` / `struct` 返回 `Unsupported`（`meta.rs`） | 不纳入 | 既有裁定：产品明确优先级后单独立项 |
| Iceberg v1（slice-4 §1.1、§5） | `parse_metadata_json` 在 `format_version != 2` 时返回 `Unsupported`（`meta.rs:176`） | 不纳入 | 既有裁定：继续不支持 |
| HTTPS/TLS（slice-4 §1.1、§5） | `external.rs` 拒绝 `https://` | 不纳入 | `hyper-rustls` / `rustls` 未批准 |
| `credential` OAuth2（slice-4 §1.1、§5） | 只提供 `credential` 的目录由 M9-4B 改为报错 | 不纳入 | 与 TLS 一并评估 |
| 外部表写入、增量导入（slice-4 §1.1、§5） | `INSERT INTO <外部表>` 返回 `Unsupported`（`ferrolap-session/src/insert.rs`） | 不纳入 | 后续里程碑 |
| 数据文件流式读取与投影 / 行组下推（slice-4 §5） | `read_parquet_file` / `read_parquet_bytes`（`provider.rs:236`、`:258`）仍在规划期整文件读成批次向量，`scan` 未使用 `projection` 读取 | 不纳入，暂缓 | 见 §4 |
| 裁剪与缓存指标对外暴露（slice-4 §5） | `last_prune_metrics`、`CacheStats` 仍只在测试中读取 | 不纳入，暂缓 | 见 §4 |

### 1.2 新发现的缺口（本批候选）

1. **分区裁剪在列改名 / 名称复用时可能错删文件（正确性缺陷）**：
   - `partition_field_for_column`（`crates/ferrolap-query/src/iceberg/stats.rs:386-402`）先按 `source_id` 在当前 schema 中的列名匹配；匹配不到时，再按“identity 分区字段名等于过滤列名”的旧夹具回退（`:398-401`）。分区字段名是建分区时的名字，列改名后不会随之改变，因此该回退可能把过滤列对应到**另一个**源列的分区字段。
   - 探针实测：当前 schema 为 id 1 = `b`、id 2 = `c`（id 2 由 `b` 改名为 `c`，之后 id 1 由 `a` 改名为 `b`），分区规范为 id 2 的 identity 分区、分区字段名 `b`；两个数据文件的分区值分别为 `east`、`west`。`prune_files` 处理过滤条件 `b = 'zzz'` 时保留文件数为 **0**（`files_total: 2, files_pruned: 2`）。过滤列 `b` 是 id 1，与 id 2 的分区值无关，两个文件都应保留。
2. **Manifest 的 `partition-spec-id` 在 metadata 中不存在时回退到默认分区规范（正确性风险）**：`prune_files`（`stats.rs:1510-1513`）用 `partition_specs.get(&manifest.partition_spec_id).or_else(|| partition_specs.get(&default_spec_id))` 取分区规范。Manifest List 的分区摘要按下标与**该 manifest 自身**分区规范的字段顺序对应（`stats.rs:824-832` 按下标取摘要），用默认规范解释另一规范的摘要会错位。
   - 探针实测：metadata 只含 spec 1（id 2 `region` 的 identity 分区），manifest 记录 `partition_spec_id = 0`，摘要为 `["5", "5"]`。过滤 `region = 'east'` 时该 manifest 被整体裁掉（`manifests_pruned: 1`）；同一文件在 `partition_spec_id = 1` 且无摘要时保留。
3. **快照与引用不可浏览**：`IcebergSnapshot` 已解析 `timestamp_ms`、`parent_snapshot_id`、`summary`（`meta.rs:62-75`），`refs` 已解析（`meta.rs:35`），但没有任何语句能列出它们。探针实测：`SELECT * FROM ice.ns.t$snapshots` 返回 `InvalidArgument`（被当作名为 `t$snapshots` 的表去定位 metadata）；`SELECT * FROM ice.ns.t.snapshots` 返回 `InvalidArgument`（四段名）。用户无法知道 `VERSION AS OF` 可用的 snapshot-id。
4. **外部目录的命名空间不可列举**：探针实测 `SHOW DATABASES FROM ice` / `SHOW DATABASES IN ice` 返回 `Unsupported`（`"statement is not implemented in the M2 session"`）；`SHOW TABLES FROM ice` 返回 `DatabaseNotFound`。`IcebergRestClient::list_namespaces`（`rest.rs:123`）已存在。

第五切片目标：优先修复第 1、2 条正确性缺陷；补齐第 3 条快照 / 引用浏览；第 4 条与 M9-4B 共用文件，暂缓。

---

## 2. 子切片 M9-5A：分区裁剪在 schema 演化与分区规范缺失时的保守正确性

- **负责角色**：查询引擎工程师（主责）。

### 2.1 模块边界与范围

- **主责模块**：`crates/ferrolap-query/src/iceberg/stats.rs`（`partition_field_for_column`、`prune_files` 中分区规范的选取）；新增测试模块。必要时只读使用 `meta.rs` 已有的 `partition_specs` / `default_spec_id`，不改 metadata 解析结构。
- **范围**：
  1. **删除按分区字段名的回退**：`partition_field_for_column` 只按 `source_id` 在**当前 schema**中的列名匹配过滤列。按 `source_id` 找不到分区字段时，不使用该过滤条件做分区裁剪（保留文件 / manifest），文件级列统计裁剪不受影响。
  2. **分区规范缺失时不裁剪**：manifest 的 `partition_spec_id` 在 `metadata.partition_specs` 中不存在时，该 manifest 及其文件不参与 Manifest List 摘要裁剪与分区值裁剪；不再回退到 `default_spec_id`。文件级列统计裁剪仍可进行。
  3. 分区规范存在时，摘要仍按该 manifest 自身 `partition_spec_id` 对应规范的字段顺序按下标解释，行为不变。
  4. delete manifest 不参与分区裁剪的既有规则（M9-3A）不变。
- **非目标**：
  - 不改变 M9-4A 的读路径对齐规则，不改 `provider.rs` / `deletes.rs`。
  - 不做流式读取与投影下推。
  - 不新增配置键，不改依赖 pin。

### 2.2 依赖其他子切片

- 不依赖 M9-5B，可并行。
- 不依赖 M9-4A / M9-4B：M9-4A 评审分支未改 `stats.rs`，M9-4B 评审改动不含 `stats.rs`，无文件交集，可立即开工。

### 2.3 零新依赖

是。

### 2.4 验收标准（M9-5A）

- 名称复用场景（§1.2 第 1 条的探针输入）：`prune_files` 对 `b = 'zzz'` 保留两个文件；端到端建表查询结果与不带过滤的全量扫描结果按行过滤后一致。
- 旧夹具（分区字段名等于源列名、源列未改名）：裁剪效果与修改前一致，M9-2B / M9-3C 既有裁剪测试零回归。
- 源列已删除、分区字段仍在规范中时，任何过滤条件都不因该分区字段裁剪文件。
- manifest 的 `partition_spec_id` 在 metadata 中不存在（§1.2 第 2 条探针输入）：manifest 与文件均保留，查询结果正确。
- 分区规范演化（spec 0 按 `region`，spec 1 先按 `day(d)` 再按 `region`）：各 manifest 按其自身规范解释摘要，`region` / `d` 过滤结果与全量扫描一致。
- 含 delete 文件的快照中，delete manifest 仍不被分区裁剪。
- 本地与 S3 warehouse 路径行为一致；`Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/` 零改动。

---

## 3. 子切片 M9-5B：外部表快照与引用元数据浏览

- **负责角色**：查询引擎工程师（主责）；数据接入工程师评审外部目录只读边界。

### 3.1 模块边界与范围

- **主责模块**：`crates/ferrolap-query/src/identifiers.rs`（识别元数据表后缀）、新增 `crates/ferrolap-query/src/iceberg/metadata_tables.rs`（构造结果）、`crates/ferrolap-query/src/iceberg/mod.rs`（只读加载 metadata 的入口）。
- **范围**：
  1. 语法：`<catalog>.<namespace>.<table>$snapshots` 与 `<catalog>.<namespace>.<table>$refs`，以及 `USE <catalog>.<namespace>` 后的 `<table>$snapshots` / `<table>$refs`。后缀大小写不敏感。
  2. `$snapshots` 输出列：`committed_at`（`timestamp_ms`，微秒时间戳，缺失为 `NULL`）、`snapshot_id`、`parent_id`（缺失为 `NULL`）、`operation`（`summary.operation`，缺失为 `NULL`）、`manifest_list`、`summary`（按键排序的键值文本）。按 `snapshot_id` 升序输出 metadata 中现存的全部快照。
  3. `$refs` 输出列：`name`、`type`（`branch` / `tag`，缺失为 `NULL`）、`snapshot_id`。按 `name` 升序。
  4. 读取沿用既有外部表加载路径的 warehouse 沙箱与 REST 访问规则；只读当前 metadata，不读取数据文件。
  5. 带版本子句的元数据表引用（如 `...$snapshots VERSION AS OF 10`）返回 `Unsupported`。
  6. 内部表上的同名后缀不识别为元数据表，按普通表名处理，保持现有错误。
  7. 不存在的外部目录 / 命名空间 / 表返回与直接查询该外部表一致的错误类别。
- **非目标**：
  - 不做 `$files`、`$history`、`$manifests`、`$partitions` 等其他元数据表。
  - 不支持按分支 / tag 名做 `VERSION AS OF`（解析器只接受数字，见 §4）。
  - 不新增写操作，不新增配置键，不改依赖 pin。

### 3.2 依赖其他子切片

- 不依赖 M9-5A。
- 与 M9-4A 的触点：M9-4A 评审分支改动 `iceberg/mod.rs`（14 行）。M9-5B 可基于 `36f6af2` 开工；若 M9-4A 先合入，M9-5B 合入前 rebase 并重跑 M9 测试。
- 与 M9-4B 的触点：M9-4B 评审改动涉及 `iceberg/mod.rs`。同上，后合入者负责 rebase。

### 3.3 零新依赖

是。复用既有 metadata 解析结果与 Arrow / DataFusion 内存表。

### 3.4 验收标准（M9-5B）

- 含多个快照的表：`$snapshots` 行数等于 metadata 中 `snapshots` 数量，`snapshot_id`、`parent_id`、`committed_at` 与 metadata 一致；`VERSION AS OF <snapshot_id>` 可使用列出的任一 snapshot-id 查询。
- 含分支与 tag 的表：`$refs` 列出全部引用及其 `snapshot_id`。
- 本地 filesystem、S3 filesystem、REST 三类目录结果一致。
- 元数据表带版本子句返回 `Unsupported`；内部表 `t$snapshots` 不被识别为元数据表。
- 读取路径不能越出 warehouse 沙箱。
- 既有 M9 测试零回归；`Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/` 零改动。

---

## 4. 暂缓项

| 项 | 暂缓原因 | 前置条件 |
| --- | --- | --- |
| **外部目录命名空间列举**（`SHOW DATABASES {FROM \| IN} <catalog>`、`information_schema.schemata` 外部行） | 与 M9-4B 共用 `ferrolap-session/src/{lib,show}.rs`、`ferrolap-sql/src/ddl.rs`、`iceberg/browse.rs`，且应复用 M9-4B 的列举入口与错误口径 | M9-4B 合入 |
| **演化后外部表的 `DESC` 显示当前 schema 的补充验收** | 第四切片已规定由 M9-4A 合入后补充 | M9-4A 与 M9-4B 合入 |
| **数据文件流式读取与投影 / 行组下推** | 性能项；改动 `provider.rs` 读文件路径，与 M9-4A 的按 id 对齐逻辑在同一处，需在对齐后的代码上设计投影映射 | M9-4A 合入 |
| **裁剪与缓存指标对外暴露** | 可观测性项，需先与既有指标契约对齐；正确性问题优先 | 指标契约另行确定 |
| **按分支 / tag 名的 `VERSION AS OF`** | `sqlparser 0.62` 的 `maybe_parse_table_version` 对 `VERSION AS OF` 只接受数字（`parse_number_value`）；探针实测 `VERSION AS OF 'v1tag'` 返回解析错误 `Expected: literal number`。支持需要新增语法形式 | 另行裁定语法；此前可用 M9-5B 的 `$refs` 查出 snapshot-id 再查询 |
| **嵌套类型、Iceberg v1** | 既有裁定不变 | 产品明确优先级 |
| **HTTPS/TLS、`credential` OAuth2** | TLS 依赖未批准；`credential` 单独使用继续报错 | Wei 审批 TLS 依赖 |
| **外部表写入、增量导入** | 外部表只读；增量导入不在阶段 0/1/2 必达范围 | 后续里程碑 |

---

## 5. 并行关系与待审批依赖表

| 子切片 | 负责角色 | 依赖 pin | 可否立即开工 | 主要改动文件 |
| --- | --- | --- | --- | --- |
| **M9-5A**（分区裁剪保守正确性） | 查询引擎工程师 | 零新依赖 | **可立即开工** | `iceberg/stats.rs` |
| **M9-5B**（快照与引用元数据浏览） | 查询引擎工程师 | 零新依赖 | **可立即开工**（与 M9-4A / M9-4B 在 `iceberg/mod.rs` 有触点，后合入者 rebase） | `identifiers.rs`、`iceberg/metadata_tables.rs`、`iceberg/mod.rs` |

建议优先级：**M9-5A → M9-5B**（5A 是正确性缺陷）。

### 5.1 待审批依赖表（本切片不使用）

| 候选依赖 | 建议 pin | 许可证 | 用途 | 当前状态 |
| --- | --- | --- | --- | --- |
| `hyper-rustls` + `rustls`（及根证书 crate） | 待审批时按与 `hyper = "=1.12.0"` 兼容的版本确定 | Apache-2.0 / MIT / ISC（须过 `cargo deny`） | 为 `iceberg_rest` 与 S3 warehouse 提供 HTTPS/TLS | **未批准**（继续仅支持 HTTP） |

---

## 6. 架构裁定

1. **分区字段匹配（已裁定）**：只按 `source_id` 在当前 schema 中的列名匹配；删除按分区字段名的回退。匹配不到时不按该条件做分区裁剪。
2. **分区规范缺失（已裁定）**：manifest 的 `partition-spec-id` 不在 metadata 中时，该 manifest 及其文件不做摘要裁剪与分区值裁剪，不回退默认分区规范。
3. **元数据表范围（已裁定）**：本批只做 `$snapshots` 与 `$refs`；其他元数据表暂缓。元数据表只读当前 metadata，不支持版本子句。
4. **元数据表与内部表（已裁定）**：内部表不识别 `$snapshots` / `$refs` 后缀；内部表时间旅行继续按第三批裁定延后。
5. **分支 / tag 名时间旅行（已裁定）**：本批不新增语法；用户通过 `$refs` 取得 snapshot-id 后用 `VERSION AS OF <snapshot_id>` 查询。
6. **命名空间列举（已裁定）**：暂缓到 M9-4B 合入后，复用其列举入口。
7. **既有裁定继续有效**：Iceberg v1 不支持；嵌套类型暂缓；外部表只读；HTTPS/TLS 未批准；只提供 `credential` 的目录报错，同时提供 `token` 与 `credential` 继续以 `InvalidArgument` 拒绝。
8. 本文没有需要 Wei 决定的未决项。
