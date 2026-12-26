---
title: M9（Iceberg）只读查询第三切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-26
---

# M9（Iceberg）只读查询第三切片设计

> **状态**：草案，待评审
> **日期**：2026-12-17
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `bfc6684ad6198dc5f28e0b25fc3d4b79943e6cd0`（已合入 #202 M9-2A、#207 M9-2B、#208 M9-2C 及 #206 端到端回归）
> **范围**：在第二切片落地后核对真实缺口，定义第三切片中可独立开发、独立评审、独立合入的子切片；对第二切片 §1.1 排除项给出是否纳入本批的裁定与依据。全部**立即开工**子切片零新外部依赖，不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`。

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | M9-3A Iceberg v2 delete file 读时合并 | 已完成：#213（`4aec851`） |
> | M9-3B Iceberg 外部表时间旅行（只读） | 已完成：#214（`ec3669a`） |
> | M9-3C 非 identity 分区 transform 保守裁剪 | 已完成：#212（`04ab20d`） |

---

## 1. 基线现状与第三切片目标

基于提交 `bfc6684` 已核对代码与 `docs/design/m9-iceberg-slice-1.md` / `docs/design/m9-iceberg-slice-2.md`，第二切片验收范围内能力已合入；下列为**仍存在的真实缺口**（以符号与文件为准，不以本摘要替代阅读）：

1. **Delete file 仍一律拒绝**：`plan_scan_files` / `IcebergTableProvider`（`crates/ferrolap-query/src/iceberg/provider.rs`）在 Manifest `content = Deletes` 或 `DataFileContent::{PositionDeletes, EqualityDeletes}` 时返回 `Unsupported`（`"Iceberg delete files are unsupported in M9"` 等）。`types.rs` 已建模 `PositionDeletes` / `EqualityDeletes` 与 `equality_ids`，`avro_manifest.rs` 已能解析 `equality_ids` 与 content 枚举，但**没有**读时合并路径；单测 `rejects_position_delete_data_file` / `rejects_equality_delete_data_file` 锁定拒绝行为。
2. **仅绑定 current snapshot，无时间旅行**：`IcebergTableMetadata`（`meta.rs`）已解析 `current_snapshot_id` 与 `snapshots: BTreeMap<i64, IcebergSnapshot>`，但 `IcebergSnapshot` **未**解析 `timestamp-ms` / `parent-snapshot-id`；**未**解析 `snapshot-log` 与 `refs`。SQL 侧 `FerrolapDialect`（`ferrolap-sql`）**未**实现 `supports_table_versioning()`（`sqlparser 0.62` 默认 `false`），会话路径无 `FOR SYSTEM_TIME AS OF` / `VERSION AS OF` 消费。
3. **仅 Iceberg v2**：`parse_metadata_json` 在 `format_version != 2` 时返回 `Unsupported`（`meta.rs`，单测 `rejects_v1_metadata`）。
4. **HTTPS/TLS 仍拒绝**：`validate_iceberg_rest_uri` / `storage.endpoint`（`ferrolap-catalog/src/external.rs`）对 `https://` 明确拒绝并提示当前阶段仅 `http://`；第二切片待审批的 `hyper-rustls` + `rustls` **仍未批准**，本批不得写入依赖 pin。
5. **非 identity 分区裁剪仍保守保留**：`stats.rs` 的 `identity_partition_field` 对非 `identity` transform（`bucket` / `truncate` / `year` / `month` / `day` / `hour`）直接 `keep`，与 M9-2B「第二切片保守不裁剪」一致，属明确遗留扩展点。
6. **嵌套类型仍拒绝**：`iceberg_type_to_arrow` 对 `list` / `map` / `struct` 返回 `Unsupported`（`meta.rs`）；本批不纳入且不排期（见 §1.1 与 §6 延后说明）。

第二切片已交付且本批可依赖的能力：本地 / S3 warehouse 沙箱与 `IcebergObjectReader`（M9-2A）、`partition-specs` + bounds 原始 `Vec<u8>` + 两级裁剪（M9-2B）、`iceberg_rest` 强制非空 `warehouse`、建目录静态校验、有界 TTL 缓存与多版本定位（M9-2C）。

第三切片目标：在**零新外部依赖**前提下，优先打通真实 Iceberg v2 表上最常阻塞只读的 delete file 读时合并与时间旅行，并补齐非 identity 分区裁剪；将仍依赖未批 TLS 或高复杂度双路径的项明确排除。

### 1.1 对第二切片 §1.1 排除项的本批裁定

| 排除项 | 本批是否纳入 | 裁定依据（代码 / 文档） | 若不纳入则等待什么 |
| --- | --- | --- | --- |
| **Delete file 读时合并**（positional / equality） | **纳入**（`M9-3A`） | 类型与 Avro 解析已就绪，仅执行路径硬拒绝；无 delete 的表已可查，含 delete 的表是真实仓库常见形态，阻塞面大于时间旅行。零新依赖：复用现有 `parquet` / `arrow` / `IcebergObjectReader`。 | — |
| **时间旅行**（`FOR SYSTEM_TIME AS OF` / `VERSION AS OF`） | **纳入**（`M9-3B`） | `snapshots` 映射已在 `meta.rs`；`sqlparser = "=0.62.0"` 已有 `TableVersion` AST，只需 `FerrolapDialect::supports_table_versioning() -> true` 并解析 `timestamp-ms` / `snapshot-log`。零新依赖。 | — |
| **Iceberg v1 兼容** | **不纳入** | `meta.rs` 明确只接受 v2；v1 Manifest / 序列号语义与 v2 双路径会显著扩大 `avro_manifest` / `plan_scan_files` 分支，且 M9 第一刀起即以 v2 为只读目标。当前无代码或评审要求强制 v1。 | 待产品明确需要兼容存量 v1 warehouse 后再单独立项；在此之前继续对 v1 返回 `Unsupported`。 |
| **HTTPS/TLS** | **不纳入实现切片** | `external.rs` 已拒绝 `https://`；`hyper-rustls` / `rustls`（及根证书 crate）在第二切片 §5.2 起即为**待审批**，本批仍未批准。任何声称「零新依赖」的切片都不得实现 TLS。 | Wei 审批通过 TLS 相关依赖 pin 并过 `cargo deny` 后，另开切片；本文件 §5 仅保留待审批表。 |

另：**外部表写入**、**复杂嵌套类型读路径**、**增量导入**继续排除（与 M9-1 §1.2 一致）；嵌套类型见文末 §6 延后说明。

---

## 2. 子切片 M9-3A：Delete file 读时合并（positional + equality）

### 2.1 模块边界与范围

- **主责模块**：`crates/ferrolap-query/src/iceberg/{provider,manifest,avro_manifest,types,stats,mod}.rs`；必要时小幅扩展测试夹具（`fake_s3.rs` / 既有 m9 测试模块）。**不**改 `ferrolap-sql` DDL，**不**改依赖 pin。
- **范围**：
  1. **停止对含 delete 的快照一律 `Unsupported`**：`plan_scan_files` 允许 `ManifestContent::Deletes` 与 `DataFileContent::{PositionDeletes, EqualityDeletes}` 进入规划结果；仍拒绝非 Parquet 的 delete / data 文件。
  2. **Positional deletes 读时合并**：按 Iceberg v2 序列号规则，将 position delete 文件（Parquet，列含 `file_path` + `pos`）关联到适用的 data file；扫描 data file 时过滤已删行。序列号继承继续走既有 `apply_inherited_sequence_numbers`（`manifest.rs`）。
  3. **Equality deletes 读时合并**：消费 `equality_ids`（`avro_manifest.rs` 已解析），按 delete 文件中的等值列与 data 行匹配过滤；仅支持当前 schema 可映射到 Arrow 的标量等值列（与现有 `iceberg_type_to_arrow` 原语集合对齐）。无法解码的 equality 列或嵌套等值键 → 明确 `Unsupported`，不静默错结果。
  4. **与裁剪共存**：Manifest List / DataFile 级裁剪（M9-2B）在合并前仍可裁剪**不可能命中**的 data manifest；delete manifest **不**因分区谓词被误裁到导致漏删（宁可多读 delete 文件）。删除合并后再交给 DataFusion 精确过滤（`supports_filters_pushdown` 保持 `Inexact`）。
- **非目标**：
  - 不实现 delete file 写入或 compaction / rewrite。
  - 不实现 Iceberg v1 delete 语义。
  - 不引入 `iceberg` / `iceberg-datafusion` crate。
  - 不扩展嵌套类型。

### 2.2 依赖其他子切片

- **不依赖** M9-3B / M9-3C；可与二者并行。
- **依赖** 已合入的 M9-1 / M9-2（Avro Manifest、`IcebergObjectReader`、沙箱、序列号继承）。

### 2.3 零新依赖

是。复用 `parquet = "=59.3.3"`、`arrow = "=59.3.3"`、`apache-avro`、现有 `IcebergObjectReader`。

### 2.4 验收标准（M9-3A）

- 含 **仅 positional deletes** 的 Iceberg v2 表：`SELECT` / `INSERT INTO <内部表> SELECT ...` 结果与「物理去掉被删行后的期望集」逐行一致；不再返回 delete-related `Unsupported`。
- 含 **equality deletes**（标量 `equality_ids`）的表：同上；`equality_ids` 指向不支持类型时返回明确 `Unsupported`。
- **投影缺列时内部补读（架构裁定）**：当查询投影不含某个 `equality_ids` 列时，equality delete 合并必须在内部补读这些列完成匹配，并在返回前丢弃这些补读列，最终输出列集合与请求投影完全一致；覆盖 `SELECT` 投影缺一个 / 缺全部 `equality_ids` 列、`SELECT *` 以及 `INSERT INTO <内部表> SELECT <投影>` 的用例，结果逐行一致且无多余列。
- 同时存在 data + delete manifest、跨多个 data file 的删除、序列号晚于 data 的 delete 生效、早于 data 的 delete 不误删。
- 既有「无 delete 文件」用例零回归；裁剪诊断计数在仅 data 谓词下仍可用。
- `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/` 零改动。

---

## 3. 子切片 M9-3B：时间旅行只读

### 3.1 模块边界与范围

- **主责模块**：
  - `crates/ferrolap-query/src/iceberg/meta.rs`：为 `IcebergSnapshot` 增补 `timestamp_ms: Option<i64>`（及可选 `parent_snapshot_id`）；解析 `snapshot-log`（`timestamp-ms` + `snapshot-id` 有序列表）与可选 `refs`（至少 `main` / 具名分支的 `snapshot-id`）；提供 `snapshot_as_of_version(id)` / `snapshot_as_of_timestamp_ms(ts)`（`SYSTEM_TIME`：选取 `timestamp-ms <= ts` 的最新 snapshot-log 项；精确 `VERSION`：按 snapshot-id 查找）。
  - `crates/ferrolap-sql`：`FerrolapDialect` 实现 `supports_table_versioning() -> true`，使 `sqlparser 0.62` 的 `maybe_parse_table_version` 产出 `TableVersion::{ForSystemTimeAsOf, TimestampAsOf, VersionAsOf, Function, Changes}`；会话侧将版本子句绑定到外部 Iceberg 表加载路径（`load_external_table` / provider 构造），**内部表**若尚未定义时间旅行语义则对带版本子句的内部表引用返回明确 `Unsupported`（本切片不发明内部表时间旅行）。
  - **语法子集（架构裁定）**：
    - 接受 `FOR SYSTEM_TIME AS OF <时间戳字面量>` 与 `VERSION AS OF <snapshot_id>`。
    - `TIMESTAMP AS OF` 作为 `FOR SYSTEM_TIME AS OF` 的别名接受，语义完全相同（同一时间戳选快照规则：`timestamp-ms <= ts` 的最新 snapshot-log 项）。
    - `AT(...)` / `BEFORE(...)` 函数形式与 `CHANGES` 显式返回 `Unsupported`。
    - 非字面量时间戳表达式仅在可常量折叠为字面量或字面量 cast 时求值；否则返回明确错误（不静默按 current snapshot 执行）。
  - `crates/ferrolap-session`：在 `execute_sql_inner` 规划路径消费版本子句，外部目录三段名解析时传入目标 snapshot，而不是无条件使用 `current_snapshot_id`。
- **非目标**：
  - 不实现 `CHANGES` / 增量读 API。
  - 不实现写时创建分支 / tag（`refs` 只读解析）。
  - 不引入新配置键。
  - **与 M9-2C 缓存的关系（按实际结构）**：`crates/ferrolap-query/src/iceberg/cache.rs` 中 `TableCacheKey` 由 catalog_name + catalog_id + warehouse + namespace + table 组成，对应条目 `TableLocationEntry` 缓存该表**当前**的 `metadata_location` 与 `metadata_bytes`（带 TTL 的当前 metadata 指针），与请求的快照无关；因此 AS OF 查询可以安全复用该条目，快照选择在 metadata 加载完成**之后**进行。不可变对象（`metadata.json`、Manifest List、Manifest）以 `ImmutableObjectKey`（catalog_name + 经沙箱校验的不可变 location）键控，不同快照读取各自不同的不可变对象，天然互不串味。
  - **缓存约束（架构裁定）**：M9-3B **不得**把依赖具体快照的已解析扫描计划缓存在仅含表键（`TableCacheKey`）的条目下；若新增任何依赖快照的缓存条目，其键必须包含 `snapshot_id`。
  - 不实现 HTTPS。

### 3.2 依赖其他子切片

- **不依赖** M9-3A（无 delete 的历史快照可先验收；含 delete 的历史快照在 3A 合入后自动受益，3A 未合入前对含 delete 的 AS OF 快照仍可返回既有 `Unsupported`）。
- **不依赖** M9-3C。

### 3.3 零新依赖

是。仅用现有 `sqlparser`、`serde_json`、会话与 iceberg 模块。

### 3.4 验收标准（M9-3B）

- `SELECT ... FROM <ext>.<ns>.<t> VERSION AS OF <snapshot_id>` 读到指定快照行集；`FOR SYSTEM_TIME AS OF <时间戳字面量>` 按 snapshot-log 规则选快照；结果与直接指向该 `manifest-list` 的基线一致。
- `TIMESTAMP AS OF <时间戳字面量>` 与同一时间戳的 `FOR SYSTEM_TIME AS OF` 结果逐行一致（别名，同一选快照规则）。
- `AT(...)` / `BEFORE(...)` 函数形式与 `CHANGES` 返回明确 `Unsupported`。
- 非字面量时间戳表达式：可常量折叠为字面量或字面量 cast 的（如字面量 cast、字面量常量表达式）按折叠后的时间戳处理；不可常量折叠的返回明确错误。
- 缺失 snapshot-id、时间早于任何 snapshot-log 项、或 metadata 缺 `timestamp-ms` / snapshot-log 导致无法定位时，返回明确错误（非空结果冒充）。
- 内部表带版本子句 → `Unsupported`（本切片约定）。
- 缓存不串味：先执行 current snapshot 查询填充 `TableCacheKey` 条目后，再对不同 `snapshot_id` / 时间戳执行 AS OF 查询，以及反向顺序（先 AS OF、后 current），各自结果只反映所请求的快照；不同快照的 Manifest List / Manifest 经 `ImmutableObjectKey` 分别命中各自 location。若实现新增了依赖快照的缓存条目，测试断言其键包含 `snapshot_id`；`DROP EXTERNAL CATALOG` 仍清空缓存。
- 零新依赖；既有 current-snapshot 查询零回归。

---

## 4. 子切片 M9-3C：非 identity 分区 transform 裁剪

### 4.1 模块边界与范围

- **主责模块**：`crates/ferrolap-query/src/iceberg/stats.rs`（及 `meta.rs` 中已有 `IcebergPartitionField.transform`）、相关 m9-2b 测试扩展。
- **范围**：在 M9-2B 两级裁剪框架上，为下列 transform 增加**保守正确**的分区谓词裁剪（解码失败或语义不确定 → 保留文件）：
  - `identity`：保持现状。
  - `truncate[W]`、`bucket[N]`：对 `=` / `IN`（字面量）在可计算时裁剪；范围谓词对 `bucket` 一律保守保留。
  - `year` / `month` / `day` / `hour`：对 `date` / `timestamp` / `timestamptz` 源列与字面量可换算时，按 Iceberg 分区值整数编码做区间相交判断。
- **非目标**：不实现自定义 transform；不改变 `Inexact` 下推语义；不引入新依赖或配置键。

### 4.2 依赖其他子切片

- **不依赖** M9-3A / M9-3B；可并行。

### 4.3 零新依赖

是。

### 4.4 验收标准（M9-3C）

- 对各支持的 transform 构造多分区表：可裁剪谓词下 `manifests_pruned` 或 `files_pruned` > 0，且结果与关闭裁剪全扫一致。
- `bucket` 上的范围谓词、无法解析的 `truncate[W]`、类型不匹配 → 不误裁。
- 零新依赖；M9-2B 既有 identity 用例零回归。

---

## 5. 子切片并行关系与未来待审批依赖表

### 5.1 并行开发与合入顺序

| 子切片 | 依赖 pin | 可否立即并行 | 主要改动模块 |
| --- | --- | --- | --- |
| **M9-3A**（delete file 读时合并） | 零新依赖 | **可立即开工** | `ferrolap-query/src/iceberg/{provider,manifest,avro_manifest,types}.rs` |
| **M9-3B**（时间旅行） | 零新依赖 | **可与 3A/3C 并行** | `iceberg/meta.rs`、`ferrolap-sql`、`ferrolap-session` |
| **M9-3C**（非 identity 分区裁剪） | 零新依赖 | **可与 3A/3B 并行** | `iceberg/stats.rs` |

建议优先级：**M9-3A → M9-3B → M9-3C**（3A 解锁真实表只读面最大）；三人时可三路并行，合并时注意 provider 规划签名冲突。

### 5.2 未来可选待审批依赖（本切片不需要，未批准）

M9-3A / M9-3B / M9-3C **全部无需改动 `Cargo.toml` / `Cargo.lock` / `deny.toml`**。以下仅记录后续若需 HTTPS/TLS 时须另行提交 Wei 审批的候选依赖（当前**未批准**，**不得**在本批任何子切片中实现 TLS 或写入 pin）：

| 候选依赖 | 用途 | 许可要求 | 当前状态 |
| --- | --- | --- | --- |
| `hyper-rustls` + `rustls`（及根证书 crate） | 为 `iceberg_rest` 与 S3 warehouse 提供 HTTPS/TLS 访问 | Apache-2.0 / MIT / ISC（须过 `cargo deny`） | **待审批**（本批继续仅支持 HTTP） |

---

## 6. 架构裁定与延后说明

1. **嵌套类型延后（不阻塞本批）**：`list` / `map` / `struct` 继续排除在本批之外，不排入任何 M9-3 子切片，继续返回 `Unsupported`；待产品优先级确定后再重新评估。
2. **时间旅行语法子集（已裁定）**：M9-3B 接受 `FOR SYSTEM_TIME AS OF <时间戳字面量>` 与 `VERSION AS OF <snapshot_id>`；`TIMESTAMP AS OF` 作为 `FOR SYSTEM_TIME AS OF` 的别名，语义完全相同；`AT(...)` / `BEFORE(...)` 函数形式与 `CHANGES` 显式返回 `Unsupported`；非字面量时间戳表达式仅在可常量折叠为字面量或字面量 cast 时求值，否则返回明确错误。已写入 §3.1 与 §3.4。
3. **Equality delete 与列投影（已裁定）**：是。当查询投影不含某个 `equality_ids` 列时，equality delete 合并必须在内部补读这些列，并在返回投影前丢弃它们。已写入 §2.4。
4. **内部表时间旅行（延后）**：本批不为内部表定义时间旅行语义，内部表带版本子句返回 `Unsupported`；与外部表语法的一致性留待后续里程碑对齐。
