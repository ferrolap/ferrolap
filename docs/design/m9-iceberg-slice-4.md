---
title: M9（Iceberg）只读查询第四切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-18
---

# M9（Iceberg）只读查询第四切片设计

> **状态**：草案，待评审
> **日期**：2026-12-18
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `ec3669ae6bb0182d56b97eb364fcdb8c96372572`（已合入 #212 M9-3C、#213 M9-3A、#214 M9-3B）
> **范围**：在第三切片落地后核对真实缺口，定义第四切片中可独立开发、独立评审、独立合入的子切片；对前三切片遗留 / 排除项给出是否纳入本批的裁定与依据。全部**立即开工**子切片零新外部依赖，不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`。
> **硬约束**：严格排除 Issue #110（多表 / 目录 2PC）；不新增配置键；外部目录与外部表继续只读。

---

## 1. 基线现状与第四切片目标

基于提交 `ec3669a` 已核对 `docs/design/m9-iceberg-slice-{1,2,3}.md`、`docs/design/data-ingestion.md` 与代码。第三切片验收范围内能力已合入：delete file 读时合并（M9-3A）、只读时间旅行（M9-3B）、非 identity 分区 transform 保守裁剪（M9-3C）。下列为**仍存在的真实缺口**（以符号、文件与本机实测为准）：

1. **Schema 演化未处理，按文件自身 schema 直出**：`IcebergTableProvider::scan`（`crates/ferrolap-query/src/iceberg/provider.rs`）经 `read_parquet_file` / `read_parquet_bytes` 读出 Parquet 批次后直接放入 `BatchPartition { schema: self.schema }`，`self.schema` 来自 `metadata.arrow_schema()`（当前 schema，`meta.rs`）。没有任何按 field id 的列对齐、补列或类型提升。在本机以临时探针（不进入提交）实测 `ec3669a`：
   - **列改名**：Parquet 列 `nm`（`PARQUET:field_id = 2`），当前 schema 中 id 2 名为 `name`。`SELECT *` 与 `SELECT name` 返回 `Internal`：`"result batch schema ... does not match the result schema ..."`；只查未改名列 `SELECT id` 正常。
   - **新增列**：旧文件不含 id 2。`SELECT *` 返回 `Internal`：`"Arrow error: Schema error: project index 1 out of bounds"`；`SELECT id` 正常。
   - **列顺序变化**：Parquet 中列序为 `name, id`。`SELECT *` 与 `SELECT id, name` 均返回上述 schema 不匹配 `Internal`。
   - **类型提升**（文件为 `int`，当前 schema 为 `long`）：`SELECT *` 返回 schema 不匹配 `Internal`；`SELECT id FROM ... WHERE id > 1` 触发执行任务 panic（`"task ... panicked with message \"primitive array\""`），对外表现为 `Internal` 的 `Join Error`。
   - 这些错误都不是明确的 `Unsupported`，且改名 / 增列场景下只查部分列可能“碰巧成功”，用户难以判断表是否可读。
   - `iceberg_schema_to_arrow`（`meta.rs`）已把 Iceberg field id 写入 Arrow 字段元数据 `PARQUET:field_id`，`parquet 59.3.3` 也暴露同名键 `PARQUET_FIELD_ID_META_KEY`，按 id 对齐所需信息已经具备。
   - `initial-default` / `write-default` **未解析**（`meta.rs` 的 `IcebergField` 只有 `id` / `name` / `required` / `field_type`）。
   - equality delete 按**当前列名**匹配：`validate_equality_delete_fields` 与 `equality_column_names`（`deletes.rs`）由 `equality_ids` 查当前 schema 的列名，再用 `batch.schema().index_of(name)` 在数据批次中定位。文件中列名与当前名不同（改名）时无法正确定位。
2. **时间旅行使用当前 schema**：`IcebergSnapshot.schema_id` 已解析（`meta.rs`），但 `load_external_table_local` / `load_external_table_s3`（`iceberg/mod.rs`）在 `select_snapshot` 之后仍以 `metadata`（当前 schema）构造 provider。`AS OF` 历史快照若其数据文件的 schema 与当前 schema 不同，会落入第 1 条同样的问题。
3. **外部表缺少目录浏览语句**：`SHOW EXTERNAL CATALOGS` 可用；但在本机实测：
   - `SHOW TABLES FROM ice.ns` → `InvalidArgument` `"expected a single database name"`（`show_tables_database` / `database_name`，`ferrolap-session/src/lib.rs`，只接受单段名）。
   - `USE ice.ns` 后 `SHOW TABLES` → `DatabaseNotFound` `"database 'ice:::ns' not found"`（`list_show_tables` 走 `engine.database`）。
   - `DESC ice.ns.t` / `DESCRIBE ice.ns.t` / `SHOW COLUMNS FROM ice.ns.t` / `SHOW CREATE TABLE ice.ns.t` → `InvalidArgument` `"expected a table name with at most one database qualifier"`（`ferrolap_sql::table_name`，`ferrolap-sql/src/ddl.rs`）。
   - `information_schema.tables` 只列内部库与 `information_schema` 自身视图（`information_schema::register` 只遍历 `store.list_databases()`），不含外部目录。
   - `IcebergRestClient` 已实现 `list_namespaces` 与 `list_tables`（`iceberg/rest.rs`），但会话层没有任何调用方。
4. **嵌套类型仍拒绝**：`iceberg_type_to_arrow` 对 `list` / `map` / `struct` 返回 `Unsupported`（`meta.rs`）。
5. **仅 Iceberg v2**：`parse_metadata_json` 在 `format_version != 2` 时返回 `Unsupported`（`meta.rs`）。
6. **HTTPS/TLS 仍拒绝**：`validate_iceberg_rest_uri` 与 `storage.endpoint` 校验（`ferrolap-catalog/src/external.rs`）拒绝 `https://`；`hyper-rustls` / `rustls` 仍未批准，且 `Cargo.lock` 中没有任何 `rustls*` crate。
7. **`iceberg_rest` 的 `credential` 只校验不消费**：`external.rs` 接受并校验 `credential`，但 `rest_client`（`iceberg/mod.rs`）只把 `token` 传给客户端；只给 `credential` 的目录会以无认证方式访问。
8. **只读约束保持**：`INSERT INTO <外部表>` 返回 `Unsupported`（`ferrolap-session/src/insert.rs`）。`INSERT INTO <内部主键表> SELECT ... FROM <外部表>` 本机实测可用，重复键返回 `AlreadyExists(UniqueKey)`，与内部 `INSERT` 语义一致。
9. **可观测性**：`IcebergTableProvider::last_prune_metrics` 与 `CacheStats`（`cache.rs`）只在测试中读取，没有对外暴露；本批不为此单独立项。
10. **数据文件整文件读入内存**：`read_parquet_file` / `read_parquet_bytes` 在规划期把整个文件读成批次向量，不做投影与行组裁剪下推。属性能项，不影响正确性，本批不立项。

第四切片目标：在**零新外部依赖**前提下，先修复 Schema 演化导致的 `Internal` 错误与 panic（正确性问题），再补齐外部表目录浏览（可用性问题）；其余项给出明确的延后依据。

### 1.1 对遗留 / 排除项的本批裁定

| 项 | 本批是否纳入 | 裁定依据 | 若不纳入则等待什么 |
| --- | --- | --- | --- |
| **Schema 演化（改名、增列、列序、类型提升、按 field id 对齐）** | **纳入**（`M9-4A`） | 第 1、2 条实测为正确性缺陷：返回 `Internal` 或 panic，而不是明确错误；`PARQUET:field_id` 已写入 Arrow schema。零新依赖。 | — |
| **外部表目录浏览**（`SHOW TABLES` / `DESC` / `SHOW COLUMNS` / `information_schema`） | **纳入**（`M9-4B`） | 第 3 条实测全部报错；REST 列举接口已存在。零新依赖。 | — |
| **嵌套类型** `list` / `map` / `struct` | **不纳入** | 第三切片 §6 已裁定“待产品优先级确定后再重新评估”，目前没有新的产品要求；嵌套类型会牵动投影、过滤与 equality delete 匹配。 | 产品明确优先级后单独立项；此前继续返回 `Unsupported`。 |
| **Iceberg v1 兼容** | **不纳入** | 沿用第三切片 §1.1 裁定：v1 Manifest / 序列号语义引入双路径，当前无代码或评审要求强制 v1。 | 产品明确需要兼容存量 v1 warehouse 后单独立项。 |
| **HTTPS/TLS** | **不纳入实现切片** | TLS 依赖仍未批准；任何声称零新依赖的切片不得实现 TLS。 | Wei 审批 TLS 依赖 pin 并过 `cargo deny` 后另开切片。 |
| **`credential` OAuth2 客户端凭证流** | **不纳入** | 需要令牌端点交互与令牌刷新，且生产 REST 目录通常同时要求 HTTPS；与 TLS 一并评估更稳妥。在此之前，只提供 `credential` 的目录改为明确报错，由 `M9-4B` 承担，见 §6 第 4 条裁定。 | TLS 与凭证方案确定后立项。 |
| **外部表写入、Iceberg 增量导入** | **不纳入** | 与 M9-1 §1.2 一致；增量导入按 P-12 不进阶段 0/1/2 必达范围。 | 后续里程碑。 |

---

## 2. 子切片 M9-4A：按 field id 的 Schema 演化读路径

- **负责角色**：查询引擎工程师（主责）；数据接入工程师补充 `INSERT INTO <内部表> SELECT ... FROM <外部表>` 在演化表上的回归。

### 2.1 模块边界与范围

- **主责模块**：`crates/ferrolap-query/src/iceberg/{provider,meta,deletes}.rs`，必要时 `iceberg/mod.rs`；新增测试模块。
- **范围**：
  1. **按 id 对齐**：读取每个数据文件的 Parquet Arrow schema，优先按 `PARQUET:field_id` 把文件列映射到读取所用 schema 的列；文件列没有 field id 时退回按列名匹配。按名回退只在当前 schema 的每一列都能在文件中按名找到时生效（文件多出的列丢弃）；文件没有 field id 且有任一当前列按名匹配不上时，无法区分改名与新增列，返回明确 `Unsupported`，错误信息包含表名、数据文件路径与匹配不上的列名，不猜测补 `NULL`，不返回 `Internal`，不 panic。**部分列带 field id（架构裁定）**：一个数据文件中只要有列带 `PARQUET:field_id`、又有列不带，即视为文件 schema 不完整，整份文件返回明确 `Unsupported`（错误信息含表名、文件路径与不带 id 的列名）；不按 id 对齐后把不带 id 的列当缺失补值，也不按列混合 id 与名字匹配。
  2. **读取所用 schema（架构裁定）**：当前快照查询与 `AS OF` 查询一律以**当前 schema**为输出 schema，按 field id 对齐；不切换到快照自身的 `schema_id`，保证同一张表无论是否带版本子句，输出列集合一致。
  3. **列改名**：输出列名取当前 schema 名称。
  4. **新增列**：文件中不存在的列按下列规则补值：该列有 `initial-default` 时使用默认值；否则补 `NULL`。`meta.rs` 需解析 `initial-default`。**补值只用 `initial-default`（架构裁定）**：`write-default` 只供写入方在未提供该列值时写入文件，读路径不使用；按格式规则，加列之后写入的文件不得省略已知列，因此读取时遇到缺列一律按“加列之前写入”处理，使用 `initial-default`。读路径不尝试判断文件写入时间与加列时间的先后。若文件缺失的列在当前 schema 中为 `required` 且无默认值，返回明确错误（元数据与文件不一致），不静默补 `NULL`。
  5. **删除列**：文件中存在、但当前 schema 已不含的 field id 直接丢弃。
  6. **列顺序**：输出批次列顺序与读取所用 schema 一致。
  7. **类型提升**：只接受 Iceberg 规范允许的提升：`int` → `long`、`float` → `double`、`decimal(P, S)` → `decimal(P', S)`（`P' > P`，scale 不变）。其他类型不一致返回明确 `Unsupported`，不得 panic。
  8. **equality delete 按 id 匹配**：`deletes.rs` 中 equality 键定位改为按 field id 找到数据批次中的列；delete 文件自身的列同样按 field id 对齐。**delete 文件与数据文件规则对称（架构裁定）**：delete 文件不带 field id 时，只按当前 schema 中该 field id 的当前名匹配；匹配不上（例如键列已改名）返回明确 `Unsupported`，不按该 field id 历史上用过的名字查找；部分列带 id 的 delete 文件同样返回 `Unsupported`。投影缺少 equality 键列时的内部补读（M9-3A 裁定）保持不变。
  9. **position delete**：`file_path` / `pos` 为保留字段，按其保留 field id（2147483546 / 2147483545）或既有名称定位，不因数据列演化受影响。
  10. **错误口径**：上述任何无法对齐的情况返回明确错误，不再出现 schema 不匹配的 `Internal` 或执行任务 panic。
- **非目标**：
  - 不支持嵌套类型内部的演化。
  - 不做 Iceberg v1。
  - 不实现投影 / 行组裁剪下推与流式读取（性能项，另议）。
  - 不改 `ferrolap-sql` DDL，不新增配置键，不改依赖 pin。

### 2.2 依赖其他子切片

- **不依赖** M9-4B，可并行。
- 依赖已合入的 M9-3A（delete 合并）与 M9-3B（快照选择）。

### 2.3 零新依赖

是。复用 `parquet = "=59.3.3"`、`arrow = "=59.3.3"` 的 schema 元数据与 `arrow` 计算内核做类型转换。

### 2.4 验收标准（M9-4A）

- 列改名：`SELECT *`、`SELECT <新名>`、`WHERE <新名> ...` 结果正确，输出列名为新名。
- 新增列：旧文件行在新列上为 `NULL`；有 `initial-default` 时为默认值；`required` 且无默认值时报明确错误。
- 列顺序变化：`SELECT *` 与显式列清单结果与按当前 schema 顺序一致。
- 类型提升：`int` → `long`、`float` → `double`、decimal 精度提升结果正确，过滤谓词不 panic；不允许的类型变化返回明确 `Unsupported`。
- 删除列：旧文件中的已删列不出现在结果中。
- 数据文件没有 field id：列名全部匹配时结果正确；有当前列按名匹配不上时返回明确 `Unsupported`（含表名、文件路径与列名），不返回 `Internal`，不 panic。
- 同一张表的多个数据文件分别处于不同演化阶段时，合并结果正确。
- 含 equality delete 且 equality 键列被改名的表，删除结果正确。
- 部分列带 field id 的数据文件或 delete 文件：返回明确 `Unsupported`（含表名、文件路径与列名）。
- 不带 field id 的 delete 文件、键列已改名：返回明确 `Unsupported`，不按历史列名匹配。
- 加列后缺该列的文件：补 `initial-default`（未设置时为 `NULL`），不使用 `write-default`。
- `VERSION AS OF` / `FOR SYSTEM_TIME AS OF` 指向数据文件 schema 与当前不同的历史快照时，输出列为当前 schema，按 field id 对齐。
- `INSERT INTO <内部表> SELECT ... FROM <演化后的外部表>` 结果与 `SELECT` 一致。
- 本地与 S3 warehouse 路径行为一致；既有 M9 测试零回归。
- `Cargo.toml` / `Cargo.lock` / `deny.toml` / `.github/` 零改动。

---

## 3. 子切片 M9-4B：外部表目录浏览

- **负责角色**：数据接入工程师（主责，外部目录 DDL 自 M9-1A 起由其参与）；查询引擎工程师评审名称解析。

### 3.1 模块边界与范围

- **主责模块**：`crates/ferrolap-session/src/{lib,show}.rs`、`crates/ferrolap-sql/src/ddl.rs`（仅放宽 `SHOW` / `DESC` 的限定名段数，不改其他语句）、`crates/ferrolap-query/src/iceberg/{mod,rest}.rs`（列举入口）、`crates/ferrolap-query/src/information_schema.rs`、`crates/ferrolap-catalog/src/external.rs`（仅 `iceberg_rest` 的 `credential` 校验，见第 6 条）。
- **范围**：
  1. `SHOW TABLES [{FROM | IN} <catalog>.<namespace>]`：在 `USE <catalog>.<namespace>` 之后的 `SHOW TABLES` 同样列出该外部命名空间下的表。
  2. `DESC` / `DESCRIBE` / `SHOW [FULL] COLUMNS {FROM | IN}` 接受三段名 `<catalog>.<namespace>.<table>`，或在 `USE <catalog>.<namespace>` 后接受一段 / 两段名；列信息来自当前 schema，类型显示与内部表 `SHOW COLUMNS` 的类型文本规则一致。
  3. **列举来源**：
     - `iceberg_rest`：调用已有 `list_namespaces` / `list_tables`。
     - `iceberg_filesystem`：本地 warehouse 下列出 `<warehouse>/<namespace>/` 下含 `metadata/` 目录的子目录作为表；S3 warehouse 下用已有 `IcebergObjectReader::list_prefix`。列举结果同样受 warehouse 沙箱约束。
     - 多级命名空间（REST 返回多段 namespace）在 `SHOW TABLES` 中不展开，返回明确 `Unsupported`；不静默漏列。
  4. `information_schema.tables` / `information_schema.columns` 追加外部表行：`TABLE_SCHEMA` 取 `<catalog>.<namespace>`，`TABLE_TYPE` 为 `BASE TABLE`。外部目录列举失败时该目录的行缺席并产生警告，不影响内部表结果（架构裁定：`information_schema` 查询不应因单个外部目录不可达而整体失败）。
  5. `SHOW CREATE TABLE` 指向外部表返回明确 `Unsupported`（外部表没有 Ferrolap 建表语句）。
  6. **`credential` 不再静默匿名访问**：`CREATE EXTERNAL CATALOG` 对 `iceberg_rest` 只提供 `credential`、未提供 `token` 时返回明确 `Unsupported`（说明 OAuth2 客户端凭证流尚未支持）；同时提供 `token` 与 `credential` 时保持 `main` 现有行为，继续以 `InvalidArgument` 拒绝（`validate_token_credential`，`crates/ferrolap-catalog/src/external.rs`；与第二切片的裁定一致），本切片不放宽。已持久化的只含 `credential` 的目录在首次访问时返回同一错误，不做匿名请求。
- **非目标**：
  - 不新增任何写操作。
  - 不缓存列举结果（每次实时列举；如需缓存另议）。
  - 不新增配置键，不改依赖 pin。

### 3.2 依赖其他子切片

- **不依赖** M9-4A。两者若同时修改 `iceberg/mod.rs`，合入时需注意同一文件的并行修改。
- **与 S1-E6 的关系**：S1-E6 在评审中，改动 `ferrolap-session/src/lib.rs` 的 `Statement::Query` 分支；本切片改动 `SHOW` / `DESC` 分支。两者分支不同，冲突面小，但同文件合入时需按先后顺序解决文本冲突。

### 3.3 零新依赖

是。

### 3.4 验收标准（M9-4B）

- 本地 filesystem、S3 filesystem、REST 三类外部目录上，`SHOW TABLES FROM <catalog>.<namespace>` 与 `USE` 后的 `SHOW TABLES` 列出全部表，且不列出非表目录。
- `DESC <catalog>.<namespace>.<table>` 与 `SHOW COLUMNS` 输出列名、类型、可空性与 `SELECT *` 的结果 schema 一致。M9-4A 合入前，本条只对未发生 schema 演化的表验收，M9-4B 可独立合入；M9-4A 合入后补充演化后的表显示当前 schema 的验收。
- `information_schema.tables` / `columns` 含外部表行；外部目录不可达时内部表结果不受影响。
- 不存在的外部目录 / 命名空间 / 表返回与现有错误类别一致的错误。
- 列举路径不能越出 warehouse 沙箱。
- 同时提供 `token` 与 `credential` 的 `iceberg_rest` 目录：建目录仍返回 `InvalidArgument`，行为与 `main` 一致。
- 只提供 `credential` 的 `iceberg_rest` 目录：建目录返回 `Unsupported`；已持久化目录首次访问返回同一错误，且抓包 / mock 服务端确认未发出匿名请求。
- 内部库的 `SHOW TABLES` / `DESC` 行为零回归；MySQL 线协议端到端回归覆盖上述语句。
- 零新依赖。

---

## 4. 子切片并行关系与未来待审批依赖表

### 4.1 并行开发与合入顺序

| 子切片 | 负责角色 | 依赖 pin | 可否立即并行 | 主要改动模块 |
| --- | --- | --- | --- | --- |
| **M9-4A**（Schema 演化读路径） | 查询引擎工程师 | 零新依赖 | **可立即开工** | `ferrolap-query/src/iceberg/{provider,meta,deletes}.rs` |
| **M9-4B**（外部表目录浏览） | 数据接入工程师 | 零新依赖 | **可与 4A 并行** | `ferrolap-session/src/{lib,show}.rs`、`ferrolap-sql/src/ddl.rs`、`iceberg/{mod,rest}.rs`、`information_schema.rs` |

建议优先级：**M9-4A → M9-4B**（4A 是正确性缺陷）。当前空闲的数据接入工程师可立即承担 M9-4B。

### 4.2 未来可选待审批依赖（本切片不需要，未批准）

| 候选依赖 | 建议 pin | 许可证 | 用途 | 当前状态 |
| --- | --- | --- | --- | --- |
| `hyper-rustls` + `rustls`（及根证书 crate） | 待审批时按与 `hyper = "=1.12.0"` 兼容的版本确定；当前 `Cargo.lock` 无 `rustls*` crate | Apache-2.0 / MIT / ISC（须过 `cargo deny`） | 为 `iceberg_rest` 与 S3 warehouse 提供 HTTPS/TLS | **待审批**（本批继续仅支持 HTTP） |

---

## 5. 明确延后（现在不开工）

- 嵌套类型、Iceberg v1、HTTPS/TLS、`credential` OAuth2、外部表写入、增量导入：见 §1.1。
- 数据文件流式读取与投影 / 行组下推、裁剪与缓存指标对外暴露：性能与可观测性项，待正确性与可用性问题收敛后再评估。

## 6. 架构裁定

1. **读取 schema（已裁定）**：`AS OF` 查询也输出当前 schema，按 field id 对齐。
2. **新增列默认值（已裁定）**：优先 `initial-default`，否则 `NULL`；`required` 且无默认值的缺失列报错。读路径不使用 `write-default`。
3. **`information_schema` 外部目录失败（已裁定）**：单目录失败降级为警告，不影响整体结果。
4. **`credential` 单独使用（已裁定）**：在 TLS / OAuth2 立项前，只提供 `credential` 的 `iceberg_rest` 目录一律明确报错，不允许静默匿名访问；由 M9-4B 实现，见 §3.1 第 6 条。
5. **部分列带 field id（已裁定）**：数据文件或 delete 文件中 id 不完整时，整份文件返回 `Unsupported`，不混合匹配。
6. **delete 文件名称匹配（已裁定）**：与数据文件对称，不带 id 时只按当前名匹配，不使用历史列名。
