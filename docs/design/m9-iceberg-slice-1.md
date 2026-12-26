---
title: M9（Iceberg）只读查询第一刀设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-26
---

# M9（Iceberg）只读查询第一刀设计

> **状态**：草案，待评审
> **日期**：2026-12-17
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `5e96246f94a51bb4847b9e020015c8c673b77801`
> **范围**：定义 M9 外部表 / Iceberg 只读查询的第一刀范围、模块边界、核心接口、待批依赖 pin 清单，以及在不改依赖 pin 前提下可立即开工的脚手架与接口切片。

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | M9-1A Iceberg 外部目录与只读扫描 | 已完成：#197（`ff5a770`） |
> | M9-1B Iceberg v2 Avro Manifest 读取与异步 REST 只读扫描 | 已完成：#199（`555e17f`），引入 `apache-avro =0.23.0`；未直接依赖 `iceberg` crate |

---

## 1. 目标与第一刀范围

M9 第一刀只在现有存储与查询引擎之上打通 **Iceberg v2 只读查询闭环**，为后续增量能力与多外部目录留出稳定边界。

### 1.1 第一刀纳入范围

- **外部目录管理 DDL**：
  - `CREATE EXTERNAL CATALOG [IF NOT EXISTS] <catalog_name> PROPERTIES (...)`
  - `DROP EXTERNAL CATALOG [IF EXISTS] <catalog_name>`
  - `SHOW EXTERNAL CATALOGS`
  - 支持两类目录类型：`iceberg_filesystem`（基于本地路径或对象存储前缀读取 `metadata.json`）与 `iceberg_rest`（基于 HTTP REST Catalog 获取表元数据位置）。
- **只读查询与三段式名称解析**：
  - 支持 `SELECT ... FROM <external_catalog>.<namespace>.<table>`（以及 `USE <external_catalog>.<namespace>` 后的两段/单段引用）。
  - 支持 `INSERT INTO <内部表> SELECT ... FROM <external_catalog>.<namespace>.<table>`，直接复用现有 `INSERT` 写入路径。
- **Iceberg v2 只读数据路径**：
  - 读取当前快照（current snapshot）的 `metadata.json` → Manifest List → Manifest → Parquet 数据文件列表。
  - 列投影（projection）与基于 Manifest 统计信息的分区/文件级裁剪。
  - 只支持数据文件格式为 Parquet 且不含 delete file（position delete / equality delete）的快照；遇到 delete file 或 v1/不支持的数据格式时明确返回 `Unsupported`（1235 / 42000），不静默返回错误结果。

### 1.2 第一刀明确排除

- 任何向外部目录或 Iceberg 表的写入（`INSERT INTO <外部表>`、`UPDATE`、`DELETE`、`CREATE/ALTER/DROP TABLE` 指向外部目录），一律返回 `Unsupported`。
- Iceberg delete file（position delete / equality delete）的读时合并、时间旅行语法（`FOR SYSTEM_TIME AS OF` / `FOR VERSION AS OF`）、Schema 演化中的列改名与类型提升之外的复杂嵌套类型、增量导入。
- 修改现有内部表格式（`ferrolap-storage-columnar`）或改动现有 `arrow = "=59.3.3"` / `parquet = "=59.3.3"` / `datafusion = "=55.3.0"` 主版本。

---

## 2. 依赖现状与技术路线裁定

在基线 `5e96246f94a51bb4847b9e020015c8c673b77801` 上已核实以下事实：

- Workspace 核心锁定版本：`datafusion = "=55.3.0"`、`arrow = "=59.3.3"`、`parquet = "=59.3.3"`、`object_store = "=0.13.2"`、`rust-version = "1.94"`。
- `deny.toml` 明确禁止 `arrow*`、`parquet`、`object_store` 出现多版本。
- 上游 `iceberg = "0.11.0"`（Apache-2.0）硬依赖 `arrow-* ^58.4`、`parquet ^58.4` 且 MSRV 为 `1.95`；`iceberg-datafusion = "0.11.0"`（Apache-2.0）硬依赖 `datafusion ^54`、`parquet ^58.4`；`iceberg-catalog-rest = "0.11.0"` 传递依赖 `iceberg 0.11.0`。

**架构结论**：当前基线下**不能直接启用** `iceberg` / `iceberg-catalog-rest` / `iceberg-datafusion` 0.11.0（会直接触发 `arrow` 58 vs 59、`datafusion` 54 vs 55、`deny.toml` 多版本禁止以及 MSRV 1.94 vs 1.95 冲突）。

因此 M9 第一刀采用**轻量自研 Iceberg v2 只读元信息层 + 复用 Ferrolap 现有存储后端与 Parquet 扫描执行器**：

1. `metadata.json` 解析复用已有 `serde_json`（零新依赖）。
2. Manifest List / Manifest（Avro 格式）解析通过独立的 `IcebergManifestReader` trait 隔离，待批准引入 `apache-avro` 后落地（无 `arrow`/`parquet`/`datafusion` 传递冲突）。
3. REST Catalog HTTP 客户端复用锁文件中已有的 `hyper 1.12.0` / `hyper-util 0.1.21` / `http-body-util 0.1.5`（HTTP 协议，对齐现有 S3 客户端模式；HTTPS/TLS 另行立项审批）。
4. Parquet 数据文件读取直接复用 `ferrolap-storage-api::StorageBackend`（`Local` / `S3`）与 `ferrolap-query` 现有基于 DataFusion 55.3.0 / Arrow 59.3.3 的 Parquet 扫描执行器，避免引入第二套 Arrow/Parquet 版本。

---

## 3. 模块边界与核心接口

```text
ferrolap-sql           解析 CREATE/DROP/SHOW EXTERNAL CATALOG 与三段式表名，拦截外部表写/DDL
      │
      ▼
ferrolap-catalog       ExternalCatalogMeta 持久化（键前缀 c/ecat/、c/ecatn/），不改动内部表键空间
      │
      ▼
ferrolap-query         ExternalCatalogProvider → IcebergSchemaProvider → IcebergTableProvider
  ├─ iceberg/meta      metadata.json 解析、Schema → Arrow Schema 映射、快照定位（零新依赖）
  ├─ iceberg/manifest  IcebergManifestReader trait（第一刀脚手架提供测试替身，待批 apache-avro 落地真读）
  ├─ iceberg/rest      REST Catalog HTTP 适配器（复用 hyper，仅只读 list/load）
  └─ scan_exec         复用 StorageBackend + 现有 DataFusion 55.3.0 / Arrow 59.3.3 Parquet 扫描
```

### 3.1 `ferrolap-catalog` 边界

- 新增 `ExternalCatalogId`（`ferrolap-common` 分配或复用 `id/ecat` 序列）与 `ExternalCatalogMeta`：
  - `id`、`name`（大小写匹配沿用既有标识符规则，禁止与内置目录 `ferrolap`、`information_schema` 冲突）
  - `kind: ExternalCatalogKind`（`IcebergFilesystem` | `IcebergRest`）
  - `properties: BTreeMap<String, String>`（如 `warehouse` / `uri` / `storage.backend` / `storage.endpoint` / `storage.bucket`，凭据类字段不得明文打印到日志或 `SHOW` 输出）
  - `created_ms: u64`
- 键空间（仅新增，不改已有 `c/db*`、`c/tb*`、`t/head/*`）：
  - `c/ecat/{id}` → `ExternalCatalogMeta`
  - `c/ecatn/{name}` → `ExternalCatalogId`
- `CatalogStore` 增加 `create_external_catalog`、`drop_external_catalog`、`get_external_catalog`、`list_external_catalogs`。内部表 `KeysType` 枚举保持不动，不把外部表塞进内部 `TableMeta`。

### 3.2 `ferrolap-sql` 边界

- 放开 `CREATE EXTERNAL CATALOG`、`DROP EXTERNAL CATALOG`、`SHOW EXTERNAL CATALOGS` 的 AST 解析与属性键白名单校验，移除原 `optional M9` 的一刀切 Unsupported 拦截。
- `INSERT INTO`、`UPDATE`、`DELETE`、`CREATE/ALTER/DROP TABLE` 若解析出目标目录为外部目录，明确返回 `Unsupported`（1235 / 42000）。

### 3.3 `ferrolap-query` 与 `ferrolap-storage-api` 边界

- `ferrolap-storage-api` 不新增 Iceberg 概念；外部表只读直接消费 `StorageBackend` 的对象读与前缀列举能力（如需要按外部目录独立构造 `StorageBackend`，复用现有后端工厂）。
- `ferrolap-query` 新增内部模块 `external`（或按需拆为新 crate `ferrolap-external`，不侵入 `ferrolap-storage-columnar`）：
  - `IcebergManifestReader` trait：
    - `read_manifest_list(&self, bytes: &[u8]) -> Result<Vec<ManifestFileEntry>>`
    - `read_manifest(&self, bytes: &[u8]) -> Result<Vec<DataFileEntry>>`
  - `IcebergTableProvider`：实现 DataFusion `TableProvider`，`table_type()` 返回 `TableType::Base`，`supports_filters_pushdown` 支持基础分区/边界统计裁剪，`scan()` 产出现有 Parquet 执行计划，不修改 `MemoryCatalogProvider("ferrolap")` 对内部表的语义。
- `ferrolap-session` 在构建查询 `SessionContext` 时按 `CatalogStore::list_external_catalogs()` 挂载外部 `CatalogProvider`，并在只读查询与 `INSERT ... SELECT` 路径共享该上下文。

---

## 4. 待 Wei 批准的依赖 pin 清单（Apache-2.0 兼容）

依赖与 `Cargo.toml` / `Cargo.lock` 改动须经 Wei 批准。下表仅列出 M9 第一刀真正需要的候选依赖，全部通过 Apache-2.0 许可证与多版本兼容性核查：

| 候选 crate | 建议 pin 版本 | 许可证 | MSRV | 用途 | 冲突评估 |
| --- | --- | --- | --- | --- | --- |
| `apache-avro` | `=0.23.0` | Apache-2.0 | 1.89 | 读取 Iceberg v2 Avro 格式 Manifest List 与 Manifest 文件 | 无 `arrow` / `parquet` / `datafusion` / `object_store` 依赖，符合 `deny.toml` 与 Rust 1.94 |

说明：
- **不申请启用** workspace 中预留的 `iceberg = "=0.11.0"` 与 `iceberg-datafusion = "=0.11.0"`，也不新增 `iceberg-catalog-rest = "=0.11.0"`：三者当前锁定 `arrow ^58.4`、`parquet ^58.4`、`datafusion ^54` 及 MSRV `1.95`，与当前基线硬冲突。仅当未来上游版本对齐 `arrow 59.x` + `datafusion 55.x` 且工具链升级获批时，再评估是否替换自研只读元信息层。
- REST Catalog HTTP 通信复用现有锁文件中的 `hyper 1.12.0` / `hyper-util 0.1.21` / `http-body-util 0.1.5`，无需新增 `reqwest`。若后续需要 HTTPS/TLS，再单独提交 TLS 依赖审批。

---

## 5. 可立即开工的切片与验收口径（不改 pin 先行）

在等待 `apache-avro` 审批期间，开发工程师可立即并行启动以下两段：

### 5.1 切片 M9-1A（零新依赖，可立即开工）

- **归属**：数据接入工程师 + 查询引擎工程师协作（或由数据接入工程师主责，查询引擎工程师评审 `TableProvider` 挂载点）。
- **交付内容**：
  1. `ferrolap-sql`：外部目录 DDL 解析与外部写/DDL 拒绝单测。
  2. `ferrolap-catalog`：`ExternalCatalogMeta` 与 `c/ecat/`、`c/ecatn/` 持久化及单机重启恢复单测。
  3. `ferrolap-query`：`metadata.json` 解析、Iceberg Schema → Arrow Schema 映射、`IcebergManifestReader` trait、静态 JSON/内存 Manifest 测试替身、`IcebergTableProvider` 挂载到现有 Parquet 扫描路径、REST Catalog HTTP 客户端骨架。
- **验收口径**：
  - `CREATE/SHOW/DROP EXTERNAL CATALOG` 端到端通过，重启 `ferrolapd` 后外部目录保留。
  - 使用本地 Parquet 数据文件 + `metadata.json` + 内存 Manifest 测试替身，跑通 `SELECT`（含列裁剪、过滤、聚合）与 `INSERT INTO <内部表> SELECT ... FROM <外部表>`。
  - 针对外部表的 `INSERT INTO` / `UPDATE` / `DELETE` / `DROP TABLE` 全部返回 `Unsupported`（1235 / 42000）。
  - 遇到含 delete file 的快照返回 `Unsupported`，不返回错误行。
  - `Cargo.lock` 零新增依赖，`cargo deny check` 通过。

### 5.2 切片 M9-1B（`apache-avro = "=0.23.0"` 获批后接续）

- **交付内容**：实现基于 `apache-avro` 的 `AvroManifestReader` 并接入 `IcebergTableProvider`，补齐本地文件系统与 S3（MinIO）上真实 Iceberg v2 表（真实 Avro Manifest List / Manifest + Parquet）的只读集成测试，以及 REST Catalog HTTP 只读集成测试。
- **验收口径**：真实 Iceberg v2 样本表（无 delete file）的 `SELECT` 与 `INSERT ... SELECT` 结果与逐行校验一致；含 delete file 的表明确拒绝；`cargo deny check` 与现有全部测试零回归。

---

## 6. 已知风险

- 现有 M9 测试使用的 Iceberg 表，其 `metadata.json`、manifest list 与 manifest 都由仓库内的测试辅助代码生成（例如 `crates/ferrolap-query/src/iceberg/avro_manifest.rs` 中的 `write_manifest_list_avro` / `write_manifest_avro`，以及各测试文件中的 `write_*table*` 辅助函数）；`crates/ferrolap-testkit/tests/fixtures/` 下的 Iceberg 夹具只有 Parquet 数据文件（`m9_iceberg/` 2 个、`m9_2bc/` 15 个，共 17 个），均由本仓库使用的 parquet-rs 写出。目前还没有用其他工具写出的真实 Iceberg 表做过互通验证。
- pyiceberg 互通测试（TC-M9-CAT-001）已实现并合入 `main`（状态：「main 上已合入，尚未发布」，#283；decimal identity 分区值解码与裁剪修复 #293），相关夹具与脚本见 `crates/ferrolap-testkit/tests/m9_iceberg_interop_e2e.rs` 与 `scripts/iceberg-interop/`。仍开放的 Iceberg 已知问题见 #281、#282、#285。

## 7. 后续计划

- 等上游 `iceberg` / `iceberg-datafusion` 发布支持 arrow/parquet 59、DataFusion 55，且 MSRV 不高于本项目当前 MSRV（`Cargo.toml` 中 `rust-version = "1.94"`）的版本后，评估把自研只读路径换成官方库。
- 换库条件：以下全部满足才换。
  - 通过 cargo-deny 的多版本检查；
  - 现有 M9 测试全部通过；
  - pyiceberg 互通测试全部通过；
  - 功能不倒退。
- 根 `Cargo.toml` 的 `[workspace.dependencies]` 中预留的 `iceberg = { version = "=0.11.0" }` 与 `iceberg-datafusion = { version = "=0.11.0" }` 两行，就是为这一步评估保留的，目前没有任何成员 crate 引用。
