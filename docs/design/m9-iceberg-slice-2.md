---
title: M9（Iceberg）只读查询第二切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: M9
last_updated: 2026-12-26
---

# M9（Iceberg）只读查询第二切片设计

> **状态**：草案，待评审
> **日期**：2026-12-17
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `24e8dfa8bbef882724f0020ef4fa9695b1957f4d`（已合入 #197 M9-1A 与 #199 M9-1B）
> **范围**：在 M9-1A / M9-1B 已打通本地 Iceberg v2 Avro Manifest 读取与只读扫描的基础上，定义第二切片的对象存储（S3/MinIO）warehouse 接入、分区裁剪与统计信息谓词下推，以及 `iceberg_rest` 远程目录加固。全部核心子切片**零新外部依赖**，不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`。

> **实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | M9-2A Iceberg S3/MinIO warehouse | 已完成：#202（`0c02443`），端到端回归见 #206 |
> | M9-2B Iceberg 分区裁剪与统计谓词下推 | 已完成：#207（`d86afc5`） |
> | M9-2C `iceberg_rest` 远程目录加固与元数据缓存 | 已完成：#208（`bfc6684`） |

---

## 1. 基线现状与第二切片目标

基于提交 `24e8dfa8bbef882724f0020ef4fa9695b1957f4d` 已核实以下事实与缺口：

1. **只读路径仅支持本地文件**：`crates/ferrolap-query/src/iceberg/` 中的 `WarehouseSandbox` 仅接受本地路径与 `file://`，`s3://` 返回 `Unsupported`；`load_external_table` 使用 `std::fs::read`，`IcebergTableProvider::scan` 使用本地 `File::open`，尚未复用 `ferrolap-storage-api::s3::S3Store`。`ExternalCatalogMeta` 白名单已预留 `storage.backend`、`storage.endpoint`、`storage.bucket`、`storage.access_key`、`storage.secret_key`，但 `ferrolap-sql` 建目录与读路径均未消费。
2. **裁剪能力尚未接通**：`avro_manifest.rs` 已解析 `partition`、`lower_bounds`、`upper_bounds` 以及 Manifest List 的 `PartitionFieldSummary`，但尚未解析 `null_value_counts` 与 `value_counts`；`meta.rs` 未解析 `partition-specs`；`IcebergTableProvider::scan` 忽略传入的 `filters`，所有 Parquet 数据文件全量扫描。
3. **`iceberg_rest` 远程目录需加固**：建目录层仅校验 `uri` 非空，未校验 URI 格式、`warehouse` 合法性与 `storage.*` 组合；`load_external_table` 在读取本地路径时已要求 `iceberg_rest` 提供显式非空的 `warehouse`，并在读取服务端返回的 `metadata-location` 之前先构造 `WarehouseSandbox`，沙箱根不从 `metadata-location` 推导，因此**本地路径的 `metadata-location` 沙箱已在 M9-1B 补齐**。当前缺口为：(a) S3/MinIO 远程场景——`WarehouseSandbox` 不接受 `s3://`，远程 warehouse 下的 `metadata-location` 尚无同 bucket/同前缀沙箱约束；(b) 建目录层静态校验——`CREATE EXTERNAL CATALOG` 对 `iceberg_rest` 仅校验 `uri` 存在，未要求 `warehouse`，也未静态校验 `warehouse` 合法性与 `storage.*` 组合。此外 `load_external_table` 仍假设固定 `v1.metadata.json`，每次请求新建客户端，未发送 `token` 认证头，也无元数据缓存。

第二切片的目标是在**零新外部依赖**的前提下（复用现有 `ferrolap-storage-api` 的 `S3Store`、`apache-avro 0.23.0` 与 `hyper 1.12.0`），补齐上述三块能力，并拆为 3 个可独立开发、独立评审、独立合入的子切片（`M9-2A`、`M9-2B`、`M9-2C`）。

### 1.1 本切片明确排除

- 任何对外部目录或 Iceberg 表的写操作与 DDL 变更（保持返回 `Unsupported`，1235 / 42000）。
- Iceberg delete file（position delete / equality delete）的读时合并（遇到仍明确返回 `Unsupported`）。
- 时间旅行语法、Iceberg v1 兼容、HTTPS/TLS 外部依赖引入（TLS 另见第 5 节待审批表）。

---

## 2. 子切片 M9-2A：对象存储（S3/MinIO）warehouse 后端接入

### 2.1 模块边界与接口设计

不新增外部 crate，直接复用 `ferrolap-storage-api/src/s3/` 的 `S3Store` 与 `S3Settings`：

- **只读对象访问抽象（`crates/ferrolap-query/src/iceberg/store.rs`）**：
  - 定义 `IcebergObjectReader`（内部枚举或 trait），统一封装 `Local(WarehouseSandbox)` 与 `S3(S3WarehouseSandbox)`。
  - 提供三个只读原语：`read_bytes(location) -> Result<Bytes>`、`list_prefix(prefix) -> Result<Vec<String>>`、`resolve_in_sandbox(location) -> Result<ResolvedLocation>`。
- **S3 沙箱约束（`S3WarehouseSandbox`）**：
  - 构造时解析 `warehouse`：**仅接受 `s3://<bucket>/<prefix>` scheme**（拒绝 `http://`、`https://`、`file://`、无 scheme 的本地路径与相对路径）；若 `warehouse` 仅给出 bucket + 相对前缀，须与 `storage.bucket` 组合为 `s3://` 位置后再按同一规则校验。校验 bucket 与 `storage.bucket`（若同时提供）一致。
  - 对象键不做文件系统归一化：不调用 `std::fs::canonicalize`，也不套用本地 OS 路径归一化；只按原始字符串逐段做静态校验，任何需要“归一化后才落入前缀”的位置一律拒绝。
  - 所有表元数据、Manifest List、Manifest 与 Parquet 数据文件位置经 `resolve_in_sandbox` 校验：只接受 `s3://` 位置；拒绝 `..`、`.`、空段、键路径中的重复斜杠（`//`）、百分号编码的路径穿越（大小写不敏感，如 `%2e%2e`、`%2E%2E`、`%2e.`）以及百分号编码的斜杠（`%2f`）与反斜杠（`%5c`），拒绝反斜杠、NUL；拒绝跨 bucket 或逃逸出 `warehouse` 前缀的位置。
  - 前缀匹配**按路径段比较**：将 `warehouse` 前缀与目标键拆分为路径段后逐段比对，仅当目标键的前若干段与 `warehouse` 前缀各段完全相等时才视为在沙箱内，避免 `wh` 与 `wh2` 这类字符串前缀碰撞。防止恶意元数据引导越权读取。
- **远程 Parquet 读取接入（`provider.rs`）**：
  - 当目录为 `Local` 时继续走现有本地路径；当目录为 `S3` 时，经 `IcebergObjectReader::read_bytes` 获取 Parquet 数据（或复用 `S3Store` 范围读接口）并交由现有 `parquet 59.3.3` / `arrow 59.3.3` / `datafusion 55.3.0` 产出 `RecordBatch`，不引入 `object_store` 的 aws 特性或新依赖。
- **属性消费与脱敏**：
  - `storage.backend` 允许 `local`（默认）或 `s3`。
  - 当 `storage.backend = s3` 或 `warehouse` 为 `s3://...` 时，按 `storage.endpoint`、`storage.bucket`、`storage.access_key`、`storage.secret_key` 构造 `S3Settings`。沿用 `catalog/src/external.rs` 的 `is_sensitive_property`，凭据字段绝不出现在错误消息、日志或 `SHOW EXTERNAL CATALOGS` 中。

### 2.2 验收标准（M9-2A）

- 使用本地模拟或 MinIO（HTTP S3 兼容端点）上的真实 Iceberg v2 表（`metadata.json` + Avro Manifest List / Manifest + Parquet），端到端跑通 `CREATE EXTERNAL CATALOG`、`SELECT`（含列裁剪、过滤、聚合）与 `INSERT INTO <内部表> SELECT ... FROM <外部表>`。
- 跨 bucket、跨前缀、`..` 路径穿越、以及本地与 S3 scheme 混用越界访问均被拒绝并返回明确错误。
- `storage.secret_key` / `storage.access_key` 不泄露到日志、报错与 `SHOW` 输出。
- 零新依赖，现有本地 Iceberg 测试零回归。

---

## 3. 子切片 M9-2B：分区裁剪与统计信息谓词下推

### 3.1 元数据与 Manifest 解析补齐

- **`iceberg/meta.rs`**：
  - 解析 `partition-specs`（`spec-id`、字段列表 `source-id` / `field-id` / `name` / `transform`）与 `default-spec-id`。
  - 建立 `field-id` → Iceberg 类型 / Arrow 列名的稳定映射，支撑后续解码单值二进制边界。
- **`iceberg/types.rs` 与 `iceberg/avro_manifest.rs`**：
  - 在 `DataFileEntry` 中补齐 `value_counts: BTreeMap<i32, i64>` 与 `null_value_counts: BTreeMap<i32, i64>`，从 Avro Manifest 正式读取（与现有测试写入 schema 对齐）。
  - **保留 bounds 原始字节**：当前 `avro_manifest.rs` 的 `parse_bound_map` 经 `bytes_to_display` 把 `lower_bounds` / `upper_bounds` 转成展示字符串，`DataFileEntry` 中二者类型为 `BTreeMap<i32, String>`。M9-2B 将其改为 `BTreeMap<i32, Vec<u8>>`，`avro_manifest.rs` 直接保留 Avro `bytes` 的原始 `Vec<u8>`，不再经展示字符串回转；单值二进制解码器直接消费原始字节。`json_manifest.rs` 当前以 `Default::default()` 置空这两个字段，同步改为同一类型。
  - 实现 Iceberg v2 规范单值二进制解码器（`iceberg/stats.rs`），支持 `boolean`、`int`、`long`、`float`、`double`、`date`、`timestamp`、`timestamptz`、`string`、`decimal(P, S)`；无法识别或超范围类型解码失败时按“无统计”保守处理，绝不误裁。

### 3.2 两级裁剪规则（保守正确优先）

在 `IcebergTableProvider::scan` 中消费 `filters`（`supports_filters_pushdown` 保持返回 `Inexact`，由 DataFusion 上层算子执行精确过滤兜底）：

1. **Manifest List 级裁剪**：
   - 将合取条件（`AND` 拆分）匹配到当前 `partition_spec_id` 下 `transform == "identity"` 的分区列。
   - 结合 `PartitionFieldSummary` 的 `contains_null`、`lower_bound`、`upper_bound` 判断 Manifest 是否可能命中：
     - `col IS NULL`：当 `contains_null == false` 时跳过该 Manifest。
     - `col IS NOT NULL`：当 `lower_bound` 与 `upper_bound` 均为空且 `contains_null == true` 时保守保留（仅在明确全 NULL 时裁剪）。
     - `=`、`<`、`<=`、`>`、`>=`、`BETWEEN`、`IN (<literals>)`：按解码后的上下界区间相交判断，不相交则跳过。
   - 非 `identity` transform（如 `bucket`、`truncate`、`year`/`month`/`day`/`hour`）在第二切片保守不裁剪，留待后续扩展。
2. **DataFile 级裁剪（分区值 + 列统计）**：
   - **分区值裁剪**：对 `identity` 分区列直接比对 `DataFileEntry.partition` 的精确值。
   - **统计信息裁剪**：对普通列按 `field-id` 查 `lower_bounds` / `upper_bounds`（原始 `Vec<u8>`，按列类型做单值二进制解码）/ `null_value_counts` / `value_counts`：
     - `IS NULL`：`null_value_counts.get(id) == Some(&0)` 时裁剪。
     - `IS NOT NULL`：存在 `value_counts == null_value_counts`（全 NULL 文件）时裁剪。
     - `=`、`!=`（仅当 `lower == upper == literal` 且 `null_value_counts == 0`）、`<`、`<=`、`>`、`>=`、`BETWEEN`、`IN`：按区间无交集时裁剪。
   - **浮点与安全边界**：沿用项目既有浮点裁剪定案——若边界值或过滤字面量含 `NaN`、或存在无法确定语义的类型隐式转换，一律保守保留文件，绝不误裁；统计字段缺失时视为 `UNKNOWN` 并保留。
   - 暴露只读裁剪诊断计数（如日志/内部指标记录 `manifests_total` / `manifests_pruned`、`files_total` / `files_pruned`），便于测试直接断言裁剪生效，不新增对外配置键。

### 3.3 验收标准（M9-2B）

- 多分区、多数据文件的 Iceberg v2 表上，`WHERE` 命中单分区或窄范围时，Manifest List 与 DataFile 裁剪计数严格大于 0，且查询结果与关闭裁剪的全量扫描逐行一致。
- 覆盖 `=`、`!=`、`<`、`<=`、`>`、`>=`、`BETWEEN`、`IN`、`IS NULL`、`IS NOT NULL`、`AND` 合取，以及全 NULL 文件、无 NULL 文件、缺失统计、含 `NaN` 浮点边界和非 `identity` 分区 transform 的保守保留用例。
- 零新依赖，可与 M9-2A 并行开发并独立合入。

---

## 4. 子切片 M9-2C：`iceberg_rest` 远程目录加固与元数据缓存

### 4.1 建目录层与 URI / 绝对路径校验

- **`ferrolap-sql/src/ddl.rs` 与 `ferrolap-catalog/src/external.rs`**：
  - `CREATE EXTERNAL CATALOG` 阶段即完成静态合法性校验，拒绝非法目录落入 `MetaStore`：
    - `iceberg_filesystem`：必须提供 `warehouse`；允许本地绝对路径、`file://` 或 `s3://`；若为 `s3://` 或 `storage.backend = s3`，必须同时提供合法的 `storage.endpoint`（`http://`）与 `storage.bucket`。
    - `iceberg_rest`：必须提供 `uri`，且只允许 `http://`（拒绝 `https://` 并提示当前不支持 TLS，拒绝 CR/LF、内嵌 `user:pass@`、空 host）；**必须**提供显式非空的 `warehouse`（本地绝对路径、`file://` 或 `s3://`），缺失或为空（含仅空白）时在 `CREATE EXTERNAL CATALOG` 阶段拒绝，读取/加载路径（`load_external_table`）作为兜底同样拒绝；沙箱根只来自该显式 `warehouse`，**永不**从服务端返回的 `metadata-location` 推导；若 `warehouse` 为 `s3://` 或 `storage.backend = s3`，同样必须同时提供合法的 `storage.endpoint`（`http://`）与 `storage.bucket`，校验规则与 `iceberg_filesystem` 的 S3 规则一致；`token` 与 `credential` 不得同时为空字符串，若均提供则返回明确参数冲突错误。
- **服务端返回路径的沙箱校验（`iceberg/rest.rs`、`iceberg/mod.rs`）**：
  - REST `loadTable` 返回的 `metadata-location`、以及元数据中引用的 Manifest List / Manifest / DataFile 路径，必须全部经过配置对应的 `WarehouseSandbox`（本地或 S3 前缀）校验；禁止 REST 服务端通过返回任意本地路径（如 `file:///etc/...`）或未授权 S3 bucket 读取宿主机或跨桶文件。
  - 若 `iceberg_rest` 配置了 `token`，在请求头附带 `Authorization: Bearer <token>`（拒绝含 CR/LF 的 token 值，脱敏不落日志）。

### 4.2 元数据版本定位与进程内缓存

- **消除 `v1.metadata.json` 固定假设**：
  - `iceberg_filesystem` 优先读取 `<table>/metadata/version-hint.text` 定位 `v<N>.metadata.json`；若无 hint 文件，则按 `list_prefix("<table>/metadata/")` 选择版本号最大的 `v<N>.metadata.json`（兼容仅有 `v1.metadata.json` 的已有测试目录）。
  - `iceberg_rest` 严格以服务端 `loadTable` 返回的 `metadata-location` 为准，并支持通过 REST `listNamespaces` / `listTables` 按需解析命名空间与表，不再依赖预先硬编码的表映射。
- **有界元数据缓存（`iceberg/cache.rs`）**：
  - 复用 `IcebergRestClient`（长连接池），避免每次查询重建客户端。
  - 在 `ExternalIcebergCatalogProvider` 内维护有界 TTL 缓存，采用固定常量（不新增配置键）：
    - 表位置/快照指针缓存：默认 TTL 30 秒，最多 256 项，按 `(catalog_id, namespace, table)` 键控。
    - 不可变对象解析缓存（`metadata.json` 解析结果与 Manifest 解析结果）：按不可变 `location`（含 `snapshot_id`）键控，最多 256 项（LRU/FIFO 淘汰）。
  - 执行 `DROP EXTERNAL CATALOG` 时立即清空该目录对应的全部缓存项。

### 4.3 验收标准（M9-2C）

- 建目录单测覆盖：非法 URI（含 CR/LF、内嵌用户信息、不支持 scheme）、`iceberg_rest` 缺少或为空的 `warehouse`、缺少 `storage.endpoint`/`storage.bucket`、`token`/`credential` 冲突均在 `CREATE EXTERNAL CATALOG` 阶段被拒绝。
- REST 安全单测覆盖：模拟 REST 服务端返回越界 `file://` 或跨 bucket `s3://` 路径时被沙箱拒绝，并覆盖 `iceberg_rest` 未配置 `warehouse` 时读取路径兜底拒绝、且沙箱根不从 `metadata-location` 推导；带 `token` 时请求头正确携带且不泄露日志。
- 版本定位与缓存单测覆盖：`version-hint.text` 与多版本 `v1`/`v2` 自动选最新；连续查询命中缓存（mock REST/存储访问计数不重复增加）；TTL 过期或 `DROP EXTERNAL CATALOG` 后重新加载生效。
- 零新依赖，可独立开发并合入。

---

## 5. 子切片并行关系与未来待审批依赖表

### 5.1 并行开发与合入顺序

| 子切片 | 依赖 pin | 可否立即并行 | 主要改动模块 |
| --- | --- | --- | --- |
| **M9-2A**（S3/MinIO warehouse 接入） | 零新依赖 | 可立即开工 | `ferrolap-query/src/iceberg/{store,sandbox,provider,mod}.rs` |
| **M9-2B**（分区裁剪与统计谓词下推） | 零新依赖 | 可与 M9-2A 并行 | `ferrolap-query/src/iceberg/{meta,types,avro_manifest,stats,provider}.rs` |
| **M9-2C**（`iceberg_rest` 加固与缓存） | 零新依赖 | 可与 M9-2A/2B 并行（合并时与 2A 同步沙箱校验） | `ferrolap-sql/src/ddl.rs`、`ferrolap-catalog/src/external.rs`、`ferrolap-query/src/iceberg/{rest,cache,mod}.rs` |

### 5.2 未来可选待审批依赖（本切片不需要，未批准）

M9-2A / M9-2B / M9-2C **全部无需改动 `Cargo.toml` / `Cargo.lock` / `deny.toml`**。以下仅记录后续若需扩展 HTTPS/TLS 时须另行提交 Wei 审批的候选依赖（当前**未批准**，不在本切片引入）：

| 候选依赖 | 用途 | 许可要求 | 当前状态 |
| --- | --- | --- | --- |
| `hyper-rustls` + `rustls`（及根证书 crate） | 为 `iceberg_rest` 与 S3 warehouse 提供 HTTPS/TLS 访问 | Apache-2.0 / MIT / ISC（须过 `cargo deny`） | **待审批**（本切片仅支持 HTTP，不引入） |
