---
title: M9 Iceberg 外部表第七切片设计（$history / $manifests / $files 元数据表）
lang: zh
status: draft
owner: 架构师
module: query-engine
doc_version: "1"
product_version: unreleased
milestone: m9
last_updated: 2026-12-19
---

# M9 Iceberg 外部表第七切片设计（`$history` / `$manifests` / `$files` 元数据表）

> **状态**：草案，待评审
> **日期**：2026-12-19
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `c10a95aefe111f38c1b1a21973f85c7387dcc011`（第五批已全部合入：#227 M9-5C、#229 S1-E7、#230 M9-5A、#232 M9-5B `$snapshots` / `$refs`、#233 S1-L2；第六批中 #231 设计与 #234 M9-6B 已合入，M9-6A 评审中）。
> **范围**：在 M9-5B（#232）已合入的元数据表路由基础之上，补齐 `docs/design/m9-iceberg-slice-6.md` §4 暂缓的其余三张核心只读元数据表：`<table>$history`、`<table>$manifests` 与 `<table>$files`。
> **硬约束**：零新增第三方 crate；不改根 `Cargo.toml`、`Cargo.lock`、`deny.toml` 与 `.github/`；不新增配置键；不涉 Iceberg v1、嵌套类型、外部表写入与 HTTPS/TLS。

---

## 1. 基线现状与缺口核对

在 `c10a95a` 上逐项核对相关代码现状：

1. **元数据表路由仅覆盖两张表**：`crates/ferrolap-query/src/iceberg/metadata_tables.rs:19-54` 中 `MetadataTableKind` 仅有 `Snapshots` 与 `Refs`，`split_metadata_table_suffix` 显式不识别 `$history`、`$manifests`、`$files`（单测 `:189-190` 断言返回 `None`）。
2. **元数据与清单解析能力已就绪**：
   - `crates/ferrolap-query/src/iceberg/meta.rs` 中 `IcebergTableMetadata` 已解析 `snapshot_log: Vec<IcebergSnapshotLogEntry>`（含 `timestamp_ms` 与 `snapshot_id`）以及 `snapshots: BTreeMap<i64, IcebergSnapshot>`（含 `parent_snapshot_id` 与 `manifest_list`），可直接构造 `$history`。
   - `crates/ferrolap-query/src/iceberg/types.rs:19-95` 与 `avro_manifest.rs:24-95`（及 `json_manifest.rs`）已完整解析 `ManifestFileEntry`（`manifest_path`、`manifest_length`、`partition_spec_id`、`content`、`sequence_number`、`min_sequence_number`、`added_files_count`、`existing_files_count`、`deleted_files_count`）与 `DataFileEntry`（`content`、`file_path`、`file_format`、`record_count`、`file_size_in_bytes`、`sequence_number`、`partition`、`equality_ids`），可直接构造 `$manifests` 与 `$files`。
3. **查询目录绑定入口**：`crates/ferrolap-query/src/catalog.rs:119-145` 当前仅调用 `load_external_table_metadata`（只读 `metadata.json`）并同步构造内存表；扩展 `$manifests` 与 `$files` 时需要经既有本地沙箱 / S3 沙箱与 `IcebergCache` 读取当前快照的 manifest list 与 manifest 文件。

---

## 2. 子切片 M9-7A：`$history`、`$manifests`、`$files` 只读元数据表

- **负责角色**：查询引擎工程师
- **主责模块 / 文件**：
  - `crates/ferrolap-query/src/iceberg/metadata_tables.rs`
  - `crates/ferrolap-query/src/iceberg/mod.rs`（提供复用既有沙箱、REST 鉴权检查与 `IcebergCache` 的元数据表加载入口）
  - `crates/ferrolap-query/src/catalog.rs`（调用新入口绑定元数据表）
  - `crates/ferrolap-session/src/m9_7a_tests.rs`（新增端到端集成测试）
- **不触碰项（非目标）**：
  - 不改 `crates/ferrolap-query/src/iceberg/provider.rs` 与 `schema_evolution.rs`（避免与评审中的 M9-6A 产生文件冲突）。
  - 不改 `crates/ferrolap-session/src/distributed_sql.rs`（与开发中 S1-E8 零交集）。
  - 不支持对元数据表使用 `FOR SYSTEM_TIME AS OF` / `VERSION AS OF` / `TIMESTAMP AS OF`（沿用 M9-5B 规则，返回 `ErrorKind::Unsupported`）。
  - 不支持 `$entries`、`$partitions`、`$all_data_files` 等其他元数据表，不输出嵌套列（`partition` 与 `equality_ids` 以紧凑 JSON 文本呈现，遵守阶段 1 不引入嵌套类型裁定）。
  - 不支持 `DESC` / `SHOW COLUMNS` 直接描述 `<table>$history` 等虚拟元数据表（沿用 M9-5B 范围，仅支持 `SELECT`）。

### 2.1 后缀识别与访问边界

1. 扩展 `MetadataTableKind` 为五个变体：`Snapshots`、`Refs`、`History`、`Manifests`、`Files`。
2. `split_metadata_table_suffix` 以 ASCII 大小写不敏感匹配 `$history`、`$manifests`、`$files`（与 `$snapshots` / `$refs` 一致，仅在 `base` 非空时匹配）。
3. 复用既有 `WarehouseSandbox::check_segment`、`browse::check_rest_auth`（只配置 `credential` 返回 `ErrorKind::Unsupported`）、本地 / S3 沙箱路径越界检查（返回 `ErrorKind::InvalidArgument`）与 `IcebergCache`（命中 / 未命中同步记入 `OpsMetrics`）。
4. 在 `catalog.rs` 中，若查询对任意元数据表携带非 `SnapshotSelector::Current` 的时间旅行子句，统一返回 `ErrorKind::Unsupported`。

### 2.2 三张元数据表列定义与语义

#### (1) `<table>$history`

仅读 `metadata.json` 中的 `snapshot-log` 与 `snapshots`，不读 manifest list / manifest：

| 列名 | Arrow 类型 | 可空 | 语义 |
| --- | --- | --- | --- |
| `made_current_at` | `Timestamp(Microsecond, Some("UTC"))` | 否 | `snapshot_log[i].timestamp_ms * 1000`（溢出返回 `ErrorKind::InvalidArgument`） |
| `snapshot_id` | `Int64` | 否 | `snapshot_log[i].snapshot_id` |
| `parent_id` | `Int64` | 是 | 在 `metadata.snapshots` 中查该 `snapshot_id` 的 `parent_snapshot_id`；若快照已过期不在 `snapshots` 中则为 `NULL` |
| `is_current_ancestor` | `Boolean` | 否 | 从 `current_snapshot_id` 沿 `parent_snapshot_id` 向上追溯（带已访问集合防环）是否包含该 `snapshot_id`；无当前快照时恒为 `false` |

- 行序：保持 `snapshot_log` 原始顺序；`snapshot_log` 为空时返回 0 行但列 schema 完整。

#### (2) `<table>$manifests`

读取 `current_snapshot_id` 对应快照的 `manifest_list`（经 `DefaultManifestReader::read_manifest_list`）：

| 列名 | Arrow 类型 | 可空 | 语义 |
| --- | --- | --- | --- |
| `content` | `Int32` | 否 | `0` = data（`ManifestContent::Data`），`1` = deletes（`ManifestContent::Deletes`） |
| `path` | `Utf8` | 否 | `manifest_path` |
| `length` | `Int64` | 否 | `manifest_length` |
| `partition_spec_id` | `Int32` | 否 | `partition_spec_id` |
| `added_snapshot_id` | `Int64` | 是 | manifest list 条目中的 `added_snapshot_id`（Avro / JSON 缺失时为 `NULL`；在 `ManifestFileEntry` 上补充 `pub added_snapshot_id: Option<i64>`） |
| `added_data_files_count` | `Int32` | 是 | `added_files_count` |
| `existing_data_files_count` | `Int32` | 是 | `existing_files_count` |
| `deleted_data_files_count` | `Int32` | 是 | `deleted_files_count` |
| `sequence_number` | `Int64` | 否 | `sequence_number` |
| `min_sequence_number` | `Int64` | 否 | `min_sequence_number` |

- 空表边界：`current_snapshot_id` 为 `None` 或对应快照 `manifest_list` 为空字符串时，返回 0 行且列 schema 完整；若 `current_snapshot_id` 指向不存在的快照则返回 `ErrorKind::InvalidArgument`。
- 行序：保持 manifest list 中条目顺序。

#### (3) `<table>$files`

读取当前快照 manifest list 下全部 manifest 的存活文件条目（经 `DefaultManifestReader::read_manifest` + `apply_inherited_sequence_numbers`），覆盖数据文件与 delete 文件：

| 列名 | Arrow 类型 | 可空 | 语义 |
| --- | --- | --- | --- |
| `content` | `Int32` | 否 | `0` = data，`1` = position deletes，`2` = equality deletes |
| `file_path` | `Utf8` | 否 | `file_path` |
| `file_format` | `Utf8` | 否 | 大写格式名（如 `"PARQUET"`） |
| `spec_id` | `Int32` | 否 | 所属 manifest 的 `partition_spec_id` |
| `partition` | `Utf8` | 否 | 按键排序的 JSON 对象文本（`BTreeMap<String, String>` 序列化；无分区字段时为 `"{}"`） |
| `record_count` | `Int64` | 否 | `record_count` |
| `file_size_in_bytes` | `Int64` | 否 | `file_size_in_bytes` |
| `sequence_number` | `Int64` | 否 | 继承后的 `sequence_number` |
| `equality_ids` | `Utf8` | 是 | equality delete 时为 JSON 整数数组文本（如 `"[1,2]"`）；非 equality delete 或空列表时为 `NULL` |

- 空表边界：`current_snapshot_id` 为 `None` 或无存活文件时返回 0 行且列 schema 完整。
- 只读清单、不读取任何 Parquet 数据文件或 delete 文件本身。

### 2.3 与第六批在途切片的触点与并行顺序

- **与在途 M9-6A（评审中）**：M9-6A 改 `iceberg/provider.rs` 与 `iceberg/schema_evolution.rs`；M9-7A 不碰这两个文件，**零冲突，可立即并行开发**。
- **与在途 S1-E8（开发中）**：S1-E8 改 `distributed_sql.rs`、`ferrolap-storage-api`、`ferrolap-storage-row`；与 M9-7A **零交集**。
- 若因 `iceberg/types.rs` 或 `iceberg/mod.rs` 出现偶发触点，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 2.4 零新依赖

是。仅使用 workspace 既有 `datafusion` / `arrow` / `apache-avro` / `serde_json`，不修改根 `Cargo.toml`、`Cargo.lock`、`deny.toml`、`.github/`，严格遵守 `scripts/check-deps.sh`。

### 2.5 测试验收标准（M9-7A）

1. `$history`：多快照演进表（含分支切换后非祖先快照）正确返回 `made_current_at`（UTC 微秒）、`snapshot_id`、`parent_id` 与 `is_current_ancestor`；`parent_snapshot_id` 成环时不会死循环；空 `snapshot_log` 返回 0 行。
2. `$manifests`：同时包含 data manifest 与 delete manifest 的 Iceberg v2 表正确返回 `content`（0 / 1）、`path`、`length`、`partition_spec_id`、`sequence_number`、`min_sequence_number` 及文件计数；无当前快照表返回 0 行。
3. `$files`：包含 data 文件、position delete 文件与 equality delete 文件的表正确返回 `content`（0 / 1 / 2）、`file_path`、`file_format`、`spec_id`、`partition` JSON、`record_count`、`file_size_in_bytes`、`sequence_number` 与 `equality_ids`；确认全程不触发 Parquet 数据对象读取。
4. 路由与错误处理：大小写不敏感后缀（`$HISTORY` / `$Manifests` / `$FILES`）与 `USE <catalog>.<ns>` 后一段名访问均正常；对 `$history` / `$manifests` / `$files` 使用 `VERSION AS OF` / `FOR SYSTEM_TIME AS OF` 返回 `ErrorKind::Unsupported`；不存在的目录 / 表返回 `DatabaseNotFound` / `TableNotFound`；沙箱越界清单路径返回 `InvalidArgument`。
5. 缓存与指标：重复查询 `$manifests` / `$files` 命中 `IcebergCache` 并体现在 `OpsMetrics` 缓存命中计数中。
6. 回归：既有 `m9_5b_tests`、`m9_4b_tests` 与 `ferrolap-query` 全部单测零回归。

---

## 3. 暂缓项与待审批依赖

| 项 | 暂缓原因 | 前置条件 |
| --- | --- | --- |
| 按分支 / tag 名的 `VERSION AS OF` | `sqlparser 0.62` 仅接受数字字面量，字符引用需扩展语法 | 另行裁定语法 |
| `$entries` / `$partitions` / 嵌套列输出 | 阶段 1 暂缓嵌套类型，当前 5 张元数据表已覆盖核心运维与诊断需求 | 产品明确优先级 |
| 外部表写入、Iceberg v1、`credential` OAuth2 | 既有裁定不变 | 后续里程碑 |
| HTTPS/TLS（`hyper-rustls` + `rustls`） | TLS 依赖尚未获批（见 `phase1-batch7-slices.md` §7.2 待审批依赖表） | Wei 审批与 `hyper = "=1.13.1"` 兼容的版本 |

---

## 4. 架构裁定

1. **非嵌套扁平列输出（已裁定）**：`$files` 的 `partition` 与 `equality_ids` 统一以紧凑确定性 JSON 文本（`Utf8`）输出，不引入 Arrow `Struct` / `List` 嵌套列，与 `$snapshots.summary` 风格完全一致。
2. **元数据表时间旅行禁止（已裁定）**：`$history`、`$manifests`、`$files` 沿用 M9-5B 规则，携带任何非 `Current` 的版本子句一律返回 `ErrorKind::Unsupported`。
3. **`is_current_ancestor` 防环（已裁定）**：沿 `parent_snapshot_id` 追溯祖先链必须使用 `HashSet<i64>` 记录已访问快照，遇环即停止追溯，防止畸形元数据导致死循环。
4. **`ManifestFileEntry.added_snapshot_id` 兼容缺省（已裁定）**：Avro / JSON manifest list 缺少 `added_snapshot_id` 字段时解码为 `None`，在 `$manifests` 中输出 `NULL`，不破坏既有单测夹具。
5. **不读数据文件（已裁定）**：`$manifests` 与 `$files` 只读 manifest list / manifest 对象并复用 `IcebergCache`，绝不打开 Parquet 数据或 delete 文件。
