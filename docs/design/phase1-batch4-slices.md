---
title: 阶段 1 第四批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase-1
last_updated: 2026-12-18
---

# 阶段 1 第四批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-18
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：`origin/main` 提交 `ec3669ae6bb0182d56b97eb364fcdb8c96372572`（已合入 #204 S1-D1/D2、#205 S1-E1/E2、#210 S1-E5；**S1-E6 在评审中，S1-C2 未合入**）
> **范围**：定义阶段 1 中**既不依赖 S1-C2、也不依赖 S1-E6**、且**零新依赖**的后续可并行切片，优先安排给当前空闲的存储引擎工程师与数据接入工程师。依赖 S1-C2、S1-E6 或新依赖的项单独列出，**不排成现在开工**。
> **硬约束**：
> - **严格排除 Issue #110（多表 / 目录 2PC）**，不排入本批，不实现 `TxnManager::prepare`（`crates/ferrolap-catalog/src/txn.rs` 中默认实现继续返回 `Unsupported`）。
> - 不改动 `.github/`、`Cargo.toml`、`Cargo.lock`、`deny.toml`。
> - 不新增配置键；容量等参数使用内部常量。
> - 未来如需新增依赖 pin，仅在文末待审批表单独列出，不写死为已批准。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-F1 行存 serving 缓存与快照缓存接入 | 已完成：#220（`35f3844`） |
> | S1-F2 行存写入与 Compaction 按 `BUCKET_SCHEME_V1` 分桶 | 已完成：#223（`6ce17f3`） |
> | S1-L1 Stream Load 写入主键 / 唯一键行表 | 已完成：#222（`682368e`） |

---

## 1. 基线现状与并行总览

在基线 `ec3669a` 上已核对 `docs/design/phase1-batch{1,2,3}-slices.md`、`phase1-standalone-mvp.md`、`storage-layer.md`、`metadata.md`、`query-engine.md`、`data-ingestion.md` 与代码，确认下列**真实缺口**：

1. **行存没有 serving 缓存，也没有快照缓存**（阶段 1 必达项，`storage-layer.md §6.7.6`、`phase1-standalone-mvp.md §2.3`）：
   - `RowHandle::load_snapshot`（`crates/ferrolap-storage-row/src/handle.rs`）每次直接调用 `load_resolved`，后者读取 Snapshot 与全部 Manifest（`snapshot.rs`）。进程级 `SnapshotCache` 只接到列存：`ferrolap-server/src/lib.rs` 中 `ColumnarFormat::with_snapshot_cache(cache)`，而行存是 `RowFormat::new(metadata)`。
   - 每次点查（`lookup_keys`）与全表扫描（`scan_snapshot`）都调用 `load_pk_indexes`，把该 Snapshot 的**全部** `PkIndexV0` 文件从对象存储读出并解码；写入路径（`writer.rs`）在打开与提交复检时同样全量加载。
   - RowSegment 页缓存在 `lookup_keys` / `scan_snapshot` / `compact_row_files` 中都是**函数内局部** `HashMap`，调用结束即丢弃。
2. **行存写入不按 bucket 切分**：`writer.rs` 写出的 RowSegment 与 PkIndex 条目 `bucket_id: 0` 固定，Manifest 的 `buckets: vec![0]`；`compaction.rs` 同样固定为 0。列存写入则按 `BucketScheme` 经 `BucketRouter`（`ferrolap-storage-columnar/src/{writer,bucket}.rs`）切分。`DISTRIBUTED BY HASH(...) BUCKETS n` 对主键表同样可解析并写入 `TableMeta.bucket_scheme`（`ferrolap-sql/src/ddl.rs`）。`ConsistentHashScanAssigner`（`ferrolap-query/src/distributed/assigner.rs`）按 `(table_id, partition_id, bucket_id)` 分配，因此行表的全部分片会落到同一个计算节点。`phase1-standalone-mvp.md §5.5` 规定“写入时按 bucket 切分文件”。
3. **Stream Load 仍拒绝主键 / 唯一键表**：`ensure_stream_load_allowed`（`crates/ferrolap-load/src/lib.rs`）调用的是 `ensure_phase0_write`，而后者只接受 Duplicate + `orientation=column`；`StreamLoadJob.table` 注释仍为“Primary-key and unique-key tables are rejected”。SQL `INSERT` 路径已改用 `ensure_table_write`（`ferrolap-session/src/insert.rs`），后者接受 `PRIMARY KEY` / `UNIQUE KEY` + `orientation=row`。`data-ingestion.md` D5 / D13 与 §5.1 规定：阶段 1 Stream Load / `FILES()` 写入 Unique/PK 表走与 SQL 相同的按键写入语义。
   - 行存写入模式由 `WriteSource` 决定（`ferrolap-storage-row/src/writer.rs`）：`Insert` / `StreamLoad` / `Files` 为 `InsertOnly`（重复键报冲突），`Upsert` 为覆盖。`RowInsertUniqueCommitter`（`lib.rs`）对 `StreamLoad` 走 `commit_insert` 唯一键复检。因此放开准入后，Stream Load 到主键表的语义与 SQL `INSERT` 一致：重复键失败，映射 1062 / 23000。
4. **`INSERT ... SELECT FROM FILES()` 写入主键表**：`FILES()` 经会话 `INSERT` 路径以 `WriteSource::Insert` 执行，准入使用 `ensure_table_write`，按代码判断应已可用；本机探针因 `storage.files_allowed_dirs` 为空未能直接验证（返回 `"FILES() is disabled because storage.files_allowed_dirs is empty"`）。本批把它列为 S1-L1 的回归验证项，不单独立项。

| 切片 | 主责角色 | 依赖 S1-C2 | 依赖 S1-E6 | 依赖 pin | 可否立即并行开工 |
| --- | --- | --- | --- | --- | --- |
| **S1-F1**：行存 serving 缓存与快照缓存接入 | 存储引擎工程师 | 否 | 否 | **零新依赖** | **可立即开工** |
| **S1-F2**：行存写入 / Compaction 按 `BUCKET_SCHEME_V1` 分桶 | 存储引擎工程师 | 否 | 否 | **零新依赖** | **可立即开工**（与 F1 同属存储，建议 F1 先行） |
| **S1-L1**：Stream Load 写入主键 / 唯一键行表 | 数据接入工程师 | 否 | 否 | **零新依赖** | **可立即开工** |

### 1.1 与 S1-E6 的触点

S1-E6 评审分支相对 `bfc6684` 改动的文件：`crates/ferrolap-session/src/lib.rs`、`crates/ferrolap-session/src/distributed_sql.rs`（新增）、`crates/ferrolap-session/src/s1e6_session_distributed_tests.rs`（新增）、`crates/ferrolap-query/src/distributed/{compute,dispatcher,exchange,mod,ops}.rs`、`crates/ferrolap-server/tests/s1e6_session_rowsegment.rs`（新增）。

本批三个切片均**不修改**上述文件：

- S1-F1 / S1-F2 只改 `ferrolap-storage-row`，S1-F1 如需接入进程快照缓存，另改 `ferrolap-server/src/lib.rs` 的组装处。
- S1-L1 只改 `ferrolap-load`（准入与测试）；若 HTTP 层对主键表另有拦截，再核对 `ferrolap-http/src/stream.rs`，该文件同样不在 S1-E6 改动清单中。
- S1-E6 对主键行表选择回退单机（其提交说明含“主键行表回退”），本批不改变分布式子集判定。

---

## 2. 子切片 S1-F1：行存 serving 缓存与快照缓存接入

### 2.1 模块边界与范围

- **主责模块**：`crates/ferrolap-storage-row/src/{handle,snapshot,pk_index,lib}.rs`；接入进程快照缓存时改 `crates/ferrolap-server/src/lib.rs` 组装处。
- **范围**：
  1. **PkIndex 解码缓存**：按不可变文件路径缓存已解码的 `PkIndexV0`（文件不可变、路径唯一，无需失效，对齐 `storage-layer.md §7.1`）。
  2. **RowSegment 页缓存**：跨调用缓存解码后的页，键为文件 id + 页号（文件 id 为 UUIDv7，全局唯一）。
  3. **行存快照缓存**：为 `RowFormat` 接入既有 `SnapshotCache`（键为表 + 已发布 Snapshot），容量沿用现有 `[storage.cache] snapshot_cache_entries`，**不新增配置键**。
  4. **容量**：页缓存与索引缓存的容量使用 `ferrolap-storage-row` 内部常量，初始值由实现给出并在注释中说明“待基准验证”；不新增配置键。
  5. 写入与 Compaction 路径读取索引时可复用同一缓存，但不得改变唯一键复检的正确性：复检必须基于提交时重新绑定的最新 Snapshot 所引用的索引文件集合。
- **非目标**：
  - 不做本地磁盘缓存；不做阶段 3 的列存数据块缓存。
  - 不新增 `/metrics` 指标（如需暴露命中率，另议并与既有指标契约对齐）。
  - 不改行存文件格式。

### 2.2 依赖其他子切片

- 不依赖 S1-F2、S1-L1、S1-C2、S1-E6。与 S1-F2 同改 `ferrolap-storage-row`，建议先后合入以减少冲突。

### 2.3 零新依赖

是。使用 `std` 容器与既有 `ferrolap-storage-api::SnapshotCache`。

### 2.4 验收标准（S1-F1）

- 同一 Snapshot 上重复点查：第二次及以后不再从对象存储读取已缓存的 PkIndex 文件与 RowSegment 页（以计数型对象存储包装或测试钩子断言读取次数下降）。
- 新提交产生新 Snapshot 后，点查与扫描读到新数据；旧缓存条目不会让新 Snapshot 读到旧结果。
- `TRUNCATE`（`data_epoch` 变化）后不返回旧数据。
- 缓存容量超限时按实现选定的淘汰策略淘汰，结果始终正确。
- 并发写入下唯一键冲突仍返回 `AlreadyExists`，映射 1062 / 23000。
- 重启后缓存为空，从对象存储重建，结果正确。
- 既有 S1-A / S1-AB / S1-D 行存测试零回归；零新依赖。

---

## 3. 子切片 S1-F2：行存写入与 Compaction 按 `BUCKET_SCHEME_V1` 分桶

### 3.1 模块边界与范围

- **主责模块**：`crates/ferrolap-storage-row/src/{writer,compaction}.rs`，必要时新增行存 bucket 路由辅助模块。
- **范围**：
  1. **写入切分**：`BucketScheme::Hash { columns, buckets }` 时，按分布列经 `ferrolap_types` 的 `BUCKET_SCHEME_V1` 公共入口计算 `bucket_id`，每个 bucket 写一份 RowSegment，条目记录对应 `bucket_id`；`BucketScheme::Random` 时沿用列存规则（按写入批次轮转 bucket）。
  2. **Manifest**：`ManifestRef.buckets` 记录本 Manifest 实际包含的 bucket 集合，不再固定 `vec![0]`。
  3. **PkIndex 保持全局**（架构裁定）：PkIndex 文件继续 `bucket_id = 0`，不按 bucket 拆分，唯一键复检与点查语义不变。
  4. **Compaction**（架构裁定）：按 bucket 分别归并，每个 bucket 输出一份新 RowSegment 并保留其 `bucket_id`；PkIndex 仍全量重建为一份新 base。否则一次 Compaction 会把已分桶的数据重新合并回 bucket 0。
  5. **墓碑**：DELETE 只写 PkIndex 墓碑（`writer.rs` 的删除路径），不产生 RowSegment，因此不涉及分桶。
  6. **存量数据**：本切片之前写入的行表文件均为 `bucket_id = 0`。这些文件在 Compaction 前继续按 bucket 0 参与扫描分配；Compaction 后按上述规则重新分桶。文档与测试须写明这一点。
- **非目标**：
  - 不改 `ScanAssigner` 与分布式规划；不改列存分桶。
  - 不做重新分桶（re-bucketing）DDL。
  - 不新增配置键。

### 3.2 依赖其他子切片

- 不依赖 S1-F1、S1-L1、S1-C2、S1-E6。
- 为 S1-E6 之后的分布式行表扫描提供可分散的 bucket；S1-E6 当前对主键行表回退单机，本切片不改变该行为。

### 3.3 零新依赖

是。复用 `ferrolap-types` 已有分桶 hash。

### 3.4 验收标准（S1-F2）

- `DISTRIBUTED BY HASH(k) BUCKETS n` 的主键表：写入后各 RowSegment 的 `bucket_id` 等于按 `BUCKET_SCHEME_V1` 计算的值；同一分布列值总在同一 bucket。
- `RANDOM BUCKETS n` 主键表：多次写入分布到多个 bucket，规则与列存一致。
- 点查、全表扫描、UPSERT、DELETE 结果与分桶前一致；唯一键冲突语义不变。
- Compaction 后每个 bucket 的数据仍在原 bucket，结果不变；墓碑回收规则不变。
- 存量 bucket 0 文件与新分桶文件共存时，扫描与点查结果正确。
- 重启后结果正确；既有行存测试零回归；零新依赖。

---

## 4. 子切片 S1-L1：Stream Load 写入主键 / 唯一键行表

### 4.1 模块边界与范围

- **主责模块**：`crates/ferrolap-load/src/{lib,execute}.rs` 及 `pipeline_tests.rs`；必要时核对 `crates/ferrolap-http/src/stream.rs`。
- **范围**：
  1. `ensure_stream_load_allowed` 改为使用 `ensure_table_write`：接受 Duplicate + `orientation=column` 与 `PRIMARY KEY` / `UNIQUE KEY` + `orientation=row`；`orientation=hybrid`、列存主键表等其余组合继续返回 `Unsupported`。
  2. 主键表 Stream Load 以 `WriteSource::StreamLoad` 写入，行存按 `InsertOnly` 处理：与已有键或同一批次内重复键冲突时整个导入失败，错误为 `AlreadyExists`，映射 1062 / 23000；不做覆盖写。
  3. 保持既有 label 幂等、`max_filter_ratio`、`strict_mode`、错误明细与内存配额规则不变。
  4. `merge_type`、`partial_columns`、`delete` 等 header 继续按 `data-ingestion.md §5.2` 不支持；部分更新不在阶段 1 范围（`storage-layer.md §6.7.3`：只做全行写入）。
  5. 更新 `StreamLoadJob.table` 注释与 `pk_load_is_unsupported_and_not_success` 测试，使其反映阶段 1 行为。
- **非目标**：
  - 不做 Stream Load 两阶段提交（`two_phase_commit` 继续 `Unsupported`）；不触及 `TxnManager::prepare` 与 Issue #110。
  - 不做 `columns` 表达式与 `where`（见 §5）。
  - 不新增配置键。

### 4.2 依赖其他子切片

- 不依赖 S1-F1、S1-F2、S1-C2、S1-E6。S1-F2 合入后，主键表 Stream Load 写出的文件自然按 bucket 切分，无需额外改动。

### 4.3 零新依赖

是。

### 4.4 验收标准（S1-L1）

- 对 `PRIMARY KEY` 与 `UNIQUE KEY` 行表，CSV 与 JSON Stream Load 成功写入，随后点查与全表扫描可见。
- 与表中已有键冲突、或同一导入内重复键：导入失败，`AlreadyExists`，协议映射 1062 / 23000；失败后表内容不变。
- 已删除（墓碑）的键可重新导入。
- `orientation=hybrid`、列存主键表继续 `Unsupported`；Duplicate 列存表行为零回归。
- label 重复提交仍按既有幂等规则处理。
- `INSERT ... SELECT FROM FILES()` 写入主键表的回归测试：成功写入，重复键 1062 / 23000。
- `two_phase_commit: true` 继续 `Unsupported`；零新依赖。

---

## 5. 明确延后（现在不开工）

| 项 | 延后原因 | 前置条件 |
| --- | --- | --- |
| **S1-E3** 跨进程控制面 gRPC | 依赖 S1-C2 | S1-C2 合入 |
| **S1-E4** 跨节点 Arrow Flight Exchange | 依赖 S1-E3 与 `arrow-flight` 审批 | S1-E3 合入且 `arrow-flight` 获批 |
| **S1-E6 后续**：主键行表进入分布式路径、按 `NodeRegistry` 自动启用 | 依赖 S1-E6 合入；自动启用归属 S1-E3 | S1-E6 合入；S1-E3 |
| **Stream Load `columns` 表达式与 `where`**（P-11，阶段 1） | 按 AR-2 须复用 DataFusion；`ferrolap-load/Cargo.toml` 当前没有 `datafusion` 依赖，加入需要改 `Cargo.toml`，不属于零新依赖切片 | 单独提交依赖清单变更审批（workspace 已有 `datafusion = "=55.3.0"`，不引入新 crate，但仍需改清单） |
| **`FILES()` 读 S3**（PM-1，阶段 1） | 当前 `FILES()` 拒绝 URL scheme（`"FILES() does not support URL schemes"`）；凭证按 AR-3 需 Secret 对象与信封加密，`aes-gcm` 仅在 workspace 预留、未进 `Cargo.lock`，且需要 Secret DDL / 主密钥配置，超出零新依赖与不新增配置的范围 | Secret 方案与 `aes-gcm` 依赖审批 |
| **Routine Load**（阶段 1） | `rdkafka = "=0.39.0"` 仅预留，未进 `Cargo.lock`；含 C 依赖，PM-6 要求可选 feature | `rdkafka` 审批 |
| **Stream Load 两阶段提交 / `/api/transaction/*`** | 依赖 `TxnManager::prepare`，当前返回 `Unsupported`；与 2PC 边界相关，本批不启动 | 另行裁定 |
| **Issue #110（多表 / 目录 2PC）** | 严格排除 | — |
| **行存部分 Compaction 策略、行表列统计、二级索引、行列混存** | 部分 Compaction 当前为全量归并（`select_row_compaction_files` 选取全部段与索引），设计未要求增量策略；二级索引按总体方案“不挡 v2”，混存属阶段 2 | 后续里程碑 |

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

S1-F1 / S1-F2 / S1-L1 **零新依赖**，上表任一 crate 均不得在本批合入。

---

## 7. 推进顺序与并行排布

```text
立即并行开工（零新依赖，不依赖 S1-C2 / S1-E6）：
  ├─ S1-F1（存储引擎工程师）：行存 serving 缓存 + 快照缓存接入
  ├─ S1-F2（存储引擎工程师）：行存写入 / Compaction 按 BUCKET_SCHEME_V1 分桶（建议 F1 之后）
  └─ S1-L1（数据接入工程师）：Stream Load 写入主键 / 唯一键行表

S1-E6 合入之后：评估主键行表进入分布式路径（届时消费 S1-F2 的 bucket）
S1-C2 合入之后：S1-E3；S1-E3 合入且 arrow-flight 获批之后：S1-E4
```

**建议立刻开工**：存储引擎工程师先做 `S1-F1`，再做 `S1-F2`；数据接入工程师做 `S1-L1`（如同时承担 M9-4B，可并行推进，两者文件交集小）。

## 8. 架构裁定

1. **Stream Load 主键表语义（已裁定）**：与 SQL `INSERT` 一致，`InsertOnly`，重复键失败并映射 1062 / 23000；不引入覆盖写开关。
2. **PkIndex 不分桶（已裁定）**：唯一键是表级约束，索引保持全局；只有 RowSegment 按 bucket 切分。
3. **Compaction 按 bucket 归并（已裁定）**：避免合并回 bucket 0。
4. **缓存容量（已裁定）**：使用内部常量，不新增配置键。
5. **`FILES()` 写入主键表（已裁定）**：语义与 SQL `INSERT` 一致（`InsertOnly`，重复键 1062 / 23000）。代码路径判断已可用，S1-L1 必须在测试中配置 `storage.files_allowed_dirs` 白名单目录补一条端到端回归；若回归失败，修复纳入 S1-L1 范围。
