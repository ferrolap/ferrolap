---
title: 阶段 1 第七批并行开发切片设计
lang: zh
status: draft
owner: 架构师
module: architecture
doc_version: "1"
product_version: unreleased
milestone: phase1
last_updated: 2026-12-19
---

# 阶段 1 第七批并行开发切片设计

> **状态**：草案，待评审
> **日期**：2026-12-19
> **负责人**：架构师（整理：Wayne Zhang <zhangweiwhim@gmail.com>）
> **基线**：设计分支基于 `origin/main` 提交 `c10a95aefe111f38c1b1a21973f85c7387dcc011`；评审修订时已核对到 `origin/main` `e5aadea4d32948c0ce370348dd76ddbe2b95559b`（#235 M9-6A 已合入；`c10a95a..e5aadea` 只改 `iceberg/provider.rs`、`iceberg/schema_evolution.rs`、`iceberg/mod.rs` 并新增 `m9_6a_tests.rs`，本文引用的行号未受影响）。第五批 #227 M9-5C、#229 S1-E7、#230 M9-5A、#232 M9-5B、#233 S1-L2 已全部合入；第六批中 #231 设计、#234 M9-6B、#235 M9-6A 已合入，S1-E3 评审中，S1-F3、S1-E8、S1-L3 开发中。
> **范围**：在第六批收尾前，按**存储引擎、分布式元数据、查询引擎、数据接入、协议与工程基础**五个角色职责，切出 **5 个**（本文 4 个 + `docs/design/m9-iceberg-slice-7.md` 中的 M9-7A）零新增第三方 crate、边界清晰、与第六批在途切片低冲突或零冲突的并行切片。
> **硬约束**：严格排除 Issue #101、#110（2PC，`TxnManager::prepare` 保持 `Unsupported`）、#121、#126、`COM_STMT_RESET` 与 `DphypJoinReorder`；不新增第三方 crate；不改根 `Cargo.toml`、`Cargo.lock`、`deny.toml` 与 `.github/`；不新增配置键（优先内部常量）；严格遵守 `scripts/check-deps.sh` 依赖方向约束。

> **实现状态核对（截至 `origin/main` `ab8bca7`，2026-12-25）**
>
> 下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。
>
> | 切片 / 事项 | 当前状态 |
> | --- | --- |
> | S1-F4 行存冷段整段页填充与缓存指标接入 `/metrics` | 已完成：#244（`dec8c7e`） |
> | S1-C3 `ferrolap-meta-raft` 动态成员变更与集群状态导出 | 已完成：#238（`86a1136`） |
> | S1-L4 Stream Load 编码校验、导入指标接线与 `enclose` 冲突收口 | 已完成：#242（`38ef5ed`） |
> | S1-P1 `information_schema.views` 与依赖方向检查补入 `ferrolap-meta-raft` | 已完成：#241（`7c92d87`） |

---

## 1. 基线代码缺口核对

在 `c10a95a` 上逐角色核实真实代码缺口，并在 `e5aadea` 上复核（行号以 `e5aadea` 为准）：

| 角色 | 切片 | `e5aadea` 代码现状核实 | 与第六批在途切片的隔离 |
| --- | --- | --- | --- |
| **存储引擎工程师** | **S1-F4** | `crates/ferrolap-storage-row/src/cache.rs:90-187` 中 `RowServingCache` 无 hit / miss 计数且未接入 `/metrics`（列存 `SnapshotCache` 与 `CountingMetadataCache` 已在 `ferrolap-http/src/lib.rs:46-77` 输出）；`cache.rs:153-168` 的 `load_page` 单页未命中时读取并解码整份 `RowSegment` 却只缓存请求的那 1 页、丢弃其余页，冷段多页扫描导致重复整段 GET 与解码 | 在途 S1-F3（`feat/s1-f3-row-scan-pruning`）改 `ferrolap-storage-row/src/handle.rs`、`keys.rs`，并在 `snapshot.rs`、`lib.rs` 追加内容；S1-F4 不改 `handle.rs`，但同样触及 `snapshot.rs` 与 `lib.rs`，**有同文件触点**，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交 |
| **分布式元数据工程师** | **S1-C3** | `crates/ferrolap-meta-raft/src/node.rs:101-161` 仅有静态 `initialize` / `wait_leader` / `current_leader` / `shutdown`，缺少动态成员变更（`add_learner` / `change_membership` / 故障节点替换）与 Raft 运行状态导出；`network.rs:31-51` 的 `NodeAddrs` 缺少 `remove`；`client.rs:47-88` 的 `MetaClient` 端点集合静态不可更新 | 严格收敛在 `ferrolap-meta-raft` 内，不碰 S1-E3 在途的 `ferrolap-query/src/distributed/` 与 `ferrolap-server` |
| **查询引擎工程师** | **M9-7A** | 见 `docs/design/m9-iceberg-slice-7.md`：M9-5B（#232）已合入，`iceberg/metadata_tables.rs:19-54` 仅支持 `$snapshots` / `$refs`，前置满足，补齐 `$history` / `$manifests` / `$files` | M9-6A（#235，改 `provider.rs`、`schema_evolution.rs`）已合入 `main`；M9-7A 不碰 S1-E8 在途的 `distributed_sql.rs`，**与在途切片零冲突** |
| **数据接入工程师** | **S1-L4** | `crates/ferrolap-http/src/stream.rs:31-43` 把 `content-encoding`（`:42`）放进 `FRAMING` 静默丢弃，客户端发送 `Content-Encoding: gzip` 时不会报错而是把压缩字节当明文解析；`ferrolap-common/src/ops_metrics.rs:358` 的 `OpsMetrics::record_load_phase` 与 `:332` 的 `OpsMetrics::add_load_volume` 生产路径零调用（既有 `ferrolap_load_rows_total` / `ferrolap_load_filtered_rows_total` / `ferrolap_load_bytes_total` 当前恒为 0）；`ferrolap-load/src/options.rs` 尚未收口 Stream Load 中 `enclose == column_separator` 的冲突校验 | S1-L3 改 `ferrolap-query/src/files.rs` 与 `ferrolap-load/src/csv.rs`；S1-L4 改 `http/stream.rs`、`load/options.rs`、`load/execute.rs`，**零冲突** |
| **协议与工程基础工程师** | **S1-P1** | `crates/ferrolap-catalog/src/catalog.rs:125-170` 仅有 `create_view` / `drop_view` / `view_by_name`，缺少 `list_views`；`crates/ferrolap-query/src/information_schema.rs:30-50` 显式缺少 `information_schema.views`；`scripts/check-deps.sh:25-32` 的禁止实现表尚未把 `ferrolap-meta-raft` 纳入核心 crate 防泄漏检查 | 与第六批 5 个在途切片**零文件交集**，可立即并行 |

---

## 2. 子切片 S1-F4：行存 `RowServingCache` 整段页填充优化与缓存指标接入 `/metrics`

- **负责角色**：存储引擎工程师
- **主责模块 / 文件**：
  - `crates/ferrolap-storage-row/src/cache.rs`
  - `crates/ferrolap-storage-row/src/snapshot.rs`（`load_pk_indexes_cached` 命中 / 未命中统计）
  - `crates/ferrolap-storage-row/src/lib.rs`
  - `crates/ferrolap-common/src/ops_metrics.rs`（新增行存缓存指标快照与 Prometheus 渲染，确保 `ferrolap-session` / `ferrolap-http` 绝不依赖 `ferrolap-storage-row`）
  - `crates/ferrolap-server/src/lib.rs`（构造 `RowFormat` 时将进程 `Arc<OpsMetrics>` 注入 `RowServingCache`；该处经 `Engine::open_with_ops` 的存储构造闭包创建 `RowFormat`，闭包只接收 `Arc<SnapshotCache>`（`ferrolap-session/src/lib.rs:439-445`），但闭包定义在 server 侧，可捕获外层 `ops` 的克隆，因此**不改 `ferrolap-session`**）
  - `crates/ferrolap-storage-row/tests/s1f4_row_cache_metrics.rs`（新增测试）
- **不触碰项（非目标）**：
  - 不修改 `crates/ferrolap-storage-row/src/handle.rs`（S1-F3 的主要改动文件）；`snapshot.rs` 与 `lib.rs` 与在途 S1-F3 同文件触点见 §2.2。
  - 不新增配置键（缓存容量继续使用 `ROW_PK_INDEX_CACHE_ENTRIES` / `ROW_PAGE_CACHE_ENTRIES` 内部常量）。
  - 不改动 `RowSegmentV0` / `PkIndexV0` 磁盘编码格式。

### 2.1 设计要点与接口

1. **整段页填充优化（`cache.rs:153-168`）**：
   - `RowServingCache::load_page` 命中页缓存时直接返回并累加 `page_hits`；
   - 未命中时累加 `page_misses`，执行一次 `get_object` + `decode_row_segment`，先校验 `page` 下标合法（越界返回 `ErrorKind::Internal`），然后当页缓存容量 `> 0` 时，按页序将其他页写入缓存（不超过页缓存容量上限，避免大段单次把全部容量冲刷后反而把请求页挤出），最后写入请求页 `page` 使其处于 LRU 最热端并返回。
   - 若单段页数大于页缓存容量 `cap`，仅缓存以 `page` 为终点（或包含 `page` 在内）的至多 `cap` 页，保证请求页一定留存在缓存中。
2. **缓存指标数据结构与依赖解耦**：
   - 在 `ferrolap-storage-row/src/cache.rs` 新增公开结构体 `RowCacheMetrics`（`pk_index_hits`、`pk_index_misses`、`pk_index_entries`、`pk_index_capacity`、`page_hits`、`page_misses`、`page_entries`、`page_capacity`，均为 `u64`），提供 `RowServingCache::metrics(&self) -> RowCacheMetrics`。
   - 在 `ferrolap-common::OpsMetrics` 增加行存缓存计数记录方法（`record_row_pk_index_cache_hit/miss`、`record_row_page_cache_hit/miss`、`set_row_cache_gauges(pk_entries, pk_cap, page_entries, page_cap)`），由 `OpsMetrics::render()` 统一随 `/metrics` 输出以下带 `# TYPE` 的 Prometheus 系列：
     - `ferrolap_row_pk_index_cache_hits_total`（counter）
     - `ferrolap_row_pk_index_cache_misses_total`（counter）
     - `ferrolap_row_pk_index_cache_entries`（gauge）
     - `ferrolap_row_pk_index_cache_capacity`（gauge）
     - `ferrolap_row_page_cache_hits_total`（counter）
     - `ferrolap_row_page_cache_misses_total`（counter）
     - `ferrolap_row_page_cache_entries`（gauge）
     - `ferrolap_row_page_cache_capacity`（gauge）
   - `RowServingCache` 持有可选 `Option<Arc<OpsMetrics>>`（新增 `RowServingCache::with_ops_metrics`，保留既有 `new` / `with_capacities` 签名兼容单测），每次命中 / 未命中 / 插入 / 淘汰同步更新 `OpsMetrics`。未注入 `OpsMetrics` 时静默仅更新本地原子计数。
   - 该方案下 `ferrolap-session` 与 `ferrolap-http` 无需依赖 `ferrolap-storage-row`，完全符合 `scripts/check-deps.sh`。

### 2.2 触点与并行顺序

- 与开发中 **S1-F3** 不共用 `handle.rs`，但 S1-F3 分支在 `ferrolap-storage-row/src/snapshot.rs`（追加 `RowSegmentRef` / `row_segment_entries`）与 `lib.rs`（新增 `mod prune;`）有改动，S1-F4 同样触及这两个文件，**存在同文件触点**，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交；与评审中 **S1-E3** 在 `ferrolap-server/src/lib.rs` 有 1 处构造注入触点，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。
- 与本批 **S1-L4** 在 `ferrolap-common/src/ops_metrics.rs` 有同文件触点（各自追加独立方法与渲染段），后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 2.3 测试验收标准（S1-F4）

1. 构造含 4 页的 `RowSegment`：首次经 `load_page` 依次读取 4 页，底层对象存储 `GET` 计数必须为 `1`（而非 `4`），且 `page_misses == 1`、`page_hits == 3`。
2. 当页缓存容量 `cap = 2` 且段含 4 页时，读取第 3 页后 `page_entries <= 2` 且第 3 页再次读取命中（`GET` 不增加）。
3. 容量为 `0` 时，每次 `load_page` 与 `get_pk_index` 均记 `miss`、`entries == 0`、`capacity == 0`。
4. `GET /metrics` 输出全部 8 个 `ferrolap_row_*_cache_*` 系列及对应 `# TYPE` 行；进程尚未挂接引擎时输出全零不报错。
5. 既有 `s1f1_row_serving_cache` 与 `ferrolap-storage-row` 全量单测、`scripts/check-deps.sh` 零回归。

---

## 3. 子切片 S1-C3：`ferrolap-meta-raft` 动态成员变更与 Raft 集群状态导出

- **负责角色**：分布式元数据工程师
- **主责模块 / 文件**：
  - `crates/ferrolap-meta-raft/src/node.rs`
  - `crates/ferrolap-meta-raft/src/network.rs`（`NodeAddrs::remove`）
  - `crates/ferrolap-meta-raft/src/client.rs`（`MetaClient::set_endpoints` 与 redirect 端点记住）
  - `crates/ferrolap-meta-raft/src/lib.rs`（导出新类型）
  - `crates/ferrolap-meta-raft/tests/s1_c3_membership.rs`（新增集群动态变更集成测试）
- **不触碰项（非目标）**：
  - 不修改 `ferrolap-server`、`ferrolap-http` 与 `ferrolap-query/src/distributed/`（与评审中 S1-E3 完全解耦）。
  - 不涉及 `TxnManager::prepare` / Issue #110（2PC）。
  - 不引入新依赖、不新增用户可见配置键。

### 3.1 设计要点与接口

1. **安全两步动态成员变更（`node.rs`）**：
   - 在 `ferrolap-meta-raft` 内新增专用强类型错误枚举 `MembershipError`（不改动 `ferrolap-catalog::MetaError`）：
     - `MembershipError::NotLeader(LeaderHint)`：在非 leader 节点上发起成员变更时返回，携带已知 `LeaderHint`；
     - `MembershipError::InvalidArgument(String)`：空投票集、移除最后一名投票者或非法地址等入参错误；
     - `MembershipError::Unavailable(String)`：Raft 已关闭或网络不可达；
     - `MembershipError::Internal(String)`：其他内部错误。
   - 新增 `MetaNode::add_learner(&self, id: u64, addr: String, blocking: bool) -> Result<(), MembershipError>`：校验 `addr` 非空（否则返回 `MembershipError::InvalidArgument`），先将 `(id, addr)` 写入 `self.addrs`（网络层需要地址才能向新 learner 复制），再调用 `self.raft.add_learner(id, BasicNode { addr }, blocking)`。**失败回滚**：调用失败（含 `MembershipError::NotLeader`）时，若该 `id` 原先不在地址簿则从 `self.addrs` 删除，若原先已有地址则恢复原地址；但若失败后本地 metrics 的 learner / voter 集合中已包含该 `id`，则保留地址，避免影响已生效的成员。
   - 新增 `MetaNode::change_membership(&self, voters: BTreeSet<u64>, retain: bool) -> Result<(), MembershipError>`：校验 `voters` 非空（空集合返回 `MembershipError::InvalidArgument`），调用 `self.raft.change_membership(voters, retain)`；当 `retain == false` 时，变更提交后从 `self.addrs` 清理已移除节点（保留仍在投票集或 learner 集中的节点）。
   - 新增便捷封装 `MetaNode::promote_or_add_voter(&self, id: u64, addr: String) -> Result<(), MembershipError>`（先 `add_learner(..., true)` 追平日志 / 快照，再基于当前 voters 并入 `id` 调用 `change_membership(..., false)`）与 `MetaNode::remove_voter(&self, id: u64) -> Result<(), MembershipError>`（校验移除后投票集非空，否则返回 `MembershipError::InvalidArgument`）。
2. **地址簿与客户端端点刷新**：
   - `NodeAddrs`（`network.rs:31-51`）新增 `pub async fn remove(&self, id: u64)`。
   - `MetaClient`（`client.rs:47-88`）将 `endpoints` 改为受 `Mutex<Vec<String>>` 保护，新增 `pub async fn set_endpoints(&self, endpoints: Vec<String>) -> ferrolap_common::Result<()>`（空列表保持原值并返回 `ErrorKind::InvalidArgument`），并在收到新 `LeaderHint.addr` 时自动去重并入已知端点列表，确保老节点下线后客户端仍可自动路由到新成员。现有客户端在连接失败或 RPC 失败时会从本次尝试列表移除该地址（`client.rs:90-128`）；改为 `Mutex<Vec<String>>` 后，这类移除只作用于本次调用克隆出的副本，不回写 `endpoints`，不会永久删掉已知端点。
3. **只读集群状态与指标快照**：
   - 新增公开枚举 `RaftRole { Leader, Follower, Candidate, Learner, Shutdown }` 与结构体 `RaftClusterStatus`：
     - `node_id: u64`
     - `role: RaftRole`
     - `current_term: u64`
     - `current_leader: Option<u64>`
     - `last_log_index: Option<u64>`
     - `last_applied_index: Option<u64>`
     - `voters: Vec<u64>`（升序）
     - `learners: Vec<u64>`（升序）
   - 提供 `MetaNode::cluster_status(&self) -> RaftClusterStatus`，从 `self.raft.metrics().borrow().clone()` 只读构造，不阻塞写入路径，为后续接入 `/metrics` 或运维命令提供稳定数据结构。

### 3.2 触点与并行顺序

- 严格收敛在 `ferrolap-meta-raft` 内，**可立即开工**。
- 与评审中 **S1-E3** 基本零冲突；若在 `ferrolap-meta-raft/src/lib.rs` 有少量导出行触点，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 3.3 测试验收标准（S1-C3）

1. **3 节点扩容至 5 节点**：先写入含日志与快照触发的数据，依次加入节点 4、5（`promote_or_add_voter`），验证 `cluster_status().voters == [1, 2, 3, 4, 5]`、新节点线性一致读回全部历史键。
2. **5 节点缩容回 3 节点**：移除节点 4、5（`remove_voter`）并停机，验证剩余 3 节点正常选举、读写正常，且被移除节点已从 `NodeAddrs` 清理。
3. **故障节点替换**：3 节点集群停掉 1 个 follower（节点 3），在 leader 上先 `remove_voter(3)` 再 `promote_or_add_voter(4, addr4)`，验证新节点 4 追平后集群恢复 3 节点容错（再停 1 节点仍可线性一致读写）。
4. **边界与错误类别**：在 follower 上调用 `add_learner` / `change_membership` 返回 `MembershipError::NotLeader`（含正确 `LeaderHint`），且该失败调用前后 `NodeAddrs` 内容不变（无残留脏地址）；空投票集或移除唯一投票者返回 `MembershipError::InvalidArgument`；`MetaClient::set_endpoints(vec![])` 返回 `ErrorKind::InvalidArgument`。
5. **状态快照**：`role` 是节点本地状态，分别断言 leader 节点 `cluster_status().role == RaftRole::Leader`、每个 follower 节点 `cluster_status().role == RaftRole::Follower`（learner 节点为 `RaftRole::Learner`）；集群级字段 `current_term`、`current_leader`、`voters`、`learners` 在各节点间一致；`last_applied_index` 在等待复制追平后各节点一致。
6. 回归：既有 `s1_c2_cluster`、`openraft_suite`、`raft_sm_persist`、`append_chunking` 全部通过。

---

## 4. 子切片 S1-L4：Stream Load `Content-Encoding` 显式校验、导入阶段指标接线与 `enclose` 冲突收口

- **负责角色**：数据接入工程师
- **主责模块 / 文件**：
  - `crates/ferrolap-http/src/stream.rs`
  - `crates/ferrolap-load/src/options.rs`
  - `crates/ferrolap-load/src/execute.rs`
  - `crates/ferrolap-common/src/ops_metrics.rs`（原则上不改；只复用既有 `record_load_phase` 与 `add_load_volume`，不新增系列、不改系列名与标签）
  - `crates/ferrolap-http/src/stream.rs` 单测与 `crates/ferrolap-server/tests/s1l4_stream_load_hardening.rs`
- **不触碰项（非目标）**：
  - 不修改 `crates/ferrolap-query/src/files.rs` 与 `crates/ferrolap-load/src/csv.rs`（避免与开发中 S1-L3 冲突）。
  - 不实现 gzip / zstd 解压（本批不修改 `ferrolap-http/Cargo.toml` 依赖清单；后续若需压缩导入另行立项）。
  - 不引入 `datafusion` / `rdkafka` / `aes-gcm`，不触碰 `where` / `columns` 表达式 / 2PC / `merge_type` / `delete`（继续坚守 `data-ingestion.md` D5 / D13）。

### 4.1 设计要点与接口

1. **`Content-Encoding` 显式校验（`ferrolap-http/src/stream.rs`）**：
   - 在 `stream_load` 认证通过之后、预留 label / 事务之前，读取 HTTP 请求头 `content-encoding`（可能出现多个值，按逗号分隔并做 ASCII 大小写折叠）：
     - 缺失、空值或全部为 `identity`：放行，行为与现有完全一致；
     - 存在任何非 `identity` 值（如 `gzip`、`deflate`、`br`、`zstd`）或包含非有效 ASCII 文本：立即拒绝，返回 HTTP 200 JSON `LoadResponse::not_started("", "Content-Encoding '<value>' is not supported")`（`status = "Fail"`），记录 `OpsMetrics::record_load_request(LoadJob::StreamLoad, LoadStatus::Fail)`，绝不把压缩字节静默交给 CSV / JSON 解码器，也不预留事务或占用并发槽位。
2. **Stream Load 阶段耗时与吞吐指标接线（`execute.rs` + `stream.rs` + `ops_metrics.rs`）**：
   - 在 `LoadResponse` 或配套内部统计（不改变对外 JSON 字段，保证 Stream Load HTTP 响应契约 100% 兼容）记录三个阶段的耗时：`read_duration`（读流与解码）、`write_duration`（写段与刷对象存储）、`commit_duration`（事务提交与发布）。
   - 在 `ferrolap-http/src/stream.rs` 完成 `run_stream_load` 后调用既有 `OpsMetrics::record_load_phase(LoadJob::StreamLoad, LoadPhase::Read / Write / Commit, elapsed)`（`ferrolap-common/src/ops_metrics.rs:358`，目前生产路径零调用），写入既有直方图 `ferrolap_load_duration_seconds{job_kind,phase}`。
   - **复用既有导入系列，不新增系列**：行数、过滤行数与字节数经既有 `OpsMetrics::add_load_volume(job, total_rows, filtered_rows, null_converted_rows, bytes)`（`ops_metrics.rs:332`，目前生产路径零调用）累加到既有 counter（`ops_metrics.rs:506-517`，标签均为 `job_kind`）：
     - `ferrolap_load_rows_total{job_kind="stream_load"}`：累加响应体 `number_loaded_rows`（实际写入行数）；
     - `ferrolap_load_filtered_rows_total{job_kind="stream_load"}`：累加响应体 `number_filtered_rows`；
     - `ferrolap_load_bytes_total{job_kind="stream_load"}`：累加响应体 `load_bytes`；
     - `null_converted_rows` 本切片传 `0`，`ferrolap_load_null_converted_rows_total` 保持现状。
   - 标签统一使用 M6 冻结的 `job_kind`（取值 `stream_load` / `insert` / `files`），不引入 `job` 标签，不新增 `ferrolap_load_rows_loaded_total` 等同义系列，避免 `/metrics` 出现重复或同义系列。
   - 仅当事务已启动并产出 `status = "Success"` 的响应时累加对应行数与字节数；`Label Already Exists`、失败响应、鉴权失败或校验失败前不累加脏数据。
3. **Stream Load `enclose == column_separator` 冲突收口（`ferrolap-load/src/options.rs`）**：
   - 补齐 S1-L3 留待另行裁定的 Stream Load 侧一致性：在 `parse_load_headers` 解析 CSV 方言后，若 `enclose` 为 `Some(byte)` 且 `column_separator` 为单字节 `[byte]`（含未显式指定 `column_separator` 时的默认 `\t`），返回 `ErrorKind::InvalidArgument`（明确提示 `enclose` 不得与 `column_separator` 相同），在预留 label 与开启事务之前失败。
   - 多字节 `column_separator` 与单字节 `enclose` 的既有合法组合不受影响。

### 4.2 触点与并行顺序

- 与开发中 **S1-L3**（`files.rs` / `csv.rs`）**零冲突，可立即并行开发**。
- 与本批 **S1-F4** 均在 `ferrolap-common/src/ops_metrics.rs` 新增独立指标段，后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。

### 4.3 测试验收标准（S1-L4）

1. `PUT /api/{db}/{table}/_stream_load` 带 `Content-Encoding: gzip`（及 `Content-Encoding: br`、`gzip, identity`）返回 HTTP 200 JSON `Status = "Fail"`，`Message` 含不支持说明，不写入任何数据，不占用或泄漏 label（相同 label 改用 `identity` 重试成功）。
2. 不带 `Content-Encoding` 或带 `Content-Encoding: identity` / `IDENTITY` 正常导入。
3. 成功执行一次含正常行与过滤行（在 `max_filter_ratio` 内）的 Stream Load 后，`GET /metrics` 中 `ferrolap_load_duration_seconds_count{job_kind="stream_load",phase="read"}`、`ferrolap_load_duration_seconds_count{job_kind="stream_load",phase="write"}`、`ferrolap_load_duration_seconds_count{job_kind="stream_load",phase="commit"}` 均 `>= 1`；`ferrolap_load_rows_total{job_kind="stream_load"}`、`ferrolap_load_filtered_rows_total{job_kind="stream_load"}`、`ferrolap_load_bytes_total{job_kind="stream_load"}` 的增量分别等于本次响应体的 `number_loaded_rows`、`number_filtered_rows`、`load_bytes`；`/metrics` 中不出现 `ferrolap_load_rows_loaded_total`、`ferrolap_load_rows_filtered_total` 或 `job=` 标签，既有系列各只出现一次。
4. Stream Load 同时传 `enclose: ,` 与 `column_separator: ,`（以及 `enclose: \t` 配合默认分隔符）返回 `ErrorKind::InvalidArgument`（HTTP 200 `Status = "Fail"`）且不预留 label。
5. 既有 `ferrolap-load`、`ferrolap-http` 与 `s1l1_stream_load_pk` 回归测试全部通过。

---

## 5. 子切片 S1-P1：`information_schema.views` 目录补齐与 `check-deps.sh` 门禁扩展

- **负责角色**：协议与工程基础工程师
- **主责模块 / 文件**：
  - `crates/ferrolap-catalog/src/catalog.rs`（`CatalogStore::list_views`）
  - `crates/ferrolap-query/src/information_schema.rs`（新增 `views` 虚拟视图）
  - `crates/ferrolap-session/src/information_schema_tests.rs` / `jdbc_metadata_coverage_tests.rs`（补充验收）
  - `scripts/check-deps.sh`（本地依赖方向门禁补齐 `ferrolap-meta-raft`）
- **不触碰项（非目标）**：
  - **严格跳过 `COM_STMT_RESET`**（继续保持 1047 / 08S01）。
  - 不修改 `.github/` 工作流、不改根 `Cargo.toml` / `Cargo.lock` / `deny.toml`。
  - 不改变 `CREATE VIEW` / `DROP VIEW` 持久化边界（当前进程内内存视图按原样经 `list_views` 暴露）。

### 5.1 设计要点与接口

1. **`CatalogStore::list_views`（`crates/ferrolap-catalog/src/catalog.rs`）**：
   - 在 `CatalogStore` trait 新增带默认实现的方法：
     `async fn list_views(&self, _db: DbId) -> Result<Vec<StoredView>> { Ok(Vec::new()) }`
   - 在 `MetaCatalogStore` 中实现 `list_views(db)`：返回指定库下全部 `StoredView`，按视图名 ASCII 小写序稳定排序，与 `list_tables` 排序语义一致。
2. **`information_schema.views`（`crates/ferrolap-query/src/information_schema.rs`）**：
   - 将 `"views"` 加入 `VIRTUAL_VIEW_NAMES`（保持按字母序排列：`columns`、`key_column_usage`、`referential_constraints`、`schemata`、`statistics`、`table_constraints`、`tables`、`views`）。
   - 列定义严格对齐 MySQL 标准 `information_schema.views`（全部 `Utf8`，非空列按标准标定）：
     - `table_catalog`（`"def"`）
     - `table_schema`（数据库名）
     - `table_name`（视图名）
     - `view_definition`（`StoredView::query`，`crates/ferrolap-catalog/src/ddl.rs:196`）
     - `check_option`（`"NONE"`）
     - `is_updatable`（`"NO"`）
     - `definer`（`""`）
     - `security_type`（`"DEFINER"`）
     - `character_set_client`（`"utf8mb4"`）
     - `collation_connection`（`"utf8mb4_general_ci"`）
   - 同步纳入：
     - `SHOW TABLES FROM information_schema` 包含 `views`；
     - `DESC information_schema.views` / `SHOW COLUMNS FROM information_schema.views` 与 `information_schema.columns` 逐列一致；
     - `information_schema.tables` 中出现 `information_schema.views`（`TABLE_TYPE = 'VIEW'`），且用户经 `CREATE VIEW` 创建的视图同时出现在 `information_schema.views` 与 `information_schema.tables`（`TABLE_TYPE = 'VIEW'`）中（当前 `information_schema` 注册只收集 `list_tables`，用户视图不在其中，属新增行为，只改 `information_schema.tables`）；
     - **用户库的 `SHOW TABLES` / `SHOW FULL TABLES` 保持现状**（`ferrolap-session/src/lib.rs:2436-2449` 只列 `list_tables`，不列视图），本切片不改；是否让用户库 `SHOW TABLES` 列出视图另行裁定，不在本批范围。
   - 行序：按 `(table_schema, table_name)` 升序稳定输出。
3. **本地依赖门禁扩展（`scripts/check-deps.sh`）**：
   - 在 `is_forbidden_impl`（`scripts/check-deps.sh:27-34`）中补充 `"ferrolap-meta-raft"`，确保 `ferrolap-session`、`ferrolap-query`、`ferrolap-sql`、`ferrolap-catalog`、`ferrolap-storage-api`、`ferrolap-load` 均不得直接或传递依赖 `ferrolap-meta-raft`（仅允许装配层 `ferrolap-server` 依赖），巩固 S1-C2 / S1-C3 / S1-E3 后的分层边界。

### 5.2 触点与并行顺序

- 与第六批全部 5 个在途切片以及本批其余 4 个切片**零文件交集，可立即并行开发与独立合入**。

### 5.3 测试验收标准（S1-P1）

1. 无用户视图时，`SELECT * FROM information_schema.views` 返回 0 行且 10 列 schema 完整；大小写不敏感查询 `INFORMATION_SCHEMA.VIEWS` 等效。
2. `CREATE VIEW v1 AS SELECT ...` 后，`SELECT table_schema, table_name, view_definition, is_updatable FROM information_schema.views` 准确返回 `v1` 及其定义（`view_definition` 等于 `StoredView::query`），`information_schema.tables` 中 `v1` 的 `table_type = 'VIEW'`；`DROP VIEW v1` 与 `DROP DATABASE` 后视图随即从 `information_schema.views` 消失。
3. `SHOW TABLES FROM information_schema` 包含 `views`；用户库中 `CREATE VIEW v1` 后，`SHOW TABLES` 与 `SHOW FULL TABLES` 的结果与本切片之前一致（不列出 `v1`）；`DESC information_schema.views`、`SHOW FULL COLUMNS FROM information_schema.views` 与 `SELECT column_name FROM information_schema.columns WHERE table_schema = 'information_schema' AND table_name = 'views'` 列名与顺序完全一致。
4. `COM_STMT_RESET` 仍返回 1047 / 08S01，不受影响。
5. 运行 `scripts/check-deps.sh`（默认 feature 与 `--all-features`）全部通过，且新增对 `ferrolap-meta-raft` 的隔离检查生效。

---

## 6. 并行排布与推进顺序总表

| 角色 | 本批切片 | 文档位置 | 零新依赖 | 与第六批在途触点 | 建议开工顺序 |
| --- | --- | --- | --- | --- | --- |
| **存储引擎工程师** | **S1-F4**（行存缓存整段页填充与 `/metrics` 指标） | 本文 §2 | 是 | 不改 `handle.rs`；与 S1-F3 在 `snapshot.rs`、`lib.rs` 有同文件触点；`ferrolap-server/src/lib.rs` 1 处与 S1-E3 同文件（后合入方 merge `main`，只追加新提交） | S1-F3 收尾后**立即开工** |
| **分布式元数据工程师** | **S1-C3**（Raft 动态成员变更与集群状态导出） | 本文 §3 | 是 | 零冲突（收敛在 `ferrolap-meta-raft`；仅 `lib.rs` 导出可能触点） | **立即开工**（S1-E3 已送评审） |
| **查询引擎工程师** | **M9-7A**（Iceberg `$history` / `$manifests` / `$files`） | `m9-iceberg-slice-7.md` §2 | 是 | **零冲突**（M9-6A 已合入；不碰 S1-E8 的 `distributed_sql.rs`） | S1-E8 收尾后**立即开工** |
| **数据接入工程师** | **S1-L4**（Stream Load `Content-Encoding` 校验、阶段指标接线与 `enclose` 收口） | 本文 §4 | 是 | **零冲突**（不碰 `files.rs` 与 `csv.rs`） | S1-L3 收尾后（或并行）**立即开工** |
| **协议与工程基础工程师** | **S1-P1**（`information_schema.views` 与 `check-deps.sh` 扩展） | 本文 §5 | 是 | **零冲突** | **立即开工** |

冲突解决统一规则：任意两分支触及同一文件时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

---

## 7. 暂缓项、显式排除项与待审批依赖表

### 7.1 暂缓项与显式排除项

| 项 | 分类 | 排除 / 暂缓原因 |
| --- | --- | --- |
| **Issue #101**（M4-08 性能环境与每日任务） | 显式跳过 | 涉及待批准独立资源与每日任务，不在零成本开发切片范围 |
| **Issue #110**（多表 / 目录 2PC，`TxnManager::prepare`） | 严格排除 | 既有硬约束，`TxnManager::prepare` 保持 `Unsupported` |
| **Issue #121**（PQ-RES-01 正式机型 RSS 复测） | 显式跳过 | 依赖待批准正式机型资源 |
| **Issue #126**（M4-01 测试计划文档回写） | 显式跳过 | 独立文档跟进项，不纳入开发切片 |
| **`COM_STMT_RESET`** | 严格跳过 | 已延期，继续返回 MySQL 1047 / 08S01 |
| **`DphypJoinReorder`** | 严格排除 | 不在本阶段切片范围 |
| **S1-E4**（跨节点 Arrow Flight Exchange） | 暂缓（待依赖审批） | 需 S1-E3 合入且 `arrow-flight = "=59.3.3"` 获批 |
| **Stream Load `columns` 表达式与 `where`** | 暂缓（待清单变更审批） | 需为 `ferrolap-load` 新增 `datafusion` 依赖项 |
| **`FILES()` 读 S3** | 暂缓（待依赖审批） | 需 `aes-gcm` 审批与 Secret 方案 |
| **Routine Load（Kafka）** | 暂缓（待依赖审批） | 需 `rdkafka` 审批 |
| **M9 HTTPS/TLS 与 `credential` OAuth2** | 暂缓（待依赖审批） | 需 `hyper-rustls` + `rustls` 审批；`credential` 单独配置继续返回 `Unsupported` |
| **Stream Load gzip / zstd 解压** | 暂缓 | 需 `ferrolap-http` 新增解压依赖项；本批先通过 S1-L4 显式拒绝防止静默损坏 |
| **Iceberg v1、嵌套类型、外部表写入** | 既有排除 | 既有裁定不变 |
| **行存部分 Compaction、行表非主键列统计、二级索引、行列混存** | 暂缓 | 属后续里程碑 |

### 7.2 后续待审批依赖表（本批均不使用）

| 所属项 | 候选 crate | 建议 pin | 许可证 | 用途 | 当前状态 |
| --- | --- | --- | --- | --- | --- |
| S1-E4 | `arrow-flight` | `=59.3.3`（与 `arrow` 精确同版本） | Apache-2.0 | 跨节点数据面 Exchange | **未批准** |
| `FILES()` 读 S3 | `aes-gcm` | `=0.11.1`（workspace 已预留，未进 `Cargo.lock`） | Apache-2.0 OR MIT | Secret 信封加密 | **未批准** |
| Routine Load | `rdkafka` | `=0.39.0`（workspace 已预留，未进 `Cargo.lock`） | MIT | Kafka 客户端（可选 feature） | **未批准** |
| Stream Load 表达式 / `where` | `datafusion`（`ferrolap-load` 新增依赖项，非新 crate） | `=55.3.0`（workspace 现有 pin） | Apache-2.0 | 表达式求值 | **未批准**（需清单变更审批） |
| HTTPS/TLS（M9 外部目录） | `hyper-rustls` + `rustls`（及根证书 crate） | 审批时按与 `hyper = "=1.13.1"` 兼容的版本确定 | Apache-2.0 / MIT / ISC | HTTPS 访问 | **未批准** |

---

## 8. 架构裁定

1. **S1-F4 缓存指标归口 `OpsMetrics`（已裁定）**：行存 `RowServingCache` 的 8 个 Prometheus 系列经 `ferrolap-common::OpsMetrics` 统一输出，由 `ferrolap-server` 注入，`ferrolap-session` 与 `ferrolap-http` 绝不依赖 `ferrolap-storage-row`。
2. **S1-F4 整段页填充容量保护（已裁定）**：`load_page` 未命中时一次解码整段并批量填充页缓存，但单次填充页数受页缓存容量 `cap` 上限约束，且请求页最后写入以确保位于 LRU 热端、不被同段其他页挤出。
3. **S1-C3 动态成员变更两步协议与独立错误类型（已裁定）**：`add_learner` 先写地址簿、失败时回滚本次写入（除非该节点已出现在本地成员集合中）；客户端端点更新方法统一命名为 `MetaClient::set_endpoints`，调用内的失败地址移除只作用于副本；`role` 为节点本地状态，状态快照验收分别断言各节点自身角色，只要求集群级字段一致；新增投票节点必须先经 `add_learner(..., true)` 追平日志 / 快照，再 `change_membership` 切换投票集；成员变更错误使用 `ferrolap-meta-raft::MembershipError`（不改动 `ferrolap-catalog::MetaError`），空投票集或移除最后一名投票者返回 `MembershipError::InvalidArgument`，非 leader 调用返回 `MembershipError::NotLeader`。
4. **S1-L4 `Content-Encoding` 与 `enclose` 边界（已裁定）**：`PUT /api/{db}/{table}/_stream_load` 遇到非 `identity` 的 `Content-Encoding` 时，在预留 label / 事务之前直接返回 HTTP 200 `LoadStatus::Fail` 明确报错，绝不静默丢弃；Stream Load 中单字节 `column_separator` 与 `enclose` 相同返回 `ErrorKind::InvalidArgument`，与 `FILES()`（S1-L3）口径统一。
5. **S1-L4 响应契约不变、复用既有导入系列（已裁定）**：Stream Load 阶段耗时与行数 / 字节数仅上报至 `OpsMetrics`（`/metrics`），不新增或变更 Stream Load HTTP JSON 响应字段；指标复用既有 `ferrolap_load_rows_total`、`ferrolap_load_filtered_rows_total`、`ferrolap_load_bytes_total` 与直方图 `ferrolap_load_duration_seconds`，标签统一为 `job_kind`，不新增系列、不改系列名；`ferrolap_load_rows_total` 累加 `number_loaded_rows`。
6. **S1-P1 `information_schema.views` 与门禁边界（已裁定）**：`CatalogStore::list_views` 提供默认空实现以保持 trait 向后兼容；`information_schema.views` 按 MySQL 10 列定义输出，`view_definition` 取 `StoredView::query`，并同步体现在 `SHOW TABLES FROM information_schema`、`DESC`、`information_schema.tables` 与 `information_schema.columns`；用户视图同时列入 `information_schema.tables`（`TABLE_TYPE = 'VIEW'`），用户库的 `SHOW [FULL] TABLES` 保持现状不列视图；`scripts/check-deps.sh` 新增 `ferrolap-meta-raft` 隔离规则且仅本地运行，不接入 `.github/`。
7. **排除项与配置键约束（已裁定）**：Issue #101、#110、#121、#126、`COM_STMT_RESET`、`DphypJoinReorder` 继续严格排除；本批零新增用户可见配置键、零新增第三方 crate，没有需要 Wei 决定的本批未决项（后续待审批依赖列于 §7.2，本批不使用）。
