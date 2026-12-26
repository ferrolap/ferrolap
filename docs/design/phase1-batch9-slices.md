# Ferrolap 阶段 1 第九批并行切片设计

- **基线提交**：`origin/main` `dec8c7e`（含 #237 S1-F3、#238 S1-C3、#239 S1-E8、#240 M9-7A、#241 S1-P1、#242 S1-L4、#243 第八批设计、#244 S1-F4）。本文所有代码路径与行号均按 `dec8c7e` 核实。
- **配套 M9 设计**：`docs/design/m9-iceberg-slice-9.md`（子切片 **M9-9A**）
- **在途分支核实（截至 `dec8c7e`）**：
  - **S1-E3**（第六批控制面）：`phase1/s1-e3-multi-node-control-plane`（工作树 `/workspace/ferrolap-phase1-s1-e3`，HEAD `d4d9675`，第四轮评审修复已完成并合并了 `dec8c7e`，**尚未合入 `main`**）。
  - **S1-E4 阶段 A**（第八批 Arrow Flight 数据面）：`phase1/s1-e4-flight-exchange`（工作树 `/workspace/ferrolap-s1-e4-flight-exchange`，HEAD `70cf3c4`，已提交阶段 A 实现，**尚未合入 `main`**）。
  - **S1-L6**（第八批 Secret 信封加密与 `FILES()` 读 S3）：`feat/s1-l6-secret-s3`（工作树 `/workspace/ferrolap-s1-l6-secret-s3`，HEAD `17dd7db`，**尚未合入 `main`**）。
  - **M9-8A**（第八批 Iceberg HTTPS/TLS 与 OAuth2）：`feat/m9-8a-https-oauth2`（工作树 `/workspace/ferrolap-m9-8a-https-oauth2`，HEAD `4988500`，**尚未合入 `main`**）。
  - **S1-L3**（第六批 `FILES()` CSV 方言选项）：`feat/s1-l3-files-csv-options`（工作树 `/opt/ferrolap/wt/s1-l3-files-csv-options`，HEAD `fa9dcc7`，**已在途、尚未合入 `main`**）。
  - **S1-L5**（第八批 Stream Load 表达式与 `where`）：`feat/s1-l5-stream-load-expr`（工作树 `/opt/ferrolap/wt/s1-l5-stream-load-expr`，HEAD `48d7506`，**已在途、尚未合入 `main`**）。
  - **S1-L7**（第八批 Kafka Routine Load）：`feat/s1-l7-routine-load-kafka`（工作树 `/opt/ferrolap/wt/s1-l7-routine-load-kafka`，HEAD 仍为 `dec8c7e`，尚无提交，工作树内有未提交改动，**尚未合入 `main`**）。
  - 在途分支与本批切片的同文件触点见 §8.1。M9-8A 工作树当前 HEAD 已推进到 `365bf67`（`4988500` 之后的测试修复），相对 `4988500` 另改了 `crates/ferrolap-sql/src/ddl.rs` 等文件。
- **硬约束**：
  - **零新增第三方 crate**，不修改 `Cargo.toml`、`Cargo.lock`、`deny.toml` 与 `.github/`；**不新增全局配置键**，超时与重试阈值一律采用内部常量。
  - **零成本与零外部服务依赖**：所有自动化测试均在进程内或本地 mock 完成，不申请付费机器。
  - **严格排除**：`serde_json` 升级、gzip/zstd 解压库、Issue #101、Issue #110（`TxnManager::prepare` 2PC）、Issue #121、Issue #126（已于 2026-12-25 合入，当前 `origin/main` 为 `a20424a`，本批不重复安排）、`COM_STMT_RESET`、`DphypJoinReorder`、Iceberg v1、嵌套类型、外部表写入。
  - **冲突解决统一规则**：任意两分支触及同一文件时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

**实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**

下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。

| 切片 / 事项 | 当前状态 |
| --- | --- |
| S1-F5 HSAP v1 热缓存点查本地基准与回归套件 | main 上已合入，尚未发布：#253（`4d1d2c6`） |
| S1-E9 `REPLACE INTO` 真 UPSERT 与点查补齐 | main 上已合入，尚未发布：#248（`0f03680`）；行存 DML 全列类型字面量修复 #280、一元负号修复 #292；部分列 `UPDATE` 为待决定（W-5） |
| S1-C4 `ferrolap-meta-raft` 指标接入与 `MetaClient::watch` 切主自动续订 | main 上已合入，尚未发布：#275（`a030d86`）；后续优化跟踪 #277 |
| S1-P2 `SHOW COMPUTE NODES` 与 `GET /api/cluster/status` | main 上已合入，尚未发布：#269（`4ec76ee`） |
| S1-L8 `INSERT ... WITH LABEL` 与 `SHOW LOAD` | main 上已合入，尚未发布：#290（`75e98c0`） |
| M9-9A（配套文档 `m9-iceberg-slice-9.md`） | main 上已合入，尚未发布：#279（`6ad7fac`）；decimal 分区值修复 #293、pyiceberg 互通测试 #283 |
| 前置：S1-E3、S1-L3、S1-L5、M9-8A、S1-E4 阶段 A | main 上已合入，尚未发布：#247、#246、#254、#249、#250 |
| 前置：S1-L6、S1-L7 | main 上已合入，尚未发布：#289（`e3d9901`）、#288（`050c0c1`） |
| S1-E4 阶段 B | main 上已合入，尚未发布：#294（`c059368`） |
| `ferrolapd` 多节点 Raft 装配 | 部分落地：#247 已让 `ferrolap-server` 依赖 `ferrolap-meta-raft` 并新增内部 `cluster` 模块；用户可见的 `[cluster]` 配置键仍未新增 |
| 暂缓项 | #101、#121、#110（2PC）、`COM_STMT_RESET`、`DphypJoinReorder`，以 `docs/process/project-conventions.md` §10.1 为准 |
| 待决定项 | W-1 至 W-5 均为待 Wei 决定（§10） |

---

## 1. 阶段 1 未交付能力深度盘点

对照 `docs/design/phase1-standalone-mvp.md`（重点 §2.3、§5.6、§7）、`docs/design/data-ingestion.md`（§1.8、§5.6）、`docs/test/benchmarks.md`（§2.6、§6.3）、第 1–8 批切片设计文档与 `dec8c7e` 真实代码，逐项核实以下 5 类关键问题。

### 1.1 S1-E4 阶段 B 核实

- **核实结果**：`git log origin/main` 确认 S1-E3（#231 第六批）**尚未合入 `main`**，当前停留在本地工作树 `/workspace/ferrolap-phase1-s1-e3`（`d4d9675`）；S1-E4 阶段 A 停留在 `/workspace/ferrolap-s1-e4-flight-exchange`（`70cf3c4`），其中 `crates/ferrolap-query/src/distributed/flight_exchange.rs` 已实现独立 Flight 服务端、连接池客户端与回环测试，但尚未接线到 `grpc_dispatcher.rs` 与 `ferrolap-server/src/cluster.rs`。
- **处理方式**：由于前置 S1-E3 尚未合入，**不重复单开新编号**；S1-E4 阶段 B 继续按 `docs/design/phase1-batch8-slices.md` §2.1 执行：待 S1-E3 与 S1-E4 阶段 A 先后合入 `main` 后，由分布式元数据 / 查询引擎工程师直接将 `main` merge 进分支完成阶段 B 接线（`distributed/mod.rs` 导出、`grpc_dispatcher.rs` 跨节点 shuffle 切到 `FlightExchangeClient`、`ferrolap-server/src/cluster.rs` 写入 `NodeAddrs::flight` 并补齐 3 元数据 + 2 计算节点端到端测试）。

### 1.2 Stream Load 2PC 与 Issue #110 边界核实

- **Issue #110 真实范围**（经 `gh issue view 110 -R ferrolap/ferrolap` 核实）：
  - 标题：《阶段 1：2PC 的 `prepare` / `commit_prepared` / `rollback` 与 `pending` 编码》。
  - 裁定：阶段 1 同时引入 `prepare` / `commit_prepared` / `rollback`；catalog 接收存储侧的不透明 `pending` 字节；`prepared_deadline` 按 A-10 执行。
- **代码与设计核实**：
  - `docs/design/data-ingestion.md:217,827-835`（P-10 / A-10）明确规定：阶段 1 Stream Load 两阶段提交以 `/api/transaction/{begin,load,prepare,commit,rollback}` 事务接口为准，`two_phase_commit: true` 请求头亦建立在同一套 `TxnManager` 之上；其实现要求 `TxnManager::prepare(h, pending)` 写入 `TxnState::Prepared`（含 `pending` 与 `prepared_deadline`）、`commit_prepared` 基于 `PREPARED` 字节推进 `Committer::commit`、`recover_on_startup` 保留未过期 `PREPARED`、`reap_expired` 回滚超时 `PREPARED`，以及 GC 通过 `TxnManager::prepared_manifests(table)` 保护已 precommit 但尚未 commit 的数据文件与 Manifest。
  - `crates/ferrolap-catalog/src/txn.rs:365,410-420` 当前 `TxnManager::prepare` 明确返回 `ErrorKind::Unsupported`，`prepared_manifests` 恒返回空集合；第 4、7、8 批设计均据此将 Stream Load 2PC 与 #110 一并排除。
- **结论（本批不排入，是否解除 #110 排除待 Wei 决定）**：**单表 Stream Load 2PC 无法安全地绕开 `TxnManager::prepare` 与 Issue #110**。若在导入层另起一套状态机模拟单表 precommit：
  1. 进程重启后 `MetaTxnManager::recover_on_startup` 会中止普通 `PREPARE` 事务，无法保留已 precommit 状态；
  2. 后台 GC 仅认 `TxnManager::prepared_manifests` 与 `TableHead` 可达集合，导入层私有 precommit 文件会在宽限期后被误删，造成提交后数据损坏；
  3. 破坏“所有写入通道与行/列存共用同一套 `TxnManager`”的架构硬约束，本质上等同于变相突破 #110 排除规则。
  因此**本批不排入 Stream Load 2PC**，在 §10“待 Wei 决定的事项”中列出可选方案与代价，等待 Wei 明确是否解除 #110 排除。

### 1.3 HSAP v1 必达项核实

对照 `docs/design/phase1-standalone-mvp.md` §2.3 / §5.6 与 `docs/test/benchmarks.md` §2.6 / §6.3：

1. **PK 等值与 `IN` 走 `PointLookupExec`**：
   - **已交付部分**：#198（S1-B）已在 `crates/ferrolap-query/src/pk_lookup.rs:15-100`、`point_lookup_exec.rs:25` 与 `catalog.rs:655-668` 实现单列 PK 等值、复合 PK 全列等值与单列 PK `IN (...)`（含去重与忽略 `NULL`）短路构造 `PointLookupExec`，调用 `PointLookup::lookup`。
   - **核实缺口（3 处）**：
     - `pk_lookup.rs:46-55` 遇到**残余非主键谓词**（如 `WHERE id = 1 AND status = 'paid'`）直接返回 `Ok(None)` 回退全表扫描；
     - `pk_lookup.rs:46-54` 拒绝**复合主键等值 + `IN`**（如 `WHERE k1 = 1 AND k2 IN (10, 20)`）回退全表扫描；
     - `crates/ferrolap-session/src/distributed_sql.rs:407-436` 的 `classify_scan` 未排除主键等值点查。该缺口只在分布式运行时声明支持行可见性扫描时出现：主键 / 唯一键行表仅当已注入的 `SegmentBatchReader::supports_row_visibility()` 为 `true` 时才进入分布式路径（`distributed_sql.rs:260-273`），默认实现返回 `false`（`crates/ferrolap-query/src/distributed/compute.rs:44-46`），此时会静默回退单机。在支持行可见性的运行时上开启分布式 SQL 后，对 `Int64` 主键行表的 `SELECT * FROM pk_t WHERE id = 1` 会被劫持为 `DistPlan::Scan` 分布式全表扫描而非走 `PointLookupExec`。
   - **处理方式**：排入本批 **S1-E9** 一次性补齐。

2. **按 PK 的 UPSERT 与 DELETE**：
   - **已交付部分**：#198（S1-B）在 `crates/ferrolap-session/src/dml.rs:28-60` 实现按主键 `UPDATE`（`TxnKind::Upsert` / `WriteSource::Upsert`）与 `DELETE`（支持主键 `=` 与单列 `IN`，`TxnKind::Delete` / `WriteSource::Delete`）；#222（S1-L1）实现主键表 Stream Load 写入（`InsertOnly`，重复键报 `AlreadyExists` / 1062）。
   - **核实缺口（1 处，另有 1 项待决）**：
     - **缺少 SQL 真 UPSERT**（不存在则插入、存在则按主键覆盖）：`crates/ferrolap-query/src/insert.rs:67` 直接对 `insert.replace_into` 返回 `ErrorKind::Unsupported`，而 `dml.rs` 的 `UPDATE` 对不存在或已删除的键影响 0 行（`s1b_pk_dml_tests.rs:238`），因此目前尚无一条 SQL 能完成“插入或覆盖”语义的按主键 UPSERT；
     - **`UPDATE` 不支持部分列赋值（不纳入本批，待 Wei 决定）**：`dml.rs:420-427` 强制要求 `SET` 列出全部非主键列，否则返回 `ErrorKind::Unsupported`。第五批 `phase1-batch5-slices.md:168`、`:219` 与第六批 `phase1-batch6-slices.md:37`、`:237` 均写明部分列更新“另行裁定是否纳入阶段 1”，此后没有找到裁定；阶段 1 既有口径是全行写入（PRD `prd.md:215` 为按键的全行 UPSERT）。因此本批保持现状，是否纳入阶段 1 列入 §10 **W-5**，状态为**待 Wei 决定**。
   - **语法现状**：当前 `REPLACE INTO` 无法解析。`FerrolapDialect::dialect()` 在非 DDL 语句上返回 `FerrolapDialect` 自身（`crates/ferrolap-sql/src/lib.rs:156-163`），而 `sqlparser = "=0.62.0"` 的 `parse_replace` 只在 `MySqlDialect` 或 `GenericDialect` 下接受 `REPLACE`，否则报 `Unsupported statement REPLACE`；`docs/reference/sql/dml.md:185` 的实测结果同样是 1064 / 42000 `sql parser error: Unsupported statement REPLACE ...`。PRD `prd.md:215` 写明全行 UPSERT“具体语法待详细设计”。
   - **处理方式**：排入本批 **S1-E9**，在 `crates/ferrolap-sql/src/lib.rs` 的解析入口补上 `REPLACE INTO` 语法支持，并在 `dml.rs` 中实现 `REPLACE INTO <pk_table> ... VALUES ...` 真 UPSERT。`REPLACE INTO` 是 S1-E9 的**建议语法**（理由见 §11 第 3 条），不是已有裁定。`UPDATE` 保持既有全列 `SET` 行为。

3. **热缓存点查 SLO**：
   - **文档目标**（`docs/test/benchmarks.md` §2.6、§6.3.3，单计算节点 + 对象存储、`c6a.4xlarge` 16 vCPU / 32 GiB 口径、1,000 万窄行、100 万工作集、32 并发 Prepared Statement、serving 缓存命中率 ≥ 99%、窗口内远端 GET = 0）：
     - 单点 `WHERE pk = ?`：p50 ≤ 2 ms，**p99 ≤ 10 ms**，p999 ≤ 30 ms（软目标 QPS ≥ 10,000）；
     - 批量 `IN 100`：p50 ≤ 8 ms，**p99 ≤ 40 ms**，p999 ≤ 80 ms；
     - 批量 `IN 1000`：p50 ≤ 30 ms，**p99 ≤ 150 ms**，p999 ≤ 300 ms。
   - **核实缺口**：#220（S1-F1）与 #244（S1-F4）已完成行存 serving 缓存、冷段整段页填充与 `/metrics` 指标（已在临时工作树实测 `s1f4_row_cache_metrics` 7 项测试全过），但仓库尚无 `benches/` 目录，也无任何点查延迟百分位、命中率 ≥ 99% 与零对象存储 GET 的验收套件。
   - **处理方式**：拆成两层——(a) 正式 `c6a.4xlarge` 1,000 万行硬门槛归属付费机型资源，继续列为“待 Wei 决定”（关联 #101/#121）；(b) **零成本本地热缓存点查基准与回归验收套件**排入本批 **S1-F5**，立刻验证热路径零底层 GET、命中率 ≥ 99%、`EXPLAIN` 含 `PointLookupExec` 并输出 p50/p95/p99/p999。

### 1.4 M9 Iceberg 第八切片之后剩余项核实

- 在排除 Iceberg v1、嵌套类型与外部表写入的前提下，核实仍有 4 项独立可交付能力（REST `/v1/config` 前缀发现、规范字面量类型 `decimal(P,S)` / `fixed[L]`、元数据表 `DESC` / `SHOW COLUMNS`、`$partitions` 只读元数据表），已单列为独立文档 `docs/design/m9-iceberg-slice-9.md`（子切片 **M9-9A**）。
- 其余低优先级项（REST 多级命名空间、`$entries` / `$all_data_files` / `$all_manifests`、外部表分布式扫描）暂缓至后续批次。

### 1.5 其他阶段 1 零成本缺口核实

1. **`INSERT ... WITH LABEL` 与 `SHOW LOAD`**：`docs/design/data-ingestion.md:180` 将 `INSERT ... WITH LABEL`（U7）列为阶段 1 I5 交付项，`crates/ferrolap-catalog/src/txn.rs:385` 已预留 `TxnManager::by_label` 供 `SHOW LOAD` 使用，但 `ferrolap-session/src/insert.rs:106` 仍硬编码 `label: None`，且无 `SHOW LOAD` 命令。→ 排入本批 **S1-L8**。
2. **`ferrolap-meta-raft` 指标接入与 `watch` 切主重连**：`crates/ferrolap-common/src/ops_metrics.rs:239` 无 Raft 元数据指标系列；`crates/ferrolap-meta-raft/src/client.rs:308-348` 的 `MetaClient::watch` 在节点下线/切主断流后直接报错，不自动从 `last_revision + 1` 切换端点续订。→ 排入本批 **S1-C4**。
3. **只读集群节点与状态观测入口**：`crates/ferrolap-catalog/src/node.rs:1-100` 已定义 `NodeRegistry` / `NodeInfo` / `NodeAddrs`，`crates/ferrolap-http/src/lib.rs:375-388` 当前仅有 `/api/health`、`/metrics`、`_stream_load`、`_load_error_log`、`_compact`，缺少面向运维的 `SHOW COMPUTE NODES` SQL 命令与 `GET /api/cluster/status` HTTP 只读端点。→ 排入本批 **S1-P2**。
4. **`ferrolapd` 进程级多节点 Raft 装配**：`crates/ferrolap-server/Cargo.toml` 当前只依赖 `ferrolap-meta-local`，尚未接入 `ferrolap-meta-raft` 与多节点启动配置（需要新增 `[cluster]` 配置键，且依赖 S1-E3 的 `cluster.rs` 合入）。→ 暂缓至下一批（S1-E3 + S1-E4 阶段 B 合入后统一收口）。

---

## 2. 子切片 S1-F5（存储引擎工程师）：HSAP v1 热缓存点查零成本本地基准与回归套件

- **负责角色**：存储引擎工程师
- **编号与名称**：**S1-F5** — HSAP v1 热缓存点查零成本本地基准与回归验收套件
- **主责模块 / 文件**：
  - `crates/ferrolap-storage-row/tests/s1f5_point_lookup_hot_cache_slo.rs`（新文件：存储层计数 `ObjectStore` 包装器 + 确定性窄行主键表数据生成器 + 热缓存点查 SLO 回归与延迟分位数统计）
  - `crates/ferrolap-session/tests/s1f5_hsap_point_lookup_e2e.rs`（新文件：经 `EmbeddedSession` 的 SQL 端到端热缓存点查回归与 `EXPLAIN` 校验）
- **范围与接口**：
  1. 在测试内构建 `CountingObjectStore<T: ObjectStore>` 包装本地文件系统 / 内存 `ObjectStore`，精确统计测量窗口内的 `get` / `get_opts` / `get_ranges` 调用次数与读取字节数，不修改生产 trait。
  2. 数据模型对齐 `docs/test/benchmarks.md` §2.6.2 窄行主键表（`o_orderkey BIGINT PRIMARY KEY` + 8 个非键标量列，行宽 < 256 B），采用确定性生成器（不引入任何外部基准工具或新 crate）。
  3. 覆盖 3 档负载：单点 `WHERE o_orderkey = ?`、批量 `IN 100`、批量 `IN 1000`（固定种子无重复键，含存在键与缺失键）。
  4. 提供两级运行口径（均用内部常量，不新增配置键）：
     - **默认 CI 回归档**（每次 `cargo test` 自动运行，总耗时 < 5 s）：10,000 行 / 1,000 工作集键 / 预热后 1,000 次单点 + 50 次 IN 100 + 20 次 IN 1000（含 8 路并发任务），硬断言：结果 100% 正确、`OpsMetrics` 行存页缓存与 `PkIndex` 缓存命中率 ≥ 99%、热测量窗口内底层 `ObjectStore` GET 次数严格等于 0、SQL `EXPLAIN` 包含 `PointLookupExec` 且不包含全表 `TableScan`。
     - **本地采样档**（`#[ignore]` 标记，开发机按需手动执行）：100,000 行 / 10,000 工作集键 / 32 路并发，按 `benchmarks.md` §5.1 口径打印 JSON 摘要（p50 / p95 / p99 / p999、QPS、命中率、远端 GET 次数、错误率），供本机性能趋势对比，不作为共享 CI 机器上的硬时间门禁（避免虚拟化抖动误报）。
- **错误类别（`ErrorKind`）**：
  - 严格复用现有 `RowHandle::lookup` 与 `PointLookupExec` 错误语义：跨表快照返回 `ErrorKind::Internal`，投影越界返回 `ErrorKind::Internal`，非法键类型返回 `ErrorKind::InvalidArgument`。
- **不触碰项（非目标）**：
  - 不修改 `ferrolap-storage-row` 生产读写格式、缓存淘汰策略与 `ferrolap-storage-api` trait。
  - 不申请或依赖付费云主机，不新增 `criterion` 等第三方基准 crate，不新增配置键。
- **文件触点与在途合入顺序**：
  - 全部为新增集成测试文件，不修改既有源文件，与在途切片（S1-E3 / S1-E4 / S1-L3 / S1-L5 / S1-L6 / S1-L7 / M9-8A）没有同文件触点，可**立即开工**。
- **验收标准**：
  1. `cargo test -p ferrolap-storage-row --test s1f5_point_lookup_hot_cache_slo` 与 `cargo test -p ferrolap-session --test s1f5_hsap_point_lookup_e2e` 默认全部通过且稳定无抖动。
  2. 热测量窗口内 `CountingObjectStore` 记录的 GET 次数为 `0`，`OpsMetrics::row_cache_snapshot()` 计算的 `PkIndex` 与页缓存命中率均 ≥ 99%。
  3. 端到端测试验证单点 `=`、`IN 100`、`IN 1000`（含混合缺失键）的 `EXPLAIN` 均出现 `PointLookupExec` 且返回行内容与基线完全一致。
  4. `#[ignore]` 采样入口在单机可运行并输出包含 `p50_ms` / `p95_ms` / `p99_ms` / `p999_ms` / `hit_rate` / `remote_gets` 的结构化摘要。

---

## 3. 子切片 S1-C4（分布式元数据工程师）：`ferrolap-meta-raft` 指标接入与 `MetaClient::watch` 切主重连

- **负责角色**：分布式元数据工程师
- **编号与名称**：**S1-C4** — `ferrolap-meta-raft` 可观测指标接入 `/metrics` 与 `MetaClient::watch` 切主自动续订
- **主责模块 / 文件**：
  - `crates/ferrolap-common/src/ops_metrics.rs`（新增 Raft 元数据指标槽位、更新方法与 Prometheus 文本渲染）
  - `crates/ferrolap-meta-raft/src/node.rs`（新增 `MetaNode::publish_metrics(&self, metrics: &OpsMetrics)`）
  - `crates/ferrolap-meta-raft/src/client.rs`（加固 `MetaClient::watch` 断流自动切端续订与指标计数）
  - `crates/ferrolap-meta-raft/tests/s1c4_metrics_watch_reconnect.rs`（新文件：3 节点切主/停机续订与指标验收）
- **范围与接口**：
  1. **`OpsMetrics` 新增 Raft 指标系列**（默认初始值为 0，单机无 Raft 时同样安全渲染零值，与既有行存/Iceberg 指标风格一致）：
     - `ferrolap_meta_raft_role`（gauge，带 `role="leader|follower|learner|candidate|shutdown"` 标签或数值映射：约定采用单系列带 `role` 标签的 0/1 gauge，保持与 `/metrics` 现有标签风格一致）
     - `ferrolap_meta_raft_current_term`（gauge）
     - `ferrolap_meta_raft_last_applied_index`（gauge）
     - `ferrolap_meta_raft_voters` / `ferrolap_meta_raft_learners`（gauge）
     - `ferrolap_meta_raft_watch_reconnects_total`（counter）
  2. **`MetaNode::publish_metrics(&self, metrics: &OpsMetrics)`**：读取已有 `self.cluster_status()`（S1-C3 #238）并原子写入 `OpsMetrics`，供服务端或测试按需刷新，不新增后台线程或配置键。
  3. **`MetaClient::watch` 切主与断流自动续订**：
     - **续订游标（2026-12-26 修订，取代原“`last_delivered_revision + 1` 续订”与“快照重放按 `(key, revision)` 去重”两条规则）**：客户端为每个 watch 流维护以下四种状态之一，只在把事件交付给调用方之后更新：
       - `NotStarted`：尚未交付任何事件。
       - `Snapshotting { snapshot_revision }`：初始为 `WatchStart::InitialSnapshot`，已交付至少一个快照 `Put`，尚未交付 `WatchEvent::Synced`。
       - `Synced { snapshot_revision }`：已交付 `Synced { revision }`，此后尚未交付增量事件。
       - `Incremental { revision, delivered_at_revision }`：最后交付的增量 `Put` / `Delete` 的修订号，以及该修订号下已交付的事件个数。交付修订号相同的下一个事件时计数加 1，修订号变大时重置为 1。
       - 理由：一个写批次和一次多键租约过期都会在**同一修订号**下产生多个事件（`ferrolap-meta-local/src/kv_engine.rs:99-129`、`leases.rs:159-164`），只记录修订号不足以定位断点；快照 `Put` 的修订号是注册时刻的当前修订号（`ferrolap-meta-local/src/watch.rs:100-107`），重新注册后会变化，不能用来对已交付项去重。
     - **`WatchStart::Now` 的首次注册**：调用方传入 `Now` 时，客户端在首次注册前先以线性一致读执行一次 `list(range, limit = 1)`，取返回的 `revision` 记为 `R0`，改用 `WatchStart::FromRevision(R0 + 1)` 注册。这样 `NotStarted` 状态下断流也能无遗漏续订；`R0` 之后、注册之前提交的变更属于调用 `watch` 之后发生的变更，交付给调用方符合 `Now` 的语义。
       - **`list` 失败的处理（2026-12-26 补充）**：该 `list` 视为首次注册的一部分，按下述规则重试，不得退回直接以 `WatchStart::Now` 注册（那样会重新引入 `NotStarted` 断流丢事件的问题）。`Err(MetaError::Unavailable)` 与 `Err(MetaError::Timeout)`（如暂无 Leader、所连节点不可达）按本节的退避参数（起始 `50 ms`，倍增至 `500 ms`，最多 `16` 次）轮换端点重试；重试耗尽后 `watch` 直接返回该错误（`MetaResult<WatchStream>` 的 `Err`），不返回流。其他错误（如 `MetaError::Internal`）不重试，直接返回。`list` 成功之后才注册 watch，因此失败时调用方不会收到任何事件，也不递增 `ferrolap_meta_raft_watch_reconnects_total`。
     - 当底层 `tonic::Streaming` 返回传输错误或异常 EOF 时，按状态处理：
       - `NotStarted`：按调用方初始起点重新注册（`Now` 已在首次注册时换成 `FromRevision(R0 + 1)`；`InitialSnapshot` 重新注册不会产生重复，因为尚未交付任何快照项）。
       - `Synced { snapshot_revision: S }`：以 `WatchStart::FromRevision(S + 1)` 续订。快照已覆盖修订号 `S` 及之前的全部状态。
       - `Incremental { revision: R, delivered_at_revision: n }`：以 `WatchStart::FromRevision(R)`（**包含 `R`**，见 `metadata.md` §1 第 4 条）续订，丢弃新流中前 `n` 个修订号为 `R` 的事件，再继续交付。同一修订号内的事件顺序由状态机按批次内顺序确定性地写入每个副本的事件历史，因此各端点一致。丢弃时逐个比对事件种类与键；若与已交付的不一致，按下面的“需重新同步”处理，不得静默交付，此时交付 `Ok(WatchEvent::Compacted { oldest_available: Revision(R + 1) })` 后结束流。
       - `Snapshotting { snapshot_revision: S }`：**不续订，返回“需重新同步”**。客户端向调用方交付 `Ok(WatchEvent::Compacted { oldest_available: Revision(S + 1) })`，然后结束流，不重连，也不递增 `ferrolap_meta_raft_watch_reconnects_total`。调用方必须丢弃已收到的部分快照，重新调用 `watch(range, WatchStart::InitialSnapshot)` 或全量重读。
     - **为何用 `Compacted` 表示“需重新同步”，而不在客户端补发 `Delete`**：`metadata.md` 已把 `Compacted` 定义为“事件历史不足，调用方须全量重读”，G7 规定做不到不丢时返回 `Compacted`、不静默跳过，现有调用方都已处理该事件。快照中途断流正是“无法从当前位置无损续上”的情形，复用 `Compacted` 不新增 `WatchEvent` 变体，不改 `ferrolap-catalog` 公共类型和 gRPC 线格式。补发 `Delete` 的方案需要客户端缓存已交付快照的键与值，并与新快照逐键比对；补发的 `Delete` 也没有真实的删除修订号，会破坏“事件按修订号递增”的约定，因此不采用。快照阶段通常很短，重新同步的代价可以接受。
       - 本条为架构师裁定，属于 S1-C4 详细设计的实现语义修正，不涉及新依赖、新配置键或阶段范围变更。
     - **客户端合成 `Compacted` 时 `oldest_available` 的取值（2026-12-26 补充）**：统一取“已交付给调用方的最大修订号 + 1”。
       - `Snapshotting { snapshot_revision: S }`：取 `S + 1`。
       - `Incremental { revision: R, .. }` 比对不一致：取 `R + 1`。这同样适用于以 `FromRevision` 或 `Now` 起点、从未有快照 `S` 的流，因为客户端只会在 `Incremental` 状态下发现比对不一致。
       - `NotStarted` 与 `Synced` 状态下断流只会重新注册或以 `FromRevision(S + 1)` 续订，不跳过任何已交付事件，因此不会合成 `Compacted`。
       - 续订后的新流里由服务端发出的 `Compacted` 按原值透传，不改写。
       - 合成值只是诊断信息，不一定是服务端仍能重放的最旧修订号。调用方收到任何 `Compacted` 都必须重新以 `WatchStart::InitialSnapshot` 订阅或全量重读，不得把 `oldest_available` 当作续订起点（见 `metadata.md` §1 第 4 条）。
     - **解码错误不重试**：`decode_watch_msg` 解码失败说明服务端发出了客户端无法理解的消息，重连后大概率重复出现。此类错误不进入续订，直接作为 `Err(MetaError::Internal)` 交付并结束流。只有传输错误和异常 EOF 进入退避续订。
     - 退避参数不变：起始 `50 ms`，指数倍增至上限 `500 ms`，单次断流最多重试 `16` 次，轮换其他可用端点重新调用 `KvApi::watch`。`WatchStart`（`crates/ferrolap-catalog/src/meta.rs:251-258`）只有 `Now`、`FromRevision`、`InitialSnapshot` 三个变体。
     - **压缩以流内事件送达，不是错误**：当 `WatchStart::FromRevision(r)` 的 `r` 不大于已压缩修订号时，服务端在流中发送 `Ok(WatchEvent::Compacted { oldest_available })`（`meta.rs:284-288`；`ferrolap-meta-raft/src/grpc/kv_svc.rs:377` 编码为线格式 `Compacted`，客户端 `decode_watch_msg` 还原为 `WatchEvent::Compacted`），随后结束该流。`MetaError`（`meta.rs:293-320`）没有 `Compacted`，也没有 `InvalidArgument`。
     - 客户端识别方式：对流中每个 `Ok(event)` 做匹配，遇到 `WatchEvent::Compacted { oldest_available }` 时，**原样把该事件交付给调用方，然后结束返回的 `WatchStream`**，不重连、不改用 `InitialSnapshot` 静默重启，避免调用方误判修订号连续性；由调用方决定是否重新做一次全量读取。快照中途断流时客户端自行合成的“需重新同步”事件也是这一形态，调用方按同一方式处理。
     - 流中的 `Err(MetaError)`（例如 `MetaError::Unavailable`、`MetaError::Internal`）按既有语义处理：属于传输层断流的按上述退避规则续订；重试耗尽后把该错误作为流的最后一个元素交付并结束。
     - 每次成功重连调用可选注入的 `OpsMetrics::record_meta_raft_watch_reconnect()`（通过 `MetaClient::with_metrics(Arc<OpsMetrics>)` 注入，保持原构造方法向后兼容）。
- **错误类别（`ErrorKind` / `MetaError`）**：
  - 游标已压缩：不是 `MetaError`，而是流内事件 `Ok(WatchEvent::Compacted { oldest_available })`；客户端交付该事件后结束流，不重试。
  - 快照中途断流：客户端合成 `Ok(WatchEvent::Compacted { oldest_available: Revision(S + 1) })` 后结束流，不重试。
  - 增量续订比对不一致：客户端合成 `Ok(WatchEvent::Compacted { oldest_available: Revision(R + 1) })` 后结束流，不重试。
  - `Now` 起点首次注册前的线性一致 `list` 失败：`Unavailable` / `Timeout` 按退避重试，耗尽后 `watch` 返回该错误；其他错误直接返回。
  - 解码失败：`Err(MetaError::Internal)` 后结束流，不重试。
  - 全部端点耗尽重试上限仍不可达：`Err(MetaError::Unavailable)` 或 `Err(MetaError::Internal)`（含末次传输错误上下文，上层映射 `ErrorKind::Unavailable` / `ErrorKind::Internal`）。
- **不触碰项（非目标）**：
  - 不修改 `ferrolap-meta-raft` 日志格式、`RedbLogStore`、`RedbRaftStateMachine` 持久化编码或 S1-C3 动态成员变更协议。
  - 不将 `ferrolap-meta-raft` 引入 `ferrolap-server/Cargo.toml`（留待 S1-E3 + S1-E4 阶段 B 完成后统一做进程装配）。
  - 不新增依赖、不新增配置键。
- **文件触点与在途合入顺序**：
  - `crates/ferrolap-common/src/ops_metrics.rs` 与 S1-L7 未提交改动同文件；S1-L7 在途改动还涉及 `session/lib.rs`、`ferrolap-sql/src/lib.rs`，S1-C4 不改这两个文件。`ferrolap-meta-raft` 目录不与在途切片同文件。同文件触点由后合入方把 `main` merge 进自己的分支解决，只追加新提交。可**立即开工**。
- **验收标准**：
  1. 3 节点 Raft 集群中，`MetaClient::watch` 在收到初始事件后，强制关闭当前所连节点（包含切主场景），同时向新 Leader 连续写入 20 条 KV；客户端自动切换端点续订并按修订号严格递增收到全部 20 条事件，无遗漏、无重复，`ferrolap_meta_raft_watch_reconnects_total >= 1`。
  2. 以已被压缩的修订号调用 `WatchStart::FromRevision` 时，调用方收到流内事件 `Ok(WatchEvent::Compacted { oldest_available })`，随后流结束；`ferrolap_meta_raft_watch_reconnects_total` 不递增，不触发重连。
  3. 3 节点全部关闭后，`watch` 在有界重试次数内终止并返回错误，不无限挂起。
  4. 调用 `MetaNode::publish_metrics` 后，`OpsMetrics::render()` 输出全部 6 项 `ferrolap_meta_raft_*` 系列，Leader 与 Follower 各自的 `role`、`current_term`、`last_applied_index`、`voters`、`learners` 与 `cluster_status()` 完全一致。
  5. **同一修订号多事件断在中间**：经测试代理 watch，另一客户端执行一次含 3 个 `Put` 的 `write_batch`（同一修订号 `R`）；读到第 1 个事件后切断代理，继续读取，确定性地依次收到其余 2 个事件，且不重复第 1 个；随后写入的事件按修订号递增送达。
  6. **快照中途断流**：预写入至少 3 个键，以 `WatchStart::InitialSnapshot` 订阅，读到第 1 个快照 `Put` 后切断代理，并在断流期间分别做一次写入和一次删除（删除已交付的那个键）。调用方随后收到 `Ok(WatchEvent::Compacted { oldest_available: Revision(S + 1) })`（`S` 为已交付快照项的修订号），流结束，`ferrolap_meta_raft_watch_reconnects_total` 不递增；不得出现重复的快照 `Put`，也不得在没有 `Compacted` 的情况下继续交付。
  7. **`Synced` 之后断流**：以 `InitialSnapshot` 订阅并读到 `Synced { revision: S }` 后切断代理，期间写入 2 条；续订后恰好收到这 2 条，修订号均大于 `S`。
  8. **`Now` 起点未交付即断流**：以 `WatchStart::Now` 订阅，在收到任何事件前切断代理，期间写入 2 条；续订后收到这 2 条，无遗漏。
  9. **解码失败**：服务端（或测试替身）发出无法解码的消息时，调用方收到 `Err(MetaError::Internal)`，流结束，`ferrolap_meta_raft_watch_reconnects_total` 不递增。
  10. **`Now` 起点 `list` 失败**：全部端点不可达时以 `WatchStart::Now` 调用 `watch`，在有界重试后返回 `Err(MetaError::Unavailable)`（或 `Timeout`），不返回流，也不退回直接以 `Now` 注册。

---

## 4. 子切片 S1-E9（查询引擎工程师）：HSAP v1 主键真 UPSERT 与点查补齐

- **负责角色**：查询引擎工程师
- **编号与名称**：**S1-E9** — HSAP v1 主键真 UPSERT（建议语法 `REPLACE INTO`）、残余谓词 / 复合键 `IN` 点查与分布式点查短路
- **主责模块 / 文件**：
  - `crates/ferrolap-query/src/pk_lookup.rs` 与 `crates/ferrolap-query/src/catalog.rs`（点查键提取支持残余非主键谓词与复合主键 `=` + 单列 `IN`）
  - `crates/ferrolap-sql/src/lib.rs`（在 `FerrolapDialect::parse_statement` 中接受语句起始的 `REPLACE INTO`，生成 `replace_into = true` 的 `Statement::Insert`；详见下文第 3 条）
  - `crates/ferrolap-session/src/dml.rs` 与 `crates/ferrolap-session/src/lib.rs`（实现 `REPLACE INTO <pk_table> ... VALUES ...` 真 UPSERT；`UPDATE` 保持既有全列 `SET` 行为，不改 `dml.rs` 的 `UPDATE` 赋值逻辑）
  - `crates/ferrolap-session/src/distributed_sql.rs`（`classify_scan` 排除主键表完整主键等值查询，确保短路走 `PointLookupExec`）
  - 测试：`crates/ferrolap-session/src/s1e9_hsap_upsert_lookup_tests.rs`（新文件，并在 `lib.rs` 声明）
- **范围与接口**：
  1. **点查识别扩展（`pk_lookup.rs` + `catalog.rs`）**：
     - 将 `point_lookup_keys` 升级为从合取谓词列表中**抽取**主键覆盖谓词：
       - 支持**单列主键等值**、**复合主键全列等值**、**单列主键 `IN`**，以及**复合主键（前 N-1 列等值 + 剩余 1 列 `IN`）**（生成笛卡尔展开后的去重键批次，忽略 `NULL`，键数上限为新增的内部常量 `MAX_POINT_LOOKUP_KEYS = 10_000`（当前代码中不存在该常量，由本切片新增，不新增配置键），超限返回 `Ok(None)` 回退扫描）。
       - 允许存在**残余非主键谓词**（如 `WHERE id = 1 AND status = 'paid'`）：`PointLookupExec` 负责按主键短路取回候选行，`TableProvider::supports_filters_pushdown` 对主键覆盖谓词标 `Inexact`（或由 DataFusion 上层 `FilterExec` 对残余谓词执行过滤），确保结果语义 100% 精确且绝不走全表扫描。
       - 若同一主键列出现矛盾等值（如 `id = 1 AND id = 2`），直接生成空键批次短路返回 0 行；若存在 `OR` 等无法保证主键覆盖的谓词，返回 `Ok(None)` 回退扫描。
  2. **`UPDATE` 保持全列写入（不在本切片范围）**：
     - 不实现部分列 `UPDATE`。`SET` 未列出全部非主键列时，继续按 `dml.rs:420-427` 返回 `ErrorKind::Unsupported`；禁止修改主键列、仅支持字面量赋值、键不存在或已删除时影响 0 行等既有行为不变。
     - 部分列 `UPDATE` 是否纳入阶段 1 见 §10 **W-5**（**待 Wei 决定**）。
  3. **SQL 真 UPSERT（建议语法 `REPLACE INTO`，`ferrolap-sql/src/lib.rs` + `dml.rs` + `session/lib.rs`）**：
     - **语法支持（新增）**：在 `FerrolapDialect::parse_statement`（`crates/ferrolap-sql/src/lib.rs:165` 起）的开头增加一处拦截：仅当语句起始记号是关键字 `REPLACE` 且紧随其后的记号是关键字 `INTO` 时，消费 `REPLACE` 记号，调用 `parser.parse_insert(replace_token)`，并在结果为 `Statement::Insert` 时把 `replace_into` 置为 `true`。
       - 不切换方言：不把非 DDL 语句的 `dialect()` 改为 `MySqlDialect`，也不临时置位 `parsing_ddl`，因此 `INSERT IGNORE`、`INSERT` 的 `LOW_PRIORITY` / `DELAYED` 等仍按现状不被接受。
       - 只拦截 `REPLACE INTO`：`REPLACE` 后不是 `INTO` 的语句不拦截，继续走默认解析并保持现状报错；`CREATE OR REPLACE VIEW` 以 `CREATE` 开头，不受影响。
       - 解析结果仍经过 `ddl::validate_sql`；该校验当前只拒绝 `overwrite`，不拒绝 `replace_into`。
       - 解析测试：`REPLACE INTO t VALUES (1)` 解析成功且 `replace_into == true`；`INSERT IGNORE INTO t VALUES (1)`、单独的 `REPLACE t VALUES (1)` 仍返回解析错误。
     - 在 `EmbeddedSession` 中对 `Statement::Insert(insert)` 且 `insert.replace_into == true` 的语句路由至 `dml.rs` 的 `replace_into`：
       - 仅对 `KeysType::PrimaryKeys | KeysType::UniqueKeys` 且 `Orientation::Row` 的表开放；列存 Duplicate 表或外部目录表返回 `ErrorKind::Unsupported`。
       - 支持 `REPLACE INTO tbl [(col1, col2, ...)] VALUES (...), (...)`（字面量行，省略可空列或带默认值列按表定义补齐，缺少非空无默认值列或缺少主键列返回 `ErrorKind::InvalidArgument`；`REPLACE INTO ... SELECT ...` 本批暂不支持，返回 `ErrorKind::Unsupported`）。
       - 同一语句中出现重复主键时，按写入顺序保留**最后一行**（与整批 UPSERT 语义一致），以 `TxnKind::Upsert` + `WriteSource::Upsert` 提交，不存在的键直接插入、已存在的键覆盖为新行，返回总写入行数。
       - 复用现有 `TxnManager` / `Committer` 与语句级快照，遵守 read-your-writes。
  4. **分布式模式下主键点查短路（`distributed_sql.rs`）**：
     - 该短路针对的是运行时声明支持行可见性扫描（`supports_row_visibility()` 为 `true`）时主键 / 唯一键行表会进入分布式路径的情形（`distributed_sql.rs:260-273`）；默认运行时返回 `false`，本就回退单机。
     - 在 `classify_scan` 中，若目标表为 `PrimaryKeys | UniqueKeys` 行表且 `WHERE` 谓词恰好构成完整主键等值条件（对单列 `Int64` 主键即 `table.primary_key.len() == 1 && table.columns[col].id == table.primary_key[0]`），返回 `Ok(None)` 交由单机规划器短路执行 `PointLookupExec`，不走分布式全表扫描。
- **错误类别（`ErrorKind`）**：
  - `REPLACE INTO` 用于列存 Duplicate 表、外部表或 `SELECT` 源：`ErrorKind::Unsupported`；
  - `REPLACE INTO` 缺主键列、缺非空列、列数不匹配或字面量类型转换失败：`ErrorKind::InvalidArgument`；
  - `UPDATE` 修改主键列或 `SET` 含非常量表达式：`ErrorKind::Unsupported`；
  - 表 / 库不存在：`ErrorKind::TableNotFound` / `ErrorKind::DatabaseNotFound`。
- **不触碰项（非目标）**：
  - 不修改 `ferrolap-storage-row` 存储格式、索引结构或提交协议。
  - 不实现部分列 `UPDATE`（待 Wei 决定，见 §10 W-5），不实现 `INSERT ... ON DUPLICATE KEY UPDATE` 复杂表达式语法或通用多行 `UPDATE`（无主键条件）。
  - 不放开 `REPLACE INTO` 以外的其他当前不支持语句，不把非 DDL 语句整体切换到 `MySqlDialect`。
  - 不触碰 `ferrolap-query/src/distributed/`（S1-E3 / S1-E4 在途改动位于该目录）。
- **文件触点与在途合入顺序**：
  - 同文件触点：`crates/ferrolap-session/src/lib.rs` 与 S1-L3（`fa9dcc7`）、S1-L6（`17dd7db`）、S1-L7（未提交改动）以及本批 S1-L8、S1-P2 同文件；`crates/ferrolap-sql/src/lib.rs` 与 S1-L6（`17dd7db`）、S1-L7（未提交改动）以及本批 S1-L8、S1-P2 同文件。`session/lib.rs` 在 `Statement::Insert` 分支前加 `if insert.replace_into` 一处分派。上述触点均由后合入方把 `main` merge 进自己的分支解决，只追加新提交。可**立即开工**。
- **验收标准**：
  1. **残余谓词点查**：`SELECT * FROM orders WHERE id = 7 AND status = 'paid'` 的 `EXPLAIN` 含 `PointLookupExec`（不含全表 `TableScan`），命中且满足残余谓词返回 1 行，不满足残余谓词返回 0 行。
  2. **复合主键 `=` + `IN` 点查**：复合主键 `(tenant_id, order_id)` 表执行 `SELECT * FROM t WHERE tenant_id = 1 AND order_id IN (10, 20, NULL, 10)`，`EXPLAIN` 含 `PointLookupExec`，准确返回去重后的匹配行。
  3. **`UPDATE` 保持全列写入**：对多列主键表执行 `UPDATE t SET status = 'shipped' WHERE id = 7` 且 `SET` 未列出全部非主键列时，仍返回 `ErrorKind::Unsupported`；`SET` 列出全部非主键列时行为与现状一致。
  4. **`REPLACE INTO` 解析**：经 `ferrolap_sql::parse_statements` 解析 `REPLACE INTO t VALUES (1, 'a')` 成功，得到 `replace_into == true` 的 `Statement::Insert`；`INSERT IGNORE INTO t VALUES (1, 'a')` 与 `REPLACE t VALUES (1, 'a')` 仍返回解析错误。
  5. **真 UPSERT（`REPLACE INTO`）**：向空主键表执行 `REPLACE INTO t VALUES (1, 'a', 10), (2, 'b', 20)` 成功插入 2 行；再执行 `REPLACE INTO t VALUES (1, 'a2', 11), (3, 'c', 30)`，键 1 被覆盖为 `('a2', 11)`、键 3 被新增、键 2 不受影响，同会话点查立即读到最新值（read-your-writes）；同批次重复键 `(4, 'x', 1), (4, 'y', 2)` 最终保留 `('y', 2)`；对列存 Duplicate 表执行 `REPLACE INTO` 返回 `ErrorKind::Unsupported`。
  6. **分布式点查短路**：使用声明支持行可见性扫描（`supports_row_visibility()` 返回 `true`）的分布式运行时，并启用 `enable_in_process_distributed_sql` 后，对 `Int64` 主键行表执行 `SELECT * FROM pk_t WHERE id = 1`，`distributed_ok` 不递增，结果正确且 `EXPLAIN` 走 `PointLookupExec`；无 `WHERE` 的 `SELECT * FROM pk_t` 仍正常走分布式路径（`distributed_ok` 递增）。

---

## 5. 子切片 S1-L8（数据接入工程师）：`INSERT INTO ... WITH LABEL` 幂等导入与 `SHOW LOAD`

- **负责角色**：数据接入工程师
- **编号与名称**：**S1-L8** — `INSERT INTO ... WITH LABEL` 幂等标签导入与 `SHOW LOAD` 事务状态查询
- **主责模块 / 文件**：
  - `crates/ferrolap-sql/src/lib.rs` 与 `crates/ferrolap-sql/src/ddl.rs`（支持 `INSERT INTO <tbl> WITH LABEL <label> [(cols)] VALUES|SELECT ...` 与 `SHOW LOAD [FROM|IN <db>] [WHERE LABEL = '<label>']` 解析）
  - `crates/ferrolap-session/src/insert.rs`（将解析到的可选 `label` 写入 `BeginTxn.label`，走既有 `MetaTxnManager` label 预占与冲突检测）
  - `crates/ferrolap-session/src/show.rs` 与 `crates/ferrolap-session/src/lib.rs`（实现 `SHOW LOAD`，通过 `TxnManager::by_label` 与 `MetaStore` 事务前缀只读扫描返回导入事务状态）
  - 测试：`crates/ferrolap-session/tests/s1l8_insert_label_show_load.rs`（新文件）
- **范围与接口**：
  1. **`INSERT INTO ... WITH LABEL`（对齐 `data-ingestion.md` §1.8 U7）**：
     - 语法：`INSERT INTO [db.]table WITH LABEL <ident_or_string> [(col1, ...)] VALUES ... | SELECT ...`。
     - label 校验：既有规则只拒绝空 label（`crates/ferrolap-catalog/src/txn.rs:181-188` 拒绝空串；`crates/ferrolap-load/src/options.rs:167-175` 先 trim 再拒绝空串），没有长度和字符集限制。本切片**新增**以下规则：非空、长度 ≤ 128 字节、仅允许 ASCII 字母数字与 `_` / `-` / `.`，否则返回 `ErrorKind::InvalidArgument`。该新增规则只作用于 `INSERT ... WITH LABEL`，不改 `ferrolap-load` 与 `MetaTxnManager` 的既有校验。
     - 传入 `BeginTxn { label: Some(label), .. }`：同一库内重复使用已 `VISIBLE` 或在途 `PREPARE` 的 label 时，由 `MetaTxnManager` 返回 `ErrorKind::AlreadyExists`（携带既有 `txn_id` 与状态信息），实现幂等去重；已 `ABORTED` 的 label 按 `MetaTxnManager` 既有规则允许重试复用。
  2. **`SHOW LOAD`**：
     - 语法：`SHOW LOAD [FROM|IN <db>] [WHERE LABEL = '<label>']`（省略 `FROM` 时使用当前会话数据库，无当前库返回 `ErrorKind::DatabaseNotFound`）。
     - 指定 `WHERE LABEL = '...'` 时直接调用 `TxnManager::by_label(db_id, label)` 返回 0 或 1 行；未指定 `WHERE` 时扫描 `txns/` 前缀按 `db_id` 过滤并按 `txn_id` 降序返回最近最多 `200` 条（内部常量 `SHOW_LOAD_MAX_ROWS = 200`）导入类事务（`TxnKind::Insert` / `StreamLoad` / `Files`）。
     - 输出列（固定 7 列）：`TxnId (Int64)`、`Label (Utf8)`、`State (Utf8)`（`PREPARE` / `PREPARED` / `VISIBLE` / `ABORTED`）、`Kind (Utf8)`、`TableId (Int64)`、`Message (Utf8)`、`CreatedAtMs (Int64)`。
- **错误类别（`ErrorKind`）**：
  - label 非法（空串、超长或含非法字符）：`ErrorKind::InvalidArgument`；
  - 同库重复使用已存在/在途 label：`ErrorKind::AlreadyExists`；
  - 未选库且未指定 `FROM <db>` 或库不存在：`ErrorKind::DatabaseNotFound`；
  - `SHOW LOAD` 带不支持的 `WHERE` 条件（如 `LIKE` / 复合表达式）：`ErrorKind::Unsupported`。
- **不触碰项（非目标）**：
  - 不修改 `TxnManager::prepare` 与 2PC（严格排除 #110）。
  - 不触碰 `ferrolap-load` 源码（S1-L3、S1-L5、S1-L6 在途分支与 S1-L7 未提交改动都涉及 `ferrolap-load`）。
  - 不修改 `ferrolap-http` 的 Stream Load 路由。
- **文件触点与在途合入顺序**：
  - 数据接入工程师排期建议：先完成在途 **S1-L6** 收尾，再按既有第八批与第六批优先级推进 **S1-L3** / **S1-L5** / **S1-L7**，随后或穿插推进 **S1-L8**。
  - 与在途分支的同文件触点：`crates/ferrolap-sql/src/lib.rs` 与 `crates/ferrolap-sql/src/ddl.rs` 同 S1-L6（`17dd7db`），`ferrolap-sql/src/lib.rs` 同 S1-L7（未提交改动），`ddl.rs` 同 M9-8A 当前 HEAD `365bf67`；`crates/ferrolap-session/src/lib.rs` 同 S1-L3（`fa9dcc7`）、S1-L6（`17dd7db`）、S1-L7（未提交改动）。
  - 本批内部：`ferrolap-sql/src/lib.rs` 与 `session/lib.rs` 同 S1-E9、S1-P2；`session/show.rs` 同 S1-P2、M9-9A。
  - 后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。
- **验收标准**：
  1. `INSERT INTO d.t WITH LABEL batch_001 VALUES (1, 'a')` 成功提交，再执行同 label 的 `INSERT INTO d.t WITH LABEL batch_001 VALUES (2, 'b')` 返回 `ErrorKind::AlreadyExists` 且表内仍只有 1 行。
  2. 不同数据库使用相同 label 互不冲突；前一次 `WITH LABEL` 因类型/NOT NULL 失败回滚为 `ABORTED` 后，同 label 可成功重试。
  3. `SHOW LOAD FROM d WHERE LABEL = 'batch_001'` 返回 1 行且 `State = 'VISIBLE'`；无 `WHERE` 的 `SHOW LOAD FROM d` 同时列出通过 HTTP Stream Load 与 `INSERT WITH LABEL` 产生的事务，按 `TxnId` 降序排列。
  4. 非法 label（空串、含空格或超 128 字节）在 `begin` 之前即返回 `ErrorKind::InvalidArgument`。

---

## 6. 子切片 S1-P2（协议与工程基础工程师）：`SHOW COMPUTE NODES` 与 `GET /api/cluster/status` 运维观测

- **负责角色**：协议与工程基础工程师
- **编号与名称**：**S1-P2** — `SHOW COMPUTE NODES` SQL 命令与 `GET /api/cluster/status` 只读集群状态接口
- **主责模块 / 文件**：
  - `crates/ferrolap-sql/src/lib.rs`（解析 `SHOW COMPUTE NODES`，沿用 `ShowExternalCatalogs` 同类轻量化 `ParsedStatement::ShowComputeNodes` 模式）
  - `crates/ferrolap-session/src/lib.rs` 与 `crates/ferrolap-session/src/show.rs`（实现 `SHOW COMPUTE NODES`：通过既有 `NodeRegistry::list_nodes` 读取 `MetaStore` 中的全部节点记录，按 `node_id` 升序返回）
  - `crates/ferrolap-http/src/lib.rs` 与 `crates/ferrolap-http/src/cluster.rs`（新文件：实现 `GET /api/cluster/status`，复用 `Engine` 的 `MetaStore` 与 `NodeRegistry`，只读返回 JSON）
  - 测试：`crates/ferrolap-http/src/cluster.rs` 单元测试与 `crates/ferrolap-session/tests/s1p2_show_compute_nodes.rs`（新文件）
- **范围与接口**：
  1. **`SHOW COMPUTE NODES`**：
     - 输出列（固定 9 列，按 `NodeId` 升序）：`NodeId (Int64)`、`State (Utf8)`（取 `NodeState` 的实际变体名 `Joining` / `Active` / `Draining` / `Decommissioned`，见 `crates/ferrolap-catalog/src/node.rs:115-124`；没有 `Dead`）、`Roles (Utf8)`（如 `metadata,compute` / `compute`）、`RpcAddr (Utf8)`、`FlightAddr (Utf8)`、`MysqlAddr (Utf8)`、`HttpAddr (Utf8)`、`CpuCores (Int32)`、`MemoryBytes (Int64)`。
     - 单机默认未注册分布式节点时正常返回 0 行（空结果集），不报错。
  2. **`GET /api/cluster/status`**：
     - 引擎尚未就绪（启动早期绑定阶段）时返回 HTTP `503 Service Unavailable`（与 `GET /api/health` 口径一致）；就绪后返回 HTTP `200 OK` 与 `application/json`：
       ```json
       {
         "status": "ok",
         "active_compute_nodes": 2,
         "total_nodes": 2,
         "distributed_sql_enabled": true,
         "nodes": [
           {
             "node_id": 1,
             "state": "Active",
             "roles": { "metadata": true, "compute": true },
             "addrs": { "rpc": "...", "flight": "...", "mysql": "...", "http": "..." },
             "resources": { "cpu_cores": 8, "memory_bytes": 17179869184, "cache_bytes": 4294967296 }
           }
         ]
       }
       ```
     - 仅做只读查询，不暴露任何凭据或 Secret，不修改 `MetaStore`。
- **错误类别（`ErrorKind`）**：
  - 底层 `MetaStore` 读取失败：映射 `ErrorKind::Unavailable` / `ErrorKind::Internal`（HTTP 侧返回 `503` / `500` JSON 错误体）；
  - `GET /api/cluster/status` 使用非 `GET` 方法：Axum 默认 `405 Method Not Allowed`；
  - 启动未就绪：HTTP `503 Service Unavailable`。
- **不触碰项（非目标）**：
  - 不新增集群写操作 API（如踢出节点、手动切主），不引入认证变更（沿用 `/api/health` 与 `/metrics` 的只读观测端点定位，不含敏感信息）。
  - 不引入 `ferrolap-meta-raft` 依赖到 `ferrolap-http` 或 `ferrolap-server`（保持 `scripts/check-deps.sh` 依赖隔离）。
  - 不涉及 `COM_STMT_RESET`。
- **文件触点与在途合入顺序**：
  - 与在途分支的同文件触点：`crates/ferrolap-sql/src/lib.rs` 同 S1-L6（`17dd7db`）、S1-L7（未提交改动）；`crates/ferrolap-session/src/lib.rs` 同 S1-L3（`fa9dcc7`）、S1-L6（`17dd7db`）、S1-L7（未提交改动）；`crates/ferrolap-http/src/lib.rs` 同 S1-L3（`fa9dcc7`）、S1-L5（`48d7506`）。
  - 本批内部：`ferrolap-sql/src/lib.rs` 与 `session/lib.rs` 同 S1-E9、S1-L8；`session/show.rs` 同 S1-L8、M9-9A。
  - 后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交。可**立即开工**。
- **验收标准**：
  1. 单机未注册节点时，`SHOW COMPUTE NODES` 返回 0 行且列结构正确；`GET /api/cluster/status` 返回 `200` 且 `total_nodes = 0`、`active_compute_nodes = 0`。
  2. 通过 `NodeRegistry` 注册 2 个 `Active` 节点与 1 个 `Draining` 节点后，`SHOW COMPUTE NODES` 按 `NodeId` 升序返回全部 3 行且字段准确；`GET /api/cluster/status` 返回 `total_nodes = 3`、`active_compute_nodes = 2`，各地址与资源字段一致。
  3. 引擎未 attach 时 `GET /api/cluster/status` 返回 `503`；MySQL 协议端到端执行 `SHOW COMPUTE NODES` 编码与列类型正常。

---

## 7. 阶段 1 未交付能力盘点总表

| 能力 | 出处 | 截至 `ab8bca7` 的状态 | 当前状态（`dec8c7e`） | 核实证据 | 处理方式 |
| --- | --- | --- | --- | --- | --- |
| **S1-E3 多节点 gRPC 控制面** | 第六批设计 §3 | 已完成：#247（`09d28a8`） | 在途未合入 | 工作树 `/workspace/ferrolap-phase1-s1-e3` HEAD `d4d9675`，未进 `origin/main` | 继续按第六批收尾合入 |
| **S1-E4 跨节点 Arrow Flight 数据面（阶段 A + 阶段 B）** | 第八批设计 §2 | 部分完成：阶段 A 已合入 #250（`3e3cdaa`）；阶段 B 尚未开始 | 阶段 A 在途；阶段 B 待 S1-E3 | 工作树 `/workspace/ferrolap-s1-e4-flight-exchange` HEAD `70cf3c4`；`flight_exchange.rs` 未接线 | 阶段 A 收尾后，待 S1-E3 合入即按第八批 §2.1 执行阶段 B |
| **S1-L3 `FILES()` CSV 方言选项** | 第六批设计 §5 | 已完成：#246（`f65706c`） | 在途未合入 | 工作树 `/opt/ferrolap/wt/s1-l3-files-csv-options` HEAD `fa9dcc7`；`crates/ferrolap-query/src/files.rs` 仅解析 `column_separator`，无 `enclose`/`escape`/`skip_header` | 沿用第六批设计推进 |
| **S1-L5 Stream Load `columns` 表达式与 `where`** | 第八批设计 §3 | 已完成：#254（`ab8bca7`）；`ferrolap-load` 已接入 `datafusion` | 未合入 | `docs/design/phase1-batch8-slices.md` (#243)；`ferrolap-load/Cargo.toml` 尚未接入 `datafusion` | 沿用第八批设计推进 |
| **S1-L6 Secret 信封加密与 `FILES()` 读 S3** | 第八批设计 §4 | 在途，未合入（`feat/s1-l6-secret-s3`） | 在途未合入 | 工作树 `/workspace/ferrolap-s1-l6-secret-s3` HEAD `17dd7db` | 继续按第八批收尾合入 |
| **S1-L7 Routine Load（Kafka）** | 第八批设计 §5 | 在途，未合入（`feat/s1-l7-routine-load-kafka`） | 未合入 | `docs/design/phase1-batch8-slices.md` (#243)；`ferrolap-load` 尚未接入 `rdkafka` feature | 沿用第八批设计推进 |
| **M9-8A Iceberg HTTPS/TLS 与 REST OAuth2** | 第八批 `m9-iceberg-slice-8.md` | 已完成：#249（`c975e3c`） | 在途未合入 | 工作树 `/workspace/ferrolap-m9-8a-https-oauth2` HEAD `4988500` | 继续按第八批收尾合入 |
| **HSAP v1 点查：残余谓词、复合键 `=`+`IN`、分布式点查短路** | `phase1-standalone-mvp.md` §2.3 | 已完成：#248（S1-E9，`0f03680`） | 缺口 | `ferrolap-query/src/pk_lookup.rs:46-55`、`ferrolap-session/src/distributed_sql.rs:407-436` | **排入本批 S1-E9** |
| **HSAP v1 按 PK 真 UPSERT** | `phase1-standalone-mvp.md` §2.3 / §5.6；`prd.md:215`（具体语法待详细设计） | 已完成：#248（S1-E9，`0f03680`）；会话层在 `crates/ferrolap-session/src/lib.rs:1712` 拦截 `replace_into` 并交给 `dml.rs` 的 `replace_into` | 缺口 | `ferrolap-query/src/insert.rs:67` 拒绝 `replace_into`；`ferrolap-sql/src/lib.rs:156-163` 下 `REPLACE INTO` 解析报 `Unsupported statement REPLACE` | **排入本批 S1-E9**（建议语法 `REPLACE INTO`） |
| **`UPDATE` 部分列更新** | 第五批 `:168`、`:219`；第六批 `:37`、`:237` | 待 Wei 决定（§10 W-5） | 未裁定 | `ferrolap-session/src/dml.rs:420-427` 要求全列 `SET` | **待 Wei 决定**（§10 W-5，不排入本批） |
| **HSAP v1 热缓存点查零成本本地基准与回归套件** | `phase1-standalone-mvp.md` §5.6；`benchmarks.md` §2.6 / §6.3 | 已完成：#253（S1-F5，`4d1d2c6`） | 缺口 | 无 `benches/`；`ferrolap-storage-row/tests/` 无分位数与零 GET 回归测试 | **排入本批 S1-F5** |
| **HSAP v1 正式 `c6a.4xlarge` 1000 万行点查 SLO 验收** | `benchmarks.md` §6.3.2–§6.3.3 | 待 Wei 决定（§10 W-2；#101 / #121 暂缓） | 未测（缺机型） | 依赖 16 vCPU / 32 GiB 独立测试机（关联 #101 / #121） | **待 Wei 决定** |
| **`ferrolap-meta-raft` 指标接入与 `watch` 切主重连** | `metadata.md` §2 / §4 | 在途，未合入（S1-C4，`phase1/s1-c4-raft-metrics-watch`） | 缺口 | `ops_metrics.rs:239` 无 Raft 系列；`ferrolap-meta-raft/src/client.rs:308-348` 断流不重连 | **排入本批 S1-C4** |
| **`INSERT INTO ... WITH LABEL` 与 `SHOW LOAD`** | `data-ingestion.md` §1.8 (I5 / U7)；`txn.rs:385` | 未开始（S1-L8） | 缺口 | `ferrolap-session/src/insert.rs:106` 硬编码 `label: None`；`ferrolap-sql` 无 `SHOW LOAD` | **排入本批 S1-L8** |
| **`SHOW COMPUTE NODES` 与 `GET /api/cluster/status`** | `metadata.md:390` 只列管理命令与 `SHOW META NODES`；本切片为运维观测补充，出处引用较弱 | 在途，未合入（S1-P2，`feat/s1-p2-show-compute-nodes`） | 缺口 | `ferrolap-http/src/lib.rs:375-388` 无集群状态路由；`ferrolap-sql` 无 `SHOW COMPUTE NODES` | **排入本批 S1-P2** |
| **M9 REST `/v1/config` 前缀、`decimal(P,S)`/`fixed[L]`、`$partitions`、元数据表 `DESC`** | `m9-iceberg-slice-7.md:49-50`；Iceberg v2 规范 | 在途，未合入（M9-9A，`feat/m9-9a-rest-config` 为暂停的未完成改动） | 缺口 | `rest.rs:224` 以 `base_uri` 拼接调用处传入的 `/namespaces` 等路径，未做前缀发现；`meta.rs:647-676` 未解析规范串；`metadata_tables.rs:26` 无 `Partitions` | **排入本批 M9-9A** |
| **Stream Load 2PC（`/api/transaction/*` 与 `two_phase_commit`）** | `phase1-standalone-mvp.md` §2.3；`data-ingestion.md` §5.6 | 待 Wei 决定（§10 W-1；#110 暂缓） | 阻塞于 #110 | `gh issue view 110`；`ferrolap-catalog/src/txn.rs:365,415` 强依赖 `TxnManager::prepare` | **待 Wei 决定**（不排入本批） |
| **`ferrolapd` 多节点 Raft 启动装配与 `[cluster]` 配置** | `phase1-standalone-mvp.md` §2.2 / §7.3 | 部分落地：#247 已让 `ferrolap-server` 依赖 `ferrolap-meta-raft` 并新增内部 `cluster` 模块；`[cluster]` 配置键仍未新增 | 未开始 | `ferrolap-server/Cargo.toml` 仅依赖 `ferrolap-meta-local`；待 S1-E3 / S1-E4 阶段 B 合入 | **后续批次** |
| **分布式 SQL 扩展算子（`ORDER BY` / `LIMIT` / 外部表分布式扫描）** | `query-engine.md` | 暂缓（后续批次） | 未开始 | `ferrolap-session/src/distributed_sql.rs:331-379` 遇 `ORDER BY`/`LIMIT`/外部表回退单机 | **后续批次** |
| **M9 REST 多级命名空间、`$entries` / `$all_data_files` / `$all_manifests`** | `m9-iceberg-slice-7.md:49`；`browse.rs:382` | 暂缓（后续批次） | 暂缓 | `browse.rs:382` 返回 `Unsupported` | **后续批次** |
| **`INSERT OVERWRITE`、服务端攒批写入** | `phase1-standalone-mvp.md` §2.2；`ddl.rs:61` | 暂缓（后续批次） | 暂缓 | `ferrolap-sql/src/ddl.rs:61` 明确标 `late phase 1` 返回 `Unsupported` | **后续批次** |
| **Stream Load gzip / zstd 解压** | `phase1-batch7-slices.md` §4 | 待 Wei 决定（§10 W-3） | 缺依赖审批 | `ferrolap-http/src/stream.rs` 拒绝非 `identity` 编码 | **待 Wei 决定** |
| **#101 / #110 / #121 / `COM_STMT_RESET` / `DphypJoinReorder` / Iceberg v1 / 嵌套类型 / 外部表写入** | 既有硬约束 | 暂缓：#101、#121、#110、`COM_STMT_RESET`、`DphypJoinReorder`（`docs/process/project-conventions.md` §10.1）；Iceberg v1、嵌套类型、外部表写入为既有排除 | 排除 | 第 4–8 批设计硬约束 | **排除** |
| **#126**（测试计划文档回写） | 既有硬约束 | 已完成：#126（`a20424a`） | 已于 2026-12-25 合入 `main`（`a20424a`） | `git log origin/main` | 已完成，本批不重复安排 |

---

## 8. 并行排布与推进顺序表

| 角色 | 本批切片 | 文档位置 | 零新依赖 | 与在途第六/八批触点 | 建议开工顺序 |
| --- | --- | --- | --- | --- | --- |
| **存储引擎工程师** | **S1-F5**（HSAP v1 热缓存点查本地基准与回归套件） | 本文 §2 | 是 | 仅新增测试文件，无同文件触点 | **立即开工** |
| **分布式元数据工程师** | **S1-C4**（`ferrolap-meta-raft` 指标接入与 `watch` 切主重连） | 本文 §3 | 是 | `ops_metrics.rs` 与 S1-L7 未提交改动同文件；不碰 S1-E3 / S1-E4 | S1-E3 合入后（或**立即并行**）开工；S1-E3 合入后优先衔接 **S1-E4 阶段 B** |
| **查询引擎工程师** | **S1-E9**（HSAP v1 真 UPSERT、点查扩展与分布式短路） | 本文 §4 | 是 | `session/lib.rs` 同 S1-L3 / S1-L6 / S1-L7；`ferrolap-sql/src/lib.rs` 同 S1-L6 / S1-L7；详见 §8.1 | M9-8A / S1-E4 阶段 A 送审空档**立即开工 S1-E9** |
| **查询引擎工程师** | **M9-9A**（REST `/v1/config` 前缀、规范字面量类型、`$partitions` 与 `DESC`） | `m9-iceberg-slice-9.md` §2 | 是 | `iceberg/rest.rs`、`iceberg/mod.rs` 同 M9-8A；`show.rs` 同 S1-L8 / S1-P2；详见 §8.1 | **M9-8A 合入 `main` 后开工**（或先做非 `rest.rs` 部分，后 merge `main`） |
| **数据接入工程师** | **S1-L8**（`INSERT ... WITH LABEL` 与 `SHOW LOAD`） | 本文 §5 | 是 | `ferrolap-sql/src/lib.rs` 同 S1-L6 / S1-L7；`ddl.rs` 同 S1-L6 / M9-8A（`365bf67`）；`session/lib.rs` 同 S1-L3 / S1-L6 / S1-L7；本批同 S1-E9 / S1-P2 / M9-9A；详见 §8.1 | 先收尾 S1-L6 并推进 S1-L3 / S1-L5 / S1-L7，空闲时**并行推进 S1-L8** |
| **协议与工程基础工程师** | **S1-P2**（`SHOW COMPUTE NODES` 与 `GET /api/cluster/status`） | 本文 §6 | 是 | `ferrolap-sql/src/lib.rs` 同 S1-L6 / S1-L7；`session/lib.rs` 同 S1-L3 / S1-L6 / S1-L7；`ferrolap-http/src/lib.rs` 同 S1-L3 / S1-L5；本批同 S1-E9 / S1-L8 / M9-9A；详见 §8.1 | **立即开工** |

冲突解决统一规则：任意两分支触及同一文件时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

### 8.1 同文件触点明细

按各在途分支相对其与 `dec8c7e` 的合并基点的实际改动核对（S1-L7 按工作树未提交改动核对）：

| 文件 | 在途分支 | 本批切片 |
| --- | --- | --- |
| `crates/ferrolap-session/src/lib.rs` | S1-L3（`fa9dcc7`）、S1-L6（`17dd7db`）、S1-L7（未提交改动） | S1-E9、S1-L8、S1-P2 |
| `crates/ferrolap-sql/src/lib.rs` | S1-L6（`17dd7db`）、S1-L7（未提交改动） | S1-E9（`REPLACE INTO` 解析）、S1-L8、S1-P2 |
| `crates/ferrolap-sql/src/ddl.rs` | S1-L6（`17dd7db`）、M9-8A（当前 HEAD `365bf67`） | S1-L8 |
| `crates/ferrolap-session/src/show.rs` | 无 | S1-L8、S1-P2、M9-9A |
| `crates/ferrolap-http/src/lib.rs` | S1-L3（`fa9dcc7`）、S1-L5（`48d7506`） | S1-P2 |
| `crates/ferrolap-common/src/ops_metrics.rs` | S1-L7（未提交改动） | S1-C4 |
| `crates/ferrolap-query/src/iceberg/rest.rs`、`crates/ferrolap-query/src/iceberg/mod.rs` | M9-8A（`4988500`，当前 HEAD `365bf67`） | M9-9A |

S1-F5 只新增测试文件，不在上表中。S1-E3（`d4d9675`）与 S1-E4 阶段 A（`70cf3c4`）的改动集中在 `ferrolap-query/src/distributed/`、`ferrolap-server` 等，与本批切片没有同文件触点。

---

## 9. 暂缓与显式排除项表

| 项 | 分类 | 原因 |
| --- | --- | --- |
| **Issue #110**（`TxnManager::prepare` / `commit_prepared` / `rollback` 与 `pending` 编码） | 严格排除 | 既有硬约束；Stream Load 2PC 强依赖此项，本批不突破 |
| **Issue #101**（性能环境与每日任务）与 **#121**（正式机型 RSS 复测） | 显式排除 | 涉及付费机器资源，不在零成本开发切片范围 |
| **Issue #126**（测试计划文档回写） | 已完成 | 已于 2026-12-25 合入 `main`，当前 `origin/main` 为 `a20424a`；本批不重复安排 |
| **`COM_STMT_RESET`** | 严格排除 | 已延期，继续返回 MySQL 1047 / 08S01 |
| **`DphypJoinReorder`** | 严格排除 | 不在本阶段切片范围 |
| **Iceberg v1、嵌套类型（`list`/`map`/`struct`）、外部表写入** | 严格排除 | 既有 M9 裁定不变 |
| **`serde_json` 升级、gzip / zstd 解压库** | 未批准（排除） | 不在已批准依赖清单内 |
| **`ferrolapd` 多节点 Raft 装配与 `[cluster]` 配置** | 暂缓（下一批） | 依赖 S1-E3 与 S1-E4 阶段 B 全部合入且需规划全局配置键 |
| **分布式 `ORDER BY` / `LIMIT` / 外部表分布式扫描** | 暂缓（后续批次） | 优先完成 S1-E4 阶段 B 数据面打通与 HSAP v1 补齐 |
| **`INSERT OVERWRITE`、服务端攒批写入** | 暂缓（后续批次） | 属阶段 1 后期能力，当前继续返回 `ErrorKind::Unsupported` |
| **M9 REST 多级命名空间、`$entries` / `$all_data_files` / `$all_manifests`** | 暂缓（后续批次） | 本批 M9-9A 先解决生产高频阻塞（`/v1/config` 前缀、规范类型串、`$partitions` 与 `DESC`） |

---

## 10. 待 Wei 决定的事项

以下事项超出本批零成本或既有硬排除边界，**状态均为“待 Wei 决定”**，本批不提前实施、不新增对应依赖：

| 编号 | 事项 | 选项与代价 | 当前状态 |
| --- | --- | --- | --- |
| **W-1** | **Stream Load 2PC 与 Issue #110 的边界取舍** | 核实 Stream Load 2PC（`/api/transaction/*` 与 `two_phase_commit`）在崩溃恢复、GC 可达保护（`prepared_manifests`）与 `prepared_deadline` 超时回滚上强耦合 `TxnManager::prepare`（#110），无法安全绕开。<br>- **选项 A（保持排除）**：继续严格排除 #110，将 Stream Load 2PC 整体推迟至阶段 1 收口后或阶段 2；零风险，但阶段 1 暂不交付 2PC 导入。<br>- **选项 B（解除 #110 排除）**：由 Wei 正式批准启动 #110，分两步落地——先由分布式元数据 + 存储引擎落地 `prepare` / `commit_prepared` / `rollback` / `prepared_manifests`，再由数据接入落地 `/api/transaction/*` 与 `two_phase_commit` 封装；无需新第三方 crate，但会改动 `TxnManager` trait 与持久化事务记录。 | **待 Wei 决定** |
| **W-2** | **HSAP v1 正式点查 SLO 与 #101 / #121 测试机资源** | 本批 S1-F5 已覆盖零成本本地热缓存点查回归与延迟采样，但 `benchmarks.md` §6.3.2 规定的 1,000 万行、32 并发 `c6a.4xlarge`（16 vCPU / 32 GiB）硬门槛验收以及 #101 / #121 需要独立测试机。需决定是否批准按需租用一台等效机型跑一次性验收并释放，或继续暂缓至发布前统一申请。 | **待 Wei 决定** |
| **W-3** | **Stream Load gzip / zstd 解压库** | 当前 S1-L4 对非 `identity` `Content-Encoding` 返回 `415 Unsupported` 防止静默损坏。若需支持压缩 Stream Load，需批准在 `ferrolap-http` 引入解压依赖（如 `flate2` / `async-compression`，均需核查 `deny.toml`）。 | **待 Wei 决定** |
| **W-4** | **`serde_json` 升级** | 当前维持 `=1.0.154`，暂无功能阻塞；如后续需升级需单独批准。 | **待 Wei 决定** |
| **W-5** | **部分列 `UPDATE` 是否纳入阶段 1** | 第五批 `phase1-batch5-slices.md:168`、`:219` 与第六批 `phase1-batch6-slices.md:37`、`:237` 写明“另行裁定是否纳入阶段 1”，此后没有裁定；阶段 1 既有口径是全行写入，`dml.rs:420-427` 在 `SET` 未列全非主键列时返回 `Unsupported`。本批 S1-E9 不实现部分列 `UPDATE`。<br>- **选项 A（保持全行写入）**：阶段 1 继续要求 `SET` 列出全部非主键列。<br>- **选项 B（纳入阶段 1）**：允许 `SET` 只赋值部分非主键列，读回旧行后合并成完整新行再以 `WriteSource::Upsert` 提交。若选此项，必须补上并发规则：`dml.rs:126-152` 目前只按主键判断键是否存在；表头 CAS 冲突导致提交器重试时，必须基于最新快照重新读回旧行并重新合并，避免覆盖其他并发语句对未赋值列的更新。 | **待 Wei 决定** |

---

## 11. 架构裁定

除 §10 待 Wei 决定的事项外，本批设计以下判断均已裁定：

1. **S1-E4 阶段 B 不重排编号（已裁定）**：因 S1-E3（`d4d9675`）与 S1-E4 阶段 A（`70cf3c4`）均尚在途，阶段 B 继续沿用 `phase1-batch8-slices.md` §2.1 的既有设计与验收，在两前置合入 `main` 后直接接线，避免设计分叉。
2. **Stream Load 2PC 禁止绕开 `TxnManager` 自造状态机（已裁定）**：在 Wei 正式解除 Issue #110 排除之前，禁止在 `ferrolap-load` 或 `ferrolap-http` 另起私有 precommit 持久层，以守住崩溃恢复与 GC 可达集合的正确性底线。
3. **HSAP v1 SQL 真 UPSERT 入口建议采用 `REPLACE INTO`（建议语法，非 Wei 裁定）**：PRD `prd.md:215` 写明全行 UPSERT“具体语法待详细设计”。本批建议 `REPLACE INTO <pk_table> ... VALUES ...`，理由是其语义与阶段 1“全行按键覆盖写（不存在则插入，存在则覆盖）”一一对应，且 `sqlparser = "=0.62.0"` 的 AST 已有 `Insert.replace_into` 字段。但当前 `FerrolapDialect` 下该语句解析失败（`docs/reference/sql/dml.md:185`），需要在 `ferrolap-sql` 解析入口新增 `REPLACE INTO` 拦截（见 §4 第 3 条）。`INSERT ... ON DUPLICATE KEY UPDATE` 表达式语法留待后续按需评估。
4. **部分列 `UPDATE` 不纳入本批（待 Wei 决定）**：S1-E9 保持 `SET` 未列全非主键列时返回 `Unsupported` 的现状；是否纳入阶段 1 及纳入时的并发合并规则见 §10 W-5。
5. **分布式 SQL 不劫持主键单点等值查询（已裁定）**：开启分布式模式时，主键表的完整主键等值查询必须在 `classify_scan` 中显式退回单机 `PointLookupExec` 短路，保证 HSAP 点查延迟不因分布式全扫描退化。
6. **HSAP v1 本地 SLO 回归套件与正式硬件门槛解耦（已裁定）**：默认 CI 回归只做确定性功能/正确性/命中率 ≥ 99%/零底层 GET/`PointLookupExec` 硬断言，不把易受共享环境抖动影响的绝对毫秒数当 CI 硬门禁；绝对毫秒分位数由 `#[ignore]` 采样入口输出并在正式机器上复核。
7. **`MetaClient::watch` 重连严格遵守不丢不重与压缩透传（已裁定）**：仅在传输层断流时指数退避切端续订：增量阶段以 `FromRevision(R)` 续订并丢弃修订号 `R` 下已交付的前 `n` 个事件，`Synced` 之后以 `FromRevision(S + 1)` 续订，`Now` 首次注册即换成 `FromRevision(R0 + 1)`；快照中途断流不续订，交付 `Compacted { oldest_available: S + 1 }` 作为“需重新同步”后结束流（2026-12-26 修订，取代原 `last_delivered_revision + 1` 与快照重放去重规则）；压缩以流内 `Ok(WatchEvent::Compacted { oldest_available })` 事件送达，客户端把该事件交付给调用方后结束流，不重连、不静默重启快照流，避免调用方误判修订号连续性。客户端合成的 `Compacted` 中，`oldest_available` 只是诊断信息，不能作为续订起点，调用方必须重新以 `WatchStart::InitialSnapshot` 订阅或全量重读；合成值统一取“已交付的最大修订号 + 1”（快照中途断流取 `S + 1`，增量比对不一致取 `R + 1`）；`Now` 起点首次注册前的线性一致 `list` 失败时，`Unavailable` / `Timeout` 按退避重试，耗尽后 `watch` 返回该错误，不退回直接以 `Now` 注册。
8. **运维只读接口不引入新依赖与新配置键（已裁定）**：`SHOW COMPUTE NODES` 与 `GET /api/cluster/status` 直接复用 `ferrolap-catalog::NodeRegistry`，不让 `ferrolap-http` 依赖 `ferrolap-meta-raft`，守住 `scripts/check-deps.sh` 依赖方向硬约束。
