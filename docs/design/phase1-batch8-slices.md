# Ferrolap 阶段 1 第八批并行切片设计：5 项已批准依赖接入

- **基线提交**：`origin/main` `38ef5ed`（含 #237 S1-F3、#238 S1-C3、#239 S1-E8、#240 M9-7A、#241 S1-P1、#242 S1-L4）。本文各处行号均按 `38ef5ed` 核对。
- **在途前置**：S1-E3（`phase1/s1-e3-multi-node-control-plane`，本地 HEAD `05dbf22`，工作树 `/workspace/ferrolap-phase1-s1-e3`，第三轮评审修复中，尚未合入 `main`）；S1-F4（`feat/s1-f4-row-cache-metrics`）尚未合入。S1-P1 与 S1-L4 已合入 `38ef5ed`。
- **评审修订**：本文与 `m9-iceberg-slice-8.md` 已按 `c6770fb` 评审的 11 条非阻塞说明补充细节，修订前先把 `origin/main` `38ef5ed` merge 进本分支。
- **配套 M9 设计**：`docs/design/m9-iceberg-slice-8.md`（子切片 M9-8A）
- **核心主题**：落地 Wei 已批准的 5 项依赖（项目经理于 2026-12-25 转达），补齐阶段 1 跨节点 Arrow Flight 数据面、Stream Load 表达式与过滤、`FILES()` 读 S3 + Secret 信封加密、Kafka Routine Load 与 Iceberg 外部目录 HTTPS/OAuth2 五大能力。
- **硬约束**：
  - 全部 5 项依赖已于临时独立工作树完成 `cargo metadata`、`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 实测，**不修改 `deny.toml` 与 `.github/`**。
  - 严格排除所有未批准项（`serde_json` 升级、gzip/zstd 解压库、#101、#110、#121、#126、`COM_STMT_RESET`、`DphypJoinReorder`、Iceberg v1、嵌套类型、外部表写入）。
  - 遵循零成本与零外部服务依赖原则：所有自动化测试均在进程内或本地 mock 完成。
  - 并行冲突统一规则：任意两分支触及同一文件时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

**实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**

下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。

| 切片 / 事项 | 当前状态 |
| --- | --- |
| S1-E4 跨节点 Arrow Flight 数据面 Exchange | main 上已合入，尚未发布：阶段 A #250（`3e3cdaa`）、阶段 B `do_put` / `do_get` 接线与多节点验收 #294（`c059368`） |
| S1-L5 Stream Load `columns` 表达式与 `where` 过滤 | main 上已合入，尚未发布：#254（`ab8bca7`） |
| S1-L6 Secret 信封加密与 `FILES()` 读 S3 | main 上已合入，尚未发布：#289（`e3d9901`）；Routine Load 的 Kafka 凭据尚未接入 Secret |
| S1-L7 Kafka Routine Load | main 上已合入，尚未发布：#288（`050c0c1`）；默认构建不含 Kafka 后端，启用 `ferrolap-load/kafka` 特性时链接 `rdkafka 0.39.0` 与内置 `librdkafka` |
| M9-8A Iceberg 外部目录 HTTPS/TLS 与 REST OAuth2 | main 上已合入，尚未发布：#249（`c975e3c`） |
| S1-E3（本批在途前置） | main 上已合入，尚未发布：#247（`09d28a8`） |

---

## 1. 切片总览与角色分配

本批共切出 **5 个可并行子切片**，覆盖全部 5 项已批准依赖，按角色边界清晰隔离：

| 切片 | 名称 | 负责角色 | 引入依赖（批准状态） | 详细设计位置 |
| --- | --- | --- | --- | --- |
| **S1-E4** | 跨节点 Arrow Flight 数据面 Exchange | 分布式元数据工程师（查询引擎工程师配合评审） | `arrow-flight = "=59.3.3"`（已批准，Wei 批准，项目经理于 2026-12-25 转达） | 本文 §2 |
| **S1-L5** | Stream Load `columns` 表达式与 `where` 过滤 | 数据接入工程师 | `ferrolap-load` 新增 `datafusion = "=55.3.0"`（已批准，Wei 批准，项目经理于 2026-12-25 转达） | 本文 §3 |
| **S1-L6** | Secret 信封加密与 `FILES()` 读 S3 | 存储引擎工程师 | `aes-gcm = "=0.11.1"`（已批准，Wei 批准，项目经理于 2026-12-25 转达） | 本文 §4 |
| **S1-L7** | Kafka Routine Load 与可选 `rdkafka` 后端 | 数据接入工程师 | `rdkafka = "=0.39.0"` 可选 `kafka` feature（已批准，Wei 批准，项目经理于 2026-12-25 转达） | 本文 §5 |
| **M9-8A** | Iceberg 外部目录 HTTPS/TLS 与 REST OAuth2 | 查询引擎工程师 | `hyper-rustls = "=0.27.11"` + `rustls = "=0.23.49"` + `webpki-roots = "=1.0.12"`（已批准，Wei 批准，项目经理于 2026-12-25 转达） | `docs/design/m9-iceberg-slice-8.md` |

---

## 2. 子切片 S1-E4：跨节点 Arrow Flight 数据面 Exchange

- **负责角色**：分布式元数据工程师
- **引入依赖**：`arrow-flight = "=59.3.3"`（挂在 `ferrolap-query`；许可证 `Apache-2.0`；实测 `Cargo.lock` 增量 **+2 包**：`arrow-flight@59.3.3`、`prost-types@0.14.6`；`cargo-deny` 全通过；无需改动 `scripts/check-deps.sh`）。
- **主责模块 / 文件**：
  - 根 `Cargo.toml`、`Cargo.lock`、`crates/ferrolap-query/Cargo.toml`
  - **阶段 A（S1-E3 合入前即可独立开发）**：
    - `crates/ferrolap-query/src/distributed/flight_exchange.rs`（新文件：`FlightExchangeService`、`FlightExchangeServerHandle`、`FlightExchangeClient`、`ExchangeTicket`）
    - `crates/ferrolap-query/src/distributed/tests_s1e4_flight.rs`（新文件：进程内双端口 Flight 双向流式收发、背压、取消与大载荷分片单测）
    - `crates/ferrolap-query/src/distributed/exchange.rs`（阶段 A 仅为 `LocalExchangeHandle` 增加一个 `pub(crate)` 构造函数，见 §2.2 第 3 条）
    - `crates/ferrolap-query/src/distributed/mod.rs`（阶段 A 即追加 `mod flight_exchange;` 与 `#[cfg(test)] mod tests_s1e4_flight;` 两行模块声明，使新文件参与编译；只追加声明，不改既有 `mod` / `pub use` 行。当前 `mod.rs` 第 9-17 行为模块声明，第 52-54 行为 `#[cfg(test)] mod tests_s1e;`）
  - **阶段 B（S1-E3 合入 `main` 后 merge `main` 接线）**：
    - `crates/ferrolap-query/src/distributed/mod.rs`（追加 Flight 数据面类型的 `pub use` 导出）
    - `crates/ferrolap-query/src/distributed/grpc_dispatcher.rs`（跨节点 shuffle 与大结果集走 `FlightExchangeClient`，复用 S1-E3 控制面调度与取消令牌）
    - `crates/ferrolap-server/src/cluster.rs`（`ComputeNodeHandle` 启动 Flight 服务并将真实监听地址写入既有 `NodeAddrs::flight` 字段，`crates/ferrolap-catalog/src/node.rs:83`）
    - `crates/ferrolap-server/tests/s1e4_flight_exchange.rs`（新文件：3 元数据节点 + 2 计算节点跨进程 Flight shuffle / 聚合 / Join 端到端验收）
- **不触碰项（非目标）**：
  - 不修改 S1-E3 的 Raft 节点租约模型与 `remote_sql.rs` 远程 SQL 子集判定规则。
  - 不引入 `FlightSQL` 外部客户端协议（`arrow-flight` 仅用于内部计算节点间数据面 Exchange）。
  - 不实现 TLS 加密内部集群通信（后续安全里程碑处理）。
  - 不涉及 `DphypJoinReorder` 与 #110 2PC。

### 2.1 与在途 S1-E3 的两阶段衔接方式

核实 `/workspace/ferrolap-phase1-s1-e3`（分支 `phase1/s1-e3-multi-node-control-plane`，HEAD `05dbf22`，已提交 3 轮实现与评审修复）：S1-E3 已在 `ferrolap-query` 中引入 `tonic`/`prost` 并在 `grpc_dispatcher.rs`（2143 行）和 `ferrolap-server/src/cluster.rs`（454 行）落地了控制面 `FragmentDispatcher` 与多节点集群句柄；当前仍在等待复审合入。为避免等待空转且杜绝提前复制 S1-E3 代码导致合并冲突：

1. **阶段 A（立即开工，基于 `main` `38ef5ed`）**：新增 `flight_exchange.rs` 与 `tests_s1e4_flight.rs`，在 `distributed/mod.rs` 追加两行模块声明，并在 `distributed/exchange.rs` 为 `LocalExchangeHandle` 增加一个 `pub(crate)` 构造函数（不改 `ExchangeTransport` 与 `LocalChannelExchange`）；只依赖 `main` 上已有的 `FragmentId` / `QueryId`、`InstanceId`、`RecordBatchMessage` 与 `CancellationToken`，**完全不碰 `grpc_dispatcher.rs` 与 `cluster.rs`**（二者在 S1-E3 合入前也不在 `main` 上）。
2. **阶段 B（S1-E3 合入 `main` 后）**：将最新 `main` merge 进 S1-E4 分支，在 `grpc_dispatcher.rs` 与 `cluster.rs` 完成 3 处接线：
   - 计算节点启动时绑定 `127.0.0.1:0`（或配置地址）的 `FlightExchangeServerHandle`，把实际地址注册到 `NodeAddrs { rpc, flight, .. }`；
   - `GrpcFragmentDispatcher` 对包含跨节点 shuffle（`OutputPartitioning::Hash` / `Broadcast`）或结果估算超过控制面内联阈值（默认 `1 MiB`）的 fragment，下发携带目标 `flight` 地址与 `ExchangeTicket` 的执行计划；
   - 协调节点或下游计算节点通过 `FlightExchangeClient` 经 `do_put` / `do_get` 流式收发 `RecordBatch`，控制面仅传递轻量状态与取消信号。
   - 目标节点 Flight 地址解析（已裁定）：`InstanceId`（`fragment.rs:19-25`）只含 `query`、`fragment`、`index`，不含节点编号；实例到节点的映射由调度结果 `InstanceAssignment { instance, node: NodeId, .. }`（`dispatcher.rs:40-49`）给出。阶段 B 在协调节点按 `InstanceAssignment.node` 得到目标 `NodeId`，再从 `NodeRegistry::list_active_compute_nodes()`（`crates/ferrolap-catalog/src/node.rs:369`）返回的 `NodeInfo.addrs.flight` 解析出 Flight 地址；S1-E3 的 `GrpcFragmentDispatcher` 目前只缓存 `addrs.rpc`（其 `node_addrs: Arc<RwLock<HashMap<NodeId, String>>>`），阶段 B 在同一处刷新逻辑中并行维护 `NodeId -> flight` 地址表。目标节点不在活跃计算节点列表中、或 `addrs.flight` 为空字符串时返回 `ErrorKind::Unsupported`（该节点未发布数据面地址），不回退到 `rpc` 地址。

### 2.2 接口与关键数据结构

1. **`ExchangeTicket`**（紧凑 JSON 编码放入 `arrow_flight::Ticket` / `FlightDescriptor::cmd`）：
   - `query_id: u64`、`fragment_id: u32`、`partition_id: u32`、`sender_node: u64`、`epoch: u64`。
2. **`FlightExchangeService`**（实现 `arrow_flight::flight_service_server::FlightService`）：
   - 内部维护以 `(QueryId, FragmentId, partition_id)` 为键的有界 `tokio::sync::mpsc::Sender<Result<RecordBatch>>` 注册表（默认通道容量 16 个批次，形成自然背压）。
   - `do_put`：上游计算节点推送分片流，服务将 `FlightData` 经 `FlightRecordBatchStream` 解码为 `RecordBatch` 并写入对应有界通道；查询取消或未知 ticket 时立即返回 gRPC `CANCELLED` / `NOT_FOUND`。
   - `do_get`：下游节点（或协调节点）按 `ExchangeTicket` 拉取对应通道的 `RecordBatch` 流，经 `FlightDataEncoderBuilder` 编码为 `FlightData` 流返回；单条 Flight 消息编解码上限显式设为 `20 MiB`（与 S1-E3 控制面一致），并在发送侧按目标批次大小（默认 `4 MiB`）切分超大 `RecordBatch`，避免触碰 gRPC 帧上限。
   - 未使用的 `FlightService` RPC（`handshake`、`list_flights`、`get_flight_info`、`poll_flight_info`、`get_schema`、`do_action`、`list_actions`、`do_exchange`）一律返回 `tonic::Status::unimplemented`。
3. **`FlightExchangeClient` 与既有 `ExchangeTransport` 的关系（已裁定）**：
   - 既有 `ExchangeTransport::open_channel(query_id, from: InstanceId, to: InstanceId, partition, capacity)`（`exchange.rs:29-42`）返回进程内 `LocalExchangeHandle`（`tx: mpsc::Sender<RecordBatchMessage>` 与 take-once 接收端），参数中没有目标节点地址，语义是进程内通道。因此 **`FlightExchangeClient` 不实现 `ExchangeTransport`**，也不修改该 trait 与 `LocalChannelExchange`；阶段 A 另定义独立的数据面接口。
   - `FlightExchangeClient` 提供：
     - `async fn push(&self, addr: &str, ticket: &ExchangeTicket, rx: mpsc::Receiver<RecordBatchMessage>, cancel: CancellationToken) -> Result<()>`：从本地有界通道读出 `RecordBatchMessage`，经 `do_put` 推送到 `addr` 上的 `FlightExchangeService`，读到 `Eos` 后结束请求流；
     - `async fn pull(&self, addr: &str, ticket: &ExchangeTicket, tx: mpsc::Sender<RecordBatchMessage>, cancel: CancellationToken) -> Result<()>`：对 `addr` 发起 `do_get`，把解码出的 `RecordBatch` 写入本地有界通道，流结束时写入 `Eos`。
   - **`LocalExchangeHandle` 的桥接方式（已裁定）**：由 `FlightExchangeBridge` 在本地建立有界通道并返回与既有形态一致的 `LocalExchangeHandle`，再由后台任务经 Flight 转发：
     - 发送侧（生产者实例与目标实例不在同一节点）：`open_remote_sender(...)` 建立容量为 `capacity` 的本地通道，把 `tx` 一侧交给生产者实例（继续调用既有 `send_batch` / `send_eos`，背压语义不变），后台任务持有接收端并调用 `FlightExchangeClient::push` 转发到目标节点的 `do_put`；
     - 接收侧（消费者实例从远端拉取）：`open_remote_receiver(...)` 建立本地通道，后台任务调用 `FlightExchangeClient::pull` 从源节点 `do_get` 拉取并写入 `tx`，把接收端一侧交给消费者实例（经 `take_receiver` 取得）；
     - 两端在同一节点时继续使用 `LocalChannelExchange`，不经 Flight。
     - `LocalExchangeHandle` 的接收端字段是私有的（`exchange.rs:50`），`FlightExchangeBridge` 不能在模块外直接构造它；因此在 `exchange.rs` 为 `LocalExchangeHandle` 增加一个 `pub(crate)` 构造函数（由本地通道两端与取消令牌构造），不改变既有公开方法与 `LocalChannelExchange` 的行为。这是阶段 A 对 `exchange.rs` 的唯一改动。
   - 按目标 `flight` 地址复用 `tonic::transport::Channel` 连接池；超时、断连、取消分别映射为 `ErrorKind::Timeout`、`ErrorKind::Internal`、`ErrorKind::Cancelled`；非法 ticket 或协议解码错误映射为 `ErrorKind::InvalidArgument` / `ErrorKind::Internal`。后台转发任务出错时取消对应 `LocalExchangeHandle::cancel`，使本地一侧以 `ErrorKind::Cancelled` 或原始错误结束，不悬挂。

### 2.3 测试验收标准（S1-E4）

1. **阶段 A 独立单测**：进程内启动两个 `FlightExchangeServerHandle`，通过 `FlightExchangeClient` 完成多分区并发 `do_put` / `do_get` 流式传输，校验行数、列值与空批次 schema 保持完全一致；另经 `FlightExchangeBridge` 取得 `LocalExchangeHandle`，由本地 `send_batch` / `send_eos` 写入、远端经 `do_put` 收到，以及远端 `do_get` 拉取后从本地 `take_receiver` 读出，两侧内容与 `Eos` 顺序一致；发送大于 `16 MiB` 的多批次数据集时自动分片流式传输成功，不触发 `4 MiB` 默认帧限制。
2. **背压与取消**：下游停止消费时上游 `do_put` 在有界通道满后阻塞而不无限涨内存；触发 `CancellationToken` 后双方在 1 秒内收敛为 `ErrorKind::Cancelled` 并清理注册表条目，无任务泄漏。
3. **阶段 B 多节点集成验收（待 S1-E3 合入后）**：3 元数据节点 + 2 计算节点集群中，执行跨节点 hash shuffle 聚合与 Join 查询，数据面完全经 `NodeAddrs::flight` 传输，结果与单机执行逐行一致；杀死发送侧计算节点后协调节点返回明确错误且不挂起。
4. **门禁验证**：`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 通过，`arrow-flight` 与 `arrow` 保持单一版本 `59.3.3`。

---

## 3. 子切片 S1-L5：Stream Load `columns` 表达式与 `where` 过滤

- **负责角色**：数据接入工程师
- **引入依赖**：`ferrolap-load` 新增依赖 workspace 已有的 `datafusion = "=55.3.0"`（许可证 `Apache-2.0`；实测 `Cargo.lock` 增量 **+0 包**；`cargo-deny` 通过；`scripts/check-deps.sh:102` 的 `allowed_direct` 已包含 `ferrolap-load`，**无需修改 `scripts/check-deps.sh`**）。
- **`sqlparser` 引入方式（已裁定）**：经 `datafusion` 的重导出使用，路径为 `datafusion::sql::sqlparser`。核实依据：workspace 的 `datafusion = "=55.3.0"` 启用了 `sql` feature（根 `Cargo.toml:70`），`datafusion-55.3.0/src/lib.rs:862-865` 在 `sql` feature 下声明 `pub mod sql { pub use datafusion_sql::*; }`，`datafusion-sql-55.3.0/src/lib.rs:60` 为 `pub use sqlparser;`，其依赖的 `sqlparser` 解析为 `0.62.0`，与 workspace 既有 pin `sqlparser = "=0.62.0"` 是同一个包。因此 `ferrolap-load` 不为 `sqlparser` 新增直接依赖边，`Cargo.lock` 不增包。
- **主责模块 / 文件**：
  - `crates/ferrolap-load/Cargo.toml`（新增 `datafusion = { workspace = true }`）
  - `crates/ferrolap-load/src/options.rs`（放开 `columns` 中的 `col = expr` 语法与 `where` 请求头，取代当前 `Unsupported` 拒绝）
  - `crates/ferrolap-load/src/transform.rs`（新文件：基于 DataFusion `SessionContext` 的表达式编译、列投影与 `where` 过滤执行器）
  - `crates/ferrolap-load/src/execute.rs`（在解码批次与写入目标表之间接入转换与过滤阶段，统计 `NumberUnselectedRows`）
  - `crates/ferrolap-http/src/stream.rs`（确认 `NumberUnselectedRows` 如实回填响应 JSON）
  - 测试：`crates/ferrolap-load/src/pipeline_tests.rs` 与 `crates/ferrolap-http/src/s1l1_mem_tests.rs`（或新增 `s1l5_expr_where_tests.rs`）
- **不触碰项（非目标）**：
  - 不修改 `ferrolap-query` 与 `ferrolap-sql`（保持 `ferrolap-load` 不依赖 `ferrolap-query` 的单向依赖边界）。
  - 不支持子查询、窗口函数、聚合函数或访问其他表的表达式（一律在计划校验期返回 `ErrorKind::InvalidArgument`）。
  - 不引入 gzip / zstd 解压库（保持 S1-L4 的 `Content-Encoding` 显式拒绝规则）。
  - 不新增全局配置键。

### 3.1 设计要点与接口

1. **`columns` 头解析（`options.rs`）**：
   - 支持逗号分隔的混合项：
     - 普通列绑定：`col_name`（按出现顺序绑定 CSV 第 `i` 个原始字段，或 JSON 同名字段；支持以 `_` / 临时名占位，供后续表达式引用而不写入目标表）。
     - 表达式赋值：`target_col = <sql_expr>`（使用 `sqlparser` 按括号深度切分顶层逗号，避免函数参数内逗号误切；`target_col` 必须是目标表列或临时派生列）。
   - **纯列映射快路径**：当 `columns` 不含任何 `=` 表达式且未提供 `where` 时，保持既有 `ColumnBinding` 零开销路径，不创建 DataFusion `SessionContext`。
2. **表达式编译与求值（`transform.rs`）**：
   - 启动导入任务时，基于解码后的输入 `Schema`（原始列按 CSV 文本列或 JSON 解析列构成，均允许引用）构造轻量无外部目录的 `datafusion::execution::context::SessionContext`。
   - **静态白名单校验**：使用 `sqlparser` 解析每个 `expr` 与 `where`，拒绝子查询（`Subquery` / `InSubquery` / `Exists`）、聚合/窗口函数与非法标识符，报错返回 `ErrorKind::InvalidArgument`。
   - **执行顺序**：
     1. 按原始输入字段顺序构建中间 `RecordBatch`；
     2. 依次求值 `columns` 中的赋值表达式（支持后项引用前项定义的临时列或目标列），生成目标表列序的中间批次；
     3. 若配置了 `where`，在目标列（及可见临时列）上求值布尔谓词：`true` 保留，`false` 与 `NULL` 均视为未选中，未选中行数累加至 `NumberUnselectedRows`；**未选中行不计入 `NumberFilteredRows`，不触发 `max_filter_ratio`，也不写入错误明细日志**；
     4. 将选中行按既有 `convert.rs` 类型转换与 `strict_mode` 规则转换为目标表 `Schema`：类型转换失败或表达式运行时错误（如除零、非法 `CAST`）在 `strict_mode = false` 时记为过滤行（非空列落 NULL 或表达式失败行进入过滤计数），在 `strict_mode = true` 时进入过滤行并受 `max_filter_ratio` 约束；若 `where` 表达式返回类型无法隐式转为 `Boolean`，在准备阶段直接返回 `ErrorKind::InvalidArgument`。
3. **错误类别**：
   - 语法错误 -> `ErrorKind::Parse`；
   - 不支持的子查询/聚合、未知列引用、`where` 非布尔类型 -> `ErrorKind::InvalidArgument`；
   - 过滤比例超 `max_filter_ratio` -> HTTP 200 `LoadStatus::Fail`。

### 3.2 文件触点与合入顺序

- 与本批 **S1-L7**（Routine Load）共同触及 `crates/ferrolap-load/Cargo.toml`，均由数据接入工程师负责，建议先合入 S1-L5 再做 S1-L7（或并行开发，后合入方 merge `main` 只追加新提交）。
- **基于已合入的 S1-L4（#242，`38ef5ed`）开发**：S1-L4 改动了 `crates/ferrolap-load/src/options.rs`（在 `dialect.validate()?` 之后新增 `enclose` 与 `column_separator` 相同的 `InvalidArgument` 校验，`options.rs:214-223`）、`crates/ferrolap-load/src/execute.rs`（`LoadResponse` 与 `run_stream_load` / `decode_and_write` 路径接入导入指标）与 `crates/ferrolap-http/src/stream.rs`（`Content-Encoding` 校验，`stream.rs:42`、`:66`，以及指标记录函数 `record`）。S1-L5 的开工分支必须基于包含 `38ef5ed` 的 `main`：
  - `options.rs`：放开 `where`（`options.rs:132-134`）与 `columns` 表达式（`options.rs:352-354`）的 `Unsupported` 拒绝时，保留 S1-L4 的 `enclose` 冲突校验，且表达式与 `where` 的解析错误同样在预留 label 之前返回；
  - `execute.rs`：在解码批次与写入之间接入转换与过滤阶段时，不改变 S1-L4 的指标计数口径（`ferrolap_load_rows_total` 累加 `number_loaded_rows`），`NumberUnselectedRows` 不计入任何既有导入指标；
  - `stream.rs`：保持 S1-L4 的 `Content-Encoding` 拒绝逻辑不变，仅确认响应 JSON 的 `number_unselected_rows` 如实回填。

### 3.3 测试验收标准（S1-L5）

1. CSV Stream Load 携带 `columns: raw_a, raw_b, id = CAST(raw_a AS BIGINT), total = CAST(raw_b AS BIGINT) * 2`，成功写入目标表且值正确，临时列 `raw_a`/`raw_b` 不要求存在于目标表。
2. JSON（`Object` / `Array` / `Lines`）Stream Load 携带 `columns` 表达式与 `where: total > 10`，满足条件的行写入目标表，不满足条件及 `where` 求值为 `NULL` 的行计入 `NumberUnselectedRows`，`NumberFilteredRows == 0`，且当 `max_filter_ratio = 0` 时导入仍成功。
3. 表达式求值失败（如 `CAST('abc' AS BIGINT)`）按 `strict_mode` 与 `max_filter_ratio` 正确过滤或失败，并生成错误明细。
4. `columns` 或 `where` 包含子查询（如 `id IN (SELECT 1)`）或聚合函数（如 `SUM(id)`）时，在预留 label 之前返回 `ErrorKind::InvalidArgument`（HTTP 200 `Status = "Fail"`）。
5. 无表达式且无 `where` 的既有 Stream Load 回归测试全部通过，且主键表（S1-L1）与 `columns`/`where` 组合导入正确。

---

## 4. 子切片 S1-L6：Secret 信封加密与 `FILES()` 读 S3

- **负责角色**：存储引擎工程师
- **引入依赖**：`aes-gcm = "=0.11.1"`（workspace 已预留；挂在 `ferrolap-catalog`；许可证 `Apache-2.0 OR MIT`；实测 `Cargo.lock` 增量 **+12 包**：`aead`、`aes-gcm`、`aes`、`cipher`、`cmov`、`cpubits`、`ctr`、`ctutils`、`ghash`、`inout`、`polyval`、`universal-hash`；`cargo-deny` 通过）。
  - **`scripts/check-deps.sh` 更新**：将 `aes-gcm` 从 `banned` 集合移除，并新增定向检查：`aes-gcm` 仅允许作为 `ferrolap-catalog` 的直接依赖出现，禁止其他 workspace crate 直接依赖。
- **主责模块 / 文件**：
  - `crates/ferrolap-catalog/Cargo.toml`、`crates/ferrolap-catalog/src/secret.rs`（新文件：`SecretMeta`、`SecretPayload`、`EnvelopeCipher` 信封加密/解密、`SecretStore`）、`crates/ferrolap-catalog/src/keys.rs`（新增 `c/sec/{name}` 键空间）
  - `crates/ferrolap-common/src/config.rs`（新增可选 `[security] master_key_file`）
  - `crates/ferrolap-sql/src/`（解析 `CREATE SECRET`、`DROP SECRET`、`SHOW SECRETS`）
  - `crates/ferrolap-session/src/`（执行 Secret DDL 与脱敏展示）
  - `crates/ferrolap-query/src/files.rs`（`FILES()` 支持 `s3://bucket/key` 与 `credential = '<secret_name>'`，复用 `ferrolap_storage_api::s3::S3Store`）
  - `scripts/check-deps.sh`（放行 `aes-gcm` 仅限 `ferrolap-catalog`）
  - 测试：`crates/ferrolap-catalog/src/secret.rs` 单测、`crates/ferrolap-session/src/s1l6_files_s3_tests.rs`（进程内 Fake S3 端到端测试）
- **不触碰项（非目标）**：
  - 不修改 `deny.toml` 与 `.github/`。
  - 不修改 `ferrolap-storage-api/src/s3/client.rs` 与 `s3/mod.rs`（TLS 升级归 M9-8A；S1-L6 直接复用 `S3Store`，M9-8A 合入后自动获得 HTTPS S3 能力）。
  - 不实现异步 Broker Load / `COPY INTO` / Stage 对象（属阶段 2）。
  - 不对接外部云 KMS（主密钥由环境变量或本地密钥文件提供，预留 `MasterKeyProvider` trait）。

### 4.1 Secret 信封加密设计（`ferrolap-catalog/src/secret.rs`）

1. **键空间与存储结构**：
   - `MetaStore` 键：`c/sec/{name}`（`name` 仅允许 ASCII 字母、数字、`_`、`-`，长度 1..=128，非法返回 `ErrorKind::InvalidArgument`）。
   - 持久化记录（紧凑 JSON，`format_version = 1`）：
     - `name: String`、`kind: SecretKind`（本批支持 `S3`、`Kafka`，预留后续扩展）、`created_at_ms: u64`、`key_id: String`（主密钥版本标识，如 `"env-v1"`）、`encrypted_dek: String`（Base64，KEK 用 AES-256-GCM 加密的 32 字节随机 DEK，含 12 字节随机 nonce）、`ciphertext: String`（Base64，DEK 用 AES-256-GCM 加密的 JSON 凭证载荷，含 12 字节随机 nonce，AAD 绑定 `name || kind || format_version` 防密文替换攻击）。
   - 随机性来源（已裁定）：使用 `Generate` 接口，不新增依赖。核实 `aes-gcm 0.11.1` 与其依赖 `aead 0.6.1` 源码：`aes-gcm` 默认 feature 含 `getrandom`（`aes-gcm-0.11.1/Cargo.toml` 的 `default = ["aes", "alloc", "getrandom"]`，`getrandom = ["aead/getrandom"]`）；`aes-gcm` 重导出 `aead` 本身（`pub use aead::{self, ...}`），`aead` 在 `rand_core` feature 下 `pub use common::{Generate, rand_core}`，其中 `common` 即 `crypto-common 0.2.2`；该版本系列没有 `OsRng`。确切写法：
     - DEK：`use aes_gcm::aead::Generate;` 后调用 `<aes_gcm::Key<aes_gcm::Aes256Gcm> as Generate>::generate()`，得到 32 字节随机密钥（`Key` 由 `aes_gcm` 重导出）；
     - nonce：`<aes_gcm::aead::Nonce<aes_gcm::Aes256Gcm> as Generate>::generate()`，得到 12 字节（96-bit）随机 nonce；
     - 需要把系统随机源失败转成错误而不是 panic 时，改用同一 trait 的 `try_generate()`（返回 `Result<_, getrandom::Error>`），失败映射为 `ErrorKind::Internal`。
     - 每次创建 Secret 都独立生成新的 DEK，每次加密（KEK 加密 DEK、DEK 加密载荷）都独立生成新的 nonce。
2. **主密钥（KEK）加载优先级**：
   - 优先读取环境变量 `FERROLAP_MASTER_KEY`（64 位十六进制或 Base64 编码的 32 字节密钥）；
   - 其次读取配置文件可选键 `[security] master_key_file`（UTF-8 文件内容同上，检查文件存在且可读）；
   - 若两者均未配置：服务仍可正常启动（不影响不使用 Secret 的场景）；仅在执行 `CREATE SECRET` 或解密已有 Secret 时返回 `ErrorKind::InvalidArgument` 并明确提示配置 `FERROLAP_MASTER_KEY` 或 `[security] master_key_file`。
3. **脱敏边界**：
   - `SecretPayload`（如 `access_key`、`secret_key`、`session_token`）手工实现 `Debug` 一律输出 `"[REDACTED]"`。
   - `SHOW SECRETS` 仅返回 `name`、`kind`、`created_at`、`key_id` 四列，绝不返回明文或密文。
   - 任何错误消息与 `tracing` 日志禁止打印主密钥、DEK 或明文凭证。

### 4.2 Secret DDL 与 `FILES()` 读 S3

1. **最小 DDL 语法**：
   - `CREATE SECRET [IF NOT EXISTS] <name> ( 'type' = 's3', 'access_key' = '...', 'secret_key' = '...', ['session_token' = '...'], ['region' = '...'], ['endpoint' = '...'], ['allow_http' = 'true|false'] )`
   - `DROP SECRET [IF EXISTS] <name>`
   - `SHOW SECRETS`
   - 重复创建不带 `IF NOT EXISTS` 返回 `ErrorKind::Conflict`；删除不存在不带 `IF EXISTS` 返回 `ErrorKind::InvalidArgument`（或明确 not-found 说明）。
2. **`FILES()` S3 路径解析（`crates/ferrolap-query/src/files.rs`）**：
   - 当 `path` 以 `s3://` 开头时，解析 `s3://<bucket>/<key_or_prefix>`（禁止 `..` 路径穿越、空 bucket 或空 key，非法返回 `ErrorKind::InvalidArgument`）。
   - 凭证解析：
     - 携带 `'credential' = '<secret_name>'`：从 `SecretStore` 读取并解密对应 `S3` Secret，支持在 `FILES()` 参数中显式覆盖 `endpoint`、`region`、`allow_http`；
     - 未携带 `credential`：尝试从进程标准环境变量（`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / 可选 `AWS_SESSION_TOKEN`）读取匿名/默认凭证；若均缺失且无匿名访问配置，返回 `ErrorKind::AccessDenied`。
   - 读取与格式复用：
     - 通过 `ferrolap_storage_api::s3::S3Store` 读取对象字节（支持单对象路径；若 `path` 以 `*` 结尾，如 `s3://bucket/dir/*.parquet`，仅支持单层前缀 + 后缀精确匹配，经 `S3Store::list` 枚举后按字典序确定性读取，单次 `FILES()` 最多读取 1000 个对象，超出返回 `ErrorKind::ResourceExhausted`）；
     - 格式解码完全复用既有 CSV（含 S1-L3 方言选项）、Parquet、JSON / NDJSON 解码路径；
     - 同步 `INSERT INTO t SELECT ... FROM FILES('path'='s3://...', ...)` 自动复用现有事务与写入管线（同时支持列存表与主键行表）。

### 4.3 测试验收标准（S1-L6）

1. **信封加密单测**：相同明文创建两个 Secret 产生不同密文与不同 DEK；篡改 `ciphertext`、`encrypted_dek` 或更改 Secret `name`（AAD 不匹配）时解密返回 `ErrorKind::Internal`；错误 KEK 解密失败；未配置 KEK 时服务可启动但 `CREATE SECRET` 返回明确 `ErrorKind::InvalidArgument`。
2. **脱敏验证**：`SHOW SECRETS`、`Debug` 输出及报错日志中均不出现 `secret_key`、`access_key` 或主密钥明文。
3. **进程内 Fake S3 端到端**：使用进程内 Fake S3（复用 `ferrolap-storage-api` / `ferrolap-query` 既有测试替身），分别通过 `CREATE SECRET` 引用与环境变量默认凭证执行 `SELECT * FROM FILES('path'='s3://...', ...)` 与 `INSERT INTO t SELECT ... FROM FILES(...)`，覆盖 CSV、Parquet、JSON、NDJSON 四种格式及前缀通配 `*.parquet`，行数与内容完全一致。
4. **门禁验证**：`cargo deny check bans licenses sources` 与更新后的 `scripts/check-deps.sh` 通过。

---

## 5. 子切片 S1-L7：Kafka Routine Load 与可选 `rdkafka` 后端

- **负责角色**：数据接入工程师
- **引入依赖**：`rdkafka = "=0.39.0"`（workspace 已预留；挂在 `ferrolap-load` 的可选依赖，复用 `crates/ferrolap-load/Cargo.toml:15` 已预留的 `kafka` feature：`kafka = ["dep:rdkafka"]`，配置 `default-features = false, features = ["tokio"]`；许可证 `MIT`，内嵌 `librdkafka 2.16.0` 为 `BSD-2-Clause`；实测 `Cargo.lock` 增量 **+4 包**：`rdkafka@0.39.0`、`rdkafka-sys@4.11.1+2.16.0`、`num_enum@0.7.6`、`num_enum_derive@0.7.6`；`cargo-deny` 默认与 `--all-features` 均通过）。
  - **`scripts/check-deps.sh` 更新**：将 `rdkafka` 从 `banned` 集合移除；将原第 201-203 行“禁止 `kafka` feature 启用 `rdkafka`”的检查（`banned` 集合位于第 205-218 行）改为两条守卫：（a）默认特性下 `rdkafka` 不得进入依赖解析图；（b）`--all-features` 下 `rdkafka` 仅允许作为 `ferrolap-load` 的可选依赖出现，禁止其他 crate 直接依赖。
- **主责模块 / 文件**：
  - `crates/ferrolap-load/Cargo.toml`（`kafka = ["dep:rdkafka"]`，`rdkafka = { workspace = true, default-features = false, features = ["tokio"], optional = true }`）
  - `crates/ferrolap-load/src/routine_load/`（新目录：`mod.rs`、`model.rs`、`consumer.rs`、`rdkafka_consumer.rs`（`#[cfg(feature = "kafka")]`）、`mock_consumer.rs`、`scheduler.rs`）
  - `crates/ferrolap-catalog/src/keys.rs`（新增 `l/rl/job/{job_id}` 与 `l/rl/prog/{job_id}/{partition}` 键构造辅助函数）
  - `crates/ferrolap-common/src/config.rs`（新增可选 `[server] max_concurrent_background_loads`，默认 `4`，对齐 `data-ingestion.md` §11.3 A-11）
  - `crates/ferrolap-sql/src/` 与 `crates/ferrolap-session/src/`（支持 `CREATE ROUTINE LOAD`、`PAUSE / RESUME / STOP ROUTINE LOAD`、`SHOW ROUTINE LOAD`）
  - `scripts/check-deps.sh`、`NOTICE`（按 `data-ingestion.md` §0 约定补充第三方库声明）
- **不触碰项（非目标）**：
  - 不修改 `deny.toml` 与 `.github/`。
  - 不将 `kafka` feature 加入默认特性（默认 `cargo build` / `cargo test` 不编译 C 代码）。
  - 不支持 Avro / Protobuf / Schema Registry（阶段 1 仅支持 CSV 与 JSON）。
  - 不使用 #110 2PC（Exactly-Once 依赖既有单表 S1 `CommitExtras` 原子提交）。

### 5.1 `rdkafka 0.39.0` 零成本构建方案（经实测源码确认）

经查阅本机环境（有 `gcc`/`cc`/`perl`，无 `cmake`/`make`/`g++`/`pkg-config`）及 `rdkafka-sys@4.11.1+2.16.0/build.rs` 源码确认：

| 构建模式 | feature 配置 | 所需本机工具 | 说明 |
| --- | --- | --- | --- |
| **默认构建（推荐默认）** | 不开启 `kafka` feature | 无额外工具（纯 Rust） | `rdkafka` 不参与编译，默认构建与测试零 C 依赖 |
| **Bundled 静态构建（推荐开启 `kafka` 时使用）** | `--features ferrolap-load/kafka`（`default-features = false, features = ["tokio"]`） | `g++` + `make` + POSIX `sh` | 关闭 `libz` 后 `build.rs` 自动传 `--disable-zlib --disable-ssl --disable-gssapi --disable-curl --disable-zstd --disable-lz4-ext`，执行 `./configure && make` 静态编译 `librdkafka`；全特性构建需要 `g++` 和 `make`（`kafka` 特性会编译 `librdkafka`），无需 `cmake`、`pkg-config` 或 `zlib-dev` |
| **系统动态链接（备选）** | `dynamic-linking` | `pkg-config` + 系统 `librdkafka-dev` | 通过 `pkg-config` 探测并动态链接系统库 |
| **CMake 构建（不采用）** | `cmake-build` | `cmake` + `make`/`ninja` + C/C++ | 引入额外 `cmake` crate 与本机构建工具，本批不启用 |

- **开发机免费补齐方式**：
  - Debian / Ubuntu：`sudo apt-get install -y g++ make`（即可启用 bundled 静态构建与全特性构建）；若偏好系统动态库，则装 `sudo apt-get install -y pkg-config librdkafka-dev`。
  - macOS：Xcode Command Line Tools 自带 `cc` 与 `make`，零额外安装。
- **测试零外部服务约束**：
  - 所有 CI 与默认 `cargo test` 均使用进程内 `MockKafkaConsumer` 覆盖调度、提交、容错与边界条件；
  - 真实 Kafka 集成测试（连接本地 `127.0.0.1:9092`）统一标注 `#[cfg(feature = "kafka")]` 与 `#[ignore]`，仅由开发者本地手动运行。
- **`--all-features` 与 `g++` / `make`（已裁定）**：`--all-features` 会启用 `ferrolap-load/kafka`，会编译 `librdkafka`，因此全特性构建及任何编译步骤（`cargo build --all-features`、`cargo test --all-features`、`cargo clippy --all-features`）都需要 `g++` 和 `make`；缺少 `g++` 或 `make` 时这类命令会在 `rdkafka-sys` 构建脚本处失败，这属于工具缺失，不是代码缺陷。只做依赖解析、不编译的检查不受影响：`scripts/check-deps.sh`（内部调用 `cargo metadata` 与 `cargo tree --locked`）与 `cargo deny check` 在默认和 `--all-features` 下都不需要 `g++` 或 `make`，本批门禁验收以这两项为准。需要编译 `--all-features` 时，先按上文免费安装 `g++` 和 `make`。

### 5.2 架构接口与 Exactly-Once 提交

1. **消费者抽象（`consumer.rs`）**：
   - 定义 `#[async_trait] pub trait KafkaConsumerSource: Send + Sync`：
     - `async fn fetch_metadata(&self, topic: &str) -> Result<Vec<PartitionWatermark>>`（返回每个分区的 `low_offset` / `high_offset`）；
     - `async fn assign_and_poll(&self, assignments: &[(i32, i64)], max_rows: usize, max_bytes: usize, max_wait: Duration) -> Result<Vec<KafkaRecord>>`（按指定分区与起始 offset 拉取，`isolation.level = read_committed`，跳过已中止事务与控制批次）。
   - `MockKafkaConsumer`（默认编译）：进程内可编程分区日志，支持注入事务中止消息、offset 跳跃、retention 裁剪（`next_offset < low_offset`）与瞬态网络故障。
   - `RdkafkaConsumerSource`（`#[cfg(feature = "kafka")]`）：封装 `rdkafka::consumer::StreamConsumer`，硬编码 `enable.auto.commit = false`、`isolation.level = read_committed` 与 `security.protocol = plaintext`；本批 `Kafka` Secret 不参与连接，不解密、不注入任何凭据（见下方 SASL / SSL 范围裁定）。
   - **与 S1-L6 的依赖与先后（已裁定）**：`SecretStore` 与 `SecretKind::Kafka` 由 S1-L6 在 `ferrolap-catalog` 新增。S1-L7 可以与 S1-L6 并行开发调度、位点与提交逻辑（基于 `MockKafkaConsumer`，不引用 Secret）；但**`Kafka` Secret 引用校验与保存必须在 S1-L6 合入后完成**。S1-L6 合入前，带 `secret` 属性的 `CREATE ROUTINE LOAD` 返回 `ErrorKind::Unsupported`（提示 Secret 尚未可用），不带 Secret 的作业照常创建。S1-L6 合入后由 S1-L7 把 `main` merge 进自己的分支，追加“Secret 引用校验与保存”提交：带 `secret` 属性的语句只校验该 Secret 存在且 `SecretKind` 为 `Kafka`，然后把 Secret 引用（名称）保存在作业元数据中，连接仍走 `plaintext`，不解密、不注入凭据；Secret 不存在或类型不符都返回 `ErrorKind::InvalidArgument`（`ErrorKind` 没有通用的 NotFound 变体，不为此新增），错误信息分别写明 Secret 名称和原因；同时出现任何 `property.sasl.*`，或 `property.security.protocol` 非 `plaintext` 时，仍按下条返回 `ErrorKind::Unsupported`。
   - **SASL / SSL 支持范围（已裁定）**：本批 `rdkafka` 配置为 `default-features = false, features = ["tokio"]`，未启用 `ssl`、`ssl-vendored`、`sasl`、`gssapi`；`rdkafka-sys` 构建脚本据此向 librdkafka 传 `--disable-ssl --disable-gssapi`。librdkafka 中 SCRAM-SHA-256 / SCRAM-SHA-512 与 OAUTHBEARER 受 `WITH_SSL` 保护（`rdkafka_sasl_scram.c` 在无 `WITH_SSL` 时报错），GSSAPI 依赖 libsasl2，`ssl` / `sasl_ssl` 传输同样依赖 OpenSSL。因此：
     - 本批只支持 `security.protocol = plaintext` 的无认证连接；
     - `ssl`、`sasl_ssl`、`sasl_plaintext`，以及 SASL 机制 PLAIN、SCRAM-SHA-256、SCRAM-SHA-512、OAUTHBEARER、GSSAPI 全部不支持：`CREATE ROUTINE LOAD` 的 `property.security.protocol` 非 `plaintext`，或出现任何 `property.sasl.*` 属性时，在写入作业之前返回 `ErrorKind::Unsupported`，错误信息写明本构建未启用 Kafka TLS / SASL；
     - PLAIN 虽不依赖 OpenSSL，但在没有 TLS 的 `sasl_plaintext` 上会明文传输口令，因此本批同样不开放；
     - `Kafka` Secret 在本批只保存将来启用认证时所需的凭据结构，作业只保存对它的引用，不参与连接，不解密、不注入凭据；
     - 以后支持的前置条件：另行评估并批准 `rdkafka` 的 `ssl` 或 `ssl-vendored` feature（引入 OpenSSL，需要额外的 C 构建工具或系统库），确认其 Lock 增量与 `cargo-deny` 结果，并补齐 TLS 证书校验与 SASL 凭据脱敏的验收；在此之前不改变本批 feature 配置。
2. **作业状态机与原子提交（`scheduler.rs`）**：
   - `RoutineLoadJob` 存入 `MetaStore` 键 `l/rl/job/{job_id}`，包含 `job_id`、`db_id`、`table_id`、`topic`、`brokers`、`format`、`strict_mode`、`max_filter_ratio_ppm`、`max_error_number`、`max_batch_rows`、`max_batch_bytes`、`max_batch_interval`、`state`（`Running` / `Paused` / `Stopped`）、`epoch: u64`、`secret_name: Option<String>`。
   - 每个任务执行循环：
     1. 从 `MetaStore` 读取 `l/rl/prog/{job_id}/{p}` 作为 `start_offset`；校验 `start_offset >= watermark.low_offset`，若越界则将作业置为 `Paused` 并记录明确错误（不自动跳过）；
     2. 调用 `KafkaConsumerSource::assign_and_poll` 拉取一批消息，复用 `ferrolap-load` 既有 CSV / JSON 解码与（可选 S1-L5）转换过滤管线写入 `TableWriter`；
     3. 构造 `CommitExtras`：追加 `Expect(l/rl/job/{job_id}.epoch == my_epoch)`、每个分区的 `Expect(l/rl/prog/{job_id}/{p} == start_offset)` 与 `Put(l/rl/prog/{job_id}/{p} = end_offset + 1)`，与表头及事务状态在同一 `Committer::commit` 批次原子提交；
     4. 遇到 `PreconditionFailed`（僵尸任务竞争）立即 `abort` 事务并退出当前任务，不修改进度；
     5. 并发任务数受 `[server] max_concurrent_background_loads` 限制，超限返回 `ErrorKind::ResourceExhausted`，不挤占同步 `max_concurrent_loads`。
3. **默认构建行为**：
   - 未开启 `kafka` feature 时，`CREATE ROUTINE LOAD` 执行到创建真实消费者阶段返回清晰的 `ErrorKind::Unsupported`（提示启用 `ferrolap-load/kafka` feature）；单元测试可直接注入 `MockKafkaConsumer` 完整验证调度器与提交管线。

### 5.3 测试验收标准（S1-L7）

1. **Exactly-Once 与故障注入（`MockKafkaConsumer`）**：在“写完 Segment / 提交前 / 提交后”分别模拟中止或重启，重启后目标表行数等于已提交消息数，无重无漏；位点 `l/rl/prog/{job_id}/{p}` 与表数据严格一致。
2. **事务性生产者与 offset 跳跃**：上游中止事务的消息不进入目标表；控制批次造成的 offset 跳跃后进度仍正确记录 `end_offset + 1`。
3. **防僵尸任务**：两个并发任务尝试以相同 `start_offset` 提交同一分区区间，仅一个提交成功，另一个因 `Expect` 失败而 `abort`，表数据不重复。
4. **越界与数据质量暂停**：`next_offset < low_offset` 时作业自动转为 `Paused` 且不丢数据；错误行数超过 `max_error_number` 时暂停且不自动恢复；`PAUSE` / `RESUME` / `STOP ROUTINE LOAD` 与 `SHOW ROUTINE LOAD` 行为正确。
5. **默认构建隔离**：不带 `--features kafka` 时 `cargo test --workspace` 全绿，无需 `make` / `cmake`；执行 `CREATE ROUTINE LOAD` 返回 `ErrorKind::Unsupported`。
6. **门禁验证**：`cargo deny check bans licenses sources`、`cargo deny --all-features check bans licenses sources` 与更新后的 `scripts/check-deps.sh` 均通过。
7. **安全属性拒绝**：`CREATE ROUTINE LOAD` 带 `property.security.protocol = 'sasl_plaintext'` / `'ssl'` / `'sasl_ssl'`，或带 `property.sasl.mechanism`、`property.sasl.username` 等任一 `property.sasl.*` 属性时返回 `ErrorKind::Unsupported`，且不写入 `l/rl/job/`。
8. **Secret 引用校验与保存**：S1-L6 合入前，带 `secret` 属性的 `CREATE ROUTINE LOAD` 返回 `ErrorKind::Unsupported`。S1-L6 合入后：引用存在且类型为 `Kafka` 的 Secret 时作业创建成功，作业元数据中保存 Secret 名称，且 mock 消费者收到的连接配置中 `security.protocol = plaintext`、不含任何 `sasl.*` 或口令字段；引用不存在的 Secret，或引用类型不是 `Kafka` 的 Secret，都返回 `ErrorKind::InvalidArgument`；带 `secret` 的同时出现 `property.sasl.*` 或非 `plaintext` 的 `property.security.protocol`，返回 `ErrorKind::Unsupported`；以上失败情况都不写入 `l/rl/job/`。

---

## 6. 并行排布与推进顺序总表

| 角色 | 本批切片 | 文档位置 | 新增直接依赖 | 与其他分支触点 | 建议开工与合入顺序 |
| --- | --- | --- | --- | --- | --- |
| **查询引擎工程师** | **M9-8A**（外部目录 HTTPS/TLS 与 REST OAuth2） | `m9-iceberg-slice-8.md` | `hyper-rustls`、`rustls`、`webpki-roots` | 根 `Cargo.toml` / `Cargo.lock`（其余全在 `s3/tls.rs`、`s3/client.rs`、`s3/mod.rs`、`external.rs`、`iceberg/rest.rs`） | **立即开工**，可率先合入 |
| **存储引擎工程师** | **S1-L6**（Secret 信封加密与 `FILES()` 读 S3） | 本文 §4 | `aes-gcm` | 根 `Cargo.toml` / `Cargo.lock`、`scripts/check-deps.sh`、`config.rs`、`keys.rs` | S1-F4 收尾后**立即开工**，独立合入；S1-L7 的 Secret 引用校验与保存依赖本切片 |
| **数据接入工程师** | **S1-L5**（Stream Load `columns` 表达式与 `where`） | 本文 §3 | `ferrolap-load` + `datafusion`（+0 lock） | `ferrolap-load/Cargo.toml`；S1-L4 已合入的 `options.rs`、`execute.rs`、`stream.rs` | 基于含 S1-L4 的 `38ef5ed` **立即开工**，先于 S1-L7 合入 |
| **数据接入工程师** | **S1-L7**（Kafka Routine Load） | 本文 §5 | `rdkafka`（可选 `kafka` feature） | `ferrolap-load/Cargo.toml`、`scripts/check-deps.sh`、`config.rs`、`keys.rs`；Secret 引用校验与保存依赖 S1-L6 的 `SecretStore` | S1-L5 完成后开工（或并行，后合入方 merge `main`）；Secret 引用校验与保存在 S1-L6 合入后完成 |
| **分布式元数据工程师** | **S1-E4**（跨节点 Arrow Flight Exchange） | 本文 §2 | `arrow-flight` | 阶段 A 仅在 `distributed/mod.rs` 追加模块声明，并在 `distributed/exchange.rs` 为 `LocalExchangeHandle` 增加 `pub(crate)` 构造函数；阶段 B 触及 S1-E3 的 `grpc_dispatcher.rs` 与 `cluster.rs` | **阶段 A 立即开工**；S1-E3 合入后 merge `main` 完成阶段 B 并合入 |

冲突解决统一规则：任意两分支触及同一文件（如根 `Cargo.toml`、`Cargo.lock`、`scripts/check-deps.sh`、`keys.rs`、`config.rs`）时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

---

## 7. 依赖清单总表（全部经临时工作树实测）

所有数据均在基于 `38ef5ed` 的依赖基线上成立（`93502bd` 与 `38ef5ed` 之间 `Cargo.toml`、`Cargo.lock`、`deny.toml` 与各 crate 清单均无变化，仅 `scripts/check-deps.sh` 增加 1 行），在 `/tmp` 独立临时工作树中通过 `cargo metadata --all-features`、`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 实测获得（实验完成后已清理）。基线 `Cargo.lock` 共 **423** 个包；5 项全部接入后共 **460** 个包（净增 **+37**，5 项增量互不重叠）。

| 切片 | crate 与精确 pin | 许可证 | 引入 crate | `Cargo.lock` 增量（实测） | `cargo-deny`（实测，不改 `deny.toml`） | `scripts/check-deps.sh` | 批准状态 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **S1-E4** | `arrow-flight = "=59.3.3"` | Apache-2.0 | `ferrolap-query` | **+2**（`arrow-flight`、`prost-types`） | `bans ok, licenses ok, sources ok` | 无需修改 | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **S1-L5** | `datafusion = "=55.3.0"`（workspace 已有） | Apache-2.0 | `ferrolap-load` | **+0** | `bans ok, licenses ok, sources ok` | 无需修改（已在 `allowed_direct`） | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **S1-L6** | `aes-gcm = "=0.11.1"` | Apache-2.0 OR MIT | `ferrolap-catalog` | **+12**（`aes-gcm`、`aes`、`aead`、`cipher`、`ctr`、`ghash`、`polyval` 等） | `bans ok, licenses ok, sources ok` | 从 `banned` 移除，限定仅 `ferrolap-catalog` 可直接依赖 | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **S1-L7** | `rdkafka = "=0.39.0"`（`default-features = false, features = ["tokio"]`, optional） | MIT（内嵌 `librdkafka` 为 BSD-2-Clause） | `ferrolap-load`（可选 `kafka` feature） | **+4**（`rdkafka`、`rdkafka-sys`、`num_enum`、`num_enum_derive`） | 默认与 `--all-features` 均 `bans ok, licenses ok, sources ok` | 从 `banned` 移除，默认禁止解析、`--all-features` 限定仅 `ferrolap-load` | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **M9-8A** | `hyper-rustls = "=0.27.11"` + `rustls = "=0.23.49"` + `webpki-roots = "=1.0.12"`（`ring` 后端）；测试另在 `[dev-dependencies]` 声明 `tokio-rustls = "=0.26.6"` | Apache-2.0 OR ISC OR MIT；`webpki-roots` 为 CDLA-Permissive-2.0；`tokio-rustls` 为 MIT OR Apache-2.0 | `ferrolap-storage-api`、`ferrolap-query` | **+19**（`hyper-rustls`、`rustls`、`tokio-rustls`、`rustls-webpki`、`rustls-pki-types`、`webpki-roots`、`ring`、`untrusted`、`zeroize` + 10 个 `windows-*`）；`tokio-rustls` dev 依赖边 **+0** | `bans ok, licenses ok, sources ok`（新增 `windows-sys` 重复版本警告，见下注） | 无需修改 | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |

注：接入 M9-8A 依赖后，`cargo deny check bans` 会新增一条 `windows-sys` 重复版本警告（`0.52.0` 与既有 `0.61.2`），只涉及 Windows 目标包；`deny.toml` 中 `multiple-versions = "warn"`，不影响 `bans ok` 结论，也不修改 `deny.toml`。`tokio-rustls = "=0.26.6"` 作为 dev 依赖的来源与实测见 `m9-iceberg-slice-8.md` §2.5。

---

## 8. 新增配置键清单

本批严格控制全局配置键扩张，仅在既有总体设计明确要求且功能离不开时新增 **2 个可选配置键**（均带安全缺省值，不破坏现有配置文件向后兼容）：

| 配置键 | 所属切片 | 默认值 | 必要性说明 |
| --- | --- | --- | --- |
| `[security] master_key_file` | S1-L6 | 空（未配置） | 按 `data-ingestion.md` §9.3，Secret 信封加密主密钥支持由环境变量 `FERROLAP_MASTER_KEY` 或本地只读密钥文件提供；两者均未配置时服务照常启动，仅操作 Secret 时提示配置 |
| `[server] max_concurrent_background_loads` | S1-L7 | `4` | 按 `data-ingestion.md` §11.3（A-11 裁定），Routine Load 后台任务不得计入同步 `max_concurrent_loads`，需独立并发上限防止后台任务挤占同步导入 |

Kafka broker 列表、topic、批阈值等均属于 `CREATE ROUTINE LOAD` 作业属性，不作为全局配置键。

---

## 9. 暂缓与显式排除项

以下项目未获批准或属既有排除范围，本批**严格不得纳入**：

| 项 | 分类 | 原因 |
| --- | --- | --- |
| **`serde_json` 升级** | 未批准 | 未在本批 5 项批准清单内，继续沿用 `=1.0.154` |
| **Stream Load gzip / zstd 解压库** | 未批准 | 解压依赖未获批，继续保持 S1-L4 对非 `identity` `Content-Encoding` 的明确拒绝 |
| **Issue #101**（性能环境与每日任务）与 **#121**（正式机型 RSS 复测） | 未批准 / 显式跳过 | 涉及付费机器资源，不在零成本切片范围 |
| **Issue #110**（多表 / 目录 2PC，`TxnManager::prepare`） | 严格排除 | 既有硬约束，`TxnManager::prepare` 继续保持 `ErrorKind::Unsupported` |
| **Issue #126**（测试计划文档回写） | 显式跳过 | 独立文档跟进项，不纳入开发切片 |
| **`COM_STMT_RESET`** | 严格跳过 | 已延期，继续返回 MySQL 1047 / 08S01 |
| **`DphypJoinReorder`** | 严格排除 | 不在本阶段切片范围 |
| **Iceberg v1、嵌套类型、外部表写入** | 既有排除 | 既有裁定继续有效 |

---

## 10. 架构裁定

1. **TLS 后端与根证书（已裁定）**：M9-8A 统一采用 `rustls = "=0.23.49"`（`ring` 后端）+ `hyper-rustls = "=0.27.11"` + `webpki-roots = "=1.0.12"`，不引入 `aws-lc-rs` 与平台原生证书库绑定；本机仅凭 `gcc`/`cc` 可直接编译，且无需修改 `deny.toml`。
2. **S1-E4 数据面与 S1-E3 衔接（已裁定）**：Arrow Flight 数据面使用独立监听端口并发布到既有 `NodeAddrs::flight` 字段，单帧编解码上限显式配置为 `20 MiB` 并按 `4 MiB` 切分发送批次；S1-E4 分阶段 A（新增 `flight_exchange.rs`、`tests_s1e4_flight.rs`，并在 `distributed/mod.rs` 追加模块声明，立即开工）与阶段 B（S1-E3 合入后 merge `main` 接线）推进。`FlightExchangeClient` 不实现 `ExchangeTransport`；跨节点交换由 `FlightExchangeBridge` 返回本地 `LocalExchangeHandle`，后台任务经 `do_put` / `do_get` 转发。目标 Flight 地址由 `InstanceAssignment.node` 得到 `NodeId`，再查 `NodeRegistry` 中的 `NodeInfo.addrs.flight`。
3. **S1-L5 未选中行口径与快路径（已裁定）**：不满足 `where`（含求值为 `NULL`）的行仅计入 `NumberUnselectedRows`，不计入 `NumberFilteredRows`，不触发 `max_filter_ratio`；无表达式且无 `where` 的请求继续走零开销 `ColumnBinding` 快路径，`ferrolap-load` 保持不依赖 `ferrolap-query`。
4. **S1-L6 信封加密归属（已裁定）**：`aes-gcm = "=0.11.1"` 收敛在 `ferrolap-catalog` 内实现，Secret 键空间为 `c/sec/{name}`，采用随机 32 字节 DEK + 随机 96-bit nonce + AAD 绑定，随机值经 `aes_gcm::aead::Generate` 的 `generate()` / `try_generate()` 生成，全链路脱敏；`FILES()` 读 S3 复用 `S3Store` 同步路径，不做异步作业队列。
5. **S1-L7 `rdkafka` 隔离与零成本测试（已裁定）**：`rdkafka = "=0.39.0"` 仅挂在 `ferrolap-load` 的可选 `kafka` feature 下，关闭默认 `libz` 特性（`features = ["tokio"]`）；默认构建不编译 C 代码，所有常规自动化测试基于 `KafkaConsumerSource` trait + 进程内 `MockKafkaConsumer` 完成，真实 Kafka 测试标注 `#[cfg(feature = "kafka")]` + `#[ignore]`。`--all-features` 的编译步骤需要 `make`，而 `scripts/check-deps.sh` 与 `cargo deny` 只解析依赖，不需要 `make`。
6. **无需 Wei 额外决策的未决项（已裁定）**：5 项已批准依赖均在现有 `deny.toml` 下实测通过 `cargo deny check bans licenses sources`，无需放宽任何许可证或 bans 规则，本批不存在需要 Wei 额外决定的阻塞项。
7. **S1-L7 安全范围与 Secret 前置（已裁定）**：本批 Routine Load 只支持 `plaintext` 无认证连接；TLS 与全部 SASL 机制返回 `ErrorKind::Unsupported`。本批 `Kafka` Secret 不参与连接、不解密、不注入凭据；S1-L6 合入前带 `secret` 属性的语句返回 `ErrorKind::Unsupported`，合入后只做 Secret 引用校验（存在且类型为 `Kafka`）与保存，连接仍走 `plaintext`。
8. **S1-L5 `sqlparser` 来源（已裁定）**：经 `datafusion::sql::sqlparser` 重导出使用，不新增直接依赖边，`Cargo.lock` 不增包；S1-L5 基于已合入 S1-L4 的 `38ef5ed` 开发。
