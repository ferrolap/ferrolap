# Ferrolap 阶段 1 第八批并行切片设计：5 项已批准依赖接入

- **基线提交**：`origin/main` `93502bd`（含 #237 S1-F3、#238 S1-C3、#239 S1-E8、#240 M9-7A）
- **在途前置**：S1-E3（`phase1/s1-e3-multi-node-control-plane`，本地 HEAD `05dbf22`，工作树 `/workspace/ferrolap-phase1-s1-e3`，第三轮评审修复中）；S1-F4 / S1-L4 / S1-P1 处于收尾或评审中
- **配套 M9 设计**：`docs/design/m9-iceberg-slice-8.md`（子切片 M9-8A）
- **核心主题**：落地 Wei 已批准的 5 项依赖（项目经理于 2026-12-25 转达），补齐阶段 1 跨节点 Arrow Flight 数据面、Stream Load 表达式与过滤、`FILES()` 读 S3 + Secret 信封加密、Kafka Routine Load 与 Iceberg 外部目录 HTTPS/OAuth2 五大能力。
- **硬约束**：
  - 全部 5 项依赖已于临时独立工作树完成 `cargo metadata`、`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 实测，**不修改 `deny.toml` 与 `.github/`**。
  - 严格排除所有未批准项（`serde_json` 升级、gzip/zstd 解压库、#101、#110、#121、#126、`COM_STMT_RESET`、`DphypJoinReorder`、Iceberg v1、嵌套类型、外部表写入）。
  - 遵循零成本与零外部服务依赖原则：所有自动化测试均在进程内或本地 mock 完成。
  - 并行冲突统一规则：任意两分支触及同一文件时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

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
  - **阶段 B（S1-E3 合入 `main` 后 merge `main` 接线）**：
    - `crates/ferrolap-query/src/distributed/mod.rs`（导出 Flight 数据面类型）
    - `crates/ferrolap-query/src/distributed/grpc_dispatcher.rs`（跨节点 shuffle 与大结果集走 `FlightExchangeClient`，复用 S1-E3 控制面调度与取消令牌）
    - `crates/ferrolap-server/src/cluster.rs`（`ComputeNodeHandle` 启动 Flight 服务并将真实监听地址写入既有 `NodeAddrs::flight` 字段，`crates/ferrolap-catalog/src/node.rs:84`）
    - `crates/ferrolap-server/tests/s1e4_flight_exchange.rs`（新文件：3 元数据节点 + 2 计算节点跨进程 Flight shuffle / 聚合 / Join 端到端验收）
- **不触碰项（非目标）**：
  - 不修改 S1-E3 的 Raft 节点租约模型与 `remote_sql.rs` 远程 SQL 子集判定规则。
  - 不引入 `FlightSQL` 外部客户端协议（`arrow-flight` 仅用于内部计算节点间数据面 Exchange）。
  - 不实现 TLS 加密内部集群通信（后续安全里程碑处理）。
  - 不涉及 `DphypJoinReorder` 与 #110 2PC。

### 2.1 与在途 S1-E3 的两阶段衔接方式

核实 `/workspace/ferrolap-phase1-s1-e3`（分支 `phase1/s1-e3-multi-node-control-plane`，HEAD `05dbf22`，已提交 3 轮实现与评审修复）：S1-E3 已在 `ferrolap-query` 中引入 `tonic`/`prost` 并在 `grpc_dispatcher.rs`（2143 行）和 `ferrolap-server/src/cluster.rs`（454 行）落地了控制面 `FragmentDispatcher` 与多节点集群句柄；当前仍在等待复审合入。为避免等待空转且杜绝提前复制 S1-E3 代码导致合并冲突：

1. **阶段 A（立即开工，基于 `main` `93502bd`）**：仅新增 `flight_exchange.rs` 与 `tests_s1e4_flight.rs`，只依赖 `main` 上已有的 `ExchangeTransport`（`exchange.rs`）、`FragmentId` / `QueryId`、`RecordBatchMessage` 与 `CancellationToken`，**完全不碰 `grpc_dispatcher.rs` 与 `cluster.rs`**。
2. **阶段 B（S1-E3 合入 `main` 后）**：将最新 `main` merge 进 S1-E4 分支，在 `grpc_dispatcher.rs` 与 `cluster.rs` 完成 3 处接线：
   - 计算节点启动时绑定 `127.0.0.1:0`（或配置地址）的 `FlightExchangeServerHandle`，把实际地址注册到 `NodeAddrs { rpc, flight, .. }`；
   - `GrpcFragmentDispatcher` 对包含跨节点 shuffle（`OutputPartitioning::Hash` / `Broadcast`）或结果估算超过控制面内联阈值（默认 `1 MiB`）的 fragment，下发携带目标 `flight` 地址与 `ExchangeTicket` 的执行计划；
   - 协调节点或下游计算节点通过 `FlightExchangeClient` 经 `do_put` / `do_get` 流式收发 `RecordBatch`，控制面仅传递轻量状态与取消信号。

### 2.2 接口与关键数据结构

1. **`ExchangeTicket`**（紧凑 JSON 编码放入 `arrow_flight::Ticket` / `FlightDescriptor::cmd`）：
   - `query_id: u64`、`fragment_id: u32`、`partition_id: u32`、`sender_node: u64`、`epoch: u64`。
2. **`FlightExchangeService`**（实现 `arrow_flight::flight_service_server::FlightService`）：
   - 内部维护以 `(QueryId, FragmentId, partition_id)` 为键的有界 `tokio::sync::mpsc::Sender<Result<RecordBatch>>` 注册表（默认通道容量 16 个批次，形成自然背压）。
   - `do_put`：上游计算节点推送分片流，服务将 `FlightData` 经 `FlightRecordBatchStream` 解码为 `RecordBatch` 并写入对应有界通道；查询取消或未知 ticket 时立即返回 gRPC `CANCELLED` / `NOT_FOUND`。
   - `do_get`：下游节点（或协调节点）按 `ExchangeTicket` 拉取对应通道的 `RecordBatch` 流，经 `FlightDataEncoderBuilder` 编码为 `FlightData` 流返回；单条 Flight 消息编解码上限显式设为 `20 MiB`（与 S1-E3 控制面一致），并在发送侧按目标批次大小（默认 `4 MiB`）切分超大 `RecordBatch`，避免触碰 gRPC 帧上限。
   - 未使用的 `FlightService` RPC（`handshake`、`list_flights`、`get_flight_info`、`poll_flight_info`、`get_schema`、`do_action`、`list_actions`、`do_exchange`）一律返回 `tonic::Status::unimplemented`。
3. **`FlightExchangeClient`**（实现既有 `ExchangeTransport` trait）：
   - 按目标 `flight` 地址复用 `tonic::transport::Channel` 连接池；超时、断连、取消分别映射为 `ErrorKind::Timeout`、`ErrorKind::Internal`、`ErrorKind::Cancelled`；非法 ticket 或协议解码错误映射为 `ErrorKind::InvalidArgument` / `ErrorKind::Internal`。

### 2.3 测试验收标准（S1-E4）

1. **阶段 A 独立单测**：进程内启动两个 `FlightExchangeServerHandle`，通过 `FlightExchangeClient` 完成多分区并发 `do_put` / `do_get` 流式传输，校验行数、列值与空批次 schema 保持完全一致；发送大于 `16 MiB` 的多批次数据集时自动分片流式传输成功，不触发 `4 MiB` 默认帧限制。
2. **背压与取消**：下游停止消费时上游 `do_put` 在有界通道满后阻塞而不无限涨内存；触发 `CancellationToken` 后双方在 1 秒内收敛为 `ErrorKind::Cancelled` 并清理注册表条目，无任务泄漏。
3. **阶段 B 多节点集成验收（待 S1-E3 合入后）**：3 元数据节点 + 2 计算节点集群中，执行跨节点 hash shuffle 聚合与 Join 查询，数据面完全经 `NodeAddrs::flight` 传输，结果与单机执行逐行一致；杀死发送侧计算节点后协调节点返回明确错误且不挂起。
4. **门禁验证**：`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 通过，`arrow-flight` 与 `arrow` 保持单一版本 `59.3.3`。

---

## 3. 子切片 S1-L5：Stream Load `columns` 表达式与 `where` 过滤

- **负责角色**：数据接入工程师
- **引入依赖**：`ferrolap-load` 新增依赖 workspace 已有的 `datafusion = "=55.3.0"`（许可证 `Apache-2.0`；实测 `Cargo.lock` 增量 **+0 包**；`cargo-deny` 通过；`scripts/check-deps.sh:104` 的 `allowed_direct` 已包含 `ferrolap-load`，**无需修改 `scripts/check-deps.sh`**）。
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
- 与在途 S1-L4 在 `ferrolap-load/src/options.rs` 与 `ferrolap-http/src/stream.rs` 有轻触点，若 S1-L4 先合入则 merge `main` 解决冲突。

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
   - 随机性来源：使用 `aes_gcm::aead::OsRng`（随 `aes-gcm` 附带，不新增依赖）生成每次独立的 32 字节 DEK 与 96-bit nonce。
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
- **引入依赖**：`rdkafka = "=0.39.0"`（workspace 已预留；挂在 `ferrolap-load` 的可选依赖，复用 `crates/ferrolap-load/Cargo.toml:16` 已预留的 `kafka` feature：`kafka = ["dep:rdkafka"]`，配置 `default-features = false, features = ["tokio"]`；许可证 `MIT`，内嵌 `librdkafka 2.16.0` 为 `BSD-2-Clause`；实测 `Cargo.lock` 增量 **+4 包**：`rdkafka@0.39.0`、`rdkafka-sys@4.11.1+2.16.0`、`num_enum@0.7.6`、`num_enum_derive@0.7.6`；`cargo-deny` 默认与 `--all-features` 均通过）。
  - **`scripts/check-deps.sh` 更新**：将 `rdkafka` 从 `banned` 集合移除；将原第 200-202 行“禁止 `kafka` feature 启用 `rdkafka`”的检查改为两条守卫：（a）默认特性下 `rdkafka` 不得进入依赖解析图；（b）`--all-features` 下 `rdkafka` 仅允许作为 `ferrolap-load` 的可选依赖出现，禁止其他 crate 直接依赖。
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
| **Bundled 静态构建（推荐开启 `kafka` 时使用）** | `--features ferrolap-load/kafka`（`default-features = false, features = ["tokio"]`） | `gcc`/`cc` + `make` + POSIX `sh` | 关闭 `libz` 后 `build.rs` 自动传 `--disable-zlib --disable-ssl --disable-gssapi --disable-curl --disable-zstd --disable-lz4-ext`，仅执行 `./configure && make` 静态编译 `librdkafka`；**无需 `cmake`、`pkg-config`、`zlib-dev` 或 `g++`** |
| **系统动态链接（备选）** | `dynamic-linking` | `pkg-config` + 系统 `librdkafka-dev` | 通过 `pkg-config` 探测并动态链接系统库 |
| **CMake 构建（不采用）** | `cmake-build` | `cmake` + `make`/`ninja` + C/C++ | 引入额外 `cmake` crate 与本机构建工具，本批不启用 |

- **开发机免费补齐方式**：
  - Debian / Ubuntu：`sudo apt-get install -y make`（即可启用 bundled 静态构建）；若偏好系统动态库，则装 `sudo apt-get install -y pkg-config librdkafka-dev`。
  - macOS：Xcode Command Line Tools 自带 `cc` 与 `make`，零额外安装。
- **测试零外部服务约束**：
  - 所有 CI 与默认 `cargo test` 均使用进程内 `MockKafkaConsumer` 覆盖调度、提交、容错与边界条件；
  - 真实 Kafka 集成测试（连接本地 `127.0.0.1:9092`）统一标注 `#[cfg(feature = "kafka")]` 与 `#[ignore]`，仅由开发者本地手动运行。

### 5.2 架构接口与 Exactly-Once 提交

1. **消费者抽象（`consumer.rs`）**：
   - 定义 `#[async_trait] pub trait KafkaConsumerSource: Send + Sync`：
     - `async fn fetch_metadata(&self, topic: &str) -> Result<Vec<PartitionWatermark>>`（返回每个分区的 `low_offset` / `high_offset`）；
     - `async fn assign_and_poll(&self, assignments: &[(i32, i64)], max_rows: usize, max_bytes: usize, max_wait: Duration) -> Result<Vec<KafkaRecord>>`（按指定分区与起始 offset 拉取，`isolation.level = read_committed`，跳过已中止事务与控制批次）。
   - `MockKafkaConsumer`（默认编译）：进程内可编程分区日志，支持注入事务中止消息、offset 跳跃、retention 裁剪（`next_offset < low_offset`）与瞬态网络故障。
   - `RdkafkaConsumerSource`（`#[cfg(feature = "kafka")]`）：封装 `rdkafka::consumer::StreamConsumer`，硬编码 `enable.auto.commit = false` 与 `isolation.level = read_committed`；若作业引用了 `Kafka` Secret，经 `SecretStore` 解密注入 SASL 凭据且全程脱敏。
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

---

## 6. 并行排布与推进顺序总表

| 角色 | 本批切片 | 文档位置 | 新增直接依赖 | 与其他分支触点 | 建议开工与合入顺序 |
| --- | --- | --- | --- | --- | --- |
| **查询引擎工程师** | **M9-8A**（外部目录 HTTPS/TLS 与 REST OAuth2） | `m9-iceberg-slice-8.md` | `hyper-rustls`、`rustls`、`webpki-roots` | 根 `Cargo.toml` / `Cargo.lock`（其余全在 `s3/tls.rs`、`s3/client.rs`、`s3/mod.rs`、`external.rs`、`iceberg/rest.rs`） | **立即开工**，可率先合入 |
| **存储引擎工程师** | **S1-L6**（Secret 信封加密与 `FILES()` 读 S3） | 本文 §4 | `aes-gcm` | 根 `Cargo.toml` / `Cargo.lock`、`scripts/check-deps.sh`、`config.rs`、`keys.rs` | S1-F4 收尾后**立即开工**，独立合入 |
| **数据接入工程师** | **S1-L5**（Stream Load `columns` 表达式与 `where`） | 本文 §3 | `ferrolap-load` + `datafusion`（+0 lock） | `ferrolap-load/Cargo.toml`、`options.rs`（与 S1-L4 轻触点） | S1-L4 收尾后**立即开工**，先于 S1-L7 合入 |
| **数据接入工程师** | **S1-L7**（Kafka Routine Load） | 本文 §5 | `rdkafka`（可选 `kafka` feature） | `ferrolap-load/Cargo.toml`、`scripts/check-deps.sh`、`config.rs`、`keys.rs` | S1-L5 完成后开工（或并行，后合入方 merge `main`） |
| **分布式元数据工程师** | **S1-E4**（跨节点 Arrow Flight Exchange） | 本文 §2 | `arrow-flight` | 阶段 A 零冲突；阶段 B 触及 S1-E3 的 `grpc_dispatcher.rs` 与 `cluster.rs` | **阶段 A 立即开工**；S1-E3 合入后 merge `main` 完成阶段 B 并合入 |

冲突解决统一规则：任意两分支触及同一文件（如根 `Cargo.toml`、`Cargo.lock`、`scripts/check-deps.sh`、`keys.rs`、`config.rs`）时，**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。

---

## 7. 依赖清单总表（全部经临时工作树实测）

所有数据均在基于 `93502bd` 的 `/tmp` 独立临时工作树中通过 `cargo metadata --all-features`、`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 实测获得（实验完成后已清理）。基线 `Cargo.lock` 共 **423** 个包；5 项全部接入后共 **460** 个包（净增 **+37**，5 项增量互不重叠）。

| 切片 | crate 与精确 pin | 许可证 | 引入 crate | `Cargo.lock` 增量（实测） | `cargo-deny`（实测，不改 `deny.toml`） | `scripts/check-deps.sh` | 批准状态 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **S1-E4** | `arrow-flight = "=59.3.3"` | Apache-2.0 | `ferrolap-query` | **+2**（`arrow-flight`、`prost-types`） | `bans ok, licenses ok, sources ok` | 无需修改 | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **S1-L5** | `datafusion = "=55.3.0"`（workspace 已有） | Apache-2.0 | `ferrolap-load` | **+0** | `bans ok, licenses ok, sources ok` | 无需修改（已在 `allowed_direct`） | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **S1-L6** | `aes-gcm = "=0.11.1"` | Apache-2.0 OR MIT | `ferrolap-catalog` | **+12**（`aes-gcm`、`aes`、`aead`、`cipher`、`ctr`、`ghash`、`polyval` 等） | `bans ok, licenses ok, sources ok` | 从 `banned` 移除，限定仅 `ferrolap-catalog` 可直接依赖 | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **S1-L7** | `rdkafka = "=0.39.0"`（`default-features = false, features = ["tokio"]`, optional） | MIT（内嵌 `librdkafka` 为 BSD-2-Clause） | `ferrolap-load`（可选 `kafka` feature） | **+4**（`rdkafka`、`rdkafka-sys`、`num_enum`、`num_enum_derive`） | 默认与 `--all-features` 均 `bans ok, licenses ok, sources ok` | 从 `banned` 移除，默认禁止解析、`--all-features` 限定仅 `ferrolap-load` | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |
| **M9-8A** | `hyper-rustls = "=0.27.11"` + `rustls = "=0.23.49"` + `webpki-roots = "=1.0.12"`（`ring` 后端） | Apache-2.0 OR ISC OR MIT；`webpki-roots` 为 CDLA-Permissive-2.0 | `ferrolap-storage-api`、`ferrolap-query` | **+19**（`hyper-rustls`、`rustls`、`tokio-rustls`、`rustls-webpki`、`rustls-pki-types`、`webpki-roots`、`ring`、`untrusted`、`zeroize` + 10 个 `windows-*`） | `bans ok, licenses ok, sources ok` | 无需修改 | 已批准（Wei 批准，项目经理于 2026-12-25 转达） |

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
2. **S1-E4 数据面与 S1-E3 衔接（已裁定）**：Arrow Flight 数据面使用独立监听端口并发布到既有 `NodeAddrs::flight` 字段，单帧编解码上限显式配置为 `20 MiB` 并按 `4 MiB` 切分发送批次；S1-E4 分阶段 A（独立 `flight_exchange.rs`，立即开工）与阶段 B（S1-E3 合入后 merge `main` 接线）推进。
3. **S1-L5 未选中行口径与快路径（已裁定）**：不满足 `where`（含求值为 `NULL`）的行仅计入 `NumberUnselectedRows`，不计入 `NumberFilteredRows`，不触发 `max_filter_ratio`；无表达式且无 `where` 的请求继续走零开销 `ColumnBinding` 快路径，`ferrolap-load` 保持不依赖 `ferrolap-query`。
4. **S1-L6 信封加密归属（已裁定）**：`aes-gcm = "=0.11.1"` 收敛在 `ferrolap-catalog` 内实现，Secret 键空间为 `c/sec/{name}`，采用随机 32 字节 DEK + 随机 96-bit nonce + AAD 绑定，全链路脱敏；`FILES()` 读 S3 复用 `S3Store` 同步路径，不做异步作业队列。
5. **S1-L7 `rdkafka` 隔离与零成本测试（已裁定）**：`rdkafka = "=0.39.0"` 仅挂在 `ferrolap-load` 的可选 `kafka` feature 下，关闭默认 `libz` 特性（`features = ["tokio"]`）；默认构建不编译 C 代码，所有常规自动化测试基于 `KafkaConsumerSource` trait + 进程内 `MockKafkaConsumer` 完成，真实 Kafka 测试标注 `#[cfg(feature = "kafka")]` + `#[ignore]`。
6. **无需 Wei 额外决策的未决项（已裁定）**：5 项已批准依赖均在现有 `deny.toml` 下实测通过 `cargo deny check bans licenses sources`，无需放宽任何许可证或 bans 规则，本批不存在需要 Wei 额外决定的阻塞项。
