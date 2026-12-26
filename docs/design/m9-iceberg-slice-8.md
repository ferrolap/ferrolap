# M9 Iceberg 第八切片设计：外部目录 HTTPS/TLS 与 REST `credential` OAuth2

- **基线提交**：`origin/main` `38ef5ed`（含 #235 M9-6A、#240 M9-7A、#241 S1-P1、#242 S1-L4）
- **关联总览**：`docs/design/phase1-batch8-slices.md`
- **依赖审批状态**：`hyper-rustls = "=0.27.11"`、`rustls = "=0.23.49"`、`webpki-roots = "=1.0.12"` — **已批准（Wei 批准，项目经理于 2026-12-25 转达）**
- **硬约束**：不修改 `deny.toml` 与 `.github/`；不引入 Iceberg v1、嵌套类型与外部表写入；保持零成本本机构建与零外部网络依赖的自动化测试。

**实现状态核对（截至 `origin/main` `c059368`，2026-12-26）**

下文正文保留本设计撰写与评审时的基线描述（含当时的“在途”“未合入”等说法）；当前实现状态以本节为准。

| 切片 / 事项 | 当前状态 |
| --- | --- |
| M9-8A 外部目录 HTTPS/TLS 与 REST OAuth2 `client_credentials` | 已完成：#249（`c975e3c`） |

---

## 1. 背景与目标

截至 `38ef5ed`，M9 外部目录已完成文件系统目录、S3 沙箱、REST 目录、时间旅行、schema 演化与只读元数据表（`$snapshots` / `$refs` / `$history` / `$manifests` / `$files`），但仍有两项生产接入缺口：

1. **HTTPS/TLS 通道缺失**：`ferrolap-catalog/src/external.rs`（`validate_iceberg_rest_uri` 与 `validate_storage_endpoint`）、`ferrolap-storage-api/src/s3/mod.rs`（`S3Store`）与 `ferrolap-query/src/iceberg/rest.rs`（`IcebergRestClient`）均仅接受明文 `http://`，遇到 `https://` 返回 `ErrorKind::Unsupported`。
2. **REST `credential` OAuth2 未实现**：按 M9-4B 裁定，`CREATE EXTERNAL CATALOG` 仅配置 `credential` 时目录注册成功，但在构建 `IcebergRestClient` 时返回 `ErrorKind::Unsupported`，无法向 REST 目录换取 bearer token。

本切片（**M9-8A**）在不修改 `deny.toml` 的前提下，接入 `hyper-rustls` + `rustls`（`ring` 后端）+ `webpki-roots`，一次打通外部目录 REST 与 S3 对象存储的 HTTPS/TLS 访问，并实现 Iceberg REST 规范定义的 OAuth2 `client_credentials` 认证与令牌缓存刷新。

---

## 2. 子切片 M9-8A：外部目录 HTTPS/TLS 与 REST OAuth2

- **负责角色**：查询引擎工程师
- **主责模块 / 文件**：
  - 根 `Cargo.toml` 与 `Cargo.lock`（新增 `hyper-rustls`、`rustls`、`webpki-roots` 精确 pin）
  - `crates/ferrolap-storage-api/Cargo.toml`、`crates/ferrolap-storage-api/src/s3/tls.rs`（新文件，共享 TLS connector 构造）、`crates/ferrolap-storage-api/src/s3/client.rs`、`crates/ferrolap-storage-api/src/s3/mod.rs`
  - `crates/ferrolap-catalog/src/external.rs`（放开 `https://` URI/endpoint 校验，补充 `oauth2-server-uri` 与 `scope` 校验，保持 `token`/`credential` 互斥）
  - `crates/ferrolap-query/Cargo.toml`、`crates/ferrolap-query/src/iceberg/rest.rs`、`crates/ferrolap-query/src/iceberg/mod.rs`、`crates/ferrolap-query/src/iceberg/s3_sandbox.rs`
  - 测试：`crates/ferrolap-storage-api/src/s3/tests.rs`、`crates/ferrolap-query/src/iceberg/m9_8a_tls_oauth_tests.rs`（新文件）
  - 测试依赖：`ferrolap-query` 与 `ferrolap-storage-api` 的 `[dev-dependencies]` 声明 `tokio-rustls = { workspace = true }`，根 `Cargo.toml` 增加 `tokio-rustls = { version = "=0.26.6", default-features = false, features = ["ring", "tls12"] }`；预生成测试证书与私钥以 PEM 文件内嵌在测试目录（如 `crates/ferrolap-query/src/iceberg/testdata/`）
- **不触碰项（非目标）**：
  - 不修改 `deny.toml` 与 `.github/`。
  - 不实现客户端双向 mTLS 证书、PKCS#11 或自定义 OS 证书库加载（后续里程碑评估）。
  - 不实现外部目录写入、Iceberg v1 读路径或嵌套类型列输出。
  - 不修改 MySQL / HTTP 服务端监听端口的 TLS（本切片仅覆盖出站 HTTP/HTTPS 客户端）。
  - 不新增全局用户可见配置键。

### 2.1 TLS 依赖选型与后端裁定

| crate | 精确 pin | 特性配置 | 许可证 | 引入 crate | `Cargo.lock` 增量（实测） | `cargo-deny`（实测） |
| --- | --- | --- | --- | --- | --- | --- |
| `hyper-rustls` | `=0.27.11` | `default-features = false`, `features = ["http1", "http2", "ring", "tls12", "webpki-tokio"]` | Apache-2.0 OR ISC OR MIT | `ferrolap-storage-api`、`ferrolap-query` | 与下方两项合计 **+19 包**（9 个跨平台包 + 10 个 `windows-*` 目标包） | `bans ok, licenses ok, sources ok` |
| `rustls` | `=0.23.49` | `default-features = false`, `features = ["ring", "std", "tls12"]` | Apache-2.0 OR ISC OR MIT | `ferrolap-storage-api`、`ferrolap-query` | 计入上行 | `bans ok, licenses ok, sources ok` |
| `webpki-roots` | `=1.0.12` | 默认 | CDLA-Permissive-2.0 | `ferrolap-storage-api` | 计入上行 | `bans ok, licenses ok, sources ok` |

- **加密后端裁定为 `ring`（已裁定）**：
  - 实测 `aws-lc-rs = 1.20.0` 会引入 `aws-lc-sys` 与 `cmake` 构建依赖（本机缺少 `cmake` / `g++` / `make`），且锁定包增量更大（+23 包）。
  - 实测 `ring = 0.17.14` 仅需标准 C 编译器（本机已有 `gcc`/`cc`），在无 `cmake`/`make` 的本机环境下 `cargo check -p ring` 3.3 秒编通，且无需修改 `deny.toml` 即通过 `cargo deny check bans licenses sources`。
- **根证书 crate 裁定为 `webpki-roots = "=1.0.12"`（已裁定）**：
  - `deny.toml` 的 `licenses.allow` 已包含 `CDLA-Permissive-2.0`。
  - 相比 `rustls-native-certs = 0.8.5`（实测 +24 包，引入 `openssl-probe`、`security-framework`、`schannel` 等平台证书库绑定），`webpki-roots` 为纯 Rust 静态 Mozilla CA 集合（+19 包），在精简 Linux 容器与不同发行版之间行为完全确定，无宿主机 `/etc/ssl/certs` 缺失风险。
- **`scripts/check-deps.sh` 影响**：无需修改白名单；`ferrolap-storage-api` 仍不触及 DataFusion、Parquet 或任何具体存储/协议实现，实测 `scripts/check-deps.sh` 通过。

### 2.2 共享 HTTPS Connector 与 `S3Store` 升级

1. **共享 TLS 构造模块（`crates/ferrolap-storage-api/src/s3/tls.rs`）**：
   - 暴露 `pub fn build_https_connector(extra_ca_pem: Option<&[u8]>) -> Result<HttpsConnector<HttpConnector>>`：
     - 显式使用 `rustls::crypto::ring::default_provider()` 构造 `ClientConfig`，不依赖进程级全局默认 provider 安装顺序，避免多测试并行初始化竞态。
     - 生产路径（`extra_ca_pem == None`）加载 `webpki_roots::TLS_SERVER_ROOTS`；测试路径（`extra_ca_pem == Some(pem)`）解析 PEM 根证书加入 `RootCertStore`，使进程内自签 TLS 服务端无需修改系统信任库即可完成严格证书校验。
     - 构造 `HttpsConnectorBuilder::new().with_tls_config(tls_cfg).https_or_http().enable_http1().build()`（S3 客户端保持 HTTP/1.1；REST 客户端可通过独立 helper 启用 `enable_http1().enable_http2()`）。
     - 禁止提供任何跳过证书校验的开关（不接受 `insecure_skip_verify` 类属性）。
2. **`S3Store`（`crates/ferrolap-storage-api/src/s3/mod.rs` 与 `client.rs`）**：
   - `S3Settings::endpoint` 放开 `https://host[:port]` 校验（仍禁止路径、query、userinfo）。
   - `https://` 端点不受 `allow_http` 限制（始终允许，包括非 loopback 地址）；明文 `http://` 保持既有规则（非 loopback 地址必须显式配置 `allow_http = true`，否则返回 `ErrorKind::InvalidArgument`）。
   - `S3HttpClient` 底层 `Client<HttpConnector, ...>` 替换为 `Client<HttpsConnector<HttpConnector>, ...>`，请求 URI 按端点原始 scheme（`http` 或 `https`）拼装；SigV4 签名仅依赖 `Host`、路径与查询参数，不受 scheme 切换影响。
   - `S3Store` 新增 `#[cfg(test)]` 或受控构造入口 `with_extra_ca_pem`，供 M9-8A 与 S1-L6 进程内 HTTPS 测试使用。

### 2.3 外部目录属性校验与 OAuth2 `client_credentials`

1. **属性校验（`crates/ferrolap-catalog/src/external.rs`）**：
   - `validate_iceberg_rest_uri` 与 `validate_storage_endpoint`：接受 `http://` 与 `https://`；其他 scheme 返回 `ErrorKind::InvalidArgument`。
   - `validate_token_credential`：继续保持既有强校验——同时设置 `token` 与 `credential` 返回 `ErrorKind::InvalidArgument`；空字符串或含 CR/LF 返回 `ErrorKind::InvalidArgument`。
   - 新增可选属性校验（均纳入 `SHOW` 展示，不属敏感字段）：
     - `oauth2-server-uri`：可选；若提供，必须通过与 `uri` 同口径的 `http://` / `https://` 校验（无 CR/LF、合法 host），缺省时取 `<uri>/v1/oauth/tokens`。
     - `scope`：可选；若提供，不得为空白或含 CR/LF，缺省为 `"catalog"`。
   - 脱敏规则不变：`credential`、`token` 与任何包含 `secret`/`token`/`credential` 的字段在 `Debug`、`SHOW`、日志与错误消息中一律脱敏，绝不输出明文。
2. **OAuth2 令牌获取与缓存（`crates/ferrolap-query/src/iceberg/rest.rs`）**：
   - `IcebergRestClient` 底层客户端升级为 `Client<HttpsConnector<HttpConnector>, Full<Bytes>>`。
   - 认证模式枚举：
     - `RestAuth::None`（未配置 `token` 与 `credential`）
     - `RestAuth::StaticToken(String)`（配置了 `token`）
     - `RestAuth::OAuth2(Arc<OAuth2TokenManager>)`（配置了 `credential`）
   - `credential` 解析规则（遵循 Iceberg REST 规范）：
     - 若包含 `:`：按**第一个** `:` 拆分为 `(client_id, client_secret)`；任一段为空返回 `ErrorKind::InvalidArgument`。
     - 若不含 `:`：整段作为 `client_secret`，不发送 `client_id` 字段。
   - 令牌请求：
     - `POST <oauth2-server-uri>`，`Content-Type: application/x-www-form-urlencoded`，表单字段 `grant_type=client_credentials`、`client_secret=<...>`、可选 `client_id=<...>`、`scope=<scope>`（按 RFC 3986 percent-encoding 编码）。
     - 解析 JSON 响应：必选 `access_token`（非空字符串）与 `token_type`（不区分大小写等于 `bearer`）；可选 `expires_in`（秒，缺省按 300 秒保守缓存）。
     - 并发与刷新：`OAuth2TokenManager` 使用 `tokio::sync::Mutex<Option<CachedToken>>`，在 `now + refresh_margin`（`min(expires_in / 5, 60s)`）前命中缓存；过期后单次加锁刷新避免惊群。
     - 401 重试：携带 OAuth2 令牌请求 REST 接口收到 HTTP 401 时，使当前缓存失效并强制刷新一次令牌后重试一次；二次仍 401 则返回 `ErrorKind::AccessDenied`。
3. **错误类别映射**：
   - 非法 URI/endpoint、非法 `credential` 格式、同时传 `token` 与 `credential`、非法 `oauth2-server-uri` -> `ErrorKind::InvalidArgument`。
   - OAuth2 端点返回 HTTP 400/401/403 或业务请求重试后仍 401/403 -> `ErrorKind::AccessDenied`（错误消息中禁止包含 `client_secret` 或 `access_token`）。
   - TLS 握手失败、证书校验失败（域名不匹配 / 未知 CA / 过期证书）、连接超时 -> `ErrorKind::Timeout`（超时）或 `ErrorKind::Internal`（含明确 TLS 失败上下文）。

### 2.4 文件触点与合入顺序

- **与 S1-L6（`FILES()` 读 S3）的触点**：两者均使用 `ferrolap-storage-api` 的 `S3Store`，但 S1-L6 仅调用 `S3Store` 既有构造与 `ObjectStore` 接口，不修改 `s3/client.rs` 与 `s3/mod.rs`；根 `Cargo.toml` / `Cargo.lock` 为共同触点，按统一规则由**后合入的一方把 `main` merge 进自己的分支解决冲突，只追加新提交**。
- **可立即开工**：不依赖 S1-E3 或其他第八批切片，可独立合入。

### 2.5 测试验收标准（M9-8A）

1. **进程内 HTTPS REST 目录端到端**：使用 `tokio-rustls` 与**预先生成并内嵌**的测试证书、私钥在 `127.0.0.1:0` 启动进程内 HTTPS REST 服务，配置受信任测试 CA 后，通过 `CREATE EXTERNAL CATALOG`（`uri = 'https://127.0.0.1:<port>/v1'`）完成 `SHOW TABLES`、`DESC`、`SELECT` 与 `$snapshots` 查询。
2. **证书校验严格性**：连接上述进程内 HTTPS 服务但不注入测试 CA（或证书域名不匹配）时，连接失败并报错，确认未跳过证书校验。
3. **进程内 HTTPS S3 外部表端到端**：在 `127.0.0.1:0` 启动进程内 HTTPS Fake S3，外部表数据文件与 manifest 均经 `https://` 读取，`SELECT` 行数与内容正确；`https://` 端点在 `allow_http = false` 时正常放行，明文 `http://` 非 loopback 端点在 `allow_http = false` 时仍被拒绝。
4. **OAuth2 `client_credentials` 全流程**：
   - 仅配置 `credential = 'client_a:secret_b'` 时，首次请求自动 `POST /v1/oauth/tokens` 换取 bearer token 并在后续请求携带 `Authorization: Bearer <token>`。
   - 第二次请求命中缓存，不再重复调用 `/v1/oauth/tokens`。
   - 服务端模拟令牌过期返回 401 时，客户端自动刷新令牌并单次重试成功；持续 401 时返回 `ErrorKind::AccessDenied`。
   - 配置自定义 `oauth2-server-uri` 与 `scope` 时请求打到指定地址与 scope；同时配置 `token` 与 `credential` 仍返回 `ErrorKind::InvalidArgument`。
5. **凭证脱敏**：OAuth2 失败错误消息、`Debug` 输出与 `SHOW` 结果中均不包含 `secret_b` 或 `access_token` 原文。
6. **门禁验证**：`cargo deny check bans licenses sources` 与 `scripts/check-deps.sh` 均通过，且 `deny.toml` 与 `.github/` 零改动；`cargo deny check bans` 允许出现 `windows-sys` 重复版本警告（`0.52.0` 与 `0.61.2`，仅 Windows 目标包）。

**测试依赖与测试证书（已裁定）**：
- `tokio-rustls` 的来源：`38ef5ed` 的 `Cargo.lock` 中没有 `tokio-rustls`。在基于 `38ef5ed` 的临时工作树中按 §2.1 接入 `hyper-rustls`、`rustls`、`webpki-roots` 后，`Cargo.lock` 从 423 增至 442（+19），其中包含 `tokio-rustls 0.26.6`；`cargo tree -i tokio-rustls` 显示它只由 `hyper-rustls 0.27.11` 引入（`hyper-rustls` 的依赖声明为 `tokio-rustls` `0.26`，`default-features = false`）。再把 `tokio-rustls = "=0.26.6"` 加入 `ferrolap-query` 与 `ferrolap-storage-api` 的 `[dev-dependencies]` 后，包数仍为 442，`Cargo.lock` 只在这两个 workspace 包的依赖列表中多出 `tokio-rustls` 一项，没有新增第三方包；`cargo deny --all-features check bans licenses sources` 仍为 ok。传递依赖不能在测试代码中直接引用，所以需要这条新增的直接依赖边，但它不引入新包，也不超出已批准的 TLS 依赖范围。
- 精确 pin：`tokio-rustls = "=0.26.6"`，`default-features = false`，`features = ["ring", "tls12"]`，与 `hyper-rustls` 引入的版本和 `ring` 后端一致。
- 测试证书：CA 证书、服务端证书与私钥一律使用预先生成好的 PEM 文件，通过 `include_bytes!` / `include_str!` 内嵌进测试；测试运行时不生成证书，也不引入证书生成库（不在已批准依赖范围内）。PEM 解析使用 `rustls` 重导出的 `rustls::pki_types::pem::PemObject`（`from_pem_slice` / `pem_slice_iter`），不新增 `rustls-pemfile`。测试证书只用于 `127.0.0.1` 的进程内服务，不含任何真实凭据。

---

## 3. 架构裁定

1. **TLS 加密后端与根证书（已裁定）**：统一使用 `rustls = "=0.23.49"`（`ring` 后端）+ `hyper-rustls = "=0.27.11"` + `webpki-roots = "=1.0.12"`，关闭默认特性，显式传入 `ring::default_provider()`，不引入 `aws-lc-rs` 或平台证书库绑定。
2. **禁止跳过证书校验（已裁定）**：生产代码不提供 `insecure_skip_verify` 或关闭 TLS 校验的属性；进程内自签证书测试通过显式注入测试 CA PEM 完成严格校验。
3. **`S3Store` 与 REST 共享 TLS 构造（已裁定）**：TLS connector 构造沉淀在 `ferrolap-storage-api::s3::tls`，供 `S3Store` 与 `IcebergRestClient` 共用，避免重复配置与行为漂移。
4. **OAuth2 认证边界（已裁定）**：仅支持 Iceberg REST 规范的 `client_credentials` 授权类型与 `bearer` 令牌；`token` 与 `credential` 保持互斥（同传返回 `ErrorKind::InvalidArgument`）；401 最多自动刷新重试 1 次。
5. **测试依赖与证书（已裁定）**：进程内 HTTPS 测试服务端使用 `tokio-rustls = "=0.26.6"`（`default-features = false`，`features = ["ring", "tls12"]`）作为 dev 依赖，它是 `hyper-rustls` 的传递依赖，加入 dev 依赖后 `Cargo.lock` 不增包；测试证书与私钥为预先生成并内嵌的 PEM，不在运行时生成。
