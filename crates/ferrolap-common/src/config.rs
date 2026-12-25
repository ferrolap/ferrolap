use std::collections::HashSet;
use std::net::IpAddr;
use std::path::Path;
use std::time::Duration;

use serde::Deserialize;

use crate::{Error, Result};

/// Process configuration. Unknown keys are ignored so this scaffold can load
/// the full sample in `conf/ferrolap.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct Config {
    /// Listener configuration.
    #[serde(default)]
    pub server: ServerConfig,
    /// MySQL frontend configuration.
    #[serde(default)]
    pub mysql: MysqlConfig,
    /// PostgreSQL frontend configuration.
    #[serde(default)]
    pub postgres: PostgresConfig,
    /// HTTP ingestion configuration.
    #[serde(default)]
    pub http: HttpConfig,
    /// Object storage and transaction configuration.
    #[serde(default)]
    pub storage: StorageConfig,
    /// Query execution settings.
    #[serde(default)]
    pub query: QueryConfig,
    /// Authentication configuration.
    #[serde(default)]
    pub auth: AuthConfig,
    /// Security and Secret encryption configuration.
    #[serde(default)]
    pub security: SecurityConfig,
}

/// Process listener settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// IP literal to bind, defaulting to IPv4 loopback.
    pub listen_host: String,
    /// Maximum number of concurrently admitted queries.
    pub max_concurrent_queries: usize,
    /// Maximum wait for a query slot.
    pub queue_timeout: String,
    /// Maximum number of concurrent synchronous loads.
    pub max_concurrent_loads: usize,
    /// Maximum number of concurrent background loads (Routine Load).
    pub max_concurrent_background_loads: usize,
}

/// Query execution limits.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct QueryConfig {
    /// Query memory budget as an integer percentage of process memory.
    pub memory_limit: String,
    /// Maximum execution time after admission.
    pub query_timeout: String,
}

impl QueryConfig {
    /// Parse the configured memory limit as a percentage in 1..=100.
    pub fn memory_limit_percent(&self) -> Result<u8> {
        self.memory_limit
            .trim()
            .strip_suffix('%')
            .and_then(|percent| percent.parse::<u8>().ok())
            .filter(|percent| (1..=100).contains(percent))
            .ok_or_else(|| {
                Error::invalid_argument(
                    "query.memory_limit must be an integer percentage from 1% to 100%",
                )
            })
    }
}

/// MySQL frontend settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct MysqlConfig {
    /// Whether to enable the MySQL frontend. Defaults to true.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// TCP port for the MySQL listener. Defaults to 9030.
    #[serde(default = "default_mysql_port")]
    pub port: u16,
    /// Server greeting version string. Defaults to [`Self::DEFAULT_SERVER_VERSION`].
    ///
    /// The product version is not appended. Callers that want a Ferrolap build
    /// identifier expose it elsewhere (for example `@@version_comment`).
    #[serde(default = "default_server_version")]
    pub server_version: String,
    /// 同时接纳的连接数上限，包含握手中的连接。
    #[serde(default = "default_mysql_max_connections")]
    pub max_connections: u32,
}

impl MysqlConfig {
    /// Default MySQL listen port (Doris / StarRocks compatible).
    pub const DEFAULT_PORT: u16 = 9030;
    /// Default Protocol 10 `server_version`. This is the whole greeting string.
    pub const DEFAULT_SERVER_VERSION: &'static str = "8.0.33-ferrolap";
    /// 默认连接数上限。
    pub const DEFAULT_MAX_CONNECTIONS: u32 = 1024;
}

/// PostgreSQL frontend settings.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct PostgresConfig {
    /// Whether to enable PostgreSQL. Startup validation currently rejects true.
    #[serde(default)]
    pub enabled: bool,
}

/// HTTP ingestion settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct HttpConfig {
    /// Whether to serve the HTTP listener. Defaults to true.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// TCP port for health, metrics, and Stream Load. Defaults to 8030.
    #[serde(default = "default_http_port")]
    pub port: u16,
    /// Maximum Stream Load body size, for example `"10GB"`.
    #[serde(default = "default_stream_load_max_bytes")]
    pub stream_load_max_bytes: String,
    /// Stream Load timeout used when the request omits `timeout`.
    #[serde(default = "default_stream_load_default_timeout")]
    pub stream_load_default_timeout: String,
    /// Maximum Stream Load timeout as a duration string.
    #[serde(default = "default_stream_load_max_timeout")]
    pub stream_load_max_timeout: String,
}

impl HttpConfig {
    /// Default HTTP listen port.
    pub const DEFAULT_PORT: u16 = 8030;
}

/// Object storage and transaction settings.
///
/// With the addition of the public `backend` field, downstream struct literals
/// must specify it or use `..Default::default()` to select the default backend.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct StorageConfig {
    /// Object-store backend. Defaults to memory when omitted.
    #[serde(default)]
    pub backend: StorageBackend,
    /// Process-local data directory (MVP §5.6). Defaults to `./data`.
    ///
    /// MetaStore files live at `<data_dir>/meta/ferrolap.redb`; the process
    /// mutex is `<data_dir>/LOCK`. Modeling this field does not change the
    /// default of [`StorageBackend`] and does not switch `Engine::open()` off
    /// the memory MetaStore.
    #[serde(default = "default_data_dir")]
    pub data_dir: String,
    /// Minimum age for orphan collection as a duration string.
    #[serde(default = "default_orphan_grace_period")]
    pub orphan_grace_period: String,
    /// Transaction timeout as a duration string.
    #[serde(default = "default_txn_timeout")]
    pub txn_timeout: String,
    /// Clock skew allowance for orphan collection as a duration string.
    #[serde(default = "default_skew")]
    pub gc_clock_skew_margin: String,
    /// 历史 Snapshot 保留窗口，时长字符串。
    ///
    /// 默认 `"24h"`（存储设计 §5.7）。此键已出现在示例配置中，本片把它接到
    /// `StorageConfig`。
    #[serde(default = "default_snapshot_retention")]
    pub snapshot_retention: String,
    /// 表头 CAS 冲突重试次数（存储设计 §5.5）。
    ///
    /// 不含首次尝试，总尝试次数为 n + 1；默认 10，合法范围 0..=100，越界时
    /// [`Config::validate`] 返回 InvalidArgument。用尽时提交返回可重试的
    /// `Conflict`（MySQL 1105 / HY000）。
    #[serde(default = "default_commit_max_retries")]
    pub commit_max_retries: u32,
    /// Metadata caches (`[storage.cache]`, storage design §7).
    #[serde(default)]
    pub cache: StorageCacheConfig,
    /// `[storage.compaction]`：Manifest 合并与数据 Compaction 参数（存储设计 §6.5）。
    ///
    /// Manifest 合并由 `manifest_merge` 控制（默认开启）。`enabled` 控制后台
    /// 自动数据 Compaction（size-tiered），默认关闭；也可由 `ADMIN COMPACT TABLE`
    /// 手动触发（不受 `enabled` 限制）。HTTP `POST /api/{db}/{table}/_compact`
    /// 由协议侧入口接线，不在本配置项中实现。
    #[serde(default)]
    pub compaction: StorageCompactionConfig,
    /// `[storage.s3]`：S3 后端的连接参数（存储设计 §4.2）。`backend = "s3"` 时必填。
    ///
    /// 凭据不在这里，只从环境变量 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 读取。
    #[serde(default)]
    pub s3: Option<StorageS3Config>,
    /// Directories `FILES()` may read (`storage.files_allowed_dirs`).
    ///
    /// Empty disables `FILES()`. Each entry is a local directory. At read time
    /// the requested path and every entry are canonicalized, resolving `..`
    /// and symlinks, and the file must lie inside an entry on a directory
    /// boundary. URL schemes in an entry are rejected at startup.
    #[serde(default)]
    pub files_allowed_dirs: Vec<String>,
}

/// `[storage.s3]`：S3 后端的连接参数（存储设计 §4.2）。未知键报错。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageS3Config {
    /// `http://host[:port]`，不带路径。阶段 0 只支持 http；`https` 拒绝启动。
    pub endpoint: String,
    /// 桶名（path-style 寻址）。
    pub bucket: String,
    /// 对象 key 前缀；默认空（桶根）。
    #[serde(default)]
    pub prefix: String,
    /// SigV4 签名区域，默认 `us-east-1`。
    #[serde(default = "default_s3_region")]
    pub region: String,
    /// 非回环 endpoint 使用明文 http 时须显式设为 true；默认 false。
    #[serde(default)]
    pub allow_http: bool,
}

fn default_s3_region() -> String {
    "us-east-1".to_owned()
}

/// `[storage.cache]`: metadata caches (storage design §7). Both values are
/// initial sizes; data-block caching is phase 3.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageCacheConfig {
    /// Snapshot cache entries (one entry = one version of one table).
    /// Defaults to 1024.
    #[serde(default = "default_snapshot_cache_entries")]
    pub snapshot_cache_entries: usize,
    /// Parquet metadata cache size, written to DataFusion
    /// `datafusion.runtime.metadata_cache_limit`. Defaults to `"512MB"`.
    #[serde(default = "default_metadata_cache_size")]
    pub metadata_cache_size: String,
}

/// `[storage.compaction]`：Manifest 合并与数据 Compaction（存储设计 §6.5、总体方案 §7.3）。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageCompactionConfig {
    /// 后台自动数据 Compaction（size-tiered）。默认 `false`。
    #[serde(default)]
    pub enabled: bool,
    /// Manifest 合并（只改写元数据）。默认 `true`。
    #[serde(default = "default_true")]
    pub manifest_merge: bool,
    /// 当前 Snapshot 的 Manifest 数超过该值时触发合并。默认 64。
    #[serde(default = "default_max_manifests")]
    pub max_manifests: u32,
    /// 数据 Compaction 单文件目标大小。初始值 `"256MB"`。
    #[serde(default = "default_target_file_size")]
    pub target_file_size: String,
    /// 数据 Compaction 分层起始大小。初始值 `"16MB"`。
    #[serde(default = "default_tier_base_size")]
    pub tier_base_size: String,
    /// 数据 Compaction 分层倍率。初始值 4。
    #[serde(default = "default_tier_fanout")]
    pub tier_fanout: u32,
    /// 数据 Compaction 一层最少合并文件数。初始值 4。
    #[serde(default = "default_min_merge_count")]
    pub min_merge_count: u32,
    /// 数据 Compaction 单次最多合并文件数。初始值 16。
    #[serde(default = "default_max_merge_count")]
    pub max_merge_count: u32,
}

impl Default for StorageCompactionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            manifest_merge: default_true(),
            max_manifests: default_max_manifests(),
            target_file_size: default_target_file_size(),
            tier_base_size: default_tier_base_size(),
            tier_fanout: default_tier_fanout(),
            min_merge_count: default_min_merge_count(),
            max_merge_count: default_max_merge_count(),
        }
    }
}

impl StorageCompactionConfig {
    /// 校验 `max_manifests` 与已解析的大小字段。分层倍率与合并计数不另设范围，
    /// 无法构成有效分档或分组时 size-tiered 选择不选任何文件。
    pub fn validate(&self) -> Result<()> {
        if self.max_manifests == 0 {
            return Err(Error::invalid_argument(
                "storage.compaction.max_manifests must be positive",
            ));
        }
        for (field, raw) in [
            (
                "storage.compaction.target_file_size",
                &self.target_file_size,
            ),
            ("storage.compaction.tier_base_size", &self.tier_base_size),
        ] {
            parse_size(raw).map_err(|_| {
                Error::invalid_argument(format!(
                    "{field} must be a size such as \"256MB\", got {raw:?}"
                ))
            })?;
        }
        Ok(())
    }

    /// `target_file_size` 的字节数（供 size-tiered 选择使用）。
    pub fn target_file_size_bytes(&self) -> Result<u64> {
        size_field_bytes(
            "storage.compaction.target_file_size",
            &self.target_file_size,
        )
    }

    /// `tier_base_size` 的字节数（供 size-tiered 选择使用）。
    pub fn tier_base_size_bytes(&self) -> Result<u64> {
        size_field_bytes("storage.compaction.tier_base_size", &self.tier_base_size)
    }
}

fn size_field_bytes(field: &str, raw: &str) -> Result<u64> {
    let bytes = parse_size(raw).map_err(|_| {
        Error::invalid_argument(format!(
            "{field} must be a size such as \"256MB\", got {raw:?}"
        ))
    })?;
    u64::try_from(bytes).map_err(|_| Error::invalid_argument(format!("{field} is too large")))
}

fn default_max_manifests() -> u32 {
    64
}

fn default_target_file_size() -> String {
    "256MB".to_owned()
}

fn default_tier_base_size() -> String {
    "16MB".to_owned()
}

fn default_tier_fanout() -> u32 {
    4
}

fn default_min_merge_count() -> u32 {
    4
}

fn default_max_merge_count() -> u32 {
    16
}

impl Default for StorageCacheConfig {
    fn default() -> Self {
        Self {
            snapshot_cache_entries: default_snapshot_cache_entries(),
            metadata_cache_size: default_metadata_cache_size(),
        }
    }
}

impl StorageCacheConfig {
    /// `metadata_cache_size` in bytes (see [`parse_size`]).
    pub fn metadata_cache_bytes(&self) -> Result<usize> {
        parse_size(&self.metadata_cache_size).map_err(|_| {
            Error::invalid_argument(format!(
                "storage.cache.metadata_cache_size must be a size such as \"512MB\", got {:?}",
                self.metadata_cache_size
            ))
        })
    }
}

fn default_snapshot_cache_entries() -> usize {
    1024
}

fn default_metadata_cache_size() -> String {
    "512MB".to_owned()
}

/// Parse a byte size: a non-negative integer with an optional unit `B`,
/// `KB`/`K`, `MB`/`M`, `GB`/`G` (case-insensitive, 1024-based like
/// DataFusion's `metadata_cache_limit`).
pub fn parse_size(text: &str) -> Result<usize> {
    let text = text.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    let invalid = || Error::invalid_argument(format!("invalid size {text:?}"));
    let value: usize = digits.parse().map_err(|_| invalid())?;
    let shift = match unit.trim().to_ascii_uppercase().as_str() {
        "" | "B" => 0,
        "K" | "KB" => 10,
        "M" | "MB" => 20,
        "G" | "GB" => 30,
        _ => return Err(invalid()),
    };
    value.checked_mul(1usize << shift).ok_or_else(invalid)
}

/// Backend selected by `storage.backend`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackend {
    /// Local filesystem backend (`DurableLocalFileSystem`).
    Local,
    /// In-process backend used in M1. All objects are lost when the process exits.
    #[default]
    Memory,
    /// S3 backend (`[storage.s3]`), self-contained client in `ferrolap-storage-api::s3`.
    S3,
}

/// 安全与凭据加密配置（`[security]`）。
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct SecurityConfig {
    /// 可选主密钥文件路径（UTF-8，内容为 64 位十六进制或 Base64 编码的 32 字节密钥）。
    /// 优先级低于环境变量 `FERROLAP_MASTER_KEY`；两者均未配置时服务可正常启动，
    /// 仅在操作 Secret 时报错提示配置。
    pub master_key_file: Option<String>,
}

/// Configured authentication accounts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct AuthConfig {
    /// User accounts. Startup validation requires unique names.
    #[serde(default)]
    pub users: Vec<AuthUser>,
}

/// A single configured user account.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct AuthUser {
    /// Account name used at login.
    pub name: String,
    /// MySQL `mysql.user` style hash: 40 hex digits of `SHA1(SHA1(password))`,
    /// with an optional leading `*`, case-insensitive. An empty string is an
    /// empty password. See [`AuthUser::password_hash`].
    #[serde(default)]
    pub password_sha1: String,
}

impl AuthUser {
    /// Parse [`Self::password_sha1`].
    ///
    /// Returns `None` for an empty password and the 20 raw bytes of
    /// `SHA1(SHA1(password))` otherwise. Any other value is rejected.
    pub fn password_hash(&self) -> Result<Option<[u8; 20]>> {
        parse_password_sha1(&self.password_sha1).ok_or_else(|| {
            Error::invalid_argument(format!(
                "invalid auth.users configuration: password_sha1 for {:?} must be empty or 40 hex digits of SHA1(SHA1(password)), optionally prefixed with '*'",
                self.name
            ))
        })
    }

    /// [`Self::password_sha1`] in its stored form: uppercase 40 hex digits
    /// without the leading `*`, or empty. `None` if the value is invalid.
    pub fn normalized_password_sha1(&self) -> Option<String> {
        let hash = parse_password_sha1(&self.password_sha1)?;
        Some(match hash {
            None => String::new(),
            Some(bytes) => bytes.iter().map(|byte| format!("{byte:02X}")).collect(),
        })
    }
}

/// `Some(None)` for empty, `Some(Some(bytes))` for a valid hash, `None` if invalid.
fn parse_password_sha1(raw: &str) -> Option<Option<[u8; 20]>> {
    if raw.is_empty() {
        return Some(None);
    }
    let hex = raw.strip_prefix('*').unwrap_or(raw);
    if hex.len() != 40 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0u8; 20];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(Some(bytes))
}

fn default_true() -> bool {
    true
}

fn default_mysql_port() -> u16 {
    MysqlConfig::DEFAULT_PORT
}

fn default_server_version() -> String {
    MysqlConfig::DEFAULT_SERVER_VERSION.to_owned()
}

fn default_mysql_max_connections() -> u32 {
    MysqlConfig::DEFAULT_MAX_CONNECTIONS
}

fn default_http_port() -> u16 {
    HttpConfig::DEFAULT_PORT
}

fn default_stream_load_max_bytes() -> String {
    "10GB".to_owned()
}

fn default_stream_load_default_timeout() -> String {
    "10m".to_owned()
}

fn default_stream_load_max_timeout() -> String {
    "30m".to_owned()
}

fn default_data_dir() -> String {
    "./data".into()
}

fn default_orphan_grace_period() -> String {
    "1h".to_owned()
}

fn default_txn_timeout() -> String {
    "30m".to_owned()
}

fn default_skew() -> String {
    "5m".to_owned()
}

/// `storage.commit_max_retries` 的默认值。
pub const DEFAULT_COMMIT_MAX_RETRIES: u32 = 10;
/// `storage.commit_max_retries` 的上限（含）。
pub const COMMIT_MAX_RETRIES_LIMIT: u32 = 100;

fn default_commit_max_retries() -> u32 {
    DEFAULT_COMMIT_MAX_RETRIES
}

fn default_snapshot_retention() -> String {
    "24h".to_owned()
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_host: "127.0.0.1".to_owned(),
            max_concurrent_queries: 64,
            queue_timeout: "30s".to_owned(),
            max_concurrent_loads: 16,
            max_concurrent_background_loads: 4,
        }
    }
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            memory_limit: "70%".to_owned(),
            query_timeout: "300s".to_owned(),
        }
    }
}

impl Default for MysqlConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            port: default_mysql_port(),
            server_version: default_server_version(),
            max_connections: default_mysql_max_connections(),
        }
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
            port: default_http_port(),
            stream_load_max_bytes: default_stream_load_max_bytes(),
            stream_load_default_timeout: default_stream_load_default_timeout(),
            stream_load_max_timeout: default_stream_load_max_timeout(),
        }
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            backend: StorageBackend::default(),
            data_dir: default_data_dir(),
            orphan_grace_period: default_orphan_grace_period(),
            txn_timeout: default_txn_timeout(),
            gc_clock_skew_margin: default_skew(),
            snapshot_retention: default_snapshot_retention(),
            commit_max_retries: default_commit_max_retries(),
            cache: StorageCacheConfig::default(),
            compaction: StorageCompactionConfig::default(),
            s3: None,
            files_allowed_dirs: Vec::new(),
        }
    }
}

/// 配置解析错误只给本地整理过的错误说明与位置（行、列），不回显出错的原文行，
/// 也不回显已知键上填错的值：误写进配置的凭据或口令不应进入日志与 stderr。
/// 例外是未知键与未知 `backend` 值（如 `backend = "tape"`）：这两类说明原样报出，
/// 用来定位（M4 Q7 定案第 3 条的报错含所写的 backend 值）。具体替换见
/// `redact_parse_message`。
fn parse_error(text: &str, err: &toml::de::Error) -> Error {
    let position = err.span().map(|span| {
        let before = text.get(..span.start).unwrap_or(text);
        let line = before.matches('\n').count() + 1;
        let column = before.rsplit('\n').next().map_or(0, |l| l.chars().count()) + 1;
        format!(" (line {line}, column {column})")
    });
    Error::invalid_argument(format!(
        "parse config: {}{}",
        redact_parse_message(err.message().trim_end()),
        position.unwrap_or_default()
    ))
}

/// 去掉解析错误说明里可能带出的配置值。
///
/// 类型 / 取值 / 长度错误（`invalid type: string "x", expected a boolean`）只
/// 保留错误类别与 serde 追加在末尾的期望说明：值写在中间，取最后一个
/// `, expected ` 之后的部分，值里即使含有同样的分隔符也不会被带出。其余说明里的
/// 双引号内容一律替换为 `"…"`。未知键与未知枚举值（如 `backend = "tape"`）的
/// 说明保留原样，用来定位（M4 Q7 定案第 3 条的报错含所写的 backend 值）。
fn redact_parse_message(message: &str) -> String {
    for kind in ["invalid type", "invalid value", "invalid length"] {
        if let Some(rest) = message.strip_prefix(kind) {
            return match rest.rfind(", expected ") {
                Some(at) => format!("{kind}{}", &rest[at..]),
                None => kind.to_owned(),
            };
        }
    }
    let mut out = String::with_capacity(message.len());
    let mut quoted = false;
    for ch in message.chars() {
        if ch == '"' {
            if quoted {
                out.push_str("…\"");
            } else {
                out.push('"');
            }
            quoted = !quoted;
        } else if !quoted {
            out.push(ch);
        }
    }
    if quoted {
        out.push_str("…\"");
    }
    out
}

fn read_config(path: &Path) -> Result<String> {
    std::fs::read_to_string(path)
        .map_err(|err| Error::internal(format!("read {}: {err}", path.display())))
}

impl Config {
    /// Parse TOML and apply field defaults. Call [`Self::validate`] for startup checks.
    ///
    /// Valid `password_sha1` values are stored in their normal form (uppercase
    /// 40 hex digits, no `*`; MVP §6.2). Invalid values are kept as written so
    /// [`Self::validate`] rejects them with the account name.
    pub fn load_str(text: &str) -> Result<Self> {
        let mut config: Self = toml::from_str(text).map_err(|err| parse_error(text, &err))?;
        for user in &mut config.auth.users {
            if let Some(normal) = user.normalized_password_sha1() {
                user.password_sha1 = normal;
            }
        }
        Ok(config)
    }

    /// Read and parse a TOML configuration file.
    pub fn load_path(path: &Path) -> Result<Self> {
        Self::load_str(&read_config(path)?)
    }

    /// 读取配置，并返回是否省略了 `storage.backend`，供启动日志使用。
    pub fn load_path_with_backend_omission(path: &Path) -> Result<(Self, bool)> {
        let text = read_config(path)?;
        let config = Self::load_str(&text)?;
        let table: toml::Table = toml::from_str(&text).map_err(|err| parse_error(&text, &err))?;
        let omitted = table
            .get("storage")
            .and_then(|storage| storage.get("backend"))
            .is_none();
        Ok((config, omitted))
    }

    /// Q-T12 startup checks from MVP §7.3.
    ///
    /// Returns the address a socket bind must use. It is parsed once here.
    pub fn validate(&self) -> Result<IpAddr> {
        if self.postgres.enabled {
            return Err(Error::unsupported(
                "refusing to start: [postgres] enabled=true is not implemented in phase 0",
            ));
        }
        let listen = listen_ip(&self.server.listen_host)?;
        let mut usernames = HashSet::new();
        for user in &self.auth.users {
            if !usernames.insert(user.name.as_str()) {
                return Err(Error::invalid_argument(format!(
                    "invalid auth.users configuration: duplicate username {:?}",
                    user.name
                )));
            }
            user.password_hash()?;
        }
        if let Some(name) = first_empty_password_user(&self.auth.users)
            && !listen.is_loopback()
        {
            return Err(Error::new(
                crate::ErrorKind::AccessDenied,
                format!(
                    "refusing to start: user {name:?} has an empty password and listen_host {listen} is not loopback"
                ),
            ));
        }
        let orphan = parse_duration(&self.storage.orphan_grace_period)?;
        let txn = parse_duration(&self.storage.txn_timeout)?;
        let stream = parse_duration(&self.http.stream_load_max_timeout)?;
        parse_duration(&self.http.stream_load_default_timeout)?;
        parse_size(&self.http.stream_load_max_bytes).map_err(|_| {
            Error::invalid_argument(format!(
                "http.stream_load_max_bytes must be a size such as \"10GB\", got {:?}",
                self.http.stream_load_max_bytes
            ))
        })?;
        let skew = parse_duration(&self.storage.gc_clock_skew_margin)?;
        parse_duration(&self.storage.snapshot_retention)?;
        let limit = txn.max(stream).checked_add(skew).ok_or_else(|| {
            Error::internal("timeout ceiling overflowed while checking orphan_grace_period")
        })?;
        if orphan <= limit {
            return Err(Error::invalid_argument(format!(
                "refusing to start: storage.orphan_grace_period ({orphan:?}) must be greater than max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin ({limit:?})"
            )));
        }
        self.storage.cache.metadata_cache_bytes()?;
        self.storage.compaction.validate()?;
        crate::files_messages::validate_entries(&self.storage.files_allowed_dirs)?;
        if self.storage.commit_max_retries > COMMIT_MAX_RETRIES_LIMIT {
            return Err(Error::invalid_argument(format!(
                "storage.commit_max_retries must be between 0 and {COMMIT_MAX_RETRIES_LIMIT}, got {}",
                self.storage.commit_max_retries
            )));
        }
        if self.storage.backend == StorageBackend::S3 && self.storage.s3.is_none() {
            return Err(Error::invalid_argument(
                "storage.backend = \"s3\" requires a [storage.s3] section",
            ));
        }
        if self.storage.cache.snapshot_cache_entries == 0 {
            return Err(Error::invalid_argument(
                "storage.cache.snapshot_cache_entries must be positive",
            ));
        }
        if self.server.max_concurrent_queries == 0
            || self.server.max_concurrent_loads == 0
            || self.server.max_concurrent_background_loads == 0
        {
            return Err(Error::invalid_argument(
                "server concurrency limits must be positive",
            ));
        }
        if self.mysql.enabled
            && (self.mysql.server_version.is_empty() || self.mysql.server_version.contains('\0'))
        {
            return Err(Error::invalid_argument(
                "mysql.server_version must not be empty or contain a NUL byte",
            ));
        }
        if self.mysql.max_connections == 0 {
            return Err(Error::invalid_argument("mysql.max_connections 必须大于 0"));
        }
        for (field, raw) in [
            ("server.queue_timeout", &self.server.queue_timeout),
            ("query.query_timeout", &self.query.query_timeout),
        ] {
            let duration = parse_duration(raw)?;
            if duration.is_zero() || std::time::Instant::now().checked_add(duration).is_none() {
                return Err(Error::invalid_argument(format!(
                    "{field} must be a positive, representable duration"
                )));
            }
        }
        self.query.memory_limit_percent()?;
        Ok(listen)
    }
}

/// IP address a socket bind must use for `[server] listen_host`.
///
/// `"localhost"` is not accepted. This function does not resolve names; a
/// caller that wants that name must resolve it first and pass `127.0.0.1` or
/// `::1`. Bracketed IPv6 literals such as `[::1]` are accepted. Loopback is
/// [`IpAddr::is_loopback`].
pub fn listen_ip(host: &str) -> Result<IpAddr> {
    let trimmed = host.trim();
    let literal = trimmed
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(trimmed);
    literal.parse::<IpAddr>().map_err(|_| {
        Error::invalid_argument(format!(
            "listen_host {host:?} is not an IP address; names such as \"localhost\" are not resolved"
        ))
    })
}

/// Return whether the host parses as a loopback IP address.
pub fn is_loopback_host(host: &str) -> bool {
    listen_ip(host).is_ok_and(|ip| ip.is_loopback())
}

/// Parse an unsigned integer duration with an `s`, `m`, `h`, or `d` suffix.
pub fn parse_duration(raw: &str) -> Result<Duration> {
    let invalid_format = || {
        Error::invalid_argument(format!(
            "invalid duration {raw:?}: expected an integer followed by s, m, h, or d"
        ))
    };
    let text = raw.trim();
    let split = text
        .find(|c: char| c.is_ascii_alphabetic())
        .ok_or_else(invalid_format)?;
    let (num, unit) = text.split_at(split);
    if num.is_empty() || !unit.chars().all(|c| c.is_ascii_alphabetic()) {
        return Err(invalid_format());
    }
    // Validate the unit before the number: an unknown unit is a format error
    // (InvalidArgument) even when the number would also overflow.
    let multiplier: u64 = match unit {
        "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        _ => return Err(invalid_format()),
    };
    let value: u64 = num.parse().map_err(|err: std::num::ParseIntError| {
        if matches!(err.kind(), std::num::IntErrorKind::PosOverflow) {
            Error::internal(format!("duration {raw:?} overflows"))
        } else {
            invalid_format()
        }
    })?;
    let seconds = value
        .checked_mul(multiplier)
        .ok_or_else(|| Error::internal(format!("duration {raw:?} overflows")))?;
    Ok(Duration::from_secs(seconds))
}

/// The implicit account used when `[[auth.users]]` has no `root` entry.
pub const IMPLICIT_ROOT_USER: &str = "root";

/// Accounts that authentication accepts: the configured users, plus the
/// implicit `root` with an empty password when no `root` entry exists
/// (MVP §6.2).
pub fn effective_auth_users(users: &[AuthUser]) -> Vec<AuthUser> {
    let mut effective = users.to_vec();
    if !users.iter().any(|user| user.name == IMPLICIT_ROOT_USER) {
        effective.push(AuthUser {
            name: IMPLICIT_ROOT_USER.to_owned(),
            password_sha1: String::new(),
        });
    }
    effective
}

fn first_empty_password_user(users: &[AuthUser]) -> Option<String> {
    // MVP §6.2 / Q-T12 as tightened on 2026-11-27: any account with an empty
    // password, including the implicit root, refuses a non-loopback listen.
    effective_auth_users(users)
        .into_iter()
        .find(|user| user.password_sha1.is_empty())
        .map(|user| user.name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config::default()
    }

    #[test]
    fn duplicate_usernames_are_rejected() {
        let mut cfg = config();
        let root = AuthUser {
            name: "root".into(),
            password_sha1: String::new(),
        };
        cfg.auth.users = vec![root.clone(), root];
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("duplicate username \"root\""));
    }

    #[test]
    fn commit_max_retries_defaults_to_ten_and_accepts_zero_through_hundred() {
        assert_eq!(config().storage.commit_max_retries, 10);
        let cfg = Config::load_str("[storage]\n").unwrap();
        assert_eq!(cfg.storage.commit_max_retries, DEFAULT_COMMIT_MAX_RETRIES);
        for value in [0, 3, COMMIT_MAX_RETRIES_LIMIT] {
            let cfg =
                Config::load_str(&format!("[storage]\ncommit_max_retries = {value}\n")).unwrap();
            assert_eq!(cfg.storage.commit_max_retries, value);
            cfg.validate().unwrap();
        }
    }

    #[test]
    fn commit_max_retries_out_of_range_is_rejected() {
        let cfg = Config::load_str("[storage]\ncommit_max_retries = 101\n").unwrap();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(
            err.message().contains("storage.commit_max_retries"),
            "{err}"
        );

        for raw in ["-1", "\"10\"", "4294967296"] {
            let err =
                Config::load_str(&format!("[storage]\ncommit_max_retries = {raw}\n")).unwrap_err();
            assert_eq!(
                err.kind(),
                &crate::ErrorKind::InvalidArgument,
                "{raw}: {err}"
            );
        }
    }

    #[test]
    fn defaults_pass_startup_checks() {
        let cfg = config();
        assert_eq!(cfg.mysql.port, MysqlConfig::DEFAULT_PORT);
        assert_eq!(
            cfg.mysql.server_version,
            MysqlConfig::DEFAULT_SERVER_VERSION
        );
        cfg.validate().unwrap();
    }

    #[test]
    fn mysql_server_version_is_configurable_and_empty_is_rejected() {
        let cfg = Config::load_str("[mysql]\nport = 3306\nserver_version = \"8.4.0-ferrolap\"\n")
            .unwrap();
        assert_eq!(cfg.mysql.port, 3306);
        assert_eq!(cfg.mysql.server_version, "8.4.0-ferrolap");
        cfg.validate().unwrap();

        let cfg = Config::load_str("[mysql]\nserver_version = \"\"\n").unwrap();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("server_version"));

        let mut cfg = Config::default();
        cfg.mysql.server_version = "8.0.33-ferro\0lap".to_owned();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("NUL"));
    }

    #[test]
    fn omitted_mysql_section_uses_the_greeting_default() {
        let cfg = Config::load_str("").unwrap();
        assert!(cfg.mysql.enabled);
        assert_eq!(cfg.mysql.port, 9030);
        assert_eq!(cfg.mysql.server_version, "8.0.33-ferrolap");
    }

    #[test]
    fn mysql连接上限默认为1024() {
        assert_eq!(MysqlConfig::default().max_connections, 1024);
        for settings in [
            "",
            "[mysql]\nport = 3306\n",
            include_str!("../../../conf/ferrolap.toml"),
        ] {
            let cfg = Config::load_str(settings).unwrap();
            assert_eq!(cfg.mysql.max_connections, 1024);
            cfg.validate().unwrap();
        }
    }

    #[test]
    fn mysql连接上限可配置且拒绝零值() {
        let cfg = Config::load_str("[mysql]\nmax_connections = 2\n").unwrap();
        assert_eq!(cfg.mysql.max_connections, 2);
        cfg.validate().unwrap();

        let cfg = Config::load_str("[mysql]\nmax_connections = 0\n").unwrap();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("mysql.max_connections"));
    }

    #[test]
    fn postgres_enabled_is_rejected() {
        let mut cfg = config();
        cfg.postgres.enabled = true;
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::Unsupported);
        assert!(err.message().contains("[postgres] enabled=true"));
    }

    #[test]
    fn empty_root_password_on_loopback_is_allowed() {
        let mut cfg = config();
        cfg.server.listen_host = "127.0.0.1".to_owned();
        cfg.auth.users.push(AuthUser {
            name: "root".to_owned(),
            password_sha1: String::new(),
        });
        cfg.validate().unwrap();
        cfg.server.listen_host = "::1".to_owned();
        cfg.validate().unwrap();
    }

    #[test]
    fn empty_root_password_off_loopback_is_rejected() {
        let mut cfg = config();
        cfg.server.listen_host = "0.0.0.0".to_owned();
        cfg.auth.users.push(AuthUser {
            name: "root".to_owned(),
            password_sha1: String::new(),
        });
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::AccessDenied);
        assert!(err.message().contains("empty password"));
    }

    #[test]
    fn missing_root_on_non_loopback_is_rejected() {
        let mut cfg = config();
        cfg.server.listen_host = "0.0.0.0".to_owned();
        cfg.auth.users.clear();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::AccessDenied);
        assert!(err.message().contains("empty password"));
    }

    #[test]
    fn localhost_name_is_not_resolved() {
        assert_eq!(
            listen_ip("localhost").unwrap_err().kind(),
            &crate::ErrorKind::InvalidArgument
        );
        let mut cfg = config();
        cfg.server.listen_host = "localhost".to_owned();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("not resolved"));
        assert!(!is_loopback_host("localhost"));
        assert!(is_loopback_host("127.0.0.2"));
        assert_eq!(listen_ip("[::1]").unwrap().to_string(), "::1");
    }

    #[test]
    fn nonempty_root_password_may_listen_widely() {
        let mut cfg = config();
        cfg.server.listen_host = "0.0.0.0".to_owned();
        cfg.auth.users.push(AuthUser {
            name: "root".to_owned(),
            password_sha1: ROOT_HASH.to_owned(),
        });
        cfg.validate().unwrap();
    }

    /// `SHA1(SHA1("password"))`, MySQL's `PASSWORD('password')`.
    const ROOT_HASH: &str = "*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19";

    #[test]
    fn password_sha1_accepts_mysql_star_hex_in_any_case() {
        let user = |hash: &str| AuthUser {
            name: "u".to_owned(),
            password_sha1: hash.to_owned(),
        };
        let upper = user(ROOT_HASH);
        let lower = user("2470c0c06dee42fd1618bb99005adca2ec9d1e19");
        assert_eq!(
            upper.normalized_password_sha1().unwrap(),
            "2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19"
        );
        assert_eq!(
            lower.normalized_password_sha1(),
            upper.normalized_password_sha1()
        );
        assert_eq!(
            upper.password_hash().unwrap(),
            lower.password_hash().unwrap()
        );
        assert_eq!(upper.password_hash().unwrap().unwrap()[0], 0x24);
        assert_eq!(user("").password_hash().unwrap(), None);
        assert_eq!(user("").normalized_password_sha1().unwrap(), "");
        for bad in [
            "abc",
            "*",
            "**2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19",
            "2470C0C06DEE42FD1618BB99005ADCA2EC9D1E1Z",
            "+470C0C06DEE42FD1618BB99005ADCA2EC9D1E19",
            "2470C0C06DEE42FD1618BB99005ADCA2EC9D1E1é",
        ] {
            let bad_user = user(bad);
            assert!(bad_user.normalized_password_sha1().is_none(), "{bad}");
            let err = bad_user.password_hash().unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        }
    }

    #[test]
    fn loading_stores_password_sha1_in_normal_form() {
        let cfg = Config::load_str(
            "[[auth.users]]\nname = \"a\"\npassword_sha1 = \"*2470c0c06dee42fd1618bb99005adca2ec9d1e19\"\n[[auth.users]]\nname = \"b\"\npassword_sha1 = \"\"\n[[auth.users]]\nname = \"c\"\npassword_sha1 = \"abc\"\n",
        )
        .unwrap();
        assert_eq!(
            cfg.auth.users[0].password_sha1,
            "2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19"
        );
        assert_eq!(cfg.auth.users[1].password_sha1, "");
        // Invalid values stay as written for validate to report.
        assert_eq!(cfg.auth.users[2].password_sha1, "abc");
        assert!(cfg.validate().unwrap_err().message().contains("\"c\""));
    }

    #[test]
    fn invalid_password_sha1_refuses_to_start() {
        let mut cfg = config();
        cfg.auth.users.push(AuthUser {
            name: "app".to_owned(),
            password_sha1: "abc".to_owned(),
        });
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("password_sha1"));
    }

    #[test]
    fn any_empty_password_account_off_loopback_is_rejected() {
        let mut cfg = config();
        cfg.server.listen_host = "0.0.0.0".to_owned();
        cfg.auth.users = vec![
            AuthUser {
                name: "root".to_owned(),
                password_sha1: ROOT_HASH.to_owned(),
            },
            AuthUser {
                name: "reader".to_owned(),
                password_sha1: String::new(),
            },
        ];
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::AccessDenied);
        assert!(err.message().contains("\"reader\" has an empty password"));
        cfg.server.listen_host = "127.0.0.1".to_owned();
        cfg.validate().unwrap();
    }

    #[test]
    fn implicit_root_joins_configured_users_only_without_a_root_entry() {
        let reader = AuthUser {
            name: "reader".to_owned(),
            password_sha1: ROOT_HASH.to_owned(),
        };
        let users = effective_auth_users(std::slice::from_ref(&reader));
        assert_eq!(users.len(), 2);
        assert_eq!(users[1].name, "root");
        assert!(users[1].password_sha1.is_empty());
        let root = AuthUser {
            name: "root".to_owned(),
            password_sha1: ROOT_HASH.to_owned(),
        };
        assert_eq!(
            effective_auth_users(std::slice::from_ref(&root)),
            vec![root]
        );
    }

    #[test]
    fn grace_period_must_exceed_the_timeout_ceiling() {
        let mut cfg = config();
        cfg.storage.txn_timeout = "30m".to_owned();
        cfg.http.stream_load_max_timeout = "30m".to_owned();
        cfg.storage.gc_clock_skew_margin = "5m".to_owned();
        cfg.storage.orphan_grace_period = "35m".to_owned();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        cfg.storage.orphan_grace_period = "36m".to_owned();
        cfg.validate().unwrap();
    }

    #[test]
    fn invalid_toml_is_invalid_argument() {
        let err = Config::load_str("server = [").unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
    }

    #[test]
    fn storage_cache_defaults_and_overrides() {
        let cfg = Config::load_str("").unwrap();
        assert_eq!(cfg.storage.cache, StorageCacheConfig::default());
        assert_eq!(cfg.storage.cache.snapshot_cache_entries, 1024);
        assert_eq!(cfg.storage.cache.metadata_cache_bytes().unwrap(), 512 << 20);
        let cfg = Config::load_str(
            "[storage.cache]\nsnapshot_cache_entries = 16\nmetadata_cache_size = \"64M\"\n",
        )
        .unwrap();
        assert_eq!(cfg.storage.cache.snapshot_cache_entries, 16);
        assert_eq!(cfg.storage.cache.metadata_cache_bytes().unwrap(), 64 << 20);
        assert_eq!(cfg.storage.backend, StorageBackend::Memory);
        cfg.validate().unwrap();
        for (input, field) in [
            ("metadata_cache_size = \"lots\"", "metadata_cache_size"),
            ("snapshot_cache_entries = 0", "snapshot_cache_entries"),
        ] {
            let cfg = Config::load_str(&format!("[storage.cache]\n{input}\n")).unwrap();
            let err = cfg.validate().unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
            assert!(err.message().contains(field), "{err}");
        }
        assert!(Config::load_str("[storage.cache]\nunknown = 1\n").is_err());
        assert_eq!(parse_size("0").unwrap(), 0);
        assert_eq!(parse_size("7b").unwrap(), 7);
        assert_eq!(parse_size("2 KB").unwrap(), 2048);
        assert_eq!(parse_size("1G").unwrap(), 1 << 30);
        assert!(parse_size("").is_err());
        assert!(parse_size("-1MB").is_err());
        assert!(parse_size("1TB").is_err());
    }

    #[test]
    fn omitted_storage_backend_defaults_to_memory() {
        for input in ["", "[storage]\ntxn_timeout = \"25m\""] {
            assert_eq!(
                Config::load_str(input).unwrap().storage.backend,
                StorageBackend::Memory
            );
        }
        assert_eq!(Config::default().storage.backend, StorageBackend::Memory);
    }

    #[test]
    fn unknown_storage_backend_is_invalid_argument() {
        let err = Config::load_str("[storage]\nbackend = \"unknown\"").unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("unknown"));
    }

    #[test]
    fn unreadable_config_file_stays_internal() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("does-not-exist.toml");
        let err = Config::load_path(&path).unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::Internal);
    }

    #[test]
    fn duration_format_errors_are_invalid_argument() {
        for raw in ["", "30", "m", "1.5h", "-5m", "10x", "10 m", "abc", "5m5"] {
            let err = parse_duration(raw).unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument, "{raw:?}");
        }
        assert_eq!(parse_duration("30m").unwrap(), Duration::from_secs(1800));
        assert_eq!(parse_duration("2d").unwrap(), Duration::from_secs(172_800));
    }

    #[test]
    fn invalid_unit_wins_over_numeric_overflow() {
        for raw in [
            "18446744073709551616x",
            "99999999999999999999999w",
            "18446744073709551616",
        ] {
            let err = parse_duration(raw).unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument, "{raw:?}");
        }
        // A valid unit keeps overflow as Internal.
        for raw in ["18446744073709551616s", "18446744073709551615d"] {
            let err = parse_duration(raw).unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::Internal, "{raw:?}");
        }
    }

    #[test]
    fn duration_overflow_stays_internal() {
        let err = parse_duration("99999999999999999d").unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::Internal);
        let err = parse_duration("18446744073709551616s").unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::Internal);
        assert_eq!(
            parse_duration("18446744073709551615s").unwrap(),
            Duration::from_secs(u64::MAX)
        );
    }

    #[test]
    fn timeout_ceiling_overflow_stays_internal() {
        let max_seconds = "18446744073709551615s";
        let mut cfg = config();
        cfg.storage.txn_timeout = max_seconds.to_owned();
        cfg.storage.gc_clock_skew_margin = max_seconds.to_owned();
        cfg.storage.orphan_grace_period = max_seconds.to_owned();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::Internal);
        assert!(err.message().contains("timeout ceiling overflowed"));
    }

    #[test]
    fn admission_defaults_match_sample() {
        let omitted = Config::load_str("[server]\nunknown = true\n[query]").unwrap();
        let sample = Config::load_str(include_str!("../../../conf/ferrolap.toml")).unwrap();
        for cfg in [omitted, sample] {
            cfg.validate().unwrap();
            assert_eq!(cfg.server.max_concurrent_queries, 64);
            assert_eq!(cfg.server.max_concurrent_loads, 16);
            assert_eq!(cfg.server.max_concurrent_background_loads, 4);
            assert_eq!(cfg.server.queue_timeout, "30s");
            assert_eq!(cfg.query.query_timeout, "300s");
            assert_eq!(cfg.query.memory_limit, "70%");
            assert_eq!(cfg.query.memory_limit_percent().unwrap(), 70);
        }
    }

    #[test]
    fn invalid_admission_settings_are_rejected() {
        for toml in [
            "[server]\nmax_concurrent_queries = 0",
            "[server]\nmax_concurrent_loads = 0",
            "[server]\nmax_concurrent_background_loads = 0",
            "[server]\nqueue_timeout = '0s'",
            "[server]\nqueue_timeout = '30ms'",
            "[query]\nquery_timeout = 'soon'",
            "[query]\nquery_timeout = '0s'",
            "[query]\nmemory_limit = '101%'",
            "[query]\nmemory_limit = '0%'",
            "[query]\nmemory_limit = '70'",
        ] {
            let config = Config::load_str(toml).unwrap();
            assert_eq!(
                config.validate().unwrap_err().kind(),
                &crate::ErrorKind::InvalidArgument,
                "{toml}"
            );
        }
    }

    #[test]
    fn sample_file_parses() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conf/ferrolap.toml");
        let cfg = Config::load_path(&path).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.server.listen_host, "127.0.0.1");
        assert!(!cfg.postgres.enabled);
        assert_eq!(cfg.storage.data_dir, "./data");
    }

    #[test]
    fn omitted_storage_data_dir_defaults_to_dot_data() {
        for input in ["", "[storage]\ntxn_timeout = \"25m\""] {
            assert_eq!(Config::load_str(input).unwrap().storage.data_dir, "./data");
        }
        assert_eq!(Config::default().storage.data_dir, "./data");
    }

    #[test]
    fn files_allowed_dirs_defaults_to_empty_and_rejects_urls() {
        assert!(Config::default().storage.files_allowed_dirs.is_empty());
        let sample = Config::load_str(include_str!("../../../conf/ferrolap.toml")).unwrap();
        assert!(sample.storage.files_allowed_dirs.is_empty());
        sample.validate().unwrap();

        let cfg = Config::load_str(
            "[storage]\nfiles_allowed_dirs = [\"./imports\", \"/var/lib/ferrolap/in\"]\n",
        )
        .unwrap();
        assert_eq!(
            cfg.storage.files_allowed_dirs,
            vec!["./imports".to_owned(), "/var/lib/ferrolap/in".to_owned()]
        );
        cfg.validate().unwrap();

        for entry in [
            "s3://bucket",
            "http://example/data",
            "",
            "in/*.csv",
            "in/?.csv",
            "in/[a].csv",
        ] {
            let cfg = Config::load_str(&format!("[storage]\nfiles_allowed_dirs = [{entry:?}]\n"))
                .unwrap();
            let err = cfg.validate().unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument, "{entry}");
            assert_eq!(err.message(), crate::files_messages::CONFIG_DIRS, "{entry}");
        }
    }

    #[test]
    fn explicit_storage_data_dir_is_honored() {
        let cfg = Config::load_str("[storage]\ndata_dir = \"/var/lib/ferrolap\"\n").unwrap();
        assert_eq!(cfg.storage.data_dir, "/var/lib/ferrolap");
        assert_eq!(cfg.storage.backend, StorageBackend::Memory);
    }

    #[test]
    fn storage_backend_default_remains_memory_when_data_dir_is_set() {
        let cfg = Config::load_str("[storage]\ndata_dir = \"./data\"\n").unwrap();
        assert_eq!(cfg.storage.backend, StorageBackend::Memory);
        assert_eq!(cfg.storage.data_dir, "./data");
        let sample = Config::load_str(include_str!("../../../conf/ferrolap.toml")).unwrap();
        assert_eq!(sample.storage.data_dir, "./data");
        // 样例显式选择 local。省略后端与默认配置均使用 memory。
        assert_eq!(sample.storage.backend, StorageBackend::Local);
    }

    #[test]
    fn omitted_storage_compaction_uses_documented_defaults() {
        for input in ["", "[storage]\ntxn_timeout = \"25m\""] {
            let cfg = Config::load_str(input).unwrap();
            assert!(!cfg.storage.compaction.enabled);
            assert!(cfg.storage.compaction.manifest_merge);
            assert_eq!(cfg.storage.compaction.max_manifests, 64);
            assert_eq!(cfg.storage.compaction.target_file_size, "256MB");
            assert_eq!(cfg.storage.compaction.tier_base_size, "16MB");
            assert_eq!(cfg.storage.compaction.tier_fanout, 4);
            assert_eq!(cfg.storage.compaction.min_merge_count, 4);
            assert_eq!(cfg.storage.compaction.max_merge_count, 16);
            cfg.validate().unwrap();
        }
        let cfg = Config::default();
        assert!(!cfg.storage.compaction.enabled);
        assert!(cfg.storage.compaction.manifest_merge);
        assert_eq!(cfg.storage.compaction.max_manifests, 64);
        cfg.validate().unwrap();
    }

    #[test]
    fn sample_toml_loads_storage_compaction() {
        let sample = Config::load_str(include_str!("../../../conf/ferrolap.toml")).unwrap();
        assert!(!sample.storage.compaction.enabled);
        assert!(sample.storage.compaction.manifest_merge);
        assert_eq!(sample.storage.compaction.max_manifests, 64);
        assert_eq!(sample.storage.compaction.target_file_size, "256MB");
        assert_eq!(sample.storage.compaction.tier_base_size, "16MB");
        assert_eq!(sample.storage.compaction.tier_fanout, 4);
        assert_eq!(sample.storage.compaction.min_merge_count, 4);
        assert_eq!(sample.storage.compaction.max_merge_count, 16);
        sample.validate().unwrap();
    }

    #[test]
    fn storage_compaction_keys_are_honored() {
        let cfg = Config::load_str(
            "[storage.compaction]\nenabled = true\nmanifest_merge = false\nmax_manifests = 8\n",
        )
        .unwrap();
        assert!(cfg.storage.compaction.enabled);
        assert!(!cfg.storage.compaction.manifest_merge);
        assert_eq!(cfg.storage.compaction.max_manifests, 8);
        // 其余键仍用默认。
        assert_eq!(cfg.storage.compaction.target_file_size, "256MB");
        cfg.validate().unwrap();
    }

    #[test]
    fn compaction_size_helpers_return_bytes() {
        let cfg = StorageCompactionConfig::default();
        assert_eq!(cfg.target_file_size_bytes().unwrap(), 256 * 1024 * 1024);
        assert_eq!(cfg.tier_base_size_bytes().unwrap(), 16 * 1024 * 1024);
        let bad = StorageCompactionConfig {
            tier_base_size: "many".to_owned(),
            ..StorageCompactionConfig::default()
        };
        let err = bad.tier_base_size_bytes().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("storage.compaction.tier_base_size"));
    }

    #[test]
    fn storage_compaction_max_manifests_zero_is_rejected() {
        let cfg = Config::load_str("[storage.compaction]\nmax_manifests = 0\n").unwrap();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("max_manifests"));
    }

    #[test]
    fn storage_compaction_invalid_size_is_rejected() {
        let cfg = Config::load_str("[storage.compaction]\ntarget_file_size = \"big\"\n").unwrap();
        let err = cfg.validate().unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument);
        assert!(err.message().contains("target_file_size"));
    }

    #[test]
    fn parse_errors_do_not_echo_the_offending_line() {
        let text = "[storage]\nbackend = \"s3\"\n[storage.s3]\nendpoint = \"http://127.0.0.1:9000\"\nbucket = \"ferrolap\"\nsecret_access_key = \"unique-credential-value\"\n";
        let err = Config::load_str(text).unwrap_err();
        assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument, "{err}");
        assert!(
            err.message().contains("unknown field `secret_access_key`"),
            "{err}"
        );
        assert!(err.message().contains("(line 6, column 1)"), "{err}");
        assert!(!err.message().contains("unique-credential-value"), "{err}");
    }

    #[test]
    fn parse_errors_do_not_echo_values_of_known_keys() {
        for value in [
            "\"unique-credential-value\"",
            "\"note, expected unique-credential-value\"",
            "12345678987654321",
            "[\"unique-credential-value\"]",
        ] {
            let text = format!(
                "[storage.s3]\nendpoint = \"http://127.0.0.1:9000\"\nbucket = \"ferrolap\"\nallow_http = {value}\n"
            );
            let err = Config::load_str(&text).unwrap_err();
            assert_eq!(err.kind(), &crate::ErrorKind::InvalidArgument, "{err}");
            assert!(err.message().contains("(line 4, column"), "{err}");
            assert!(!err.message().contains("unique-credential-value"), "{err}");
            assert!(!err.message().contains("12345678987654321"), "{err}");
        }
        assert_eq!(
            redact_parse_message("invalid type: string \"s3cr3t\", expected a boolean"),
            "invalid type, expected a boolean"
        );
        assert_eq!(
            redact_parse_message(
                "invalid type: string \"note, expected s3cr3t\", expected a boolean"
            ),
            "invalid type, expected a boolean"
        );
        assert_eq!(
            redact_parse_message("invalid duration \"s3cr3t\""),
            "invalid duration \"…\""
        );
    }
}
