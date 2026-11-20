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
    /// Authentication configuration.
    #[serde(default)]
    pub auth: AuthConfig,
}

/// Process listener settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct ServerConfig {
    /// IP literal to bind, defaulting to IPv4 loopback.
    #[serde(default = "default_listen_host")]
    pub listen_host: String,
}

/// MySQL frontend settings.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct MysqlConfig {
    /// Whether to enable the MySQL frontend. Defaults to true.
    #[serde(default = "default_true")]
    pub enabled: bool,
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
    /// Maximum Stream Load timeout as a duration string.
    #[serde(default = "default_stream_load_max_timeout")]
    pub stream_load_max_timeout: String,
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
    /// Minimum age for orphan collection as a duration string.
    #[serde(default = "default_orphan_grace_period")]
    pub orphan_grace_period: String,
    /// Transaction timeout as a duration string.
    #[serde(default = "default_txn_timeout")]
    pub txn_timeout: String,
    /// Clock skew allowance for orphan collection as a duration string.
    #[serde(default = "default_skew")]
    pub gc_clock_skew_margin: String,
}

/// Backend selected by `storage.backend`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StorageBackend {
    /// Local filesystem backend scheduled for storage S1.
    Local,
    /// In-process backend used in M1. All objects are lost when the process exits.
    #[default]
    Memory,
    /// S3 backend scheduled for storage S1.
    S3,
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
    /// Configured SHA-1 password hash. An empty string represents an empty password.
    #[serde(default)]
    pub password_sha1: String,
}

fn default_listen_host() -> String {
    "127.0.0.1".to_owned()
}

fn default_true() -> bool {
    true
}

fn default_stream_load_max_timeout() -> String {
    "30m".to_owned()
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

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_host: default_listen_host(),
        }
    }
}

impl Default for MysqlConfig {
    fn default() -> Self {
        Self {
            enabled: default_true(),
        }
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            stream_load_max_timeout: default_stream_load_max_timeout(),
        }
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            backend: StorageBackend::default(),
            orphan_grace_period: default_orphan_grace_period(),
            txn_timeout: default_txn_timeout(),
            gc_clock_skew_margin: default_skew(),
        }
    }
}

impl Config {
    /// Parse TOML and apply field defaults. Call [`Self::validate`] for startup checks.
    pub fn load_str(text: &str) -> Result<Self> {
        toml::from_str(text).map_err(|err| Error::invalid_argument(format!("parse config: {err}")))
    }

    /// Read and parse a TOML configuration file.
    pub fn load_path(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|err| Error::internal(format!("read {}: {err}", path.display())))?;
        Self::load_str(&text)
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
        }
        if root_has_empty_password(&self.auth.users) && !listen.is_loopback() {
            return Err(Error::new(
                crate::ErrorKind::AccessDenied,
                format!(
                    "refusing to start: root has an empty password and listen_host {} is not loopback",
                    listen
                ),
            ));
        }
        let orphan = parse_duration(&self.storage.orphan_grace_period)?;
        let txn = parse_duration(&self.storage.txn_timeout)?;
        let stream = parse_duration(&self.http.stream_load_max_timeout)?;
        let skew = parse_duration(&self.storage.gc_clock_skew_margin)?;
        let limit = txn.max(stream).checked_add(skew).ok_or_else(|| {
            Error::internal("timeout ceiling overflowed while checking orphan_grace_period")
        })?;
        if orphan <= limit {
            return Err(Error::invalid_argument(format!(
                "refusing to start: storage.orphan_grace_period ({orphan:?}) must be greater than max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin ({limit:?})"
            )));
        }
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

fn root_has_empty_password(users: &[AuthUser]) -> bool {
    // §6.2's default is root with an empty password. A missing root entry is
    // that default, not an absent empty-password user.
    match users.iter().find(|user| user.name == "root") {
        Some(user) => user.password_sha1.is_empty(),
        None => true,
    }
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
    fn defaults_pass_startup_checks() {
        config().validate().unwrap();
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
            password_sha1: "abc".to_owned(),
        });
        cfg.validate().unwrap();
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
    fn sample_file_parses() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conf/ferrolap.toml");
        let cfg = Config::load_path(&path).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.server.listen_host, "127.0.0.1");
        assert!(!cfg.postgres.enabled);
    }
}
