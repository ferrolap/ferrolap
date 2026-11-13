use std::path::Path;
use std::time::Duration;

use serde::Deserialize;

use crate::{Error, Result};

/// Process configuration. Unknown keys are ignored so this scaffold can load
/// the full sample in `conf/ferrolap.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub mysql: MysqlConfig,
    #[serde(default)]
    pub postgres: PostgresConfig,
    #[serde(default)]
    pub http: HttpConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub auth: AuthConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct ServerConfig {
    #[serde(default = "default_listen_host")]
    pub listen_host: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct MysqlConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct PostgresConfig {
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct HttpConfig {
    #[serde(default = "default_stream_load_max_timeout")]
    pub stream_load_max_timeout: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct StorageConfig {
    #[serde(default = "default_orphan_grace_period")]
    pub orphan_grace_period: String,
    #[serde(default = "default_txn_timeout")]
    pub txn_timeout: String,
    #[serde(default = "default_skew")]
    pub gc_clock_skew_margin: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct AuthConfig {
    #[serde(default)]
    pub users: Vec<AuthUser>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct AuthUser {
    pub name: String,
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
            orphan_grace_period: default_orphan_grace_period(),
            txn_timeout: default_txn_timeout(),
            gc_clock_skew_margin: default_skew(),
        }
    }
}

impl Config {
    pub fn load_str(text: &str) -> Result<Self> {
        toml::from_str(text).map_err(|err| Error::internal(format!("parse config: {err}")))
    }

    pub fn load_path(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|err| Error::internal(format!("read {}: {err}", path.display())))?;
        Self::load_str(&text)
    }

    /// Q-T12 startup checks from MVP §7.3.
    pub fn validate(&self) -> Result<()> {
        if self.postgres.enabled {
            return Err(Error::unsupported(
                "refusing to start: [postgres] enabled=true is not implemented in phase 0",
            ));
        }
        if root_has_empty_password(&self.auth.users) && !is_loopback_host(&self.server.listen_host)
        {
            return Err(Error::new(
                crate::ErrorKind::AccessDenied,
                format!(
                    "refusing to start: root has an empty password and listen_host {} is not loopback",
                    self.server.listen_host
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
            return Err(Error::internal(format!(
                "refusing to start: storage.orphan_grace_period ({orphan:?}) must be greater than max(txn_timeout, stream_load_max_timeout) + gc_clock_skew_margin ({limit:?})"
            )));
        }
        Ok(())
    }
}

pub fn is_loopback_host(host: &str) -> bool {
    matches!(host.trim(), "127.0.0.1" | "::1" | "[::1]")
}

pub fn parse_duration(raw: &str) -> Result<Duration> {
    let text = raw.trim();
    let split = text
        .find(|c: char| c.is_ascii_alphabetic())
        .ok_or_else(|| {
            Error::internal(format!(
                "invalid duration {raw:?}: expected an integer followed by s, m, h, or d"
            ))
        })?;
    let (num, unit) = text.split_at(split);
    if num.is_empty() || !unit.chars().all(|c| c.is_ascii_alphabetic()) {
        return Err(Error::internal(format!(
            "invalid duration {raw:?}: expected an integer followed by s, m, h, or d"
        )));
    }
    let value: u64 = num.parse().map_err(|_| {
        Error::internal(format!(
            "invalid duration {raw:?}: expected an integer followed by s, m, h, or d"
        ))
    })?;
    let seconds = match unit {
        "s" => Some(value),
        "m" => value.checked_mul(60),
        "h" => value.checked_mul(3_600),
        "d" => value.checked_mul(86_400),
        _ => None,
    };
    let Some(seconds) = seconds else {
        return Err(Error::internal(format!(
            "invalid duration {raw:?}: expected an integer followed by s, m, h, or d"
        )));
    };
    Ok(Duration::from_secs(seconds))
}

fn root_has_empty_password(users: &[AuthUser]) -> bool {
    users
        .iter()
        .any(|user| user.name == "root" && user.password_sha1.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config::default()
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
        assert!(cfg.validate().is_err());
        cfg.storage.orphan_grace_period = "36m".to_owned();
        cfg.validate().unwrap();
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
