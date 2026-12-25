//! MySQL wire frontend.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.
//! Execution goes through [`ferrolap_protocol::QueryBackend`] only. This crate
//! does not import the storage crate. The pinned opensrv-mysql git dependency
//! speaks the handshake and command loop; this crate supplies the shim.
//! [`resultset`] turns Arrow result batches into MySQL column metadata and
//! text-protocol rows (§6.4, §6.5). `COM_QUERY` is split at this layer and
//! executed one statement at a time through [`ferrolap_protocol::QueryBackend`].

#![deny(missing_docs)]

mod errors;
pub mod resultset;
mod serve;
mod stmt_execute_fixup;

#[cfg(test)]
mod metrics_tests;

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_common::Result;
use ferrolap_protocol::{ProtocolFrontend, QueryBackend, ShutdownSignal};
use ferrolap_types::LogicalType;

pub use errors::{MysqlMappedError, map_error_kind};
pub use serve::MysqlServer;

/// MySQL frontend.
///
/// [`Self::start`] binds a listener and returns while connections are served.
/// [`MysqlServer::shutdown`] stops that loop. [`ProtocolFrontend::serve`] is
/// the same accept loop when the caller already owns a blocking listener; it
/// returns only after shutdown.
pub struct MysqlFrontend {
    server_version: String,
    max_connections: u32,
}

impl MysqlFrontend {
    /// Construct a frontend that greets with [`ferrolap_common::MysqlConfig::DEFAULT_SERVER_VERSION`].
    pub fn new() -> Self {
        Self {
            server_version: serve::default_version(),
            max_connections: ferrolap_common::MysqlConfig::DEFAULT_MAX_CONNECTIONS,
        }
    }

    /// Construct a frontend that greets with `server_version`.
    ///
    /// The string is sent as-is. An empty string is rejected. The product
    /// version is not appended.
    pub fn with_server_version(server_version: impl Into<String>) -> Result<Self> {
        Self::with_connection_limit(
            server_version,
            ferrolap_common::MysqlConfig::DEFAULT_MAX_CONNECTIONS,
        )
    }

    /// 指定问候版本与连接数上限。
    pub fn with_connection_limit(
        server_version: impl Into<String>,
        max_connections: u32,
    ) -> Result<Self> {
        if max_connections == 0 {
            return Err(ferrolap_common::Error::invalid_argument(
                "mysql.max_connections 必须大于 0",
            ));
        }
        Ok(Self {
            server_version: serve::parse_server_version(server_version)?,
            max_connections,
        })
    }

    /// Greeting version advertised to clients.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    /// Bind `addr` and start accepting. Returns once the socket is listening.
    ///
    /// The returned handle is the shutdown entry point. This function does not
    /// wait for clients to disconnect.
    ///
    /// 不检查空密码监听策略，生产路径必须走 start_mysql。
    ///
    /// 本 crate 看不到 backend 的账户，`QueryBackend` 也不暴露账户信息；空密码
    /// 账户在非回环地址上拒绝启动（MVP §6.2）由调用方负责。发布的二进制只能经
    /// `ferrolap_server::start_mysql` / `assemble_frontends` 打开监听。
    pub async fn start(
        self,
        addr: SocketAddr,
        backend: Arc<dyn QueryBackend>,
    ) -> Result<MysqlServer> {
        let listener = tokio::net::TcpListener::bind(addr).await.map_err(|err| {
            ferrolap_common::Error::internal(format!("bind mysql listener: {err}"))
        })?;
        let local_addr = listener.local_addr().map_err(|err| {
            ferrolap_common::Error::internal(format!("read mysql listen address: {err}"))
        })?;
        let shutdown = ShutdownSignal::new();
        let task_shutdown = shutdown.clone();
        let join = tokio::spawn(async move {
            serve::serve_listener(
                listener,
                self.server_version,
                self.max_connections,
                backend,
                task_shutdown,
            )
            .await
        });
        Ok(serve::listening(local_addr, shutdown, join))
    }
}

impl Default for MysqlFrontend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ProtocolFrontend for MysqlFrontend {
    fn name(&self) -> &'static str {
        "mysql"
    }

    /// 不检查空密码监听策略，生产路径必须走 start_mysql。
    ///
    /// 见 [`MysqlFrontend::start`]。
    async fn serve(
        self: Box<Self>,
        listener: std::net::TcpListener,
        backend: Arc<dyn QueryBackend>,
        shutdown: ShutdownSignal,
    ) -> Result<()> {
        let listener = serve::tokio_listener(listener)?;
        serve::serve_listener(
            listener,
            self.server_version,
            self.max_connections,
            backend,
            shutdown,
        )
        .await
    }
}

/// MySQL column metadata derived from a logical type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MysqlColumnType {
    /// MySQL wire type code.
    pub type_code: u8,
    /// MySQL character set or binary collation identifier.
    pub charset: u16,
    /// Column length reported in MySQL metadata.
    pub length: u32,
}

/// Map a Ferrolap logical column to MySQL wire metadata.
pub fn map_logical_column(logical: &LogicalType) -> MysqlColumnType {
    match logical {
        LogicalType::Boolean => MysqlColumnType {
            type_code: TINY,
            charset: 63,
            length: 1,
        },
        LogicalType::TinyInt => MysqlColumnType {
            type_code: TINY,
            charset: 63,
            length: 4,
        },
        LogicalType::SmallInt => MysqlColumnType {
            type_code: SHORT,
            charset: 63,
            length: 6,
        },
        LogicalType::Int => MysqlColumnType {
            type_code: LONG,
            charset: 63,
            length: 11,
        },
        LogicalType::BigInt => MysqlColumnType {
            type_code: LONGLONG,
            charset: 63,
            length: 20,
        },
        LogicalType::Float32 => MysqlColumnType {
            type_code: FLOAT,
            charset: 63,
            length: 12,
        },
        LogicalType::Float64 => MysqlColumnType {
            type_code: DOUBLE,
            charset: 63,
            length: 22,
        },
        LogicalType::Decimal { precision, .. } => MysqlColumnType {
            type_code: NEWDECIMAL,
            charset: 63,
            length: u32::from(*precision),
        },
        LogicalType::Date => MysqlColumnType {
            type_code: DATE,
            charset: 63,
            length: 10,
        },
        LogicalType::Datetime => MysqlColumnType {
            type_code: DATETIME,
            charset: 63,
            length: 26,
        },
        LogicalType::Char { chars } | LogicalType::Varchar { chars } => MysqlColumnType {
            type_code: VAR_STRING,
            charset: UTF8MB4_GENERAL_CI,
            length: chars.saturating_mul(4),
        },
        LogicalType::String => MysqlColumnType {
            type_code: VAR_STRING,
            charset: UTF8MB4_GENERAL_CI,
            length: 65_535,
        },
        LogicalType::Varbinary => MysqlColumnType {
            type_code: BLOB,
            charset: BINARY,
            length: 65_535,
        },
        LogicalType::Json => MysqlColumnType {
            type_code: JSON,
            charset: UTF8MB4_GENERAL_CI,
            length: 65_535,
        },
    }
}

const TINY: u8 = 1;
const SHORT: u8 = 2;
const LONG: u8 = 3;
const FLOAT: u8 = 4;
const DOUBLE: u8 = 5;
const LONGLONG: u8 = 8;
const DATE: u8 = 10;
const DATETIME: u8 = 12;
const JSON: u8 = 245;
const NEWDECIMAL: u8 = 246;
const BLOB: u8 = 252;
const VAR_STRING: u8 = 253;
const UTF8MB4_GENERAL_CI: u16 = 45;
const BINARY: u16 = 63;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varchar_uses_var_string_and_utf8mb4() {
        let mapped = map_logical_column(&LogicalType::Varchar { chars: 8 });
        assert_eq!(mapped.type_code, VAR_STRING);
        assert_eq!(mapped.charset, 45);
        assert_eq!(mapped.length, 32);
        let frontend = MysqlFrontend::new();
        assert_eq!(frontend.name(), "mysql");
        assert_eq!(frontend.server_version(), "8.0.33-ferrolap");
        let custom = MysqlFrontend::with_server_version("8.4.0-ferrolap").unwrap();
        assert_eq!(custom.server_version(), "8.4.0-ferrolap");
        assert!(MysqlFrontend::with_server_version("").is_err());
        assert!(MysqlFrontend::with_server_version("8.0.33-ferro\0lap").is_err());
    }
}
