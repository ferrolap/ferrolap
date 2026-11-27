//! MySQL wire frontend.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §6.
//! Execution goes through [`ferrolap_protocol::QueryBackend`] only. This crate
//! does not import the storage crate. opensrv-mysql is pinned in the workspace
//! and will be wrapped here when the server actually speaks the protocol.
//! [`resultset`] already turns Arrow result batches into MySQL column metadata
//! and text-protocol rows (§6.4, §6.5).

#![deny(missing_docs)]

mod errors;
pub mod resultset;

use std::sync::Arc;

use async_trait::async_trait;
use ferrolap_common::Result;
use ferrolap_protocol::{ProtocolFrontend, QueryBackend, ShutdownSignal};
use ferrolap_types::LogicalType;

pub use errors::{MysqlMappedError, map_error_kind};

/// MySQL frontend scaffold. Serving connections currently returns an unsupported error.
pub struct MysqlFrontend;

impl MysqlFrontend {
    /// Construct a MySQL frontend.
    pub fn new() -> Self {
        Self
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

    async fn serve(
        self: Box<Self>,
        listener: std::net::TcpListener,
        backend: Arc<dyn QueryBackend>,
        shutdown: ShutdownSignal,
    ) -> Result<()> {
        drop(listener);
        let _ = (backend, shutdown);
        Err(ferrolap_common::Error::unsupported(
            "MySQL protocol frontend does not listen in the phase-0 scaffold",
        ))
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
        assert_eq!(MysqlFrontend::new().name(), "mysql");
    }
}
