//! HTTP adapter.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §7.2 and
//! `docs/design/data-ingestion.md`. Stream Load calls `ferrolap-load`.
//! The phase-0 binary does not serve this router; it only assembles it.

#![deny(missing_docs)]

use axum::Router;
use axum::routing::get;
use ferrolap_catalog::TableMeta;
use ferrolap_common::Result;
use ferrolap_load::execute_stream_load;
use ferrolap_session::Engine;

/// HTTP path registered for health checks.
pub const HEALTH_PATH: &str = "/api/health";
/// Reserved HTTP path for metrics.
pub const METRICS_PATH: &str = "/metrics";

/// Build a router with the health endpoint.
pub fn health_router(engine: &Engine) -> Router {
    let _ = engine.executor_name();
    Router::new().route(HEALTH_PATH, get(health))
}

async fn health() -> &'static str {
    "ok"
}

/// Check the table and invoke the Stream Load scaffold.
pub fn stream_load(table: &TableMeta) -> Result<()> {
    execute_stream_load(table)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_catalog::{KeysType, Orientation, TableMeta};
    use ferrolap_common::{DbId, ErrorKind, TableId};

    #[test]
    fn health_router_builds_and_pk_load_fails() {
        let engine = Engine::open();
        let _router = health_router(&engine);
        let mut table = TableMeta::duplicate_column(TableId(1), DbId(8), "t", Vec::new());
        table.keys_type = KeysType::PrimaryKeys;
        table.orientation = Orientation::Row;
        let err = stream_load(&table).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(err.message().contains("phase 0"));
    }
}
