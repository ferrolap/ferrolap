//! HTTP adapter.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §7.2 and
//! `docs/design/data-ingestion.md`. Stream Load calls `ferrolap-load`.
//! The phase-0 binary does not serve this router; it only assembles it.

#![deny(missing_docs)]

use axum::Router;
use axum::extract::State;
use axum::routing::get;
use ferrolap_catalog::TableMeta;
use ferrolap_common::Result;
use ferrolap_load::execute_stream_load;
use ferrolap_session::{Engine, SnapshotCache, SnapshotCacheMetrics};

use std::sync::Arc;

/// HTTP path registered for health checks.
pub const HEALTH_PATH: &str = "/api/health";
/// Reserved HTTP path for metrics.
pub const METRICS_PATH: &str = "/metrics";

/// Prometheus-style text of the snapshot cache counters (storage design §7).
///
/// This is the smallest hook the existing HTTP layer can serve on
/// [`METRICS_PATH`] without a metrics framework: four gauges/counters, no
/// histogram registry. Further series stay open until a process-wide
/// exporter is chosen.
pub fn render_snapshot_cache_metrics(metrics: &SnapshotCacheMetrics) -> String {
    format!(
        "ferrolap_snapshot_cache_hits {}\n         ferrolap_snapshot_cache_misses {}\n         ferrolap_snapshot_cache_entries {}\n         ferrolap_snapshot_cache_capacity {}\n",
        metrics.hits, metrics.misses, metrics.entries, metrics.capacity
    )
}

/// Build a router with the health and snapshot-cache metrics endpoints.
pub fn health_router(engine: &Engine) -> Router {
    let _ = engine.executor_name();
    Router::new()
        .route(HEALTH_PATH, get(health))
        .route(METRICS_PATH, get(metrics))
        .with_state(engine.snapshot_cache())
}

async fn health() -> &'static str {
    "ok"
}

async fn metrics(State(cache): State<Arc<SnapshotCache>>) -> String {
    render_snapshot_cache_metrics(&cache.metrics())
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

    #[test]
    fn metrics_path_renders_the_engine_snapshot_cache() {
        let engine = Engine::open_with_config(
            &ferrolap_common::Config::load_str("[storage.cache]\nsnapshot_cache_entries = 11\n")
                .unwrap(),
        )
        .unwrap();
        let text = render_snapshot_cache_metrics(&engine.snapshot_cache_metrics());
        assert!(text.contains("ferrolap_snapshot_cache_hits 0"), "{text}");
        assert!(text.contains("ferrolap_snapshot_cache_misses 0"), "{text}");
        assert!(text.contains("ferrolap_snapshot_cache_entries 0"), "{text}");
        assert!(
            text.contains("ferrolap_snapshot_cache_capacity 11"),
            "{text}"
        );
        let _router = health_router(&engine);
    }
}
