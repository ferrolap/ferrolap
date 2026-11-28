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
use ferrolap_common::TableId;
use ferrolap_load::execute_stream_load;
use ferrolap_session::{
    CountingMetadataCache, Engine, MetadataCacheMetrics, SnapshotCache, SnapshotCacheMetrics,
    StagingGcMetrics, StagingGcMetricsSnapshot, TableHeadGauge, TableHeadGauges,
};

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
        "ferrolap_snapshot_cache_hits {}\nferrolap_snapshot_cache_misses {}\nferrolap_snapshot_cache_entries {}\nferrolap_snapshot_cache_capacity {}\n",
        metrics.hits, metrics.misses, metrics.entries, metrics.capacity
    )
}

/// Parquet 元数据缓存计数的 Prometheus 文本（存储设计 §7、§9.6 S12）。
///
/// 与快照缓存指标一起由 [`METRICS_PATH`] 输出：缓存键查找命中次数、缓存键
/// 查找未命中次数、条目数、已用字节与容量字节。前两项是按对象路径查缓存的
/// 次数，计在 DataFusion 校验条目之前；段对象不可变时等于 footer 复用 /
/// 读取次数（存储设计 §7）。
pub fn render_metadata_cache_metrics(metrics: &MetadataCacheMetrics) -> String {
    format!(
        "ferrolap_parquet_metadata_cache_key_lookup_hits {}\nferrolap_parquet_metadata_cache_key_lookup_misses {}\nferrolap_parquet_metadata_cache_entries {}\nferrolap_parquet_metadata_cache_used_bytes {}\nferrolap_parquet_metadata_cache_capacity_bytes {}\n",
        metrics.key_lookup_hits,
        metrics.key_lookup_misses,
        metrics.entries,
        metrics.used_bytes,
        metrics.capacity_bytes
    )
}

/// 暂存 GC 累计指标的 Prometheus 文本（存储设计 §7.4）。
///
/// 新系列带 `# TYPE`；描述泄漏的 `#`+数字暂存清理，不是 `Live(R)` 孤儿。
pub fn render_staging_gc_metrics(metrics: &StagingGcMetricsSnapshot) -> String {
    format!(
        "# TYPE ferrolap_staging_gc_scanned_total counter
ferrolap_staging_gc_scanned_total {scanned}
# TYPE ferrolap_staging_gc_deleted_total counter
ferrolap_staging_gc_deleted_total {deleted}
# TYPE ferrolap_staging_gc_retained_total counter
ferrolap_staging_gc_retained_total {retained}
# TYPE ferrolap_staging_gc_failed_total counter
ferrolap_staging_gc_failed_total {failed}
# TYPE ferrolap_staging_gc_rounds_skipped_total counter
ferrolap_staging_gc_rounds_skipped_total {skipped}
# TYPE ferrolap_staging_gc_last_run_timestamp_seconds gauge
ferrolap_staging_gc_last_run_timestamp_seconds {last_run}
",
        scanned = metrics.scanned_total,
        deleted = metrics.deleted_total,
        retained = metrics.retained_total,
        failed = metrics.failed_total,
        skipped = metrics.rounds_skipped_total,
        last_run = metrics.last_run_timestamp_seconds,
    )
}

/// 当前表头运维 gauge 的 Prometheus 文本（存储设计 §7.4）。
///
/// 标签仅 `table_id`（`TableId` 的十进制 u64）。无表时仍输出 `# TYPE`。
pub fn render_table_head_metrics(entries: &[(TableId, TableHeadGauge)]) -> String {
    let mut text =
        String::from("# TYPE ferrolap_table_files gauge\n# TYPE ferrolap_table_manifests gauge\n");
    for (table, gauge) in entries {
        text.push_str("ferrolap_table_files{table_id=\"");
        text.push_str(&table.0.to_string());
        text.push_str("\"} ");
        text.push_str(&gauge.num_files.to_string());
        text.push('\n');
    }
    for (table, gauge) in entries {
        text.push_str("ferrolap_table_manifests{table_id=\"");
        text.push_str(&table.0.to_string());
        text.push_str("\"} ");
        text.push_str(&gauge.num_manifests.to_string());
        text.push('\n');
    }
    text
}

/// [`METRICS_PATH`] 的完整文本：缓存、暂存 GC 与当前表头运维 gauge。
pub fn render_metrics(engine: &Engine) -> String {
    render_all(
        &engine.snapshot_cache(),
        &engine.metadata_cache(),
        &engine.staging_gc(),
        &engine.table_head_gauges(),
    )
}

fn render_all(
    snapshot: &SnapshotCache,
    metadata: &CountingMetadataCache,
    staging_gc: &StagingGcMetrics,
    table_head_gauges: &TableHeadGauges,
) -> String {
    let mut text = render_snapshot_cache_metrics(&snapshot.metrics());
    text.push_str(&render_metadata_cache_metrics(&metadata.metrics()));
    text.push_str(&render_staging_gc_metrics(&staging_gc.snapshot()));
    text.push_str(&render_table_head_metrics(&table_head_gauges.entries()));
    text
}

#[derive(Clone)]
struct MetricsState {
    snapshot: Arc<SnapshotCache>,
    metadata: Arc<CountingMetadataCache>,
    staging_gc: Arc<StagingGcMetrics>,
    table_head_gauges: Arc<TableHeadGauges>,
}

/// 带健康检查与缓存指标端点的路由。
pub fn health_router(engine: &Engine) -> Router {
    let _ = engine.executor_name();
    Router::new()
        .route(HEALTH_PATH, get(health))
        .route(METRICS_PATH, get(metrics))
        .with_state(MetricsState {
            snapshot: engine.snapshot_cache(),
            metadata: engine.metadata_cache(),
            staging_gc: engine.staging_gc(),
            table_head_gauges: engine.table_head_gauges(),
        })
}

async fn health() -> &'static str {
    "ok"
}

async fn metrics(State(state): State<MetricsState>) -> String {
    render_all(
        &state.snapshot,
        &state.metadata,
        &state.staging_gc,
        &state.table_head_gauges,
    )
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

    #[test]
    fn metrics_path_renders_the_parquet_metadata_cache() {
        let engine = Engine::open_with_config(
            &ferrolap_common::Config::load_str("[storage.cache]\nmetadata_cache_size = \"3MB\"\n")
                .unwrap(),
        )
        .unwrap();
        let text = render_metrics(&engine);
        // 每行一个序列，行首没有空白。
        assert!(text.lines().all(|line| !line.starts_with(' ')), "{text}");
        for line in [
            "ferrolap_snapshot_cache_capacity 1024",
            "ferrolap_parquet_metadata_cache_key_lookup_hits 0",
            "ferrolap_parquet_metadata_cache_key_lookup_misses 0",
            "ferrolap_parquet_metadata_cache_entries 0",
            "ferrolap_parquet_metadata_cache_used_bytes 0",
            "ferrolap_parquet_metadata_cache_capacity_bytes 3145728",
            "# TYPE ferrolap_staging_gc_scanned_total counter",
            "ferrolap_staging_gc_scanned_total 0",
            "ferrolap_staging_gc_deleted_total 0",
            "ferrolap_staging_gc_retained_total 0",
            "ferrolap_staging_gc_failed_total 0",
            "ferrolap_staging_gc_rounds_skipped_total 0",
            "# TYPE ferrolap_staging_gc_last_run_timestamp_seconds gauge",
            "ferrolap_staging_gc_last_run_timestamp_seconds 0",
            "# TYPE ferrolap_table_files gauge",
            "# TYPE ferrolap_table_manifests gauge",
        ] {
            assert!(text.lines().any(|l| l == line), "{line}: {text}");
        }
        assert!(
            !text.contains("ferrolap_table_files{"),
            "未发布的表不应出现表头样本: {text}"
        );
        assert!(
            !text.contains("table_id="),
            "未挂接、未发布时不应出现 table_id 标签: {text}"
        );
    }

    #[test]
    fn staging_gc_render_uses_totals_types_and_keeps_last_run_on_skip_snapshot() {
        let completed = StagingGcMetricsSnapshot {
            scanned_total: 4,
            deleted_total: 1,
            retained_total: 2,
            failed_total: 1,
            rounds_skipped_total: 0,
            last_run_timestamp_seconds: 1_700_000_000,
        };
        let text = render_staging_gc_metrics(&completed);
        for line in [
            "# TYPE ferrolap_staging_gc_scanned_total counter",
            "ferrolap_staging_gc_scanned_total 4",
            "# TYPE ferrolap_staging_gc_deleted_total counter",
            "ferrolap_staging_gc_deleted_total 1",
            "ferrolap_staging_gc_retained_total 2",
            "ferrolap_staging_gc_failed_total 1",
            "ferrolap_staging_gc_rounds_skipped_total 0",
            "# TYPE ferrolap_staging_gc_last_run_timestamp_seconds gauge",
            "ferrolap_staging_gc_last_run_timestamp_seconds 1700000000",
        ] {
            assert!(text.lines().any(|l| l == line), "{line}: {text}");
        }

        let skipped = StagingGcMetricsSnapshot {
            rounds_skipped_total: 3,
            ..completed
        };
        let skipped_text = render_staging_gc_metrics(&skipped);
        assert!(
            skipped_text.contains("ferrolap_staging_gc_rounds_skipped_total 3"),
            "{skipped_text}"
        );
        assert!(
            skipped_text.contains("ferrolap_staging_gc_last_run_timestamp_seconds 1700000000"),
            "跳过轮不得改写 last_run: {skipped_text}"
        );
    }

    #[test]
    fn table_head_metrics_use_decimal_table_id_and_type_lines() {
        let entries = vec![
            (
                TableId(1),
                TableHeadGauge {
                    num_files: 3,
                    num_manifests: 1,
                },
            ),
            (
                TableId(10),
                TableHeadGauge {
                    num_files: 0,
                    num_manifests: 0,
                },
            ),
        ];
        let text = render_table_head_metrics(&entries);
        for line in [
            r#"# TYPE ferrolap_table_files gauge"#,
            r#"# TYPE ferrolap_table_manifests gauge"#,
            r#"ferrolap_table_files{table_id="1"} 3"#,
            r#"ferrolap_table_files{table_id="10"} 0"#,
            r#"ferrolap_table_manifests{table_id="1"} 1"#,
            r#"ferrolap_table_manifests{table_id="10"} 0"#,
        ] {
            assert!(text.lines().any(|l| l == line), "{line}: {text}");
        }
        assert!(!text.contains("TableId("), "{text}");
        assert!(!text.contains(r#"table=""#), "{text}");
    }
}
