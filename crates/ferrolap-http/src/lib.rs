//! HTTP adapter.
//!
//! Design: `docs/design/phase1-standalone-mvp.md` §7.2.
//! `ferrolapd` binds this router on `http.port` (default 8030) before the
//! MetaStore opens, then serves it until shutdown.

#![deny(missing_docs)]

mod auth;
mod compact;
mod health;
mod readiness;
mod serve;
mod stream;
mod stream_load_api;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::from_fn_with_state;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use ferrolap_catalog::TableMeta;
use ferrolap_common::OpsMetrics;
use ferrolap_common::Result;
use ferrolap_common::TableId;
use ferrolap_load::execute_stream_load;
use ferrolap_session::{
    CountingMetadataCache, Engine, MetadataCacheMetrics, SnapshotCache, SnapshotCacheMetrics,
    StagingGcMetrics, StagingGcMetricsSnapshot, TableGcGauge, TableGcMetrics, TableHeadGauge,
    TableHeadGauges,
};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;
use stream_load_api::{Phase0StreamLoad, StreamLoadApi};

use std::sync::Arc;

pub use readiness::Readiness;
pub use serve::ServingHttp;

/// HTTP path registered for health checks.
pub const HEALTH_PATH: &str = "/api/health";
/// Reserved HTTP path for metrics.
pub const METRICS_PATH: &str = "/metrics";

/// Prometheus 文本的 Content-Type。
const METRICS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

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

/// 完整 S4 按表 GC 系列的 Prometheus 文本（存储设计 §7.4）。
///
/// 标签仅 `table_id`。无表时仍输出全部 `# TYPE`。这些系列描述 `Live(R)`
/// 与已发布孤儿，不得与表头 gauge 或暂存 GC 系列混用。
pub fn render_table_gc_metrics(
    entries: &[(TableId, TableGcGauge)],
    failure_only: &[(TableId, u64)],
) -> String {
    fn series(text: &mut String, name: &str, ty: &str) {
        text.push_str("# TYPE ");
        text.push_str(name);
        text.push(' ');
        text.push_str(ty);
        text.push('\n');
    }
    fn samples(
        text: &mut String,
        name: &str,
        entries: &[(TableId, TableGcGauge)],
        value: impl Fn(&TableGcGauge) -> u64,
    ) {
        for (table, gauge) in entries {
            text.push_str(name);
            text.push_str("{table_id=\"");
            text.push_str(&table.0.to_string());
            text.push_str("\"} ");
            text.push_str(&value(gauge).to_string());
            text.push('\n');
        }
    }
    fn counters(text: &mut String, name: &str, rows: &[(TableId, u64)]) {
        for (table, value) in rows {
            text.push_str(name);
            text.push_str("{table_id=\"");
            text.push_str(&table.0.to_string());
            text.push_str("\"} ");
            text.push_str(&value.to_string());
            text.push('\n');
        }
    }
    let mut text = String::new();
    series(&mut text, "ferrolap_gc_retained_snapshots", "gauge");
    samples(&mut text, "ferrolap_gc_retained_snapshots", entries, |g| {
        g.retained_snapshots
    });
    series(&mut text, "ferrolap_gc_live_manifests", "gauge");
    samples(&mut text, "ferrolap_gc_live_manifests", entries, |g| {
        g.live_manifests
    });
    series(&mut text, "ferrolap_gc_live_files", "gauge");
    samples(&mut text, "ferrolap_gc_live_files", entries, |g| {
        g.live_files
    });
    series(&mut text, "ferrolap_gc_orphan_files", "gauge");
    samples(&mut text, "ferrolap_gc_orphan_files", entries, |g| {
        g.orphan_files
    });
    series(&mut text, "ferrolap_gc_orphan_bytes", "gauge");
    samples(&mut text, "ferrolap_gc_orphan_bytes", entries, |g| {
        g.orphan_bytes
    });
    series(
        &mut text,
        "ferrolap_gc_last_success_timestamp_seconds",
        "gauge",
    );
    samples(
        &mut text,
        "ferrolap_gc_last_success_timestamp_seconds",
        entries,
        |g| g.last_success_timestamp_seconds,
    );
    series(&mut text, "ferrolap_gc_delete_failures_total", "counter");
    let mut failures: Vec<(TableId, u64)> = entries
        .iter()
        .map(|(table, gauge)| (*table, gauge.delete_failures_total))
        .collect();
    failures.extend_from_slice(failure_only);
    failures.sort_by_key(|(table, _)| table.0);
    counters(&mut text, "ferrolap_gc_delete_failures_total", &failures);
    text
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

/// [`METRICS_PATH`] 的完整文本：缓存、暂存 GC、当前表头运维 gauge 与 S4 按表系列。
pub fn render_metrics(engine: &Engine) -> String {
    let mut text = render_storage(engine);
    text.push_str(&engine.ops_metrics().render());
    text
}

fn render_storage(engine: &Engine) -> String {
    render_all(
        &engine.snapshot_cache(),
        &engine.metadata_cache(),
        &engine.staging_gc(),
        &engine.table_head_gauges(),
        &engine.table_gc_metrics(),
    )
}

fn render_storage_idle() -> String {
    render_all_idle()
}

fn render_all_idle() -> String {
    let snapshot = SnapshotCache::new(0);
    let metadata = CountingMetadataCache::new(0);
    let staging_gc = StagingGcMetrics::new();
    let table_head_gauges = TableHeadGauges::new();
    let table_gc = TableGcMetrics::new();
    render_all(
        &snapshot,
        &metadata,
        &staging_gc,
        &table_head_gauges,
        &table_gc,
    )
}

fn render_all(
    snapshot: &SnapshotCache,
    metadata: &CountingMetadataCache,
    staging_gc: &StagingGcMetrics,
    table_head_gauges: &TableHeadGauges,
    table_gc: &TableGcMetrics,
) -> String {
    let mut text = render_snapshot_cache_metrics(&snapshot.metrics());
    text.push_str(&render_metadata_cache_metrics(&metadata.metrics()));
    text.push_str(&render_staging_gc_metrics(&staging_gc.snapshot()));
    text.push_str(&render_table_head_metrics(&table_head_gauges.entries()));
    let exported = table_gc.export();
    text.push_str(&render_table_gc_metrics(
        &exported.entries,
        &exported.failure_only,
    ));
    text
}

/// Stream Load 的字节上限和超时。
#[derive(Clone, Debug)]
pub struct HttpLimits {
    /// 请求体上限。
    pub max_bytes: u64,
    /// 未带 `timeout` 时使用的超时。
    pub default_timeout: Duration,
    /// `timeout` 的上限，已与事务超时取较小值。
    pub max_timeout: Duration,
}

impl Default for HttpLimits {
    fn default() -> Self {
        Self {
            max_bytes: 10 * 1024 * 1024 * 1024,
            default_timeout: Duration::from_secs(600),
            max_timeout: Duration::from_secs(1800),
        }
    }
}

impl HttpLimits {
    /// 从进程配置读取。启动校验已经检查过这些字段。
    pub fn from_config(config: &ferrolap_common::Config) -> Result<Self> {
        let default_timeout =
            ferrolap_common::parse_duration(&config.http.stream_load_default_timeout)?;
        let stream_max = ferrolap_common::parse_duration(&config.http.stream_load_max_timeout)?;
        let txn = ferrolap_common::parse_duration(&config.storage.txn_timeout)?;
        let max_timeout = stream_max.min(txn);
        let max_bytes = u64::try_from(ferrolap_common::parse_size(
            &config.http.stream_load_max_bytes,
        )?)
        .unwrap_or(u64::MAX);
        Ok(Self {
            max_bytes,
            default_timeout: default_timeout.min(max_timeout),
            max_timeout,
        })
    }
}

/// 路由共享状态。引擎在 MetaStore 打开之后才挂上。
#[derive(Clone)]
pub(crate) struct AppState {
    readiness: Arc<Readiness>,
    ops: Arc<Mutex<Arc<OpsMetrics>>>,
    engine: Arc<Mutex<Option<Arc<Engine>>>>,
    pub(crate) loads: Arc<dyn StreamLoadApi>,
    pub(crate) compact: Arc<dyn compact::ManualCompact>,
    pub(crate) limits: HttpLimits,
}

impl AppState {
    fn starting(mysql_enabled: bool, ops: Arc<OpsMetrics>) -> Self {
        Self::assemble(mysql_enabled, ops, HttpLimits::default(), None, None)
    }

    pub(crate) fn assemble(
        mysql_enabled: bool,
        ops: Arc<OpsMetrics>,
        limits: HttpLimits,
        loads: Option<Arc<dyn StreamLoadApi>>,
        compact: Option<Arc<dyn compact::ManualCompact>>,
    ) -> Self {
        let loads = loads.unwrap_or_else(|| Arc::new(Phase0StreamLoad));
        let compact =
            compact.unwrap_or_else(|| Arc::new(compact::CompactGate::phase0(Arc::clone(&ops))));
        Self {
            readiness: Readiness::starting(mysql_enabled),
            ops: Arc::new(Mutex::new(ops)),
            engine: Arc::new(Mutex::new(None)),
            loads,
            compact,
            limits,
        }
    }

    fn from_engine(engine: &Engine) -> Self {
        let state = Self::starting(false, engine.ops_metrics());
        state.readiness.set_metastore_open();
        state
    }

    pub(crate) fn engine_handle(&self) -> Option<Arc<Engine>> {
        self.engine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn ops(&self) -> Arc<OpsMetrics> {
        Arc::clone(&self.ops.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn attach_engine(&self, engine: &Arc<Engine>) {
        *self.ops.lock().unwrap_or_else(PoisonError::into_inner) = engine.ops_metrics();
        *self.engine.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(engine));
    }

    fn render(&self) -> String {
        let engine = self
            .engine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        match engine {
            Some(engine) => render_metrics(&engine),
            None => {
                let mut text = render_storage_idle();
                text.push_str(&self.ops().render());
                text
            }
        }
    }
}

/// 带健康检查与指标的路由。
pub(crate) fn router(state: AppState) -> Router {
    Router::new()
        .route(HEALTH_PATH, get(health::health))
        .route(METRICS_PATH, get(metrics))
        .route(
            "/api/{db}/{table}/_stream_load",
            axum::routing::put(stream::stream_load),
        )
        .route(
            "/api/{db}/{table}/_compact",
            axum::routing::post(compact::compact),
        )
        .layer(from_fn_with_state(state.clone(), serve::track_http))
        .with_state(state)
}

/// 用已打开的引擎组装路由。MySQL 端口不作为这条路由的就绪条件。
pub fn health_router(engine: Arc<Engine>) -> Router {
    let _ = engine.executor_name();
    let state = AppState::from_engine(&engine);
    state.attach_engine(&engine);
    router(state)
}

async fn metrics(State(state): State<AppState>) -> Response {
    let mut response = (StatusCode::OK, state.render()).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(METRICS_CONTENT_TYPE),
    );
    response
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
        let engine = Arc::new(Engine::open());
        let _router = health_router(engine);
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
        let _router = health_router(Arc::new(engine));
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
            "# TYPE ferrolap_gc_retained_snapshots gauge",
            "# TYPE ferrolap_gc_live_manifests gauge",
            "# TYPE ferrolap_gc_live_files gauge",
            "# TYPE ferrolap_gc_orphan_files gauge",
            "# TYPE ferrolap_gc_orphan_bytes gauge",
            "# TYPE ferrolap_gc_last_success_timestamp_seconds gauge",
            "# TYPE ferrolap_gc_delete_failures_total counter",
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

    #[test]
    fn table_gc_metrics_use_decimal_table_id_and_stay_distinct_from_head_and_staging() {
        let entries = vec![
            (
                TableId(1),
                TableGcGauge {
                    retained_snapshots: 2,
                    live_manifests: 3,
                    live_files: 4,
                    orphan_files: 1,
                    orphan_bytes: 8,
                    last_success_timestamp_seconds: 1_700_000_000,
                    delete_failures_total: 5,
                },
            ),
            (
                TableId(10),
                TableGcGauge {
                    retained_snapshots: 1,
                    ..TableGcGauge::default()
                },
            ),
        ];
        let text = render_table_gc_metrics(&entries, &[]);
        for line in [
            r#"# TYPE ferrolap_gc_retained_snapshots gauge"#,
            r#"# TYPE ferrolap_gc_live_manifests gauge"#,
            r#"# TYPE ferrolap_gc_live_files gauge"#,
            r#"# TYPE ferrolap_gc_orphan_files gauge"#,
            r#"# TYPE ferrolap_gc_orphan_bytes gauge"#,
            r#"# TYPE ferrolap_gc_last_success_timestamp_seconds gauge"#,
            r#"# TYPE ferrolap_gc_delete_failures_total counter"#,
            r#"ferrolap_gc_retained_snapshots{table_id="1"} 2"#,
            r#"ferrolap_gc_retained_snapshots{table_id="10"} 1"#,
            r#"ferrolap_gc_live_manifests{table_id="1"} 3"#,
            r#"ferrolap_gc_live_files{table_id="1"} 4"#,
            r#"ferrolap_gc_orphan_files{table_id="1"} 1"#,
            r#"ferrolap_gc_orphan_bytes{table_id="1"} 8"#,
            r#"ferrolap_gc_last_success_timestamp_seconds{table_id="1"} 1700000000"#,
            r#"ferrolap_gc_delete_failures_total{table_id="1"} 5"#,
        ] {
            assert!(text.lines().any(|l| l == line), "{line}: {text}");
        }
        assert!(!text.contains("ferrolap_table_files"), "{text}");
        assert!(!text.contains("ferrolap_staging_gc"), "{text}");
        assert!(!text.contains("TableId("), "{text}");
        let empty = render_table_gc_metrics(&[], &[]);
        assert!(
            empty.contains("# TYPE ferrolap_gc_retained_snapshots gauge"),
            "{empty}"
        );
        assert!(!empty.contains("table_id="), "{empty}");

        let failures_only = render_table_gc_metrics(&[], &[(TableId(3), 2)]);
        assert!(
            failures_only
                .lines()
                .any(|line| line == r#"ferrolap_gc_delete_failures_total{table_id="3"} 2"#),
            "{failures_only}"
        );
        for name in [
            "ferrolap_gc_retained_snapshots",
            "ferrolap_gc_live_manifests",
            "ferrolap_gc_live_files",
            "ferrolap_gc_orphan_files",
            "ferrolap_gc_orphan_bytes",
            "ferrolap_gc_last_success_timestamp_seconds",
        ] {
            assert!(
                !failures_only.contains(&format!("{name}{{table_id=\"3\"}}")),
                "首次仅有失败计数时不得导出零值 gauge {name}: {failures_only}"
            );
        }
    }
}
