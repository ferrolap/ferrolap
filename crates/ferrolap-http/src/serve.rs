//! 在配置的 HTTP 端口上提供健康检查和指标。
//!
//! 绑定发生在 MetaStore 打开之前，因此 `GET /api/health` 可以先回答 503
//! `starting`。

use std::net::SocketAddr;
use std::sync::Arc;
use std::thread::JoinHandle;

use ferrolap_common::{OpsMetrics, Result, WireProtocol};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

use crate::{AppState, Readiness};

/// 已在监听的 HTTP 服务。
pub struct ServingHttp {
    local_addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
    state: AppState,
}

impl ServingHttp {
    /// 绑定 `addr` 并开始接受连接。`mysql_enabled` 决定就绪是否还要等 9030。
    pub fn bind(
        addr: SocketAddr,
        mysql_enabled: bool,
        ops: Arc<OpsMetrics>,
        limits: crate::HttpLimits,
    ) -> Result<Self> {
        Self::serve(
            addr,
            AppState::assemble(mysql_enabled, ops, limits, None, None),
        )
    }

    pub(crate) fn serve(addr: SocketAddr, state: AppState) -> Result<Self> {
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let (stop_tx, stop_rx) = oneshot::channel();
        let app_state = state.clone();
        let thread = std::thread::Builder::new()
            .name("ferrolap-http".to_owned())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(err) => {
                        let _ = addr_tx.send(Err(ferrolap_common::Error::internal(format!(
                            "http runtime: {err}"
                        ))));
                        return;
                    }
                };
                runtime.block_on(async move {
                    let listener = match TcpListener::bind(addr).await {
                        Ok(listener) => listener,
                        Err(err) => {
                            let _ = addr_tx.send(Err(ferrolap_common::Error::internal(format!(
                                "bind http {addr}: {err}"
                            ))));
                            return;
                        }
                    };
                    let local = match listener.local_addr() {
                        Ok(local) => local,
                        Err(err) => {
                            let _ = addr_tx.send(Err(ferrolap_common::Error::internal(format!(
                                "http local address: {err}"
                            ))));
                            return;
                        }
                    };
                    if addr_tx.send(Ok(local)).is_err() {
                        return;
                    }
                    let app = crate::router(app_state);
                    let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                        let _ = stop_rx.await;
                    });
                    let _ = server.await;
                });
            })
            .map_err(|err| ferrolap_common::Error::internal(format!("http thread: {err}")))?;
        let local_addr = match addr_rx.recv() {
            Ok(Ok(addr)) => addr,
            Ok(Err(err)) => {
                let _ = thread.join();
                return Err(err);
            }
            Err(_) => {
                let _ = thread.join();
                return Err(ferrolap_common::Error::internal(
                    "http listener did not report an address",
                ));
            }
        };
        Ok(Self {
            local_addr,
            stop: Some(stop_tx),
            thread: Some(thread),
            state,
        })
    }

    /// 实际绑定地址。端口写 0 时这是操作系统分配的端口。
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// 健康检查读取的状态。
    pub fn readiness(&self) -> &Readiness {
        self.state.readiness.as_ref()
    }

    /// 当前指标注册表。接入引擎之前和之后可以不是同一个。
    pub fn ops(&self) -> Arc<OpsMetrics> {
        self.state.ops()
    }

    /// MetaStore 与引擎就绪后挂上，`/metrics` 改为读引擎里的存储系列。
    pub fn attach_engine(&self, engine: &Arc<ferrolap_session::Engine>) {
        self.state.attach_engine(engine);
    }

    /// 停止接受连接并等待服务线程退出。
    pub fn shutdown(mut self) {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for ServingHttp {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// 每来一个 HTTP 请求记一次接入，结束时减去当前连接数。
pub(crate) async fn track_http(
    axum::extract::State(state): axum::extract::State<AppState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    state.ops().connection_accepted(WireProtocol::Http);
    let response = next.run(request).await;
    state.ops().connection_closed(WireProtocol::Http);
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrolap_session::Engine;
    use std::io::{Read, Write};
    use std::time::Duration;

    fn get(addr: SocketAddr, path: &str) -> (u16, String) {
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).unwrap();
        let status = body.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, body)
    }

    #[test]
    fn health_is_starting_before_metastore_and_ready_after_mysql() {
        let ops = Arc::new(OpsMetrics::new());
        let http = ServingHttp::bind(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            true,
            ops,
            crate::HttpLimits::default(),
        )
        .unwrap();
        let (status, body) = get(http.local_addr(), "/api/health");
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("application/json"), "{body}");
        assert!(body.contains("\"status\":\"starting\""), "{body}");
        assert!(body.contains("\"live\":true"), "{body}");
        assert!(body.contains("\"ready\":false"), "{body}");
        assert!(body.contains("\"metastore\":\"starting\""), "{body}");
        assert!(body.contains("\"http\":\"listening\""), "{body}");
        assert!(body.contains("\"mysql\":\"not_listening\""), "{body}");
        assert!(body.contains("\"shutting_down\":false"), "{body}");

        http.readiness().set_metastore_open();
        let (status, body) = get(http.local_addr(), "/api/health");
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("\"metastore\":\"open\""), "{body}");
        assert!(body.contains("\"status\":\"starting\""), "{body}");

        http.readiness().set_mysql(true, true);
        let (status, body) = get(http.local_addr(), "/api/health");
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("\"status\":\"ok\""), "{body}");
        assert!(body.contains("\"ready\":true"), "{body}");
        assert!(body.contains("\"mysql\":\"listening\""), "{body}");

        http.readiness().set_shutting_down();
        let (status, body) = get(http.local_addr(), "/api/health");
        assert_eq!(status, 503, "{body}");
        assert!(body.contains("\"status\":\"shutting_down\""), "{body}");
        assert!(body.contains("\"ready\":false"), "{body}");
        assert!(body.contains("\"shutting_down\":true"), "{body}");

        let (status, body) = get(http.local_addr(), "/metrics");
        assert_eq!(status, 200, "{body}");
        assert!(
            body.contains("text/plain; version=0.0.4; charset=utf-8"),
            "{body}"
        );
        assert!(body.contains("ferrolap_snapshot_cache_hits 0"), "{body}");
        assert!(
            body.contains("# TYPE ferrolap_staging_gc_scanned_total counter"),
            "{body}"
        );
        assert!(
            body.lines().any(|line| {
                line.starts_with("ferrolap_connections_accepted_total{protocol=\"http\"} ")
                    && !line.ends_with(" 0")
            }),
            "{body}"
        );
    }

    #[test]
    fn mysql_disabled_is_ready_without_port_9030() {
        let ops = Arc::new(OpsMetrics::new());
        let http = ServingHttp::bind(
            SocketAddr::from(([127, 0, 0, 1], 0)),
            false,
            Arc::clone(&ops),
            crate::HttpLimits::default(),
        )
        .unwrap();
        http.readiness().set_metastore_open();
        let (status, body) = get(http.local_addr(), "/api/health");
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("\"mysql\":\"disabled\""), "{body}");
    }

    #[tokio::test]
    async fn executed_select_shows_up_on_query_metrics() {
        let engine = Arc::new(Engine::open());
        engine.execute_sql("SELECT 1").await.unwrap();
        let text = crate::render_metrics(&engine);
        assert!(
            text.contains(
                "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"select\",status=\"ok\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains("ferrolap_query_duration_seconds_count{stmt_kind=\"select\"} 1"),
            "{text}"
        );
    }

    #[test]
    fn metrics_keep_storage_series_and_add_frozen_names() {
        let engine = Arc::new(Engine::open());
        let text = crate::render_metrics(&engine);
        for line in [
            "ferrolap_snapshot_cache_hits 0",
            "ferrolap_parquet_metadata_cache_key_lookup_hits 0",
            "# TYPE ferrolap_staging_gc_scanned_total counter",
            "# TYPE ferrolap_table_files gauge",
            "# TYPE ferrolap_gc_retained_snapshots gauge",
            "# TYPE ferrolap_connections gauge",
            "ferrolap_connections{protocol=\"mysql\"} 0",
            "ferrolap_connections{protocol=\"http\"} 0",
            "# TYPE ferrolap_connections_accepted_total counter",
            "ferrolap_connections_rejected_total{protocol=\"http\",reason=\"limit\"} 0",
            "ferrolap_connections_rejected_total{protocol=\"mysql\",reason=\"access_denied\"} 0",
            "ferrolap_queries_total{protocol=\"mysql\",stmt_kind=\"select\",status=\"ok\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"select\",le=\"0.005\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"ddl\",le=\"120\"} 0",
            "ferrolap_query_duration_seconds_bucket{stmt_kind=\"other\",le=\"600\"} 0",
            "ferrolap_load_requests_total{job_kind=\"stream_load\",status=\"success\"} 0",
            "ferrolap_load_requests_total{job_kind=\"files\",status=\"fail\"} 0",
            "ferrolap_compaction_requests_total{kind=\"data\",status=\"started\"} 0",
            "ferrolap_compaction_in_flight{kind=\"manifest_merge\"} 0",
        ] {
            assert!(
                text.lines().any(|candidate| candidate == line),
                "{line}\n{text}"
            );
        }
        assert!(!text.contains("ferrolap_build_info"), "{text}");
        assert!(!text.contains("process_cpu"), "{text}");
        assert!(
            text.lines()
                .find(|line| *line == "ferrolap_snapshot_cache_hits 0")
                .is_some()
        );
        let hits = text
            .lines()
            .position(|line| line.starts_with("# TYPE ferrolap_snapshot_cache"))
            .is_none();
        assert!(hits, "cached series stay without a new TYPE line");
    }
}
