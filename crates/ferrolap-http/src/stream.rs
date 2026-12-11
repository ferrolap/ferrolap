//! `PUT /api/{db}/{table}/_stream_load`。
//!
//! 认证成功之后把 header 交给 `stream_load_job_from_headers`，再调用
//! `run_stream_load`。响应正文是 `LoadResponse::to_json()`。HTTP 状态码留在
//! 这一层：认证失败在读取请求体之前返回 401。
//!
//! 请求任务被取消时，导入任务仍留在 HTTP 运行时里。请求体读失败或空闲超时
//! 会让 `run_stream_load` 中止已经保留的事务。

use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{ConnectInfo, Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use ferrolap_common::LoadJob;
use ferrolap_common::LoadStatus as MetricStatus;
use ferrolap_load::{
    LoadHeaderInput, LoadResponse, LoadStatus, TimeoutLimits, run_stream_load,
    stream_load_job_from_headers,
};
use futures::Stream;
use tokio::time::Sleep;

use crate::AppState;
use crate::auth::authenticate_basic;

const FRAMING: &[&str] = &[
    "host",
    "authorization",
    "expect",
    "connection",
    "content-length",
    "transfer-encoding",
    "content-type",
    "user-agent",
    "accept",
    "accept-encoding",
    "content-encoding",
];

pub(crate) async fn stream_load(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<crate::serve::PeerAddr>,
    Path((database, table_name)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, (StatusCode, String)> {
    let Some(engine) = state.engine_handle() else {
        return Ok(json_response(LoadResponse::not_started(
            "",
            "server is not ready",
        )));
    };
    let user = authenticate_basic(&engine, &headers)
        .await
        .map_err(|error| (StatusCode::UNAUTHORIZED, error.message().to_owned()))?;
    let table = match engine.load_target(&database, &table_name).await {
        Ok(table) => table,
        Err(error) => {
            record(
                &state.ops(),
                &LoadResponse::not_started("", error.message()),
            );
            return Ok(json_response(LoadResponse::not_started(
                "",
                error.message(),
            )));
        }
    };
    let mut pairs = match load_headers(&headers) {
        Ok(pairs) => pairs,
        Err(message) => {
            record(&state.ops(), &LoadResponse::not_started("", &message));
            return Ok(json_response(LoadResponse::not_started("", message)));
        }
    };
    if !pairs
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("timeout"))
    {
        let secs = state.limits.default_timeout.as_secs().max(1);
        pairs.push(("timeout".to_owned(), secs.to_string()));
    }
    let mut job = match stream_load_job_from_headers(
        &pairs,
        LoadHeaderInput {
            db: table.db_id,
            table,
            user,
            client_addr: peer.0.to_string(),
            http_path: format!("/api/{database}/{table_name}/_stream_load"),
            max_bytes: state.limits.max_bytes,
            timeout_limits: TimeoutLimits {
                max_timeout: state.limits.max_timeout,
                txn_timeout: state.limits.txn_timeout,
            },
        },
    ) {
        Ok(job) => job,
        Err(error) => {
            record(
                &state.ops(),
                &LoadResponse::not_started("", error.message()),
            );
            return Ok(json_response(LoadResponse::not_started(
                "",
                error.message(),
            )));
        }
    };
    if job
        .options
        .warnings
        .iter()
        .any(|warning| warning.contains("clamped"))
    {
        state.ops().record_timeout_clamped();
    }
    if let Some(length) = content_length(&headers)
        && length > state.limits.max_bytes
    {
        let label = job.options.label.unwrap_or_default();
        let response = LoadResponse::not_started(
            label,
            format!(
                "request body exceeds the stream load byte limit ({})",
                state.limits.max_bytes
            ),
        );
        record(&state.ops(), &response);
        return Ok(json_response(response));
    }
    if let Some(hook) = state
        .before_commit
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
    {
        job.before_commit = Some(hook);
    }
    job.objects = Some(engine.object_store());
    let handle = match engine.open_load_handle(&job.table) {
        Ok(handle) => handle,
        Err(error) => {
            let label = job.options.label.unwrap_or_default();
            let response = LoadResponse::not_started(label, error.message());
            record(&state.ops(), &response);
            return Ok(json_response(response));
        }
    };
    let permit = match engine.try_acquire_load_slot() {
        Ok(permit) => permit,
        Err(error) => {
            let label = job.options.label.clone().unwrap_or_default();
            let response = LoadResponse::not_started(label, error.message());
            state
                .ops()
                .record_load_request(LoadJob::StreamLoad, MetricStatus::ResourceExhausted);
            return Ok(json_response(response));
        }
    };
    let ops = state.ops();
    let idle = job.options.timeout;
    let body = IdleTimeoutBody::new(body, idle);
    let task = tokio::spawn(async move {
        let _permit = permit;
        let response = run_stream_load(
            engine.txn_manager(),
            handle,
            engine.load_committer(),
            job,
            body,
        )
        .await;
        record(&ops, &response);
        response
    });
    let response = match task.await {
        Ok(response) => response,
        Err(_) => LoadResponse::not_started("", "stream load task failed"),
    };
    Ok(json_response(response))
}

fn record(ops: &ferrolap_common::OpsMetrics, response: &LoadResponse) {
    let status = match response.status {
        LoadStatus::Success => MetricStatus::Success,
        LoadStatus::Fail => MetricStatus::Fail,
        LoadStatus::LabelAlreadyExists => MetricStatus::LabelExists,
    };
    ops.record_load_request(LoadJob::StreamLoad, status);
}

fn json_response(response: LoadResponse) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        response.to_json(),
    )
        .into_response()
}

fn load_headers(headers: &HeaderMap) -> Result<Vec<(String, String)>, String> {
    let mut pairs = Vec::new();
    for (name, value) in headers.iter() {
        let name = name.as_str();
        if FRAMING.iter().any(|skip| name.eq_ignore_ascii_case(skip)) {
            continue;
        }
        let value = value
            .to_str()
            .map_err(|_| format!("header {name} is not valid text"))?;
        pairs.push((name.to_owned(), value.to_owned()));
    }
    Ok(pairs)
}

fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

struct IdleTimeoutBody {
    inner: Pin<Box<dyn Stream<Item = Result<Bytes, axum::Error>> + Send>>,
    idle: Duration,
    sleep: Pin<Box<Sleep>>,
}

impl IdleTimeoutBody {
    fn new(body: Body, idle: Duration) -> Self {
        Self {
            inner: Box::pin(body.into_data_stream()),
            idle,
            sleep: Box::pin(tokio::time::sleep(idle)),
        }
    }
}

impl Stream for IdleTimeoutBody {
    type Item = Result<Bytes, String>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(Err("request body timed out".to_owned())));
        }
        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                this.sleep.set(tokio::time::sleep(this.idle));
                let _ = this.sleep.as_mut().poll(cx);
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(error))) => {
                Poll::Ready(Some(Err(format!("read request body: {error}"))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use ferrolap_catalog::{AbortReason, BeginTxn, TxnKind, TxnState};
    use ferrolap_load::BeforeCommitHook;
    use ferrolap_session::Engine;

    #[tokio::test]
    async fn http_stream_load_uses_load_response() {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT, name VARCHAR(16))")
            .await
            .unwrap();
        let table = engine.load_target("d", "t").await.unwrap();
        let table_id = table.id;
        let db = table.db_id;
        let state =
            crate::AppState::assemble(false, engine.ops_metrics(), crate::HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let before_commit = Arc::clone(&state.before_commit);
        let http =
            crate::ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state)
                .unwrap();
        let addr = http.local_addr();

        let denied = exchange(
            addr,
            "PUT /api/d/t/_stream_load HTTP/1.1\r\nHost: localhost\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n",
        );
        assert!(denied.contains("401"), "{denied}");
        assert!(!denied.contains("100 Continue"), "{denied}");

        let success = authed(addr, "1\talice\n", "label: orders\r\n");
        let success_json = json_body(&success);
        assert_eq!(success_json["Status"], "Success", "{success}");
        assert_eq!(success_json["NumberLoadedRows"], 1, "{success}");
        assert_eq!(success_json["TwoPhaseCommit"], "false", "{success}");
        assert!(success_json.get("ExistingJobStatus").is_none(), "{success}");

        *before_commit.lock().unwrap() = Some(steal_label(Arc::clone(&engine), db, table_id));
        engine
            .txn_manager()
            .begin(BeginTxn {
                db,
                tables: vec![table_id],
                kind: TxnKind::StreamLoad,
                label: Some("taken".to_owned()),
                timeout: Duration::from_secs(60),
                ext: bytes::Bytes::from_static(b"{}"),
            })
            .await
            .unwrap();
        let begin = authed(addr, "9\tnope\n", "label: taken\r\n");
        let begin_json = json_body(&begin);
        assert_eq!(begin_json["Status"], "Label Already Exists", "{begin}");
        assert_eq!(begin_json["ExistingJobStatus"], "RUNNING", "{begin}");

        let submit = authed(addr, "1\n", "label: race\r\ncolumns: id\r\n");
        let submit_json = json_body(&submit);
        assert_eq!(submit_json["Status"], "Label Already Exists", "{submit}");
        assert!(submit_json.get("ExistingJobStatus").is_none(), "{submit}");
        let txn = engine
            .txn_manager()
            .get(ferrolap_common::TxnId(
                submit_json["TxnId"].as_u64().unwrap(),
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(txn.state, TxnState::Aborted);

        let compact = authed_method(
            addr,
            "POST",
            "/api/d/t/_compact",
            "Content-Length: 0\r\n\r\n",
        );
        let compact_json = json_body(&compact);
        assert_eq!(compact_json["Status"], "OK", "{compact}");
        assert!(compact_json["TxnId"].is_null(), "{compact}");
        assert_eq!(compact_json["Message"], "no compaction needed", "{compact}");
    }

    #[tokio::test]
    async fn dropped_body_aborts_the_reserved_label() {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT)")
            .await
            .unwrap();
        let table = engine.load_target("d", "t").await.unwrap();
        let state =
            crate::AppState::assemble(false, engine.ops_metrics(), crate::HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let http =
            crate::ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state)
                .unwrap();
        let token = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"root:");
        let mut stream = std::net::TcpStream::connect(http.local_addr()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        use std::io::Write;
        write!(
            stream,
            "PUT /api/d/t/_stream_load HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nlabel: hang\r\ntimeout: 2\r\nContent-Length: 64\r\n\r\n"
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(stream);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let info = engine
                .txn_manager()
                .by_label(table.db_id, "hang")
                .await
                .unwrap();
            if info
                .as_ref()
                .is_some_and(|info| info.state == TxnState::Aborted)
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "label still reserved: {info:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test]
    async fn http_loads_stop_at_max_concurrent_loads_and_release_the_slot() {
        let mut config = ferrolap_common::Config::default();
        config.server.max_concurrent_loads = 1;
        let engine = Arc::new(Engine::open_with_config(&config).unwrap());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT)")
            .await
            .unwrap();
        let state =
            crate::AppState::assemble(false, engine.ops_metrics(), crate::HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let http =
            crate::ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state)
                .unwrap();
        let addr = http.local_addr();
        let held = hold_load(addr, "held");
        wait_label(&engine, "held").await;
        let rejected = authed(addr, "1\n", "label: next\r\n");
        let rejected_json = json_body(&rejected);
        assert_eq!(rejected_json["Status"], "Fail", "{rejected}");
        assert!(
            rejected_json["Message"]
                .as_str()
                .unwrap()
                .contains("server.max_concurrent_loads is full"),
            "{rejected}"
        );
        assert!(
            engine
                .txn_manager()
                .by_label(db_of(&engine).await, "next")
                .await
                .unwrap()
                .is_none()
        );
        drop(held);
        wait_aborted(&engine, "held").await;
        let again = authed(addr, "1\n", "label: after\r\n");
        assert_eq!(json_body(&again)["Status"], "Success", "{again}");
    }

    #[tokio::test]
    async fn http_stream_load_json_line_round_trips() {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT, name VARCHAR(16))")
            .await
            .unwrap();
        let state =
            crate::AppState::assemble(false, engine.ops_metrics(), crate::HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let http =
            crate::ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state)
                .unwrap();
        let body = "{\"id\":1,\"name\":\"ada\"}\n";
        let response = authed(
            http.local_addr(),
            body,
            "format: json\r\nread_json_by_line: true\r\nlabel: json-line\r\n",
        );
        let json = json_body(&response);
        assert_eq!(json["Status"], "Success", "{response}");
        assert_eq!(json["NumberLoadedRows"], 1, "{response}");
        assert_eq!(json["NumberFilteredRows"], 0, "{response}");
        assert!(json.get("ErrorURL").is_none(), "{response}");
        use futures::StreamExt;
        let again = session.execute_sql("SELECT id, name FROM t").await.unwrap();
        let ferrolap_protocol::QueryOutput::Rows { mut stream, .. } = again else {
            panic!("expected rows");
        };
        let batch = stream.next().await.unwrap().unwrap();
        assert!(stream.next().await.is_none());
        let rendered = format!("{batch:?}");
        assert!(
            rendered.contains("ada") && rendered.contains('1'),
            "{rendered}"
        );
        assert_eq!(batch.num_rows(), 1, "{rendered}");
    }

    #[tokio::test]
    async fn http_error_log_download_checks_auth_and_survives_disconnect() {
        use std::io::{Read, Write};
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT, name VARCHAR(16))")
            .await
            .unwrap();
        let state =
            crate::AppState::assemble(false, engine.ops_metrics(), crate::HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let http =
            crate::ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state)
                .unwrap();
        let addr = http.local_addr();
        let loaded = authed(addr, "bad\n", "label: err\r\nmax_filter_ratio: 1\r\n");
        let json = json_body(&loaded);
        assert_eq!(json["Status"], "Success", "{loaded}");
        let url = json["ErrorURL"].as_str().expect(&loaded);
        assert!(url.starts_with("/api/_load_error_log?file="), "{url}");

        let denied = exchange(
            addr,
            &format!("GET {url} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
        );
        assert!(denied.contains("401"), "{denied}");
        let bad = authed_method(addr, "GET", "/api/_load_error_log?file=01", "\r\n");
        assert!(bad.contains("400"), "{bad}");
        let missing = authed_method(addr, "GET", "/api/_load_error_log?file=999999", "\r\n");
        assert!(missing.contains("404"), "{missing}");
        let other = authed_method(addr, "GET", "/api/_load_error_log?file=1&extra=1", "\r\n");
        assert!(other.contains("400"), "{other}");

        let ok = authed_method(addr, "GET", url, "\r\n");
        assert!(ok.contains("200"), "{ok}");
        assert!(
            ok.to_ascii_lowercase()
                .contains("x-content-type-options: nosniff")
        );
        assert!(ok.contains("text/plain; charset=utf-8"));
        assert!(ok.contains("attachment; filename=\"load_error_log_"));
        assert!(ok.contains("bad"), "{ok}");

        let token = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"root:");
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(
            stream,
            "GET {url} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut buf = [0u8; 80];
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0);
        drop(stream);
        let again = authed_method(addr, "GET", url, "\r\n");
        assert!(again.contains("200"), "{again}");
        assert!(again.contains("bad"), "{again}");
    }

    #[tokio::test]
    async fn missing_timeout_header_uses_configured_default() {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT)")
            .await
            .unwrap();
        let limits = crate::HttpLimits {
            default_timeout: Duration::from_secs(2),
            ..crate::HttpLimits::default()
        };
        let state = crate::AppState::assemble(false, engine.ops_metrics(), limits);
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let http =
            crate::ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state)
                .unwrap();
        let held = hold_load(http.local_addr(), "slow");
        let info = wait_label(&engine, "slow").await;
        let span = info.deadline_ms.saturating_sub(info.start_ms);
        assert!(
            (1_500..5_000).contains(&span),
            "configured default should be 2s, span was {span}ms"
        );
        drop(held);
    }

    fn hold_load(addr: std::net::SocketAddr, label: &str) -> std::net::TcpStream {
        use std::io::Write;
        let token = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"root:");
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        write!(
            stream,
            "PUT /api/d/t/_stream_load HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nlabel: {label}\r\nContent-Length: 64\r\n\r\n"
        )
        .unwrap();
        stream
    }

    async fn wait_label(engine: &Engine, label: &str) -> ferrolap_catalog::TxnInfo {
        let db = db_of(engine).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(info) = engine.txn_manager().by_label(db, label).await.unwrap() {
                return info;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "label {label} was not reserved"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_aborted(engine: &Engine, label: &str) {
        let db = db_of(engine).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let info = engine.txn_manager().by_label(db, label).await.unwrap();
            if info
                .as_ref()
                .is_some_and(|info| info.state == TxnState::Aborted)
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "label {label} still held: {info:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn db_of(engine: &Engine) -> ferrolap_common::DbId {
        engine.load_target("d", "t").await.unwrap().db_id
    }

    fn steal_label(
        engine: Arc<Engine>,
        db: ferrolap_common::DbId,
        table: ferrolap_common::TableId,
    ) -> BeforeCommitHook {
        Arc::new(move |handle| {
            let engine = Arc::clone(&engine);
            let table = table;
            Box::pin(async move {
                let label = handle.label().unwrap().to_owned();
                engine
                    .txn_manager()
                    .abort(
                        handle.clone(),
                        AbortReason {
                            message: "steal label".to_owned(),
                        },
                    )
                    .await?;
                engine
                    .txn_manager()
                    .begin(BeginTxn {
                        db,
                        tables: vec![table],
                        kind: TxnKind::StreamLoad,
                        label: Some(label),
                        timeout: Duration::from_secs(60),
                        ext: bytes::Bytes::from_static(b"{}"),
                    })
                    .await?;
                Ok(())
            })
        })
    }

    fn json_body(response: &str) -> serde_json::Value {
        let body = response.split("\r\n\r\n").nth(1).unwrap_or(response);
        serde_json::from_str(body).unwrap_or_else(|error| panic!("{error}: {response}"))
    }

    fn exchange(addr: std::net::SocketAddr, request: &str) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = stream.read(&mut tmp).unwrap();
            assert!(n > 0, "connection closed before a full response");
            buf.extend_from_slice(&tmp[..n]);
            let Some(header_end) = buf.windows(4).position(|window| window == b"\r\n\r\n") else {
                continue;
            };
            let headers = String::from_utf8_lossy(&buf[..header_end]);
            let length = headers.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                if name.eq_ignore_ascii_case("content-length") {
                    value.trim().parse::<usize>().ok()
                } else {
                    None
                }
            });
            let Some(length) = length else {
                continue;
            };
            if buf.len() >= header_end + 4 + length {
                return String::from_utf8_lossy(&buf).into_owned();
            }
        }
    }

    fn authed(addr: std::net::SocketAddr, payload: &str, extra: &str) -> String {
        authed_method(
            addr,
            "PUT",
            "/api/d/t/_stream_load",
            &format!("{extra}Content-Length: {}\r\n\r\n{payload}", payload.len()),
        )
    }

    fn authed_method(addr: std::net::SocketAddr, method: &str, path: &str, rest: &str) -> String {
        let token = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"root:");
        exchange(
            addr,
            &format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\n{rest}"
            ),
        )
    }
}
