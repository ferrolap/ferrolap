//! `PUT /api/{db}/{table}/_stream_load`.
//!
//! Authentication, table lookup, admission, and `TxnManager::begin` all finish
//! before the body is read, so `Expect: 100-continue` can be refused without
//! consuming the payload. Every request that passes authentication is HTTP 200
//! with a JSON body. Authentication failure is HTTP 401.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use axum::routing::put;
use ferrolap_catalog::TxnManager;
use ferrolap_common::{Config, Error, ErrorKind, Result, parse_duration};
use ferrolap_load::{
    BeforeCommitHook, LoadResponse, LoadStatus, StreamLoadJob, TimeoutLimits, parse_load_headers,
    run_stream_load,
};
use ferrolap_session::Engine;
use ferrolap_storage_api::Committer;
use futures::StreamExt;

/// Router state for Stream Load.
#[derive(Clone)]
pub struct StreamLoadContext {
    engine: Arc<Engine>,
    max_bytes: u64,
    max_timeout: Duration,
    before_commit: Option<BeforeCommitHook>,
}

impl StreamLoadContext {
    /// Limits come from `http.stream_load_max_bytes` and `http.stream_load_max_timeout`.
    pub fn from_config(engine: Arc<Engine>, config: &Config) -> Result<Self> {
        Ok(Self {
            engine,
            max_bytes: config.http.stream_load_max_bytes()?,
            max_timeout: parse_duration(&config.http.stream_load_max_timeout)?,
            before_commit: None,
        })
    }

    /// Install a hook that runs after the writer finishes and before commit.
    pub fn with_before_commit(mut self, hook: BeforeCommitHook) -> Self {
        self.before_commit = Some(hook);
        self
    }

    /// Router that accepts only `PUT /api/{db}/{table}/_stream_load`.
    pub fn router(self) -> Router {
        Router::new()
            .route("/api/{db}/{table}/_stream_load", put(put_stream_load))
            .with_state(self)
    }
}

async fn put_stream_load(
    State(state): State<StreamLoadContext>,
    Path((db, table_name)): Path<(String, String)>,
    request: Request,
) -> Response {
    let started = Instant::now();
    let headers = request.headers();
    let (user, password) = match basic_credentials(headers) {
        Ok(credentials) => credentials,
        Err(error) => return unauthorized(error.message()),
    };
    let principal = match state.engine.authenticate_password(&user, &password) {
        Ok(principal) => principal,
        Err(error) => return unauthorized(error.message()),
    };
    let (database, table) = match state.engine.lookup_table(&db, &table_name).await {
        Ok(found) => found,
        Err(error) => {
            return fail_load("", error.message(), Vec::new(), started);
        }
    };
    let header_pairs = match load_headers(headers) {
        Ok(pairs) => pairs,
        Err(error) => return fail_load("", error.message(), Vec::new(), started),
    };
    let label = header_value(&header_pairs, "label").unwrap_or_default();
    let gateway = state.engine.load_gateway();
    let options = match parse_load_headers(
        &header_pairs,
        &table,
        TimeoutLimits {
            max_timeout: state.max_timeout,
            txn_timeout: gateway.txn_timeout,
        },
    ) {
        Ok(options) => options,
        Err(error) => return fail_load(&label, error.message(), Vec::new(), started),
    };
    if let Some(message) = content_length_limit(headers, state.max_bytes) {
        return fail_load(&label, &message, options.warnings, started);
    }
    let _permit = match state.engine.try_acquire_load() {
        Ok(permit) => permit,
        Err(error) => {
            return fail_load(&label, error.message(), options.warnings, started);
        }
    };
    let handle = match gateway.format.open(&table, gateway.objects.clone()) {
        Ok(handle) => handle,
        Err(error) => return fail_load(&label, error.message(), options.warnings, started),
    };
    let transactions: &dyn TxnManager = gateway.transactions.as_ref();
    let committer: &dyn Committer = gateway.committer.as_ref();
    let response = run_stream_load(
        transactions,
        handle,
        committer,
        StreamLoadJob {
            db: database.id,
            table,
            user: principal.user,
            client_addr: String::new(),
            http_path: format!("/api/{db}/{table_name}/_stream_load"),
            options,
            max_bytes: state.max_bytes,
            before_commit: state.before_commit.clone(),
        },
        request
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(std::io::Error::other)),
    )
    .await;
    json_response(StatusCode::OK, response.to_json())
}

fn load_headers(headers: &HeaderMap) -> Result<Vec<(String, String)>> {
    let mut pairs = Vec::new();
    for (name, value) in headers {
        let name = name.as_str();
        if is_standard_http_header(name) {
            continue;
        }
        let value = value
            .to_str()
            .map_err(|_| Error::invalid_argument(format!("header '{name}' is not valid UTF-8")))?;
        pairs.push((name.to_owned(), value.to_owned()));
    }
    Ok(pairs)
}

fn is_standard_http_header(name: &str) -> bool {
    matches!(
        name,
        "authorization"
            | "content-length"
            | "expect"
            | "host"
            | "user-agent"
            | "transfer-encoding"
            | "content-type"
            | "accept"
            | "connection"
            | "accept-encoding"
            | "accept-language"
            | "cache-control"
            | "content-encoding"
            | "cookie"
            | "date"
            | "range"
            | "te"
            | "trailer"
            | "upgrade"
            | "via"
            | "forwarded"
            | "x-forwarded-for"
            | "x-forwarded-host"
            | "x-forwarded-proto"
            | "x-real-ip"
            | "priority"
    )
}

fn header_value(headers: &[(String, String)], name: &str) -> Option<String> {
    headers
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn content_length_limit(headers: &HeaderMap, max_bytes: u64) -> Option<String> {
    let value = headers.get(header::CONTENT_LENGTH)?;
    let text = value.to_str().ok()?;
    let length: u64 = text.parse().ok()?;
    if length > max_bytes {
        Some(format!(
            "request body exceeds http.stream_load_max_bytes ({max_bytes})"
        ))
    } else {
        None
    }
}

fn basic_credentials(headers: &HeaderMap) -> Result<(String, String)> {
    let Some(value) = headers.get(header::AUTHORIZATION) else {
        return Err(access_denied());
    };
    let Ok(value) = value.to_str() else {
        return Err(access_denied());
    };
    let Some(encoded) = value
        .strip_prefix("Basic ")
        .or_else(|| value.strip_prefix("basic "))
    else {
        return Err(access_denied());
    };
    let Ok(decoded) =
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded.trim())
    else {
        return Err(access_denied());
    };
    let Ok(decoded) = String::from_utf8(decoded) else {
        return Err(access_denied());
    };
    let Some((user, password)) = decoded.split_once(':') else {
        return Err(access_denied());
    };
    Ok((user.to_owned(), password.to_owned()))
}

fn access_denied() -> Error {
    Error::new(
        ErrorKind::AccessDenied,
        "Access denied for user (using password: YES)",
    )
}

fn unauthorized(message: &str) -> Response {
    json_response(
        StatusCode::UNAUTHORIZED,
        serde_json::json!({ "Status": "Fail", "Message": message }).to_string(),
    )
}

fn fail_load(label: &str, message: &str, warnings: Vec<String>, started: Instant) -> Response {
    let mut text = message.to_owned();
    for warning in &warnings {
        text.push_str("; warning: ");
        text.push_str(warning);
    }
    let response = LoadResponse {
        txn_id: 0,
        label: label.to_owned(),
        status: LoadStatus::Fail,
        message: text,
        number_total_rows: 0,
        number_loaded_rows: 0,
        number_filtered_rows: 0,
        number_unselected_rows: 0,
        load_bytes: 0,
        load_time_ms: elapsed_ms(started),
        two_phase_commit: "false".to_owned(),
        existing_job_status: None,
        warnings,
        error_url: None,
    };
    json_response(StatusCode::OK, response.to_json())
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn json_response(status: StatusCode, body: String) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::from("{\"Status\":\"Fail\"}")))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use arrow::array::{Int64Array, StringArray};
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use bytes::Bytes;
    use ferrolap_catalog::{AbortReason, BeginTxn, TxnKind};
    use ferrolap_common::{Config, ErrorKind};
    use ferrolap_protocol::QueryOutput;
    use ferrolap_session::Engine;
    use futures::StreamExt;
    use http_body_util::BodyExt;
    use serde_json::Value;
    use tower::ServiceExt;

    use super::*;

    fn basic(user: &str, password: &str) -> String {
        let token = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            format!("{user}:{password}").as_bytes(),
        );
        format!("Basic {token}")
    }

    fn context(engine: Arc<Engine>) -> StreamLoadContext {
        StreamLoadContext::from_config(engine, &Config::default()).unwrap()
    }

    async fn call(router: Router, request: Request<Body>) -> (StatusCode, Value) {
        let response = router.oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        (status, value)
    }

    async fn create_table(engine: &Engine, sql: &str) {
        engine.execute_sql("CREATE DATABASE db").await.ok();
        engine.execute_sql(sql).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_load_is_visible_and_replays_the_label() {
        let engine = Arc::new(Engine::open());
        create_table(&engine, "CREATE TABLE db.t (id BIGINT, name VARCHAR(16))").await;
        let router = context(Arc::clone(&engine)).router();
        let (status, body) = call(
            router,
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("label", "orders")
                .header("expect", "100-continue")
                .body(Body::from("1\talice\n2\tbob\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["Status"], "Success");
        assert_eq!(body["Label"], "orders");
        assert_eq!(body["NumberLoadedRows"], 2);
        assert_eq!(body["NumberFilteredRows"], 0);
        assert_eq!(body["NumberUnselectedRows"], 0);
        assert_eq!(body["TwoPhaseCommit"], "false");
        assert!(body.get("ExistingJobStatus").is_none(), "{body}");
        assert!(body["TxnId"].as_u64().unwrap() > 0);

        let QueryOutput::Rows { mut stream, .. } = engine
            .execute_sql("SELECT id, name FROM db.t ORDER BY id")
            .await
            .unwrap()
        else {
            panic!("expected rows");
        };
        let batch = stream.next().await.unwrap().unwrap();
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2]);
        assert_eq!(names.value(0), "alice");
        assert_eq!(names.value(1), "bob");

        let polled = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&polled);
        let router = context(Arc::clone(&engine)).router();
        let (status, again) = call(
            router,
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("label", "orders")
                .header("expect", "100-continue")
                .body(Body::from_stream(futures::stream::once(async move {
                    flag.store(true, Ordering::SeqCst);
                    Ok::<_, std::io::Error>(Bytes::from("9\tnope\n"))
                })))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(again["Status"], "Label Already Exists");
        assert_eq!(again["ExistingJobStatus"], "FINISHED");
        assert_eq!(again["TwoPhaseCommit"], "false");
        assert!(
            !polled.load(Ordering::SeqCst),
            "body was read after begin rejected the label"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn quoted_field_can_span_chunks() {
        let engine = Arc::new(Engine::open());
        create_table(&engine, "CREATE TABLE db.t (id BIGINT, note VARCHAR(32))").await;
        let chunks = vec![
            Ok::<_, std::io::Error>(Bytes::from("7\t\"hel")),
            Ok(Bytes::from("lo\nworld\"\n")),
        ];
        let (status, body) = call(
            context(engine).router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("enclose", "\"")
                .body(Body::from_stream(futures::stream::iter(chunks)))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["Status"], "Success", "{body}");
        assert_eq!(body["NumberLoadedRows"], 1, "{body}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commit_time_label_taken_omits_existing_job_status() {
        let engine = Arc::new(Engine::open());
        create_table(&engine, "CREATE TABLE db.t (id BIGINT)").await;
        let (database, table) = engine.lookup_table("db", "t").await.unwrap();
        let transactions = engine.load_gateway().transactions.clone();
        let table_id = table.id;
        let db = database.id;
        let hook: BeforeCommitHook = Arc::new(move |handle| {
            let transactions = transactions.clone();
            Box::pin(async move {
                let label = handle.label().unwrap().to_owned();
                transactions
                    .abort(
                        handle.clone(),
                        AbortReason {
                            message: "steal label".to_owned(),
                        },
                    )
                    .await?;
                transactions
                    .begin(BeginTxn {
                        db,
                        tables: vec![table_id],
                        kind: TxnKind::StreamLoad,
                        label: Some(label),
                        timeout: Duration::from_secs(60),
                        ext: Bytes::from_static(b"{}"),
                    })
                    .await?;
                Ok(())
            })
        });
        let (status, body) = call(
            context(Arc::clone(&engine))
                .with_before_commit(hook)
                .router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("label", "race")
                .body(Body::from("1\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["Status"], "Label Already Exists", "{body}");
        assert!(body.get("ExistingJobStatus").is_none(), "{body}");
        assert_eq!(body["TwoPhaseCommit"], "false");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rejected_headers_auth_and_admission() {
        let config = Config::load_str(
            "[server]\nmax_concurrent_loads = 1\n[http]\nstream_load_max_timeout = \"30s\"\n",
        )
        .unwrap();
        let engine = Arc::new(Engine::open_with_config(&config).unwrap());
        let limited = StreamLoadContext::from_config(Arc::clone(&engine), &config).unwrap();
        create_table(&engine, "CREATE TABLE db.t (id BIGINT)").await;
        engine
            .execute_sql("CREATE TABLE db.pk (id BIGINT NOT NULL) PRIMARY KEY(id)")
            .await
            .unwrap();

        let (status, _) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .body(Body::from("1\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, _) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", "nope"))
                .body(Body::from("1\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

        let (status, body) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("two_phase_commit", "true")
                .body(Body::from("1\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["Status"], "Fail");
        assert_eq!(body["TwoPhaseCommit"], "false");
        assert!(
            body["Message"]
                .as_str()
                .unwrap()
                .contains("two_phase_commit")
        );

        let (status, body) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("timeout", "7200")
                .body(Body::from("4\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(body["Status"], "Success", "{body}");
        assert_eq!(status, StatusCode::OK);
        let warnings = body["Warnings"].as_array().unwrap();
        assert!(
            warnings.iter().any(|warning| {
                warning
                    .as_str()
                    .unwrap()
                    .contains("exceeds stream_load_max_timeout 30s")
            }),
            "{body}"
        );
        assert!(body["Message"].as_str().unwrap().contains("warning:"));

        let (status, body) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .header("delete", "true")
                .body(Body::from("1\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["Status"], "Fail");
        assert_eq!(body["TwoPhaseCommit"], "false");
        assert!(body["Message"].as_str().unwrap().contains("delete"));

        let (status, body) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/pk/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .body(Body::from("1\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["Status"], "Fail", "{body}");
        assert_eq!(
            engine.lookup_table("db", "pk").await.unwrap().1.keys_type,
            ferrolap_catalog::KeysType::PrimaryKeys
        );
        let err = ferrolap_load::ensure_stream_load_allowed(
            &engine.lookup_table("db", "pk").await.unwrap().1,
        )
        .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
        assert!(
            body["Message"].as_str().unwrap().contains("phase 0"),
            "{body}"
        );

        let _permit = engine.try_acquire_load().unwrap();
        let (status, body) = call(
            limited.clone().router(),
            Request::builder()
                .method("PUT")
                .uri("/api/db/t/_stream_load")
                .header(header::AUTHORIZATION, basic("root", ""))
                .body(Body::from("5\n"))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["Status"], "Fail");
        assert!(
            body["Message"]
                .as_str()
                .unwrap()
                .contains("max_concurrent_loads"),
            "{body}"
        );
    }
}
