//! `PUT /api/{db}/{table}/_stream_load`。
//!
//! HTTP 层解析 header、做 Basic 认证，并调用 `ferrolap-load` 里已有的
//! `execute_stream_load`。不在这里实现解码或提交。
//!
//! #111：begin 的 `AlreadyExists(Label)` 用 `existing_state` 填
//! `ExistingJobStatus`。提交期 `LabelTaken` 没有状态，响应省略该字段，
//! 不填 `"UNKNOWN"`，也不重读。两种路径的 `Status` 都是 `Label Already Exists`。

use std::time::Duration;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use ferrolap_common::{LoadJob, LoadStatus, TxnState};
use ferrolap_load::prepare_two_phase;

use crate::stream_load_api::StreamLoadFinish;
use serde::Serialize;
use uuid::Uuid;

use crate::AppState;
use crate::auth::authenticate_basic;

#[derive(Serialize)]
pub(crate) struct LoadBody {
    #[serde(rename = "TxnId", skip_serializing_if = "Option::is_none")]
    txn_id: Option<u64>,
    #[serde(rename = "Label")]
    label: String,
    #[serde(rename = "Status")]
    status: String,
    #[serde(rename = "Message")]
    message: String,
    #[serde(rename = "NumberTotalRows")]
    number_total_rows: u64,
    #[serde(rename = "NumberLoadedRows")]
    number_loaded_rows: u64,
    #[serde(rename = "NumberFilteredRows")]
    number_filtered_rows: u64,
    #[serde(rename = "LoadBytes")]
    load_bytes: u64,
    #[serde(rename = "LoadTimeMs")]
    load_time_ms: u64,
    #[serde(rename = "ExistingJobStatus", skip_serializing_if = "Option::is_none")]
    existing_job_status: Option<String>,
    #[serde(rename = "Warnings", skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    #[serde(rename = "TwoPhaseCommit")]
    two_phase_commit: &'static str,
}

struct Prepared {
    label: String,
    warnings: Vec<String>,
    two_phase: bool,
}

pub(crate) async fn stream_load(
    State(state): State<AppState>,
    Path((database, table_name)): Path<(String, String)>,
    headers: HeaderMap,
    _body: Body,
) -> Result<Json<LoadBody>, (StatusCode, String)> {
    let Some(engine) = state.engine_handle() else {
        return Ok(Json(fail_body(
            String::new(),
            "server is not ready",
            Vec::new(),
        )));
    };
    authenticate_basic(&engine, &headers)
        .await
        .map_err(|error| (StatusCode::UNAUTHORIZED, error.message().to_owned()))?;
    let prepared = match prepare_headers(&headers, &state.limits) {
        Ok(prepared) => prepared,
        Err(message) => {
            state
                .ops()
                .record_load_request(LoadJob::StreamLoad, LoadStatus::Fail);
            return Ok(Json(fail_body(String::new(), &message, Vec::new())));
        }
    };
    if prepared
        .warnings
        .iter()
        .any(|warning| warning.contains("clamped"))
    {
        state.ops().record_timeout_clamped();
    }
    if let Some(length) = content_length(&headers)
        && length > state.limits.max_bytes
    {
        state
            .ops()
            .record_load_request(LoadJob::StreamLoad, LoadStatus::Fail);
        return Ok(Json(fail_body(
            prepared.label,
            "request body exceeds stream_load_max_bytes",
            prepared.warnings,
        )));
    }
    if prepared.two_phase {
        let error = prepare_two_phase().expect_err("phase 0 two phase is unsupported");
        state
            .ops()
            .record_load_request(LoadJob::StreamLoad, LoadStatus::Fail);
        return Ok(Json(fail_body(
            prepared.label,
            error.message(),
            prepared.warnings,
        )));
    }
    let table = match engine.load_target(&database, &table_name).await {
        Ok(table) => table,
        Err(error) => {
            state
                .ops()
                .record_load_request(LoadJob::StreamLoad, LoadStatus::Fail);
            return Ok(Json(fail_body(
                prepared.label,
                error.message(),
                prepared.warnings,
            )));
        }
    };
    state.ops().load_started(LoadJob::StreamLoad);
    let finish = state.loads.finish(&table);
    state.ops().load_finished(LoadJob::StreamLoad);
    let (body, metric) = map_finish(&prepared.label, prepared.warnings, finish);
    state.ops().record_load_request(LoadJob::StreamLoad, metric);
    Ok(Json(body))
}

fn map_finish(
    label: &str,
    warnings: Vec<String>,
    finish: StreamLoadFinish,
) -> (LoadBody, LoadStatus) {
    match finish {
        StreamLoadFinish::Success => (
            body(label, "Success", "OK", None, None, warnings),
            LoadStatus::Success,
        ),
        StreamLoadFinish::Failed(error) => {
            let status = LoadStatus::from_error_kind(error.kind());
            (fail_body(label, error.message(), warnings), status)
        }
        StreamLoadFinish::LabelBegin {
            existing_txn,
            existing_state,
            message,
        } => (
            body(
                label,
                "Label Already Exists",
                &message,
                Some(existing_txn.0),
                Some(existing_job_status(existing_state).to_owned()),
                warnings,
            ),
            LoadStatus::LabelExists,
        ),
        StreamLoadFinish::LabelSubmit { message } => (
            body(
                label,
                "Label Already Exists",
                &message,
                None,
                None,
                warnings,
            ),
            LoadStatus::LabelExists,
        ),
    }
}

fn existing_job_status(state: TxnState) -> &'static str {
    match state {
        TxnState::Prepare => "RUNNING",
        TxnState::Visible => "FINISHED",
        TxnState::Prepared => "PREPARED",
        TxnState::Aborted => "ABORTED",
    }
}

fn body(
    label: impl Into<String>,
    status: &str,
    message: &str,
    txn_id: Option<u64>,
    existing_job_status: Option<String>,
    warnings: Vec<String>,
) -> LoadBody {
    LoadBody {
        txn_id,
        label: label.into(),
        status: status.to_owned(),
        message: with_warnings(message, &warnings),
        number_total_rows: 0,
        number_loaded_rows: 0,
        number_filtered_rows: 0,
        load_bytes: 0,
        load_time_ms: 0,
        existing_job_status,
        warnings,
        two_phase_commit: "false",
    }
}

fn fail_body(label: impl Into<String>, message: &str, warnings: Vec<String>) -> LoadBody {
    LoadBody {
        txn_id: None,
        label: label.into(),
        status: "Fail".to_owned(),
        message: with_warnings(message, &warnings),
        number_total_rows: 0,
        number_loaded_rows: 0,
        number_filtered_rows: 0,
        load_bytes: 0,
        load_time_ms: 0,
        existing_job_status: None,
        warnings,
        two_phase_commit: "false",
    }
}

fn with_warnings(message: &str, warnings: &[String]) -> String {
    if warnings.is_empty() {
        return message.to_owned();
    }
    format!("{message}; warning: {}", warnings.join("; "))
}

fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(axum::http::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn prepare_headers(headers: &HeaderMap, limits: &crate::HttpLimits) -> Result<Prepared, String> {
    let mut warnings = Vec::new();
    let mut label = None;
    let mut two_phase = false;
    for (name, value) in headers.iter() {
        let name = name.as_str();
        if IGNORED.contains(&name) {
            continue;
        }
        let text = value
            .to_str()
            .map_err(|_| format!("invalid header {name}"))?;
        match name {
            "label" => label = Some(text.to_owned()),
            "two_phase_commit" => {
                two_phase = parse_bool(text).map_err(|_| "invalid two_phase_commit".to_owned())?;
            }
            "where" | "columns" if name == "where" || text.contains('=') => {
                return Err(format!("{name} is not implemented in phase 0"));
            }
            "format" => {
                let format = text.to_ascii_lowercase();
                if format != "csv" && format != "json" {
                    return Err(format!("format {text} is unsupported"));
                }
            }
            "merge_type" | "partial_columns" | "delete" | "partitions" | "sequence_col"
            | "hidden_columns" => {
                return Err(format!("header {name} is unsupported"));
            }
            "timeout" => {
                let seconds: u64 = text
                    .parse()
                    .map_err(|_| "timeout must be a positive number of seconds".to_owned())?;
                if seconds == 0 {
                    return Err("timeout must be a positive number of seconds".to_owned());
                }
                let requested = Duration::from_secs(seconds);
                if requested > limits.max_timeout {
                    let max = limits.max_timeout.as_secs();
                    warnings.push(format!(
                        "timeout {seconds}s exceeds stream_load_max_timeout {max}s, clamped to {max}s"
                    ));
                }
            }
            "strict_mode" | "strip_outer_array" | "read_json_by_line" => {
                parse_bool(text).map_err(|_| format!("invalid {name}"))?;
            }
            _ if KNOWN.contains(&name) => {}
            _ => warnings.push(format!("ignored unknown header {name}")),
        }
    }
    if two_phase {
        // 占位，真正的错误在调用 prepare_two_phase 时返回。
    }
    let label = match label {
        Some(label) if label.is_empty() => {
            return Err("transaction label must not be empty".to_owned());
        }
        Some(label) => label,
        None => format!("ferrolap_{}", Uuid::now_v7()),
    };
    Ok(Prepared {
        label,
        warnings,
        two_phase,
    })
}

fn parse_bool(text: &str) -> Result<bool, ()> {
    match text.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        _ => Err(()),
    }
}

const IGNORED: &[&str] = &[
    "authorization",
    "content-length",
    "content-type",
    "host",
    "user-agent",
    "accept",
    "accept-encoding",
    "connection",
    "expect",
    "transfer-encoding",
];

const KNOWN: &[&str] = &[
    "column_separator",
    "row_delimiter",
    "line_delimiter",
    "skip_header",
    "skip_lines",
    "enclose",
    "escape",
    "max_filter_ratio",
    "columns",
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_load_api::StreamLoadFinish;
    use ferrolap_common::{DbId, Error, ErrorKind, TxnId};

    #[test]
    fn submit_label_taken_omits_existing_job_status() {
        let value = serde_json::to_value(
            map_finish(
                "L",
                Vec::new(),
                StreamLoadFinish::LabelSubmit {
                    message: "label 'L' already used".to_owned(),
                },
            )
            .0,
        )
        .unwrap();
        assert_eq!(value["Status"], "Label Already Exists");
        assert!(value.get("ExistingJobStatus").is_none(), "{value}");
        assert!(!value.to_string().contains("UNKNOWN"), "{value}");
        let begin = Error::label_already_exists(DbId(1), "L", TxnId(4), TxnState::Prepare);
        assert!(!matches!(
            begin.kind(),
            ErrorKind::AlreadyExists(ferrolap_common::AlreadyExistsTarget::UniqueKey)
        ));
        assert_eq!(existing_job_status(TxnState::Prepare), "RUNNING");
        assert_eq!(existing_job_status(TxnState::Visible), "FINISHED");
        assert_eq!(existing_job_status(TxnState::Prepared), "PREPARED");
    }

    #[tokio::test]
    async fn http_entry_maps_labels_and_records_metrics() {
        use std::sync::{Arc, Mutex};

        use crate::stream_load_api::StreamLoadApi;
        use ferrolap_catalog::TableMeta;
        use ferrolap_common::{DbId, TxnId};
        use ferrolap_session::Engine;

        struct Scripted(Mutex<StreamLoadFinish>);
        impl StreamLoadApi for Scripted {
            fn finish(&self, _table: &TableMeta) -> StreamLoadFinish {
                self.0.lock().unwrap().clone()
            }
        }

        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id INT)")
            .await
            .unwrap();
        let ops = engine.ops_metrics();
        let scripted = Arc::new(Scripted(Mutex::new(StreamLoadFinish::LabelSubmit {
            message: "label 'L' already used".to_owned(),
        })));
        let state = crate::AppState::assemble(
            false,
            Arc::clone(&ops),
            crate::HttpLimits::default(),
            Some(scripted.clone()),
            Some(Arc::new(crate::compact::CompactGate::holding(Arc::clone(
                &ops,
            )))),
        );
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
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

        let submit = authed(addr, "PUT", "/api/d/t/_stream_load", "label: L\r\n");
        assert!(submit.contains("200"), "{submit}");
        assert!(
            submit.contains("\"Status\":\"Label Already Exists\""),
            "{submit}"
        );
        assert!(!submit.contains("ExistingJobStatus"), "{submit}");
        assert!(!submit.contains("UNKNOWN"), "{submit}");

        *scripted.0.lock().unwrap() = StreamLoadFinish::LabelBegin {
            existing_txn: TxnId(7),
            existing_state: ferrolap_common::TxnState::Prepare,
            message: Error::label_already_exists(
                DbId(1),
                "L",
                TxnId(7),
                ferrolap_common::TxnState::Prepare,
            )
            .message()
            .to_owned(),
        };
        let begin = authed(addr, "PUT", "/api/d/t/_stream_load", "label: L\r\n");
        assert!(
            begin.contains("\"ExistingJobStatus\":\"RUNNING\""),
            "{begin}"
        );
        assert!(begin.contains("\"TxnId\":7"), "{begin}");

        let compact = authed(addr, "POST", "/api/d/t/_compact", "");
        assert!(compact.contains("\"Status\":\"Success\""), "{compact}");
        let again = authed(addr, "POST", "/api/d/t/_compact", "");
        assert!(again.contains("already running"), "{again}");
        let text = crate::render_metrics(&engine);
        assert!(
            text.contains(
                "ferrolap_load_requests_total{job_kind=\"stream_load\",status=\"label_exists\"} 2"
            ),
            "{text}"
        );
        assert!(
            text.contains("ferrolap_compaction_requests_total{kind=\"data\",status=\"started\"} 1"),
            "{text}"
        );
        assert!(
            text.contains(
                "ferrolap_compaction_requests_total{kind=\"data\",status=\"already_running\"} 1"
            ),
            "{text}"
        );
    }

    fn exchange(addr: std::net::SocketAddr, request: &str) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut body = String::new();
        let _ = stream.read_to_string(&mut body);
        body
    }

    fn authed(addr: std::net::SocketAddr, method: &str, path: &str, extra: &str) -> String {
        let token = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"root:");
        exchange(
            addr,
            &format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\n{extra}Connection: close\r\n\r\n"
            ),
        )
    }
}
