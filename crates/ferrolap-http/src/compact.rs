//! `POST /api/{db}/{table}/_compact`。
//!
//! 鉴权与 Stream Load 相同。调用 [`ferrolap_session::Engine::start_data_compaction`]，
//! 立即返回 JSON，不等待合并结束，也不读取 `storage.compaction.enabled`。

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use ferrolap_session::DataCompactionStart;
use serde::Serialize;

use crate::AppState;
use crate::auth::authenticate_basic;

#[derive(Serialize)]
pub(crate) struct CompactBody {
    #[serde(rename = "Status")]
    status: &'static str,
    #[serde(rename = "TxnId")]
    txn_id: Option<u64>,
    #[serde(rename = "Message")]
    message: String,
}

pub(crate) async fn compact(
    State(state): State<AppState>,
    Path((database, table)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<CompactBody>, (StatusCode, String)> {
    let Some(engine) = state.engine_handle() else {
        return Ok(Json(fail("server is not ready")));
    };
    authenticate_basic(&engine, &headers)
        .await
        .map_err(|error| (StatusCode::UNAUTHORIZED, error.message().to_owned()))?;
    let table = match engine.load_target(&database, &table).await {
        Ok(table) => table,
        Err(error) => return Ok(Json(fail(error.message()))),
    };
    let body = match engine.start_data_compaction(&table).await {
        Ok(DataCompactionStart::NotNeeded) => CompactBody {
            status: "OK",
            txn_id: None,
            message: "no compaction needed".to_owned(),
        },
        Ok(DataCompactionStart::AlreadyRunning { txn_id }) => CompactBody {
            status: "Success",
            txn_id: Some(txn_id.0),
            message: "compaction already running".to_owned(),
        },
        Ok(DataCompactionStart::Started { txn_id }) => CompactBody {
            status: "Success",
            txn_id: Some(txn_id.0),
            message: "compaction started".to_owned(),
        },
        Err(error) => fail(error.message()),
    };
    Ok(Json(body))
}

fn fail(message: impl Into<String>) -> CompactBody {
    CompactBody {
        status: "Fail",
        txn_id: None,
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use ferrolap_common::OpsMetrics;
    use ferrolap_session::Engine;
    use serde_json::Value;

    use super::fail;
    use crate::{AppState, HttpLimits, ServingHttp};

    #[test]
    fn not_ready_is_fail_without_a_txn() {
        let body = fail("server is not ready");
        let json = serde_json::to_value(&body).unwrap();
        assert_eq!(json["Status"], "Fail");
        assert!(json["TxnId"].is_null());
        assert_eq!(json["Message"], "server is not ready");
    }

    #[tokio::test]
    async fn http_compact_maps_not_needed_started_and_fail() {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT)")
            .await
            .unwrap();
        session
            .execute_sql("CREATE TABLE pk (id INT NOT NULL) PRIMARY KEY (id)")
            .await
            .unwrap();
        let ops = engine.ops_metrics();
        let http = serve(&engine);
        let addr = http.local_addr();

        let denied = exchange(
            addr,
            "POST /api/d/t/_compact HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
        );
        assert!(denied.starts_with("HTTP/1.1 401"), "{denied}");
        assert_eq!(count(&ops, "fail"), 0);

        let missing = post(addr, "/api/d/missing/_compact");
        assert_eq!(missing["Status"], "Fail", "{missing}");
        assert!(missing["TxnId"].is_null(), "{missing}");
        assert!(
            missing["Message"].as_str().unwrap().contains("not found"),
            "{missing}"
        );
        assert_eq!(count(&ops, "fail"), 0, "解析失败发生在启动接口之前");

        let idle = post(addr, "/api/d/t/_compact");
        assert_eq!(idle["Status"], "OK", "{idle}");
        assert!(idle["TxnId"].is_null(), "{idle}");
        assert_eq!(idle["Message"], "no compaction needed", "{idle}");
        let again = post(addr, "/api/d/t/_compact");
        assert_eq!(again["Status"], "OK", "{again}");
        assert!(again["TxnId"].is_null(), "{again}");
        assert_eq!(count(&ops, "success"), 2, "{}", ops.render());
        assert_eq!(count(&ops, "started"), 0);
        assert_eq!(count(&ops, "already_running"), 0);
        assert_eq!(count(&ops, "fail"), 0);
        assert_eq!(in_flight(&ops), 0);

        for id in 1..=4 {
            session
                .execute_sql(&format!("INSERT INTO t VALUES ({id})"))
                .await
                .unwrap();
        }
        let started = post(addr, "/api/d/t/_compact");
        assert_eq!(started["Status"], "Success", "{started}");
        assert_eq!(started["Message"], "compaction started", "{started}");
        let txn = started["TxnId"].as_u64().expect("started txn");
        assert!(txn > 0, "{started}");
        assert_eq!(count(&ops, "started"), 1, "{}", ops.render());
        wait_settled(&ops, 3).await;
        assert_eq!(in_flight(&ops), 0, "{}", ops.render());

        // S1-D1：行存 PRIMARY KEY 表已接入 Compaction；空表无可合并文件时返回 OK。
        let row_idle = post(addr, "/api/d/pk/_compact");
        assert_eq!(row_idle["Status"], "OK", "{row_idle}");
        assert!(row_idle["TxnId"].is_null(), "{row_idle}");
        assert_eq!(row_idle["Message"], "no compaction needed", "{row_idle}");
        assert_eq!(count(&ops, "fail"), 0, "{}", ops.render());
        assert_eq!(in_flight(&ops), 0);
    }

    #[tokio::test]
    async fn http_compact_reports_the_in_flight_txn_when_already_running() {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE t (id BIGINT)")
            .await
            .unwrap();
        let ops = engine.ops_metrics();
        let http = serve(&engine);
        let addr = http.local_addr();
        let mut next = 1i64;
        let mut saw = None;
        for _ in 0..12 {
            wait_idle(&ops).await;
            for id in next..next + 4 {
                session
                    .execute_sql(&format!("INSERT INTO t VALUES ({id})"))
                    .await
                    .unwrap();
            }
            next += 4;
            let left = addr;
            let right = addr;
            let first = std::thread::spawn(move || post(left, "/api/d/t/_compact"));
            let second = std::thread::spawn(move || post(right, "/api/d/t/_compact"));
            let pair = [first.join().unwrap(), second.join().unwrap()];
            let started = pair
                .iter()
                .find(|body| body["Message"] == "compaction started");
            let running = pair
                .iter()
                .find(|body| body["Message"] == "compaction already running");
            if let (Some(started), Some(running)) = (started, running) {
                assert_eq!(started["Status"], "Success", "{pair:?}");
                assert_eq!(running["Status"], "Success", "{pair:?}");
                let txn = started["TxnId"].as_u64().expect("started txn");
                // 后台任务多轮归并时会先登记下一轮事务再提交本轮；AlreadyRunning
                // 返回的是该表当前进行中的维护事务编号，可能是 Started 之后的
                // 接替事务，因此只要求它不早于 Started 返回的编号。
                let running_txn = running["TxnId"].as_u64().expect("already running txn");
                assert!(running_txn >= txn, "{pair:?}");
                saw = Some(txn);
                break;
            }
        }
        let txn = saw.expect("并发触发没有观察到 AlreadyRunning");
        assert!(txn > 0);
        assert!(count(&ops, "already_running") >= 1, "{}", ops.render());
        assert!(count(&ops, "started") >= 1, "{}", ops.render());
        wait_settled(&ops, 1).await;
        assert_eq!(in_flight(&ops), 0, "{}", ops.render());
    }

    fn serve(engine: &Arc<Engine>) -> ServingHttp {
        let state = AppState::assemble(false, engine.ops_metrics(), HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(engine);
        ServingHttp::serve(std::net::SocketAddr::from(([127, 0, 0, 1], 0)), state).unwrap()
    }

    fn post(addr: std::net::SocketAddr, path: &str) -> Value {
        let token = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b"root:");
        let response = exchange(
            addr,
            &format!(
                "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nContent-Length: 0\r\n\r\n"
            ),
        );
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        json_body(&response)
    }

    fn json_body(response: &str) -> Value {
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

    fn count(ops: &OpsMetrics, status: &str) -> u64 {
        sample(
            ops,
            &format!("ferrolap_compaction_requests_total{{kind=\"data\",status=\"{status}\"}}"),
        )
    }

    fn in_flight(ops: &OpsMetrics) -> u64 {
        sample(ops, "ferrolap_compaction_in_flight{kind=\"data\"}")
    }

    fn sample(ops: &OpsMetrics, name: &str) -> u64 {
        let text = ops.render();
        let line = text
            .lines()
            .find(|line| line.starts_with(name) && line[name.len()..].starts_with(' '))
            .unwrap_or_else(|| panic!("{name} missing\n{text}"));
        line[name.len()..].trim().parse().unwrap()
    }

    async fn wait_settled(ops: &OpsMetrics, success_at_least: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if count(ops, "success") >= success_at_least && in_flight(ops) == 0 {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "compaction metrics did not settle\n{}",
                ops.render()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn wait_idle(ops: &OpsMetrics) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if in_flight(ops) == 0 {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "compaction stayed in flight\n{}",
                ops.render()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
