//! S1-L5 end-to-end HTTP Stream Load tests for `columns` expressions and `where` filtering.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{EmbeddedSession, Engine};
use futures::StreamExt;

struct HttpHarness {
    engine: Arc<Engine>,
    addr: SocketAddr,
    _http: crate::ServingHttp,
}

impl HttpHarness {
    async fn start() -> Self {
        let engine = Arc::new(Engine::open());
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE d").await.unwrap();
        session.execute_sql("USE d").await.unwrap();
        session
            .execute_sql("CREATE TABLE dup (id BIGINT NOT NULL, total BIGINT, tag VARCHAR(32))")
            .await
            .unwrap();
        session
            .execute_sql("CREATE TABLE pk (id BIGINT NOT NULL, total BIGINT) PRIMARY KEY (id)")
            .await
            .unwrap();

        drop(session);
        let state =
            crate::AppState::assemble(false, engine.ops_metrics(), crate::HttpLimits::default());
        state.readiness.set_metastore_open();
        state.attach_engine(&engine);
        let http = crate::ServingHttp::serve(SocketAddr::from(([127, 0, 0, 1], 0)), state).unwrap();
        let addr = http.local_addr();
        Self {
            engine,
            addr,
            _http: http,
        }
    }

    fn put_stream_load(&self, table: &str, extra_headers: &str, body: &str) -> serde_json::Value {
        let token = base64::engine::general_purpose::STANDARD.encode("root:");
        let req = format!(
            "PUT /api/d/{table}/_stream_load HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let raw = exchange(self.addr, &req);
        assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
        let (_, json_text) = raw.split_once("\r\n\r\n").expect("http body");
        serde_json::from_str(json_text).unwrap_or_else(|e| panic!("invalid json ({e}): {raw}"))
    }

    fn get_text(&self, path: &str) -> String {
        let token = base64::engine::general_purpose::STANDARD.encode("root:");
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {token}\r\nConnection: close\r\n\r\n"
        );
        let raw = exchange(self.addr, &req);
        let (_, body) = raw.split_once("\r\n\r\n").expect("http body");
        body.to_owned()
    }
}

fn exchange(addr: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

fn parse_i64_column(debug: &str) -> Vec<i64> {
    debug
        .lines()
        .map(str::trim)
        .filter_map(|line| line.trim_end_matches(',').parse::<i64>().ok())
        .collect()
}

async fn query_i64_pairs(session: &EmbeddedSession<'_>, sql: &str) -> Vec<(i64, i64)> {
    let QueryOutput::Rows { mut stream, .. } = session.execute_sql(sql).await.unwrap() else {
        panic!("expected rows for {sql}");
    };
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let c0 = parse_i64_column(&format!("{:?}", batch.column(0)));
        let c1 = parse_i64_column(&format!("{:?}", batch.column(1)));
        assert_eq!(c0.len(), batch.num_rows());
        assert_eq!(c1.len(), batch.num_rows());
        for (a, b) in c0.into_iter().zip(c1) {
            out.push((a, b));
        }
    }
    out
}

#[tokio::test]
async fn s1l5_http_csv_columns_expr_end_to_end() {
    let h = HttpHarness::start().await;
    let resp = h.put_stream_load(
        "dup",
        "label: csv-expr-1\r\ncolumn_separator: ,\r\ncolumns: raw_a, raw_b, id = CAST(raw_a AS BIGINT), total = CAST(raw_b AS BIGINT) * 2\r\n",
        "1,5\n2,15\n",
    );
    assert_eq!(resp["Status"], "Success", "{resp}");
    assert_eq!(resp["NumberTotalRows"], 2);
    assert_eq!(resp["NumberLoadedRows"], 2);
    assert_eq!(resp["NumberFilteredRows"], 0);
    assert_eq!(resp["NumberUnselectedRows"], 0);

    let session = h.engine.open_embedded_session();
    session.execute_sql("USE d").await.unwrap();
    assert_eq!(
        query_i64_pairs(&session, "SELECT id, total FROM dup ORDER BY id").await,
        vec![(1, 10), (2, 30)]
    );
}

#[tokio::test]
async fn s1l5_http_json_expr_where_and_metrics_accounting() {
    let h = HttpHarness::start().await;
    let resp = h.put_stream_load(
        "dup",
        "label: json-where-1\r\nformat: json\r\nstrip_outer_array: true\r\nmax_filter_ratio: 0\r\ncolumns: raw_id, raw_v, id = CAST(raw_id AS BIGINT), total = CAST(raw_v AS BIGINT) * 2\r\nwhere: total > 10\r\n",
        r#"[{"raw_id": 1, "raw_v": 4}, {"raw_id": 2, "raw_v": null}, {"raw_id": 3, "raw_v": 6}, {"raw_id": 4, "raw_v": 8}]"#,
    );
    assert_eq!(resp["Status"], "Success", "{resp}");
    assert_eq!(resp["NumberTotalRows"], 4);
    assert_eq!(resp["NumberLoadedRows"], 2);
    assert_eq!(resp["NumberFilteredRows"], 0);
    assert_eq!(resp["NumberUnselectedRows"], 2);
    assert!(resp.get("ErrorURL").is_none(), "{resp}");

    // S1-L4 metrics: ferrolap_load_rows_total counts loaded rows (2), not unselected rows.
    let metrics = h.get_text("/metrics");
    assert!(
        metrics.contains("ferrolap_load_rows_total{job_kind=\"stream_load\"} 2"),
        "{metrics}"
    );
    assert!(
        metrics.contains("ferrolap_load_filtered_rows_total{job_kind=\"stream_load\"} 0"),
        "{metrics}"
    );

    let session = h.engine.open_embedded_session();
    session.execute_sql("USE d").await.unwrap();
    assert_eq!(
        query_i64_pairs(&session, "SELECT id, total FROM dup ORDER BY id").await,
        vec![(3, 12), (4, 16)]
    );
}

#[tokio::test]
async fn s1l5_http_subquery_and_aggregate_reject_before_reserving_label() {
    let h = HttpHarness::start().await;

    let subq = h.put_stream_load(
        "dup",
        "label: reusable-lbl\r\nwhere: id IN (SELECT 1)\r\n",
        "1\t10\ta\n",
    );
    assert_eq!(subq["Status"], "Fail", "{subq}");
    assert_eq!(subq["TxnId"], 0, "must fail before reserving label: {subq}");

    let agg = h.put_stream_load(
        "dup",
        "label: reusable-lbl\r\ncolumns: id, total = SUM(id)\r\n",
        "1\n",
    );
    assert_eq!(agg["Status"], "Fail", "{agg}");
    assert_eq!(agg["TxnId"], 0, "must fail before reserving label: {agg}");

    // Because neither rejected request reserved the label, reusing it now succeeds.
    let ok = h.put_stream_load(
        "dup",
        "label: reusable-lbl\r\ncolumns: id, total\r\n",
        "1\t42\n",
    );
    assert_eq!(ok["Status"], "Success", "{ok}");
    assert_eq!(ok["NumberLoadedRows"], 1);
}

#[tokio::test]
async fn s1l5_http_pk_row_table_with_columns_expr_and_where() {
    let h = HttpHarness::start().await;
    // Row 1 has id=1, total=6 (unselected by where total > 10), so row 2 with id=1, total=20
    // does NOT collide on PRIMARY KEY (id)!
    let ok = h.put_stream_load(
        "pk",
        "label: pk-where-1\r\ncolumn_separator: ,\r\ncolumns: raw_id, raw_v, id = CAST(raw_id AS BIGINT), total = CAST(raw_v AS BIGINT) * 2\r\nwhere: total > 10\r\n",
        "1,3\n1,10\n2,7\n",
    );
    assert_eq!(ok["Status"], "Success", "{ok}");
    assert_eq!(ok["NumberTotalRows"], 3);
    assert_eq!(ok["NumberLoadedRows"], 2);
    assert_eq!(ok["NumberUnselectedRows"], 1);
    assert_eq!(ok["NumberFilteredRows"], 0);

    // Duplicate PK among selected rows still fails the load.
    let dup = h.put_stream_load(
        "pk",
        "label: pk-where-dup\r\ncolumn_separator: ,\r\ncolumns: raw_id, raw_v, id = CAST(raw_id AS BIGINT), total = CAST(raw_v AS BIGINT) * 2\r\nwhere: total > 10\r\n",
        "1,12\n",
    );
    assert_eq!(dup["Status"], "Fail", "{dup}");

    let session = h.engine.open_embedded_session();
    session.execute_sql("USE d").await.unwrap();
    assert_eq!(
        query_i64_pairs(&session, "SELECT id, total FROM pk ORDER BY id").await,
        vec![(1, 20), (2, 14)]
    );
}

#[tokio::test]
async fn s1l5_preserves_s1l4_content_encoding_and_enclose_conflict_checks() {
    let h = HttpHarness::start().await;
    let enc = h.put_stream_load(
        "dup",
        "label: s1l4-enc\r\nContent-Encoding: gzip\r\nwhere: id > 0\r\n",
        "1\t10\ta\n",
    );
    assert_eq!(enc["Status"], "Fail", "{enc}");
    assert_eq!(enc["TxnId"], 0);
    assert!(
        enc["Message"]
            .as_str()
            .unwrap_or("")
            .contains("Content-Encoding"),
        "{enc}"
    );

    let enclose = h.put_stream_load(
        "dup",
        "label: s1l4-enclose\r\ncolumn_separator: ,\r\nenclose: ,\r\nwhere: id > 0\r\n",
        "1,10,a\n",
    );
    assert_eq!(enclose["Status"], "Fail", "{enclose}");
    assert_eq!(enclose["TxnId"], 0);
    assert!(
        enclose["Message"]
            .as_str()
            .unwrap_or("")
            .contains("enclose"),
        "{enclose}"
    );
}
