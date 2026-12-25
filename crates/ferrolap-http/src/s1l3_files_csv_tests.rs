//! S1-L3：`FILES()` CSV 方言与 Stream Load 相同方言逐行一致；
//! `enclose` 与 `column_separator` 相同时，`FILES()` 与 Stream Load 都拒绝。

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use ferrolap_common::Config;
use ferrolap_load::{
    LoadHeaderInput, LoadResponse, LoadStatus, TimeoutLimits, run_stream_load,
    stream_load_job_from_headers,
};
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{EmbeddedSession, Engine};
use futures::StreamExt;

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ferrolap-s1l3-http-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn load(engine: &Engine, table: &str, headers: &[(&str, &str)], body: &str) -> LoadResponse {
    let meta = engine.load_target("d", table).await.unwrap();
    let db = meta.db_id;
    let job = stream_load_job_from_headers(
        headers,
        LoadHeaderInput {
            db,
            table: meta,
            user: "root".to_owned(),
            client_addr: String::new(),
            http_path: format!("/api/d/{table}/_stream_load"),
            max_bytes: ferrolap_load::DEFAULT_STREAM_LOAD_MAX_BYTES,
            timeout_limits: TimeoutLimits {
                max_timeout: std::time::Duration::from_secs(600),
                txn_timeout: std::time::Duration::from_secs(600),
            },
        },
    )
    .unwrap();
    let mut job = job;
    job.objects = Some(engine.object_store());
    let handle = engine.open_load_handle(&job.table).unwrap();
    run_stream_load(
        engine.txn_manager(),
        handle,
        engine.load_committer(),
        job,
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from(body.to_owned()))]),
    )
    .await
}

/// 每个批次的 Debug 文本，用于两侧结果互相比对（含 NULL 与类型）。
async fn dump(session: &EmbeddedSession<'_>, sql: &str) -> Vec<String> {
    let QueryOutput::Rows { mut stream, .. } = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
    else {
        panic!("expected rows for {sql}");
    };
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        out.push(format!("{:?}", batch.unwrap().columns()));
    }
    out
}

const BODY: &str = "id,note\n1,\"a,b\"\n2,\"line1\nline2\"\n3,\"say \\\"hi\\\"\"\n4,\\N\n5,\n";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1l3_files_csv_matches_stream_load_same_dialect() {
    let dir = TempDir::new();
    let csv = dir.0.join("q.csv");
    std::fs::write(&csv, BODY).unwrap();
    let mut config = Config::default();
    config.storage.files_allowed_dirs = vec![dir.0.to_string_lossy().into_owned()];
    let engine = Engine::open_with_config(&config).unwrap();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE d",
        "USE d",
        "CREATE TABLE c_files (id INT NOT NULL, note VARCHAR(40)) DUPLICATE KEY(id)",
        "CREATE TABLE c_load (id INT NOT NULL, note VARCHAR(40)) DUPLICATE KEY(id)",
        "CREATE TABLE k_files (id INT NOT NULL, note VARCHAR(40)) PRIMARY KEY (id)",
        "CREATE TABLE k_load (id INT NOT NULL, note VARCHAR(40)) PRIMARY KEY (id)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }

    for (files_table, load_table) in [("c_files", "c_load"), ("k_files", "k_load")] {
        session
            .execute_sql(&format!(
                "INSERT INTO {files_table} SELECT column_1, column_2 FROM FILES('path'='{}', 'format'='csv', 'column_separator'=',', 'skip_header'='1', 'enclose'='\"', 'escape'='\\\\')",
                csv.display()
            ))
            .await
            .unwrap();
        let response = load(
            &engine,
            load_table,
            &[
                ("column_separator", ","),
                ("skip_header", "1"),
                ("enclose", "\""),
                ("escape", "\\\\"),
            ],
            BODY,
        )
        .await;
        assert_eq!(response.status, LoadStatus::Success, "{}", response.message);
        let from_files = dump(
            &session,
            &format!("SELECT id, note FROM {files_table} ORDER BY id"),
        )
        .await;
        let from_load = dump(
            &session,
            &format!("SELECT id, note FROM {load_table} ORDER BY id"),
        )
        .await;
        assert_eq!(from_files, from_load, "{files_table}");
        let text = from_files.join("\n");
        for needle in ["a,b", "line1", "line2", "say", "null"] {
            assert!(text.contains(needle), "{files_table}: {text}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1l3_stream_load_enclose_equal_to_separator_is_rejected() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE d",
        "USE d",
        "CREATE TABLE t (id INT NOT NULL, note VARCHAR(40)) DUPLICATE KEY(id)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    let meta = engine.load_target("d", "t").await.unwrap();
    // S1-L4 之后，Stream Load 在 enclose 与单字节 column_separator 相同时
    // 返回 InvalidArgument，与 FILES() 侧的 enclose 冲突校验一致。
    let err = ferrolap_load::parse_load_headers(
        &[("column_separator", ","), ("enclose", ",")],
        &meta,
        TimeoutLimits {
            max_timeout: std::time::Duration::from_secs(600),
            txn_timeout: std::time::Duration::from_secs(600),
        },
    )
    .expect_err("Stream Load 拒绝 enclose 与 column_separator 相同");
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::InvalidArgument);
    assert!(err.message().contains("enclose"), "{}", err.message());
    assert!(
        err.message().contains("column_separator"),
        "{}",
        err.message()
    );
    assert_eq!(
        err.message(),
        "header 'enclose' must not be the same as 'column_separator'"
    );
}
