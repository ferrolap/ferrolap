//! S1-L1 评审补充：真正走嵌入式 MemEngine（Engine::open）的测试。
//!
//! 覆盖 Stream Load 批内重复（CSV、JSON、UNIQUE KEY）、跨 8192 行批次的重复、
//! 并发写同一个键，以及 SQL INSERT、INSERT SELECT、FILES() 语句内重复和并发
//! SQL INSERT。

use std::sync::Arc;

use bytes::Bytes;
use ferrolap_common::{AlreadyExistsTarget, Config, ErrorKind};
use ferrolap_load::{
    LoadHeaderInput, LoadResponse, LoadStatus, TimeoutLimits, run_stream_load,
    stream_load_job_from_headers,
};
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{EmbeddedSession, Engine};
use futures::StreamExt;

/// 表的行数。
async fn count(session: &EmbeddedSession<'_>, table: &str, predicate: &str) -> i64 {
    let QueryOutput::Rows { mut stream, .. } = session
        .execute_sql(&format!("SELECT COUNT(*) FROM {table} WHERE {predicate}"))
        .await
        .unwrap()
    else {
        panic!("expected rows");
    };
    let batch = stream.next().await.unwrap().unwrap();
    let text = format!("{:?}", batch.column(0));
    text.lines()
        .map(str::trim)
        .find_map(|line| line.trim_end_matches(',').parse::<i64>().ok())
        .unwrap_or_else(|| panic!("cannot parse count from {text}"))
}

async fn value(session: &EmbeddedSession<'_>, sql: &str) -> String {
    let QueryOutput::Rows { mut stream, .. } = session.execute_sql(sql).await.unwrap() else {
        panic!("expected rows for {sql}");
    };
    let batch = stream.next().await.unwrap().unwrap();
    let column = batch.column(0);
    if column.is_null(0) {
        return "NULL".to_owned();
    }
    let text = format!("{column:?}");
    text.lines()
        .map(str::trim)
        .find(|line| line.starts_with('"'))
        .map(|line| line.trim_end_matches(',').trim_matches('"').to_owned())
        .unwrap_or(text)
}

/// 断言表内容等于 "id:name" 列表。
async fn assert_contents(session: &EmbeddedSession<'_>, table: &str, expected: &[&str]) {
    assert_eq!(count(session, table, "TRUE").await, expected.len() as i64);
    for item in expected {
        let (id, name) = item.split_once(':').unwrap();
        let got = value(
            session,
            &format!("SELECT name FROM {table} WHERE id = {id}"),
        )
        .await;
        assert_eq!(got, name, "{table} id {id}");
    }
}

async fn load(
    engine: &Engine,
    table: &str,
    headers: &[(&str, &str)],
    body: String,
) -> LoadResponse {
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
        futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from(body))]),
    )
    .await
}

async fn setup(engine: &Engine) -> EmbeddedSession<'_> {
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE d").await.unwrap();
    session.execute_sql("USE d").await.unwrap();
    session
        .execute_sql("CREATE TABLE pk (id BIGINT NOT NULL, name VARCHAR(32)) PRIMARY KEY (id)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE TABLE uk (id BIGINT NOT NULL, name VARCHAR(32)) UNIQUE KEY (id)")
        .await
        .unwrap();
    session
}

fn assert_dup_failure(response: &LoadResponse) {
    assert_eq!(response.status, LoadStatus::Fail, "{}", response.message);
    assert!(
        response.message.contains("Duplicate entry"),
        "{}",
        response.message
    );
}

async fn label_reusable(engine: &Engine, label: &str) -> bool {
    let meta = engine.load_target("d", "pk").await.unwrap();
    engine
        .txn_manager()
        .by_label(meta.db_id, label)
        .await
        .unwrap()
        .is_none_or(|info| info.state == ferrolap_catalog::TxnState::Aborted)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1l1_memengine_stream_load_duplicate_within_load_fails() {
    let engine = Engine::open();
    let session = setup(&engine).await;
    for table in ["pk", "uk"] {
        let label = |name: &str| format!("{table}-{name}");
        let ok = load(
            &engine,
            table,
            &[("label", &label("base"))],
            "1\ta\n2\tb\n".into(),
        )
        .await;
        assert_eq!(ok.status, LoadStatus::Success, "{}", ok.message);

        // CSV/TSV 批内重复。
        let dup = load(
            &engine,
            table,
            &[("label", &label("l3"))],
            "7\tg\n7\th\n".into(),
        )
        .await;
        assert_dup_failure(&dup);
        assert_contents(&session, table, &["1:a", "2:b"]).await;

        // 失败的 label 可以复用。
        let reuse = load(&engine, table, &[("label", &label("l3"))], "7\tg\n".into()).await;
        assert_eq!(reuse.status, LoadStatus::Success, "{}", reuse.message);

        // JSON 按行格式批内重复。
        let json = load(
            &engine,
            table,
            &[
                ("label", &label("json-dup")),
                ("format", "json"),
                ("read_json_by_line", "true"),
            ],
            "{\"id\":40,\"name\":\"x\"}\n{\"id\":40,\"name\":\"y\"}\n".into(),
        )
        .await;
        assert_dup_failure(&json);

        // 跨 8192 行写入批次的重复。
        let mut body = String::from("5\tfirst\n");
        for i in 0..9000 {
            body.push_str(&format!("{}\tx\n", 10000 + i));
        }
        body.push_str("5\tdup\n");
        let cross = load(&engine, table, &[("label", &label("cross"))], body).await;
        assert_dup_failure(&cross);
        assert_contents(&session, table, &["1:a", "2:b", "7:g"]).await;
    }
    assert!(label_reusable(&engine, "pk-cross").await);
    assert!(label_reusable(&engine, "uk-cross").await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn s1l1_memengine_concurrent_stream_load_same_key_one_success() {
    for round in 0..10 {
        let engine = Arc::new(Engine::open());
        let session = setup(&engine).await;
        let mut tasks = Vec::new();
        for i in 0..8 {
            let engine = Arc::clone(&engine);
            tasks.push(tokio::spawn(async move {
                load(
                    &engine,
                    "pk",
                    &[],
                    format!("100\tw{i}\n{}\tx{i}\n", 200 + i),
                )
                .await
            }));
        }
        let mut success = 0;
        for task in tasks {
            let response = task.await.unwrap();
            if response.status == LoadStatus::Success {
                success += 1;
            } else {
                assert_dup_failure(&response);
            }
        }
        assert_eq!(success, 1, "round {round}");
        assert_eq!(count(&session, "pk", "id = 100").await, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn s1l1_memengine_concurrent_stream_load_and_insert_same_key_one_success() {
    for round in 0..10 {
        let engine = Arc::new(Engine::open());
        let session = setup(&engine).await;
        let loader = {
            let engine = Arc::clone(&engine);
            tokio::spawn(
                async move { load(&engine, "pk", &[], "5\tload\n6\tload6\n".into()).await },
            )
        };
        let inserter = {
            let engine = Arc::clone(&engine);
            tokio::spawn(async move {
                let session = engine.open_embedded_session();
                session.execute_sql("USE d").await.unwrap();
                session
                    .execute_sql("INSERT INTO pk VALUES (5, 'insert')")
                    .await
            })
        };
        let load_ok = loader.await.unwrap().status == LoadStatus::Success;
        let insert_ok = inserter.await.unwrap().is_ok();
        assert!(
            load_ok ^ insert_ok,
            "round {round}: load {load_ok} insert {insert_ok}"
        );
        assert_eq!(count(&session, "pk", "id = 5").await, 1);
    }
}

fn assert_unique_error(result: Result<QueryOutput, ferrolap_common::Error>, sql: &str) {
    let Err(error) = result else {
        panic!("{sql}: expected duplicate key error");
    };
    assert_eq!(
        error.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
        "{sql}: {error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn s1l1_memengine_sql_statement_duplicates_fail() {
    let dir = std::env::temp_dir().join(format!("ferrolap-s1l1-mem-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("dup.csv"), "4\td\n4\te\n").unwrap();
    let mut config = Config::default();
    config.storage.files_allowed_dirs = vec![dir.to_string_lossy().into_owned()];
    let engine = Engine::open_with_config(&config).unwrap();
    let session = setup(&engine).await;
    session
        .execute_sql("INSERT INTO pk VALUES (1, 'a')")
        .await
        .unwrap();

    assert_unique_error(
        session
            .execute_sql("INSERT INTO pk VALUES (9, 'x'), (9, 'y')")
            .await,
        "INSERT VALUES",
    );
    session
        .execute_sql("CREATE TABLE src (id BIGINT, name VARCHAR(32))")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO src VALUES (8, 'p'), (8, 'q')")
        .await
        .unwrap();
    assert_unique_error(
        session
            .execute_sql("INSERT INTO pk SELECT id, name FROM src")
            .await,
        "INSERT SELECT",
    );
    let files = format!(
        "INSERT INTO pk SELECT * FROM FILES('path'='{}', 'format'='csv')",
        dir.join("dup.csv").display()
    );
    assert_unique_error(session.execute_sql(&files).await, "FILES");
    assert_contents(&session, "pk", &["1:a"]).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn s1l1_memengine_concurrent_sql_insert_same_key_one_success() {
    for round in 0..10 {
        let engine = Arc::new(Engine::open());
        let session = setup(&engine).await;
        let mut tasks = Vec::new();
        for i in 0..8 {
            let engine = Arc::clone(&engine);
            tasks.push(tokio::spawn(async move {
                let session = engine.open_embedded_session();
                session.execute_sql("USE d").await.unwrap();
                session
                    .execute_sql(&format!(
                        "INSERT INTO pk VALUES (100, 'w{i}'), ({}, 'x{i}')",
                        200 + i
                    ))
                    .await
                    .map(|_| ())
                    .map_err(|error| error.kind().clone())
            }));
        }
        let mut success = 0;
        for task in tasks {
            match task.await.unwrap() {
                Ok(()) => success += 1,
                Err(kind) => assert_eq!(
                    kind,
                    ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
                    "round {round}"
                ),
            }
        }
        assert_eq!(success, 1, "round {round}");
        assert_eq!(count(&session, "pk", "id = 100").await, 1);
    }
}
