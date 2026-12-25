//! S1-L8：INSERT INTO ... WITH LABEL 幂等导入与 SHOW LOAD 集成测试。
//!
//! 设计依据：docs/design/phase1-batch9-slices.md §5。

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use ferrolap_catalog::{AbortReason, BeginTxn, TxnKind};
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{EmbeddedSession, Engine};
use ferrolap_storage_api::{CommitOutcome, WriteOptions, WriteSource};
use futures::StreamExt;

async fn exec_ok(session: &EmbeddedSession<'_>, sql: &str) -> QueryOutput {
    session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|err| panic!("SQL failed ({sql}): {err}"))
}

async fn exec_err(session: &EmbeddedSession<'_>, sql: &str) -> ferrolap_common::Error {
    match session.execute_sql(sql).await {
        Err(err) => err,
        Ok(_) => panic!("expected SQL to fail ({sql})"),
    }
}

async fn collect_batches(session: &EmbeddedSession<'_>, sql: &str) -> Vec<RecordBatch> {
    match exec_ok(session, sql).await {
        QueryOutput::Rows { mut stream, .. } => {
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                batches.push(batch.expect("stream batch"));
            }
            batches
        }
        _ => panic!("expected rows for '{sql}'"),
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LoadRow {
    txn_id: i64,
    label: String,
    state: String,
    kind: String,
    table_id: i64,
    message: String,
    created_at_ms: i64,
}

async fn collect_show_load(session: &EmbeddedSession<'_>, sql: &str) -> Vec<LoadRow> {
    let output = exec_ok(session, sql).await;
    let QueryOutput::Rows { schema, mut stream } = output else {
        panic!("expected rows for '{sql}'");
    };
    let expected_columns = [
        ("TxnId", DataType::Int64),
        ("Label", DataType::Utf8),
        ("State", DataType::Utf8),
        ("Kind", DataType::Utf8),
        ("TableId", DataType::Int64),
        ("Message", DataType::Utf8),
        ("CreatedAtMs", DataType::Int64),
    ];
    assert_eq!(schema.fields().len(), expected_columns.len());
    for (field, (name, dtype)) in schema.fields().iter().zip(expected_columns) {
        assert_eq!(field.name(), name);
        assert_eq!(field.data_type(), &dtype);
    }

    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.expect("show load batch");
        let txn_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let labels = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let states = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let kinds = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let table_ids = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let messages = batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let created_at = batch
            .column(6)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push(LoadRow {
                txn_id: txn_ids.value(i),
                label: labels.value(i).to_owned(),
                state: states.value(i).to_owned(),
                kind: kinds.value(i).to_owned(),
                table_id: table_ids.value(i),
                message: messages.value(i).to_owned(),
                created_at_ms: created_at.value(i),
            });
        }
    }
    rows
}

async fn collect_id_val_rows(session: &EmbeddedSession<'_>, sql: &str) -> Vec<(i64, String)> {
    let batches = collect_batches(session, sql).await;
    let mut out = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vals = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            out.push((ids.value(i), vals.value(i).to_owned()));
        }
    }
    out
}

#[tokio::test]
async fn insert_with_label_idempotent_replay_and_variants() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec_ok(&session, "CREATE DATABASE d").await;
    exec_ok(
        &session,
        "CREATE TABLE d.t (id BIGINT NOT NULL, val VARCHAR(64)) DUPLICATE KEY(id)",
    )
    .await;

    // 首次提交成功。
    let out = exec_ok(
        &session,
        "INSERT INTO d.t WITH LABEL batch_001 VALUES (1, 'a')",
    )
    .await;
    assert!(matches!(out, QueryOutput::Affected { rows: 1, .. }));

    // 同库同 label 重复执行返回 AlreadyExists 且不写入重复行。
    let err = exec_err(
        &session,
        "INSERT INTO d.t WITH LABEL batch_001 VALUES (2, 'b')",
    )
    .await;
    assert!(matches!(err.kind(), ErrorKind::AlreadyExists(_)), "{err}");

    assert_eq!(
        collect_id_val_rows(&session, "SELECT id, val FROM d.t ORDER BY id").await,
        vec![(1, "a".to_owned())]
    );

    // 单引号字符串 label（含 '-' 和 '.'）+ 显式列列表。
    exec_ok(
        &session,
        "INSERT INTO d.t WITH LABEL 'batch-002.v1' (id, val) VALUES (2, 'b')",
    )
    .await;

    // INSERT ... WITH LABEL ... SELECT ...
    exec_ok(
        &session,
        "INSERT INTO d.t WITH LABEL batch_003 SELECT 3, 'c'",
    )
    .await;

    // 未带 label 的普通 INSERT 行为保持不变。
    exec_ok(&session, "INSERT INTO d.t VALUES (4, 'd')").await;
    exec_ok(&session, "INSERT INTO d.t VALUES (5, 'e')").await;

    assert_eq!(
        collect_id_val_rows(&session, "SELECT id, val FROM d.t ORDER BY id").await,
        vec![
            (1, "a".to_owned()),
            (2, "b".to_owned()),
            (3, "c".to_owned()),
            (4, "d".to_owned()),
            (5, "e".to_owned()),
        ]
    );
}

#[tokio::test]
async fn insert_with_label_is_scoped_per_database() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec_ok(&session, "CREATE DATABASE d1").await;
    exec_ok(&session, "CREATE DATABASE d2").await;
    exec_ok(
        &session,
        "CREATE TABLE d1.t (id BIGINT NOT NULL) DUPLICATE KEY(id)",
    )
    .await;
    exec_ok(
        &session,
        "CREATE TABLE d2.t (id BIGINT NOT NULL) DUPLICATE KEY(id)",
    )
    .await;

    exec_ok(
        &session,
        "INSERT INTO d1.t WITH LABEL shared_001 VALUES (1)",
    )
    .await;
    exec_ok(
        &session,
        "INSERT INTO d2.t WITH LABEL shared_001 VALUES (2)",
    )
    .await;

    let r1 = collect_show_load(&session, "SHOW LOAD FROM d1 WHERE LABEL = 'shared_001'").await;
    let r2 = collect_show_load(&session, "SHOW LOAD FROM d2 WHERE LABEL = 'shared_001'").await;
    assert_eq!(r1.len(), 1);
    assert_eq!(r2.len(), 1);
    assert_ne!(r1[0].txn_id, r2[0].txn_id);
    assert_eq!(r1[0].state, "VISIBLE");
    assert_eq!(r2[0].state, "VISIBLE");
}

#[tokio::test]
async fn insert_with_label_aborted_can_be_retried() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec_ok(&session, "CREATE DATABASE d").await;
    exec_ok(
        &session,
        "CREATE TABLE d.t (id BIGINT NOT NULL, val VARCHAR(32) NOT NULL) DUPLICATE KEY(id)",
    )
    .await;

    // 首次因 NOT NULL 违反失败并回滚为 ABORTED。
    let err = exec_err(
        &session,
        "INSERT INTO d.t WITH LABEL retry_001 VALUES (1, NULL)",
    )
    .await;
    assert!(!matches!(err.kind(), ErrorKind::AlreadyExists(_)), "{err}");

    let aborted = collect_show_load(&session, "SHOW LOAD FROM d WHERE LABEL = 'retry_001'").await;
    assert_eq!(aborted.len(), 1);
    assert_eq!(aborted[0].state, "ABORTED");
    assert!(!aborted[0].message.is_empty());

    // 同 label 重试成功。
    exec_ok(
        &session,
        "INSERT INTO d.t WITH LABEL retry_001 VALUES (1, 'ok')",
    )
    .await;

    let visible = collect_show_load(&session, "SHOW LOAD FROM d WHERE LABEL = 'retry_001'").await;
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].state, "VISIBLE");
    assert!(visible[0].txn_id > aborted[0].txn_id);
    assert_eq!(
        collect_id_val_rows(&session, "SELECT id, val FROM d.t").await,
        vec![(1, "ok".to_owned())]
    );
}

#[tokio::test]
async fn insert_with_label_rejects_invalid_labels_before_begin() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec_ok(&session, "CREATE DATABASE d").await;
    exec_ok(
        &session,
        "CREATE TABLE d.t (id BIGINT NOT NULL) DUPLICATE KEY(id)",
    )
    .await;

    let too_long = "x".repeat(129);
    let bad_sqls = [
        "INSERT INTO d.t WITH LABEL '' VALUES (1)".to_owned(),
        "INSERT INTO d.t WITH LABEL 'bad label' VALUES (1)".to_owned(),
        "INSERT INTO d.t WITH LABEL 'a/b' VALUES (1)".to_owned(),
        "INSERT INTO d.t WITH LABEL '批次1' VALUES (1)".to_owned(),
        format!("INSERT INTO d.t WITH LABEL '{too_long}' VALUES (1)"),
    ];
    for sql in &bad_sqls {
        let err = exec_err(&session, sql).await;
        assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{sql}: {err}");
    }

    // 非法 label 在 begin 之前拒绝，不应产生任何事务记录。
    let rows = collect_show_load(&session, "SHOW LOAD FROM d").await;
    assert!(rows.is_empty(), "expected no txns, got {rows:?}");

    // 恰好 128 字节的合法 label 应能正常提交。
    let exact_128 = "a".repeat(128);
    exec_ok(
        &session,
        &format!("INSERT INTO d.t WITH LABEL '{exact_128}' VALUES (1)"),
    )
    .await;
    let found = collect_show_load(
        &session,
        &format!("SHOW LOAD FROM d WHERE LABEL = '{exact_128}'"),
    )
    .await;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].label, exact_128);
    assert_eq!(found[0].state, "VISIBLE");
}

#[tokio::test]
async fn show_load_lists_stream_load_and_insert_desc_and_filters() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec_ok(&session, "CREATE DATABASE d").await;
    exec_ok(&session, "CREATE DATABASE other_db").await;
    exec_ok(
        &session,
        "CREATE TABLE d.t (id BIGINT NOT NULL, val VARCHAR(32)) DUPLICATE KEY(id)",
    )
    .await;
    exec_ok(
        &session,
        "CREATE TABLE other_db.t (id BIGINT NOT NULL, val VARCHAR(32)) DUPLICATE KEY(id)",
    )
    .await;

    // 1. 无 label 普通 INSERT。
    exec_ok(&session, "INSERT INTO d.t VALUES (1, 'plain')").await;

    // 2. 模拟一笔 Stream Load 导入事务并提交为 VISIBLE。
    let table = engine.load_target("d", "t").await.unwrap();
    let sl_handle = engine
        .txn_manager()
        .begin(BeginTxn {
            db: table.db_id,
            tables: vec![table.id],
            kind: TxnKind::StreamLoad,
            label: Some("sl_001".to_owned()),
            timeout: Duration::from_secs(30),
            ext: Default::default(),
        })
        .await
        .unwrap();
    let handle = engine.open_load_handle(&table).unwrap();
    let mut writer = handle
        .writer(
            sl_handle.txn(),
            WriteOptions {
                expected_schema_version: table.schema_version,
                source: WriteSource::StreamLoad,
                memory_quota: None,
                deadline: None,
            },
        )
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringArray::from(vec![Some("from_sl")])),
        ],
    )
    .unwrap();
    writer.write(batch).await.unwrap();
    let pending = writer.finish().await.unwrap();
    let outcome = engine
        .load_committer()
        .commit(
            table.id,
            pending,
            engine.txn_manager().commit_extras(&sl_handle),
        )
        .await
        .unwrap();
    let CommitOutcome::Committed(committed) = outcome else {
        panic!("expected StreamLoad commit");
    };
    engine
        .txn_manager()
        .on_committed(sl_handle, &(&committed).into());

    // 3. 非导入类事务（Compaction）应被 SHOW LOAD 过滤掉。
    let comp_handle = engine
        .txn_manager()
        .begin(BeginTxn {
            db: table.db_id,
            tables: vec![table.id],
            kind: TxnKind::Compaction,
            label: None,
            timeout: Duration::from_secs(30),
            ext: Default::default(),
        })
        .await
        .unwrap();
    engine
        .txn_manager()
        .abort(
            comp_handle,
            AbortReason {
                message: "skip".to_owned(),
            },
        )
        .await
        .unwrap();

    // 4. 另一个库的导入事务不应出现在 d 的 SHOW LOAD 中。
    exec_ok(
        &session,
        "INSERT INTO other_db.t WITH LABEL other_001 VALUES (9, 'other')",
    )
    .await;

    // 5. 带 label 的 INSERT。
    exec_ok(
        &session,
        "INSERT INTO d.t WITH LABEL ins_001 VALUES (3, 'labeled')",
    )
    .await;

    // 无 WHERE：同时列出 Stream Load 与 INSERT，按 TxnId 降序。
    let rows = collect_show_load(&session, "SHOW LOAD FROM d").await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows[0].txn_id > rows[1].txn_id && rows[1].txn_id > rows[2].txn_id);

    assert_eq!(rows[0].label, "ins_001");
    assert_eq!(rows[0].kind, "insert");
    assert_eq!(rows[0].state, "VISIBLE");
    assert_eq!(rows[0].table_id, table.id.0 as i64);
    assert_eq!(rows[0].message, "");
    assert!(rows[0].created_at_ms > 0);

    assert_eq!(rows[1].label, "sl_001");
    assert_eq!(rows[1].kind, "stream_load");
    assert_eq!(rows[1].state, "VISIBLE");
    assert_eq!(rows[1].table_id, table.id.0 as i64);

    assert_eq!(rows[2].label, "");
    assert_eq!(rows[2].kind, "insert");
    assert_eq!(rows[2].state, "VISIBLE");

    // WHERE LABEL = '...' 精确查询。
    let sl_only = collect_show_load(&session, "SHOW LOAD IN d WHERE LABEL = 'sl_001'").await;
    assert_eq!(
        sl_only,
        vec![LoadRow {
            txn_id: rows[1].txn_id,
            label: "sl_001".to_owned(),
            state: "VISIBLE".to_owned(),
            kind: "stream_load".to_owned(),
            table_id: table.id.0 as i64,
            message: String::new(),
            created_at_ms: rows[1].created_at_ms,
        }]
    );

    // 不存在的 label 返回 0 行。
    let missing = collect_show_load(&session, "SHOW LOAD FROM d WHERE LABEL = 'missing'").await;
    assert!(missing.is_empty());

    // 省略 FROM 时使用当前会话数据库。
    exec_ok(&session, "USE d").await;
    let current_db_rows = collect_show_load(&session, "SHOW LOAD").await;
    assert_eq!(current_db_rows, rows);
}

#[tokio::test]
async fn show_load_error_cases() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    exec_ok(&session, "CREATE DATABASE d").await;

    // 未选库且未指定 FROM。
    let err = exec_err(&session, "SHOW LOAD").await;
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound, "{err}");

    // 库不存在。
    let err = exec_err(&session, "SHOW LOAD FROM no_such_db").await;
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound, "{err}");

    // 不支持的 WHERE 条件。
    for sql in [
        "SHOW LOAD FROM d WHERE LABEL LIKE 'batch%'",
        "SHOW LOAD FROM d WHERE LABEL = 'a' AND STATE = 'VISIBLE'",
        "SHOW LOAD FROM d WHERE STATE = 'VISIBLE'",
    ] {
        let err = exec_err(&session, sql).await;
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{sql}: {err}");
    }
}
