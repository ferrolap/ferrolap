//! `QueryBackend` sessions used by protocol frontends.

use ferrolap_protocol::{ClientInfo, IdentifierPolicyKind, SqlDialectKind};

use super::*;
use crate::tests::batch;

fn options(initial_db: Option<&str>) -> SessionOptions {
    SessionOptions {
        dialect: SqlDialectKind::MySql,
        ident_policy: IdentifierPolicyKind::MySql,
        client: ClientInfo {
            user: "root".to_owned(),
            host: "127.0.0.1".to_owned(),
        },
        initial_db: initial_db.map(str::to_owned),
    }
}

fn root() -> Principal {
    Principal {
        user: "root".to_owned(),
    }
}

async fn strings(output: QueryOutput, column: usize) -> Vec<Option<String>> {
    let batch = batch(output).await;
    let values =
        arrow::compute::cast(batch.column(column), &arrow::datatypes::DataType::Utf8).unwrap();
    let values = values.as_any().downcast_ref::<StringArray>().unwrap();
    values
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

async fn processlist(engine: &Engine) -> Vec<(u64, String)> {
    let batch = batch(engine.processlist().unwrap()).await;
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let states = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..batch.num_rows())
        .map(|row| (ids.value(row), states.value(row).to_owned()))
        .collect()
}

#[tokio::test]
async fn protocol_session_keeps_database_and_variables_between_statements() {
    let engine = Engine::open();
    let session = engine.open_session(root(), options(None)).await.unwrap();
    engine
        .execute(&session, "CREATE DATABASE Shop")
        .await
        .unwrap();
    engine.execute(&session, "USE Shop").await.unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute(&session, "INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();
    engine
        .execute(&session, "SET wait_timeout = 77")
        .await
        .unwrap();
    assert_eq!(
        strings(
            engine
                .execute(&session, "SELECT v FROM t ORDER BY k")
                .await
                .unwrap(),
            0
        )
        .await,
        vec![Some("a".to_owned()), Some("b".to_owned())]
    );
    assert_eq!(
        strings(
            engine
                .execute(&session, "SELECT @@wait_timeout, DATABASE()")
                .await
                .unwrap(),
            0
        )
        .await,
        vec![Some("77".to_owned())]
    );
    engine.close_session(session).await;
}

#[tokio::test]
async fn protocol_sessions_are_independent() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE A").await.unwrap();
    let first = engine
        .open_session(root(), options(Some("A")))
        .await
        .unwrap();
    let second = engine.open_session(root(), options(None)).await.unwrap();
    assert_ne!(first.id, second.id);
    engine
        .execute(&first, "SET wait_timeout = 5")
        .await
        .unwrap();
    assert_eq!(
        strings(
            engine.execute(&first, "SELECT DATABASE()").await.unwrap(),
            0
        )
        .await,
        vec![Some("A".to_owned())]
    );
    assert_eq!(
        strings(
            engine.execute(&second, "SELECT DATABASE()").await.unwrap(),
            0
        )
        .await,
        vec![None]
    );
    assert_eq!(
        strings(
            engine
                .execute(&second, "SELECT @@wait_timeout")
                .await
                .unwrap(),
            0
        )
        .await,
        vec![Some("28800".to_owned())]
    );
    let err = engine.execute(&second, "SHOW TABLES").await.err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
}

#[tokio::test]
async fn missing_initial_database_is_rejected_and_not_registered() {
    let engine = Engine::open();
    let err = engine
        .open_session(root(), options(Some("Missing")))
        .await
        .unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
    assert!(processlist(&engine).await.is_empty());
    assert!(engine.protocol_sessions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn postgres_dialect_or_identifiers_are_unsupported() {
    let engine = Engine::open();
    for (dialect, ident_policy) in [
        (SqlDialectKind::Postgres, IdentifierPolicyKind::MySql),
        (SqlDialectKind::MySql, IdentifierPolicyKind::Postgres),
        (SqlDialectKind::Postgres, IdentifierPolicyKind::Postgres),
    ] {
        let err = engine
            .open_session(
                root(),
                SessionOptions {
                    dialect,
                    ident_policy,
                    ..options(None)
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::Unsupported);
    }
    assert!(processlist(&engine).await.is_empty());
}

#[tokio::test]
async fn processlist_lists_open_protocol_sessions_until_closed() {
    let engine = Engine::open();
    let session = engine.open_session(root(), options(None)).await.unwrap();
    assert_eq!(
        processlist(&engine).await,
        vec![(session.id, "Idle".to_owned())]
    );
    let other = engine.open_session(root(), options(None)).await.unwrap();
    let listed = strings(engine.execute(&other, "SHOW PROCESSLIST").await.unwrap(), 0).await;
    assert_eq!(
        listed,
        vec![Some(session.id.to_string()), Some(other.id.to_string())]
    );
    engine.close_session(session).await;
    assert_eq!(
        processlist(&engine).await,
        vec![(other.id, "Idle".to_owned())]
    );
    let err = engine.execute(&session, "SELECT 1").await.err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
    // Closing twice or closing an unknown handle is a no-op.
    engine.close_session(session).await;
    engine.close_session(SessionHandle { id: u64::MAX }).await;
    engine.close_session(other).await;
    assert!(processlist(&engine).await.is_empty());
}

#[tokio::test]
async fn kill_query_from_a_protocol_session_cancels_another_sessions_query() {
    let engine = Engine::open();
    let killer = engine.open_session(root(), options(None)).await.unwrap();
    let busy = engine.open_embedded_session();
    let mut running = Box::pin(engine.run_query(&busy, |_| std::future::pending::<Result<()>>()));
    assert!(futures::poll!(&mut running).is_pending());
    let query_id = *engine.queries.lock().unwrap().keys().next().unwrap();
    engine
        .execute(&killer, &format!("KILL QUERY {query_id}"))
        .await
        .unwrap();
    let err = running.await.err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_open_and_close_leave_no_ghost_sessions() {
    let engine = Arc::new(Engine::open());
    let mut tasks = Vec::new();
    for task in 0..8u64 {
        let engine = engine.clone();
        tasks.push(tokio::spawn(async move {
            for round in 0..50u64 {
                // Closing guessed ids races with opens on other tasks.
                engine
                    .close_session(SessionHandle {
                        id: task * 50 + round,
                    })
                    .await;
                let session = engine.open_session(root(), options(None)).await.unwrap();
                engine.close_session(session).await;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert!(processlist(&engine).await.is_empty());
    assert!(engine.protocol_sessions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn processlist_reports_principal_user() {
    let engine = Engine::open();
    let who = Principal {
        user: "alice".to_owned(),
    };
    let session = engine.open_session(who, options(None)).await.unwrap();
    let batch = batch(engine.processlist().unwrap()).await;
    let users = batch
        .column(6)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(users.value(0), "alice");
    // Host stays on ClientInfo / SessionOptions, not on Principal.
    assert_eq!(options(None).client.host, "127.0.0.1");
    engine.close_session(session).await;
}

#[tokio::test]
async fn close_session_cancels_an_admitted_running_statement() {
    let engine = Engine::open();
    let session = engine.open_session(root(), options(None)).await.unwrap();
    let state = engine
        .protocol_sessions
        .lock()
        .unwrap()
        .get(&session.id)
        .cloned()
        .unwrap();
    let attached = EmbeddedSession {
        engine: &engine,
        id: session.id,
        state,
        owns_registration: false,
    };
    let mut running =
        Box::pin(engine.run_query(&attached, |_| std::future::pending::<Result<()>>()));
    assert!(futures::poll!(&mut running).is_pending());
    assert_eq!(
        processlist(&engine).await,
        vec![(session.id, "Running".to_owned())]
    );
    engine.close_session(session).await;
    let err = running.await.err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::Cancelled);
    assert!(processlist(&engine).await.is_empty());
    assert!(engine.protocol_sessions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn select_result_schema_carries_json_char_and_varchar_metadata() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT, j JSON, c CHAR(4), v VARCHAR(10))              DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    let output = engine
        .execute(&session, "SELECT j, c, v FROM t")
        .await
        .unwrap();
    let QueryOutput::Rows { schema, .. } = output else {
        panic!("expected rows");
    };
    assert_eq!(
        ferrolap_types::LogicalType::from_field(schema.field(0)),
        Some(ferrolap_types::LogicalType::Json)
    );
    assert_eq!(
        ferrolap_types::LogicalType::from_field(schema.field(1)),
        Some(ferrolap_types::LogicalType::Char { chars: 4 })
    );
    assert_eq!(
        ferrolap_types::LogicalType::from_field(schema.field(2)),
        Some(ferrolap_types::LogicalType::Varchar { chars: 10 })
    );
    engine.close_session(session).await;
}

fn attach<'a>(engine: &'a Engine, session: &SessionHandle) -> EmbeddedSession<'a> {
    let state = engine
        .protocol_sessions
        .lock()
        .unwrap()
        .get(&session.id)
        .cloned()
        .unwrap();
    EmbeddedSession {
        engine,
        id: session.id,
        state,
        owns_registration: false,
    }
}

/// `(SessionId, State, User)` rows of the process list.
async fn processlist_users(engine: &Engine) -> Vec<(u64, String, String)> {
    let batch = batch(engine.processlist().unwrap()).await;
    let column = |index: usize| {
        batch
            .column(index)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone()
    };
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let (states, users) = (column(3), column(6));
    (0..batch.num_rows())
        .map(|row| {
            (
                ids.value(row),
                states.value(row).to_owned(),
                users.value(row).to_owned(),
            )
        })
        .collect()
}

#[tokio::test]
async fn concurrent_statements_of_one_session_all_report_the_user() {
    let engine = Engine::open();
    let alice = Principal {
        user: "alice".to_owned(),
    };
    let session = engine.open_session(alice, options(None)).await.unwrap();
    let attached = attach(&engine, &session);
    let mut first = Box::pin(engine.run_query(&attached, |_| std::future::pending::<Result<()>>()));
    let mut second =
        Box::pin(engine.run_query(&attached, |_| std::future::pending::<Result<()>>()));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    let running = (session.id, "Running".to_owned(), "alice".to_owned());
    assert_eq!(
        processlist_users(&engine).await,
        vec![running.clone(), running]
    );

    // After close the rows are Cancelling until the statements exit; they keep the user.
    engine.close_session(session).await;
    let cancelling = (attached.id, "Cancelling".to_owned(), "alice".to_owned());
    assert_eq!(
        processlist_users(&engine).await,
        vec![cancelling.clone(), cancelling]
    );
    assert_eq!(first.await.unwrap_err().kind(), &ErrorKind::Cancelled);
    assert_eq!(second.await.unwrap_err().kind(), &ErrorKind::Cancelled);
    assert!(processlist_users(&engine).await.is_empty());
}

#[tokio::test]
async fn closing_one_session_leaves_other_sessions_running() {
    let engine = Engine::open();
    let open = |user: &str| {
        engine.open_session(
            Principal {
                user: user.to_owned(),
            },
            options(None),
        )
    };
    let alice = open("alice").await.unwrap();
    let bob = open("bob").await.unwrap();
    let (alice_id, bob_id) = (alice.id, bob.id);
    let alice_session = attach(&engine, &alice);
    let bob_session = attach(&engine, &bob);
    let mut alice_query =
        Box::pin(engine.run_query(&alice_session, |_| std::future::pending::<Result<()>>()));
    let mut bob_query = Box::pin(engine.run_query(&bob_session, |ctx| async move {
        ctx.cancel.cancelled().await;
        Ok(())
    }));
    assert!(futures::poll!(&mut alice_query).is_pending());
    assert!(futures::poll!(&mut bob_query).is_pending());

    engine.close_session(alice).await;
    assert_eq!(alice_query.await.unwrap_err().kind(), &ErrorKind::Cancelled);
    assert!(futures::poll!(&mut bob_query).is_pending());
    assert_eq!(
        processlist_users(&engine).await,
        vec![(bob_id, "Running".to_owned(), "bob".to_owned())]
    );
    assert!(
        !processlist_users(&engine)
            .await
            .iter()
            .any(|(id, ..)| *id == alice_id)
    );
    // Bob's session still executes new statements.
    engine.execute(&bob, "SELECT 1").await.unwrap();

    engine.close_session(bob).await;
    assert_eq!(bob_query.await.unwrap_err().kind(), &ErrorKind::Cancelled);
    assert!(processlist_users(&engine).await.is_empty());
}

#[tokio::test]
async fn insert_select_writes_labelled_rows_and_reads_them_back() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE t (k INT, v VARCHAR(10)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
        // The SELECT side yields batches labelled with `ferrolap.logical_type`.
        "INSERT INTO t SELECT k + 10, v FROM t",
        "INSERT INTO t SELECT * FROM t WHERE k = 1",
    ] {
        engine.execute(&session, sql).await.unwrap();
    }
    let output = engine
        .execute(&session, "SELECT k, v FROM t ORDER BY k, v")
        .await
        .unwrap();
    assert_eq!(
        strings(output, 1).await,
        ["a", "a", "b", "a", "b"].map(|value| Some(value.to_owned()))
    );
    engine.close_session(session).await;
}

#[tokio::test]
async fn close_session_releases_a_statement_still_queued_for_admission() {
    let engine = Engine::open_with_config(
        &Config::load_str("[server]\nmax_concurrent_queries = 1").unwrap(),
    )
    .unwrap();
    let session = engine.open_session(root(), options(None)).await.unwrap();
    let attached = attach(&engine, &session);
    // Another statement holds the only query slot.
    let held = engine.query_slots.try_acquire().unwrap();
    let loads = engine.load_slots.available_permits();
    let mut queued = Box::pin(
        engine.run_admitted(&attached, Admission::InsertSelect, |_| {
            std::future::pending::<Result<()>>()
        }),
    );
    assert!(futures::poll!(&mut queued).is_pending());
    assert_eq!(engine.load_slots.available_permits(), loads - 1);
    assert!(engine.queries.lock().unwrap().is_empty());

    engine.close_session(session).await;
    let Poll::Ready(Err(error)) = futures::poll!(&mut queued) else {
        panic!("expected the queued statement to stop at once");
    };
    assert_eq!(error.kind(), &ErrorKind::Cancelled);
    drop(queued);
    assert_eq!(engine.load_slots.available_permits(), loads);
    assert!(engine.queries.lock().unwrap().is_empty());
    drop(held);
    assert_eq!(engine.query_slots.available_permits(), 1);
}

#[tokio::test]
async fn prepare_returns_param_count_and_reuses_cache() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute(&session, "INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();

    let first = engine
        .prepare(&session, "SELECT v FROM t WHERE k = ?")
        .await
        .unwrap();
    assert_eq!(first.param_count, 1);
    assert_eq!(first.columns.fields().len(), 1);
    assert_eq!(first.columns.field(0).name(), "v");
    assert_eq!(
        first.columns.field(0).data_type(),
        &arrow::datatypes::DataType::Utf8
    );
    let second = engine
        .prepare(&session, "SELECT v FROM t WHERE k = ? AND v = ?")
        .await
        .unwrap();
    assert_eq!(second.param_count, 2);
    assert_eq!(second.columns.fields().len(), 1);
    assert_ne!(first.id, second.id);

    let again = engine
        .prepare(&session, "SELECT v FROM t WHERE k = ?")
        .await
        .unwrap();
    // Same session keeps both statements; ids advance.
    assert_ne!(again.id, first.id);
    assert_eq!(again.param_count, 1);

    engine.close_session(session).await;
}

#[tokio::test]
async fn execute_prepared_binds_parameters() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute(&session, "INSERT INTO t VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap();

    let prepared = engine
        .prepare(&session, "SELECT v FROM t WHERE k = ? ORDER BY k")
        .await
        .unwrap();
    assert_eq!(
        strings(
            engine
                .execute_prepared(&session, prepared.id, vec![ScalarParam::Int64(2)])
                .await
                .unwrap(),
            0
        )
        .await,
        vec![Some("b".to_owned())]
    );
    assert_eq!(
        strings(
            engine
                .execute_prepared(&session, prepared.id, vec![ScalarParam::Int64(1)])
                .await
                .unwrap(),
            0
        )
        .await,
        vec![Some("a".to_owned())]
    );
    engine.close_session(session).await;
}

#[tokio::test]
async fn length_counts_bytes_in_queries_and_prepared_statements() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "INSERT INTO t VALUES (1, 'abc'), (2, 'Яа'), (3, '日本語'), (4, 'é'), (5, NULL), (6, '')",
        )
        .await
        .unwrap();
    let projection = "length(v), char_length(v), character_length(v), octet_length(v)";
    // Per column: length, char_length, character_length, octet_length, rows ordered by k.
    let expected: [[Option<&str>; 6]; 4] = [
        [Some("3"), Some("4"), Some("9"), Some("2"), None, Some("0")],
        [Some("3"), Some("2"), Some("3"), Some("1"), None, Some("0")],
        [Some("3"), Some("2"), Some("3"), Some("1"), None, Some("0")],
        [Some("3"), Some("4"), Some("9"), Some("2"), None, Some("0")],
    ];
    for (column, values) in expected.iter().enumerate() {
        let output = engine
            .execute(&session, &format!("SELECT {projection} FROM t ORDER BY k"))
            .await
            .unwrap();
        let values: Vec<_> = values
            .iter()
            .map(|value| value.map(str::to_owned))
            .collect();
        assert_eq!(
            strings(output, column).await,
            values,
            "query column {column}"
        );
    }

    let prepared = engine
        .prepare(&session, &format!("SELECT {projection} FROM t WHERE k = ?"))
        .await
        .unwrap();
    for (row, k) in (1..=6).enumerate() {
        for (column, values) in expected.iter().enumerate() {
            let output = engine
                .execute_prepared(&session, prepared.id, vec![ScalarParam::Int64(k)])
                .await
                .unwrap();
            assert_eq!(
                strings(output, column).await,
                vec![values[row].map(str::to_owned)],
                "prepared k = {k}, column {column}"
            );
        }
    }

    let prepared = engine
        .prepare(
            &session,
            "SELECT length(?), char_length(?), octet_length(?)",
        )
        .await
        .unwrap();
    for (text, bytes, chars) in [("日本語", "9", "3"), ("é", "2", "1"), ("", "0", "0")] {
        let param = ScalarParam::Utf8(text.to_owned());
        for (column, value) in [bytes, chars, bytes].into_iter().enumerate() {
            let output = engine
                .execute_prepared(&session, prepared.id, vec![param.clone(); 3])
                .await
                .unwrap();
            assert_eq!(
                strings(output, column).await,
                vec![Some(value.to_owned())],
                "prepared parameter {text:?}, column {column}"
            );
        }
    }
    let prepared = engine.prepare(&session, "SELECT length(?)").await.unwrap();
    for (param, value) in [
        (ScalarParam::Null, None),
        (
            ScalarParam::Binary(vec![0x00, 0xff, 0xc3]),
            Some("3".to_owned()),
        ),
    ] {
        let output = engine
            .execute_prepared(&session, prepared.id, vec![param])
            .await
            .unwrap();
        assert_eq!(strings(output, 0).await, vec![value]);
    }
    engine.close_session(session).await;
}

#[tokio::test]
async fn execute_prepared_rejects_wrong_arity_and_unknown_id() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();

    let prepared = engine
        .prepare(&session, "SELECT v FROM t WHERE k = ?")
        .await
        .unwrap();
    let too_few = match engine.execute_prepared(&session, prepared.id, vec![]).await {
        Err(error) => error,
        Ok(_) => panic!("expected arity error"),
    };
    assert_eq!(too_few.kind(), &ErrorKind::InvalidArgument);
    let too_many = match engine
        .execute_prepared(
            &session,
            prepared.id,
            vec![ScalarParam::Int64(1), ScalarParam::Int64(2)],
        )
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected arity error"),
    };
    assert_eq!(too_many.kind(), &ErrorKind::InvalidArgument);
    let unknown = match engine
        .execute_prepared(&session, StmtId(u32::MAX), vec![ScalarParam::Int64(1)])
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected unknown id error"),
    };
    assert_eq!(unknown.kind(), &ErrorKind::InvalidArgument);
    engine.close_session(session).await;
}

#[tokio::test]
async fn prepared_cache_is_session_local() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session_a = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    let session_b = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session_a,
            "CREATE TABLE t (k INT, v VARCHAR(8)) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    engine
        .execute(&session_a, "INSERT INTO t VALUES (1, 'a')")
        .await
        .unwrap();

    let prepared = engine
        .prepare(&session_a, "SELECT v FROM t WHERE k = ?")
        .await
        .unwrap();
    let missing = match engine
        .execute_prepared(&session_b, prepared.id, vec![ScalarParam::Int64(1)])
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected session isolation error"),
    };
    assert_eq!(missing.kind(), &ErrorKind::InvalidArgument);

    // Same session can still execute after another session failed to see it.
    assert_eq!(
        strings(
            engine
                .execute_prepared(&session_a, prepared.id, vec![ScalarParam::Int64(1)])
                .await
                .unwrap(),
            0
        )
        .await,
        vec![Some("a".to_owned())]
    );
    engine.close_session(session_a).await;
    engine.close_session(session_b).await;
}

#[tokio::test]
async fn close_prepared_removes_cached_statement() {
    let engine = Engine::open();
    engine.execute_sql("CREATE DATABASE Shop").await.unwrap();
    let session = engine
        .open_session(root(), options(Some("Shop")))
        .await
        .unwrap();
    engine
        .execute(
            &session,
            "CREATE TABLE t (k INT) DUPLICATE KEY(k) DISTRIBUTED BY HASH(k) BUCKETS 1",
        )
        .await
        .unwrap();
    let prepared = engine
        .prepare(&session, "SELECT k FROM t WHERE k = ?")
        .await
        .unwrap();
    engine.close_prepared(&session, prepared.id).await.unwrap();
    let missing = match engine
        .execute_prepared(&session, prepared.id, vec![ScalarParam::Int64(1)])
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("expected unknown id after close_prepared"),
    };
    assert_eq!(missing.kind(), &ErrorKind::InvalidArgument);
    engine.close_session(session).await;
}
