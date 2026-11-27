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
