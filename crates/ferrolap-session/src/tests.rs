use std::future::pending;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Wake, Waker};

use arrow::array::Array;
use ferrolap_catalog::KeysType;
use ferrolap_protocol::{ClientInfo, IdentifierPolicyKind, SqlDialectKind};
use ferrolap_storage_api::{SnapshotOp, TableFormat, WriteOptions, WriteSource};
use futures::StreamExt;

use super::*;

#[test]
fn engine_names_the_datafusion_executor() {
    let engine = Engine::open();
    assert_eq!(engine.executor_name(), DataFusionExecutor::NAME);
    let table = Engine::duplicate_column_table(TableId(1), DbId(8), "T");
    assert_eq!(table.db_id, DbId(8));
    assert_eq!(table.name, "T");
    assert_eq!(table.keys_type, KeysType::DupKeys);
}

#[tokio::test]
async fn authenticate_and_open_session_never_succeed() {
    let engine = Engine::open();
    let cred = Credential {
        user: "root".to_owned(),
        password: String::new(),
        database: None,
    };
    let auth = engine.authenticate(&cred).await;
    assert!(auth.is_err());
    assert_eq!(auth.unwrap_err().kind(), &ErrorKind::AccessDenied);
    let opened = engine
        .open_session(
            Principal {
                user: "root".to_owned(),
            },
            SessionOptions {
                dialect: SqlDialectKind::MySql,
                ident_policy: IdentifierPolicyKind::MySql,
                client: ClientInfo {
                    user: "root".to_owned(),
                    host: "127.0.0.1".to_owned(),
                },
                initial_db: None,
            },
        )
        .await;
    assert!(opened.is_err());
    assert_eq!(opened.unwrap_err().kind(), &ErrorKind::Unsupported);
}
fn configured_engine(settings: &str) -> Engine {
    Engine::open_with_config(&Config::load_str(settings).unwrap()).unwrap()
}

async fn batch(result: QueryOutput) -> RecordBatch {
    let QueryOutput::Rows { mut stream, .. } = result else {
        panic!("expected SQL result rows");
    };
    let batch = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    batch
}

#[tokio::test]
async fn saturated_engine_times_out_next_statement_and_releases_slot() {
    let engine = configured_engine("[server]\nmax_concurrent_queries = 1\nqueue_timeout = '1s'");
    let busy = engine.open_embedded_session();
    let next = engine.open_embedded_session();
    let mut running = Box::pin(engine.run_query(&busy, |_| pending::<Result<()>>()));
    assert!(futures::poll!(&mut running).is_pending());
    let mut queued = Box::pin(next.execute_sql("CREATE DATABASE Next"));
    assert!(futures::poll!(&mut queued).is_pending());
    let error = queued.await.err().unwrap();
    assert_eq!(error.kind(), &ErrorKind::Timeout);
    assert!(error.message().contains("admission"));
    assert!(
        engine
            .catalog
            .database_by_name("Next")
            .await
            .unwrap()
            .is_none()
    );

    drop(running);
    assert!(engine.queries.lock().unwrap().is_empty());
    next.execute_sql("CREATE DATABASE Next").await.unwrap();
}

#[tokio::test]
async fn query_deadline_cancels_work_before_dropping_it() {
    struct AssertCancelled(CancellationToken);

    impl Drop for AssertCancelled {
        fn drop(&mut self) {
            assert!(self.0.is_cancelled());
        }
    }

    let engine = configured_engine(
        "[server]\nmax_concurrent_queries = 1\n[query]\nquery_timeout = '1s'\nmemory_limit = '45%'",
    );
    let session = engine.open_embedded_session();
    let error = engine
        .run_query(&session, |ctx| async move {
            assert_eq!(ctx.group, SchedulingGroupId::Default);
            assert_eq!(ctx.memory_limit_percent, Some(45));
            assert!(ctx.deadline.is_some());
            let _assert_cancelled_on_drop = AssertCancelled(ctx.cancel);
            pending::<Result<()>>().await
        })
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Timeout);
    assert!(error.message().contains("execution"));
    assert!(engine.queries.lock().unwrap().is_empty());
    assert_eq!(engine.query_slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn admission_deadline_wins_when_slot_becomes_available() {
    let engine = configured_engine("[server]\nmax_concurrent_queries = 1\nqueue_timeout = '1s'");
    let session = engine.open_embedded_session();
    let permit = engine.query_slots.try_acquire().unwrap();
    let mut queued = Box::pin(
        engine.run_query(&session, |_| -> std::future::Ready<Result<()>> {
            panic!("expired request must not start");
        }),
    );
    assert!(futures::poll!(&mut queued).is_pending());

    tokio::time::advance(engine.queue_timeout).await;
    drop(permit);
    let error = queued.await.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Timeout);
    assert!(error.message().contains("admission"));
    assert_eq!(engine.query_slots.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn execution_deadline_wins_when_work_becomes_ready() {
    let engine = configured_engine("[query]\nquery_timeout = '1s'");
    let session = engine.open_embedded_session();
    let (send, receive) = tokio::sync::oneshot::channel();
    let mut running = Box::pin(engine.run_query(&session, |_| async {
        receive.await.unwrap();
        Ok(())
    }));
    assert!(futures::poll!(&mut running).is_pending());

    tokio::time::advance(engine.query_timeout).await;
    send.send(()).unwrap();
    let error = running.await.unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Timeout);
    assert!(error.message().contains("execution"));
}

#[tokio::test]
async fn kill_query_allows_waker_to_reenter_registry() {
    struct RegistryWaker {
        engine: Arc<Engine>,
        reentered: AtomicBool,
    }

    impl Wake for RegistryWaker {
        fn wake(self: Arc<Self>) {
            // Use try_lock so the test can report contention without hanging.
            let reentered = self
                .engine
                .queries
                .try_lock()
                .is_ok_and(|queries| queries.len() == 1);
            self.reentered.store(reentered, Ordering::Relaxed);
        }
    }

    let engine = Arc::new(Engine::open());
    let session = engine.open_embedded_session();
    let mut running = std::pin::pin!(engine.run_query(&session, |_| pending::<Result<()>>()));
    let probe = Arc::new(RegistryWaker {
        engine: engine.clone(),
        reentered: AtomicBool::new(false),
    });
    let waker = Waker::from(probe.clone());
    assert!(
        running
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let id = *engine.queries.lock().unwrap().first_key_value().unwrap().0;

    session
        .execute_sql(&format!("KILL QUERY {id}"))
        .await
        .unwrap();
    assert!(probe.reentered.load(Ordering::Relaxed));
    let Poll::Ready(Err(error)) = futures::poll!(&mut running) else {
        panic!("expected immediate cancellation");
    };
    assert_eq!(error.kind(), &ErrorKind::Cancelled);
}

#[tokio::test]
async fn bare_kill_cancels_running_query_with_all_slots_occupied() {
    let engine = configured_engine("[server]\nmax_concurrent_queries = 1");
    let worker = engine.open_embedded_session();
    let observer = engine.open_embedded_session();
    let mut running = std::pin::pin!(engine.run_query(&worker, |_| pending::<Result<()>>()));
    assert!(futures::poll!(&mut running).is_pending());
    let id = *engine.queries.lock().unwrap().first_key_value().unwrap().0;

    observer.execute_sql(&format!("KILL {id}")).await.unwrap();
    let Poll::Ready(Err(error)) = futures::poll!(&mut running) else {
        panic!("expected immediate cancellation");
    };
    assert_eq!(error.kind(), &ErrorKind::Cancelled);
}

#[tokio::test]
async fn processlist_lists_idle_sessions_and_kill_cancels_running_query() {
    let engine = configured_engine("[server]\nmax_concurrent_queries = 1");
    let worker = engine.open_embedded_session();
    let observer = engine.open_embedded_session();
    let mut token = None;
    let mut running = Box::pin(engine.run_query(&worker, |ctx| {
        token = Some(ctx.cancel);
        pending::<Result<()>>()
    }));
    assert!(futures::poll!(&mut running).is_pending());

    let processes = batch(observer.execute_sql("SHOW PROCESSLIST").await.unwrap()).await;
    assert_eq!(processes.num_rows(), 2);
    let session_ids = processes
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let query_ids = processes
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let states = processes
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(session_ids.values().as_ref(), &[worker.id(), observer.id()]);
    assert!(query_ids.is_valid(0));
    assert!(query_ids.is_null(1));
    assert_eq!(states.value(0), "Running");
    assert_eq!(states.value(1), "Idle");

    let kill = format!("KILL QUERY {}", query_ids.value(0));
    observer.execute_sql(&kill).await.unwrap();
    let Poll::Ready(Err(error)) = futures::poll!(&mut running) else {
        panic!("expected immediate cancellation");
    };
    assert_eq!(error.kind(), &ErrorKind::Cancelled);
    drop(running);
    assert!(token.unwrap().is_cancelled());
    assert_eq!(engine.query_slots.available_permits(), 1);
    assert!(observer.execute_sql(&kill).await.is_err());

    drop(worker);
    let processes = batch(observer.execute_sql("SHOW PROCESSLIST").await.unwrap()).await;
    assert_eq!(processes.num_rows(), 1);
    assert!(processes.column(1).is_null(0));
}

#[tokio::test]
async fn embedded_ddl_uses_current_database_and_lists_catalog() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE `Db`").await.unwrap();
    let databases = batch(session.execute_sql("SHOW DATABASES").await.unwrap()).await;
    assert_eq!(
        databases
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "Db"
    );
    assert_eq!(
        session.execute_sql("USE db").await.err().unwrap().kind(),
        &ErrorKind::DatabaseNotFound
    );
    session.execute_sql("USE `Db`").await.unwrap();
    session
        .execute_sql("CREATE TABLE T (id INT)")
        .await
        .unwrap();
    let tables = batch(session.execute_sql("SHOW TABLES").await.unwrap()).await;
    assert_eq!(
        tables
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "T"
    );

    let other = engine.open_embedded_session();
    let error = other.execute_sql("SHOW TABLES").await.err().unwrap();
    assert_eq!(error.kind(), &ErrorKind::DatabaseNotFound);
    let error = other.execute_sql("DROP DATABASE Db").await.err().unwrap();
    assert_eq!(error.kind(), &ErrorKind::Internal);
    assert_eq!(
        error.message(),
        "database 'Db' is not empty; drop the tables first or use FORCE"
    );
    assert!(!error.retryable());
    session.execute_sql("DROP TABLE T").await.unwrap();
    other.execute_sql("DROP DATABASE Db").await.unwrap();
    assert!(
        engine
            .catalog
            .database_by_name("Db")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn truncate_commits_empty_snapshot_and_rejects_pretruncate_write() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT NOT NULL)")
        .await
        .unwrap();
    let db = engine.database("db").await.unwrap();
    let table = engine
        .catalog
        .table_by_name(db.id, "t")
        .await
        .unwrap()
        .unwrap();
    let handle = engine.format.open(&table, engine.objects.clone()).unwrap();
    let options = WriteOptions {
        expected_schema_version: table.schema_version,
        source: WriteSource::Insert,
        memory_quota: None,
        deadline: None,
    };
    let mut writer = handle.writer(TxnId(100), options.clone()).await.unwrap();
    let data = RecordBatch::try_from_iter([(
        "id",
        Arc::new(arrow::array::Int64Array::from(vec![7])) as _,
    )])
    .unwrap();
    writer.write(data).await.unwrap();
    let pending = writer.finish().await.unwrap();
    assert!(matches!(
        engine
            .committer
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap(),
        CommitOutcome::Committed(_)
    ));
    let result = batch(
        session
            .execute_sql("SELECT ID FROM t WHERE Id = 7")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(result.schema().field(0).name(), "ID");
    assert_eq!(
        result
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[7]
    );
    let stale = handle
        .writer(TxnId(101), options)
        .await
        .unwrap()
        .finish()
        .await
        .unwrap();

    session.execute_sql("TRUNCATE TABLE t").await.unwrap();
    let result = batch(
        session
            .execute_sql("SELECT COUNT(*) AS total FROM t")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        result
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        0
    );
    let raw = engine
        .metadata
        .get(table_head_key(table.id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    let head = decode_table_head(&raw).unwrap();
    assert_eq!(head.version.0, 2);
    assert_eq!(head.data_epoch, 1);
    let snapshot = handle.load_snapshot(&head).await.unwrap();
    assert_eq!(snapshot.snapshot.operation, SnapshotOp::Truncate);
    assert!(snapshot.snapshot.manifests.is_empty());
    let error = engine
        .committer
        .commit(table.id, stale, CommitExtras::default())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), &ErrorKind::Conflict);

    session
        .execute_sql("CREATE TABLE pk (id INT NOT NULL) PRIMARY KEY(id)")
        .await
        .unwrap();
    session.execute_sql("TRUNCATE TABLE pk").await.unwrap();
    session
        .execute_sql("TRUNCATE TABLE IF EXISTS absent")
        .await
        .unwrap();
}

#[tokio::test]
async fn unimplemented_sql_and_parser_stage_errors_are_preserved() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "INSERT INTO t VALUES (1)",
        "SHOW VARIABLES",
        "DESC t",
        "SHOW CREATE TABLE t",
    ] {
        let error = session.execute_sql(sql).await.err().unwrap();
        assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
    }
    for sql in [
        "UPDATE t SET a = 1",
        "DELETE FROM t",
        "INSERT OVERWRITE t SELECT 1",
        "ALTER TABLE t ADD COLUMN a INT",
    ] {
        let expected = parse_statements(sql).unwrap_err();
        let error = session.execute_sql(sql).await.err().unwrap();
        assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
        assert_eq!(error.message(), expected.message());
    }
}

#[tokio::test]
async fn select_and_explain_use_mem_catalog() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Sales").await.unwrap();
    session.execute_sql("USE Sales").await.unwrap();
    session
        .execute_sql("CREATE TABLE Orders (OrderId INT)")
        .await
        .unwrap();

    let QueryOutput::Rows { schema, stream } = session
        .execute_sql("SELECT `orderID` FROM Orders")
        .await
        .unwrap()
    else {
        panic!("expected SELECT rows");
    };
    assert_eq!(schema.field(0).name(), "orderID");
    assert_eq!(
        stream
            .map(|result| result.unwrap().num_rows())
            .fold(0, |total, rows| std::future::ready(total + rows))
            .await,
        0
    );

    for sql in [
        "SELECT OrderId FROM orders",
        "SELECT OrderId FROM sales.Orders",
    ] {
        let error = session.execute_sql(sql).await.err().unwrap();
        assert!(
            matches!(
                error.kind(),
                ErrorKind::TableNotFound | ErrorKind::DatabaseNotFound
            ),
            "{sql}: {error}"
        );
    }
    for sql in [
        "EXPLAIN SELECT ORDERID FROM Sales.Orders",
        "EXPLAIN ANALYZE SELECT ORDERID FROM Sales.Orders",
    ] {
        let result = batch(session.execute_sql(sql).await.unwrap()).await;
        assert!(result.num_rows() > 0);
        assert_eq!(result.schema().field(1).name(), "plan");
    }
}

#[tokio::test]
async fn select_binds_aliases_ctes_subqueries_and_join_columns() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    session.execute_sql("USE Db").await.unwrap();
    session
        .execute_sql("CREATE TABLE A (Id INT)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE TABLE B (iD INT)")
        .await
        .unwrap();

    for (sql, name) in [
        ("SELECT AlIAS.ID FROM A AS Alias", "ID"),
        (
            "WITH MyRows AS (SELECT id FROM A) SELECT MYROWS.ID FROM myrows",
            "ID",
        ),
        (
            "SELECT Res.id FROM (SELECT Id FROM A) AS res WHERE res.ID > 0",
            "id",
        ),
        ("SELECT id FROM A JOIN B USING (ID)", "id"),
        ("SELECT * FROM A NATURAL JOIN B", "Id"),
        (
            "SELECT Id AS Label FROM A GROUP BY Id HAVING label > 0 ORDER BY LABEL",
            "Label",
        ),
        (
            "SELECT Id FROM A AS a WHERE EXISTS (SELECT 1 FROM B AS b WHERE b.id = A.ID)",
            "Id",
        ),
    ] {
        let QueryOutput::Rows { schema, .. } = session
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
        else {
            panic!("expected rows for {sql}");
        };
        assert_eq!(schema.fields().len(), 1, "{sql}");
        assert_eq!(schema.field(0).name(), name, "{sql}");
    }
    let total = batch(session.execute_sql(
        "WITH RECURSIVE Items (Step) AS (SELECT 1 UNION ALL SELECT step + 1 FROM items WHERE STEP < 3) \
         SELECT SUM(step) AS Total FROM ITEMS",
    ).await.unwrap()).await;
    assert_eq!(
        total
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0),
        6
    );
    let error = session
        .execute_sql("SELECT ID FROM A CROSS JOIN B")
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), &ErrorKind::AmbiguousColumn);
}

#[tokio::test]
async fn select_rejects_unimplemented_table_models_by_phase() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    for ddl in [
        "CREATE TABLE pk (id INT NOT NULL) PRIMARY KEY (id) PROPERTIES ('orientation'='column')",
        "CREATE TABLE uk (id INT) UNIQUE KEY (id) PROPERTIES ('orientation'='column')",
        "CREATE TABLE row_table (id INT) PROPERTIES ('orientation'='row')",
        "CREATE TABLE hybrid_table (id INT) PROPERTIES ('orientation'='hybrid')",
    ] {
        session.execute_sql(ddl).await.unwrap();
    }
    for name in ["pk", "uk", "row_table", "hybrid_table"] {
        let error = session
            .execute_sql(&format!("SELECT * FROM {name}"))
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), &ErrorKind::Unsupported);
        if name == "hybrid_table" {
            assert_eq!(
                error.message(),
                "orientation=hybrid is not implemented; hybrid is phase 2 and must be declared explicitly"
            );
        } else {
            assert!(error.message().contains("phase 1"), "{error}");
        }
    }
}

#[tokio::test]
async fn select_reports_memory_pool_exhaustion() {
    let mut engine = Engine::open();
    engine.executor = DataFusionExecutor::with_memory_limit(1024);
    let session = engine.open_embedded_session();
    let error = session
        .execute_sql("SELECT n FROM generate_series(1, 512) AS numbers(n)")
        .await
        .err()
        .expect("query should exhaust its memory pool");
    assert_eq!(error.kind(), &ErrorKind::ResourceExhausted, "{error}");
    assert!(error.message().contains("fair(pool_size:"), "{error}");
    assert_eq!(
        batch(session.execute_sql("SELECT 1").await.unwrap())
            .await
            .num_rows(),
        1
    );
}

#[tokio::test]
async fn group_by_prefers_input_columns_and_falls_back_to_projection_aliases() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE db").await.unwrap();
    session.execute_sql("USE db").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (A BIGINT NOT NULL, B BIGINT NOT NULL)")
        .await
        .unwrap();
    let db = engine.database("db").await.unwrap();
    let table = engine
        .catalog
        .table_by_name(db.id, "t")
        .await
        .unwrap()
        .unwrap();
    let handle = engine.format.open(&table, engine.objects.clone()).unwrap();
    let options = WriteOptions {
        expected_schema_version: table.schema_version,
        source: WriteSource::Insert,
        memory_quota: None,
        deadline: None,
    };
    let mut writer = handle.writer(TxnId(100), options).await.unwrap();
    let data = RecordBatch::try_from_iter([
        (
            "A",
            Arc::new(arrow::array::Int64Array::from(vec![1, 1, 3])) as _,
        ),
        (
            "B",
            Arc::new(arrow::array::Int64Array::from(vec![4, 5, 6])) as _,
        ),
    ])
    .unwrap();
    writer.write(data).await.unwrap();
    let pending = writer.finish().await.unwrap();
    assert!(matches!(
        engine
            .committer
            .commit(table.id, pending, CommitExtras::default())
            .await
            .unwrap(),
        CommitOutcome::Committed(_)
    ));

    for (sql, expected) in [
        ("SELECT COUNT(*) AS a FROM t GROUP BY a ORDER BY a", [1, 2]),
        ("SELECT A+1 AS grp FROM t GROUP BY GRP ORDER BY grp", [2, 4]),
    ] {
        let QueryOutput::Rows { mut stream, .. } = session.execute_sql(sql).await.unwrap() else {
            panic!("expected grouped rows");
        };
        let mut values = Vec::new();
        while let Some(result) = stream.next().await {
            let result = result.unwrap();
            values.extend_from_slice(
                result
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        assert_eq!(values, expected, "{sql}");
    }
}

#[tokio::test]
async fn select_binds_table_function_alias_and_explicit_column_alias() {
    let engine = Engine::open();
    let result = batch(
        engine
            .execute_sql("SELECT NUMBERS.N FROM generate_series(1, 3) AS numbers(n)")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(result.schema().field(0).name(), "N");
    assert_eq!(result.num_rows(), 3);
}

#[tokio::test]
async fn select_binds_table_function_alias_and_default_column() {
    let engine = Engine::open();
    let result = batch(
        engine
            .execute_sql("SELECT NUMBERS.value FROM generate_series(1, 3) AS numbers")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(result.schema().field(0).name(), "value");
    assert_eq!(result.num_rows(), 3);
}

#[tokio::test]
async fn group_by_prefers_table_function_default_column_over_projection_alias() {
    let engine = Engine::open();
    let QueryOutput::Rows { mut stream, .. } = engine
        .execute_sql(
            "SELECT 1 AS VALUE, COUNT(*) AS n FROM generate_series(1, 3) AS numbers GROUP BY VALUE",
        )
        .await
        .unwrap()
    else {
        panic!("expected grouped rows");
    };
    let mut groups = 0;
    while let Some(result) = stream.next().await {
        let result = result.unwrap();
        let counts = result
            .column(1)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert!(counts.iter().all(|count| count == Some(1)));
        groups += result.num_rows();
    }
    assert_eq!(groups, 3);
}

#[tokio::test]
async fn unconsumed_select_results_hold_shared_memory_until_dropped() {
    let mut engine = Engine::open();
    engine.executor = DataFusionExecutor::with_memory_limit(96 * 1024);
    let sql = "SELECT n FROM generate_series(1, 8192) AS numbers(n)";
    let first = engine.execute_sql(sql).await.unwrap();
    let error = engine.execute_sql(sql).await.err().unwrap();
    assert_eq!(error.kind(), &ErrorKind::ResourceExhausted, "{error}");
    drop(first);
    assert_eq!(
        batch(engine.execute_sql(sql).await.unwrap())
            .await
            .num_rows(),
        8192
    );
}
