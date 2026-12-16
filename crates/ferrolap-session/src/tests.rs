use std::future::pending;
use std::sync::atomic::AtomicBool;
use std::task::{Context, Wake, Waker};

use arrow::array::Array;
use ferrolap_catalog::KeysType;
use ferrolap_storage_api::{SnapshotOp, WriteOptions, WriteSource};
use futures::StreamExt;

use super::*;

#[test]
fn storage_cache_config_sizes_the_datafusion_metadata_cache() {
    let config = Config::load_str(
        "[storage.cache]\nsnapshot_cache_entries = 7\nmetadata_cache_size = \"3MB\"\n",
    )
    .unwrap();
    let engine = Engine::open_with_config(&config).unwrap();
    assert_eq!(engine.executor.metadata_cache_limit(), 3 << 20);
    // Q6b：命中计数的元数据缓存与 RuntimeEnv 中的是同一实例，容量相同。
    assert_eq!(
        engine.metadata_cache_metrics(),
        MetadataCacheMetrics {
            capacity_bytes: 3 << 20,
            ..MetadataCacheMetrics::default()
        }
    );
    assert_eq!(
        engine.snapshot_cache_metrics(),
        SnapshotCacheMetrics {
            hits: 0,
            misses: 0,
            entries: 0,
            capacity: 7,
        }
    );
    let engine = Engine::open_with_config(&Config::default()).unwrap();
    assert_eq!(engine.executor.metadata_cache_limit(), 512 << 20);
    assert_eq!(engine.metadata_cache_metrics().capacity_bytes, 512 << 20);
    assert_eq!(engine.snapshot_cache_metrics().capacity, 1024);
    let engine = Engine::open();
    assert_eq!(engine.snapshot_cache_metrics().capacity, 1024);
    let bad = Config::load_str("[storage.cache]\nmetadata_cache_size = \"x\"\n").unwrap();
    assert_eq!(
        Engine::open_with_config(&bad).err().unwrap().kind(),
        &ErrorKind::InvalidArgument
    );
}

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
async fn authenticate_checks_configured_accounts() {
    // Default configuration: only the implicit root with an empty password.
    let engine = Engine::open();
    let wire = |user: &str, password: &str| Credential {
        user: user.to_owned(),
        plugin: "mysql_native_password".to_owned(),
        scramble: b"0123456789abcdefghij".to_vec(),
        auth_data: crate::auth::native_password_response(password, b"0123456789abcdefghij"),
        ..Credential::default()
    };
    assert_eq!(
        engine.authenticate(&wire("root", "")).await.unwrap().user,
        "root"
    );
    for (user, password) in [("root", "x"), ("ghost", "")] {
        let err = engine
            .authenticate(&wire(user, password))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::AccessDenied);
    }

    let engine = configured_engine(
        "[[auth.users]]\nname = \"root\"\npassword_sha1 = \"*2470C0C06DEE42FD1618BB99005ADCA2EC9D1E19\"\n",
    );
    assert_eq!(
        engine
            .authenticate(&wire("root", "password"))
            .await
            .unwrap()
            .user,
        "root"
    );
    let err = engine.authenticate(&wire("root", "")).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::AccessDenied);
}

#[test]
fn invalid_password_hash_refuses_to_open() {
    let config =
        Config::load_str("[[auth.users]]\nname = \"root\"\npassword_sha1 = \"abc\"\n").unwrap();
    let err = Engine::open_with_config(&config).err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument);
}

fn configured_engine(settings: &str) -> Engine {
    Engine::open_with_config(&Config::load_str(settings).unwrap()).unwrap()
}

pub(super) async fn batch(result: QueryOutput) -> RecordBatch {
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
        "UPDATE t SET a = 1",
        "DELETE FROM t",
        "INSERT OVERWRITE t SELECT 1",
        "ALTER TABLE t RENAME TO u",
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
        } else if name == "pk" || name == "uk" {
            assert!(
                error
                    .message()
                    .contains("column orientation with primary key")
                    || error.message().contains("unique key"),
                "{error}"
            );
        } else {
            assert!(
                error.message().contains("not implemented for queries")
                    || error.message().contains("phase 1"),
                "{error}"
            );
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
    // 统一消息，不回显内存池名和字节数。
    assert_eq!(error.message(), "query memory limit exceeded", "{error}");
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

async fn insert_fixture(engine: &Engine) -> EmbeddedSession<'_> {
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL, Note VARCHAR(30))",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    session
}

async fn affected(session: &EmbeddedSession<'_>, sql: &str) -> u64 {
    let QueryOutput::Affected {
        rows,
        last_insert_id: None,
        warnings: 0,
    } = session.execute_sql(sql).await.unwrap()
    else {
        panic!("expected affected rows for {sql}");
    };
    rows
}

async fn table_count(session: &EmbeddedSession<'_>) -> i64 {
    let result = batch(session.execute_sql("SELECT count(*) FROM T").await.unwrap()).await;
    result
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn insert_select_uses_current_session_system_variables() {
    let engine = Engine::open();
    let session = insert_fixture(&engine).await;
    session
        .execute_sql("SET SESSION wait_timeout = 42")
        .await
        .unwrap();
    assert_eq!(
        affected(
            &session,
            "INSERT INTO T SELECT @@SESSION.wait_timeout, @@GLOBAL.version_comment",
        )
        .await,
        1
    );
    let result = batch(
        session
            .execute_sql("SELECT CAST(Id AS BIGINT), Note FROM T")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&result, 0), 42);
    assert_eq!(text_at(&result, 1, 0), Some("Ferrolap"));
}

#[tokio::test]
async fn insert_values_and_select_publish_rows_then_truncate_and_reinsert() {
    let engine = Engine::open();
    let session = insert_fixture(&engine).await;
    assert_eq!(
        affected(&session, "INSERT INTO T VALUES (1, 'one')").await,
        1
    );
    assert_eq!(
        affected(
            &session,
            "INSERT INTO T (nOtE, ID) VALUES ('two', 2), ('three', 3)"
        )
        .await,
        2
    );
    assert_eq!(affected(&session, "INSERT INTO T (id) VALUES (4)").await, 1);
    assert_eq!(
        affected(
            &session,
            "INSERT INTO Db.T (iD, note) SELECT ID + 10, NOTE FROM T"
        )
        .await,
        4
    );
    assert_eq!(
        affected(&session, "INSERT INTO T SELECT * FROM T WHERE Id < 0").await,
        0
    );
    assert_eq!(table_count(&session).await, 8);
    let result = batch(
        session
            .execute_sql("SELECT Id, Note FROM T ORDER BY id")
            .await
            .unwrap(),
    )
    .await;
    let ids = result
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int32Array>()
        .unwrap();
    let notes = result
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.values().as_ref(), &[1, 2, 3, 4, 11, 12, 13, 14]);
    assert_eq!(
        notes.iter().collect::<Vec<_>>(),
        [
            Some("one"),
            Some("two"),
            Some("three"),
            None,
            Some("one"),
            Some("two"),
            Some("three"),
            None,
        ]
    );
    session.execute_sql("TRUNCATE TABLE T").await.unwrap();
    assert_eq!(table_count(&session).await, 0);
    assert_eq!(affected(&session, "INSERT INTO T (ID) SELECT 99").await, 1);
    assert_eq!(table_count(&session).await, 1);
    assert_eq!(
        session
            .execute_sql("INSERT INTO t VALUES (1, NULL)")
            .await
            .err()
            .unwrap()
            .kind(),
        &ErrorKind::TableNotFound,
    );
    let fresh = engine.open_embedded_session();
    assert_eq!(
        affected(&fresh, "INSERT INTO Db.T (ID) VALUES (100)").await,
        1
    );
}

#[tokio::test]
async fn insert_errors_abort_the_whole_statement() {
    use ferrolap_catalog::{TxnManager, TxnState};
    let engine = Engine::open();
    let session = insert_fixture(&engine).await;
    for (i, sql) in [
        "INSERT INTO T (id) VALUES ('1'), ('bad integer')",
        "INSERT INTO T (id) VALUES (1), (NULL)",
        "INSERT INTO T (note) VALUES ('missing id')",
        "INSERT INTO T VALUES (1)",
        "INSERT INTO T (id) SELECT 1, 2",
        "INSERT INTO T (id, ID) VALUES (1, 2)",
        "INSERT INTO T VALUES (1, NULL), (2)",
        "INSERT INTO T (id) VALUES (1), ('mixed bad integer')",
    ]
    .into_iter()
    .enumerate()
    {
        let error = session
            .execute_sql(sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("expected failure: {sql}"));
        if i == 1 || i == 2 {
            assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
        }
        let txn = engine
            .transactions
            .get(TxnId(i as u64 + 1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(txn.state, TxnState::Aborted, "{sql}");
        assert_eq!(table_count(&session).await, 0, "{sql}");
    }
}

#[tokio::test]
async fn insert_write_gate_preserves_ddl_and_existing_query_rejections() {
    use ferrolap_catalog::{MetaOp, TxnManager, encode_table_meta, table_key};
    use ferrolap_storage_api::PHASE0_PK_UNIQUE_WRITE;
    let engine = Engine::open();
    let session = insert_fixture(&engine).await;
    for (name, ddl, phase) in [
        (
            "Pk",
            "CREATE TABLE Pk (id INT NOT NULL) PRIMARY KEY (id) PROPERTIES ('orientation'='column')",
            1,
        ),
        (
            "Uni",
            "CREATE TABLE Uni (id INT NOT NULL) UNIQUE KEY (id) PROPERTIES ('orientation'='column')",
            1,
        ),
        (
            "RowT",
            "CREATE TABLE RowT (id INT) PROPERTIES ('orientation'='row')",
            1,
        ),
        (
            "HybridT",
            "CREATE TABLE HybridT (id INT) PROPERTIES ('orientation'='hybrid')",
            2,
        ),
        ("MetadataPk", "CREATE TABLE MetadataPk (id INT)", 1),
    ] {
        session.execute_sql(ddl).await.unwrap();
        let db = engine.database("Db").await.unwrap();
        let mut table = engine
            .catalog
            .table_by_name(db.id, name)
            .await
            .unwrap()
            .unwrap();
        if name == "MetadataPk" {
            table.primary_key.push(table.columns[0].id);
            engine
                .metadata
                .write_batch(vec![MetaOp::Put {
                    key: table_key(table.id),
                    value: encode_table_meta(&table).unwrap().into(),
                }])
                .await
                .unwrap();
        }
        let key = table_head_key(table.id);
        let head = engine
            .metadata
            .get(key.as_slice(), ReadOptions::default())
            .await
            .unwrap();
        let expected = ferrolap_storage_api::ensure_table_write(&table)
            .unwrap_err()
            .message()
            .to_owned();
        if phase == 2 {
            assert!(expected.contains("phase 2"), "{expected}");
        } else if name == "Pk" || name == "Uni" {
            assert!(
                expected.contains("column orientation with primary key")
                    || expected.contains("unique key"),
                "{expected}"
            );
        } else {
            assert!(
                expected.contains("phase 1") || expected.contains(PHASE0_PK_UNIQUE_WRITE),
                "{expected}"
            );
        }
        for input in ["VALUES (1)", "SELECT 1"] {
            let error = session
                .execute_sql(&format!("INSERT INTO {name} {input}"))
                .await
                .err()
                .unwrap();
            assert_eq!(error.kind(), &ErrorKind::Unsupported);
            assert_eq!(error.message(), expected);
        }
        assert_eq!(
            engine
                .metadata
                .get(key.as_slice(), ReadOptions::default())
                .await
                .unwrap(),
            head
        );
        assert!(engine.transactions.get(TxnId(1)).await.unwrap().is_none());
        let error = session
            .execute_sql(&format!("SELECT * FROM {name}"))
            .await
            .err()
            .unwrap();
        assert_eq!(error.kind(), &ErrorKind::Unsupported);
        // P4 uses the same hybrid message as the write gate.
        if phase == 1 {
            assert_ne!(error.message(), expected);
        }
        let tables = batch(session.execute_sql("SHOW TABLES").await.unwrap()).await;
        assert!(
            tables
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .any(|value| value == Some(name))
        );
        session
            .execute_sql(&format!("TRUNCATE TABLE {name}"))
            .await
            .unwrap();
        session
            .execute_sql(&format!("DROP TABLE {name}"))
            .await
            .unwrap();
    }
    session
        .execute_sql("CREATE TABLE R (id INT) PROPERTIES ('orientation'='row')")
        .await
        .unwrap();
    let error = session
        .execute_sql("INSERT INTO T (id) SELECT id FROM R")
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), &ErrorKind::Unsupported);
    assert!(
        error.message().contains("table queries")
            || error.message().contains("not implemented for queries"),
        "{error}"
    );
}

#[tokio::test(start_paused = true)]
async fn insert_admission_uses_load_slots_and_select_also_uses_query_slots() {
    use ferrolap_catalog::TxnManager;

    let engine = configured_engine(
        "[server]\nmax_concurrent_loads = 1\nmax_concurrent_queries = 1\nqueue_timeout = '1s'",
    );
    let session = insert_fixture(&engine).await;
    let query = engine.query_slots.try_acquire().unwrap();
    let load = engine.load_slots.try_acquire().unwrap();
    for sql in [
        "INSERT INTO T (id) VALUES (1)",
        "INSERT INTO T (id) WITH c AS (SELECT 1) (VALUES (4))",
        "INSERT INTO T (id) SELECT 1",
    ] {
        let start = Instant::now();
        let mut insert = Box::pin(session.execute_sql(sql));
        let std::task::Poll::Ready(result) = futures::poll!(&mut insert) else {
            panic!("INSERT waited for a full load slot");
        };
        let error = result.err().unwrap();
        assert_eq!(error.kind(), &ErrorKind::ResourceExhausted);
        assert!(error.message().contains("max_concurrent_loads"));
        assert!(start.elapsed() < engine.queue_timeout / 10);
    }
    assert!(engine.transactions.get(TxnId(1)).await.unwrap().is_none());
    drop(load);

    let start = Instant::now();
    let mut queued = Box::pin(session.execute_sql("INSERT INTO T (id) SELECT 3"));
    assert!(futures::poll!(&mut queued).is_pending());
    assert_eq!(engine.load_slots.available_permits(), 0);
    assert!(engine.transactions.get(TxnId(1)).await.unwrap().is_none());
    assert_eq!(queued.await.err().unwrap().kind(), &ErrorKind::Timeout);
    assert!(start.elapsed() >= engine.queue_timeout);
    assert_eq!(engine.load_slots.available_permits(), 1);
    assert!(engine.transactions.get(TxnId(1)).await.unwrap().is_none());
    for sql in [
        "INSERT INTO T (id) VALUES (2)",
        "INSERT INTO T (id) WITH c AS (SELECT 1) VALUES (4)",
        "INSERT INTO T (id) WITH c AS (SELECT 1) (VALUES (5))",
        "INSERT INTO T (id) WITH c AS (SELECT 1) ((WITH d AS (SELECT 2) (VALUES (6))))",
    ] {
        assert_eq!(affected(&session, sql).await, 1);
    }
    assert_eq!(engine.query_slots.available_permits(), 0);

    let mut queued = Box::pin(
        session.execute_sql("INSERT INTO T (id) WITH c AS (SELECT 3) ((SELECT * FROM c))"),
    );
    assert!(futures::poll!(&mut queued).is_pending());
    drop(queued);
    assert_eq!(engine.load_slots.available_permits(), 1);

    let mut queued = Box::pin(session.execute_sql("INSERT INTO T (id) SELECT 3"));
    assert!(futures::poll!(&mut queued).is_pending());
    drop(query);
    let QueryOutput::Affected { rows, .. } = queued.await.unwrap() else {
        panic!("expected affected rows");
    };
    assert_eq!(rows, 1);
    assert_eq!(engine.load_slots.available_permits(), 1);
    assert_eq!(engine.query_slots.available_permits(), 1);
    assert_eq!(table_count(&session).await, 5);
}

#[tokio::test(start_paused = true)]
async fn running_insert_is_visible_and_aborts_on_kill_timeout_or_drop() {
    use ferrolap_catalog::{TxnManager, TxnState};

    let engine = configured_engine(
        "[server]\nmax_concurrent_queries = 1\nmax_concurrent_loads = 1\n[query]\nquery_timeout = '1s'",
    );
    let session = insert_fixture(&engine).await;
    let control = engine.open_embedded_session();
    let sql = "INSERT INTO T (ID) SELECT n FROM generate_series(1, 1000000) AS numbers(n) ORDER BY n DESC";
    for (id, failure) in [
        (1, Some(ErrorKind::Cancelled)),
        (2, Some(ErrorKind::Timeout)),
        (3, None),
    ] {
        let mut running = Box::pin(session.execute_sql(sql));
        assert!(futures::poll!(&mut running).is_pending());
        assert_eq!(
            engine
                .transactions
                .get(TxnId(id))
                .await
                .unwrap()
                .unwrap()
                .state,
            TxnState::Prepare
        );
        let processes = batch(control.execute_sql("SHOW PROCESSLIST").await.unwrap()).await;
        let query_id = processes
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0);
        assert_eq!(engine.load_slots.available_permits(), 0);
        assert_eq!(engine.query_slots.available_permits(), 0);

        if let Some(kind) = failure {
            if kind == ErrorKind::Cancelled {
                control
                    .execute_sql(&format!("KILL QUERY {query_id}"))
                    .await
                    .unwrap();
            } else {
                tokio::time::advance(engine.query_timeout).await;
            }
            assert_eq!(running.await.err().unwrap().kind(), &kind);
        } else {
            drop(running);
            timeout_at(Instant::now() + engine.query_timeout, async {
                while engine
                    .transactions
                    .get(TxnId(id))
                    .await
                    .unwrap()
                    .unwrap()
                    .state
                    == TxnState::Prepare
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(
            engine
                .transactions
                .get(TxnId(id))
                .await
                .unwrap()
                .unwrap()
                .state,
            TxnState::Aborted
        );
        assert_eq!(engine.load_slots.available_permits(), 1);
        assert_eq!(engine.query_slots.available_permits(), 1);
        assert_eq!(table_count(&session).await, 0);
    }
}

async fn insert_head(engine: &Engine) -> (TableId, ferrolap_storage_api::TableHead) {
    let database = engine.database("Db").await.unwrap();
    let table = engine
        .catalog
        .table_by_name(database.id, "T")
        .await
        .unwrap()
        .unwrap();
    let head = engine
        .metadata
        .get(table_head_key(table.id).as_slice(), ReadOptions::default())
        .await
        .unwrap()
        .unwrap();
    (table.id, decode_table_head(&head).unwrap())
}

async fn assert_insert_aborted(engine: &Engine) {
    use ferrolap_catalog::{KeyRange, TxnManager, TxnState};

    assert_eq!(
        engine
            .transactions
            .get(TxnId(1))
            .await
            .unwrap()
            .unwrap()
            .state,
        TxnState::Aborted
    );
    let running = engine
        .metadata
        .list(KeyRange::prefix(b"x/run/"), 1, None, ReadOptions::default())
        .await
        .unwrap();
    assert!(running.pairs.is_empty());
}

#[test]
fn dropped_insert_aborts_before_runtime_shutdown() {
    use ferrolap_catalog::{TxnManager, TxnState};

    let engine = Engine::open();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let head = runtime.block_on(async {
        let session = insert_fixture(&engine).await;
        let head = insert_head(&engine).await;
        let mut insert = Box::pin(session.execute_sql(
            "INSERT INTO T (Id) SELECT n FROM generate_series(1, 1000000) AS numbers(n) ORDER BY n DESC",
        ));
        assert!(futures::poll!(&mut insert).is_pending());
        assert_eq!(
            engine.transactions.get(TxnId(1)).await.unwrap().unwrap().state,
            TxnState::Prepare
        );
        drop(insert);
        head
    });
    drop(runtime);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        assert_insert_aborted(&engine).await;
        assert_eq!(insert_head(&engine).await, head);
        let session = engine.open_embedded_session();
        assert_eq!(
            affected(&session, "INSERT INTO Db.T (Id) VALUES (1)").await,
            1
        );
    });
}

#[tokio::test(start_paused = true)]
async fn insert_publish_rejects_kill_during_commit() {
    let mut engine = configured_engine("[query]\nquery_timeout = '1s'");
    engine.before_insert_publish = Some(|engine, query_id| {
        std::thread::scope(|scope| {
            scope
                .spawn(|| engine.kill_query(query_id).unwrap())
                .join()
                .unwrap();
        });
    });
    let session = insert_fixture(&engine).await;
    let head = insert_head(&engine).await;
    let result = session.execute_sql("INSERT INTO T (Id) VALUES (1)").await;
    assert_eq!(result.err().unwrap().kind(), &ErrorKind::Cancelled);
    assert_insert_aborted(&engine).await;
    assert_eq!(insert_head(&engine).await, head);
}

#[tokio::test(start_paused = true)]
async fn insert_publish_rejects_deadline_crossed_during_commit() {
    use futures::FutureExt;

    let mut engine = configured_engine("[query]\nquery_timeout = '1s'");
    engine.before_insert_publish = Some(|engine, _| {
        // Advance the paused clock without yielding the INSERT's current poll.
        assert!(
            tokio::time::advance(engine.query_timeout)
                .now_or_never()
                .is_none()
        );
    });
    let session = insert_fixture(&engine).await;
    let head = insert_head(&engine).await;
    let result = session.execute_sql("INSERT INTO T (Id) VALUES (1)").await;
    assert_eq!(result.err().unwrap().kind(), &ErrorKind::Timeout);
    assert_insert_aborted(&engine).await;
    assert_eq!(insert_head(&engine).await, head);
}

#[tokio::test(start_paused = true)]
async fn insert_publish_keeps_success_when_killed_after_batch_applies() {
    use ferrolap_catalog::{KeyRange, TxnManager, TxnState, WatchStart};

    struct KillOnHeadChange {
        engine: std::sync::Weak<Engine>,
        killed: AtomicBool,
    }

    impl Wake for KillOnHeadChange {
        fn wake(self: Arc<Self>) {
            let engine = self.engine.upgrade().unwrap();
            let query_id = *engine.queries.lock().unwrap().keys().next().unwrap();
            engine.kill_query(query_id).unwrap();
            self.killed.store(true, Ordering::Relaxed);
        }
    }

    let engine = Arc::new(Engine::open());
    let session = insert_fixture(&engine).await;
    let (table, head) = insert_head(&engine).await;
    let mut watch = engine
        .metadata
        .watch(
            KeyRange::prefix(table_head_key(table).as_slice()),
            WatchStart::Now,
        )
        .await
        .unwrap();
    let observer = Arc::new(KillOnHeadChange {
        engine: Arc::downgrade(&engine),
        killed: AtomicBool::new(false),
    });
    let waker = Waker::from(observer.clone());
    assert!(
        watch
            .as_mut()
            .poll_next(&mut Context::from_waker(&waker))
            .is_pending()
    );

    assert_eq!(affected(&session, "INSERT INTO T (Id) VALUES (1)").await, 1);
    assert!(observer.killed.load(Ordering::Relaxed));
    assert_eq!(
        engine
            .transactions
            .get(TxnId(1))
            .await
            .unwrap()
            .unwrap()
            .state,
        TxnState::Visible
    );
    assert_eq!(insert_head(&engine).await.1.version.0, head.version.0 + 1);
    assert_eq!(table_count(&session).await, 1);
}

pub(super) fn text_at(result: &RecordBatch, column: usize, row: usize) -> Option<&str> {
    let values = result
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (!values.is_null(row)).then(|| values.value(row))
}

fn integer_at(result: &RecordBatch, column: usize) -> i64 {
    result
        .column(column)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn describe_and_show_columns_use_exact_catalog_names() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    session.execute_sql("USE Db").await.unwrap();
    session.execute_sql(
        "CREATE TABLE Orders (Id INT NOT NULL COMMENT 'customer''s id', Label VARCHAR(20)) UNIQUE KEY(Id)",
    ).await.unwrap();
    for sql in [
        "DESC Orders",
        "DESCRIBE Db.Orders",
        "SHOW COLUMNS FROM Orders",
    ] {
        let result = batch(session.execute_sql(sql).await.unwrap()).await;
        assert_eq!(
            result
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["Field", "Type", "Null", "Key", "Default", "Extra"]
        );
        assert_eq!(result.num_rows(), 2);
        assert_eq!(
            (0..6).map(|i| text_at(&result, i, 0)).collect::<Vec<_>>(),
            [
                Some("Id"),
                Some("INT"),
                Some("NO"),
                Some("UNI"),
                None,
                Some("")
            ]
        );
        assert_eq!(
            (0..6).map(|i| text_at(&result, i, 1)).collect::<Vec<_>>(),
            [
                Some("Label"),
                Some("VARCHAR(20)"),
                Some("YES"),
                Some(""),
                None,
                Some("")
            ]
        );
    }
    let result = batch(
        session
            .execute_sql("SHOW FULL COLUMNS FROM Db.Orders")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        result
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        [
            "Field",
            "Type",
            "Collation",
            "Null",
            "Key",
            "Default",
            "Extra",
            "Privileges",
            "Comment"
        ]
    );
    assert_eq!(text_at(&result, 2, 0), None);
    assert_eq!(text_at(&result, 7, 0), Some(""));
    assert_eq!(text_at(&result, 8, 0), Some("customer's id"));
    for sql in [
        "DESC orders",
        "SHOW FULL COLUMNS FROM orders",
        "SHOW CREATE TABLE orders",
    ] {
        assert_eq!(
            session.execute_sql(sql).await.err().unwrap().kind(),
            &ErrorKind::TableNotFound
        );
    }
    let other = engine.open_embedded_session();
    assert_eq!(
        other.execute_sql("DESC Orders").await.err().unwrap().kind(),
        &ErrorKind::DatabaseNotFound
    );
    assert_eq!(
        other
            .execute_sql("DESC db.Orders")
            .await
            .err()
            .unwrap()
            .kind(),
        &ErrorKind::DatabaseNotFound
    );
}

#[tokio::test]
async fn show_create_round_trips_table_models_and_distribution() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE Original")
        .await
        .unwrap();
    session.execute_sql("CREATE DATABASE Copy").await.unwrap();
    let original = engine.database("Original").await.unwrap().id;
    let copy = engine.database("Copy").await.unwrap().id;
    for (name, definition, key, distribution, orientation) in [
        (
            "Implicit",
            "(a INT, b VARCHAR(8), c DATE, d JSON)",
            "DUPLICATE KEY (`a`, `b`, `c`)",
            "RANDOM",
            "column",
        ),
        (
            "Explicit",
            "(a INT NOT NULL, b DECIMAL(20,2), `odd``name` VARBINARY COMMENT 'it''s \\ raw') DUPLICATE KEY(a) DISTRIBUTED BY HASH(b,a) BUCKETS 7 PROPERTIES ('orientation'='hybrid')",
            "DUPLICATE KEY (`a`)",
            "HASH (`b`, `a`) BUCKETS 7",
            "hybrid",
        ),
        (
            "Unique",
            "(a CHAR(2), b SMALLINT) UNIQUE KEY(b) DISTRIBUTED BY RANDOM BUCKETS 5",
            "UNIQUE KEY (`b`)",
            "RANDOM BUCKETS 5",
            "row",
        ),
        (
            "Primary",
            "(a BIGINT NOT NULL, b DATETIME) PRIMARY KEY(a) DISTRIBUTED BY HASH(a) BUCKETS 2",
            "PRIMARY KEY (`a`)",
            "HASH (`a`) BUCKETS 2",
            "row",
        ),
    ] {
        session
            .execute_sql(&format!("CREATE TABLE Original.`{name}` {definition}"))
            .await
            .unwrap();
        let shown = batch(
            session
                .execute_sql(&format!("SHOW CREATE TABLE Original.`{name}`"))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(shown.schema().field(0).name(), "Table");
        assert_eq!(shown.schema().field(1).name(), "Create Table");
        assert_eq!(text_at(&shown, 0, 0), Some(name));
        let create = text_at(&shown, 1, 0).unwrap();
        assert!(create.contains(key), "{create}");
        assert!(
            create.contains(&format!("DISTRIBUTED BY {distribution}")),
            "{create}"
        );
        assert!(
            create.contains(&format!("PROPERTIES (\"orientation\"=\"{orientation}\")")),
            "{create}"
        );
        assert!(!create.contains("ORDER BY"), "{create}");
        session.execute_sql("USE Copy").await.unwrap();
        session.execute_sql(create).await.unwrap();
        let mut expected = engine
            .catalog
            .table_by_name(original, name)
            .await
            .unwrap()
            .unwrap();
        let actual = engine
            .catalog
            .table_by_name(copy, name)
            .await
            .unwrap()
            .unwrap();
        expected.db_id = actual.db_id;
        expected.id = actual.id;
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn system_variable_reads_and_show_like_use_mysql_scopes() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let cli = batch(
        session
            .execute_sql("select @@version_comment limit 1")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&cli, 0, 0), Some("Ferrolap"));
    let jdbc = batch(session.execute_sql(
        "SELECT @@SeSsIoN.Auto_Increment_Increment, @@CHARACTER_SET_CLIENT, @@character_set_connection,
        @@character_set_results, @@character_set_server, @@collation_connection, @@collation_server,
        @@init_connect, @@interactive_timeout, @@license, @@lower_case_table_names, @@max_allowed_packet,
        @@net_write_timeout, @@performance_schema, @@sql_mode, @@system_time_zone, @@time_zone,
        @@transaction_isolation, @@wait_timeout, @@GLOBAL.autocommit",
    ).await.unwrap()).await;
    assert_eq!(jdbc.num_columns(), 20);
    assert_eq!(integer_at(&jdbc, 0), 1);
    assert_eq!(integer_at(&jdbc, 10), 0);
    assert_eq!(integer_at(&jdbc, 19), 1);
    let all = batch(session.execute_sql("SHOW VARIABLES").await.unwrap()).await;
    let wildcard = batch(
        session
            .execute_sql("SHOW VARIABLES LIKE '%'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(wildcard, all);
    let result = batch(
        session
            .execute_sql(r"SHOW GLOBAL VARIABLES LIKE 'CHARACTER\_SET\_S%'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(result.schema().field(0).name(), "Variable_name");
    assert_eq!(result.schema().field(1).name(), "Value");
    assert_eq!(result.num_rows(), 2);
    assert_eq!(text_at(&result, 0, 0), Some("character_set_server"));
    assert_eq!(text_at(&result, 1, 1), Some("utf8mb3"));
    let empty = batch(
        session
            .execute_sql("SHOW VARIABLES LIKE 'absent_%'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(empty.num_rows(), 0);
    assert!(session.execute_sql("SELECT @@missing").await.is_err());
    assert!(
        session
            .execute_sql("SELECT @@invalid.autocommit")
            .await
            .is_err()
    );
    assert!(
        session
            .execute_sql("SHOW VARIABLES WHERE 1 = 1")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn transaction_read_only_select_returns_typed_zero_or_one() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "SELECT @@session.transaction_read_only",
        "SELECT @@transaction_read_only",
        "SELECT @@SESSION.Transaction_Read_Only",
        "SELECT @@global.transaction_read_only",
    ] {
        let result = batch(session.execute_sql(sql).await.unwrap()).await;
        assert_eq!(
            result.schema().field(0).data_type(),
            &arrow::datatypes::DataType::Int64,
            "{sql}"
        );
        assert_eq!(result.num_rows(), 1, "{sql}");
        assert_eq!(integer_at(&result, 0), 0, "{sql}");
    }
    assert!(matches!(
        session
            .execute_sql("SET @@session.transaction_read_only = 1")
            .await
            .unwrap(),
        QueryOutput::Affected { warnings: 0, .. }
    ));
    let current = batch(
        session
            .execute_sql(
                "SELECT @@session.transaction_read_only, @@transaction_read_only, @@global.transaction_read_only",
            )
            .await
            .unwrap(),
    )
    .await;
    for column in 0..3 {
        assert_eq!(
            current.schema().field(column).data_type(),
            &arrow::datatypes::DataType::Int64
        );
    }
    assert_eq!(integer_at(&current, 0), 1);
    assert_eq!(integer_at(&current, 1), 1);
    assert_eq!(integer_at(&current, 2), 0);
    let shown = batch(
        session
            .execute_sql("SHOW VARIABLES LIKE 'transaction_read_only'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&shown, 0, 0), Some("transaction_read_only"));
    assert_eq!(text_at(&shown, 1, 0), Some("ON"));
    let global = batch(
        session
            .execute_sql("SHOW GLOBAL VARIABLES LIKE 'transaction_read_only'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&global, 1, 0), Some("OFF"));
    let other = engine.open_embedded_session();
    let untouched = batch(
        other
            .execute_sql("SELECT @@transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&untouched, 0), 0);
}

#[tokio::test]
async fn show_variables_like_decodes_backslashes_before_matching() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for pattern in [r"lower\_case%", r"lower\\_case%", "lower_case%"] {
        let sql = format!("SHOW VARIABLES LIKE '{pattern}'");
        let result = batch(session.execute_sql(&sql).await.unwrap()).await;
        assert_eq!(result.num_rows(), 1, "{sql}");
        assert_eq!(text_at(&result, 0, 0), Some("lower_case_table_names"));
    }
    for pattern in [r"lower_case\%", r"lower_case\\%", r"autocommi\_"] {
        let sql = format!("SHOW VARIABLES LIKE '{pattern}'");
        let result = batch(session.execute_sql(&sql).await.unwrap()).await;
        assert_eq!(result.num_rows(), 0, "{sql}");
    }
    for scope in ["", " SESSION", " GLOBAL"] {
        let sql = format!(r"SHOW{scope} VARIABLES LIKE 'auto\'commit'");
        let result = batch(session.execute_sql(&sql).await.unwrap()).await;
        assert_eq!(result.num_rows(), 0, "{sql}");
    }
    let ordinary = batch(session.execute_sql(r"SELECT 'a\\b'").await.unwrap()).await;
    assert_eq!(text_at(&ordinary, 0, 0), Some(r"a\\b"));
}

#[tokio::test]
async fn set_mysql_system_variable_names_respect_session_scope() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let other = engine.open_embedded_session();
    for (sql, expected) in [
        ("SET @@autocommit = 0", 0),
        ("SET @@SeSsIoN.Autocommit = 1", 1),
        ("SET @@session.autocommit = 0", 0),
    ] {
        assert!(matches!(
            session.execute_sql(sql).await.unwrap(),
            QueryOutput::Affected { warnings: 0, .. }
        ));
        let current = batch(session.execute_sql("SELECT @@autocommit").await.unwrap()).await;
        assert_eq!(integer_at(&current, 0), expected, "{sql}");
    }
    for sql in [
        "SET @@unknown_setting = 7",
        "SET @@session.unknown_setting = 7",
    ] {
        assert!(matches!(
            session.execute_sql(sql).await.unwrap(),
            QueryOutput::Affected { warnings: 1, .. }
        ));
    }
    for sql in [
        "SET GLOBAL autocommit = 1",
        "SET @@GLOBAL.autocommit = 1",
        "SET GLOBAL @@session.autocommit = 1",
        "SET SESSION @@global.autocommit = 1",
    ] {
        let Err(error) = session.execute_sql(sql).await else {
            panic!("global assignment succeeded: {sql}");
        };
        assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}");
    }
    let current = batch(
        session
            .execute_sql("SELECT @@autocommit, @@global.autocommit")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&current, 0), 0);
    assert_eq!(integer_at(&current, 1), 1);
    let untouched = batch(other.execute_sql("SELECT @@autocommit").await.unwrap()).await;
    assert_eq!(integer_at(&untouched, 0), 1);
}

#[tokio::test]
async fn transaction_read_only_defaults_off_and_select_returns_int64() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let other = engine.open_embedded_session();
    let current = batch(
        session
            .execute_sql("SELECT @@transaction_read_only, @@session.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        current.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(
        current.schema().field(1).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&current, 0), 0);
    assert_eq!(integer_at(&current, 1), 0);
    let global_value = batch(
        session
            .execute_sql("SELECT @@global.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        global_value.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&global_value, 0), 0);
    let shown = batch(
        session
            .execute_sql("SHOW VARIABLES LIKE 'transaction_read_only'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&shown, 0, 0), Some("transaction_read_only"));
    assert_eq!(text_at(&shown, 1, 0), Some("OFF"));

    assert!(matches!(
        session
            .execute_sql("SET transaction_read_only = ON")
            .await
            .unwrap(),
        QueryOutput::Affected { warnings: 0, .. }
    ));
    let current = batch(
        session
            .execute_sql("SELECT @@transaction_read_only, @@session.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        current.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(
        current.schema().field(1).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&current, 0), 1);
    assert_eq!(integer_at(&current, 1), 1);
    let global_value = batch(
        session
            .execute_sql("SELECT @@global.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        global_value.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&global_value, 0), 0);
    let untouched = batch(
        other
            .execute_sql("SELECT @@session.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        untouched.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&untouched, 0), 0);
    let shown = batch(
        session
            .execute_sql("SHOW SESSION VARIABLES LIKE 'transaction_read_only'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&shown, 1, 0), Some("ON"));
    let global = batch(
        session
            .execute_sql("SHOW GLOBAL VARIABLES LIKE 'transaction_read_only'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&global, 1, 0), Some("OFF"));

    assert!(matches!(
        session
            .execute_sql("SET @@session.transaction_read_only = OFF")
            .await
            .unwrap(),
        QueryOutput::Affected { warnings: 0, .. }
    ));
    let current = batch(
        session
            .execute_sql("SELECT @@session.transaction_read_only, @@transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        current.schema().field(0).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&current, 0), 0);
    assert_eq!(integer_at(&current, 1), 0);
    let shown = batch(
        session
            .execute_sql("SHOW VARIABLES LIKE 'transaction_read_only'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&shown, 1, 0), Some("OFF"));

    for (sql, expected) in [
        ("SET transaction_read_only = 1", 1),
        ("SET transaction_read_only = 0", 0),
        ("SET transaction_read_only = TRUE", 1),
        ("SET transaction_read_only = FALSE", 0),
    ] {
        assert!(
            matches!(
                session.execute_sql(sql).await.unwrap(),
                QueryOutput::Affected { warnings: 0, .. }
            ),
            "{sql}"
        );
        let current = batch(
            session
                .execute_sql("SELECT @@transaction_read_only, @@session.transaction_read_only")
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(
            current.schema().field(0).data_type(),
            &arrow::datatypes::DataType::Int64,
            "{sql}"
        );
        assert_eq!(
            current.schema().field(1).data_type(),
            &arrow::datatypes::DataType::Int64,
            "{sql}"
        );
        assert_eq!(integer_at(&current, 0), expected, "{sql}");
        assert_eq!(integer_at(&current, 1), expected, "{sql}");
    }
    let Err(error) = session.execute_sql("SET transaction_read_only = 2").await else {
        panic!("invalid assignment succeeded");
    };
    assert_eq!(error.kind(), &ErrorKind::InvalidArgument);
    let unchanged = batch(
        session
            .execute_sql("SELECT @@transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&unchanged, 0), 0);

    for sql in [
        "SET GLOBAL transaction_read_only = ON",
        "SET @@GLOBAL.transaction_read_only = 1",
        "SET GLOBAL @@session.transaction_read_only = 1",
        "SET SESSION @@global.transaction_read_only = 1",
    ] {
        let Err(error) = session.execute_sql(sql).await else {
            panic!("global assignment succeeded: {sql}");
        };
        assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}");
    }
    let current = batch(
        session
            .execute_sql("SELECT @@transaction_read_only, @@global.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        current.schema().field(1).data_type(),
        &arrow::datatypes::DataType::Int64
    );
    assert_eq!(integer_at(&current, 0), 0);
    assert_eq!(integer_at(&current, 1), 0);

    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL, Note VARCHAR(30))",
        "SET transaction_read_only = ON",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    assert_eq!(
        affected(&session, "INSERT INTO T VALUES (7, 'kept')").await,
        1
    );
    let written = batch(
        session
            .execute_sql("SELECT CAST(Id AS BIGINT), Note FROM T")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&written, 0), 7);
    assert_eq!(text_at(&written, 1, 0), Some("kept"));
    let flag = batch(
        session
            .execute_sql("SELECT @@session.transaction_read_only")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&flag, 0), 1);
}

#[tokio::test]
async fn set_datafusion_config_variables_are_unsupported() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "SET datafusion.execution.batch_size = 1",
        "SET datafusion.optimizer.max_passes = 1",
        "SET datafusion.sql_parser.enable_ident_normalization = false",
        "SET datafusion.catalog.default_catalog = 'main'",
        "SET datafusion.runtime.metadata_cache_limit = '1M'",
        "SET datafusion.explain.logical_plan = true",
        "SET datafusion.custom_setting = 1",
        "SET datafusion.a.b.c = 1",
        "SET DataFusion.Execution.batch_size = 1",
        "SET @@datafusion.execution.batch_size = 1",
        "SET @@session.datafusion.execution.batch_size = 1",
        "SET SESSION datafusion.execution.batch_size = 1",
        "SET GLOBAL datafusion.execution.batch_size = 1",
        "SET LOCAL datafusion.execution.batch_size = 1",
        "SET @@LOCAL.datafusion.execution.batch_size = 1",
        "SET `datafusion.execution.batch_size` = 1",
    ] {
        let Err(error) = session.execute_sql(sql).await else {
            panic!("datafusion SET succeeded: {sql}");
        };
        assert_eq!(error.kind(), &ErrorKind::Unsupported, "{sql}: {error}");
        assert!(
            !matches!(error.kind(), ErrorKind::InvalidArgument | ErrorKind::Parse),
            "{sql}: {error}"
        );
    }
    assert!(matches!(
        session
            .execute_sql("SET unknown_setting = 7")
            .await
            .unwrap(),
        QueryOutput::Affected { warnings: 1, .. }
    ));
    assert!(matches!(
        session.execute_sql("SET datafusion = 1").await.unwrap(),
        QueryOutput::Affected { warnings: 1, .. }
    ));
    assert!(matches!(
        session.execute_sql("SET autocommit = 0").await.unwrap(),
        QueryOutput::Affected { warnings: 0, .. }
    ));
    let current = batch(session.execute_sql("SELECT @@autocommit").await.unwrap()).await;
    assert_eq!(integer_at(&current, 0), 0);
}

#[tokio::test]
async fn show_warnings_returns_rows_for_unknown_set_and_clears_after_success() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();

    // No prior warning: empty result set, not Unsupported / 1235.
    let empty = batch(session.execute_sql("SHOW WARNINGS").await.unwrap()).await;
    assert_eq!(empty.num_rows(), 0);
    assert_eq!(
        empty
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["Level", "Code", "Message"]
    );

    assert!(matches!(
        session
            .execute_sql("SET unknown_setting = 7")
            .await
            .unwrap(),
        QueryOutput::Affected { warnings: 1, .. }
    ));
    let warned = batch(session.execute_sql("SHOW WARNINGS").await.unwrap()).await;
    assert_eq!(warned.num_rows(), 1);
    assert_eq!(text_at(&warned, 0, 0), Some("Warning"));
    let code = warned
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::Int32Array>()
        .unwrap()
        .value(0);
    assert_eq!(code, 1193);
    assert_eq!(
        text_at(&warned, 2, 0),
        Some("Unknown system variable 'unknown_setting'")
    );

    // SHOW WARNINGS itself must not clear the diagnostics area.
    let again = batch(session.execute_sql("SHOW WARNINGS").await.unwrap()).await;
    assert_eq!(again.num_rows(), 1);

    // A following successful statement with no warning clears them.
    assert!(matches!(
        session.execute_sql("SET autocommit = 1").await.unwrap(),
        QueryOutput::Affected { warnings: 0, .. }
    ));
    let cleared = batch(session.execute_sql("SHOW WARNINGS").await.unwrap()).await;
    assert_eq!(cleared.num_rows(), 0);

    // datafusion.* SET stays Unsupported and must not populate SHOW WARNINGS.
    let Err(error) = session
        .execute_sql("SET datafusion.execution.batch_size = 1")
        .await
    else {
        panic!("datafusion SET succeeded");
    };
    assert_eq!(error.kind(), &ErrorKind::Unsupported);
    let after_unsupported = batch(session.execute_sql("SHOW WARNINGS").await.unwrap()).await;
    assert_eq!(after_unsupported.num_rows(), 0);
}

#[tokio::test]
async fn set_updates_only_the_current_session_and_warns_for_unknown_variables() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "SET SESSION AUTOCOMMIT = 0",
        "SET SESSION wait_timeout = 42",
        "SET character_set_client = 'latin1'",
        "SET character_set_connection = 'latin1'",
        "SET character_set_results = NULL",
        "SET collation_connection = 'latin1_swedish_ci'",
    ] {
        assert!(matches!(
            session.execute_sql(sql).await.unwrap(),
            QueryOutput::Affected { warnings: 0, .. }
        ));
    }
    let assigned = batch(session.execute_sql("SELECT @@autocommit, @@GLOBAL.autocommit, @@session.wait_timeout, @@character_set_results").await.unwrap()).await;
    assert_eq!(integer_at(&assigned, 0), 0);
    assert_eq!(integer_at(&assigned, 1), 1);
    assert_eq!(integer_at(&assigned, 2), 42);
    assert_eq!(text_at(&assigned, 3, 0), None);
    let shown = batch(
        session
            .execute_sql("SHOW SESSION VARIABLES LIKE 'AUTOCOMMI_'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&shown, 1, 0), Some("OFF"));
    let shown = batch(
        session
            .execute_sql("SHOW GLOBAL VARIABLES LIKE 'AUTOCOMMIT'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&shown, 1, 0), Some("ON"));
    let other = engine.open_embedded_session();
    let untouched = batch(
        other
            .execute_sql("SELECT @@wait_timeout, @@character_set_results")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(integer_at(&untouched, 0), 28800);
    assert_eq!(text_at(&untouched, 1, 0), Some("utf8mb4"));
    for sql in [
        "SET autocommit = 2",
        "SET GLOBAL autocommit = 0",
        "SET lower_case_table_names = 1",
        "SET NAMES unknown_charset",
    ] {
        assert!(session.execute_sql(sql).await.is_err(), "{sql}");
    }
    for sql in [
        "SET unknown_setting = 7",
        "SET SESSION unknown_setting = 1 + 2",
    ] {
        assert!(matches!(
            session.execute_sql(sql).await.unwrap(),
            QueryOutput::Affected { warnings: 1, .. }
        ));
    }
    assert!(
        session
            .execute_sql("SELECT @@unknown_setting")
            .await
            .is_err()
    );
    session.execute_sql("SET NAMES utf8mb4").await.unwrap();
    session.execute_sql("SET autocommit=1").await.unwrap();
    let reset = batch(session.execute_sql("SELECT @@character_set_client, @@character_set_connection, @@character_set_results, @@collation_connection, @@autocommit").await.unwrap()).await;
    for index in 0..3 {
        assert_eq!(text_at(&reset, index, 0), Some("utf8mb4"));
    }
    assert_eq!(text_at(&reset, 3, 0), Some("utf8mb4_general_ci"));
    assert_eq!(integer_at(&reset, 4), 1);
}

#[test]
fn open_with_config_does_not_create_data_dir_or_lock() {
    let path = std::env::temp_dir().join(format!(
        "ferrolap-session-memory-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut config = Config::default();
    config.storage.data_dir = path.display().to_string();
    let engine = Engine::open_with_config(&config).unwrap();
    assert!(
        !path.exists(),
        "Engine::open_with_config must stay on MemMetaStore and not create data_dir"
    );
    drop(engine);
    let _ = Engine::open();
    assert!(!path.exists());
}

#[tokio::test]
async fn explain_reports_storage_pruning_and_pushdown() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (k INT, s VARCHAR(10), f DOUBLE) DUPLICATE KEY (k)",
        "INSERT INTO T VALUES (1, 'a', 1.5), (2, 'b', 2.5)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    let plan = |sql: &'static str| {
        let session = &session;
        async move {
            let result = batch(session.execute_sql(sql).await.unwrap()).await;
            let plans = result
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..plans.len())
                .map(|row| plans.value(row).to_owned())
                .collect::<Vec<_>>()
                .join("\n")
        }
    };
    let text = plan("EXPLAIN SELECT k FROM T WHERE k = 1 AND s > 'a'").await;
    assert!(text.contains("StorageScanExec: manifests="), "{text}");
    // The memory store does not prune; it reports both predicates as
    // Unsupported while DataFusion still keeps them (Inexact) above it.
    assert!(
        text.contains(
            "files=1/1, bytes=968/968, scan_limit=none, pushdown=[Unsupported, Unsupported]"
        ),
        "{text}"
    );
    // Inexact: the exact filter stays above the scan.
    assert!(text.contains("FilterExec"), "{text}");
    // 内存后端不裁剪：浮点谓词仍会转换并显示 Unsupported，精确过滤留在扫描之上。
    let text = plan("EXPLAIN SELECT k FROM T WHERE f > 2.0").await;
    assert!(text.contains("pushdown=[Unsupported]"), "{text}");
    assert!(text.contains("FilterExec"), "{text}");
    for (sql, expected) in [
        ("SELECT k FROM T WHERE k = 1 AND s > 'a'", 0),
        ("SELECT k FROM T WHERE f > 2.0", 1),
    ] {
        let QueryOutput::Rows { stream, .. } = session.execute_sql(sql).await.unwrap() else {
            panic!("expected rows");
        };
        let rows = stream
            .map(|batch| batch.unwrap().num_rows())
            .fold(0, |total, rows| std::future::ready(total + rows))
            .await;
        assert_eq!(rows, expected, "{sql}");
    }
}
