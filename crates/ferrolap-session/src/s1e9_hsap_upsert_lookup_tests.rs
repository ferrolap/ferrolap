//! S1-E9: REPLACE INTO UPSERT, residual / composite point lookup, distributed short-circuit.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Array, Int64Array, RecordBatch, StringArray};
use async_trait::async_trait;
use ferrolap_catalog::{BuildInfo, NodeAddrs, NodeInfo, NodeResources, NodeState, RoleSet};
use ferrolap_common::{ErrorKind, NodeId, Result};
use ferrolap_protocol::QueryOutput;
use ferrolap_query::distributed::{
    ObjectStoreSegmentReader, RowVisibilityContext, ScanFileRef, SegmentBatchReader,
};
use ferrolap_sql::{ParsedStatement, parse_statements};
use futures::StreamExt;
use sqlparser::ast::Statement;

use super::{DistributedSqlRuntime, Engine, tests::batch};

fn affected(result: QueryOutput) -> u64 {
    match result {
        QueryOutput::Affected { rows, .. } => rows,
        QueryOutput::Rows { .. } => panic!("expected affected rows"),
    }
}

async fn explain_text(session: &super::EmbeddedSession<'_>, sql: &str) -> String {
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

async fn collect_batches(result: QueryOutput) -> RecordBatch {
    let QueryOutput::Rows {
        schema, mut stream, ..
    } = result
    else {
        panic!("expected SQL result rows");
    };
    let mut batches = Vec::new();
    while let Some(next) = stream.next().await {
        let batch = next.unwrap();
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    if batches.is_empty() {
        return RecordBatch::new_empty(schema);
    }
    if batches.len() == 1 {
        return batches.pop().unwrap();
    }
    let schema = batches[0].schema();
    let arrays: Vec<_> = (0..schema.fields().len())
        .map(|col| {
            let refs: Vec<_> = batches.iter().map(|b| b.column(col).as_ref()).collect();
            arrow::compute::concat(&refs).unwrap()
        })
        .collect();
    RecordBatch::try_new(schema, arrays).unwrap()
}

fn active_node(id: u64) -> NodeInfo {
    NodeInfo {
        format_version: 1,
        node_id: NodeId(id),
        roles: RoleSet::compute_only(),
        compute_group: "default".into(),
        addrs: NodeAddrs::default(),
        resources: NodeResources::default(),
        zone: String::new(),
        build: BuildInfo::default(),
        state: NodeState::Active,
        started_ms: 1_000 + id,
    }
}

/// Visibility-capable reader stub for MemEngine tests (S1-E9).
///
/// `supports_row_visibility` is true so PK equality short-circuit is exercised
/// before the MemPkIndex visibility fallback. Full-table scans of MemEngine PK
/// tables still fall back at the visibility stage (existing S1-E8 behavior).
struct VisibilityStubReader {
    inner: ObjectStoreSegmentReader,
    visibility_calls: AtomicUsize,
}

#[async_trait]
impl SegmentBatchReader for VisibilityStubReader {
    async fn read_file(&self, file: &ScanFileRef) -> Result<Vec<arrow::array::RecordBatch>> {
        self.inner.read_file(file).await
    }

    fn supports_row_visibility(&self) -> bool {
        true
    }

    async fn read_visible_files(
        &self,
        files: &[ScanFileRef],
        _visibility: &RowVisibilityContext,
    ) -> Result<Vec<arrow::array::RecordBatch>> {
        self.visibility_calls.fetch_add(1, Ordering::SeqCst);
        // MemEngine PK indexes are not RowSegmentV0; return empty rather than erroring.
        let _ = files;
        Ok(Vec::new())
    }
}

fn enable_visibility_runtime(engine: &Engine) -> Arc<DistributedSqlRuntime> {
    let store = engine.shared_object_store();
    let reader: Arc<dyn SegmentBatchReader> = Arc::new(VisibilityStubReader {
        inner: ObjectStoreSegmentReader::new(Arc::clone(&store)),
        visibility_calls: AtomicUsize::new(0),
    });
    let nodes = vec![active_node(1), active_node(2)];
    let runtime = DistributedSqlRuntime::new_with_shared_store(store, nodes, Some(reader));
    engine.enable_in_process_distributed_sql(Arc::clone(&runtime));
    runtime
}

#[tokio::test]
async fn s1e9_residual_predicate_uses_point_lookup() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1e9").await.unwrap();
    session.execute_sql("USE s1e9").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (id INT NOT NULL, status VARCHAR(20), amount BIGINT)              PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO orders VALUES (7, 'paid', 100), (8, 'open', 50)")
        .await
        .unwrap();

    let plan = explain_text(
        &session,
        "EXPLAIN SELECT * FROM orders WHERE id = 7 AND status = 'paid'",
    )
    .await;
    assert!(
        plan.contains("PointLookupExec"),
        "expected PointLookupExec, got {plan}"
    );
    assert!(
        !plan.contains("StorageScanExec"),
        "must not fall back to StorageScanExec, got {plan}"
    );

    let hit = collect_batches(
        session
            .execute_sql("SELECT id FROM orders WHERE id = 7 AND status = 'paid'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(hit.num_rows(), 1);

    let miss = collect_batches(
        session
            .execute_sql("SELECT id FROM orders WHERE id = 7 AND status = 'open'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(miss.num_rows(), 0);
}

#[tokio::test]
async fn s1e9_composite_eq_plus_in_point_lookup() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1e9c").await.unwrap();
    session.execute_sql("USE s1e9c").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE t (tenant_id BIGINT NOT NULL, order_id BIGINT NOT NULL, label VARCHAR(8))              PRIMARY KEY (tenant_id, order_id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t VALUES (1, 10, 'a'), (1, 20, 'b'), (1, 30, 'c'), (2, 10, 'd')")
        .await
        .unwrap();

    let plan = explain_text(
        &session,
        "EXPLAIN SELECT * FROM t WHERE tenant_id = 1 AND order_id IN (10, 20, NULL, 10)",
    )
    .await;
    assert!(
        plan.contains("PointLookupExec"),
        "expected PointLookupExec, got {plan}"
    );

    let rows = batch(
        session
            .execute_sql(
                "SELECT order_id FROM t WHERE tenant_id = 1 AND order_id IN (10, 20, NULL, 10) ORDER BY order_id",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(rows.num_rows(), 2);
    let ids = rows
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ids.value(0), 10);
    assert_eq!(ids.value(1), 20);
}

#[tokio::test]
async fn s1e9_update_still_requires_full_non_pk_set() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1e9u").await.unwrap();
    session.execute_sql("USE s1e9u").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE t (id INT NOT NULL, status VARCHAR(20), amount BIGINT)              PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO t VALUES (7, 'paid', 100)")
        .await
        .unwrap();

    let err = session
        .execute_sql("UPDATE t SET status = 'shipped' WHERE id = 7")
        .await
        .err()
        .expect("partial UPDATE must fail");
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");

    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE t SET status = 'shipped', amount = 120 WHERE id = 7")
                .await
                .unwrap()
        ),
        1
    );
}

#[tokio::test]
async fn s1e9_replace_into_parses_and_upserts() {
    let statements = parse_statements("REPLACE INTO t VALUES (1, 'a')").unwrap();
    assert_eq!(statements.len(), 1);
    let ParsedStatement::Sql(ast) = &statements[0] else {
        panic!("expected SQL");
    };
    match ast.as_ref() {
        Statement::Insert(insert) => assert!(insert.replace_into),
        other => panic!("expected Insert, got {other:?}"),
    }
    assert!(parse_statements("INSERT IGNORE INTO t VALUES (1)").is_err());
    assert!(parse_statements("REPLACE t VALUES (1)").is_err());

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1e9r").await.unwrap();
    session.execute_sql("USE s1e9r").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE t (id INT NOT NULL, label VARCHAR(20), amount BIGINT)              PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();

    assert_eq!(
        affected(
            session
                .execute_sql("REPLACE INTO t VALUES (1, 'a', 10), (2, 'b', 20)")
                .await
                .unwrap()
        ),
        2
    );
    assert_eq!(
        affected(
            session
                .execute_sql("REPLACE INTO t VALUES (1, 'a2', 11), (3, 'c', 30)")
                .await
                .unwrap()
        ),
        2
    );

    let row = batch(
        session
            .execute_sql("SELECT label, amount FROM t WHERE id = 1")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(row.num_rows(), 1);
    assert_eq!(
        row.column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "a2"
    );
    assert_eq!(
        row.column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        11
    );

    let kept = batch(
        session
            .execute_sql("SELECT label FROM t WHERE id = 2")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        kept.column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "b"
    );

    assert_eq!(
        affected(
            session
                .execute_sql("REPLACE INTO t VALUES (4, 'x', 1), (4, 'y', 2)")
                .await
                .unwrap()
        ),
        1
    );
    let last = batch(
        session
            .execute_sql("SELECT label, amount FROM t WHERE id = 4")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        last.column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "y"
    );
    assert_eq!(
        last.column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );

    // Duplicate / column table: Unsupported.
    session
        .execute_sql("CREATE TABLE d (id INT, v INT)")
        .await
        .unwrap();
    let err = session
        .execute_sql("REPLACE INTO d VALUES (1, 2)")
        .await
        .err()
        .expect("REPLACE INTO duplicate table must fail");
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s1e9_distributed_pk_equality_short_circuits_to_point_lookup() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1e9d").await.unwrap();
    session.execute_sql("USE s1e9d").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE pk_t (id BIGINT NOT NULL, grp BIGINT, val BIGINT)              PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO pk_t VALUES (1, 10, 100), (2, 10, 200)")
        .await
        .unwrap();
    // DupKeys column table still takes the distributed path.
    session
        .execute_sql("CREATE TABLE dup_t (id BIGINT, grp BIGINT, val BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO dup_t VALUES (1, 10, 100), (2, 10, 200)")
        .await
        .unwrap();

    let runtime = enable_visibility_runtime(&engine);
    assert!(runtime.supports_row_visibility());
    let stats = Arc::clone(&runtime.path_stats);

    let ok_before = stats.distributed_ok();
    let point = collect_batches(
        session
            .execute_sql("SELECT val FROM pk_t WHERE id = 1")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(point.num_rows(), 1);
    assert_eq!(
        point
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        100
    );
    assert_eq!(
        stats.distributed_ok(),
        ok_before,
        "full PK equality must not increment distributed_ok"
    );

    let plan = explain_text(&session, "EXPLAIN SELECT * FROM pk_t WHERE id = 1").await;
    assert!(
        plan.contains("PointLookupExec"),
        "expected PointLookupExec, got {plan}"
    );

    // Non-PK table scan still goes distributed under the visibility runtime.
    let ok_before = stats.distributed_ok();
    let dup = collect_batches(session.execute_sql("SELECT * FROM dup_t").await.unwrap()).await;
    assert_eq!(dup.num_rows(), 2);
    assert_eq!(
        stats.distributed_ok(),
        ok_before + 1,
        "non-PK scan should still use the distributed path"
    );

    // MemEngine PK full scan still falls back (MemPkIndex); assert it does not
    // increment distributed_ok. Production RowPkIndex + visibility is covered by
    // classify_scan returning DistPlan::Scan for SELECT * (no WHERE).
    let ok_before = stats.distributed_ok();
    let all = collect_batches(session.execute_sql("SELECT * FROM pk_t").await.unwrap()).await;
    assert_eq!(all.num_rows(), 2);
    assert_eq!(
        stats.distributed_ok(),
        ok_before,
        "MemEngine PK full scan remains non-distributed"
    );
}
