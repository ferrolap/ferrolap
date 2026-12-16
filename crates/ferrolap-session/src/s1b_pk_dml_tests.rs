use arrow::array::{Array, Int32Array, StringArray};
use ferrolap_common::{AlreadyExistsTarget, ErrorKind};
use ferrolap_protocol::QueryOutput;

use super::{Engine, tests::batch};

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

#[tokio::test]
async fn s1b_primary_key_row_table_dml_and_point_lookup() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1b").await.unwrap();
    session.execute_sql("USE s1b").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (id INT NOT NULL, label VARCHAR(20), amount BIGINT)              PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();

    assert_eq!(
        affected(
            session
                .execute_sql("INSERT INTO orders VALUES (1, 'a', 150), (2, 'b', 250)")
                .await
                .unwrap()
        ),
        2
    );

    let dup = session
        .execute_sql("INSERT INTO orders VALUES (1, 'dup', 999)")
        .await
        .err()
        .unwrap();
    assert_eq!(
        dup.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
        "{dup}"
    );

    let plan = explain_text(&session, "EXPLAIN SELECT label FROM orders WHERE id = 1").await;
    assert!(
        plan.contains("PointLookupExec"),
        "expected PointLookupExec in plan, got {plan}"
    );

    let point = batch(
        session
            .execute_sql("SELECT label FROM orders WHERE id = 1")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(point.num_rows(), 1);
    assert_eq!(
        point
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "a"
    );

    let in_list = batch(
        session
            .execute_sql("SELECT id FROM orders WHERE id IN (2, 9)")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(in_list.num_rows(), 1);
    assert_eq!(
        in_list
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        2
    );

    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE orders SET label = 'ax', amount = 325 WHERE id = 1")
                .await
                .unwrap()
        ),
        1
    );
    let updated = batch(
        session
            .execute_sql("SELECT label FROM orders WHERE id = 1")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        updated
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "ax"
    );

    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id = 2")
                .await
                .unwrap()
        ),
        1
    );
    let all = batch(session.execute_sql("SELECT id FROM orders").await.unwrap()).await;
    assert_eq!(all.num_rows(), 1);

    let reject = session
        .execute_sql("UPDATE orders SET label = 'z' WHERE label = 'ax'")
        .await
        .err()
        .unwrap();
    assert_eq!(reject.kind(), &ErrorKind::Unsupported, "{reject}");

    let reject_limit = session
        .execute_sql("DELETE FROM orders WHERE id = 1 LIMIT 1")
        .await
        .err()
        .unwrap();
    assert_eq!(
        reject_limit.kind(),
        &ErrorKind::Unsupported,
        "{reject_limit}"
    );
}

#[tokio::test]
async fn s1b_unique_key_row_table_and_non_pk_rejects() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE s1b_uk").await.unwrap();
    session.execute_sql("USE s1b_uk").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE uk (id INT NOT NULL, v INT) UNIQUE KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO uk VALUES (10, 1)")
        .await
        .unwrap();
    let dup = session
        .execute_sql("INSERT INTO uk VALUES (10, 2)")
        .await
        .err()
        .unwrap();
    assert_eq!(
        dup.kind(),
        &ErrorKind::AlreadyExists(AlreadyExistsTarget::UniqueKey),
        "{dup}"
    );

    session
        .execute_sql("CREATE TABLE d (id INT, v INT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO d VALUES (1, 1)")
        .await
        .unwrap();
    let reject = session
        .execute_sql("DELETE FROM d WHERE id = 1")
        .await
        .err()
        .unwrap();
    assert_eq!(reject.kind(), &ErrorKind::Unsupported, "{reject}");
}

async fn setup_orders(db: &str) -> super::EmbeddedSession<'static> {
    let engine = Box::leak(Box::new(Engine::open()));
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .unwrap();
    session.execute_sql(&format!("USE {db}")).await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (id INT NOT NULL, label VARCHAR(20), amount BIGINT) \
             PRIMARY KEY (id) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO orders VALUES (1, 'a', 150), (2, 'b', 250)")
        .await
        .unwrap();
    session
}

async fn row_count(session: &super::EmbeddedSession<'_>, sql: &str) -> usize {
    use futures::StreamExt;
    let QueryOutput::Rows { mut stream, .. } = session.execute_sql(sql).await.unwrap() else {
        panic!("expected SQL result rows");
    };
    let mut rows = 0;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().num_rows();
    }
    rows
}

#[tokio::test]
async fn s1b_update_missing_or_deleted_key_affects_zero_rows() {
    let session = setup_orders("s1b_upd_missing").await;
    // B1: UPDATE of a key that never existed must not insert it.
    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE orders SET label = 'x', amount = 1 WHERE id = 99")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(row_count(&session, "SELECT id FROM orders").await, 2);
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id = 99").await,
        0
    );

    // B1: UPDATE of a deleted key must not resurrect it.
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id = 2")
                .await
                .unwrap()
        ),
        1
    );
    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE orders SET label = 'y', amount = 2 WHERE id = 2")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id = 2").await,
        0
    );

    // Existing key still updates and reports one row.
    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE orders SET label = 'z', amount = 3 WHERE id = 1")
                .await
                .unwrap()
        ),
        1
    );
}

#[tokio::test]
async fn s1b_delete_missing_or_deleted_key_affects_zero_rows() {
    let session = setup_orders("s1b_del_missing").await;
    // B2: never existed.
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id = 99")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id = 1")
                .await
                .unwrap()
        ),
        1
    );
    // B2: already deleted.
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id = 1")
                .await
                .unwrap()
        ),
        0
    );
    // IN list counts only visible keys, and duplicate keys once.
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id IN (2, 2, 1, 99)")
                .await
                .unwrap()
        ),
        1
    );
    assert_eq!(row_count(&session, "SELECT id FROM orders").await, 0);
}

#[tokio::test]
async fn s1b_update_set_primary_key_is_rejected() {
    let session = setup_orders("s1b_set_pk").await;
    let err = session
        .execute_sql("UPDATE orders SET id = 5, label = 'x', amount = 1 WHERE id = 1")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id = 1").await,
        1
    );
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id = 5").await,
        0
    );
}

#[tokio::test]
async fn s1b_null_primary_key_predicate_matches_nothing() {
    let session = setup_orders("s1b_null_pk").await;
    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE orders SET label = 'n', amount = 0 WHERE id = NULL")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id = NULL")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE NULL = id")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(row_count(&session, "SELECT id FROM orders").await, 2);
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id = NULL").await,
        0
    );
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id IN (NULL)").await,
        0
    );
    // NULL entries inside IN are ignored, the other keys still match.
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id IN (NULL, 2)").await,
        1
    );
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM orders WHERE id IN (NULL, 2)")
                .await
                .unwrap()
        ),
        1
    );
    assert_eq!(row_count(&session, "SELECT id FROM orders").await, 1);
}

#[tokio::test]
async fn s1b_composite_primary_key_null_matches_nothing() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE s1b_cpk")
        .await
        .unwrap();
    session.execute_sql("USE s1b_cpk").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE cp (a INT NOT NULL, b INT NOT NULL, v INT) \
             PRIMARY KEY (a, b) PROPERTIES ('orientation'='row')",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO cp VALUES (1, 1, 10)")
        .await
        .unwrap();
    assert_eq!(
        row_count(&session, "SELECT v FROM cp WHERE a = 1 AND b = NULL").await,
        0
    );
    assert_eq!(
        affected(
            session
                .execute_sql("UPDATE cp SET v = 11 WHERE a = 1 AND b = NULL")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(
        affected(
            session
                .execute_sql("DELETE FROM cp WHERE a = NULL AND b = 1")
                .await
                .unwrap()
        ),
        0
    );
    assert_eq!(
        row_count(&session, "SELECT v FROM cp WHERE a = 1 AND b = 1").await,
        1
    );
}

#[tokio::test]
async fn s1b_point_lookup_in_list_deduplicates_keys() {
    let session = setup_orders("s1b_in_dup").await;
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id IN (1, 1, 2)").await,
        2
    );
    assert_eq!(
        row_count(&session, "SELECT id FROM orders WHERE id IN (2, 2, 2)").await,
        1
    );
}
