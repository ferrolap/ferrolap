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
