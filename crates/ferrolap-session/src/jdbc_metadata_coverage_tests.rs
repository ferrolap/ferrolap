//! M7 Connector/J DatabaseMetaData coverage: key/constraint views and LCASE.
use arrow::array::{Array, Int64Array, StringArray};
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use super::{EmbeddedSession, Engine};

async fn rows(session: &EmbeddedSession<'_>, sql: &str) -> arrow::record_batch::RecordBatch {
    let output = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|error| panic!("sql failed: {error}\nsql={sql}"));
    match output {
        QueryOutput::Rows { mut stream, .. } => {
            let mut batches = Vec::new();
            while let Some(next) = stream.next().await {
                batches.push(next.unwrap_or_else(|error| panic!("stream: {error}\nsql={sql}")));
            }
            if batches.is_empty() {
                return arrow::record_batch::RecordBatch::new_empty(std::sync::Arc::new(
                    arrow::datatypes::Schema::empty(),
                ));
            }
            assert_eq!(batches.len(), 1, "expected one batch for {sql}");
            batches.remove(0)
        }
        _other => panic!("expected rows for {sql}, got non-rows output"),
    }
}

async fn row_count(session: &EmbeddedSession<'_>, sql: &str) -> usize {
    rows(session, sql).await.num_rows()
}

async fn expect_table_not_found(session: &EmbeddedSession<'_>, sql: &str, needle: &str) {
    let error = session
        .execute_sql(sql)
        .await
        .err()
        .unwrap_or_else(|| panic!("expected TableNotFound for {sql}"));
    assert_eq!(error.kind(), &ErrorKind::TableNotFound, "{sql}: {error}");
    assert!(
        error
            .message()
            .to_ascii_lowercase()
            .contains(&needle.to_ascii_lowercase()),
        "{sql}: message={} missing {needle}",
        error.message()
    );
}

fn str_value(batch: &arrow::record_batch::RecordBatch, name: &str, row: usize) -> String {
    let idx = batch.schema().index_of(name).unwrap();
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(row)
        .to_owned()
}

fn i64_value(batch: &arrow::record_batch::RecordBatch, name: &str, row: usize) -> i64 {
    let idx = batch.schema().index_of(name).unwrap();
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(row)
}

async fn setup_orders_dup_key(session: &EmbeddedSession<'_>) {
    session
        .execute_sql("CREATE DATABASE m7_jdbc_metadata")
        .await
        .unwrap();
    session.execute_sql("USE m7_jdbc_metadata").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn jdbc_get_primary_keys_and_index_info_orders_zero_rows() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_orders_dup_key(&session).await;
    for (label, sql) in [
        (
            "8.4.0-pk",
            include_str!("jdbc_capture_getPrimaryKeys_8_4_0.sql"),
        ),
        (
            "9.7.0-pk",
            include_str!("jdbc_capture_getPrimaryKeys_9_7_0.sql"),
        ),
        (
            "8.4.0-idx",
            include_str!("jdbc_capture_getIndexInfo_8_4_0.sql"),
        ),
        (
            "9.7.0-idx",
            include_str!("jdbc_capture_getIndexInfo_9_7_0.sql"),
        ),
    ] {
        let batch = rows(&session, sql).await;
        assert_eq!(batch.num_rows(), 0, "{label} should return 0 rows");
    }
}

#[tokio::test]
async fn jdbc_fk_metadata_calls_succeed_with_zero_rows() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_orders_dup_key(&session).await;
    for (label, sql) in [
        (
            "8.4.0-imported",
            include_str!("jdbc_capture_getImportedKeys_8_4_0.sql"),
        ),
        (
            "9.7.0-imported",
            include_str!("jdbc_capture_getImportedKeys_9_7_0.sql"),
        ),
        (
            "8.4.0-exported",
            include_str!("jdbc_capture_getExportedKeys_8_4_0.sql"),
        ),
        (
            "9.7.0-exported",
            include_str!("jdbc_capture_getExportedKeys_9_7_0.sql"),
        ),
        (
            "8.4.0-cross",
            include_str!("jdbc_capture_getCrossReference_8_4_0.sql"),
        ),
        (
            "9.7.0-cross",
            include_str!("jdbc_capture_getCrossReference_9_7_0.sql"),
        ),
    ] {
        let batch = rows(&session, sql).await;
        assert_eq!(batch.num_rows(), 0, "{label} should return 0 rows");
    }
}

#[tokio::test]
async fn new_key_constraint_views_exist_and_orders_has_no_statistics() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_orders_dup_key(&session).await;

    for view in [
        "STATISTICS",
        "KEY_COLUMN_USAGE",
        "TABLE_CONSTRAINTS",
        "REFERENTIAL_CONSTRAINTS",
    ] {
        let count = row_count(
            &session,
            &format!("SELECT * FROM information_schema.{view} LIMIT 1"),
        )
        .await;
        let _ = count;
    }

    assert_eq!(
        row_count(
            &session,
            "SELECT * FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'orders'",
        )
        .await,
        0
    );
    assert_eq!(
        row_count(
            &session,
            "SELECT * FROM information_schema.referential_constraints"
        )
        .await,
        0
    );

    session.execute_sql("USE information_schema").await.unwrap();
    let shown = rows(&session, "SHOW TABLES").await;
    let mut names: Vec<_> = (0..shown.num_rows())
        .map(|row| {
            shown
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(row)
                .to_owned()
        })
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "columns".to_owned(),
            "key_column_usage".to_owned(),
            "referential_constraints".to_owned(),
            "schemata".to_owned(),
            "statistics".to_owned(),
            "table_constraints".to_owned(),
            "tables".to_owned(),
            "views".to_owned(),
        ]
    );

    let listed = rows(
        &session,
        "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'information_schema' ORDER BY TABLE_NAME",
    )
    .await;
    assert_eq!(listed.num_rows(), 8);
    for row in 0..listed.num_rows() {
        assert_eq!(str_value(&listed, "TABLE_TYPE", row), "VIEW");
    }
}

#[tokio::test]
async fn primary_and_unique_catalog_keys_appear_in_statistics() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql("CREATE DATABASE m7_jdbc_metadata")
        .await
        .unwrap();
    session.execute_sql("USE m7_jdbc_metadata").await.unwrap();
    session
        .execute_sql("CREATE TABLE pk_t (id INT NOT NULL, note VARCHAR(8)) PRIMARY KEY (id)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE TABLE uk_t (id INT NOT NULL, note VARCHAR(8)) UNIQUE KEY (id)")
        .await
        .unwrap();

    let primary = rows(
        &session,
        "SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'pk_t' ORDER BY SEQ_IN_INDEX",
    )
    .await;
    assert_eq!(primary.num_rows(), 1);
    assert_eq!(str_value(&primary, "INDEX_NAME", 0), "PRIMARY");
    assert_eq!(i64_value(&primary, "NON_UNIQUE", 0), 0);
    assert_eq!(i64_value(&primary, "SEQ_IN_INDEX", 0), 1);
    assert_eq!(str_value(&primary, "COLUMN_NAME", 0), "id");

    let unique = rows(
        &session,
        "SELECT INDEX_NAME, NON_UNIQUE, SEQ_IN_INDEX, COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'uk_t' ORDER BY SEQ_IN_INDEX",
    )
    .await;
    assert_eq!(unique.num_rows(), 1);
    assert_eq!(str_value(&unique, "INDEX_NAME", 0), "UNIQUE");
    assert_eq!(i64_value(&unique, "NON_UNIQUE", 0), 0);
    assert_eq!(str_value(&unique, "COLUMN_NAME", 0), "id");

    assert_eq!(
        row_count(
            &session,
            "SELECT * FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'uk_t' AND INDEX_NAME = 'PRIMARY'",
        )
        .await,
        0,
        "UniqueKeys must not be selected by getPrimaryKeys INDEX_NAME='PRIMARY'"
    );

    let constraints = rows(
        &session,
        "SELECT TABLE_NAME, CONSTRAINT_NAME, CONSTRAINT_TYPE FROM information_schema.TABLE_CONSTRAINTS WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' ORDER BY TABLE_NAME",
    )
    .await;
    assert_eq!(constraints.num_rows(), 2);
    assert_eq!(str_value(&constraints, "TABLE_NAME", 0), "pk_t");
    assert_eq!(str_value(&constraints, "CONSTRAINT_NAME", 0), "PRIMARY");
    assert_eq!(str_value(&constraints, "CONSTRAINT_TYPE", 0), "PRIMARY KEY");
    assert_eq!(str_value(&constraints, "TABLE_NAME", 1), "uk_t");
    assert_eq!(str_value(&constraints, "CONSTRAINT_NAME", 1), "UNIQUE");
    assert_eq!(str_value(&constraints, "CONSTRAINT_TYPE", 1), "UNIQUE");
}

#[tokio::test]
async fn lcase_and_version_columns_capture() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_orders_dup_key(&session).await;

    let batch = rows(&session, "SELECT LCASE('INT'), lcase('AbC'), LCASE(NULL)").await;
    let col = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
    };
    assert_eq!(col(0).value(0), "int");
    assert_eq!(col(1).value(0), "abc");
    assert!(col(2).is_null(0));

    for (label, sql) in [
        (
            "8.4.0",
            include_str!("jdbc_capture_getVersionColumns_8_4_0.sql"),
        ),
        (
            "9.7.0",
            include_str!("jdbc_capture_getVersionColumns_9_7_0.sql"),
        ),
    ] {
        let batch = rows(&session, sql).await;
        assert_eq!(batch.num_rows(), 0, "{label} getVersionColumns");
    }
}

#[tokio::test]
async fn routines_and_parameters_still_missing() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_orders_dup_key(&session).await;
    for (sql, needle) in [
        (
            include_str!("jdbc_capture_getProcedures_8_4_0.sql"),
            "ROUTINES",
        ),
        (
            include_str!("jdbc_capture_getFunctions_8_4_0.sql"),
            "ROUTINES",
        ),
        (
            include_str!("jdbc_capture_getProcedureColumns_8_4_0.sql"),
            "PARAMETERS",
        ),
        (
            include_str!("jdbc_capture_getFunctionColumns_8_4_0.sql"),
            "PARAMETERS",
        ),
        (
            include_str!("jdbc_capture_getProcedures_9_7_0.sql"),
            "ROUTINES",
        ),
        (
            include_str!("jdbc_capture_getFunctions_9_7_0.sql"),
            "ROUTINES",
        ),
        (
            include_str!("jdbc_capture_getProcedureColumns_9_7_0.sql"),
            "PARAMETERS",
        ),
        (
            include_str!("jdbc_capture_getFunctionColumns_9_7_0.sql"),
            "PARAMETERS",
        ),
    ] {
        expect_table_not_found(&session, sql, needle).await;
    }
}

#[tokio::test]
async fn best_row_identifier_and_integer_scale_unchanged() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_orders_dup_key(&session).await;

    let best = rows(
        &session,
        include_str!("jdbc_capture_getBestRowIdentifier_9_7_0.sql"),
    )
    .await;
    assert_eq!(
        best.num_rows(),
        0,
        "getBestRowIdentifier should stay 0 rows"
    );

    let columns = rows(
        &session,
        "SELECT COLUMN_NAME, COLUMN_KEY, NUMERIC_SCALE FROM information_schema.columns WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_NAME = 'orders' ORDER BY ORDINAL_POSITION",
    )
    .await;
    assert_eq!(str_value(&columns, "COLUMN_NAME", 0), "id");
    assert_eq!(str_value(&columns, "COLUMN_KEY", 0), "MUL");
    assert_eq!(i64_value(&columns, "NUMERIC_SCALE", 0), 0);
    assert_eq!(str_value(&columns, "COLUMN_NAME", 2), "amount");
    assert_eq!(i64_value(&columns, "NUMERIC_SCALE", 2), 2);
}
