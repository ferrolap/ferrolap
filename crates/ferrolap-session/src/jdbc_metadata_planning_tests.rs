//! M7 Connector/J DatabaseMetaData planning: HAVING alias filter, LOCATE, COLLATE.
use arrow::array::{Array, Int32Array, Int64Array, StringArray};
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

async fn setup_user_catalog(session: &EmbeddedSession<'_>) {
    session
        .execute_sql("CREATE DATABASE m7_jdbc_metadata")
        .await
        .unwrap();
    session.execute_sql("USE m7_jdbc_metadata").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (id INT NOT NULL, customer VARCHAR(32), note VARCHAR(64))",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn jdbc_get_tables_user_returns_orders_with_alias_table_type() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_user_catalog(&session).await;
    for (label, sql) in [
        (
            "8.4.0",
            include_str!("jdbc_capture_getTables_user_8_4_0.sql"),
        ),
        (
            "9.7.0",
            include_str!("jdbc_capture_getTables_user_9_7_0.sql"),
        ),
    ] {
        let batch = rows(&session, sql).await;
        assert_eq!(batch.num_rows(), 1, "{label} getTables_user rows");
        let table_name_idx = batch.schema().index_of("TABLE_NAME").unwrap();
        let table_type_idx = batch.schema().index_of("TABLE_TYPE").unwrap();
        let table_name = batch
            .column(table_name_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        let table_type = batch
            .column(table_type_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        assert_eq!(table_name, "orders", "{label}");
        assert_eq!(table_type, "TABLE", "{label} alias TABLE_TYPE");
    }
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

fn str_column(batch: &arrow::record_batch::RecordBatch, name: &str) -> Vec<String> {
    (0..batch.num_rows())
        .map(|row| str_value(batch, name, row))
        .collect()
}

#[tokio::test]
async fn jdbc_get_tables_information_schema_returns_columns_with_view_type() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for (label, sql) in [
        (
            "8.4.0",
            include_str!("jdbc_capture_getTables_information_schema_8_4_0.sql"),
        ),
        (
            "9.7.0",
            include_str!("jdbc_capture_getTables_information_schema_9_7_0.sql"),
        ),
    ] {
        let batch = rows(&session, sql).await;
        assert_eq!(
            batch.num_rows(),
            1,
            "{label} information_schema getTables returned {} rows; expected 1 (columns)",
            batch.num_rows()
        );
        assert_eq!(str_value(&batch, "TABLE_NAME", 0), "columns", "{label}");
        assert_eq!(str_value(&batch, "TABLE_TYPE", 0), "VIEW", "{label}");
    }
}

#[tokio::test]
async fn information_schema_virtual_views_have_source_table_type_view() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_user_catalog(&session).await;

    let direct = rows(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'information_schema'",
    )
    .await;
    assert_eq!(direct.num_rows(), 8);
    let mut names = str_column(&direct, "TABLE_NAME");
    names.sort();
    assert_eq!(
        names,
        [
            "columns",
            "key_column_usage",
            "referential_constraints",
            "schemata",
            "statistics",
            "table_constraints",
            "tables",
            "views",
        ]
    );
    for (i, schema) in str_column(&direct, "TABLE_SCHEMA").iter().enumerate() {
        assert_eq!(schema, "information_schema");
        assert_eq!(str_value(&direct, "TABLE_TYPE", i), "VIEW");
    }

    let views = rows(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_TYPE = 'VIEW'",
    )
    .await;
    assert_eq!(views.num_rows(), 8);
    let mut view_names = str_column(&views, "TABLE_NAME");
    view_names.sort();
    assert_eq!(
        view_names,
        [
            "columns",
            "key_column_usage",
            "referential_constraints",
            "schemata",
            "statistics",
            "table_constraints",
            "tables",
            "views",
        ]
    );
    for schema in str_column(&views, "TABLE_SCHEMA") {
        assert_eq!(schema, "information_schema");
    }

    let system_views = row_count(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_TYPE = 'SYSTEM VIEW'",
    )
    .await;
    assert_eq!(
        system_views, 0,
        "SYSTEM VIEW must no longer match virtual views"
    );

    let base = rows(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_TYPE = 'BASE TABLE'",
    )
    .await;
    assert_eq!(base.num_rows(), 1);
    assert_eq!(str_value(&base, "TABLE_SCHEMA", 0), "m7_jdbc_metadata");
    assert_eq!(str_value(&base, "TABLE_NAME", 0), "orders");
    assert_eq!(str_value(&base, "TABLE_TYPE", 0), "BASE TABLE");
}

#[tokio::test]
async fn jdbc_get_columns_plans_for_user_and_information_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_user_catalog(&session).await;
    for (label, sql) in [
        (
            "8.4.0-user",
            include_str!("jdbc_capture_getColumns_user_8_4_0.sql"),
        ),
        (
            "9.7.0-user",
            include_str!("jdbc_capture_getColumns_user_9_7_0.sql"),
        ),
        (
            "8.4.0-is",
            include_str!("jdbc_capture_getColumns_information_schema_8_4_0.sql"),
        ),
        (
            "9.7.0-is",
            include_str!("jdbc_capture_getColumns_information_schema_9_7_0.sql"),
        ),
    ] {
        let batch = rows(&session, sql).await;
        assert!(
            batch.num_rows() > 0,
            "{label} getColumns should return at least one column row"
        );
    }
}

#[tokio::test]
async fn where_table_type_still_matches_source_base_table() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_user_catalog(&session).await;
    let batch = rows(
        &session,
        "SELECT TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' AND TABLE_TYPE = 'BASE TABLE'",
    )
    .await;
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "orders"
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "BASE TABLE"
    );
}

#[tokio::test]
async fn having_without_same_name_alias_still_filters_source_column() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_user_catalog(&session).await;
    let batch = rows(
        &session,
        "SELECT TABLE_NAME, TABLE_TYPE AS kind FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' HAVING TABLE_TYPE = 'BASE TABLE'",
    )
    .await;
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "orders"
    );
}

#[tokio::test]
async fn having_without_group_by_filters_alias_value_and_ignores_null_in_list() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_user_catalog(&session).await;
    let batch = rows(
        &session,
        "SELECT TABLE_NAME, CASE WHEN TABLE_TYPE='BASE TABLE' THEN 'TABLE' ELSE TABLE_TYPE END AS TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' HAVING TABLE_TYPE IN ('TABLE', NULL, NULL)",
    )
    .await;
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "TABLE"
    );
    let dropped = row_count(
        &session,
        "SELECT TABLE_NAME, CASE WHEN TABLE_TYPE='BASE TABLE' THEN 'TABLE' ELSE TABLE_TYPE END AS TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'm7_jdbc_metadata' HAVING TABLE_TYPE IN ('VIEW', NULL)",
    )
    .await;
    assert_eq!(dropped, 0);
}

#[tokio::test]
async fn locate_two_arg_semantics() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let batch = rows(
        &session,
        "SELECT LOCATE('fus', 'datafusion'), locate('ZZ', 'datafusion'), LOCATE('UNSIGNED', UPPER('int unsigned')), LOCATE('a', NULL), LOCATE(NULL, 'abc'), LOCATE('', 'abc'), LOCATE('', '')",
    )
    .await;
    let col = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
    };
    assert_eq!(col(0).value(0), 5);
    assert_eq!(col(1).value(0), 0);
    assert_eq!(col(2).value(0), 5);
    assert!(col(3).is_null(0));
    assert!(col(4).is_null(0));
    assert_eq!(col(5).value(0), 1);
    assert_eq!(col(6).value(0), 1);
    let swapped = rows(&session, "SELECT LOCATE('datafusion', 'fus')").await;
    assert_eq!(
        swapped
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        0
    );
}

#[tokio::test]
async fn collate_utf8mb4_general_ci_accepted_case_insensitive() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let batch = rows(
        &session,
        "SELECT CASE WHEN 'YES' COLLATE utf8mb4_general_ci = 'yes' THEN 1 ELSE 0 END, CASE WHEN 'abc' COLLATE utf8mb4_general_ci LIKE 'A%' THEN 1 ELSE 0 END, CASE WHEN 'NO' = 'no' THEN 1 ELSE 0 END",
    )
    .await;
    let v = |i: usize| -> i64 {
        let c = batch.column(i);
        if let Some(a) = c.as_any().downcast_ref::<Int64Array>() {
            a.value(0)
        } else if let Some(a) = c.as_any().downcast_ref::<Int32Array>() {
            i64::from(a.value(0))
        } else {
            panic!("unexpected type {:?}", c.data_type());
        }
    };
    assert_eq!(v(0), 1);
    assert_eq!(v(1), 1);
    assert_eq!(v(2), 0);
}
