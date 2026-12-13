use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::SchemaRef;
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use super::*;
use crate::tests::{batch, text_at};

async fn column_strings(session: &EmbeddedSession<'_>, sql: &str, column: &str) -> Vec<String> {
    let output = session.execute_sql(sql).await.unwrap();
    let batch = match output {
        QueryOutput::Rows { mut stream, .. } => {
            let mut batches = Vec::new();
            while let Some(next) = stream.next().await {
                batches.push(next.unwrap());
            }
            if batches.is_empty() {
                return Vec::new();
            }
            assert_eq!(batches.len(), 1, "sql={sql}");
            batches.remove(0)
        }
        _other => panic!("expected rows for {sql}, got non-rows output"),
    };
    let index = batch.schema().index_of(column).unwrap();
    let values = batch
        .column(index)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..values.len())
        .filter(|&row| !values.is_null(row))
        .map(|row| values.value(row).to_owned())
        .collect()
}

async fn result_schema(session: &EmbeddedSession<'_>, sql: &str) -> SchemaRef {
    match session.execute_sql(sql).await.unwrap() {
        QueryOutput::Rows { schema, mut stream } => {
            while let Some(next) = stream.next().await {
                let _ = next.unwrap();
            }
            schema
        }
        _other => panic!("expected rows for {sql}, got non-rows output"),
    }
}

#[tokio::test]
async fn information_schema_visible_immediately_after_ddl() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();

    let before = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata ORDER BY SCHEMA_NAME",
        "SCHEMA_NAME",
    )
    .await;
    assert_eq!(before, vec!["information_schema".to_owned()]);

    session.execute_sql("CREATE DATABASE App").await.unwrap();
    let after_db = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata ORDER BY SCHEMA_NAME",
        "SCHEMA_NAME",
    )
    .await;
    assert_eq!(
        after_db,
        vec!["App".to_owned(), "information_schema".to_owned()]
    );

    session.execute_sql("USE App").await.unwrap();
    session
        .execute_sql("CREATE TABLE Orders (Id INT NOT NULL, Label VARCHAR(20))")
        .await
        .unwrap();

    let tables = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'App' ORDER BY TABLE_NAME",
        "TABLE_NAME",
    )
    .await;
    assert_eq!(tables, vec!["Orders".to_owned()]);

    let columns = column_strings(
        &session,
        "SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA = 'App' AND TABLE_NAME = 'Orders' ORDER BY ORDINAL_POSITION",
        "COLUMN_NAME",
    )
    .await;
    assert_eq!(columns, vec!["Id".to_owned(), "Label".to_owned()]);

    session.execute_sql("DROP TABLE Orders").await.unwrap();
    let tables_after_drop = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'App'",
        "TABLE_NAME",
    )
    .await;
    assert!(tables_after_drop.is_empty());
}

#[tokio::test]
async fn information_schema_preserves_identifier_case() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE `Db`").await.unwrap();
    session.execute_sql("USE `Db`").await.unwrap();
    session
        .execute_sql("CREATE TABLE `Orders` (Id INT, label VARCHAR(8))")
        .await
        .unwrap();

    let schemas = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME = 'Db'",
        "SCHEMA_NAME",
    )
    .await;
    assert_eq!(schemas, vec!["Db".to_owned()]);

    let wrong_schema = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'db'",
        "TABLE_NAME",
    )
    .await;
    assert!(wrong_schema.is_empty());
    let wrong_table = column_strings(
        &session,
        "SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA = 'Db' AND TABLE_NAME = 'orders'",
        "COLUMN_NAME",
    )
    .await;
    assert!(wrong_table.is_empty());

    let names = column_strings(
        &session,
        "SELECT COLUMN_NAME FROM information_schema.columns WHERE TABLE_SCHEMA = 'Db' AND TABLE_NAME = 'Orders' ORDER BY ORDINAL_POSITION",
        "COLUMN_NAME",
    )
    .await;
    assert_eq!(names, vec!["Id".to_owned(), "label".to_owned()]);
}

#[tokio::test]
async fn information_schema_table_schema_filter_and_show_consistency() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Alpha").await.unwrap();
    session.execute_sql("CREATE DATABASE Beta").await.unwrap();
    session.execute_sql("USE Alpha").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE Orders (Id INT NOT NULL COMMENT 'pk', Label VARCHAR(20)) UNIQUE KEY(Id)",
        )
        .await
        .unwrap();
    session.execute_sql("USE Beta").await.unwrap();
    session
        .execute_sql("CREATE TABLE Items (Sku INT)")
        .await
        .unwrap();

    let alpha_tables = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'Alpha' ORDER BY TABLE_NAME",
        "TABLE_NAME",
    )
    .await;
    assert_eq!(alpha_tables, vec!["Orders".to_owned()]);

    let show_databases = column_strings(&session, "SHOW DATABASES", "Database").await;
    let schemata = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata ORDER BY SCHEMA_NAME",
        "SCHEMA_NAME",
    )
    .await;
    assert_eq!(show_databases, schemata);

    session.execute_sql("USE Alpha").await.unwrap();
    let show_tables = column_strings(&session, "SHOW TABLES", "Tables_in_Alpha").await;
    assert_eq!(show_tables, alpha_tables);

    let show_columns = batch(
        session
            .execute_sql("SHOW COLUMNS FROM Orders")
            .await
            .unwrap(),
    )
    .await;
    let info = batch(
        session
            .execute_sql(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, COLUMN_COMMENT FROM information_schema.columns WHERE TABLE_SCHEMA = 'Alpha' AND TABLE_NAME = 'Orders' ORDER BY ORDINAL_POSITION",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(info.num_rows(), show_columns.num_rows());
    for row in 0..info.num_rows() {
        assert_eq!(text_at(&info, 0, row), text_at(&show_columns, 0, row));
        assert_eq!(text_at(&info, 1, row), text_at(&show_columns, 1, row));
        assert_eq!(text_at(&info, 2, row), text_at(&show_columns, 2, row));
        assert_eq!(text_at(&info, 3, row), text_at(&show_columns, 3, row));
    }
    let full = batch(
        session
            .execute_sql("SHOW FULL COLUMNS FROM Orders")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(text_at(&info, 4, 0), text_at(&full, 8, 0));
}

#[tokio::test]
async fn information_schema_column_sets_cover_bi_probe_fields() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    session.execute_sql("USE Db").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE T (Id INT, Name VARCHAR(10), WhenCol DATETIME, Amt DECIMAL(10,2))",
        )
        .await
        .unwrap();

    let schemata_fields: Vec<_> =
        result_schema(&session, "SELECT * FROM information_schema.schemata")
            .await
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
    assert!(schemata_fields.contains(&"SCHEMA_NAME".to_owned()));
    assert!(schemata_fields.contains(&"DEFAULT_CHARACTER_SET_NAME".to_owned()));

    let tables_fields: Vec<_> = result_schema(&session, "SELECT * FROM information_schema.tables")
        .await
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    for name in [
        "TABLE_SCHEMA",
        "TABLE_NAME",
        "TABLE_TYPE",
        "ENGINE",
        "TABLE_COMMENT",
    ] {
        assert!(tables_fields.iter().any(|f| f == name), "missing {name}");
    }

    let columns_fields: Vec<_> =
        result_schema(&session, "SELECT * FROM information_schema.columns")
            .await
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
    for name in [
        "TABLE_SCHEMA",
        "TABLE_NAME",
        "COLUMN_NAME",
        "ORDINAL_POSITION",
        "IS_NULLABLE",
        "DATA_TYPE",
        "COLUMN_TYPE",
        "COLUMN_KEY",
        "COLUMN_COMMENT",
        "CHARACTER_MAXIMUM_LENGTH",
        "NUMERIC_PRECISION",
        "NUMERIC_SCALE",
        "DATETIME_PRECISION",
    ] {
        assert!(columns_fields.iter().any(|f| f == name), "missing {name}");
    }

    let ordinal = batch(
        session
            .execute_sql(
                "SELECT ORDINAL_POSITION, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE FROM information_schema.columns WHERE TABLE_SCHEMA = 'Db' AND TABLE_NAME = 'T' AND COLUMN_NAME = 'Amt'",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        ordinal
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        4
    );
    assert_eq!(
        ordinal
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "decimal"
    );
}

#[tokio::test]
async fn information_schema_use_and_unqualified_select() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("USE information_schema").await.unwrap();
    let tables = column_strings(&session, "SHOW TABLES", "Tables_in_information_schema").await;
    assert_eq!(
        tables,
        vec![
            "columns".to_owned(),
            "schemata".to_owned(),
            "tables".to_owned()
        ]
    );
    let schemas = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM schemata ORDER BY SCHEMA_NAME",
        "SCHEMA_NAME",
    )
    .await;
    assert!(schemas.contains(&"information_schema".to_owned()));
}

#[tokio::test]
async fn information_schema_unknown_table_and_wrong_case_name() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let err = session
        .execute_sql("SELECT * FROM information_schema.views")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::TableNotFound);

    let err = session
        .execute_sql("SELECT * FROM information_schema.TABLES")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::TableNotFound);

    let err = session
        .execute_sql("USE Information_Schema")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
}
