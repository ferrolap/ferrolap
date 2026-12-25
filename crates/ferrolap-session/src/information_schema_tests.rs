use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::SchemaRef;
use ferrolap_common::{AlreadyExistsTarget, ErrorKind};
use ferrolap_protocol::{
    ClientInfo, IdentifierPolicyKind, Principal, QueryBackend, QueryOutput, SessionHandle,
    SessionOptions, SqlDialectKind,
};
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
            "key_column_usage".to_owned(),
            "referential_constraints".to_owned(),
            "schemata".to_owned(),
            "statistics".to_owned(),
            "table_constraints".to_owned(),
            "tables".to_owned(),
            "views".to_owned()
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
        .execute_sql("SELECT * FROM information_schema.routines")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::TableNotFound);

    // 虚拟视图名按 ASCII 大小写不敏感匹配。
    let tables = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'information_schema' ORDER BY TABLE_NAME",
        "TABLE_NAME",
    )
    .await;
    assert_eq!(
        tables,
        vec![
            "columns".to_owned(),
            "key_column_usage".to_owned(),
            "referential_constraints".to_owned(),
            "schemata".to_owned(),
            "statistics".to_owned(),
            "table_constraints".to_owned(),
            "tables".to_owned(),
            "views".to_owned()
        ]
    );

    session.execute_sql("USE Information_Schema").await.unwrap();
    // 会话当前库保存规范小写，随后 SHOW TABLES / 未限定查询可用。
    let shown = column_strings(&session, "SHOW TABLES", "Tables_in_information_schema").await;
    assert_eq!(
        shown,
        vec![
            "columns".to_owned(),
            "key_column_usage".to_owned(),
            "referential_constraints".to_owned(),
            "schemata".to_owned(),
            "statistics".to_owned(),
            "table_constraints".to_owned(),
            "tables".to_owned(),
            "views".to_owned()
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

/// 把 `SHOW COLUMNS` / `DESC` 结果的每一行取成文本（NULL 记为 None）。
async fn described_rows(
    session: &EmbeddedSession<'_>,
    sql: &str,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let result = batch(session.execute_sql(sql).await.unwrap()).await;
    let names = result
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let rows = (0..result.num_rows())
        .map(|row| {
            (0..names.len())
                .map(|column| text_at(&result, column, row).map(str::to_owned))
                .collect()
        })
        .collect();
    (names, rows)
}

/// `information_schema.columns` 中某个虚拟视图的 (列名, COLUMN_TYPE, 可空性)。
async fn virtual_column_descriptions(
    session: &EmbeddedSession<'_>,
    view: &str,
) -> Vec<(String, String, String)> {
    let result = batch(
        session
            .execute_sql(&format!(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.columns WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = '{view}' ORDER BY ORDINAL_POSITION"
            ))
            .await
            .unwrap(),
    )
    .await;
    (0..result.num_rows())
        .map(|row| {
            (
                text_at(&result, 0, row).unwrap().to_owned(),
                text_at(&result, 1, row).unwrap().to_owned(),
                text_at(&result, 2, row).unwrap().to_owned(),
            )
        })
        .collect()
}

fn text(value: &str) -> Option<String> {
    Some(value.to_owned())
}

#[tokio::test]
async fn show_columns_describes_qualified_information_schema_views() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE App").await.unwrap();
    session.execute_sql("USE App").await.unwrap();

    for view in ["schemata", "tables", "columns"] {
        let expected = virtual_column_descriptions(&session, view).await;
        assert!(!expected.is_empty(), "{view}");
        let (names, rows) = described_rows(
            &session,
            &format!("SHOW COLUMNS FROM information_schema.{view}"),
        )
        .await;
        assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
        assert_eq!(rows.len(), expected.len(), "{view}");
        for (row, (name, column_type, nullable)) in rows.iter().zip(&expected) {
            assert_eq!(row[0].as_deref(), Some(name.as_str()), "{view}");
            assert_eq!(row[1].as_deref(), Some(column_type.as_str()), "{view}");
            assert!(matches!(column_type.as_str(), "VARCHAR(1024)" | "BIGINT"));
            assert_eq!(row[2].as_deref(), Some(nullable.as_str()), "{view}");
            assert_eq!(row[3], text(""));
            assert_eq!(row[4], None);
            assert_eq!(row[5], text(""));
        }
    }

    let (_, schemata) =
        described_rows(&session, "SHOW COLUMNS FROM information_schema.schemata").await;
    assert_eq!(
        schemata
            .iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>(),
        [
            text("CATALOG_NAME"),
            text("SCHEMA_NAME"),
            text("DEFAULT_CHARACTER_SET_NAME"),
            text("DEFAULT_COLLATION_NAME"),
            text("SQL_PATH"),
        ]
    );
    assert_eq!(schemata[4][2], text("YES"));
    let (_, tables) = described_rows(&session, "DESCRIBE information_schema.tables").await;
    assert!(
        tables
            .iter()
            .any(|row| row[0] == text("TABLE_ROWS") && row[1] == text("BIGINT"))
    );
}

#[tokio::test]
async fn show_columns_describes_unqualified_views_in_information_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE App").await.unwrap();
    session.execute_sql("USE App").await.unwrap();
    let qualified = [
        described_rows(&session, "SHOW COLUMNS FROM information_schema.schemata")
            .await
            .1,
        described_rows(&session, "SHOW COLUMNS FROM information_schema.tables")
            .await
            .1,
        described_rows(&session, "SHOW COLUMNS FROM information_schema.columns")
            .await
            .1,
    ];

    session.execute_sql("USE information_schema").await.unwrap();
    for (view, expected) in ["schemata", "tables", "columns"].iter().zip(&qualified) {
        for sql in [
            format!("SHOW COLUMNS FROM {view}"),
            format!("DESC {view}"),
            format!("DESCRIBE {view}"),
            format!("SHOW COLUMNS FROM information_schema.{view}"),
        ] {
            let (_, rows) = described_rows(&session, &sql).await;
            assert_eq!(&rows, expected, "{sql}");
        }
    }
    let expected = virtual_column_descriptions(&session, "columns").await;
    let (_, rows) = described_rows(&session, "SHOW COLUMNS FROM columns").await;
    assert_eq!(rows.len(), expected.len());
    for (row, (name, column_type, nullable)) in rows.iter().zip(&expected) {
        assert_eq!(row[0].as_deref(), Some(name.as_str()));
        assert_eq!(row[1].as_deref(), Some(column_type.as_str()));
        assert_eq!(row[2].as_deref(), Some(nullable.as_str()));
    }
}

#[tokio::test]
async fn show_full_columns_and_desc_describe_information_schema_views() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();

    let (names, rows) = described_rows(
        &session,
        "SHOW FULL COLUMNS FROM information_schema.columns",
    )
    .await;
    assert_eq!(
        names,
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
    let expected = virtual_column_descriptions(&session, "columns").await;
    assert_eq!(rows.len(), expected.len());
    for (row, (name, column_type, nullable)) in rows.iter().zip(&expected) {
        assert_eq!(row[0].as_deref(), Some(name.as_str()));
        assert_eq!(row[1].as_deref(), Some(column_type.as_str()));
        assert_eq!(row[2], None);
        assert_eq!(row[3].as_deref(), Some(nullable.as_str()));
        assert_eq!(row[4], text(""));
        assert_eq!(row[5], None);
        assert_eq!(row[6], text(""));
        assert_eq!(row[7], text(""));
        assert_eq!(row[8], text(""));
    }
    assert!(
        rows.iter()
            .any(|row| row[0] == text("ORDINAL_POSITION") && row[1] == text("BIGINT"))
    );
    let (_, from_in) = described_rows(
        &session,
        "SHOW FULL COLUMNS FROM columns IN information_schema",
    )
    .await;
    assert_eq!(from_in, rows);

    let (names, desc) = described_rows(&session, "DESC information_schema.tables").await;
    assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
    let (_, describe) = described_rows(&session, "DESCRIBE information_schema.tables").await;
    assert_eq!(describe, desc);
    let expected = virtual_column_descriptions(&session, "tables").await;
    assert_eq!(desc.len(), expected.len());
    for (row, (name, column_type, nullable)) in desc.iter().zip(&expected) {
        assert_eq!(row[0].as_deref(), Some(name.as_str()));
        assert_eq!(row[1].as_deref(), Some(column_type.as_str()));
        assert_eq!(row[2].as_deref(), Some(nullable.as_str()));
    }
}

#[tokio::test]
async fn show_columns_unknown_information_schema_view_is_table_not_found() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "SHOW COLUMNS FROM information_schema.routines",
        "SHOW FULL COLUMNS FROM information_schema.routines",
        "DESC information_schema.routines",
        "DESCRIBE information_schema.routines",
    ] {
        assert_eq!(
            session.execute_sql(sql).await.err().unwrap().kind(),
            &ErrorKind::TableNotFound,
            "{sql}"
        );
    }

    // 虚拟视图名大小写变体应成功。
    for sql in [
        "SHOW COLUMNS FROM information_schema.TABLES",
        "DESC information_schema.Schemata",
        "DESC Information_Schema.schemata",
    ] {
        let (names, rows) = described_rows(&session, sql).await;
        assert_eq!(
            names,
            ["Field", "Type", "Null", "Key", "Default", "Extra"],
            "{sql}"
        );
        assert!(!rows.is_empty(), "{sql}");
    }

    session.execute_sql("USE information_schema").await.unwrap();
    for sql in ["SHOW COLUMNS FROM routines", "DESC routines"] {
        assert_eq!(
            session.execute_sql(sql).await.err().unwrap().kind(),
            &ErrorKind::TableNotFound,
            "{sql}"
        );
    }
    let (names, rows) = described_rows(&session, "DESCRIBE TABLES").await;
    assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
    assert!(!rows.is_empty());

    // 当前库不是 information_schema 时，未限定的视图名仍按当前库查 catalog。
    session.execute_sql("CREATE DATABASE App").await.unwrap();
    session.execute_sql("USE App").await.unwrap();
    assert_eq!(
        session
            .execute_sql("SHOW COLUMNS FROM schemata")
            .await
            .err()
            .unwrap()
            .kind(),
        &ErrorKind::TableNotFound
    );
    // 限定名仍可按大小写不敏感规则描述虚拟视图。
    let (_, rows) = described_rows(&session, "DESC Information_Schema.schemata").await;
    assert!(!rows.is_empty());
}

#[tokio::test]
async fn show_columns_user_tables_unchanged_by_information_schema_support() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    session.execute_sql("USE Db").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE Orders (Id INT NOT NULL COMMENT 'pk', Label VARCHAR(20)) UNIQUE KEY(Id)",
        )
        .await
        .unwrap();
    for sql in [
        "DESC Orders",
        "DESCRIBE Db.Orders",
        "SHOW COLUMNS FROM Orders",
    ] {
        let (names, rows) = described_rows(&session, sql).await;
        assert_eq!(names, ["Field", "Type", "Null", "Key", "Default", "Extra"]);
        assert_eq!(
            rows,
            vec![
                vec![
                    text("Id"),
                    text("INT"),
                    text("NO"),
                    text("UNI"),
                    None,
                    text("")
                ],
                vec![
                    text("Label"),
                    text("VARCHAR(20)"),
                    text("YES"),
                    text(""),
                    None,
                    text("")
                ],
            ],
            "{sql}"
        );
    }
    let (names, rows) = described_rows(&session, "SHOW FULL COLUMNS FROM Db.Orders").await;
    assert_eq!(
        names,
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
    assert_eq!(
        rows[0],
        vec![
            text("Id"),
            text("INT"),
            None,
            text("NO"),
            text("UNI"),
            None,
            text(""),
            text(""),
            text("pk"),
        ]
    );

    // 用户库里确实存在同名表时，未限定名仍描述该用户表。
    session
        .execute_sql("CREATE TABLE tables (Id BIGINT)")
        .await
        .unwrap();
    let (_, rows) = described_rows(&session, "SHOW COLUMNS FROM tables").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], text("Id"));
    let (_, rows) = described_rows(&session, "SHOW COLUMNS FROM information_schema.tables").await;
    assert_eq!(rows.len(), 21);
}

#[tokio::test]
async fn information_schema_accepts_uppercase_qualified_names() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE App").await.unwrap();

    for (sql, column) in [
        (
            "SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA ORDER BY SCHEMA_NAME",
            "SCHEMA_NAME",
        ),
        (
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'information_schema' ORDER BY TABLE_NAME",
            "TABLE_NAME",
        ),
        (
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_NAME = 'schemata' ORDER BY ORDINAL_POSITION",
            "COLUMN_NAME",
        ),
        (
            "SELECT SCHEMA_NAME FROM `INFORMATION_SCHEMA`.`SCHEMATA` ORDER BY SCHEMA_NAME",
            "SCHEMA_NAME",
        ),
    ] {
        let values = column_strings(&session, sql, column).await;
        assert!(!values.is_empty(), "{sql}");
    }

    session.execute_sql("USE INFORMATION_SCHEMA").await.unwrap();
    let shown = column_strings(&session, "SHOW TABLES", "Tables_in_information_schema").await;
    assert_eq!(
        shown,
        vec![
            "columns".to_owned(),
            "key_column_usage".to_owned(),
            "referential_constraints".to_owned(),
            "schemata".to_owned(),
            "statistics".to_owned(),
            "table_constraints".to_owned(),
            "tables".to_owned(),
            "views".to_owned()
        ]
    );
    let schemas = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM schemata ORDER BY SCHEMA_NAME",
        "SCHEMA_NAME",
    )
    .await;
    assert!(schemas.contains(&"App".to_owned()));
    assert!(schemas.contains(&"information_schema".to_owned()));
}

#[tokio::test]
async fn information_schema_predicate_string_stays_case_sensitive() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    // 谓词字符串不是标识符：大写库名不会匹配规范小写的 SCHEMA_NAME。
    let rows = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME = 'INFORMATION_SCHEMA'",
        "SCHEMA_NAME",
    )
    .await;
    assert!(rows.is_empty());
    let rows = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata WHERE SCHEMA_NAME = 'information_schema'",
        "SCHEMA_NAME",
    )
    .await;
    assert_eq!(rows, vec!["information_schema".to_owned()]);
}

#[tokio::test]
async fn create_database_rejects_information_schema_case_variants() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE information_schema",
        "CREATE DATABASE INFORMATION_SCHEMA",
        "CREATE DATABASE Information_Schema",
        "CREATE DATABASE `INFORMATION_SCHEMA`",
    ] {
        let err = session.execute_sql(sql).await.err().unwrap();
        assert!(
            matches!(
                err.kind(),
                ErrorKind::AlreadyExists(AlreadyExistsTarget::Database)
            ),
            "{sql}: {err:?}"
        );
    }
    session
        .execute_sql("CREATE DATABASE IF NOT EXISTS INFORMATION_SCHEMA")
        .await
        .unwrap();
}

#[tokio::test]
async fn drop_database_does_not_remove_virtual_information_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    for sql in [
        "DROP DATABASE information_schema",
        "DROP DATABASE INFORMATION_SCHEMA",
        "DROP DATABASE Information_Schema",
    ] {
        let err = session.execute_sql(sql).await.err().unwrap();
        assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound, "{sql}");
    }
    session
        .execute_sql("DROP DATABASE IF EXISTS INFORMATION_SCHEMA")
        .await
        .unwrap();
    // 虚拟库仍可查询。
    let schemas = column_strings(
        &session,
        "SELECT SCHEMA_NAME FROM information_schema.schemata",
        "SCHEMA_NAME",
    )
    .await;
    assert!(schemas.contains(&"information_schema".to_owned()));
}

#[tokio::test]
async fn connection_initial_db_accepts_information_schema_case_variants() {
    let engine = Engine::open();
    for name in [
        "information_schema",
        "INFORMATION_SCHEMA",
        "Information_Schema",
    ] {
        let session = engine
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
                    initial_db: Some(name.to_owned()),
                },
            )
            .await
            .unwrap();
        let shown = column_strings_backend(&engine, &session, "SHOW TABLES").await;
        assert_eq!(
            shown,
            vec![
                "columns".to_owned(),
                "key_column_usage".to_owned(),
                "referential_constraints".to_owned(),
                "schemata".to_owned(),
                "statistics".to_owned(),
                "table_constraints".to_owned(),
                "tables".to_owned(),
                "views".to_owned()
            ],
            "{name}"
        );
        engine.close_session(session).await;
    }
}

#[tokio::test]
async fn prepared_select_accepts_information_schema_case_variants() {
    let engine = Engine::open();
    let session = engine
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
        .await
        .unwrap();
    let prepared = engine
        .prepare(
            &session,
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'information_schema' ORDER BY TABLE_NAME",
        )
        .await
        .unwrap();
    let output = engine
        .execute_prepared(&session, prepared.id, vec![])
        .await
        .unwrap();
    let values = backend_column_strings(output, 0).await;
    assert_eq!(
        values,
        vec![
            Some("columns".to_owned()),
            Some("key_column_usage".to_owned()),
            Some("referential_constraints".to_owned()),
            Some("schemata".to_owned()),
            Some("statistics".to_owned()),
            Some("table_constraints".to_owned()),
            Some("tables".to_owned()),
            Some("views".to_owned())
        ]
    );
    engine.close_session(session).await;
}

async fn column_strings_backend(
    engine: &Engine,
    session: &SessionHandle,
    sql: &str,
) -> Vec<String> {
    backend_column_strings(engine.execute(session, sql).await.unwrap(), 0)
        .await
        .into_iter()
        .flatten()
        .collect()
}

async fn backend_column_strings(output: QueryOutput, column: usize) -> Vec<Option<String>> {
    let batch = batch(output).await;
    let values = batch
        .column(column)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    values
        .iter()
        .map(|value| value.map(str::to_owned))
        .collect()
}

// ---- S1-P1：information_schema.views ----

async fn all_rows(
    session: &EmbeddedSession<'_>,
    sql: &str,
) -> (SchemaRef, Vec<Vec<Option<String>>>) {
    let output = session.execute_sql(sql).await.unwrap();
    let schema = match &output {
        QueryOutput::Rows { schema, .. } => schema.clone(),
        _other => panic!("expected rows for {sql}, got non-rows output"),
    };
    let result = batch(output).await;
    let rows = (0..result.num_rows())
        .map(|row| {
            (0..result.num_columns())
                .map(|column| text_at(&result, column, row).map(str::to_owned))
                .collect()
        })
        .collect();
    (schema, rows)
}

const VIEWS_COLUMN_NAMES: [&str; 10] = [
    "TABLE_CATALOG",
    "TABLE_SCHEMA",
    "TABLE_NAME",
    "VIEW_DEFINITION",
    "CHECK_OPTION",
    "IS_UPDATABLE",
    "DEFINER",
    "SECURITY_TYPE",
    "CHARACTER_SET_CLIENT",
    "COLLATION_CONNECTION",
];

fn views_row(schema: &str, name: &str, definition: &str) -> Vec<Option<String>> {
    [
        "def",
        schema,
        name,
        definition,
        "NONE",
        "NO",
        "",
        "DEFINER",
        "utf8mb4",
        "utf8mb4_general_ci",
    ]
    .iter()
    .map(|value| Some((*value).to_owned()))
    .collect()
}

#[tokio::test]
async fn s1p1_information_schema_views_empty_has_ten_column_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE App").await.unwrap();
    session.execute_sql("USE App").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id INT)")
        .await
        .unwrap();
    for sql in [
        "SELECT * FROM information_schema.views",
        "SELECT * FROM INFORMATION_SCHEMA.VIEWS",
        "SELECT * FROM Information_Schema.Views",
    ] {
        let (schema, rows) = all_rows(&session, sql).await;
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, VIEWS_COLUMN_NAMES, "{sql}");
        for field in schema.fields() {
            assert_eq!(
                field.data_type(),
                &arrow::datatypes::DataType::Utf8,
                "{sql} {}",
                field.name()
            );
            assert!(!field.is_nullable(), "{sql} {}", field.name());
        }
        assert!(rows.is_empty(), "{sql}: {rows:?}");
    }
}

#[tokio::test]
async fn s1p1_user_views_listed_in_views_and_tables_until_dropped() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE App").await.unwrap();
    session.execute_sql("CREATE DATABASE Other").await.unwrap();
    session.execute_sql("USE App").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id INT, v INT)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE VIEW v1 AS SELECT id FROM t WHERE v > 1")
        .await
        .unwrap();
    session.execute_sql("USE Other").await.unwrap();
    session
        .execute_sql("CREATE TABLE u (id INT)")
        .await
        .unwrap();
    session
        .execute_sql("CREATE VIEW Beta AS SELECT id FROM u")
        .await
        .unwrap();
    session
        .execute_sql("CREATE VIEW alpha AS SELECT id FROM u")
        .await
        .unwrap();

    let app = engine
        .catalog
        .database_by_name("App")
        .await
        .unwrap()
        .unwrap();
    let other = engine
        .catalog
        .database_by_name("Other")
        .await
        .unwrap()
        .unwrap();
    let v1 = engine
        .catalog
        .list_views(app.id)
        .await
        .unwrap()
        .into_iter()
        .find(|view| view.name == "v1")
        .unwrap();
    let other_views = engine.catalog.list_views(other.id).await.unwrap();
    let names: Vec<&str> = other_views.iter().map(|view| view.name.as_str()).collect();
    assert_eq!(names, ["alpha", "Beta"]);
    let def = |name: &str| {
        other_views
            .iter()
            .find(|view| view.name == name)
            .unwrap()
            .query
            .clone()
    };

    let (_, rows) = all_rows(&session, "SELECT * FROM information_schema.views").await;
    assert_eq!(
        rows,
        vec![
            views_row("App", "v1", &v1.query),
            views_row("Other", "Beta", &def("Beta")),
            views_row("Other", "alpha", &def("alpha")),
        ]
    );
    assert!(v1.query.contains("WHERE"), "{}", v1.query);

    let (_, projected) = all_rows(
        &session,
        "SELECT table_schema, table_name, view_definition, is_updatable FROM information_schema.views WHERE table_name = 'v1'",
    )
    .await;
    assert_eq!(
        projected,
        vec![vec![
            Some("App".to_owned()),
            Some("v1".to_owned()),
            Some(v1.query.clone()),
            Some("NO".to_owned()),
        ]]
    );

    let (_, listed) = all_rows(
        &session,
        "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.tables WHERE TABLE_NAME IN ('v1', 'alpha', 'Beta') ORDER BY TABLE_SCHEMA, TABLE_NAME",
    )
    .await;
    assert_eq!(
        listed,
        vec![
            vec![text("App"), text("v1"), text("VIEW")],
            vec![text("Other"), text("Beta"), text("VIEW")],
            vec![text("Other"), text("alpha"), text("VIEW")],
        ]
    );
    let (_, base) = all_rows(
        &session,
        "SELECT TABLE_TYPE FROM information_schema.tables WHERE TABLE_SCHEMA = 'App' AND TABLE_NAME = 't'",
    )
    .await;
    assert_eq!(base, vec![vec![text("BASE TABLE")]]);

    // 用户库 SHOW [FULL] TABLES 仍只列基表。
    for db in ["App", "Other"] {
        let shown = column_strings(
            &session,
            &format!("SHOW TABLES FROM {db}"),
            &format!("Tables_in_{db}"),
        )
        .await;
        let expected = if db == "App" { "t" } else { "u" };
        assert_eq!(shown, vec![expected.to_owned()], "{db}");
        let (_, full) = all_rows(&session, &format!("SHOW FULL TABLES FROM {db}")).await;
        assert_eq!(full, vec![vec![text(expected), text("BASE TABLE")]], "{db}");
    }

    session.execute_sql("USE App").await.unwrap();
    session.execute_sql("DROP VIEW v1").await.unwrap();
    let gone = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.views",
        "TABLE_NAME",
    )
    .await;
    assert_eq!(gone, vec!["Beta".to_owned(), "alpha".to_owned()]);
    let gone_tables = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'App'",
        "TABLE_NAME",
    )
    .await;
    assert_eq!(gone_tables, vec!["t".to_owned()]);

    session
        .execute_sql("DROP DATABASE Other FORCE")
        .await
        .unwrap();
    let remaining = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.views",
        "TABLE_NAME",
    )
    .await;
    assert!(remaining.is_empty(), "{remaining:?}");
    assert!(
        engine
            .catalog
            .list_views(other.id)
            .await
            .unwrap()
            .is_empty()
    );
    let other_tables = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'Other'",
        "TABLE_NAME",
    )
    .await;
    assert!(other_tables.is_empty(), "{other_tables:?}");
}

#[tokio::test]
async fn s1p1_views_columns_match_desc_and_show_columns() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let shown = column_strings(
        &session,
        "SHOW TABLES FROM information_schema",
        "Tables_in_information_schema",
    )
    .await;
    assert!(shown.contains(&"views".to_owned()), "{shown:?}");
    let (_, full) = all_rows(&session, "SHOW FULL TABLES FROM information_schema").await;
    assert!(
        full.contains(&vec![text("views"), text("VIEW")]),
        "{full:?}"
    );
    let listed = column_strings(
        &session,
        "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA = 'information_schema' AND TABLE_TYPE = 'VIEW' ORDER BY TABLE_NAME",
        "TABLE_NAME",
    )
    .await;
    assert_eq!(listed, shown);

    let expected = virtual_column_descriptions(&session, "views").await;
    let names: Vec<&str> = expected.iter().map(|(name, _, _)| name.as_str()).collect();
    assert_eq!(names, VIEWS_COLUMN_NAMES);
    for sql in [
        "DESC information_schema.views",
        "SHOW FULL COLUMNS FROM information_schema.views",
        "SHOW COLUMNS FROM information_schema.VIEWS",
    ] {
        let (_, rows) = described_rows(&session, sql).await;
        assert_eq!(rows.len(), expected.len(), "{sql}");
        // SHOW FULL COLUMNS 在 Type 之后多一列 Collation。
        let null_index = if sql.starts_with("SHOW FULL") { 3 } else { 2 };
        for (row, (name, column_type, nullable)) in rows.iter().zip(&expected) {
            assert_eq!(row[0].as_deref(), Some(name.as_str()), "{sql}");
            assert_eq!(row[1].as_deref(), Some(column_type.as_str()), "{sql}");
            assert_eq!(row[null_index].as_deref(), Some(nullable.as_str()), "{sql}");
        }
    }
    let from_columns = column_strings(
        &session,
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'information_schema' AND table_name = 'views' ORDER BY ordinal_position",
        "column_name",
    )
    .await;
    assert_eq!(from_columns, VIEWS_COLUMN_NAMES.map(str::to_owned).to_vec());
}
