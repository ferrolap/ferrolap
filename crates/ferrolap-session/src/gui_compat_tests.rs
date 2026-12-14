//! M7-01 GUI smoke fixes: LIMIT offset,count, SHOW [FULL] TABLES FROM|IN, SHOW TABLE STATUS.
use arrow::array::{Array, StringArray};
use arrow::util::display::array_value_to_string;
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use super::{EmbeddedSession, Engine};

async fn batch(result: QueryOutput) -> arrow::record_batch::RecordBatch {
    match result {
        QueryOutput::Rows { mut stream, .. } => {
            let mut batches = Vec::new();
            while let Some(next) = stream.next().await {
                batches.push(next.unwrap());
            }
            assert_eq!(batches.len(), 1, "expected one batch");
            batches.remove(0)
        }
        _other => panic!("expected rows, got non-rows output"),
    }
}

fn col_strings(batch: &arrow::record_batch::RecordBatch, index: usize) -> Vec<String> {
    let column = batch.column(index);
    (0..batch.num_rows())
        .map(|row| array_value_to_string(column.as_ref(), row).unwrap())
        .collect()
}

fn name_col(batch: &arrow::record_batch::RecordBatch) -> Vec<String> {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .map(|value| value.unwrap().to_owned())
        .collect()
}

async fn setup_gui_db(session: &EmbeddedSession<'_>) {
    session
        .execute_sql("CREATE DATABASE m7_gui_smoke")
        .await
        .unwrap();
    session.execute_sql("USE m7_gui_smoke").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE orders (id INT NOT NULL COMMENT 'pk', label VARCHAR(20), amount DECIMAL(10,2)) DUPLICATE KEY (id)",
        )
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO orders VALUES (1, 'a', 1.50), (2, 'b', 2.25), (3, 'c', 3.00)")
        .await
        .unwrap();
}

#[tokio::test]
async fn limit_offset_comma_matches_limit_count_offset() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_gui_db(&session).await;

    let comma = batch(
        session
            .execute_sql("SELECT id, label FROM orders ORDER BY id LIMIT 0, 200")
            .await
            .unwrap(),
    )
    .await;
    let offset = batch(
        session
            .execute_sql("SELECT id, label FROM orders ORDER BY id LIMIT 200 OFFSET 0")
            .await
            .unwrap(),
    )
    .await;
    let plain = batch(
        session
            .execute_sql("SELECT id, label FROM orders ORDER BY id LIMIT 200")
            .await
            .unwrap(),
    )
    .await;

    assert_eq!(col_strings(&comma, 0), ["1", "2", "3"]);
    assert_eq!(col_strings(&comma, 1), ["a", "b", "c"]);
    assert_eq!(col_strings(&comma, 0), col_strings(&offset, 0));
    assert_eq!(col_strings(&comma, 1), col_strings(&offset, 1));
    assert_eq!(col_strings(&comma, 0), col_strings(&plain, 0));
    assert_eq!(col_strings(&comma, 1), col_strings(&plain, 1));

    let skip = batch(
        session
            .execute_sql("SELECT id FROM orders ORDER BY id LIMIT 1, 2")
            .await
            .unwrap(),
    )
    .await;
    let skip_offset = batch(
        session
            .execute_sql("SELECT id FROM orders ORDER BY id LIMIT 2 OFFSET 1")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(col_strings(&skip, 0), ["2", "3"]);
    assert_eq!(col_strings(&skip, 0), col_strings(&skip_offset, 0));
}

#[tokio::test]
async fn show_tables_from_in_and_full() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_gui_db(&session).await;

    let current = batch(session.execute_sql("SHOW TABLES").await.unwrap()).await;
    assert_eq!(current.schema().fields().len(), 1);
    assert_eq!(current.schema().field(0).name(), "Tables_in_m7_gui_smoke");
    assert_eq!(name_col(&current), ["orders"]);

    for sql in [
        "SHOW TABLES FROM m7_gui_smoke",
        "SHOW TABLES IN m7_gui_smoke",
    ] {
        let shown = batch(session.execute_sql(sql).await.unwrap()).await;
        assert_eq!(shown.schema().fields().len(), 1, "{sql}");
        assert_eq!(
            shown.schema().field(0).name(),
            "Tables_in_m7_gui_smoke",
            "{sql}"
        );
        assert_eq!(name_col(&shown), ["orders"], "{sql}");
    }

    for sql in [
        "SHOW FULL TABLES FROM m7_gui_smoke",
        "SHOW FULL TABLES IN m7_gui_smoke",
        "SHOW FULL TABLES",
    ] {
        let shown = batch(session.execute_sql(sql).await.unwrap()).await;
        assert_eq!(shown.schema().fields().len(), 2, "{sql}");
        assert_eq!(
            shown.schema().field(0).name(),
            "Tables_in_m7_gui_smoke",
            "{sql}"
        );
        assert_eq!(shown.schema().field(1).name(), "Table_type", "{sql}");
        assert_eq!(name_col(&shown), ["orders"], "{sql}");
        assert_eq!(col_strings(&shown, 1), ["BASE TABLE"], "{sql}");
    }

    // FROM/IN works without a selected database.
    let other = engine.open_embedded_session();
    let err = other.execute_sql("SHOW TABLES").await.err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
    let from_other = batch(
        other
            .execute_sql("SHOW TABLES FROM m7_gui_smoke")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&from_other), ["orders"]);
    let full_other = batch(
        other
            .execute_sql("SHOW FULL TABLES IN m7_gui_smoke")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&full_other), ["orders"]);
    assert_eq!(col_strings(&full_other, 1), ["BASE TABLE"]);
}

#[tokio::test]
async fn show_full_tables_lists_information_schema_views() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let shown = batch(
        session
            .execute_sql("SHOW FULL TABLES FROM information_schema")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        shown.schema().field(0).name(),
        "Tables_in_information_schema"
    );
    assert_eq!(shown.schema().field(1).name(), "Table_type");
    let names = name_col(&shown);
    let types = col_strings(&shown, 1);
    assert!(names.contains(&"tables".to_owned()), "{names:?}");
    assert!(names.contains(&"columns".to_owned()), "{names:?}");
    assert!(types.iter().all(|t| t == "VIEW"), "{types:?}");
}


#[tokio::test]
async fn show_table_status_from_like_and_shapes() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_gui_db(&session).await;

    let columns = [
        "Name",
        "Engine",
        "Version",
        "Row_format",
        "Rows",
        "Avg_row_length",
        "Data_length",
        "Max_data_length",
        "Index_length",
        "Data_free",
        "Auto_increment",
        "Create_time",
        "Update_time",
        "Check_time",
        "Collation",
        "Checksum",
        "Create_options",
        "Comment",
    ];

    let like_orders = batch(
        session
            .execute_sql("SHOW TABLE STATUS FROM `m7_gui_smoke` LIKE 'orders'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(like_orders.num_columns(), 18);
    for (index, name) in columns.iter().enumerate() {
        assert_eq!(like_orders.schema().field(index).name(), *name, "{name}");
    }
    assert_eq!(like_orders.num_rows(), 1);
    assert_eq!(name_col(&like_orders), ["orders"]);
    assert!(like_orders.column(1).is_null(0), "Engine stays NULL");
    assert!(like_orders.column(2).is_null(0), "Version stays NULL");
    assert!(like_orders.column(6).is_null(0), "Data_length stays NULL");
    assert_eq!(col_strings(&like_orders, 17), [""], "Comment empty string");

    let from_db = batch(
        session
            .execute_sql("SHOW TABLE STATUS FROM m7_gui_smoke")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&from_db), ["orders"]);

    let current = batch(session.execute_sql("SHOW TABLE STATUS").await.unwrap()).await;
    assert_eq!(name_col(&current), ["orders"]);

    let like_none = batch(
        session
            .execute_sql("SHOW TABLE STATUS FROM m7_gui_smoke LIKE 'missing%'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(like_none.num_rows(), 0);
    assert_eq!(like_none.num_columns(), 18);

    // Same values as information_schema.tables for orders.
    let info = batch(
        session
            .execute_sql(
                "SELECT TABLE_NAME, ENGINE, DATA_LENGTH, TABLE_COMMENT                  FROM information_schema.tables                  WHERE TABLE_SCHEMA = 'm7_gui_smoke' AND TABLE_NAME = 'orders'",
            )
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(col_strings(&info, 0), ["orders"]);
    assert!(info.column(1).is_null(0));
    assert!(info.column(2).is_null(0));
    assert_eq!(col_strings(&info, 3), [""]);

    // FROM works without a selected database.
    let other = engine.open_embedded_session();
    let from_other = batch(
        other
            .execute_sql("SHOW TABLE STATUS FROM m7_gui_smoke LIKE 'orders'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&from_other), ["orders"]);

    // Existing SHOW TABLES / FULL TABLES still work.
    let tables = batch(
        session
            .execute_sql("SHOW TABLES FROM m7_gui_smoke")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&tables), ["orders"]);
    let full = batch(
        session
            .execute_sql("SHOW FULL TABLES FROM m7_gui_smoke")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&full), ["orders"]);
    assert_eq!(col_strings(&full, 1), ["BASE TABLE"]);
}

#[tokio::test]
async fn show_table_status_in_alias_and_no_database() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    setup_gui_db(&session).await;

    let shown = batch(
        session
            .execute_sql("SHOW TABLE STATUS IN m7_gui_smoke LIKE 'ord%'")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(name_col(&shown), ["orders"]);

    let other = engine.open_embedded_session();
    let err = other.execute_sql("SHOW TABLE STATUS").await.err().unwrap();
    assert_eq!(err.kind(), &ErrorKind::DatabaseNotFound);
}
