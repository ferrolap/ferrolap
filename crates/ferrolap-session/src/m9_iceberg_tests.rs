//! M9-1A Iceberg external catalog end-to-end tests.

use std::fs;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_common::ErrorKind;
use parquet::arrow::ArrowWriter;

use crate::Engine;

fn write_parquet(path: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn write_iceberg_table(root: &std::path::Path, data_file: &std::path::Path) {
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    let data_uri = format!("file://{}", data_file.display());
    let manifest = format!(
        r#"{{"files":[{{"content":"data","file_path":"{data_uri}","file_format":"parquet","record_count":3,"file_size_in_bytes":1}}]}}"#
    );
    let manifest_path = metadata_dir.join("snap.manifest.json");
    fs::write(&manifest_path, manifest).unwrap();
    let manifest_list = format!(
        r#"{{"manifests":[{{"manifest_path":"file://{}","content":"data"}}]}}"#,
        manifest_path.display()
    );
    let manifest_list_path = metadata_dir.join("snap.manifest-list.json");
    fs::write(&manifest_list_path, manifest_list).unwrap();
    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u1",
          "location": "file://{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "file://{}", "schema-id": 0}}]
        }}"#,
        root.display(),
        manifest_list_path.display()
    );
    fs::write(metadata_dir.join("v1.metadata.json"), metadata).unwrap();
}

async fn column_i64(session: &crate::EmbeddedSession<'_>, sql: &str, column: &str) -> Vec<i64> {
    use ferrolap_protocol::QueryOutput;
    use futures::StreamExt;

    let output = session.execute_sql(sql).await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let mut values = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let idx = batch.schema().index_of(column).unwrap();
        let array = batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        values.extend(array.iter().map(|v| v.unwrap()));
    }
    values
}

#[tokio::test]
async fn m9_1a_external_catalog_select_insert_and_rejects() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1a-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let data_file = table_root.join("data").join("part.parquet");
    write_parquet(&data_file);
    write_iceberg_table(&table_root, &data_file);

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    let shown = session.execute_sql("SHOW EXTERNAL CATALOGS").await.unwrap();
    assert!(matches!(shown, ferrolap_protocol::QueryOutput::Rows { .. }));

    let ids = column_i64(&session, "SELECT id FROM ice.ns.t ORDER BY id", "id").await;
    assert_eq!(ids, vec![1, 2, 3]);

    let filtered = column_i64(
        &session,
        "SELECT id FROM ice.ns.t WHERE id >= 2 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(filtered, vec![2, 3]);

    let counted = column_i64(&session, "SELECT COUNT(*) AS c FROM ice.ns.t", "c").await;
    assert_eq!(counted, vec![3]);

    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.dst (id BIGINT, name VARCHAR(10))")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO app.dst SELECT id, name FROM ice.ns.t")
        .await
        .unwrap();
    let copied = column_i64(&session, "SELECT id FROM app.dst ORDER BY id", "id").await;
    assert_eq!(copied, vec![1, 2, 3]);

    match session
        .execute_sql("INSERT INTO ice.ns.t SELECT 1, 'x'")
        .await
    {
        Ok(_) => panic!("expected unsupported insert into external table"),
        Err(err) => assert_eq!(err.kind(), &ErrorKind::Unsupported),
    }

    let delete_root = warehouse.join("ns").join("del");
    write_parquet(&delete_root.join("data").join("part.parquet"));
    let metadata_dir = delete_root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::write(
        metadata_dir.join("snap.manifest.json"),
        r#"{"files":[{"content":"position_deletes","file_path":"file:///tmp/x","file_format":"parquet"}]}"#,
    )
    .unwrap();
    let mlist = metadata_dir.join("snap.manifest-list.json");
    fs::write(
        &mlist,
        format!(
            r#"{{"manifests":[{{"manifest_path":"file://{}","content":"data"}}]}}"#,
            metadata_dir.join("snap.manifest.json").display()
        ),
    )
    .unwrap();
    fs::write(
        metadata_dir.join("v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "current-snapshot-id": 1,
              "snapshots": [{{"snapshot-id": 1, "manifest-list": "file://{}", "schema-id": 0}}]
            }}"#,
            delete_root.display(),
            mlist.display()
        ),
    )
    .unwrap();
    match session.execute_sql("SELECT * FROM ice.ns.del").await {
        Ok(_) => panic!("expected unsupported delete-file snapshot"),
        Err(err) => assert_eq!(err.kind(), &ErrorKind::Unsupported),
    }

    session
        .execute_sql("DROP EXTERNAL CATALOG ice")
        .await
        .unwrap();
}
