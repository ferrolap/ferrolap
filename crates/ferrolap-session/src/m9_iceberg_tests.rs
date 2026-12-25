//! M9 Iceberg external catalog end-to-end tests (JSON stubs + Avro manifests).

use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use ferrolap_common::ErrorKind;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestFileEntry,
};
use ferrolap_query::iceberg::{ManifestEntryWrite, write_manifest_avro, write_manifest_list_avro};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;

use crate::Engine;

fn write_parquet(path: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("name", DataType::Utf8, true, 2),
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

fn write_iceberg_table_json(root: &std::path::Path, data_file: &std::path::Path) {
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

fn write_position_delete_parquet(path: &std::path::Path, data_uri: &str, positions: &[i64]) {
    let schema = Arc::new(Schema::new(vec![
        fid("file_path", DataType::Utf8, false, 2147483546),
        fid("pos", DataType::Int64, false, 2147483545),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![data_uri; positions.len()])),
            Arc::new(Int64Array::from(positions.to_vec())),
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

fn data_file_entry(path: &std::path::Path, record_count: i64) -> DataFileEntry {
    let meta = fs::metadata(path).unwrap();
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: format!("file://{}", path.display()),
        file_format: IcebergFileFormat::Parquet,
        record_count,
        file_size_in_bytes: meta.len() as i64,
        sequence_number: 0,
        equality_ids: Vec::new(),
        partition: Default::default(),
        lower_bounds: Default::default(),
        upper_bounds: Default::default(),
        value_counts: Default::default(),
        null_value_counts: Default::default(),
    }
}

fn write_iceberg_table_avro(
    root: &std::path::Path,
    live_files: &[(std::path::PathBuf, i64)],
    deleted_files: &[(std::path::PathBuf, i64)],
) {
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    let mut entries = Vec::new();
    for (path, count) in live_files {
        entries.push(ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file: data_file_entry(path, *count),
        });
    }
    for (path, count) in deleted_files {
        entries.push(ManifestEntryWrite {
            status: 2,
            sequence_number: Some(0),
            file: data_file_entry(path, *count),
        });
    }
    let manifest_bytes = write_manifest_avro(&entries).unwrap();
    let manifest_path = metadata_dir.join("snap-m0.avro");
    fs::write(&manifest_path, &manifest_bytes).unwrap();
    let list_bytes = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("file://{}", manifest_path.display()),
        manifest_length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 0,
        min_sequence_number: 0,
        added_snapshot_id: None,
        added_files_count: Some(live_files.len() as i32),
        existing_files_count: Some(0),
        deleted_files_count: Some(deleted_files.len() as i32),
        partitions: Vec::new(),
    }])
    .unwrap();
    let list_path = metadata_dir.join("snap-m0-list.avro");
    fs::write(&list_path, &list_bytes).unwrap();
    let metadata = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-avro",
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
        list_path.display()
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

async fn serve_rest(body_for: Arc<dyn Fn(&str) -> String + Send + Sync>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let body_for = Arc::clone(&body_for);
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let _ = http1::Builder::new()
                    .serve_connection(
                        io,
                        service_fn(move |req: Request<Incoming>| {
                            let body_for = Arc::clone(&body_for);
                            async move {
                                let path = req.uri().path().to_owned();
                                let body = body_for(&path);
                                Ok::<_, Infallible>(Response::new(Full::new(Bytes::from(body))))
                            }
                        }),
                    )
                    .await;
            });
        }
    });
    addr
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
    write_iceberg_table_json(&table_root, &data_file);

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

    // M9-3A: position deletes merge on SELECT (no longer blanket Unsupported).
    let delete_root = warehouse.join("ns").join("del");
    let data_path = delete_root.join("data").join("part.parquet");
    write_parquet(&data_path);
    let data_uri = format!("file://{}", data_path.display());
    let pos_path = delete_root.join("data").join("pos.parquet");
    write_position_delete_parquet(&pos_path, &data_uri, &[1, 2]);
    let metadata_dir = delete_root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::write(
        metadata_dir.join("snap.manifest.json"),
        format!(
            r#"{{"files":[
              {{"content":"data","file_path":"{data_uri}","file_format":"parquet","record_count":3,"file_size_in_bytes":1,"sequence_number":1}},
              {{"content":"position_deletes","file_path":"file://{}","file_format":"parquet","record_count":2,"file_size_in_bytes":1,"sequence_number":2}}
            ]}}"#,
            pos_path.display()
        ),
    )
    .unwrap();
    let mlist = metadata_dir.join("snap.manifest-list.json");
    fs::write(
        &mlist,
        format!(
            r#"{{"manifests":[{{"manifest_path":"file://{}","content":"data","sequence_number":1}}]}}"#,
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
              "schemas": [{{"schema-id": 0, "fields": [
                {{"id": 1, "name": "id", "required": true, "type": "long"}},
                {{"id": 2, "name": "name", "required": false, "type": "string"}}
              ]}}],
              "current-snapshot-id": 1,
              "snapshots": [{{"snapshot-id": 1, "manifest-list": "file://{}", "schema-id": 0}}]
            }}"#,
            delete_root.display(),
            mlist.display()
        ),
    )
    .unwrap();
    let merged = column_i64(&session, "SELECT id FROM ice.ns.del ORDER BY id", "id").await;
    assert_eq!(
        merged,
        vec![1],
        "position deletes must filter rows at session layer"
    );

    // Non-Parquet delete file remains Unsupported.
    let bad_root = warehouse.join("ns").join("bad");
    write_parquet(&bad_root.join("data").join("part.parquet"));
    let bad_meta = bad_root.join("metadata");
    fs::create_dir_all(&bad_meta).unwrap();
    fs::write(
        bad_meta.join("snap.manifest.json"),
        r#"{"files":[{"content":"position_deletes","file_path":"file:///tmp/x.avro","file_format":"avro"}]}"#,
    )
    .unwrap();
    let bad_list = bad_meta.join("snap.manifest-list.json");
    fs::write(
        &bad_list,
        format!(
            r#"{{"manifests":[{{"manifest_path":"file://{}","content":"data"}}]}}"#,
            bad_meta.join("snap.manifest.json").display()
        ),
    )
    .unwrap();
    fs::write(
        bad_meta.join("v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "current-snapshot-id": 1,
              "snapshots": [{{"snapshot-id": 1, "manifest-list": "file://{}", "schema-id": 0}}]
            }}"#,
            bad_root.display(),
            bad_list.display()
        ),
    )
    .unwrap();
    match session.execute_sql("SELECT * FROM ice.ns.bad").await {
        Ok(_) => panic!("expected unsupported non-parquet delete file"),
        Err(err) => assert_eq!(err.kind(), &ErrorKind::Unsupported),
    }

    session
        .execute_sql("DROP EXTERNAL CATALOG ice")
        .await
        .unwrap();
}

#[tokio::test]
async fn m9_1b_avro_filesystem_select_insert_and_deleted_status() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-avro-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let live = table_root.join("data").join("live.parquet");
    let deleted = table_root.join("data").join("deleted.parquet");
    write_parquet(&live);
    write_parquet(&deleted);
    write_iceberg_table_avro(&table_root, &[(live, 3)], &[(deleted, 3)]);

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icea PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    let ids = column_i64(&session, "SELECT id FROM icea.ns.t ORDER BY id", "id").await;
    assert_eq!(ids, vec![1, 2, 3], "DELETED manifest rows must be skipped");

    let filtered = column_i64(
        &session,
        "SELECT id FROM icea.ns.t WHERE id = 2 ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(filtered, vec![2]);

    let projected = column_i64(&session, "SELECT id FROM icea.ns.t ORDER BY id", "id").await;
    assert_eq!(projected, vec![1, 2, 3]);

    let counted = column_i64(&session, "SELECT COUNT(*) AS c FROM icea.ns.t", "c").await;
    assert_eq!(counted, vec![3]);

    session.execute_sql("CREATE DATABASE app").await.unwrap();
    session
        .execute_sql("CREATE TABLE app.dst (id BIGINT, name VARCHAR(10))")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO app.dst SELECT id, name FROM icea.ns.t")
        .await
        .unwrap();
    let copied = column_i64(&session, "SELECT id FROM app.dst ORDER BY id", "id").await;
    assert_eq!(copied, vec![1, 2, 3]);
}

#[tokio::test]
async fn m9_1b_avro_delete_manifest_merges_and_rejects_non_parquet() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-del-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");

    {
        let root = warehouse.join("ns").join("del_list");
        let data = root.join("data").join("part.parquet");
        write_parquet(&data);
        let data_uri = format!("file://{}", data.display());
        let pos = root.join("data").join("pos.parquet");
        write_position_delete_parquet(&pos, &data_uri, &[0, 2]);
        let metadata_dir = root.join("metadata");
        fs::create_dir_all(&metadata_dir).unwrap();

        let mut data_entry = data_file_entry(&data, 3);
        data_entry.sequence_number = 1;
        let data_manifest = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry,
        }])
        .unwrap();
        let data_manifest_path = metadata_dir.join("data.avro");
        fs::write(&data_manifest_path, &data_manifest).unwrap();

        let mut del_file = data_file_entry(&pos, 2);
        del_file.content = DataFileContent::PositionDeletes;
        del_file.sequence_number = 2;
        let del_manifest = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: del_file,
        }])
        .unwrap();
        let del_manifest_path = metadata_dir.join("deletes.avro");
        fs::write(&del_manifest_path, &del_manifest).unwrap();

        let list_bytes = write_manifest_list_avro(&[
            ManifestFileEntry {
                manifest_path: format!("file://{}", data_manifest_path.display()),
                manifest_length: data_manifest.len() as i64,
                partition_spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: None,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                partitions: Vec::new(),
            },
            ManifestFileEntry {
                manifest_path: format!("file://{}", del_manifest_path.display()),
                manifest_length: del_manifest.len() as i64,
                partition_spec_id: 0,
                content: ManifestContent::Deletes,
                sequence_number: 2,
                min_sequence_number: 2,
                added_snapshot_id: None,
                added_files_count: Some(1),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                partitions: Vec::new(),
            },
        ])
        .unwrap();
        let list_path = metadata_dir.join("list.avro");
        fs::write(&list_path, list_bytes).unwrap();
        fs::write(
            metadata_dir.join("v1.metadata.json"),
            format!(
                r#"{{
                  "format-version": 2,
                  "location": "file://{}",
                  "current-schema-id": 0,
                  "schemas": [{{"schema-id": 0, "fields": [
                    {{"id": 1, "name": "id", "required": true, "type": "long"}},
                    {{"id": 2, "name": "name", "required": false, "type": "string"}}
                  ]}}],
                  "current-snapshot-id": 1,
                  "snapshots": [{{"snapshot-id": 1, "manifest-list": "file://{}", "schema-id": 0}}]
                }}"#,
                root.display(),
                list_path.display()
            ),
        )
        .unwrap();
    }

    {
        let root = warehouse.join("ns").join("del_bad");
        let data = root.join("data").join("part.parquet");
        write_parquet(&data);
        let metadata_dir = root.join("metadata");
        fs::create_dir_all(&metadata_dir).unwrap();
        let mut file = data_file_entry(&data, 3);
        file.content = DataFileContent::PositionDeletes;
        file.file_format = IcebergFileFormat::Other;
        let manifest_bytes = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file,
        }])
        .unwrap();
        let manifest_path = metadata_dir.join("m.avro");
        fs::write(&manifest_path, &manifest_bytes).unwrap();
        let list_bytes = write_manifest_list_avro(&[ManifestFileEntry {
            manifest_path: format!("file://{}", manifest_path.display()),
            manifest_length: manifest_bytes.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Deletes,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: None,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        }])
        .unwrap();
        let list_path = metadata_dir.join("list.avro");
        fs::write(&list_path, list_bytes).unwrap();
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
                root.display(),
                list_path.display()
            ),
        )
        .unwrap();
    }

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG iced PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    let ids = column_i64(
        &session,
        "SELECT id FROM iced.ns.del_list ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(ids, vec![2], "delete manifest must merge position deletes");

    match session.execute_sql("SELECT * FROM iced.ns.del_bad").await {
        Ok(_) => panic!("expected Unsupported for non-parquet delete"),
        Err(err) => assert_eq!(err.kind(), &ErrorKind::Unsupported),
    }
}

#[tokio::test]
async fn m9_1b_rest_catalog_avro_select() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-rest-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let table_root = tmp.join("table");
    let live = table_root.join("data").join("live.parquet");
    write_parquet(&live);
    write_iceberg_table_avro(&table_root, &[(live, 3)], &[]);
    let metadata_path = table_root.join("metadata").join("v1.metadata.json");
    let metadata_uri = format!("file://{}", metadata_path.display());
    let metadata_json = fs::read_to_string(&metadata_path).unwrap();

    let addr = serve_rest(Arc::new(move |path: &str| {
        if path.contains("/tables/") {
            format!(r#"{{"metadata-location":"{metadata_uri}","metadata":{metadata_json}}}"#)
        } else if path.ends_with("/namespaces") {
            r#"{"namespaces":[["ns"]]}"#.to_owned()
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    }))
    .await;

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icer PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            tmp.display()
        ))
        .await
        .unwrap();

    let ids = column_i64(&session, "SELECT id FROM icer.ns.t ORDER BY id", "id").await;
    assert_eq!(ids, vec![1, 2, 3]);
    let _ = fs::remove_dir_all(&tmp);
}

/// REST catalog whose load-table response has no inline metadata and points
/// `metadata-location` at `metadata_uri`.
async fn serve_rest_location_only(metadata_uri: String) -> SocketAddr {
    serve_rest(Arc::new(move |path: &str| {
        if path.contains("/tables/") {
            format!(r#"{{"metadata-location":"{metadata_uri}"}}"#)
        } else if path.ends_with("/namespaces") {
            r#"{"namespaces":[["ns"]]}"#.to_owned()
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    }))
    .await
}

#[tokio::test]
async fn m9_1b_rest_catalog_location_only_select_inside_warehouse() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-rest-loc-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let live = table_root.join("data").join("live.parquet");
    write_parquet(&live);
    write_iceberg_table_avro(&table_root, &[(live, 3)], &[]);
    let metadata_path = table_root.join("metadata").join("v1.metadata.json");
    let addr = serve_rest_location_only(format!("file://{}", metadata_path.display())).await;

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icerl PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();
    let ids = column_i64(&session, "SELECT id FROM icerl.ns.t ORDER BY id", "id").await;
    assert_eq!(ids, vec![1, 2, 3]);
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_1b_rest_catalog_without_warehouse_rejects_local_reads() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-rest-nowh-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let table_root = tmp.join("table");
    let live = table_root.join("data").join("live.parquet");
    write_parquet(&live);
    write_iceberg_table_avro(&table_root, &[(live, 3)], &[]);
    let metadata_path = table_root.join("metadata").join("v1.metadata.json");
    let metadata_uri = format!("file://{}", metadata_path.display());
    let metadata_json = fs::read_to_string(&metadata_path).unwrap();

    // Case 1: inline metadata, local manifests / data files.
    let inline_uri = metadata_uri.clone();
    let addr_inline = serve_rest(Arc::new(move |path: &str| {
        if path.contains("/tables/") {
            format!(r#"{{"metadata-location":"{inline_uri}","metadata":{metadata_json}}}"#)
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    }))
    .await;
    // Case 2: no inline metadata, only metadata-location.
    let addr_location = serve_rest_location_only(metadata_uri).await;

    // M9-2C §4.1: missing / empty warehouse is rejected at CREATE time.
    for (name, addr, extra) in [
        ("icernw1", addr_inline, ""),
        ("icernw2", addr_location, ""),
        ("icernw3", addr_location, ", 'warehouse'=''"),
    ] {
        let err = session
            .execute_sql(&format!(
                "CREATE EXTERNAL CATALOG {name} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1'{extra})"
            ))
            .await;
        let Err(err) = err else {
            panic!("{name}: iceberg_rest without warehouse must fail CREATE EXTERNAL CATALOG");
        };
        assert!(err.to_string().contains("warehouse"), "{name}: {err}");
    }
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_1b_rest_catalog_metadata_location_outside_warehouse_rejected_before_read() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-rest-escape-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    fs::create_dir_all(warehouse.join("ns")).unwrap();
    // A valid table outside the configured warehouse.
    let outside_root = tmp.join("outside").join("t");
    let live = outside_root.join("data").join("live.parquet");
    write_parquet(&live);
    write_iceberg_table_avro(&outside_root, &[(live, 3)], &[]);
    let outside_metadata = outside_root.join("metadata").join("v1.metadata.json");
    // Unparsable file outside the warehouse: if it were read before the sandbox
    // check, the error would be a JSON parse error instead of a sandbox rejection.
    let garbage = tmp.join("outside").join("garbage.metadata.json");
    fs::write(&garbage, b"this is not json").unwrap();

    for (name, target) in [
        ("iceres1", outside_metadata.clone()),
        ("iceres2", garbage.clone()),
    ] {
        let addr = serve_rest_location_only(format!("file://{}", target.display())).await;
        session
            .execute_sql(&format!(
                "CREATE EXTERNAL CATALOG {name} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
                warehouse.display()
            ))
            .await
            .unwrap();
        let err = session
            .execute_sql(&format!("SELECT id FROM {name}.ns.t ORDER BY id"))
            .await;
        let Err(err) = err else {
            panic!("{name}: metadata-location outside the warehouse must be rejected");
        };
        let text = err.to_string();
        assert!(
            text.contains("outside the warehouse"),
            "{name}: expected sandbox rejection, got: {text}"
        );
        assert!(!text.contains("JSON"), "{name}: {text}");
    }
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_2c_rest_cache_hit_ttl_and_sql_drop() {
    use ferrolap_query::iceberg::{global_cache, invalidate_catalog};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let catalog_name = "m92c_sess_cache";
    invalidate_catalog(catalog_name);
    global_cache().stats.reset();

    let tmp = std::env::temp_dir().join(format!("m9-2c-sess-cache-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table_root = warehouse.join("ns").join("t");
    let data_file = table_root.join("data").join("part.parquet");
    write_parquet(&data_file);
    write_iceberg_table_json(&table_root, &data_file);
    let meta_uri = format!(
        "file://{}",
        table_root
            .join("metadata")
            .join("v1.metadata.json")
            .display()
    );

    let hits = Arc::new(AtomicUsize::new(0));
    let hits_c = Arc::clone(&hits);
    let body_for = Arc::new(move |path: &str| {
        if path.contains("/tables/") {
            hits_c.fetch_add(1, Ordering::SeqCst);
            format!(r#"{{"metadata-location":"{meta_uri}"}}"#)
        } else {
            r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
        }
    });
    let addr = serve_rest(body_for).await;

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG {catalog_name} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    let ids1 = column_i64(
        &session,
        &format!("SELECT id FROM {catalog_name}.ns.t ORDER BY id"),
        "id",
    )
    .await;
    assert_eq!(ids1, vec![1, 2, 3]);
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    let ids2 = column_i64(
        &session,
        &format!("SELECT id FROM {catalog_name}.ns.t ORDER BY id"),
        "id",
    )
    .await;
    assert_eq!(ids2, vec![1, 2, 3]);
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "second SELECT must hit table-location cache"
    );

    global_cache().test_expire_table_locations_for_catalog(catalog_name);
    let ids3 = column_i64(
        &session,
        &format!("SELECT id FROM {catalog_name}.ns.t ORDER BY id"),
        "id",
    )
    .await;
    assert_eq!(ids3, vec![1, 2, 3]);
    assert_eq!(
        hits.load(Ordering::SeqCst),
        2,
        "TTL expiry must re-issue REST loadTable"
    );

    session
        .execute_sql(&format!("DROP EXTERNAL CATALOG {catalog_name}"))
        .await
        .unwrap();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG {catalog_name} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();
    let ids4 = column_i64(
        &session,
        &format!("SELECT id FROM {catalog_name}.ns.t ORDER BY id"),
        "id",
    )
    .await;
    assert_eq!(ids4, vec![1, 2, 3]);
    assert_eq!(
        hits.load(Ordering::SeqCst),
        3,
        "SQL DROP EXTERNAL CATALOG must clear cache so recreate reloads"
    );

    invalidate_catalog(catalog_name);
    let _ = fs::remove_dir_all(&tmp);
}

/// 测试夹具：构造带 `PARQUET:field_id` 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
fn fid(
    name: &str,
    dt: arrow::datatypes::DataType,
    nullable: bool,
    id: i32,
) -> arrow::datatypes::Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    arrow::datatypes::Field::new(name, dt, nullable).with_metadata(meta)
}
