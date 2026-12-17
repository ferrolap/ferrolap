//! M9 Iceberg external catalog end-to-end tests (JSON stubs + Avro manifests).

use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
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
        Ok(_) => panic!("expected rejection for out-of-warehouse delete file path"),
        Err(err) => {
            // M9-2B applies deletes: the fixture points at file:///tmp/x which
            // is outside the warehouse sandbox, so load/scan fails as InvalidArgument
            // (previously Unsupported before delete support landed).
            assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
        }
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
async fn m9_2b_delete_manifests_load_without_unsupported() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-1b-del-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");

    // Manifest list content=1 (deletes)
    {
        let root = warehouse.join("ns").join("del_list");
        let data = root.join("data").join("part.parquet");
        write_parquet(&data);
        let metadata_dir = root.join("metadata");
        fs::create_dir_all(&metadata_dir).unwrap();
        let manifest_bytes = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file: data_file_entry(&data, 3),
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

    // data_file.content = position deletes
    {
        let root = warehouse.join("ns").join("del_pos");
        let data = root.join("data").join("part.parquet");
        write_parquet(&data);
        let metadata_dir = root.join("metadata");
        fs::create_dir_all(&metadata_dir).unwrap();
        let mut file = data_file_entry(&data, 3);
        file.content = DataFileContent::PositionDeletes;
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
            content: ManifestContent::Data,
            sequence_number: 0,
            min_sequence_number: 0,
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

    // M9-2B: delete manifests / position-delete-only tables load without Unsupported.
    // del_list embeds a DATA file inside a Deletes manifest — still readable as data.
    let ids = column_i64(
        &session,
        "SELECT id FROM iced.ns.del_list ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(ids, vec![1, 2, 3]);
    // del_pos has only a position-delete file and no data files → empty result.
    let empty = column_i64(&session, "SELECT id FROM iced.ns.del_pos ORDER BY id", "id").await;
    assert!(empty.is_empty(), "{empty:?}");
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

    for (name, addr, extra) in [
        ("icernw1", addr_inline, ""),
        ("icernw2", addr_location, ""),
        ("icernw3", addr_location, ", 'warehouse'=''"),
    ] {
        session
            .execute_sql(&format!(
                "CREATE EXTERNAL CATALOG {name} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1'{extra})"
            ))
            .await
            .unwrap();
        let err = session
            .execute_sql(&format!("SELECT id FROM {name}.ns.t ORDER BY id"))
            .await;
        let Err(err) = err else {
            panic!("{name}: iceberg_rest without an explicit warehouse must reject local reads");
        };
        assert!(
            err.to_string()
                .contains("requires an explicit warehouse property"),
            "{name}: {err}"
        );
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

fn write_parquet_rows(
    path: &std::path::Path,
    fields: Vec<Field>,
    columns: Vec<Arc<dyn arrow::array::Array>>,
) -> i64 {
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    fs::metadata(path).unwrap().len() as i64
}

fn local_entry(
    path: &std::path::Path,
    content: DataFileContent,
    records: i64,
    seq: i64,
    equality_ids: Vec<i32>,
    region: Option<&str>,
) -> DataFileEntry {
    let size = fs::metadata(path).unwrap().len() as i64;
    let mut lower = std::collections::BTreeMap::new();
    let mut upper = std::collections::BTreeMap::new();
    if let Some(region) = region {
        lower.insert(2, region.as_bytes().to_vec());
        upper.insert(2, region.as_bytes().to_vec());
    }
    DataFileEntry {
        content,
        file_path: format!("file://{}", path.display()),
        file_format: IcebergFileFormat::Parquet,
        record_count: records,
        file_size_in_bytes: size,
        sequence_number: seq,
        equality_ids,
        partition: Default::default(),
        lower_bounds: lower,
        upper_bounds: upper,
        value_counts: Default::default(),
        null_value_counts: Default::default(),
    }
}

fn pos_schema() -> Vec<Field> {
    vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]
}

fn data_fields() -> Vec<Field> {
    vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
    ]
}

fn write_pos(path: &std::path::Path, file_path: &str, pos: i64) {
    write_parquet_rows(
        path,
        pos_schema(),
        vec![
            Arc::new(StringArray::from(vec![file_path])),
            Arc::new(Int64Array::from(vec![pos])),
        ],
    );
}

fn write_local_delete_table(root: &std::path::Path) -> std::path::PathBuf {
    let east = root.join("data").join("east.parquet");
    let west = root.join("data").join("west.parquet");
    write_parquet_rows(
        &east,
        data_fields(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["east", "east"])),
            Arc::new(StringArray::from(vec!["a", "b"])),
        ],
    );
    write_parquet_rows(
        &west,
        data_fields(),
        vec![
            Arc::new(Int64Array::from(vec![3, 4])),
            Arc::new(StringArray::from(vec!["west", "west"])),
            Arc::new(StringArray::from(vec!["c", "d"])),
        ],
    );
    let east_uri = format!("file://{}", east.display());
    let west_uri = format!("file://{}", west.display());

    let pos = root.join("data").join("pos.parquet");
    write_pos(&pos, &east_uri, 0);
    let stale = root.join("data").join("pos-stale.parquet");
    write_pos(&stale, &west_uri, 0);
    let other = root.join("data").join("pos-other.parquet");
    write_pos(&other, "file:///no/such/other.parquet", 1);

    let eq = root.join("data").join("eq.parquet");
    write_parquet_rows(
        &eq,
        vec![Field::new("id", DataType::Int64, false)],
        vec![Arc::new(Int64Array::from(vec![4i64]))],
    );
    let eq_same = root.join("data").join("eq-same.parquet");
    write_parquet_rows(
        &eq_same,
        vec![Field::new("id", DataType::Int64, false)],
        vec![Arc::new(Int64Array::from(vec![3i64]))],
    );
    let eq_multi = root.join("data").join("eq-multi.parquet");
    write_parquet_rows(
        &eq_multi,
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ],
        vec![
            Arc::new(Int64Array::from(vec![2i64])),
            Arc::new(StringArray::from(vec!["zzz"])),
        ],
    );

    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    let data_manifest = write_manifest_avro(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: local_entry(&east, DataFileContent::Data, 2, 1, vec![], Some("east")),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: local_entry(&west, DataFileContent::Data, 2, 1, vec![], Some("west")),
        },
    ])
    .unwrap();
    let data_manifest_path = metadata_dir.join("data.avro");
    fs::write(&data_manifest_path, &data_manifest).unwrap();

    let del_manifest = write_manifest_avro(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: local_entry(&pos, DataFileContent::PositionDeletes, 1, 2, vec![], None),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file: local_entry(&stale, DataFileContent::PositionDeletes, 1, 0, vec![], None),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: local_entry(&other, DataFileContent::PositionDeletes, 1, 2, vec![], None),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: local_entry(&eq, DataFileContent::EqualityDeletes, 1, 2, vec![1], None),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: local_entry(
                &eq_same,
                DataFileContent::EqualityDeletes,
                1,
                1,
                vec![1],
                None,
            ),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: local_entry(
                &eq_multi,
                DataFileContent::EqualityDeletes,
                1,
                2,
                vec![1, 3],
                None,
            ),
        },
    ])
    .unwrap();
    let del_manifest_path = metadata_dir.join("del.avro");
    fs::write(&del_manifest_path, &del_manifest).unwrap();

    let list = write_manifest_list_avro(&[
        ManifestFileEntry {
            manifest_path: format!("file://{}", data_manifest_path.display()),
            manifest_length: data_manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_files_count: Some(2),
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
            min_sequence_number: 0,
            added_files_count: Some(6),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        },
    ])
    .unwrap();
    let list_path = metadata_dir.join("list.avro");
    fs::write(&list_path, list).unwrap();
    fs::write(
        metadata_dir.join("v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [
                {{"id": 1, "name": "id", "required": true, "type": "long"}},
                {{"id": 2, "name": "region", "required": true, "type": "string"}},
                {{"id": 3, "name": "name", "required": false, "type": "string"}}
              ]}}],
              "default-spec-id": 0,
              "partition-specs": [{{
                "spec-id": 0,
                "fields": [{{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}}]
              }}],
              "current-snapshot-id": 10,
              "snapshots": [{{"snapshot-id": 10, "manifest-list": "file://{}", "schema-id": 0}}]
            }}"#,
            root.display(),
            list_path.display()
        ),
    )
    .unwrap();
    west
}

#[tokio::test]
async fn m9_2b_local_filesystem_deletes_and_pruning() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = std::env::temp_dir().join(format!("m9-2b-local-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let root = warehouse.join("ns").join("t");
    let west = write_local_delete_table(&root);

    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG icelocal PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();

    let ids = column_i64(&session, "SELECT id FROM icelocal.ns.t ORDER BY id", "id").await;
    // id=1 removed by position delete; id=4 removed by equality delete;
    // id=3 kept: stale position delete and same-seq equality delete do not apply;
    // id=2 kept: multi-column equality key (2, zzz) does not match (2, b);
    // position delete for another file_path does not remove rows.
    assert_eq!(ids, vec![2, 3]);

    let counted = column_i64(&session, "SELECT COUNT(*) AS c FROM icelocal.ns.t", "c").await;
    assert_eq!(counted, vec![2]);

    // Corrupt west data. A pruned scan for region=east must still succeed,
    // proving the west parquet was not read.
    fs::write(&west, b"not-a-parquet-file").unwrap();
    let east_ids = column_i64(
        &session,
        "SELECT id FROM icelocal.ns.t WHERE region = 'east' ORDER BY id",
        "id",
    )
    .await;
    assert_eq!(east_ids, vec![2]);

    match session
        .execute_sql("SELECT id FROM icelocal.ns.t ORDER BY id")
        .await
    {
        Ok(_) => panic!("unpruned scan should read the corrupted west file"),
        Err(err) => {
            let msg = err.to_string();
            assert!(msg.contains("parquet") || msg.contains("invalid"), "{msg}");
        }
    }

    let _ = fs::remove_dir_all(&tmp);
}
