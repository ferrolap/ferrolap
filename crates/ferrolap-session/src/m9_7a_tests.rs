//! M9-7A：Iceberg 只读元数据表 `$history` / `$manifests` / `$files` 端到端会话层测试。

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, BooleanArray, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Schema, TimeUnit};
use bytes::Bytes;
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, write_manifest_avro, write_manifest_avro_partitioned,
    write_manifest_list_avro,
};
use futures::StreamExt;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

use crate::{EmbeddedSession, Engine};

fn scratch(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "m9-7a-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

struct QueryRows {
    schema: Arc<Schema>,
    rows: Vec<Vec<Option<String>>>,
}

fn cell_text(col: &dyn Array, r: usize) -> String {
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        a.value(r).to_owned()
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<BooleanArray>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        a.value(r).to_string()
    } else {
        panic!("unexpected column type {:?}", col.data_type())
    }
}

async fn query(session: &EmbeddedSession<'_>, sql: &str) -> QueryRows {
    let output = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryOutput::Rows { schema, mut stream } = output else {
        panic!("expected rows for {sql}");
    };
    let mut rows = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        for r in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|c| {
                        let col = batch.column(c);
                        if col.is_null(r) {
                            None
                        } else {
                            Some(cell_text(col.as_ref(), r))
                        }
                    })
                    .collect(),
            );
        }
    }
    QueryRows { schema, rows }
}

async fn err_of(session: &EmbeddedSession<'_>, sql: &str) -> (ErrorKind, String) {
    match session.execute_sql(sql).await {
        Ok(_) => panic!("expected error for {sql}"),
        Err(e) => (e.kind().clone(), e.to_string()),
    }
}

fn s(v: &str) -> Option<String> {
    Some(v.to_owned())
}

async fn create_local_catalog(session: &EmbeddedSession<'_>, name: &str, warehouse: &Path) {
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG {name} PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();
}

fn assert_history_schema(schema: &Schema) {
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec![
            "made_current_at",
            "snapshot_id",
            "parent_id",
            "is_current_ancestor"
        ]
    );
    assert_eq!(
        schema.field(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert!(!schema.field(0).is_nullable());
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert!(!schema.field(1).is_nullable());
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
    assert!(schema.field(2).is_nullable());
    assert_eq!(schema.field(3).data_type(), &DataType::Boolean);
    assert!(!schema.field(3).is_nullable());
}

fn assert_manifests_schema(schema: &Schema) {
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec![
            "content",
            "path",
            "length",
            "partition_spec_id",
            "added_snapshot_id",
            "added_data_files_count",
            "existing_data_files_count",
            "deleted_data_files_count",
            "sequence_number",
            "min_sequence_number",
        ]
    );
    assert_eq!(schema.field(0).data_type(), &DataType::Int32);
    assert!(!schema.field(0).is_nullable());
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert!(!schema.field(1).is_nullable());
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
    assert!(!schema.field(2).is_nullable());
    assert_eq!(schema.field(3).data_type(), &DataType::Int32);
    assert!(!schema.field(3).is_nullable());
    assert_eq!(schema.field(4).data_type(), &DataType::Int64);
    assert!(schema.field(4).is_nullable());
    for i in 5..8 {
        assert_eq!(schema.field(i).data_type(), &DataType::Int32);
        assert!(schema.field(i).is_nullable());
    }
    for i in 8..10 {
        assert_eq!(schema.field(i).data_type(), &DataType::Int64);
        assert!(!schema.field(i).is_nullable());
    }
}

fn assert_files_schema(schema: &Schema) {
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec![
            "content",
            "file_path",
            "file_format",
            "spec_id",
            "partition",
            "record_count",
            "file_size_in_bytes",
            "sequence_number",
            "equality_ids",
        ]
    );
    assert_eq!(schema.field(0).data_type(), &DataType::Int32);
    assert!(!schema.field(0).is_nullable());
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert!(!schema.field(1).is_nullable());
    assert_eq!(schema.field(2).data_type(), &DataType::Utf8);
    assert!(!schema.field(2).is_nullable());
    assert_eq!(schema.field(3).data_type(), &DataType::Int32);
    assert!(!schema.field(3).is_nullable());
    assert_eq!(schema.field(4).data_type(), &DataType::Utf8);
    assert!(!schema.field(4).is_nullable());
    for i in 5..8 {
        assert_eq!(schema.field(i).data_type(), &DataType::Int64);
        assert!(!schema.field(i).is_nullable());
    }
    assert_eq!(schema.field(8).data_type(), &DataType::Utf8);
    assert!(schema.field(8).is_nullable());
}

/// 构造包含多 manifest（spec 0 与 spec 1；data + deletes）、多文件类型（data / pos-delete / eq-delete）、
/// 分区字段、已删除条目（status=2）以及继承 sequence_number 的 Avro 清单文件，刻意不写任何 Parquet 数据文件。
fn build_rich_avro_manifests(loc: &dyn Fn(&str) -> String) -> Vec<(String, Vec<u8>)> {
    let mut part = BTreeMap::new();
    part.insert("region".to_owned(), "us".to_owned());
    part.insert("bucket".to_owned(), "3".to_owned());

    // Manifest 0 (Data, spec 0): 2 live data files + 1 deleted data file (must be filtered out)
    let m0_bytes = write_manifest_avro_partitioned(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: None, // inherits manifest sequence_number = 2
            file: DataFileEntry {
                content: DataFileContent::Data,
                file_path: loc("data/d1.parquet"),
                file_format: IcebergFileFormat::Parquet,
                record_count: 10,
                file_size_in_bytes: 1024,
                sequence_number: 0,
                equality_ids: Vec::new(),
                partition: part,
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
            },
        },
        ManifestEntryWrite {
            status: 2, // DELETED — must not appear in $files
            sequence_number: Some(1),
            file: DataFileEntry {
                content: DataFileContent::Data,
                file_path: loc("data/deleted.parquet"),
                file_format: IcebergFileFormat::Parquet,
                record_count: 99,
                file_size_in_bytes: 999,
                sequence_number: 1,
                equality_ids: Vec::new(),
                partition: BTreeMap::new(),
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
            },
        },
        ManifestEntryWrite {
            status: 0,
            sequence_number: Some(1),
            file: DataFileEntry {
                content: DataFileContent::Data,
                file_path: loc("data/d2.parquet"),
                file_format: IcebergFileFormat::Parquet,
                record_count: 20,
                file_size_in_bytes: 2048,
                sequence_number: 1,
                equality_ids: Vec::new(),
                partition: BTreeMap::new(),
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
            },
        },
    ])
    .unwrap();

    // Manifest 1 (Deletes, spec 1): 1 position delete + 1 equality delete
    let m1_bytes = write_manifest_avro(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(3),
            file: DataFileEntry {
                content: DataFileContent::PositionDeletes,
                file_path: loc("data/pos_del.parquet"),
                file_format: IcebergFileFormat::Parquet,
                record_count: 2,
                file_size_in_bytes: 256,
                sequence_number: 3,
                equality_ids: Vec::new(),
                partition: BTreeMap::new(),
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
            },
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: None, // inherits manifest sequence_number = 4
            file: DataFileEntry {
                content: DataFileContent::EqualityDeletes,
                file_path: loc("data/eq_del.parquet"),
                file_format: IcebergFileFormat::Parquet,
                record_count: 1,
                file_size_in_bytes: 128,
                sequence_number: 0,
                equality_ids: vec![1, 2],
                partition: BTreeMap::new(),
                lower_bounds: BTreeMap::new(),
                upper_bounds: BTreeMap::new(),
                value_counts: BTreeMap::new(),
                null_value_counts: BTreeMap::new(),
            },
        },
    ])
    .unwrap();

    let list_bytes = write_manifest_list_avro(&[
        ManifestFileEntry {
            manifest_path: loc("metadata/m0-data.avro"),
            manifest_length: m0_bytes.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 2,
            min_sequence_number: 1,
            added_snapshot_id: Some(30),
            added_files_count: Some(1),
            existing_files_count: Some(1),
            deleted_files_count: Some(1),
            partitions: Vec::new(),
        },
        ManifestFileEntry {
            manifest_path: loc("metadata/m1-deletes.avro"),
            manifest_length: m1_bytes.len() as i64,
            partition_spec_id: 1,
            content: ManifestContent::Deletes,
            sequence_number: 4,
            min_sequence_number: 3,
            added_snapshot_id: Some(30),
            added_files_count: Some(2),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        },
    ])
    .unwrap();

    vec![
        ("metadata/m0-data.avro".to_owned(), m0_bytes),
        ("metadata/m1-deletes.avro".to_owned(), m1_bytes),
        ("metadata/snap30-list.avro".to_owned(), list_bytes),
    ]
}

fn rich_metadata_json(loc: &dyn Fn(&str) -> String) -> String {
    // Snapshot lineage: 10 (root) -> 20 (abandoned branch), 10 -> 30 (current);
    // snapshot 5 is expired (present in snapshot-log, absent from snapshots).
    format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "m9-7a-rich",
          "location": "{root}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "region", "required": false, "type": "string"}}
          ]}}],
          "current-snapshot-id": 30,
          "snapshots": [
            {{"snapshot-id": 10, "timestamp-ms": 1000, "manifest-list": "{l30}", "schema-id": 0}},
            {{"snapshot-id": 20, "timestamp-ms": 2000, "parent-snapshot-id": 10, "manifest-list": "{l30}", "schema-id": 0}},
            {{"snapshot-id": 30, "timestamp-ms": 3000, "parent-snapshot-id": 10, "manifest-list": "{l30}", "schema-id": 0}}
          ],
          "snapshot-log": [
            {{"timestamp-ms": 500, "snapshot-id": 5}},
            {{"timestamp-ms": 1000, "snapshot-id": 10}},
            {{"timestamp-ms": 2000, "snapshot-id": 20}},
            {{"timestamp-ms": 3000, "snapshot-id": 30}}
          ]
        }}"#,
        root = loc(""),
        l30 = loc("metadata/snap30-list.avro"),
    )
}

fn write_local_rich_table(warehouse: &Path, ns: &str, table: &str) -> (i64, i64) {
    let root = warehouse.join(ns).join(table);
    let loc = {
        let root = root.clone();
        move |rel: &str| {
            if rel.is_empty() {
                format!("file://{}", root.display())
            } else {
                format!("file://{}", root.join(rel).display())
            }
        }
    };
    let files = build_rich_avro_manifests(&loc);
    let m0_len = files[0].1.len() as i64;
    let m1_len = files[1].1.len() as i64;
    for (rel, bytes) in files {
        let path = root.join(&rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
    fs::write(
        root.join("metadata").join("v1.metadata.json"),
        rich_metadata_json(&loc),
    )
    .unwrap();
    // Note: intentionally no data/ directory or Parquet files on disk!
    (m0_len, m1_len)
}

#[tokio::test]
async fn m9_7a_history_manifests_files_avro_and_no_parquet_reads() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("rich");
    let warehouse = tmp.join("wh");
    let (m0_len, m1_len) = write_local_rich_table(&warehouse, "ns", "t");
    create_local_catalog(&session, "ice7a", &warehouse).await;

    let root = warehouse.join("ns").join("t");
    let uri = |rel: &str| format!("file://{}", root.join(rel).display());

    // 1. $history: branch switch + expired snapshot + original snapshot-log order
    let hist = query(&session, "SELECT * FROM ice7a.ns.t$history").await;
    assert_history_schema(&hist.schema);
    assert_eq!(
        hist.rows,
        vec![
            vec![s("500000"), s("5"), None, s("false")],
            vec![s("1000000"), s("10"), None, s("true")],
            vec![s("2000000"), s("20"), s("10"), s("false")],
            vec![s("3000000"), s("30"), s("10"), s("true")],
        ]
    );

    // 2. $manifests: data + delete manifests in manifest-list order
    let manifests = query(&session, "SELECT * FROM ice7a.ns.t$manifests").await;
    assert_manifests_schema(&manifests.schema);
    assert_eq!(
        manifests.rows,
        vec![
            vec![
                s("0"),
                s(&uri("metadata/m0-data.avro")),
                s(&m0_len.to_string()),
                s("0"),
                s("30"),
                s("1"),
                s("1"),
                s("1"),
                s("2"),
                s("1"),
            ],
            vec![
                s("1"),
                s(&uri("metadata/m1-deletes.avro")),
                s(&m1_len.to_string()),
                s("1"),
                s("30"),
                s("2"),
                s("0"),
                s("0"),
                s("4"),
                s("3"),
            ],
        ]
    );

    // 3. $files: data + pos-delete + eq-delete, exact manifest-list + entry order,
    // deleted entry omitted, sequence_number inherited, NO Parquet files exist on disk!
    let files = query(&session, "SELECT * FROM ice7a.ns.t$files").await;
    assert_files_schema(&files.schema);
    assert_eq!(
        files.rows,
        vec![
            vec![
                s("0"),
                s(&uri("data/d1.parquet")),
                s("PARQUET"),
                s("0"),
                s(r#"{"bucket":"3","region":"us"}"#),
                s("10"),
                s("1024"),
                s("2"),
                None,
            ],
            vec![
                s("0"),
                s(&uri("data/d2.parquet")),
                s("PARQUET"),
                s("0"),
                s("{}"),
                s("20"),
                s("2048"),
                s("1"),
                None,
            ],
            vec![
                s("1"),
                s(&uri("data/pos_del.parquet")),
                s("PARQUET"),
                s("1"),
                s("{}"),
                s("2"),
                s("256"),
                s("3"),
                None,
            ],
            vec![
                s("2"),
                s(&uri("data/eq_del.parquet")),
                s("PARQUET"),
                s("1"),
                s("{}"),
                s("1"),
                s("128"),
                s("4"),
                s("[1,2]"),
            ],
        ]
    );

    // 4. Case-insensitive suffixes & USE <catalog>.<ns> 1-part access
    session.execute_sql("USE ice7a.ns").await.unwrap();
    assert_eq!(
        query(&session, "SELECT snapshot_id FROM t$HISTORY")
            .await
            .rows,
        vec![vec![s("5")], vec![s("10")], vec![s("20")], vec![s("30")]]
    );
    assert_eq!(
        query(&session, "SELECT content FROM t$Manifests")
            .await
            .rows,
        vec![vec![s("0")], vec![s("1")]]
    );
    assert_eq!(
        query(&session, "SELECT content FROM t$FILES").await.rows,
        vec![vec![s("0")], vec![s("0")], vec![s("1")], vec![s("2")]]
    );

    // 5. Time-travel clauses on $history / $manifests / $files -> Unsupported
    for sql in [
        "SELECT * FROM t$history VERSION AS OF 10",
        "SELECT * FROM t$manifests VERSION AS OF 10",
        "SELECT * FROM t$files VERSION AS OF 10",
        "SELECT * FROM t$history FOR SYSTEM_TIME AS OF '2026-01-01 00:00:00'",
        "SELECT * FROM t$manifests FOR SYSTEM_TIME AS OF '2026-01-01 00:00:00'",
        "SELECT * FROM t$files FOR SYSTEM_TIME AS OF '2026-01-01 00:00:00'",
    ] {
        let (kind, text) = err_of(&session, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {text}");
    }

    // 6. Missing catalog / table errors
    let (kind, _) = err_of(&session, "SELECT * FROM no_such_cat.ns.t$history").await;
    assert_eq!(kind, ErrorKind::DatabaseNotFound);
    let direct_missing = err_of(&session, "SELECT * FROM ice7a.ns.no_such_t").await;
    for sql in [
        "SELECT * FROM ice7a.ns.no_such_t$history",
        "SELECT * FROM ice7a.ns.no_such_t$manifests",
        "SELECT * FROM ice7a.ns.no_such_t$files",
    ] {
        let m = err_of(&session, sql).await;
        assert_eq!(
            m.0, direct_missing.0,
            "{sql}: {} vs {}",
            m.1, direct_missing.1
        );
    }
    session
        .execute_sql("CREATE DATABASE internal_db")
        .await
        .unwrap();
    let (kind, _) = err_of(&session, "SELECT * FROM internal_db.no_such_t$manifests").await;
    assert_eq!(kind, ErrorKind::TableNotFound);

    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_7a_json_manifest_fixtures_and_empty_boundaries_local() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("json_empty");
    let warehouse = tmp.join("wh");

    // Table 1: JSON manifest list & JSON manifest with partition + counts + omitted added_snapshot_id
    let root1 = warehouse.join("ns").join("jtbl");
    fs::create_dir_all(root1.join("metadata")).unwrap();
    let m0_uri = format!("file://{}", root1.join("metadata/m0.json").display());
    let ml_uri = format!("file://{}", root1.join("metadata/list.json").display());
    fs::write(
        root1.join("metadata/m0.json"),
        r#"{
          "files": [
            {
              "content": "data",
              "file_path": "file:///wh/ns/jtbl/data/p1.parquet",
              "file_format": "PARQUET",
              "record_count": 7,
              "file_size_in_bytes": 512,
              "sequence_number": 5,
              "partition": {"z": "9", "a": "x", "ignored": null}
            },
            {
              "content": "equality_deletes",
              "file_path": "file:///wh/ns/jtbl/data/eq.parquet",
              "file_format": "PARQUET",
              "record_count": 1,
              "file_size_in_bytes": 64,
              "sequence_number": 6,
              "equality_ids": [3, 4]
            }
          ]
        }"#,
    )
    .unwrap();
    fs::write(
        root1.join("metadata/list.json"),
        format!(
            r#"{{
              "manifests": [
                {{
                  "manifest_path": "{m0_uri}",
                  "manifest_length": 333,
                  "partition_spec_id": 2,
                  "content": "data",
                  "sequence_number": 5,
                  "min_sequence_number": 5,
                  "added_snapshot_id": 99,
                  "added_files_count": 2,
                  "existing_files_count": 0,
                  "deleted_files_count": 0
                }},
                {{
                  "manifest_path": "{m0_uri}",
                  "content": "deletes",
                  "sequence_number": 6,
                  "min_sequence_number": 6
                }}
              ]
            }}"#
        ),
    )
    .unwrap();
    fs::write(
        root1.join("metadata/v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "current-snapshot-id": 99,
              "snapshots": [{{"snapshot-id": 99, "timestamp-ms": 100, "manifest-list": "{ml_uri}"}}],
              "snapshot-log": []
            }}"#,
            root1.display()
        ),
    )
    .unwrap();

    // Table 2: no current_snapshot_id -> $manifests & $files return 0 rows, $history returns 0 rows
    let root2 = warehouse.join("ns").join("nosnap");
    fs::create_dir_all(root2.join("metadata")).unwrap();
    fs::write(
        root2.join("metadata/v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "snapshots": [],
              "snapshot-log": []
            }}"#,
            root2.display()
        ),
    )
    .unwrap();

    // Table 3: current_snapshot_id present, manifest-list is empty string "" -> 0 rows, NOT InvalidArgument
    let root3 = warehouse.join("ns").join("emptyml");
    fs::create_dir_all(root3.join("metadata")).unwrap();
    fs::write(
        root3.join("metadata/v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "current-snapshot-id": 1,
              "snapshots": [{{"snapshot-id": 1, "timestamp-ms": 10, "manifest-list": ""}}],
              "snapshot-log": [{{"timestamp-ms": 10, "snapshot-id": 1}}]
            }}"#,
            root3.display()
        ),
    )
    .unwrap();

    // Table 4: cyclic parent_snapshot_id -> $history terminates cleanly
    let root4 = warehouse.join("ns").join("cyclic");
    fs::create_dir_all(root4.join("metadata")).unwrap();
    fs::write(
        root4.join("metadata/v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "current-snapshot-id": 2,
              "snapshots": [
                {{"snapshot-id": 1, "parent-snapshot-id": 2, "manifest-list": ""}},
                {{"snapshot-id": 2, "parent-snapshot-id": 1, "manifest-list": ""}}
              ],
              "snapshot-log": [
                {{"timestamp-ms": 1, "snapshot-id": 1}},
                {{"timestamp-ms": 2, "snapshot-id": 2}}
              ]
            }}"#,
            root4.display()
        ),
    )
    .unwrap();

    create_local_catalog(&session, "ice7aj", &warehouse).await;

    let jm = query(&session, "SELECT * FROM ice7aj.ns.jtbl$manifests").await;
    assert_manifests_schema(&jm.schema);
    assert_eq!(
        jm.rows,
        vec![
            vec![
                s("0"),
                s(&m0_uri),
                s("333"),
                s("2"),
                s("99"),
                s("2"),
                s("0"),
                s("0"),
                s("5"),
                s("5"),
            ],
            vec![
                s("1"),
                s(&m0_uri),
                s("0"),
                s("0"),
                None,
                None,
                None,
                None,
                s("6"),
                s("6"),
            ],
        ]
    );

    let jf = query(
        &session,
        "SELECT content, spec_id, partition, equality_ids FROM ice7aj.ns.jtbl$files",
    )
    .await;
    assert_eq!(
        jf.rows,
        vec![
            vec![s("0"), s("2"), s(r#"{"a":"x","z":"9"}"#), None],
            vec![s("2"), s("2"), s("{}"), s("[3,4]")],
            vec![s("0"), s("0"), s(r#"{"a":"x","z":"9"}"#), None],
            vec![s("2"), s("0"), s("{}"), s("[3,4]")],
        ]
    );

    // Empty snapshot_log on jtbl
    let jh = query(&session, "SELECT * FROM ice7aj.ns.jtbl$history").await;
    assert_history_schema(&jh.schema);
    assert!(jh.rows.is_empty());

    // No current snapshot -> 0 rows with full schema
    let nm = query(&session, "SELECT * FROM ice7aj.ns.nosnap$manifests").await;
    assert_manifests_schema(&nm.schema);
    assert!(nm.rows.is_empty());
    let nf = query(&session, "SELECT * FROM ice7aj.ns.nosnap$files").await;
    assert_files_schema(&nf.schema);
    assert!(nf.rows.is_empty());

    // Empty manifest_list string -> 0 rows, NOT InvalidArgument
    let em = query(&session, "SELECT * FROM ice7aj.ns.emptyml$manifests").await;
    assert_manifests_schema(&em.schema);
    assert!(em.rows.is_empty());
    let ef = query(&session, "SELECT * FROM ice7aj.ns.emptyml$files").await;
    assert_files_schema(&ef.schema);
    assert!(ef.rows.is_empty());

    // Cyclic parent_snapshot_id terminates
    let ch = query(
        &session,
        "SELECT snapshot_id, is_current_ancestor FROM ice7aj.ns.cyclic$history",
    )
    .await;
    assert_eq!(
        ch.rows,
        vec![vec![s("1"), s("true")], vec![s("2"), s("true")]]
    );

    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_7a_sandbox_escape_and_cache_ops_metrics() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("sandbox_cache");
    let warehouse = tmp.join("wh");

    // 1. Sandbox escape in manifest-list path
    let outside = tmp.join("outside.json");
    fs::write(&outside, r#"{"manifests":[]}"#).unwrap();
    let esc_root = warehouse.join("ns").join("esc");
    fs::create_dir_all(esc_root.join("metadata")).unwrap();
    fs::write(
        esc_root.join("metadata/v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "file://{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [{{"id": 1, "name": "id", "required": true, "type": "long"}}]}}],
              "current-snapshot-id": 1,
              "snapshots": [{{"snapshot-id": 1, "timestamp-ms": 10, "manifest-list": "file://{}"}}]
            }}"#,
            esc_root.display(),
            outside.display()
        ),
    )
    .unwrap();

    // 2. Normal table for cache hit & OpsMetrics test
    write_local_rich_table(&warehouse, "ns", "cached");
    create_local_catalog(&session, "ice7ac", &warehouse).await;

    for sql in [
        "SELECT * FROM ice7ac.ns.esc$manifests",
        "SELECT * FROM ice7ac.ns.esc$files",
    ] {
        let (kind, text) = err_of(&session, sql).await;
        assert_eq!(kind, ErrorKind::InvalidArgument, "{sql}: {text}");
    }

    // First query populates cache; second query must hit IcebergCache and increment OpsMetrics
    let _ = query(&session, "SELECT * FROM ice7ac.ns.cached$manifests").await;
    let _ = query(&session, "SELECT * FROM ice7ac.ns.cached$files").await;
    let hits_after_first = engine.ops_metrics().iceberg_snapshot()[4];

    let _ = query(&session, "SELECT * FROM ice7ac.ns.cached$manifests").await;
    let _ = query(&session, "SELECT * FROM ice7ac.ns.cached$files").await;
    let hits_after_second = engine.ops_metrics().iceberg_snapshot()[4];
    assert!(
        hits_after_second > hits_after_first,
        "expected IcebergCache hits to increase in OpsMetrics: before={hits_after_first}, after={hits_after_second}"
    );
    assert!(
        engine
            .ops_metrics()
            .render()
            .contains("ferrolap_iceberg_cache_hits_total")
    );

    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------- S3 fake

#[derive(Clone, Default)]
struct S3State {
    bucket: String,
    objects: BTreeMap<String, Bytes>,
    get_keys: Vec<String>,
}

#[derive(Clone)]
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<Mutex<S3State>>,
}

impl FakeS3 {
    async fn start(bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(S3State {
            bucket: bucket.to_owned(),
            objects: BTreeMap::new(),
            get_keys: Vec::new(),
        }));
        let fake = Self { addr, state };
        let server = fake.clone();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let server = server.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let server = server.clone();
                        async move { Ok::<_, Infallible>(server.handle(req).await) }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        fake
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn put(&self, key: &str, body: impl Into<Bytes>) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(key.to_owned(), body.into());
    }

    fn get_keys(&self) -> Vec<String> {
        self.state.lock().unwrap().get_keys.clone()
    }

    async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
        let (parts, body) = req.into_parts();
        let _ = body.collect().await;
        let path = parts.uri.path().to_owned();
        let query = parts.uri.query().unwrap_or("").to_owned();
        let bucket = self.state.lock().unwrap().bucket.clone();
        let key = path
            .strip_prefix(&format!("/{bucket}/"))
            .map(percent_decode)
            .unwrap_or_default();
        if query.contains("list-type=2") {
            let params = query
                .split('&')
                .filter_map(|kv| kv.split_once('='))
                .map(|(k, v)| (k.to_owned(), percent_decode(v)))
                .collect::<BTreeMap<_, _>>();
            let prefix = params.get("prefix").cloned().unwrap_or_default();
            let objects = self.state.lock().unwrap().objects.clone();
            let mut contents = Vec::new();
            for (k, v) in objects.iter() {
                if k.starts_with(&prefix) {
                    contents.push(format!(
                        "<Contents><Key>{k}</Key><Size>{}</Size><ETag>etag</ETag></Contents>",
                        v.len()
                    ));
                }
            }
            let xml = format!(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>{bucket}</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{}</ListBucketResult>"#,
                contents.join("")
            );
            return Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/xml")
                .body(Full::new(Bytes::from(xml)))
                .unwrap();
        }
        let found = {
            let mut guard = self.state.lock().unwrap();
            if parts.method == Method::GET {
                guard.get_keys.push(key.clone());
            }
            guard.objects.get(&key).cloned()
        };
        match (parts.method, found) {
            (Method::GET, Some(bytes)) => Response::builder()
                .status(StatusCode::OK)
                .header("content-length", bytes.len().to_string())
                .body(Full::new(bytes))
                .unwrap(),
            (Method::HEAD, Some(bytes)) => Response::builder()
                .status(StatusCode::OK)
                .header("content-length", bytes.len().to_string())
                .body(Full::new(Bytes::new()))
                .unwrap(),
            _ => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::from_static(b"NotFound")))
                .unwrap(),
        }
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(v) = u8::from_str_radix(hex, 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[tokio::test]
async fn m9_7a_s3_manifests_files_empty_manifest_list_and_zero_parquet_gets() {
    let s3 = FakeS3::start("wh-7a").await;
    let loc = |rel: &str| {
        if rel.is_empty() {
            "s3://wh-7a/ice/ns/t".to_owned()
        } else {
            format!("s3://wh-7a/ice/ns/t/{rel}")
        }
    };
    for (rel, bytes) in build_rich_avro_manifests(&loc) {
        s3.put(&format!("ice/ns/t/{rel}"), bytes);
    }
    s3.put(
        "ice/ns/t/metadata/v1.metadata.json",
        rich_metadata_json(&loc),
    );

    // Second table on S3 with empty manifest_list string ""
    s3.put(
        "ice/ns/emptyml/metadata/v1.metadata.json",
        r#"{
          "format-version": 2,
          "location": "s3://wh-7a/ice/ns/emptyml",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}],
          "current-snapshot-id": 1,
          "snapshots": [{"snapshot-id": 1, "timestamp-ms": 10, "manifest-list": ""}],
          "snapshot-log": [{"timestamp-ms": 10, "snapshot-id": 1}]
        }"#,
    );

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG s3_7a PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='s3://wh-7a/ice', 'storage.backend'='s3', 'storage.endpoint'='{}', 'storage.bucket'='wh-7a', 'storage.access_key'='AKIDTEST', 'storage.secret_key'='test-secret-key-not-real')",
            s3.endpoint()
        ))
        .await
        .unwrap();

    let manifests = query(
        &session,
        "SELECT content, partition_spec_id FROM s3_7a.ns.t$manifests",
    )
    .await;
    assert_eq!(
        manifests.rows,
        vec![vec![s("0"), s("0")], vec![s("1"), s("1")]]
    );

    let files = query(
        &session,
        "SELECT content, file_format, spec_id, equality_ids FROM s3_7a.ns.t$files",
    )
    .await;
    assert_eq!(
        files.rows,
        vec![
            vec![s("0"), s("PARQUET"), s("0"), None],
            vec![s("0"), s("PARQUET"), s("0"), None],
            vec![s("1"), s("PARQUET"), s("1"), None],
            vec![s("2"), s("PARQUET"), s("1"), s("[1,2]")],
        ]
    );

    // Assert zero Parquet data/delete objects were ever requested from S3
    let gets = s3.get_keys();
    assert!(
        !gets.iter().any(|k| k.ends_with(".parquet")),
        "unexpected Parquet GET requests during metadata table queries: {gets:?}"
    );

    // S3 empty manifest_list string -> 0 rows, NOT InvalidArgument
    let em = query(&session, "SELECT * FROM s3_7a.ns.emptyml$manifests").await;
    assert_manifests_schema(&em.schema);
    assert!(em.rows.is_empty());
    let ef = query(&session, "SELECT * FROM s3_7a.ns.emptyml$files").await;
    assert_files_schema(&ef.schema);
    assert!(ef.rows.is_empty());
}
