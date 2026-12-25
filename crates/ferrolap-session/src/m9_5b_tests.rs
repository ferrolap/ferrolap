//! M9-5B 外部表快照与引用元数据浏览（`$snapshots` / `$refs`）的会话层测试。

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, write_manifest_avro, write_manifest_list_avro,
};
use futures::StreamExt;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;

use crate::{EmbeddedSession, Engine};

fn scratch(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "m9-5b-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

fn fid(name: &str, dt: DataType, nullable: bool, id: i32) -> arrow::datatypes::Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    arrow::datatypes::Field::new(name, dt, nullable).with_metadata(meta)
}

fn parquet_bytes(ids: &[i64]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![fid("id", DataType::Int64, false, 1)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )
    .unwrap();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buffer
}

/// 多快照表的 metadata.json。
///
/// - snapshot 30（数组中排第一，检验按 snapshot-id 排序）：ts 3000，parent 20，overwrite
/// - snapshot 10：ts 1000，无 parent（根），append，summary 键乱序
/// - snapshot 20：无 timestamp-ms，parent 10，无 operation
/// - refs：`main`（branch → 30）、`audit`（tag → 20）、`plain`（无 type → 10）
///
/// `loc` 把相对路径映射为文件 URI（本地 `file://...` 或 `s3://...`）。
fn multi_snapshot_metadata(loc: &dyn Fn(&str) -> String, extra_snapshots: &str) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "m9-5b",
          "location": "{root}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}}
          ]}}],
          "current-snapshot-id": 30,
          "snapshots": [
            {{"snapshot-id": 30, "timestamp-ms": 3000, "parent-snapshot-id": 20, "manifest-list": "{l30}", "schema-id": 0,
              "summary": {{"operation": "overwrite", "added-records": "1", "total-records": "3"}}}},
            {{"snapshot-id": 10, "timestamp-ms": 1000, "manifest-list": "{l10}", "schema-id": 0,
              "summary": {{"total-records": "1", "operation": "append", "added-data-files": "1"}}}},
            {{"snapshot-id": 20, "parent-snapshot-id": 10, "manifest-list": "{l20}", "schema-id": 0,
              "summary": {{"total-records": "2"}}}}{extra}
          ],
          "snapshot-log": [
            {{"timestamp-ms": 1000, "snapshot-id": 10}},
            {{"timestamp-ms": 2000, "snapshot-id": 20}},
            {{"timestamp-ms": 3000, "snapshot-id": 30}}
          ],
          "refs": {{
            "main": {{"snapshot-id": 30, "type": "branch"}},
            "audit": {{"snapshot-id": 20, "type": "tag"}},
            "plain": {{"snapshot-id": 10}}
          }}
        }}"#,
        root = loc(""),
        l10 = loc("metadata/snap10-list.avro"),
        l20 = loc("metadata/snap20-list.avro"),
        l30 = loc("metadata/snap30-list.avro"),
        extra = extra_snapshots,
    )
}

/// 生成三个快照的 (相对路径, 内容)：每个快照一个数据文件与 manifest。
fn multi_snapshot_files(loc: &dyn Fn(&str) -> String) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for (snap, ids) in [(10, vec![1]), (20, vec![1, 2]), (30, vec![1, 2, 3])] {
        let data_rel = format!("data/v{snap}.parquet");
        let parquet = parquet_bytes(&ids);
        let manifest = write_manifest_avro(&[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(0),
            file: DataFileEntry {
                content: DataFileContent::Data,
                file_path: loc(&data_rel),
                file_format: IcebergFileFormat::Parquet,
                record_count: ids.len() as i64,
                file_size_in_bytes: parquet.len() as i64,
                sequence_number: 0,
                equality_ids: Vec::new(),
                partition: Default::default(),
                lower_bounds: Default::default(),
                upper_bounds: Default::default(),
                value_counts: Default::default(),
                null_value_counts: Default::default(),
            },
        }])
        .unwrap();
        let m_rel = format!("metadata/snap{snap}-m0.avro");
        let list = write_manifest_list_avro(&[ManifestFileEntry {
            manifest_path: loc(&m_rel),
            manifest_length: manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: None,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        }])
        .unwrap();
        out.push((data_rel, parquet));
        out.push((m_rel, manifest));
        out.push((format!("metadata/snap{snap}-list.avro"), list));
    }
    out
}

/// 在本地 `<warehouse>/<ns>/<table>` 写多快照表。
fn write_local_multi_table(warehouse: &Path, ns: &str, table: &str, extra_snapshots: &str) {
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
    for (rel, bytes) in multi_snapshot_files(&loc) {
        let path = root.join(&rel);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
    }
    fs::write(
        root.join("metadata").join("v1.metadata.json"),
        multi_snapshot_metadata(&loc, extra_snapshots),
    )
    .unwrap();
}

/// 结果：schema、列名、全部单元格文本（NULL 为 None）。
struct QueryRows {
    schema: Arc<Schema>,
    rows: Vec<Vec<Option<String>>>,
}

fn cell_text(col: &dyn Array, r: usize) -> String {
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        a.value(r).to_owned()
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::Int32Array>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<arrow::array::UInt64Array>() {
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

async fn ids(session: &EmbeddedSession<'_>, sql: &str) -> Vec<i64> {
    query(session, sql)
        .await
        .rows
        .into_iter()
        .map(|r| r[0].clone().unwrap().parse().unwrap())
        .collect()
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

/// 期望的 `$snapshots` 行（committed_at 为微秒）。
fn expected_snapshots(loc: &dyn Fn(&str) -> String) -> Vec<Vec<Option<String>>> {
    vec![
        vec![
            s("1000000"),
            s("10"),
            None,
            s("append"),
            s(&loc("metadata/snap10-list.avro")),
            s(r#"{"added-data-files":"1","operation":"append","total-records":"1"}"#),
        ],
        vec![
            None,
            s("20"),
            s("10"),
            None,
            s(&loc("metadata/snap20-list.avro")),
            s(r#"{"total-records":"2"}"#),
        ],
        vec![
            s("3000000"),
            s("30"),
            s("20"),
            s("overwrite"),
            s(&loc("metadata/snap30-list.avro")),
            s(r#"{"added-records":"1","operation":"overwrite","total-records":"3"}"#),
        ],
    ]
}

fn expected_refs() -> Vec<Vec<Option<String>>> {
    vec![
        vec![s("audit"), s("tag"), s("20")],
        vec![s("main"), s("branch"), s("30")],
        vec![s("plain"), None, s("10")],
    ]
}

fn assert_snapshots_schema(schema: &Schema) {
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec![
            "committed_at",
            "snapshot_id",
            "parent_id",
            "operation",
            "manifest_list",
            "summary"
        ]
    );
    assert_eq!(
        schema.field(0).data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert!(schema.field(0).is_nullable());
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert!(!schema.field(1).is_nullable());
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
    assert!(schema.field(2).is_nullable());
    for i in 3..6 {
        assert_eq!(schema.field(i).data_type(), &DataType::Utf8);
        assert!(schema.field(i).is_nullable());
    }
}

fn assert_refs_schema(schema: &Schema) {
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, vec!["name", "type", "snapshot_id"]);
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert!(!schema.field(0).is_nullable());
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert!(schema.field(1).is_nullable());
    assert_eq!(schema.field(2).data_type(), &DataType::Int64);
    assert!(!schema.field(2).is_nullable());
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

/// 对某个目录前缀下的 `ns.t` 做三类目录共用的断言。
async fn assert_common_metadata_queries(
    session: &EmbeddedSession<'_>,
    prefix: &str,
    loc: &dyn Fn(&str) -> String,
) {
    let snaps = query(session, &format!("SELECT * FROM {prefix}$snapshots")).await;
    assert_snapshots_schema(&snaps.schema);
    assert_eq!(snaps.rows, expected_snapshots(loc), "{prefix}$snapshots");

    let refs = query(session, &format!("SELECT * FROM {prefix}$refs")).await;
    assert_refs_schema(&refs.schema);
    assert_eq!(refs.rows, expected_refs(), "{prefix}$refs");

    // `$snapshots` / `$refs` 列出的任一 snapshot-id 都可用于 VERSION AS OF。
    let listed = ids(
        session,
        &format!("SELECT snapshot_id FROM {prefix}$snapshots"),
    )
    .await;
    assert_eq!(listed, vec![10, 20, 30]);
    let ref_ids = ids(session, &format!("SELECT snapshot_id FROM {prefix}$refs")).await;
    for (id, expect) in [(10, vec![1]), (20, vec![1, 2]), (30, vec![1, 2, 3])] {
        assert!(listed.contains(&id) && ref_ids.contains(&id));
        assert_eq!(
            ids(
                session,
                &format!("SELECT id FROM {prefix} VERSION AS OF {id} ORDER BY id")
            )
            .await,
            expect,
            "{prefix} VERSION AS OF {id}"
        );
    }
}

#[tokio::test]
async fn m9_5b_local_snapshots_and_refs_match_metadata() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("local");
    let warehouse = tmp.join("wh");
    write_local_multi_table(&warehouse, "ns", "t", "");
    create_local_catalog(&session, "ice5b", &warehouse).await;
    let root = warehouse.join("ns").join("t");
    let loc = move |rel: &str| format!("file://{}", root.join(rel).display());
    assert_common_metadata_queries(&session, "ice5b.ns.t", &loc).await;

    // WHERE / ORDER BY / LIMIT / 聚合 / JOIN / 子查询 / EXPLAIN 自然可用。
    assert_eq!(
        ids(
            &session,
            "SELECT snapshot_id FROM ice5b.ns.t$snapshots WHERE parent_id IS NULL"
        )
        .await,
        vec![10]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT snapshot_id FROM ice5b.ns.t$snapshots ORDER BY snapshot_id DESC LIMIT 2"
        )
        .await,
        vec![30, 20]
    );
    assert_eq!(
        ids(&session, "SELECT COUNT(*) FROM ice5b.ns.t$snapshots").await,
        vec![3]
    );
    let joined = query(
        &session,
        "SELECT r.name, s.operation FROM ice5b.ns.t$refs r JOIN ice5b.ns.t$snapshots s ON r.snapshot_id = s.snapshot_id ORDER BY r.name",
    )
    .await;
    assert_eq!(
        joined.rows,
        vec![
            vec![s("audit"), None],
            vec![s("main"), s("overwrite")],
            vec![s("plain"), s("append")],
        ]
    );
    assert_eq!(
        ids(
            &session,
            "SELECT snapshot_id FROM ice5b.ns.t$snapshots WHERE snapshot_id IN (SELECT snapshot_id FROM ice5b.ns.t$refs WHERE type = 'tag')"
        )
        .await,
        vec![20]
    );
    let plan = query(&session, "EXPLAIN SELECT * FROM ice5b.ns.t$snapshots").await;
    assert!(!plan.rows.is_empty());

    // 大小写不敏感后缀与引号写法。
    for sql in [
        "SELECT snapshot_id FROM ice5b.ns.t$SNAPSHOTS",
        "SELECT snapshot_id FROM ice5b.ns.t$Snapshots",
        "SELECT snapshot_id FROM `ice5b`.`ns`.`t$snapshots`",
        "SELECT snapshot_id FROM ice5b.ns.`t$Snapshots`",
    ] {
        assert_eq!(ids(&session, sql).await, vec![10, 20, 30], "{sql}");
    }
    for sql in [
        "SELECT name FROM ice5b.ns.t$REFS",
        "SELECT name FROM ice5b.ns.t$Refs",
        "SELECT name FROM `ice5b`.`ns`.`t$refs`",
    ] {
        let names: Vec<String> = query(&session, sql)
            .await
            .rows
            .into_iter()
            .map(|r| r[0].clone().unwrap())
            .collect();
        assert_eq!(names, vec!["audit", "main", "plain"], "{sql}");
    }

    // 其他元数据表后缀不识别：按普通表名处理。
    let files = err_of(&session, "SELECT * FROM ice5b.ns.t$entries").await;
    let missing = err_of(&session, "SELECT * FROM ice5b.ns.no_such_table").await;
    assert_eq!(files.0, missing.0, "{} vs {}", files.1, missing.1);

    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_5b_use_catalog_namespace_and_version_clause() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("use");
    let warehouse = tmp.join("wh");
    write_local_multi_table(&warehouse, "ns", "t", "");
    create_local_catalog(&session, "ice5bu", &warehouse).await;

    session.execute_sql("USE ice5bu.ns").await.unwrap();
    assert_eq!(
        ids(&session, "SELECT snapshot_id FROM t$snapshots").await,
        vec![10, 20, 30]
    );
    assert_eq!(
        ids(&session, "SELECT snapshot_id FROM t$SNAPSHOTS").await,
        vec![10, 20, 30]
    );
    let refs = query(&session, "SELECT * FROM t$Refs").await;
    assert_refs_schema(&refs.schema);
    assert_eq!(refs.rows, expected_refs());

    // 元数据表带版本子句返回 Unsupported。
    for sql in [
        "SELECT * FROM t$snapshots VERSION AS OF 10",
        "SELECT * FROM t$refs VERSION AS OF 10",
        "SELECT * FROM ice5bu.ns.t$SNAPSHOTS VERSION AS OF 10",
        "SELECT * FROM ice5bu.ns.t$refs FOR SYSTEM_TIME AS OF 1000",
    ] {
        let (kind, text) = err_of(&session, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {text}");
    }
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_5b_internal_table_suffix_is_not_metadata_table() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE m95bdb").await.unwrap();
    session.execute_sql("USE m95bdb").await.unwrap();
    session
        .execute_sql("CREATE TABLE t (id BIGINT)")
        .await
        .unwrap();
    let missing = err_of(&session, "SELECT * FROM no_such_table").await;
    assert_eq!(missing.0, ErrorKind::TableNotFound);
    for sql in [
        "SELECT * FROM t$snapshots",
        "SELECT * FROM t$refs",
        "SELECT * FROM m95bdb.t$SNAPSHOTS",
        "SELECT * FROM t$Refs",
    ] {
        let (kind, text) = err_of(&session, sql).await;
        assert_eq!(kind, ErrorKind::TableNotFound, "{sql}: {text}");
    }
    // 若内部库中确实存在名为 `t$snapshots` 的普通表，则按普通表读取。
    session
        .execute_sql("CREATE TABLE `t$snapshots` (v BIGINT)")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO `t$snapshots` VALUES (7)")
        .await
        .unwrap();
    let rows = query(&session, "SELECT * FROM `t$snapshots`").await;
    let names: Vec<&str> = rows
        .schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, vec!["v"]);
    assert_eq!(rows.rows, vec![vec![s("7")]]);
}

#[tokio::test]
async fn m9_5b_missing_external_objects_match_direct_query_errors() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("missing");
    let warehouse = tmp.join("wh");
    write_local_multi_table(&warehouse, "ns", "t", "");
    create_local_catalog(&session, "ice5bm", &warehouse).await;
    for (direct, meta) in [
        ("no_such_cat.ns.t", "no_such_cat.ns.t$snapshots"),
        ("no_such_cat.ns.t", "no_such_cat.ns.t$refs"),
        ("ice5bm.no_such_ns.t", "ice5bm.no_such_ns.t$snapshots"),
        ("ice5bm.no_such_ns.t", "ice5bm.no_such_ns.t$refs"),
        ("ice5bm.ns.no_such_t", "ice5bm.ns.no_such_t$snapshots"),
        ("ice5bm.ns.no_such_t", "ice5bm.ns.no_such_t$REFS"),
    ] {
        let d = err_of(&session, &format!("SELECT * FROM {direct}")).await;
        let m = err_of(&session, &format!("SELECT * FROM {meta}")).await;
        assert_eq!(d.0, m.0, "{direct}: {} vs {meta}: {}", d.1, m.1);
    }
    let _ = fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_5b_timestamp_overflow_is_invalid_argument_and_metadata_only_read() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("overflow");
    let warehouse = tmp.join("wh");
    let extra = format!(
        ",\n            {{\"snapshot-id\": 40, \"timestamp-ms\": {}, \"parent-snapshot-id\": 30, \"manifest-list\": \"file:///nonexistent/x.avro\", \"schema-id\": 0}}",
        i64::MAX
    );
    write_local_multi_table(&warehouse, "ns", "t", &extra);
    create_local_catalog(&session, "ice5bo", &warehouse).await;
    let (kind, text) = err_of(&session, "SELECT * FROM ice5bo.ns.t$snapshots").await;
    assert_eq!(kind, ErrorKind::InvalidArgument, "{text}");
    assert!(text.contains("ice5bo.ns.t"), "{text}");
    assert!(text.contains("snapshot-id 40"), "{text}");
    // `$refs` 不涉及 timestamp-ms，不受影响。
    assert_eq!(
        query(&session, "SELECT * FROM ice5bo.ns.t$refs").await.rows,
        expected_refs()
    );

    // 只读当前 metadata：删除全部 manifest 与数据文件后，元数据表仍可读取。
    let tmp2 = scratch("metaonly");
    let wh2 = tmp2.join("wh");
    write_local_multi_table(&wh2, "ns", "t", "");
    let root = wh2.join("ns").join("t");
    fs::remove_dir_all(root.join("data")).unwrap();
    for entry in fs::read_dir(root.join("metadata")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "avro") {
            fs::remove_file(path).unwrap();
        }
    }
    create_local_catalog(&session, "ice5bmo", &wh2).await;
    assert_eq!(
        ids(&session, "SELECT snapshot_id FROM ice5bmo.ns.t$snapshots").await,
        vec![10, 20, 30]
    );
    assert!(
        session
            .execute_sql("SELECT * FROM ice5bmo.ns.t")
            .await
            .is_err()
    );
    let _ = fs::remove_dir_all(&tmp);
    let _ = fs::remove_dir_all(&tmp2);
}

// ---------------------------------------------------------------- REST mock

#[derive(Clone)]
struct RestBody(Arc<dyn Fn(&str) -> String + Send + Sync>);

async fn serve_rest(body: RestBody) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let body = body.clone();
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<Incoming>| {
                    let body = body.clone();
                    async move {
                        let path = req.uri().path().to_owned();
                        Ok::<_, Infallible>(Response::new(Full::new(Bytes::from((body.0)(&path)))))
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

#[tokio::test]
async fn m9_5b_rest_catalog_matches_local_and_enforces_sandbox() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    let tmp = scratch("rest");
    let warehouse = tmp.join("wh");
    write_local_multi_table(&warehouse, "ns", "t", "");
    let root = warehouse.join("ns").join("t");
    let metadata_json = fs::read_to_string(root.join("metadata").join("v1.metadata.json")).unwrap();
    let meta_uri = format!(
        "file://{}",
        root.join("metadata").join("v1.metadata.json").display()
    );

    // Case 1: inline metadata.
    let inline = metadata_json.clone();
    let uri1 = meta_uri.clone();
    let addr = serve_rest(RestBody(Arc::new(move |_p: &str| {
        format!(r#"{{"metadata-location":"{uri1}","metadata":{inline}}}"#)
    })))
    .await;
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice5br PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();
    let loc = {
        let root = root.clone();
        move |rel: &str| format!("file://{}", root.join(rel).display())
    };
    assert_common_metadata_queries(&session, "ice5br.ns.t", &loc).await;

    // Case 2: metadata-location only.
    let uri2 = meta_uri.clone();
    let addr = serve_rest(RestBody(Arc::new(move |_p: &str| {
        format!(r#"{{"metadata-location":"{uri2}"}}"#)
    })))
    .await;
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice5brl PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();
    assert_common_metadata_queries(&session, "ice5brl.ns.t", &loc).await;

    // Sandbox: metadata-location outside the warehouse is rejected before reading.
    let outside = tmp.join("outside");
    fs::create_dir_all(&outside).unwrap();
    let garbage = outside.join("garbage.metadata.json");
    fs::write(&garbage, b"this is not json").unwrap();
    let outside_uri = format!("file://{}", garbage.display());
    let addr = serve_rest(RestBody(Arc::new(move |_p: &str| {
        format!(r#"{{"metadata-location":"{outside_uri}"}}"#)
    })))
    .await;
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice5brx PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            warehouse.display()
        ))
        .await
        .unwrap();
    for sql in [
        "SELECT * FROM ice5brx.ns.t$snapshots",
        "SELECT * FROM ice5brx.ns.t$refs",
    ] {
        let (_, text) = err_of(&session, sql).await;
        assert!(text.contains("outside the warehouse"), "{sql}: {text}");
        assert!(!text.contains("JSON"), "{sql}: {text}");
    }
    // 路径穿越的表名同样被拒绝。
    let (kind, _) = err_of(&session, "SELECT * FROM ice5brx.ns.`..`$snapshots").await;
    assert_eq!(kind, ErrorKind::InvalidArgument);
    let _ = fs::remove_dir_all(&tmp);
}

// ---------------------------------------------------------------- S3 fake

#[derive(Clone, Default)]
struct S3State {
    bucket: String,
    objects: BTreeMap<String, Bytes>,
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

    fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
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
            let delimiter = params.get("delimiter").cloned();
            let objects = self.state.lock().unwrap().objects.clone();
            let mut contents = Vec::new();
            let mut commons = std::collections::BTreeSet::new();
            for (k, v) in objects.iter() {
                let Some(rest) = k.strip_prefix(&prefix) else {
                    continue;
                };
                match delimiter.as_deref().and_then(|d| rest.find(d)) {
                    Some(idx) => {
                        commons.insert(format!("{}{}", prefix, &rest[..=idx]));
                    }
                    None => contents.push((k.clone(), v.len())),
                }
            }
            let mut xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><Prefix>{prefix}</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>"
            );
            for (k, len) in contents {
                xml.push_str(&format!(
                    "<Contents><Key>{k}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;e&quot;</ETag><Size>{len}</Size><StorageClass>STANDARD</StorageClass></Contents>"
                ));
            }
            for c in commons {
                xml.push_str(&format!(
                    "<CommonPrefixes><Prefix>{c}</Prefix></CommonPrefixes>"
                ));
            }
            xml.push_str("</ListBucketResult>");
            return Response::new(Full::new(Bytes::from(xml)));
        }
        let object = self.state.lock().unwrap().objects.get(&key).cloned();
        match (parts.method.clone(), object) {
            (_, None) => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Full::new(Bytes::from(
                    "<?xml version=\"1.0\"?><Error><Code>NoSuchKey</Code></Error>",
                )))
                .unwrap(),
            (Method::HEAD, Some(bytes)) => Response::builder()
                .status(StatusCode::OK)
                .header("content-length", bytes.len().to_string())
                .header("etag", "\"fake\"")
                .body(Full::new(Bytes::new()))
                .unwrap(),
            (_, Some(bytes)) => Response::new(Full::new(bytes)),
        }
    }
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(v) = u8::from_str_radix(&text[i + 1..i + 3], 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8(out).unwrap()
}

#[tokio::test]
async fn m9_5b_s3_filesystem_matches_local() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    let prefix = "m9-5b/wh";
    let table_prefix = format!("{prefix}/ns/t");
    let loc = {
        let table_prefix = table_prefix.clone();
        move |rel: &str| {
            if rel.is_empty() {
                format!("s3://{bucket}/{table_prefix}")
            } else {
                format!("s3://{bucket}/{table_prefix}/{rel}")
            }
        }
    };
    for (rel, bytes) in multi_snapshot_files(&loc) {
        fake.put(&format!("{table_prefix}/{rel}"), bytes);
    }
    fake.put(
        &format!("{table_prefix}/metadata/v1.metadata.json"),
        multi_snapshot_metadata(&loc, ""),
    );
    assert!(!fake.keys().is_empty());

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG ice5bs3 PROPERTIES (\
                'type'='iceberg_filesystem', \
                'warehouse'='s3://{bucket}/{prefix}', \
                'storage.backend'='s3', \
                'storage.endpoint'='{}', \
                'storage.bucket'='{bucket}', \
                'storage.access_key'='AKIDTEST', \
                'storage.secret_key'='test-secret-key-not-real'\
            )",
            fake.endpoint()
        ))
        .await
        .unwrap();
    assert_common_metadata_queries(&session, "ice5bs3.ns.t", &loc).await;
    session.execute_sql("USE ice5bs3.ns").await.unwrap();
    assert_eq!(
        ids(&session, "SELECT snapshot_id FROM t$Snapshots").await,
        vec![10, 20, 30]
    );
}
