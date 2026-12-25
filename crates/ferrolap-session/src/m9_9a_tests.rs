//! M9-9A：REST /v1/config、规范字面量类型、`$partitions` 与元数据表 DESC/SHOW COLUMNS。

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, Decimal128Array, FixedSizeBinaryArray, Int32Array, Int64Array, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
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
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parquet::arrow::ArrowWriter;
use tokio::net::TcpListener;

use crate::{EmbeddedSession, Engine};

fn scratch(tag: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "m9-9a-{tag}-{}-{}",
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

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn cell_text(col: &dyn Array, r: usize) -> String {
    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        a.value(r).to_owned()
    } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
        a.value(r).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<Decimal128Array>() {
        a.value_as_string(r)
    } else if let Some(a) = col.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        to_hex(a.value(r))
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

fn write_parquet(path: &Path, fields: Vec<Field>, columns: Vec<ArrayRef>) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn field_with_id(name: &str, dt: DataType, nullable: bool, id: i32) -> Field {
    let mut md = std::collections::HashMap::new();
    md.insert("PARQUET:field_id".to_owned(), id.to_string());
    Field::new(name, dt, nullable).with_metadata(md)
}

fn data_file(
    path: &Path,
    content: DataFileContent,
    records: i64,
    size: i64,
    partition: BTreeMap<String, String>,
    equality_ids: Vec<i32>,
) -> ManifestEntryWrite {
    ManifestEntryWrite {
        status: 1,
        sequence_number: None,
        file: DataFileEntry {
            content,
            file_path: format!("file://{}", path.display()),
            file_format: IcebergFileFormat::Parquet,
            record_count: records,
            file_size_in_bytes: size,
            sequence_number: 1,
            equality_ids,
            partition,
            lower_bounds: BTreeMap::new(),
            upper_bounds: BTreeMap::new(),
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        },
    }
}

fn write_simple_unpartitioned_table(table: &Path, rows: &[i64]) -> String {
    let data = table.join("data").join("f0.parquet");
    write_parquet(
        &data,
        vec![field_with_id("id", DataType::Int64, false, 1)],
        vec![Arc::new(Int64Array::from(rows.to_vec())) as ArrayRef],
    );
    let entry = data_file(
        &data,
        DataFileContent::Data,
        rows.len() as i64,
        fs::metadata(&data).unwrap().len() as i64,
        BTreeMap::new(),
        Vec::new(),
    );
    let manifest_bytes = write_manifest_avro(&[entry]).unwrap();
    let manifest_path = table.join("metadata").join("m0.avro");
    fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    fs::write(&manifest_path, &manifest_bytes).unwrap();
    let list = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("file://{}", manifest_path.display()),
        manifest_length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: Some(10),
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }])
    .unwrap();
    fs::write(table.join("metadata").join("snap-10.avro"), &list).unwrap();
    let loc = format!("file://{}", table.display());
    let json = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-simple",
          "location": "{loc}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id":1,"name":"id","required":true,"type":"long"}}
          ]}}],
          "partition-specs": [{{"spec-id": 0, "fields": []}}],
          "default-spec-id": 0,
          "current-snapshot-id": 10,
          "snapshots": [{{
            "snapshot-id": 10,
            "timestamp-ms": 1000,
            "sequence-number": 1,
            "manifest-list": "{loc}/metadata/snap-10.avro",
            "summary": {{"operation": "append"}}
          }}],
          "snapshot-log": [{{"timestamp-ms": 1000, "snapshot-id": 10}}],
          "refs": {{"main": {{"snapshot-id": 10, "type": "branch"}}}}
        }}"#
    );
    let meta_path = table.join("metadata").join("v1.metadata.json");
    fs::write(&meta_path, &json).unwrap();
    format!("file://{}", meta_path.display())
}

#[tokio::test]
async fn m9_9a_decimal_fixed_literal_types_desc_and_select() {
    let wh = scratch("lit");
    let table = wh.join("ns").join("t");
    let data = table.join("data").join("f0.parquet");
    // 数据文件只含 id/amount/token；表 schema 额外新增可空 fixed[16] 列 opt_token，
    // 验证 schema 演化下缺列 NULL 补值不会误报 Unsupported。
    write_parquet(
        &data,
        vec![
            field_with_id("id", DataType::Int64, false, 1),
            field_with_id("amount", DataType::Decimal128(10, 2), false, 2),
            field_with_id("token", DataType::FixedSizeBinary(16), false, 3),
        ],
        vec![
            Arc::new(Int64Array::from(vec![1i64])) as ArrayRef,
            Arc::new(
                Decimal128Array::from(vec![1234i128])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ) as ArrayRef,
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(std::iter::once(
                    b"0123456789abcdef".as_slice(),
                ))
                .unwrap(),
            ) as ArrayRef,
        ],
    );
    let entry = data_file(
        &data,
        DataFileContent::Data,
        1,
        fs::metadata(&data).unwrap().len() as i64,
        BTreeMap::new(),
        Vec::new(),
    );
    let manifest_bytes = write_manifest_avro(&[entry]).unwrap();
    let manifest_path = table.join("metadata").join("m0.avro");
    fs::create_dir_all(manifest_path.parent().unwrap()).unwrap();
    fs::write(&manifest_path, &manifest_bytes).unwrap();
    let list = write_manifest_list_avro(&[ManifestFileEntry {
        manifest_path: format!("file://{}", manifest_path.display()),
        manifest_length: manifest_bytes.len() as i64,
        partition_spec_id: 0,
        content: ManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: Some(10),
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }])
    .unwrap();
    fs::write(table.join("metadata").join("snap-10.avro"), &list).unwrap();
    let loc = format!("file://{}", table.display());
    let json = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-m9-9a",
          "location": "{loc}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id":1,"name":"id","required":true,"type":"long"}},
            {{"id":2,"name":"amount","required":true,"type":"decimal(10, 2)"}},
            {{"id":3,"name":"token","required":true,"type":"fixed[16]"}},
            {{"id":4,"name":"opt_token","required":false,"type":"fixed[16]"}}
          ]}}],
          "partition-specs": [{{"spec-id": 0, "fields": []}}],
          "default-spec-id": 0,
          "current-snapshot-id": 10,
          "snapshots": [{{
            "snapshot-id": 10,
            "timestamp-ms": 1000,
            "sequence-number": 1,
            "manifest-list": "{loc}/metadata/snap-10.avro",
            "summary": {{"operation": "append"}}
          }}],
          "snapshot-log": [{{"timestamp-ms": 1000, "snapshot-id": 10}}],
          "refs": {{"main": {{"snapshot-id": 10, "type": "branch"}}}}
        }}"#
    );
    fs::write(table.join("metadata").join("v1.metadata.json"), json).unwrap();

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    create_local_catalog(&session, "ice9a", &wh).await;

    let desc = query(&session, "DESC ice9a.ns.t").await;
    assert_eq!(desc.rows[1][0].as_deref(), Some("amount"));
    assert!(
        desc.rows[1][1]
            .as_deref()
            .unwrap()
            .to_ascii_lowercase()
            .contains("decimal"),
        "{:?}",
        desc.rows[1]
    );
    assert_eq!(desc.rows[2][0].as_deref(), Some("token"));
    assert_eq!(desc.rows[3][0].as_deref(), Some("opt_token"));

    let rows = query(
        &session,
        "SELECT id, amount, token, opt_token FROM ice9a.ns.t",
    )
    .await;
    assert_eq!(
        rows.schema.field(1).data_type(),
        &DataType::Decimal128(10, 2)
    );
    assert_eq!(
        rows.schema.field(2).data_type(),
        &DataType::FixedSizeBinary(16)
    );
    assert_eq!(
        rows.schema.field(3).data_type(),
        &DataType::FixedSizeBinary(16)
    );
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0][0].as_deref(), Some("1"));
    assert_eq!(rows.rows[0][1].as_deref(), Some("12.34"));
    assert_eq!(
        rows.rows[0][2].as_deref(),
        Some(to_hex(b"0123456789abcdef").as_str())
    );
    assert_eq!(rows.rows[0][3], None);
}

#[tokio::test]
async fn m9_9a_invalid_literal_types_rejected() {
    let wh = scratch("badlit");
    for (name, ty) in [
        ("p39", "decimal(39, 2)"),
        ("sbig", "decimal(5, 6)"),
        ("f0", "fixed[0]"),
    ] {
        let tdir = wh.join("ns").join(name);
        fs::create_dir_all(tdir.join("metadata")).unwrap();
        let loc = format!("file://{}", tdir.display());
        let meta = format!(
            r#"{{
              "format-version": 2,
              "table-uuid": "u-{name}",
              "location": "{loc}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [
                {{"id": 1, "name": "c", "required": true, "type": "{ty}"}}
              ]}}],
              "current-snapshot-id": null,
              "snapshots": [],
              "refs": {{}}
            }}"#
        );
        fs::write(tdir.join("metadata").join("v1.metadata.json"), meta).unwrap();
    }
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    create_local_catalog(&session, "ice9b", &wh).await;
    for name in ["p39", "sbig", "f0"] {
        let (kind, _) = err_of(&session, &format!("DESC ice9b.ns.{name}")).await;
        assert_eq!(kind, ErrorKind::InvalidArgument, "{name}");
    }
}

#[tokio::test]
async fn m9_9a_partitions_table_and_metadata_desc() {
    let wh = scratch("part");
    let table = wh.join("ns").join("t");
    let data_dir = table.join("data");
    fs::create_dir_all(&data_dir).unwrap();
    let mut data_entries = Vec::new();
    for (i, (region, records, size)) in [("east", 10i64, 100i64), ("west", 5, 50), ("east", 7, 70)]
        .into_iter()
        .enumerate()
    {
        let path = data_dir.join(format!("d{i}.parquet"));
        fs::write(&path, vec![0u8; size as usize]).unwrap();
        let mut partition = BTreeMap::new();
        partition.insert("region".to_owned(), region.to_owned());
        data_entries.push(data_file(
            &path,
            DataFileContent::Data,
            records,
            size,
            partition,
            Vec::new(),
        ));
    }
    {
        let path = data_dir.join("deleted.parquet");
        fs::write(&path, vec![0u8; 999]).unwrap();
        let mut partition = BTreeMap::new();
        partition.insert("region".to_owned(), "east".to_owned());
        let mut deleted = data_file(&path, DataFileContent::Data, 99, 999, partition, Vec::new());
        deleted.status = 2;
        data_entries.push(deleted);
    }
    let pos_path = data_dir.join("pos.parquet");
    fs::write(&pos_path, vec![0u8; 11]).unwrap();
    let mut pos_part = BTreeMap::new();
    pos_part.insert("region".to_owned(), "east".to_owned());
    let pos_entry = data_file(
        &pos_path,
        DataFileContent::PositionDeletes,
        2,
        11,
        pos_part,
        Vec::new(),
    );
    let eq_path = data_dir.join("eq.parquet");
    fs::write(&eq_path, vec![0u8; 13]).unwrap();
    let mut eq_part = BTreeMap::new();
    eq_part.insert("region".to_owned(), "west".to_owned());
    let eq_entry = data_file(
        &eq_path,
        DataFileContent::EqualityDeletes,
        3,
        13,
        eq_part,
        vec![1],
    );
    let data_manifest = write_manifest_avro_partitioned(&data_entries).unwrap();
    let del_manifest = write_manifest_avro_partitioned(&[pos_entry, eq_entry]).unwrap();
    let m0 = table.join("metadata").join("m0.avro");
    let m1 = table.join("metadata").join("m1.avro");
    fs::create_dir_all(m0.parent().unwrap()).unwrap();
    fs::write(&m0, &data_manifest).unwrap();
    fs::write(&m1, &del_manifest).unwrap();
    let list = write_manifest_list_avro(&[
        ManifestFileEntry {
            manifest_path: format!("file://{}", m0.display()),
            manifest_length: data_manifest.len() as i64,
            partition_spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: Some(10),
            added_files_count: Some(3),
            existing_files_count: Some(0),
            deleted_files_count: Some(1),
            partitions: Vec::new(),
        },
        ManifestFileEntry {
            manifest_path: format!("file://{}", m1.display()),
            manifest_length: del_manifest.len() as i64,
            partition_spec_id: 1,
            content: ManifestContent::Deletes,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: Some(10),
            added_files_count: Some(2),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        },
    ])
    .unwrap();
    fs::write(table.join("metadata").join("snap-10.avro"), &list).unwrap();
    let loc = format!("file://{}", table.display());
    let meta = format!(
        r#"{{
          "format-version": 2,
          "table-uuid": "u-part",
          "location": "{loc}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "region", "required": true, "type": "string"}}
          ]}}],
          "partition-specs": [
            {{"spec-id": 0, "fields": [{{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}}]}},
            {{"spec-id": 1, "fields": [{{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}}]}}
          ],
          "default-spec-id": 0,
          "current-snapshot-id": 10,
          "snapshots": [{{
            "snapshot-id": 10,
            "timestamp-ms": 1000,
            "sequence-number": 1,
            "manifest-list": "{loc}/metadata/snap-10.avro",
            "summary": {{"operation": "append"}}
          }}],
          "snapshot-log": [{{"timestamp-ms": 1000, "snapshot-id": 10}}],
          "refs": {{"main": {{"snapshot-id": 10, "type": "branch"}}}}
        }}"#
    );
    fs::write(table.join("metadata").join("v1.metadata.json"), meta).unwrap();

    // 无分区表
    let unpart = wh.join("ns").join("unpart");
    let _ = write_simple_unpartitioned_table(&unpart, &[1, 2, 3]);

    // 空快照表
    let empty_snap = wh.join("ns").join("empty_snap");
    fs::create_dir_all(empty_snap.join("metadata")).unwrap();
    let es_loc = format!("file://{}", empty_snap.display());
    fs::write(
        empty_snap.join("metadata").join("v1.metadata.json"),
        format!(
            r#"{{"format-version":2,"table-uuid":"u-es","location":"{es_loc}","current-schema-id":0,"schemas":[{{"schema-id":0,"fields":[{{"id":1,"name":"id","required":true,"type":"long"}}]}}],"current-snapshot-id":null,"snapshots":[],"refs":{{}}}}"#
        ),
    )
    .unwrap();

    // 空 manifest_list 表（在本地沙箱空路径校验前短路返回 0 行）
    let empty_ml = wh.join("ns").join("empty_ml");
    fs::create_dir_all(empty_ml.join("metadata")).unwrap();
    let eml_loc = format!("file://{}", empty_ml.display());
    fs::write(
        empty_ml.join("metadata").join("v1.metadata.json"),
        format!(
            r#"{{"format-version":2,"table-uuid":"u-eml","location":"{eml_loc}","current-schema-id":0,"schemas":[{{"schema-id":0,"fields":[{{"id":1,"name":"id","required":true,"type":"long"}}]}}],"current-snapshot-id":1,"snapshots":[{{"snapshot-id":1,"timestamp-ms":1000,"sequence-number":1,"manifest-list":"","summary":{{"operation":"append"}}}}],"refs":{{}}}}"#
        ),
    )
    .unwrap();

    let engine = Engine::open();
    let session = engine.open_embedded_session();
    create_local_catalog(&session, "ice9p", &wh).await;

    let parts = query(
        &session,
        "SELECT partition, spec_id, record_count, file_count, total_data_file_size_in_bytes, position_delete_record_count, position_delete_file_count, equality_delete_record_count, equality_delete_file_count FROM ice9p.ns.t$partitions",
    )
    .await;
    assert_eq!(parts.rows.len(), 4, "{:?}", parts.rows);
    assert_eq!(parts.rows[0][0].as_deref(), Some(r#"{"region":"east"}"#));
    assert_eq!(parts.rows[0][1].as_deref(), Some("0"));
    assert_eq!(parts.rows[0][2].as_deref(), Some("17"));
    assert_eq!(parts.rows[0][3].as_deref(), Some("2"));
    assert_eq!(parts.rows[0][4].as_deref(), Some("170"));
    assert_eq!(parts.rows[1][0].as_deref(), Some(r#"{"region":"west"}"#));
    assert_eq!(parts.rows[1][1].as_deref(), Some("0"));
    assert_eq!(parts.rows[1][2].as_deref(), Some("5"));
    assert_eq!(parts.rows[1][3].as_deref(), Some("1"));
    assert_eq!(parts.rows[1][4].as_deref(), Some("50"));
    assert_eq!(parts.rows[2][0].as_deref(), Some(r#"{"region":"east"}"#));
    assert_eq!(parts.rows[2][1].as_deref(), Some("1"));
    assert_eq!(parts.rows[2][5].as_deref(), Some("2"));
    assert_eq!(parts.rows[2][6].as_deref(), Some("1"));
    assert_eq!(parts.rows[3][0].as_deref(), Some(r#"{"region":"west"}"#));
    assert_eq!(parts.rows[3][1].as_deref(), Some("1"));
    assert_eq!(parts.rows[3][7].as_deref(), Some("3"));
    assert_eq!(parts.rows[3][8].as_deref(), Some("1"));

    // 无分区表：partition 为 "{}"
    let up = query(
        &session,
        "SELECT partition, spec_id, record_count, file_count FROM ice9p.ns.unpart$partitions",
    )
    .await;
    assert_eq!(up.rows, vec![vec![s("{}"), s("0"), s("3"), s("1")]]);

    // 空快照与空 manifest_list 表均返回 0 行且列 schema 完整
    for tbl in ["empty_snap", "empty_ml"] {
        let res = query(
            &session,
            &format!("SELECT * FROM ice9p.ns.{tbl}$partitions"),
        )
        .await;
        assert_eq!(res.rows.len(), 0, "{tbl}");
        assert_eq!(res.schema.fields().len(), 9, "{tbl}");
    }

    let (kind, _) = err_of(
        &session,
        "SELECT * FROM ice9p.ns.t$partitions VERSION AS OF 10",
    )
    .await;
    assert_eq!(kind, ErrorKind::Unsupported);

    // 全部 6 张元数据表的 DESC 与 SHOW COLUMNS：核对列名、类型与可空性与 SELECT 一致
    for kind in [
        "snapshots",
        "refs",
        "history",
        "manifests",
        "files",
        "partitions",
    ] {
        let desc = query(&session, &format!("DESC ice9p.ns.t${kind}")).await;
        let show = query(&session, &format!("SHOW COLUMNS FROM ice9p.ns.t${kind}")).await;
        let select = query(
            &session,
            &format!("SELECT * FROM ice9p.ns.t${kind} LIMIT 0"),
        )
        .await;
        let expected: Vec<(Option<String>, Option<String>, Option<String>)> = select
            .schema
            .fields()
            .iter()
            .map(|f| {
                (
                    Some(f.name().to_owned()),
                    Some(ferrolap_query::external_column_type(f.data_type())),
                    Some(if f.is_nullable() { "YES" } else { "NO" }.to_owned()),
                )
            })
            .collect();
        let desc_cols: Vec<_> = desc
            .rows
            .iter()
            .map(|r| (r[0].clone(), r[1].clone(), r[2].clone()))
            .collect();
        let show_cols: Vec<_> = show
            .rows
            .iter()
            .map(|r| (r[0].clone(), r[1].clone(), r[2].clone()))
            .collect();
        assert_eq!(desc_cols, expected, "DESC {kind}");
        assert_eq!(show_cols, expected, "SHOW COLUMNS {kind}");
    }

    // USE <catalog>.<ns> 后的一段名 DESC / SHOW COLUMNS
    session.execute_sql("USE ice9p.ns").await.unwrap();
    let one_part_desc = query(&session, "DESC `t$partitions`").await;
    let one_part_show = query(&session, "SHOW COLUMNS FROM `t$partitions`").await;
    assert_eq!(one_part_desc.rows.len(), 9);
    assert_eq!(one_part_show.rows.len(), 9);

    // 不存在的目录 / 命名空间 / 基础表
    let (kind, _) = err_of(&session, "DESC nope.ns.t$partitions").await;
    assert_eq!(kind, ErrorKind::DatabaseNotFound);
    let (kind, _) = err_of(&session, "DESC ice9p.missing_ns.t$partitions").await;
    assert_eq!(kind, ErrorKind::DatabaseNotFound);
    let (kind, _) = err_of(&session, "DESC ice9p.ns.missing$partitions").await;
    assert_eq!(kind, ErrorKind::TableNotFound);
}

#[tokio::test]
async fn m9_9a_rest_config_prefix_discovery() {
    #[derive(Clone)]
    struct Mock {
        paths: Arc<Mutex<Vec<String>>>,
        config_queries: Arc<Mutex<Vec<Option<String>>>>,
        config_hits: Arc<AtomicU64>,
        config_body: Arc<Mutex<Option<String>>>,
        config_status: Arc<Mutex<u16>>,
        metadata_location: String,
    }
    impl Mock {
        async fn start(
            config_body: Option<String>,
            config_status: u16,
            metadata_location: String,
        ) -> (SocketAddr, Self) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mock = Self {
                paths: Arc::new(Mutex::new(Vec::new())),
                config_queries: Arc::new(Mutex::new(Vec::new())),
                config_hits: Arc::new(AtomicU64::new(0)),
                config_body: Arc::new(Mutex::new(config_body)),
                config_status: Arc::new(Mutex::new(config_status)),
                metadata_location,
            };
            let server = mock.clone();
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
            (addr, mock)
        }
        async fn handle(&self, req: Request<Incoming>) -> Response<Full<Bytes>> {
            let (parts, body) = req.into_parts();
            let _ = body.collect().await;
            let path = parts.uri.path().to_owned();
            self.paths.lock().unwrap().push(path.clone());
            if path.ends_with("/config") {
                self.config_hits.fetch_add(1, Ordering::SeqCst);
                self.config_queries
                    .lock()
                    .unwrap()
                    .push(parts.uri.query().map(str::to_owned));
                let status = *self.config_status.lock().unwrap();
                if status != 200 {
                    return Response::builder()
                        .status(StatusCode::from_u16(status).unwrap())
                        .body(Full::new(Bytes::from_static(b"err")))
                        .unwrap();
                }
                let body = self
                    .config_body
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| r#"{"overrides":{}}"#.to_owned());
                return Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/json")
                    .body(Full::new(Bytes::from(body)))
                    .unwrap();
            }
            let body = if path.ends_with("/namespaces") {
                r#"{"namespaces":[["ns"]]}"#.to_owned()
            } else if path.ends_with("/namespaces/ns/tables") {
                r#"{"identifiers":[{"namespace":["ns"],"name":"t"}]}"#.to_owned()
            } else if path.ends_with("/namespaces/ns/tables/t") {
                format!(r#"{{"metadata-location":"{}"}}"#, self.metadata_location)
            } else {
                return Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::from_static(b"no")))
                    .unwrap();
            };
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(body)))
                .unwrap()
        }
    }

    // 分别用 base_uri = http://<addr>/v1 与 http://<addr> 运行，两者请求路径一致且不出现 /v1/v1/
    let mut recorded = Vec::new();
    for (idx, base_suffix) in ["/v1", ""].into_iter().enumerate() {
        let wh = scratch(&format!("rest{idx}"));
        let meta_loc = write_simple_unpartitioned_table(&wh.join("ns").join("t"), &[42, 99]);
        let (addr, mock) = Mock::start(
            Some(r#"{"overrides":{"prefix":"tenant_a/catalog_1"}}"#.to_owned()),
            200,
            meta_loc,
        )
        .await;
        let engine = Engine::open();
        let session = engine.open_embedded_session();
        let cat = format!("rest9a_{idx}");
        let uri = format!("http://{addr}{base_suffix}");
        session
            .execute_sql(&format!(
                "CREATE EXTERNAL CATALOG {cat} PROPERTIES ('type'='iceberg_rest', 'uri'='{uri}', 'warehouse'='{}')",
                wh.display()
            ))
            .await
            .unwrap();
        let dbs = query(&session, &format!("SHOW DATABASES FROM {cat}")).await;
        assert_eq!(dbs.rows, vec![vec![s("ns")]]);
        let tbls = query(&session, &format!("SHOW TABLES FROM {cat}.ns")).await;
        assert_eq!(tbls.rows, vec![vec![s("t")]]);
        let selected = query(&session, &format!("SELECT id FROM {cat}.ns.t ORDER BY id")).await;
        assert_eq!(selected.rows, vec![vec![s("42")], vec![s("99")]]);
        assert_eq!(mock.config_hits.load(Ordering::SeqCst), 1);
        let queries = mock.config_queries.lock().unwrap().clone();
        assert!(
            queries[0]
                .as_deref()
                .is_some_and(|q| q.starts_with("warehouse=")),
            "{queries:?}"
        );
        let paths = mock.paths.lock().unwrap().clone();
        assert!(paths.iter().any(|p| p == "/v1/config"), "{paths:?}");
        assert!(
            paths
                .iter()
                .any(|p| p == "/v1/tenant_a/catalog_1/namespaces"),
            "{paths:?}"
        );
        assert!(
            paths
                .iter()
                .any(|p| p == "/v1/tenant_a/catalog_1/namespaces/ns/tables"),
            "{paths:?}"
        );
        assert!(
            paths
                .iter()
                .any(|p| p == "/v1/tenant_a/catalog_1/namespaces/ns/tables/t"),
            "{paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("/v1/v1/")),
            "duplicated /v1 in {paths:?}"
        );
        recorded.push(paths);
    }
    assert_eq!(
        recorded[0], recorded[1],
        "both base_uri forms must produce identical paths"
    );

    // /v1/config 返回 404 时自动回退无前缀路径正常查询
    let wh404 = scratch("rest404");
    let meta404 = write_simple_unpartitioned_table(&wh404.join("ns").join("t"), &[7]);
    let (addr, mock) = Mock::start(None, 404, meta404).await;
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG rest404 PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            wh404.display()
        ))
        .await
        .unwrap();
    let dbs = query(&session, "SHOW DATABASES FROM rest404").await;
    assert_eq!(dbs.rows, vec![vec![s("ns")]]);
    let sel = query(&session, "SELECT id FROM rest404.ns.t").await;
    assert_eq!(sel.rows, vec![vec![s("7")]]);
    assert_eq!(mock.config_hits.load(Ordering::SeqCst), 1);
    let paths = mock.paths.lock().unwrap().clone();
    assert!(paths.iter().any(|p| p == "/v1/namespaces"), "{paths:?}");
    assert!(
        paths.iter().any(|p| p == "/v1/namespaces/ns/tables/t"),
        "{paths:?}"
    );

    // prefix 含 ../escape -> InvalidArgument
    let wh_bad = scratch("restbad");
    let (addr, _mock) = Mock::start(
        Some(r#"{"overrides":{"prefix":"../escape"}}"#.to_owned()),
        200,
        "ignored".to_owned(),
    )
    .await;
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG restbad PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
            wh_bad.display()
        ))
        .await
        .unwrap();
    let (kind, _) = err_of(&session, "SHOW DATABASES FROM restbad").await;
    assert_eq!(kind, ErrorKind::InvalidArgument);

    // /v1/config 返回 401 / 403 -> AccessDenied；非法 JSON -> InvalidArgument
    for (tag, status, body, expected) in [
        ("rest401", 401, None, ErrorKind::AccessDenied),
        ("rest403", 403, None, ErrorKind::AccessDenied),
        (
            "restjson",
            200,
            Some("{not-json".to_owned()),
            ErrorKind::InvalidArgument,
        ),
    ] {
        let wh_e = scratch(tag);
        let (addr, _mock) = Mock::start(body, status, "ignored".to_owned()).await;
        let engine = Engine::open();
        let session = engine.open_embedded_session();
        session
            .execute_sql(&format!(
                "CREATE EXTERNAL CATALOG {tag} PROPERTIES ('type'='iceberg_rest', 'uri'='http://{addr}/v1', 'warehouse'='{}')",
                wh_e.display()
            ))
            .await
            .unwrap();
        let (kind, _) = err_of(&session, &format!("SHOW DATABASES FROM {tag}")).await;
        assert_eq!(kind, expected, "{tag}");
    }
}
