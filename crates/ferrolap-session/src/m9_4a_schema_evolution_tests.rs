//! M9-4A：按 field id 的 Iceberg schema 演化读路径回归测试。
//!
//! 夹具沿用 M9-3A / M9-3B 的做法：手写带 `PARQUET:field_id` 的 Parquet 数据文件、
//! Avro manifest / manifest list 与 v2 metadata.json，通过
//! `CREATE EXTERNAL CATALOG ... iceberg_filesystem` 注册后用 SQL 读取。

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, Decimal128Array, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use ferrolap_query::iceberg::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, write_manifest_avro, write_manifest_avro_partitioned,
    write_manifest_list_avro,
};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;

use crate::Engine;

const FIELD_ID: &str = "PARQUET:field_id";

fn field(name: &str, dt: DataType, id: Option<i32>) -> Field {
    let f = Field::new(name, dt, true);
    match id {
        Some(id) => {
            let mut meta = HashMap::new();
            meta.insert(FIELD_ID.to_owned(), id.to_string());
            f.with_metadata(meta)
        }
        None => f,
    }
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

fn i32s(v: &[i32]) -> ArrayRef {
    Arc::new(Int32Array::from(v.to_vec()))
}
fn i64s(v: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(v.to_vec()))
}
fn strs(v: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

fn entry(path: &Path, content: DataFileContent, records: i64, seq: i64) -> DataFileEntry {
    DataFileEntry {
        content,
        file_path: format!("file://{}", path.display()),
        file_format: IcebergFileFormat::Parquet,
        record_count: records,
        file_size_in_bytes: fs::metadata(path).map(|m| m.len() as i64).unwrap_or(1),
        sequence_number: seq,
        equality_ids: Vec::new(),
        partition: Default::default(),
        lower_bounds: Default::default(),
        upper_bounds: Default::default(),
        value_counts: Default::default(),
        null_value_counts: Default::default(),
    }
}

/// (snapshot-id, timestamp-ms, data files (path, rows, seq), schema-id)
type SnapFiles = (i64, i64, Vec<(PathBuf, i64, i64)>, i32);

struct Fx {
    tmp: PathBuf,
    warehouse: PathBuf,
    root: PathBuf,
}

impl Fx {
    fn new(name: &str) -> Self {
        let tmp = std::env::temp_dir().join(format!("m9-4a-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let warehouse = tmp.join("wh");
        let root = warehouse.join("ns").join("t");
        fs::create_dir_all(root.join("data")).unwrap();
        fs::create_dir_all(root.join("metadata")).unwrap();
        Self {
            tmp,
            warehouse,
            root,
        }
    }

    fn data(&self, name: &str) -> PathBuf {
        self.root.join("data").join(name)
    }

    /// 写 manifest / manifest list / metadata。`snapshots` 为 (snapshot-id, timestamp-ms, 数据文件, schema-id)。
    fn finish(
        &self,
        schemas_json: &str,
        current_schema_id: i32,
        snapshots: &[SnapFiles],
        current_snapshot: i64,
        deletes: &[(PathBuf, i64, Vec<i32>)],
    ) {
        let mut lists = Vec::new();
        for (sid, _, files, _) in snapshots {
            let entries: Vec<ManifestEntryWrite> = files
                .iter()
                .map(|(p, n, seq)| ManifestEntryWrite {
                    status: 1,
                    sequence_number: Some(*seq),
                    file: entry(p, DataFileContent::Data, *n, *seq),
                })
                .collect();
            let bytes = write_manifest_avro(&entries).unwrap();
            let mpath = self.root.join(format!("metadata/snap{sid}-m0.avro"));
            fs::write(&mpath, &bytes).unwrap();
            let mut manifests = vec![ManifestFileEntry {
                manifest_path: format!("file://{}", mpath.display()),
                manifest_length: bytes.len() as i64,
                partition_spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                min_sequence_number: 0,
                added_snapshot_id: None,
                added_files_count: Some(entries.len() as i32),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                partitions: Vec::new(),
            }];
            if *sid == current_snapshot && !deletes.is_empty() {
                let dents: Vec<ManifestEntryWrite> = deletes
                    .iter()
                    .map(|(p, seq, ids)| {
                        let mut e = entry(p, DataFileContent::EqualityDeletes, 1, *seq);
                        e.equality_ids = ids.clone();
                        ManifestEntryWrite {
                            status: 1,
                            sequence_number: Some(*seq),
                            file: e,
                        }
                    })
                    .collect();
                let dbytes = write_manifest_avro(&dents).unwrap();
                let dpath = self.root.join(format!("metadata/snap{sid}-del.avro"));
                fs::write(&dpath, &dbytes).unwrap();
                manifests.push(ManifestFileEntry {
                    manifest_path: format!("file://{}", dpath.display()),
                    manifest_length: dbytes.len() as i64,
                    partition_spec_id: 0,
                    content: ManifestContent::Deletes,
                    sequence_number: 2,
                    min_sequence_number: 0,
                    added_snapshot_id: None,
                    added_files_count: Some(dents.len() as i32),
                    existing_files_count: Some(0),
                    deleted_files_count: Some(0),
                    partitions: Vec::new(),
                });
            }
            let list = write_manifest_list_avro(&manifests).unwrap();
            let lpath = self.root.join(format!("metadata/snap{sid}-list.avro"));
            fs::write(&lpath, &list).unwrap();
            lists.push((*sid, lpath));
        }
        let snaps: Vec<String> = snapshots
            .iter()
            .map(|(sid, ts, _, schema_id)| {
                let lpath = &lists.iter().find(|(s, _)| s == sid).unwrap().1;
                format!(
                    r#"{{"snapshot-id": {sid}, "timestamp-ms": {ts}, "manifest-list": "file://{}", "schema-id": {schema_id}}}"#,
                    lpath.display()
                )
            })
            .collect();
        let log: Vec<String> = snapshots
            .iter()
            .map(|(sid, ts, _, _)| format!(r#"{{"timestamp-ms": {ts}, "snapshot-id": {sid}}}"#))
            .collect();
        let metadata = format!(
            r#"{{
              "format-version": 2,
              "table-uuid": "m9-4a",
              "location": "file://{}",
              "current-schema-id": {current_schema_id},
              "schemas": {schemas_json},
              "default-spec-id": 0,
              "partition-specs": [{{"spec-id": 0, "fields": []}}],
              "current-snapshot-id": {current_snapshot},
              "snapshots": [{}],
              "snapshot-log": [{}]
            }}"#,
            self.root.display(),
            snaps.join(","),
            log.join(",")
        );
        fs::write(self.root.join("metadata/v1.metadata.json"), metadata).unwrap();
    }
}

impl Drop for Fx {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.tmp);
    }
}

async fn open<'a>(engine: &'a Engine, fx: &Fx, catalog: &str) -> crate::EmbeddedSession<'a> {
    let session = engine.open_embedded_session();
    session
        .execute_sql(&format!(
            "CREATE EXTERNAL CATALOG {catalog} PROPERTIES ('type'='iceberg_filesystem', 'warehouse'='{}')",
            fx.warehouse.display()
        ))
        .await
        .unwrap();
    session
}

/// 返回 (列名, 每行以 "|" 连接的文本，NULL 记为 "NULL")。
async fn rows(session: &crate::EmbeddedSession<'_>, sql: &str) -> (Vec<String>, Vec<String>) {
    let output = session
        .execute_sql(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows for {sql}");
    };
    let mut names = Vec::new();
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap_or_else(|e| panic!("{sql}: {e}"));
        names = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let opts = FormatOptions::default().with_null("NULL");
        let fmts: Vec<ArrayFormatter> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).unwrap())
            .collect();
        for r in 0..batch.num_rows() {
            let cells: Vec<String> = fmts.iter().map(|f| f.value(r).to_string()).collect();
            out.push(cells.join("|"));
        }
    }
    (names, out)
}

async fn err(session: &crate::EmbeddedSession<'_>, sql: &str) -> (ErrorKind, String) {
    match session.execute_sql(sql).await {
        Ok(output) => {
            if let QueryOutput::Rows { mut stream, .. } = output {
                while let Some(batch) = stream.next().await {
                    if let Err(e) = batch {
                        return (e.kind().clone(), e.to_string());
                    }
                }
            }
            panic!("expected error for {sql}");
        }
        Err(e) => (e.kind().clone(), e.to_string()),
    }
}

// ---------------------------------------------------------------------------
// 夹具
// ---------------------------------------------------------------------------

/// 基线文件：id(1,int) , nm(2,string)： (1,'a'),(2,'b'),(3,NULL)
fn write_base_int_nm(path: &Path, with_ids: bool) {
    let id = |i| if with_ids { Some(i) } else { None };
    write_parquet(
        path,
        vec![
            field("id", DataType::Int32, id(1)),
            field("nm", DataType::Utf8, id(2)),
        ],
        vec![i32s(&[1, 2, 3]), strs(&[Some("a"), Some("b"), None])],
    );
}

// ---------------------------------------------------------------------------
// 改名
// ---------------------------------------------------------------------------

#[tokio::test]
async fn m9_4a_rename_maps_by_field_id_with_and_without_where() {
    let engine = Engine::open();
    let fx = Fx::new("rename");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    let schemas = r#"[
      {"schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]},
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "name", "required": false, "type": "string"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4a").await;

    let (names, r) = rows(&s, "SELECT * FROM ice4a.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["id", "name"]);
    assert_eq!(r, vec!["1|a", "2|b", "3|NULL"]);

    let (names, r) = rows(&s, "SELECT name FROM ice4a.ns.t ORDER BY name").await;
    assert_eq!(names, vec!["name"]);
    assert_eq!(r, vec!["a", "b", "NULL"]);

    // 谓词作用在改名列上
    let (_, r) = rows(&s, "SELECT id FROM ice4a.ns.t WHERE name = 'b'").await;
    assert_eq!(r, vec!["2"]);
    let (_, r) = rows(&s, "SELECT id, name FROM ice4a.ns.t WHERE name IS NULL").await;
    assert_eq!(r, vec!["3|NULL"]);
    let (_, r) = rows(&s, "SELECT * FROM ice4a.ns.t WHERE id > 1 ORDER BY id").await;
    assert_eq!(r, vec!["2|b", "3|NULL"]);
    // 投影子集
    let (names, r) = rows(
        &s,
        "SELECT name, id FROM ice4a.ns.t WHERE name >= 'a' ORDER BY id",
    )
    .await;
    assert_eq!(names, vec!["name", "id"]);
    assert_eq!(r, vec!["a|1", "b|2"]);
}

// ---------------------------------------------------------------------------
// 新增列
// ---------------------------------------------------------------------------

#[tokio::test]
async fn m9_4a_added_column_reads_null_default_and_required_error() {
    let engine = Engine::open();

    // 可选新增列，无默认值 → NULL
    let fx = Fx::new("add");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    let schemas = r#"[
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "long"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4aadd").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4aadd.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["id", "nm", "extra"]);
    assert_eq!(r, vec!["1|a|NULL", "2|b|NULL", "3|NULL|NULL"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4aadd.ns.t WHERE extra IS NULL ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2", "3"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4aadd.ns.t WHERE extra = 1").await;
    assert!(r.is_empty());
    let (_, r) = rows(&s, "SELECT extra FROM ice4aadd.ns.t WHERE id = 2").await;
    assert_eq!(r, vec!["NULL"]);
    let (names, r) = rows(&s, "SELECT extra, id FROM ice4aadd.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["extra", "id"]);
    assert_eq!(r, vec!["NULL|1", "NULL|2", "NULL|3"]);

    // 新增列带 initial-default
    let fx = Fx::new("add-default");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    let schemas = r#"[
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "long", "initial-default": 7},
        {"id": 4, "name": "tag", "required": false, "type": "string", "initial-default": "dft"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4adef").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4adef.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|a|7|dft", "2|b|7|dft", "3|NULL|7|dft"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4adef.ns.t WHERE extra = 7 ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2", "3"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4adef.ns.t WHERE tag = 'dft' AND extra > 6 ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2", "3"]);

    // required 且无默认值 → 明确错误（非 Internal）
    let fx = Fx::new("add-required");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    let schemas = r#"[
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "must", "required": true, "type": "long"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4areq").await;
    for sql in [
        "SELECT * FROM ice4areq.ns.t",
        "SELECT id FROM ice4areq.ns.t WHERE id > 0",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_ne!(kind, ErrorKind::Internal, "{sql}: {msg}");
        assert!(msg.contains("must"), "{msg}");
        assert!(msg.contains("required"), "{msg}");
    }
}

// ---------------------------------------------------------------------------
// 列顺序
// ---------------------------------------------------------------------------

#[tokio::test]
async fn m9_4a_reorder_outputs_current_schema_order() {
    let engine = Engine::open();
    let fx = Fx::new("reorder");
    // 文件列序 nm, id
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("nm", DataType::Utf8, Some(2)),
            field("id", DataType::Int32, Some(1)),
        ],
        vec![strs(&[Some("a"), Some("b"), None]), i32s(&[1, 2, 3])],
    );
    let schemas = r#"[
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4aro").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4aro.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["id", "nm"]);
    assert_eq!(r, vec!["1|a", "2|b", "3|NULL"]);
    let (names, r) = rows(&s, "SELECT id, nm FROM ice4aro.ns.t WHERE nm = 'b'").await;
    assert_eq!(names, vec!["id", "nm"]);
    assert_eq!(r, vec!["2|b"]);
    let (_, r) = rows(&s, "SELECT nm FROM ice4aro.ns.t WHERE id >= 2 ORDER BY id").await;
    assert_eq!(r, vec!["b", "NULL"]);
}

// ---------------------------------------------------------------------------
// 类型提升
// ---------------------------------------------------------------------------

fn promo_schemas() -> &'static str {
    r#"[
      {"schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "f", "required": false, "type": "float"},
        {"id": 3, "name": "d", "required": false, "type": {"type": "decimal", "precision": 5, "scale": 2}}]},
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "f", "required": false, "type": "double"},
        {"id": 3, "name": "d", "required": false, "type": {"type": "decimal", "precision": 12, "scale": 2}}]}
    ]"#
}

fn write_promo_old(path: &Path) {
    let dec = Decimal128Array::from(vec![Some(12345i128), Some(-250i128), None])
        .with_precision_and_scale(5, 2)
        .unwrap();
    write_parquet(
        path,
        vec![
            field("id", DataType::Int32, Some(1)),
            field("f", DataType::Float32, Some(2)),
            field("d", DataType::Decimal128(5, 2), Some(3)),
        ],
        vec![
            i32s(&[1, 2, 3]),
            Arc::new(Float32Array::from(vec![Some(1.5f32), None, Some(-2.25)])),
            Arc::new(dec),
        ],
    );
}

#[tokio::test]
async fn m9_4a_type_promotion_int_float_decimal_with_and_without_where() {
    let engine = Engine::open();
    let fx = Fx::new("promo");
    write_promo_old(&fx.data("f0.parquet"));
    fx.finish(
        promo_schemas(),
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4ap").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4ap.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["id", "f", "d"]);
    assert_eq!(r, vec!["1|1.5|123.45", "2|NULL|-2.50", "3|-2.25|NULL"]);

    // 输出类型为当前 schema 类型
    let output = s.execute_sql("SELECT * FROM ice4ap.ns.t").await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("rows")
    };
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.schema().field(0).data_type(), &DataType::Int64);
    assert_eq!(batch.schema().field(1).data_type(), &DataType::Float64);
    assert_eq!(
        batch.schema().field(2).data_type(),
        &DataType::Decimal128(12, 2)
    );

    // 设计中复现 panic 的形态
    let (_, r) = rows(&s, "SELECT id FROM ice4ap.ns.t WHERE id > 1 ORDER BY id").await;
    assert_eq!(r, vec!["2", "3"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4ap.ns.t WHERE f < 0").await;
    assert_eq!(r, vec!["3"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4ap.ns.t WHERE d > 0").await;
    assert_eq!(r, vec!["1"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4ap.ns.t WHERE d IS NULL").await;
    assert_eq!(r, vec!["3"]);
    let (names, r) = rows(&s, "SELECT d, f FROM ice4ap.ns.t WHERE id = 1").await;
    assert_eq!(names, vec!["d", "f"]);
    assert_eq!(r, vec!["123.45|1.5"]);
}

#[tokio::test]
async fn m9_4a_disallowed_type_change_returns_unsupported() {
    let engine = Engine::open();
    let fx = Fx::new("badtype");
    // 文件为 long，当前 schema 为 int（不允许的收窄）
    write_parquet(
        &fx.data("f0.parquet"),
        vec![field("id", DataType::Int64, Some(1))],
        vec![i64s(&[1, 2])],
    );
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"}]}]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4abt").await;
    for sql in [
        "SELECT * FROM ice4abt.ns.t",
        "SELECT id FROM ice4abt.ns.t WHERE id > 1",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {msg}");
    }
}

// ---------------------------------------------------------------------------
// 组合：改名 + 新增 + 重排 + 提升；多文件处于不同演化阶段；删除列
// ---------------------------------------------------------------------------

#[tokio::test]
async fn m9_4a_combined_evolution_across_files_at_different_stages() {
    let engine = Engine::open();
    let fx = Fx::new("combo");
    // 旧文件：nm(2), id(1,int), gone(9)  —— 乱序、旧名、含后来删除的列
    write_parquet(
        &fx.data("old.parquet"),
        vec![
            field("nm", DataType::Utf8, Some(2)),
            field("id", DataType::Int32, Some(1)),
            field("gone", DataType::Utf8, Some(9)),
        ],
        vec![
            strs(&[Some("a"), Some("b")]),
            i32s(&[1, 2]),
            strs(&[Some("x"), Some("y")]),
        ],
    );
    // 新文件：id(1,long), name(2), extra(3), score(4)
    write_parquet(
        &fx.data("new.parquet"),
        vec![
            field("id", DataType::Int64, Some(1)),
            field("name", DataType::Utf8, Some(2)),
            field("extra", DataType::Utf8, Some(3)),
            field("score", DataType::Float64, Some(4)),
        ],
        vec![
            i64s(&[3]),
            strs(&[Some("c")]),
            strs(&[Some("e3")]),
            Arc::new(Float64Array::from(vec![Some(0.5f64)])),
        ],
    );
    let schemas = r#"[
      {"schema-id": 0, "fields": [
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 9, "name": "gone", "required": false, "type": "string"}]},
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "name", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "string"},
        {"id": 4, "name": "score", "required": false, "type": "double"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[(
            10,
            1000,
            vec![
                (fx.data("old.parquet"), 2, 0),
                (fx.data("new.parquet"), 1, 1),
            ],
            1,
        )],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4ac").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4ac.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["id", "name", "extra", "score"]);
    assert_eq!(r, vec!["1|a|NULL|NULL", "2|b|NULL|NULL", "3|c|e3|0.5"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4ac.ns.t WHERE name = 'b'").await;
    assert_eq!(r, vec!["2"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4ac.ns.t WHERE extra IS NULL ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4ac.ns.t WHERE extra = 'e3'").await;
    assert_eq!(r, vec!["3"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4ac.ns.t WHERE id > 1 ORDER BY id DESC",
    )
    .await;
    assert_eq!(r, vec!["3", "2"]);
    let (names, r) = rows(&s, "SELECT score, name FROM ice4ac.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["score", "name"]);
    assert_eq!(r, vec!["NULL|a", "NULL|b", "0.5|c"]);
    // 已删除列不可再查
    let (_, msg) = err(&s, "SELECT gone FROM ice4ac.ns.t").await;
    assert!(msg.contains("gone"), "{msg}");

    // INSERT INTO 内部表 SELECT
    s.execute_sql("CREATE DATABASE app").await.unwrap();
    s.execute_sql(
        "CREATE TABLE app.dst (id BIGINT, name VARCHAR(20), extra VARCHAR(20), score DOUBLE)",
    )
    .await
    .unwrap();
    s.execute_sql("INSERT INTO app.dst SELECT * FROM ice4ac.ns.t")
        .await
        .unwrap();
    let (_, r) = rows(&s, "SELECT * FROM app.dst ORDER BY id").await;
    assert_eq!(r, vec!["1|a|NULL|NULL", "2|b|NULL|NULL", "3|c|e3|0.5"]);
}

// ---------------------------------------------------------------------------
// 无 field id 的文件
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// equality delete：键列被改名
// ---------------------------------------------------------------------------

#[tokio::test]
async fn m9_4a_equality_delete_on_renamed_key_column() {
    let engine = Engine::open();
    for (case, with_ids) in [("eqren", true)] {
        let fx = Fx::new(case);
        write_base_int_nm(&fx.data("f0.parquet"), with_ids);
        let id = |i| if with_ids { Some(i) } else { None };
        // 删除文件使用旧列名 nm，删除 nm = 'b'
        write_parquet(
            &fx.data("eq.parquet"),
            vec![field("nm", DataType::Utf8, id(2))],
            vec![strs(&[Some("b")])],
        );
        let schemas = r#"[
          {"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "int"},
            {"id": 2, "name": "nm", "required": false, "type": "string"}]},
          {"schema-id": 1, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "int"},
            {"id": 2, "name": "name", "required": false, "type": "string"}]}
        ]"#;
        fx.finish(
            schemas,
            1,
            &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
            10,
            &[(fx.data("eq.parquet"), 1, vec![2])],
        );
        let cat = format!("ice{}", case.replace('-', ""));
        let s = open(&engine, &fx, &cat).await;
        let (_, r) = rows(&s, &format!("SELECT * FROM {cat}.ns.t ORDER BY id")).await;
        assert_eq!(r, vec!["1|a", "3|NULL"], "{case}");
        let (_, r) = rows(
            &s,
            &format!(
                "SELECT id FROM {cat}.ns.t WHERE name IS NOT NULL OR name IS NULL ORDER BY id"
            ),
        )
        .await;
        assert_eq!(r, vec!["1", "3"], "{case}");
        // 投影不含 equality 键列
        let (_, r) = rows(
            &s,
            &format!("SELECT id FROM {cat}.ns.t WHERE id >= 1 ORDER BY id"),
        )
        .await;
        assert_eq!(r, vec!["1", "3"], "{case}");
    }
}

// ---------------------------------------------------------------------------
// 时间旅行：历史快照的数据文件 schema 与当前不同，输出当前 schema
// ---------------------------------------------------------------------------

#[tokio::test]
async fn m9_4a_time_travel_outputs_current_schema_aligned_by_field_id() {
    let engine = Engine::open();
    let fx = Fx::new("tt");
    write_base_int_nm(&fx.data("old.parquet"), true);
    write_parquet(
        &fx.data("new.parquet"),
        vec![
            field("id", DataType::Int64, Some(1)),
            field("name", DataType::Utf8, Some(2)),
            field("extra", DataType::Utf8, Some(3)),
        ],
        vec![i64s(&[4]), strs(&[Some("d")]), strs(&[Some("e4")])],
    );
    let schemas = r#"[
      {"schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]},
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "name", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "string"}]}
    ]"#;
    fx.finish(
        schemas,
        1,
        &[
            (10, 1000, vec![(fx.data("old.parquet"), 3, 0)], 0),
            (
                20,
                2000,
                vec![
                    (fx.data("old.parquet"), 3, 0),
                    (fx.data("new.parquet"), 1, 1),
                ],
                1,
            ),
        ],
        20,
        &[],
    );
    let s = open(&engine, &fx, "ice4att").await;
    let expect_hist = vec!["1|a|NULL", "2|b|NULL", "3|NULL|NULL"];
    let (names, r) = rows(
        &s,
        "SELECT * FROM ice4att.ns.t VERSION AS OF 10 ORDER BY id",
    )
    .await;
    assert_eq!(names, vec!["id", "name", "extra"]);
    assert_eq!(r, expect_hist);
    let (names, r) = rows(
        &s,
        "SELECT * FROM ice4att.ns.t FOR SYSTEM_TIME AS OF 1500 ORDER BY id",
    )
    .await;
    assert_eq!(names, vec!["id", "name", "extra"]);
    assert_eq!(r, expect_hist);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4att.ns.t VERSION AS OF 10 WHERE name = 'b'",
    )
    .await;
    assert_eq!(r, vec!["2"]);
    let (_, r) = rows(&s, "SELECT * FROM ice4att.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|a|NULL", "2|b|NULL", "3|NULL|NULL", "4|d|e4"]);
}

// ===========================================================================
// 架构裁定后的补充回归（design per main 36f6af2 / d14e35f）
// ===========================================================================

/// 在 metadata.json 中写入表属性。
fn set_properties(fx: &Fx, props_json: &str) {
    let path = fx.root.join("metadata/v1.metadata.json");
    let text = fs::read_to_string(&path).unwrap();
    let text = text.replacen(
        "\"format-version\": 2,",
        &format!("\"format-version\": 2, \"properties\": {props_json},"),
        1,
    );
    fs::write(&path, text).unwrap();
}

/// 把 name mapping JSON 作为表属性写入（自动转义）。
fn set_name_mapping(fx: &Fx, mapping: &str) {
    let escaped = mapping.replace('\\', "\\\\").replace('"', "\\\"");
    set_properties(
        fx,
        &format!("{{\"schema.name-mapping.default\": \"{escaped}\"}}"),
    );
}

const SCHEMAS_REUSE: &str = r#"[
  {"schema-id": 0, "fields": [
    {"id": 1, "name": "a", "required": false, "type": "string"},
    {"id": 2, "name": "b", "required": false, "type": "string"}]},
  {"schema-id": 1, "fields": [
    {"id": 1, "name": "a", "required": false, "type": "string"},
    {"id": 2, "name": "c", "required": false, "type": "string"}]},
  {"schema-id": 2, "fields": [
    {"id": 1, "name": "b", "required": false, "type": "string"},
    {"id": 2, "name": "c", "required": false, "type": "string"}]}
]"#;

// 旧名被复用：id2 b→c，之后 id1 a→b。旧文件不带 id，列为 a, b。
fn write_reuse_old(path: &Path) {
    write_parquet(
        path,
        vec![
            field("a", DataType::Utf8, None),
            field("b", DataType::Utf8, None),
        ],
        vec![
            strs(&[Some("a1"), Some("a2")]),
            strs(&[Some("b1"), Some("b2")]),
        ],
    );
}

#[tokio::test]
async fn m9_4a_reused_old_name_data_file_with_and_without_name_mapping() {
    let engine = Engine::open();
    // 有 name mapping：旧文件的 b 解析为 id 2，输出在 c 列。
    // 注意：映射里 b 同时属于 id1 与 id2 会非法，因此映射按文件写入时的名称给出：
    // 旧文件写于 schema 0，名称 a→id1，b→id2。
    let fx = Fx::new("reuse-map");
    write_reuse_old(&fx.data("f0.parquet"));
    fx.finish(
        SCHEMAS_REUSE,
        2,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["b", "c"]}]"#,
    );
    let s = open(&engine, &fx, "ice4arm").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4arm.ns.t").await;
    assert_eq!(names, vec!["b", "c"]);
    assert_eq!(r, vec!["a1|b1", "a2|b2"]);
    let (_, r) = rows(&s, "SELECT b FROM ice4arm.ns.t WHERE c = 'b2'").await;
    assert_eq!(r, vec!["a2"]);
    let (_, r) = rows(&s, "SELECT c FROM ice4arm.ns.t WHERE b = 'a1'").await;
    assert_eq!(r, vec!["b1"]);

    // 无 name mapping → Unsupported，提示配置 name mapping。
    let fx = Fx::new("reuse-nomap");
    write_reuse_old(&fx.data("f0.parquet"));
    fx.finish(
        SCHEMAS_REUSE,
        2,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4arn").await;
    for sql in [
        "SELECT * FROM ice4arn.ns.t",
        "SELECT b FROM ice4arn.ns.t WHERE c = 'b2'",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {msg}");
        assert!(msg.contains("ice4arn.ns.t"), "{msg}");
        assert!(msg.contains("f0.parquet"), "{msg}");
        assert!(msg.contains("schema.name-mapping.default"), "{msg}");
    }
}

#[tokio::test]
async fn m9_4a_idless_data_file_without_name_mapping_is_unsupported() {
    let engine = Engine::open();
    // 从未改名的表，不带 id 的文件、无映射 → 仍然 Unsupported。
    let fx = Fx::new("noids-nomap");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, None),
            field("nm", DataType::Utf8, None),
        ],
        vec![i32s(&[1, 2]), strs(&[Some("a"), Some("b")])],
    );
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]}]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4ain").await;
    for sql in [
        "SELECT * FROM ice4ain.ns.t",
        "SELECT id FROM ice4ain.ns.t WHERE nm = 'a'",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {msg}");
        assert!(msg.contains("ice4ain.ns.t"), "{msg}");
        assert!(msg.contains("f0.parquet"), "{msg}");
        assert!(msg.contains("schema.name-mapping.default"), "{msg}");
    }

    // 同一文件配置 name mapping（含别名）→ 正确。
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["nm", "nm_alias"]}]"#,
    );
    let s = open(&engine, &fx, "ice4aim").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4aim.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|a", "2|b"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4aim.ns.t WHERE nm = 'b'").await;
    assert_eq!(r, vec!["2"]);
}

const SCHEMAS_ID_NM: &str = r#"[{"schema-id": 1, "fields": [
    {"id": 1, "name": "id", "required": false, "type": "int"},
    {"id": 2, "name": "nm", "required": false, "type": "string"}]}]"#;

fn write_idless_id_nm(path: &Path) {
    write_parquet(
        path,
        vec![
            field("id", DataType::Int32, None),
            field("nm", DataType::Utf8, None),
        ],
        vec![i32s(&[1, 2, 3]), strs(&[Some("a"), Some("b"), None])],
    );
}

#[tokio::test]
async fn m9_4a_name_mapping_nested_fields_missing_field_id_and_duplicates() {
    let engine = Engine::open();
    // 嵌套 fields 中的名称不参与解析：nm 只出现在嵌套 fields 中 → 该列丢弃，nm 视为缺失 → NULL。
    let fx = Fx::new("map-nested");
    write_idless_id_nm(&fx.data("f0.parquet"));
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["id"], "fields": [{"field-id": 2, "names": ["nm"]}]}]"#,
    );
    let s = open(&engine, &fx, "ice4amn").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4amn.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|NULL", "2|NULL", "3|NULL"]);

    // 嵌套 fields 格式非法 → InvalidArgument
    let fx = Fx::new("map-nested-bad");
    write_idless_id_nm(&fx.data("f0.parquet"));
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["id"], "fields": [{"field-id": 2}]}]"#,
    );
    let s = open(&engine, &fx, "ice4amnb").await;
    let (kind, msg) = err(&s, "SELECT * FROM ice4amnb.ns.t").await;
    assert_eq!(kind, ErrorKind::InvalidArgument, "{msg}");
    assert!(msg.contains("schema.name-mapping.default"), "{msg}");

    // 映射项省略 field-id：其名称对应的列丢弃。
    let fx = Fx::new("map-nofid");
    write_idless_id_nm(&fx.data("f0.parquet"));
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["id"]}, {"names": ["nm"]}]"#,
    );
    let s = open(&engine, &fx, "ice4amx").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4amx.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|NULL", "2|NULL", "3|NULL"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4amx.ns.t WHERE nm IS NULL ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2", "3"]);

    // 非法映射：JSON 结构不符 / 同一名称对应多个 id / 同一 id 多个映射项
    for (case, mapping) in [
        ("bad-json", "[{not json"),
        ("bad-struct", r#"{"field-id": 1}"#),
        (
            "dup-name",
            r#"[{"field-id": 1, "names": ["id", "nm"]}, {"field-id": 2, "names": ["nm"]}]"#,
        ),
        (
            "dup-id",
            r#"[{"field-id": 1, "names": ["id"]}, {"field-id": 1, "names": ["nm"]}]"#,
        ),
    ] {
        let fx = Fx::new(case);
        write_idless_id_nm(&fx.data("f0.parquet"));
        fx.finish(
            SCHEMAS_ID_NM,
            1,
            &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
            10,
            &[],
        );
        set_name_mapping(&fx, mapping);
        let cat = format!("ice4a{}", case.replace('-', ""));
        let s = open(&engine, &fx, &cat).await;
        for sql in [
            format!("SELECT * FROM {cat}.ns.t"),
            format!("SELECT id FROM {cat}.ns.t WHERE nm = 'a'"),
        ] {
            let (kind, msg) = err(&s, &sql).await;
            assert_eq!(kind, ErrorKind::InvalidArgument, "{case} {sql}: {msg}");
            assert!(msg.contains("schema.name-mapping.default"), "{msg}");
            assert!(msg.contains(&format!("{cat}.ns.t")), "{msg}");
        }
    }
}

#[tokio::test]
async fn m9_4a_full_id_file_ignores_invalid_name_mapping() {
    let engine = Engine::open();
    let fx = Fx::new("fullid-badmap");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(&fx, "[{not json");
    let s = open(&engine, &fx, "ice4afb").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4afb.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|a", "2|b", "3|NULL"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4afb.ns.t WHERE nm = 'b'").await;
    assert_eq!(r, vec!["2"]);
}

#[tokio::test]
async fn m9_4a_partial_field_ids_in_data_file_is_unsupported() {
    let engine = Engine::open();
    let fx = Fx::new("partial");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, Some(1)),
            field("nm", DataType::Utf8, None),
        ],
        vec![i32s(&[1, 2]), strs(&[Some("a"), Some("b")])],
    );
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["id"]}, {"field-id": 2, "names": ["nm"]}]"#,
    );
    let s = open(&engine, &fx, "ice4apf").await;
    for sql in [
        "SELECT * FROM ice4apf.ns.t",
        "SELECT id FROM ice4apf.ns.t WHERE nm = 'a'",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {msg}");
        assert!(msg.contains("ice4apf.ns.t"), "{msg}");
        assert!(msg.contains("f0.parquet"), "{msg}");
        assert!(msg.contains("nm"), "{msg}");
    }
}

#[tokio::test]
async fn m9_4a_required_missing_column_without_default_is_invalid_argument() {
    let engine = Engine::open();
    let fx = Fx::new("req-missing");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "must", "required": true, "type": "long"}]}]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4arq").await;
    let (kind, msg) = err(&s, "SELECT * FROM ice4arq.ns.t").await;
    assert_eq!(kind, ErrorKind::InvalidArgument, "{msg}");
    assert!(
        msg.contains("must") && msg.contains("ice4arq.ns.t"),
        "{msg}"
    );
}

// ===========================================================================
// 删除文件与 identity 分区
// ===========================================================================

/// (路径, 行数, 序号, 内容类型, equality ids, 分区值)
type DelSpec = (
    PathBuf,
    i64,
    i64,
    DataFileContent,
    Vec<i32>,
    Option<&'static str>,
);
/// (路径, 行数, 序号, 分区值)
type PartFile = (PathBuf, i64, i64, Option<&'static str>);

impl Fx {
    /// 单快照：数据文件按 (spec-id, 文件列表) 分组写 manifest；删除文件单独一个 manifest。
    fn finish_ext(
        &self,
        schemas_json: &str,
        specs_json: &str,
        data: &[(i32, Vec<PartFile>)],
        deletes: &[DelSpec],
    ) {
        let mk = |p: &Path,
                  n: i64,
                  seq: i64,
                  content: DataFileContent,
                  ids: &[i32],
                  part: Option<&str>| {
            let mut e = entry(p, content, n, seq);
            e.equality_ids = ids.to_vec();
            if let Some(v) = part {
                e.partition.insert("region".to_owned(), v.to_owned());
            }
            ManifestEntryWrite {
                status: 1,
                sequence_number: Some(seq),
                file: e,
            }
        };
        let mut manifests = Vec::new();
        for (i, (spec, files)) in data.iter().enumerate() {
            let entries: Vec<ManifestEntryWrite> = files
                .iter()
                .map(|(p, n, seq, part)| mk(p, *n, *seq, DataFileContent::Data, &[], *part))
                .collect();
            let bytes = write_manifest_avro_partitioned(&entries).unwrap();
            let mpath = self.root.join(format!("metadata/m{i}.avro"));
            fs::write(&mpath, &bytes).unwrap();
            manifests.push(ManifestFileEntry {
                manifest_path: format!("file://{}", mpath.display()),
                manifest_length: bytes.len() as i64,
                partition_spec_id: *spec,
                content: ManifestContent::Data,
                sequence_number: 1,
                min_sequence_number: 0,
                added_snapshot_id: None,
                added_files_count: Some(entries.len() as i32),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                partitions: Vec::new(),
            });
        }
        if !deletes.is_empty() {
            let dents: Vec<ManifestEntryWrite> = deletes
                .iter()
                .map(|(p, n, seq, content, ids, part)| mk(p, *n, *seq, *content, ids, *part))
                .collect();
            let dbytes = write_manifest_avro_partitioned(&dents).unwrap();
            let dpath = self.root.join("metadata/del.avro");
            fs::write(&dpath, &dbytes).unwrap();
            manifests.push(ManifestFileEntry {
                manifest_path: format!("file://{}", dpath.display()),
                manifest_length: dbytes.len() as i64,
                partition_spec_id: 0,
                content: ManifestContent::Deletes,
                sequence_number: 2,
                min_sequence_number: 0,
                added_snapshot_id: None,
                added_files_count: Some(dents.len() as i32),
                existing_files_count: Some(0),
                deleted_files_count: Some(0),
                partitions: Vec::new(),
            });
        }
        let list = write_manifest_list_avro(&manifests).unwrap();
        let lpath = self.root.join("metadata/list.avro");
        fs::write(&lpath, &list).unwrap();
        let metadata = format!(
            r#"{{
              "format-version": 2,
              "table-uuid": "m9-4a",
              "location": "file://{}",
              "current-schema-id": 1,
              "schemas": {schemas_json},
              "default-spec-id": 0,
              "partition-specs": {specs_json},
              "current-snapshot-id": 10,
              "snapshots": [{{"snapshot-id": 10, "timestamp-ms": 1000, "manifest-list": "file://{}", "schema-id": 1}}],
              "snapshot-log": [{{"timestamp-ms": 1000, "snapshot-id": 10}}]
            }}"#,
            self.root.display(),
            lpath.display()
        );
        fs::write(self.root.join("metadata/v1.metadata.json"), metadata).unwrap();
    }
}

fn write_pos_delete(path: &Path, data: &Path, positions: &[i64], ids: (Option<i32>, Option<i32>)) {
    let uri = format!("file://{}", data.display());
    write_parquet(
        path,
        vec![
            field("file_path", DataType::Utf8, ids.0),
            field("pos", DataType::Int64, ids.1),
        ],
        vec![
            strs(&vec![Some(uri.as_str()); positions.len()]),
            i64s(positions),
        ],
    );
}

#[tokio::test]
async fn m9_4a_position_deletes_after_schema_evolution() {
    let engine = Engine::open();
    // 旧文件 schema (id, nm)，当前 schema 改名 nm→name、新增 extra、调整顺序。
    let schemas = r#"[
      {"schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]},
      {"schema-id": 1, "fields": [
        {"id": 2, "name": "name", "required": false, "type": "string"},
        {"id": 3, "name": "extra", "required": false, "type": "string"},
        {"id": 1, "name": "id", "required": false, "type": "int"}]}
    ]"#;
    for (case, ids) in [
        ("posid", (Some(2147483546), Some(2147483545))),
        ("posnoid", (None, None)),
    ] {
        let fx = Fx::new(case);
        write_base_int_nm(&fx.data("f0.parquet"), true);
        write_pos_delete(&fx.data("pos.parquet"), &fx.data("f0.parquet"), &[1], ids);
        fx.finish_ext(
            schemas,
            r#"[{"spec-id": 0, "fields": []}]"#,
            &[(0, vec![(fx.data("f0.parquet"), 3, 1, None)])],
            &[(
                fx.data("pos.parquet"),
                1,
                2,
                DataFileContent::PositionDeletes,
                vec![],
                None,
            )],
        );
        let cat = format!("ice4a{case}");
        let s = open(&engine, &fx, &cat).await;
        let (names, r) = rows(&s, &format!("SELECT * FROM {cat}.ns.t ORDER BY id")).await;
        assert_eq!(names, vec!["name", "extra", "id"], "{case}");
        assert_eq!(r, vec!["a|NULL|1", "NULL|NULL|3"], "{case}");
        let (_, r) = rows(
            &s,
            &format!("SELECT id FROM {cat}.ns.t WHERE name IS NULL ORDER BY id"),
        )
        .await;
        assert_eq!(r, vec!["3"], "{case}");
        let (_, r) = rows(
            &s,
            &format!("SELECT name FROM {cat}.ns.t WHERE id >= 1 ORDER BY id"),
        )
        .await;
        assert_eq!(r, vec!["a", "NULL"], "{case}");
    }

    // position delete 文件部分列带 id → Unsupported
    let fx = Fx::new("pos-partial");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    write_pos_delete(
        &fx.data("pos.parquet"),
        &fx.data("f0.parquet"),
        &[1],
        (Some(2147483546), None),
    );
    fx.finish_ext(
        schemas,
        r#"[{"spec-id": 0, "fields": []}]"#,
        &[(0, vec![(fx.data("f0.parquet"), 3, 1, None)])],
        &[(
            fx.data("pos.parquet"),
            1,
            2,
            DataFileContent::PositionDeletes,
            vec![],
            None,
        )],
    );
    let s = open(&engine, &fx, "ice4app").await;
    let (kind, msg) = err(&s, "SELECT * FROM ice4app.ns.t").await;
    assert_eq!(kind, ErrorKind::Unsupported, "{msg}");
    assert!(msg.contains("pos.parquet") && msg.contains("pos"), "{msg}");
}

#[tokio::test]
async fn m9_4a_equality_delete_on_type_promoted_key() {
    let engine = Engine::open();
    let fx = Fx::new("eq-promo");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, Some(1)),
            field("nm", DataType::Utf8, Some(2)),
        ],
        vec![i32s(&[1, 2, 3]), strs(&[Some("a"), Some("b"), Some("c")])],
    );
    // 删除文件中键列仍为 int，删除 id = 2
    write_parquet(
        &fx.data("eq.parquet"),
        vec![field("id", DataType::Int32, Some(1))],
        vec![i32s(&[2])],
    );
    let schemas = r#"[
      {"schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]},
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "long"},
        {"id": 2, "name": "nm", "required": false, "type": "string"}]}
    ]"#;
    fx.finish_ext(
        schemas,
        r#"[{"spec-id": 0, "fields": []}]"#,
        &[(0, vec![(fx.data("f0.parquet"), 3, 1, None)])],
        &[(
            fx.data("eq.parquet"),
            1,
            2,
            DataFileContent::EqualityDeletes,
            vec![1],
            None,
        )],
    );
    let s = open(&engine, &fx, "ice4aep").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4aep.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|a", "3|c"]);
    let (_, r) = rows(&s, "SELECT nm FROM ice4aep.ns.t WHERE id > 0 ORDER BY id").await;
    assert_eq!(r, vec!["a", "c"]);
    let (_, r) = rows(
        &s,
        "SELECT nm FROM ice4aep.ns.t WHERE nm <> 'b' ORDER BY nm",
    )
    .await;
    assert_eq!(r, vec!["a", "c"]);
}

/// 旧名复用场景下的 equality delete：删除文件不带 id，键列名为 b。
/// 删除文件写于 schema 1 之后：b 此时是 id 1（当前名 b）。
fn reuse_delete_fixture(case: &str, del_ids: Option<i32>) -> Fx {
    let fx = Fx::new(case);
    // 数据文件带 id：id1（当前 b）= a1,a2；id2（当前 c）= b1,b2
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("a", DataType::Utf8, Some(1)),
            field("b", DataType::Utf8, Some(2)),
        ],
        vec![
            strs(&[Some("a1"), Some("a2")]),
            strs(&[Some("b1"), Some("b2")]),
        ],
    );
    write_parquet(
        &fx.data("eq.parquet"),
        vec![field("b", DataType::Utf8, del_ids)],
        vec![strs(&[Some("a2")])],
    );
    fx.finish_ext(
        SCHEMAS_REUSE_CURRENT1,
        r#"[{"spec-id": 0, "fields": []}]"#,
        &[(0, vec![(fx.data("f0.parquet"), 2, 1, None)])],
        &[(
            fx.data("eq.parquet"),
            1,
            2,
            DataFileContent::EqualityDeletes,
            vec![1],
            None,
        )],
    );
    fx
}

const SCHEMAS_REUSE_CURRENT1: &str = r#"[
  {"schema-id": 0, "fields": [
    {"id": 1, "name": "a", "required": false, "type": "string"},
    {"id": 2, "name": "b", "required": false, "type": "string"}]},
  {"schema-id": 1, "fields": [
    {"id": 1, "name": "b", "required": false, "type": "string"},
    {"id": 2, "name": "c", "required": false, "type": "string"}]}
]"#;

#[tokio::test]
async fn m9_4a_idless_equality_delete_with_and_without_name_mapping() {
    let engine = Engine::open();
    // 有映射：删除文件的 b → id 1，删除 b = 'a2'
    let fx = reuse_delete_fixture("eqreuse-map", None);
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["a", "b"]}, {"field-id": 2, "names": ["b_old", "c"]}]"#,
    );
    let s = open(&engine, &fx, "ice4aedm").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4aedm.ns.t").await;
    assert_eq!(names, vec!["b", "c"]);
    assert_eq!(r, vec!["a1|b1"]);
    let (_, r) = rows(&s, "SELECT c FROM ice4aedm.ns.t WHERE b <> 'zz'").await;
    assert_eq!(r, vec!["b1"]);

    // 无映射 → Unsupported
    let fx = reuse_delete_fixture("eqreuse-nomap", None);
    let s = open(&engine, &fx, "ice4aedn").await;
    let (kind, msg) = err(&s, "SELECT * FROM ice4aedn.ns.t").await;
    assert_eq!(kind, ErrorKind::Unsupported, "{msg}");
    assert!(msg.contains("eq.parquet"), "{msg}");
    assert!(msg.contains("schema.name-mapping.default"), "{msg}");

    // 删除文件带 id（b 为 id 1）→ 按 id 删除，无映射也正确
    let fx = reuse_delete_fixture("eqreuse-ids", Some(1));
    let s = open(&engine, &fx, "ice4aedi").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4aedi.ns.t").await;
    assert_eq!(r, vec!["a1|b1"]);
}

#[tokio::test]
async fn m9_4a_equality_delete_partial_ids_and_missing_key() {
    let engine = Engine::open();
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "tag", "required": false, "type": "string"}]}]"#;
    // 部分列带 id
    let fx = Fx::new("eq-partial");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    write_parquet(
        &fx.data("eq.parquet"),
        vec![
            field("nm", DataType::Utf8, Some(2)),
            field("tag", DataType::Utf8, None),
        ],
        vec![strs(&[Some("b")]), strs(&[Some("x")])],
    );
    fx.finish_ext(
        schemas,
        r#"[{"spec-id": 0, "fields": []}]"#,
        &[(0, vec![(fx.data("f0.parquet"), 3, 1, None)])],
        &[(
            fx.data("eq.parquet"),
            1,
            2,
            DataFileContent::EqualityDeletes,
            vec![2, 3],
            None,
        )],
    );
    let s = open(&engine, &fx, "ice4aeqp").await;
    let (kind, msg) = err(&s, "SELECT * FROM ice4aeqp.ns.t").await;
    assert_eq!(kind, ErrorKind::Unsupported, "{msg}");
    assert!(msg.contains("eq.parquet") && msg.contains("tag"), "{msg}");

    // equality 键列在删除文件中找不到 → Unsupported
    let fx = Fx::new("eq-missing");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    write_parquet(
        &fx.data("eq.parquet"),
        vec![field("other", DataType::Utf8, Some(7))],
        vec![strs(&[Some("b")])],
    );
    fx.finish_ext(
        schemas,
        r#"[{"spec-id": 0, "fields": []}]"#,
        &[(0, vec![(fx.data("f0.parquet"), 3, 1, None)])],
        &[(
            fx.data("eq.parquet"),
            1,
            2,
            DataFileContent::EqualityDeletes,
            vec![2],
            None,
        )],
    );
    let s = open(&engine, &fx, "ice4aeqm").await;
    let (kind, msg) = err(&s, "SELECT * FROM ice4aeqm.ns.t").await;
    assert_eq!(kind, ErrorKind::Unsupported, "{msg}");
    assert!(msg.contains("eq.parquet"), "{msg}");
}

const SPECS_EVOLVED: &str = r#"[
  {"spec-id": 0, "fields": [{"source-id": 3, "field-id": 1000, "name": "region", "transform": "identity"}]},
  {"spec-id": 1, "fields": []}
]"#;

#[tokio::test]
async fn m9_4a_identity_partition_fill_uses_files_own_spec() {
    let engine = Engine::open();
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "region", "required": false, "type": "string", "initial-default": "dft"}]}]"#;
    let fx = Fx::new("part-evo");
    // 两个文件都不含 region 列。f0 属于 spec 0（identity region=east），f1 属于 spec 1（无 identity）。
    write_base_int_nm(&fx.data("f0.parquet"), true);
    write_base_int_nm(&fx.data("f1.parquet"), true);
    fx.finish_ext(
        schemas,
        SPECS_EVOLVED,
        &[
            (0, vec![(fx.data("f0.parquet"), 3, 1, Some("east"))]),
            (1, vec![(fx.data("f1.parquet"), 3, 1, None)]),
        ],
        &[],
    );
    let s = open(&engine, &fx, "ice4ape").await;
    let (_, r) = rows(
        &s,
        "SELECT id, region FROM ice4ape.ns.t ORDER BY region, id",
    )
    .await;
    assert_eq!(
        r,
        vec!["1|dft", "2|dft", "3|dft", "1|east", "2|east", "3|east"]
    );
    let (_, r) = rows(
        &s,
        "SELECT id, nm FROM ice4ape.ns.t WHERE region = 'east' ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1|a", "2|b", "3|NULL"]);
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4ape.ns.t WHERE region = 'dft' ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2", "3"]);

    // 无 initial-default：spec 1 的文件填 NULL
    let schemas_nodefault = schemas.replace(r#", "initial-default": "dft""#, "");
    let fx = Fx::new("part-evo-null");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    write_base_int_nm(&fx.data("f1.parquet"), true);
    fx.finish_ext(
        &schemas_nodefault,
        SPECS_EVOLVED,
        &[
            (0, vec![(fx.data("f0.parquet"), 3, 1, Some("east"))]),
            (1, vec![(fx.data("f1.parquet"), 3, 1, None)]),
        ],
        &[],
    );
    let s = open(&engine, &fx, "ice4apen").await;
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4apen.ns.t WHERE region IS NULL ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2", "3"]);
    let (_, r) = rows(&s, "SELECT region FROM ice4apen.ns.t").await;
    assert_eq!(r.iter().filter(|v| *v == "east").count(), 3);
}

#[tokio::test]
async fn m9_4a_idless_file_identity_partition_overrides_file_column() {
    let engine = Engine::open();
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 3, "name": "region", "required": false, "type": "string"}]}]"#;
    let specs = r#"[{"spec-id": 0, "fields": [{"source-id": 3, "field-id": 1000, "name": "region", "transform": "identity"}]}]"#;
    let fx = Fx::new("part-override");
    // 不带 id 的文件同时含 region 列（值 file），分区元组 region=part → 取分区值
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, None),
            field("region", DataType::Utf8, None),
        ],
        vec![i32s(&[1, 2]), strs(&[Some("file"), Some("file")])],
    );
    fx.finish_ext(
        schemas,
        specs,
        &[(0, vec![(fx.data("f0.parquet"), 2, 1, Some("part"))])],
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["id"]}, {"field-id": 3, "names": ["region"]}]"#,
    );
    let s = open(&engine, &fx, "ice4apo").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4apo.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|part", "2|part"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4apo.ns.t WHERE region = 'file'").await;
    assert!(r.is_empty(), "{r:?}");
    let (_, r) = rows(
        &s,
        "SELECT id FROM ice4apo.ns.t WHERE region = 'part' ORDER BY id",
    )
    .await;
    assert_eq!(r, vec!["1", "2"]);

    // 带 id 的文件含 region 列时，使用文件列值
    let fx = Fx::new("part-ids");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, Some(1)),
            field("region", DataType::Utf8, Some(3)),
        ],
        vec![i32s(&[1, 2]), strs(&[Some("file"), Some("file")])],
    );
    fx.finish_ext(
        schemas,
        specs,
        &[(0, vec![(fx.data("f0.parquet"), 2, 1, Some("part"))])],
        &[],
    );
    let s = open(&engine, &fx, "ice4api").await;
    let (_, r) = rows(&s, "SELECT * FROM ice4api.ns.t ORDER BY id").await;
    assert_eq!(r, vec!["1|file", "2|file"]);
}

// ===========================================================================
// 评审 e4f887a 意见补充回归
// ===========================================================================

#[tokio::test]
async fn m9_4a_review_identity_partition_fills_added_column_nullable_and_required() {
    let engine = Engine::open();
    let specs = r#"[{"spec-id": 0, "fields": [{"source-id": 3, "field-id": 1000, "name": "region", "transform": "identity"}]}]"#;
    for (case, required, ptype, part, expect) in [
        ("rv-idn-null", false, "string", "pv", "pv"),
        ("rv-idn-req", true, "int", "7", "7"),
    ] {
        let fx = Fx::new(case);
        // 文件只含 id，带 field id；p 是后加的 identity 分区源列。
        write_parquet(
            &fx.data("f0.parquet"),
            vec![field("id", DataType::Int32, Some(1))],
            vec![i32s(&[1, 2])],
        );
        let schemas = format!(
            r#"[{{"schema-id": 1, "fields": [
            {{"id": 1, "name": "id", "required": false, "type": "int"}},
            {{"id": 3, "name": "p", "required": {required}, "type": "{ptype}"}}]}}]"#
        );
        fx.finish_ext(
            &schemas,
            specs,
            &[(0, vec![(fx.data("f0.parquet"), 2, 1, Some(part))])],
            &[],
        );
        let cat = case.replace('-', "");
        let s = open(&engine, &fx, &cat).await;
        let (names, r) = rows(&s, &format!("SELECT * FROM {cat}.ns.t ORDER BY id")).await;
        assert_eq!(names, vec!["id", "p"], "{case}");
        assert_eq!(
            r,
            vec![format!("1|{expect}"), format!("2|{expect}")],
            "{case}"
        );
        let (_, r) = rows(
            &s,
            &format!("SELECT id FROM {cat}.ns.t WHERE p = '{expect}' ORDER BY id"),
        )
        .await;
        assert_eq!(r, vec!["1", "2"], "{case}");
        let (_, r) = rows(&s, &format!("SELECT id FROM {cat}.ns.t WHERE p IS NULL")).await;
        assert!(r.is_empty(), "{case}: {r:?}");
    }
}

#[tokio::test]
async fn m9_4a_review_decimal_initial_default_exceeding_scale_is_invalid_argument() {
    let engine = Engine::open();
    for (case, default, ok) in [("rv-dec-bad", "1.234", false), ("rv-dec-ok", "1.230", true)] {
        let fx = Fx::new(case);
        write_base_int_nm(&fx.data("f0.parquet"), true);
        let schemas = format!(
            r#"[{{"schema-id": 1, "fields": [
            {{"id": 1, "name": "id", "required": false, "type": "int"}},
            {{"id": 2, "name": "nm", "required": false, "type": "string"}},
            {{"id": 3, "name": "d", "required": false, "type": {{"type": "decimal", "precision": 6, "scale": 2}}, "initial-default": "{default}"}}]}}]"#
        );
        fx.finish(
            &schemas,
            1,
            &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
            10,
            &[],
        );
        let cat = case.replace('-', "");
        let s = open(&engine, &fx, &cat).await;
        if ok {
            let (_, r) = rows(&s, &format!("SELECT d FROM {cat}.ns.t ORDER BY id")).await;
            let want = "1.23";
            assert_eq!(r, vec![want, want, want], "{case}");
        } else {
            let (kind, msg) = err(&s, &format!("SELECT * FROM {cat}.ns.t")).await;
            assert_eq!(kind, ErrorKind::InvalidArgument, "{case}: {msg}");
            assert!(
                msg.contains("initial-default") && msg.contains("'d'"),
                "{msg}"
            );
            assert!(msg.contains("scale"), "{msg}");
        }
    }
}

#[tokio::test]
async fn m9_4a_review_zero_row_file_missing_required_column_errors() {
    let engine = Engine::open();
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "nm", "required": false, "type": "string"},
        {"id": 3, "name": "must", "required": true, "type": "long"}]}]"#;
    for (case, ids) in [
        ("rv-empty-req", &[1i32, 2, 3][..]),
        ("rv-full-req", &[1, 2, 3][..]),
    ] {
        let fx = Fx::new(case);
        let n: i64 = if case == "rv-empty-req" { 0 } else { 3 };
        write_parquet(
            &fx.data("f0.parquet"),
            vec![
                field("id", DataType::Int32, Some(ids[0])),
                field("nm", DataType::Utf8, Some(ids[1])),
            ],
            vec![
                i32s(&(1..=n as i32).collect::<Vec<_>>()),
                strs(&vec![Some("a"); n as usize]),
            ],
        );
        fx.finish(
            schemas,
            1,
            &[(10, 1000, vec![(fx.data("f0.parquet"), n, 0)], 0)],
            10,
            &[],
        );
        let cat = case.replace('-', "");
        let s = open(&engine, &fx, &cat).await;
        let (kind, msg) = err(&s, &format!("SELECT * FROM {cat}.ns.t")).await;
        assert_eq!(kind, ErrorKind::InvalidArgument, "{case}: {msg}");
        assert!(
            msg.contains("must") && msg.contains("f0.parquet"),
            "{case}: {msg}"
        );
    }
    // 0 行文件不缺列时正常返回空结果
    let fx = Fx::new("rv-empty-ok");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, Some(1)),
            field("nm", DataType::Utf8, Some(2)),
            field("must", DataType::Int64, Some(3)),
        ],
        vec![i32s(&[]), strs(&[]), i64s(&[])],
    );
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 0, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "rvemptyok").await;
    let (_, r) = rows(&s, "SELECT * FROM rvemptyok.ns.t").await;
    assert!(r.is_empty());
}

#[tokio::test]
async fn m9_4a_review_unparsable_field_id_is_invalid_argument() {
    let engine = Engine::open();
    let bad = |name: &str, dt: DataType| {
        let mut meta = HashMap::new();
        meta.insert(FIELD_ID.to_owned(), "abc".to_owned());
        Field::new(name, dt, true).with_metadata(meta)
    };
    // 数据文件：id 带 id 1，nm 的 field id 为 "abc"
    let fx = Fx::new("rv-badfid");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("id", DataType::Int32, Some(1)),
            bad("nm", DataType::Utf8),
        ],
        vec![i32s(&[1, 2, 3]), strs(&[Some("a"), Some("b"), None])],
    );
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "rvbadfid").await;
    for sql in [
        "SELECT * FROM rvbadfid.ns.t",
        "SELECT id FROM rvbadfid.ns.t WHERE nm = 'a'",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_eq!(kind, ErrorKind::InvalidArgument, "{sql}: {msg}");
        assert!(msg.contains("rvbadfid.ns.t"), "{msg}");
        assert!(msg.contains("f0.parquet"), "{msg}");
        assert!(msg.contains("'nm'") && msg.contains("abc"), "{msg}");
    }

    // 所有列的 field id 都无法解析 → 同样报错，而不是当作不带 id
    let fx = Fx::new("rv-badfid-all");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![bad("id", DataType::Int32), bad("nm", DataType::Utf8)],
        vec![i32s(&[1]), strs(&[Some("a")])],
    );
    fx.finish(
        SCHEMAS_ID_NM,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 1, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "rvbadfidall").await;
    let (kind, msg) = err(&s, "SELECT * FROM rvbadfidall.ns.t").await;
    assert_eq!(kind, ErrorKind::InvalidArgument, "{msg}");

    // equality delete 文件列 field id 无法解析
    let fx = Fx::new("rv-badfid-eq");
    write_base_int_nm(&fx.data("f0.parquet"), true);
    write_parquet(
        &fx.data("eq.parquet"),
        vec![bad("nm", DataType::Utf8)],
        vec![strs(&[Some("b")])],
    );
    fx.finish_ext(
        SCHEMAS_ID_NM,
        r#"[{"spec-id": 0, "fields": []}]"#,
        &[(0, vec![(fx.data("f0.parquet"), 3, 1, None)])],
        &[(
            fx.data("eq.parquet"),
            1,
            2,
            DataFileContent::EqualityDeletes,
            vec![2],
            None,
        )],
    );
    let s = open(&engine, &fx, "rvbadfideq").await;
    let (kind, msg) = err(&s, "SELECT * FROM rvbadfideq.ns.t").await;
    assert_eq!(kind, ErrorKind::InvalidArgument, "{msg}");
    assert!(msg.contains("eq.parquet") && msg.contains("'nm'"), "{msg}");
}

#[tokio::test]
async fn m9_4a_review_reused_old_name_example_from_verdict() {
    let engine = Engine::open();
    // 评审示例：schema 0 为 a(1,int)、b(2,string)；当前为 b(1,int)、c(2,string)；
    // 旧文件不带 id，列为 a, b，值为 (1,'x'),(2,'y')。
    let schemas = r#"[
      {"schema-id": 0, "fields": [
        {"id": 1, "name": "a", "required": false, "type": "int"},
        {"id": 2, "name": "b", "required": false, "type": "string"}]},
      {"schema-id": 1, "fields": [
        {"id": 1, "name": "b", "required": false, "type": "int"},
        {"id": 2, "name": "c", "required": false, "type": "string"}]}
    ]"#;
    for (case, mapping) in [("rv-reuse-map", true), ("rv-reuse-nomap", false)] {
        let fx = Fx::new(case);
        write_parquet(
            &fx.data("f0.parquet"),
            vec![
                field("a", DataType::Int32, None),
                field("b", DataType::Utf8, None),
            ],
            vec![i32s(&[1, 2]), strs(&[Some("x"), Some("y")])],
        );
        fx.finish(
            schemas,
            1,
            &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
            10,
            &[],
        );
        if mapping {
            // 旧文件写入时的名称：a → id 1，b → id 2（id 1 后来的名称 b 不能与之重复）。
            set_name_mapping(
                &fx,
                r#"[{"field-id": 1, "names": ["a"]}, {"field-id": 2, "names": ["b", "c"]}]"#,
            );
        }
        let cat = case.replace('-', "");
        let s = open(&engine, &fx, &cat).await;
        if mapping {
            let (names, r) = rows(&s, &format!("SELECT * FROM {cat}.ns.t ORDER BY b")).await;
            assert_eq!(names, vec!["b", "c"]);
            assert_eq!(r, vec!["1|x", "2|y"]);
            let (_, r) = rows(&s, &format!("SELECT b FROM {cat}.ns.t WHERE c = 'y'")).await;
            assert_eq!(r, vec!["2"]);
        } else {
            for sql in [
                format!("SELECT * FROM {cat}.ns.t"),
                format!("SELECT b FROM {cat}.ns.t WHERE c = 'y'"),
            ] {
                let (kind, msg) = err(&s, &sql).await;
                assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {msg}");
                assert!(msg.contains("schema.name-mapping.default"), "{msg}");
                assert!(msg.contains("f0.parquet"), "{msg}");
            }
        }
    }
    // 评审给出的映射把 b 同时列在 id 1 与 id 2 下：同一名称出现在多个映射项 → InvalidArgument
    let fx = Fx::new("rv-reuse-dup");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("a", DataType::Int32, None),
            field("b", DataType::Utf8, None),
        ],
        vec![i32s(&[1, 2]), strs(&[Some("x"), Some("y")])],
    );
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 2, 0)], 0)],
        10,
        &[],
    );
    set_name_mapping(
        &fx,
        r#"[{"field-id": 1, "names": ["a", "b"]}, {"field-id": 2, "names": ["b", "c"]}]"#,
    );
    let s = open(&engine, &fx, "rvreusedup").await;
    let (kind, msg) = err(&s, "SELECT * FROM rvreusedup.ns.t").await;
    assert_eq!(kind, ErrorKind::InvalidArgument, "{msg}");
    assert!(msg.contains("schema.name-mapping.default"), "{msg}");
}
