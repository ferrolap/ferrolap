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
    ManifestFileEntry, write_manifest_avro, write_manifest_list_avro,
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

#[tokio::test]
async fn m9_4a_files_without_field_ids_match_by_name_or_unsupported() {
    let engine = Engine::open();
    // 无 field id，列名全部匹配（含多出的列）→ 正常
    let fx = Fx::new("noids-ok");
    write_parquet(
        &fx.data("f0.parquet"),
        vec![
            field("nm", DataType::Utf8, None),
            field("id", DataType::Int32, None),
        ],
        vec![strs(&[Some("a"), Some("b")]), i32s(&[1, 2])],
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
    let s = open(&engine, &fx, "ice4an").await;
    let (names, r) = rows(&s, "SELECT * FROM ice4an.ns.t ORDER BY id").await;
    assert_eq!(names, vec!["id", "nm"]);
    assert_eq!(r, vec!["1|a", "2|b"]);
    let (_, r) = rows(&s, "SELECT id FROM ice4an.ns.t WHERE nm = 'a'").await;
    assert_eq!(r, vec!["1"]);

    // 无 field id，且 nm 已改名为 name → Unsupported，含文件路径与列名
    let fx = Fx::new("noids-rename");
    write_base_int_nm(&fx.data("f0.parquet"), false);
    let schemas = r#"[{"schema-id": 1, "fields": [
        {"id": 1, "name": "id", "required": false, "type": "int"},
        {"id": 2, "name": "name", "required": false, "type": "string"}]}]"#;
    fx.finish(
        schemas,
        1,
        &[(10, 1000, vec![(fx.data("f0.parquet"), 3, 0)], 0)],
        10,
        &[],
    );
    let s = open(&engine, &fx, "ice4anr").await;
    for sql in [
        "SELECT * FROM ice4anr.ns.t",
        "SELECT id FROM ice4anr.ns.t WHERE id > 1",
    ] {
        let (kind, msg) = err(&s, sql).await;
        assert_eq!(kind, ErrorKind::Unsupported, "{sql}: {msg}");
        assert!(msg.contains("name"), "{msg}");
        assert!(msg.contains("f0.parquet"), "{msg}");
        assert!(msg.contains("ice4anr") || msg.contains("ns/t"), "{msg}");
    }
}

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
