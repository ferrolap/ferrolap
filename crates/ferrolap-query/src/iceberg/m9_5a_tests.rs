//! M9-5A：分区裁剪在 schema 演化与分区规范缺失时的保守正确性。
//!
//! 覆盖 docs/design/m9-iceberg-slice-5.md §2.4 的各项验收标准与 §7 裁定 1-3。

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use parquet::arrow::ArrowWriter;

use super::fake_s3::FakeS3;
use super::provider::IcebergTableProvider;
use super::stats::{encode_bound_i64, encode_bound_string, prune_files};
use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, PartitionFieldSummary, PruneMetrics, parse_metadata_json,
};

// ---------------------------------------------------------------------------
// Unit-level helpers
// ---------------------------------------------------------------------------

fn metadata(
    schema_fields: &str,
    default_spec_id: i32,
    specs_json: &str,
) -> super::meta::IcebergTableMetadata {
    let json = format!(
        r#"{{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [{schema_fields}]}}],
          "default-spec-id": {default_spec_id},
          "partition-specs": [{specs_json}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "x", "schema-id": 0}}]
        }}"#
    );
    parse_metadata_json(json.as_bytes()).unwrap()
}

fn summary(lo: Vec<u8>, hi: Vec<u8>) -> PartitionFieldSummary {
    PartitionFieldSummary {
        contains_null: false,
        contains_nan: Some(false),
        lower_bound: Some(lo),
        upper_bound: Some(hi),
    }
}

fn str_summary(lo: &str, hi: &str) -> PartitionFieldSummary {
    summary(encode_bound_string(lo), encode_bound_string(hi))
}

fn i32_summary(lo: i32, hi: i32) -> PartitionFieldSummary {
    summary(lo.to_le_bytes().to_vec(), hi.to_le_bytes().to_vec())
}

fn manifest(
    path: &str,
    spec_id: i32,
    content: ManifestContent,
    partitions: Vec<PartitionFieldSummary>,
) -> ManifestFileEntry {
    ManifestFileEntry {
        manifest_path: path.to_owned(),
        manifest_length: 1,
        partition_spec_id: spec_id,
        content,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: None,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions,
    }
}

fn data_file(
    path: &str,
    partition: &[(&str, &str)],
    id_bounds: Option<(i64, i64)>,
) -> DataFileEntry {
    let mut lower_bounds = BTreeMap::new();
    let mut upper_bounds = BTreeMap::new();
    if let Some((lo, hi)) = id_bounds {
        lower_bounds.insert(1, encode_bound_i64(lo));
        upper_bounds.insert(1, encode_bound_i64(hi));
    }
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: path.to_owned(),
        file_format: IcebergFileFormat::Parquet,
        record_count: 2,
        file_size_in_bytes: 1,
        sequence_number: 1,
        equality_ids: Vec::new(),
        partition: partition
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        lower_bounds,
        upper_bounds,
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
    }
}

fn run(
    metadata: &super::meta::IcebergTableMetadata,
    manifests: &[ManifestFileEntry],
    files: &[(&str, Vec<DataFileEntry>)],
    filters: &[Expr],
) -> (Vec<String>, PruneMetrics) {
    let map: BTreeMap<String, Vec<DataFileEntry>> = files
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    let pruned = prune_files(metadata, manifests, &map, filters).unwrap();
    let mut paths: Vec<String> = pruned
        .data_files
        .iter()
        .map(|f| f.file_path.clone())
        .collect();
    paths.sort();
    (paths, pruned.metrics)
}

/// §1.2 第 1 条探针：当前 schema 为 id 1 = b、id 2 = c；分区规范为 id 2 的
/// identity 分区，分区字段名 b（建分区时 id 2 名为 b）。
const REUSE_SCHEMA: &str = r#"
  {"id": 1, "name": "id", "required": true, "type": "long"},
  {"id": 2, "name": "b", "required": false, "type": "string"},
  {"id": 3, "name": "c", "required": false, "type": "string"}
"#;
const REUSE_SPEC: &str = r#"{"spec-id": 0, "fields": [
  {"source-id": 3, "field-id": 1000, "name": "b", "transform": "identity"}
]}"#;

fn reuse_fixture(
    with_summary: bool,
) -> (
    Vec<ManifestFileEntry>,
    Vec<(&'static str, Vec<DataFileEntry>)>,
) {
    let m_east = manifest(
        "m-east",
        0,
        ManifestContent::Data,
        if with_summary {
            vec![str_summary("east", "east")]
        } else {
            vec![]
        },
    );
    let m_west = manifest(
        "m-west",
        0,
        ManifestContent::Data,
        if with_summary {
            vec![str_summary("west", "west")]
        } else {
            vec![]
        },
    );
    (
        vec![m_east, m_west],
        vec![
            (
                "m-east",
                vec![data_file("east.parquet", &[("b", "east")], None)],
            ),
            (
                "m-west",
                vec![data_file("west.parquet", &[("b", "west")], None)],
            ),
        ],
    )
}

#[test]
fn m9_5a_name_reuse_file_level_partition_pruning_keeps_both_files() {
    let meta = metadata(REUSE_SCHEMA, 0, REUSE_SPEC);
    let (m, f) = reuse_fixture(false);
    let (kept, metrics) = run(&meta, &m, &f, &[col("b").eq(lit("zzz"))]);
    assert_eq!(kept, vec!["east.parquet", "west.parquet"]);
    assert_eq!(metrics.files_total, 2);
    assert_eq!(metrics.files_pruned, 0);

    // 过滤列 c 是 id 3，仍按 id 3 的分区字段正常裁剪。
    let (kept, metrics) = run(&meta, &m, &f, &[col("c").eq(lit("east"))]);
    assert_eq!(kept, vec!["east.parquet"]);
    assert_eq!(metrics.files_pruned, 1);
}

#[test]
fn m9_5a_name_reuse_manifest_summary_pruning_keeps_manifests() {
    let meta = metadata(REUSE_SCHEMA, 0, REUSE_SPEC);
    let (m, f) = reuse_fixture(true);
    let (kept, metrics) = run(&meta, &m, &f, &[col("b").eq(lit("zzz"))]);
    assert_eq!(kept, vec!["east.parquet", "west.parquet"]);
    assert_eq!(metrics.manifests_total, 2);
    assert_eq!(metrics.manifests_pruned, 0);

    let (kept, metrics) = run(&meta, &m, &f, &[col("c").eq(lit("zzz"))]);
    assert!(kept.is_empty());
    assert_eq!(metrics.manifests_pruned, 2);
}

#[test]
fn m9_5a_legacy_fixture_partition_name_equals_source_name_still_prunes() {
    // 旧夹具：分区字段名等于源列名，源列未改名。
    let meta = metadata(
        r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"}"#,
        0,
        r#"{"spec-id": 0, "fields": [
             {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]}"#,
    );
    let m = vec![
        manifest(
            "m-east",
            0,
            ManifestContent::Data,
            vec![str_summary("east", "east")],
        ),
        manifest(
            "m-west",
            0,
            ManifestContent::Data,
            vec![str_summary("west", "west")],
        ),
    ];
    let f = vec![
        (
            "m-east",
            vec![data_file("east.parquet", &[("region", "east")], None)],
        ),
        (
            "m-west",
            vec![data_file("west.parquet", &[("region", "west")], None)],
        ),
    ];
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
    assert_eq!(kept, vec!["east.parquet"]);
    assert_eq!(metrics.manifests_pruned, 1);
}

const MULTI_SCHEMA: &str = r#"
  {"id": 1, "name": "id", "required": true, "type": "long"},
  {"id": 2, "name": "region", "required": true, "type": "string"}
"#;

fn multi_fixture() -> (
    Vec<ManifestFileEntry>,
    Vec<(&'static str, Vec<DataFileEntry>)>,
) {
    // 摘要与分区值按规范顺序：[void 字段, identity 字段]。
    let m = vec![
        manifest(
            "m-east",
            0,
            ManifestContent::Data,
            vec![str_summary("", ""), str_summary("east", "east")],
        ),
        manifest(
            "m-west",
            0,
            ManifestContent::Data,
            vec![str_summary("", ""), str_summary("west", "west")],
        ),
    ];
    let f = vec![
        (
            "m-east",
            vec![data_file("east.parquet", &[("region", "east")], None)],
        ),
        (
            "m-west",
            vec![data_file("west.parquet", &[("region", "west")], None)],
        ),
    ];
    (m, f)
}

#[test]
fn m9_5a_void_then_identity_on_same_source_prunes_by_identity() {
    let meta = metadata(
        MULTI_SCHEMA,
        0,
        r#"{"spec-id": 0, "fields": [
             {"source-id": 2, "field-id": 1000, "name": "region_old", "transform": "void"},
             {"source-id": 2, "field-id": 1001, "name": "region", "transform": "identity"}]}"#,
    );
    let (m, f) = multi_fixture();
    // manifest 级摘要裁剪。
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("north"))]);
    assert!(kept.is_empty(), "{kept:?}");
    assert_eq!(metrics.manifests_pruned, 2);

    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
    assert_eq!(kept, vec!["east.parquet"]);
    assert_eq!(metrics.manifests_pruned, 1);

    // 文件级分区值裁剪（无摘要）。
    let m_nosum = vec![
        manifest("m-east", 0, ManifestContent::Data, vec![]),
        manifest("m-west", 0, ManifestContent::Data, vec![]),
    ];
    let (kept, metrics) = run(&meta, &m_nosum, &f, &[col("region").eq(lit("west"))]);
    assert_eq!(kept, vec!["west.parquet"]);
    assert_eq!(metrics.manifests_pruned, 0);
    assert_eq!(metrics.files_pruned, 1);
}

#[test]
fn m9_5a_all_void_partition_fields_do_not_prune() {
    let meta = metadata(
        MULTI_SCHEMA,
        0,
        r#"{"spec-id": 0, "fields": [
             {"source-id": 2, "field-id": 1000, "name": "region_old", "transform": "void"},
             {"source-id": 2, "field-id": 1001, "name": "region", "transform": "void"}]}"#,
    );
    let (m, f) = multi_fixture();
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("north"))]);
    assert_eq!(kept, vec!["east.parquet", "west.parquet"]);
    assert_eq!(metrics.manifests_pruned, 0);
    assert_eq!(metrics.files_pruned, 0);
}

#[test]
fn m9_5a_bucket_and_truncate_on_same_source_uses_first_field() {
    // 同一列同时有 bucket 与 truncate 分区：取规范顺序中的第一个（bucket）。
    let meta = metadata(
        MULTI_SCHEMA,
        0,
        r#"{"spec-id": 0, "fields": [
             {"source-id": 2, "field-id": 1000, "name": "region_bucket", "transform": "bucket[4]"},
             {"source-id": 2, "field-id": 1001, "name": "region_trunc", "transform": "truncate[2]"}]}"#,
    );
    // truncate 字段的值若与过滤矛盾，但 bucket 字段不矛盾时，不应按第二个字段裁剪。
    // 构造：bucket 值等于 "east" 的 bucket，truncate 值为不可能匹配的 "zz"。
    let m = vec![manifest("m", 0, ManifestContent::Data, vec![])];
    let mut kept_count = 0;
    for b in 0..4 {
        let f = vec![(
            "m",
            vec![data_file(
                "f.parquet",
                &[("region_bucket", &b.to_string()), ("region_trunc", "zz")],
                None,
            )],
        )];
        let (kept, _) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
        kept_count += kept.len();
    }
    // 恰好一个 bucket 与 "east" 匹配而保留；其余被 bucket 裁掉。若按 truncate
    // 字段判断，"zz" 与 "ea" 矛盾，四个文件都会被裁掉。
    assert_eq!(kept_count, 1);
}

#[test]
fn m9_5a_dropped_source_column_never_prunes_by_its_partition_field() {
    // 源列 id 3 已从当前 schema 删除，分区字段名 b 仍在规范中，且 b 被另一列复用。
    let meta = metadata(
        r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "b", "required": false, "type": "string"}"#,
        0,
        r#"{"spec-id": 0, "fields": [
             {"source-id": 3, "field-id": 1000, "name": "b", "transform": "identity"}]}"#,
    );
    let (m, f) = reuse_fixture(true);
    for filter in [
        col("b").eq(lit("zzz")),
        col("b").eq(lit("east")),
        col("b").not_eq(lit("east")),
        col("b").is_null(),
        col("b").is_not_null(),
        col("b").in_list(vec![lit("north")], false),
    ] {
        let (kept, metrics) = run(&meta, &m, &f, std::slice::from_ref(&filter));
        assert_eq!(kept, vec!["east.parquet", "west.parquet"], "{filter}");
        assert_eq!(metrics.manifests_pruned, 0, "{filter}");
        assert_eq!(metrics.files_pruned, 0, "{filter}");
    }
}

/// §1.2 第 2 条探针：metadata 只含 spec 1（默认规范也是 1），manifest 记录
/// partition_spec_id = 0，摘要为 ["5", "5"]。
const MISSING_SCHEMA: &str = r#"
  {"id": 1, "name": "id", "required": true, "type": "long"},
  {"id": 2, "name": "region", "required": true, "type": "string"}
"#;
const SPEC1_ONLY: &str = r#"{"spec-id": 1, "fields": [
  {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}
]}"#;

#[test]
fn m9_5a_missing_partition_spec_keeps_manifest_and_files() {
    let meta = metadata(MISSING_SCHEMA, 1, SPEC1_ONLY);
    assert!(!meta.partition_specs.contains_key(&0));
    let m = vec![manifest(
        "m",
        0,
        ManifestContent::Data,
        vec![str_summary("5", "5")],
    )];
    let f = vec![("m", vec![data_file("f.parquet", &[("region", "5")], None)])];
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
    assert_eq!(kept, vec!["f.parquet"]);
    assert_eq!(metrics.manifests_pruned, 0);
    assert_eq!(metrics.files_pruned, 0);

    // 对照：partition_spec_id = 1（spec 存在）且无摘要时，region = '5' 的分区值
    // 会被 region = 'east' 按文件级分区值裁掉；缺失 spec 时该裁剪不发生。
    let m1 = vec![manifest("m", 1, ManifestContent::Data, vec![])];
    let (kept, metrics) = run(&meta, &m1, &f, &[col("region").eq(lit("east"))]);
    assert!(kept.is_empty());
    assert_eq!(metrics.files_pruned, 1);
    // spec 1 下 region = '5' 的过滤保留该文件。
    let (kept, _) = run(&meta, &m1, &f, &[col("region").eq(lit("5"))]);
    assert_eq!(kept, vec!["f.parquet"]);
}

#[test]
fn m9_5a_missing_partition_spec_still_allows_file_stats_pruning() {
    let meta = metadata(MISSING_SCHEMA, 1, SPEC1_ONLY);
    let m = vec![manifest("m", 7, ManifestContent::Data, vec![])];
    let f = vec![(
        "m",
        vec![
            data_file("a.parquet", &[("region", "east")], Some((1, 2))),
            data_file("b.parquet", &[("region", "east")], Some((10, 11))),
        ],
    )];
    let (kept, metrics) = run(&meta, &m, &f, &[col("id").lt(lit(5i64))]);
    assert_eq!(kept, vec!["a.parquet"]);
    assert_eq!(metrics.files_pruned, 1);
}

#[test]
fn m9_5a_unrecorded_spec_id_parsed_as_zero_uses_spec_zero_when_present() {
    // 解析层把缺失的 partition_spec_id 当作 0；spec 0 存在时按 spec 0 裁剪。
    let meta = metadata(
        MISSING_SCHEMA,
        0,
        r#"{"spec-id": 0, "fields": [
             {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]},
           {"spec-id": 1, "fields": []}"#,
    );
    let m = vec![
        manifest(
            "m-east",
            0,
            ManifestContent::Data,
            vec![str_summary("east", "east")],
        ),
        manifest(
            "m-west",
            0,
            ManifestContent::Data,
            vec![str_summary("west", "west")],
        ),
    ];
    let f = vec![
        (
            "m-east",
            vec![data_file("east.parquet", &[("region", "east")], None)],
        ),
        (
            "m-west",
            vec![data_file("west.parquet", &[("region", "west")], None)],
        ),
    ];
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
    assert_eq!(kept, vec!["east.parquet"]);
    assert_eq!(metrics.manifests_pruned, 1);
}

#[test]
fn m9_5a_unrecorded_spec_id_parsed_as_zero_missing_spec_zero_keeps_all() {
    // 默认规范为 1，spec 0 不存在：解析为 0 的 manifest 按缺失处理。
    let meta = metadata(MISSING_SCHEMA, 1, SPEC1_ONLY);
    let m = vec![manifest(
        "m",
        0,
        ManifestContent::Data,
        vec![str_summary("west", "west")],
    )];
    let f = vec![(
        "m",
        vec![data_file("west.parquet", &[("region", "west")], None)],
    )];
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
    assert_eq!(kept, vec!["west.parquet"]);
    assert_eq!(metrics.manifests_pruned, 0);
    assert_eq!(metrics.files_pruned, 0);
}

/// 分区规范演化：spec 0 按 region；spec 1 先按 day(d) 再按 region。
const EVOLVED_SCHEMA: &str = r#"
  {"id": 1, "name": "id", "required": true, "type": "long"},
  {"id": 2, "name": "region", "required": true, "type": "string"},
  {"id": 3, "name": "d", "required": false, "type": "date"}
"#;
const EVOLVED_SPECS: &str = r#"
  {"spec-id": 0, "fields": [
     {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]},
  {"spec-id": 1, "fields": [
     {"source-id": 3, "field-id": 1001, "name": "d_day", "transform": "day"},
     {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]}
"#;

fn evolved_fixture() -> (
    Vec<ManifestFileEntry>,
    Vec<(&'static str, Vec<DataFileEntry>)>,
) {
    // spec 0 文件：region east，日期 2021-06-01（day 18779）。
    // spec 1 文件：day 100，region west。
    let m0 = manifest(
        "m0",
        0,
        ManifestContent::Data,
        vec![str_summary("east", "east")],
    );
    let m1 = manifest(
        "m1",
        1,
        ManifestContent::Data,
        vec![i32_summary(100, 100), str_summary("west", "west")],
    );
    (
        vec![m0, m1],
        vec![
            (
                "m0",
                vec![data_file("s0.parquet", &[("region", "east")], None)],
            ),
            (
                "m1",
                vec![data_file(
                    "s1.parquet",
                    &[("d_day", "100"), ("region", "west")],
                    None,
                )],
            ),
        ],
    )
}

#[test]
fn m9_5a_spec_evolution_summaries_follow_each_manifest_spec() {
    let meta = metadata(EVOLVED_SCHEMA, 1, EVOLVED_SPECS);
    let (m, f) = evolved_fixture();
    let (kept, metrics) = run(&meta, &m, &f, &[col("region").eq(lit("west"))]);
    assert_eq!(kept, vec!["s1.parquet"]);
    assert_eq!(metrics.manifests_pruned, 1);
    let (kept, _) = run(&meta, &m, &f, &[col("region").eq(lit("east"))]);
    assert_eq!(kept, vec!["s0.parquet"]);
    // d = 1970-04-11 即 day 100：spec 1 的第 0 个摘要是 day。
    let (kept, metrics) = run(&meta, &m, &f, &[col("d").eq(lit(date_lit(100)))]);
    assert_eq!(kept, vec!["s0.parquet", "s1.parquet"], "{metrics:?}");
    let (kept, metrics) = run(&meta, &m, &f, &[col("d").eq(lit(date_lit(101)))]);
    assert_eq!(kept, vec!["s0.parquet"], "{metrics:?}");
}

fn date_lit(days: i32) -> datafusion::common::ScalarValue {
    datafusion::common::ScalarValue::Date32(Some(days))
}

#[test]
fn m9_5a_delete_manifest_with_missing_or_present_spec_is_not_partition_pruned() {
    let meta = metadata(MISSING_SCHEMA, 1, SPEC1_ONLY);
    for del_spec in [0, 1, 9] {
        let data = manifest("m-data", 1, ManifestContent::Data, vec![]);
        let del = manifest(
            "m-del",
            del_spec,
            ManifestContent::Deletes,
            vec![str_summary("west", "west")],
        );
        let mut d = data_file("del.parquet", &[("region", "west")], None);
        d.content = DataFileContent::PositionDeletes;
        let files: BTreeMap<String, Vec<DataFileEntry>> = BTreeMap::from([
            (
                "m-data".to_owned(),
                vec![data_file("east.parquet", &[("region", "east")], None)],
            ),
            ("m-del".to_owned(), vec![d]),
        ]);
        let pruned = prune_files(
            &meta,
            &[data, del],
            &files,
            &[col("region").eq(lit("east"))],
        )
        .unwrap();
        assert_eq!(pruned.data_files.len(), 1, "spec {del_spec}");
        assert_eq!(pruned.delete_files.len(), 1, "spec {del_spec}");
    }
}

// ---------------------------------------------------------------------------
// End-to-end helpers (local filesystem + FakeS3)
// ---------------------------------------------------------------------------

/// One manifest: (partition spec id, manifest content, summaries, files).
struct E2eManifest {
    spec_id: i32,
    content: ManifestContent,
    summaries: Vec<PartitionFieldSummary>,
    sequence_number: i64,
    files: Vec<E2eFile>,
}

struct E2eFile {
    name: String,
    bytes: Vec<u8>,
    entry: DataFileEntry,
}

struct E2eTable {
    metadata_json: String,
    manifests: Vec<E2eManifest>,
}

/// Receives table objects under `<table>/<relative>`.
trait Sink {
    fn put(&self, relative: &str, bytes: Vec<u8>);
    /// URI prefix of the table root, e.g. `file:///.../ns/t`.
    fn uri_root(&self) -> String;
}

struct LocalSink {
    root: std::path::PathBuf,
}

impl Sink for LocalSink {
    fn put(&self, relative: &str, bytes: Vec<u8>) {
        let path = self.root.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    fn uri_root(&self) -> String {
        format!("file://{}", self.root.display())
    }
}

struct S3Sink<'a> {
    fake: &'a FakeS3,
    bucket: String,
    prefix: String,
}

impl Sink for S3Sink<'_> {
    fn put(&self, relative: &str, bytes: Vec<u8>) {
        self.fake
            .put_object(&format!("{}/{relative}", self.prefix), bytes);
    }
    fn uri_root(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.prefix)
    }
}

fn write_table(sink: &dyn Sink, table: &E2eTable) {
    let root = sink.uri_root();
    let mut list = Vec::new();
    for (i, m) in table.manifests.iter().enumerate() {
        let entries: Vec<ManifestEntryWrite> = m
            .files
            .iter()
            .map(|f| {
                sink.put(&format!("data/{}", f.name), f.bytes.clone());
                let mut entry = f.entry.clone();
                entry.file_path = format!("{root}/data/{}", f.name);
                ManifestEntryWrite {
                    status: 1,
                    sequence_number: Some(m.sequence_number),
                    file: entry,
                }
            })
            .collect();
        let bytes = super::write_manifest_avro_partitioned(&entries).unwrap();
        let rel = format!("metadata/m{i}.avro");
        sink.put(&rel, bytes.clone());
        list.push(ManifestFileEntry {
            manifest_path: format!("{root}/{rel}"),
            manifest_length: bytes.len() as i64,
            partition_spec_id: m.spec_id,
            content: m.content,
            sequence_number: m.sequence_number,
            min_sequence_number: m.sequence_number,
            added_snapshot_id: None,
            added_files_count: Some(m.files.len() as i32),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: m.summaries.clone(),
        });
    }
    sink.put(
        "metadata/list.avro",
        super::write_manifest_list_avro(&list).unwrap(),
    );
    let meta = table
        .metadata_json
        .replace("{LOCATION}", &root)
        .replace("{LIST}", &format!("{root}/metadata/list.avro"));
    sink.put("metadata/v1.metadata.json", meta.into_bytes());
}

/// 测试夹具：构造带 `PARQUET:field_id` 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
fn fid(name: &str, dt: datafusion::arrow::datatypes::DataType, nullable: bool, id: i32) -> Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    Field::new(name, dt, nullable).with_metadata(meta)
}

/// 端到端夹具各表 schema 中的列名到 field id：id = 1，b / region = 2，c / d = 3。
fn e2e_field_id(name: &str) -> i32 {
    match name {
        "id" => 1,
        "b" | "region" => 2,
        "c" | "d" => 3,
        other => panic!("unknown e2e column {other}"),
    }
}

fn parquet_cols(cols: Vec<(&str, Arc<dyn Array>)>) -> Vec<u8> {
    let fields: Vec<Field> = cols
        .iter()
        .map(|(n, a)| fid(n, a.data_type().clone(), true, e2e_field_id(n)))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        cols.into_iter().map(|(_, a)| a).collect(),
    )
    .unwrap();
    let mut buffer = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    buffer
}

fn e2e_entry(partition: &[(&str, &str)], len: usize) -> DataFileEntry {
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: String::new(),
        file_format: IcebergFileFormat::Parquet,
        record_count: len as i64,
        file_size_in_bytes: 1,
        sequence_number: 1,
        equality_ids: Vec::new(),
        partition: partition
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
    }
}

fn ints(v: &[i64]) -> Arc<dyn Array> {
    Arc::new(Int64Array::from(v.to_vec()))
}

fn strs(v: &[&str]) -> Arc<dyn Array> {
    Arc::new(StringArray::from(v.to_vec()))
}

async fn local_catalog(warehouse: &std::path::Path) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    properties.insert(
        "warehouse".to_owned(),
        warehouse.to_string_lossy().into_owned(),
    );
    catalog
        .create_external_catalog("ice", ExternalCatalogKind::IcebergFilesystem, properties)
        .await
        .unwrap();
    catalog
}

async fn s3_catalog(warehouse: &str, endpoint: &str, bucket: &str) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    properties.insert("warehouse".to_owned(), warehouse.to_owned());
    properties.insert("storage.backend".to_owned(), "s3".to_owned());
    properties.insert("storage.endpoint".to_owned(), endpoint.to_owned());
    properties.insert("storage.bucket".to_owned(), bucket.to_owned());
    properties.insert("storage.access_key".to_owned(), "AKIDTEST".to_owned());
    properties.insert(
        "storage.secret_key".to_owned(),
        "test-secret-key-not-real".to_owned(),
    );
    catalog
        .create_external_catalog("ice", ExternalCatalogKind::IcebergFilesystem, properties)
        .await
        .unwrap();
    catalog
}

/// Runs `SELECT id FROM t [WHERE ...] ORDER BY id` on a freshly loaded provider and
/// returns the ids plus the prune metrics of that scan.
async fn query_ids(catalog: &dyn CatalogStore, filter: Option<&str>) -> (Vec<i64>, PruneMetrics) {
    let provider = super::load_external_table(catalog, "ice", "ns", "t")
        .await
        .unwrap();
    let sql = match filter {
        Some(f) => format!("SELECT id FROM t WHERE {f} ORDER BY id"),
        None => "SELECT id FROM t ORDER BY id".to_owned(),
    };
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let mut ids = Vec::new();
    for batch in &batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    ids.sort_unstable();
    let metrics = provider
        .downcast_ref::<IcebergTableProvider>()
        .expect("IcebergTableProvider")
        .last_prune_metrics();
    (ids, metrics)
}

/// Baseline: ids of the unfiltered scan whose row satisfies `predicate`.
async fn baseline_ids(catalog: &dyn CatalogStore, predicate: &str) -> Vec<i64> {
    let provider = super::load_external_table(catalog, "ice", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    // 全量扫描结果在内存中注册后再按行过滤，作为独立基线。
    let batches = ctx
        .sql("SELECT * FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let schema = batches[0].schema();
    ctx.register_batch("full_scan", {
        datafusion::arrow::compute::concat_batches(&schema, &batches).unwrap()
    })
    .unwrap();
    let batches = ctx
        .sql(&format!(
            "SELECT id FROM full_scan WHERE {predicate} ORDER BY id"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in &batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    ids
}

async fn check_against_baseline(catalog: &dyn CatalogStore, filters: &[&str]) -> Vec<PruneMetrics> {
    let mut out = Vec::new();
    for f in filters {
        let (got, metrics) = query_ids(catalog, Some(f)).await;
        let want = baseline_ids(catalog, f).await;
        assert_eq!(got, want, "filter {f}");
        out.push(metrics);
    }
    out
}

fn tmp_root(label: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("m9-5a-{label}-{}", std::process::id()))
}

/// 名称复用：id 2 = b、id 3 = c；分区为 id 3 的 identity，分区字段名 b。
/// 两个文件的 b 列都为 'zzz'，id 3 的分区值分别为 east / west。
/// 分区值写入 manifest 的 region 字段（测试写入器只支持固定字段名），因此
/// 文件级分区值按字段名 b 查找不到；manifest 级摘要按下标解释，能覆盖缺陷。
fn reuse_table() -> E2eTable {
    let file = |name: &str, ids: &[i64], part: &str| {
        let bytes = parquet_cols(vec![
            ("id", ints(ids)),
            ("b", strs(&vec!["zzz"; ids.len()])),
            ("c", strs(&vec![part; ids.len()])),
        ]);
        E2eFile {
            name: name.to_owned(),
            entry: e2e_entry(&[("region", part)], ids.len()),
            bytes,
        }
    };
    E2eTable {
        metadata_json: r#"{
          "format-version": 2,
          "location": "{LOCATION}",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "b", "required": false, "type": "string"},
            {"id": 3, "name": "c", "required": false, "type": "string"}
          ]}],
          "default-spec-id": 0,
          "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 3, "field-id": 1000, "name": "b", "transform": "identity"}
          ]}],
          "current-snapshot-id": 10,
          "snapshots": [{"snapshot-id": 10, "manifest-list": "{LIST}", "schema-id": 0}]
        }"#
        .to_owned(),
        manifests: vec![
            E2eManifest {
                spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                summaries: vec![str_summary("east", "east")],
                files: vec![file("east.parquet", &[1, 2], "east")],
            },
            E2eManifest {
                spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                summaries: vec![str_summary("west", "west")],
                files: vec![file("west.parquet", &[10, 11], "west")],
            },
        ],
    }
}

const REUSE_FILTERS: &[&str] = &["b = 'zzz'", "b = 'east'", "c = 'east'", "c = 'zzz'"];

/// 缺失分区规范：metadata 只有 spec 1（默认规范 1），manifest 记录 spec id 0。
fn missing_spec_table(spec_id: i32) -> E2eTable {
    let file = |name: &str, ids: &[i64]| E2eFile {
        name: name.to_owned(),
        entry: e2e_entry(&[("region", "5")], ids.len()),
        bytes: parquet_cols(vec![
            ("id", ints(ids)),
            ("region", strs(&vec!["east"; ids.len()])),
        ]),
    };
    E2eTable {
        metadata_json: r#"{
          "format-version": 2,
          "location": "{LOCATION}",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"}
          ]}],
          "default-spec-id": 1,
          "partition-specs": [{"spec-id": 1, "fields": [
            {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}
          ]}],
          "current-snapshot-id": 10,
          "snapshots": [{"snapshot-id": 10, "manifest-list": "{LIST}", "schema-id": 0}]
        }"#
        .to_owned(),
        manifests: vec![E2eManifest {
            spec_id,
            content: ManifestContent::Data,
            sequence_number: 1,
            summaries: vec![str_summary("5", "5")],
            files: vec![file("a.parquet", &[1, 2]), file("b.parquet", &[10, 11])],
        }],
    }
}

/// spec 0 存在、manifest 记录 spec 0：region 分区正常裁剪。
fn spec_zero_table() -> E2eTable {
    let file = |name: &str, ids: &[i64], region: &str| E2eFile {
        name: name.to_owned(),
        entry: e2e_entry(&[("region", region)], ids.len()),
        bytes: parquet_cols(vec![
            ("id", ints(ids)),
            ("region", strs(&vec![region; ids.len()])),
        ]),
    };
    E2eTable {
        metadata_json: r#"{
          "format-version": 2,
          "location": "{LOCATION}",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"}
          ]}],
          "default-spec-id": 0,
          "partition-specs": [{"spec-id": 0, "fields": [
            {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}
          ]}],
          "current-snapshot-id": 10,
          "snapshots": [{"snapshot-id": 10, "manifest-list": "{LIST}", "schema-id": 0}]
        }"#
        .to_owned(),
        manifests: vec![
            E2eManifest {
                spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                summaries: vec![str_summary("east", "east")],
                files: vec![file("east.parquet", &[1, 2], "east")],
            },
            E2eManifest {
                spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                summaries: vec![str_summary("west", "west")],
                files: vec![file("west.parquet", &[10, 11], "west")],
            },
        ],
    }
}

/// 分区规范演化：spec 0 按 region（east，日期 2021-06-01）；spec 1 先 day(d)
/// 再 region（day 100 = 1970-04-11，region west）。
fn evolved_table() -> E2eTable {
    use datafusion::arrow::array::Date32Array;
    let date_col =
        |days: i32, n: usize| -> Arc<dyn Array> { Arc::new(Date32Array::from(vec![days; n])) };
    let f0 = E2eFile {
        name: "s0.parquet".to_owned(),
        entry: e2e_entry(&[("region", "east")], 2),
        bytes: parquet_cols(vec![
            ("id", ints(&[1, 2])),
            ("region", strs(&["east", "east"])),
            ("d", date_col(18_779, 2)),
        ]),
    };
    let f1 = E2eFile {
        name: "s1.parquet".to_owned(),
        entry: e2e_entry(&[("day", "100"), ("region", "west")], 2),
        bytes: parquet_cols(vec![
            ("id", ints(&[10, 11])),
            ("region", strs(&["west", "west"])),
            ("d", date_col(100, 2)),
        ]),
    };
    E2eTable {
        metadata_json: r#"{
          "format-version": 2,
          "location": "{LOCATION}",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"},
            {"id": 3, "name": "d", "required": false, "type": "date"}
          ]}],
          "default-spec-id": 1,
          "partition-specs": [
            {"spec-id": 0, "fields": [
              {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]},
            {"spec-id": 1, "fields": [
              {"source-id": 3, "field-id": 1001, "name": "d_day", "transform": "day"},
              {"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]}
          ],
          "current-snapshot-id": 10,
          "snapshots": [{"snapshot-id": 10, "manifest-list": "{LIST}", "schema-id": 0}]
        }"#
        .to_owned(),
        manifests: vec![
            E2eManifest {
                spec_id: 0,
                content: ManifestContent::Data,
                sequence_number: 1,
                summaries: vec![str_summary("east", "east")],
                files: vec![f0],
            },
            E2eManifest {
                spec_id: 1,
                content: ManifestContent::Data,
                sequence_number: 1,
                summaries: vec![i32_summary(100, 100), str_summary("west", "west")],
                files: vec![f1],
            },
        ],
    }
}

const EVOLVED_FILTERS: &[&str] = &[
    "region = 'east'",
    "region = 'west'",
    "region = 'north'",
    "d = DATE '1970-04-11'",
    "d = DATE '1970-04-12'",
    "d = DATE '2021-06-01'",
    "d >= DATE '2021-01-01'",
];

/// 含 delete manifest 的快照：spec 0 按 region 分区。east 数据文件 id 1、2；
/// west 数据文件 id 10、11。equality delete 文件删除 id = 1，其 manifest 摘要
/// 为 west（与 region = 'east' 矛盾）。delete manifest 不得被分区裁剪，
/// 因此 region = 'east' 的结果应为 [2]。delete manifest 的 spec id 由参数给出，
/// 用于覆盖 spec 存在与缺失两种情况。
fn delete_manifest_table(delete_spec_id: i32) -> E2eTable {
    let file = |name: &str, ids: &[i64], region: &str| E2eFile {
        name: name.to_owned(),
        entry: e2e_entry(&[("region", region)], ids.len()),
        bytes: parquet_cols(vec![
            ("id", ints(ids)),
            ("region", strs(&vec![region; ids.len()])),
        ]),
    };
    let mut t = spec_zero_table();
    t.manifests = vec![
        E2eManifest {
            spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 1,
            summaries: vec![str_summary("east", "east")],
            files: vec![file("east.parquet", &[1, 2], "east")],
        },
        E2eManifest {
            spec_id: 0,
            content: ManifestContent::Data,
            sequence_number: 1,
            summaries: vec![str_summary("west", "west")],
            files: vec![file("west.parquet", &[10, 11], "west")],
        },
        E2eManifest {
            spec_id: delete_spec_id,
            content: ManifestContent::Deletes,
            sequence_number: 2,
            summaries: vec![str_summary("west", "west")],
            files: vec![E2eFile {
                name: "del.parquet".to_owned(),
                entry: {
                    let mut e = e2e_entry(&[], 1);
                    e.content = DataFileContent::EqualityDeletes;
                    e.equality_ids = vec![1];
                    e.sequence_number = 2;
                    e
                },
                bytes: parquet_cols(vec![("id", ints(&[1]))]),
            }],
        },
    ];
    t
}

struct Scenario {
    label: &'static str,
    table: E2eTable,
    filters: &'static [&'static str],
}

fn scenarios() -> Vec<Scenario> {
    vec![
        Scenario {
            label: "reuse",
            table: reuse_table(),
            filters: REUSE_FILTERS,
        },
        Scenario {
            label: "missing-spec",
            table: missing_spec_table(0),
            filters: &["region = 'east'", "region = '5'", "id = 1"],
        },
        Scenario {
            label: "spec-zero",
            table: spec_zero_table(),
            filters: &["region = 'east'", "region = 'west'", "region = 'north'"],
        },
        Scenario {
            label: "evolved",
            table: evolved_table(),
            filters: EVOLVED_FILTERS,
        },
    ]
}

fn assert_scenario_metrics(label: &str, filters: &[&str], metrics: &[PruneMetrics]) {
    let m = |f: &str| metrics[filters.iter().position(|x| *x == f).unwrap()];
    match label {
        "reuse" => {
            assert_eq!(m("b = 'zzz'").manifests_pruned, 0);
            assert_eq!(m("b = 'zzz'").files_pruned, 0);
            assert_eq!(m("b = 'east'").manifests_pruned, 0);
            // 分区源列 c 仍正常裁剪。
            assert_eq!(m("c = 'east'").manifests_pruned, 1);
            assert_eq!(m("c = 'zzz'").manifests_pruned, 2);
        }
        "missing-spec" => {
            assert_eq!(m("region = 'east'").manifests_pruned, 0);
            assert_eq!(m("region = 'east'").files_pruned, 0);
        }
        "spec-zero" => {
            assert_eq!(m("region = 'east'").manifests_pruned, 1);
            assert_eq!(m("region = 'north'").manifests_pruned, 2);
        }
        "evolved" => {
            assert_eq!(m("region = 'east'").manifests_pruned, 1);
            assert_eq!(m("region = 'west'").manifests_pruned, 1);
            assert_eq!(m("d = DATE '1970-04-12'").manifests_pruned, 1);
        }
        other => panic!("unknown scenario {other}"),
    }
}

#[tokio::test]
async fn m9_5a_local_filesystem_scenarios_match_full_scan_baseline() {
    for s in scenarios() {
        let tmp = tmp_root(&format!("local-{}", s.label));
        let _ = std::fs::remove_dir_all(&tmp);
        write_table(
            &LocalSink {
                root: tmp.join("ns").join("t"),
            },
            &s.table,
        );
        let catalog = local_catalog(&tmp).await;
        let (all, _) = query_ids(catalog.as_ref(), None).await;
        assert!(!all.is_empty(), "{}", s.label);
        let metrics = check_against_baseline(catalog.as_ref(), s.filters).await;
        assert_scenario_metrics(s.label, s.filters, &metrics);
        if s.label == "reuse" {
            let (got, _) = query_ids(catalog.as_ref(), Some("b = 'zzz'")).await;
            assert_eq!(got, vec![1, 2, 10, 11]);
        }
        if s.label == "missing-spec" {
            let (got, _) = query_ids(catalog.as_ref(), Some("region = 'east'")).await;
            assert_eq!(got, vec![1, 2, 10, 11]);
        }
        let _ = std::fs::remove_dir_all(&tmp);
    }
}

#[tokio::test]
async fn m9_5a_fakes3_scenarios_match_full_scan_baseline_and_local() {
    let bucket = "ferrolap-test";
    for s in scenarios() {
        let fake = FakeS3::start(bucket).await;
        let prefix = format!("m95a/{}/ns/t", s.label);
        write_table(
            &S3Sink {
                fake: &fake,
                bucket: bucket.to_owned(),
                prefix: prefix.clone(),
            },
            &s.table,
        );
        let warehouse = format!("s3://{bucket}/m95a/{}", s.label);
        let catalog = s3_catalog(&warehouse, &fake.endpoint(), bucket).await;
        let metrics = check_against_baseline(catalog.as_ref(), s.filters).await;
        assert_scenario_metrics(s.label, s.filters, &metrics);

        // 与本地路径逐项对比结果。
        let tmp = tmp_root(&format!("cmp-{}", s.label));
        let _ = std::fs::remove_dir_all(&tmp);
        write_table(
            &LocalSink {
                root: tmp.join("ns").join("t"),
            },
            &s.table,
        );
        let local = local_catalog(&tmp).await;
        for f in s.filters {
            let (s3_ids, s3_m) = query_ids(catalog.as_ref(), Some(f)).await;
            let (local_ids, local_m) = query_ids(local.as_ref(), Some(f)).await;
            assert_eq!(s3_ids, local_ids, "{} {f}", s.label);
            assert_eq!(
                s3_m.manifests_pruned, local_m.manifests_pruned,
                "{} {f}",
                s.label
            );
            assert_eq!(s3_m.files_pruned, local_m.files_pruned, "{} {f}", s.label);
        }
        let _ = std::fs::remove_dir_all(&tmp);
    }
}

async fn check_delete_manifest_kept(catalog: &dyn CatalogStore) {
    let (got, m) = query_ids(catalog, Some("region = 'east'")).await;
    assert_eq!(got, vec![2], "equality delete must still apply");
    assert_eq!(m.manifests_total, 3);
    let (got, _) = query_ids(catalog, Some("region = 'west'")).await;
    assert_eq!(got, vec![10, 11]);
    let (got, _) = query_ids(catalog, None).await;
    assert_eq!(got, vec![2, 10, 11]);
}

#[tokio::test]
async fn m9_5a_delete_manifest_not_partition_pruned_e2e_local_and_s3() {
    let bucket = "ferrolap-test";
    for delete_spec_id in [0, 5] {
        let table = delete_manifest_table(delete_spec_id);
        let tmp = tmp_root(&format!("local-del-{delete_spec_id}"));
        let _ = std::fs::remove_dir_all(&tmp);
        write_table(
            &LocalSink {
                root: tmp.join("ns").join("t"),
            },
            &table,
        );
        let local = local_catalog(&tmp).await;
        check_delete_manifest_kept(local.as_ref()).await;
        let _ = std::fs::remove_dir_all(&tmp);

        let fake = FakeS3::start(bucket).await;
        let prefix = format!("m95a/del{delete_spec_id}");
        write_table(
            &S3Sink {
                fake: &fake,
                bucket: bucket.to_owned(),
                prefix: format!("{prefix}/ns/t"),
            },
            &table,
        );
        let s3 = s3_catalog(&format!("s3://{bucket}/{prefix}"), &fake.endpoint(), bucket).await;
        check_delete_manifest_kept(s3.as_ref()).await;
    }
}
