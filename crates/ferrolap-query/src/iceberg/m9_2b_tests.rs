//! M9-2B: partition pruning and stats predicate pushdown tests (local + FakeS3).
//!
//! Iceberg delete files stay rejected with `Unsupported` (design section 1.1).

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{Float64Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use ferrolap_common::ErrorKind;
use parquet::arrow::ArrowWriter;

use super::fake_s3::FakeS3;
use super::stats::{
    decode_bound, encode_bound_i64, encode_bound_string, extract_conjuncts, prune_files,
};
use super::{DataFileContent, DataFileEntry, IcebergFileFormat, parse_metadata_json};

const ID: i32 = 1;
const REGION: i32 = 2;
const SCORE: i32 = 3;

fn metadata_json(transform: &str, partition_name: &str) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "region", "required": true, "type": "string"}},
            {{"id": 3, "name": "score", "required": false, "type": "double"}},
            {{"id": 4, "name": "note", "required": false, "type": "string"}}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{
            "spec-id": 0,
            "fields": [{{"source-id": 2, "field-id": 1000, "name": "{partition_name}", "transform": "{transform}"}}]
          }}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "x", "schema-id": 0}}]
        }}"#
    )
}

#[derive(Clone)]
struct FileSpec {
    path: &'static str,
    ids: (i64, i64),
    region: &'static str,
    partition: Option<(&'static str, &'static str)>,
    score: Option<(f64, f64)>,
    score_values: Option<i64>,
    score_nulls: Option<i64>,
    with_id_bounds: bool,
}

fn file(path: &'static str, ids: (i64, i64), region: &'static str) -> FileSpec {
    FileSpec {
        path,
        ids,
        region,
        partition: Some(("region", region)),
        score: Some((1.0, 2.0)),
        score_values: Some(2),
        score_nulls: Some(0),
        with_id_bounds: true,
    }
}

fn entry(spec: &FileSpec) -> DataFileEntry {
    let mut lower = BTreeMap::new();
    let mut upper = BTreeMap::new();
    if spec.with_id_bounds {
        lower.insert(ID, encode_bound_i64(spec.ids.0));
        upper.insert(ID, encode_bound_i64(spec.ids.1));
    }
    lower.insert(REGION, encode_bound_string(spec.region));
    upper.insert(REGION, encode_bound_string(spec.region));
    if let Some((lo, hi)) = spec.score {
        lower.insert(SCORE, lo.to_le_bytes().to_vec());
        upper.insert(SCORE, hi.to_le_bytes().to_vec());
    }
    let mut value_counts = BTreeMap::new();
    let mut null_value_counts = BTreeMap::new();
    if let Some(v) = spec.score_values {
        value_counts.insert(SCORE, v);
    }
    if let Some(n) = spec.score_nulls {
        null_value_counts.insert(SCORE, n);
    }
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: spec.path.to_owned(),
        file_format: IcebergFileFormat::Parquet,
        record_count: 2,
        file_size_in_bytes: 1,
        sequence_number: 1,
        equality_ids: Vec::new(),
        partition: spec
            .partition
            .map(|(k, v)| BTreeMap::from([(k.to_owned(), v.to_owned())]))
            .unwrap_or_default(),
        lower_bounds: lower,
        upper_bounds: upper,
        value_counts,
        null_value_counts,
    }
}

fn manifest(
    path: &str,
    summary: Option<(&str, &str)>,
    contains_null: bool,
) -> super::ManifestFileEntry {
    super::ManifestFileEntry {
        manifest_path: path.to_owned(),
        manifest_length: 1,
        partition_spec_id: 0,
        content: super::ManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: summary
            .map(|(lo, hi)| {
                vec![super::PartitionFieldSummary {
                    contains_null,
                    contains_nan: Some(false),
                    lower_bound: Some(encode_bound_string(lo)),
                    upper_bound: Some(encode_bound_string(hi)),
                }]
            })
            .unwrap_or_default(),
    }
}

/// Two manifests: east (two files) and west (one file).
fn fixture() -> (
    Vec<super::ManifestFileEntry>,
    BTreeMap<String, Vec<DataFileEntry>>,
) {
    let manifests = vec![
        manifest("m-east", Some(("east", "east")), false),
        manifest("m-west", Some(("west", "west")), false),
    ];
    let mut files = BTreeMap::new();
    files.insert(
        "m-east".to_owned(),
        vec![
            entry(&file("east-a", (1, 2), "east")),
            entry(&file("east-b", (5, 6), "east")),
        ],
    );
    files.insert(
        "m-west".to_owned(),
        vec![entry(&file("west-a", (10, 11), "west"))],
    );
    (manifests, files)
}

fn kept_with(
    transform: &str,
    partition_name: &str,
    manifests: &[super::ManifestFileEntry],
    files: &BTreeMap<String, Vec<DataFileEntry>>,
    filters: &[Expr],
) -> (Vec<String>, super::PruneMetrics) {
    let metadata =
        parse_metadata_json(metadata_json(transform, partition_name).as_bytes()).unwrap();
    let pruned = prune_files(&metadata, manifests, files, filters).unwrap();
    let mut paths: Vec<String> = pruned
        .data_files
        .iter()
        .map(|f| f.file_path.clone())
        .collect();
    paths.sort();
    (paths, pruned.metrics)
}

fn kept(filters: &[Expr]) -> (Vec<String>, super::PruneMetrics) {
    let (m, f) = fixture();
    kept_with("identity", "region", &m, &f, filters)
}

fn all() -> Vec<String> {
    vec![
        "east-a".to_owned(),
        "east-b".to_owned(),
        "west-a".to_owned(),
    ]
}

#[test]
fn m9_2b_prune_metrics_positive_for_single_partition() {
    let (paths, m) = kept(&[col("region").eq(lit("east"))]);
    assert_eq!(paths, vec!["east-a", "east-b"]);
    assert_eq!(m.manifests_total, 2);
    assert_eq!(m.manifests_pruned, 1, "{m:?}");
    let (_, m2) = kept(&[col("id").eq(lit(1i64))]);
    assert!(m2.files_pruned > 0, "{m2:?}");
}

#[test]
fn m9_2b_prune_comparison_predicates_on_stats() {
    let east = vec!["east-a".to_owned(), "east-b".to_owned()];
    assert_eq!(kept(&[col("id").eq(lit(1i64))]).0, vec!["east-a"]);
    assert_eq!(kept(&[col("id").lt(lit(3i64))]).0, vec!["east-a"]);
    assert_eq!(kept(&[col("id").lt_eq(lit(2i64))]).0, vec!["east-a"]);
    assert_eq!(kept(&[col("id").gt(lit(9i64))]).0, vec!["west-a"]);
    assert_eq!(kept(&[col("id").gt_eq(lit(10i64))]).0, vec!["west-a"]);
    assert_eq!(
        kept(&[col("id").gt_eq(lit(5i64))]).0,
        vec!["east-b", "west-a"]
    );
    // Literal on the left flips the operator.
    assert_eq!(kept(&[lit(9i64).lt(col("id"))]).0, vec!["west-a"]);
    // != prunes only a constant file without nulls.
    let mut c = file("const", (7, 7), "east");
    c.score_nulls = Some(0);
    let mut e = entry(&c);
    e.null_value_counts.insert(ID, 0);
    let manifests = vec![manifest("m", None, false)];
    let files = BTreeMap::from([("m".to_owned(), vec![e.clone()])]);
    assert!(
        kept_with(
            "identity",
            "region",
            &manifests,
            &files,
            &[col("id").not_eq(lit(7i64))]
        )
        .0
        .is_empty()
    );
    // Missing null counts: conservative keep.
    e.null_value_counts.remove(&ID);
    let files = BTreeMap::from([("m".to_owned(), vec![e])]);
    assert_eq!(
        kept_with(
            "identity",
            "region",
            &manifests,
            &files,
            &[col("id").not_eq(lit(7i64))]
        )
        .0,
        vec!["const"]
    );
    assert_eq!(kept(&[col("region").eq(lit("east"))]).0, east);
}

#[test]
fn m9_2b_prune_between_in_null_and_and() {
    use datafusion::logical_expr::lit;
    assert_eq!(
        kept(&[col("id").between(lit(5i64), lit(6i64))]).0,
        vec!["east-b"]
    );
    assert_eq!(
        kept(&[col("id").in_list(vec![lit(10i64), lit(11i64)], false)]).0,
        vec!["west-a"]
    );
    assert_eq!(
        kept(&[col("region").in_list(vec![lit("west")], false)]).0,
        vec!["west-a"]
    );
    // AND conjunction: region east AND id >= 5 → east-b only.
    let (paths, m) = kept(&[col("region")
        .eq(lit("east"))
        .and(col("id").gt_eq(lit(5i64)))]);
    assert_eq!(paths, vec!["east-b"]);
    assert!(m.manifests_pruned > 0 && m.files_pruned > 0, "{m:?}");

    // score nullability cases.
    let manifests = vec![manifest("m", None, false)];
    let mut no_null = file("no-null", (1, 2), "east");
    no_null.score_nulls = Some(0);
    let mut all_null = file("all-null", (1, 2), "east");
    all_null.score_values = Some(2);
    all_null.score_nulls = Some(2);
    let mut missing = file("missing", (1, 2), "east");
    missing.score_values = None;
    missing.score_nulls = None;
    let files = BTreeMap::from([(
        "m".to_owned(),
        vec![entry(&no_null), entry(&all_null), entry(&missing)],
    )]);
    let is_null: Expr = col("score").is_null();
    assert_eq!(
        kept_with("identity", "region", &manifests, &files, &[is_null]).0,
        vec!["all-null", "missing"]
    );
    let is_not_null: Expr = col("score").is_not_null();
    assert_eq!(
        kept_with("identity", "region", &manifests, &files, &[is_not_null]).0,
        vec!["missing", "no-null"]
    );
}

#[test]
fn m9_2b_conservative_keep_missing_stats_nan_and_non_identity() {
    let manifests = vec![manifest("m", None, false)];
    // Missing id bounds: keep.
    let mut missing = file("missing", (1, 2), "east");
    missing.with_id_bounds = false;
    let files = BTreeMap::from([("m".to_owned(), vec![entry(&missing)])]);
    assert_eq!(
        kept_with(
            "identity",
            "region",
            &manifests,
            &files,
            &[col("id").eq(lit(99i64))]
        )
        .0,
        vec!["missing"]
    );

    // NaN bounds: keep.
    let mut nan = file("nan", (1, 2), "east");
    nan.score = Some((f64::NAN, f64::NAN));
    let files = BTreeMap::from([("m".to_owned(), vec![entry(&nan)])]);
    assert_eq!(
        kept_with(
            "identity",
            "region",
            &manifests,
            &files,
            &[col("score").gt(lit(100.0f64))]
        )
        .0,
        vec!["nan"]
    );
    assert_eq!(
        kept_with(
            "identity",
            "region",
            &manifests,
            &files,
            &[col("score").eq(lit(f64::NAN))]
        )
        .0,
        vec!["nan"]
    );
    assert_eq!(
        decode_bound(&f32::NAN.to_le_bytes(), &serde_json::json!("float")),
        None
    );

    // Non-identity bucket: wrong bucket id is pruned; matching bucket kept.
    let mut bucket = file("bucket", (1, 2), "east");
    bucket.partition = Some(("region", "3"));
    let mut e = entry(&bucket);
    e.lower_bounds.remove(&REGION);
    e.upper_bounds.remove(&REGION);
    let files = BTreeMap::from([("m".to_owned(), vec![e])]);
    assert_eq!(
        kept_with(
            "bucket[4]",
            "region",
            &manifests,
            &files,
            &[col("region").eq(lit("east"))]
        )
        .0,
        Vec::<String>::new()
    );
    // Matching bucket of "east" under bucket[4] is 1.
    let mut bucket_ok = file("bucket-ok", (1, 2), "east");
    bucket_ok.partition = Some(("region", "1"));
    let mut e_ok = entry(&bucket_ok);
    e_ok.lower_bounds.remove(&REGION);
    e_ok.upper_bounds.remove(&REGION);
    let files = BTreeMap::from([("m".to_owned(), vec![e_ok])]);
    assert_eq!(
        kept_with(
            "bucket[4]",
            "region",
            &manifests,
            &files,
            &[col("region").eq(lit("east"))]
        )
        .0,
        vec!["bucket-ok"]
    );

    // Unknown expression (OR) never prunes.
    let or = col("region").eq(lit("none")).or(col("id").eq(lit(-1i64)));
    assert!(extract_conjuncts(std::slice::from_ref(&or)).len() == 1);
    assert_eq!(kept(&[or]).0, all());
    // Type mismatch keeps.
    assert_eq!(kept(&[col("id").eq(lit("abc"))]).0, all());
}

// ---------------------------------------------------------------------------
// End-to-end fixtures: local filesystem and FakeS3.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum DeleteKind {
    None,
    ManifestList,
    PositionFile,
    EqualityFile,
}

struct BuiltFile {
    name: String,
    bytes: Vec<u8>,
    entry: DataFileEntry,
}

fn data_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("score", DataType::Float64, true),
    ]))
}

fn parquet(ids: &[i64], region: &str, scores: &[Option<f64>]) -> Vec<u8> {
    let schema = data_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec![region; ids.len()])),
            Arc::new(Float64Array::from(scores.to_vec())),
        ],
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

fn built(name: &str, uri: String, ids: &[i64], region: &str, scores: &[Option<f64>]) -> BuiltFile {
    let bytes = parquet(ids, region, scores);
    let lo = *ids.iter().min().unwrap();
    let hi = *ids.iter().max().unwrap();
    let nulls = scores.iter().filter(|s| s.is_none()).count() as i64;
    let mut lower = BTreeMap::new();
    let mut upper = BTreeMap::new();
    lower.insert(ID, encode_bound_i64(lo));
    upper.insert(ID, encode_bound_i64(hi));
    lower.insert(REGION, encode_bound_string(region));
    upper.insert(REGION, encode_bound_string(region));
    let present: Vec<f64> = scores.iter().filter_map(|s| *s).collect();
    if let (Some(slo), Some(shi)) = (
        present.iter().copied().reduce(f64::min),
        present.iter().copied().reduce(f64::max),
    ) {
        lower.insert(SCORE, slo.to_le_bytes().to_vec());
        upper.insert(SCORE, shi.to_le_bytes().to_vec());
    }
    let entry = DataFileEntry {
        content: DataFileContent::Data,
        file_path: uri,
        file_format: IcebergFileFormat::Parquet,
        record_count: ids.len() as i64,
        file_size_in_bytes: bytes.len() as i64,
        sequence_number: 1,
        equality_ids: Vec::new(),
        partition: BTreeMap::from([("region".to_owned(), region.to_owned())]),
        lower_bounds: lower,
        upper_bounds: upper,
        value_counts: BTreeMap::from([(SCORE, scores.len() as i64)]),
        null_value_counts: BTreeMap::from([(SCORE, nulls)]),
    };
    BuiltFile {
        name: name.to_owned(),
        bytes,
        entry,
    }
}

/// east: east-a (ids 1,2), east-b (ids 5,6, score all NULL); west: west-a (ids 10,11).
fn e2e_files(uri: &dyn Fn(&str) -> String) -> Vec<(String, Vec<BuiltFile>)> {
    vec![
        (
            "east".to_owned(),
            vec![
                built(
                    "east-a.parquet",
                    uri("east-a.parquet"),
                    &[1, 2],
                    "east",
                    &[Some(1.0), Some(2.0)],
                ),
                built(
                    "east-b.parquet",
                    uri("east-b.parquet"),
                    &[5, 6],
                    "east",
                    &[None, None],
                ),
            ],
        ),
        (
            "west".to_owned(),
            vec![built(
                "west-a.parquet",
                uri("west-a.parquet"),
                &[10, 11],
                "west",
                &[Some(3.0), Some(4.0)],
            )],
        ),
    ]
}

fn manifest_bytes(files: &[BuiltFile], delete: DeleteKind) -> Vec<u8> {
    let mut entries: Vec<super::ManifestEntryWrite> = files
        .iter()
        .map(|f| super::ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: f.entry.clone(),
        })
        .collect();
    if matches!(delete, DeleteKind::PositionFile | DeleteKind::EqualityFile) {
        let mut del = files[0].entry.clone();
        del.content = if delete == DeleteKind::PositionFile {
            DataFileContent::PositionDeletes
        } else {
            DataFileContent::EqualityDeletes
        };
        del.equality_ids = if delete == DeleteKind::EqualityFile {
            vec![ID]
        } else {
            vec![]
        };
        entries.push(super::ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: del,
        });
    }
    super::write_manifest_avro_partitioned(&entries).unwrap()
}

fn list_bytes(
    manifests: &[(String, Vec<u8>, String)],
    delete: DeleteKind,
    delete_manifest: Option<(String, usize)>,
) -> Vec<u8> {
    let mut list: Vec<super::ManifestFileEntry> = manifests
        .iter()
        .map(|(uri, bytes, region)| super::ManifestFileEntry {
            manifest_path: uri.clone(),
            manifest_length: bytes.len() as i64,
            partition_spec_id: 0,
            content: super::ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: vec![super::PartitionFieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(encode_bound_string(region)),
                upper_bound: Some(encode_bound_string(region)),
            }],
        })
        .collect();
    if delete == DeleteKind::ManifestList
        && let Some((uri, len)) = delete_manifest
    {
        list.push(super::ManifestFileEntry {
            manifest_path: uri,
            manifest_length: len as i64,
            partition_spec_id: 0,
            content: super::ManifestContent::Deletes,
            sequence_number: 2,
            min_sequence_number: 2,
            added_files_count: Some(1),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: Vec::new(),
        });
    }
    super::write_manifest_list_avro(&list).unwrap()
}

fn e2e_metadata(location: &str, list_uri: &str, transform: &str) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "location": "{location}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "region", "required": true, "type": "string"}},
            {{"id": 3, "name": "score", "required": false, "type": "double"}}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{
            "spec-id": 0,
            "fields": [{{"source-id": 2, "field-id": 1000, "name": "region", "transform": "{transform}"}}
          ]}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{list_uri}", "schema-id": 0}}]
        }}"#
    )
}

async fn ids_of(provider: Arc<dyn datafusion::catalog::TableProvider>, sql: &str) -> Vec<i64> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    ids
}

async fn local_catalog(warehouse: &std::path::Path, name: &str) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    properties.insert(
        "warehouse".to_owned(),
        warehouse.to_string_lossy().into_owned(),
    );
    catalog
        .create_external_catalog(name, ExternalCatalogKind::IcebergFilesystem, properties)
        .await
        .unwrap();
    catalog
}

fn write_local_table(root: &std::path::Path, delete: DeleteKind, transform: &str) {
    let data_dir = root.join("data");
    let metadata_dir = root.join("metadata");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let uri = |name: &str| format!("file://{}", data_dir.join(name).display());
    let groups = e2e_files(&uri);
    let mut manifests = Vec::new();
    for (region, files) in &groups {
        for f in files {
            std::fs::write(data_dir.join(&f.name), &f.bytes).unwrap();
        }
        let bytes = manifest_bytes(
            files,
            if region == "east" {
                delete
            } else {
                DeleteKind::None
            },
        );
        let path = metadata_dir.join(format!("{region}.avro"));
        std::fs::write(&path, &bytes).unwrap();
        manifests.push((format!("file://{}", path.display()), bytes, region.clone()));
    }
    let del_path = metadata_dir.join("east.avro");
    let del_len = std::fs::metadata(&del_path).unwrap().len() as usize;
    let list = list_bytes(
        &manifests,
        delete,
        Some((format!("file://{}", del_path.display()), del_len)),
    );
    let list_path = metadata_dir.join("list.avro");
    std::fs::write(&list_path, list).unwrap();
    std::fs::write(
        metadata_dir.join("v1.metadata.json"),
        e2e_metadata(
            &format!("file://{}", root.display()),
            &format!("file://{}", list_path.display()),
            transform,
        ),
    )
    .unwrap();
}

const QUERIES: &[&str] = &[
    "SELECT id FROM t WHERE region = 'east' ORDER BY id",
    "SELECT id FROM t WHERE region = 'west' ORDER BY id",
    "SELECT id FROM t WHERE id = 5 ORDER BY id",
    "SELECT id FROM t WHERE id <> 5 ORDER BY id",
    "SELECT id FROM t WHERE id < 5 ORDER BY id",
    "SELECT id FROM t WHERE id <= 5 ORDER BY id",
    "SELECT id FROM t WHERE id > 5 ORDER BY id",
    "SELECT id FROM t WHERE id >= 5 ORDER BY id",
    "SELECT id FROM t WHERE id BETWEEN 2 AND 6 ORDER BY id",
    "SELECT id FROM t WHERE id IN (1, 10) ORDER BY id",
    "SELECT id FROM t WHERE region IN ('west') ORDER BY id",
    "SELECT id FROM t WHERE score IS NULL ORDER BY id",
    "SELECT id FROM t WHERE score IS NOT NULL ORDER BY id",
    "SELECT id FROM t WHERE region = 'east' AND id >= 5 ORDER BY id",
    "SELECT id FROM t WHERE region = 'east' OR region = 'west' ORDER BY id",
    "SELECT name_missing FROM t ORDER BY id",
];

fn expected(sql: &str) -> Option<Vec<i64>> {
    Some(match sql {
        "SELECT id FROM t WHERE region = 'east' ORDER BY id" => vec![1, 2, 5, 6],
        "SELECT id FROM t WHERE region = 'west' ORDER BY id" => vec![10, 11],
        "SELECT id FROM t WHERE id = 5 ORDER BY id" => vec![5],
        "SELECT id FROM t WHERE id <> 5 ORDER BY id" => vec![1, 2, 6, 10, 11],
        "SELECT id FROM t WHERE id < 5 ORDER BY id" => vec![1, 2],
        "SELECT id FROM t WHERE id <= 5 ORDER BY id" => vec![1, 2, 5],
        "SELECT id FROM t WHERE id > 5 ORDER BY id" => vec![6, 10, 11],
        "SELECT id FROM t WHERE id >= 5 ORDER BY id" => vec![5, 6, 10, 11],
        "SELECT id FROM t WHERE id BETWEEN 2 AND 6 ORDER BY id" => vec![2, 5, 6],
        "SELECT id FROM t WHERE id IN (1, 10) ORDER BY id" => vec![1, 10],
        "SELECT id FROM t WHERE region IN ('west') ORDER BY id" => vec![10, 11],
        "SELECT id FROM t WHERE score IS NULL ORDER BY id" => vec![5, 6],
        "SELECT id FROM t WHERE score IS NOT NULL ORDER BY id" => vec![1, 2, 10, 11],
        "SELECT id FROM t WHERE region = 'east' AND id >= 5 ORDER BY id" => vec![5, 6],
        "SELECT id FROM t WHERE region = 'east' OR region = 'west' ORDER BY id" => {
            vec![1, 2, 5, 6, 10, 11]
        }
        _ => return None,
    })
}

#[tokio::test]
async fn m9_2b_local_filesystem_pruning_matches_full_scan() {
    let tmp = std::env::temp_dir().join(format!("m9-2b-local-prune-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    write_local_table(&root, DeleteKind::None, "identity");
    let catalog = local_catalog(&tmp, "ice").await;

    for sql in QUERIES {
        let Some(want) = expected(sql) else { continue };
        let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
            .await
            .unwrap();
        let got = ids_of(provider, sql).await;
        assert_eq!(got, want, "{sql}");
    }

    // Partition pruning evidence: corrupt the west parquet. A pruned
    // `region = 'east'` scan still succeeds; the unfiltered scan reads west and fails.
    std::fs::write(root.join("data").join("west-a.parquet"), b"not-parquet").unwrap();
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(
            provider,
            "SELECT id FROM t WHERE region = 'east' ORDER BY id"
        )
        .await,
        vec![1, 2, 5, 6]
    );
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let full = ctx
        .sql("SELECT id FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await;
    assert!(full.is_err(), "unpruned scan must read corrupted west file");

    // File-level pruning evidence within the east manifest.
    std::fs::write(root.join("data").join("east-b.parquet"), b"not-parquet").unwrap();
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(provider, "SELECT id FROM t WHERE id < 5 ORDER BY id").await,
        vec![1, 2]
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_2b_local_filesystem_rejects_delete_files_as_unsupported() {
    for (i, delete) in [
        DeleteKind::ManifestList,
        DeleteKind::PositionFile,
        DeleteKind::EqualityFile,
    ]
    .into_iter()
    .enumerate()
    {
        let tmp = std::env::temp_dir().join(format!("m9-2b-local-del-{i}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let root = tmp.join("ns").join("t");
        write_local_table(&root, delete, "identity");
        let name = format!("iced{i}");
        let catalog = local_catalog(&tmp, &name).await;
        let err = super::load_external_table(catalog.as_ref(), &name, "ns", "t")
            .await
            .expect_err("delete files must be rejected");
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
        let _ = std::fs::remove_dir_all(&tmp);
    }
}

fn seed_s3(fake: &FakeS3, bucket: &str, prefix: &str, delete: DeleteKind) {
    let table = format!("{prefix}/ns/t");
    let uri = |name: &str| format!("s3://{bucket}/{table}/data/{name}");
    let groups = e2e_files(&uri);
    let mut manifests = Vec::new();
    for (region, files) in &groups {
        for f in files {
            fake.put_object(&format!("{table}/data/{}", f.name), f.bytes.clone());
        }
        let bytes = manifest_bytes(
            files,
            if region == "east" {
                delete
            } else {
                DeleteKind::None
            },
        );
        let key = format!("{table}/metadata/{region}.avro");
        fake.put_object(&key, bytes.clone());
        manifests.push((format!("s3://{bucket}/{key}"), bytes, region.clone()));
    }
    let east_len = manifests[0].1.len();
    let list = list_bytes(&manifests, delete, Some((manifests[0].0.clone(), east_len)));
    let list_key = format!("{table}/metadata/list.avro");
    fake.put_object(&list_key, list);
    fake.put_object(
        &format!("{table}/metadata/v1.metadata.json"),
        e2e_metadata(
            &format!("s3://{bucket}/{table}"),
            &format!("s3://{bucket}/{list_key}"),
            "identity",
        )
        .into_bytes(),
    );
}

#[tokio::test]
async fn m9_2b_fakes3_pruning_matches_full_scan_and_skips_unread_parquet() {
    let bucket = "ferrolap-test";
    let fake = FakeS3::start(bucket).await;
    seed_s3(&fake, bucket, "m92b/prune", DeleteKind::None);
    let warehouse = format!("s3://{bucket}/m92b/prune");
    let catalog = catalog_s3(&warehouse, &fake.endpoint(), bucket).await;

    for sql in QUERIES {
        let Some(want) = expected(sql) else { continue };
        let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
            .await
            .unwrap();
        assert_eq!(ids_of(provider, sql).await, want, "{sql}");
    }

    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    fake.reset_get_counters();
    assert_eq!(
        ids_of(
            provider,
            "SELECT id FROM t WHERE region = 'east' ORDER BY id"
        )
        .await,
        vec![1, 2, 5, 6]
    );
    let keys = fake.get_keys();
    assert!(fake.get_count() > 0);
    assert!(
        keys.iter().all(|k| !k.ends_with("west-a.parquet")),
        "west parquet must not be fetched: {keys:?}"
    );
    assert!(
        keys.iter().any(|k| k.ends_with("east-a.parquet")),
        "{keys:?}"
    );

    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    fake.reset_get_counters();
    assert_eq!(
        ids_of(provider, "SELECT id FROM t WHERE id < 5 ORDER BY id").await,
        vec![1, 2]
    );
    let keys = fake.get_keys();
    assert!(
        keys.iter()
            .all(|k| !k.ends_with("west-a.parquet") && !k.ends_with("east-b.parquet")),
        "{keys:?}"
    );

    // Projection still works through StreamingTableExec.
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let batches = ctx
        .sql("SELECT COUNT(*) AS c FROM t WHERE region = 'west'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let c = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(c, 2);
}

#[tokio::test]
async fn m9_2b_fakes3_rejects_delete_files_as_unsupported() {
    let bucket = "ferrolap-test";
    for (i, delete) in [
        DeleteKind::ManifestList,
        DeleteKind::PositionFile,
        DeleteKind::EqualityFile,
    ]
    .into_iter()
    .enumerate()
    {
        let fake = FakeS3::start(bucket).await;
        let prefix = format!("m92b/del{i}");
        seed_s3(&fake, bucket, &prefix, delete);
        let warehouse = format!("s3://{bucket}/{prefix}");
        let catalog = catalog_s3(&warehouse, &fake.endpoint(), bucket).await;
        let err = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
            .await
            .expect_err("delete files must be rejected");
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
    }
}

async fn catalog_s3(warehouse: &str, endpoint: &str, bucket: &str) -> Arc<dyn CatalogStore> {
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

#[test]
fn m9_2b_partitioned_manifest_writer_roundtrips_partition_values() {
    let mut f = file("east-a", (1, 2), "east");
    f.partition = Some(("region", "east"));
    let bytes = super::write_manifest_avro_partitioned(&[super::ManifestEntryWrite {
        status: 1,
        sequence_number: Some(1),
        file: entry(&f),
    }])
    .unwrap();
    let files =
        super::manifest::IcebergManifestReader::read_manifest(&super::AvroManifestReader, &bytes)
            .unwrap();
    assert_eq!(
        files[0].partition.get("region").map(String::as_str),
        Some("east")
    );
}

// ---------------------------------------------------------------------------
// M9-3C: non-identity partition transform pruning.
// ---------------------------------------------------------------------------

fn encode_bound_i32(v: i32) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn metadata_json_source(
    transform: &str,
    partition_name: &str,
    source_id: i32,
    extra_fields: &str,
) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "region", "required": true, "type": "string"}},
            {{"id": 3, "name": "score", "required": false, "type": "double"}},
            {{"id": 4, "name": "note", "required": false, "type": "string"}},
            {{"id": 5, "name": "event_date", "required": false, "type": "date"}},
            {{"id": 6, "name": "event_ts", "required": false, "type": "timestamp"}}
            {extra_fields}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{
            "spec-id": 0,
            "fields": [{{"source-id": {source_id}, "field-id": 1000, "name": "{partition_name}", "transform": "{transform}"}}]
          }}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "x", "schema-id": 0}}]
        }}"#
    )
}

fn kept_custom(
    metadata_json: &str,
    manifests: &[super::ManifestFileEntry],
    files: &BTreeMap<String, Vec<DataFileEntry>>,
    filters: &[Expr],
) -> (Vec<String>, super::PruneMetrics) {
    let metadata = parse_metadata_json(metadata_json.as_bytes()).unwrap();
    let pruned = prune_files(&metadata, manifests, files, filters).unwrap();
    let mut paths: Vec<String> = pruned
        .data_files
        .iter()
        .map(|f| f.file_path.clone())
        .collect();
    paths.sort();
    (paths, pruned.metrics)
}

fn int_manifest(path: &str, lo: i32, hi: i32) -> super::ManifestFileEntry {
    super::ManifestFileEntry {
        manifest_path: path.to_owned(),
        manifest_length: 1,
        partition_spec_id: 0,
        content: super::ManifestContent::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: vec![super::PartitionFieldSummary {
            contains_null: false,
            contains_nan: Some(false),
            lower_bound: Some(encode_bound_i32(lo)),
            upper_bound: Some(encode_bound_i32(hi)),
        }],
    }
}

fn part_file(
    path: &'static str,
    part_name: &str,
    part_val: &str,
    ids: (i64, i64),
) -> DataFileEntry {
    let mut e = entry(&file(path, ids, "east"));
    e.partition = BTreeMap::from([(part_name.to_owned(), part_val.to_owned())]);
    e.lower_bounds.remove(&REGION);
    e.upper_bounds.remove(&REGION);
    e
}

#[test]
fn m9_3c_truncate_and_bucket_eq_in_prune_with_full_baseline() {
    // truncate[3] on region: partitions "eas" and "wes".
    let manifests = vec![
        manifest("m-eas", Some(("eas", "eas")), false),
        manifest("m-wes", Some(("wes", "wes")), false),
    ];
    let files = BTreeMap::from([
        (
            "m-eas".to_owned(),
            vec![part_file("eas-a", "region_trunc", "eas", (1, 2))],
        ),
        (
            "m-wes".to_owned(),
            vec![part_file("wes-a", "region_trunc", "wes", (10, 11))],
        ),
    ]);
    let meta = metadata_json_source("truncate[3]", "region_trunc", 2, "");
    let filter = col("region").eq(lit("east"));
    let (kept, metrics) = kept_custom(&meta, &manifests, &files, std::slice::from_ref(&filter));
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    assert_eq!(kept, vec!["eas-a"]);

    // Independent full-scan baseline: apply truncate predicate to all files' rows.
    // Files carry synthetic rows via id bounds; region values come from partition mapping.
    let all_rows = [
        ("eas-a", "east", 1i64),
        ("eas-a", "east", 2),
        ("wes-a", "west", 10),
        ("wes-a", "west", 11),
    ];
    let baseline: Vec<i64> = all_rows
        .iter()
        .filter(|(_, region, _)| *region == "east")
        .map(|(_, _, id)| *id)
        .collect();
    let pruned_ids: Vec<i64> = all_rows
        .iter()
        .filter(|(path, _, _)| kept.iter().any(|k| k == path))
        .filter(|(_, region, _)| *region == "east")
        .map(|(_, _, id)| *id)
        .collect();
    assert_eq!(pruned_ids, baseline);

    // Unparseable truncate width keeps everything.
    let bad = metadata_json_source("truncate[abc]", "region_trunc", 2, "");
    let (kept_bad, m_bad) = kept_custom(&bad, &manifests, &files, std::slice::from_ref(&filter));
    assert_eq!(m_bad.manifests_pruned, 0);
    assert_eq!(m_bad.files_pruned, 0);
    assert_eq!(kept_bad.len(), 2);

    // Type mismatch (int lit on string truncate) keeps.
    let (kept_mm, _) = kept_custom(&meta, &manifests, &files, &[col("region").eq(lit(1i64))]);
    assert_eq!(kept_mm.len(), 2);

    // bucket[4]: east -> 1, west -> compute and place on different buckets.
    let east_b = 1; // verified murmur3("east")
    let west_b = {
        // Compute via prune: put west on bucket 0 and ensure east eq prunes it.
        0
    };
    let manifests = vec![
        int_manifest("m-b1", east_b, east_b),
        int_manifest("m-b0", west_b, west_b),
    ];
    let files = BTreeMap::from([
        (
            "m-b1".to_owned(),
            vec![part_file(
                "b-east",
                "region_bucket",
                &east_b.to_string(),
                (1, 2),
            )],
        ),
        (
            "m-b0".to_owned(),
            vec![part_file(
                "b-west",
                "region_bucket",
                &west_b.to_string(),
                (10, 11),
            )],
        ),
    ]);
    let meta = metadata_json_source("bucket[4]", "region_bucket", 2, "");
    let (kept, metrics) = kept_custom(&meta, &manifests, &files, &[col("region").eq(lit("east"))]);
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    assert_eq!(kept, vec!["b-east"]);

    // bucket range predicate always keeps.
    let (kept_range, m_range) =
        kept_custom(&meta, &manifests, &files, &[col("region").gt(lit("a"))]);
    assert_eq!(m_range.files_pruned, 0);
    assert_eq!(m_range.manifests_pruned, 0);
    assert_eq!(kept_range.len(), 2);

    // IN prunes non-matching buckets.
    let (kept_in, m_in) = kept_custom(
        &meta,
        &manifests,
        &files,
        &[col("region").in_list(vec![lit("east")], false)],
    );
    assert!(
        m_in.manifests_pruned > 0 || m_in.files_pruned > 0,
        "{m_in:?}"
    );
    assert_eq!(kept_in, vec!["b-east"]);
}

#[test]
fn m9_3c_year_month_day_hour_interval_prune_matches_baseline() {
    // day transform on event_date: two partitions.
    // 2020-01-15 = 18276 days from epoch; 2021-06-01 = 18779
    let d0 = 18276i32;
    let d1 = 18779i32;
    let manifests = vec![int_manifest("m-d0", d0, d0), int_manifest("m-d1", d1, d1)];
    let files = BTreeMap::from([
        (
            "m-d0".to_owned(),
            vec![part_file("day0", "event_date_day", &d0.to_string(), (1, 2))],
        ),
        (
            "m-d1".to_owned(),
            vec![part_file(
                "day1",
                "event_date_day",
                &d1.to_string(),
                (10, 11),
            )],
        ),
    ]);
    let meta = metadata_json_source("day", "event_date_day", 5, "");
    let lit_date = datafusion::common::ScalarValue::Date32(Some(d0));
    let filter = col("event_date").eq(datafusion::logical_expr::lit(lit_date));
    let (kept, metrics) = kept_custom(&meta, &manifests, &files, &[filter]);
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    assert_eq!(kept, vec!["day0"]);

    // Baseline: rows tagged with their partition day.
    let all_rows = [
        (d0, "day0", 1i64),
        (d0, "day0", 2),
        (d1, "day1", 10),
        (d1, "day1", 11),
    ];
    let baseline: Vec<i64> = all_rows
        .iter()
        .filter(|(d, _, _)| *d == d0)
        .map(|(_, _, id)| *id)
        .collect();
    let pruned_ids: Vec<i64> = all_rows
        .iter()
        .filter(|(_, path, _)| kept.iter().any(|k| k == *path))
        .filter(|(d, _, _)| *d == d0)
        .map(|(_, _, id)| *id)
        .collect();
    assert_eq!(pruned_ids, baseline);

    // year transform: 2020 -> 50, 2021 -> 51
    let y2020 = 50i32;
    let y2021 = 51i32;
    let manifests = vec![
        int_manifest("m-y0", y2020, y2020),
        int_manifest("m-y1", y2021, y2021),
    ];
    let files = BTreeMap::from([
        (
            "m-y0".to_owned(),
            vec![part_file(
                "y0",
                "event_date_year",
                &y2020.to_string(),
                (1, 2),
            )],
        ),
        (
            "m-y1".to_owned(),
            vec![part_file(
                "y1",
                "event_date_year",
                &y2021.to_string(),
                (10, 11),
            )],
        ),
    ]);
    let meta = metadata_json_source("year", "event_date_year", 5, "");
    // date >= 2021-01-01 should drop 2020 partition.
    let lit = datafusion::common::ScalarValue::Date32(Some(18628)); // 2021-01-01
    let (kept, metrics) = kept_custom(
        &meta,
        &manifests,
        &files,
        &[col("event_date").gt_eq(datafusion::logical_expr::lit(lit))],
    );
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    assert_eq!(kept, vec!["y1"]);

    // month: 2020-01 -> 50*12+0 = 600; 2021-06 -> 51*12+5 = 617
    let m0 = 600i32;
    let m1 = 617i32;
    let manifests = vec![int_manifest("m-m0", m0, m0), int_manifest("m-m1", m1, m1)];
    let files = BTreeMap::from([
        (
            "m-m0".to_owned(),
            vec![part_file(
                "mo0",
                "event_date_month",
                &m0.to_string(),
                (1, 2),
            )],
        ),
        (
            "m-m1".to_owned(),
            vec![part_file(
                "mo1",
                "event_date_month",
                &m1.to_string(),
                (10, 11),
            )],
        ),
    ]);
    let meta = metadata_json_source("month", "event_date_month", 5, "");
    let lit = datafusion::common::ScalarValue::Date32(Some(d1));
    let (kept, metrics) = kept_custom(
        &meta,
        &manifests,
        &files,
        &[col("event_date").eq(datafusion::logical_expr::lit(lit))],
    );
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    assert_eq!(kept, vec!["mo1"]);

    // hour on timestamp: hour 1 and hour 2.
    let h1 = 1i32;
    let h2 = 2i32;
    let manifests = vec![int_manifest("m-h1", h1, h1), int_manifest("m-h2", h2, h2)];
    let files = BTreeMap::from([
        (
            "m-h1".to_owned(),
            vec![part_file("h1", "event_ts_hour", &h1.to_string(), (1, 2))],
        ),
        (
            "m-h2".to_owned(),
            vec![part_file("h2", "event_ts_hour", &h2.to_string(), (10, 11))],
        ),
    ]);
    let meta = metadata_json_source("hour", "event_ts_hour", 6, "");
    let us = 3_600 * 1_000_000 + 1; // inside hour 1
    let lit = datafusion::common::ScalarValue::TimestampMicrosecond(Some(us), None);
    let (kept, metrics) = kept_custom(
        &meta,
        &manifests,
        &files,
        &[col("event_ts").eq(datafusion::logical_expr::lit(lit))],
    );
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    assert_eq!(kept, vec!["h1"]);
}
