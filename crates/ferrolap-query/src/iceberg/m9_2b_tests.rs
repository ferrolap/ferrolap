//! M9-2B: partition pruning and stats predicate pushdown tests (local + FakeS3).
//!
//! Delete-file merge lives in M9-3A; these tests keep pruning coverage and
//! assert delete snapshots are loadable (no longer blanket Unsupported).

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::{
    Date32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use parquet::arrow::ArrowWriter;

use super::fake_s3::FakeS3;
use super::provider::IcebergTableProvider;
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
        added_snapshot_id: None,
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
        fid("id", DataType::Int64, false, 1),
        fid("region", DataType::Utf8, false, 2),
        fid("score", DataType::Float64, true, 3),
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
            added_snapshot_id: None,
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
            added_snapshot_id: None,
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
async fn m9_2b_local_filesystem_loads_snapshots_with_delete_manifests() {
    // Planning must accept delete manifests / delete file entries (M9-3A).
    // Full merge correctness is covered in m9_3a_tests; here we only assert
    // load no longer returns blanket Unsupported for delete-bearing snapshots.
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
        let provider = super::load_external_table(catalog.as_ref(), &name, "ns", "t")
            .await
            .expect("delete-bearing snapshot must load after M9-3A");
        assert!(!provider.schema().fields().is_empty());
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
async fn m9_2b_fakes3_loads_snapshots_with_delete_manifests() {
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
        let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
            .await
            .expect("delete-bearing snapshot must load after M9-3A");
        assert!(!provider.schema().fields().is_empty());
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
        added_snapshot_id: None,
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
fn m9_3c_truncate_and_bucket_eq_in_prunes_and_keeps_conservative() {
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
fn m9_3c_year_month_day_hour_interval_prunes() {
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

// ---------------------------------------------------------------------------
// M9-3C e2e: independent unpruned full-scan baseline vs pruned query rows.
// ---------------------------------------------------------------------------

const EVENT_DATE: i32 = 5;
const EVENT_TS: i32 = 6;

fn tmp_root(label: &str) -> std::path::PathBuf {
    let base = std::env::var_os("TMPDIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    base.join(format!("m9-3c-{label}-{}", std::process::id()))
}

fn iceberg_provider(
    provider: &Arc<dyn datafusion::catalog::TableProvider>,
) -> &IcebergTableProvider {
    provider
        .downcast_ref::<IcebergTableProvider>()
        .expect("IcebergTableProvider")
}

async fn collect_i64_col(
    provider: Arc<dyn datafusion::catalog::TableProvider>,
    sql: &str,
) -> Vec<i64> {
    ids_of(provider, sql).await
}

async fn collect_rows_id_region(
    provider: Arc<dyn datafusion::catalog::TableProvider>,
) -> Vec<(i64, String)> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let batches = ctx
        .sql("SELECT id, region FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let regions = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), regions.value(i).to_owned()));
        }
    }
    rows
}

async fn collect_rows_id_date(
    provider: Arc<dyn datafusion::catalog::TableProvider>,
) -> Vec<(i64, i32)> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let batches = ctx
        .sql("SELECT id, event_date FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let dates = batch
            .column(1)
            .as_any()
            .downcast_ref::<Date32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), dates.value(i)));
        }
    }
    rows
}

async fn collect_rows_id_ts(
    provider: Arc<dyn datafusion::catalog::TableProvider>,
) -> Vec<(i64, i64)> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let batches = ctx
        .sql("SELECT id, event_ts FROM t ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ts = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((ids.value(i), ts.value(i)));
        }
    }
    rows
}

async fn query_ids_with_filter(
    provider: Arc<dyn datafusion::catalog::TableProvider>,
    filter: Expr,
) -> Vec<i64> {
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();
    let batches = ctx
        .table("t")
        .await
        .unwrap()
        .filter(filter)
        .unwrap()
        .select(vec![col("id")])
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids = Vec::new();
    for batch in batches {
        let array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        ids.extend(array.iter().map(|v| v.unwrap()));
    }
    ids.sort_unstable();
    ids
}

#[derive(Clone, Copy)]
enum PartSummary {
    Str(&'static str),
    I32(i32),
}

fn write_groups_table(
    root: &std::path::Path,
    transform: &str,
    partition_name: &str,
    source_id: i32,
    schema_json_fields: &str,
    groups: &[(PartSummary, Vec<BuiltFile>)],
) {
    let data_dir = root.join("data");
    let metadata_dir = root.join("metadata");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&metadata_dir).unwrap();

    let mut manifests = Vec::new();
    for (i, (summary, files)) in groups.iter().enumerate() {
        for f in files {
            std::fs::write(data_dir.join(&f.name), &f.bytes).unwrap();
        }
        let bytes = manifest_bytes(files, DeleteKind::None);
        let path = metadata_dir.join(format!("m{i}.avro"));
        std::fs::write(&path, &bytes).unwrap();
        let (lo, hi) = match summary {
            PartSummary::Str(s) => (encode_bound_string(s), encode_bound_string(s)),
            PartSummary::I32(v) => (encode_bound_i32(*v), encode_bound_i32(*v)),
        };
        manifests.push(super::ManifestFileEntry {
            manifest_path: format!("file://{}", path.display()),
            manifest_length: bytes.len() as i64,
            partition_spec_id: 0,
            content: super::ManifestContent::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: None,
            added_files_count: Some(files.len() as i32),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            partitions: vec![super::PartitionFieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(lo),
                upper_bound: Some(hi),
            }],
        });
        // keep bytes only for length already recorded
        let _ = bytes;
    }
    let list = super::write_manifest_list_avro(&manifests).unwrap();
    let list_path = metadata_dir.join("list.avro");
    std::fs::write(&list_path, list).unwrap();
    let meta = format!(
        r#"{{
          "format-version": 2,
          "location": "file://{}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {schema_json_fields}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{
            "spec-id": 0,
            "fields": [{{"source-id": {source_id}, "field-id": 1000, "name": "{partition_name}", "transform": "{transform}"}}]
          }}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "file://{}", "schema-id": 0}}]
        }}"#,
        root.display(),
        list_path.display()
    );
    std::fs::write(metadata_dir.join("v1.metadata.json"), meta).unwrap();
}

fn built_region_part(
    name: &str,
    uri: String,
    ids: &[i64],
    region: &str,
    scores: &[Option<f64>],
    part: BTreeMap<String, String>,
) -> BuiltFile {
    let mut f = built(name, uri, ids, region, scores);
    f.entry.partition = part;
    f
}

fn region_schema_fields() -> &'static str {
    r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"},
            {"id": 3, "name": "score", "required": false, "type": "double"}"#
}

fn date_schema_fields() -> &'static str {
    r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"},
            {"id": 3, "name": "score", "required": false, "type": "double"},
            {"id": 5, "name": "event_date", "required": true, "type": "date"}"#
}

fn ts_schema_fields() -> &'static str {
    r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"},
            {"id": 3, "name": "score", "required": false, "type": "double"},
            {"id": 6, "name": "event_ts", "required": true, "type": "timestamp"}"#
}

fn parquet_with_date(ids: &[i64], region: &str, dates: &[i32]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("region", DataType::Utf8, false, 2),
        fid("score", DataType::Float64, true, 3),
        fid("event_date", DataType::Date32, false, 5),
    ]));
    let scores: Vec<Option<f64>> = ids.iter().map(|_| Some(1.0)).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec![region; ids.len()])),
            Arc::new(Float64Array::from(scores)),
            Arc::new(Date32Array::from(dates.to_vec())),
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

fn parquet_with_ts(ids: &[i64], region: &str, ts: &[i64]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("region", DataType::Utf8, false, 2),
        fid("score", DataType::Float64, true, 3),
        fid(
            "event_ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
            6,
        ),
    ]));
    let scores: Vec<Option<f64>> = ids.iter().map(|_| Some(1.0)).collect();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec![region; ids.len()])),
            Arc::new(Float64Array::from(scores)),
            Arc::new(TimestampMicrosecondArray::from(ts.to_vec())),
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

fn built_date_part(
    name: &str,
    uri: String,
    ids: &[i64],
    region: &str,
    dates: &[i32],
    part: BTreeMap<String, String>,
) -> BuiltFile {
    let bytes = parquet_with_date(ids, region, dates);
    let lo = *ids.iter().min().unwrap();
    let hi = *ids.iter().max().unwrap();
    let dlo = *dates.iter().min().unwrap();
    let dhi = *dates.iter().max().unwrap();
    let mut lower = BTreeMap::new();
    let mut upper = BTreeMap::new();
    lower.insert(ID, encode_bound_i64(lo));
    upper.insert(ID, encode_bound_i64(hi));
    lower.insert(REGION, encode_bound_string(region));
    upper.insert(REGION, encode_bound_string(region));
    lower.insert(EVENT_DATE, encode_bound_i32(dlo));
    upper.insert(EVENT_DATE, encode_bound_i32(dhi));
    BuiltFile {
        name: name.to_owned(),
        bytes: bytes.clone(),
        entry: DataFileEntry {
            content: DataFileContent::Data,
            file_path: uri,
            file_format: IcebergFileFormat::Parquet,
            record_count: ids.len() as i64,
            file_size_in_bytes: bytes.len() as i64,
            sequence_number: 1,
            equality_ids: Vec::new(),
            partition: part,
            lower_bounds: lower,
            upper_bounds: upper,
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        },
    }
}

fn built_ts_part(
    name: &str,
    uri: String,
    ids: &[i64],
    region: &str,
    ts: &[i64],
    part: BTreeMap<String, String>,
) -> BuiltFile {
    let bytes = parquet_with_ts(ids, region, ts);
    let lo = *ids.iter().min().unwrap();
    let hi = *ids.iter().max().unwrap();
    let tlo = *ts.iter().min().unwrap();
    let thi = *ts.iter().max().unwrap();
    let mut lower = BTreeMap::new();
    let mut upper = BTreeMap::new();
    lower.insert(ID, encode_bound_i64(lo));
    upper.insert(ID, encode_bound_i64(hi));
    lower.insert(REGION, encode_bound_string(region));
    upper.insert(REGION, encode_bound_string(region));
    lower.insert(EVENT_TS, tlo.to_le_bytes().to_vec());
    upper.insert(EVENT_TS, thi.to_le_bytes().to_vec());
    BuiltFile {
        name: name.to_owned(),
        bytes: bytes.clone(),
        entry: DataFileEntry {
            content: DataFileContent::Data,
            file_path: uri,
            file_format: IcebergFileFormat::Parquet,
            record_count: ids.len() as i64,
            file_size_in_bytes: bytes.len() as i64,
            sequence_number: 1,
            equality_ids: Vec::new(),
            partition: part,
            lower_bounds: lower,
            upper_bounds: upper,
            value_counts: BTreeMap::new(),
            null_value_counts: BTreeMap::new(),
        },
    }
}

#[tokio::test]
async fn m9_3c_local_truncate_pruned_matches_independent_full_scan() {
    let tmp = tmp_root("trunc");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());

    // Parquet keeps full region values; partition values are truncate[3].
    let east = built_region_part(
        "east-a.parquet",
        uri("east-a.parquet"),
        &[1, 2],
        "east",
        &[Some(1.0), Some(2.0)],
        BTreeMap::from([("region".to_owned(), "eas".to_owned())]),
    );
    let west = built_region_part(
        "west-a.parquet",
        uri("west-a.parquet"),
        &[10, 11],
        "west",
        &[Some(3.0), Some(4.0)],
        BTreeMap::from([("region".to_owned(), "wes".to_owned())]),
    );
    write_groups_table(
        &root,
        "truncate[3]",
        "region",
        2,
        region_schema_fields(),
        &[
            (PartSummary::Str("eas"), vec![east]),
            (PartSummary::Str("wes"), vec![west]),
        ],
    );

    let catalog = local_catalog(&tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();

    // Independent unpruned full scan, then apply the same predicate in-process.
    let all = collect_rows_id_region(Arc::clone(&provider)).await;
    assert_eq!(all.len(), 4, "{all:?}");
    let baseline: Vec<i64> = all
        .iter()
        .filter(|(_, r)| r == "east")
        .map(|(id, _)| *id)
        .collect();

    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let pruned = collect_i64_col(
        Arc::clone(&provider),
        "SELECT id FROM t WHERE region = 'east' ORDER BY id",
    )
    .await;
    assert_eq!(pruned, baseline);
    let metrics = iceberg_provider(&provider).last_prune_metrics();
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );

    // Unparseable truncate must not prune (separate table).
    let tmp2 = tmp_root("trunc-bad");
    let _ = std::fs::remove_dir_all(&tmp2);
    let root2 = tmp2.join("ns").join("t");
    let data2 = root2.join("data");
    std::fs::create_dir_all(&data2).unwrap();
    let uri2 = |name: &str| format!("file://{}", data2.join(name).display());
    let mut east = built_region_part(
        "east-a.parquet",
        uri2("east-a.parquet"),
        &[1, 2],
        "east",
        &[Some(1.0), Some(2.0)],
        BTreeMap::from([("region".to_owned(), "eas".to_owned())]),
    );
    let mut west = built_region_part(
        "west-a.parquet",
        uri2("west-a.parquet"),
        &[10, 11],
        "west",
        &[Some(3.0), Some(4.0)],
        BTreeMap::from([("region".to_owned(), "wes".to_owned())]),
    );
    // Drop source-column bounds so file-stats pruning cannot mask transform keep.
    east.entry.lower_bounds.remove(&REGION);
    east.entry.upper_bounds.remove(&REGION);
    west.entry.lower_bounds.remove(&REGION);
    west.entry.upper_bounds.remove(&REGION);
    write_groups_table(
        &root2,
        "truncate[abc]",
        "region",
        2,
        region_schema_fields(),
        &[
            (PartSummary::Str("eas"), vec![east]),
            (PartSummary::Str("wes"), vec![west]),
        ],
    );
    let catalog2 = local_catalog(&tmp2, "ice2").await;
    let provider2 = super::load_external_table(catalog2.as_ref(), "ice2", "ns", "t")
        .await
        .unwrap();
    let _ = collect_i64_col(
        Arc::clone(&provider2),
        "SELECT id FROM t WHERE region = 'east' ORDER BY id",
    )
    .await;
    let m2 = iceberg_provider(&provider2).last_prune_metrics();
    assert_eq!(m2.manifests_pruned, 0, "{m2:?}");
    assert_eq!(m2.files_pruned, 0, "{m2:?}");

    let _ = std::fs::remove_dir_all(&tmp);
    let _ = std::fs::remove_dir_all(&tmp2);
}

#[tokio::test]
async fn m9_3c_local_bucket_eq_pruned_matches_full_scan_range_keeps() {
    let tmp = tmp_root("bucket");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());

    // east -> bucket 1; north -> bucket 0 (Iceberg murmur3).
    let east_b = 1i32;
    let north_b = 0i32;
    let east = built_region_part(
        "east-a.parquet",
        uri("east-a.parquet"),
        &[1, 2],
        "east",
        &[Some(1.0), Some(2.0)],
        BTreeMap::from([("bucket".to_owned(), east_b.to_string())]),
    );
    let north = built_region_part(
        "north-a.parquet",
        uri("north-a.parquet"),
        &[10, 11],
        "north",
        &[Some(3.0), Some(4.0)],
        BTreeMap::from([("bucket".to_owned(), north_b.to_string())]),
    );
    write_groups_table(
        &root,
        "bucket[4]",
        "bucket",
        2,
        region_schema_fields(),
        &[
            (PartSummary::I32(east_b), vec![east]),
            (PartSummary::I32(north_b), vec![north]),
        ],
    );

    let catalog = local_catalog(&tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let all = collect_rows_id_region(Arc::clone(&provider)).await;
    let baseline: Vec<i64> = all
        .iter()
        .filter(|(_, r)| r == "east")
        .map(|(id, _)| *id)
        .collect();

    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let pruned = collect_i64_col(
        Arc::clone(&provider),
        "SELECT id FROM t WHERE region = 'east' ORDER BY id",
    )
    .await;
    assert_eq!(pruned, baseline);
    let metrics = iceberg_provider(&provider).last_prune_metrics();
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );

    // bucket range predicate: must not prune; rows still match independent filter.
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let all = collect_rows_id_region(Arc::clone(&provider)).await;
    let baseline_range: Vec<i64> = all
        .iter()
        .filter(|(_, r)| r.as_str() > "a")
        .map(|(id, _)| *id)
        .collect();
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let got = collect_i64_col(
        Arc::clone(&provider),
        "SELECT id FROM t WHERE region > 'a' ORDER BY id",
    )
    .await;
    assert_eq!(got, baseline_range);
    let m = iceberg_provider(&provider).last_prune_metrics();
    assert_eq!(m.manifests_pruned, 0, "{m:?}");
    assert_eq!(m.files_pruned, 0, "{m:?}");

    // Type mismatch on bucket source: int lit on string column keeps all files.
    // Exercise prune via scan only — collecting would fail Arrow cast at execution.
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();
    let state = ctx.state();
    let _ = provider
        .scan(&state, None, &[col("region").eq(lit(1i64))], None)
        .await
        .unwrap();
    let m = iceberg_provider(&provider).last_prune_metrics();
    assert_eq!(m.manifests_pruned, 0, "{m:?}");
    assert_eq!(m.files_pruned, 0, "{m:?}");

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn m9_3c_local_day_year_month_hour_pruned_matches_full_scan() {
    // --- day ---
    let tmp = tmp_root("day");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());
    let d0 = 18276i32; // 2020-01-15
    let d1 = 18779i32; // 2021-06-01
    let f0 = built_date_part(
        "d0.parquet",
        uri("d0.parquet"),
        &[1, 2],
        "east",
        &[d0, d0],
        BTreeMap::from([("day".to_owned(), d0.to_string())]),
    );
    let f1 = built_date_part(
        "d1.parquet",
        uri("d1.parquet"),
        &[10, 11],
        "west",
        &[d1, d1],
        BTreeMap::from([("day".to_owned(), d1.to_string())]),
    );
    write_groups_table(
        &root,
        "day",
        "day",
        5,
        date_schema_fields(),
        &[
            (PartSummary::I32(d0), vec![f0]),
            (PartSummary::I32(d1), vec![f1]),
        ],
    );
    let catalog = local_catalog(&tmp, "iced").await;
    let provider = super::load_external_table(catalog.as_ref(), "iced", "ns", "t")
        .await
        .unwrap();
    let all = collect_rows_id_date(Arc::clone(&provider)).await;
    let baseline: Vec<i64> = all
        .iter()
        .filter(|(_, d)| *d == d0)
        .map(|(id, _)| *id)
        .collect();
    let provider = super::load_external_table(catalog.as_ref(), "iced", "ns", "t")
        .await
        .unwrap();
    let pruned = query_ids_with_filter(
        Arc::clone(&provider),
        col("event_date").eq(lit(datafusion::common::ScalarValue::Date32(Some(d0)))),
    )
    .await;
    assert_eq!(pruned, baseline);
    let metrics = iceberg_provider(&provider).last_prune_metrics();
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    let _ = std::fs::remove_dir_all(&tmp);

    // --- year ---
    let tmp = tmp_root("year");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());
    let y2020 = 50i32;
    let y2021 = 51i32;
    let f0 = built_date_part(
        "y0.parquet",
        uri("y0.parquet"),
        &[1, 2],
        "east",
        &[d0, d0],
        BTreeMap::from([("year".to_owned(), y2020.to_string())]),
    );
    let f1 = built_date_part(
        "y1.parquet",
        uri("y1.parquet"),
        &[10, 11],
        "west",
        &[d1, d1],
        BTreeMap::from([("year".to_owned(), y2021.to_string())]),
    );
    write_groups_table(
        &root,
        "year",
        "year",
        5,
        date_schema_fields(),
        &[
            (PartSummary::I32(y2020), vec![f0]),
            (PartSummary::I32(y2021), vec![f1]),
        ],
    );
    let catalog = local_catalog(&tmp, "icey").await;
    let provider = super::load_external_table(catalog.as_ref(), "icey", "ns", "t")
        .await
        .unwrap();
    let all = collect_rows_id_date(Arc::clone(&provider)).await;
    let baseline: Vec<i64> = all
        .iter()
        .filter(|(_, d)| *d >= 18628) // 2021-01-01
        .map(|(id, _)| *id)
        .collect();
    let provider = super::load_external_table(catalog.as_ref(), "icey", "ns", "t")
        .await
        .unwrap();
    let pruned = query_ids_with_filter(
        Arc::clone(&provider),
        col("event_date").gt_eq(lit(datafusion::common::ScalarValue::Date32(Some(18628)))),
    )
    .await;
    assert_eq!(pruned, baseline);
    let metrics = iceberg_provider(&provider).last_prune_metrics();
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    let _ = std::fs::remove_dir_all(&tmp);

    // --- month ---
    let tmp = tmp_root("month");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());
    let m0 = 600i32; // 2020-01
    let m1 = 617i32; // 2021-06
    let f0 = built_date_part(
        "mo0.parquet",
        uri("mo0.parquet"),
        &[1, 2],
        "east",
        &[d0, d0],
        BTreeMap::from([("month".to_owned(), m0.to_string())]),
    );
    let f1 = built_date_part(
        "mo1.parquet",
        uri("mo1.parquet"),
        &[10, 11],
        "west",
        &[d1, d1],
        BTreeMap::from([("month".to_owned(), m1.to_string())]),
    );
    write_groups_table(
        &root,
        "month",
        "month",
        5,
        date_schema_fields(),
        &[
            (PartSummary::I32(m0), vec![f0]),
            (PartSummary::I32(m1), vec![f1]),
        ],
    );
    let catalog = local_catalog(&tmp, "icem").await;
    let provider = super::load_external_table(catalog.as_ref(), "icem", "ns", "t")
        .await
        .unwrap();
    let all = collect_rows_id_date(Arc::clone(&provider)).await;
    let baseline: Vec<i64> = all
        .iter()
        .filter(|(_, d)| *d == d1)
        .map(|(id, _)| *id)
        .collect();
    let provider = super::load_external_table(catalog.as_ref(), "icem", "ns", "t")
        .await
        .unwrap();
    let pruned = query_ids_with_filter(
        Arc::clone(&provider),
        col("event_date").eq(lit(datafusion::common::ScalarValue::Date32(Some(d1)))),
    )
    .await;
    assert_eq!(pruned, baseline);
    let metrics = iceberg_provider(&provider).last_prune_metrics();
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    let _ = std::fs::remove_dir_all(&tmp);

    // --- hour ---
    let tmp = tmp_root("hour");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());
    let h1 = 1i32;
    let h2 = 2i32;
    let us1 = 3_600 * 1_000_000 + 1;
    let us2 = 2 * 3_600 * 1_000_000 + 1;
    let f0 = built_ts_part(
        "h1.parquet",
        uri("h1.parquet"),
        &[1, 2],
        "east",
        &[us1, us1],
        BTreeMap::from([("hour".to_owned(), h1.to_string())]),
    );
    let f1 = built_ts_part(
        "h2.parquet",
        uri("h2.parquet"),
        &[10, 11],
        "west",
        &[us2, us2],
        BTreeMap::from([("hour".to_owned(), h2.to_string())]),
    );
    write_groups_table(
        &root,
        "hour",
        "hour",
        6,
        ts_schema_fields(),
        &[
            (PartSummary::I32(h1), vec![f0]),
            (PartSummary::I32(h2), vec![f1]),
        ],
    );
    let catalog = local_catalog(&tmp, "iceh").await;
    let provider = super::load_external_table(catalog.as_ref(), "iceh", "ns", "t")
        .await
        .unwrap();
    let all = collect_rows_id_ts(Arc::clone(&provider)).await;
    let baseline: Vec<i64> = all
        .iter()
        .filter(|(_, ts)| *ts == us1)
        .map(|(id, _)| *id)
        .collect();
    let provider = super::load_external_table(catalog.as_ref(), "iceh", "ns", "t")
        .await
        .unwrap();
    let pruned = query_ids_with_filter(
        Arc::clone(&provider),
        col("event_ts").eq(lit(datafusion::common::ScalarValue::TimestampMicrosecond(
            Some(us1),
            None,
        ))),
    )
    .await;
    assert_eq!(pruned, baseline);
    let metrics = iceberg_provider(&provider).last_prune_metrics();
    assert!(
        metrics.manifests_pruned > 0 || metrics.files_pruned > 0,
        "{metrics:?}"
    );
    let _ = std::fs::remove_dir_all(&tmp);
}

/// Regression: bucket[N] on a uuid source column must not hash the Utf8
/// literal's string bytes (uuid hashes its 16 big-endian bytes), so both
/// `=` and `IN` keep every file and manifest.
#[tokio::test]
async fn m9_3c_local_bucket_uuid_source_keeps_files_and_manifests() {
    let tmp = tmp_root("bucket-uuid");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());

    // Spec vector f79c3e09-677c-4bbd-a479-3f349cb785e7: uuid-byte hash ->
    // bucket[4] = 0; UTF-8 string hash -> bucket[4] = 3.
    const UID: &str = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
    let a = built_region_part(
        "uuid-a.parquet",
        uri("uuid-a.parquet"),
        &[1, 2],
        UID,
        &[Some(1.0), Some(2.0)],
        BTreeMap::from([("bucket".to_owned(), "0".to_owned())]),
    );
    let b = built_region_part(
        "uuid-b.parquet",
        uri("uuid-b.parquet"),
        &[10, 11],
        UID,
        &[Some(3.0), Some(4.0)],
        BTreeMap::from([("bucket".to_owned(), "0".to_owned())]),
    );
    let schema_fields = r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "uuid"},
            {"id": 3, "name": "score", "required": false, "type": "double"}"#;
    // Two manifests, both in partition 0.
    write_groups_table(
        &root,
        "bucket[4]",
        "bucket",
        2,
        schema_fields,
        &[
            (PartSummary::I32(0), vec![a]),
            (PartSummary::I32(0), vec![b]),
        ],
    );

    let catalog = local_catalog(&tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let all = collect_i64_col(Arc::clone(&provider), "SELECT id FROM t ORDER BY id").await;
    assert_eq!(all, vec![1, 2, 10, 11]);

    // Independent baseline: unpruned full scan filtered in-process.
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let baseline: Vec<i64> = collect_rows_id_region(Arc::clone(&provider))
        .await
        .iter()
        .filter(|(_, r)| r == UID)
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(baseline, vec![1, 2, 10, 11]);

    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let got = collect_i64_col(
        Arc::clone(&provider),
        &format!("SELECT id FROM t WHERE region = '{UID}' ORDER BY id"),
    )
    .await;
    assert_eq!(got, baseline);
    let m = iceberg_provider(&provider).last_prune_metrics();
    assert_eq!(m.manifests_pruned, 0, "{m:?}");
    assert_eq!(m.files_pruned, 0, "{m:?}");

    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let got = collect_i64_col(
        Arc::clone(&provider),
        &format!("SELECT id FROM t WHERE region IN ('{UID}') ORDER BY id"),
    )
    .await;
    assert_eq!(got, baseline);
    let m = iceberg_provider(&provider).last_prune_metrics();
    assert_eq!(m.manifests_pruned, 0, "{m:?}");
    assert_eq!(m.files_pruned, 0, "{m:?}");

    // Direct scan filters: Utf8 equality and IN list.
    for filter in [
        col("region").eq(lit(UID)),
        col("region").in_list(vec![lit(UID)], false),
    ] {
        let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(&provider)).unwrap();
        let state = ctx.state();
        let _ = provider.scan(&state, None, &[filter], None).await.unwrap();
        let m = iceberg_provider(&provider).last_prune_metrics();
        assert_eq!(m.manifests_pruned, 0, "{m:?}");
        assert_eq!(m.files_pruned, 0, "{m:?}");
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

fn parquet_decimal(ids: &[i64], unscaled: i128) -> Vec<u8> {
    use datafusion::arrow::array::Decimal128Array;
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("region", DataType::Decimal128(10, 0), false, 2),
        fid("score", DataType::Float64, true, 3),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(
                Decimal128Array::from(vec![unscaled; ids.len()])
                    .with_precision_and_scale(10, 0)
                    .unwrap(),
            ),
            Arc::new(Float64Array::from(vec![Some(1.0); ids.len()])),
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

/// Regression: bucket[N] on a decimal source column. An Int64 literal arriving
/// through `TableProvider::scan` must not be hashed as long, and a Decimal128
/// literal is kept too until the canonical decimal hash is implemented.
#[tokio::test]
async fn m9_3c_local_bucket_decimal_source_keeps_files_and_manifests() {
    let tmp = tmp_root("bucket-decimal");
    let _ = std::fs::remove_dir_all(&tmp);
    let root = tmp.join("ns").join("t");
    let data = root.join("data");
    std::fs::create_dir_all(&data).unwrap();
    let uri = |name: &str| format!("file://{}", data.join(name).display());

    // decimal(10,0) value 1 -> bucket[4] = 3; hashing 1 as long -> bucket[4] = 0.
    let mut files = Vec::new();
    for (name, ids) in [("dec-a.parquet", [1i64, 2]), ("dec-b.parquet", [10, 11])] {
        let mut f = built(name, uri(name), &ids, "1", &[Some(1.0), Some(1.0)]);
        f.bytes = parquet_decimal(&ids, 1);
        f.entry.file_size_in_bytes = f.bytes.len() as i64;
        f.entry.partition = BTreeMap::from([("bucket".to_owned(), "3".to_owned())]);
        // Column stats must use the decimal bound encoding (big-endian
        // unscaled value), otherwise stats pruning would drop the files.
        f.entry.lower_bounds.insert(REGION, vec![1]);
        f.entry.upper_bounds.insert(REGION, vec![1]);
        files.push(f);
    }
    let b = files.pop().unwrap();
    let a = files.pop().unwrap();
    let schema_fields = r#"{"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": {"type": "decimal", "precision": 10, "scale": 0}},
            {"id": 3, "name": "score", "required": false, "type": "double"}"#;
    write_groups_table(
        &root,
        "bucket[4]",
        "bucket",
        2,
        schema_fields,
        &[
            (PartSummary::I32(3), vec![a]),
            (PartSummary::I32(3), vec![b]),
        ],
    );

    let catalog = local_catalog(&tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let all = collect_i64_col(Arc::clone(&provider), "SELECT id FROM t ORDER BY id").await;
    assert_eq!(all, vec![1, 2, 10, 11]);

    use datafusion::common::ScalarValue;
    let dec = ScalarValue::Decimal128(Some(1), 10, 0);
    let filters = [
        col("region").eq(lit(1i64)),
        col("region").eq(lit(1i32)),
        col("region").in_list(vec![lit(1i64)], false),
        col("region").eq(lit(dec.clone())),
        col("region").in_list(vec![lit(dec.clone())], false),
    ];
    for filter in filters {
        let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
            .await
            .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::clone(&provider)).unwrap();
        let state = ctx.state();
        let _ = provider
            .scan(&state, None, std::slice::from_ref(&filter), None)
            .await
            .unwrap();
        let m = iceberg_provider(&provider).last_prune_metrics();
        assert_eq!(m.manifests_pruned, 0, "{filter:?} {m:?}");
        assert_eq!(m.files_pruned, 0, "{filter:?} {m:?}");
    }

    // SQL path result stays correct (planned as Decimal128).
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    let got = collect_i64_col(
        Arc::clone(&provider),
        "SELECT id FROM t WHERE region = 1 ORDER BY id",
    )
    .await;
    assert_eq!(got, vec![1, 2, 10, 11]);

    let _ = std::fs::remove_dir_all(&tmp);
}

/// 测试夹具：构造带 `PARQUET:field_id` 的字段（M9-4A 起不带 field id 且无 name mapping 的文件返回 Unsupported）。
fn fid(
    name: &str,
    dt: datafusion::arrow::datatypes::DataType,
    nullable: bool,
    id: i32,
) -> datafusion::arrow::datatypes::Field {
    let mut meta = std::collections::HashMap::new();
    meta.insert("PARQUET:field_id".to_owned(), id.to_string());
    datafusion::arrow::datatypes::Field::new(name, dt, nullable).with_metadata(meta)
}
