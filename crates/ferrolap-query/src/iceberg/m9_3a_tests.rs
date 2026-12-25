//! M9-3A: Iceberg v2 delete-file read-time merge (positional + equality).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Decimal128Array, Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{col, lit};
use datafusion::prelude::SessionContext;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use ferrolap_common::ErrorKind;
use parquet::arrow::ArrowWriter;

use super::stats::prune_files;
use super::{
    DataFileContent, DataFileEntry, IcebergFileFormat, ManifestContent, ManifestEntryWrite,
    ManifestFileEntry, parse_metadata_json, write_manifest_avro, write_manifest_list_avro,
};

fn uri(path: &Path) -> String {
    format!("file://{}", path.display())
}

fn write_parquet(path: &Path, batch: &RecordBatch) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn data_batch(ids: &[i64], names: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("name", DataType::Utf8, true, 2),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(names.to_vec())),
        ],
    )
    .unwrap()
}

fn position_delete_batch(paths_and_pos: &[(&str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        fid("file_path", DataType::Utf8, false, 2147483546),
        fid("pos", DataType::Int64, false, 2147483545),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                paths_and_pos.iter().map(|(p, _)| *p).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                paths_and_pos.iter().map(|(_, p)| *p).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn equality_delete_batch(ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![fid("id", DataType::Int64, false, 1)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
}

fn metadata_json(location: &str, manifest_list: &str) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "location": "{location}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "name", "required": false, "type": "string"}}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{"spec-id": 0, "fields": []}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{manifest_list}", "schema-id": 0}}]
        }}"#
    )
}

fn data_entry(path: &str, records: i64, seq: i64) -> DataFileEntry {
    DataFileEntry {
        content: DataFileContent::Data,
        file_path: path.to_owned(),
        file_format: IcebergFileFormat::Parquet,
        record_count: records,
        file_size_in_bytes: 1,
        sequence_number: seq,
        equality_ids: Vec::new(),
        partition: BTreeMap::new(),
        lower_bounds: BTreeMap::new(),
        upper_bounds: BTreeMap::new(),
        value_counts: BTreeMap::new(),
        null_value_counts: BTreeMap::new(),
    }
}

fn pos_entry(path: &str, seq: i64) -> DataFileEntry {
    let mut e = data_entry(path, 1, seq);
    e.content = DataFileContent::PositionDeletes;
    e
}

fn eq_entry(path: &str, seq: i64, equality_ids: Vec<i32>) -> DataFileEntry {
    let mut e = data_entry(path, 1, seq);
    e.content = DataFileContent::EqualityDeletes;
    e.equality_ids = equality_ids;
    e
}

fn manifest_file(path: &str, content: ManifestContent, seq: i64) -> ManifestFileEntry {
    ManifestFileEntry {
        manifest_path: path.to_owned(),
        manifest_length: 1,
        partition_spec_id: 0,
        content,
        sequence_number: seq,
        min_sequence_number: seq,
        added_snapshot_id: None,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        partitions: Vec::new(),
    }
}

struct TableFixture {
    tmp: PathBuf,
    root: PathBuf,
}

impl TableFixture {
    fn new(name: &str) -> Self {
        let tmp = std::env::temp_dir().join(format!("m9-3a-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        let root = tmp.join("ns").join("t");
        fs::create_dir_all(root.join("data")).unwrap();
        fs::create_dir_all(root.join("metadata")).unwrap();
        Self { tmp, root }
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.root.join(rel)
    }
}

impl Drop for TableFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.tmp);
    }
}

async fn catalog_for(warehouse: &Path, name: &str) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    properties.insert("warehouse".to_owned(), warehouse.display().to_string());
    catalog
        .create_external_catalog(name, ExternalCatalogKind::IcebergFilesystem, properties)
        .await
        .unwrap();
    catalog
}

async fn ids_of(provider: Arc<dyn TableProvider>, sql: &str) -> Vec<i64> {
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

async fn colnames_of(provider: Arc<dyn TableProvider>, sql: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    ctx.register_table("t", provider).unwrap();
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_owned())
        .collect()
}

fn finish_table(
    fx: &TableFixture,
    data_manifest_entries: &[ManifestEntryWrite],
    delete_manifest_entries: &[ManifestEntryWrite],
    data_seq: i64,
    delete_seq: i64,
) {
    let data_manifest = write_manifest_avro(data_manifest_entries).unwrap();
    let data_manifest_path = fx.path("metadata/data.avro");
    fs::write(&data_manifest_path, &data_manifest).unwrap();

    let mut manifests = vec![manifest_file(
        &uri(&data_manifest_path),
        ManifestContent::Data,
        data_seq,
    )];
    manifests[0].manifest_length = data_manifest.len() as i64;

    if !delete_manifest_entries.is_empty() {
        let del_manifest = write_manifest_avro(delete_manifest_entries).unwrap();
        let del_manifest_path = fx.path("metadata/deletes.avro");
        fs::write(&del_manifest_path, &del_manifest).unwrap();
        let mut m = manifest_file(
            &uri(&del_manifest_path),
            ManifestContent::Deletes,
            delete_seq,
        );
        m.manifest_length = del_manifest.len() as i64;
        manifests.push(m);
    }

    let list = write_manifest_list_avro(&manifests).unwrap();
    let list_path = fx.path("metadata/snap-list.avro");
    fs::write(&list_path, &list).unwrap();
    fs::write(
        fx.path("metadata/v1.metadata.json"),
        metadata_json(&uri(&fx.root), &uri(&list_path)),
    )
    .unwrap();
}

#[tokio::test]
async fn m9_3a_positional_deletes_filter_rows() {
    let fx = TableFixture::new("pos");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[1, 2, 3], &["a", "b", "c"]));
    let data_uri = uri(&data_path);

    let pos_path = fx.path("data/pos-del.parquet");
    write_parquet(
        &pos_path,
        &position_delete_batch(&[(&data_uri, 1), (&data_uri, 2)]),
    );

    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&data_uri, 3, 1),
        }],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: pos_entry(&uri(&pos_path), 2),
        }],
        1,
        2,
    );

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(Arc::clone(&provider), "SELECT id FROM t ORDER BY id").await,
        vec![1]
    );
}

#[tokio::test]
async fn m9_3a_equality_deletes_filter_rows() {
    let fx = TableFixture::new("eq");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[10, 20, 30], &["x", "y", "z"]));
    let eq_path = fx.path("data/eq-del.parquet");
    write_parquet(&eq_path, &equality_delete_batch(&[20, 30]));

    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&uri(&data_path), 3, 1),
        }],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: eq_entry(&uri(&eq_path), 2, vec![1]),
        }],
        1,
        2,
    );

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(provider, "SELECT id FROM t ORDER BY id").await,
        vec![10]
    );
}

#[tokio::test]
async fn m9_3a_equality_projection_missing_columns_and_star() {
    let fx = TableFixture::new("eq-proj");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[1, 2, 3], &["a", "b", "c"]));
    let eq_path = fx.path("data/eq-del.parquet");
    write_parquet(&eq_path, &equality_delete_batch(&[2]));

    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&uri(&data_path), 3, 1),
        }],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: eq_entry(&uri(&eq_path), 2, vec![1]),
        }],
        1,
        2,
    );

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();

    // Projection omits equality column id entirely.
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::clone(&provider)).unwrap();
    let batches = ctx
        .sql("SELECT name FROM t ORDER BY name")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut names = Vec::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 1);
        let arr = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        names.extend(arr.iter().map(|v| v.unwrap().to_owned()));
    }
    assert_eq!(names, vec!["a".to_owned(), "c".to_owned()]);

    assert_eq!(
        colnames_of(Arc::clone(&provider), "SELECT * FROM t").await,
        vec!["id".to_owned(), "name".to_owned()]
    );
    assert_eq!(
        ids_of(Arc::clone(&provider), "SELECT id FROM t ORDER BY id").await,
        vec![1, 3]
    );
}

#[tokio::test]
async fn m9_3a_insert_into_internal_select_projection() {
    let fx = TableFixture::new("insert");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[1, 2, 3], &["a", "b", "c"]));
    let eq_path = fx.path("data/eq-del.parquet");
    write_parquet(&eq_path, &equality_delete_batch(&[1, 3]));

    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&uri(&data_path), 3, 1),
        }],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: eq_entry(&uri(&eq_path), 2, vec![1]),
        }],
        1,
        2,
    );

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("ice_t", provider).unwrap();
    let dest_schema = Arc::new(Schema::new(vec![fid("name", DataType::Utf8, true, 2)]));
    let dest = MemTable::try_new(dest_schema, vec![vec![]]).unwrap();
    ctx.register_table("dest", Arc::new(dest)).unwrap();
    ctx.sql("INSERT INTO dest SELECT name FROM ice_t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT name FROM dest ORDER BY name")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_columns(), 1);
    let arr = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        arr.iter().map(|v| v.unwrap()).collect::<Vec<_>>(),
        vec!["b"]
    );
}

#[tokio::test]
async fn m9_3a_sequence_number_late_applies_early_does_not() {
    let fx = TableFixture::new("seq");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[1, 2], &["a", "b"]));
    let data_uri = uri(&data_path);

    let early_pos = fx.path("data/pos-early.parquet");
    write_parquet(
        &early_pos,
        &position_delete_batch(&[(&data_uri, 0), (&data_uri, 1)]),
    );
    let late_pos = fx.path("data/pos-late.parquet");
    write_parquet(&late_pos, &position_delete_batch(&[(&data_uri, 0)]));

    let data_manifest = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(2),
        file: data_entry(&data_uri, 2, 2),
    }])
    .unwrap();
    let data_manifest_path = fx.path("metadata/data.avro");
    fs::write(&data_manifest_path, &data_manifest).unwrap();

    let del_manifest = write_manifest_avro(&[
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: pos_entry(&uri(&early_pos), 1),
        },
        ManifestEntryWrite {
            status: 1,
            sequence_number: Some(3),
            file: pos_entry(&uri(&late_pos), 3),
        },
    ])
    .unwrap();
    let del_manifest_path = fx.path("metadata/deletes.avro");
    fs::write(&del_manifest_path, &del_manifest).unwrap();

    let manifests = vec![
        {
            let mut m = manifest_file(&uri(&data_manifest_path), ManifestContent::Data, 2);
            m.manifest_length = data_manifest.len() as i64;
            m
        },
        {
            let mut m = manifest_file(&uri(&del_manifest_path), ManifestContent::Deletes, 3);
            m.manifest_length = del_manifest.len() as i64;
            m
        },
    ];
    let list = write_manifest_list_avro(&manifests).unwrap();
    let list_path = fx.path("metadata/snap-list.avro");
    fs::write(&list_path, &list).unwrap();
    fs::write(
        fx.path("metadata/v1.metadata.json"),
        metadata_json(&uri(&fx.root), &uri(&list_path)),
    )
    .unwrap();

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(provider, "SELECT id FROM t ORDER BY id").await,
        vec![2]
    );
}

#[tokio::test]
async fn m9_3a_cross_data_file_positional_deletes() {
    let fx = TableFixture::new("multi");
    let d0 = fx.path("data/p0.parquet");
    let d1 = fx.path("data/p1.parquet");
    write_parquet(&d0, &data_batch(&[1, 2], &["a", "b"]));
    write_parquet(&d1, &data_batch(&[3, 4], &["c", "d"]));
    let u0 = uri(&d0);
    let u1 = uri(&d1);
    let pos = fx.path("data/pos.parquet");
    write_parquet(&pos, &position_delete_batch(&[(&u0, 1), (&u1, 0)]));

    finish_table(
        &fx,
        &[
            ManifestEntryWrite {
                status: 1,
                sequence_number: Some(1),
                file: data_entry(&u0, 2, 1),
            },
            ManifestEntryWrite {
                status: 1,
                sequence_number: Some(1),
                file: data_entry(&u1, 2, 1),
            },
        ],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: pos_entry(&uri(&pos), 2),
        }],
        1,
        2,
    );

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(provider, "SELECT id FROM t ORDER BY id").await,
        vec![1, 4]
    );
}

#[tokio::test]
async fn m9_3a_no_delete_files_zero_regression() {
    let fx = TableFixture::new("none");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[7, 8], &["p", "q"]));
    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&uri(&data_path), 2, 1),
        }],
        &[],
        1,
        1,
    );
    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();
    assert_eq!(
        ids_of(provider, "SELECT id FROM t ORDER BY id").await,
        vec![7, 8]
    );
}

#[test]
fn m9_3a_delete_manifest_not_pruned_by_partition_predicate() {
    let metadata = parse_metadata_json(
        br#"{
          "format-version": 2,
          "location": "file:///tmp/t",
          "current-schema-id": 0,
          "schemas": [{"schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "region", "required": true, "type": "string"}
          ]}],
          "default-spec-id": 0,
          "partition-specs": [{
            "spec-id": 0,
            "fields": [{"source-id": 2, "field-id": 1000, "name": "region", "transform": "identity"}]
          }],
          "current-snapshot-id": 10,
          "snapshots": [{"snapshot-id": 10, "manifest-list": "x", "schema-id": 0}]
        }"#,
    )
    .unwrap();

    let mut data_manifest = manifest_file("m-east", ManifestContent::Data, 1);
    data_manifest.partitions = vec![super::PartitionFieldSummary {
        contains_null: false,
        contains_nan: Some(false),
        lower_bound: Some(b"east".to_vec()),
        upper_bound: Some(b"east".to_vec()),
    }];
    let mut delete_manifest = manifest_file("m-del", ManifestContent::Deletes, 2);
    // Summaries that would contradict region='east' if this were a data manifest.
    delete_manifest.partitions = vec![super::PartitionFieldSummary {
        contains_null: false,
        contains_nan: Some(false),
        lower_bound: Some(b"west".to_vec()),
        upper_bound: Some(b"west".to_vec()),
    }];

    let mut east = data_entry("east.parquet", 2, 1);
    east.partition = BTreeMap::from([("region".to_owned(), "east".to_owned())]);
    let mut del = pos_entry("del.parquet", 2);
    del.partition = BTreeMap::from([("region".to_owned(), "west".to_owned())]);

    let mut files = BTreeMap::new();
    files.insert("m-east".to_owned(), vec![east]);
    files.insert("m-del".to_owned(), vec![del]);

    let filters = vec![col("region").eq(lit("east"))];
    let pruned = prune_files(
        &metadata,
        &[data_manifest, delete_manifest],
        &files,
        &filters,
    )
    .unwrap();
    assert_eq!(pruned.data_files.len(), 1);
    assert_eq!(pruned.delete_files.len(), 1);
    assert_eq!(pruned.metrics.manifests_pruned, 0);
}

#[tokio::test]
async fn m9_3a_rejects_non_parquet_delete_file() {
    let fx = TableFixture::new("nonpq");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[1], &["a"]));
    let bad = fx.path("data/bad-del.avro");
    fs::write(&bad, b"not-parquet").unwrap();

    let mut del = pos_entry(&uri(&bad), 2);
    del.file_format = IcebergFileFormat::Other;

    let data_manifest = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(1),
        file: data_entry(&uri(&data_path), 1, 1),
    }])
    .unwrap();
    // Craft delete manifest JSON path via Memory? Avro writer will encode Other.
    // Directly call plan via load: write avro with Other format.
    let del_manifest = write_manifest_avro(&[ManifestEntryWrite {
        status: 1,
        sequence_number: Some(2),
        file: del,
    }]);
    // write_manifest_avro may still write; reader rejects non-parquet.
    let del_manifest = del_manifest.unwrap();
    let data_manifest_path = fx.path("metadata/data.avro");
    fs::write(&data_manifest_path, &data_manifest).unwrap();
    let del_manifest_path = fx.path("metadata/deletes.avro");
    fs::write(&del_manifest_path, &del_manifest).unwrap();
    let manifests = vec![
        {
            let mut m = manifest_file(&uri(&data_manifest_path), ManifestContent::Data, 1);
            m.manifest_length = data_manifest.len() as i64;
            m
        },
        {
            let mut m = manifest_file(&uri(&del_manifest_path), ManifestContent::Deletes, 2);
            m.manifest_length = del_manifest.len() as i64;
            m
        },
    ];
    let list = write_manifest_list_avro(&manifests).unwrap();
    let list_path = fx.path("metadata/snap-list.avro");
    fs::write(&list_path, &list).unwrap();
    fs::write(
        fx.path("metadata/v1.metadata.json"),
        metadata_json(&uri(&fx.root), &uri(&list_path)),
    )
    .unwrap();

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let err = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .expect_err("non-parquet delete must be rejected");
    assert_eq!(err.kind(), &ErrorKind::Unsupported);
}

#[tokio::test]
async fn m9_3a_positional_deletes_insert_into_internal_select() {
    let fx = TableFixture::new("pos-insert");
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(&data_path, &data_batch(&[1, 2, 3], &["a", "b", "c"]));
    let data_uri = uri(&data_path);
    let pos_path = fx.path("data/pos-del.parquet");
    write_parquet(
        &pos_path,
        &position_delete_batch(&[(&data_uri, 1), (&data_uri, 2)]),
    );

    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&data_uri, 3, 1),
        }],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: pos_entry(&uri(&pos_path), 2),
        }],
        1,
        2,
    );

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("ice_t", provider).unwrap();
    let dest_schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, true, 1),
        fid("name", DataType::Utf8, true, 2),
    ]));
    let dest = MemTable::try_new(Arc::clone(&dest_schema), vec![vec![]]).unwrap();
    ctx.register_table("dest", Arc::new(dest)).unwrap();
    ctx.sql("INSERT INTO dest SELECT id, name FROM ice_t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT id, name FROM dest ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_columns(), 2);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let names = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.iter().map(|v| v.unwrap()).collect::<Vec<_>>(), vec![1]);
    assert_eq!(
        names.iter().map(|v| v.unwrap()).collect::<Vec<_>>(),
        vec!["a"]
    );
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 1);
}

fn decimal_metadata_json(location: &str, manifest_list: &str) -> String {
    format!(
        r#"{{
          "format-version": 2,
          "location": "{location}",
          "current-schema-id": 0,
          "schemas": [{{"schema-id": 0, "fields": [
            {{"id": 1, "name": "id", "required": true, "type": "long"}},
            {{"id": 2, "name": "amount", "required": false, "type": {{"type": "decimal", "precision": 10, "scale": 2}}}}
          ]}}],
          "default-spec-id": 0,
          "partition-specs": [{{"spec-id": 0, "fields": []}}],
          "current-snapshot-id": 10,
          "snapshots": [{{"snapshot-id": 10, "manifest-list": "{manifest_list}", "schema-id": 0}}]
        }}"#
    )
}

fn decimal_batch(ids: &[i64], amounts: &[i128]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("amount", DataType::Decimal128(10, 2), true, 2),
    ]));
    let amount = Decimal128Array::from(amounts.to_vec())
        .with_precision_and_scale(10, 2)
        .unwrap();
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(ids.to_vec())), Arc::new(amount)],
    )
    .unwrap()
}

fn decimal_equality_delete_batch(amounts: &[i128]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![fid(
        "amount",
        DataType::Decimal128(10, 2),
        true,
        2,
    )]));
    let amount = Decimal128Array::from(amounts.to_vec())
        .with_precision_and_scale(10, 2)
        .unwrap();
    RecordBatch::try_new(schema, vec![Arc::new(amount)]).unwrap()
}

#[tokio::test]
async fn m9_3a_decimal_equality_delete_filters_rows() {
    let fx = TableFixture::new("eq-decimal");
    // amount values: 10.00, 20.50, -3.25, 20.50
    let data_path = fx.path("data/part-0.parquet");
    write_parquet(
        &data_path,
        &decimal_batch(&[1, 2, 3, 4], &[1000, 2050, -325, 2050]),
    );
    let eq_path = fx.path("data/eq-del.parquet");
    write_parquet(&eq_path, &decimal_equality_delete_batch(&[2050, -325]));

    finish_table(
        &fx,
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(1),
            file: data_entry(&uri(&data_path), 4, 1),
        }],
        &[ManifestEntryWrite {
            status: 1,
            sequence_number: Some(2),
            file: eq_entry(&uri(&eq_path), 2, vec![2]),
        }],
        1,
        2,
    );
    // Replace metadata with the decimal schema.
    fs::write(
        fx.path("metadata/v1.metadata.json"),
        decimal_metadata_json(&uri(&fx.root), &uri(&fx.path("metadata/snap-list.avro"))),
    )
    .unwrap();

    let catalog = catalog_for(&fx.tmp, "ice").await;
    let provider = super::load_external_table(catalog.as_ref(), "ice", "ns", "t")
        .await
        .expect("decimal equality delete must be supported");
    assert_eq!(
        ids_of(Arc::clone(&provider), "SELECT id FROM t ORDER BY id").await,
        vec![1]
    );
    // Projection that omits the decimal equality column still merges.
    assert_eq!(
        ids_of(provider, "SELECT id FROM t WHERE id > 0 ORDER BY id").await,
        vec![1]
    );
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
