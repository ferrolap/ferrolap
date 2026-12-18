//! Warehouse sandbox escape rejection tests (M9-1A review fix B2).

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, MemMetaStore, MetaCatalogStore};
use parquet::arrow::ArrowWriter;

fn write_parquet(path: &Path) {
    let schema = Arc::new(Schema::new(vec![
        fid("id", DataType::Int64, false, 1),
        fid("name", DataType::Utf8, true, 2),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// Paths (as written into the metadata / manifests) of one table.
struct TableFiles {
    manifest_list: String,
    manifest: String,
    data: String,
}

fn uri(path: &Path) -> String {
    format!("file://{}", path.display())
}

/// Write \`root/metadata/*\` pointing at the given manifest list / manifest / data paths.
fn write_table(root: &Path, files: &TableFiles) {
    let metadata_dir = root.join("metadata");
    fs::create_dir_all(&metadata_dir).unwrap();
    fs::write(
        metadata_dir.join("snap.manifest.json"),
        format!(
            r#"{{"files":[{{"content":"data","file_path":"{}","file_format":"parquet","record_count":3,"file_size_in_bytes":1}}]}}"#,
            files.data
        ),
    )
    .unwrap();
    fs::write(
        metadata_dir.join("snap.manifest-list.json"),
        format!(
            r#"{{"manifests":[{{"manifest_path":"{}","content":"data"}}]}}"#,
            files.manifest
        ),
    )
    .unwrap();
    fs::write(
        metadata_dir.join("v1.metadata.json"),
        format!(
            r#"{{
              "format-version": 2,
              "location": "{}",
              "current-schema-id": 0,
              "schemas": [{{"schema-id": 0, "fields": [
                {{"id": 1, "name": "id", "required": true, "type": "long"}},
                {{"id": 2, "name": "name", "required": false, "type": "string"}}
              ]}}],
              "current-snapshot-id": 10,
              "snapshots": [{{"snapshot-id": 10, "manifest-list": "{}", "schema-id": 0}}]
            }}"#,
            uri(root),
            files.manifest_list
        ),
    )
    .unwrap();
}

async fn catalog_with_warehouse(warehouse: &Path) -> Arc<dyn CatalogStore> {
    let catalog: Arc<dyn CatalogStore> =
        Arc::new(MetaCatalogStore::new(Arc::new(MemMetaStore::new())));
    let mut properties = std::collections::BTreeMap::new();
    properties.insert("type".to_owned(), "iceberg_filesystem".to_owned());
    properties.insert("warehouse".to_owned(), warehouse.display().to_string());
    catalog
        .create_external_catalog("ice", ExternalCatalogKind::IcebergFilesystem, properties)
        .await
        .unwrap();
    catalog
}

struct Fixture {
    tmp: PathBuf,
    warehouse: PathBuf,
    outside_table: PathBuf,
}

/// \`tmp/wh/ns/t\` is a valid table; \`tmp/outside\` holds a full copy of the table
/// plus loose manifest / data files outside the warehouse.
fn fixture(name: &str) -> Fixture {
    let tmp = std::env::temp_dir().join(format!("m9-1a-sandbox-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let warehouse = tmp.join("wh");
    let table = warehouse.join("ns").join("t");
    let data = table.join("data").join("part.parquet");
    write_parquet(&data);
    let metadata = table.join("metadata");
    write_table(
        &table,
        &TableFiles {
            manifest_list: uri(&metadata.join("snap.manifest-list.json")),
            manifest: uri(&metadata.join("snap.manifest.json")),
            data: uri(&data),
        },
    );
    let outside_table = tmp.join("outside").join("t");
    let outside_data = outside_table.join("data").join("part.parquet");
    write_parquet(&outside_data);
    let outside_metadata = outside_table.join("metadata");
    write_table(
        &outside_table,
        &TableFiles {
            manifest_list: uri(&outside_metadata.join("snap.manifest-list.json")),
            manifest: uri(&outside_metadata.join("snap.manifest.json")),
            data: uri(&outside_data),
        },
    );
    Fixture {
        tmp,
        warehouse,
        outside_table,
    }
}

async fn load(
    catalog: &dyn CatalogStore,
    namespace: &str,
    table: &str,
) -> ferrolap_common::Result<()> {
    crate::iceberg::load_filesystem_table(catalog, "ice", namespace, table)
        .await
        .map(|_| ())
}

#[tokio::test]
async fn sandbox_allows_table_inside_warehouse() {
    let fx = fixture("ok");
    let catalog = catalog_with_warehouse(&fx.warehouse).await;
    load(catalog.as_ref(), "ns", "t").await.unwrap();
    let _ = fs::remove_dir_all(&fx.tmp);
}

#[tokio::test]
async fn sandbox_rejects_namespace_and_table_traversal() {
    let fx = fixture("segments");
    let catalog = catalog_with_warehouse(&fx.warehouse).await;
    // warehouse/../outside/t would be tmp/outside/t.
    for (ns, table) in [
        ("..", "outside"),
        ("../outside", "t"),
        ("ns", ".."),
        ("ns", "../../outside/t"),
        ("ns\\..", "t"),
        ("", "t"),
    ] {
        let error = load(catalog.as_ref(), ns, table).await.unwrap_err();
        assert!(
            error.to_string().contains("invalid Iceberg"),
            "{ns:?}/{table:?}: {error}"
        );
    }
    let _ = fs::remove_dir_all(&fx.tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_rejects_namespace_symlink_escaping_warehouse() {
    let fx = fixture("ns-link");
    std::os::unix::fs::symlink(fx.tmp.join("outside"), fx.warehouse.join("linked")).unwrap();
    let catalog = catalog_with_warehouse(&fx.warehouse).await;
    let error = load(catalog.as_ref(), "linked", "t").await.unwrap_err();
    assert!(
        error.to_string().contains("outside the warehouse"),
        "{error}"
    );
    let _ = fs::remove_dir_all(&fx.tmp);
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_rejects_metadata_symlink_escaping_warehouse() {
    let fx = fixture("meta-link");
    let metadata = fx.warehouse.join("ns/t/metadata/v1.metadata.json");
    fs::remove_file(&metadata).unwrap();
    std::os::unix::fs::symlink(
        fx.outside_table.join("metadata/v1.metadata.json"),
        &metadata,
    )
    .unwrap();
    let catalog = catalog_with_warehouse(&fx.warehouse).await;
    let error = load(catalog.as_ref(), "ns", "t").await.unwrap_err();
    assert!(
        error.to_string().contains("outside the warehouse"),
        "{error}"
    );
    let _ = fs::remove_dir_all(&fx.tmp);
}

async fn rewrite_and_expect_rejected(name: &str, edit: impl Fn(&Fixture, &mut TableFiles)) {
    let fx = fixture(name);
    let table = fx.warehouse.join("ns/t");
    let metadata = table.join("metadata");
    let mut files = TableFiles {
        manifest_list: uri(&metadata.join("snap.manifest-list.json")),
        manifest: uri(&metadata.join("snap.manifest.json")),
        data: uri(&table.join("data/part.parquet")),
    };
    edit(&fx, &mut files);
    write_table(&table, &files);
    let catalog = catalog_with_warehouse(&fx.warehouse).await;
    let error = load(catalog.as_ref(), "ns", "t").await.unwrap_err();
    assert!(
        error.to_string().contains("outside the warehouse")
            || error.to_string().contains("contains '..'"),
        "{name}: {error}"
    );
    let _ = fs::remove_dir_all(&fx.tmp);
}

#[tokio::test]
async fn sandbox_rejects_manifest_list_outside_warehouse() {
    rewrite_and_expect_rejected("ml-abs", |fx, files| {
        files.manifest_list = uri(&fx.outside_table.join("metadata/snap.manifest-list.json"));
    })
    .await;
    rewrite_and_expect_rejected("ml-plain-abs", |fx, files| {
        files.manifest_list = fx
            .outside_table
            .join("metadata/snap.manifest-list.json")
            .display()
            .to_string();
    })
    .await;
    rewrite_and_expect_rejected("ml-dotdot", |_, files| {
        files.manifest_list = "../../../../outside/t/metadata/snap.manifest-list.json".to_owned();
    })
    .await;
}

#[tokio::test]
async fn sandbox_rejects_manifest_outside_warehouse() {
    rewrite_and_expect_rejected("m-abs", |fx, files| {
        files.manifest = uri(&fx.outside_table.join("metadata/snap.manifest.json"));
    })
    .await;
    rewrite_and_expect_rejected("m-dotdot", |_, files| {
        files.manifest = "../../../../outside/t/metadata/snap.manifest.json".to_owned();
    })
    .await;
}

#[tokio::test]
async fn sandbox_rejects_data_file_outside_warehouse() {
    rewrite_and_expect_rejected("d-abs", |fx, files| {
        files.data = uri(&fx.outside_table.join("data/part.parquet"));
    })
    .await;
    rewrite_and_expect_rejected("d-plain-abs", |fx, files| {
        files.data = fx
            .outside_table
            .join("data/part.parquet")
            .display()
            .to_string();
    })
    .await;
    rewrite_and_expect_rejected("d-dotdot", |_, files| {
        files.data = "../../../outside/t/data/part.parquet".to_owned();
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn sandbox_rejects_data_file_symlink_escaping_warehouse() {
    rewrite_and_expect_rejected("d-link", |fx, files| {
        let link = fx.warehouse.join("ns/t/data/link.parquet");
        std::os::unix::fs::symlink(fx.outside_table.join("data/part.parquet"), &link).unwrap();
        files.data = uri(&link);
    })
    .await;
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
