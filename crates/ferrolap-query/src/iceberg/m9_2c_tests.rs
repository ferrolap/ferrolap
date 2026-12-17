//! M9-2C: version-hint selection, cache DROP clear, REST warehouse validation.

use std::collections::BTreeMap;
use std::fs;

use ferrolap_catalog::{ExternalCatalogKind, ExternalCatalogMeta};
use ferrolap_common::ExternalCatalogId;

use super::cache::{
    IcebergMetadataCache, TableLocationEntry, global_cache, invalidate_catalog, table_key,
};
use super::version::pick_metadata_filename;

#[test]
fn version_hint_and_max_version_selection() {
    let names = vec![
        "v1.metadata.json".to_owned(),
        "v10.metadata.json".to_owned(),
        "v2.metadata.json".to_owned(),
    ];
    assert_eq!(
        pick_metadata_filename(Some("10\n"), &names).unwrap(),
        "v10.metadata.json"
    );
    assert_eq!(
        pick_metadata_filename(None, &names).unwrap(),
        "v10.metadata.json"
    );
}

#[test]
fn drop_external_catalog_clears_global_cache() {
    let key = table_key("m92c-drop", None, "", "ns", "t");
    global_cache().put_table_location(
        key.clone(),
        TableLocationEntry {
            metadata_location: Some("file:///tmp/x".into()),
            metadata_bytes: None,
            loaded_at: std::time::Instant::now(),
        },
    );
    assert!(global_cache().get_table_location(&key).is_some());
    invalidate_catalog("m92c-drop");
    assert!(global_cache().get_table_location(&key).is_none());
}

#[test]
fn rest_properties_without_warehouse_rejected() {
    let meta = ExternalCatalogMeta::new(
        ExternalCatalogId(42),
        "icer",
        ExternalCatalogKind::IcebergRest,
        {
            let mut p = BTreeMap::new();
            p.insert("type".into(), "iceberg_rest".into());
            p.insert("uri".into(), "http://127.0.0.1:9/v1".into());
            p
        },
        1,
    );
    let err = ferrolap_catalog::validate_external_catalog_properties(
        ExternalCatalogKind::IcebergRest,
        &meta.properties,
    )
    .unwrap_err();
    assert!(err.to_string().contains("warehouse"), "{err}");
}

#[test]
fn filesystem_picks_hint_over_older_v1() {
    let tmp = std::env::temp_dir().join(format!("m9-2c-hint-{}", std::process::id()));
    let _ = fs::remove_dir_all(&tmp);
    let wh = tmp.join("wh");
    let meta_dir = wh.join("ns").join("t").join("metadata");
    fs::create_dir_all(&meta_dir).unwrap();
    fs::write(meta_dir.join("v1.metadata.json"), b"{}").unwrap();
    fs::write(meta_dir.join("v2.metadata.json"), b"{}").unwrap();
    fs::write(meta_dir.join("version-hint.text"), b"2\n").unwrap();
    let names: Vec<String> = fs::read_dir(&meta_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    let hint = fs::read_to_string(meta_dir.join("version-hint.text")).unwrap();
    assert_eq!(
        pick_metadata_filename(Some(&hint), &names).unwrap(),
        "v2.metadata.json"
    );
    let _ = fs::remove_dir_all(&tmp);
    let _ = IcebergMetadataCache::default();
}
