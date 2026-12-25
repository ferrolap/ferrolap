//! M7：ALTER 后历史 schema 经持久 MetaStore 重启仍可读。

use futures::StreamExt;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::array::{Array, Int32Array};
use ferrolap_catalog::{CatalogStore, MetaCatalogStore};
use ferrolap_common::Config;
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_protocol::QueryOutput;
use ferrolap_session::{Engine, EngineStorage};
use ferrolap_storage_api::{DurableLocalFileSystem, MemCommitter, MemEngine};
use object_store::ObjectStore;

struct TempRoot(std::path::PathBuf);

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_root(tag: &str) -> TempRoot {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "ferrolap-m7-alter-restart-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    TempRoot(path)
}

fn open_persistent_engine(
    meta_path: &std::path::Path,
    data_dir: &std::path::Path,
) -> (Arc<RedbMetaStore>, Engine) {
    std::fs::create_dir_all(data_dir).unwrap();
    let metadata = Arc::new(RedbMetaStore::open(meta_path).unwrap());
    let store = Arc::new(DurableLocalFileSystem::open(data_dir).unwrap());
    let objects: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let meta_for_format = metadata.clone();
    let objects_for_format = objects.clone();
    let engine = Engine::open_with_storage(
        &Config::default(),
        metadata.clone() as Arc<dyn ferrolap_catalog::MetaStore>,
        objects,
        move |_| {
            Ok(EngineStorage {
                format: Arc::new(MemEngine::column(
                    objects_for_format.clone(),
                    meta_for_format.clone() as Arc<dyn ferrolap_catalog::MetaStore>,
                )),
                committer: Arc::new(MemCommitter::new(
                    meta_for_format.clone() as Arc<dyn ferrolap_catalog::MetaStore>,
                    objects_for_format.clone(),
                )),
                parquet_scan: None,
            })
        },
    )
    .unwrap();
    (metadata, engine)
}

async fn batch(result: QueryOutput) -> arrow::record_batch::RecordBatch {
    let QueryOutput::Rows { mut stream, .. } = result else {
        panic!("expected rows");
    };
    let first = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    first
}

/// 持久 Redb MetaStore + 本地对象存储：关闭后重开，历史 schema 与读路径仍正确。
#[tokio::test]
async fn alter_history_survives_restart() {
    let root = temp_root("sch");
    let meta_path = root.0.join("meta.redb");
    let data_dir = root.0.join("data");
    let table_id;
    {
        let (metadata, engine) = open_persistent_engine(&meta_path, &data_dir);
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE Db").await.unwrap();
        session.execute_sql("USE Db").await.unwrap();
        session
            .execute_sql("CREATE TABLE T (Id INT NOT NULL, Name STRING) DUPLICATE KEY(Id)")
            .await
            .unwrap();
        session
            .execute_sql("INSERT INTO T VALUES (1, 'old')")
            .await
            .unwrap();
        session
            .execute_sql("ALTER TABLE T ADD COLUMN Score INT")
            .await
            .unwrap();
        session
            .execute_sql("INSERT INTO T (Id, Name, Score) VALUES (2, 'mid', 99)")
            .await
            .unwrap();
        session
            .execute_sql("ALTER TABLE T DROP COLUMN Score")
            .await
            .unwrap();
        session
            .execute_sql("ALTER TABLE T ADD COLUMN Score INT")
            .await
            .unwrap();
        // 另加一个不同名的列，写入值后删除且不重加：关闭前它必须已不可见。
        session
            .execute_sql("ALTER TABLE T ADD COLUMN Gone INT")
            .await
            .unwrap();
        session
            .execute_sql("INSERT INTO T (Id, Name, Score, Gone) VALUES (3, 'gone', NULL, 77)")
            .await
            .unwrap();
        session
            .execute_sql("ALTER TABLE T DROP COLUMN Gone")
            .await
            .unwrap();
        let before_close = session.execute_sql("SELECT * FROM T").await.unwrap();
        let QueryOutput::Rows { schema, .. } = &before_close else {
            panic!("expected rows");
        };
        assert!(
            schema.fields().iter().all(|f| f.name() != "Gone"),
            "关闭前已删除列 Gone 应不可见: {schema:?}"
        );
        let catalog = MetaCatalogStore::new(engine.metadata_store());
        let db = catalog.database_by_name("Db").await.unwrap().unwrap();
        let table = catalog.table_by_name(db.id, "T").await.unwrap().unwrap();
        table_id = table.id;
        assert_eq!(table.schema_version, 5);
        let history0 = catalog
            .get_schema_history(table.id, 0)
            .await
            .unwrap()
            .expect("version 0");
        assert_eq!(history0.columns.len(), 2);
        drop(session);
        drop(engine);
        metadata.close();
    }

    let (metadata, engine) = open_persistent_engine(&meta_path, &data_dir);
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();

    let catalog = MetaCatalogStore::new(engine.metadata_store());
    let history0 = catalog
        .get_schema_history(table_id, 0)
        .await
        .unwrap()
        .expect("重启后 version 0 历史 schema 仍在");
    assert_eq!(history0.columns.len(), 2);
    assert_eq!(history0.columns[0].name, "Id");
    assert_eq!(history0.columns[1].name, "Name");
    let history1 = catalog
        .get_schema_history(table_id, 1)
        .await
        .unwrap()
        .expect("重启后 version 1 历史 schema 仍在");
    assert!(history1.columns.iter().any(|c| c.name == "Score"));

    let got = batch(
        session
            .execute_sql("SELECT Id, Score FROM T ORDER BY Id")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(got.num_rows(), 3);
    let score = got.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
    for i in 0..score.len() {
        assert!(
            score.is_null(i),
            "删除后重加的同名列不得读出旧 Score 值，row {i}"
        );
    }

    let QueryOutput::Rows { schema, .. } = session.execute_sql("SELECT * FROM T").await.unwrap()
    else {
        panic!("expected rows");
    };
    let score_cols = schema
        .fields()
        .iter()
        .filter(|f| f.name() == "Score")
        .count();
    assert_eq!(score_cols, 1, "{schema:?}");
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().clone()).collect();
    assert!(
        !names.iter().any(|n| n == "Gone"),
        "重启后已删除且未重加的列 Gone 仍不可见: {names:?}"
    );
    assert_eq!(names, ["Id", "Name", "Score"], "{names:?}");

    // 直接引用已删除列应报列不存在。
    let err = session
        .execute_sql("SELECT Gone FROM T")
        .await
        .err()
        .expect("重启后引用已删除列应失败");
    assert_eq!(
        err.kind(),
        &ferrolap_common::ErrorKind::ColumnNotFound,
        "{err}"
    );

    drop(session);
    drop(engine);
    metadata.close();
}
