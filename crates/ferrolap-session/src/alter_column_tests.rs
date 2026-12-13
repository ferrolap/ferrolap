//! M7 ALTER TABLE ADD/DROP COLUMN 行为测试。

use arrow::array::{Array, Int32Array};
use ferrolap_catalog::{CatalogStore, schema_history_key};
use ferrolap_common::ErrorKind;
use ferrolap_protocol::QueryOutput;
use futures::StreamExt;

use crate::Engine;
use crate::tests::batch;

async fn prepare(session: &crate::EmbeddedSession<'_>) {
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    session.execute_sql("USE Db").await.unwrap();
    session
        .execute_sql("CREATE TABLE T (Id INT NOT NULL, Name STRING) DUPLICATE KEY(Id)")
        .await
        .unwrap();
}

async fn select_ids(session: &crate::EmbeddedSession<'_>, sql: &str) -> Vec<Option<i32>> {
    let batch = batch(session.execute_sql(sql).await.unwrap()).await;
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    (0..col.len())
        .map(|i| {
            if col.is_null(i) {
                None
            } else {
                Some(col.value(i))
            }
        })
        .collect()
}

#[tokio::test]
async fn alter_add_drop_basic_and_case_insensitive_conflict() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;

    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO T (Id, Name, Extra) VALUES (1, 'a', 10)")
        .await
        .unwrap();

    let err = session
        .execute_sql("ALTER TABLE T ADD COLUMN extra BIGINT")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::InvalidArgument, "{err}");
    assert!(err.message().contains("duplicate"), "{err}");

    session
        .execute_sql("ALTER TABLE T ADD COLUMN IF NOT EXISTS Extra BIGINT")
        .await
        .unwrap();

    let meta = engine
        .catalog
        .table_by_name(
            engine
                .catalog
                .database_by_name("Db")
                .await
                .unwrap()
                .unwrap()
                .id,
            "T",
        )
        .await
        .unwrap()
        .unwrap();
    // IF NOT EXISTS 冲突时不增加 schema_version；成功 ADD 一次后应为 1。
    assert_eq!(meta.schema_version, 1);
    assert_eq!(meta.columns.len(), 3);
    assert_eq!(meta.columns[2].name, "Extra");
    assert_eq!(meta.columns[2].id.0, 3);

    session
        .execute_sql("ALTER TABLE T DROP COLUMN Extra")
        .await
        .unwrap();
    let meta = engine
        .catalog
        .table_by_name(
            engine
                .catalog
                .database_by_name("Db")
                .await
                .unwrap()
                .unwrap()
                .id,
            "T",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(meta.schema_version, 2);
    assert_eq!(meta.columns.len(), 2);
    assert!(meta.columns.iter().all(|c| c.name != "Extra"));
}

#[tokio::test]
async fn alter_first_after_and_if_exists() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;

    session
        .execute_sql("ALTER TABLE T ADD COLUMN Z INT FIRST")
        .await
        .unwrap();
    let meta = engine
        .catalog
        .table_by_name(
            engine
                .catalog
                .database_by_name("Db")
                .await
                .unwrap()
                .unwrap()
                .id,
            "T",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["Z", "Id", "Name"]
    );

    session
        .execute_sql("ALTER TABLE T ADD COLUMN Mid INT AFTER Id")
        .await
        .unwrap();
    let meta = engine
        .catalog
        .table_by_name(
            engine
                .catalog
                .database_by_name("Db")
                .await
                .unwrap()
                .unwrap()
                .id,
            "T",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        meta.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["Z", "Id", "Mid", "Name"]
    );

    let err = session
        .execute_sql("ALTER TABLE T ADD COLUMN X INT AFTER Missing")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::ColumnNotFound, "{err}");

    session
        .execute_sql("ALTER TABLE T DROP COLUMN IF EXISTS Missing")
        .await
        .unwrap();
}

#[tokio::test]
async fn alter_rejects_drop_key_hash_pk_and_last_column() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    session.execute_sql("CREATE DATABASE Db").await.unwrap();
    session.execute_sql("USE Db").await.unwrap();
    session
        .execute_sql(
            "CREATE TABLE H (A INT NOT NULL, B INT, C INT) DUPLICATE KEY(A) DISTRIBUTED BY HASH(B) BUCKETS 2",
        )
        .await
        .unwrap();
    session
        .execute_sql("CREATE TABLE P (Id BIGINT NOT NULL, Payload STRING) PRIMARY KEY(Id)")
        .await
        .unwrap();

    let err = session
        .execute_sql("ALTER TABLE H DROP COLUMN A")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");

    let err = session
        .execute_sql("ALTER TABLE H DROP COLUMN B")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");

    let err = session
        .execute_sql("ALTER TABLE P DROP COLUMN Id")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");

    session
        .execute_sql("CREATE TABLE One (OnlyCol INT)")
        .await
        .unwrap();
    let err = session
        .execute_sql("ALTER TABLE One DROP COLUMN OnlyCol")
        .await
        .err()
        .unwrap();
    // 唯一列也是默认排序键前缀 → 1235
    assert_eq!(err.kind(), &ErrorKind::Unsupported, "{err}");
}

#[tokio::test]
async fn alter_add_column_old_rows_read_null_and_drop_hides_values() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;
    session
        .execute_sql("INSERT INTO T VALUES (1, 'old')")
        .await
        .unwrap();

    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();
    let batch = batch(
        session
            .execute_sql("SELECT Id, Extra FROM T")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(batch.num_rows(), 1);
    let extra = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert!(extra.is_null(0));

    session
        .execute_sql("INSERT INTO T VALUES (2, 'new', 7)")
        .await
        .unwrap();
    session
        .execute_sql("ALTER TABLE T DROP COLUMN Extra")
        .await
        .unwrap();
    let QueryOutput::Rows { schema, .. } = session.execute_sql("SELECT * FROM T").await.unwrap()
    else {
        panic!("expected rows");
    };
    assert!(schema.fields().iter().all(|f| f.name() != "Extra"));
}

#[tokio::test]
async fn alter_drop_then_readd_same_name_does_not_read_old_values() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;
    session
        .execute_sql("INSERT INTO T VALUES (1, 'x')")
        .await
        .unwrap();
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Score INT")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO T (Id, Name, Score) VALUES (2, 'y', 99)")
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

    let meta = engine
        .catalog
        .table_by_name(
            engine
                .catalog
                .database_by_name("Db")
                .await
                .unwrap()
                .unwrap()
                .id,
            "T",
        )
        .await
        .unwrap()
        .unwrap();
    let score = meta.columns.iter().find(|c| c.name == "Score").unwrap();
    assert!(
        score.id.0 > 3,
        "re-added column must not reuse id, got {}",
        score.id.0
    );

    let batch = batch(
        session
            .execute_sql("SELECT Score FROM T ORDER BY Id")
            .await
            .unwrap(),
    )
    .await;
    let col = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert!(col.is_null(0));
    assert!(col.is_null(1), "old Score values must not resurface");
}

#[tokio::test]
async fn alter_concurrent_insert_still_commits() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;

    // 打开写入前的 schema；INSERT 使用绑定时列集合。
    session
        .execute_sql("INSERT INTO T VALUES (1, 'a')")
        .await
        .unwrap();
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();
    // ALTER 之后用旧列清单的 INSERT 仍应成功（兼容提交）。
    session
        .execute_sql("INSERT INTO T (Id, Name) VALUES (2, 'b')")
        .await
        .unwrap();
    let ids = select_ids(&session, "SELECT Id FROM T ORDER BY Id").await;
    assert_eq!(ids, [Some(1), Some(2)]);
}

#[tokio::test]
async fn alter_writes_historical_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();
    let db = engine
        .catalog
        .database_by_name("Db")
        .await
        .unwrap()
        .unwrap();
    let table = engine
        .catalog
        .table_by_name(db.id, "T")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(table.schema_version, 1);
    let history = engine
        .catalog
        .get_schema_history(table.id, 0)
        .await
        .unwrap()
        .expect("version 0 history");
    assert_eq!(history.columns.len(), 2);
    assert_eq!(history.columns[0].name, "Id");
    // 键存在
    let _ = schema_history_key(table.id, 0);
}

#[tokio::test]
async fn alter_show_columns_reflects_current_schema() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT FIRST")
        .await
        .unwrap();
    let QueryOutput::Rows { mut stream, .. } =
        session.execute_sql("SHOW COLUMNS FROM T").await.unwrap()
    else {
        panic!("expected rows");
    };
    let mut names = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        for i in 0..col.len() {
            names.push(col.value(i).to_owned());
        }
    }
    assert!(
        names.iter().any(|n| n.eq_ignore_ascii_case("Extra")),
        "{names:?}"
    );
}

#[tokio::test]
async fn alter_rejects_unsupported_forms() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;
    for sql in [
        "ALTER TABLE T ADD COLUMN A INT, ADD COLUMN B INT",
        "ALTER TABLE T DROP COLUMN Id, Name",
        "ALTER TABLE T ADD COLUMN A INT NOT NULL",
        "ALTER TABLE T ADD COLUMN A INT DEFAULT 1",
        "ALTER TABLE T RENAME TO U",
        "ALTER TABLE IF EXISTS T ADD COLUMN A INT",
    ] {
        let err = session.execute_sql(sql).await.err().unwrap();
        assert_eq!(err.kind(), &ErrorKind::Unsupported, "{sql}: {err}");
    }
    let err = session
        .execute_sql("ALTER TABLE Missing ADD COLUMN A INT")
        .await
        .err()
        .unwrap();
    assert_eq!(err.kind(), &ErrorKind::TableNotFound, "{err}");
}

#[tokio::test]
async fn alter_survives_compaction() {
    use std::time::Duration;

    use ferrolap_storage_api::{MemCommitter, MemEngine};
    use object_store::ObjectStore;
    use object_store::memory::InMemory;

    use crate::EngineStorage;

    let config = ferrolap_common::Config::load_str(
        "[storage.compaction]\nenabled = true\nmin_merge_count = 2\nmax_merge_count = 16\n",
    )
    .unwrap();
    let metadata: std::sync::Arc<dyn ferrolap_catalog::MetaStore> =
        std::sync::Arc::new(ferrolap_catalog::MemMetaStore::new());
    let objects: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let memory_metadata = metadata.clone();
    let memory_objects = objects.clone();
    let engine = Engine::open_with_storage(&config, metadata, objects, move |_| {
        Ok(EngineStorage {
            format: std::sync::Arc::new(MemEngine::column(
                memory_objects.clone(),
                memory_metadata.clone(),
            )),
            committer: std::sync::Arc::new(MemCommitter::new(
                memory_metadata.clone(),
                memory_objects.clone(),
            )),
            parquet_scan: None,
        })
    })
    .unwrap();

    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    for id in 1..=4 {
        session
            .execute_sql(&format!("INSERT INTO T VALUES ({id})"))
            .await
            .unwrap();
    }
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();
    session
        .execute_sql("INSERT INTO T (Id, Extra) VALUES (5, 50)")
        .await
        .unwrap();
    session
        .execute_sql("ALTER TABLE T DROP COLUMN Extra")
        .await
        .unwrap();
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();

    let output = session.execute_sql("ADMIN COMPACT TABLE T").await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let _ = stream.next().await;

    // 等待后台 Compaction 结束（若已启动）。
    let db = engine
        .catalog
        .database_by_name("Db")
        .await
        .unwrap()
        .unwrap();
    let table = engine
        .catalog
        .table_by_name(db.id, "T")
        .await
        .unwrap()
        .unwrap();
    let start = std::time::Instant::now();
    loop {
        let occupied = engine
            .compaction_inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&table.id);
        if !occupied || start.elapsed() > Duration::from_secs(10) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let batch = batch(
        session
            .execute_sql("SELECT Id, Extra FROM T ORDER BY Id")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(batch.num_rows(), 5);
    let extra = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    // 旧行和新 DROP 前写入的 Extra 都不应以旧 ColumnId 读出；重加后全为 NULL，
    // 除非在重加之后又写入。此处重加后未再写入，全部 NULL。
    for i in 0..extra.len() {
        assert!(extra.is_null(i), "row {i}");
    }
}
