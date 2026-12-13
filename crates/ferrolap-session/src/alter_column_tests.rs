//! M7 ALTER TABLE ADD/DROP COLUMN 行为测试。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow::array::{Array, Int32Array, StringArray};
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::{CatalogStore, MemMetaStore, schema_history_key};
use ferrolap_common::{Config, ErrorKind, TxnId};
use ferrolap_meta_local::RedbMetaStore;
use ferrolap_protocol::{
    ClientInfo, IdentifierPolicyKind, Principal, QueryBackend, QueryOutput, SessionOptions,
    SqlDialectKind,
};
use ferrolap_storage_api::Committer as _;
use ferrolap_storage_api::{
    CommitOp, CommitOutcome, DurableLocalFileSystem, MemCommitter, MemEngine, WriteOptions,
    WriteSource, decode_manifest, decode_snapshot, decode_table_head,
};
use futures::StreamExt;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;

use crate::tests::batch;
use crate::{Engine, EngineStorage};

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

async fn table_meta(engine: &Engine) -> ferrolap_catalog::TableMeta {
    let db = engine
        .catalog
        .database_by_name("Db")
        .await
        .unwrap()
        .unwrap();
    engine
        .catalog
        .table_by_name(db.id, "T")
        .await
        .unwrap()
        .unwrap()
}

async fn current_snapshot(
    engine: &Engine,
) -> (
    ferrolap_storage_api::TableHead,
    ferrolap_storage_api::Snapshot,
) {
    let table = table_meta(engine).await;
    let raw = engine
        .metadata
        .get(
            ferrolap_catalog::table_head_key(table.id).as_slice(),
            ferrolap_catalog::ReadOptions::default(),
        )
        .await
        .unwrap()
        .expect("table head");
    let head = decode_table_head(&raw).unwrap();
    let get = engine
        .objects
        .get(&ObjectPath::from(head.snapshot_path.as_str()))
        .await
        .unwrap();
    let bytes = get.bytes().await.unwrap();
    let snapshot = decode_snapshot(&head.snapshot_path, &bytes).unwrap();
    (head, snapshot)
}

async fn data_file_paths(engine: &Engine) -> Vec<String> {
    let (_, snap) = current_snapshot(engine).await;
    let mut paths = Vec::new();
    for manifest_ref in &snap.manifests {
        let get = engine
            .objects
            .get(&ObjectPath::from(manifest_ref.path.as_str()))
            .await
            .unwrap();
        let bytes = get.bytes().await.unwrap();
        let manifest = decode_manifest(&manifest_ref.path, &bytes).unwrap();
        for file in manifest.files {
            paths.push(file.path);
        }
    }
    paths.sort();
    paths
}

fn session_options(initial_db: Option<&str>) -> SessionOptions {
    SessionOptions {
        dialect: SqlDialectKind::MySql,
        ident_policy: IdentifierPolicyKind::MySql,
        client: ClientInfo {
            user: "root".to_owned(),
            host: "127.0.0.1".to_owned(),
        },
        initial_db: initial_db.map(str::to_owned),
    }
}

fn root_principal() -> Principal {
    Principal {
        user: "root".to_owned(),
    }
}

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
        "ferrolap-m7-alter-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&path).unwrap();
    TempRoot(path)
}

fn engine_mem_compaction(extra: &str) -> Engine {
    let config = Config::load_str(extra).unwrap();
    let metadata: Arc<dyn ferrolap_catalog::MetaStore> = Arc::new(MemMetaStore::new());
    let objects: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let memory_metadata = metadata.clone();
    let memory_objects = objects.clone();
    Engine::open_with_storage(&config, metadata, objects, move |_| {
        Ok(EngineStorage {
            format: Arc::new(MemEngine::column(
                memory_objects.clone(),
                memory_metadata.clone(),
            )),
            committer: Arc::new(MemCommitter::new(
                memory_metadata.clone(),
                memory_objects.clone(),
            )),
            parquet_scan: None,
        })
    })
    .unwrap()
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

    let meta = table_meta(&engine).await;
    // IF NOT EXISTS 冲突时不增加 schema_version；成功 ADD 一次后应为 1。
    assert_eq!(meta.schema_version, 1);
    assert_eq!(meta.columns.len(), 3);
    assert_eq!(meta.columns[2].name, "Extra");
    assert_eq!(meta.columns[2].id.0, 3);

    session
        .execute_sql("ALTER TABLE T DROP COLUMN Extra")
        .await
        .unwrap();
    let meta = table_meta(&engine).await;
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
    let meta = table_meta(&engine).await;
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
    let meta = table_meta(&engine).await;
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

    let meta = table_meta(&engine).await;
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

/// 进行中的写入：ALTER 前打开 writer，ALTER 后再提交；另用 PREPARE 绑定列集合。
#[tokio::test]
async fn alter_concurrent_insert_still_commits() {
    let engine = Engine::open();
    let session = engine.open_embedded_session();
    prepare(&session).await;
    session
        .execute_sql("INSERT INTO T VALUES (1, 'seed')")
        .await
        .unwrap();

    // PREPARE 在 ALTER 之前绑定列集合（裁定：已准备语句用 PREPARE 时的列）。
    let proto = engine
        .open_session(root_principal(), session_options(Some("Db")))
        .await
        .unwrap();
    let prepared = engine
        .prepare(&proto, "SELECT Id, Name FROM T ORDER BY Id")
        .await
        .unwrap();
    assert_eq!(
        prepared.columns.fields().len(),
        2,
        "PREPARE 应绑定 ALTER 前的两列: {:?}",
        prepared.columns
    );
    assert!(
        prepared
            .columns
            .fields()
            .iter()
            .all(|f| f.name() != "Extra"),
        "{:?}",
        prepared.columns
    );

    let table = table_meta(&engine).await;
    assert_eq!(table.schema_version, 0);
    let handle = engine.format.open(&table, engine.objects.clone()).unwrap();
    let mut writer = handle
        .writer(
            TxnId(7_700_001),
            WriteOptions {
                expected_schema_version: table.schema_version,
                source: WriteSource::Insert,
                memory_quota: None,
                deadline: None,
            },
        )
        .await
        .unwrap();

    let fields: Vec<_> = table
        .columns
        .iter()
        .map(|c| {
            Field::new(c.name.clone(), c.arrow_type(), c.nullable).with_metadata(HashMap::from([(
                "PARQUET:field_id".to_owned(),
                c.id.0.to_string(),
            )]))
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let in_flight = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![2])),
            Arc::new(StringArray::from(vec!["inflight"])),
        ],
    )
    .unwrap();
    writer.write(in_flight).await.unwrap();

    // writer 已打开且写完一批后，再 ALTER。
    session
        .execute_sql("ALTER TABLE T ADD COLUMN Extra INT")
        .await
        .unwrap();
    assert_eq!(table_meta(&engine).await.schema_version, 1);

    let pending = writer.finish().await.unwrap();
    assert_eq!(
        pending.expected_schema_version, 0,
        "pending 须保持 writer 打开时的 schema_version"
    );
    let CommitOp::Append { manifests } = &pending.op else {
        panic!("expected Append, got {:?}", pending.op);
    };
    assert!(!manifests.is_empty());
    for manifest_ref in manifests {
        let get = engine
            .objects
            .get(&ObjectPath::from(manifest_ref.path.as_str()))
            .await
            .unwrap();
        let bytes = get.bytes().await.unwrap();
        let manifest = decode_manifest(&manifest_ref.path, &bytes).unwrap();
        assert_eq!(
            manifest.schema_version, 0,
            "Manifest 须保持 writer 的 expected_schema_version"
        );
    }

    let outcome = engine
        .load_committer()
        .commit(table.id, pending, ferrolap_catalog::CommitExtras::default())
        .await
        .unwrap();
    assert!(
        matches!(outcome, CommitOutcome::Committed(_)),
        "进行中的写入在 ADD COLUMN 后应兼容提交: {outcome:?}"
    );

    // EXECUTE 复用 PREPARE 时的两列集合。
    let QueryOutput::Rows { schema, stream } = engine
        .execute_prepared(&proto, prepared.id, vec![])
        .await
        .unwrap()
    else {
        panic!("expected rows");
    };
    assert_eq!(schema.fields().len(), 2, "{schema:?}");
    assert!(schema.fields().iter().all(|f| f.name() != "Extra"));
    let prepared_batch = batch(QueryOutput::Rows { schema, stream }).await;
    assert_eq!(prepared_batch.num_columns(), 2);

    // 之后新查询使用当前列集合。
    let QueryOutput::Rows { schema, .. } = session.execute_sql("SELECT * FROM T").await.unwrap()
    else {
        panic!("expected rows");
    };
    assert!(
        schema.fields().iter().any(|f| f.name() == "Extra"),
        "ALTER 之后的新查询应看到 Extra: {schema:?}"
    );

    let ids = select_ids(&session, "SELECT Id FROM T ORDER BY Id").await;
    assert_eq!(ids, [Some(1), Some(2)]);
    engine.close_session(proto).await;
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
    let table = table_meta(&engine).await;
    assert_eq!(table.schema_version, 1);
    let history = engine
        .catalog
        .get_schema_history(table.id, 0)
        .await
        .unwrap()
        .expect("version 0 history");
    assert_eq!(history.columns.len(), 2);
    assert_eq!(history.columns[0].name, "Id");
    let _ = schema_history_key(table.id, 0);
}

/// 持久 MetaStore + 本地对象存储：关闭后重开，历史 schema 与读路径仍正确。
#[tokio::test]
async fn alter_history_survives_restart() {
    let root = temp_root("restart");
    let meta_path = root.0.join("meta.redb");
    let data_dir = root.0.join("data");
    let table_id;
    {
        let (metadata, engine) = open_persistent_engine(&meta_path, &data_dir);
        let session = engine.open_embedded_session();
        prepare(&session).await;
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
        let table = table_meta(&engine).await;
        table_id = table.id;
        assert_eq!(table.schema_version, 3);
        let history0 = engine
            .catalog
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

    let history0 = engine
        .catalog
        .get_schema_history(table_id, 0)
        .await
        .unwrap()
        .expect("重启后 version 0 历史 schema 仍在");
    assert_eq!(history0.columns.len(), 2);
    assert_eq!(history0.columns[0].name, "Id");
    assert_eq!(history0.columns[1].name, "Name");
    let history1 = engine
        .catalog
        .get_schema_history(table_id, 1)
        .await
        .unwrap()
        .expect("重启后 version 1 历史 schema 仍在");
    assert!(history1.columns.iter().any(|c| c.name == "Score"));

    // 旧行新列（重加后的 Score）为 NULL；已删除列的旧值不可见。
    let batch = batch(
        session
            .execute_sql("SELECT Id, Score FROM T ORDER BY Id")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(batch.num_rows(), 2);
    let score = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert!(score.is_null(0));
    assert!(score.is_null(1), "删除后重加的同名列不得读出旧 Score=99");

    let QueryOutput::Rows { schema, .. } = session.execute_sql("SELECT * FROM T").await.unwrap()
    else {
        panic!("expected rows");
    };
    // 当前 schema 只有一个 Score（新 ColumnId），没有残留的已删除列名重复。
    let score_cols = schema
        .fields()
        .iter()
        .filter(|f| f.name() == "Score")
        .count();
    assert_eq!(score_cols, 1, "{schema:?}");

    drop(session);
    drop(engine);
    metadata.close();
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
    // enabled=false：避免后台在 ADMIN 前先合并；ADMIN COMPACT 仍可启动。
    let engine =
        engine_mem_compaction("[storage.compaction]\nmin_merge_count = 2\nmax_merge_count = 16\n");
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    for id in 1..=8 {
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

    let files_before = data_file_paths(&engine).await;
    assert!(
        files_before.len() >= 2,
        "Compaction 前应有足够数据文件: {}",
        files_before.len()
    );
    let (_, snap_before) = current_snapshot(&engine).await;
    let num_files_before = snap_before.summary.num_files;

    let output = session.execute_sql("ADMIN COMPACT TABLE T").await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let status_batch = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    let status = status_batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0);
    assert_eq!(status, "STARTED", "Compaction 必须真正启动");

    let table = table_meta(&engine).await;
    let start = std::time::Instant::now();
    loop {
        let occupied = engine
            .compaction_inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&table.id);
        let (_, snap) = current_snapshot(&engine).await;
        if !occupied && snap.summary.num_files < num_files_before {
            break;
        }
        if start.elapsed() > Duration::from_secs(30) {
            panic!(
                "Compaction 未在限时内替换文件: inflight={occupied}, files={} (before {num_files_before})",
                snap.summary.num_files
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let files_after = data_file_paths(&engine).await;
    let (_, snap_after) = current_snapshot(&engine).await;
    assert!(
        snap_after.summary.num_files < num_files_before,
        "Compaction 后文件数应减少: before={num_files_before} after={}",
        snap_after.summary.num_files
    );
    assert_ne!(files_before, files_after, "数据文件路径集合应被替换");

    let batch = batch(
        session
            .execute_sql("SELECT Id, Extra FROM T ORDER BY Id")
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(batch.num_rows(), 9);
    let extra = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    // 删除列的旧值不可见；重加的同名列在重加后未再写入 → 全 NULL。
    for i in 0..extra.len() {
        assert!(extra.is_null(i), "row {i} Extra must be NULL after re-add");
    }
}
