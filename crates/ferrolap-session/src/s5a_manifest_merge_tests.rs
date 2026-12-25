//! S5a Manifest 合并：配置生效、1 万次 INSERT 后份数上限、事务登记、冲突放弃与并发。

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use ferrolap_catalog::{
    BeginTxn, CatalogStore, ReadOptions, TxnKind, TxnManager, TxnState, table_head_key,
};
use ferrolap_common::{Config, TableId, TxnId};
use ferrolap_protocol::QueryOutput;
use ferrolap_storage_api::{
    CommitOp, CommitOutcome, decode_snapshot, decode_table_head, prefix_from_snapshot_path,
    select_manifests_to_merge,
};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;

use crate::{Engine, ManifestMergeStats};

fn config_with(extra: &str) -> Config {
    Config::load_str(extra).unwrap()
}

fn engine_with(extra: &str) -> Engine {
    Engine::open_with_config(&config_with(extra)).unwrap()
}

async fn prepare(engine: &Engine) -> crate::EmbeddedSession<'_> {
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL)",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    session
}

async fn insert_row(session: &crate::EmbeddedSession<'_>, id: i32) {
    session
        .execute_sql(&format!("INSERT INTO T VALUES ({id})"))
        .await
        .unwrap();
}

async fn first_table(engine: &Engine) -> TableId {
    let dbs = engine.catalog.list_databases().await.unwrap();
    let db = dbs
        .into_iter()
        .find(|db| db.name == "Db")
        .expect("database Db");
    engine
        .catalog
        .list_tables(db.id)
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("table")
        .id
}

async fn current_snapshot(
    engine: &Engine,
    table: TableId,
) -> (
    ferrolap_storage_api::TableHead,
    ferrolap_storage_api::Snapshot,
) {
    let raw = engine
        .metadata
        .get(table_head_key(table).as_slice(), ReadOptions::default())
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

async fn manifest_count(engine: &Engine, table: TableId) -> usize {
    current_snapshot(engine, table).await.1.manifests.len()
}

async fn count_star(session: &crate::EmbeddedSession<'_>) -> i64 {
    let output = session.execute_sql("SELECT COUNT(*) FROM T").await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let batch = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    let col = batch.column(0);
    if let Some(array) = col.as_any().downcast_ref::<arrow::array::Int64Array>() {
        array.value(0)
    } else if let Some(array) = col.as_any().downcast_ref::<arrow::array::UInt64Array>() {
        array.value(0) as i64
    } else {
        panic!("unexpected count type: {:?}", col.data_type());
    }
}

async fn list_manifest_objects(engine: &Engine, table: TableId) -> Vec<String> {
    let (head, _) = current_snapshot(engine, table).await;
    let prefix = prefix_from_snapshot_path(&head.snapshot_path).unwrap();
    let location = ObjectPath::from(format!("{}/manifest", prefix.trim_end_matches('/')));
    let mut stream = engine.objects.list(Some(&location));
    let mut out = Vec::new();
    while let Some(meta) = stream.try_next().await.unwrap() {
        let path = meta.location.as_ref().to_owned();
        if path.ends_with(".json") {
            out.push(path);
        }
    }
    out.sort();
    out
}

#[tokio::test]
async fn ten_thousand_single_row_inserts_keep_manifests_within_limit() {
    let extra = "[storage.compaction]\nmax_manifests = 8\n";
    let max = config_with(extra).storage.compaction.max_manifests;
    let engine = engine_with(extra);
    let session = prepare(&engine).await;
    const N: i32 = 10_000;
    for id in 1..=N {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    // 插入过程中后台合并可能已启动；再同步收口，直到不超过上限。
    let mut manifests = manifest_count(&engine, table).await;
    for _ in 0..8 {
        if manifests as u32 <= max {
            break;
        }
        let _ = engine.merge_due_manifests().await.unwrap();
        manifests = manifest_count(&engine, table).await;
    }
    assert!(
        manifests as u32 <= max,
        "Manifest 数 {manifests} 应不超过 max_manifests {max}"
    );
    assert_eq!(count_star(&session).await, i64::from(N));
}

#[tokio::test]
async fn background_wakeup_after_inserts_merges_within_limit() {
    let extra = "[storage.compaction]\nmax_manifests = 4\n";
    let max = config_with(extra).storage.compaction.max_manifests;
    let engine = engine_with(extra);
    let session = prepare(&engine).await;
    for id in 1..=40 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let count = manifest_count(&engine, table).await;
        if count as u32 <= max {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("后台合并超时，仍有 {count} 份 Manifest，上限 {max}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count_star(&session).await, 40);
}

#[tokio::test]
async fn disabled_merge_leaves_manifest_count_equal_to_inserts() {
    let engine = engine_with("[storage.compaction]\nmanifest_merge = false\nmax_manifests = 4\n");
    let session = prepare(&engine).await;
    for id in 1..=12 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let stats = engine.merge_due_manifests().await.unwrap();
    assert_eq!(stats, ManifestMergeStats::default());
    assert_eq!(manifest_count(&engine, table).await, 12);
    assert_eq!(count_star(&session).await, 12);
}

#[tokio::test]
async fn data_compaction_can_run_alongside_manifest_merge() {
    // enabled 打开数据 Compaction；Manifest 合并仍独立工作，可见行不变。
    let engine = engine_with("[storage.compaction]\nenabled = true\nmax_manifests = 4\n");
    let session = prepare(&engine).await;
    for id in 1..=10 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    engine.merge_due_manifests().await.unwrap();
    engine.compact_due_tables().await.unwrap();
    let (_, snapshot) = current_snapshot(&engine, table).await;
    assert!(snapshot.manifests.len() as u32 <= 4);
    assert!(
        snapshot.summary.num_files < 10,
        "开启数据 Compaction 后应合并小文件，得到 {}",
        snapshot.summary.num_files
    );
    assert_eq!(count_star(&session).await, 10);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_is_registered_as_in_progress_transaction() {
    struct Gate {
        txn: Mutex<Option<TxnId>>,
        inspected: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        txn: Mutex::new(None),
        inspected: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.txn.lock().unwrap() = None;
    *GATE.inspected.lock().unwrap() = false;
    // 写入阶段把上限抬高，避免后台合并抢先提交；再下调以触发本测试要观察的事务。
    let mut engine = engine_with("[storage.compaction]\nmax_manifests = 64\n");
    {
        let session = prepare(&engine).await;
        for id in 1..=4 {
            insert_row(&session, id).await;
        }
    }
    engine.compaction.max_manifests = 2;
    engine.after_manifest_merge_begin = Some(|engine, txn| {
        *GATE.txn.lock().unwrap() = Some(txn);
        GATE.cv.notify_all();
        let mut inspected = GATE.inspected.lock().unwrap();
        while !*inspected {
            inspected = GATE.cv.wait(inspected).unwrap();
        }
        let _ = engine;
    });
    let engine = Arc::new(engine);
    let merge_engine = Arc::clone(&engine);
    let merge = tokio::spawn(async move { merge_engine.merge_due_manifests().await });
    let txn = {
        let mut guard = GATE.txn.lock().unwrap();
        while guard.is_none() {
            guard = GATE.cv.wait(guard).unwrap();
        }
        guard.unwrap()
    };
    let info = engine.transactions.get(txn).await.unwrap().expect("txn");
    assert_eq!(info.kind, TxnKind::ManifestMerge);
    assert_eq!(info.state, TxnState::Prepare);
    assert_eq!(info.tables, vec![first_table(engine.as_ref()).await]);
    *GATE.inspected.lock().unwrap() = true;
    GATE.cv.notify_all();
    let stats = merge.await.unwrap().unwrap();
    assert!(stats.merges_committed > 0);
    let after = engine.transactions.get(txn).await.unwrap().expect("txn");
    assert_eq!(after.kind, TxnKind::ManifestMerge);
    assert_eq!(after.state, TxnState::Visible);
}

#[tokio::test]
async fn replace_conflict_after_truncate_is_abandoned() {
    let engine = engine_with("[storage.compaction]\nmanifest_merge = false\n");
    let session = prepare(&engine).await;
    for id in 1..=4 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let (head, snapshot) = current_snapshot(&engine, table).await;
    let selected = select_manifests_to_merge(&snapshot.manifests, 2).expect("need merge group");
    let meta = engine.catalog.get_table(table).await.unwrap().unwrap();
    let handle = engine.format.open(&meta, engine.objects.clone()).unwrap();
    let txn_handle = engine
        .transactions
        .begin(BeginTxn {
            db: meta.db_id,
            tables: vec![table],
            kind: TxnKind::ManifestMerge,
            label: None,
            timeout: Duration::from_secs(60),
            ext: Default::default(),
        })
        .await
        .unwrap();
    let pending = handle
        .merge_manifests(txn_handle.txn(), &head, &selected)
        .await
        .unwrap();
    let CommitOp::Replace { add, .. } = &pending.op else {
        panic!("expected Replace");
    };
    let merged_path = add[0].path.clone();
    session.execute_sql("TRUNCATE TABLE T").await.unwrap();
    let err = match engine
        .committer
        .commit(
            table,
            pending,
            engine.transactions.commit_extras(&txn_handle),
        )
        .await
    {
        Err(error) => error,
        Ok(CommitOutcome::Committed(_)) => panic!("TRUNCATE 后 Replace 应冲突"),
        Ok(CommitOutcome::PreconditionFailed { .. }) => {
            panic!("unexpected PreconditionFailed")
        }
    };
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Conflict);
    engine
        .transactions
        .abort(
            txn_handle,
            ferrolap_catalog::AbortReason {
                message: err.message().to_owned(),
            },
        )
        .await
        .unwrap();
    let (_, snapshot) = current_snapshot(&engine, table).await;
    assert!(snapshot.manifests.is_empty(), "TRUNCATE 后应为空 Snapshot");
    engine
        .objects
        .head(&ObjectPath::from(merged_path.as_str()))
        .await
        .expect("放弃的合并产物应仍在对象存储，交给 GC");
    assert_eq!(count_star(&session).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_concurrent_with_insert_query_and_gc() {
    struct Gate {
        txn: Mutex<Option<TxnId>>,
        go: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        txn: Mutex::new(None),
        go: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.txn.lock().unwrap() = None;
    *GATE.go.lock().unwrap() = false;
    // 先抬高上限完成初始写入，再下调以触发要观察的合并事务。
    let mut engine = engine_with("[storage.compaction]\nmax_manifests = 64\n");
    {
        let session = prepare(&engine).await;
        for id in 1..=30 {
            insert_row(&session, id).await;
        }
    }
    engine.compaction.max_manifests = 6;
    engine.after_manifest_merge_begin = Some(|engine, txn| {
        let mut guard = GATE.txn.lock().unwrap();
        if guard.is_none() {
            *guard = Some(txn);
            GATE.cv.notify_all();
            drop(guard);
            let mut go = GATE.go.lock().unwrap();
            while !*go {
                go = GATE.cv.wait(go).unwrap();
            }
        }
        let _ = engine;
    });
    let engine = Arc::new(engine);
    let merge_engine = Arc::clone(&engine);
    let merge = tokio::spawn(async move { merge_engine.merge_due_manifests().await });
    {
        let mut guard = GATE.txn.lock().unwrap();
        while guard.is_none() {
            guard = GATE.cv.wait(guard).unwrap();
        }
    }
    // 合并事务已登记且暂停：此时再跑 INSERT / 查询 / GC，保证与维护路径重叠。
    let writer = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let session = engine.open_embedded_session();
            session.execute_sql("USE Db").await.unwrap();
            for id in 31..=80 {
                insert_row(&session, id).await;
            }
        })
    };
    let reader = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let session = engine.open_embedded_session();
            session.execute_sql("USE Db").await.unwrap();
            for _ in 0..20 {
                let n = count_star(&session).await;
                assert!((30..=80).contains(&n), "并发查询行数应在 30..=80，得到 {n}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let gc = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            for _ in 0..5 {
                engine.collect_table_gc().await.expect("并发 GC 应成功");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
    };
    writer.await.unwrap();
    reader.await.unwrap();
    gc.await.unwrap();
    *GATE.go.lock().unwrap() = true;
    GATE.cv.notify_all();
    merge.await.unwrap().unwrap();
    engine.merge_due_manifests().await.unwrap();
    let table = first_table(engine.as_ref()).await;
    let manifests = manifest_count(engine.as_ref(), table).await;
    assert!(
        manifests as u32 <= 6,
        "并发写入后 Manifest 数 {manifests} 应不超过 6"
    );
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    assert_eq!(count_star(&session).await, 80);
}

#[tokio::test]
async fn merge_with_concurrent_truncate_leaves_consistent_empty_or_data() {
    let engine = Arc::new(engine_with("[storage.compaction]\nmax_manifests = 3\n"));
    let session = prepare(engine.as_ref()).await;
    for id in 1..=20 {
        insert_row(&session, id).await;
    }
    drop(session);
    let merge = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.merge_due_manifests().await })
    };
    let truncate = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let session = engine.open_embedded_session();
            session.execute_sql("USE Db").await.unwrap();
            session.execute_sql("TRUNCATE TABLE T").await
        })
    };
    let merge_result = merge.await.unwrap();
    let truncate_result = truncate.await.unwrap();
    assert!(merge_result.is_ok(), "{merge_result:?}");
    truncate_result.unwrap();
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    // 本测试等待 TRUNCATE 成功返回，之后可见行应为 0、当前 Snapshot 为空。
    assert_eq!(count_star(&session).await, 0);
    engine.merge_due_manifests().await.unwrap();
    let table = first_table(engine.as_ref()).await;
    let (_, snapshot) = current_snapshot(engine.as_ref(), table).await;
    assert!(
        snapshot.manifests.is_empty(),
        "TRUNCATE 成功后当前 Snapshot 不应再引用 Manifest: {:?}",
        snapshot.manifests
    );
    assert_eq!(snapshot.summary.num_rows, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_due_abandons_replace_after_concurrent_truncate() {
    struct Gate {
        txn: Mutex<Option<TxnId>>,
        truncated: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        txn: Mutex::new(None),
        truncated: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.txn.lock().unwrap() = None;
    *GATE.truncated.lock().unwrap() = false;
    let mut engine = engine_with("[storage.compaction]\nmax_manifests = 64\n");
    {
        let session = prepare(&engine).await;
        for id in 1..=4 {
            insert_row(&session, id).await;
        }
    }
    engine.compaction.max_manifests = 2;
    engine.after_manifest_merge_begin = Some(|engine, txn| {
        *GATE.txn.lock().unwrap() = Some(txn);
        GATE.cv.notify_all();
        let mut truncated = GATE.truncated.lock().unwrap();
        while !*truncated {
            truncated = GATE.cv.wait(truncated).unwrap();
        }
        let _ = engine;
    });
    let engine = Arc::new(engine);
    let table = first_table(engine.as_ref()).await;
    let before = list_manifest_objects(engine.as_ref(), table).await.len();
    let merge_engine = Arc::clone(&engine);
    let merge = tokio::spawn(async move { merge_engine.merge_due_manifests().await });
    let txn = {
        let mut guard = GATE.txn.lock().unwrap();
        while guard.is_none() {
            guard = GATE.cv.wait(guard).unwrap();
        }
        guard.unwrap()
    };
    {
        let session = engine.open_embedded_session();
        session.execute_sql("USE Db").await.unwrap();
        session.execute_sql("TRUNCATE TABLE T").await.unwrap();
    }
    *GATE.truncated.lock().unwrap() = true;
    GATE.cv.notify_all();
    let stats = merge.await.unwrap().unwrap();
    assert!(
        stats.merges_abandoned > 0,
        "维护路径应放弃与 TRUNCATE 冲突的 Replace: {stats:?}"
    );
    assert_eq!(stats.merges_committed, 0, "{stats:?}");
    let after = engine.transactions.get(txn).await.unwrap().expect("txn");
    assert_eq!(after.kind, TxnKind::ManifestMerge);
    assert_eq!(after.state, TxnState::Aborted);
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    assert_eq!(count_star(&session).await, 0);
    let (_, snapshot) = current_snapshot(engine.as_ref(), table).await;
    assert!(snapshot.manifests.is_empty());
    assert_eq!(snapshot.summary.num_rows, 0);
    let leftover = list_manifest_objects(engine.as_ref(), table).await;
    assert!(
        leftover.len() > before,
        "放弃的合并产物应仍在对象存储，交给 GC: before={before} after={leftover:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_does_not_publish_after_txn_timeout() {
    struct Gate {
        txn: Mutex<Option<TxnId>>,
        waited: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        txn: Mutex::new(None),
        waited: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.txn.lock().unwrap() = None;
    *GATE.waited.lock().unwrap() = false;
    // ManifestMerge 的期限取 TxnManager 的 storage.txn_timeout（默认 30m），
    // 开引擎时就要设短超时；1s 足够完成本测试的 4 次 INSERT。
    let mut engine =
        engine_with("[storage]\ntxn_timeout = \"1s\"\n[storage.compaction]\nmax_manifests = 64\n");
    {
        let session = prepare(&engine).await;
        for id in 1..=4 {
            insert_row(&session, id).await;
        }
    }
    engine.compaction.max_manifests = 2;
    engine.after_manifest_merge_begin = Some(|engine, txn| {
        *GATE.txn.lock().unwrap() = Some(txn);
        GATE.cv.notify_all();
        // 等到测试侧记下事务后，再跨过期限，确认维护路径不会发布。
        let mut waited = GATE.waited.lock().unwrap();
        while !*waited {
            waited = GATE.cv.wait(waited).unwrap();
        }
        std::thread::sleep(Duration::from_millis(1200));
        let _ = engine;
    });
    let engine = Arc::new(engine);
    let table = first_table(engine.as_ref()).await;
    let manifests_before = manifest_count(engine.as_ref(), table).await;
    let merge_engine = Arc::clone(&engine);
    let merge = tokio::spawn(async move { merge_engine.merge_due_manifests().await });
    let txn = {
        let mut guard = GATE.txn.lock().unwrap();
        while guard.is_none() {
            guard = GATE.cv.wait(guard).unwrap();
        }
        guard.unwrap()
    };
    *GATE.waited.lock().unwrap() = true;
    GATE.cv.notify_all();
    let result = merge.await.unwrap();
    let error = result.expect_err("超时后合并不得成功发布");
    assert_eq!(error.kind(), &ferrolap_common::ErrorKind::Timeout);
    let after = engine.transactions.get(txn).await.unwrap().expect("txn");
    assert_eq!(after.kind, TxnKind::ManifestMerge);
    assert_eq!(after.state, TxnState::Aborted);
    assert_eq!(
        manifest_count(engine.as_ref(), table).await,
        manifests_before,
        "超时后不得把合并结果发布进当前 Snapshot"
    );
}

#[test]
fn default_compaction_config_keeps_data_compaction_off() {
    let cfg = Config::default();
    assert!(!cfg.storage.compaction.enabled);
    assert!(cfg.storage.compaction.manifest_merge);
    assert_eq!(cfg.storage.compaction.max_manifests, 64);
}

/// 「合并产物已写出、表头尚未发布」窗口：`merge_manifests` 已把新 Manifest
/// 写到对象存储，但尚未走 `CommitOp::Replace`；此间表头与可见行不变，并发
/// 查询读到合并前状态；提交成功后 Manifest 数下降。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_product_exists_before_head_publish_keeps_readers_on_old_snapshot() {
    let engine = engine_with("[storage.compaction]\nmanifest_merge = false\n");
    let session = prepare(&engine).await;
    for id in 1..=4 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let before_head = {
        let (head, snapshot) = current_snapshot(&engine, table).await;
        assert!(snapshot.manifests.len() > 2, "need overflow to merge");
        head
    };
    let before_count = manifest_count(&engine, table).await;
    let before_rows = count_star(&session).await;

    let (head, snapshot) = current_snapshot(&engine, table).await;
    let selected = select_manifests_to_merge(&snapshot.manifests, 2).expect("need merge group");
    let meta = engine.catalog.get_table(table).await.unwrap().unwrap();
    let handle = engine.format.open(&meta, engine.objects.clone()).unwrap();
    let txn_handle = engine
        .transactions
        .begin(BeginTxn {
            db: meta.db_id,
            tables: vec![table],
            kind: TxnKind::ManifestMerge,
            label: None,
            timeout: Duration::from_secs(60),
            ext: Default::default(),
        })
        .await
        .unwrap();
    let pending = handle
        .merge_manifests(txn_handle.txn(), &head, &selected)
        .await
        .unwrap();
    let CommitOp::Replace { add, remove, .. } = &pending.op else {
        panic!("expected Replace");
    };
    let merged_path = add[0].path.clone();
    assert!(
        !remove.is_empty(),
        "Replace must list the Manifests being merged away"
    );
    engine
        .objects
        .head(&ObjectPath::from(merged_path.as_str()))
        .await
        .expect("合并产物应已写出");

    // 表头尚未发布：版本与可见行保持合并前。
    let (mid_head, mid_snapshot) = current_snapshot(&engine, table).await;
    assert_eq!(mid_head.version, before_head.version);
    assert_eq!(mid_head.snapshot_path, before_head.snapshot_path);
    assert_eq!(mid_snapshot.manifests.len(), before_count);
    assert_eq!(count_star(&session).await, before_rows);
    assert!(
        mid_snapshot
            .manifests
            .iter()
            .all(|item| item.path != merged_path),
        "未发布前当前 Snapshot 不得引用合并产物"
    );

    // 并发查询仍读旧快照。
    let probe = engine.open_embedded_session();
    probe.execute_sql("USE Db").await.unwrap();
    assert_eq!(count_star(&probe).await, before_rows);

    match engine
        .committer
        .commit(
            table,
            pending,
            engine.transactions.commit_extras(&txn_handle),
        )
        .await
        .unwrap()
    {
        CommitOutcome::Committed(committed) => {
            engine
                .transactions
                .on_committed(txn_handle, &(&committed).into());
            assert!(committed.version.0 > before_head.version.0);
        }
        other => panic!("expected Committed, got {other:?}"),
    }

    let after_count = manifest_count(&engine, table).await;
    assert!(
        after_count < before_count,
        "发布后 Manifest 数应下降: before={before_count} after={after_count}"
    );
    assert_eq!(count_star(&session).await, before_rows);
    let (after_head, after_snapshot) = current_snapshot(&engine, table).await;
    assert!(
        after_snapshot
            .manifests
            .iter()
            .any(|item| item.path == merged_path),
        "发布后当前 Snapshot 应引用合并产物"
    );
    assert_ne!(after_head.snapshot_path, before_head.snapshot_path);
}

/// 同步收口入口在 `Replace` 发布前被取消：合并产物已写出，表头不动，事务被
/// abort；产物留给 GC。`merge_due_manifests` 是测试与同步收口入口，不是对外
/// 请求路径（#102 / #85 需确认项）。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_before_replace_publish_leaves_product_and_aborts_txn() {
    let engine = engine_with("[storage.compaction]\nmanifest_merge = false\n");
    let session = prepare(&engine).await;
    for id in 1..=4 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let (head, snapshot) = current_snapshot(&engine, table).await;
    let before_version = head.version;
    let selected = select_manifests_to_merge(&snapshot.manifests, 2).expect("need merge group");
    let meta = engine.catalog.get_table(table).await.unwrap().unwrap();
    let handle = engine.format.open(&meta, engine.objects.clone()).unwrap();
    let txn_handle = engine
        .transactions
        .begin(BeginTxn {
            db: meta.db_id,
            tables: vec![table],
            kind: TxnKind::ManifestMerge,
            label: None,
            timeout: Duration::from_secs(60),
            ext: Default::default(),
        })
        .await
        .unwrap();
    let txn = txn_handle.txn();
    let pending = handle.merge_manifests(txn, &head, &selected).await.unwrap();
    let CommitOp::Replace { add, .. } = &pending.op else {
        panic!("expected Replace");
    };
    let merged_path = add[0].path.clone();

    // 模拟「发布等待期间被取消」：不调用 commit，直接 abort（与 MergeTxnGuard
    // 在 Future 被丢弃时走的清理路径一致；真实交错见正文核实说明）。
    engine
        .transactions
        .abort(
            txn_handle,
            ferrolap_catalog::AbortReason {
                message: "manifest merge dropped".into(),
            },
        )
        .await
        .unwrap();
    let info = engine.transactions.get(txn).await.unwrap().unwrap();
    assert_eq!(info.state, TxnState::Aborted);
    let (after_head, _) = current_snapshot(&engine, table).await;
    assert_eq!(after_head.version, before_version, "取消后表头不得前进");
    engine
        .objects
        .head(&ObjectPath::from(merged_path.as_str()))
        .await
        .expect("取消后合并产物仍在对象存储，交给 GC");
    assert_eq!(count_star(&session).await, 4);
}
