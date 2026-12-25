//! M6 size-tiered 数据 Compaction：默认关闭兼容 M4、开启后文件数上限、手动触发与并发。

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use ferrolap_catalog::{CatalogStore, MemMetaStore, ReadOptions, TxnManager, table_head_key};
use ferrolap_common::{Config, ErrorKind, TableId, TxnId};
use ferrolap_protocol::QueryOutput;
use ferrolap_storage_api::{
    MemCommitter, MemEngine, columnar_data_files, decode_snapshot, decode_table_head,
};
use futures::{StreamExt, TryStreamExt};
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use crate::{DataCompactionStart, Engine, EngineStorage};

fn config_with(extra: &str) -> Config {
    Config::load_str(extra).unwrap()
}

fn engine_with(extra: &str) -> Engine {
    Engine::open_with_config(&config_with(extra)).unwrap()
}

fn engine_with_file_limit(extra: &str, max_files: u32) -> Engine {
    let config = config_with(extra);
    let metadata: std::sync::Arc<dyn ferrolap_catalog::MetaStore> =
        std::sync::Arc::new(MemMetaStore::new());
    let objects: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(InMemory::new());
    let memory_metadata = metadata.clone();
    let memory_objects = objects.clone();
    Engine::open_with_storage(&config, metadata, objects, move |_| {
        Ok(EngineStorage {
            format: std::sync::Arc::new(MemEngine::column(
                memory_objects.clone(),
                memory_metadata.clone(),
            )),
            committer: std::sync::Arc::new(
                MemCommitter::new(memory_metadata, memory_objects).with_max_files(max_files),
            ),
            parquet_scan: None,
        })
    })
    .unwrap()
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

async fn table_meta(engine: &Engine) -> ferrolap_catalog::TableMeta {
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

async fn file_count(engine: &Engine, table: TableId) -> u32 {
    current_snapshot(engine, table).await.1.summary.num_files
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

async fn compact_sql(session: &crate::EmbeddedSession<'_>) -> (String, String, String) {
    let output = session.execute_sql("ADMIN COMPACT TABLE T").await.unwrap();
    let QueryOutput::Rows { mut stream, .. } = output else {
        panic!("expected rows");
    };
    let batch = stream.next().await.unwrap().unwrap();
    assert!(stream.next().await.is_none());
    let col = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap()
            .value(0)
            .to_owned()
    };
    (col(0), col(1), col(2))
}

async fn wait_compaction_idle(engine: &Engine, table: TableId, timeout: Duration) {
    let start = std::time::Instant::now();
    loop {
        let occupied = engine
            .compaction_inflight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&table);
        if !occupied {
            return;
        }
        if start.elapsed() > timeout {
            panic!("compaction stayed in-flight longer than {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// 默认 `enabled=false` 时自动数据 Compaction 不运行，行为与 M4 相同：
/// 每次 INSERT 增加一个数据文件；Manifest 合并仍默认开启。
#[tokio::test]
async fn default_off_matches_m4_file_growth() {
    let engine = engine_with("[storage.compaction]\nmax_manifests = 8\n");
    assert!(!engine.compaction.enabled);
    let session = prepare(&engine).await;
    for id in 1..=12 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let stats = engine.compact_due_tables().await.unwrap();
    assert_eq!(stats, crate::CompactionStats::default());
    // Manifest 合并由后台唤醒执行；这里同步收口一次再检查。
    engine.merge_due_manifests().await.unwrap();
    let (_, snapshot) = current_snapshot(&engine, table).await;
    assert_eq!(snapshot.summary.num_files, 12);
    assert!(snapshot.manifests.len() as u32 <= 8);
    assert_eq!(count_star(&session).await, 12);
}

/// 开启后用连续单行 INSERT 模拟多轮写入（Stream Load 主路径尚未落地）。
/// 写入序列中不主动调用合并；每条 INSERT 都必须成功，由后台调度把文件数
/// 维持在 `max_files_per_table` 以内。
#[tokio::test]
async fn enabled_inserts_stay_within_file_limit() {
    const LIMIT: u32 = 32;
    let engine = engine_with_file_limit(
        "[storage.compaction]\nenabled = true\nmin_merge_count = 4\nmax_merge_count = 16\n",
        LIMIT,
    );
    let session = prepare(&engine).await;
    const N: i32 = 80;
    for id in 1..=N {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let files = file_count(&engine, table).await;
        if files <= LIMIT && files < N as u32 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("开启 Compaction 后等待超时，文件数 {files}，上限 {LIMIT}，插入 {N}");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let files = file_count(&engine, table).await;
    assert!(
        files <= LIMIT,
        "开启 Compaction 后文件数 {files} 应不超过 max_files_per_table {LIMIT}"
    );
    assert_eq!(count_star(&session).await, i64::from(N));
}

/// `ADMIN COMPACT TABLE` 在 `enabled=false` 时仍可启动，且可见行不变。
#[tokio::test]
async fn admin_compact_works_when_disabled() {
    let engine = engine_with("");
    let session = prepare(&engine).await;
    for id in 1..=8 {
        insert_row(&session, id).await;
    }
    let table = first_table(&engine).await;
    assert_eq!(file_count(&engine, table).await, 8);
    let (status, txn, message) = compact_sql(&session).await;
    assert_eq!(status, "STARTED");
    assert!(!txn.is_empty(), "{message}");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let files = file_count(&engine, table).await;
        if files < 8 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("手动 Compaction 超时，仍有 {files} 个文件");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(count_star(&session).await, 8);
}

/// 同一表已有 Compaction 在运行时，第二次手动触发不得再启动。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_compact_on_running_table_is_rejected() {
    struct Gate {
        started: Mutex<bool>,
        go: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        started: Mutex::new(false),
        go: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.started.lock().unwrap() = false;
    *GATE.go.lock().unwrap() = false;
    let mut engine = engine_with("");
    {
        let session = prepare(&engine).await;
        for id in 1..=8 {
            insert_row(&session, id).await;
        }
    }
    engine.after_compaction_begin = Some(|_| {
        *GATE.started.lock().unwrap() = true;
        GATE.cv.notify_all();
        let mut go = GATE.go.lock().unwrap();
        while !*go {
            go = GATE.cv.wait(go).unwrap();
        }
    });
    let engine = Arc::new(engine);
    let first = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let session = engine.open_embedded_session();
            session.execute_sql("USE Db").await.unwrap();
            compact_sql(&session).await
        })
    };
    {
        let mut started = GATE.started.lock().unwrap();
        while !*started {
            started = GATE.cv.wait(started).unwrap();
        }
    }
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    let (status, txn, message) = compact_sql(&session).await;
    assert_eq!(status, "RUNNING", "{message}");
    assert!(
        !txn.is_empty(),
        "AlreadyRunning 必须带进行中事务编号：{message}"
    );
    *GATE.go.lock().unwrap() = true;
    GATE.cv.notify_all();
    let (first_status, first_txn, first_message) = first.await.unwrap();
    assert_eq!(first_status, "STARTED", "{first_message}");
    assert_eq!(txn, first_txn, "第二次触发应返回第一次的事务编号");
}

/// 手动触发与 INSERT / 查询并发时，可见行集合保持正确。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_compact_concurrent_with_insert_and_query() {
    let engine = Arc::new(engine_with(""));
    {
        let session = prepare(engine.as_ref()).await;
        for id in 1..=16 {
            insert_row(&session, id).await;
        }
    }
    let compact = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let session = engine.open_embedded_session();
            session.execute_sql("USE Db").await.unwrap();
            compact_sql(&session).await
        })
    };
    let writer = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            let session = engine.open_embedded_session();
            session.execute_sql("USE Db").await.unwrap();
            for id in 17..=40 {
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
                assert!((16..=40).contains(&n), "并发查询行数应在 16..=40，得到 {n}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    writer.await.unwrap();
    reader.await.unwrap();
    let (status, _, message) = compact.await.unwrap();
    assert!(
        status == "STARTED" || status == "OK" || status == "RUNNING",
        "{status} {message}"
    );
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    // 等待可能仍在运行的后台合并。
    let table = first_table(engine.as_ref()).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if count_star(&session).await == 40 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("并发结束后行数未到 40");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = table;
    assert_eq!(count_star(&session).await, 40);
}

/// TRUNCATE 使正在提交的 Replace 放弃，产物留在对象存储交给 GC，表为空。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn truncate_abandons_compaction_output() {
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
    // 写入阶段把 min_merge_count 抬高，避免后台自动 Compaction 抢先提交；
    // 再下调，让本测试观察的那次 Compaction 在写出产物后、提交前遇到 TRUNCATE。
    let mut engine = engine_with("[storage.compaction]\nenabled = true\nmin_merge_count = 16\n");
    {
        let session = prepare(&engine).await;
        for id in 1..=8 {
            insert_row(&session, id).await;
        }
    }
    engine.compaction.min_merge_count = 4;
    engine.after_compaction_begin = Some(|txn| {
        let mut slot = GATE.txn.lock().unwrap();
        if slot.is_some() {
            return;
        }
        *slot = Some(txn);
        drop(slot);
        GATE.cv.notify_all();
        let mut truncated = GATE.truncated.lock().unwrap();
        while !*truncated {
            truncated = GATE.cv.wait(truncated).unwrap();
        }
    });
    let engine = Arc::new(engine);
    let table = first_table(engine.as_ref()).await;
    let compact = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.compact_due_tables().await })
    };
    let txn = {
        let mut guard = GATE.txn.lock().unwrap();
        while guard.is_none() {
            guard = GATE.cv.wait(guard).unwrap();
        }
        guard.unwrap()
    };
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    session.execute_sql("TRUNCATE TABLE T").await.unwrap();
    *GATE.truncated.lock().unwrap() = true;
    GATE.cv.notify_all();
    compact.await.unwrap().unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let info = engine.transactions.get(txn).await.unwrap();
        if info.is_none()
            || info
                .as_ref()
                .is_some_and(|info| !matches!(info.state, ferrolap_catalog::TxnState::Prepare))
        {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            panic!("等待 Compaction 事务结束超时");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (_, snapshot) = current_snapshot(engine.as_ref(), table).await;
    assert!(snapshot.manifests.is_empty(), "TRUNCATE 后应为空 Snapshot");
    let info = engine.transactions.get(txn).await.unwrap();
    assert!(
        info.as_ref()
            .is_none_or(|info| info.state == ferrolap_catalog::TxnState::Aborted),
        "被 TRUNCATE 冲突的 Compaction 事务应放弃：{info:?}"
    );
    // 8 个原始文件之外还有 Compaction 写出的新文件，留给 GC 回收。
    let mut stream = engine.objects.list(None);
    let mut data_files = 0u32;
    while let Some(meta) = stream.try_next().await.unwrap() {
        if meta.location.as_ref().contains("/data/") {
            data_files += 1;
        }
    }
    assert!(
        data_files > 8,
        "放弃的 Compaction 产物应仍在对象存储，交给 GC，实际数据文件 {data_files}"
    );
    assert_eq!(count_star(&session).await, 0);
}

/// 关闭引擎时正在进行的 Compaction 不得 panic。
#[tokio::test]
async fn shutdown_during_compaction_is_safe() {
    let engine = engine_with("[storage.compaction]\nenabled = true\n");
    let session = prepare(&engine).await;
    for id in 1..=8 {
        insert_row(&session, id).await;
    }
    let _ = engine
        .start_data_compaction(&table_meta(&engine).await)
        .await
        .unwrap();
    engine.shut_down();
}

/// SQL 与 `start_data_compaction` 共用启动入口。
#[tokio::test]
async fn programmatic_trigger_matches_sql_status() {
    let engine = engine_with("");
    let session = prepare(&engine).await;
    for id in 1..=8 {
        insert_row(&session, id).await;
    }
    let via_api = engine
        .start_data_compaction(&table_meta(&engine).await)
        .await
        .unwrap();
    assert!(matches!(via_api, DataCompactionStart::Started { .. }));
    let again = engine
        .start_data_compaction(&table_meta(&engine).await)
        .await
        .unwrap();
    match (via_api, again) {
        (
            DataCompactionStart::Started { txn_id },
            DataCompactionStart::AlreadyRunning { txn_id: running },
        ) => {
            // 多轮归并交接时，会先登记下一轮维护事务并更新该表进行中的事务编号，
            // 然后才提交本轮。第二次调用若落在交接之后，AlreadyRunning 按约定返回
            // 该表当前进行中的维护事务编号，也就是接替事务的编号，不早于 Started
            // 返回的编号，因此只要求编号存在且不早于 Started 的编号。
            assert!(
                running >= txn_id,
                "AlreadyRunning 的事务编号 {running:?} 早于 Started 的 {txn_id:?}"
            );
            // 两个编号都必须是本表的 Compaction 事务记录；不检查事务状态。
            let meta = table_meta(&engine).await;
            for id in [txn_id, running] {
                let info = engine
                    .txn_manager()
                    .get(id)
                    .await
                    .unwrap()
                    .unwrap_or_else(|| panic!("事务记录不存在：{id:?}"));
                assert_eq!(
                    info.kind,
                    ferrolap_catalog::TxnKind::Compaction,
                    "{id:?} 不是 Compaction 事务"
                );
                assert_eq!(info.db_id, meta.db_id, "{id:?} 不属于本库");
                assert!(info.tables.contains(&meta.id), "{id:?} 不属于本表");
            }
        }
        // 第一次若已很快跑完，第二次可能是 NotNeeded，或仍有可合并组而再次 Started。
        (DataCompactionStart::Started { .. }, DataCompactionStart::NotNeeded) => {}
        (DataCompactionStart::Started { .. }, DataCompactionStart::Started { .. }) => {}
        other => panic!("意外的第二次启动结果：{other:?}"),
    }
}

/// 调用方持有 DROP 之前的 TableMeta 时，启动接口返回 TableNotFound，而不是 NotNeeded。
#[tokio::test]
async fn start_after_drop_returns_table_not_found() {
    let engine = engine_with("");
    let session = prepare(&engine).await;
    for id in 1..=4 {
        insert_row(&session, id).await;
    }
    let meta = table_meta(&engine).await;
    session.execute_sql("DROP TABLE T").await.unwrap();
    let err = engine.start_data_compaction(&meta).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::TableNotFound);
}

/// DROP 时若该表仍有进行中的 Compaction，再用旧 TableMeta 启动也返回 TableNotFound。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_after_drop_during_running_compaction_returns_table_not_found() {
    struct Gate {
        started: Mutex<bool>,
        go: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        started: Mutex::new(false),
        go: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.started.lock().unwrap() = false;
    *GATE.go.lock().unwrap() = false;
    let mut engine = engine_with("");
    {
        let session = prepare(&engine).await;
        for id in 1..=8 {
            insert_row(&session, id).await;
        }
    }
    engine.after_compaction_begin = Some(|_| {
        *GATE.started.lock().unwrap() = true;
        GATE.cv.notify_all();
        let mut go = GATE.go.lock().unwrap();
        while !*go {
            go = GATE.cv.wait(go).unwrap();
        }
    });
    let engine = Arc::new(engine);
    let meta = table_meta(&engine).await;
    let first = {
        let engine = Arc::clone(&engine);
        let meta = meta.clone();
        tokio::spawn(async move { engine.start_data_compaction(&meta).await })
    };
    {
        let mut started = GATE.started.lock().unwrap();
        while !*started {
            started = GATE.cv.wait(started).unwrap();
        }
    }
    let session = engine.open_embedded_session();
    session.execute_sql("USE Db").await.unwrap();
    session.execute_sql("DROP TABLE T").await.unwrap();
    let err = engine.start_data_compaction(&meta).await.unwrap_err();
    assert_eq!(err.kind(), &ErrorKind::TableNotFound);
    *GATE.go.lock().unwrap() = true;
    GATE.cv.notify_all();
    let first = first.await.unwrap().unwrap();
    assert!(matches!(first, DataCompactionStart::Started { .. }));
}

/// 多轮归并交接时，AlreadyRunning 必须带仍在进行中的事务号，而不是上一轮已提交的编号。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn already_running_during_round_handoff_uses_live_txn_id() {
    struct Gate {
        first: Mutex<Option<TxnId>>,
        second: Mutex<Option<TxnId>>,
        started: Mutex<bool>,
        go: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        first: Mutex::new(None),
        second: Mutex::new(None),
        started: Mutex::new(false),
        go: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.first.lock().unwrap() = None;
    *GATE.second.lock().unwrap() = None;
    *GATE.started.lock().unwrap() = false;
    *GATE.go.lock().unwrap() = false;
    let mut engine = engine_with(
        r#"
[storage.compaction]
min_merge_count = 4
max_merge_count = 4
"#,
    );
    {
        let session = prepare(&engine).await;
        for id in 1..=8 {
            insert_row(&session, id).await;
        }
    }
    engine.after_compaction_begin = Some(|txn| {
        {
            let mut first = GATE.first.lock().unwrap();
            if first.is_none() {
                *first = Some(txn);
                return;
            }
        }
        *GATE.second.lock().unwrap() = Some(txn);
        *GATE.started.lock().unwrap() = true;
        GATE.cv.notify_all();
        let mut go = GATE.go.lock().unwrap();
        while !*go {
            go = GATE.cv.wait(go).unwrap();
        }
    });
    let engine = Arc::new(engine);
    let meta = table_meta(&engine).await;
    let started = engine.start_data_compaction(&meta).await.unwrap();
    let DataCompactionStart::Started { txn_id: first_txn } = started else {
        panic!("expected Started, got {started:?}");
    };
    {
        let mut started = GATE.started.lock().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !*started {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                panic!("second compaction round did not begin within 10s");
            }
            let (guard, timed_out) = GATE.cv.wait_timeout(started, remaining).unwrap();
            started = guard;
            if timed_out.timed_out() && !*started {
                panic!("second compaction round did not begin within 10s");
            }
        }
    }
    let second = engine.start_data_compaction(&meta).await.unwrap();
    let DataCompactionStart::AlreadyRunning { txn_id: live } = second else {
        panic!("expected AlreadyRunning, got {second:?}");
    };
    let hook_first = GATE.first.lock().unwrap().expect("first txn");
    let hook_second = GATE.second.lock().unwrap().expect("second txn");
    assert_eq!(hook_first, first_txn);
    assert_eq!(live, hook_second);
    assert_ne!(
        live, first_txn,
        "AlreadyRunning must not carry the committed first-round txn"
    );
    *GATE.go.lock().unwrap() = true;
    GATE.cv.notify_all();
    wait_compaction_idle(&engine, meta.id, Duration::from_secs(10)).await;
}

async fn table_data_files(
    engine: &Engine,
    table: TableId,
) -> Vec<ferrolap_storage_api::DataFileEntry> {
    let (head, _) = current_snapshot(engine, table).await;
    let meta = table_meta(engine).await;
    let handle = engine.format.open(&meta, engine.objects.clone()).unwrap();
    let resolved = handle.load_snapshot(&head).await.unwrap();
    columnar_data_files(&resolved)
        .into_iter()
        .map(|file| file.file)
        .collect()
}

async fn compact_write_stats(
    engine: &Engine,
    table: TableId,
    selected: &[ferrolap_storage_api::DataFileEntry],
    target_file_size: u64,
) -> ferrolap_storage_api::WriteStats {
    let (head, _) = current_snapshot(engine, table).await;
    let meta = table_meta(engine).await;
    let handle = engine.format.open(&meta, engine.objects.clone()).unwrap();
    handle
        .compact_files(TxnId(1), &head, selected, target_file_size)
        .await
        .unwrap()
        .stats
}

/// 合法但较小的 target_file_size 下，若一次合并未减少文件数或总大小，必须停止而不是无进展地持续重写。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_stops_when_replace_makes_no_progress() {
    let payload = "x".repeat(64);
    let probe = engine_with("");
    let session = probe.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL, Payload VARCHAR(128))",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    for id in 1..=2 {
        session
            .execute_sql(&format!("INSERT INTO T VALUES ({id}, '{payload}')"))
            .await
            .unwrap();
    }
    let table = first_table(&probe).await;
    let files = table_data_files(&probe, table).await;
    assert_eq!(files.len(), 2);
    let one_row = compact_write_stats(&probe, table, &files, 1).await;
    assert_eq!(
        one_row.files, 2,
        "target=1 must still write each row as its own file"
    );
    let one_row_size = (one_row.bytes / 2).max(1);
    let two_row = compact_write_stats(&probe, table, &files, u64::MAX).await;
    assert_eq!(two_row.files, 1);
    let target = one_row_size.saturating_add(1);
    assert!(
        two_row.bytes > target,
        "two-row compact file ({}) must exceed target {target} (one-row ~{one_row_size})",
        two_row.bytes
    );
    drop(session);

    let engine = engine_with(&format!(
        r#"
[storage.compaction]
min_merge_count = 4
max_merge_count = 16
target_file_size = "{target}B"
"#
    ));
    let session = engine.open_embedded_session();
    for sql in [
        "CREATE DATABASE Db",
        "USE Db",
        "CREATE TABLE T (Id INT NOT NULL, Payload VARCHAR(128))",
    ] {
        session.execute_sql(sql).await.unwrap();
    }
    for id in 1..=4 {
        session
            .execute_sql(&format!("INSERT INTO T VALUES ({id}, '{payload}')"))
            .await
            .unwrap();
    }
    let table = first_table(&engine).await;
    let before_files = file_count(&engine, table).await;
    assert_eq!(before_files, 4);
    let max_size = table_data_files(&engine, table)
        .await
        .into_iter()
        .map(|file| file.file_size)
        .max()
        .unwrap();
    assert!(
        max_size < target,
        "each single-row file ({max_size}) must stay under target {target} to remain selectable"
    );
    let meta = table_meta(&engine).await;
    let started = engine.start_data_compaction(&meta).await.unwrap();
    assert!(
        matches!(started, DataCompactionStart::Started { .. }),
        "expected Started, got {started:?}"
    );
    wait_compaction_idle(&engine, table, Duration::from_secs(10)).await;
    assert_eq!(file_count(&engine, table).await, before_files);
    assert_eq!(count_star(&session).await, 4);
    let again = engine.start_data_compaction(&meta).await.unwrap();
    match again {
        DataCompactionStart::AlreadyRunning { txn_id } => {
            panic!("in-flight must be released after a no-progress stop, got {txn_id:?}")
        }
        DataCompactionStart::NotNeeded => {}
        DataCompactionStart::Started { .. } => {
            // 文件仍可入选时允许再开一轮，但必须再次因无进展而停止并释放占用。
            wait_compaction_idle(&engine, table, Duration::from_secs(10)).await;
            assert_eq!(file_count(&engine, table).await, before_files);
            assert_eq!(count_star(&session).await, 4);
        }
    }
}

/// 启动竞争失败方在中止自身事务期间，获胜方可能已提交旧编号并更新 inflight。
/// AlreadyRunning 必须返回仍在进行中的事务号，而不是 try_occupy 当时取到的旧编号。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn already_running_after_occupy_race_uses_live_txn_id() {
    struct Gate {
        arrived: Mutex<u32>,
        existing: Mutex<Option<TxnId>>,
        first: Mutex<Option<TxnId>>,
        second: Mutex<Option<TxnId>>,
        advanced: Mutex<bool>,
        go: Mutex<bool>,
        cv: Condvar,
    }
    static GATE: Gate = Gate {
        arrived: Mutex::new(0),
        existing: Mutex::new(None),
        first: Mutex::new(None),
        second: Mutex::new(None),
        advanced: Mutex::new(false),
        go: Mutex::new(false),
        cv: Condvar::new(),
    };
    *GATE.arrived.lock().unwrap() = 0;
    *GATE.existing.lock().unwrap() = None;
    *GATE.first.lock().unwrap() = None;
    *GATE.second.lock().unwrap() = None;
    *GATE.advanced.lock().unwrap() = false;
    *GATE.go.lock().unwrap() = false;
    let mut engine = engine_with(
        r#"
[storage.compaction]
min_merge_count = 4
max_merge_count = 4
"#,
    );
    {
        let session = prepare(&engine).await;
        for id in 1..=8 {
            insert_row(&session, id).await;
        }
    }
    engine.before_compaction_try_occupy = Some(|_| {
        let mut arrived = GATE.arrived.lock().unwrap();
        *arrived = arrived.saturating_add(1);
        GATE.cv.notify_all();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while *arrived < 2 {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                panic!("two starters did not both reach try_occupy within 10s");
            }
            let (guard, timed_out) = GATE.cv.wait_timeout(arrived, remaining).unwrap();
            arrived = guard;
            if timed_out.timed_out() && *arrived < 2 {
                panic!("two starters did not both reach try_occupy within 10s");
            }
        }
    });
    engine.after_compaction_occupy_fail = Some(|existing| {
        *GATE.existing.lock().unwrap() = Some(existing);
        GATE.cv.notify_all();
        let mut advanced = GATE.advanced.lock().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !*advanced {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                panic!("winner did not advance inflight to the next txn within 10s");
            }
            let (guard, timed_out) = GATE.cv.wait_timeout(advanced, remaining).unwrap();
            advanced = guard;
            if timed_out.timed_out() && !*advanced {
                panic!("winner did not advance inflight to the next txn within 10s");
            }
        }
    });
    engine.after_compaction_begin = Some(|txn| {
        {
            let mut first = GATE.first.lock().unwrap();
            if first.is_none() {
                *first = Some(txn);
                drop(first);
                // 等失败方已经以首轮编号输掉 try_occupy，再允许本轮提交与交接。
                let mut existing = GATE.existing.lock().unwrap();
                let deadline = std::time::Instant::now() + Duration::from_secs(10);
                while existing.is_none() {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        panic!("loser did not reach occupy fail within 10s");
                    }
                    let (guard, timed_out) = GATE.cv.wait_timeout(existing, remaining).unwrap();
                    existing = guard;
                    if timed_out.timed_out() && existing.is_none() {
                        panic!("loser did not reach occupy fail within 10s");
                    }
                }
                return;
            }
        }
        *GATE.second.lock().unwrap() = Some(txn);
        *GATE.advanced.lock().unwrap() = true;
        GATE.cv.notify_all();
        let mut go = GATE.go.lock().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while !*go {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                panic!("test did not release the second-round hook within 10s");
            }
            let (guard, timed_out) = GATE.cv.wait_timeout(go, remaining).unwrap();
            go = guard;
            if timed_out.timed_out() && !*go {
                panic!("test did not release the second-round hook within 10s");
            }
        }
    });
    let engine = Arc::new(engine);
    let meta = table_meta(&engine).await;
    let left = {
        let engine = Arc::clone(&engine);
        let meta = meta.clone();
        tokio::spawn(async move { engine.start_data_compaction(&meta).await })
    };
    let right = {
        let engine = Arc::clone(&engine);
        let meta = meta.clone();
        tokio::spawn(async move { engine.start_data_compaction(&meta).await })
    };
    let left = left.await.unwrap().unwrap();
    let right = right.await.unwrap().unwrap();
    let started = match (&left, &right) {
        (DataCompactionStart::Started { txn_id }, DataCompactionStart::AlreadyRunning { .. }) => {
            *txn_id
        }
        (DataCompactionStart::AlreadyRunning { .. }, DataCompactionStart::Started { txn_id }) => {
            *txn_id
        }
        other => panic!("expected one Started and one AlreadyRunning, got {other:?}"),
    };
    let already = match (&left, &right) {
        (DataCompactionStart::AlreadyRunning { txn_id }, _) => *txn_id,
        (_, DataCompactionStart::AlreadyRunning { txn_id }) => *txn_id,
        _ => unreachable!(),
    };
    let existing = GATE.existing.lock().unwrap().expect("occupy fail existing");
    let hook_first = GATE.first.lock().unwrap().expect("first-round txn");
    let hook_second = GATE.second.lock().unwrap().expect("second-round txn");
    assert_eq!(started, hook_first);
    assert_eq!(existing, hook_first);
    assert_eq!(already, hook_second);
    assert_ne!(
        already, existing,
        "AlreadyRunning must not return the committed first-round txn captured at try_occupy"
    );
    *GATE.go.lock().unwrap() = true;
    GATE.cv.notify_all();
    wait_compaction_idle(&engine, meta.id, Duration::from_secs(10)).await;
}
